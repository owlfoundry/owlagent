use anyhow::{Context, Result, bail, ensure};
use owlagent_client::{Client, RealtimeSession};
use owlagent_protocol::{CreateThread, Frame, Run, StartRun, Steer, SteerMode};
use serde_json::Value;
use std::io::{self, Write};
use uuid::Uuid;

pub fn prompt(text: String) -> StartRun {
    StartRun {
        parts: vec![text.into()],
        config_patch: None,
        run_model_id: None,
        mode: None,
        max_iterations: None,
        ..StartRun::default()
    }
}

pub fn steer(text: String) -> Steer {
    Steer {
        submission_id: Uuid::new_v4().to_string(),
        input_id: Uuid::new_v4().to_string(),
        parts: vec![text.into()],
        mode: SteerMode::BestEffortPreempt,
        draft: None,
    }
}

pub async fn run(
    client: &Client,
    thread: Option<String>,
    project: Option<String>,
    input: StartRun,
    json: bool,
) -> Result<()> {
    ensure!(
        input
            .parts
            .first()
            .and_then(Value::as_str)
            .is_some_and(|text| !text.trim().is_empty()),
        "empty prompt"
    );
    let thread = if let Some(id) = thread {
        let t = client.thread(&id).await?;
        ensure!(
            project.is_none() || t.project_id == project,
            "thread belongs to another project"
        );
        t
    } else {
        if input.run_model_id.is_none() {
            let selectors = if let Some(project) = &project {
                client.project_selectors(project).await?
            } else {
                client.selectors().await?
            };
            let native = selectors
                .agents
                .iter()
                .find(|agent| Some(agent.id.as_str()) == selectors.default_agent_id.as_deref())
                .is_some_and(|agent| agent.runtime == owlagent_protocol::AgentRuntime::Native);
            ensure!(
                !native || selectors.default_model_id.is_some(),
                "No default model is configured; set defaults.model or pass --model <spec>"
            );
        }
        client
            .create(&CreateThread {
                config_patch: None,
                thread_id: None,
                consume_draft_scope: None,
                workspace: None,
                title: None,
                project_id: project,
            })
            .await?
    };
    let mut ws = client.realtime().await?;
    ws.focus(Some(&thread.thread_id))?;
    loop {
        match ws.recv().await? {
            Frame::Ready { .. } => break,
            Frame::Reset { reason, .. } => bail!("cannot attach: {reason}"),
            _ => (),
        }
    }
    let run = client.admit(&thread.thread_id, &input).await?;
    if json {
        super::print_json(&serde_json::json!({"op":"admitted","run":run}))?;
    }
    let result = stream(client, &mut ws, &run, json).await;
    ws.shutdown().await;
    result
}

async fn stream(client: &Client, ws: &mut RealtimeSession, run: &Run, json: bool) -> Result<()> {
    let mut output = Reply::default();
    let mut interrupted = false;
    let mut cancel = None;
    loop {
        let frame = tokio::select! {
            result=ws.recv()=>match result {
                Ok(frame) => frame,
                Err(error) => return Err(output_gap(client, run).await.context(error)),
            },
            signal=tokio::signal::ctrl_c()=>{
                signal?;
                ensure!(!interrupted, "interrupted");
                interrupted = true;
                cancel = Some(Box::pin(client.cancel(run)));
                continue;
            }
            result=async { cancel.as_mut().unwrap().await }, if cancel.is_some()=>{
                result?;
                cancel = None;
                continue;
            }
        };
        match &frame {
            Frame::Event { run_id, event, .. } if *run_id == run.run_id => {
                if json {
                    super::print_json(&frame)?;
                } else {
                    output.event(event, &mut io::stdout().lock(), &mut io::stderr().lock())?;
                }
            }
            Frame::ApprovalState { run_id, status, .. }
                if *run_id == run.run_id && !matches!(status.as_str(), "preparing" | "running") =>
            {
                if json {
                    super::print_json(&frame)?;
                } else {
                    output.finish_line(&mut io::stdout().lock())?;
                }
                return outcome(run, status);
            }
            Frame::Reset { .. } => return Err(output_gap(client, run).await),
            _ => (),
        }
    }
}
// A status read can explain a lost stream, but cannot prove its display was drained.
async fn output_gap(client: &Client, run: &Run) -> anyhow::Error {
    let status = client
        .lookup_run(&run.thread_id, &run.run_id)
        .await
        .ok()
        .flatten()
        .map_or_else(|| "unknown".to_owned(), |run| run.status);
    anyhow::anyhow!(
        "output gap for Run {} (status: {status}); reattach with --thread {}",
        run.run_id,
        run.thread_id
    )
}

fn outcome(run: &Run, status: &str) -> Result<()> {
    match status {
        "completed" => Ok(()),
        "waiting_approval" => bail!("approval required: owlagent --thread {}", run.thread_id),
        _ => bail!("run {status} ({})", run.run_id),
    }
}
#[derive(Default)]
struct Reply {
    assistant: std::collections::HashSet<String>,
    partial: bool,
}
impl Reply {
    fn finish_line(&mut self, out: &mut impl Write) -> Result<()> {
        if self.partial {
            writeln!(out)?;
            out.flush()?;
            self.partial = false;
        }
        Ok(())
    }
    fn event(&mut self, event: &Value, out: &mut impl Write, err: &mut impl Write) -> Result<()> {
        let id = event["messageId"].as_str();
        match (event["type"].as_str(), id) {
            (Some("TEXT_MESSAGE_START"), Some(id))
                if event["role"] == "assistant" && event["subagentRunId"].is_null() =>
            {
                self.assistant.insert(id.into());
            }
            (Some("TEXT_MESSAGE_CONTENT"), Some(id))
                if self.assistant.contains(id) && event["subagentRunId"].is_null() =>
            {
                let delta = event["delta"].as_str().context("missing text delta")?;
                if !delta.is_empty() {
                    out.write_all(delta.as_bytes())?;
                    out.flush()?;
                    self.partial = !delta.ends_with('\n');
                }
            }
            (Some("TEXT_MESSAGE_END"), Some(id)) if self.assistant.remove(id) => {
                self.finish_line(out)?;
            }
            (Some("TOOL_CALL_START"), _) => {
                self.finish_line(out)?;
                writeln!(
                    err,
                    "▸ {}",
                    event["toolCallName"].as_str().unwrap_or("tool")
                )?;
            }
            _ => (),
        }
        Ok(())
    }
}

#[test]
fn only_root_assistant_text_reaches_stdout_across_tool_steps() {
    use serde_json::json;
    let (mut out, mut err) = (vec![], vec![]);
    let mut reply = Reply::default();
    for (id, role, child, text) in [
        ("u", "user", None, "prompt"),
        ("a", "assistant", None, "before"),
        ("c", "assistant", Some("child"), "child text"),
        ("s", "user", None, "steer"),
        ("b", "assistant", None, "after"),
        ("d", "assistant", None, "done\n"),
    ] {
        reply.event(&json!({"type":"TEXT_MESSAGE_START","role":role,"messageId":id,"subagentRunId":child}), &mut out, &mut err).unwrap();
        reply
            .event(
                &json!({"type":"TEXT_MESSAGE_CONTENT","messageId":id,"delta":text}),
                &mut out,
                &mut err,
            )
            .unwrap();
        if id == "a" {
            reply
                .event(
                    &json!({"type":"TOOL_CALL_START","toolCallName":"shell"}),
                    &mut out,
                    &mut err,
                )
                .unwrap();
            assert_eq!(out, b"before\n");
        }
        reply
            .event(
                &json!({"type":"TEXT_MESSAGE_END","messageId":id}),
                &mut out,
                &mut err,
            )
            .unwrap();
    }
    assert_eq!(out, b"before\nafter\ndone\n");
    assert_eq!(err, "▸ shell\n".as_bytes());
}
