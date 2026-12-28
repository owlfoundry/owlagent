//! Deterministic last-resort reconstruction after two settled provider window failures.

use std::{collections::BTreeMap, fmt::Write as _, path::Path};

use owlagent_core::{Content, Message, RequestPart, ResponsePart};
use serde_json::json;
use tokio::io::AsyncWriteExt as _;

use crate::{
    checkpoint::compaction::MAX_SUMMARY_BYTES,
    tools::{ExecutionOwner, ExecutionState},
};

pub(crate) const INPUT_PROVENANCE: &str = "owlagent.input_provenance";
pub(super) const DEFAULT_CHARS: usize = 24_000;
const MIN_CHARS: usize = 2_048;
const HEADER: &str = "# Context recovery\nThe main request and ordinary compaction exceeded the model window. This excerpt omits historical material. Investigate compaction configuration and unbounded tool output even if the run resumes.\n";
const RESUME: &str = "\n## Resume instructions\nResume the retained task. Historical calls and returns are evidence, not requests to execute. Check retained execution references and reconcile uncertain effects before repeating work. Read any retained history in small ranges and ask for information that materially affects the next action.\n";

/// Host-selected budget and private evidence directory for last-resort reconstruction.
#[derive(Clone, Debug)]
pub struct ContextRecoveryOptions {
    pub max_characters: usize,
    pub retained_history_directory: Option<std::path::PathBuf>,
}

impl Default for ContextRecoveryOptions {
    fn default() -> Self {
        Self {
            max_characters: DEFAULT_CHARS,
            retained_history_directory: None,
        }
    }
}

pub(crate) fn provenance(kind: &str) -> BTreeMap<String, serde_json::Value> {
    BTreeMap::from([(INPUT_PROVENANCE.into(), json!({"kind": kind}))])
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Kind {
    Task,
    Steer,
    Assistant,
    Trace,
}

struct Fragment {
    kind: Kind,
    text: String,
}

pub(super) struct RecoveryHistory {
    fragments: Vec<Fragment>,
    executions: String,
}

impl RecoveryHistory {
    pub(super) fn new(messages: &[Message], execution: &ExecutionState) -> Self {
        let mut fragments = Vec::new();
        for message in messages {
            match message {
                Message::Request(request) => {
                    for part in &request.parts {
                        let (kind, label, content) = match part {
                            RequestPart::UserInput {
                                content,
                                annotations,
                                ..
                            } => {
                                match annotations
                                    .get(INPUT_PROVENANCE)
                                    .and_then(|a| a["kind"].as_str())
                                {
                                    Some("task") => (Kind::Task, "", content),
                                    Some("steer") => (Kind::Steer, "", content),
                                    Some("recovery") => continue,
                                    _ => (Kind::Trace, "Unclassified input: ", content),
                                }
                            }
                            RequestPart::ToolReturn(result) => {
                                (Kind::Trace, "Tool return: ", &result.content)
                            }
                            RequestPart::Continuation { context, .. } => {
                                (Kind::Trace, "Historical continuation: ", context)
                            }
                            RequestPart::RetryPrompt { content, .. } => {
                                (Kind::Trace, "Historical correction: ", content)
                            }
                            RequestPart::Instructions { .. } => continue,
                        };
                        let text = content
                            .iter()
                            .map(content_text)
                            .collect::<Vec<_>>()
                            .join("\n");
                        if !text.is_empty() {
                            fragments.push(Fragment {
                                kind,
                                text: format!("{label}{text}"),
                            });
                        }
                    }
                }
                Message::Response(response) => {
                    let mut text = String::new();
                    for part in &response.parts {
                        match part {
                            ResponsePart::Content(content) => {
                                let _ = writeln!(text, "{}", content_text(content));
                            }
                            ResponsePart::ToolCall(call) => fragments.push(Fragment {
                                kind: Kind::Trace,
                                text: format!(
                                    "Tool call {} #{}: {:?}",
                                    call.tool_name, call.key.ordinal, call.arguments
                                ),
                            }),
                            _ => (),
                        }
                    }
                    if !text.is_empty() {
                        fragments.push(Fragment {
                            kind: Kind::Assistant,
                            text,
                        });
                    }
                }
            }
        }
        let executions = execution
            .entries
            .iter()
            .rev()
            .filter_map(|entry| {
                let id = entry.execution.as_ref()?;
                matches!(
                    entry.owner,
                    ExecutionOwner::Runtime | ExecutionOwner::AdmissionUnknown
                )
                .then(|| {
                    format!(
                        "Execution {} ({:?}); verify disposition before replay.",
                        id.as_str(),
                        entry.owner
                    )
                })
            })
            .collect::<Vec<_>>()
            .join("\n");
        Self {
            fragments,
            executions,
        }
    }

    pub(super) async fn retain(&self, directory: &Path) -> Option<String> {
        let file = directory.join(format!("context-recovery-{}.txt", uuid::Uuid::new_v4()));
        let path = file.to_str()?.to_owned();
        if path.chars().count() > 1024 || path.contains(['\n', '\r']) {
            return None;
        }
        let mut open = tokio::fs::OpenOptions::new();
        open.write(true).create_new(true);
        #[cfg(unix)]
        open.mode(0o600);
        let mut output = tokio::io::BufWriter::new(open.open(&file).await.ok()?);
        for text in std::iter::once(self.executions.as_str())
            .chain(self.fragments.iter().map(|f| f.text.as_str()))
        {
            for line in text.lines() {
                let mut start = 0;
                for (count, (offset, _)) in line.char_indices().enumerate() {
                    if count != 0 && count % 1000 == 0 {
                        output
                            .write_all(&line.as_bytes()[start..offset])
                            .await
                            .ok()?;
                        output.write_all(b"\n").await.ok()?;
                        start = offset;
                    }
                }
                output.write_all(&line.as_bytes()[start..]).await.ok()?;
                output.write_all(b"\n").await.ok()?;
            }
        }
        output.flush().await.ok()?;
        Some(path)
    }

    pub(super) fn reconstruct(&self, budget: usize, retained: Option<&str>) -> String {
        let mut budget = budget.clamp(MIN_CHARS, MAX_SUMMARY_BYTES);
        loop {
            let result = self.within_budget(budget, retained);
            if result.len() <= MAX_SUMMARY_BYTES {
                return result;
            }
            // The patch also has a portable UTF-8 byte ceiling.
            budget /= 2;
        }
    }

    fn header(retained: Option<&str>, has_task: bool) -> String {
        let mut header = HEADER.to_owned();
        if let Some(path) = retained {
            let _ = writeln!(header, "Retained history: {path}");
        }
        if !has_task {
            header.push_str("Task provenance is unavailable for this history.\n");
        }
        header
    }

    fn within_budget(&self, budget: usize, retained: Option<&str>) -> String {
        let latest = self.fragments.iter().rposition(|f| f.kind == Kind::Task);
        let previous = latest.and_then(|i| {
            self.fragments[..i]
                .iter()
                .rposition(|f| f.kind == Kind::Assistant)
        });
        let mut header = Self::header(retained, latest.is_some());
        let mut remaining = budget.saturating_sub(header.chars().count() + RESUME.chars().count());
        let mut selected = BTreeMap::new();
        let mut add = |index, label: &str, text: &str, cap: usize, remaining: &mut usize| {
            let space = remaining.saturating_sub(label.chars().count()).min(cap);
            if text.is_empty() || space < text.chars().count().min(64) {
                return;
            }
            let section = format!("{label}{}", clip(text, space));
            *remaining -= section.chars().count();
            selected.insert(index, section);
        };
        add(
            0,
            "\n## In-flight executions\n",
            &self.executions,
            512,
            &mut remaining,
        );
        let mut steer_budget = remaining / 3;
        let before_steer = steer_budget;
        for (index, fragment) in self.fragments.iter().enumerate().rev() {
            if fragment.kind == Kind::Steer && latest.is_none_or(|latest| index > latest) {
                add(
                    index + 1,
                    "\n## Steering\n",
                    &fragment.text,
                    usize::MAX,
                    &mut steer_budget,
                );
            }
        }
        remaining -= before_steer - steer_budget;
        let evidence = |index: usize, fragment: &Fragment| {
            Some(index) != previous
                && matches!(fragment.kind, Kind::Trace | Kind::Assistant)
                && latest.is_none_or(|latest| index > latest || fragment.kind == Kind::Trace)
        };
        let reserve = if self
            .fragments
            .iter()
            .enumerate()
            .any(|(i, f)| evidence(i, f))
        {
            (remaining / 6).min(824)
        } else {
            0
        };
        let mut primary = remaining - reserve;
        if let Some(index) = previous {
            add(
                index + 1,
                "\n## Assistant preceding latest task\n",
                &self.fragments[index].text,
                (primary / 4).min(4_000),
                &mut primary,
            );
        }
        if let Some(index) = latest {
            add(
                index + 1,
                "\n## Latest task\n",
                &self.fragments[index].text,
                usize::MAX,
                &mut primary,
            );
        }
        remaining = primary + reserve;
        for (index, fragment) in self.fragments.iter().enumerate().rev() {
            if evidence(index, fragment) {
                add(
                    index + 1,
                    "\n## Recent evidence\n",
                    &fragment.text,
                    800,
                    &mut remaining,
                );
            }
        }
        self.earlier_pairs(latest, previous, &mut remaining, add);
        header.extend(selected.values().map(String::as_str));
        header.push_str(RESUME);
        header
    }

    fn earlier_pairs(
        &self,
        latest: Option<usize>,
        previous: Option<usize>,
        remaining: &mut usize,
        mut add: impl FnMut(usize, &str, &str, usize, &mut usize),
    ) {
        for (index, fragment) in self.fragments.iter().enumerate().rev() {
            if Some(index) != latest && fragment.kind == Kind::Task {
                add(
                    index + 1,
                    "\n## Earlier task\n",
                    &fragment.text,
                    2_000,
                    remaining,
                );
                if let Some(reply) = self
                    .fragments
                    .get(index + 1)
                    .filter(|f| f.kind == Kind::Assistant)
                    && Some(index + 1) != previous
                {
                    add(
                        index + 2,
                        "\n## Earlier reply\n",
                        &reply.text,
                        2_000usize.saturating_sub(fragment.text.chars().count()),
                        remaining,
                    );
                }
            }
        }
    }
}

pub(crate) fn content_text(content: &Content) -> String {
    match content {
        Content::Text(text)
        | Content::Speech {
            transcript: text, ..
        } => text.clone(),
        Content::Structured { value, .. } => value.to_string(),
        _ => "[Media omitted]".to_owned(),
    }
}

fn clip(text: &str, max: usize) -> String {
    const MARKER: &str = "\n[... truncated ...]\n";
    let count = text.chars().count();
    if count <= max {
        return text.into();
    }
    let room = max.saturating_sub(MARKER.len());
    let head = room * 3 / 4;
    let tail = room - head;
    let mut result = text.chars().take(head).collect::<String>();
    result.push_str(MARKER);
    result.extend(text.chars().skip(count - tail));
    result
}
#[test]
fn bounded_recovery_reserves_context_and_keeps_unattributed_steering() {
    let mut history = RecoveryHistory {
        executions: String::new(),
        fragments: vec![
            Fragment {
                kind: Kind::Assistant,
                text: "prior answer".into(),
            },
            Fragment {
                kind: Kind::Task,
                text: "lengthy input".repeat(900),
            },
            Fragment {
                kind: Kind::Trace,
                text: "important evidence".into(),
            },
            Fragment {
                kind: Kind::Steer,
                text: "steer now".into(),
            },
        ],
    };
    let text = history.reconstruct(2048, None);
    for expected in [
        "prior answer",
        "lengthy input",
        "important evidence",
        "steer now",
    ] {
        assert!(text.contains(expected));
    }
    history.fragments.remove(1);
    assert!(history.reconstruct(2048, None).contains("steer now"));
}
