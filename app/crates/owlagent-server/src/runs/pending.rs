//! Authored `WebUI` input between draft consumption and selected history.
use crate::http::{fail, require};
use anyhow::Result;
use axum::http::StatusCode as Code;
use owlagent::core::{CanonicalHistory, Content, Message, RequestPart};
use owlagent_protocol::{
    PendingPrompt, PendingPromptStatus as Status, PromptPart, RunMode, SkillMention,
};
use rusqlite::{Connection, OptionalExtension as _, params};
use serde::{Deserialize, Serialize};
use serde_json::Value;

pub(crate) const PROJECT_PARTS: &str =
    "UPDATE thread_pending_prompt SET projected_parts=?3 WHERE execution_id=?1
            AND json_extract(payload_json,'$.source_id')=?2";
pub(crate) const LOAD_PAYLOAD: &str =
    "SELECT payload_json FROM thread_pending_prompt WHERE execution_id=?";
pub(crate) const FREEZE_PARTS: &str =
    "UPDATE thread_pending_prompt SET continuation_id=?2, frozen_parts=?3,
        partial=partial OR ?4 WHERE execution_id=?1";
pub(crate) const SELECT_ACP: &str = "UPDATE thread_pending_prompt SET frozen_parts=?3,
        partial=partial OR (?3 != json_array_length(payload_json,'$.expected_indices')),
        continuation_id=(SELECT selected_cut_id FROM threads WHERE threads.thread_id=thread_pending_prompt.thread_id)
        WHERE execution_id=?1 AND json_extract(payload_json,'$.source_id')=?2";
pub(crate) const RECONCILE: &str = "DELETE FROM thread_pending_prompt WHERE execution_id=?1 AND projected_parts=frozen_parts
        AND projected_parts=json_array_length(payload_json,'$.expected_indices')
        AND continuation_id IS (SELECT selected_cut_id FROM threads WHERE threads.thread_id=thread_pending_prompt.thread_id)";

#[derive(Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
enum Author {
    Owner,
    Guest,
}

#[derive(Deserialize, Serialize)]
pub(super) struct Payload {
    pub(super) source_id: String,
    pub(super) parts: Vec<PromptPart>,
    expected_indices: Vec<usize>,
    pub(super) mode: RunMode,
    pub(super) max_iterations: Option<u32>,
    pub(super) skills: Vec<SkillMention>,
    author: Author,
    had_app_context: bool,
    connection_bound: bool,
}

impl Payload {
    pub(super) fn capture(
        input: &super::request::AuthoredInput,
        source_id: String,
        guest: bool,
    ) -> Result<Self> {
        let mut total = 0;
        let parts = input
            .parts
            .iter()
            .map(|part| {
                if let Some(text) = part.as_str().or_else(|| part["text"].as_str()) {
                    total += text.len();
                    Ok(PromptPart::Text(text.into()))
                } else {
                    let id = part["attachment_id"]
                        .as_str()
                        .ok_or_else(|| fail(Code::BAD_REQUEST))?;
                    Ok(PromptPart::Attachment {
                        attachment_id: id.into(),
                        name: part["name"]
                            .as_str()
                            .filter(|name| crate::threads::valid_attachment_filename(name))
                            .map(str::to_owned),
                        media_type: part["media_type"]
                            .as_str()
                            .filter(|mime| crate::threads::valid_attachment_media_type(mime))
                            .map(str::to_owned),
                    })
                }
            })
            .collect::<Result<Vec<_>>>()?;
        require(
            !parts.is_empty()
                && parts.len() <= 64
                && total <= 256 * 1024
                && input
                    .skills
                    .as_ref()
                    .is_none_or(|skills| skills.len() <= 512),
            Code::PAYLOAD_TOO_LARGE,
        )?;
        Ok(Self {
            source_id,
            expected_indices: (0..parts.len()).collect(),
            parts,
            mode: input.mode.unwrap_or(RunMode::Normal),
            max_iterations: input.max_iterations,
            skills: input.skills.clone().unwrap_or_default(),
            author: if guest { Author::Guest } else { Author::Owner },
            had_app_context: input.app_context.is_some(),
            connection_bound: input.connection_bound,
        })
    }
}

pub(super) fn source(db: &Connection, thread: &str, requested: Option<String>) -> Result<String> {
    let source = requested.unwrap_or_else(|| crate::threads::new_id("input"));
    require(
        source.strip_prefix("input_").is_some_and(|suffix| {
            suffix.len() == 32
                && suffix
                    .bytes()
                    .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
        }),
        Code::BAD_REQUEST,
    )?;
    require(
        !db.query_row(
            "SELECT EXISTS(SELECT 1 FROM runs WHERE thread_id=?1 AND prompt_source_id=?2)",
            params![thread, source],
            |r| r.get::<_, bool>(0),
        )?,
        Code::CONFLICT,
    )?;
    Ok(source)
}

pub(super) fn insert(
    db: &Connection,
    thread: &str,
    execution: &str,
    payload: &Payload,
) -> Result<()> {
    db.execute(
        "INSERT INTO thread_pending_prompt(thread_id, execution_id, continuation_id, payload_json)
        SELECT thread_id, ?2, selected_cut_id, ?3 FROM threads WHERE thread_id=?1
        ON CONFLICT(thread_id) DO UPDATE SET execution_id=excluded.execution_id,
        continuation_id=excluded.continuation_id, payload_json=excluded.payload_json,
        projected_parts=0, frozen_parts=0, partial=0",
        params![thread, execution, serde_json::to_string(payload)?],
    )?;
    Ok(())
}

pub(crate) fn clear(db: &Connection, thread: &str) -> Result<()> {
    db.execute(
        "DELETE FROM thread_pending_prompt WHERE thread_id=?",
        [thread],
    )?;
    Ok(())
}

pub(crate) fn view(
    db: &Connection,
    thread: &str,
    instance: &str,
    allow_retry: bool,
) -> Result<Option<PendingPrompt>> {
    let row = db.query_row("SELECT p.execution_id, p.continuation_id, p.payload_json, r.status, r.instance_id,
        json_extract(r.safe_failure_json,'$.code'),
        p.partial=0 AND p.frozen_parts=0 AND p.continuation_id IS t.selected_cut_id AND r.writer_epoch=t.writer_epoch
          AND r.history_revision=t.history_revision AND r.dispatched=0 AND r.ended_at IS NOT NULL AND t.archived=0
          AND NOT EXISTS(SELECT 1 FROM runs active WHERE active.thread_id=p.thread_id AND active.ended_at IS NULL)
          AND NOT EXISTS(SELECT 1 FROM restart_handoffs h WHERE h.run_id=r.run_id AND h.state<>'consumed')
          AND NOT EXISTS(SELECT 1 FROM effects e WHERE e.thread_id=r.thread_id AND e.run_id=r.run_id)
        FROM thread_pending_prompt p JOIN runs r ON r.run_id=p.execution_id JOIN threads t ON t.thread_id=p.thread_id
        WHERE p.thread_id=?", [thread], |r| Ok((r.get(0)?, r.get(1)?, r.get::<_, String>(2)?, r.get::<_, String>(3)?, r.get::<_, String>(4)?, r.get::<_, Option<String>>(5)?, r.get::<_, bool>(6)?))).optional()?;
    let Some((execution_id, continuation_id, raw, status, owner, error, safe)) = row else {
        return Ok(None);
    };
    let payload: Payload = serde_json::from_str(&raw)?;
    let status = match (status.as_str(), error.as_deref()) {
        (_, Some("daemon_restarted")) | ("preparing" | "running", _) if owner != instance => {
            Status::Unknown
        }
        ("preparing", _) => Status::Preparing,
        ("running", _) => Status::Running,
        ("waiting_approval", _) => Status::WaitingApproval,
        ("provider_suspended", _) => Status::ProviderSuspended,
        ("failed", _) => Status::Failed,
        ("cancelled", _) => Status::Cancelled,
        ("completed", _) => Status::Completed,
        _ => Status::Unknown,
    };
    let can_retry = allow_retry
        && safe
        && matches!(status, Status::Failed | Status::Cancelled)
        && matches!(payload.author, Author::Owner)
        && !payload.had_app_context
        && !payload.connection_bound
        && !matches!(
            error.as_deref(),
            Some(
                "daemon_restarted"
                    | "configuration"
                    | "invalid_configuration"
                    | "acp_outcome_unknown"
                    | "acp_catalog_unavailable"
                    | "acp_model_unavailable"
                    | "acp_option_invalid"
            )
        );
    Ok(Some(PendingPrompt {
        execution_id,
        continuation_id,
        source_id: payload.source_id,
        status,
        parts: payload.parts,
        mode: payload.mode,
        max_iterations: payload.max_iterations,
        skill_mentions: payload.skills,
        can_retry,
    }))
}

pub(super) fn retry(
    db: &Connection,
    thread: &str,
    previous: &str,
    instance: &str,
) -> Result<PendingPrompt> {
    view(db, thread, instance, true)?
        .filter(|pending| pending.execution_id == previous && pending.can_retry)
        .ok_or_else(|| fail(Code::CONFLICT))
}

pub(crate) fn projected(db: &Connection, run: &str, input: Option<(&str, usize)>) -> Result<()> {
    if let Some((source, count)) = input {
        db.execute(PROJECT_PARTS, params![run, source, count])?;
        reconcile(db, run)?;
    }
    Ok(())
}

// Native history retains the original keyed input, even when transport expands
// its media. Compare the authored positions; an App context suffix is not input.
pub(crate) fn select_native(
    db: &Connection,
    run: &str,
    cut: &str,
    history: &CanonicalHistory,
    deferred: bool,
) -> Result<()> {
    let raw: Option<String> = db.query_row(LOAD_PAYLOAD, [run], |r| r.get(0)).optional()?;
    let Some(raw) = raw else {
        return Ok(());
    };
    let input: Payload = serde_json::from_str(&raw)?;
    let count = history.messages.iter().rev().filter_map(|message| match message { Message::Request(request) => Some(&request.parts), Message::Response(_) => None })
        .flatten().find_map(|part| match part {
            RequestPart::UserInput { input: key, content, .. } if key.input_id.as_str() == input.source_id && key.source.as_str() == "owner" => {
                Some(input.parts.iter().zip(content).take_while(|(part, retained)| match part {
                    PromptPart::Text(text) => matches!(retained, Content::Text(value) if value == text),
                    PromptPart::Attachment { .. } => !matches!(retained, Content::Text(value) if value.starts_with("MCP App context:\n")),
                }).count())
            }
            _ => None,
        }).unwrap_or(0);
    db.execute(
        FREEZE_PARTS,
        params![
            run,
            cut,
            count,
            deferred || (count > 0 && count != input.expected_indices.len())
        ],
    )?;
    reconcile(db, run)
}

pub(crate) fn select_acp(db: &Connection, run: &str, input: &str, count: usize) -> Result<()> {
    db.execute(SELECT_ACP, params![run, input, count])?;
    reconcile(db, run)
}

pub(super) fn reconcile(db: &Connection, run: &str) -> Result<()> {
    db.execute(RECONCILE, [run])?;
    Ok(())
}

pub(super) fn authored(parts: &[PromptPart]) -> Result<Vec<Value>> {
    Ok(serde_json::from_value(serde_json::to_value(parts)?)?)
}

#[test]
fn retained_raw_attachments_replay_their_validated_send_metadata() {
    let part = serde_json::json!({"attachment_id":"att_fixture","name":"plot.png","media_type":"image/png"});
    let invalid = serde_json::json!({"attachment_id":"att_staged","name":"invalid\nname","media_type":"not a MIME type"});
    let input: super::request::AuthoredInput =
        serde_json::from_value(serde_json::json!({"parts":[part, invalid]})).unwrap();
    let payload = Payload::capture(&input, "input_fixture".into(), false).unwrap();
    let saved: Payload = serde_json::from_str(&serde_json::to_string(&payload).unwrap()).unwrap();
    let replay = authored(&saved.parts).unwrap();
    assert_eq!(
        replay,
        [part, serde_json::json!({"attachment_id":"att_staged"})]
    );
}
