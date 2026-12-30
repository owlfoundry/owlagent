//! Maintenance runs and measured context are independent of display history.
use super::admission::{Offer, spawn};
use crate::{
    checkpoint,
    http::{ApiResult, Shared, require},
    threads,
};
use anyhow::Result;
use axum::{
    Json,
    extract::{Path, State},
    http::StatusCode as Code,
};
use owlagent::core::ModelUsageSource;
use owlagent_protocol::{
    AgentRuntime, CompactThread, ContextGroupUsage, Run, Thread, ThreadContext,
};
use rusqlite::OptionalExtension;

// A retained compact cut is recorded only for a clean completed terminal boundary.
// Match the selected cut and its owning Run, not just the current Thread head.
pub(super) const COMMITTED_COMPACT: &str = "runs.purpose='manual_compact' AND EXISTS(
    SELECT 1 FROM turn_cuts c JOIN threads t USING(thread_id)
    WHERE c.thread_id=runs.thread_id AND c.run_id=runs.run_id
      AND c.cut_id=runs.latest_cut_id AND c.cut_id=t.selected_cut_id AND c.active=1 AND c.kind='compact')";

pub(super) fn check_head(thread: &Thread, input: &CompactThread) -> Result<()> {
    require(
        !thread.archived
            && !thread.goal.as_ref().is_some_and(crate::goal::active)
            && input
                .writer_epoch
                .is_none_or(|epoch| epoch == thread.writer_epoch)
            && input
                .expected_cut_id
                .as_ref()
                .is_none_or(|cut| *cut == thread.selected_cut_id),
        Code::CONFLICT,
    )
}

pub(super) async fn compact(
    State(app): State<Shared>,
    Path(id): Path<String>,
    Json(input): Json<CompactThread>,
) -> ApiResult<(Code, Json<Run>)> {
    require(
        input
            .instruction
            .as_ref()
            .is_none_or(|text| !text.trim().is_empty() && text.len() <= 16 * 1024),
        Code::UNPROCESSABLE_ENTITY,
    )?;
    let _gate = app.thread_bus.lock(&id).await;
    let key = id.clone();
    let fence = input.clone();
    app.db
        .read(move |db| {
            threads::require_root(db, &key)?;
            threads::idle(db, &key)?;
            let thread = threads::find(db, &key)?;
            check_head(&thread, &fence)?;
            match thread.config.agent_runtime {
                AgentRuntime::Native => require(thread.selected_cut_id.is_some(), Code::CONFLICT),
                AgentRuntime::Acp => require(
                    db.query_row(
                        "SELECT supports_compact FROM acp_sessions WHERE thread_id=?",
                        [&key],
                        |row| row.get::<_, bool>(0),
                    )
                    .optional()?
                    .unwrap_or(false),
                    Code::UNPROCESSABLE_ENTITY,
                ),
            }
        })
        .await?;
    let run = spawn(
        app,
        id,
        Offer {
            compact: Some(input),
            ..Offer::default()
        },
    )
    .await?;
    Ok((Code::ACCEPTED, Json(run)))
}

pub(super) async fn breakdown(
    State(app): State<Shared>,
    Path(id): Path<String>,
) -> ApiResult<Json<ThreadContext>> {
    let cas = app.db.cas.clone();
    let (lease, mut view) = app.db.read(move |db| {
        let thread = threads::find_visible(db, &id)?;
        if thread.config.agent_runtime == AgentRuntime::Acp {
            let raw = db.query_row("SELECT context_json FROM acp_sessions WHERE thread_id=?", [&id], |r| r.get::<_, Option<String>>(0)).optional()?.flatten();
            let mut view: ThreadContext = raw.map(|raw| serde_json::from_str(&raw)).transpose()?.unwrap_or_default();
            view.stale = view.as_of_run.as_ref().is_none_or(|run| {
                // Sampling the epoch in the same transaction fences observations from previous prompts.
                db.query_row("SELECT writer_epoch FROM runs WHERE thread_id=? AND run_id=?", [&id, run], |r| r.get::<_, u64>(0)).ok() != Some(thread.writer_epoch)
            });
            return Ok((None, view));
        }
        let lease = checkpoint::selected(db, &cas, &id)?;
        let mut view = ThreadContext { as_of_cut:thread.selected_cut_id, stale:true, ..ThreadContext::default() };
        if let Some(head) = &view.as_of_cut {
            let selected = db.query_row("SELECT r.run_id,r.writer_epoch,r.purpose FROM runs r WHERE thread_id=? AND latest_cut_id=?", [&id,head], |r| Ok((r.get::<_, String>(0)?,r.get::<_, u64>(1)?,r.get::<_, String>(2)?))).optional()?;
            if let Some((run, epoch, purpose)) = selected {
                view.as_of_run = Some(run);
                view.stale = epoch != thread.writer_epoch || purpose != "chat";
            }
        }
        Ok((lease,view))
    }).await?;
    if let Some(lease) = lease {
        view = tokio::task::spawn_blocking(move || -> Result<_> {
            let cut = checkpoint::load(lease)?;
            view.as_of_cut = Some(cut.cut_id().as_str().to_owned());
            if view.as_of_run.is_none() {
                view.as_of_run = Some(cut.run_id().as_str().to_owned());
            }
            view.context_limit = cut.state().model_profile.capabilities.context_limit;
            if let Some(record) = cut
                .usage_snapshot()
                .records
                .iter()
                .rev()
                .find(|record| record.source == ModelUsageSource::Primary)
            {
                view.input_tokens = record.usage.counts.input_tokens;
                view.remaining_tokens = view
                    .input_tokens
                    .zip(view.context_limit)
                    .map(|(used, size)| size.saturating_sub(used));
                if let Some(context) = &record.context {
                    view.method = Some(serde_json::from_value(serde_json::to_value(
                        context.method,
                    )?)?);
                    view.unmeasured_media =
                        serde_json::from_value(serde_json::to_value(&context.unmeasured_content)?)?;
                    for (key, group) in &context.groups {
                        view.groups.push(ContextGroupUsage {
                            key: serde_json::from_value(serde_json::to_value(key)?)?,
                            characters: group.characters,
                            visible_reasoning_characters: group.visible_reasoning_characters,
                            unmeasured_media: serde_json::from_value(serde_json::to_value(
                                &group.unmeasured_media,
                            )?)?,
                            items: serde_json::from_value(serde_json::to_value(&group.items)?)?,
                            omitted_items: group.omitted_items,
                        });
                    }
                }
            } else {
                view.stale = true;
            }
            Ok(view)
        })
        .await
        .map_err(anyhow::Error::from)??;
    }
    Ok(Json(view))
}
