//! Owner responses to SDK-verified MCP interactions. Answers are prompt-local.
use crate::{
    checkpoint,
    http::{ApiResult, Shared, fail, require},
    threads::new_id,
};
use anyhow::{Context, Result};
use axum::{
    Json,
    extract::{Path, State},
    http::{HeaderMap, StatusCode as Code},
};
use owlagent::{
    RunIdentity,
    core::SafeFailure,
    harness::mcp::{Answer, AnswerKind, Elicitation, InteractionScope, PromptKind},
};
use owlagent_protocol::{InteractionAction, InteractionResponse};
use rusqlite::{Connection, OptionalExtension, params};
use serde_json::{Value, json};
use std::{
    collections::BTreeMap,
    sync::{Arc, Mutex},
};
use time::{OffsetDateTime, format_description::well_known::Rfc3339};
use tokio::sync::watch;

pub struct McpInteractionBroker {
    entries: Mutex<BTreeMap<String, Entry>>,
    gate: tokio::sync::Mutex<()>,
    changed: watch::Sender<()>,
}

impl Default for McpInteractionBroker {
    fn default() -> Self {
        Self {
            entries: Mutex::default(),
            gate: tokio::sync::Mutex::default(),
            changed: watch::channel(()).0,
        }
    }
}

#[derive(Clone)]
struct Entry {
    thread: String,
    run: String,
    group: String,
    key: String,
    scope: InteractionScope,
    presentation: Value,
    answer: Option<InteractionResponse>,
}

impl Entry {
    fn valid(&self, scope: &InteractionScope) -> bool {
        Arc::ptr_eq(&self.scope.lease, &scope.lease) && scope.lease.is_current()
    }
}

pub fn allows(scope: &InteractionScope, prompt: &Elicitation) -> bool {
    if !scope.lease.is_current() {
        return false;
    }
    let PromptKind::Form { schema } = &prompt.kind else {
        return true;
    };
    // Forms are for ordinary tool parameters. Credentials belong on the
    // separately authorized server page, never in a conversation response.
    schema["properties"].as_object().is_some_and(|properties| {
        properties.keys().all(|name| {
            let name = name.to_ascii_lowercase();
            ![
                "password",
                "secret",
                "token",
                "api_key",
                "apikey",
                "credential",
            ]
            .iter()
            .any(|term| name.contains(term))
        })
    })
}

impl McpInteractionBroker {
    pub async fn replace(
        &self,
        app: &Shared,
        identity: &RunIdentity,
        scope: &InteractionScope,
        prompts: &[Elicitation],
    ) -> Result<()> {
        let _gate = self.gate.lock().await;
        require(scope.lease.is_current(), Code::CONFLICT)?;
        let thread = identity.history.thread_id.as_str().to_owned();
        let run = identity.run_id.as_str().to_owned();
        let group = digest(&run, scope);
        let expiry = scope.deadline.format(&Rfc3339)?;
        let staged = {
            let current = self.entries.lock().unwrap();
            prompts.iter().map(|prompt| {
                require(allows(scope, prompt), Code::UNPROCESSABLE_ENTITY)?;
                let fields = match &prompt.kind {
                    PromptKind::Form { schema } => json!({"kind":"form","schema":schema}),
                    PromptKind::Url { full_url, display_host } => json!({"kind":"url","url":full_url,"host":display_host}),
                };
                let public = json!({"server_id":scope.binding.source,"message":prompt.message,"prompt":fields,"expires_at":expiry});
                if let Some((id, entry)) = current.iter().find(|(_, e)| e.group == group && e.key == prompt.key && e.valid(scope)) {
                    require(public == entry.presentation, Code::CONFLICT)?;
                    return Ok((id.clone(), entry.clone()));
                }
                Ok((new_id("interaction"), Entry { thread: thread.clone(), run: run.clone(), group: group.clone(), key: prompt.key.clone(), scope: scope.clone(), presentation: public, answer: None }))
            }).collect::<Result<Vec<_>>>()?
        };
        let mut rows = Vec::new();
        for (id, entry) in &staged {
            if entry.answer.is_none() {
                let mut public = entry.presentation.clone();
                public["interaction_id"] = json!(id);
                rows.push((id.clone(), public.to_string()));
            }
        }
        let scope = scope.clone();
        let group_for_db = group.clone();
        let hub = app.hub.clone();
        app.db.publish(move |tx| {
            require(scope.lease.is_current(), Code::CONFLICT)?;
            let retained = retained_owner(tx, &thread, &run, &scope)?;
            if !rows.is_empty() && retained.is_none() {
                require(active_owner(tx, &thread, &run)?, Code::CONFLICT)?;
            }
            tx.execute("DELETE FROM pending_interactions WHERE scope_digest=? AND run_id=?", params![group_for_db,run])?;
            for (id, payload) in rows {
                tx.execute("INSERT INTO pending_interactions(interaction_id,thread_id,run_id,scope_digest,execution_id,metadata_json,expires_at) VALUES(?,?,?,?,?,?,?)",
                    params![id,thread,run,group_for_db,retained,payload,expiry])?;
            }
            Ok((thread.clone(), focus(tx, &thread, None)?))
        }, move |(thread, update)| {
            if let Some(update) = update { hub.focus(thread, update.clone()); }
        }).await?;
        let mut current = self.entries.lock().unwrap();
        current.retain(|_, entry| entry.group != group);
        current.extend(staged);
        self.changed.send_replace(());
        Ok(())
    }

    pub async fn answers(
        &self,
        app: &Shared,
        identity: &RunIdentity,
        scope: &InteractionScope,
        keys: &[&str],
    ) -> Result<Vec<Answer>> {
        let group = digest(identity.run_id.as_str(), scope);
        let time_left = std::time::Duration::try_from(scope.deadline - OffsetDateTime::now_utc())
            .unwrap_or_default();
        let expiry = tokio::time::sleep(time_left);
        tokio::pin!(expiry);
        let mut changed = self.changed.subscribe();
        loop {
            require(scope.lease.is_current(), Code::CONFLICT)?;
            let answers = self
                .entries
                .lock()
                .unwrap()
                .values()
                .filter_map(|entry| {
                    if entry.group != group
                        || !entry.valid(scope)
                        || !keys.contains(&entry.key.as_str())
                    {
                        return None;
                    }
                    let input = entry.answer.as_ref()?;
                    let response = match input.action {
                        InteractionAction::Accept => AnswerKind::Accept(input.content.clone()),
                        InteractionAction::Decline => AnswerKind::Decline,
                        InteractionAction::Cancel => AnswerKind::Cancel,
                    };
                    Some(Answer {
                        key: entry.key.clone(),
                        response,
                    })
                })
                .collect::<Vec<_>>();
            if !answers.is_empty() {
                return Ok(answers);
            }
            tokio::select! {
                () = app.stop.cancelled() => return Err(fail(Code::CONFLICT)),
                () = &mut expiry => return Ok(keys.iter().map(|key| Answer { key: (*key).to_owned(), response: AnswerKind::Expired }).collect()),
                ready = changed.changed() => { ready?; },
            }
        }
    }

    pub fn answer_is_current(
        &self,
        identity: &RunIdentity,
        scope: &InteractionScope,
        answer: &Answer,
    ) -> bool {
        let group = digest(identity.run_id.as_str(), scope);
        self.entries.lock().unwrap().values().any(|entry| {
            entry.group == group
                && entry.key == answer.key
                && entry.valid(scope)
                && if matches!(answer.response, AnswerKind::Expired) {
                    entry.answer.is_none() && OffsetDateTime::now_utc() >= scope.deadline
                } else {
                    entry.answer.is_some()
                }
        })
    }

    pub fn clear_run(&self, run: &str) {
        self.entries.lock().unwrap().retain(|_, entry| {
            entry.run != run
                || (entry.scope.task.is_some()
                    && entry.scope.lease.execution().is_some()
                    && entry.scope.lease.is_current())
        });
        self.changed.send_replace(());
    }

    async fn respond(
        &self,
        app: &Shared,
        thread: String,
        id: String,
        response: InteractionResponse,
    ) -> Result<()> {
        let _gate = self.gate.lock().await;
        let entry = self
            .entries
            .lock()
            .unwrap()
            .get(&id)
            .cloned()
            .ok_or_else(|| fail(Code::NOT_FOUND))?;
        require(
            entry.thread == thread
                && entry.answer.is_none()
                && entry.scope.lease.is_current()
                && entry.scope.deadline > OffsetDateTime::now_utc(),
            Code::CONFLICT,
        )?;
        if matches!(response.action, InteractionAction::Accept)
            && entry.presentation["prompt"]["kind"] == "form"
        {
            let validator = jsonschema::options()
                .offline()
                .build(&entry.presentation["prompt"]["schema"])
                .context("MCP form schema")?;
            require(
                response.content.as_ref().is_some_and(|value| {
                    serde_json::to_vec(value).is_ok_and(|b| b.len() <= 8192)
                        && validator.is_valid(value)
                }),
                Code::UNPROCESSABLE_ENTITY,
            )?;
        } else {
            require(response.content.is_none(), Code::UNPROCESSABLE_ENTITY)?;
        }
        let id_for_db = id.clone();
        let hub = app.hub.clone();
        app.db.publish(move |tx| {
            require(entry.scope.lease.is_current() && entry.scope.deadline > OffsetDateTime::now_utc(), Code::CONFLICT)?;
            let retained = retained_owner(tx, &thread, &entry.run, &entry.scope)?;
            let active = active_owner(tx, &thread, &entry.run)?;
            require(tx.execute("DELETE FROM pending_interactions WHERE interaction_id=? AND thread_id=? AND run_id=? AND (execution_id=? OR (execution_id IS NULL AND ?))",
                params![id_for_db,thread,entry.run,retained,active])? == 1, Code::CONFLICT)?;
            Ok((thread.clone(), focus(tx, &thread, None)?))
        }, move |(thread, update)| {
            if let Some(update) = update { hub.focus(thread, update.clone()); }
        }).await?;
        let mut entries = self.entries.lock().unwrap();
        entries
            .get_mut(&id)
            .ok_or_else(|| fail(Code::CONFLICT))?
            .answer = Some(response);
        self.changed.send_replace(());
        Ok(())
    }
}

fn digest(run: &str, scope: &InteractionScope) -> String {
    checkpoint::hash(
        json!([run, scope.binding, scope.operation, scope.task, scope.round])
            .to_string()
            .as_bytes(),
    )
}

fn active_owner(db: &Connection, thread: &str, run: &str) -> Result<bool> {
    Ok(db.query_row(
        "SELECT EXISTS(SELECT 1 FROM runs WHERE run_id=? AND thread_id=? AND ended_at IS NULL)",
        params![run, thread],
        |r| r.get(0),
    )?)
}

fn retained_owner<'a>(
    db: &Connection,
    thread: &str,
    run: &str,
    scope: &'a InteractionScope,
) -> Result<Option<&'a str>> {
    let (Some(execution), Some(task)) = (scope.lease.execution(), scope.task.as_deref()) else {
        return Ok(None);
    };
    let exists: bool = db.query_row("SELECT EXISTS(SELECT 1 FROM retained_executions
        WHERE execution_id=?1 AND thread_id=?2 AND origin_run_id=?3 AND kind='mcp_task' AND status='running'
        AND json_extract(target_json,'$.task.task_id')=?4 AND json_extract(target_json,'$.task.binding')=json(?5)
        AND json_extract(target_json,'$.association.operation')=json_extract(?6,'$'))",
        params![execution.as_str(),thread,run,task,serde_json::to_string(&scope.binding)?,serde_json::to_string(&scope.operation)?], |r| r.get(0))?;
    Ok(exists.then_some(execution.as_str()))
}

pub fn pending(db: &Connection, thread: &str) -> Result<Vec<Value>> {
    let mut query = db.prepare(
        "SELECT json_set(metadata_json, '$.run_id', p.run_id) FROM pending_interactions p WHERE p.thread_id=? AND (p.execution_id IS NULL OR EXISTS(
            SELECT 1 FROM retained_executions e WHERE e.execution_id=p.execution_id AND e.status='running')) ORDER BY p.interaction_id",
    )?;
    let rows = query.query_map([thread], |r| r.get::<_, String>(0))?;
    rows.map(|row| Ok(serde_json::from_str(&row?)?)).collect()
}

pub fn focus(db: &Connection, thread: &str, run: Option<&str>) -> Result<Option<Value>> {
    let current = db.query_row("SELECT r.run_id,r.status,r.approval_revision,r.latest_cut_id,r.pending_approvals_json FROM runs r JOIN threads t USING(thread_id)
        WHERE r.thread_id=? AND ((?2 IS NOT NULL AND r.run_id=?2) OR
            (?2 IS NULL AND (r.ended_at IS NULL OR r.run_id=t.last_completed_run_id)))
        ORDER BY r.ended_at IS NULL DESC LIMIT 1",
        params![thread,run], |r| Ok((r.get::<_,String>(0)?,r.get::<_,String>(1)?,r.get::<_,u64>(2)?,r.get::<_,Option<String>>(3)?,r.get::<_,Option<String>>(4)?))).optional()?;
    if let Some((run, status, revision, cut, approvals)) = current {
        let approvals: Value = serde_json::from_str(approvals.as_deref().unwrap_or("[]"))?;
        Ok(Some(
            json!({"op":"focus.approval_state","run_id":run,"status":status,"approval_revision":revision,
            "latest_cut_id":cut,"pending_approvals":approvals,"pending_interactions":pending(db, thread)?}),
        ))
    } else {
        Ok(None)
    }
}

pub async fn respond(
    State(app): State<Shared>,
    Path((thread, id)): Path<(String, String)>,
    headers: HeaderMap,
    Json(input): Json<InteractionResponse>,
) -> ApiResult<Code> {
    let reserved = crate::runs::reserved_run(&headers)?;
    let key = thread.clone();
    let interaction = id.clone();
    let root: Option<String> = app.db.read(move |db| {
        crate::threads::find_visible(db, &key)?;
        Ok(db.query_row("SELECT json_extract(r.goal_json,'$.prompt_run_id') FROM pending_interactions p
            JOIN runs r ON r.run_id=p.run_id WHERE p.thread_id=? AND p.interaction_id=? AND r.ended_at IS NULL
            AND json_extract(r.goal_json,'$.status') IN ('running','waiting')",
            [&key, &interaction], |r| r.get(0)).optional()?.flatten())
    }).await?;
    require(
        root.is_none_or(|root| {
            reserved.as_deref() == Some(&root) && app.hub.owns_goal(&thread, &root)
        }),
        Code::CONFLICT,
    )?;
    let state = app.clone();
    app.tasks
        .spawn(async move { state.interactions.respond(&state, thread, id, input).await })
        .await
        .context("MCP interaction response")??;
    Ok(Code::NO_CONTENT)
}

pub(super) fn refused(_: anyhow::Error) -> SafeFailure {
    super::binding_denied()
}
