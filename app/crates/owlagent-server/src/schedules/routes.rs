use super::{
    Code, Schedule, ScheduleInput, ScheduleOccurrence, Shared, changed, claim, dispatch, find,
    next, occurrence, occurrence_page, owner_page, params, put, threads, timestamp,
};
use crate::http::ApiResult;
use axum::{
    Json, Router,
    extract::{Path, Query, State},
    routing::{get, post},
};
use owlagent_protocol::automation::{
    ScheduleListQuery, SchedulePage, SchedulePreview, ScheduleRunPage, ScheduleRunQuery,
    ScheduleUpdate,
};

pub(crate) fn routes() -> Router<Shared> {
    Router::new()
        .route("/schedules", get(list).post(create))
        .route("/schedules/preview", post(preview))
        .route("/schedules/{id}", get(get_one).put(update).delete(delete))
        .route("/schedules/{id}/run", post(run_now))
        .route("/schedules/{id}/occurrences", get(occurrences))
        .route("/schedules/{id}/occurrences/{occ}", get(get_occurrence))
        .route("/schedules/{id}/occurrences/{occ}/read", post(mark_read))
}

async fn list(
    State(app): State<Shared>,
    Query(query): Query<ScheduleListQuery>,
) -> ApiResult<Json<SchedulePage>> {
    Ok(Json(app.db.read(move |db| owner_page(db, &query)).await?))
}

async fn create(
    State(app): State<Shared>,
    Json(input): Json<ScheduleInput>,
) -> ApiResult<(Code, Json<Schedule>)> {
    Ok((
        Code::CREATED,
        Json(put(&app, threads::new_id("sch"), None, input, None).await?),
    ))
}

async fn preview(Json(input): Json<SchedulePreview>) -> ApiResult<Json<Vec<i64>>> {
    let mut out = Vec::new();
    let mut after = input.after.unwrap_or_else(timestamp);
    for _ in 0..5 {
        let Some(at) = next(&input.rule, after)? else {
            break;
        };
        out.push(at);
        after = at;
    }
    Ok(Json(out))
}

async fn get_one(State(app): State<Shared>, Path(id): Path<String>) -> ApiResult<Json<Schedule>> {
    Ok(Json(app.db.read(move |db| find(db, &id)).await?))
}

async fn update(
    State(app): State<Shared>,
    Path(id): Path<String>,
    Json(input): Json<ScheduleUpdate>,
) -> ApiResult<Json<Schedule>> {
    Ok(Json(
        put(&app, id, Some(input.version), input.schedule, None).await?,
    ))
}

async fn delete(State(app): State<Shared>, Path(id): Path<String>) -> ApiResult<Code> {
    let notify = app.clone();
    app.db.publish(move|db|{
        find(db,&id)?;
        let now=timestamp();
        db.execute("UPDATE schedules SET enabled=0,delete_requested_at=?2,updated_at=?2 WHERE schedule_id=?1",params![id,now])?;
        Ok(id)
    },move|id|changed(&notify,id)).await?;
    Ok(Code::NO_CONTENT)
}

async fn run_now(
    State(app): State<Shared>,
    Path(id): Path<String>,
) -> ApiResult<(Code, Json<ScheduleOccurrence>)> {
    let (send, receive) = tokio::sync::oneshot::channel();
    let state = app.clone();
    app.tasks.spawn(async move {
        let notify = state.clone();
        let result = state
            .db
            .publish(
                move |db| claim(db, find(db, &id)?, true, timestamp()),
                move |c| changed(&notify, &c.schedule.schedule_id),
            )
            .await;
        match result {
            Ok(claim) => {
                let _ = send.send(Ok(claim.occurrence.clone()));
                if let Err(e) = dispatch(&state, claim).await {
                    eprintln!("owlagent: schedule dispatch accounting: {e}");
                }
            }
            Err(e) => {
                let _ = send.send(Err(e));
            }
        }
    });
    Ok((
        Code::ACCEPTED,
        Json(receive.await.map_err(anyhow::Error::from)??),
    ))
}

async fn occurrences(
    State(app): State<Shared>,
    Path(id): Path<String>,
    Query(query): Query<ScheduleRunQuery>,
) -> ApiResult<Json<ScheduleRunPage>> {
    Ok(Json(
        app.db
            .read(move |db| occurrence_page(db, &id, &query))
            .await?,
    ))
}

async fn get_occurrence(
    State(app): State<Shared>,
    Path((id, occ)): Path<(String, String)>,
) -> ApiResult<Json<ScheduleOccurrence>> {
    Ok(Json(
        app.db.read(move |db| occurrence(db, &id, &occ)).await?,
    ))
}

async fn mark_read(
    State(app): State<Shared>,
    Path((id, occ)): Path<(String, String)>,
) -> ApiResult<Json<ScheduleOccurrence>> {
    let state = app.clone();
    Ok(Json(
        app.db
            .publish(
                move |db| {
                    db.execute(
                        "UPDATE schedule_runs SET unread=0 WHERE schedule_id=? AND occurrence_id=?",
                        params![id, occ],
                    )?;
                    occurrence(db, &id, &occ)
                },
                move |o| state.hub.invalidate("schedule", &o.schedule_id),
            )
            .await?,
    ))
}

#[tokio::test]
async fn dropping_run_now_while_the_writer_is_blocked_does_not_drop_dispatch() {
    use crate::tests::{Server, data};
    use serde_json::json;
    let dir = tempfile::tempdir().unwrap();
    let (server, app) = Server::inspected(dir.path()).await;
    let schedule = data(server.post(
        "schedules",
        &json!({
            "name":"Detached", "prompt":"Check status", "enabled":false,
            "target":{"mode":"new_thread"}, "rule":{"kind":"interval","seconds":3600}
        }),
    ))
    .await;
    let id = schedule["schedule_id"].as_str().unwrap().to_owned();
    let (entered, blocked) = tokio::sync::oneshot::channel();
    let (release, hold) = std::sync::mpsc::channel();
    let db = app.db.clone();
    let writer = tokio::spawn(async move {
        db.write(move |_| {
            entered.send(()).unwrap();
            hold.recv_timeout(std::time::Duration::from_secs(30))?;
            Ok(())
        })
        .await
        .unwrap();
    });
    blocked.await.unwrap();
    let mut handler = Box::pin(run_now(State(app.clone()), Path(id.clone())));
    assert!(futures_util::poll!(&mut handler).is_pending());
    drop(handler);
    release.send(()).unwrap();
    writer.await.unwrap();

    tokio::time::timeout(std::time::Duration::from_secs(30), async {
        loop {
            let id = id.clone();
            if app.db.read(move |db| {
                Ok(db.query_row("SELECT EXISTS(SELECT 1 FROM schedule_runs o JOIN threads t
                    ON t.schedule_occurrence_id=o.occurrence_id WHERE o.schedule_id=? AND o.ended_at IS NOT NULL)",
                    [id], |r|r.get::<_,bool>(0))?)
            }).await.unwrap() { break; }
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
    }).await.expect("detached claim should create its thread and settle");
    drop(app);
    server.stop().await;
}
