use super::{
    Code, FIELDS, OCC_FIELDS, Schedule, ScheduleInput, ScheduleOccurrence, Shared, changed, claim,
    dispatch, find, next, occurrence, occurrence_row, params, put, row, threads, timestamp,
};
use crate::http::ApiResult;
use axum::{
    Json, Router,
    extract::{Path, State},
    routing::{get, post},
};
use owlagent_protocol::automation::{SchedulePreview, ScheduleUpdate};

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

pub(super) async fn list(State(app): State<Shared>) -> ApiResult<Json<Vec<Schedule>>> {
    Ok(Json(app.db.read(|db| Ok(db.prepare(&format!("SELECT {FIELDS} FROM schedules WHERE delete_requested_at IS NULL ORDER BY created_at DESC,schedule_id LIMIT 500"))?
        .query_map([],row)?.collect::<rusqlite::Result<_>>()?)).await?))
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
    let state = app.clone();
    let claim = app
        .db
        .publish(
            move |db| claim(db, find(db, &id)?, true, timestamp()),
            move |c| changed(&state, &c.schedule.schedule_id),
        )
        .await?;
    let receipt = claim.occurrence.clone();
    let state = app.clone();
    app.tasks.spawn(async move {
        if let Err(e) = dispatch(&state, claim).await {
            eprintln!("owlagent: schedule dispatch accounting: {e}");
        }
    });
    Ok((Code::ACCEPTED, Json(receipt)))
}

async fn occurrences(
    State(app): State<Shared>,
    Path(id): Path<String>,
) -> ApiResult<Json<Vec<ScheduleOccurrence>>> {
    Ok(Json(app.db.read(move|db| {
        find(db,&id)?;
        Ok(db.prepare(&format!("SELECT {OCC_FIELDS} FROM schedule_runs WHERE schedule_id=? ORDER BY created_at DESC,occurrence_id DESC LIMIT 500"))?.query_map([id],occurrence_row)?.collect::<rusqlite::Result<_>>()?)
    }).await?))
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
