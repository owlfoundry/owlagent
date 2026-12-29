use super::{Install, check, start};
use crate::{http::Shared, service};
use axum::{
    Json, Router,
    extract::{Path, Query, State},
    http::{HeaderMap, StatusCode, header},
    routing::get,
};
use owlagent_protocol::{
    RuntimeFile, StartUpdate, UpdateAccepted, UpdateCheck, UpdateSelection, UpdateStatus,
};
use uuid::Uuid;

pub(crate) struct Deployment {
    pub install: Install,
    pub runtime: RuntimeFile,
    pub generated_key: bool,
    admission: tokio::sync::Mutex<()>,
}

impl Deployment {
    pub fn new(install: Install, runtime: RuntimeFile, generated_key: bool) -> Self {
        Self {
            install,
            runtime,
            generated_key,
            admission: tokio::sync::Mutex::new(()),
        }
    }
}

async fn discover(
    State(app): State<Shared>,
    Query(selection): Query<UpdateSelection>,
) -> Result<Json<UpdateCheck>, StatusCode> {
    let deployment = app
        .deployment
        .as_ref()
        .ok_or(StatusCode::SERVICE_UNAVAILABLE)?;
    check(&deployment.install, &selection)
        .await
        .map(Json)
        .map_err(|_| StatusCode::BAD_GATEWAY)
}

async fn apply(
    State(app): State<Shared>,
    headers: HeaderMap,
    Json(input): Json<StartUpdate>,
) -> Result<(StatusCode, Json<UpdateAccepted>), StatusCode> {
    let deployment = app.deployment.as_ref().ok_or(StatusCode::FORBIDDEN)?;
    let origin = headers
        .get(header::ORIGIN)
        .and_then(|origin| origin.to_str().ok());
    let host = headers
        .get(header::HOST)
        .and_then(|host| host.to_str().ok());
    if !input.confirm
        || !app.config.borrow().origins.is_empty()
        || origin != Some(deployment.runtime.url.as_str())
        || host.is_none_or(|host| deployment.runtime.url != format!("http://{host}"))
        || headers
            .get("x-owlagent-csrf")
            .is_none_or(|header| header != "1")
        || headers
            .keys()
            .any(|header| header == "forwarded" || header.as_str().starts_with("x-forwarded-"))
        || service::external(&deployment.install, Some(&deployment.runtime))
        || service::owned_binary(&deployment.install).is_err()
    {
        return Err(StatusCode::FORBIDDEN);
    }
    let _admission = deployment
        .admission
        .try_lock()
        .map_err(|_| StatusCode::CONFLICT)?;
    if input.expected_instance_id != app.status.instance_id
        || app.runs.count() != 0
        || deployment
            .install
            .active()
            .map_err(|_| StatusCode::SERVICE_UNAVAILABLE)?
            .is_some()
    {
        return Err(StatusCode::CONFLICT);
    }
    let response = start(
        &deployment.install,
        &input.selection,
        Some(&input.expected_instance_id),
    )
    .await
    .map_err(|_| StatusCode::SERVICE_UNAVAILABLE)?;
    Ok((StatusCode::ACCEPTED, Json(response)))
}

async fn status(
    State(app): State<Shared>,
    Path(id): Path<Uuid>,
) -> Result<Json<UpdateStatus>, StatusCode> {
    app.deployment
        .as_ref()
        .ok_or(StatusCode::NOT_FOUND)?
        .install
        .journal_status(id)
        .map_err(|_| StatusCode::SERVICE_UNAVAILABLE)?
        .map(Json)
        .ok_or(StatusCode::NOT_FOUND)
}

pub(crate) fn routes() -> Router<Shared> {
    Router::new()
        .route("/update", get(discover).post(apply))
        .route("/update/{txn_id}", get(status))
}
