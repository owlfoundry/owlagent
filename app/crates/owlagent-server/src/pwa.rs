use crate::http::Shared;
use axum::{
    Router,
    extract::State,
    http::{HeaderMap, HeaderValue, header},
    response::IntoResponse,
    routing::get,
};

pub(crate) fn routes() -> Router<Shared> {
    Router::new()
        .route("/", get(shell))
        .route("/inbox", get(shell))
        .route("/bot", get(shell))
        .route("/control", get(shell))
        .route(
            "/control.js",
            get(async || {
                (
                    [(
                        header::CONTENT_TYPE,
                        "application/javascript; charset=utf-8",
                    )],
                    include_str!("../web/control.js"),
                )
            }),
        )
        .route(
            "/extensions.js",
            get(async || {
                (
                    [(
                        header::CONTENT_TYPE,
                        "application/javascript; charset=utf-8",
                    )],
                    include_str!("../web/extensions.js"),
                )
            }),
        )
        .route("/threads/{id}", get(shell))
        .route(
            "/pwa.js",
            get(async || {
                (
                    [(
                        header::CONTENT_TYPE,
                        "application/javascript; charset=utf-8",
                    )],
                    include_str!("../web/pwa.js"),
                )
            }),
        )
        .route(
            "/dictation-recorder.js",
            get(async || {
                (
                    [(
                        header::CONTENT_TYPE,
                        "application/javascript; charset=utf-8",
                    )],
                    include_str!("../web/dictation-recorder.js"),
                )
            }),
        )
        .route(
            "/sw.js",
            get(async || {
                (
                    [
                        (
                            header::CONTENT_TYPE,
                            "application/javascript; charset=utf-8",
                        ),
                        (header::CACHE_CONTROL, "no-cache"),
                        (
                            header::HeaderName::from_static("service-worker-allowed"),
                            "/",
                        ),
                    ],
                    include_str!("../web/sw.js"),
                )
            }),
        )
        .route(
            "/manifest.webmanifest",
            get(async || {
                (
                    [(header::CONTENT_TYPE, "application/manifest+json")],
                    include_str!("../web/manifest.webmanifest"),
                )
            }),
        )
        .route("/icons/icon-192.png", get(icon_192))
        .route("/apple-touch-icon.png", get(icon_192))
        .route(
            "/icons/icon-512.png",
            get(async || {
                (
                    [(header::CONTENT_TYPE, "image/png")],
                    include_bytes!("../web/icon-512.png").as_slice(),
                )
            }),
        )
}
async fn shell(State(app): State<Shared>, headers: HeaderMap) -> impl IntoResponse {
    let sandbox = app
        .mcp
        .apps
        .frame_origin(&app, &headers)
        .await
        .unwrap_or_default();
    let csp = HeaderValue::from_str(&format!(
        "{}; frame-src 'self' blob:{}",
        crate::http::WEB_CSP,
        if sandbox.is_empty() {
            String::new()
        } else {
            format!(" {sandbox}")
        }
    ))
    .unwrap_or_else(|_| HeaderValue::from_static(crate::http::WEB_CSP));
    (
        [(header::CONTENT_SECURITY_POLICY, csp)],
        axum::response::Html(include_str!("../web/index.html")),
    )
}
async fn icon_192() -> impl IntoResponse {
    (
        [(header::CONTENT_TYPE, "image/png")],
        include_bytes!("../web/icon-192.png").as_slice(),
    )
}
