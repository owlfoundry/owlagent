//! Public shell only. The API routers retain their separate authorization layers.
use crate::http::Shared;
use axum::{
    Router,
    body::{Body, Bytes},
    extract::{OriginalUri, State},
    http::{HeaderMap, StatusCode as Code, header},
    response::Response,
    routing::get,
};
use flate2::{Compression, write::GzEncoder};
use rust_embed::RustEmbed;
use std::{
    borrow::Cow,
    io::{self, Read},
};

include!(concat!(env!("OUT_DIR"), "/webui.rs"));

pub(crate) fn routes() -> Router<Shared> {
    Router::new().fallback(get(asset))
}

fn encoding(headers: &HeaderMap, compressed: bool) -> Result<&'static str, Code> {
    let mut values = [None; 4];
    for field in headers.get_all(header::ACCEPT_ENCODING) {
        for part in field.to_str().unwrap_or_default().split(',') {
            let mut parts = part.trim().split(';');
            let name = parts.next().unwrap_or_default().trim();
            let Some(index) = ["br", "gzip", "identity", "*"]
                .iter()
                .position(|s| name.eq_ignore_ascii_case(s))
            else {
                continue;
            };
            let quality = parts.next().map_or(1.0, |q| {
                q.trim()
                    .split_once('=')
                    .filter(|(name, _)| name.eq_ignore_ascii_case("q"))
                    .and_then(|(_, s)| s.parse::<f32>().ok())
                    .filter(|v| (0.0..=1.0).contains(v))
                    .unwrap_or(0.0)
            });
            values[index] = Some(quality);
        }
    }
    let wildcard = values[3].unwrap_or(0.0);
    let identity = values[2].unwrap_or(if values[3] == Some(0.0) { 0.0 } else { 1.0 });
    let br = values[0].unwrap_or(wildcard);
    let gzip = values[1].unwrap_or(wildcard);
    if compressed && br > 0.0 && br >= gzip && br >= values[2].unwrap_or_default() {
        Ok("br")
    } else if compressed && gzip > 0.0 && gzip >= values[2].unwrap_or_default() {
        Ok("gzip")
    } else if identity > 0.0 {
        Ok("identity")
    } else {
        Err(Code::NOT_ACCEPTABLE)
    }
}

#[test]
fn encoding_weights_ignore_parameter_case() {
    let mut headers = HeaderMap::new();
    headers.insert(
        header::ACCEPT_ENCODING,
        "br;Q=0.7, gzip;q=0.4, identity;Q=0".parse().unwrap(),
    );
    assert_eq!(encoding(&headers, true), Ok("br"));
    assert_eq!(encoding(&headers, false), Err(Code::NOT_ACCEPTABLE));
}

fn decode(input: &[u8], gzip: bool) -> io::Result<Vec<u8>> {
    let mut reader = brotli_decompressor::Decompressor::new(input, 4096);
    if gzip {
        let mut encoder = GzEncoder::new(Vec::new(), Compression::fast());
        io::copy(&mut reader, &mut encoder)?;
        encoder.finish()
    } else {
        let mut bytes = Vec::new();
        reader.read_to_end(&mut bytes)?;
        Ok(bytes)
    }
}

async fn asset(
    State(app): State<Shared>,
    OriginalUri(uri): OriginalUri,
    headers: HeaderMap,
) -> Result<Response, Code> {
    let path = uri.path().strip_prefix('/').ok_or(Code::NOT_FOUND)?;
    let path = match path {
        "apple-touch-icon.png" | "favicon.ico" => "icons/icon-192.png",
        "sw.js" | "manifest.webmanifest" | "dictation-recorder.js" | "index.html" => path,
        _ if path.starts_with("assets/") || path.starts_with("icons/") => path,
        _ if matches!(path.split('/').next(), Some("api" | "assets" | "icons"))
            || path.contains('.') =>
        {
            return Err(Code::NOT_FOUND);
        }
        _ => "index.html",
    };
    let mime = match path.rsplit_once('.').map(|(_, ext)| ext) {
        Some("png") => "image/png",
        Some("js") => "text/javascript; charset=utf-8",
        Some("css") => "text/css; charset=utf-8",
        Some("webmanifest") => "application/manifest+json",
        Some("html") => "text/html; charset=utf-8",
        _ => return Err(Code::NOT_FOUND),
    };
    let compressed = mime != "image/png";
    let name = if compressed {
        format!("{path}.br")
    } else {
        path.to_owned()
    };
    let file = WebUi::get(&name).ok_or(Code::NOT_FOUND)?;
    let coding = encoding(&headers, compressed)?;
    let tag = format!("W/\"{}\"", hex::encode(file.metadata.sha256_hash()));
    let fresh = headers.get_all(header::IF_NONE_MATCH).iter().any(|v| {
        v.to_str()
            .unwrap_or_default()
            .split(',')
            .map(str::trim)
            .any(|v| v == "*" || v.trim_start_matches("W/") == &tag[2..])
    });
    let mut response = Response::builder()
        .header(header::CONTENT_TYPE, mime)
        .header(header::ETAG, tag)
        .header(header::VARY, "Accept-Encoding")
        .header(
            header::CACHE_CONTROL,
            if path.starts_with("assets/") {
                "public, max-age=31536000, immutable"
            } else {
                "no-cache"
            },
        );
    if coding != "identity" {
        response = response.header(header::CONTENT_ENCODING, coding);
    }
    if path == "sw.js" {
        response = response.header("service-worker-allowed", "/");
    }
    if path == "index.html" {
        let sandbox = if uri.path().starts_with("/share/") {
            None
        } else {
            app.mcp.apps.frame_origin(&app, &headers).await
        };
        let csp = format!(
            "{}; frame-src 'self' blob: {}",
            crate::http::WEB_CSP,
            sandbox.unwrap_or_default()
        );
        response = response.header(header::CONTENT_SECURITY_POLICY, csp.trim_end());
    }
    if fresh {
        return response
            .status(Code::NOT_MODIFIED)
            .body(Body::empty())
            .map_err(|_| Code::INTERNAL_SERVER_ERROR);
    }
    let bytes = if compressed && coding != "br" {
        Bytes::from(decode(&file.data, coding == "gzip").map_err(|_| Code::INTERNAL_SERVER_ERROR)?)
    } else {
        match file.data {
            Cow::Borrowed(data) => Bytes::from_static(data),
            Cow::Owned(data) => Bytes::from(data),
        }
    };
    response
        .body(Body::from(bytes))
        .map_err(|_| Code::INTERNAL_SERVER_ERROR)
}
