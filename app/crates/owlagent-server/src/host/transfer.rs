//! Process-scoped capability URLs. The Owner guard still applies to every use.
use super::{AuthorizedHostRoots, fs_error, revision};
use crate::http::{ApiError, ApiResult, Shared, fail, require};
use anyhow::{Context, Result};
use axum::{
    Json, Router,
    body::{Body, Bytes},
    extract::{Path, State},
    http::{HeaderMap, HeaderValue, Method, StatusCode as Code, header},
    response::{IntoResponse, Response},
    routing::{get, post},
};
use base64::{Engine as _, engine::general_purpose::URL_SAFE_NO_PAD};
use futures_util::{StreamExt, stream};
use owlagent_protocol::host::{HostPath, HostRevision, HostUpload, TransferUrl};
use ring::hmac;
use serde::{Deserialize, Serialize};
use std::{
    io::{self, Read, Seek},
    path::{Path as FsPath, PathBuf},
    time::Duration,
};
use tokio::io::{AsyncReadExt, AsyncSeekExt, AsyncWriteExt};
use uuid::Uuid;

const MAX_UPLOAD: u64 = 64 * 1024 * 1024;
const CHUNK: u64 = 256 * 1024;
const BASIC_TTL: u16 = 300;
const MEDIA_TTL: u16 = 1800;
const UPLOAD_TTL: u16 = 120;
const MAX_TOKEN: usize = 8192;

pub(super) fn routes() -> Router<Shared> {
    Router::new()
        .route("/host/files/download", post(offer_download))
        .route("/host/files/upload", post(offer_upload))
        .route("/transfer/{token}", get(download).put(upload))
}

#[derive(Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
enum Claim {
    Download {
        path: PathBuf,
        revision: String,
    },
    Upload {
        path: PathBuf,
        expected_revision: Option<String>,
        jti: Uuid,
    },
}

#[derive(Serialize, Deserialize)]
struct Token {
    expires: u64,
    claim: Claim,
}

#[derive(Clone, Copy)]
pub(crate) struct TransferHeaders {
    pdf: bool,
}

impl TransferHeaders {
    pub(crate) fn apply(self, headers: &mut HeaderMap) {
        let csp = if self.pdf {
            headers.insert(
                header::X_FRAME_OPTIONS,
                HeaderValue::from_static("SAMEORIGIN"),
            );
            "sandbox; default-src 'none'; object-src 'self'; frame-ancestors 'self'"
        } else {
            "sandbox; default-src 'none'"
        };
        headers.insert(
            header::CONTENT_SECURITY_POLICY,
            HeaderValue::from_static(csp),
        );
        headers.insert(
            header::REFERRER_POLICY,
            HeaderValue::from_static("no-referrer"),
        );
    }
}

fn now(app: &Shared) -> u64 {
    app.host.transfer_epoch.elapsed().as_secs()
}

fn issue(app: &Shared, claim: Claim, ttl: u16) -> Result<Json<TransferUrl>> {
    let bytes = serde_json::to_vec(&Token {
        expires: now(app) + u64::from(ttl),
        claim,
    })?;
    let signature = hmac::sign(&app.host.signing, &bytes);
    let token = format!(
        "{}.{}",
        URL_SAFE_NO_PAD.encode(bytes),
        URL_SAFE_NO_PAD.encode(signature.as_ref())
    );
    require(token.len() <= MAX_TOKEN, Code::BAD_REQUEST)?;
    Ok(Json(TransferUrl {
        url: format!("/api/v1/transfer/{token}"),
        expires_in: ttl,
    }))
}

fn verify(app: &Shared, raw: &str) -> Result<Token> {
    let denied = || fail(Code::FORBIDDEN);
    require(raw.len() <= MAX_TOKEN, Code::FORBIDDEN)?;
    let (raw, mac) = raw.split_once('.').ok_or_else(denied)?;
    let bytes = URL_SAFE_NO_PAD.decode(raw).map_err(|_| denied())?;
    let mac = URL_SAFE_NO_PAD.decode(mac).map_err(|_| denied())?;
    hmac::verify(&app.host.signing, &bytes, &mac).map_err(|_| denied())?;
    let token: Token = serde_json::from_slice(&bytes).map_err(|_| denied())?;
    require(now(app) < token.expires, Code::FORBIDDEN)?;
    Ok(token)
}

async fn offer_download(
    State(app): State<Shared>,
    Json(input): Json<HostPath>,
) -> ApiResult<Json<TransferUrl>> {
    let roots = AuthorizedHostRoots::load(&app).await?;
    let (path, rev, ttl) = tokio::task::spawn_blocking(move || -> Result<_> {
        let path = roots.resolve(FsPath::new(&input.path))?;
        let (mut file, rev) = roots.open(&path)?;
        let ttl = if inline_type(&mut file, &path)?
            .is_some_and(|m| m.starts_with("audio/") || m.starts_with("video/"))
        {
            MEDIA_TTL
        } else {
            BASIC_TTL
        };
        Ok((path, rev, ttl))
    })
    .await
    .context("prepare download")??;
    Ok(issue(
        &app,
        Claim::Download {
            path,
            revision: rev,
        },
        ttl,
    )?)
}

async fn offer_upload(
    State(app): State<Shared>,
    Json(input): Json<HostUpload>,
) -> ApiResult<Json<TransferUrl>> {
    let roots = AuthorizedHostRoots::load(&app).await?;
    let (path, expected_revision) = tokio::task::spawn_blocking(move || -> Result<_> {
        let path = roots.destination(FsPath::new(&input.path))?;
        roots.require_revision(&path, input.expected_revision.as_deref())?;
        Ok((path, input.expected_revision))
    })
    .await
    .context("prepare upload")??;
    Ok(issue(
        &app,
        Claim::Upload {
            path,
            expected_revision,
            jti: Uuid::new_v4(),
        },
        UPLOAD_TTL,
    )?)
}

fn inline_type(file: &mut std::fs::File, path: &FsPath) -> io::Result<Option<&'static str>> {
    let mut prefix = Vec::with_capacity(16);
    file.take(16).read_to_end(&mut prefix)?;
    file.rewind()?;
    let extension = path
        .extension()
        .and_then(|s| s.to_str())
        .unwrap_or_default()
        .to_ascii_lowercase();
    let format = match extension.as_str() {
        "pdf" if prefix.starts_with(b"%PDF-") => "application/pdf",
        "png" if prefix.starts_with(b"\x89PNG\r\n\x1a\n") => "image/png",
        "jpeg" | "jpg" if prefix.starts_with(b"\xff\xd8\xff") => "image/jpeg",
        "gif" if prefix.starts_with(b"GIF87a") || prefix.starts_with(b"GIF89a") => "image/gif",
        "webp" if prefix.starts_with(b"RIFF") && prefix.get(8..12) == Some(b"WEBP") => "image/webp",
        "wav" if prefix.starts_with(b"RIFF") && prefix.get(8..12) == Some(b"WAVE") => "audio/wav",
        "mp3" if prefix.starts_with(b"ID3") || prefix.starts_with(b"\xff\xfb") => "audio/mpeg",
        "flac" if prefix.starts_with(b"fLaC") => "audio/flac",
        "ogg" if prefix.starts_with(b"OggS") => "audio/ogg",
        "m4a" if prefix.get(4..8) == Some(b"ftyp") => "audio/mp4",
        "mp4" if prefix.get(4..8) == Some(b"ftyp") => "video/mp4",
        "webm" if prefix.starts_with(b"\x1a\x45\xdf\xa3") => "video/webm",
        _ => return Ok(None),
    };
    Ok(Some(format))
}

fn range(headers: &HeaderMap, len: u64) -> Result<(Code, u64, u64)> {
    let mut ranges = headers.get_all(header::RANGE).iter();
    let Some(raw) = ranges.next() else {
        return Ok((Code::OK, 0, len));
    };
    let invalid = || fail(Code::RANGE_NOT_SATISFIABLE);
    ensure_range(ranges.next().is_none() && len > 0)?;
    let (first, last) = raw
        .to_str()
        .ok()
        .and_then(|s| s.strip_prefix("bytes="))
        .and_then(|s| s.split_once('-'))
        .ok_or_else(invalid)?;
    let (start, end) = if first.is_empty() {
        let suffix = last.parse::<u64>().map_err(|_| invalid())?;
        (len.saturating_sub(suffix), len)
    } else {
        let start = first.parse::<u64>().map_err(|_| invalid())?;
        let end = if last.is_empty() {
            len
        } else {
            last.parse::<u64>()
                .map_err(|_| invalid())?
                .saturating_add(1)
                .min(len)
        };
        (start, end)
    };
    ensure_range(start < end)?;
    Ok((Code::PARTIAL_CONTENT, start, end))
}

fn ensure_range(valid: bool) -> Result<()> {
    require(valid, Code::RANGE_NOT_SATISFIABLE)
}

async fn download(
    State(app): State<Shared>,
    Path(raw): Path<String>,
    method: Method,
    headers: HeaderMap,
) -> ApiResult<Response> {
    let Claim::Download {
        path,
        revision: expected,
    } = verify(&app, &raw)?.claim
    else {
        return Err(ApiError(Code::FORBIDDEN, None));
    };
    let roots = AuthorizedHostRoots::load(&app).await?;
    let (file, mime, len) = tokio::task::spawn_blocking(move || -> Result<_> {
        require(roots.resolve(&path)? == path, Code::CONFLICT)?;
        let (mut file, actual) = roots.open(&path)?;
        require(expected == actual, Code::CONFLICT)?;
        let format = inline_type(&mut file, &path).map_err(fs_error)?;
        let len = file.metadata().map_err(fs_error)?.len();
        Ok((
            Download {
                file: tokio::fs::File::from_std(file),
                path,
                expected,
                remaining: 0,
            },
            format,
            len,
        ))
    })
    .await
    .context("open download")??;
    let Ok((status, first, end)) = range(&headers, len) else {
        return Ok((
            Code::RANGE_NOT_SATISFIABLE,
            [(header::CONTENT_RANGE, format!("bytes */{len}"))],
        )
            .into_response());
    };
    let response = Response::builder()
        .status(status)
        .header(
            header::CONTENT_TYPE,
            mime.unwrap_or("application/octet-stream"),
        )
        .header(
            header::CONTENT_DISPOSITION,
            if mime.is_some() {
                "inline"
            } else {
                "attachment"
            },
        )
        .header(header::ACCEPT_RANGES, "bytes")
        .header(header::CONTENT_LENGTH, end - first);
    let response = if status == Code::PARTIAL_CONTENT {
        response.header(
            header::CONTENT_RANGE,
            format!("bytes {first}-{}/{len}", end - 1),
        )
    } else {
        response
    };
    let body = if method == Method::HEAD {
        Body::empty()
    } else {
        let mut download = file;
        download
            .file
            .seek(io::SeekFrom::Start(first))
            .await
            .map_err(fs_error)?;
        download.remaining = end - first;
        Body::from_stream(stream::try_unfold(download, Download::next))
    };
    let mut response = response.body(body).context("download headers")?;
    response.extensions_mut().insert(TransferHeaders {
        pdf: mime == Some("application/pdf"),
    });
    Ok(response)
}

struct Download {
    file: tokio::fs::File,
    path: PathBuf,
    expected: String,
    remaining: u64,
}

impl Download {
    async fn verify_snapshot(&self) -> io::Result<()> {
        let named = tokio::fs::symlink_metadata(&self.path).await?;
        let opened = self.file.metadata().await?;
        if named.is_symlink()
            || revision(&named) != self.expected
            || revision(&opened) != self.expected
            || tokio::fs::canonicalize(&self.path).await? != self.path
        {
            return Err(io::Error::other("download changed"));
        }
        Ok(())
    }

    async fn next(mut self) -> io::Result<Option<(Bytes, Self)>> {
        if self.remaining == 0 {
            return Ok(None);
        }
        self.verify_snapshot().await?;
        let count = self.remaining.min(CHUNK);
        let mut data = vec![0u8; usize::try_from(count).unwrap()];
        self.file.read_exact(&mut data).await?;
        self.verify_snapshot().await?;
        self.remaining -= count;
        Ok(Some((Bytes::from(data), self)))
    }
}

async fn upload(
    State(app): State<Shared>,
    Path(raw): Path<String>,
    body: Body,
) -> ApiResult<Json<HostRevision>> {
    let Token {
        expires,
        claim:
            Claim::Upload {
                path,
                expected_revision,
                jti,
            },
    } = verify(&app, &raw)?
    else {
        return Err(ApiError(Code::FORBIDDEN, None));
    };
    {
        let mut consumed = app.host.consumed.lock().unwrap();
        let time = now(&app);
        consumed.retain(|_, deadline| *deadline > time);
        require(!consumed.contains_key(&jti), Code::CONFLICT)?;
        require(consumed.len() < 4096, Code::TOO_MANY_REQUESTS)?;
        consumed.insert(jti, expires);
    }
    let roots = AuthorizedHostRoots::load(&app).await?;
    let (stage, file, path, expected_revision) =
        tokio::task::spawn_blocking(move || -> Result<_> {
            let target = roots.destination(&path)?;
            require(target == path, Code::CONFLICT)?;
            roots.require_revision(&target, expected_revision.as_deref())?;
            let stage = tempfile::Builder::new()
                .prefix(".tmp-")
                .tempfile_in(target.parent().context("destination parent")?)
                .map_err(fs_error)?;
            let file = tokio::fs::File::from_std(stage.reopen().map_err(fs_error)?);
            Ok((stage, file, path, expected_revision))
        })
        .await
        .context("stage upload")??;
    tokio::time::timeout(
        Duration::from_secs(expires.saturating_sub(now(&app))),
        receive(file, body),
    )
    .await
    .map_err(|_| fail(Code::REQUEST_TIMEOUT))??;
    let roots = AuthorizedHostRoots::load(&app).await?;
    let revision = tokio::task::spawn_blocking(move || -> Result<_> {
        let _lock = app.host.mutation.lock().unwrap();
        let existing = roots.checked_destination(&path, expected_revision.as_deref())?;
        super::preserve_host_mode(stage.as_file(), existing).map_err(fs_error)?;
        stage.as_file().sync_all().map_err(fs_error)?;
        roots.require_revision(&path, expected_revision.as_deref())?;
        if expected_revision.is_some() {
            stage.persist(&path).map_err(|e| fs_error(e.error))?;
        } else {
            stage.persist_noclobber(&path).map_err(|e| {
                if e.error.kind() == io::ErrorKind::AlreadyExists {
                    fail(Code::CONFLICT)
                } else {
                    fs_error(e.error)
                }
            })?;
        }
        Ok(roots.open(&path)?.1)
    })
    .await
    .context("publish upload")??;
    Ok(Json(HostRevision { revision }))
}

async fn receive(mut file: tokio::fs::File, body: Body) -> Result<()> {
    let mut stream = body.into_data_stream();
    let mut size = 0;
    while let Some(bytes) = stream.next().await {
        let bytes = bytes.map_err(|_| fail(Code::BAD_REQUEST))?;
        size += bytes.len() as u64;
        require(size <= MAX_UPLOAD, Code::PAYLOAD_TOO_LARGE)?;
        file.write_all(&bytes).await.map_err(fs_error)?;
    }
    file.flush().await.map_err(fs_error)?;
    Ok(())
}
