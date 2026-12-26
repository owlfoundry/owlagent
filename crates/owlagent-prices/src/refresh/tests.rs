use std::{
    io::{BufRead, BufReader, Read, Write},
    net::{SocketAddr, TcpListener, TcpStream},
    thread,
};

use tokio::sync::oneshot;

use super::*;
use crate::{
    PriceKey,
    tests::{estimate, served, v3_feed},
};

fn fixed(stream: &mut TcpStream, status: &str, headers: &str, body: &str) {
    write!(
        stream,
        "HTTP/1.1 {status}\r\nConnection: close\r\n{headers}Content-Length: {}\r\n\r\n{body}",
        body.len()
    )
    .unwrap();
}

type Reply = Box<dyn FnOnce(&mut TcpStream) + Send>;

fn loopback(replies: Vec<Reply>) -> (SocketAddr, thread::JoinHandle<Vec<String>>) {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    let join = thread::spawn(move || {
        let mut requests = Vec::new();
        for reply in replies {
            let (mut stream, _) = listener.accept().unwrap();
            stream
                .set_read_timeout(Some(Duration::from_secs(5)))
                .unwrap();
            stream
                .set_write_timeout(Some(Duration::from_secs(5)))
                .unwrap();
            let mut request = Vec::new();
            let mut reader = BufReader::new(&mut stream);
            loop {
                let size = reader.read_until(b'\n', &mut request).unwrap();
                assert_ne!(size, 0);
                if request.ends_with(b"\r\n\r\n") {
                    break;
                }
            }
            requests.push(String::from_utf8(request).unwrap().to_ascii_lowercase());
            reply(&mut stream);
        }
        requests
    });
    (addr, join)
}

fn oversized_chunked_response(s: &mut TcpStream) {
    s.write_all(b"HTTP/1.1 200 OK\r\nConnection: close\r\nTransfer-Encoding: chunked\r\n\r\n")
        .unwrap();
    let chunk = [b' '; 16_384];
    for _ in 0..=http::MAX_BODY / chunk.len() {
        if write!(s, "{:x}\r\n", chunk.len())
            .and_then(|()| s.write_all(&chunk))
            .and_then(|()| s.write_all(b"\r\n"))
            .is_err()
        {
            return;
        }
    }
    let _ = s.write_all(b"0\r\n\r\n");
}

fn reply(status: &'static str, headers: &'static str, body: String) -> Reply {
    Box::new(move |s| fixed(s, status, headers, &body))
}

fn price_body(rate: u32, etag: &'static str) -> Reply {
    reply("200 OK", etag, v3_feed(rate))
}

fn unchanged() -> Reply {
    reply("304 Not Modified", "ETag: W/\"v1\"\r\n", String::new())
}

async fn advance(by: Duration) {
    // Use virtual time for the cache, real time for the loopback HTTP transport.
    tokio::time::pause();
    tokio::time::advance(by).await;
    tokio::time::resume();
}

#[tokio::test]
async fn hourly_ttl_coalesces_concurrent_refresh_and_revalidates_without_revision_change() {
    let (addr, server) = loopback(vec![
        price_body(2, "ETag: \"v1\"\r\n"),
        unchanged(),
        price_body(4, "ETag: \"v2\"\r\n"),
    ]);
    let cache = PriceCache::builder()
        .source(HttpPriceSource::loopback(addr))
        .open()
        .await
        .unwrap();
    let handle = cache.handle();
    let bundle = handle.current();
    assert_eq!(bundle.source_kind, PriceSourceKind::Bundled);
    let first = cache.refresh_if_due().await.unwrap();
    assert_eq!(first.source_kind, PriceSourceKind::Remote);
    assert_eq!(
        estimate(first.catalog.as_ref(), &served("fixture", "model")),
        "2".parse().unwrap()
    );
    advance(
        DEFAULT_REFRESH_TTL
            .checked_sub(Duration::from_secs(1))
            .unwrap(),
    )
    .await;
    assert!(Arc::ptr_eq(&first, &cache.refresh_if_due().await.unwrap()));
    advance(Duration::from_secs(1)).await;
    let mut tasks = tokio::task::JoinSet::new();
    for _ in 0..16 {
        let cache = cache.clone();
        tasks.spawn(async move { cache.refresh_if_due().await.unwrap() });
    }
    while let Some(next) = tasks.join_next().await {
        assert!(Arc::ptr_eq(&first, &next.unwrap()));
    }
    advance(
        DEFAULT_REFRESH_TTL
            .checked_sub(Duration::from_secs(1))
            .unwrap(),
    )
    .await;
    assert!(Arc::ptr_eq(&first, &cache.refresh_if_due().await.unwrap()));
    advance(Duration::from_secs(1)).await;
    let second = cache.refresh_if_due().await.unwrap();
    assert_ne!(first.revision, second.revision);
    assert!(Arc::ptr_eq(&second, &handle.current()));
    assert_eq!(
        estimate(second.catalog.as_ref(), &served("fixture", "model")),
        "4".parse().unwrap()
    );
    let requests = server.join().unwrap();
    assert_eq!(requests.len(), 3);
    assert!(!requests[0].contains("if-none-match:"));
    assert!(
        requests[1..]
            .iter()
            .all(|r| r.contains("if-none-match: \"v1\""))
    );
    assert!(
        requests
            .iter()
            .all(|r| r.contains("accept-encoding: identity")
                && r.contains("user-agent: owlagent-prices/")
                && !r.contains("authorization:")
                && !r.contains("cookie:"))
    );
}

#[tokio::test]
async fn disk_restart_reuses_fresh_body_and_validator_and_ignores_corruption() {
    let (addr, server) = loopback(vec![
        price_body(2, "ETag: \"v1\"\r\n"),
        unchanged(),
        price_body(4, "ETag: \"v2\"\r\n"),
    ]);
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("prices.cache");
    let open = || {
        PriceCache::builder()
            .source(HttpPriceSource::loopback(addr))
            .disk(path.clone())
            .open()
    };
    let cache = open().await.unwrap();
    assert!(
        matches!(cache.disk_load_error(), Some(RefreshError::Disk(err)) if err.kind() == std::io::ErrorKind::NotFound)
    );
    let first = cache.refresh_if_due().await.unwrap();
    let first_bytes = std::fs::read(&path).unwrap();
    drop(cache);
    let restored = open().await.unwrap();
    assert!(restored.disk_load_error().is_none());
    let disk = restored.refresh_if_due().await.unwrap();
    assert_eq!(disk.source_kind, PriceSourceKind::Disk);
    assert_eq!(disk.revision, first.revision);
    assert!(Arc::ptr_eq(&disk, &restored.force_refresh().await.unwrap()));
    let revalidated_bytes = std::fs::read(&path).unwrap();
    assert_eq!(
        first_bytes.splitn(2, |byte| *byte == b'\n').nth(1),
        revalidated_bytes.splitn(2, |byte| *byte == b'\n').nth(1)
    );
    let changed = restored.force_refresh().await.unwrap();
    assert_ne!(changed.revision, first.revision);
    assert_eq!(std::fs::read_dir(dir.path()).unwrap().count(), 1);
    assert_eq!(open().await.unwrap().current().revision, changed.revision);
    let requests = server.join().unwrap();
    assert!(
        requests[1..]
            .iter()
            .all(|r| r.contains("if-none-match: \"v1\""))
    );
    let mut corrupt = std::fs::read(&path).unwrap();
    let index = corrupt.iter().rposition(|b| *b == b'4').unwrap();
    corrupt[index] = b'5';
    std::fs::write(&path, corrupt).unwrap();
    let fallback = open().await.unwrap();
    assert_eq!(fallback.current().source_kind, PriceSourceKind::Bundled);
    assert!(fallback.disk_load_error().is_some());
}

#[tokio::test]
async fn failed_refreshes_enter_backoff_and_retain_snapshot_and_etag() {
    let (addr, server) = loopback(vec![
        price_body(2, "ETag: \"v1\"\r\n"),
        reply(
            "503 Service Unavailable",
            "ETag: \"bad\"\r\n",
            String::new(),
        ),
        reply("200 OK", "ETag: \"bad\"\r\n", "{bad".into()),
        Box::new(oversized_chunked_response),
        unchanged(),
    ]);
    let cache = PriceCache::builder()
        .source(HttpPriceSource::loopback(addr))
        .open()
        .await
        .unwrap();
    let good = cache.refresh_if_due().await.unwrap();
    advance(DEFAULT_REFRESH_TTL).await;
    for idx in 0..3 {
        let err = cache.refresh_if_due().await.unwrap_err();
        assert!(matches!(
            (idx, err),
            (
                0,
                RefreshError::Status(reqwest::StatusCode::SERVICE_UNAVAILABLE)
            ) | (1, RefreshError::Price(_))
                | (2, RefreshError::TooLarge)
        ));
        assert!(Arc::ptr_eq(&cache.current(), &good));
        advance(
            DEFAULT_ERROR_BACKOFF
                .checked_sub(Duration::from_secs(1))
                .unwrap(),
        )
        .await;
        assert!(Arc::ptr_eq(&cache.refresh_if_due().await.unwrap(), &good));
        advance(Duration::from_secs(1)).await;
    }
    assert!(Arc::ptr_eq(&cache.refresh_if_due().await.unwrap(), &good));
    assert!(
        server.join().unwrap()[1..]
            .iter()
            .all(|r| r.contains("if-none-match: \"v1\""))
    );
}

#[tokio::test]
async fn http_guards_reject_unsolicited_validators_redirects_and_encoded_bodies() {
    let (addr, server) = loopback(vec![
        unchanged(),
        price_body(2, "ETag: \"v1\"\r\n"),
        reply("304 Not Modified", "ETag: \"other\"\r\n", String::new()),
        reply("200 OK", "ETag: invalid\r\n", v3_feed(3)),
        reply("200 OK", "Content-Encoding: gzip\r\n", String::new()),
        reply("302 Found", "Location: /unexpected\r\n", String::new()),
        Box::new(|s| {
            write!(
                s,
                "HTTP/1.1 200 OK\r\nConnection: close\r\nContent-Length: {}\r\n\r\n",
                http::MAX_BODY + 1
            )
            .unwrap();
        }),
        unchanged(),
    ]);
    let cache = PriceCache::builder()
        .source(HttpPriceSource::loopback(addr))
        .open()
        .await
        .unwrap();
    assert!(matches!(
        cache.force_refresh().await,
        Err(RefreshError::UnmatchedValidator)
    ));
    let valid = cache.force_refresh().await.unwrap();
    assert!(matches!(
        cache.force_refresh().await,
        Err(RefreshError::UnmatchedValidator)
    ));
    assert!(matches!(
        cache.force_refresh().await,
        Err(RefreshError::InvalidEtag)
    ));
    assert!(matches!(
        cache.force_refresh().await,
        Err(RefreshError::ContentEncoding)
    ));
    assert!(matches!(
        cache.force_refresh().await,
        Err(RefreshError::Status(reqwest::StatusCode::FOUND))
    ));
    assert!(matches!(
        cache.force_refresh().await,
        Err(RefreshError::TooLarge)
    ));
    assert!(Arc::ptr_eq(&cache.force_refresh().await.unwrap(), &valid));
    let requests = server.join().unwrap();
    assert!(
        requests
            .iter()
            .all(|r| r.starts_with("get /prices http/1.1\r\n"))
    );
    assert!(!requests[0].contains("if-none-match"));
    assert!(
        requests[2..]
            .iter()
            .all(|r| r.contains("if-none-match: \"v1\""))
    );
}

#[tokio::test]
async fn cancellation_and_concurrent_overlay_preserve_last_good_state() {
    let (body_started, ready) = oneshot::channel();
    let (addr, server) = loopback(vec![
        price_body(2, "ETag: \"v1\"\r\n"),
        Box::new(move |s| {
            s.write_all(b"HTTP/1.1 200 OK\r\nETag: \"cancelled\"\r\nContent-Length: 8\r\nConnection: close\r\n\r\n[").unwrap();
            body_started.send(()).unwrap();
            let _ = s.read(&mut [0]);
        }),
        price_body(4, "ETag: \"v2\"\r\n"),
    ]);
    let cache = PriceCache::builder()
        .source(HttpPriceSource::loopback(addr))
        .open()
        .await
        .unwrap();
    let valid = cache.force_refresh().await.unwrap();
    let mut overlay = PriceOverlay::default();
    let key = PriceKey::new("fixture", "model");
    let masked = tokio::select! {
        biased;
        response = cache.force_refresh() => panic!("refresh unexpectedly completed: {response:?}"),
        ready = ready => {
            ready.unwrap();
            overlay.set(key, vec![]).unwrap();
            cache.set_overlay(overlay)
        },
    };
    assert_ne!(valid.revision, masked.revision);
    assert!(Arc::ptr_eq(&masked, &cache.current()));
    let updated = cache.force_refresh().await.unwrap();
    assert_ne!(updated.revision, masked.revision);
    assert!(matches!(
        updated.catalog.evaluate(&served("fixture", "model")),
        owlagent_core::ModelCostQuote::Declined {
            reason: owlagent_core::PricingDecline::NoRuleFamily,
            ..
        }
    ));
    assert!(
        server.join().unwrap()[1..]
            .iter()
            .all(|r| r.contains("if-none-match: \"v1\""))
    );
    let cancel = CancellationToken::new();
    cancel.cancel();
    cache.run_until(cancel).await;
}

#[test]
fn public_mirror_urls_cannot_embed_credentials_or_use_plain_http() {
    for url in [
        "http://127.0.0.1/prices",
        "https://token@mirror.test/prices",
        "https://@mirror.test/prices",
        "https://mirror.test/?token=secret",
        "https://mirror.test/#fragment",
    ] {
        assert!(matches!(
            HttpPriceSource::new(url),
            Err(RefreshError::InvalidUrl)
        ));
    }
}

#[tokio::test]
async fn coalesced_callers_observe_the_shared_error_then_backoff_reuses_old_snapshot() {
    let (addr, server) = loopback(vec![reply("503 Service Unavailable", "", String::new())]);
    let cache = PriceCache::builder()
        .source(HttpPriceSource::loopback(addr))
        .open()
        .await
        .unwrap();
    let old = cache.current();
    let (a, b, c) = tokio::join!(
        cache.force_refresh(),
        cache.force_refresh(),
        cache.refresh_if_due()
    );
    for result in [a, b, c] {
        assert!(matches!(
            result,
            Err(RefreshError::Status(
                reqwest::StatusCode::SERVICE_UNAVAILABLE
            ))
        ));
    }
    assert!(Arc::ptr_eq(&old, &cache.refresh_if_due().await.unwrap()));
    assert_eq!(server.join().unwrap().len(), 1);
}

#[tokio::test]
async fn scheduled_refresh_recomputes_its_deadline_when_force_refresh_clears_backoff() {
    let (third_request, observed) = oneshot::channel();
    let (addr, server) = loopback(vec![
        reply("503 Service Unavailable", "", String::new()),
        price_body(2, "ETag: \"v1\"\r\n"),
        Box::new(move |s| {
            fixed(s, "304 Not Modified", "", "");
            third_request.send(()).unwrap();
        }),
    ]);
    let ttl = Duration::from_secs(2);
    let cache = PriceCache::builder()
        .source(HttpPriceSource::loopback(addr))
        .ttl(ttl)
        .open()
        .await
        .unwrap();
    assert!(cache.force_refresh().await.is_err());
    let cancel = CancellationToken::new();
    let scheduler = tokio::spawn({
        let cache = cache.clone();
        let cancel = cancel.clone();
        async move { cache.run_until(cancel).await }
    });
    tokio::task::yield_now().await;
    let current = cache.force_refresh().await.unwrap();
    advance(ttl).await;
    tokio::time::timeout(Duration::from_secs(2), observed)
        .await
        .unwrap()
        .unwrap();
    assert!(Arc::ptr_eq(&current, &cache.current()));
    cancel.cancel();
    scheduler.await.unwrap();
    assert_eq!(server.join().unwrap().len(), 3);
}
