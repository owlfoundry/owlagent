use std::{
    io::{BufRead, BufReader, Read, Write},
    net::{SocketAddr, TcpListener, TcpStream},
    thread,
    time::Duration,
};

use owlagent_core::{ModelCostQuote, PricingDecline, evaluate_cost};
use tokio::sync::oneshot;

use super::*;
use crate::tests::{amount, feed, served};

const SOURCE: &str = r#"[{"id":"mirror","models":[{"id":"sample","match":{"equals":"sample"},"prices":{"input_mtok":1,"output_mtok":0}}]}]"#;

#[test]
fn source_rebuild_repairs_missing_keys_and_tiers_but_preserves_masks_and_overlay() {
    let mut updater = PriceUpdater::new(CompileOptions::default()).unwrap();
    let fresh = |variants: &str| {
        feed(
            "openai",
            "gpt-5.3-codex",
            r#"{"input_mtok":9,"output_mtok":0}"#,
            variants,
        )
    };
    let initial = updater.snapshot();
    let base = served("openai", "gpt-5.3-codex");
    let aliased = served("openai", "gpt-5-3-codex");
    let unchanged_model = served("openai", "gpt-5.3");
    let mut priority = base.clone();
    priority.service_tier = Some(ServiceTier::new("priority"));
    let old_priority = amount(&initial.catalog, &priority);
    let first = updater
        .apply_source(fresh("").as_bytes(), DataFormat::V2)
        .unwrap();
    assert_eq!(amount(&first.catalog, &priority), old_priority);
    assert_eq!(
        amount(&first.catalog, &aliased),
        amount(&first.catalog, &base)
    );
    assert_eq!(
        amount(&first.catalog, &unchanged_model),
        amount(&initial.catalog, &unchanged_model)
    );
    assert_eq!(amount(&first.catalog, &base), "9".parse().unwrap());
    let equivalent = fresh("").replace("9,", "9.0e0,");
    let same = updater
        .apply_source(equivalent.as_bytes(), DataFormat::V2)
        .unwrap();
    assert!(Arc::ptr_eq(&first, &same));

    let masked = updater
        .apply_source(
            fresh(r#"[{"when":{"service_tier":"priority"},"prices":{"web_searches_kcount":1}}]"#)
                .as_bytes(),
            DataFormat::V2,
        )
        .unwrap();
    assert!(matches!(
        evaluate_cost(&masked.catalog, &priority),
        ModelCostQuote::Declined {
            reason: PricingDecline::UnknownTier,
            ..
        }
    ));
    assert!(
        updater
            .source_diagnostics()
            .iter()
            .any(|d| d.service_tier.as_deref() == Some("priority"))
    );
    let unknown_fee = fresh("").replace(
        "\"output_mtok\":0",
        "\"output_mtok\":0,\"web_searches_kcount\":10",
    );
    let both = format!(
        "[{},{}]",
        &unknown_fee[1..unknown_fee.len() - 1],
        &SOURCE[1..SOURCE.len() - 1]
    );
    let full_mask = updater
        .apply_source(both.as_bytes(), DataFormat::V2)
        .unwrap();
    assert!(matches!(
        evaluate_cost(&full_mask.catalog, &base),
        ModelCostQuote::Declined {
            reason: PricingDecline::NoRuleFamily,
            ..
        }
    ));

    assert!(matches!(
        evaluate_cost(&full_mask.catalog, &aliased),
        ModelCostQuote::Declined {
            reason: PricingDecline::NoRuleFamily,
            ..
        }
    ));

    let with_ttl = fresh("").replace(
        "\"output_mtok\":0",
        "\"output_mtok\":0,\"cache_write_1h_mtok\":100",
    );
    let with_ttl = updater
        .apply_source(with_ttl.as_bytes(), DataFormat::V2)
        .unwrap();
    assert_eq!(amount(&with_ttl.catalog, &priority), old_priority);
    for (count, reason) in [
        (Some(1), PricingDecline::UnpricedUsage),
        (None, PricingDecline::UnknownCount),
    ] {
        priority.usage.cache_write_tokens = count;
        assert!(
            matches!(evaluate_cost(&with_ttl.catalog, &priority), ModelCostQuote::Declined { reason: actual, .. } if actual == reason)
        );
    }
}

#[test]
fn host_overlay_can_replace_or_remove_whole_keys() {
    let mut updater = PriceUpdater::new(CompileOptions::default()).unwrap();
    let fresh = |amount| {
        feed(
            "openai",
            "gpt-5.3-codex",
            &format!(r#"{{"input_mtok":{amount},"output_mtok":0}}"#),
            "",
        )
    };
    let base = served("openai", "gpt-5.3-codex");
    let mut priority = base.clone();
    priority.service_tier = Some(ServiceTier::new("priority"));
    let initial = updater.snapshot();
    let old_priority = amount(&initial.catalog, &priority);
    let mut overlay = PriceOverlay::default();
    let key = PriceKey::new(&base.provider, &base.model);
    let override_source = fresh(11);
    let host = crate::compile(
        override_source.as_bytes(),
        DataFormat::V2,
        &CompileOptions::default(),
    )
    .unwrap();
    overlay
        .set(key.clone(), host.catalog.rules().to_vec())
        .unwrap();
    let overlaid = updater.set_overlay(overlay.clone());
    assert_eq!(amount(&overlaid.catalog, &base), "11".parse().unwrap());
    assert!(matches!(
        evaluate_cost(&overlaid.catalog, &priority),
        ModelCostQuote::Declined {
            reason: PricingDecline::UnknownTier,
            ..
        }
    ));
    updater
        .apply_source(fresh(9).as_bytes(), DataFormat::V2)
        .unwrap();
    assert_eq!(
        amount(&updater.snapshot().catalog, &base),
        "11".parse().unwrap()
    );
    assert_eq!(amount(&initial.catalog, &priority), old_priority);

    overlay.set(key.clone(), Vec::new()).unwrap();
    assert!(matches!(
        evaluate_cost(&updater.set_overlay(overlay.clone()).catalog, &base),
        ModelCostQuote::Declined {
            reason: PricingDecline::NoRuleFamily,
            ..
        }
    ));
    overlay.clear(&key);
    assert_eq!(
        amount(&updater.set_overlay(overlay).catalog, &priority),
        old_priority
    );
}

#[test]
fn concurrent_readers_observe_whole_snapshots() {
    let mut updater = PriceUpdater::new(CompileOptions::default()).unwrap();
    let reader = updater.handle();
    let initial = reader.snapshot();
    let barrier = std::sync::Barrier::new(2);
    thread::scope(|scope| {
        scope.spawn(|| {
            barrier.wait();
            for _ in 0..512 {
                let current = reader.snapshot();
                assert_eq!(current.catalog.revision(), current.revision);
                assert_eq!(
                    current.source_revision.is_none(),
                    current.revision == initial.revision
                );
                thread::yield_now();
            }
        });
        barrier.wait();
        let accepted = updater
            .apply_source(SOURCE.as_bytes(), DataFormat::V2)
            .unwrap();
        assert!(Arc::ptr_eq(&accepted, &reader.snapshot()));
        assert!(!Arc::ptr_eq(&initial, &accepted));
    });
}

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

#[tokio::test]
async fn http_keeps_the_last_valid_etag_and_snapshot_across_bad_responses() {
    let ok = |etag: &'static str| -> Reply {
        Box::new(move |stream| fixed(stream, "200 OK", etag, SOURCE))
    };
    let (addr, server) = loopback(vec![
        ok("ETag: \"v1\"\r\n"),
        Box::new(|s| fixed(s, "304 Not Modified", "ETag: W/\"v1\"\r\n", "")),
        Box::new(|s| fixed(s, "200 OK", "ETag: \"bad\"\r\n", "not JSON")),
        Box::new(|s| fixed(s, "302 Found", "Location: /unexpected\r\n", "")),
        Box::new(|s| {
            write!(
                s,
                "HTTP/1.1 200 OK\r\nConnection: close\r\nContent-Length: {}\r\n\r\n",
                http::MAX_BODY + 1
            )
            .unwrap();
        }),
        Box::new(|s| {
            s.write_all(
                b"HTTP/1.1 200 OK\r\nConnection: close\r\nTransfer-Encoding: chunked\r\n\r\n",
            )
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
        }),
        ok("ETag: \"v2\"\r\n"),
        Box::new(|s| fixed(s, "304 Not Modified", "", "")),
        Box::new(|s| fixed(s, "304 Not Modified", "", "")),
    ]);
    let source = HttpPriceSource::loopback(addr, DataFormat::V2);
    let mut updater = PriceUpdater::new(CompileOptions::default()).unwrap();
    let initial = updater.snapshot();
    let valid = updater.refresh(&source).await.unwrap();
    assert_ne!(initial.revision, valid.revision);
    assert!(Arc::ptr_eq(
        &valid,
        &updater.refresh(&source).await.unwrap()
    ));
    assert!(matches!(
        updater.refresh(&source).await,
        Err(RefreshError::Compile(_))
    ));
    assert!(matches!(
        updater.refresh(&source).await,
        Err(RefreshError::Status(reqwest::StatusCode::FOUND))
    ));
    for _ in 0..2 {
        assert!(matches!(
            updater.refresh(&source).await,
            Err(RefreshError::TooLarge)
        ));
    }
    assert!(Arc::ptr_eq(&valid, &updater.snapshot()));
    assert!(Arc::ptr_eq(
        &valid,
        &updater.refresh(&source).await.unwrap()
    ));
    assert!(Arc::ptr_eq(
        &valid,
        &updater.refresh(&source).await.unwrap()
    ));
    let different_format = HttpPriceSource::loopback(addr, DataFormat::V1);
    assert!(matches!(
        updater.refresh(&different_format).await,
        Err(RefreshError::UnmatchedValidator)
    ));
    let requests = server.join().unwrap();
    assert!(!requests[0].contains("if-none-match:"));
    assert!(
        requests[1..=6]
            .iter()
            .all(|r| r.contains("if-none-match: \"v1\""))
    );
    assert!(requests[7].contains("if-none-match: \"v2\""));
    assert!(!requests[8].contains("if-none-match:"));
    assert!(
        requests
            .iter()
            .all(|r| r.starts_with("get /prices http/1.1\r\n")
                && r.contains("accept-encoding: identity")
                && !r.contains("authorization:")
                && !r.contains("cookie:"))
    );
}

#[tokio::test]
async fn cancellation_drops_an_inflight_body_without_committing_its_validator() {
    let (body_started, ready) = oneshot::channel();
    let (addr, server) = loopback(vec![
        Box::new(|s| fixed(s, "200 OK", "ETag: \"stable\"\r\n", SOURCE)),
        Box::new(move |s| {
            s.write_all(b"HTTP/1.1 200 OK\r\nETag: \"cancelled\"\r\nContent-Length: 8\r\nConnection: close\r\n\r\n[").unwrap();
            body_started.send(()).unwrap();
            // Keep the response incomplete until the HTTP client drops it.
            let _ = s.read(&mut [0]);
        }),
        Box::new(|s| fixed(s, "304 Not Modified", "", "")),
    ]);
    let source = HttpPriceSource::loopback(addr, DataFormat::V2);
    let mut updater = PriceUpdater::new(CompileOptions::default()).unwrap();
    let valid = updater.refresh(&source).await.unwrap();
    tokio::select! {
        biased;
        response = updater.refresh(&source) => panic!("refresh unexpectedly completed: {response:?}"),
        ready = ready => ready.unwrap(),
    }
    assert!(Arc::ptr_eq(&valid, &updater.snapshot()));
    assert!(Arc::ptr_eq(
        &valid,
        &updater.refresh(&source).await.unwrap()
    ));
    let requests = server.join().unwrap();
    assert!(
        requests[1..]
            .iter()
            .all(|request| request.contains("if-none-match: \"stable\""))
    );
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
            HttpPriceSource::new(url, DataFormat::V2),
            Err(RefreshError::InvalidUrl)
        ));
    }
}

#[test]
fn standard_aliases_use_the_live_base_for_canonical_and_bundled_names() {
    let mut updater = PriceUpdater::new(CompileOptions::default()).unwrap();
    let initial = updater.snapshot();
    let mut request = served("openai", "gpt-5.3-codex");
    request.service_tier = Some(ServiceTier::new("priority"));
    let priority = amount(&initial.catalog, &request);
    for (format, variants) in [
        (DataFormat::V1, ""),
        (
            DataFormat::V2,
            r#"[{"when":{"service_tier":"default"},"prices":{}}]"#,
        ),
        (DataFormat::V2, ""),
    ] {
        let live = feed(
            "openai",
            "gpt-5.3-codex",
            r#"{"input_mtok":9,"output_mtok":0}"#,
            variants,
        );
        let snapshot = updater.apply_source(live.as_bytes(), format).unwrap();
        for model in ["gpt-5.3-codex", "gpt-5-3-codex"] {
            let mut request = served("openai", model);
            for tier in [None, Some("default"), Some("standard"), Some("on_demand")] {
                request.service_tier = tier.map(ServiceTier::new);
                assert_eq!(amount(&snapshot.catalog, &request), "9".parse().unwrap());
            }
            request.service_tier = Some(ServiceTier::new("priority"));
            assert_eq!(amount(&snapshot.catalog, &request), priority);
        }
    }
}

#[test]
fn live_standard_alias_and_mask_have_precedence_over_bundled_cards() {
    let mut updater = PriceUpdater::new(CompileOptions::default()).unwrap();
    let fixture = feed(
        "mirror",
        "sample",
        r#"{"input_mtok":1,"output_mtok":0}"#,
        r#"[
        {"when":{"service_tier":"default"},"prices":{"web_searches_kcount":1}},
        {"when":{"service_tier":"standard"},"prices":{"input_mtok":4}}
    ]"#,
    );
    updater.bundled = compile::source(
        fixture.as_bytes(),
        DataFormat::V2,
        &updater.options,
        &mut Budget::default(),
    )
    .unwrap();
    let live = |variants| {
        feed(
            "mirror",
            "sample",
            r#"{"input_mtok":9,"output_mtok":0}"#,
            variants,
        )
    };
    let mut request = served("mirror", "sample");
    let snapshot = updater
        .apply_source(live("").as_bytes(), DataFormat::V1)
        .unwrap();
    request.service_tier = Some(ServiceTier::new("default"));
    assert_eq!(amount(&snapshot.catalog, &request), "9".parse().unwrap());
    request.service_tier = Some(ServiceTier::new("standard"));
    assert_eq!(amount(&snapshot.catalog, &request), "4".parse().unwrap());

    let snapshot = updater
        .apply_source(
            live(
                r#"[
        {"when":{"service_tier":"default"},"prices":{"web_searches_kcount":2}},
        {"when":{"service_tier":"standard"},"prices":{}}
    ]"#,
            )
            .as_bytes(),
            DataFormat::V2,
        )
        .unwrap();
    assert_eq!(amount(&snapshot.catalog, &request), "9".parse().unwrap());
    request.service_tier = Some(ServiceTier::new("default"));
    assert!(matches!(
        evaluate_cost(&snapshot.catalog, &request),
        ModelCostQuote::Declined {
            reason: PricingDecline::NoBand,
            ..
        }
    ));
}

#[tokio::test]
async fn expansion_failure_retains_the_published_arc_and_http_validator() {
    let expanded = crate::tests::expanding_aliases(170);
    assert!(expanded.len() < http::MAX_BODY);
    let mut updater = PriceUpdater::new(CompileOptions::default()).unwrap();
    // The aliases alone fit. The candidate is rejected before materializing the expanded rules.
    compile::source(
        expanded.as_bytes(),
        DataFormat::V2,
        &updater.options,
        &mut Budget::default(),
    )
    .unwrap();
    let (addr, server) = loopback(vec![
        Box::new(|s| fixed(s, "200 OK", "ETag: \"stable\"\r\n", SOURCE)),
        Box::new(move |s| fixed(s, "200 OK", "ETag: \"expanded\"\r\n", &expanded)),
        Box::new(|s| fixed(s, "304 Not Modified", "", "")),
    ]);
    let source = HttpPriceSource::loopback(addr, DataFormat::V2);
    let valid = updater.refresh(&source).await.unwrap();
    assert!(matches!(
        updater.refresh(&source).await,
        Err(RefreshError::Compile(CompileError::ExpansionLimit))
    ));
    assert!(Arc::ptr_eq(&valid, &updater.snapshot()));
    assert!(Arc::ptr_eq(
        &valid,
        &updater.refresh(&source).await.unwrap()
    ));
    let requests = server.join().unwrap();
    assert!(
        requests[1..]
            .iter()
            .all(|request| request.contains("if-none-match: \"stable\""))
    );
}
