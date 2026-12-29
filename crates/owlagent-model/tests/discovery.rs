mod common;
use common::wire::{Action, Observed, Segment, Wire};
use owlagent_core::PrivateNetworkAccess;
use owlagent_model::{
    ApiProvider, ConnectionError, ProbeOptions, discover_models, probe_connection,
};
use serde_json::json;

const KEY: &str = "probe-key-sentinel";
fn local(wire: &Wire, prefix: &str) -> ProbeOptions {
    ProbeOptions {
        base_url: Some(wire.http(prefix)),
        allow_loopback_cleartext: true,
        private_network_access: PrivateNetworkAccess::AllowLocal,
    }
}
#[tokio::test]
async fn api_key_catalog_routes_and_openrouter_key_probe() {
    for (provider, prefix) in [
        (ApiProvider::OpenAi, "/v1"),
        (ApiProvider::OpenAiCompatible, "/gateway/v1"),
        (ApiProvider::Anthropic, "/v1"),
        (ApiProvider::Google, "/v1beta"),
        (ApiProvider::OpenRouter, "/api/v1"),
    ] {
        let doc = match provider {
            ApiProvider::Google => json!({"models":[{"name":"models/demo","displayName":"Demo"}]}),
            ApiProvider::OpenRouter => json!({"data":[{"id":"demo","name":"Demo"}]}),
            _ => json!({"data":[{"id":"demo","display_name":"Demo"}]}),
        };
        let probe = if provider == ApiProvider::OpenRouter {
            json!({"data":{"label":"test"}})
        } else {
            doc.clone()
        };
        let wire = Wire::new([
            Action::json_error(200, &probe),
            Action::json_error(200, &doc),
        ])
        .await;
        let opts = local(&wire, prefix);
        probe_connection(provider, KEY, &opts).await.unwrap();
        let models = discover_models(provider, KEY, &opts).await.unwrap();
        assert_eq!(models[0].display_name.as_deref(), Some("Demo"));
        assert_eq!(
            models[0].id,
            if provider == ApiProvider::Google {
                "models/demo"
            } else {
                "demo"
            }
        );
        for (i, observed) in wire.traffic().iter().enumerate() {
            let Observed::Http(req) = observed else {
                panic!()
            };
            let path = if provider == ApiProvider::OpenRouter && i == 0 {
                "key"
            } else {
                "models"
            };
            assert_eq!(req.line, format!("GET {prefix}/{path} HTTP/1.1"));
            if provider == ApiProvider::Google {
                assert_eq!(req.headers["x-goog-api-key"], [KEY]);
                assert!(!req.headers.contains_key("authorization"));
            } else {
                assert_eq!(req.headers["authorization"], [format!("Bearer {KEY}")]);
            }
            if provider == ApiProvider::Anthropic {
                assert_eq!(req.headers["x-api-key"], [KEY]);
                assert_eq!(req.headers["anthropic-version"], ["2023-06-01"]);
            }
        }
    }
}
#[tokio::test]
async fn probes_bound_network_body_and_redirects_without_echoing_errors() {
    let sink = Wire::new([]).await;
    let wire = Wire::new([
        Action::Http {
            status: 307,
            headers: vec![("location".into(), sink.http("/sink"))],
            chunks: vec![],
        },
        Action::Http {
            status: 200,
            headers: vec![],
            chunks: vec![Segment::Data(vec![b' '; 4 * 1024 * 1024]), "x".into()],
        },
        Action::json_error(401, &json!({"error":KEY})),
    ])
    .await;
    let mut opts = local(&wire, "/v1");
    opts.private_network_access = PrivateNetworkAccess::Deny;
    assert_eq!(
        probe_connection(ApiProvider::OpenAi, KEY, &opts).await,
        Err(ConnectionError::Invalid)
    );
    assert_eq!(wire.accepts(), 0);
    opts.private_network_access = PrivateNetworkAccess::AllowLocal;
    for error in [
        ConnectionError::Rejected,
        ConnectionError::TooLarge,
        ConnectionError::Rejected,
    ] {
        let actual = probe_connection(ApiProvider::OpenAi, KEY, &opts)
            .await
            .unwrap_err();
        assert_eq!(actual, error);
        assert!(!format!("{actual:?} {actual}").contains(KEY));
    }
    assert_eq!(sink.accepts(), 0);
}
#[tokio::test]
async fn probe_deadline_includes_reading_the_last_byte() {
    let (_tx, rx) = tokio::sync::oneshot::channel();
    let wire = Wire::new([Action::Http {
        status: 200,
        headers: vec![],
        chunks: vec!["{".into(), Segment::Pause(rx)],
    }])
    .await;
    let opts = local(&wire, "/v1");
    let task = tokio::spawn(async move { probe_connection(ApiProvider::OpenAi, KEY, &opts).await });
    wire.wait_for(1).await;
    tokio::time::pause();
    tokio::time::advance(std::time::Duration::from_secs(11)).await;
    assert_eq!(task.await.unwrap(), Err(ConnectionError::Timeout));
}
