use super::*;
use base64::{Engine as _, engine::general_purpose::URL_SAFE_NO_PAD as B64};
use owlagent_model::oauth::{
    GrantDetails, LoginError, OAuthClient, chatgpt, codex, copilot, google_ai_plan as google, grok,
};
use reqwest::Url;
use ring::{
    digest,
    rand::SystemRandom,
    signature::{self, EcdsaKeyPair, KeyPair, UnparsedPublicKey},
};

fn client(wire: &Wire) -> OAuthClient {
    OAuthClient::loopback(([127, 0, 0, 1], wire.port()).into()).unwrap()
}
fn ok(doc: &Value) -> Action {
    Action::json_error(200, doc)
}
fn query(url: &Url, name: &str) -> String {
    url.query_pairs()
        .find(|(k, _)| k == name)
        .unwrap()
        .1
        .into_owned()
}
fn callback(url: &Url) -> String {
    format!(
        "{}?code=login-code&state={}",
        query(url, "redirect_uri"),
        query(url, "state")
    )
}
fn hashed(text: &str) -> String {
    B64.encode(digest::digest(&digest::SHA256, text.as_bytes()))
}
fn form(req: &HttpRequest) -> Url {
    Url::parse(&format!(
        "http://localhost/?{}",
        std::str::from_utf8(&req.body).unwrap()
    ))
    .unwrap()
}
fn pkce(url: &Url, req: &HttpRequest) {
    let form = form(req);
    assert_eq!(query(url, "code_challenge_method"), "S256");
    assert_eq!(
        query(url, "code_challenge"),
        hashed(&query(&form, "code_verifier"))
    );
    assert_eq!(query(url, "redirect_uri"), query(&form, "redirect_uri"));
    assert_eq!(query(&form, "code"), "login-code");
}
fn direct(claims: &Value) -> String {
    format!("e30.{}.sig", B64.encode(claims.to_string()))
}
fn codex_set() -> CredentialSet {
    codex::OpenAiCodexCredentials {
        access_token: ACCESS_OLD.into(),
        refresh_token: REFRESH_OLD.into(),
        account_id: "account".into(),
    }
    .into_set("host".into(), 1)
    .unwrap()
}
fn turn(value: &str) -> Action {
    Action::Http {
        status: 200,
        headers: vec![
            ("content-type".into(), "text/event-stream".into()),
            ("x-codex-turn-state".into(), value.into()),
        ],
        chunks: vec![sse(&completed())],
    }
}
fn chat_success() -> Action {
    Action::sse(vec![
        sse(
            &json!({"id":"chat_ok","choices":[{"index":0,"delta":{"content":"ok"},"finish_reason":"stop"}]}),
        ),
        "data: [DONE]\n\n".into(),
    ])
}

#[tokio::test]
async fn codex_pkce_exact_callback_and_separate_id_token() {
    let id = direct(&json!({"https://api.openai.com/auth":{"chatgpt_account_id":"account"}}));
    let wire = Wire::new([ok(
        &json!({"access_token":ACCESS_OLD,"refresh_token":REFRESH_OLD,"id_token":id}),
    )])
    .await;
    let mut flow = codex::OpenAiCodexOAuthFlow::new(client(&wire)).unwrap();
    let url = flow.authorization_url();
    let cb = callback(&url);
    for invalid in [
        cb.replace("localhost", "127.0.0.1"),
        cb.replace("1455", "1456"),
        cb.replace("callback", "callback/"),
        format!("{cb}&code=extra"),
        format!("{cb}#frag"),
        format!("{cb}x"),
    ] {
        assert_eq!(
            flow.exchange_login_from_callback(&invalid)
                .await
                .unwrap_err(),
            LoginError::Callback
        );
    }
    assert_eq!(wire.accepts(), 0);
    let result = flow.exchange_login_from_callback(&cb).await.unwrap();
    assert_safe(&result);
    assert!(!format!("{result:?}").contains(&id));
    assert_eq!(result.id_token, id);
    assert_eq!(result.credentials.account_id, "account");
    assert_eq!(
        flow.exchange_login_from_callback(&cb).await.unwrap_err(),
        LoginError::Expired
    );
    pkce(&url, &http(&wire)[0]);
}
#[tokio::test]
async fn service_tier_fails_closed_before_dispatch_for_invalid_codex_and_other_routes() {
    let wire = Wire::new([]).await;
    let set = codex_set();
    let scope = set.scope().clone();
    let session = codex::connect(client(&wire), scope, Sdk::new(set)).unwrap();
    let model = session
        .responses("demo", TransportLimits::default())
        .unwrap();
    for (unified, native) in [
        ("priority;injected", None),
        ("ultrafast", None),
        ("priority", Some("ultrafast")),
        ("priority", Some("unknown-tier")),
    ] {
        let mut opts = options();
        opts.settings.service_tier = Some(unified.into());
        opts.settings.openai_service_tier = native.map(str::to_owned);
        let error = owlagent_model::prepare(&history(), model.profile(), opts).unwrap_err();
        assert_eq!(error.code, "invalid_service_tier");
    }
    for effort in ["off", "arbitrary-effort"] {
        let mut opts = options();
        opts.settings.reasoning = Some(effort.into());
        let error = owlagent_model::prepare(&history(), model.profile(), opts).unwrap_err();
        assert_eq!(error.code, "invalid_reasoning_effort");
    }

    let model = responses(
        &wire,
        Arc::new(StaticApiKey::new("fixture").unwrap()),
        false,
    );
    let mut opts = options();
    opts.settings.service_tier = Some("priority".into());
    let error = owlagent_model::prepare(&history(), model.profile(), opts).unwrap_err();
    assert_eq!(error.code, "unsupported_service_tier");
    assert_eq!(wire.accepts(), 0);
}

#[tokio::test]
async fn codex_replays_one_401_and_keeps_turn_state_out_of_other_runs() {
    let wire = Wire::new([
        denial(json!({})),
        ok(&json!({"access_token":ACCESS_NEW,"refresh_token":REFRESH_NEW})),
        turn("state-1"),
        turn("state-2"),
        success(),
        success(),
    ])
    .await;
    let set = codex_set();
    let scope = set.scope().clone();
    let store = Sdk::new(set);
    let session = codex::connect(client(&wire), scope, store.clone()).unwrap();
    let model = session
        .responses("demo", TransportLimits::default())
        .unwrap();
    for n in 0..4 {
        let mut opts = options();
        opts.settings.service_tier = Some(if n == 0 { "ultrafast" } else { "priority" }.into());
        if n == 0 {
            opts.settings.openai_service_tier = Some("auto".into());
        }
        opts.settings.reasoning = Some("xhigh".into());
        opts.settings.max_output_tokens = Some(123);
        opts.settings.temperature = Some(1.into());
        opts.request_headers
            .insert("X-codex-turn-state".into(), "forged".into());
        opts.request_headers
            .insert("X-codex-routing-hint".into(), "forged".into());
        let mut req = request_with(model.profile(), n, &history(), opts);
        req.authorize_reuse = Some(Box::new(|_| true));
        if n == 3 {
            req.binding.run = owlagent_core::RunId::new("other");
        }
        let admission = Admission::default();
        let out = model
            .stream(req, &admission, CancellationToken::new())
            .await
            .unwrap()
            .collect()
            .await;
        assert_complete(&out, &admission, Transport::Http);
        assert!(!format!("{out:?}").contains("state-1"));
    }
    let traffic = http(&wire);
    assert_eq!(traffic.len(), 6);
    assert_eq!(traffic[0].body, traffic[2].body);
    sent(&traffic[0], ACCESS_OLD);
    sent(&traffic[2], ACCESS_NEW);
    assert!(traffic[1].line.starts_with("POST /oauth/token "));
    assert_eq!(store.saves.lock().unwrap().len(), 1);
    assert_eq!(store.loads.load(Ordering::SeqCst), 2);
    let affinity = Uuid::new_v5(
        &uuid::uuid!("abaa2d61-05a5-4e7b-b89c-44e34066e70a"),
        b"thread",
    )
    .to_string();
    for i in [0, 2, 3, 4, 5] {
        let req = &traffic[i];
        let headers = &req.headers;
        for key in ["session-id", "thread-id", "x-client-request-id"] {
            assert_eq!(headers[key][0], affinity);
        }
        assert_eq!(headers["originator"], ["pydantic-ai"]);
        assert_eq!(headers["chatgpt-account-id"], ["account"]);
        if i <= 2 {
            assert_eq!(headers["x-codex-routing-hint"], ["model=demo"]);
            assert!(req.json().get("service_tier").is_none());
        } else {
            assert_eq!(
                headers["x-codex-routing-hint"],
                ["model=demo;tier=priority"]
            );
        }
        if matches!(i, 3 | 4) {
            assert_eq!(headers["x-codex-turn-state"], ["state-1"]);
        } else {
            assert!(!headers.contains_key("x-codex-turn-state"));
        }
        assert_eq!(req.json()["reasoning"], json!({"effort": "xhigh"}));
        assert_eq!(req.json()["store"], false);
        assert_eq!(req.json()["stream"], true);
        for field in ["temperature", "top_p", "max_tokens", "max_output_tokens"] {
            assert!(req.json().get(field).is_none());
        }
    }
}
#[tokio::test]
async fn chatgpt_registration_persistence_and_ordered_catalog() {
    let urn = Uuid::new_v4().urn().to_string();
    let flow = chatgpt::PendingChatGptAuth::new(&urn, "Test Client", 1455, None).unwrap();
    let url = flow.authorization_url();
    let mut flow: chatgpt::PendingChatGptAuth =
        serde_json::from_value(serde_json::to_value(&flow).unwrap()).unwrap();
    assert_eq!(query(&url, "client_id"), "dynamic_agent_client");
    assert_eq!(query(&url, "ext_agent_host_id"), urn);
    assert_eq!(query(&url, "agent_name_hint"), "Test Client");
    let token = direct(
        &json!({"iss":"https://auth.openai.com","aud":"registered","exp":4_000_000_000u64,"sub":"alice","nonce":query(&url,"nonce")}),
    );
    let wire = Wire::new([
        ok(&json!({"access_token":ACCESS_OLD,"refresh_token":REFRESH_OLD,"id_token":token,"scope":"openid chatgpt.tokens.use.direct"})),
        ok(&json!({"models":[{"slug":"b","display_name":"B","visibility":"list"},{"slug":"hidden"},{"slug":"a","visibility":"list","display_name":"A"}]})),
        success(),
    ]).await;
    let client = client(&wire);
    let cb = callback(&url);
    assert!(flow.exchange_from_callback(&client, &cb).await.is_err());
    let creds = flow
        .exchange_from_callback(&client, &format!("{cb}&client_id=registered"))
        .await
        .unwrap();
    assert_safe(&creds);
    assert_eq!(creds.client_id, "registered");
    let set = creds.into_set("source".into(), "alice".into(), 1).unwrap();
    let session = chatgpt::connect(client, set.scope().clone(), Sdk::new(set)).unwrap();
    let models = chatgpt::discover_chatgpt_models(&session).await.unwrap();
    assert_eq!(
        models.iter().map(|m| m.id.as_str()).collect::<Vec<_>>(),
        ["b", "a"]
    );
    let model = session
        .responses("demo", TransportLimits::default())
        .unwrap();
    let admission = Admission::default();
    let mut opts = options();
    opts.instructions
        .push(owlagent_model::TransientInstruction::text("brief"));
    let req = request_with(model.profile(), 1, &history(), opts);
    let out = model
        .stream(req, &admission, CancellationToken::new())
        .await
        .unwrap()
        .collect()
        .await;
    assert_complete(&out, &admission, Transport::Http);
    let trace = http(&wire);
    assert_eq!(trace[2].json()["input"][0]["role"], "developer");
    pkce(&url, &trace[0]);
    assert_eq!(query(&form(&trace[0]), "client_id"), "registered");
    assert_eq!(trace[1].line, "GET /v1/models HTTP/1.1");
    sent(&trace[1], ACCESS_OLD);
    assert_eq!(trace[2].json()["store"], false);
    assert!(!trace[2].headers.contains_key("originator"));
}
#[tokio::test]
async fn codex_device_uses_its_own_poll_and_redirect() {
    let wire = Wire::new([
        ok(&json!({"device_auth_id":REFRESH_OLD,"user_code":"AB-CD","interval":"1"})),
        Action::json_error(403,&json!({})),
        Action::json_error(404,&json!({})),
        ok(&json!({"authorization_code":"code","code_verifier":"verifier"})),
        ok(&json!({"access_token":ACCESS_OLD,"refresh_token":REFRESH_NEW,"id_token":"retained","account_id":"account"})),
    ]).await;
    let flow = codex::CodexDeviceAuthorizationFlow::start(client(&wire))
        .await
        .unwrap();
    assert_safe(&flow);
    assert_safe(&flow.challenge);
    assert_eq!(flow.wait_for_login().await.unwrap().id_token, "retained");
    let trace = http(&wire);
    assert_eq!(trace.len(), 5);
    assert_eq!(
        query(&form(&trace[4]), "redirect_uri"),
        "https://auth.openai.com/deviceauth/callback"
    );
}
fn device() -> Action {
    ok(
        &json!({"device_code":REFRESH_OLD,"user_code":"ABC-DEF","verification_uri":"https://github.com/login/device","expires_in":300,"interval":1}),
    )
}
#[tokio::test]
async fn copilot_device_login_dedup_and_atomic_refresh() {
    let wire = Wire::new([
        device(),
        ok(&json!({"access_token":ACCESS_OLD,"refresh_token":REFRESH_OLD,"expires_in":120,"refresh_token_expires_in":600})),
        ok(&json!({"login":"alice"})),
        denial(json!({})),
        ok(&json!({"access_token":ACCESS_NEW,"refresh_token":REFRESH_NEW,"expires_in":120,"refresh_token_expires_in":600})),
        ok(&json!({"login":"alice"})),
        ok(&json!({"data":[{"id":"b","supported_endpoints":["/chat/completions"]},{"id":"b","supported_endpoints":["/chat/completions"]},{"id":"c","supported_endpoints":["/responses"]}],"next":"/next"})),
        chat_success(),
    ]).await;
    let client = client(&wire);
    let login = copilot::GitHubCopilotDeviceFlow::start(client.clone(), "public")
        .await
        .unwrap()
        .wait_for_authorization()
        .await
        .unwrap();
    assert_safe(&login);
    assert!(login.access_expires_at.unwrap() < login.refresh_expires_at.unwrap());
    let set = login.into_set(1).unwrap();
    let scope = set.scope().clone();
    let store = Store::new(set, Ack::Normal);
    let session = copilot::connect(client, scope, store.clone()).unwrap();
    let models = copilot::discover_copilot_models(&session).await.unwrap();
    assert_eq!(models.len(), 1);
    assert_eq!(models[0].id, "b");
    assert_eq!(store.reserves.load(Ordering::SeqCst), 1);
    assert_eq!(store.resolves.load(Ordering::SeqCst), 1);
    let model = session
        .chat_completions("b", TransportLimits::default())
        .unwrap();
    let admission = Admission::default();
    assert_complete(
        &run(&model, &admission, None).await.unwrap(),
        &admission,
        Transport::Http,
    );
    let trace = http(&wire);
    assert_eq!(trace.len(), 8);
    sent(&trace[7], ACCESS_NEW);
    assert_eq!(trace[7].line, "POST /chat/completions HTTP/1.1");
    assert!(trace[7].headers.contains_key("editor-version"));
}

const ISSUER: &str = "https://issuer.example";
fn discovery(restrict_to_rsa: bool) -> Action {
    let mut doc = json!({
        "issuer": ISSUER,
        "authorization_endpoint": format!("{ISSUER}/authorize"),
        "token_endpoint": format!("{ISSUER}/oauth2/token"),
        "jwks_uri": format!("{ISSUER}/jwks"),
    });
    if restrict_to_rsa {
        doc["id_token_signing_alg_values_supported"] = json!(["RS256"]);
    }
    ok(&doc)
}
fn claims(url: &Url, issuer: &str) -> Value {
    json!({"iss":issuer,"aud":"public","sub":"alice","exp":4_000_000_000u64,"iat":1_700_000_000,"nonce":query(url,"nonce")})
}
fn signed_ec(claims: &Value, p384: bool, tamper: bool) -> (String, Value) {
    let (algorithm, name, curve) = if p384 {
        (
            &signature::ECDSA_P384_SHA384_FIXED_SIGNING,
            "ES384",
            "P-384",
        )
    } else {
        (
            &signature::ECDSA_P256_SHA256_FIXED_SIGNING,
            "ES256",
            "P-256",
        )
    };
    let rng = SystemRandom::new();
    let pkcs8 = EcdsaKeyPair::generate_pkcs8(algorithm, &rng).unwrap();
    let key = EcdsaKeyPair::from_pkcs8(algorithm, pkcs8.as_ref(), &rng).unwrap();
    let public = key.public_key().as_ref();
    let cut = public.len() / 2 + 1;
    let jwks = json!({"keys":[{"kty":"EC","crv":curve,"kid":"key","alg":name,"x":B64.encode(&public[1..cut]),"y":B64.encode(&public[cut..])}]});
    let input = format!(
        "{}.{}",
        B64.encode(json!({"alg":name,"kid":"key"}).to_string()),
        B64.encode(claims.to_string())
    );
    let mut sig = key.sign(&rng, input.as_bytes()).unwrap().as_ref().to_vec();
    if tamper {
        sig[0] ^= 1;
    }
    (format!("{input}.{}", B64.encode(sig)), jwks)
}
fn signed_rsa(claims: &Value) -> (String, Value) {
    let fixture: Value = serde_json::from_str(include_str!("test-signing-key.json")).unwrap();
    let key =
        signature::RsaKeyPair::from_pkcs8(&B64.decode(fixture["pkcs8"].as_str().unwrap()).unwrap())
            .unwrap();
    let input = format!(
        "{}.{}",
        B64.encode(json!({"alg":"RS256","kid":"key"}).to_string()),
        B64.encode(claims.to_string())
    );
    let mut sig = vec![0; key.public().modulus_len()];
    key.sign(
        &signature::RSA_PKCS1_SHA256,
        &SystemRandom::new(),
        input.as_bytes(),
        &mut sig,
    )
    .unwrap();
    (
        format!("{input}.{}", B64.encode(sig)),
        json!({"keys":[{"kid":"key","alg":"RS256","kty":"RSA","n":fixture["n"],"e":"AQAB"}]}),
    )
}
#[tokio::test]
async fn grok_verifies_real_signatures_and_pins_discovered_token_origin() {
    for (p384, tamper, restrict_to_rsa) in [
        (false, false, false),
        (true, false, false),
        (false, true, false),
        (false, false, true),
    ] {
        let (tx, rx) = oneshot::channel();
        let (keys_tx, keys_rx) = oneshot::channel();
        let wire = Wire::new([
            discovery(restrict_to_rsa),
            Action::Deferred(rx),
            Action::Deferred(keys_rx),
            chat_success(),
        ])
        .await;
        let client = client(&wire);
        let flow = grok::GrokOAuthFlow::new(
            client.clone(),
            ISSUER,
            "public",
            "http://127.0.0.1:1234/cb",
            &["openid", "offline_access"],
        )
        .await
        .unwrap();
        let url = flow.authorization_url();
        let (token, jwks) = signed_ec(&claims(&url, ISSUER), p384, tamper);
        assert!(tx.send(ok(&json!({"access_token":ACCESS_OLD,"refresh_token":REFRESH_OLD,"expires_in":300,"id_token":token}))).is_ok());
        assert!(keys_tx.send(ok(&jwks)).is_ok());
        let result = flow.exchange_from_callback(&callback(&url)).await;
        assert_safe(&result);
        pkce(&url, &http(&wire)[1]);
        if tamper || restrict_to_rsa {
            assert_eq!(result.unwrap_err(), LoginError::Identity);
            continue;
        }
        let set = result.unwrap().into_set("source".into(), 1).unwrap();
        assert_eq!(set.scope().account, "alice");
        let session =
            grok::connect(client, set.scope().clone(), Store::new(set, Ack::Normal)).unwrap();
        let model = session
            .chat_completions("grok-demo", TransportLimits::default())
            .unwrap();
        let admission = Admission::default();
        assert_complete(
            &run(&model, &admission, None).await.unwrap(),
            &admission,
            Transport::Http,
        );
        let trace = http(&wire);
        assert_eq!(trace[3].line, "POST /v1/chat/completions HTTP/1.1");
        sent(&trace[3], ACCESS_OLD);
    }
    let wire = Wire::new([ok(
        &json!({"issuer":ISSUER,"token_endpoint":"https://issuer.example:8443/token"}),
    )])
    .await;
    assert!(
        grok::GrokOAuthFlow::new(
            client(&wire),
            ISSUER,
            "public",
            "http://127.0.0.1:1234/cb",
            &["openid"]
        )
        .await
        .is_err()
    );
    assert_eq!(wire.accepts(), 1);
}
#[tokio::test(start_paused = true)]
async fn grok_device_pending_slow_down_and_denial() {
    let wire = Wire::new([
        device(),
        Action::json_error(400, &json!({"error":"authorization_pending"})),
        Action::json_error(400, &json!({"error":"slow_down"})),
        Action::json_error(400, &json!({"error":"access_denied"})),
    ])
    .await;
    let flow =
        grok::GrokDeviceAuthorizationFlow::start(client(&wire), ISSUER, "public", &["openid"])
            .await
            .unwrap();
    let start = tokio::time::Instant::now();
    assert_eq!(
        flow.wait_for_credentials().await.unwrap_err(),
        LoginError::Denied
    );
    assert!(start.elapsed() >= Duration::from_secs(8));
    assert_eq!(wire.accepts(), 4);
}
#[tokio::test]
async fn no_token_or_authorization_redirect_can_inherit_grants() {
    let sink = Wire::new([]).await;
    let wire = Wire::new([
        redirect(sink.http("/login")),
        redirect(sink.http("/exchange")),
    ])
    .await;
    let client = client(&wire);
    assert!(
        codex::CodexDeviceAuthorizationFlow::start(client.clone())
            .await
            .is_err()
    );
    let mut flow = codex::OpenAiCodexOAuthFlow::new(client).unwrap();
    let url = callback(&flow.authorization_url());
    let err = flow.exchange_login_from_callback(&url).await.unwrap_err();
    assert_safe(&err);
    assert!(!err.to_string().contains("login-code"));
    assert_eq!(sink.accepts(), 0);
}
fn registration() -> google::Registration {
    google::Registration {
        client_id: "public".into(),
        client_secret: CLIENT_SECRET.into(),
    }
}
fn challenge(error: &str, name: &str, value: &str) -> Action {
    Action::Http {
        status: 400,
        headers: vec![(name.into(), value.into())],
        chunks: vec![Segment::Data(
            json!({"error":error}).to_string().into_bytes(),
        )],
    }
}
fn proof(request: &HttpRequest) -> Value {
    let token = &request.headers["dpop"][0];
    let (input, sig) = token.rsplit_once('.').unwrap();
    let (header, claims) = input.split_once('.').unwrap();
    let decode = |s: &str| serde_json::from_slice::<Value>(&B64.decode(s).unwrap()).unwrap();
    let header = decode(header);
    assert_eq!(header["alg"], "ES256");
    assert_eq!(header["typ"], "dpop+jwt");
    assert!(header["jwk"].get("d").is_none());
    let coordinate = |key: &str| B64.decode(header["jwk"][key].as_str().unwrap()).unwrap();
    UnparsedPublicKey::new(
        &signature::ECDSA_P256_SHA256_FIXED,
        [vec![4], coordinate("x"), coordinate("y")].concat(),
    )
    .verify(input.as_bytes(), &B64.decode(sig).unwrap())
    .unwrap();
    let claims = decode(claims);
    assert_eq!(claims["htm"], "POST");
    assert_eq!(
        claims["htu"],
        format!("http://{}/token", request.headers["host"][0])
    );
    claims
}
#[tokio::test]
async fn google_dpop_challenge_reconsent_requires_a_fresh_attempt() {
    let wire = Wire::new([
        challenge("use_dpop_nonce", "dpop-nonce", "nonce-1"),
        ok(&json!({"scope":"openid","access_token":ACCESS_NEW})),
    ])
    .await;
    let mut flow =
        google::GoogleAiPlanOAuthFlow::new(client(&wire), registration(), 1400, false).unwrap();
    let url = flow.authorization_url();
    assert!(!url.as_str().contains("prompt="));
    assert!(!url.as_str().contains("access_type="));
    let cb = callback(&url);
    assert_eq!(
        flow.exchange_from_callback(&cb).await.unwrap_err(),
        LoginError::ReconsentRequired
    );
    assert_eq!(
        flow.exchange_from_callback(&cb).await.unwrap_err(),
        LoginError::Expired
    );
    let trace = http(&wire);
    pkce(&url, &trace[0]);
    let a = proof(&trace[0]);
    let b = proof(&trace[1]);
    assert_eq!(a["jti"], hashed("login-code"));
    assert_eq!(b["jti"], a["jti"]);
    assert_eq!(b["nonce"], "nonce-1");
    let next = google::GoogleAiPlanOAuthFlow::new(client(&wire), registration(), 1400, true)
        .unwrap()
        .authorization_url();
    assert_eq!(query(&next, "prompt"), "consent");
    assert_ne!(query(&url, "state"), query(&next, "state"));
}
fn steps() -> Action {
    Action::sse(vec![
        sse(
            &json!({"event_type":"step.start","index":0,"step":{"type":"thought","summary":[{"type":"text","text":"private"}]}}),
        ),
        sse(
            &json!({"event_type":"step.delta","index":0,"delta":{"type":"thought_signature","signature":"signed"}}),
        ),
        sse(&json!({"event_type":"step.stop","index":0})),
        sse(
            &json!({"event_type":"step.start","index":1,"step":{"type":"function_call","name":"search","id":"call-1"}}),
        ),
        sse(
            &json!({"event_type":"step.delta","index":1,"delta":{"type":"arguments_delta","arguments":"{\"x\":1}"}}),
        ),
        sse(&json!({"event_type":"step.stop","index":1})),
        sse(
            &json!({"event_type":"interaction.completed","interaction":{"id":"complete","status":"requires_action","usage":{"total_input_tokens":12,"total_output_tokens":3,"total_thought_tokens":2,"total_cached_tokens":2}}}),
        ),
    ])
}
#[tokio::test]
async fn google_verified_login_refresh_challenges_and_interactions() {
    use owlagent_core::ResponsePart;
    let wire = Wire::new([
        denial(json!({})),
        challenge("use_dpop_nonce", "dpop-nonce", "one"),
        challenge(
            "invalid_dpop_proof",
            "date",
            "Wed, 21 Oct 2015 07:28:00 GMT",
        ),
        ok(&json!({
            "access_token": ACCESS_NEW, "refresh_token": REFRESH_NEW,
            "expires_in": 120, "refresh_token_expires_in": 600,
        })),
        steps(),
    ])
    .await;
    let client = client(&wire);
    let grant = google_grant().await;
    let set = grant.into_set("host".into(), 1).unwrap();
    let scope = set.scope().clone();
    let store = Store::new(set, Ack::Normal);
    let session = google::connect(client, scope, store.clone(), registration()).unwrap();
    let model = session
        .interactions("gemini-flash-lite-latest", TransportLimits::default())
        .unwrap();
    let mut opts = options();
    opts.settings.thinking = Some("xhigh".into());
    opts.request_headers.insert("dpop".into(), "forged".into());
    opts.request_headers
        .insert("x-goog-api-key".into(), "forged".into());
    let mut req = request_with(
        model.profile(),
        1,
        request_with_prompt(&model).prepared.history(),
        opts,
    );
    req.authorize_reuse = Some(Box::new(|_| true));
    let admission = Admission::default();
    let out = model
        .stream(req, &admission, CancellationToken::new())
        .await
        .unwrap()
        .collect()
        .await;
    assert_complete(&out, &admission, Transport::Http);
    let StreamDisposition::Completed(candidate) = out.disposition else {
        panic!()
    };
    assert_eq!(candidate.usage.counts.output_tokens, Some(5));
    assert_eq!(candidate.usage.counts.input_tokens, Some(12));
    assert!(
        candidate
            .parts
            .iter()
            .any(|p| matches!(p, ResponsePart::ThoughtSignature(_)))
    );
    assert!(candidate.parts.iter().any(
        |p| matches!(p,ResponsePart::ToolCall(c) if c.provider_call_id.as_deref()==Some("call-1"))
    ));
    let traffic = http(&wire);
    assert_eq!(traffic.len(), 5);
    let last = &traffic[4];
    sent(last, ACCESS_NEW);
    assert_eq!(
        last.line,
        "POST /v1beta/interactions:createPerUserQuota HTTP/1.1"
    );
    assert_eq!(last.json()["model"], "gemini-3.5-flash-lite");
    assert_eq!(last.json()["store"], false);
    assert_eq!(last.json()["generation_config"]["thinking_level"], "high");
    assert!(!last.headers.contains_key("dpop"));
    assert!(!last.headers.contains_key("x-goog-api-key"));
    let a = proof(&traffic[1]);
    let b = proof(&traffic[2]);
    let c = proof(&traffic[3]);
    assert_ne!(a["jti"], b["jti"]);
    assert_eq!(b["nonce"], "one");
    assert_eq!(c["iat"], 1_445_412_480);
    let AtomicRecord::Current { credentials, .. } = store.record() else {
        panic!()
    };
    assert!(
        matches!(credentials.details(),GrantDetails::Google{nonce:Some(nonce),refresh_expires_at:Some(t),..} if nonce=="one" && *t>fresh())
    );
}

async fn google_grant() -> google::GoogleAiPlanCredentials {
    let (tx, rx) = oneshot::channel();
    let (keys_tx, keys_rx) = oneshot::channel();
    let wire = Wire::new([Action::Deferred(rx), Action::Deferred(keys_rx)]).await;
    let mut flow =
        google::GoogleAiPlanOAuthFlow::new(client(&wire), registration(), 1400, false).unwrap();
    let url = flow.authorization_url();
    let (id, keys) = signed_rsa(&claims(&url, "https://accounts.google.com"));
    let token = json!({
        "id_token": id, "access_token": ACCESS_OLD, "refresh_token": REFRESH_OLD,
        "scope": google::QUOTA_SCOPE, "refresh_token_expires_in": 3600,
    });
    assert!(tx.send(ok(&token)).is_ok());
    assert!(keys_tx.send(ok(&keys)).is_ok());
    let grant = flow.exchange_from_callback(&callback(&url)).await.unwrap();
    assert_safe(&grant);
    assert_eq!(grant.account_id, "alice");
    grant
}

#[tokio::test]
async fn subscription_routes_declare_supported_media_and_tool_controls() {
    let wire = Wire::new([]).await;
    let limits = TransportLimits::default();
    let set = codex_set();
    let codex = codex::connect(client(&wire), set.scope().clone(), Sdk::new(set))
        .unwrap()
        .responses("demo", limits)
        .unwrap();
    let set = chatgpt::OpenAiChatGptCredentials {
        client_id: "registered".into(),
        access_token: ACCESS_OLD.into(),
        refresh_token: REFRESH_OLD.into(),
        id_token: None,
        scope: "chatgpt.tokens.use.direct".into(),
    }
    .into_set("host".into(), "alice".into(), 1)
    .unwrap();
    let chatgpt = chatgpt::connect(client(&wire), set.scope().clone(), Sdk::new(set))
        .unwrap()
        .responses("demo", limits)
        .unwrap();
    let set = copilot_set(false);
    let copilot = copilot::connect(
        client(&wire),
        set.scope().clone(),
        Store::new(set, Ack::Normal),
    )
    .unwrap()
    .chat_completions("demo", limits)
    .unwrap();
    let set = grok::GrokCredentials {
        account_id: "alice".into(),
        issuer: ISSUER.into(),
        client_id: "public".into(),
        create_time: SystemTime::now(),
        expires_at: fresh(),
        access_token: ACCESS_OLD.into(),
        refresh_token: None,
    }
    .into_set("host".into(), 1)
    .unwrap();
    let grok = grok::connect(
        client(&wire),
        set.scope().clone(),
        Store::new(set, Ack::Normal),
    )
    .unwrap()
    .chat_completions("demo", limits)
    .unwrap();
    let set = google_grant().await.into_set("host".into(), 1).unwrap();
    let google = google::connect(
        client(&wire),
        set.scope().clone(),
        Store::new(set, Ack::Normal),
        registration(),
    )
    .unwrap()
    .interactions("demo", limits)
    .unwrap();

    for (model, gif, pdf, thinking) in [
        (&codex as &dyn Model, true, true, false),
        (&chatgpt, true, true, false),
        (&copilot, true, false, false),
        (&grok, false, false, false),
        (&google, true, true, true),
    ] {
        let caps = &model.profile().capabilities;
        let mut images = std::collections::BTreeSet::from([
            "image/png".into(),
            "image/jpeg".into(),
            "image/webp".into(),
        ]);
        if gif {
            images.insert("image/gif".into());
        }
        assert_eq!(caps.image_mime.as_ref(), Some(&images));
        assert_eq!(
            caps.document_mime,
            pdf.then(|| ["application/pdf".into()].into())
        );
        assert_eq!(caps.media_bytes, Support::Yes);
        assert_eq!(caps.parallel_tools, Support::Yes);
        assert_eq!(caps.tool_choice, Support::Yes);
        assert_eq!(caps.thinking_control == Support::Yes, thinking);
        assert_eq!(caps.reasoning_control == Support::Yes, !thinking);
    }
    assert_eq!(wire.accepts(), 0);
}

#[tokio::test]
async fn google_subscription_lowers_inline_media_and_named_tool_choice() {
    use owlagent_core::{BytesValue, MediaSource};
    use owlagent_model::{ToolChoice, ToolDefinition};

    let wire = Wire::new([steps()]).await;
    let set = google_grant().await.into_set("host".into(), 1).unwrap();
    let model = google::connect(
        client(&wire),
        set.scope().clone(),
        Store::new(set, Ack::Normal),
        registration(),
    )
    .unwrap()
    .interactions("demo", TransportLimits::default())
    .unwrap();
    let mut history = request_with_prompt(&model).prepared.history().clone();
    let Message::Request(req) = &mut history.messages[0] else {
        unreachable!()
    };
    let RequestPart::UserInput { content, .. } = &mut req.parts[0] else {
        unreachable!()
    };
    let source = MediaSource::Bytes(BytesValue::Inline(bytes::Bytes::from_static(b"fixture")));
    content.extend([
        Content::Image {
            media_type: "image/webp".into(),
            source: source.clone(),
            detail: None,
        },
        Content::Document {
            media_type: "application/pdf".into(),
            source,
            display_name: None,
        },
    ]);
    let mut opts = options();
    opts.settings.parallel_tools = Some(true);
    opts.settings.thinking = Some("low".into());
    opts.settings.tool_choice = Some(ToolChoice::Named("search".into()));
    opts.tools.push(ToolDefinition::Function {
        name: "search".into(),
        description: None,
        input_schema: json!({"type":"object"}),
        strict: owlagent_model::Strictness::Auto,
        defer_loading: false,
    });
    let admission = Admission::default();
    let result = model
        .stream(
            request_with(model.profile(), 1, &history, opts.clone()),
            &admission,
            CancellationToken::new(),
        )
        .await
        .unwrap()
        .collect()
        .await;
    assert_complete(&result, &admission, Transport::Http);
    let request = http(&wire)[0].json();
    assert_eq!(
        request["input"][0]["content"],
        json!([
            {"type":"text","text":"hello"},
            {"type":"image","mime_type":"image/webp","data":"Zml4dHVyZQ=="},
            {"type":"document","mime_type":"application/pdf","data":"Zml4dHVyZQ=="}
        ])
    );
    assert_eq!(
        request["generation_config"]["tool_choice"],
        json!({"allowed_tools":{"mode":"any","tools":["search"]}})
    );
    assert_eq!(request["generation_config"]["thinking_level"], "low");
    opts.settings.parallel_tools = Some(false);
    let failure = model
        .stream(
            request_with(model.profile(), 2, &history, opts),
            &admission,
            CancellationToken::new(),
        )
        .await
        .err()
        .unwrap();
    assert_eq!(
        failure.evidence.unwrap().dispatch,
        DispatchEvidence::NotDispatched
    );
    assert_eq!(wire.accepts(), 1);
}

#[tokio::test]
async fn expired_plan_grant_blocks_even_a_fresh_access_token() {
    let mut grant = google_grant().await;
    grant.refresh_expires_at = Some(SystemTime::UNIX_EPOCH);
    let set = grant.into_set("host".into(), 1).unwrap();
    let wire = Wire::new([]).await;
    let session = google::connect(
        client(&wire),
        set.scope().clone(),
        Store::new(set, Ack::Normal),
        registration(),
    )
    .unwrap();
    let model = session
        .interactions("demo", TransportLimits::default())
        .unwrap();
    let failure = model
        .stream(
            request_with_prompt(&model),
            &Admission::default(),
            CancellationToken::new(),
        )
        .await
        .err()
        .unwrap();
    assert_safe(&failure);
    assert_eq!(wire.accepts(), 0);
}

#[tokio::test(start_paused = true)]
async fn google_only_replays_a_pre_stream_burst_without_usage() {
    let set = google_grant().await.into_set("host".into(), 1).unwrap();
    for (body, eligible) in [
        (
            json!({"error":{"message":"per minute quota exceeded"}}),
            true,
        ),
        (json!({"error":{"message":"monthly quota exceeded"}}), false),
        (
            json!({"error":{"message":"per minute quota exceeded"},"usage":{"input_tokens":1}}),
            false,
        ),
    ] {
        let wire = Wire::new([
            Action::Http {
                status: 429,
                headers: vec![("retry-after".into(), "1".into())],
                chunks: vec![Segment::Data(body.to_string().into_bytes())],
            },
            steps(),
        ])
        .await;
        let session = google::connect(
            client(&wire),
            set.scope().clone(),
            Store::new(set.clone(), Ack::Normal),
            registration(),
        )
        .unwrap();
        let model = session
            .interactions("demo", TransportLimits::default())
            .unwrap();
        let admission = Admission::default();
        let start = tokio::time::Instant::now();
        let result = model
            .stream(
                request_with_prompt(&model),
                &admission,
                CancellationToken::new(),
            )
            .await;
        if eligible {
            assert_complete(
                &result.unwrap().collect().await,
                &admission,
                Transport::Http,
            );
            assert!(start.elapsed() >= Duration::from_secs(15));
            let trace = http(&wire);
            assert_eq!(trace.len(), 2);
            assert_eq!(trace[0].body, trace[1].body);
        } else {
            assert!(result.is_err());
            assert_eq!(wire.accepts(), 1);
        }
    }
}

#[tokio::test]
async fn subscription_account_fallback_requires_pre_content_refusal() {
    use owlagent_model::{
        FallbackPolicy, PrimaryFailureCause, PrimaryFailureKind, RecoveryPolicy, RecoveryProposal,
    };

    let native = json!({"type":"web_search_call","id":"ws_123","status":"completed","action":{"type":"search","query":"owl"}});
    let wire = Wire::new([
        Action::json_error(429, &json!({"error":{"type":"insufficient_quota"}})),
        Action::json_error(401, &json!({"error":{"type":"authentication_error"}})),
        denial(json!({"response":{"id":"resp_known","output":[native]}})),
        invalid_token_response(&json!({"error":{"type":"billing_error"}})),
        Action::sse(vec![
            sse(&json!({"type":"response.output_item.added","output_index":0,"item":{"id":"msg","type":"message","role":"assistant","content":[]}})),
            sse(&json!({"type":"response.output_text.delta","item_id":"msg","output_index":0,"content_index":0,"delta":"partial"})),
            sse(&json!({"type":"error","error":{"type":"insufficient_quota"}})),
        ]),
    ]).await;
    let set = codex_set();
    let model = codex::connect(client(&wire), set.scope().clone(), Sdk::new(set))
        .unwrap()
        .responses("demo", TransportLimits::default())
        .unwrap();
    let mut next = model.profile().route.clone();
    next.origin.account = Some("next-account".into());
    let routes = std::slice::from_ref(&next);
    for (status, kind, eligible, effects) in [
        (429, PrimaryFailureKind::Quota, true, 0),
        (401, PrimaryFailureKind::Auth, true, 0),
        (401, PrimaryFailureKind::Auth, false, 1),
        (401, PrimaryFailureKind::Billing, false, 0),
    ] {
        let request = request_with_prompt(&model);
        let prepared = request.prepared.clone();
        let admission = Admission::default();
        let error = model
            .stream(request, &admission, CancellationToken::new())
            .await
            .err()
            .unwrap();
        assert_eq!(error.cause, Some(PrimaryFailureCause::http(status, kind)));
        let evidence = error.evidence.as_deref().unwrap();
        assert_eq!(
            evidence.dispatch,
            if eligible {
                DispatchEvidence::NotDispatched
            } else {
                DispatchEvidence::Possible
            }
        );
        assert_eq!(evidence.native_effects.len(), effects);
        assert_eq!(
            FallbackPolicy.propose(&model, &prepared, &error, routes),
            eligible.then(|| RecoveryProposal::Fallback {
                route: Box::new(next.clone())
            })
        );
    }
    let outcome = model
        .stream(
            request_with_prompt(&model),
            &Admission::default(),
            CancellationToken::new(),
        )
        .await
        .unwrap()
        .collect()
        .await;
    assert!(
        matches!(outcome.disposition, StreamDisposition::Interrupted { prefix, .. } if !prefix.is_empty())
    );
    assert_eq!(outcome.evidence.dispatch, DispatchEvidence::Dispatched);
    assert_eq!(wire.accepts(), 5);
}

fn copilot_set(rotating: bool) -> CredentialSet {
    copilot_set_at(1, ACCESS_OLD, rotating)
}

fn copilot_set_at(generation: u64, token: &str, rotating: bool) -> CredentialSet {
    copilot::CopilotCredentials {
        login: "alice".into(),
        issuer: "https://github.com".into(),
        client_id: "public".into(),
        source: "github".into(),
        access_token: token.into(),
        refresh_token: rotating.then(|| REFRESH_OLD.into()),
        access_expires_at: Some(if rotating {
            SystemTime::UNIX_EPOCH
        } else {
            fresh()
        }),
        refresh_expires_at: None,
    }
    .into_set(generation)
    .unwrap()
}

#[tokio::test]
async fn subscription_cache_policy_controls_automatic_responses_keys() {
    use owlagent_model::adapters::openai::PromptCacheKeyPolicy;

    let wire = Wire::new([turn("default"), turn("auto"), turn("disabled")]).await;
    let grant = codex_set();
    let subscription =
        codex::connect(client(&wire), grant.scope().clone(), Sdk::new(grant)).unwrap();
    for policy in [
        None,
        Some(PromptCacheKeyPolicy::Auto),
        Some(PromptCacheKeyPolicy::Disabled),
    ] {
        let subscription = subscription.clone();
        let subscription = match policy {
            Some(policy) => subscription.with_prompt_cache_policy(policy),
            None => subscription,
        };
        let model = subscription
            .responses("demo", TransportLimits::default())
            .unwrap();
        let admission = Admission::default();
        let result = model
            .stream(
                request_with(model.profile(), 1, &history(), options()),
                &admission,
                CancellationToken::new(),
            )
            .await
            .unwrap()
            .collect()
            .await;
        assert_complete(&result, &admission, Transport::Http);
    }
    let trace = http(&wire);
    assert!(trace[0].json().get("prompt_cache_key").is_none());
    assert!(trace[1].json()["prompt_cache_key"].is_string());
    assert!(trace[2].json().get("prompt_cache_key").is_none());
    assert_eq!(
        trace[0].headers["session-id"],
        trace[1].headers["session-id"]
    );
    assert_eq!(
        trace[1].headers["session-id"],
        trace[2].headers["session-id"]
    );
}

#[tokio::test]
async fn quota_queries_keep_fixed_targets_and_access_only_never_refreshes() {
    let wire = Wire::new([
        ok(&json!({"plan_type":"plus","rate_limit":{"allowed":true,"limit_reached":false,
            "primary_window":{"used_percent":20,"limit_window_seconds":18000,"reset_at":123}}})),
        ok(&json!({"copilot_plan":"pro","quota_snapshots":{"premium_interactions":{"remaining":4}}})),
        denial(json!({})),
    ]).await;
    let codex_grant = codex_set();
    let codex = codex::connect(
        client(&wire),
        codex_grant.scope().clone(),
        Sdk::new(codex_grant),
    )
    .unwrap();
    let copilot_grant = copilot_set(false);
    let copilot_source = Sdk::new(copilot_grant.clone());
    let copilot = copilot::connect_access_only(
        client(&wire),
        copilot_grant.scope().clone(),
        copilot_source.clone(),
    )
    .unwrap();
    assert!(codex::query_usage(&copilot).await.is_err());
    let quota = codex::query_usage(&codex).await.unwrap();
    assert_eq!(
        quota
            .rate_limit
            .unwrap()
            .primary_window
            .unwrap()
            .limit_window_seconds
            .get(),
        18000
    );
    let quota = copilot::query_usage(&copilot).await.unwrap();
    assert_eq!(
        quota.quota_snapshots.unwrap()["premium_interactions"].remaining,
        Some(4.0)
    );
    assert!(copilot::query_usage(&copilot).await.is_err());
    assert!(copilot::query_usage(&copilot).await.is_err());
    assert!(copilot_source.saves.lock().unwrap().is_empty());
    let traffic = http(&wire);
    assert_eq!(traffic.len(), 3);
    assert!(traffic[0].line.starts_with("GET /backend-api/wham/usage "));
    assert_eq!(traffic[0].headers["chatgpt-account-id"], ["account"]);
    assert!(
        traffic[1..]
            .iter()
            .all(|request| request.line.starts_with("GET /copilot_internal/user "))
    );
    assert_eq!(
        traffic[1].headers["authorization"],
        [format!("token {ACCESS_OLD}")]
    );
    assert!(traffic[1].headers.contains_key("x-github-api-version"));
}

#[tokio::test]
async fn quota_does_not_resend_the_rejected_retry_grant() {
    struct AdvancingSource(AtomicUsize);

    impl AccessGrantSource for AdvancingSource {
        fn load<'a>(
            &'a self,
            _: &'a CredentialScope,
        ) -> ModelFuture<'a, Result<CredentialSet, StoreError>> {
            Box::pin(async {
                let load = self.0.fetch_add(1, Ordering::SeqCst);
                Ok(if load == 0 {
                    copilot_set(false)
                } else {
                    copilot_set_at(2, ACCESS_NEW, false)
                })
            })
        }
    }

    let wire = Wire::new([denial(json!({})), denial(json!({}))]).await;
    let source = Arc::new(AdvancingSource(AtomicUsize::new(0)));
    let session = copilot::connect_access_only(
        client(&wire),
        copilot_set(false).scope().clone(),
        source.clone(),
    )
    .unwrap();
    for _ in 0..2 {
        assert_eq!(
            copilot::query_usage(&session).await.unwrap_err(),
            owlagent_model::ConnectionError::Rejected
        );
    }
    assert_eq!(source.0.load(Ordering::SeqCst), 3);
    assert_eq!(wire.accepts(), 2);
    let requests = http(&wire);
    assert_eq!(
        requests[0].headers["authorization"],
        [format!("token {ACCESS_OLD}")]
    );
    assert_eq!(
        requests[1].headers["authorization"],
        [format!("token {ACCESS_NEW}")]
    );
}

#[tokio::test]
async fn copilot_never_resends_an_exhausted_access_only_grant() {
    let wire = Wire::new([denial(json!({})), ok(&json!({"data":[]}))]).await;
    let set = copilot_set(false);
    let session = copilot::connect(
        client(&wire),
        set.scope().clone(),
        Store::new(set, Ack::Normal),
    )
    .unwrap();
    for _ in 0..2 {
        assert!(copilot::discover_copilot_models(&session).await.is_err());
    }
    assert_eq!(wire.accepts(), 1);
}

#[tokio::test]
async fn access_only_subscription_preserves_the_verified_401_when_reauthorization_fails() {
    use owlagent_model::{PrimaryFailureCause, PrimaryFailureKind};

    let wire = Wire::new([denial(json!({}))]).await;
    let set = copilot_set(false);
    let model = copilot::connect(
        client(&wire),
        set.scope().clone(),
        Store::new(set, Ack::Normal),
    )
    .unwrap()
    .chat_completions("demo", TransportLimits::default())
    .unwrap();
    let error = model
        .stream(
            request_with_prompt(&model),
            &Admission::default(),
            CancellationToken::new(),
        )
        .await
        .err()
        .unwrap();
    assert_eq!(error.failure.code, "oauth_reauthenticate");
    assert_eq!(
        error.cause,
        Some(PrimaryFailureCause::http(401, PrimaryFailureKind::Auth))
    );
    assert_eq!(
        error.evidence.unwrap().dispatch,
        DispatchEvidence::NotDispatched
    );
    assert_eq!(wire.accepts(), 1);
}

#[tokio::test]
async fn ambiguous_subscription_error_keeps_the_reservation() {
    let wire = Wire::new([Action::Http {
        status: 400,
        headers: vec![],
        chunks: vec![r#"{"error":"unknown","error":"invalid_grant"}"#.into()],
    }])
    .await;
    let set = copilot_set(true);
    let store = Store::new(set.clone(), Ack::Normal);
    let session = copilot::connect(client(&wire), set.scope().clone(), store.clone()).unwrap();
    assert!(copilot::discover_copilot_models(&session).await.is_err());
    assert!(matches!(store.record(), AtomicRecord::Reserved(_)));
    assert_eq!(store.resolves.load(Ordering::SeqCst), 0);
    assert_eq!(wire.accepts(), 1);
}

#[tokio::test]
async fn chatgpt_rejects_a_token_for_another_attempt() {
    let mut flow =
        chatgpt::PendingChatGptAuth::new(&Uuid::new_v4().urn().to_string(), "Test", 1455, None)
            .unwrap();
    let url = flow.authorization_url();
    let mut doc = claims(&url, "https://auth.openai.com");
    doc["nonce"] = "wrong".into();
    let wire = Wire::new([ok(&json!({
        "access_token": ACCESS_OLD, "refresh_token": REFRESH_OLD, "id_token": direct(&doc),
    }))])
    .await;
    let cb = format!("{}&client_id=public", callback(&url));
    assert_eq!(
        flow.exchange_from_callback(&client(&wire), &cb)
            .await
            .unwrap_err(),
        LoginError::Identity
    );
}

#[tokio::test]
async fn simultaneous_codex_challenges_share_one_refresh_and_each_replay_once() {
    let blocked = || {
        let (release, rx) = oneshot::channel();
        let mut action = denial(json!({}));
        if let Action::Http { chunks, .. } = &mut action {
            chunks.insert(0, Segment::Pause(rx));
        }
        (release, action)
    };
    let (first, a) = blocked();
    let (second, b) = blocked();
    let wire = Wire::new([a, b, refreshed_token(), success(), success()]).await;
    let set = codex_set();
    let store = Sdk::new(set.clone());
    let session = codex::connect(client(&wire), set.scope().clone(), store.clone()).unwrap();
    let left = session
        .responses("one", TransportLimits::default())
        .unwrap();
    let right = session
        .responses("two", TransportLimits::default())
        .unwrap();
    let (left_budget, right_budget) = (Admission::default(), Admission::default());
    let (a, b, ()) = tokio::join!(
        run(&left, &left_budget, Some(true)),
        run(&right, &right_budget, Some(true)),
        async {
            wire.wait_for(2).await;
            first.send(()).unwrap();
            second.send(()).unwrap();
        }
    );
    assert_complete(&a.unwrap(), &left_budget, Transport::Http);
    assert_complete(&b.unwrap(), &right_budget, Transport::Http);
    assert_eq!(store.saves.lock().unwrap().len(), 1);
    let trace = http(&wire);
    assert_eq!(trace.len(), 5);
    assert_eq!(trace[2].line, "POST /oauth/token HTTP/1.1");
    for req in &trace[..2] {
        sent(req, ACCESS_OLD);
        assert!(trace[3..].iter().any(|replay| replay.body == req.body));
    }
    for req in &trace[3..] {
        sent(req, ACCESS_NEW);
    }
}

#[tokio::test]
async fn chatgpt_revoked_refresh_requires_login_instead_of_reconciliation() {
    let wire = Wire::new([Action::json_error(
        400,
        &json!({"error":"refresh_token_reused"}),
    )])
    .await;
    let set = chatgpt::OpenAiChatGptCredentials {
        client_id: "registered".into(),
        access_token: direct(&json!({"exp":1})),
        refresh_token: REFRESH_OLD.into(),
        id_token: None,
        scope: "chatgpt.tokens.use.direct".into(),
    }
    .into_set("source".into(), "alice".into(), 1)
    .unwrap();
    let session = chatgpt::connect(client(&wire), set.scope().clone(), Sdk::new(set)).unwrap();
    let model = session
        .responses("demo", TransportLimits::default())
        .unwrap();
    let err = run(&model, &Admission::default(), None).await.unwrap_err();
    assert_eq!(err.failure.retry_hint, Some(RetryHint::Never));
    assert_eq!(err.failure.code, "oauth_reauthenticate");
    assert_eq!(wire.accepts(), 1);
}
