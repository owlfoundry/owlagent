use serde_json::{Value, json};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpStream,
    time::timeout,
};
use tokio_tungstenite::client_async;

use super::{Replay, WAIT};
use crate::schema::{Cassette, Ids};

fn http_fixture() -> Value {
    json!({"version":1,"source":"synthetic","interactions":[{
        "request":{"method":"GET","path":"/fixture","query":[],"headers":[],"body":null},
        "response":{"status":200,"headers":[],"http":{"body":"success","cuts":[2],"end":"eof"}}
    }]})
}

fn cassette(value: &Value) -> Cassette {
    Cassette::parse(value.to_string().as_bytes()).unwrap()
}

async fn send(wire: &Replay, request: &[u8]) -> Vec<u8> {
    timeout(WAIT, async {
        let mut tcp = TcpStream::connect(wire.addr()).await.unwrap();
        tcp.write_all(request).await.unwrap();
        tcp.shutdown().await.unwrap();
        let mut response = vec![];
        tcp.read_to_end(&mut response).await.unwrap();
        response
    })
    .await
    .unwrap()
}

#[tokio::test]
async fn request_mismatch_sends_no_reply_and_surfaces_at_finish() {
    let wire = Replay::start(cassette(&http_fixture())).await;
    let reply = send(&wire, b"GET /wrong HTTP/1.1\r\nHost: localhost\r\n\r\n").await;
    assert_eq!(reply.len(), 0);
    assert!(
        wire.finish()
            .await
            .unwrap_err()
            .contains("request method, path or ordered query mismatch")
    );
}

#[tokio::test]
async fn rejects_unconsumed_and_surplus_connections() {
    let wire = Replay::start(cassette(&http_fixture())).await;
    assert!(wire.finish().await.unwrap_err().contains("unconsumed"));

    let wire = Replay::start(cassette(&http_fixture())).await;
    assert!(
        send(&wire, b"GET /fixture HTTP/1.1\r\nHost: localhost\r\n\r\n")
            .await
            .starts_with(b"HTTP/1.1 200")
    );
    let _extra = TcpStream::connect(wire.addr()).await.unwrap();
    assert_eq!(
        wire.finish().await.unwrap_err(),
        "unexpected extra connection"
    );
}

#[tokio::test]
async fn rejects_early_websocket_eof() {
    let mut value = http_fixture();
    value["interactions"][0]["response"] = json!({"status":101,"headers":[],"ws":[
        {"dir":"client","opcode":"text","payload":{"type":"create"}},
        {"dir":"server","opcode":"loss","payload":null}
    ]});
    value["interactions"][0]["request"]["headers"] = json!([]);
    let wire = Replay::start(cassette(&value)).await;
    let tcp = TcpStream::connect(wire.addr()).await.unwrap();
    let (ws, _) = timeout(WAIT, client_async(wire.ws("/fixture"), tcp))
        .await
        .unwrap()
        .unwrap();
    drop(ws);
    assert!(
        wire.finish()
            .await
            .unwrap_err()
            .contains("expected client text")
    );
}

#[test]
fn cassette_rejects_authentication_values_and_unknown_query_fields() {
    for (key, value) in [
        ("authorization", "Bearer never-store"),
        ("x-api-key", "never-store"),
        ("cookie", "never-store"),
    ] {
        let mut value_json = http_fixture();
        value_json["interactions"][0]["request"]["headers"] = json!([[key, value]]);
        assert!(
            Cassette::parse(value_json.to_string().as_bytes())
                .err()
                .unwrap()
                .contains("credential-free")
        );
    }
    let mut value_json = http_fixture();
    value_json["interactions"][0]["request"]["query"] = json!([["token", "never-store"]]);
    assert!(
        Cassette::parse(value_json.to_string().as_bytes())
            .err()
            .unwrap()
            .contains("query key")
    );
}

#[test]
fn matching_preserves_presence_array_order_and_distinct_id_domains() {
    let mut ids = Ids::default();
    assert!(ids.check(&json!({"x":null}), &json!({})).is_err());
    assert!(ids.check(&json!({"x":null}), &json!({"x":0})).is_err());
    assert!(ids.check(&json!([1, 2]), &json!([2, 1])).is_err());
    let first = json!("@id:item:item_a");
    let second = json!("@id:item:item_b");
    let call = json!("@id:call:call_a");
    ids.check(&first, &json!("dynamic")).unwrap();
    assert!(ids.check(&second, &json!("dynamic")).is_err());
    assert!(ids.check(&first, &json!("wrong")).is_err());
    ids.check(&call, &json!("dynamic")).unwrap();
    let mut outgoing = json!([first, second, call]);
    ids.materialize(&mut outgoing).unwrap();
    assert_eq!(outgoing, json!(["dynamic", "item_b", "dynamic"]));
}
