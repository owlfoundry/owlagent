use super::{CredentialRegistry, Server, data, done, segment};
use crate::checkpoint;
use owlagent::{
    core::Message,
    model::{
        ProviderEvent, ProviderMetadataUpdate,
        testing::{ScriptedModel, Step, fixture_profile},
    },
};
use serde_json::json;
use std::path::Path;
use std::sync::Arc;

fn open_with_model(
    model: Arc<ScriptedModel>,
) -> impl FnOnce(&Path) -> anyhow::Result<CredentialRegistry> + Send + 'static {
    move |root| {
        let registry = CredentialRegistry::open(root)?;
        *registry.fixture.lock().unwrap() = Some(model);
        Ok(registry)
    }
}

#[tokio::test]
async fn rebind_commits_a_distinct_fenced_cut_before_the_next_run() {
    let dir = tempfile::tempdir().unwrap();
    let mut turn = done();
    turn.insert(
        0,
        Step::Emit(ProviderEvent::Metadata {
            update: ProviderMetadataUpdate {
                provider_response_id: Some("old-provider-response".into()),
                ..Default::default()
            },
            usage: None,
            native_effects: vec![],
        }),
    );
    let first = Arc::new(ScriptedModel::from_steps([turn]));
    let server = Server::start(dir.path(), open_with_model(first)).await;
    let thread = data(server.post("threads", &json!({}))).await;
    let id = thread["thread_id"].as_str().unwrap();
    let mut focus = server.focus(id).await;
    data(server.post(&format!("threads/{id}/runs"), &json!({"parts":["first"]}))).await;
    segment(&mut focus, "completed").await;
    server.stop().await;

    let root = dir.path().join("data");
    let db = rusqlite::Connection::open(root.join("state.db")).unwrap();
    let old_digest: String = db
        .query_row(
            "SELECT selected_checkpoint_digest FROM threads WHERE thread_id=?",
            [id],
            |row| row.get(0),
        )
        .unwrap();
    let cas = crate::cas::Cas::new(&root);
    let old =
        checkpoint::load(cas.lease(crate::cas::Kind::Checkpoint, old_digest).unwrap()).unwrap();
    assert!(old.state().history.messages.iter().any(|m| matches!(m, Message::Response(r) if r.provider_response_id.as_deref() == Some("old-provider-response"))));

    let mut next = fixture_profile();
    next.route.model_id = "second-fixture".into();
    next.route.origin.model = Some("second-fixture".into());
    let second = Arc::new(ScriptedModel::from_steps([done()]).with_profile(next));
    let server = Server::start(dir.path(), open_with_model(second.clone())).await;
    let mut focus = server.focus(id).await;
    let after =
        data(server.post(&format!("threads/{id}/runs"), &json!({"parts":["second"]}))).await;
    segment(&mut focus, "completed").await;
    let run = after["run_id"].as_str().unwrap();
    let (writer_epoch, digest): (u64, String) = db.query_row(
        "SELECT runs.writer_epoch, receipts.digest FROM runs JOIN publication_receipts receipts ON receipts.cut_id=runs.predecessor_cut_id WHERE runs.run_id=? AND receipts.run_id LIKE 'rebind_%'",
        [run], |row| Ok((row.get(0)?, row.get(1)?)),
    ).unwrap();
    let rebound =
        checkpoint::load(cas.lease(crate::cas::Kind::Checkpoint, digest).unwrap()).unwrap();
    assert_eq!(rebound.predecessor_cut_id(), Some(old.cut_id()));
    assert_eq!(rebound.writer_epoch(), old.writer_epoch() + 1);
    assert_eq!(writer_epoch, rebound.writer_epoch() + 1);
    assert_eq!(
        rebound.state().model_profile.route.model_id,
        "second-fixture"
    );
    assert_eq!(
        rebound.state().history.messages.len(),
        old.state().history.messages.len()
    );
    assert!(
        rebound
            .state()
            .history
            .messages
            .iter()
            .all(|m| !matches!(m, Message::Response(r) if r.provider_response_id.is_some()))
    );
    let seen = second.received();
    assert_eq!(seen.len(), 1);
    assert!(seen[0].0.history().messages.len() > old.state().history.messages.len());
    server.stop().await;
}
