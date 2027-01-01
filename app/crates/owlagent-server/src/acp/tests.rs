use super::{Steer, observe};
use crate::display::DisplaySink;
use crate::{
    WorkerCommand,
    codeact::SubprocessCodeActRuntime,
    credentials::CredentialRegistry,
    db::{Db, Writer},
    http::{App, Auth, Shared},
    realtime::LiveThreadHub,
};
use futures_util::poll;
use owlagent::{
    core::{HistoryScope, LineageId, RunId, ThreadId},
    storage::{reference::LocalDirStateBlobStore, state::StateStoreConfig},
};
use owlagent::{
    harness::subagents::acp::{Observation, ObservedSession, PromptControls},
    stream_protocol::acp::AcpRunStream,
};
use serde_json::json;
use std::{path::Path, sync::Arc, time::Duration};
use tokio::sync::{mpsc, oneshot, watch};
use tokio_util::sync::CancellationToken;

const THREAD: &str = "thread_flush_barrier";
const RUN: &str = "run_flush_barrier";
const SESSION: &str = "peer_session";

async fn display_app(root: &Path) -> (Shared, Writer) {
    let (db, writer) = Db::open(&root.join("state.db")).unwrap();
    let addr = "127.0.0.1:0".parse().unwrap();
    let (status, _) = crate::discovery(addr, true, None, None, false).unwrap();
    db.write(|tx| {
        tx.execute(
            "INSERT INTO threads(thread_id,lineage_id,kind,created_at,updated_at,activity_at,touched_at)
             VALUES(?1,?1,'root','0','0','0','0')",
            [THREAD],
        )?;
        tx.execute(
            "INSERT INTO runs(run_id,thread_id,instance_id,writer_epoch,composition_digest,status,started_at)
             VALUES(?1,?2,'fixture',1,'fixture','running','0')",
            [RUN, THREAD],
        )?;
        Ok(())
    })
    .await
    .unwrap();
    let hub = Arc::new(LiveThreadHub::new(status.instance_id.clone()));
    let blobs = Arc::new(
        LocalDirStateBlobStore::open(
            root.join("blobs"),
            StateStoreConfig {
                scope: "fixture".into(),
                authorize: Arc::new(|_, _| true),
            },
        )
        .await
        .unwrap(),
    );
    let executions = crate::executions::open(
        db.clone(),
        blobs.clone(),
        status.instance_id.clone(),
        hub.clone(),
    )
    .await
    .unwrap();
    let app = Arc::new(App {
        started: std::time::Instant::now(),
        root: root.into(),
        share_computer: true,
        host: crate::host::HostSharing::new().unwrap(),
        sources: std::sync::Mutex::default(),
        hub,
        display_cache: Arc::default(),
        credentials: CredentialRegistry::open(root).unwrap(),
        prices: owlagent::PriceCache::builder().open().await.unwrap(),
        blobs,
        blob_users: Arc::default(),
        objects: crate::native_objects::ObjectCatalogs::default(),
        workers: Arc::new(SubprocessCodeActRuntime::new(WorkerCommand {
            program: std::env::current_exe().unwrap(),
            args: vec![],
        })),
        executions,
        envd: crate::envd::LocalEnvdManager::default(),
        browsers: crate::browser::BrowserRegistry::default(),
        computer: crate::computer::ComputerSessionLock::default(),
        runs: crate::runs::RunSupervisor::default(),
        scheduler: crate::schedules::Scheduler::default(),
        bot: tokio::sync::Notify::new(),
        push: crate::push::Sender::new().0,
        thread_bus: crate::thread_bus::ThreadBus::default(),
        side: crate::side::SideSessionManager::default(),
        acp: crate::acp::AcpSessionPool::default(),
        mcp: crate::mcp::McpManager::default(),
        interactions: crate::mcp::interactions::McpInteractionBroker::default(),
        tasks: tokio_util::task::TaskTracker::new(),
        auxiliary: crate::auxiliary::Jobs::default(),
        organizer: crate::memory_organizer::Organizer::default(),
        db,
        config: watch::channel(crate::config::Config::default()).1,
        status,
        stop: CancellationToken::new(),
        auth: Auth::new(None, addr),
        deployment: None,
    });
    (app, writer)
}

fn chunk(text: &str) -> Observation {
    Observation {
        incarnation: "peer".into(),
        prompt_request: 1,
        session_id: SESSION.into(),
        session: ObservedSession::Root,
        update: json!({"sessionUpdate":"agent_message_chunk","content":{"type":"text","text":text}}),
    }
}

#[tokio::test]
async fn closing_during_setup_rejects_only_offers_still_in_the_buffer() {
    let (_, peer) = PromptControls::new(CancellationToken::new());
    let (steer, mut offers) = Steer::channel(peer);
    let dispatched = steer.send(vec![], None, "dispatched".into());
    tokio::pin!(dispatched);
    assert!(poll!(&mut dispatched).is_pending());
    let in_flight = offers.receive.try_recv().unwrap();
    let buffered = steer.send(vec![], None, "buffered".into());
    tokio::pin!(buffered);
    assert!(poll!(&mut buffered).is_pending());

    drop(offers);
    assert!(buffered.await.unwrap().is_none());
    drop(in_flight);
    assert!(dispatched.await.is_err());
}

#[tokio::test]
async fn barrier_flushes_only_the_frozen_observation_prefix() {
    let dir = tempfile::tempdir().unwrap();
    let (app, writer) = display_app(dir.path()).await;
    let mut sink = DisplaySink::new(
        &app,
        &HistoryScope {
            thread_id: ThreadId::new(THREAD),
            lineage_id: LineageId::new(THREAD),
        },
        &RunId::new(RUN),
    );
    let (_, start) = AcpRunStream::start(
        THREAD.into(),
        RUN.into(),
        SESSION.into(),
        "peer".into(),
        1,
        None,
    );
    sink.write(&app, vec![start], &[], vec![], None)
        .await
        .unwrap();
    let (writer_blocked, blocked) = oneshot::channel();
    let (resume, writer_resume) = oneshot::channel();
    let db = app.db.clone();
    let hold_writer = tokio::spawn(async move {
        db.barrier(move |_| {
            writer_blocked.send(()).unwrap();
            writer_resume.blocking_recv()?;
            Ok(())
        })
        .await
    });
    blocked.await.unwrap();

    let (send, observations) = mpsc::channel(8);
    for text in ["first", " second"] {
        send.try_send(chunk(text)).unwrap();
    }
    let (flush, flushes) = mpsc::channel(1);
    let (ack, acknowledged) = oneshot::channel();
    flush.try_send(ack).unwrap();
    let (_, peer) = PromptControls::new(app.stop.clone());
    let (_steer, offers) = Steer::channel(peer);
    {
        let mut saw_prompt = false;
        let driver = observe(
            &app,
            &mut sink,
            observations,
            flushes,
            mpsc::channel(1).1,
            None,
            offers,
            THREAD.into(),
            RUN.into(),
            SESSION.into(),
            None,
            true,
            None,
            false,
            false,
            &mut saw_prompt,
        );
        tokio::pin!(driver);
        assert!(poll!(&mut driver).is_pending());
        assert_eq!(
            send.capacity(),
            7,
            "the first chunk is blocked on its initial display write"
        );
        // Both channels were ready at the first poll. Keep writing while the first
        // commit is blocked; none of these chunks belongs to the frozen prefix.
        for text in [" late one", " late two", " late three"] {
            send.try_send(chunk(text)).unwrap();
        }
        resume.send(()).unwrap();
        tokio::time::timeout(Duration::from_secs(5), async {
            tokio::select! {
                biased;
                result = acknowledged => result.unwrap(),
                _ = &mut driver => panic!("observation channel is still open"),
            }
        })
        .await
        .expect("flush ACK starved");
        let deltas = app.db.read(|db| {
            Ok(db.prepare("SELECT json_extract(event_json,'$.delta') FROM display_journal
                           WHERE run_id=? AND json_extract(event_json,'$.type')='TEXT_MESSAGE_CONTENT'
                           ORDER BY position")?
                .query_map([RUN], |row| row.get::<_, String>(0))?
                .collect::<rusqlite::Result<Vec<_>>>()?)
        }).await.unwrap();
        assert_eq!(deltas, ["first", " second"]);
        // The late observations remain valid and are flushed on stream close.
        drop(send);
        assert_eq!(driver.await.1, "first second late one late two late three");
    }
    hold_writer.await.unwrap().unwrap();
    app.blobs.close().await;
    drop(app);
    writer.join().await.unwrap();
}
