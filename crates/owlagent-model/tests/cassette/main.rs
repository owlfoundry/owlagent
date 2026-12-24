#[path = "../common/mod.rs"]
mod common;
mod openai;
mod providers;
#[cfg(feature = "realtime")]
mod realtime;
mod recorder;
mod replay;
mod schema;
mod scrub;
mod snapshots;

use std::{
    collections::BTreeSet,
    fs,
    path::{Path, PathBuf},
};

use replay::Replay;
use schema::Cassette;

// The same registration generates the test entrypoints and the corpus inventory.
macro_rules! cases {
    ($($(#[$gate:meta])? $test:ident: $scenario:path => $case:literal),+ $(,)?) => {
        const CASES: &[&str] = &[$($case),+];
        $(
            $(#[$gate])?
            #[tokio::test]
            async fn $test() { $scenario($case).await; }
        )+
    };
}

cases! {
    anthropic_signed_tool_cache: providers::signed_tool_cache => "anthropic/signed_tool_cache",
    google_gla_signed: providers::gla_signed => "google/gla_signed",
    google_vertex_media: providers::vertex_media => "google/vertex_media",
    chat_cut: openai::cut => "openai_chat/cut",
    chat_tool_tail: openai::tool_tail => "openai_chat/tool_tail",
    #[cfg(feature = "realtime")]
    realtime_duplex: realtime::duplex => "openai_realtime/duplex",
    responses_input_limit: openai::input_limit => "openai_responses/input_limit",
    responses_rate_limit: openai::rate_limit => "openai_responses/rate_limit",
    responses_text_cache: openai::text_cache => "openai_responses/text_cache",
    responses_ws_tool: openai::ws_tool => "openai_responses/ws_tool",
}

fn fixture_dir() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/cassettes")
}

pub(crate) fn is_peer_disconnect(error: &std::io::Error) -> bool {
    matches!(
        error.kind(),
        std::io::ErrorKind::BrokenPipe
            | std::io::ErrorKind::ConnectionReset
            | std::io::ErrorKind::ConnectionAborted
    )
}

fn load(case: &str) -> Cassette {
    assert!(CASES.contains(&case));
    Cassette::parse(&fs::read(fixture_dir().join(format!("{case}.json"))).unwrap()).unwrap()
}

async fn replay(case: &str) -> Replay {
    Replay::start(load(case)).await
}

#[test]
fn registered_cassettes_are_valid_and_have_no_orphans() {
    let root = fixture_dir();
    let mut found = BTreeSet::new();
    for route in fs::read_dir(&root).unwrap() {
        let route = route.unwrap();
        if route.file_name() == "README.md" {
            continue;
        }
        assert!(route.file_type().unwrap().is_dir());
        for file in fs::read_dir(route.path()).unwrap() {
            let file = file.unwrap();
            let path = file.path();
            assert!(file.file_type().unwrap().is_file());
            assert_eq!(path.extension().unwrap(), "json");
            let case = format!(
                "{}/{}",
                route.file_name().to_str().unwrap(),
                path.file_stem().unwrap().to_str().unwrap()
            );
            assert!(found.insert(case));
        }
    }
    assert_eq!(found.iter().map(String::as_str).collect::<Vec<_>>(), CASES);
    for case in CASES {
        if let Some(parent) = load(case).derived_from {
            assert!(!parent.eq(case) && CASES.contains(&parent.as_str()));
        }
    }
}
