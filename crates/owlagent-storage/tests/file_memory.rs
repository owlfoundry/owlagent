use owlagent_storage::{
    StoreError,
    memory::file::{
        ChangeSet, DEFAULT_WRITE_BYTES, ExpectedFile, FileConflictKind, FileDependencies,
        FileMemoryStore, FileMutation, FileMutationOutcome, MutationOrigin,
    },
    reference::{InMemoryFileStore, LocalDirFileStore},
};

const ORIGIN: MutationOrigin<'static> = MutationOrigin {
    conversation: "conformance",
    operation: "write",
};

fn write(path: &str, expected: ExpectedFile, text: &str) -> FileMutation {
    FileMutation::Write {
        path: path.into(),
        expected,
        text: text.into(),
    }
}

async fn put(
    store: &dyn FileMemoryStore,
    path: &str,
    expected: ExpectedFile,
    text: &str,
) -> String {
    let FileMutationOutcome::Applied {
        entry: Some(entry), ..
    } = store
        .mutate(
            ORIGIN,
            &FileDependencies::new(),
            write(path, expected, text),
        )
        .await
        .unwrap()
    else {
        panic!("write should apply")
    };
    entry.version
}

async fn conformance(store: &dyn FileMemoryStore, outside: &dyn FileMemoryStore) {
    let source = "---\ndescription: Planning notes\nunrelated: [a, b]\n---\n日本語";
    let first = put(store, "a.md", ExpectedFile::Absent, source).await;
    let v_b = put(store, "b.md", ExpectedFile::Absent, "same contents").await;
    let view = store.read("a.md", source.len() - 2).await.unwrap().unwrap();
    assert!(view.truncated && !view.text.ends_with('語'));
    assert_eq!(view.entry.version, first);
    assert_eq!(view.entry.description.as_deref(), Some("Planning notes"));
    let listing = store.changes(None).await.unwrap();
    assert_eq!(
        store.changes(Some(&listing.cursor)).await.unwrap().changes,
        ChangeSet::Unchanged
    );
    let external = put(
        outside,
        "a.md",
        ExpectedFile::Version(first.clone()),
        "changed outside",
    )
    .await;
    let deps = FileDependencies::from([("a.md".into(), ExpectedFile::Version(first))]);
    let outcome = store
        .mutate(
            ORIGIN,
            &deps,
            write("b.md", ExpectedFile::Version(v_b.clone()), "same contents"),
        )
        .await
        .unwrap();
    let FileMutationOutcome::Conflict(conflict) = outcome else {
        panic!("dependency wins even for a no-op")
    };
    assert_eq!(conflict.kind, FileConflictKind::ReadConflict);
    assert!(!format!("{conflict:?}").contains("changed outside"));
    assert_eq!(conflict.current.unwrap().entry.version, external);
    assert_eq!(
        store.changes(Some(&listing.cursor)).await.unwrap().changes,
        ChangeSet::FullResync
    );
    assert!(matches!(
        store
            .mutate(
                ORIGIN,
                &FileDependencies::from([("absent.txt".into(), ExpectedFile::Absent)]),
                FileMutation::Move {
                    from: "b.md".into(),
                    source_version: v_b.clone(),
                    to: "dir/moved.md".into()
                }
            )
            .await
            .unwrap(),
        FileMutationOutcome::Applied { changed: true, .. }
    ));
    let list = outside.list().await.unwrap();
    assert_eq!(
        list.iter()
            .map(|entry| entry.path.as_str())
            .collect::<Vec<_>>(),
        ["a.md", "dir/moved.md"]
    );
    assert_eq!(list[1].version, v_b);
    assert_eq!(list[1].description.as_deref(), Some("same contents"));
    for (path, text) in [
        ("dir", "leaf"),
        ("./escape", "leaf"),
        ("e\u{301}.txt", "non-NFC"),
        ("yaml.md", "---\n- sequence\n---\n"),
    ] {
        assert_eq!(
            store
                .mutate(
                    ORIGIN,
                    &FileDependencies::new(),
                    write(path, ExpectedFile::Absent, text)
                )
                .await,
            Err(StoreError::InvalidRef)
        );
    }
}

#[tokio::test]
async fn stores_share_the_same_atomic_contract() {
    let in_memory = InMemoryFileStore::default();
    conformance(&in_memory, &in_memory).await;
    let root = tempfile::tempdir().unwrap();
    let directory = LocalDirFileStore::open(root.path(), "scope", DEFAULT_WRITE_BYTES)
        .await
        .unwrap();
    let outside = LocalDirFileStore::open(root.path(), "scope", 1)
        .await
        .unwrap();
    // Inbound external change needs a normal limit, but the lowered-limit handle can still read the result.
    let writer = LocalDirFileStore::open(root.path(), "scope", DEFAULT_WRITE_BYTES)
        .await
        .unwrap();
    conformance(&directory, &writer).await;
    assert_eq!(
        outside
            .read("dir/moved.md", usize::MAX)
            .await
            .unwrap()
            .unwrap()
            .text,
        "same contents"
    );
    let unrelated = LocalDirFileStore::open(root.path(), "other tenant", 1)
        .await
        .unwrap()
        .list()
        .await
        .unwrap();
    assert_eq!(unrelated.len(), 0);
}

#[tokio::test]
async fn directory_process_cas() {
    if let Some(root) = std::env::var_os("OWL_MEMORY_CAS_DIRECTORY") {
        let store =
            LocalDirFileStore::open(std::path::PathBuf::from(root), "scope", DEFAULT_WRITE_BYTES)
                .await
                .unwrap();
        let (version, text) = (
            std::env::var("OWL_MEMORY_CAS_VERSION").unwrap(),
            std::env::var("OWL_MEMORY_CAS_VALUE").unwrap(),
        );
        let result = store
            .mutate(
                ORIGIN,
                &FileDependencies::new(),
                write("file", ExpectedFile::Version(version), &text),
            )
            .await
            .unwrap();
        match result {
            FileMutationOutcome::Applied { changed: true, .. } => println!("CAS applied"),
            FileMutationOutcome::Conflict(conflict)
                if conflict.kind == FileConflictKind::VersionMismatch =>
            {
                println!("CAS rejected");
            }
            _ => panic!("expected applied or CAS rejected"),
        }
        return;
    }
    let root = tempfile::tempdir().unwrap();
    let directory = LocalDirFileStore::open(root.path(), "scope", DEFAULT_WRITE_BYTES)
        .await
        .unwrap();
    let version = put(&directory, "file", ExpectedFile::Absent, "initial").await;
    let children: Vec<_> = ["left", "right"]
        .into_iter()
        .map(|value| {
            std::process::Command::new(std::env::current_exe().unwrap())
                .args(["--exact", "directory_process_cas", "--nocapture"])
                .env("OWL_MEMORY_CAS_DIRECTORY", root.path())
                .env("OWL_MEMORY_CAS_VERSION", &version)
                .env("OWL_MEMORY_CAS_VALUE", value)
                .stdout(std::process::Stdio::piped())
                .spawn()
                .unwrap()
        })
        .collect();
    let mut output = String::new();
    for child in children {
        let child = child.wait_with_output().unwrap();
        assert!(child.status.success());
        output.push_str(std::str::from_utf8(&child.stdout).unwrap());
    }
    assert_eq!(output.matches("CAS applied").count(), 1);
    assert_eq!(output.matches("CAS rejected").count(), 1);
    assert_ne!(
        directory
            .read("file", 64)
            .await
            .unwrap()
            .unwrap()
            .entry
            .version,
        version
    );
}

#[cfg(unix)]
#[tokio::test]
async fn directory_rejects_linked_root() {
    let root = tempfile::tempdir().unwrap();
    let shadow = tempfile::tempdir().unwrap();
    let link = root.path().join("alias");
    std::os::unix::fs::symlink(shadow.path(), &link).unwrap();
    assert!(matches!(
        LocalDirFileStore::open(link, "scope", DEFAULT_WRITE_BYTES).await,
        Err(StoreError::Integrity)
    ));
    assert!(std::fs::read_dir(shadow.path()).unwrap().next().is_none());
}
