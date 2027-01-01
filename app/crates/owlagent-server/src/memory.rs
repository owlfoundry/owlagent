//! Owner-visible revisions around the SDK's atomic, version-checked File Memory store.
use crate::{
    db::Db,
    http::{ApiResult, Shared, fail, require},
    now,
};
use anyhow::{Context, Result};
use axum::{
    Json, Router,
    extract::{Path, Query, State},
    http::StatusCode as Code,
    routing::get,
};
use owlagent::storage::{
    StoreError, StoreFuture,
    memory::{
        MemoryEgress,
        file::{
            DEFAULT_WRITE_BYTES, ExpectedFile, FileChanges, FileDependencies, FileEntry,
            FileMemoryStore, FileMutation, FileMutationOutcome, FileView, MutationOrigin,
            validate_path,
        },
    },
    reference::LocalDirFileStore,
};
use owlagent_protocol::{
    MemoryFile, MemoryRestore, MemoryRevision, MemoryRevisionPage, MemoryScope, MemoryWrite,
};
use rusqlite::{Connection, OptionalExtension, params};
use serde::{Deserialize, Serialize};
use std::{
    fs::{self, File, OpenOptions},
    path::PathBuf,
    sync::Arc,
};

#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) enum Scope {
    Global,
    Project(String),
    Bot,
}

impl Scope {
    pub fn key(&self) -> String {
        match self {
            Self::Global => "global".into(),
            Self::Bot => "bot".into(),
            Self::Project(project) => format!("project:{project}"),
        }
    }

    pub fn store_key(&self) -> String {
        if let Self::Project(id) = self {
            format!("project/{id}")
        } else {
            self.key()
        }
    }

    fn parse(app: &Shared, scope: &str) -> Result<Self> {
        require(
            app.config.borrow().resolved.root.memory.enabled,
            Code::NOT_FOUND,
        )?;
        match scope {
            "global" => Ok(Self::Global),
            "bot" => Ok(Self::Bot),
            scope => scope
                .strip_prefix("project:")
                .filter(|id| app.config.borrow().resolved.root.projects.contains_key(*id))
                .map(|id| Self::Project(id.into()))
                .ok_or_else(|| fail(Code::NOT_FOUND)),
        }
    }

    pub fn directory(&self, root: &std::path::Path) -> PathBuf {
        let memory = root.join("memory");
        match self {
            Self::Global => memory.join("global"),
            Self::Bot => memory.join("bot"),
            Self::Project(id) => memory.join("projects").join(id),
        }
    }

    pub fn observation(&self, db: &Connection) -> Result<String> {
        let name = self.key();
        let id = crate::threads::new_id("memory");
        let time = now()?;
        db.execute("INSERT INTO threads(thread_id,lineage_id,kind,auto_followup,memory_scope,created_at,updated_at,activity_at,touched_at)
            VALUES (?1,?2,'root',0,?3,?4,?4,?4,?4) ON CONFLICT(memory_scope) WHERE memory_scope IS NOT NULL DO NOTHING",
            params![id,crate::threads::new_id("lineage"),name,time])?;
        Ok(db.query_row(
            "SELECT thread_id FROM threads WHERE memory_scope=?",
            [name],
            |r| r.get(0),
        )?)
    }
}

#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
struct Image {
    version: String,
    content: String,
}

impl From<FileView> for Image {
    fn from(view: FileView) -> Self {
        Self {
            version: view.entry.version,
            content: view.text,
        }
    }
}

#[derive(Serialize, Deserialize)]
struct Change {
    path: String,
    before: Option<Image>,
    after: Option<Image>,
}

#[derive(Serialize, Deserialize)]
struct Intent {
    operation: String,
    changes: Vec<Change>,
}

#[derive(Clone)]
pub(crate) struct Store {
    inner: Arc<LocalDirFileStore>,
    dir: PathBuf,
    scope: String,
    db: Db,
    hub: Arc<crate::realtime::LiveThreadHub>,
}

impl Store {
    pub async fn open(app: &Shared, scope: &Scope) -> Result<Arc<Self>> {
        let dir = scope.directory(&app.root);
        crate::files::private_dir(&dir)?;
        let key = scope.key();
        let inner =
            LocalDirFileStore::open(dir.clone(), &scope.store_key(), DEFAULT_WRITE_BYTES).await?;
        Ok(Arc::new(Self {
            inner: Arc::new(inner),
            dir,
            scope: key,
            db: app.db.clone(),
            hub: app.hub.clone(),
        }))
    }

    async fn gate(&self) -> Result<File, StoreError> {
        let path = self.dir.join("mutation.lock");
        tokio::task::spawn_blocking(move || {
            let file = OpenOptions::new()
                .create(true)
                .truncate(false)
                .read(true)
                .write(true)
                .open(path)
                .map_err(|_| StoreError::Io)?;
            file.try_lock().map_err(|error| match error {
                fs::TryLockError::WouldBlock => StoreError::Busy,
                fs::TryLockError::Error(_) => StoreError::Io,
            })?;
            Ok(file)
        })
        .await
        .map_err(|_| StoreError::Io)?
    }

    async fn reconcile_before_read(&self) -> Result<(), StoreError> {
        let scope = self.scope.clone();
        let pending: bool = self
            .db
            .read(move |db| {
                Ok(db.query_row(
                    "SELECT EXISTS(SELECT 1 FROM memory_mutation_intents WHERE scope=?)",
                    [scope],
                    |r| r.get(0),
                )?)
            })
            .await
            .map_err(|_| StoreError::Io)?;
        if pending {
            let _gate = self.gate().await?;
            self.reconcile().await?;
        }
        Ok(())
    }

    async fn image(&self, path: &str) -> Result<Option<Image>, StoreError> {
        let view = self.inner.read(path, DEFAULT_WRITE_BYTES).await?;
        if view.as_ref().is_some_and(|view| view.truncated) {
            return Err(StoreError::InvalidLimit);
        }
        Ok(view.map(Image::from))
    }

    async fn reconcile(&self) -> Result<(), StoreError> {
        let scope = self.scope.clone();
        let intent = self
            .db
            .read(move |db| {
                Ok(db
                    .query_row(
                        "SELECT intent_json FROM memory_mutation_intents WHERE scope=?",
                        [scope],
                        |r| r.get::<_, String>(0),
                    )
                    .optional()?
                    .map(|text| serde_json::from_str::<Intent>(&text))
                    .transpose()?)
            })
            .await
            .map_err(|_| StoreError::Io)?;
        let Some(intent) = intent else {
            return Ok(());
        };
        let (mut before, mut after) = (true, true);
        for change in &intent.changes {
            let current = self.image(&change.path).await?;
            before &= current == change.before;
            after &= current == change.after;
        }
        if !before && !after {
            return Err(StoreError::OutcomeUnknown);
        }
        self.close_intent(after.then_some(intent)).await
    }

    async fn close_intent(&self, applied: Option<Intent>) -> Result<(), StoreError> {
        let scope = self.scope.clone();
        let hub = self.hub.clone();
        self.db.publish(move |tx| {
            let mut changed = false;
            if let Some(intent) = applied {
                let time = now()?;
                for change in intent.changes {
                    if change.before == change.after { continue; }
                    changed = true;
                    let previous = change.before.as_ref().map(|image| image.version.as_str());
                    if let Some(image) = &change.before {
                        let latest = tx.query_row("SELECT version FROM memory_revisions WHERE scope=?1 AND path=?2 ORDER BY seq DESC LIMIT 1",
                            params![scope,change.path], |row| row.get::<_, Option<String>>(0)).optional()?.flatten();
                        if latest.as_deref() != previous {
                            tx.execute("INSERT INTO memory_revisions(scope,path,version,content,operation,created_at) VALUES (?,?,?,?,'observed',?)",
                                params![scope,change.path,image.version,image.content,time])?;
                        }
                    }
                    let after = change.after.as_ref();
                    tx.execute("INSERT INTO memory_revisions(scope,path,version,prior_version,content,operation,created_at) VALUES (?,?,?,?,?,?,?)",
                        params![scope,change.path,after.map(|i| &i.version),previous,after.map(|i| &i.content),intent.operation,time])?;
                }
            }
            tx.execute("DELETE FROM memory_mutation_intents WHERE scope=?", [&scope])?;
            Ok((changed,scope))
        }, move |(changed,scope)| {
            if *changed { hub.invalidate("memory", scope); }
        }).await.map(|_| ()).map_err(|_| StoreError::OutcomeUnknown)
    }

    async fn intent(&self, mutation: &FileMutation, operation: &str) -> Result<Intent, StoreError> {
        let changes = match mutation {
            FileMutation::Write { path, text, .. } => {
                if text.len() > DEFAULT_WRITE_BYTES {
                    return Err(StoreError::InvalidLimit);
                }
                vec![Change {
                    path: path.clone(),
                    before: self.image(path).await?,
                    after: Some(Image {
                        version: crate::checkpoint::hash(text.as_bytes()),
                        content: text.clone(),
                    }),
                }]
            }
            FileMutation::Delete { path, .. } => vec![Change {
                path: path.clone(),
                before: self.image(path).await?,
                after: None,
            }],
            FileMutation::Move { from, to, .. } => {
                let source = self.image(from).await?;
                vec![
                    Change {
                        path: from.clone(),
                        before: source.clone(),
                        after: None,
                    },
                    Change {
                        path: to.clone(),
                        before: self.image(to).await?,
                        after: source,
                    },
                ]
            }
        };
        Ok(Intent {
            operation: operation.to_owned(),
            changes,
        })
    }

    pub async fn mutate_checked(
        &self,
        origin: MutationOrigin<'_>,
        deps: &FileDependencies,
        mutation: FileMutation,
        justify: impl AsyncFnOnce() -> Result<(), StoreError> + Send,
    ) -> Result<FileMutationOutcome, StoreError> {
        let gate = self.gate().await?;
        self.reconcile().await?;
        let intent = self.intent(&mutation, origin.operation).await?;
        let scope = self.scope.clone();
        let json = serde_json::to_string(&intent).map_err(|_| StoreError::Integrity)?;
        self.db
            .write(move |tx| {
                tx.execute(
                    "INSERT INTO memory_mutation_intents(scope,intent_json) VALUES (?,?)",
                    params![scope, json],
                )?;
                Ok(())
            })
            .await
            .map_err(|_| StoreError::Io)?;
        if let Err(error) = justify().await {
            self.close_intent(None).await?;
            return Err(error);
        }
        let store = self.clone();
        let deps = deps.clone();
        let conversation = origin.conversation.to_owned();
        // The SDK store worker can write after its caller drops the receive future.
        // The detached local transaction must therefore own the scope gate through settlement.
        tokio::spawn(async move {
            let _gate = gate;
            let result = store
                .inner
                .mutate(
                    MutationOrigin {
                        conversation: &conversation,
                        operation: &intent.operation,
                    },
                    &deps,
                    mutation,
                )
                .await;
            match &result {
                Ok(FileMutationOutcome::Applied { changed: true, .. }) => {
                    store.close_intent(Some(intent)).await?;
                }
                Ok(_) => store.close_intent(None).await?,
                Err(StoreError::OutcomeUnknown) => (),
                Err(_) => store.reconcile().await?,
            }
            result
        })
        .await
        .map_err(|_| StoreError::OutcomeUnknown)?
    }
}

impl FileMemoryStore for Store {
    fn egress(&self) -> MemoryEgress {
        self.inner.egress()
    }
    fn list(&self) -> StoreFuture<'_, Vec<FileEntry>> {
        self.inner.list()
    }
    fn read<'a>(&'a self, path: &'a str, max_bytes: usize) -> StoreFuture<'a, Option<FileView>> {
        self.inner.read(path, max_bytes)
    }
    fn changes<'a>(&'a self, since: Option<&'a str>) -> StoreFuture<'a, FileChanges> {
        self.inner.changes(since)
    }
    fn mutate<'a>(
        &'a self,
        origin: MutationOrigin<'a>,
        deps: &'a FileDependencies,
        mutation: FileMutation,
    ) -> StoreFuture<'a, FileMutationOutcome> {
        Box::pin(self.mutate_checked(origin, deps, mutation, async || Ok(())))
    }
}

pub(crate) fn routes() -> Router<Shared> {
    Router::new()
        .route("/memory/scopes", get(scopes))
        .route(
            "/memory/{scope}/files",
            get(files).put(write).delete(delete_file),
        )
        .route("/memory/{scope}/history", get(history))
        .route("/memory/{scope}/revisions", get(revisions))
        .route("/memory/{scope}/restore", axum::routing::post(restore))
}

async fn scopes(State(app): State<Shared>) -> ApiResult<Json<Vec<MemoryScope>>> {
    let scopes = {
        let config = app.config.borrow();
        require(config.resolved.root.memory.enabled, Code::NOT_FOUND)?;
        [Scope::Global, Scope::Bot]
            .into_iter()
            .chain(
                config
                    .resolved
                    .root
                    .projects
                    .keys()
                    .cloned()
                    .map(Scope::Project),
            )
            .collect::<Vec<_>>()
    };
    Ok(Json(app.db.write(move |tx| scopes.into_iter().map(|scope| {
        let observation = scope.observation(tx)?;
        Ok(tx.query_row("SELECT last_outcome,last_run_id,next_attempt_at FROM memory_organizer WHERE scope=?", [scope.key()], |r| {
            Ok(MemoryScope { scope: scope.key(), observation_thread_id: Some(observation.clone()), last_outcome: r.get(0)?, last_run_id: r.get(1)?, next_attempt_at: r.get(2)? })
        }).optional()?.unwrap_or(MemoryScope { scope: scope.key(), observation_thread_id: Some(observation), last_outcome: None, last_run_id: None, next_attempt_at: None }))
    }).collect()).await?))
}

#[derive(Deserialize)]
struct FileQuery {
    path: Option<String>,
}

fn file_dto(entry: FileEntry, text: Option<String>) -> MemoryFile {
    MemoryFile {
        path: entry.path,
        version: entry.version,
        size: entry.size,
        description: entry.description,
        text,
    }
}

async fn files(
    State(app): State<Shared>,
    Path(scope): Path<String>,
    Query(query): Query<FileQuery>,
) -> ApiResult<Json<Vec<MemoryFile>>> {
    let store = Store::open(&app, &Scope::parse(&app, &scope)?).await?;
    let items = if let Some(path) = query.path {
        validate_path(&path).map_err(store_failure)?;
        vec![
            store
                .read(&path, DEFAULT_WRITE_BYTES)
                .await
                .map_err(store_failure)?
                .map(|view| file_dto(view.entry, Some(view.text)))
                .ok_or_else(|| fail(Code::NOT_FOUND))?,
        ]
    } else {
        store
            .list()
            .await
            .map_err(store_failure)?
            .into_iter()
            .map(|entry| file_dto(entry, None))
            .collect()
    };
    Ok(Json(items))
}

#[derive(Deserialize)]
struct HistoryQuery {
    before: Option<i64>,
    limit: Option<usize>,
}
#[derive(Deserialize)]
struct RevisionQuery {
    path: String,
    before: Option<i64>,
    limit: Option<usize>,
}

pub(crate) const PATH_HISTORY_SQL: &str =
    "SELECT seq,path,version,prior_version,content,operation,created_at FROM memory_revisions
    WHERE scope=?1 AND path=?2 AND seq<?3 ORDER BY seq DESC LIMIT ?4";

pub(crate) const SCOPE_HISTORY_SQL: &str =
    "SELECT seq,path,version,prior_version,NULL,operation,created_at FROM memory_revisions
                WHERE scope=?1 AND seq<?2 ORDER BY seq DESC LIMIT ?3";

fn revision_row(row: &rusqlite::Row<'_>) -> rusqlite::Result<MemoryRevision> {
    Ok(MemoryRevision {
        seq: row.get(0)?,
        path: row.get(1)?,
        version: row.get(2)?,
        prior_version: row.get(3)?,
        content: row.get(4)?,
        operation: row.get(5)?,
        created_at: row.get(6)?,
    })
}

async fn history(
    State(app): State<Shared>,
    Path(scope): Path<String>,
    Query(query): Query<HistoryQuery>,
) -> ApiResult<Json<MemoryRevisionPage>> {
    page(app, scope, None, query).await
}

async fn revisions(
    State(app): State<Shared>,
    Path(scope): Path<String>,
    Query(query): Query<RevisionQuery>,
) -> ApiResult<Json<MemoryRevisionPage>> {
    validate_path(&query.path).map_err(store_failure)?;
    page(
        app,
        scope,
        Some(query.path),
        HistoryQuery {
            before: query.before,
            limit: query.limit,
        },
    )
    .await
}

async fn page(
    app: Shared,
    scope: String,
    path: Option<String>,
    query: HistoryQuery,
) -> ApiResult<Json<MemoryRevisionPage>> {
    let scope = Scope::parse(&app, &scope)?;
    Store::open(&app, &scope)
        .await?
        .reconcile_before_read()
        .await
        .map_err(store_failure)?;
    let scope = scope.key();
    let limit = query.limit.unwrap_or(30).clamp(1, 100);
    let before = query.before.unwrap_or(i64::MAX);
    Ok(Json(
        app.db
            .read(move |db| {
                let mut items = if let Some(path) = path {
                    db.prepare_cached(PATH_HISTORY_SQL)?
                        .query_map(params![scope, path, before, limit + 1], revision_row)?
                        .collect::<rusqlite::Result<Vec<_>>>()?
                } else {
                    db.prepare_cached(SCOPE_HISTORY_SQL)?
                        .query_map(params![scope, before, limit + 1], revision_row)?
                        .collect::<rusqlite::Result<Vec<_>>>()?
                };
                let next_cursor = (items.len() > limit).then(|| items[limit - 1].seq);
                items.truncate(limit);
                Ok(MemoryRevisionPage { items, next_cursor })
            })
            .await?,
    ))
}

fn store_failure(error: StoreError) -> anyhow::Error {
    fail(match error {
        StoreError::Denied => Code::FORBIDDEN,
        StoreError::InvalidRef | StoreError::InvalidLimit => Code::UNPROCESSABLE_ENTITY,
        StoreError::Busy | StoreError::OutcomeUnknown => Code::CONFLICT,
        _ => Code::SERVICE_UNAVAILABLE,
    })
}

async fn write(
    State(app): State<Shared>,
    Path(scope): Path<String>,
    Json(input): Json<MemoryWrite>,
) -> ApiResult<Json<MemoryFile>> {
    let scope = Scope::parse(&app, &scope)?;
    write_file(&app, &scope, input, "owner_write").await
}

async fn restore(
    State(app): State<Shared>,
    Path(scope): Path<String>,
    Json(input): Json<MemoryRestore>,
) -> ApiResult<Json<MemoryFile>> {
    validate_path(&input.path).map_err(store_failure)?;
    let scope = Scope::parse(&app, &scope)?;
    Store::open(&app, &scope)
        .await?
        .reconcile_before_read()
        .await
        .map_err(store_failure)?;
    let key = scope.key();
    let path = input.path.clone();
    let text = app.db.read(move |db| Ok(db.query_row("SELECT content FROM memory_revisions WHERE seq=? AND scope=? AND path=? AND content IS NOT NULL",
        params![input.revision,key,path], |r| r.get::<_, String>(0)).optional()?)).await?.ok_or_else(|| fail(Code::NOT_FOUND))?;
    write_file(
        &app,
        &scope,
        MemoryWrite {
            path: input.path,
            expected_version: input.expected_version,
            text,
        },
        "owner_restore",
    )
    .await
}

async fn write_file(
    app: &Shared,
    scope: &Scope,
    input: MemoryWrite,
    operation: &str,
) -> ApiResult<Json<MemoryFile>> {
    validate_path(&input.path).map_err(store_failure)?;
    let store = Store::open(app, scope).await?;
    let outcome = store
        .mutate(
            MutationOrigin {
                conversation: "owner",
                operation,
            },
            &FileDependencies::new(),
            FileMutation::Write {
                path: input.path,
                expected: input
                    .expected_version
                    .map_or(ExpectedFile::Absent, ExpectedFile::Version),
                text: input.text.clone(),
            },
        )
        .await
        .map_err(store_failure)?;
    let FileMutationOutcome::Applied { entry, .. } = outcome else {
        return Err(fail(Code::CONFLICT).into());
    };
    Ok(Json(file_dto(
        entry.context("write completed without entry")?,
        Some(input.text),
    )))
}

#[derive(Deserialize)]
struct DeleteFile {
    path: String,
    expected_version: Option<String>,
}

async fn delete_file(
    State(app): State<Shared>,
    Path(scope): Path<String>,
    Query(input): Query<DeleteFile>,
) -> ApiResult<Code> {
    validate_path(&input.path).map_err(store_failure)?;
    let store = Store::open(&app, &Scope::parse(&app, &scope)?).await?;
    let version = match input.expected_version {
        Some(version) => version,
        None => {
            store
                .read(&input.path, DEFAULT_WRITE_BYTES)
                .await
                .map_err(store_failure)?
                .ok_or_else(|| fail(Code::NOT_FOUND))?
                .entry
                .version
        }
    };
    remove(&store, input.path, version).await?;
    Ok(Code::NO_CONTENT)
}

async fn remove(store: &Store, path: String, version: String) -> Result<()> {
    let outcome = store
        .mutate(
            MutationOrigin {
                conversation: "owner",
                operation: "owner_delete",
            },
            &FileDependencies::new(),
            FileMutation::Delete { path, version },
        )
        .await
        .map_err(store_failure)?;
    require(
        matches!(outcome, FileMutationOutcome::Applied { .. }),
        Code::CONFLICT,
    )
}

pub(crate) async fn automation(
    app: &Shared,
    scope: &str,
    action: &str,
    input: &serde_json::Value,
) -> ApiResult<serde_json::Value> {
    let scope = Scope::parse(app, scope)?;
    let store = Store::open(app, &scope).await?;
    if action == "delete" {
        let path = input["path"]
            .as_str()
            .ok_or_else(|| fail(Code::BAD_REQUEST))?;
        let version = input["expected_version"]
            .as_str()
            .ok_or_else(|| fail(Code::BAD_REQUEST))?;
        validate_path(path).map_err(store_failure)?;
        remove(&store, path.into(), version.into()).await?;
        return Ok(serde_json::Value::Null);
    }
    let query = input["query"]
        .as_str()
        .filter(|text| !text.is_empty() && text.len() <= 512)
        .ok_or_else(|| fail(Code::BAD_REQUEST))?;
    let mut hits = Vec::new();
    let files = store.list().await.map_err(store_failure)?;
    let mut truncated = files.len() > 128;
    'files: for entry in files.into_iter().take(128) {
        if let Some(file) = store
            .read(&entry.path, DEFAULT_WRITE_BYTES)
            .await
            .map_err(store_failure)?
        {
            for (i, line) in file.text.lines().enumerate() {
                if line.contains(query) {
                    if hits.len() == 100 {
                        truncated = true;
                        break 'files;
                    }
                    hits.push(serde_json::json!({"path":entry.path,"line":i+1,"text":line.chars().take(512).collect::<String>()}));
                }
            }
        }
    }
    Ok(serde_json::json!({"hits":hits,"truncated":truncated}))
}
