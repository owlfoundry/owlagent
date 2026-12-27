use std::{
    collections::BTreeMap,
    sync::{Arc, Mutex},
    time::Instant,
};

use owlagent_core::BoxFuture;
use owlagent_core::SafeFailure;
use owlagent_model::CancellationToken;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use crate::environment::{
    CapturedSkillFile, Environment, EnvironmentError, EnvironmentFileRef, MountId, Selector,
};

use super::{
    ContextBlock, ContextRetention, RunAuthority, RunIdentity, RunUse,
    bindings::{LiveRun, interrupted},
};

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case", deny_unknown_fields)]
pub enum SkillRevision {
    Revision(String),
    Sha256(String),
}

/// Exact read identity, including the authorized source. Names are display metadata only.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SkillRef {
    pub source: String,
    pub id: String,
    pub revision: SkillRevision,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SkillSelection {
    pub reference: SkillRef,
    pub retention: ContextRetention,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct SkillMetadata {
    pub reference: SkillRef,
    pub name: String,
    pub description: String,
    pub location: Option<EnvironmentFileRef>,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct SkillContent {
    pub reference: SkillRef,
    pub text: String,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct SkillLimits {
    pub entries: usize,
    pub catalog_characters: usize,
    pub read_characters: usize,
}

impl Default for SkillLimits {
    fn default() -> Self {
        Self {
            entries: 32,
            catalog_characters: 4096,
            read_characters: 16_384,
        }
    }
}

pub trait SkillSource: Send + Sync {
    fn source(&self) -> &str;
    fn catalog<'a>(
        &'a self,
        identity: &'a RunIdentity,
        limits: SkillLimits,
        deadline: Instant,
    ) -> BoxFuture<'a, Result<Vec<SkillMetadata>, SafeFailure>>;
    fn read<'a>(
        &'a self,
        identity: &'a RunIdentity,
        reference: &'a SkillRef,
        limits: SkillLimits,
        deadline: Instant,
    ) -> BoxFuture<'a, Result<SkillContent, SafeFailure>>;
}

/// Discovers immediate child directories containing `SKILL.md` on an authorized Run view.
/// Empty roots select `.agents/skills` on the view's default mount.
pub struct EnvironmentSkillSource {
    source: String,
    roots: Vec<EnvironmentFileRef>,
    files: BTreeMap<String, (EnvironmentFileRef, [u8; 32])>,
}

/// Mount evidence belongs to the active Run, not the reusable source configuration or a catalog page.
#[derive(Default)]
pub(super) struct SkillMounts(Mutex<BTreeMap<(String, String), MountId>>);

impl SkillMounts {
    fn current(&self, source: &str, alias: &str) -> Option<MountId> {
        self.0
            .lock()
            .expect("Run skill mounts")
            .get(&(source.to_owned(), alias.to_owned()))
            .copied()
    }

    fn bind(&self, source: &str, file: &CapturedSkillFile) -> bool {
        let mut mounts = self.0.lock().expect("Run skill mounts");
        *mounts
            .entry((source.to_owned(), file.address.alias.clone()))
            .or_insert_with(|| file.incarnation())
            == file.incarnation()
    }
}

impl EnvironmentSkillSource {
    #[must_use]
    pub fn new(source: impl Into<String>, roots: Vec<EnvironmentFileRef>) -> Self {
        Self {
            source: source.into(),
            roots,
            files: BTreeMap::new(),
        }
    }

    /// Trust an independently verified SHA-256 for a file at its canonical alias and native path.
    /// Files absent from this Host inventory are never offered by the catalog.
    #[must_use]
    pub fn with_content_digest(mut self, address: EnvironmentFileRef, sha256: [u8; 32]) -> Self {
        self.files.insert(locator(&address), (address, sha256));
        self
    }
}

fn locator(address: &EnvironmentFileRef) -> String {
    hex::encode(Sha256::digest(
        serde_json::to_vec(address).expect("skill address"),
    ))
}

struct BoundEnvironmentSkills<'a> {
    config: &'a EnvironmentSkillSource,
    view: Environment,
    cancel: CancellationToken,
    mounts: &'a SkillMounts,
    authority: &'a Arc<RunAuthority>,
}

impl Drop for BoundEnvironmentSkills<'_> {
    fn drop(&mut self) {
        self.cancel.cancel();
    }
}

impl BoundEnvironmentSkills<'_> {
    fn reference(&self, key: &str, file: &CapturedSkillFile, digest: &[u8; 32]) -> SkillRef {
        let binding = serde_json::to_vec(&(&self.config.source, &self.config.roots, &file.binding))
            .expect("skill binding");
        SkillRef {
            source: self.config.source.clone(),
            id: format!("{key}.{}", hex::encode(Sha256::digest(binding))),
            revision: SkillRevision::Sha256(hex::encode(digest)),
        }
    }

    async fn discover(&self, limits: SkillLimits) -> Result<Vec<SkillMetadata>, SafeFailure> {
        if self.config.files.is_empty() {
            return Ok(Vec::new());
        }
        let mut roots = self
            .config
            .roots
            .iter()
            .take(32)
            .map(|root| Selector {
                alias: Some(root.alias.clone()),
                path: Some(root.path.clone()),
                ..Selector::default()
            })
            .collect::<Vec<_>>();
        if roots.is_empty() {
            roots.push(Selector {
                path: Some(".agents/skills".into()),
                ..Selector::default()
            });
        }
        let mut catalog = Vec::new();
        for root in roots {
            let remaining = limits.entries.saturating_sub(catalog.len());
            if remaining == 0 {
                break;
            }
            let files = match self
                .view
                .skill_files(root, remaining.min(256), &self.cancel)
                .await
            {
                Ok(files) => files,
                Err(EnvironmentError::NotFound | EnvironmentError::Selection) => continue,
                Err(error) => return Err(error.safe()),
            };
            for (address, mount) in files {
                if let Some(item) = self
                    .catalog_file(address, mount)
                    .await
                    .map_err(|e| e.safe())?
                {
                    catalog.push(item);
                }
            }
        }
        Ok(catalog)
    }

    async fn catalog_file(
        &self,
        address: EnvironmentFileRef,
        mount: MountId,
    ) -> Result<Option<SkillMetadata>, EnvironmentError> {
        let key = locator(&address);
        let Some((_, digest)) = self.config.files.get(&key) else {
            return Ok(None);
        };
        let capture = async {
            let file = self.view.capture_skill_file(address, Some(mount))?;
            if !self.mounts.bind(self.source(), &file) {
                return Err(EnvironmentError::Stale);
            }
            file.stat(&self.view, &self.cancel).await?;
            Ok(file)
        };
        let file = match capture.await {
            Ok(file) => file,
            Err(
                EnvironmentError::NotFound
                | EnvironmentError::Denied
                | EnvironmentError::Selection
                | EnvironmentError::Unsupported
                | EnvironmentError::InvalidPath
                | EnvironmentError::Unrepresentable
                | EnvironmentError::Stale,
            ) => return Ok(None),
            Err(error) => return Err(error),
        };
        Ok(Some(SkillMetadata {
            reference: self.reference(&key, &file, digest),
            name: file
                .address
                .path
                .rsplit('/')
                .nth(1)
                .unwrap_or("Skill")
                .to_owned(),
            description: String::new(),
            location: Some(file.address),
        }))
    }

    async fn read_exact(
        &self,
        identity: &RunIdentity,
        reference: &SkillRef,
        limits: SkillLimits,
    ) -> Result<SkillContent, EnvironmentError> {
        let authority = self.authority.clone();
        let owned_identity = identity.clone();
        let owned_reference = reference.clone();
        let authorized = move || authority(&owned_identity, RunUse::SkillRead(&owned_reference));
        if !authorized() {
            return Err(EnvironmentError::Denied);
        }
        let (key, _) = reference
            .id
            .split_once('.')
            .ok_or(EnvironmentError::Stale)?;
        let (address, digest) = self.config.files.get(key).ok_or(EnvironmentError::Stale)?;
        let expected = self.mounts.current(self.source(), &address.alias);
        let file = self.view.capture_skill_file(address.clone(), expected)?;
        if self.reference(key, &file, digest) != *reference
            || !self.mounts.bind(self.source(), &file)
        {
            return Err(EnvironmentError::Stale);
        }
        let cap = limits.read_characters.saturating_mul(4).min(1024 * 1024);
        let bytes = file
            .read(
                &self.view,
                &self.config.roots,
                cap,
                &self.cancel,
                authorized,
            )
            .await?;
        if <[u8; 32]>::from(Sha256::digest(&bytes)) != *digest {
            return Err(EnvironmentError::Stale);
        }
        let text = std::str::from_utf8(&bytes).map_err(|_| EnvironmentError::Unrepresentable)?;
        if text.chars().count() > limits.read_characters {
            return Err(EnvironmentError::Limit);
        }
        Ok(SkillContent {
            reference: reference.clone(),
            text: text.to_owned(),
        })
    }
}

impl SkillSource for BoundEnvironmentSkills<'_> {
    fn source(&self) -> &str {
        &self.config.source
    }

    fn catalog<'a>(
        &'a self,
        _: &'a RunIdentity,
        limits: SkillLimits,
        _: Instant,
    ) -> BoxFuture<'a, Result<Vec<SkillMetadata>, SafeFailure>> {
        Box::pin(self.discover(limits))
    }

    fn read<'a>(
        &'a self,
        identity: &'a RunIdentity,
        reference: &'a SkillRef,
        limits: SkillLimits,
        _: Instant,
    ) -> BoxFuture<'a, Result<SkillContent, SafeFailure>> {
        Box::pin(async move {
            self.read_exact(identity, reference, limits)
                .await
                .map_err(|error| error.safe())
        })
    }
}

fn bind_environment_sources<'a>(
    run: &'a LiveRun,
    binding: &'a super::RequestContext,
) -> Vec<BoundEnvironmentSkills<'a>> {
    let environment = run.borrowed_environment.clone().or_else(|| {
        run.environment
            .as_ref()
            .map(crate::environment::EnvironmentOwner::view)
    });
    binding
        .environment_skills
        .iter()
        .filter_map(|config| {
            environment.as_ref().map(|view| BoundEnvironmentSkills {
                config,
                view: view.clone(),
                cancel: run.cancellation.child_token(),
                mounts: &run.skill_mounts,
                authority: &run.authority,
            })
        })
        .collect()
}

fn catalog_text(item: SkillMetadata, version: &str) -> String {
    if let Some(location) = item.location {
        let address = serde_json::to_string(&location).expect("skill address");
        format!("Skill {} ({version}) at {address}", item.name)
    } else {
        format!("Skill {} ({version}): {}", item.name, item.description)
    }
}

pub(super) async fn collect(
    run: &LiveRun,
    binding: &super::RequestContext,
    selected: &[SkillSelection],
) -> Result<Vec<ContextBlock>, SafeFailure> {
    if !selected.iter().all(|selection| selection.reference.valid()) {
        return Err(super::projection::invalid("invalid_skill_reference"));
    }
    let end = tokio::time::Instant::now().into_std() + std::time::Duration::from_secs(5);
    let deadline = run
        .configuration
        .limits()
        .deadline
        .map_or(end, |deadline| deadline.min(end));
    let mut limits = binding.skill_limits;
    let mut data = Vec::new();
    let environment_sources = bind_environment_sources(run, binding);
    let sources = binding
        .skill_sources
        .iter()
        .map(Arc::as_ref)
        .chain(
            environment_sources
                .iter()
                .map(|source| source as &dyn SkillSource),
        )
        .collect::<Vec<_>>();
    let mut names = std::collections::BTreeSet::new();
    if sources.iter().any(|source| !names.insert(source.source())) {
        return Err(super::projection::invalid("duplicate_skill_source"));
    }
    for source in &sources {
        if limits.entries == 0
            || limits.catalog_characters == 0
            || !(run.authority)(&run.identity, RunUse::SkillCatalog(source.source()))
        {
            continue;
        }
        let metadata = tokio::select! {
            biased;
            error = interrupted(&run.cancellation, Some(deadline)) => return Err(error),
            result = source.catalog(&run.identity, limits, deadline) => result?,
        };
        for item in metadata {
            if item.reference.source != source.source() || !item.reference.valid() {
                continue;
            }
            let version = item.reference.version();
            let text = catalog_text(item, &version);
            let count = text.chars().count();
            if limits.entries == 0 || count > limits.catalog_characters {
                break;
            }
            limits.entries -= 1;
            limits.catalog_characters -= count;
            data.push(ContextBlock::new(
                version,
                owlagent_core::ContextGroup::Skills,
                text,
                ContextRetention::Optional { priority: 0 },
            ));
        }
    }
    for selection in selected {
        let reference = &selection.reference;
        let source = sources
            .iter()
            .find(|source| source.source() == reference.source);
        let content = if let Some(source) = source
            && (run.authority)(&run.identity, RunUse::SkillRead(reference))
        {
            tokio::select! {
                biased;
                error = interrupted(&run.cancellation, Some(deadline)) => return Err(error),
                result = source.read(&run.identity, reference, binding.skill_limits, deadline) => result.ok(),
            }
        } else {
            None
        };
        let version = reference.version();
        let text = match content {
            Some(content)
                if content.reference == *reference
                    && content.text.chars().count() <= binding.skill_limits.read_characters
                    && reference.matches(&content.text)
                    && (run.authority)(&run.identity, RunUse::SkillRead(reference)) =>
            {
                format!("Selected skill {version}:\n{}", content.text)
            }
            _ if selection.retention == ContextRetention::Required => {
                return Err(super::projection::invalid("required_skill_unavailable"));
            }
            _ => format!("Selected skill unavailable; reread exact reference {version}."),
        };
        data.push(ContextBlock::new(
            version,
            owlagent_core::ContextGroup::Skills,
            text,
            selection.retention,
        ));
    }
    Ok(data)
}

impl SkillRef {
    pub(crate) fn valid(&self) -> bool {
        let valid = |value: &str| !value.is_empty() && value.len() <= 256;
        valid(&self.source)
            && valid(&self.id)
            && match &self.revision {
                SkillRevision::Revision(revision) => valid(revision),
                SkillRevision::Sha256(digest) => {
                    digest.len() == 64
                        && digest
                            .bytes()
                            .all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f'))
                }
            }
    }

    fn version(&self) -> String {
        serde_json::to_string(self).expect("skill reference contains only strings")
    }

    fn matches(&self, text: &str) -> bool {
        match &self.revision {
            SkillRevision::Revision(_) => true,
            SkillRevision::Sha256(digest) => {
                *digest == hex::encode(Sha256::digest(text.as_bytes()))
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering::SeqCst};

    use crate::checkpoint::PortableState;
    use owlagent_core::{HistoryScope, LineageId, RunId, ThreadId};
    use tokio::sync::Semaphore;

    use crate::environment::{
        Action, EnvironmentAuthority, EnvironmentBinding, EnvironmentConnector,
        EnvironmentController, EnvironmentDescriptor, EnvironmentExecution, EnvironmentMount,
        EnvironmentOwner, EnvironmentSource, FileEntry, FileKind, FileOperation, FileRequest,
        FileResponse, MountCatalog, PathStyle, TargetEvidence,
        direct_local::LocalEnvironmentSource,
    };

    use super::*;

    fn identity(run: &str) -> RunIdentity {
        RunIdentity {
            history: HistoryScope {
                thread_id: ThreadId::new("thread"),
                lineage_id: LineageId::new("lineage"),
            },
            run_id: RunId::new(run),
            principal: "principal".into(),
        }
    }

    fn mount(
        source: Arc<dyn EnvironmentSource>,
        authority: Arc<EnvironmentAuthority>,
    ) -> EnvironmentMount {
        let descriptor = source.descriptor();
        EnvironmentMount {
            alias: "work".into(),
            working_directory: None,
            ceiling: descriptor.actions,
            binding: EnvironmentBinding {
                target: descriptor.target,
                configuration_revision: "config".into(),
                authority_revision: "grant".into(),
                authority,
            },
            source,
        }
    }

    fn active(config: EnvironmentMount) -> (EnvironmentOwner, EnvironmentController) {
        let (owner, control) = MountCatalog::new([config], None).unwrap().bind();
        owner.stage(&BTreeMap::new()).unwrap();
        owner.activate();
        (owner, control)
    }

    fn address(root: &str, relative: &str) -> EnvironmentFileRef {
        EnvironmentFileRef {
            alias: "work".into(),
            path: format!("{}/{relative}", root.trim_end_matches('/')),
        }
    }

    #[tokio::test]
    async fn cold_skill_reads_ignore_display_paging_and_verify_the_content_digest() {
        let directory = tempfile::tempdir().unwrap();
        let skill = directory.path().join(".agents/skills/z");
        std::fs::create_dir_all(&skill).unwrap();
        let path = skill.join("SKILL.md");
        let body = "private instructions";
        std::fs::write(&path, body).unwrap();
        let root = directory.path().to_str().unwrap();
        let native = Arc::new(LocalEnvironmentSource::new(root, root, None).unwrap());
        let descriptor_root = native.descriptor().root;
        let reads = Arc::new(AtomicUsize::new(0));
        let config_mount = || {
            let reads = reads.clone();
            mount(
                native.clone(),
                Arc::new(move |use_| {
                    if use_.action == Action::Read {
                        reads.fetch_add(1, SeqCst);
                    }
                    true
                }),
            )
        };
        let (first, _) = active(config_mount());
        let config = || {
            EnvironmentSkillSource::new("files", Vec::new()).with_content_digest(
                address(&descriptor_root, ".agents/skills/z/SKILL.md"),
                Sha256::digest(body).into(),
            )
        };
        let first_config = config();
        let allow: Arc<RunAuthority> = Arc::new(|_, _| true);
        let mounts = SkillMounts::default();
        let catalog = BoundEnvironmentSkills {
            config: &first_config,
            view: first.view(),
            cancel: CancellationToken::new(),
            mounts: &mounts,
            authority: &allow,
        };
        let limits = SkillLimits {
            entries: 1,
            ..SkillLimits::default()
        };
        let end = Instant::now() + std::time::Duration::from_secs(5);
        let items = catalog
            .catalog(&identity("first"), limits, end)
            .await
            .unwrap();
        assert_eq!(reads.load(SeqCst), 0);
        assert_eq!(items.len(), 1);
        assert_eq!(items[0].location.as_ref().unwrap().alias, "work");
        let reference = &items[0].reference;
        let (next, _) = active(config_mount());
        std::fs::write(skill.parent().unwrap().join("README.md"), "noise").unwrap();
        let cold_config = config();
        let cold_mounts = SkillMounts::default();
        let cold = BoundEnvironmentSkills {
            config: &cold_config,
            view: next.view(),
            cancel: CancellationToken::new(),
            mounts: &cold_mounts,
            authority: &allow,
        };
        assert_eq!(
            cold.catalog(&identity("next"), limits, end).await.unwrap(),
            Vec::<SkillMetadata>::new()
        );
        let restored = cold
            .read(&identity("next"), reference, limits, end)
            .await
            .unwrap();
        assert_eq!(restored.text, body);
        assert!(reads.load(SeqCst) > 0);
        let metadata = std::fs::metadata(&path).unwrap();
        let file = std::fs::OpenOptions::new().write(true).open(&path).unwrap();
        std::fs::write(&path, "altered instructions").unwrap();
        file.set_modified(metadata.modified().unwrap()).unwrap();
        let edited = std::fs::metadata(&path).unwrap();
        assert_eq!(edited.len(), metadata.len());
        assert_eq!(edited.modified().unwrap(), metadata.modified().unwrap());
        assert_eq!(
            cold.read_exact(&identity("next"), reference, limits).await,
            Err(EnvironmentError::Stale)
        );
        assert_eq!(first.close(end.into()).await, Vec::new());
        assert_eq!(next.close(end.into()).await, Vec::new());
    }

    #[tokio::test]
    async fn active_skill_incarnation_outlives_catalog_churn() {
        const BODY: &str = "same content";
        let directory = tempfile::tempdir().unwrap();
        let root = directory.path().to_str().unwrap();
        let native = Arc::new(LocalEnvironmentSource::new(root, root, None).unwrap());
        let descriptor_root = native.descriptor().root;
        let mount = || mount(native.clone(), Arc::new(|_| true));
        let (owner, control) = active(mount());
        let mut config = EnvironmentSkillSource::new("files", Vec::new());
        let mut addresses = Vec::new();
        for index in 0..=257 {
            let dir = directory.path().join(format!(".agents/skills/{index:03}"));
            std::fs::create_dir_all(&dir).unwrap();
            let path = dir.join("SKILL.md");
            std::fs::write(&path, BODY).unwrap();
            let address = address(
                &descriptor_root,
                &format!(".agents/skills/{index:03}/SKILL.md"),
            );
            config = config.with_content_digest(address.clone(), Sha256::digest(BODY).into());
            addresses.push(address);
        }
        let mounts = SkillMounts::default();
        let authority: Arc<RunAuthority> = Arc::new(|_, _| true);
        let skills = BoundEnvironmentSkills {
            config: &config,
            view: owner.view(),
            cancel: CancellationToken::new(),
            mounts: &mounts,
            authority: &authority,
        };
        let old_mount = skills.view.outline().mounts[0].id;
        let mut references = Vec::new();
        for address in addresses {
            references.push(
                skills
                    .catalog_file(address, old_mount)
                    .await
                    .unwrap()
                    .unwrap()
                    .reference,
            );
        }
        assert_eq!(references.len(), 258);
        assert_eq!(mounts.0.lock().unwrap().len(), 1);
        let replacement = control.replace(mount()).unwrap();
        assert_ne!(old_mount, replacement);
        for reference in references {
            assert_eq!(
                skills
                    .read_exact(&identity("active"), &reference, SkillLimits::default())
                    .await,
                Err(EnvironmentError::Stale)
            );
        }
        assert_eq!(
            owner
                .close((Instant::now() + std::time::Duration::from_secs(5)).into())
                .await,
            Vec::new()
        );
    }

    #[derive(Clone)]
    struct PausedStat {
        stats: Arc<Semaphore>,
        finish_stat: Arc<Semaphore>,
        reads: Arc<AtomicUsize>,
    }

    impl EnvironmentSource for PausedStat {
        fn descriptor(&self) -> EnvironmentDescriptor {
            EnvironmentDescriptor {
                target: TargetEvidence {
                    namespace: "test".into(),
                    target: "skills".into(),
                    generation: "1".into(),
                },
                style: PathStyle::Posix,
                root: "/work".into(),
                cwd: "/work".into(),
                actions: [Action::Stat, Action::Read].into(),
                shell_egress: crate::run::EgressPolicy::LocalOnly,
                hard_deadline: false,
            }
        }

        fn validate_state(
            &self,
            _: &EnvironmentBinding,
            _: Option<&PortableState>,
        ) -> crate::environment::Result<()> {
            Ok(())
        }

        fn ensure_ready(
            &self,
            _: Option<PortableState>,
            _: CancellationToken,
        ) -> BoxFuture<'_, crate::environment::Result<Box<dyn EnvironmentConnector>>> {
            Box::pin(async { Ok(Box::new(self.clone()) as Box<dyn EnvironmentConnector>) })
        }
    }

    impl EnvironmentConnector for PausedStat {
        fn open(
            self: Box<Self>,
            _: CancellationToken,
        ) -> BoxFuture<'static, crate::environment::Result<Box<dyn EnvironmentExecution>>> {
            Box::pin(async { Ok(self as Box<dyn EnvironmentExecution>) })
        }
    }

    impl EnvironmentExecution for PausedStat {
        fn descriptor(&self) -> EnvironmentDescriptor {
            EnvironmentSource::descriptor(self)
        }

        fn files(
            &self,
            request: FileRequest,
            _: CancellationToken,
        ) -> BoxFuture<'_, crate::environment::Result<FileResponse>> {
            Box::pin(async move {
                match request.operation {
                    FileOperation::Stat => {
                        self.stats.add_permits(1);
                        self.finish_stat.acquire().await.unwrap().forget();
                        Ok(FileResponse::Stat(FileEntry {
                            path: request.path,
                            kind: FileKind::File,
                            size: 4,
                        }))
                    }
                    FileOperation::Read { .. } => {
                        self.reads.fetch_add(1, SeqCst);
                        Ok(FileResponse::Bytes {
                            data: "body".into(),
                            next_offset: 4,
                            has_more: false,
                        })
                    }
                    _ => Err(EnvironmentError::Unsupported),
                }
            })
        }
    }

    #[tokio::test]
    async fn cold_skill_reads_cannot_escape_the_configured_catalog_root() {
        let provider = PausedStat {
            stats: Arc::new(Semaphore::new(0)),
            finish_stat: Arc::new(Semaphore::new(2)),
            reads: Arc::new(AtomicUsize::new(0)),
        };
        let (owner, _) = active(mount(Arc::new(provider.clone()), Arc::new(|_| true)));
        let at = |path: &str| EnvironmentFileRef {
            alias: "work".into(),
            path: path.into(),
        };
        let outside = at("/work/team-b/example/SKILL.md");
        let wrong_name = at("/work/team-a/example/README.md");
        let digest = Sha256::digest(b"body").into();
        let config = EnvironmentSkillSource::new("files", vec![at("team-a")])
            .with_content_digest(outside.clone(), digest)
            .with_content_digest(wrong_name.clone(), digest);
        let mounts = SkillMounts::default();
        let authority: Arc<RunAuthority> = Arc::new(|_, _| true);
        let skills = BoundEnvironmentSkills {
            config: &config,
            view: owner.view(),
            cancel: CancellationToken::new(),
            mounts: &mounts,
            authority: &authority,
        };
        for address in [outside, wrong_name] {
            let capture = skills
                .view
                .capture_skill_file(address.clone(), None)
                .unwrap();
            let reference = skills.reference(&locator(&address), &capture, &digest);
            assert_eq!(
                skills
                    .read_exact(&identity("cold"), &reference, SkillLimits::default())
                    .await,
                Err(EnvironmentError::Stale)
            );
        }
        assert_eq!(provider.stats.available_permits(), 0);
        assert_eq!(provider.reads.load(SeqCst), 0);
        assert_eq!(
            owner
                .close((Instant::now() + std::time::Duration::from_secs(5)).into())
                .await,
            Vec::new()
        );
    }

    #[tokio::test]
    async fn skill_read_revoked_during_stat_fetches_no_body() {
        let provider = PausedStat {
            stats: Arc::new(Semaphore::new(0)),
            finish_stat: Arc::new(Semaphore::new(0)),
            reads: Arc::new(AtomicUsize::new(0)),
        };
        let (owner, _) = active(mount(Arc::new(provider.clone()), Arc::new(|_| true)));
        let file = EnvironmentFileRef {
            alias: "work".into(),
            path: "/work/.agents/skills/a/SKILL.md".into(),
        };
        let digest = Sha256::digest(b"body").into();
        let config = EnvironmentSkillSource::new("files", Vec::new())
            .with_content_digest(file.clone(), digest);
        let mounts = SkillMounts::default();
        let granted = Arc::new(AtomicBool::new(true));
        let authority: Arc<RunAuthority> = {
            let granted = granted.clone();
            Arc::new(move |_, action| {
                !matches!(action, RunUse::SkillRead(_)) || granted.load(SeqCst)
            })
        };
        let skills = BoundEnvironmentSkills {
            config: &config,
            view: owner.view(),
            cancel: CancellationToken::new(),
            mounts: &mounts,
            authority: &authority,
        };
        let capture = skills.view.capture_skill_file(file.clone(), None).unwrap();
        let reference = skills.reference(&locator(&file), &capture, &digest);
        let run = identity("active");
        let (result, ()) = tokio::time::timeout(std::time::Duration::from_secs(5), async {
            tokio::join!(
                skills.read_exact(&run, &reference, SkillLimits::default()),
                async {
                    provider.stats.acquire().await.unwrap().forget();
                    granted.store(false, SeqCst);
                    provider.finish_stat.add_permits(1);
                }
            )
        })
        .await
        .unwrap();
        assert_eq!(result, Err(EnvironmentError::Stale));
        assert_eq!(provider.reads.load(SeqCst), 0);
        assert_eq!(
            owner
                .close((Instant::now() + std::time::Duration::from_secs(5)).into())
                .await,
            Vec::new()
        );
    }
}
