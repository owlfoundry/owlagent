//! Run-bound tools and bounded recall for Host-authorized record namespaces.

use std::{collections::BTreeMap, sync::Arc, time::Duration};

use futures_util::{StreamExt, stream};
use owlagent_core::SafeFailure;
use owlagent_storage::{
    StoreError,
    memory::record::{
        MAX_RECORD_PAGE_LIMIT, MAX_RECORD_SEARCH_LIMIT, MemoryRecord, RecordMemoryStore,
    },
};
use serde_json::{Value, json};
use tokio::time::{Instant, timeout_at};

use super::{
    Binding, Capability, CapabilityId, CapabilityRequirements, ResourceRequirement, StateCodec,
    memory::{
        self, FrozenBlock, MemoryAccess, MemoryCodec, MemoryResult, MemoryRuntime, MemoryStatus,
        store_error,
    },
};
use crate::{run::BindContext, tools::Toolset};

const RECALL_BYTES: usize = 8192;
const RECALL_LIMIT: usize = 5;
const RECALL_CONCURRENCY: usize = 4;

#[derive(Clone)]
pub struct RecordMemoryMount {
    pub name: String,
    /// A stable identity for this collection and its visible namespace.
    pub cursor_key: String,
    pub access: MemoryAccess,
    pub recall: bool,
    pub store: Arc<dyn RecordMemoryStore>,
}

pub struct RecordMemoryMounts(pub Vec<RecordMemoryMount>);

#[derive(Clone, Debug)]
pub struct RecordMemoryCapability(CapabilityId);

impl Default for RecordMemoryCapability {
    fn default() -> Self {
        Self(CapabilityId::new(memory::RECORD_OWNER))
    }
}

impl RecordMemoryCapability {
    #[must_use]
    pub fn owner(&self) -> &CapabilityId {
        &self.0
    }
}

impl crate::capability::TypedCapabilityInput for RecordMemoryCapability {
    type Input = RecordMemoryMounts;
}

impl Capability for RecordMemoryCapability {
    fn id(&self) -> &CapabilityId {
        self.owner()
    }

    fn requirements(&self) -> CapabilityRequirements {
        CapabilityRequirements {
            host_input: ResourceRequirement::Required,
            ..CapabilityRequirements::default()
        }
    }

    fn state_codec(&self) -> Option<Arc<dyn StateCodec>> {
        Some(Arc::new(MemoryCodec))
    }

    fn bind(self: std::sync::Arc<Self>, context: BindContext<'_>) -> Result<Binding, SafeFailure> {
        let mounts = &context
            .input::<RecordMemoryMounts>()
            .ok_or_else(memory::binding_invalid)?
            .0;
        let state = MemoryRuntime::bind(
            &context,
            mounts.iter().map(|mount| {
                (
                    mount.name.as_str(),
                    mount.cursor_key.as_str(),
                    mount.store.egress(),
                )
            }),
        )?;
        Ok(Binding::shared(Arc::new(BoundRecords {
            mounts: mounts.clone(),
            state,
        }))
        .with_hooks(self))
    }
}
impl crate::capability::BoundCapability for RecordMemoryCapability {
    fn context<'a>(
        &'a self,
        view: super::RunView<'a>,
    ) -> super::HookFuture<'a, crate::run::ContextContribution> {
        Box::pin(async move {
            let bound = view.service::<Arc<BoundRecords>>().expect("bound memory");
            Ok(bound
                .state
                .context(
                    &view,
                    super::memory::MemorySource::Record,
                    |content| async move {
                        let text: String = content
                            .iter()
                            .filter_map(|item| match item {
                                owlagent_core::Content::Text(t) => Some(t.as_str()),
                                _ => None,
                            })
                            .flat_map(|text| text.chars().chain(['\n']))
                            .take(2000)
                            .collect();
                        bound.recall(&text).await
                    },
                )
                .await)
        })
    }
    fn checkpoint(
        &self,
        view: crate::capability::RunView<'_>,
    ) -> Result<Option<crate::capability::Namespace>, SafeFailure> {
        Ok(view
            .peer::<Arc<BoundRecords>>(view.owner())
            .map(|bound| bound.state.namespace()))
    }

    fn wraps(&self, _: crate::capability::HookPhase) -> bool {
        false
    }
    fn toolsets(self: std::sync::Arc<Self>) -> Vec<std::sync::Arc<dyn crate::tools::BoundToolset>> {
        vec![self]
    }
}
impl crate::tools::BoundToolset for RecordMemoryCapability {
    fn id(&self) -> &'static str {
        "RecordMemoryCapability"
    }
    fn prepare<'a>(
        &'a self,
        context: crate::capability::RunView<'a>,
    ) -> crate::capability::HookFuture<'a, crate::tools::Toolset> {
        Box::pin(async move {
            Ok(context
                .service::<Arc<BoundRecords>>()
                .expect("bound record memory")
                .tools())
        })
    }
}

pub(crate) struct BoundRecords {
    mounts: Vec<RecordMemoryMount>,
    pub state: MemoryRuntime,
}

#[derive(Clone, Copy)]
enum Operation {
    Search,
    List,
    Add,
    Update,
    Delete,
}

impl Operation {
    fn read(self) -> bool {
        matches!(self, Self::Search | Self::List)
    }

    fn permitted(self, mount: &RecordMemoryMount) -> bool {
        self.read()
            || (mount.access == MemoryAccess::ReadWrite
                && match self {
                    Self::Update => mount.store.support().update,
                    Self::Delete => mount.store.support().delete,
                    _ => true,
                })
    }

    fn spec(
        self,
    ) -> (
        &'static str,
        &'static str,
        &'static [(&'static str, &'static str, bool)],
    ) {
        match self {
            Self::Search => (
                "memory_record_search",
                "Find relevant records in a memory collection (default 5).",
                &[("query", "string", true), ("limit", "integer", false)],
            ),
            Self::List => (
                "memory_record_list",
                "List a page of records (default 20).",
                &[("cursor", "string", false), ("limit", "integer", false)],
            ),
            Self::Add => (
                "memory_record_add",
                "Add a nonblank record to a memory collection.",
                &[("text", "string", true)],
            ),
            Self::Update => (
                "memory_record_update",
                "Replace the text of a record in this collection.",
                &[("id", "string", true), ("text", "string", true)],
            ),
            Self::Delete => (
                "memory_record_delete",
                "Delete the record with this ID in the selected collection.",
                &[("id", "string", true)],
            ),
        }
    }
}

impl BoundRecords {
    fn tools(self: &Arc<Self>) -> Toolset {
        [
            Operation::Search,
            Operation::List,
            Operation::Add,
            Operation::Update,
            Operation::Delete,
        ]
        .into_iter()
        .filter(|op| self.mounts.iter().any(|mount| op.permitted(mount)))
        .fold(Toolset::default(), |tools, op| {
            let bound = self.clone();
            let (name, description, fields) = op.spec();
            let mut declaration = memory::declaration(name, description, fields, op.read(), false);
            // A list can hold 100 records; keep pagination usable for long entries.
            declaration.max_result_bytes = 5 * 1024 * 1024;
            tools.tool(memory::tool(declaration, move |args| {
                let bound = bound.clone();
                Box::pin(async move { bound.call(op, args).await })
            }))
        })
    }

    async fn call(&self, op: Operation, args: Value) -> Result<MemoryResult, SafeFailure> {
        let mount = self
            .mounts
            .iter()
            .find(|mount| Some(mount.name.as_str()) == args["mount"].as_str())
            .filter(|mount| op.permitted(mount))
            .ok_or_else(|| store_error(StoreError::Denied, false))?;
        let field = |key| args[key].as_str().expect("validated memory argument");
        let limit = |default, max| {
            let limit = match args["limit"].as_u64() {
                Some(value) => usize::try_from(value)
                    .map_err(|_| store_error(StoreError::InvalidLimit, false))?,
                None => default,
            };
            if (1..=max).contains(&limit) {
                Ok(limit)
            } else {
                Err(store_error(StoreError::InvalidLimit, false))
            }
        };
        let store = &mount.store;
        let value = match op {
            Operation::Search => {
                json!({"records": store.search(field("query"), limit(5, MAX_RECORD_SEARCH_LIMIT)?).await.map_err(|error| store_error(error, false))?})
            }
            Operation::List => {
                let page = store
                    .list(args["cursor"].as_str(), limit(20, MAX_RECORD_PAGE_LIMIT)?)
                    .await
                    .map_err(|error| store_error(error, false))?;
                json!({"records": page.records, "next": page.next})
            }
            Operation::Add => json!(
                store
                    .add(field("text"))
                    .await
                    .map_err(|error| store_error(error, true))?
            ),
            Operation::Update => json!(
                store
                    .update(field("id"), field("text"))
                    .await
                    .map_err(|error| store_error(error, true))?
            ),
            Operation::Delete => {
                store
                    .delete(field("id"))
                    .await
                    .map_err(|error| store_error(error, true))?;
                json!({"deleted": true})
            }
        };
        Ok(MemoryResult {
            content: memory::content(value),
            error: None,
            evidence: None,
        })
    }

    pub(crate) async fn recall(&self, text: &str) -> Vec<FrozenBlock> {
        if text.trim().is_empty() {
            return Vec::new();
        }
        let deadline = Instant::now() + Duration::from_secs(2);
        let mut searches = Vec::new();
        for (index, mount) in self.mounts.iter().enumerate() {
            if mount.recall {
                searches.push(recall_mount(index, mount, text, deadline));
            }
        }
        let mut results: Vec<_> = stream::iter(searches)
            .buffer_unordered(RECALL_CONCURRENCY)
            .collect()
            .await;
        results.sort_unstable_by_key(|(index, ..)| *index);
        let mut budget = RECALL_BYTES;
        results
            .into_iter()
            .map(|(_, mount, result)| recall_block(mount, result, &mut budget))
            .collect()
    }
}

async fn recall_mount<'a>(
    index: usize,
    mount: &'a RecordMemoryMount,
    text: &str,
    deadline: Instant,
) -> (usize, &'a str, Result<Vec<MemoryRecord>, MemoryStatus>) {
    let result = if Instant::now() >= deadline {
        Err(MemoryStatus::Timeout)
    } else {
        match timeout_at(deadline, mount.store.search(text, RECALL_LIMIT)).await {
            Ok(Ok(records)) if Instant::now() < deadline => Ok(records),
            Ok(Err(_)) if Instant::now() < deadline => Err(MemoryStatus::Failed),
            _ => Err(MemoryStatus::Timeout),
        }
    };
    (index, &mount.name, result)
}

fn recall_block(
    mount: &str,
    result: Result<Vec<MemoryRecord>, MemoryStatus>,
    budget: &mut usize,
) -> FrozenBlock {
    let mut block = FrozenBlock {
        mount: mount.into(),
        status: MemoryStatus::Omitted,
        text: None,
        cursor: None,
        paths: BTreeMap::new(),
        digests: BTreeMap::new(),
        truncated: false,
    };
    let records = match result {
        Ok(records) => records,
        Err(status) => {
            block.status = status;
            return block;
        }
    };
    let mut text = format!("<memory-recall mount=\"{}\">\n", memory::escape(mount));
    let footer = "</memory-recall>";
    for record in records.into_iter().take(RECALL_LIMIT) {
        let line = format!(
            "<record id=\"{}\">{}</record>\n",
            memory::escape(&record.id),
            memory::escape(&record.text)
        );
        if text.len() + line.len() + footer.len() > *budget {
            block.truncated = true;
            continue;
        }
        text.push_str(&line);
        block
            .digests
            .insert(record.id, memory::digest(&record.text));
    }
    if !block.digests.is_empty() {
        text.push_str(footer);
        *budget -= text.len();
        block.text = Some(text);
        block.status = MemoryStatus::Recalled;
    }
    block
}
