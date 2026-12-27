use std::{collections::BTreeSet, sync::Arc};

use owlagent_core::{CallReply, CanonicalHistory, Content, InputKey, Message, RequestPart};

use super::{
    ContextBlock, ContextRetention, MemoryDelivery, RunObservation, projection::ProjectionSelection,
};
use crate::{
    capability::{
        CapabilityId,
        file_memory::BoundFiles,
        memory::{EVIDENCE, FrozenBlock, MemoryRuntime, digest},
        record_memory::BoundRecords,
    },
    checkpoint::ContextState,
};

#[derive(Default)]
pub(super) struct RunMemory {
    pub files: Option<Arc<BoundFiles>>,
    pub records: Option<Arc<BoundRecords>>,
    indices: [Vec<(usize, usize)>; 2],
    observations: Vec<RunObservation>,
}

impl RunMemory {
    pub(super) fn bind(chain: &crate::capability::chain::Chain) -> Self {
        use crate::capability::memory::{FILE_OWNER, RECORD_OWNER};
        Self {
            files: chain.service(&CapabilityId::new(FILE_OWNER)).cloned(),
            records: chain.service(&CapabilityId::new(RECORD_OWNER)).cloned(),
            ..Self::default()
        }
    }
    fn states(&self) -> [Option<&MemoryRuntime>; 2] {
        [
            self.files.as_ref().map(|bound| &bound.state),
            self.records.as_ref().map(|bound| &bound.state),
        ]
    }

    pub fn seed(&self, key: &InputKey) {
        for state in self.states().into_iter().flatten() {
            state.input(key);
        }
    }

    pub fn sync_history(&self, context: Option<&ContextState>) {
        // Each distinct Applied patch appends one receipt. Forking clears both receipts and memory.
        let generation = context.map_or(0, |context| context.receipts.len());
        for memory in self.states().into_iter().flatten() {
            memory.sync_history(generation);
        }
    }

    pub fn fold(&self, reply: &mut CallReply) {
        if let CallReply::Return(part) = reply {
            self.fold_return(part);
        }
    }

    pub fn fold_return(&self, part: &mut owlagent_core::ToolReturnPart) {
        if let Some(value) = part.annotations.remove(EVIDENCE)
            && let Some(files) = &self.files
            && let Ok(evidence) = serde_json::from_value(value)
        {
            files.state.fold(evidence);
        }
    }

    pub fn project<'a>(
        &'a mut self,
        history: &'a CanonicalHistory,
        data: &'a mut Vec<ContextBlock>,
    ) -> owlagent_core::BoxFuture<'a, ()> {
        Box::pin(async move {
            self.indices = [Vec::new(), Vec::new()];
            let files = self.files.as_ref();
            let records = self.records.as_ref();
            let (file_blocks, record_blocks) = tokio::join!(
                async {
                    let bound = files?;
                    let key = bound.state.prepare(|key| input(history, key).is_some())?;
                    input(history, &key)?;
                    if let Some(blocks) = bound.state.blocks() {
                        return Some(blocks);
                    }
                    let blocks = bound.context().await;
                    bound.state.freeze(blocks.clone());
                    Some(blocks)
                },
                async {
                    let bound = records?;
                    let key = bound.state.prepare(|key| input(history, key).is_some())?;
                    let input = input(history, &key)?;
                    if let Some(blocks) = bound.state.blocks() {
                        return Some(blocks);
                    }
                    let text: String = input
                        .iter()
                        .filter_map(|item| match item {
                            Content::Text(text) => Some(text.as_str()),
                            _ => None,
                        })
                        .flat_map(|text| text.chars().chain(['\n']))
                        .take(2000)
                        .collect();
                    let blocks = bound.recall(&text).await;
                    bound.state.freeze(blocks.clone());
                    Some(blocks)
                }
            );
            add_blocks("file", file_blocks, data, &mut self.indices[0]);
            add_blocks("record", record_blocks, data, &mut self.indices[1]);
        })
    }

    // Built-in data is appended after all Host and capability contributions.
    pub fn discard_projection(&mut self, data: &mut Vec<ContextBlock>) {
        if let Some(&(_, start)) = self.indices.iter().flatten().next() {
            data.truncate(start);
        }
        self.indices = Default::default();
    }

    pub fn select(&self, projection: &ProjectionSelection) {
        for (state, indices) in self.states().into_iter().zip(&self.indices) {
            if let Some(state) = state {
                let delivered: BTreeSet<_> = indices
                    .iter()
                    .filter_map(|&(block, data)| {
                        (!projection.omitted_data.contains(&data)).then_some(block)
                    })
                    .collect();
                state.select(delivered);
            }
        }
    }

    pub fn accept(&mut self, response: &owlagent_core::ResponseId) {
        let [files, records] = self
            .states()
            .map(|state| state.map_or_else(Vec::new, MemoryRuntime::accept));
        if !files.is_empty() {
            let (mounts, truncated) = report_limit(files);
            self.observations.push(RunObservation::MemoryContext {
                response: response.clone(),
                mounts,
                truncated,
            });
        }
        if !records.is_empty() {
            let (mounts, truncated) = report_limit(records);
            self.observations.push(RunObservation::MemoryRecall {
                response: response.clone(),
                mounts,
                truncated,
            });
        }
        self.indices = [Vec::new(), Vec::new()];
    }

    pub fn observations(&mut self) -> Vec<RunObservation> {
        std::mem::take(&mut self.observations)
    }
}

fn input<'a>(history: &'a CanonicalHistory, key: &InputKey) -> Option<&'a [Content]> {
    // New ordinary input must be at the request frontier, not in a committed prefix.
    if let Some(Message::Request(request)) = history.messages.last() {
        request.parts.iter().find_map(|part| match part {
            RequestPart::UserInput { input, content, .. } if input == key => {
                Some(content.as_slice())
            }
            _ => None,
        })
    } else {
        None
    }
}

fn add_blocks(
    source: &str,
    blocks: Option<Vec<FrozenBlock>>,
    data: &mut Vec<ContextBlock>,
    indices: &mut Vec<(usize, usize)>,
) {
    for (index, block) in blocks.into_iter().flatten().enumerate() {
        if let Some(text) = block.text {
            indices.push((index, data.len()));
            data.push(ContextBlock::sourced(
                owlagent_core::ContextGroup::Memory,
                "Memory",
                source,
                &digest(&text),
                &text,
                ContextRetention::Optional { priority: 0 },
            ));
        }
    }
}

fn report_limit(deliveries: Vec<MemoryDelivery>) -> (Vec<MemoryDelivery>, bool) {
    let mut mounts = Vec::new();
    let mut budget = 32 * 1024;
    let mut truncated = false;
    for mut delivery in deliveries {
        let mut size = serde_json::to_vec(&delivery)
            .expect("serializable observation")
            .len();
        while size > budget {
            let Some((id, hash)) = delivery.digests.pop_last() else {
                return (mounts, true);
            };
            size = size.saturating_sub(
                serde_json::to_vec(&(id, hash))
                    .expect("serializable digest")
                    .len()
                    .saturating_sub(2),
            );
            delivery.truncated = true;
        }
        truncated |= delivery.truncated;
        budget = budget.saturating_sub(size + 1);
        mounts.push(delivery);
    }
    (mounts, truncated)
}
