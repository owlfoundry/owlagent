use std::{collections::BTreeSet, sync::Arc};

use owlagent_core::{CallReply, InputKey};

use super::{ContextBlock, MemoryDelivery, RunObservation, projection::ProjectionSelection};
use crate::{
    capability::{
        CapabilityId,
        file_memory::BoundFiles,
        memory::{EVIDENCE, MemoryRuntime},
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

    pub fn index(&mut self, data: &[ContextBlock]) {
        self.indices = Default::default();
        for (position, block) in data.iter().enumerate() {
            if let Some((source, index)) = block.memory {
                self.indices[source as usize].push((index, position));
            }
        }
    }

    pub fn discard_projection(&mut self, data: &mut Vec<ContextBlock>) {
        data.retain(|block| block.memory.is_none());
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
