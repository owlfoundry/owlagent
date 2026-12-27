use std::collections::{BTreeMap, BTreeSet};

use super::BuildError;
use crate::capability::FrozenCapability;

pub(super) fn stable_order(
    capabilities: Vec<FrozenCapability>,
) -> Result<Vec<FrozenCapability>, BuildError> {
    let mut positions = BTreeMap::new();
    for (position, capability) in capabilities.iter().enumerate() {
        if positions.insert(&capability.id, position).is_some() {
            return Err(BuildError::DuplicateCapability(capability.id.clone()));
        }
    }
    let mut successors = vec![BTreeSet::new(); capabilities.len()];
    let mut incoming = vec![0; capabilities.len()];
    for (position, capability) in capabilities.iter().enumerate() {
        let mut predecessors = BTreeSet::new();
        for dependency in &capability.dependencies {
            let Some(&predecessor) = positions.get(dependency) else {
                return Err(BuildError::MissingDependency {
                    owner: capability.id.clone(),
                    dependency: dependency.clone(),
                });
            };
            if predecessor == position {
                return Err(BuildError::SelfDependency(capability.id.clone()));
            }
            if !predecessors.insert(predecessor) {
                return Err(BuildError::DuplicateDependency {
                    owner: capability.id.clone(),
                    dependency: dependency.clone(),
                });
            }
        }
        let order = &capability.ordering;
        for (other, target) in capabilities.iter().enumerate() {
            if order.position < target.ordering.position
                || order.wraps.contains(&target.id)
                || target.ordering.wrapped_by.contains(&capability.id)
            {
                successors[position].insert(other);
                incoming[other] += 1;
            }
        }
    }
    let mut ready: BTreeSet<_> = (0..capabilities.len())
        .filter(|&position| incoming[position] == 0)
        .collect();
    let mut pending: Vec<_> = capabilities.into_iter().map(Some).collect();
    let mut ordered = Vec::with_capacity(pending.len());
    while let Some(position) = ready.pop_first() {
        ordered.push(
            pending[position]
                .take()
                .expect("ready entries are visited once"),
        );
        for &successor in &successors[position] {
            incoming[successor] -= 1;
            if incoming[successor] == 0 {
                ready.insert(successor);
            }
        }
    }
    if ordered.len() != pending.len() {
        return Err(BuildError::DependencyCycle);
    }
    Ok(ordered)
}
