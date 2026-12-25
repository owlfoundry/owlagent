//! Inverse association of one visible call occurrence.

use owlagent_core::{CallKey, RunId, ThreadId};
use serde::{Deserialize, Serialize};

#[derive(Clone, Debug, Eq, Hash, Ord, PartialEq, PartialOrd, Serialize, Deserialize)]
pub struct ScopedCall {
    pub run: RunId,
    pub call: CallKey,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct CallAssociation {
    pub thread: ThreadId,
    pub source: ScopedCall,
    pub tool_call_id: String,
}
