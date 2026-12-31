//! Local ACP peer bindings, pool, active prompts, side peers and HTTP routes.
mod driver;
mod plan;
mod pool;
mod routes;
mod side;

pub use crate::acp_approval::AcpApprovalBroker;
pub(crate) use driver::{CompactionSession, SetupStop};
pub use driver::{Steer, Turn};
pub use plan::{OptionConfiguration, Plan};
pub(crate) use plan::{
    clean_environment, executable, local_profile, prepare_association, preserve_association,
    valid_env_name,
};
pub use pool::AcpSessionPool;
pub(crate) use routes::fork_workspace;
pub use routes::routes;
pub use side::SidePeer;

use crate::{checkpoint, http::fail};
use anyhow::Result;
use axum::http::StatusCode as Code;
use base64::{Engine as _, engine::general_purpose::STANDARD};
use owlagent::{
    Content, RunInput,
    core::{BytesValue, MediaSource},
};
use owlagent_protocol::AcpOptionValue;
use serde_json::{Value, json};
use std::collections::BTreeMap;

type Options = BTreeMap<String, AcpOptionValue>;

pub fn content(input: RunInput) -> Result<Vec<Value>> {
    input.content.into_iter().map(|part| match part {
        Content::Text(text) => Ok(json!({"type":"text", "text":text})),
        Content::Image { media_type, source: MediaSource::Bytes(BytesValue::Inline(bytes)), .. } => {
            Ok(json!({"type":"image", "mimeType":media_type, "data":STANDARD.encode(bytes)}))
        }
        Content::Document { media_type, source: MediaSource::Bytes(BytesValue::Inline(bytes)), display_name } => {
            let blob = STANDARD.encode(&bytes);
            Ok(json!({"type":"resource", "resource":{"uri":format!("file:///attachment/{}", checkpoint::hash(&bytes)), "mimeType":media_type, "blob":blob, "_meta":{"name":display_name}}}))
        }
        _ => Err(fail(Code::UNPROCESSABLE_ENTITY)),
    }).collect()
}
