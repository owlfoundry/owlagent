use serde::{Deserialize, Serialize};
use serde_json::Value;

/// A canonical execution handoff emitted by the Host, not a tool completion.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct HostToolReceipt {
    #[serde(rename = "type")]
    pub kind: String,
    pub header: String,
    pub execution_id: String,
    pub tool_name: String,
    pub status: String,
    pub message: String,
}

/// Recognize a canonical receipt or a single successful Host MCP text result containing one.
/// The caller supplies Host-tool provenance. This does not rewrite peer-native results.
#[must_use]
pub fn extract_host_tool_receipt(value: &Value) -> Option<HostToolReceipt> {
    let outer;
    let value = if let Value::String(text) = value {
        outer = serde_json::from_str(text).ok()?;
        &outer
    } else {
        value
    };
    let receipt = if value.get("type").and_then(Value::as_str) == Some("tool_execution_receipt") {
        HostToolReceipt::deserialize(value).ok()?
    } else {
        let blocks = if let Some(object) = value.as_object() {
            if object.keys().any(|key| {
                !matches!(
                    key.as_str(),
                    "content" | "isError" | "structuredContent" | "_meta"
                )
            }) || object
                .get("isError")
                .is_some_and(|error| error.as_bool() != Some(false))
            {
                return None;
            }
            object.get("content")?.as_array()?
        } else {
            value.as_array()?
        };
        let [block] = blocks.as_slice() else {
            return None;
        };
        let block = block.as_object()?;
        if block.len() != 2 || block.get("type")?.as_str() != Some("text") {
            return None;
        }
        let receipt = serde_json::from_str(block.get("text")?.as_str()?).ok()?;
        if let Some(structured) = value.get("structuredContent") {
            let inner = structured
                .as_object()
                .filter(|map| map.len() == 1)
                .and_then(|map| map.get("data"))
                .unwrap_or(structured);
            if HostToolReceipt::deserialize(inner).ok()? != receipt {
                return None;
            }
        }
        receipt
    };
    (receipt.kind == "tool_execution_receipt"
        && receipt
            .execution_id
            .strip_prefix("exec-")
            .is_some_and(|id| !id.is_empty())
        && !receipt.header.is_empty()
        && !receipt.tool_name.is_empty()
        && !receipt.message.is_empty()
        && matches!(
            receipt.status.as_str(),
            "queued" | "running" | "succeeded" | "failed" | "cancelled" | "lost"
        ))
    .then_some(receipt)
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn recognizes_only_canonical_receipts_at_the_host_boundary() {
        let receipt = json!({"type":"tool_execution_receipt", "header":"Execution started",
            "execution_id":"exec-123", "tool_name":"shell", "status":"running", "message":"Wait for the result"});
        let expected = extract_host_tool_receipt(&receipt).unwrap();
        let blocks = json!([{"type":"text", "text":receipt.to_string()}]);
        let envelope = json!({"content":blocks,"isError":false});
        assert_eq!(extract_host_tool_receipt(&envelope), Some(expected.clone()));
        assert_eq!(extract_host_tool_receipt(&blocks), Some(expected.clone()));
        assert_eq!(
            extract_host_tool_receipt(&json!(envelope.to_string())),
            Some(expected)
        );
        assert_eq!(
            extract_host_tool_receipt(&json!({"content":blocks,"isError":true})),
            None
        );
        for wrapper in [
            json!({"content": blocks}),
            json!({"content": blocks, "structuredContent": {"data": receipt}, "_meta": {"fixture": true}}),
            json!({"content": blocks, "structuredContent": receipt, "isError": false}),
        ] {
            assert_eq!(
                extract_host_tool_receipt(&wrapper),
                extract_host_tool_receipt(&receipt)
            );
        }
        for invalid in [
            json!({"content": blocks, "isError": null}),
            json!({"content": blocks, "unknown": true}),
            json!({"content": blocks, "structuredContent": {"data": receipt, "unrelated": true}}),
            json!({"content": blocks, "structuredContent": {"data": {"native": true}}}),
        ] {
            assert_eq!(extract_host_tool_receipt(&invalid), None);
        }
        let mut mismatch = receipt.clone();
        mismatch["status"] = json!("succeeded");
        assert_eq!(
            extract_host_tool_receipt(&json!({"content":blocks, "structuredContent": mismatch})),
            None
        );
        assert_eq!(extract_host_tool_receipt(&json!({"result":receipt})), None);
        let mut not_receipt = receipt;
        not_receipt["execution_id"] = json!("exec-");
        assert_eq!(extract_host_tool_receipt(&not_receipt), None);
        not_receipt["execution_id"] = json!("exec-123");
        not_receipt["extra"] = json!(true);
        assert_eq!(extract_host_tool_receipt(&not_receipt), None);
    }
}
