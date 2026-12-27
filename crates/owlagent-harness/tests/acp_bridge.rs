#![cfg(feature = "acp")]

use owlagent_harness::subagents::acp::bridge::unwrap_host_tool;
use serde_json::json;

#[test]
fn only_an_exact_host_mcp_envelope_exposes_the_target_and_arguments() {
    let envelope = json!({"ServerName":"host-mcp", "ToolName":"lookup", "Arguments":{"id":3}});
    assert_eq!(
        unwrap_host_tool("host-mcp", "call_mcp_tool", &envelope),
        Some(("lookup", Some(&envelope["Arguments"])))
    );
    assert_eq!(
        unwrap_host_tool("HOST-MCP", "call_mcp_tool", &envelope),
        None
    );
    assert_eq!(
        unwrap_host_tool("host-mcp", "direct_mcp_tool", &envelope),
        None
    );
    for input in [
        json!([envelope]),
        json!({"ServerName":"host-mcp", "ToolName":""}),
        json!({"ServerName":"host-mcp", "ToolName":5}),
        json!({"ToolName":"lookup"}),
    ] {
        assert_eq!(unwrap_host_tool("host-mcp", "call_mcp_tool", &input), None);
    }
}
