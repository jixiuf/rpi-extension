//! Pump frame-filter and update-mapping tests. The task loop itself is
//! exercised through the tracker fixtures in extcore; these cover the
//! adapter-side pieces (`is_run_frame`, `text_update`) that decide what
//! reaches the client.
use super::{is_run_frame, text_update};
use serde_json::json;

#[test]
fn run_frames_and_ignorable_frames_are_classified() {
    for kind in [
        "execution_started",
        "agent_start",
        "agent_settled",
        "message_start",
        "message_update",
        "message_end",
        "tool_execution_start",
        "tool_execution_update",
        "tool_execution_end",
    ] {
        assert!(is_run_frame(&json!({"type":kind})), "{kind} should pass");
    }
    for kind in [
        "response",
        "session_end",
        "host_closed",
        "operation_accepted",
        "entry_committed",
        "execute",
    ] {
        assert!(
            !is_run_frame(&json!({"type":kind})),
            "{kind} should be dropped"
        );
    }
}

#[test]
fn text_update_maps_projection_deltas_to_chunks() {
    let text = text_update(&json!({"kind":"text","text":"hi","messageId":"m-1"})).unwrap();
    assert_eq!(text["sessionUpdate"], "agent_message_chunk");
    assert_eq!(text["content"]["text"], "hi");
    assert_eq!(text["messageId"], "m-1");
    let thought = text_update(&json!({"kind":"thinking","text":"hm"})).unwrap();
    assert_eq!(thought["sessionUpdate"], "agent_thought_chunk");
    assert!(thought.get("messageId").is_none());
    assert!(text_update(&json!({"kind":"other","text":"x"})).is_none());
}
