//! External run tracking: frame classification and projection boundaries.
//!
//! The frame shapes here mirror `run_identity_tests.rs` / `run_execution_tests.rs`
//! (the prompt tracker's fixtures), with the requestId of an autonomous main-lane
//! run left `null` — the shape the native child emits for a run no RPC command
//! owns (a mesh injection's steer continuation, a durable workflow turn).
use crate::external_run::{user_message_updates, ExternalRunState, ExternalRunTracker};
use crate::run::RunOutcome;
use serde_json::json;

/// A correlated `execution_started` for an autonomous main-lane run: the
/// native host emits `requestId: null` because no RPC command owns the run.
fn external_started(execution: &str) -> serde_json::Value {
    json!({"type":"execution_started","runId":null,"requestId":null,
        "executionId":execution,"lane":"main"})
}

#[test]
fn idle_by_default_and_foreign_started_pins_the_execution() {
    let mut tracker = ExternalRunTracker::default();
    assert_eq!(tracker.state, ExternalRunState::Idle);
    assert!(!tracker.active());
    let progress = tracker.observe(&external_started("exec-1"));
    assert!(progress.deltas.is_empty());
    assert!(progress.outcome.is_none());
    assert_eq!(tracker.state, ExternalRunState::Active);
    assert_eq!(tracker.execution(), Some("exec-1"));
    assert!(tracker.active());
}

#[test]
fn adapter_prompt_started_frames_are_never_pinned() {
    let mut tracker = ExternalRunTracker::default();
    // The adapter's own prompt carries a real (string) request id.
    let progress = tracker.observe(&json!({"type":"execution_started","runId":null,
        "requestId":"rpc-7","executionId":"exec-own","lane":"main"}));
    assert!(progress.deltas.is_empty());
    assert!(progress.outcome.is_none());
    assert!(!tracker.active());
    assert_eq!(tracker.execution(), None);
    // A second adapter prompt with a numeric id likewise.
    tracker.observe(&json!({"type":"execution_started","runId":null,
        "requestId":9,"executionId":"exec-own-2","lane":"main"}));
    assert!(!tracker.active());
}

#[test]
fn content_frames_of_the_pinned_execution_project_deltas() {
    let mut tracker = ExternalRunTracker::default();
    tracker.observe(&external_started("exec-1"));
    let start = tracker.observe(&json!({"type":"message_start","requestId":null,
        "executionId":"exec-1","lane":"main",
        "messageId":"m-1","message":{"role":"assistant","content":[]}}));
    assert!(start.deltas.is_empty());
    let delta = tracker.observe(&json!({"type":"message_update","eventType":"text_delta",
        "requestId":null,"executionId":"exec-1","lane":"main","messageId":"m-1",
        "delta":"hello","message":null}));
    assert_eq!(delta.deltas.len(), 1);
    assert_eq!(delta.deltas[0]["kind"], "text");
    assert_eq!(delta.deltas[0]["text"], "hello");
    assert_eq!(delta.deltas[0]["messageId"], "m-1");
}

#[test]
fn frames_of_other_executions_are_ignored() {
    let mut tracker = ExternalRunTracker::default();
    tracker.observe(&external_started("exec-1"));
    let delta = tracker.observe(&json!({"type":"message_update","eventType":"text_delta",
        "requestId":"rpc-7","executionId":"exec-own","lane":"main",
        "delta":"adapter text","message":null}));
    assert!(delta.deltas.is_empty());
    let other = tracker.observe(&json!({"type":"message_update","eventType":"text_delta",
        "requestId":null,"executionId":"exec-2","lane":"main",
        "delta":"another run","message":null}));
    assert!(other.deltas.is_empty());
}

#[test]
fn settle_completes_the_run_and_repairs_the_final_text() {
    let mut tracker = ExternalRunTracker::default();
    tracker.observe(&external_started("exec-1"));
    tracker.observe(&json!({"type":"message_update","eventType":"text_delta",
        "requestId":null,"executionId":"exec-1","lane":"main",
        "delta":"partial","message":null}));
    let settled = tracker.observe(&json!({"type":"agent_settled","requestId":null,
        "executionId":"exec-1","lane":"main","runId":"run-1","outcome":"completed",
        "finalText":"partial done","aborted":false}));
    assert_eq!(settled.deltas.len(), 1);
    assert_eq!(settled.deltas[0]["kind"], "text");
    assert_eq!(settled.deltas[0]["text"], " done");
    assert!(matches!(settled.outcome, Some(Ok(_))));
    assert!(!tracker.active());
    assert_eq!(tracker.execution(), None);
}

#[test]
fn aborted_and_failed_settlements_resolve_the_outcome() {
    let mut tracker = ExternalRunTracker::default();
    tracker.observe(&external_started("exec-1"));
    let settled = tracker.observe(&json!({"type":"agent_settled","requestId":null,
        "executionId":"exec-1","lane":"main","outcome":"aborted","aborted":true}));
    assert!(matches!(settled.outcome, Some(Ok(RunOutcome::Cancelled))));
    assert!(!tracker.active());

    let mut tracker = ExternalRunTracker::default();
    tracker.observe(&external_started("exec-2"));
    let settled = tracker.observe(&json!({"type":"agent_settled","requestId":null,
        "executionId":"exec-2","lane":"main","outcome":"failed","error":"provider down"}));
    assert!(matches!(settled.outcome, Some(Err(ref error)) if error == "provider down"));
}

#[test]
fn response_and_lifecycle_frames_are_never_content() {
    let mut tracker = ExternalRunTracker::default();
    let response = tracker.observe(&json!({"type":"response","id":"rpc-7","success":true,
        "command":"prompt","data":{"accepted":true}}));
    assert!(response.deltas.is_empty() && response.outcome.is_none());
    assert!(!tracker.active());
    // A close mid-run ends the trace with a failure, not a hang.
    tracker.observe(&external_started("exec-1"));
    let closed = tracker.observe(&json!({"type":"session_end"}));
    assert!(matches!(closed.outcome, Some(Err(_))));
    assert!(!tracker.active());
}

#[test]
fn a_second_external_run_after_settlement_is_tracked_again() {
    let mut tracker = ExternalRunTracker::default();
    tracker.observe(&external_started("exec-1"));
    tracker.observe(&json!({"type":"agent_settled","requestId":null,
        "executionId":"exec-1","lane":"main","outcome":"completed","finalText":""}));
    tracker.observe(&external_started("exec-2"));
    assert_eq!(tracker.execution(), Some("exec-2"));
    let delta = tracker.observe(&json!({"type":"message_update","eventType":"text_delta",
        "requestId":null,"executionId":"exec-2","lane":"main","delta":"next","message":null}));
    assert_eq!(delta.deltas[0]["text"], "next");
}

#[test]
fn user_message_updates_project_committed_user_text() {
    let updates = user_message_updates(
        &json!({"role":"user","content":"hi from wechat"}),
        Some("entry-9"),
    );
    assert_eq!(updates.len(), 1);
    assert_eq!(updates[0]["sessionUpdate"], "user_message_chunk");
    assert_eq!(updates[0]["content"]["text"], "hi from wechat");
    assert_eq!(updates[0]["messageId"], "entry-9");
    let blocks = user_message_updates(
        &json!({"role":"user","content":[
            {"type":"text","text":"part one"},{"type":"text","text":"part two"}]}),
        None,
    );
    assert_eq!(blocks.len(), 2);
    assert_eq!(blocks[1]["content"]["text"], "part two");
    let empty = user_message_updates(&json!({"role":"assistant","content":"not user"}), None);
    assert!(empty.is_empty());
}

#[test]
fn follows_gates_frames_to_the_pinned_run() {
    let mut tracker = ExternalRunTracker::default();
    assert!(!tracker.follows(&json!({"type":"tool_execution_start","executionId":"exec-1"})));
    tracker.observe(&external_started("exec-1"));
    assert!(tracker.follows(&json!({"type":"tool_execution_start","executionId":"exec-1"})));
    assert!(!tracker.follows(&json!({"type":"tool_execution_start","executionId":"exec-2"})));
    assert!(!tracker.follows(&json!({"type":"tool_execution_start"})));
    // Adapter-owned executions never match.
    assert!(!tracker.follows(&json!({"type":"tool_execution_start","executionId":"exec-own"})));
    tracker.observe(&json!({"type":"agent_settled","requestId":null,
        "executionId":"exec-1","lane":"main","outcome":"completed","finalText":""}));
    assert!(!tracker.follows(&json!({"type":"tool_execution_start","executionId":"exec-1"})));
}

#[test]
fn legacy_hosts_track_by_agent_start_and_settled() {
    let mut tracker = ExternalRunTracker::default();
    let start = tracker.observe(&json!({"type":"agent_start","runId":"run-9"}));
    assert!(start.deltas.is_empty());
    assert!(tracker.active());
    let delta = tracker.observe(&json!({"type":"message_update","eventType":"text_delta",
        "runId":"run-9","delta":"legacy","message":null}));
    assert_eq!(delta.deltas[0]["text"], "legacy");
    // Another run's frames stay out.
    let other = tracker.observe(&json!({"type":"message_update","eventType":"text_delta",
        "runId":"run-8","delta":"no","message":null}));
    assert!(other.deltas.is_empty());
    let settled = tracker.observe(&json!({"type":"agent_settled","runId":"run-9",
        "outcome":"completed","finalText":"legacy"}));
    assert!(matches!(settled.outcome, Some(Ok(_))));
    assert!(!tracker.active());
}

#[test]
fn legacy_frame_without_run_id_follows_the_pinned_run() {
    let mut tracker = ExternalRunTracker::default();
    tracker.observe(&json!({"type":"agent_start","runId":null}));
    let delta = tracker.observe(&json!({"type":"message_update","eventType":"text_delta",
        "delta":"anon","message":null}));
    assert_eq!(delta.deltas[0]["text"], "anon");
}
