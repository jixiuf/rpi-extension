//! A standing event pump per ACP session: forwards main-lane runs that no
//! `session/prompt` started (mesh/WeChat injections, durable workflows) to
//! the ACP client as `session/update` notifications.
//!
//! The prompt path (`Session::prompt`) subscribes to the child's raw event
//! stream only while its own request is in flight, and its
//! [`rpi_extcore::run::RunTracker`] drops every frame whose `requestId` is
//! not that request's. A run the native host drives itself — the normal shape
//! for an injected user message whose steer continuation the host schedules —
//! publishes frames with `requestId: null` that no prompt task claims, so the
//! client would never see the turn: the reply goes out of band while the
//! transcript view stays silent.
//!
//! [`ExternalRunPump`] closes that gap. One task per session subscribes to
//! the raw broadcast (the prompt task subscribes independently; broadcast
//! channels are multi-consumer) and projects foreign-run frames with
//! [`rpi_extcore::external_run::ExternalRunTracker`] into the same update
//! shapes the prompt path emits:
//!
//! - assistant deltas via `MessageProjection` (`agent_message_chunk` /
//!   `agent_thought_chunk`, with the native `messageId`);
//! - the injected user text recovered from the saved transcript at pin time
//!   (`user_message_chunk`); idle injections never publish user frames — the
//!   prompt rides `operation_started`, so the text comes from the durable
//!   transcript, not the stream;
//! - tool calls through the adapter's own `translate_event` /
//!   `translate_plan_event` / `translate_todo_event` (the pump forwards raw
//!   events; the caller supplies the translators, keeping presentation in
//!   the adapter crate);
//! - a settled run whose pin-time recovery failed falls back to a detached
//!   transcript-tail read.
//!
//! Exactly-once across pump and prompt tasks: the pump only pins executions
//! whose `execution_started` frame carries `requestId: null`, and a prompt
//! task's frames always carry its own request id — the two consumers
//! partition the stream by construction. A prompt that starts while the pump
//! traces a foreign run keeps both alive (an injected `steer` queued behind
//! an adapter prompt settles the foreign execution first, then the prompt
//! continues).
//!
//! The task ends when the raw broadcast closes (child exited) or the session
//! shuts down; [`ExternalRunPump::stop`] aborts it.
use crate::diagln;
use crate::protocol::Writer;
use rpi_extcore::external_run::{user_message_updates, ExternalRunTracker};
use serde_json::{json, Value};
use std::sync::Arc;
use tokio::{sync::broadcast, task::JoinHandle};

/// Reads the child's current branch leaf id without taking the run lease
/// (for transcript-tail recovery of injected user text). Failures are
/// tolerated: recovery then reads the whole saved file's tail branch or
/// degrades to no recovered text.
pub(crate) type LeafReader = Arc<
    dyn Fn() -> std::pin::Pin<Box<dyn std::future::Future<Output = Option<String>> + Send>>
        + Send
        + Sync,
>;

pub(crate) struct ExternalRunPump {
    handle: JoinHandle<()>,
}

impl ExternalRunPump {
    /// Spawn the pump for one session. `translate` maps a raw event to the
    /// adapter's tool/plan/todo update (usually `crate::session::translate_event`
    /// plus the plan/todo translators); pass `None` results straight through.
    /// `leaf` reads the child's current branch leaf id (for transcript-tail
    /// recovery of injected user text); failures degrade to `None`.
    pub(crate) fn spawn(
        session_id: String,
        writer: Arc<Writer>,
        events: broadcast::Receiver<Value>,
        translate: impl Fn(&Value) -> Vec<Value> + Send + 'static,
        leaf: LeafReader,
        saved_root: Option<std::path::PathBuf>,
    ) -> Self {
        let handle = tokio::spawn(async move {
            run_pump(session_id, writer, events, translate, leaf, saved_root).await;
        });
        Self { handle }
    }

    /// Abort the pump (session shutdown). The prompt task keeps its own
    /// subscription; aborting the pump never touches the child.
    pub(crate) fn stop(&self) {
        self.handle.abort();
    }
}

/// The raw frames the pump cares about, in child stdout order.
fn is_run_frame(event: &Value) -> bool {
    matches!(
        event["type"].as_str(),
        Some(
            "execution_started"
                | "agent_settled"
                | "message_start"
                | "message_update"
                | "message_end"
                | "tool_execution_start"
                | "tool_execution_update"
                | "tool_execution_end"
                | "agent_start"
        )
    )
}

async fn run_pump(
    session_id: String,
    writer: Arc<Writer>,
    mut events: broadcast::Receiver<Value>,
    translate: impl Fn(&Value) -> Vec<Value>,
    leaf: LeafReader,
    saved_root: Option<std::path::PathBuf>,
) {
    let mut tracker = ExternalRunTracker::default();
    // Whether this run's user message text has already been emitted (the
    // native host sends the committed user text on both its start and end
    // frames; the client must see it once).
    let mut self_emitted_user = false;
    loop {
        let event = match events.recv().await {
            Ok(event) => event,
            Err(broadcast::error::RecvError::Lagged(skipped)) => {
                // The child is still alive; the dropped frames may have held
                // transcript content the client will never see. Surface the
                // gap like the prompt path does, and stop rather than
                // re-project a partially seen run.
                diagln!("[rpi-acp] session {session_id}: external-run pump lost {skipped} events");
                let _ = writer
                    .notify(
                        "session/update",
                        json!({"sessionId":session_id,"update":json!({
                            "sessionUpdate":"agent_message_chunk",
                            "content":{"type":"text","text":
                                format!("[rpi: {skipped} events lost while a background run streamed; reload the session to see the full reply]")},
                        })}),
                    )
                    .await;
                return;
            }
            Err(broadcast::error::RecvError::Closed) => return,
        };
        if !is_run_frame(&event) {
            continue;
        }
        let progress = tracker.observe(&event);
        diagln!(
            "[rpi-acp] session {session_id}: pump frame {} (active={}, deltas={}, outcome={})",
            event["type"],
            tracker.active(),
            progress.deltas.len(),
            progress.outcome.is_some()
        );
        // The settling frame resets the tracker to idle before we get here,
        // so "still active" cannot decide alone: forward whenever this frame
        // produced transcript content or the run is still being traced.
        if progress.deltas.is_empty() && progress.outcome.is_none() && !tracker.active() {
            continue;
        }
        // A foreign run just got pinned (execution_started, requestId: null).
        // Its prompt is already durable — `operation_started` carried it before
        // any output streamed — so recover the user text NOW: the client must
        // render the `user_message_chunk` before this run's assistant content,
        // or the transcript order (You before Assistant) breaks. The settled-
        // run recovery below is the fallback for runs that never announced
        // themselves or whose read failed at pin time.
        if tracker.active() && event["type"] == "execution_started" && !self_emitted_user {
            let root = saved_root.clone();
            let session_id = session_id.clone();
            let leaf = Arc::clone(&leaf);
            if let Some(updates) =
                recover_user_text_sync(root.as_deref(), &session_id, async move { leaf().await })
                    .await
            {
                diagln!(
                    "[rpi-acp] session {session_id}: pin recovered {} updates",
                    updates.len()
                );
                for update in &updates {
                    diagln!(
                        "[rpi-acp] session {session_id}: pin update {} {}",
                        update["sessionUpdate"],
                        update["content"]["text"]
                    );
                    writer
                        .notify(
                            "session/update",
                            json!({"sessionId":session_id,"update":update}),
                        )
                        .await;
                }
                self_emitted_user = !updates.is_empty();
            }
        }
        // `follows` was computed against the pre-observe state by the
        // tracker's own matching; after settlement the pinned run is gone,
        // so gate on the frame still belonging to the run we traced.
        let pinned = tracker.active() && tracker.follows(&event);
        // The injected user text: emit once, from whichever user-message
        // frame carries the content. Native emits both `message_start` and
        // `message_end` with the same committed text (and the projection
        // never streams user content as deltas), so deduplicate on the
        // tracked run: emit on the FIRST user frame, skip the sibling.
        // A frame that yields no updates (the mesh notice is a custom
        // message, not a user message) does NOT count as emitted — the
        // settled-run transcript recovery must still run.
        if pinned
            && matches!(
                event["type"].as_str(),
                Some("message_start" | "message_end")
            )
            && !self_emitted_user
        {
            let updates = user_message_updates(&event["message"], frame_message_id(&event));
            for update in &updates {
                writer
                    .notify(
                        "session/update",
                        json!({"sessionId":session_id,"update":update}),
                    )
                    .await;
            }
            self_emitted_user = !updates.is_empty();
        }
        for delta in &progress.deltas {
            if let Some(update) = text_update(delta) {
                writer
                    .notify(
                        "session/update",
                        json!({"sessionId":session_id,"update":update}),
                    )
                    .await;
            }
        }
        // Tool calls and derived plan/todo updates, through the adapter's
        // translator. Gated on `follows` so an unrelated execution's frames
        // (including the adapter's own prompt) never reach the client.
        if pinned {
            for update in translate(&event) {
                writer
                    .notify(
                        "session/update",
                        json!({"sessionId":session_id,"update":update}),
                    )
                    .await;
            }
        }
        if progress.outcome.is_some() {
            // The run settled. An idle-lane injection (mesh/WeChat bridge sends
            // with the lane free) never publishes the user text on the wire:
            // the message rides `operation_started` and the native host only
            // emits `MessageStart/End` for QUEUED prompts, not for the run's
            // own first prompt (clients normally render the text they sent
            // themselves). Recover it from the transcript tail in a detached
            // task — the read must never delay the next run's forwarding.
            if !self_emitted_user {
                let writer = Arc::clone(&writer);
                let session_id = session_id.clone();
                let leaf = Arc::clone(&leaf);
                let root = saved_root.clone();
                tokio::spawn(async move {
                    let leaf_id = leaf().await;
                    let updates =
                        recover_user_text(root.as_deref(), &session_id, leaf_id.as_deref());
                    diagln!(
                        "[rpi-acp] session {session_id}: recovered {} user updates (leaf={leaf_id:?})",
                        updates.len()
                    );
                    for update in updates {
                        writer
                            .notify(
                                "session/update",
                                json!({"sessionId":session_id,"update":update}),
                            )
                            .await;
                    }
                });
            }
            self_emitted_user = false;
        }
    }
}

/// Recover the user text and wait for the read to finish. Used at pin time,
/// where ordering matters more than throughput: the read is a small bounded
/// file scan and must complete before the run's first content frame is
/// forwarded, so the client renders the prompt before the reply.
async fn recover_user_text_sync(
    root: Option<&std::path::Path>,
    session_id: &str,
    leaf: impl std::future::Future<Output = Option<String>>,
) -> Option<Vec<Value>> {
    let leaf_id = leaf.await;
    Some(recover_user_text(root, session_id, leaf_id.as_deref()))
}

/// Recover the traced run's user prompt from the saved transcript.
///
/// The transcript is the child's own JSONL (`~/.rpi/agent/acp/sessions/<id>/…
/// .jsonl`), appended durably before the run streamed. With a leaf id the
/// branch walk is exact; without one the read falls back to file order and
/// takes the newest user entry. Missing/unreadable sessions degrade to
/// "no recovered text"; the agent reply still renders. Called at pin time
/// first (ordering), and again as a detached fallback at settlement when the
/// pin-time read failed.
fn recover_user_text(
    root: Option<&std::path::Path>,
    session_id: &str,
    leaf: Option<&str>,
) -> Vec<Value> {
    let Some(root) = root else {
        diagln!("[rpi-acp] session {session_id}: recovery skipped (no saved-transcript root)");
        return Vec::new();
    };
    let Ok(path) = rpi_extcore::history::find_saved_session(root, session_id) else {
        diagln!("[rpi-acp] session {session_id}: recovery skipped (no saved session file)");
        return Vec::new();
    };
    // With a leaf id the branch walk is exact. Without one (leaf read timed
    // out), fall back to the whole file: entries are append-ordered, so the
    // last user entry in file order is the newest run's prompt. This only
    // needs to be right when the read races a settle, and a wrong-but-recent
    // prompt beats no prompt at all for the transcript view.
    let messages = match leaf {
        Some(_) => rpi_extcore::history::branch_messages(&path, leaf),
        None => transcript_messages_in_file_order(&path),
    };
    let Ok(messages) = messages else {
        diagln!("[rpi-acp] session {session_id}: recovery skipped (transcript read failed)");
        return Vec::new();
    };
    // The branch tail ends with this run's output; walk backwards past the
    // assistant/toolResult messages to the prompt that started the run.
    messages
        .iter()
        .rev()
        .find(|message| {
            message["role"].as_str() == Some("user")
                && !message["isMeta"].as_bool().unwrap_or(false)
        })
        .map(|message| user_message_updates(message, message["entryId"].as_str()))
        .unwrap_or_default()
}

/// Read the saved transcript in file order (header line skipped). The file
/// contains entries and records interleaved; only message entries matter.
fn transcript_messages_in_file_order(path: &std::path::Path) -> Result<Vec<Value>, String> {
    let file = std::fs::File::open(path).map_err(|e| e.to_string())?;
    let reader = std::io::BufReader::new(file);
    use std::io::BufRead;
    let mut messages = Vec::new();
    for line in reader.lines().skip(1) {
        let line = line.map_err(|e| e.to_string())?;
        if line.trim().is_empty() {
            continue;
        }
        let Ok(entry) = serde_json::from_str::<Value>(&line) else {
            continue;
        };
        if entry["kind"] == "entry" && entry["type"] == "message" {
            let mut message = entry["message"].clone();
            if let Some(fields) = message.as_object_mut() {
                fields.insert("entryId".into(), entry["id"].clone());
            }
            messages.push(message);
        }
    }
    Ok(messages)
}

/// The frame's native message id, when the sender supplied one.
fn frame_message_id(event: &Value) -> Option<&str> {
    event.get("messageId").and_then(Value::as_str)
}

/// Map a `MessageProjection` delta to the ACP chunk update. Unknown kinds
/// (the projection only emits `text` / `thinking`) yield `None`.
fn text_update(delta: &Value) -> Option<Value> {
    let kind = match delta["kind"].as_str()? {
        "thinking" => "agent_thought_chunk",
        "text" => "agent_message_chunk",
        _ => return None,
    };
    let text = delta["text"].as_str()?;
    let mut update = json!({"sessionUpdate":kind,"content":{"type":"text","text":text}});
    if let Some(id) = delta.get("messageId").and_then(Value::as_str) {
        update["messageId"] = json!(id);
    }
    Some(update)
}

#[cfg(test)]
#[path = "external_run_pump_tests.rs"]
mod tests;

#[cfg(test)]
#[path = "external_run_pump_live_tests.rs"]
mod live_tests;
