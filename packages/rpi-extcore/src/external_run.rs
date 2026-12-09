//! Tracing a main-lane run the adapter did not start itself.
//!
//! An adapter (ACP, web) only forwards events while its own prompt request is
//! in flight, and the tracker filters events by that request's identity. A run
//! started by another owner in the same process — a mesh bridge injecting a
//! WeChat message, a durable workflow, a plugin-spawned task on the main lane —
//! would otherwise stream nowhere: the run completes, the reply is delivered
//! out of band, and the user's transcript view never shows the turn.
//!
//! [`ExternalRunTracker`] classifies one such run off the child's raw stdout
//! frames and projects them into the same shapes the prompt path emits
//! ([`crate::message::MessageProjection`] deltas plus translated tool events),
//! so the adapter can feed them into its existing update pipeline.
//!
//! # Correlation
//!
//! Correlated native hosts (the `correlated-v1` ready handshake) tag every
//! main-lane frame with `requestId` / `executionId` / `lane`. The tracker
//! pins onto the first `execution_started` frame whose request id is not the
//! adapter's own and follows that execution to `agent_settled`. A spawned
//! task's frames without an execution id are ignored — the tracker only
//! reconstructs turns a viewer can attribute to a run.
//!
//! Legacy hosts (no correlated handshake) use `agent_start` /
//! `agent_settled` with `runId` matching, mirroring
//! `crate::host::admission`'s legacy observation.
//!
//! # Exclusions
//!
//! `response` frames are command acknowledgements, not transcript events, and
//! `session_end` / `host_closed` are lifecycle, not content: both are ignored.
//! `execute` custom entries and `entry_committed` invalidation signals are
//! out of scope here — history replay owns committed custom content.
//!
//! All frame shapes and boundaries live in [`crate::run::RunTracker`] tests
//! (`run_identity_tests.rs`, `run_execution_tests.rs`); this module reuses
//! the same projection primitives rather than re-parsing messages.
use crate::message::MessageProjection;
use crate::run::{RunOutcome, RunProgress};
use serde_json::{json, Value};

/// State of one externally-started main-lane run.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub enum ExternalRunState {
    /// No run is being traced; the next frame may start one.
    #[default]
    Idle,
    /// A run is traced; frames are projected until settlement.
    Active,
}

/// Projects one foreign main-lane run into transcript updates.
///
/// One tracker per session/adapter lane: feed every raw stdout frame through
/// [`Self::observe`] and forward the returned deltas (plus translated tool
/// events, which the caller produces with its own translator) to the client.
/// [`RunProgress::outcome`] resolves exactly once, at settlement.
#[derive(Default)]
pub struct ExternalRunTracker {
    state: ExternalRunState,
    /// Correlated hosts: the execution id pinned by `execution_started`.
    execution: Option<String>,
    /// Legacy hosts: the `runId` pinned by `agent_start`.
    run: Option<String>,
    /// Set once the host's correlated handshake was observed; without it
    /// frames carry no `requestId`/`executionId` and matching is legacy.
    correlated: bool,
    messages: MessageProjection,
}

impl ExternalRunTracker {
    /// The pinned execution id of the run being traced, if any.
    pub fn execution(&self) -> Option<&str> {
        self.execution.as_deref()
    }

    /// Whether a run is currently being traced.
    pub fn active(&self) -> bool {
        self.state == ExternalRunState::Active
    }

    /// Observe one raw stdout frame. Returns the transcript deltas produced
    /// by this frame (empty for most lifecycle frames) and, at settlement,
    /// the run outcome.
    pub fn observe(&mut self, event: &Value) -> RunProgress {
        let mut progress = RunProgress::default();
        let kind = event["type"].as_str().unwrap_or_default();
        match kind {
            // Command acknowledgements are never transcript content.
            "response" => return progress,
            // Lifecycle, not content. A close mid-run ends the trace with a
            // failure outcome so the adapter can surface the interruption
            // instead of leaving the turn visually unfinished.
            "session_end" | "host_closed" => {
                if self.state == ExternalRunState::Active {
                    progress.outcome =
                        Some(Err("rpi session ended before the run completed".into()));
                    self.reset();
                }
                return progress;
            }
            _ => {}
        }
        if !self.correlated {
            // Frames from a correlated host carry the identity trio; a bare
            // `agent_start` without them means the handshake was absent.
            if event.get("requestId").is_some() || event.get("executionId").is_some() {
                self.correlated = true;
            }
        }
        if self.correlated {
            self.observe_correlated(event, &mut progress);
        } else {
            self.observe_legacy(event, &mut progress);
        }
        progress
    }

    /// Whether EVENT belongs to the run this tracker is following. The pump
    /// uses this to gate adapter translations (tool calls, user text) so a
    /// foreign tool frame from an unrelated execution never reaches the
    /// client, while a pinned run's frames pass through.
    pub fn follows(&self, event: &Value) -> bool {
        if self.state != ExternalRunState::Active {
            return false;
        }
        if self.correlated {
            self.execution
                .as_deref()
                .is_some_and(|execution| event["executionId"].as_str() == Some(execution))
        } else {
            self.matches_legacy_run(event["runId"].as_str())
        }
    }

    /// Correlated hosts: pin an `execution_started` whose request id is
    /// null (an autonomous main-lane run — no RPC command owns it), then
    /// follow frames carrying that execution id. A prompt from the adapter
    /// carries its own request id and is never pinned; its events belong to
    /// the prompt task that started it.
    fn observe_correlated(&mut self, event: &Value, progress: &mut RunProgress) {
        let kind = event["type"].as_str().unwrap_or_default();
        if kind == "execution_started" && event["lane"] == "main" {
            // `attach` always writes the field; `null` means "no request":
            // the native host drives this run itself (steer/followUp
            // continuation of an injected message, mesh bridge, durable
            // workflow). A missing field is a non-correlated frame — ignore.
            if event.get("requestId") == Some(&Value::Null) && self.execution.is_none() {
                if let Some(execution) = event["executionId"].as_str() {
                    self.execution = Some(execution.to_owned());
                    self.state = ExternalRunState::Active;
                }
            }
            return;
        }
        let Some(execution) = self.execution.as_deref() else {
            return;
        };
        if event["executionId"].as_str() != Some(execution) {
            return;
        }
        if kind == "agent_settled" {
            self.settle(event, progress);
            return;
        }
        match self.messages.event(event) {
            Ok(deltas) => progress.deltas = deltas,
            Err(error) => {
                // Keep the lease and drain the rest of the run without
                // emitting further chunks from the poisoned stream, mirroring
                // the prompt tracker's behavior.
                if progress.outcome.is_none() {
                    progress.outcome = Some(Err(error));
                }
            }
        }
    }

    /// Legacy hosts: pin `agent_start`, follow by `runId`, settle on
    /// `agent_settled` (mirrors `admission::observe_legacy`).
    fn observe_legacy(&mut self, event: &Value, progress: &mut RunProgress) {
        let kind = event["type"].as_str().unwrap_or_default();
        let run = event["runId"].as_str();
        match kind {
            "agent_start" => {
                if self.run.is_none() {
                    self.run = run.map(str::to_owned);
                    self.state = ExternalRunState::Active;
                }
            }
            "agent_settled" => {
                if self.matches_legacy_run(run) {
                    self.settle(event, progress);
                }
            }
            _ => {
                if self.matches_legacy_run(run) {
                    match self.messages.event(event) {
                        Ok(deltas) => progress.deltas = deltas,
                        Err(error) => {
                            if progress.outcome.is_none() {
                                progress.outcome = Some(Err(error));
                            }
                        }
                    }
                }
            }
        }
    }

    fn matches_legacy_run(&self, run: Option<&str>) -> bool {
        match (&self.run, run) {
            (Some(pinned), Some(frame)) => pinned == frame,
            // A start without a runId pins the anonymous run; later frames
            // without a runId belong to it (state separates the pin from
            // "never pinned").
            (None, None) if self.state == ExternalRunState::Active => true,
            _ => false,
        }
    }

    /// Emit final repairs and resolve the outcome exactly once.
    fn settle(&mut self, event: &Value, progress: &mut RunProgress) {
        if let Some(text) = event["finalText"].as_str() {
            match self.messages.complete(text) {
                Ok(delta) => {
                    if let Some(delta) = delta {
                        progress.deltas.push(delta);
                    }
                }
                Err(error) => {
                    if progress.outcome.is_none() {
                        progress.outcome = Some(Err(error));
                    }
                }
            }
        }
        if progress.outcome.is_none() {
            progress.outcome = Some(match event["outcome"].as_str().unwrap_or("unknown") {
                "aborted" => Ok(RunOutcome::Cancelled),
                "completed" => Ok(RunOutcome::Completed),
                "failed" => Err(event["error"]
                    .as_str()
                    .filter(|error| !error.is_empty())
                    .map(str::to_owned)
                    .or_else(|| self.messages.error.clone())
                    .unwrap_or_else(|| "rpi run failed before completing the reply".into())),
                _ => Err(format!(
                    "rpi run did not complete: {}",
                    event["outcome"].as_str().unwrap_or("unknown")
                )),
            });
        }
        self.reset();
    }

    fn reset(&mut self) {
        *self = Self {
            correlated: self.correlated,
            ..Self::default()
        };
    }
}

/// The transcript update for a user message carried by the traced run.
///
/// A foreign run's user message is not streamed as deltas (the projection
/// only streams assistant content), so the adapter emits the committed text
/// itself — from the saved transcript at pin time, or from a settled
/// `message_end` frame when the run publishes one. MESSAGE is the native
/// `AgentMessage` JSON (`role`, `content`); MESSAGE_ID is the frame's native
/// session entry id (`messageId` on the frame, `entryId` in saved history).
pub fn user_message_updates(message: &Value, message_id: Option<&str>) -> Vec<Value> {
    if message["role"].as_str() != Some("user") {
        return Vec::new();
    }
    let mut updates = Vec::new();
    match message["content"].as_str() {
        Some(text) => {
            updates.push(user_message_chunk(text));
        }
        None => {
            if let Some(blocks) = message["content"].as_array() {
                for block in blocks {
                    if block["type"].as_str() == Some("text") {
                        if let Some(text) = block["text"].as_str() {
                            updates.push(user_message_chunk(text));
                        }
                    }
                }
            }
        }
    }
    if let Some(id) = message_id {
        for update in &mut updates {
            update["messageId"] = json!(id);
        }
    }
    updates
}

fn user_message_chunk(text: &str) -> Value {
    json!({"sessionUpdate":"user_message_chunk","content":{"type":"text","text":text}})
}

#[cfg(test)]
#[path = "external_run_tests.rs"]
mod tests;
