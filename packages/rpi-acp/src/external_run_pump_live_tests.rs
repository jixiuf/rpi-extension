//! End-to-end: a standing pump on a real Session forwards a foreign
//! main-lane run through a Writer duplex as `session/update` frames.
//!
//! The child is a `HostSession::test_connection` fixture: `TestEvents::send`
//! publishes to the same raw broadcast the pump subscribes to, exactly like
//! the reader task does for a real `rpi --mode rpc` stdout line.
use crate::protocol::Writer;
use crate::session::Session;
use rpi_extcore::host::HostSession;
use serde_json::{json, Value};
use std::sync::Arc;
use tokio::io::{AsyncBufReadExt, BufReader};

/// Serializes the tests that mutate the process-global `RPI_ACP_SESSION_DIR`.
static ENV_LOCK: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

/// Read one `session/update` frame, `None` after a quiet window (the pump
/// has nothing left to send for the traced run).
async fn next_update(
    reader: &mut tokio::io::Lines<BufReader<tokio::io::DuplexStream>>,
) -> Option<Value> {
    let line = tokio::time::timeout(std::time::Duration::from_millis(600), reader.next_line())
        .await
        .ok()?
        .expect("stream alive")?;
    Some(serde_json::from_str(&line).expect("valid JSONL"))
}

#[tokio::test]
async fn pump_forwards_a_foreign_run_as_session_updates() {
    let (stdin, _commands) = tokio::io::duplex(8192);
    let (rpc, events) = HostSession::test_connection(stdin, 64);
    let session = Session::attach_for_test(rpc).await.unwrap();
    let (output, peer) = tokio::io::duplex(65536);
    let writer = Arc::new(Writer::with_output(output));
    session.start_external_run_pump(Arc::clone(&writer));
    let mut reader = BufReader::new(peer).lines();

    // A foreign main-lane run: injected user message, streamed reply, settle.
    events
        .send(
            json!({"type":"execution_started","runId":null,"requestId":null,
            "executionId":"exec-ext","lane":"main"}),
        )
        .unwrap();
    events
        .send(
            json!({"type":"message_start","requestId":null,"executionId":"exec-ext",
            "lane":"main","messageId":"entry-1",
            "message":{"role":"user","content":"hi from wechat"}}),
        )
        .unwrap();
    events
        .send(
            json!({"type":"message_start","requestId":null,"executionId":"exec-ext",
            "lane":"main","messageId":"entry-2",
            "message":{"role":"assistant","content":[]}}),
        )
        .unwrap();
    events
        .send(
            json!({"type":"message_update","requestId":null,"executionId":"exec-ext",
            "lane":"main","messageId":"entry-2","eventType":"text_delta","delta":"hello ",
            "message":null}),
        )
        .unwrap();
    events
        .send(
            json!({"type":"tool_execution_start","requestId":null,"executionId":"exec-ext",
            "lane":"main","toolCallId":"call-1","toolName":"read",
            "args":{"path":"/tmp/x"}}),
        )
        .unwrap();
    events
        .send(
            json!({"type":"agent_settled","requestId":null,"executionId":"exec-ext",
            "lane":"main","runId":"run-1","outcome":"completed","aborted":false,
            "finalText":"hello world"}),
        )
        .unwrap();
    drop(events);

    let mut saw_user = false;
    let mut saw_text = false;
    let mut saw_tool = false;
    while let Some(value) = next_update(&mut reader).await {
        assert_eq!(value["jsonrpc"], "2.0");
        assert_eq!(value["method"], "session/update");
        let update = &value["params"]["update"];
        match update["sessionUpdate"].as_str() {
            Some("user_message_chunk") => {
                saw_user = true;
                assert_eq!(update["content"]["text"], "hi from wechat");
                // The first user frame carries the user entry's own id.
                assert_eq!(update["messageId"], "entry-1");
            }
            Some("agent_message_chunk") => {
                saw_text = true;
                // The streamed delta ("hello ") or the settled
                // repair (" world" from finalText) both qualify.
                let text = update["content"]["text"].as_str().unwrap_or("");
                assert!(text == "hello " || text == "world", "got {text:?}");
            }
            Some("tool_call") => {
                saw_tool = true;
                assert_eq!(update["toolCallId"], "call-1");
                assert_eq!(update["title"], "read /tmp/x");
            }
            _ => {}
        }
    }
    assert!(saw_user, "missing user_message_chunk for the injected text");
    assert!(saw_text, "missing agent_message_chunk deltas");
    assert!(saw_tool, "missing tool_call update");
    session.stop_external_run_pump();
}

#[tokio::test]
async fn pump_ignores_adapter_owned_runs() {
    let (stdin, _commands) = tokio::io::duplex(8192);
    let (rpc, events) = HostSession::test_connection(stdin, 64);
    let session = Session::attach_for_test(rpc).await.unwrap();
    let (output, peer) = tokio::io::duplex(65536);
    let writer = Arc::new(Writer::with_output(output));
    session.start_external_run_pump(Arc::clone(&writer));
    let mut reader = BufReader::new(peer).lines();

    // The adapter's own prompt: a real request id, never pinned.
    events
        .send(
            json!({"type":"execution_started","runId":null,"requestId":"rpc-7",
            "executionId":"exec-own","lane":"main"}),
        )
        .unwrap();
    events
        .send(
            json!({"type":"message_update","requestId":"rpc-7","executionId":"exec-own",
            "lane":"main","eventType":"text_delta","delta":"prompt reply",
            "messageId":"entry-3","message":null}),
        )
        .unwrap();
    events
        .send(
            json!({"type":"agent_settled","requestId":"rpc-7","executionId":"exec-own",
            "lane":"main","outcome":"completed","finalText":"prompt reply"}),
        )
        .unwrap();
    drop(events);

    let mut leaked = Vec::new();
    while let Some(value) = next_update(&mut reader).await {
        leaked.push(value);
    }
    assert!(
        leaked.is_empty(),
        "pump leaked adapter-owned frames: {leaked:?}"
    );
    session.stop_external_run_pump();
}

#[tokio::test]
async fn pump_survives_and_delivers_across_two_runs() {
    let (stdin, _commands) = tokio::io::duplex(8192);
    let (rpc, events) = HostSession::test_connection(stdin, 64);
    let session = Session::attach_for_test(rpc).await.unwrap();
    let (output, peer) = tokio::io::duplex(65536);
    let writer = Arc::new(Writer::with_output(output));
    session.start_external_run_pump(Arc::clone(&writer));
    let mut reader = BufReader::new(peer).lines();

    for (execution, text) in [("exec-1", "first"), ("exec-2", "second")] {
        events
            .send(
                json!({"type":"execution_started","runId":null,"requestId":null,
                "executionId":execution,"lane":"main"}),
            )
            .unwrap();
        events
            .send(
                json!({"type":"agent_settled","requestId":null,"executionId":execution,
                "lane":"main","outcome":"completed","finalText":text}),
            )
            .unwrap();
    }
    drop(events);

    let mut texts = Vec::new();
    while let Some(value) = next_update(&mut reader).await {
        let update = &value["params"]["update"];
        if update["sessionUpdate"] == "agent_message_chunk" {
            texts.push(update["content"]["text"].as_str().unwrap_or("").to_owned());
        }
    }
    assert!(
        texts.contains(&"first".to_owned()),
        "first run missing: {texts:?}"
    );
    assert!(
        texts.contains(&"second".to_owned()),
        "second run missing: {texts:?}"
    );
    session.stop_external_run_pump();
}

/// Ordering: the recovered user text must reach the client BEFORE the run's
/// assistant content, so the transcript renders `You` before `Assistant`.
#[tokio::test]
async fn pump_recovers_user_text_before_assistant_content() {
    let session_id = uuid::Uuid::new_v4().to_string();
    let root = std::env::temp_dir().join(format!("acp-pump-order-{}", uuid::Uuid::new_v4()));
    let cwd_dir = root.join(&session_id).join("--Users-test-project--");
    std::fs::create_dir_all(&cwd_dir).unwrap();
    let path = cwd_dir.join(format!("2026-12-09T00-00-00Z_{session_id}.jsonl"));
    let header = json!({
        "kind":"header", "version":4, "id":session_id, "cwd":"/Users/test/project",
    });
    let user_entry = json!({
        "kind":"entry", "type":"message", "id":"entry-u9", "parentId":null,
        "timestamp":1, "lane":"main",
        "message":{"kind":"user","role":"user","content":"hi again","timestamp":1},
    });
    let assistant_entry = json!({
        "kind":"entry", "type":"message", "id":"entry-a9", "parentId":"entry-u9",
        "timestamp":2, "lane":"main",
        "message":{"kind":"assistant","role":"assistant","stopReason":"stop",
            "content":[{"type":"text","text":"earlier reply"}],"timestamp":2},
    });
    std::fs::write(
        &path,
        format!(
            "{}\n{}\n{}\n",
            serde_json::to_string(&header).unwrap(),
            serde_json::to_string(&user_entry).unwrap(),
            serde_json::to_string(&assistant_entry).unwrap(),
        ),
    )
    .unwrap();

    let _guard = ENV_LOCK.lock().await;
    let previous = std::env::var_os("RPI_ACP_SESSION_DIR");
    std::env::set_var("RPI_ACP_SESSION_DIR", &root);

    let (stdin, _commands) = tokio::io::duplex(8192);
    let (rpc, events) = HostSession::test_connection(stdin, 64);
    let session = Session::attach_for_test_id(rpc.clone(), session_id.clone())
        .await
        .unwrap();
    let (output, peer) = tokio::io::duplex(65536);
    let writer = Arc::new(Writer::with_output(output));
    let _pump = crate::external_run_pump::ExternalRunPump::spawn(
        session_id.clone(),
        Arc::clone(&writer),
        rpc.subscribe_raw(),
        crate::session::external_run_updates_for_test(),
        {
            Arc::new(move || {
                // The new run's prompt entry is already the branch leaf.
                Box::pin(async move { Some("entry-u9".to_owned()) })
                    as std::pin::Pin<Box<dyn std::future::Future<Output = Option<String>> + Send>>
            })
        },
        crate::history::session_directory(&session_id).ok(),
    );
    let mut reader = BufReader::new(peer).lines();

    events
        .send(
            json!({"type":"execution_started","runId":null,"requestId":null,
            "executionId":"exec-1","lane":"main"}),
        )
        .unwrap();
    events
        .send(
            json!({"type":"agent_settled","requestId":null,"executionId":"exec-1",
            "lane":"main","outcome":"completed","finalText":"new reply"}),
        )
        .unwrap();
    drop(events);

    let mut order = Vec::new();
    while let Some(value) = next_update(&mut reader).await {
        let update = &value["params"]["update"];
        match update["sessionUpdate"].as_str() {
            Some("user_message_chunk") => order.push("user"),
            Some("agent_message_chunk") => order.push("agent"),
            _ => {}
        }
    }
    match previous {
        Some(value) => std::env::set_var("RPI_ACP_SESSION_DIR", value),
        None => std::env::remove_var("RPI_ACP_SESSION_DIR"),
    }
    assert_eq!(
        order.first().copied(),
        Some("user"),
        "user text must precede assistant content: {order:?}"
    );
    assert!(
        order.contains(&"user") && order.contains(&"agent"),
        "both sides missing: {order:?}"
    );
    session.stop_external_run_pump();
    let _ = std::fs::remove_dir_all(&root);
}

/// A custom message frame inside the traced run (the mesh notice, role
/// "custom") yields no user updates and must NOT mark the run's user text as
/// emitted: the settled-run recovery still has to run and find the prompt.
#[tokio::test]
async fn pump_custom_notice_frames_do_not_block_recovery() {
    // Saved transcript: the injected prompt followed by the reply.
    let session_id = uuid::Uuid::new_v4().to_string();
    let root = std::env::temp_dir().join(format!("acp-pump-notice-{}", uuid::Uuid::new_v4()));
    let cwd_dir = root.join(&session_id).join("--Users-test-project--");
    std::fs::create_dir_all(&cwd_dir).unwrap();
    let path = cwd_dir.join(format!("2026-12-09T00-00-00Z_{session_id}.jsonl"));
    let header = json!({
        "kind":"header", "version":4, "id":session_id, "cwd":"/Users/test/project",
    });
    let user_entry = json!({
        "kind":"entry", "type":"message", "id":"entry-u1", "parentId":null,
        "timestamp":1, "lane":"main",
        "message":{"kind":"user","role":"user","content":"hi from wechat","timestamp":1},
    });
    let assistant_entry = json!({
        "kind":"entry", "type":"message", "id":"entry-a1", "parentId":"entry-u1",
        "timestamp":2, "lane":"main",
        "message":{"kind":"assistant","role":"assistant","stopReason":"stop",
            "content":[{"type":"text","text":"reply"}],"timestamp":2},
    });
    std::fs::write(
        &path,
        format!(
            "{}\n{}\n{}\n",
            serde_json::to_string(&header).unwrap(),
            serde_json::to_string(&user_entry).unwrap(),
            serde_json::to_string(&assistant_entry).unwrap(),
        ),
    )
    .unwrap();

    let _guard = ENV_LOCK.lock().await;
    let previous = std::env::var_os("RPI_ACP_SESSION_DIR");
    std::env::set_var("RPI_ACP_SESSION_DIR", &root);

    let (stdin, _commands) = tokio::io::duplex(8192);
    let (rpc, events) = HostSession::test_connection(stdin, 64);
    let session = Session::attach_for_test_id(rpc.clone(), session_id.clone())
        .await
        .unwrap();
    let (output, peer) = tokio::io::duplex(65536);
    let writer = Arc::new(Writer::with_output(output));
    let _pump = crate::external_run_pump::ExternalRunPump::spawn(
        session_id.clone(),
        Arc::clone(&writer),
        rpc.subscribe_raw(),
        crate::session::external_run_updates_for_test(),
        {
            Arc::new(move || {
                Box::pin(async move { Some("entry-a1".to_owned()) })
                    as std::pin::Pin<Box<dyn std::future::Future<Output = Option<String>> + Send>>
            })
        },
        crate::history::session_directory(&session_id).ok(),
    );
    let mut reader = BufReader::new(peer).lines();

    // The run: the mesh notice (custom) rides the same execution, then settle.
    events
        .send(
            json!({"type":"execution_started","runId":null,"requestId":null,
            "executionId":"exec-1","lane":"main"}),
        )
        .unwrap();
    events
        .send(
            json!({"type":"message_start","requestId":null,"executionId":"exec-1",
            "lane":"main","messageId":"entry-c1",
            "message":{"kind":"custom","role":"custom","customType":"rpi-mesh",
                "content":"📨 微信: hi"}}),
        )
        .unwrap();
    events
        .send(
            json!({"type":"agent_settled","requestId":null,"executionId":"exec-1",
            "lane":"main","outcome":"completed","finalText":"reply"}),
        )
        .unwrap();
    drop(events);

    let mut saw_user = false;
    while let Some(value) = next_update(&mut reader).await {
        let update = &value["params"]["update"];
        if update["sessionUpdate"] == "user_message_chunk" {
            saw_user = true;
            assert_eq!(update["content"]["text"], "hi from wechat");
        }
    }
    match previous {
        Some(value) => std::env::set_var("RPI_ACP_SESSION_DIR", value),
        None => std::env::remove_var("RPI_ACP_SESSION_DIR"),
    }
    assert!(
        saw_user,
        "custom notice frames blocked the settled-run user recovery"
    );
    session.stop_external_run_pump();
    let _ = std::fs::remove_dir_all(&root);
}

/// An idle-lane injection publishes no user-message frames at all (the prompt
/// rides `operation_started`; the native host only emits MessageStart/End for
/// QUEUED prompts). The settled run must recover the user text from the
/// saved transcript tail.
#[tokio::test]
async fn pump_recovers_idle_injected_user_text_from_the_transcript() {
    // Build a saved session the recovery path can read: a user entry followed
    // by the assistant reply, in a cwd-named subdirectory of a fake root.
    let session_id = uuid::Uuid::new_v4().to_string();
    let root = std::env::temp_dir().join(format!("acp-pump-recover-{}", uuid::Uuid::new_v4()));
    // The saved layout is root/<session_id>/<cwd-slug>/<ts>_<id>.jsonl, and
    // the Session resolves its transcript root as <root>/<session_id>.
    let cwd_dir = root.join(&session_id).join("--Users-test-project--");
    std::fs::create_dir_all(&cwd_dir).unwrap();
    let path = cwd_dir.join(format!("2026-12-09T00-00-00Z_{session_id}.jsonl"));
    // The saved JSONL header line is the native header; entries follow.
    let header = json!({
        "kind":"header", "version":4, "id":session_id,
        "cwd":"/Users/test/project",
    });
    let user_entry = json!({
        "kind":"entry", "type":"message", "id":"entry-u1", "parentId":null,
        "timestamp":1, "lane":"main",
        "message":{"kind":"user","role":"user","content":"hi from wechat","timestamp":1},
    });
    let assistant_entry = json!({
        "kind":"entry", "type":"message", "id":"entry-a1", "parentId":"entry-u1",
        "timestamp":2, "lane":"main",
        "message":{"kind":"assistant","role":"assistant","stopReason":"stop",
            "content":[{"type":"text","text":"reply"}],"timestamp":2},
    });
    std::fs::write(
        &path,
        format!(
            "{}\n{}\n{}\n",
            serde_json::to_string(&header).unwrap(),
            serde_json::to_string(&user_entry).unwrap(),
            serde_json::to_string(&assistant_entry).unwrap(),
        ),
    )
    .unwrap();

    // Point the ACP session root at the fake tree for this test: the Session
    // resolves its saved-transcript root from the environment at pump start.
    // Env mutation is process-global, so serialize with a lock.
    let _guard = ENV_LOCK.lock().await;
    // SAFETY: single-threaded with respect to this env var via ENV_LOCK.
    let previous = std::env::var_os("RPI_ACP_SESSION_DIR");
    std::env::set_var("RPI_ACP_SESSION_DIR", &root);

    let (stdin, _commands) = tokio::io::duplex(8192);
    let (rpc, events) = HostSession::test_connection(stdin, 64);
    let session = Session::attach_for_test_id(rpc.clone(), session_id.clone())
        .await
        .unwrap();
    let (output, peer) = tokio::io::duplex(65536);
    let writer = Arc::new(Writer::with_output(output));
    // Spawn the pump directly with a known leaf so the recovery path reads
    // the branch deterministically (the fixture child never answers get_state).
    let leaf_leaf = format!("{session_id}:entry-a1");
    let _pump = crate::external_run_pump::ExternalRunPump::spawn(
        session_id.clone(),
        Arc::clone(&writer),
        rpc.subscribe_raw(),
        crate::session::external_run_updates_for_test(),
        {
            let leaf_leaf = leaf_leaf.clone();
            Arc::new(move || {
                let leaf_id = leaf_leaf.rsplit(':').next().unwrap_or("").to_owned();
                Box::pin(async move { Some(leaf_id) })
                    as std::pin::Pin<Box<dyn std::future::Future<Output = Option<String>> + Send>>
            })
        },
        crate::history::session_directory(&session_id).ok(),
    );
    let mut reader = BufReader::new(peer).lines();

    // Idle injection on the wire: no user-message frames, just the run.
    events
        .send(
            json!({"type":"execution_started","runId":null,"requestId":null,
            "executionId":"exec-idle","lane":"main"}),
        )
        .unwrap();
    events
        .send(
            json!({"type":"agent_settled","requestId":null,"executionId":"exec-idle",
            "lane":"main","outcome":"completed","finalText":"reply"}),
        )
        .unwrap();
    drop(events);

    let mut saw_user = false;
    let mut saw_reply = false;
    while let Some(value) = next_update(&mut reader).await {
        let update = &value["params"]["update"];
        match update["sessionUpdate"].as_str() {
            Some("user_message_chunk") => {
                saw_user = true;
                assert_eq!(update["content"]["text"], "hi from wechat");
                assert_eq!(update["messageId"], "entry-u1");
            }
            Some("agent_message_chunk") => {
                saw_reply = true;
                assert_eq!(update["content"]["text"], "reply");
            }
            _ => {}
        }
    }
    match previous {
        Some(value) => std::env::set_var("RPI_ACP_SESSION_DIR", value),
        None => std::env::remove_var("RPI_ACP_SESSION_DIR"),
    }
    assert!(saw_user, "recovery missed the idle-injected user text");
    assert!(saw_reply, "recovery missed the settled finalText");
    session.stop_external_run_pump();
    let _ = std::fs::remove_dir_all(&root);
}
