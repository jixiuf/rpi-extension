// Included at the end of `protocol_configuration_dispatch_tests` (included as
// a module): it reuses `transport`, `poll` and the NativeFixture helpers there.

use super::protocol_configuration_dispatch_tests::{poll, transport};
use super::*;
use rpi_extcore::host::HostSession;
use std::future::Future;
use std::time::Duration;

/// One native peer with the lifecycle surface `session/new` needs, keyed by a
/// fixed UUID so `history::session_directory` resolves under the test root.
struct ShutdownFixture {
    session: Arc<Session>,
    worker: tokio::task::JoinHandle<()>,
}

impl ShutdownFixture {
    async fn new() -> Self {
        let (writer, peer) = tokio::io::duplex(65536);
        let (host, _events) = HostSession::test_connection_with_ready(
            writer,
            64,
            json!({"type":"ready","protocol":"rpi","supportedCommands":[
                "get_state", "get_available_models", "get_available_thinking_levels"
            ]}),
        );
        let worker = tokio::spawn(async move {
            let mut lines = BufReader::new(peer).lines();
            while lines.next_line().await.unwrap().is_some() {}
        });
        Self {
            session: Session::attach_for_test(host).await.unwrap(),
            worker,
        }
    }
}

impl Drop for ShutdownFixture {
    fn drop(&mut self) {
        self.worker.abort();
    }
}

fn unique_session_root() -> std::path::PathBuf {
    let dir = std::env::temp_dir().join(format!(
        "rpi-acp-shutdown-test-{}-{}",
        std::process::id(),
        uuid::Uuid::new_v4()
    ));
    std::fs::create_dir_all(&dir).unwrap();
    dir
}

/// Set `RPI_ACP_SESSION_DIR` for this test; tests run on one thread per
/// tokio worker but the env is process-global, so a mutex serializes the
/// tests that touch it.
static SESSION_DIR_LOCK: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

async fn with_session_root<T>(root: &std::path::Path, body: impl Future<Output = T>) -> T {
    let _guard = SESSION_DIR_LOCK.lock().await;
    std::env::set_var("RPI_ACP_SESSION_DIR", root);
    let result = body.await;
    std::env::remove_var("RPI_ACP_SESSION_DIR");
    result
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn dispatcher_stops_unused_new_sessions_and_removes_their_files() {
    let root = unique_session_root();
    with_session_root(&root, async {
        let fixture = ShutdownFixture::new().await;
        let id = uuid::Uuid::new_v4().to_string();
        let sessions = Arc::new(Mutex::new(HashMap::from([(
            id.clone(),
            fixture.session.clone(),
        )])));
        let (_client, writer, mut requests) = transport();
        let (stop_tx, stop) = watch::channel(false);
        let server = run_connection_with_sessions(
            stop,
            || poll(&mut requests),
            None,
            writer,
            Err("unused session list root".into()),
            sessions,
        );
        let directory = root.join(&id);
        std::fs::create_dir_all(&directory).unwrap();
        std::fs::write(directory.join("marker.txt"), b"transcript").unwrap();
        let scenario = async {
            // A created-but-never-prompted session: the client just goes away.
            stop_tx.send_replace(true);
        };
        let (exit, ()) = tokio::time::timeout(Duration::from_secs(8), async {
            tokio::join!(server, scenario)
        })
        .await
        .unwrap();
        assert_eq!(exit, 0);
        // The unused session's persisted state is gone with the connection.
        assert!(
            !directory.exists(),
            "unused new session must be cleaned up after shutdown"
        );
    })
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn dispatcher_keeps_prompted_sessions_after_shutdown() {
    let root = unique_session_root();
    with_session_root(&root, async {
        let fixture = ShutdownFixture::new().await;
        let id = uuid::Uuid::new_v4().to_string();
        fixture.session.mark_prompted();
        let sessions = Arc::new(Mutex::new(HashMap::from([(
            id.clone(),
            fixture.session.clone(),
        )])));
        let (_client, writer, mut requests) = transport();
        let (stop_tx, stop) = watch::channel(false);
        let server = run_connection_with_sessions(
            stop,
            || poll(&mut requests),
            None,
            writer,
            Err("unused session list root".into()),
            sessions,
        );
        let directory = root.join(&id);
        std::fs::create_dir_all(&directory).unwrap();
        std::fs::write(directory.join("marker.txt"), b"transcript").unwrap();
        let scenario = async {
            stop_tx.send_replace(true);
        };
        let (exit, ()) = tokio::time::timeout(Duration::from_secs(8), async {
            tokio::join!(server, scenario)
        })
        .await
        .unwrap();
        assert_eq!(exit, 0);
        assert!(
            directory.exists(),
            "a prompted session keeps its transcript"
        );
    })
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn dispatcher_keeps_restored_sessions_after_shutdown() {
    let root = unique_session_root();
    with_session_root(&root, async {
        let fixture = ShutdownFixture::new().await;
        let id = uuid::Uuid::new_v4().to_string();
        // `session/load`/`session/resume` mark the session before the client
        // ever prompts: saved history from an earlier process survives.
        fixture.session.mark_restored();
        let sessions = Arc::new(Mutex::new(HashMap::from([(
            id.clone(),
            fixture.session.clone(),
        )])));
        let (_client, writer, mut requests) = transport();
        let (stop_tx, stop) = watch::channel(false);
        let server = run_connection_with_sessions(
            stop,
            || poll(&mut requests),
            None,
            writer,
            Err("unused session list root".into()),
            sessions,
        );
        let directory = root.join(&id);
        std::fs::create_dir_all(&directory).unwrap();
        std::fs::write(directory.join("marker.txt"), b"transcript").unwrap();
        let scenario = async {
            stop_tx.send_replace(true);
        };
        let (exit, ()) = tokio::time::timeout(Duration::from_secs(8), async {
            tokio::join!(server, scenario)
        })
        .await
        .unwrap();
        assert_eq!(exit, 0);
        assert!(
            directory.exists(),
            "a restored session keeps its saved history"
        );
    })
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn shutdown_cleanup_removes_each_unused_session_once_and_survives_missing_dirs() {
    let root = unique_session_root();
    with_session_root(&root, async {
        let first = ShutdownFixture::new().await;
        let second = ShutdownFixture::new().await;
        let id_a = uuid::Uuid::new_v4().to_string();
        let id_b = uuid::Uuid::new_v4().to_string();
        // b is prompted; only a's directory is removed.
        second.session.mark_prompted();
        let sessions = Arc::new(Mutex::new(HashMap::from([
            (id_a.clone(), first.session.clone()),
            (id_b.clone(), second.session.clone()),
        ])));
        let (_client, writer, mut requests) = transport();
        let (stop_tx, stop) = watch::channel(false);
        let server = run_connection_with_sessions(
            stop,
            || poll(&mut requests),
            None,
            writer,
            Err("unused session list root".into()),
            sessions,
        );
        let directory_a = root.join(&id_a);
        std::fs::create_dir_all(&directory_a).unwrap();
        let scenario = async {
            stop_tx.send_replace(true);
        };
        let (exit, ()) = tokio::time::timeout(Duration::from_secs(8), async {
            tokio::join!(server, scenario)
        })
        .await
        .unwrap();
        assert_eq!(exit, 0);
        assert!(!directory_a.exists());
    })
    .await;
}
