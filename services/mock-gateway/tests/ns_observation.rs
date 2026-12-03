//! NS-1 tests (plan §2, N1–N4): the sweeper tick
//! observes the files root — no subscription needed.
//!
//! NS-2 tests (plan §3, N5–N7): restart and backfill
//! semantics — a restart rebuilds the in-memory
//! baseline, never backfills downtime changes
//! (Q-NS-05), and the first tick after startup rides
//! the first 10 s sweeper boundary (Q-NS-07, cold
//! start). A "restart" here is a second `AppState`
//! built on the same directory: `files_last_tree` is
//! per-instance memory, and the second
//! `sqlite_import_and_switch` on the same DB is a
//! no-op (import already done, seed first-write-wins),
//! so no HTTP server is needed and there is no old
//! server task to abort.
//!
//! NS-3 tests (plan §4, N8–N10): the shared baseline
//! works from both directions (Q-NS-09); disconnect
//! stops the tick but not the subscribe (Q-NS-11);
//! the `MOCK_FILES_BACKGROUND_OBSERVE` switch stops
//! the tick but not the subscribe (Q-NS-12).
//!
//! The step under test is `AppState::observe_files_root_once`
//! (the same function the 10 s sweeper tick calls after
//! Outbox delivery). Tests drive it directly — no
//! wall-clock waits for 10 s ticks, and no sweeper is
//! spawned (integration tests serve with `axum::serve`,
//! not `serve()`). No loops are started, so the model
//! never gets a call.

use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use mock_gateway::server::{app, AppState};
use mock_gateway::sqlite_store;
use serde_json::{json, Value};
use tokio::net::TcpListener;

static NEXT: AtomicUsize = AtomicUsize::new(1);

/// sha256("[]") — the tree cursor of an empty files
/// root, computed independently (python3 hashlib),
/// never copied from code output.
const EMPTY_TREE_CURSOR: &str =
    "4f53cda18c2baa0c0354bb5f9a3ecbe5ed12ab4d8e11ba873c2f11161202b945";

/// sha256("probe.txt") — the path hash of the probe
/// file, computed independently (python3 hashlib).
const PROBE_PATH_HASH: &str =
    "a4c25c3a462047abd86f67138f5209ad1fa94f6852de8bd8287fd7bd4f218699";

/// sha256("probe2.txt") — the path hash of the second
/// probe file, computed independently (python3 hashlib).
const PROBE2_PATH_HASH: &str =
    "97617f50c3b81f1ad2ca62016732a7695e0d6e4b74da6c09b756fd6e9f1293d0";

fn temp_dir(tag: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!(
        "bu2agent-ns1-{tag}-{}-{}",
        std::process::id(),
        NEXT.fetch_add(1, Ordering::SeqCst)
    ));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    dir
}

/// NS-3 (Q-NS-12): state construction is serialized
/// in this binary — tests share one process env, and
/// the background-observe switch is read at
/// construction, so a test that sets
/// `MOCK_FILES_BACKGROUND_OBSERVE` must hold this lock
/// from the set until the state is built and the var is
/// restored; every other construction in this file goes
/// through the same lock, so no test can build a state
/// while another test's var is in force. The lock only
/// covers construction — once a state exists its switch
/// value is a plain field.
static STATE_BUILD_LOCK: std::sync::Mutex<()> = std::sync::Mutex::new(());

fn build_sqlite_state(dir: &Path) -> AppState {
    let _guard = STATE_BUILD_LOCK.lock().unwrap();
    build_sqlite_state_inner(dir)
}

fn build_sqlite_state_inner(dir: &Path) -> AppState {
    let state = AppState::with_files_root_and_approvals(
        dir.join("files"),
        Some(dir.join("approvals.jsonl")),
    )
    .with_sqlite_path(dir.join("gateway.sqlite3"));
    state.sqlite_import_and_switch().expect("switch");
    state
}

fn build_jsonl_state(dir: &Path) -> AppState {
    let _guard = STATE_BUILD_LOCK.lock().unwrap();
    AppState::with_files_root_and_approvals(dir.join("files"), Some(dir.join("approvals.jsonl")))
}

struct Harness {
    dir: PathBuf,
    url: String,
    client: reqwest::Client,
    #[allow(dead_code)]
    server: Option<tokio::task::JoinHandle<()>>,
    state: AppState,
}

impl Harness {
    async fn serve() -> Self {
        let dir = temp_dir("harness");
        std::fs::create_dir_all(dir.join("files")).unwrap();
        let state = build_sqlite_state(&dir);
        Self::serve_on(dir, state).await
    }

    /// Serve an already-built state (N10: the state was
    /// built with the env switch set, so it must not be
    /// rebuilt here).
    async fn serve_on(dir: PathBuf, state: AppState) -> Self {
        let serve_state = state.clone();
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        let server = tokio::spawn(async move {
            axum::serve(listener, app(serve_state)).await.unwrap()
        });
        Self {
            dir,
            url,
            client: reqwest::Client::builder()
                .timeout(Duration::from_secs(60))
                .build()
                .unwrap(),
            server: Some(server),
            state,
        }
    }

    fn db(&self) -> rusqlite::Connection {
        let conn = sqlite_store::open_db(&self.dir.join("gateway.sqlite3")).expect("open db");
        conn.busy_timeout(Duration::from_secs(5))
            .expect("busy timeout");
        conn
    }

    async fn ok(&self, path: &str, value: Value) -> Value {
        let response = self
            .client
            .post(format!("{}{}", self.url, path))
            .json(&value)
            .send()
            .await
            .unwrap();
        let status = response.status().as_u16();
        let body: Value = response.json().await.unwrap_or(Value::Null);
        assert_eq!(status, 200, "{path}: {body}");
        body
    }

    fn file_changed_events(&self) -> Vec<Value> {
        let conn = self.db();
        let events = sqlite_store::list_events(&conn).unwrap();
        events
            .iter()
            .filter(|e| e.event_type == "file.changed")
            .map(|e| serde_json::from_str(&e.payload_json).unwrap())
            .collect()
    }

    fn count_events(&self, event_type: &str) -> usize {
        let conn = self.db();
        sqlite_store::list_events(&conn)
            .unwrap()
            .iter()
            .filter(|e| e.event_type == event_type)
            .count()
    }

    fn files_root_cursor(&self) -> String {
        let conn = self.db();
        sqlite_store::list_sources(&conn)
            .unwrap()
            .into_iter()
            .find(|r| r.source_id == "files-root")
            .expect("files-root row must exist")
            .cursor
    }

    fn watcher_cursor(&self) -> i64 {
        let conn = self.db();
        sqlite_store::list_event_cursors(&conn)
            .unwrap()
            .into_iter()
            .find(|c| c.consumer_name == "files-watcher")
            .expect("files-watcher cursor must exist")
            .last_event_id
    }

    fn enqueue_notification(&self, execution_id: &str, topic: &str) -> sqlite_store::OutboxRow {
        let mut conn = self.db();
        let summary = sqlite_store::canonical_json(&json!({
            "kind": "notification",
            "topic": topic,
        }));
        sqlite_store::enqueue_outbox(&mut conn, execution_id, &summary)
            .expect("enqueue notification")
    }
}

fn daytime_clock() -> sqlite_store::DispatcherClock {
    sqlite_store::DispatcherClock::fixed_for_test(10, 0, sqlite_store::now_ms() as i64)
}

/// N1: a file change with no subscription is recorded
/// by one tick-observation call — one `file.changed`
/// event, the `files-watcher` cursor advanced, the
/// `files-root` cursor advanced.
#[tokio::test]
async fn test_n1_tick_observation_writes_events() {
    let h = Harness::serve().await;
    // Baseline: the first observation only builds the
    // baseline — no events, root cursor at the empty
    // tree.
    h.state.observe_files_root_once();
    assert!(h.file_changed_events().is_empty());
    assert_eq!(h.files_root_cursor(), EMPTY_TREE_CURSOR);
    // Change one file, no subscription anywhere.
    std::fs::write(h.dir.join("files").join("probe.txt"), "hello ns-1").unwrap();
    h.state.observe_files_root_once();
    // Exactly one file.changed event: path hash + the
    // cursor transition, never file content.
    let events = h.file_changed_events();
    assert_eq!(events.len(), 1, "one changed file, one event: {events:?}");
    let payload = &events[0];
    assert_eq!(payload["path_hash"], PROBE_PATH_HASH);
    assert_eq!(payload["old_cursor"], EMPTY_TREE_CURSOR);
    let cursor1 = h.files_root_cursor();
    assert_eq!(payload["new_cursor"], cursor1);
    assert_ne!(cursor1, EMPTY_TREE_CURSOR);
    assert!(
        !payload.to_string().contains("hello ns-1"),
        "no file content in the event: {payload}"
    );
    // The files-watcher cursor advanced to the event
    // id, and the fold still holds.
    let conn = h.db();
    let all_events = sqlite_store::list_events(&conn).unwrap();
    let changed_id = all_events
        .iter()
        .find(|e| e.event_type == "file.changed")
        .unwrap()
        .id;
    assert_eq!(h.watcher_cursor(), changed_id);
    assert!(
        sqlite_store::fold_matches_tables(&conn).unwrap(),
        "fold must hold after tick observation"
    );
}

/// N2: the first tick observation only builds the
/// baseline — no events, root cursor advances to the
/// current tree; a no-change tick writes nothing.
#[tokio::test]
async fn test_n2_first_tick_builds_baseline_only() {
    let h = Harness::serve().await;
    assert_eq!(h.files_root_cursor(), "", "seed cursor starts empty");
    h.state.observe_files_root_once();
    assert!(h.file_changed_events().is_empty());
    assert_eq!(h.files_root_cursor(), EMPTY_TREE_CURSOR);
    // A second tick with no changes writes nothing.
    h.state.observe_files_root_once();
    assert!(h.file_changed_events().is_empty());
    assert_eq!(h.files_root_cursor(), EMPTY_TREE_CURSOR);
}

/// N3: tick observation and subscribe share one
/// baseline — a tick-recorded change is not re-reported
/// by a later subscribe, and a subscribe with a stale
/// cursor sees the change without writing a duplicate
/// event.
#[tokio::test]
async fn test_n3_tick_and_subscribe_do_not_break_each_other() {
    let h = Harness::serve().await;
    h.state.observe_files_root_once();
    let cursor0 = h.files_root_cursor();
    assert_eq!(cursor0, EMPTY_TREE_CURSOR);
    std::fs::write(h.dir.join("files").join("probe.txt"), "hello ns-1").unwrap();
    h.state.observe_files_root_once();
    assert_eq!(h.file_changed_events().len(), 1);
    let cursor1 = h.files_root_cursor();
    assert_ne!(cursor1, cursor0);
    // Subscribe with the current cursor: nothing new,
    // no duplicate event.
    let current = h
        .ok("/files/subscribe", json!({"path": "", "cursor": cursor1, "wait_ms": 0}))
        .await;
    assert_eq!(current["changed"], false);
    assert_eq!(current["cursor"], cursor1);
    assert_eq!(h.file_changed_events().len(), 1, "no duplicate event");
    assert_eq!(h.files_root_cursor(), cursor1);
    // Subscribe with the stale baseline cursor: sees
    // the change, still no duplicate event.
    let stale = h
        .ok("/files/subscribe", json!({"path": "", "cursor": cursor0, "wait_ms": 0}))
        .await;
    assert_eq!(stale["changed"], true);
    assert_eq!(stale["cursor"], cursor1);
    assert_eq!(h.file_changed_events().len(), 1, "no duplicate event");
    assert_eq!(h.files_root_cursor(), cursor1);
}

/// N4: a failing observation step does not affect the
/// other sweeper steps. The failure is delivered via
/// the guard path (JSONL mode — no SQLite): the step
/// returns silently, and the Outbox step that follows
/// in tick order still runs to its own guard return.
/// On a healthy SQLite state the two steps run in tick
/// order and each produces its own effect.
#[tokio::test]
async fn test_n4_observation_failure_does_not_affect_outbox() {
    // Guard failure: no SQLite at all.
    let dir = temp_dir("jsonl");
    std::fs::create_dir_all(dir.join("files")).unwrap();
    let jsonl = build_jsonl_state(&dir);
    jsonl.observe_files_root_once();
    assert_eq!(
        jsonl.deliver_pending_outbox(),
        0,
        "guard return, no panic"
    );
    // Healthy SQLite: two ticks in sweeper order
    // (deliver, then observe).
    let h = Harness::serve().await;
    let _row = h.enqueue_notification("exec-n4-1", "n4-topic");
    assert_eq!(
        h.state.deliver_pending_outbox_with_clock(Some(daytime_clock())),
        1,
        "tick 1 delivers the notification"
    );
    h.state.observe_files_root_once();
    assert!(h.file_changed_events().is_empty(), "tick 1 builds baseline");
    std::fs::write(h.dir.join("files").join("probe.txt"), "hello ns-1").unwrap();
    assert_eq!(
        h.state.deliver_pending_outbox_with_clock(Some(daytime_clock())),
        0,
        "tick 2 has nothing left to deliver"
    );
    h.state.observe_files_root_once();
    assert_eq!(h.file_changed_events().len(), 1, "tick 2 records the change");
    assert_eq!(h.count_events("outbox.sent"), 1);
    assert_eq!(
        h.file_changed_events().len(),
        1,
        "delivery left file events alone"
    );
}

/// Direct-state reads for the restart tests (N5–N7):
/// no HTTP server is started, so there is no old server
/// task to abort — a "restart" is just a second
/// `AppState` built on the same directory, after the
/// first one is dropped.
fn open_conn(dir: &Path) -> rusqlite::Connection {
    let conn = sqlite_store::open_db(&dir.join("gateway.sqlite3")).expect("open db");
    conn.busy_timeout(Duration::from_secs(5))
        .expect("busy timeout");
    conn
}

fn direct_file_changed_events(dir: &Path) -> Vec<Value> {
    let conn = open_conn(dir);
    sqlite_store::list_events(&conn)
        .unwrap()
        .iter()
        .filter(|e| e.event_type == "file.changed")
        .map(|e| serde_json::from_str(&e.payload_json).unwrap())
        .collect()
}

/// NS-4: direct-state reads of `file.changed_overflow`
/// payloads (same shape as the file.changed reader
/// above).
fn direct_overflow_events(dir: &Path) -> Vec<Value> {
    let conn = open_conn(dir);
    sqlite_store::list_events(&conn)
        .unwrap()
        .iter()
        .filter(|e| e.event_type == "file.changed_overflow")
        .map(|e| serde_json::from_str(&e.payload_json).unwrap())
        .collect()
}

fn direct_files_root_cursor(dir: &Path) -> String {
    let conn = open_conn(dir);
    sqlite_store::list_sources(&conn)
        .unwrap()
        .into_iter()
        .find(|r| r.source_id == "files-root")
        .expect("files-root row must exist")
        .cursor
}

fn direct_watcher_cursor(dir: &Path) -> i64 {
    let conn = open_conn(dir);
    sqlite_store::list_event_cursors(&conn)
        .unwrap()
        .into_iter()
        .find(|c| c.consumer_name == "files-watcher")
        .expect("files-watcher cursor must exist")
        .last_event_id
}

/// N5 (NS-2, Q-NS-05/Q-NS-07): a restart writes no
/// events — the new process's first tick only rebuilds
/// the baseline, and the root cursor stays at the
/// current tree cursor.
#[tokio::test]
async fn test_n5_restart_first_tick_writes_no_events() {
    let dir = temp_dir("ns2-n5");
    std::fs::create_dir_all(dir.join("files")).unwrap();
    let state1 = build_sqlite_state(&dir);
    state1.observe_files_root_once();
    assert!(direct_file_changed_events(&dir).is_empty());
    assert_eq!(direct_files_root_cursor(&dir), EMPTY_TREE_CURSOR);
    // Simulate the gateway process exiting.
    drop(state1);
    let state2 = build_sqlite_state(&dir);
    state2.observe_files_root_once();
    assert!(
        direct_file_changed_events(&dir).is_empty(),
        "a restart writes no events"
    );
    assert_eq!(
        direct_files_root_cursor(&dir),
        EMPTY_TREE_CURSOR,
        "cursor stays at the current (empty) tree"
    );
}

/// N6 (NS-2): the cursor does not regress across a
/// restart and the event count is unchanged — the new
/// process's first tick rebuilds the baseline from the
/// current tree without replaying the pre-restart
/// change.
#[tokio::test]
async fn test_n6_restart_keeps_cursor_and_event_count() {
    let dir = temp_dir("ns2-n6");
    std::fs::create_dir_all(dir.join("files")).unwrap();
    let state1 = build_sqlite_state(&dir);
    state1.observe_files_root_once();
    std::fs::write(dir.join("files").join("probe.txt"), "hello ns-1").unwrap();
    state1.observe_files_root_once();
    let events = direct_file_changed_events(&dir);
    assert_eq!(events.len(), 1, "one changed file, one event");
    assert_eq!(events[0]["path_hash"], PROBE_PATH_HASH);
    let cursor1 = direct_files_root_cursor(&dir);
    assert_eq!(events[0]["new_cursor"], cursor1);
    assert_ne!(cursor1, EMPTY_TREE_CURSOR);
    let watcher1 = direct_watcher_cursor(&dir);
    // Simulate the gateway process exiting; nothing
    // changes while it is down.
    drop(state1);
    let state2 = build_sqlite_state(&dir);
    state2.observe_files_root_once();
    assert_eq!(
        direct_file_changed_events(&dir).len(),
        1,
        "no duplicate event after restart"
    );
    assert_eq!(
        direct_files_root_cursor(&dir),
        cursor1,
        "cursor does not regress"
    );
    assert_eq!(
        direct_watcher_cursor(&dir),
        watcher1,
        "watcher cursor unchanged"
    );
    // The rebuilt baseline is live: a change made after
    // the restart is recorded exactly once, against the
    // rebuilt baseline.
    std::fs::write(dir.join("files").join("probe2.txt"), "hello ns-2").unwrap();
    state2.observe_files_root_once();
    let events = direct_file_changed_events(&dir);
    assert_eq!(events.len(), 2, "one event for the post-restart change");
    assert_eq!(events[1]["path_hash"], PROBE2_PATH_HASH);
    assert_eq!(events[1]["old_cursor"], cursor1);
}

/// N7 (NS-2, Q-NS-05 — the lock): a change made while
/// the gateway is down is NOT backfilled. The new
/// process's first tick rebuilds the baseline from the
/// current tree (root cursor advances to it) and writes
/// no event for the downtime change.
#[tokio::test]
async fn test_n7_downtime_change_is_not_backfilled() {
    let dir = temp_dir("ns2-n7");
    std::fs::create_dir_all(dir.join("files")).unwrap();
    let state1 = build_sqlite_state(&dir);
    state1.observe_files_root_once();
    assert_eq!(direct_files_root_cursor(&dir), EMPTY_TREE_CURSOR);
    // Simulate the gateway process exiting.
    drop(state1);
    // Downtime change: written while no gateway runs.
    std::fs::write(dir.join("files").join("probe.txt"), "hello ns-1").unwrap();
    let state2 = build_sqlite_state(&dir);
    state2.observe_files_root_once();
    assert!(
        direct_file_changed_events(&dir).is_empty(),
        "no backfill for the downtime change"
    );
    let cursor_after = direct_files_root_cursor(&dir);
    assert_ne!(
        cursor_after, EMPTY_TREE_CURSOR,
        "root cursor advances to the current tree"
    );
    // The rebuilt baseline is live: a further change is
    // recorded exactly once, against the new baseline —
    // the downtime change stays silently absorbed.
    std::fs::write(dir.join("files").join("probe2.txt"), "hello ns-2").unwrap();
    state2.observe_files_root_once();
    let events = direct_file_changed_events(&dir);
    assert_eq!(
        events.len(),
        1,
        "one event for the post-restart change, none for downtime"
    );
    assert_eq!(events[0]["path_hash"], PROBE2_PATH_HASH);
    assert_eq!(events[0]["old_cursor"], cursor_after);
}

/// Build a state with one env var set to `value`,
/// restoring the previous value before returning.
/// Holds STATE_BUILD_LOCK across the whole set →
/// build → restore, so no other test can build a
/// state while the var is in force. (NS-3 introduced
/// this for the background-observe switch; NS-4
/// reuses it for the collect timeout.)
fn build_state_with_env_var(dir: &Path, key: &str, value: &str) -> AppState {
    let _guard = STATE_BUILD_LOCK.lock().unwrap();
    let prev = std::env::var_os(key);
    std::env::set_var(key, value);
    let state = build_sqlite_state_inner(dir);
    match prev {
        Some(v) => std::env::set_var(key, v),
        None => std::env::remove_var(key),
    }
    state
}

/// Build a state with `MOCK_FILES_BACKGROUND_OBSERVE`
/// set to `value`, restoring the previous value before
/// returning.
fn build_state_with_switch(dir: &Path, value: &str) -> AppState {
    build_state_with_env_var(dir, "MOCK_FILES_BACKGROUND_OBSERVE", value)
}

/// NS-4: build a state with the collect timeout
/// (`MOCK_FILES_COLLECT_TIMEOUT_MS`) set to `value`.
fn build_state_with_timeout(dir: &Path, value: &str) -> AppState {
    build_state_with_env_var(dir, "MOCK_FILES_COLLECT_TIMEOUT_MS", value)
}

/// N8 (NS-3, Q-NS-09): the shared baseline works from
/// the other direction too — a change first recorded by
/// a subscribe is not re-recorded by a later tick, and
/// a long-poll subscribe after the tick sees nothing new
/// and writes no duplicate event. (N3 covers
/// tick-then-subscribe; this covers subscribe-then-tick
/// plus the wait_ms poll loop — the angles N3 does not
/// reach.)
#[tokio::test]
async fn test_n8_subscribe_then_tick_no_duplicate() {
    let h = Harness::serve().await;
    h.state.observe_files_root_once();
    std::fs::write(h.dir.join("files").join("probe.txt"), "hello ns-1").unwrap();
    // Subscribe discovers the change first: changed=true, exactly 1 event.
    let sub = h
        .ok(
            "/files/subscribe",
            json!({"path": "", "cursor": EMPTY_TREE_CURSOR, "wait_ms": 0}),
        )
        .await;
    assert_eq!(sub["changed"], true);
    assert_eq!(h.file_changed_events().len(), 1);
    let cursor1 = h.files_root_cursor();
    assert_ne!(cursor1, EMPTY_TREE_CURSOR);
    // A tick afterwards writes nothing for the same change.
    h.state.observe_files_root_once();
    assert_eq!(
        h.file_changed_events().len(),
        1,
        "no duplicate event from the tick"
    );
    assert_eq!(h.files_root_cursor(), cursor1);
    // Long-poll subscribe with the current cursor: waits,
    // sees nothing new, writes no duplicate event.
    let waited = h
        .ok(
            "/files/subscribe",
            json!({"path": "", "cursor": cursor1, "wait_ms": 200}),
        )
        .await;
    assert_eq!(waited["changed"], false);
    assert_eq!(waited["cursor"], cursor1);
    assert_eq!(
        h.file_changed_events().len(),
        1,
        "no duplicate event from the long-poll subscribe"
    );
}

/// N9 (NS-3, Q-NS-11 — the lock): disconnecting
/// files-root stops the tick observation but not the
/// subscribe. Disconnect and reconnect use the real
/// product routes. Reconnect restores the tick.
#[tokio::test]
async fn test_n9_disconnect_stops_tick_not_subscribe() {
    let h = Harness::serve().await;
    h.state.observe_files_root_once();
    assert_eq!(h.files_root_cursor(), EMPTY_TREE_CURSOR);
    // Disconnect via the real route.
    let disconnected = h
        .ok("/sources/files-root/disconnect", json!({}))
        .await;
    assert_eq!(disconnected["status"], "disconnected");
    // Change + tick while disconnected: no event, cursor does not move.
    std::fs::write(h.dir.join("files").join("probe.txt"), "hello ns-1").unwrap();
    h.state.observe_files_root_once();
    assert!(
        h.file_changed_events().is_empty(),
        "tick is stopped while disconnected"
    );
    assert_eq!(
        h.files_root_cursor(),
        EMPTY_TREE_CURSOR,
        "cursor does not advance while disconnected"
    );
    // Subscribe still observes the same change (foreground read).
    let sub = h
        .ok(
            "/files/subscribe",
            json!({"path": "", "cursor": EMPTY_TREE_CURSOR, "wait_ms": 0}),
        )
        .await;
    assert_eq!(sub["changed"], true);
    assert_eq!(
        h.file_changed_events().len(),
        1,
        "subscribe records the change"
    );
    let cursor1 = h.files_root_cursor();
    assert_ne!(cursor1, EMPTY_TREE_CURSOR);
    // A tick while still disconnected still writes nothing.
    h.state.observe_files_root_once();
    assert_eq!(
        h.file_changed_events().len(),
        1,
        "still stopped while disconnected"
    );
    // Reconnect via the real route: the tick resumes.
    let reconnected = h.ok("/sources/files-root/reconnect", json!({})).await;
    assert_eq!(reconnected["status"], "active");
    std::fs::write(h.dir.join("files").join("probe2.txt"), "hello ns-2").unwrap();
    h.state.observe_files_root_once();
    let events = h.file_changed_events();
    assert_eq!(events.len(), 2, "tick resumes after reconnect");
    assert_eq!(events[1]["path_hash"], PROBE2_PATH_HASH);
    assert_eq!(events[1]["old_cursor"], cursor1);
}

/// N10 (NS-3, Q-NS-12 — the lock): with the switch
/// off the tick does not observe — not even the
/// baseline — but subscribe still does. Both off
/// spellings ("0" and "false") are covered. The
/// default-on case needs no new test: N1 already
/// proves the tick records with no var set.
#[tokio::test]
async fn test_n10_switch_off_stops_tick_not_subscribe() {
    let dir = temp_dir("ns3-n10");
    std::fs::create_dir_all(dir.join("files")).unwrap();
    let state = build_state_with_switch(&dir, "0");
    let h = Harness::serve_on(dir, state).await;
    // Even the baseline tick does not run: cursor stays at the seed "".
    h.state.observe_files_root_once();
    assert_eq!(h.files_root_cursor(), "", "no baseline while switched off");
    assert!(h.file_changed_events().is_empty());
    std::fs::write(h.dir.join("files").join("probe.txt"), "hello ns-1").unwrap();
    h.state.observe_files_root_once();
    assert!(
        h.file_changed_events().is_empty(),
        "tick is stopped while switched off"
    );
    assert_eq!(h.files_root_cursor(), "", "cursor does not advance");
    // Subscribe still observes the change (foreground read).
    // Note: this is the FIRST observation (the switched-off
    // ticks never built a baseline), so — exactly like a
    // first tick or a first subscribe — it only builds the
    // baseline: changed=true with the entries, no event
    // yet, root cursor advances to the current tree.
    let sub = h
        .ok(
            "/files/subscribe",
            json!({"path": "", "cursor": "", "wait_ms": 0}),
        )
        .await;
    assert_eq!(sub["changed"], true);
    assert!(
        h.file_changed_events().is_empty(),
        "first observation only builds the baseline"
    );
    let cursor1 = h.files_root_cursor();
    assert_ne!(cursor1, "", "subscribe advances the cursor");
    // A tick while still switched off still writes nothing.
    h.state.observe_files_root_once();
    assert!(
        h.file_changed_events().is_empty(),
        "still stopped while switched off"
    );
    assert_eq!(h.files_root_cursor(), cursor1);
    // A further change IS recorded by the next subscribe:
    // the baseline now exists, so the subscribe's own
    // observation diffs and writes exactly one event.
    std::fs::write(h.dir.join("files").join("probe2.txt"), "hello ns-2").unwrap();
    let sub2 = h
        .ok(
            "/files/subscribe",
            json!({"path": "", "cursor": cursor1, "wait_ms": 0}),
        )
        .await;
    assert_eq!(sub2["changed"], true);
    let events = h.file_changed_events();
    assert_eq!(
        events.len(),
        1,
        "subscribe records the post-baseline change"
    );
    assert_eq!(events[0]["path_hash"], PROBE2_PATH_HASH);
    assert_eq!(events[0]["old_cursor"], cursor1);
    // And the tick still writes nothing for it.
    h.state.observe_files_root_once();
    assert_eq!(
        h.file_changed_events().len(),
        1,
        "still stopped while switched off"
    );
    // The "false" spelling switches off too (direct state, no HTTP needed).
    let dir2 = temp_dir("ns3-n10-false");
    std::fs::create_dir_all(dir2.join("files")).unwrap();
    let state2 = build_state_with_switch(&dir2, "false");
    std::fs::write(dir2.join("files").join("probe.txt"), "hello ns-1").unwrap();
    state2.observe_files_root_once();
    assert!(
        direct_file_changed_events(&dir2).is_empty(),
        "\"false\" switches off too"
    );
    assert_eq!(
        direct_files_root_cursor(&dir2),
        "",
        "no baseline while switched off"
    );
}

/// NS-4 path hashes for the cap tests, computed
/// independently (python3 hashlib), never copied from
/// code output. A capped 600-file tick keeps the first
/// 500 sorted paths (diff order is sorted) and cuts
/// the last 100:
/// sha256("f000.txt") / sha256("f499.txt") — the first
/// and last kept hashes.
const NS4_FIRST_KEPT_HASH: &str =
    "449c49c22a35865764ca2c2623f06d174db5f8657ce84dbb38c8cbcfa5d9c60b";
const NS4_LAST_KEPT_HASH: &str =
    "a18aec6981fff606f48bf46ddca50a3acd8c694ff461f2fc4f5f6686805e824d";
/// sha256("f500.txt") / sha256("f599.txt") — the first
/// and last cut hashes.
const NS4_FIRST_CUT_HASH: &str =
    "45bf0e7e20890065aa925172e14ec9851d73eb86e8103a96bb109506d7ff20b4";
const NS4_LAST_CUT_HASH: &str =
    "3c44d5b872995e6db29e39f093f605f3325f07fe2c570fc17482a99badd18238";

/// Write `n` small files (`f000.txt` …) into `dir`'s
/// files root, fast: one small write per file, no
/// per-file sync.
fn write_numbered_files(dir: &Path, n: usize) {
    for i in 0..n {
        std::fs::write(
            dir.join("files").join(format!("f{i:03}.txt")),
            "hello ns-4",
        )
        .unwrap();
    }
}

/// N11 (NS-4, Q-NS-13 — the lock): one tick writes at
/// most 500 `file.changed` events; a 600-file change
/// writes exactly 500 path events + exactly 1
/// `file.changed_overflow` event (overflow_count 100,
/// no paths listed), the cursor still advances to the
/// current tree, and a no-change tick after it writes
/// nothing (no replay of the capped change set).
#[tokio::test]
async fn test_n11_tick_caps_at_500_with_overflow_event() {
    let dir = temp_dir("ns4-n11");
    std::fs::create_dir_all(dir.join("files")).unwrap();
    let state = build_sqlite_state(&dir);
    state.observe_files_root_once();
    assert_eq!(direct_files_root_cursor(&dir), EMPTY_TREE_CURSOR);
    write_numbered_files(&dir, 600);
    state.observe_files_root_once();
    // Exactly 500 path events: the first 500 sorted
    // paths, locked by the independently computed
    // boundary hashes.
    let events = direct_file_changed_events(&dir);
    assert_eq!(events.len(), 500, "cap: exactly 500 path events");
    let written: std::collections::HashSet<&str> = events
        .iter()
        .map(|e| e["path_hash"].as_str().unwrap())
        .collect();
    assert!(written.contains(NS4_FIRST_KEPT_HASH), "f000.txt kept");
    assert!(written.contains(NS4_LAST_KEPT_HASH), "f499.txt kept");
    assert!(!written.contains(NS4_FIRST_CUT_HASH), "f500.txt cut");
    assert!(!written.contains(NS4_LAST_CUT_HASH), "f599.txt cut");
    let kept: std::collections::HashSet<String> = (0..500)
        .map(|i| sqlite_store::sha256_hex(format!("f{i:03}.txt").as_bytes()))
        .collect();
    let written_owned: std::collections::HashSet<String> =
        written.into_iter().map(str::to_string).collect();
    assert_eq!(
        written_owned, kept,
        "the cap keeps exactly the first 500 sorted paths"
    );
    for e in &events {
        assert_eq!(e["old_cursor"], EMPTY_TREE_CURSOR);
    }
    // Exactly one overflow event: count 100, the same
    // cursor transition, and nothing else — no paths.
    let overflow = direct_overflow_events(&dir);
    assert_eq!(overflow.len(), 1, "exactly one overflow event");
    assert_eq!(overflow[0]["overflow_count"].as_i64(), Some(100));
    assert_eq!(overflow[0]["old_cursor"], EMPTY_TREE_CURSOR);
    let cursor1 = direct_files_root_cursor(&dir);
    assert_eq!(overflow[0]["new_cursor"], cursor1);
    assert_ne!(cursor1, EMPTY_TREE_CURSOR);
    let keys: std::collections::HashSet<&str> = overflow[0]
        .as_object()
        .unwrap()
        .keys()
        .map(String::as_str)
        .collect();
    assert_eq!(
        keys,
        std::collections::HashSet::from(["overflow_count", "old_cursor", "new_cursor"]),
        "overflow payload lists no path"
    );
    for e in &events {
        assert_eq!(e["new_cursor"], cursor1);
    }
    // The overflow event is the last one written, and
    // the files-watcher cursor advanced to it.
    let conn = open_conn(&dir);
    let all = sqlite_store::list_events(&conn).unwrap();
    let max_id = all.iter().map(|e| e.id).max().unwrap();
    let overflow_id = all
        .iter()
        .find(|e| e.event_type == "file.changed_overflow")
        .unwrap()
        .id;
    assert_eq!(overflow_id, max_id, "overflow is the last event written");
    assert_eq!(direct_watcher_cursor(&dir), max_id);
    assert!(
        sqlite_store::fold_matches_tables(&conn).unwrap(),
        "fold must hold after the capped tick"
    );
    // A no-change tick writes nothing: the cursor
    // already reached the current tree, so the capped
    // change set is not re-reported.
    state.observe_files_root_once();
    assert_eq!(
        direct_file_changed_events(&dir).len(),
        500,
        "no replay of the capped change set"
    );
    assert_eq!(
        direct_overflow_events(&dir).len(),
        1,
        "no second overflow event"
    );
    assert_eq!(direct_files_root_cursor(&dir), cursor1);
}

/// N12 (NS-4, §5.3 — the lock): a tick whose
/// `collect_tree` exceeds the time budget skips the
/// observation (no events, no cursor advance, no
/// baseline), and the next tick with a normal budget
/// recovers and records the change. The timeout is
/// forced deterministically with a 0 ms budget — any
/// collection trips it — via the same env-at-
/// construction pattern as the NS-3 switch.
#[tokio::test]
async fn test_n12_collect_timeout_skips_tick_then_recovers() {
    let dir = temp_dir("ns4-n12");
    std::fs::create_dir_all(dir.join("files")).unwrap();
    let state = build_state_with_timeout(&dir, "0");
    // Even the baseline tick is skipped: the seed
    // cursor stays empty.
    state.observe_files_root_once();
    assert_eq!(
        direct_files_root_cursor(&dir),
        "",
        "no baseline while timed out"
    );
    assert!(direct_file_changed_events(&dir).is_empty());
    std::fs::write(dir.join("files").join("probe.txt"), "hello ns-4").unwrap();
    state.observe_files_root_once();
    assert!(
        direct_file_changed_events(&dir).is_empty(),
        "timed-out tick writes nothing"
    );
    assert_eq!(
        direct_files_root_cursor(&dir),
        "",
        "cursor does not advance while timed out"
    );
    // Recovery: a state with the default budget on the
    // same dir observes normally — the skipped tick
    // lost nothing, because the baseline was untouched.
    drop(state);
    let state2 = build_sqlite_state(&dir);
    state2.observe_files_root_once();
    assert!(
        direct_file_changed_events(&dir).is_empty(),
        "recovery tick only rebuilds the baseline"
    );
    let cursor_after = direct_files_root_cursor(&dir);
    assert_ne!(cursor_after, "", "baseline rebuilt after recovery");
    std::fs::write(dir.join("files").join("probe2.txt"), "hello ns-4").unwrap();
    state2.observe_files_root_once();
    let events = direct_file_changed_events(&dir);
    assert_eq!(events.len(), 1, "the change is recorded after recovery");
    assert_eq!(events[0]["path_hash"], PROBE2_PATH_HASH);
    assert_eq!(events[0]["old_cursor"], cursor_after);
}

/// N13 (NS-4, Q-NS-13 boundary): exactly 500 changed
/// paths write 500 events and NO overflow event — the
/// cap is "over 500 overflows", not "at 500 it
/// overflows".
#[tokio::test]
async fn test_n13_exactly_500_changes_write_no_overflow() {
    let dir = temp_dir("ns4-n13");
    std::fs::create_dir_all(dir.join("files")).unwrap();
    let state = build_sqlite_state(&dir);
    state.observe_files_root_once();
    write_numbered_files(&dir, 500);
    state.observe_files_root_once();
    assert_eq!(
        direct_file_changed_events(&dir).len(),
        500,
        "exactly 500 changes, 500 events"
    );
    assert!(
        direct_overflow_events(&dir).is_empty(),
        "exactly 500 is not an overflow"
    );
    assert_ne!(direct_files_root_cursor(&dir), EMPTY_TREE_CURSOR);
}
