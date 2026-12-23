//! B2-3 tests (plan §5): mailbox create end to end —
//! digest-bound approval + write Execution +
//! single-tool Mandate + `mailboxes` fact row +
//! `mailbox.created` event + Effect, idempotency,
//! approval gates, redaction, and error mapping.
//!
//! HTTP routes only, plus `sqlite_store` reads
//! (mailbox rows / effects / events / inbox) where
//! HTTP cannot reach the state. The mail source is a
//! test-only fake (no AppleScript, no real Mail.app):
//! it resolves two candidates (zebra first, to prove
//! the route resolves by id, not by list order),
//! keeps an in-memory folder store per address, and
//! can be switched into the failure modes
//! independently for resolve / create / list — so the
//! create-timeout path (Effect unknown + Inbox row)
//! can be tested with resolution and the same-name
//! check succeeding. The verified-challenge setup
//! runs the real B2-2 flow (create + verify through
//! HTTP, code extracted from the fake's recorded send
//! body) — no fixture verification is ever asserted.

use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use mock_gateway::mail_owner::challenge_code_hash;
use mock_gateway::mail_source::{
    AttachmentData, MailError, MailSource, MailboxInfo, MessageView, OwnerCandidate, SentMessage,
    SetupInfo, ThreadView,
};
use mock_gateway::operation_binding::sha256_hex;
use mock_gateway::server::{app, AppState};
use mock_gateway::sqlite_store::{self, DB_SCHEMA_VERSION};
use serde_json::{json, Value};
use tokio::net::TcpListener;

static NEXT: AtomicUsize = AtomicUsize::new(1);

fn temp_dir(tag: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!(
        "bu2agent-d1-{tag}-{}-{}",
        std::process::id(),
        NEXT.fetch_add(1, Ordering::SeqCst)
    ));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    dir
}

fn now_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_millis() as i64
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum FakeMode {
    Ok,
    Timeout,
    Unavailable,
    Denied,
    NotRunning,
}

/// Test-only fake mail source: three mode fields so
/// each failure can be aimed at one call (resolve /
/// create / list) while the others succeed. The
/// folder store is (address, name, parent_name):
/// `create_mailbox` adds the folder unless it already
/// exists (the B2-0 probe: re-create adds no second
/// folder); `list_mailbox_names` returns the names for
/// one (address, parent) pair.
struct FakeMailSource {
    resolve_mode: Mutex<FakeMode>,
    create_mode: Mutex<FakeMode>,
    list_mode: Mutex<FakeMode>,
    create_count: AtomicUsize,
    folders: Mutex<Vec<(String, String, Option<String>)>>,
    send_count: AtomicUsize,
    sent: Mutex<Vec<(Vec<String>, String, String)>>,
}

impl FakeMailSource {
    fn new() -> Self {
        Self {
            resolve_mode: Mutex::new(FakeMode::Ok),
            create_mode: Mutex::new(FakeMode::Ok),
            list_mode: Mutex::new(FakeMode::Ok),
            create_count: AtomicUsize::new(0),
            folders: Mutex::new(Vec::new()),
            send_count: AtomicUsize::new(0),
            sent: Mutex::new(Vec::new()),
        }
    }

    fn set_resolve_mode(&self, mode: FakeMode) {
        *self.resolve_mode.lock().unwrap() = mode;
    }

    fn set_create_mode(&self, mode: FakeMode) {
        *self.create_mode.lock().unwrap() = mode;
    }

    fn set_list_mode(&self, mode: FakeMode) {
        *self.list_mode.lock().unwrap() = mode;
    }

    fn create_count(&self) -> usize {
        self.create_count.load(Ordering::SeqCst)
    }

    fn sent(&self) -> Vec<(Vec<String>, String, String)> {
        self.sent.lock().unwrap().clone()
    }

    fn mode_err(mode: FakeMode) -> MailError {
        match mode {
            FakeMode::Timeout => MailError::Timeout("mailbox"),
            FakeMode::Unavailable => MailError::Unavailable(
                "mail create unavailable in tests".to_string(),
            ),
            FakeMode::Denied => MailError::Denied,
            FakeMode::NotRunning => MailError::NotRunning,
            FakeMode::Ok => unreachable!("mode_err on Ok"),
        }
    }
}

impl MailSource for FakeMailSource {
    fn mailbox(&self) -> Result<MailboxInfo, MailError> {
        // First account is apple (the default candidate
        // is owner-75a6e12b16af); the candidates list
        // below is zebra-first on purpose.
        Ok(MailboxInfo {
            configured: true,
            address: Some("apple@example.invalid".to_string()),
            name: Some("Test".to_string()),
            source: "test-fake".to_string(),
        })
    }

    fn setup(&self) -> Result<SetupInfo, MailError> {
        Err(MailError::Unavailable(
            "mail unavailable in tests".to_string(),
        ))
    }

    fn threads(&self, _limit: usize, _offset: usize) -> Result<Vec<ThreadView>, MailError> {
        Ok(vec![])
    }

    fn thread(&self, _thread_id: &str) -> Result<ThreadView, MailError> {
        Err(MailError::NotFound("thread"))
    }

    fn message(&self, _message_id: &str) -> Result<MessageView, MailError> {
        Err(MailError::NotFound("message"))
    }

    fn attachment(&self, _message_id: &str, _index: usize) -> Result<AttachmentData, MailError> {
        Err(MailError::NotFound("attachment"))
    }

    fn send(&self, to: &[String], subject: &str, body: &str) -> Result<SentMessage, MailError> {
        self.send_count.fetch_add(1, Ordering::SeqCst);
        self.sent.lock().unwrap().push((
            to.to_vec(),
            subject.to_string(),
            body.to_string(),
        ));
        Ok(SentMessage {
            native_id: Some("4242".to_string()),
        })
    }

    fn owner_candidates(&self) -> Result<Vec<OwnerCandidate>, MailError> {
        match *self.resolve_mode.lock().unwrap() {
            FakeMode::Ok => Ok(vec![
                OwnerCandidate {
                    candidate_id: "owner-ac827694ad50".to_string(),
                    address: "zebra@example.invalid".to_string(),
                    name: Some("Multi".to_string()),
                    verified: false,
                },
                OwnerCandidate {
                    candidate_id: "owner-75a6e12b16af".to_string(),
                    address: "apple@example.invalid".to_string(),
                    name: Some("Multi".to_string()),
                    verified: false,
                },
            ]),
            mode => Err(Self::mode_err(mode)),
        }
    }

    fn create_mailbox(
        &self,
        address: &str,
        name: &str,
        parent_name: Option<&str>,
    ) -> Result<(), MailError> {
        match *self.create_mode.lock().unwrap() {
            FakeMode::Ok => {
                self.create_count.fetch_add(1, Ordering::SeqCst);
                let mut folders = self.folders.lock().unwrap();
                let key = (
                    address.to_string(),
                    name.to_string(),
                    parent_name.map(str::to_string),
                );
                if !folders.contains(&key) {
                    folders.push(key);
                }
                Ok(())
            }
            mode => Err(Self::mode_err(mode)),
        }
    }

    fn list_mailbox_names(
        &self,
        address: &str,
        parent_name: Option<&str>,
    ) -> Result<Vec<String>, MailError> {
        match *self.list_mode.lock().unwrap() {
            FakeMode::Ok => Ok(self
                .folders
                .lock()
                .unwrap()
                .iter()
                .filter(|(a, _, p)| {
                    a == address && p.as_deref() == parent_name
                })
                .map(|(_, n, _)| n.clone())
                .collect()),
            mode => Err(Self::mode_err(mode)),
        }
    }
}

fn build_state(dir: &Path, mail: Arc<dyn MailSource>) -> AppState {
    let state = AppState::with_files_root_and_approvals(
        dir.join("files"),
        Some(dir.join("approvals.jsonl")),
    )
    .with_tasks_path(dir.join("tasks.jsonl"))
    .with_task_drafts_dir(dir.join("drafts"))
    .with_deepseek(mock_gateway::deepseek::DeepSeekClient::new(
        mock_gateway::deepseek::DeepSeekConfig {
            base_url: "http://127.0.0.1:1".to_string(),
            model: "fixture".to_string(),
        },
        mock_gateway::deepseek::DeepSeekCredentialBroker::test_key("fake-d1-key"),
    ))
    .with_auto_drive(false)
    .with_executions_path(dir.join("executions.jsonl"))
    .with_effects_path(dir.join("effects.jsonl"))
    .with_evidence_path(dir.join("evidence.jsonl"))
    .with_binding_state_path(dir.join("bindings.jsonl"))
    .with_project_state_path(dir.join("projects.jsonl"))
    .with_location_state_path(dir.join("locations.jsonl"))
    .with_worktree_state_path(dir.join("worktrees.jsonl"))
    .with_mail_source(mail);
    let state = state.with_sqlite_path(dir.join("gateway.sqlite3"));
    state.sqlite_import_and_switch().expect("switch");
    state
}

#[derive(Debug, serde::Serialize)]
struct MailboxRow {
    mailbox_id: String,
    account_id: String,
    name: String,
    parent_mailbox_id: Option<String>,
    native_id: Option<String>,
    idempotency_key: String,
    effect_id: String,
}

struct Harness {
    dir: PathBuf,
    url: String,
    client: reqwest::Client,
    // Kept alive for the test's lifetime (dropping the
    // handle detaches the server task; the field exists
    // so the task is tracked, not read).
    #[allow(dead_code)]
    server: Option<tokio::task::JoinHandle<()>>,
    mail: Arc<FakeMailSource>,
}

impl Harness {
    async fn serve() -> Self {
        let dir = temp_dir("mailbox-create");
        std::fs::create_dir_all(dir.join("files")).unwrap();
        let mail = Arc::new(FakeMailSource::new());
        let state = build_state(&dir, mail.clone());
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        let server = tokio::spawn(async move { axum::serve(listener, app(state)).await.unwrap() });
        Self {
            dir,
            url,
            client: reqwest::Client::builder()
                .timeout(Duration::from_secs(60))
                .build()
                .unwrap(),
            server: Some(server),
            mail,
        }
    }

    fn db(&self) -> rusqlite::Connection {
        let conn = sqlite_store::open_db(&self.dir.join("gateway.sqlite3")).expect("open db");
        conn.busy_timeout(Duration::from_secs(5))
            .expect("busy timeout");
        conn
    }

    fn schema_version(&self) -> i64 {
        let conn = self.db();
        let raw: String = conn
            .query_row(
                "SELECT value FROM db_meta WHERE key = 'db_schema_version'",
                [],
                |row| row.get(0),
            )
            .unwrap();
        raw.parse().unwrap()
    }

    fn mailbox_rows(&self) -> Vec<MailboxRow> {
        let conn = self.db();
        let mut stmt = conn
            .prepare(
                "SELECT mailbox_id, account_id, name, parent_mailbox_id, native_id, \
                 idempotency_key, effect_id FROM mailboxes ORDER BY mailbox_id ASC",
            )
            .unwrap();
        stmt.query_map([], |row| {
            Ok(MailboxRow {
                mailbox_id: row.get(0)?,
                account_id: row.get(1)?,
                name: row.get(2)?,
                parent_mailbox_id: row.get(3)?,
                native_id: row.get(4)?,
                idempotency_key: row.get(5)?,
                effect_id: row.get(6)?,
            })
        })
        .unwrap()
        .collect::<Result<Vec<_>, _>>()
        .unwrap()
    }

    fn mailbox_effects(&self) -> Vec<mock_gateway::effect_store::EffectFileRecord> {
        let conn = self.db();
        sqlite_store::list_effects(&conn)
            .expect("effects")
            .into_iter()
            .filter(|e| e.capability == "mailbox")
            .collect()
    }

    fn mailbox_events(&self) -> Vec<sqlite_store::EventRow> {
        let conn = self.db();
        sqlite_store::list_events(&conn)
            .expect("events")
            .into_iter()
            .filter(|e| e.event_type == "mailbox.created")
            .collect()
    }

    fn all_events(&self) -> Vec<sqlite_store::EventRow> {
        let conn = self.db();
        sqlite_store::list_events(&conn).expect("events")
    }

    fn inbox_rows(&self) -> Vec<sqlite_store::InboxRow> {
        let conn = self.db();
        sqlite_store::list_inbox(&conn, None, false).expect("inbox")
    }

    async fn post(&self, path: &str, value: Value) -> (u16, Value) {
        let response = self
            .client
            .post(format!("{}{}", self.url, path))
            .json(&value)
            .send()
            .await
            .unwrap();
        let status = response.status().as_u16();
        let body: Value = response.json().await.unwrap_or(Value::Null);
        (status, body)
    }

    async fn get(&self, path: &str) -> (u16, Value) {
        let response = self
            .client
            .get(format!("{}{}", self.url, path))
            .send()
            .await
            .unwrap();
        let status = response.status().as_u16();
        let body: Value = response.json().await.unwrap_or(Value::Null);
        (status, body)
    }

    /// Request a digest-bound mailbox-create approval
    /// and decide it approved. Returns the tool_call_id.
    /// `candidate_id` / `parent_mailbox_id` are omitted
    /// from the request when None (the default / top-level
    /// cases — the server resolves them).
    async fn approved_mailbox_create(
        &self,
        candidate_id: Option<&str>,
        name: &str,
        parent_mailbox_id: Option<&str>,
        key: &str,
    ) -> String {
        let mut body = json!({
            "tool": "mailbox.create",
            "mailbox_name": name,
            "idempotency_key": key,
        });
        if let Some(id) = candidate_id {
            body["candidate_id"] = json!(id);
        }
        if let Some(parent) = parent_mailbox_id {
            body["parent_mailbox_id"] = json!(parent);
        }
        let (status, requested) = self.post("/approval/request", body).await;
        assert_eq!(status, 200, "approval request: {requested}");
        assert_eq!(requested["requires_approval"], true);
        let id = requested["tool_call_id"].as_str().unwrap().to_string();
        let (status, decided) = self
            .post(
                "/approval/decide",
                json!({"tool_call_id": id, "status": "approved"}),
            )
            .await;
        assert_eq!(status, 200, "approval decide: {decided}");
        id
    }

    /// Run the real B2-2 flow for one candidate: create
    /// a challenge (approved), extract the code from the
    /// fake's recorded send body, verify it (approved).
    /// Returns the challenge id.
    async fn verified_candidate(&self, candidate_id: &str) -> String {
        let key = format!("verify-{candidate_id}");
        let (status, requested) = self
            .post(
                "/approval/request",
                json!({"tool": "mail-owner.challenge-create", "candidate_id": candidate_id, "idempotency_key": key}),
            )
            .await;
        assert_eq!(status, 200, "challenge approval request: {requested}");
        let approval = requested["tool_call_id"].as_str().unwrap().to_string();
        let (status, decided) = self
            .post(
                "/approval/decide",
                json!({"tool_call_id": approval, "status": "approved"}),
            )
            .await;
        assert_eq!(status, 200, "challenge approval decide: {decided}");
        let (status, created) = self
            .post(
                "/api/email/owners/challenges",
                json!({"candidate_id": candidate_id, "idempotency_key": key, "tool_call_id": approval}),
            )
            .await;
        assert_eq!(status, 200, "challenge create: {created}");
        let challenge_id = created["challenge_id"].as_str().unwrap().to_string();
        let code = extract_code(&self.mail.sent().last().unwrap().2);
        let code_hash = challenge_code_hash(&code);
        let (status, requested) = self
            .post(
                "/approval/request",
                json!({"tool": "mail-owner.challenge-verify", "challenge_id": challenge_id, "code_hash": code_hash}),
            )
            .await;
        assert_eq!(status, 200, "verify approval request: {requested}");
        let verify_approval = requested["tool_call_id"].as_str().unwrap().to_string();
        let (status, decided) = self
            .post(
                "/approval/decide",
                json!({"tool_call_id": verify_approval, "status": "approved"}),
            )
            .await;
        assert_eq!(status, 200, "verify approval decide: {decided}");
        let (status, verified) = self
            .post(
                &format!("/api/email/owners/challenges/{challenge_id}/verify"),
                json!({"code": code, "tool_call_id": verify_approval}),
            )
            .await;
        assert_eq!(status, 200, "challenge verify: {verified}");
        assert_eq!(verified["status"], "verified");
        challenge_id
    }

    async fn create(&self, value: Value) -> (u16, Value) {
        self.post("/api/email/mailbox", value).await
    }

    fn create_body(
        candidate_id: Option<&str>,
        name: &str,
        parent_mailbox_id: Option<&str>,
        key: Option<&str>,
        tool_call_id: Option<&str>,
    ) -> Value {
        let mut value = json!({ "name": name });
        if let Some(id) = candidate_id {
            value["candidate_id"] = json!(id);
        }
        if let Some(parent) = parent_mailbox_id {
            value["parent_mailbox_id"] = json!(parent);
        }
        if let Some(key) = key {
            value["idempotency_key"] = json!(key);
        }
        if let Some(id) = tool_call_id {
            value["tool_call_id"] = json!(id);
        }
        value
    }
}

const APPLE_CANDIDATE: &str = "owner-75a6e12b16af";
const APPLE_ADDRESS: &str = "apple@example.invalid";
const ZEBRA_CANDIDATE: &str = "owner-ac827694ad50";

/// Extract the 6-digit code from a delivered challenge
/// body ("...验证码是 123456，10 分钟内有效...") — the
/// delivery channel, like a real user reading their
/// inbox. No fixture code is ever asserted.
fn extract_code(body: &str) -> String {
    let after = body.split("是 ").nth(1).expect("code marker in body");
    let code: String = after.chars().take(6).collect();
    assert_eq!(code.len(), 6, "code is 6 chars: {body}");
    assert!(
        code.chars().all(|c| c.is_ascii_digit()),
        "code is digits: {body}"
    );
    code
}

fn payload_keys(event: &sqlite_store::EventRow) -> Vec<String> {
    let payload: Value = serde_json::from_str(&event.payload_json).unwrap();
    let mut keys: Vec<String> = payload
        .as_object()
        .unwrap()
        .keys()
        .map(|k| k.to_string())
        .collect();
    keys.sort();
    keys
}

/// MB1: create success end to end — fake source +
/// decided approval + verified challenge → 200,
/// `mbox-1` row, `mailbox.created` event, Effect
/// succeeded; readback name present; readers list /
/// detail can read the row. The create response
/// echoes the presented name (B2-3-J1 fix) but no
/// address.
#[tokio::test]
async fn mb1_create_end_to_end() {
    let h = Harness::serve().await;
    assert_eq!(h.schema_version(), DB_SCHEMA_VERSION);
    // B2-3 bumps the schema to v25 (new `mailboxes`
    // table).
    assert_eq!(DB_SCHEMA_VERSION, 28);
    h.verified_candidate(APPLE_CANDIDATE).await;
    let approval = h
        .approved_mailbox_create(Some(APPLE_CANDIDATE), "TestFolder", None, "mb-1")
        .await;
    let (status, body) = h
        .create(Harness::create_body(
            Some(APPLE_CANDIDATE),
            "TestFolder",
            None,
            Some("mb-1"),
            Some(&approval),
        ))
        .await;
    assert_eq!(status, 200, "create: {body}");
    assert_eq!(body["mailbox_id"], "mbox-1");
    assert_eq!(body["candidate_id"], APPLE_CANDIDATE);
    assert_eq!(body["name"], "TestFolder", "create response echoes the presented name");
    assert!(body["parent_mailbox_id"].is_null());
    assert_eq!(body["replayed"], false);
    assert!(
        body.get("address").is_none(),
        "create response must not carry the address: {body}"
    );
    assert!(body["created_ms"].as_i64().unwrap() > 0);
    assert_eq!(h.mail.create_count(), 1, "exactly one source create");
    let rows = h.mailbox_rows();
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].mailbox_id, "mbox-1");
    assert_eq!(rows[0].account_id, APPLE_CANDIDATE);
    assert_eq!(rows[0].name, "TestFolder");
    assert_eq!(rows[0].parent_mailbox_id, None);
    assert_eq!(rows[0].native_id, None, "native id is always NULL in B2-3");
    assert_eq!(rows[0].idempotency_key, "mb-1");
    assert!(!rows[0].effect_id.is_empty());
    let events = h.mailbox_events();
    assert_eq!(events.len(), 1);
    assert_eq!(
        payload_keys(&events[0]),
        vec![
            "candidate_id".to_string(),
            "mailbox_id".to_string(),
            "name_hash".to_string(),
            "name_len".to_string(),
        ],
        "mailbox.created payload must be exactly the whitelist: {}",
        events[0].payload_json
    );
    let payload: Value = serde_json::from_str(&events[0].payload_json).unwrap();
    assert_eq!(payload["mailbox_id"], "mbox-1");
    assert_eq!(payload["candidate_id"], APPLE_CANDIDATE);
    assert_eq!(payload["name_hash"], sha256_hex(b"TestFolder"));
    assert_eq!(payload["name_len"], 10);
    let effects = h.mailbox_effects();
    assert_eq!(effects.len(), 1);
    assert_eq!(effects[0].effect_id, rows[0].effect_id);
    assert_eq!(effects[0].operation, "create");
    assert_eq!(effects[0].scope, "mb-1");
    assert_eq!(effects[0].status, "succeeded");
    // Readers: list + detail read the row (the name
    // is readable here — the fact-table surface).
    let (status, listed) = h.get("/api/email/mailboxes").await;
    assert_eq!(status, 200, "list: {listed}");
    assert_eq!(listed.as_array().unwrap().len(), 1);
    assert_eq!(listed[0]["mailbox_id"], "mbox-1");
    assert_eq!(listed[0]["name"], "TestFolder");
    let (status, detail) = h.get("/api/email/mailboxes/mbox-1").await;
    assert_eq!(status, 200, "detail: {detail}");
    assert_eq!(detail["mailbox_id"], "mbox-1");
    assert_eq!(detail["name"], "TestFolder");
    let (status, body) = h.get("/api/email/mailboxes/mbox-999").await;
    assert_eq!(status, 404, "unknown detail: {body}");
    assert_eq!(body["error"], "unknown mailbox");
}

/// MB2: idempotency — same key replays the original
/// row (before any approval peek, the send
/// precedent), fake create still 1, no second Effect;
/// same key different content 409; no key 400;
/// same-account same-name 409 `mailbox_exists`
/// (different key also blocked); same name under a
/// different account succeeds (the namespace is
/// per-account).
#[tokio::test]
async fn mb2_idempotency_and_same_name() {
    let h = Harness::serve().await;
    h.verified_candidate(APPLE_CANDIDATE).await;
    let approval = h
        .approved_mailbox_create(Some(APPLE_CANDIDATE), "FolderA", None, "mb-2")
        .await;
    let (status, body) = h
        .create(Harness::create_body(
            Some(APPLE_CANDIDATE),
            "FolderA",
            None,
            Some("mb-2"),
            Some(&approval),
        ))
        .await;
    assert_eq!(status, 200, "first create: {body}");
    assert_eq!(body["mailbox_id"], "mbox-1");
    // Replay: same key + same content, WITHOUT any
    // approval id — the fact-row replay runs before
    // the approval peek.
    let (status, body) = h
        .create(Harness::create_body(
            Some(APPLE_CANDIDATE),
            "FolderA",
            None,
            Some("mb-2"),
            None,
        ))
        .await;
    assert_eq!(status, 200, "replay: {body}");
    assert_eq!(body["mailbox_id"], "mbox-1");
    assert_eq!(body["replayed"], true);
    assert_eq!(h.mail.create_count(), 1, "replay must not create again");
    assert_eq!(h.mailbox_effects().len(), 1, "replay must not plan a second Effect");
    assert_eq!(h.mailbox_rows().len(), 1);
    // Same key, different content -> 409.
    let (status, body) = h
        .create(Harness::create_body(
            Some(APPLE_CANDIDATE),
            "FolderB",
            None,
            Some("mb-2"),
            None,
        ))
        .await;
    assert_eq!(status, 409, "key conflict: {body}");
    assert_eq!(body["error"], "idempotency_key_conflict");
    // No key -> 400.
    let (status, body) = h
        .create(Harness::create_body(
            Some(APPLE_CANDIDATE),
            "FolderC",
            None,
            None,
            None,
        ))
        .await;
    assert_eq!(status, 400, "no key: {body}");
    assert_eq!(body["error"], "idempotency_key is required");
    // Same-account same-name, different key -> 409
    // `mailbox_exists` (needs a fresh approved
    // approval: the same-name check runs after peek).
    let approval = h
        .approved_mailbox_create(Some(APPLE_CANDIDATE), "FolderA", None, "mb-3")
        .await;
    let (status, body) = h
        .create(Harness::create_body(
            Some(APPLE_CANDIDATE),
            "FolderA",
            None,
            Some("mb-3"),
            Some(&approval),
        ))
        .await;
    assert_eq!(status, 409, "same name: {body}");
    assert_eq!(body["error"], "mailbox_exists");
    assert_eq!(h.mail.create_count(), 1, "same-name must not reach the source");
    assert_eq!(h.mailbox_rows().len(), 1);
    // Same name under a different account succeeds.
    h.verified_candidate(ZEBRA_CANDIDATE).await;
    let approval = h
        .approved_mailbox_create(Some(ZEBRA_CANDIDATE), "FolderA", None, "mb-4")
        .await;
    let (status, body) = h
        .create(Harness::create_body(
            Some(ZEBRA_CANDIDATE),
            "FolderA",
            None,
            Some("mb-4"),
            Some(&approval),
        ))
        .await;
    assert_eq!(status, 200, "cross-account same name: {body}");
    assert_eq!(body["mailbox_id"], "mbox-2");
}

/// MB3: approval / digest gates — no approval 403;
/// digest mismatch 409; consumed approval replay
/// 409; no verified challenge 409
/// `owner_not_verified` (expired challenge same).
/// The default-candidate create (no candidate id in
/// either the approval or the create) also resolves
/// through `mailbox()` first address.
#[tokio::test]
async fn mb3_approval_and_digest_gates() {
    let h = Harness::serve().await;
    h.verified_candidate(APPLE_CANDIDATE).await;
    // No approval at all -> 403.
    let (status, body) = h
        .create(Harness::create_body(
            Some(APPLE_CANDIDATE),
            "NoApproval",
            None,
            Some("mb-3a"),
            None,
        ))
        .await;
    assert_eq!(status, 403, "no approval: {body}");
    assert_eq!(body["error"], "approval_required");
    // Digest mismatch: approval binds FolderX, the
    // create asks for FolderY -> 409.
    let approval = h
        .approved_mailbox_create(Some(APPLE_CANDIDATE), "FolderX", None, "mb-3b")
        .await;
    let (status, body) = h
        .create(Harness::create_body(
            Some(APPLE_CANDIDATE),
            "FolderY",
            None,
            Some("mb-3b"),
            Some(&approval),
        ))
        .await;
    assert_eq!(status, 409, "digest mismatch: {body}");
    assert_eq!(body["error"], "approval_digest_mismatch");
    // Consumed approval replay: the first create
    // succeeds, the same tool_call_id reused with a
    // different key -> 409 (the peek checks consumed
    // before the digest).
    let approval = h
        .approved_mailbox_create(Some(APPLE_CANDIDATE), "FolderA", None, "mb-3c")
        .await;
    let (status, body) = h
        .create(Harness::create_body(
            Some(APPLE_CANDIDATE),
            "FolderA",
            None,
            Some("mb-3c"),
            Some(&approval),
        ))
        .await;
    assert_eq!(status, 200, "first create: {body}");
    let (status, body) = h
        .create(Harness::create_body(
            Some(APPLE_CANDIDATE),
            "FolderB",
            None,
            Some("mb-3d"),
            Some(&approval),
        ))
        .await;
    assert_eq!(status, 409, "consumed approval: {body}");
    assert_eq!(body["error"], "approval_already_consumed");
    // No verified challenge (zebra never verified) ->
    // 409 `owner_not_verified`.
    let approval = h
        .approved_mailbox_create(Some(ZEBRA_CANDIDATE), "NoVerify", None, "mb-3e")
        .await;
    let (status, body) = h
        .create(Harness::create_body(
            Some(ZEBRA_CANDIDATE),
            "NoVerify",
            None,
            Some("mb-3e"),
            Some(&approval),
        ))
        .await;
    assert_eq!(status, 409, "unverified: {body}");
    assert_eq!(body["error"], "owner_not_verified");
    // Expired challenge: a verified row whose
    // `verified_ms` is 11 minutes old (past the
    // 10-minute window) authorizes nothing. The row
    // is inserted directly — waiting 10 minutes is
    // not a test.
    {
        let conn = h.db();
        conn.execute(
            "INSERT INTO owner_challenges (challenge_id, candidate_id, address_hash, code_hash, status, attempts, max_attempts, expires_ms, verified_ms, effect_id, policy_version, created_ms, origin_device_id)
             VALUES (?1, ?2, ?3, ?4, 'verified', 0, 3, ?5, ?6, 'effect-expired', 'policy-test', ?7, 'test')",
            rusqlite::params![
                "challenge-expired",
                ZEBRA_CANDIDATE,
                sha256_hex(b"zebra@example.invalid"),
                sha256_hex(b"000000"),
                now_ms() + 600_000,
                now_ms() - 11 * 60 * 1000,
                now_ms(),
            ],
        )
        .unwrap();
    }
    let approval = h
        .approved_mailbox_create(Some(ZEBRA_CANDIDATE), "Expired", None, "mb-3f")
        .await;
    let (status, body) = h
        .create(Harness::create_body(
            Some(ZEBRA_CANDIDATE),
            "Expired",
            None,
            Some("mb-3f"),
            Some(&approval),
        ))
        .await;
    assert_eq!(status, 409, "expired: {body}");
    assert_eq!(body["error"], "owner_not_verified");
    // Default candidate: neither the approval nor the
    // create names a candidate — both resolve through
    // `mailbox()` first address (apple).
    let approval = h
        .approved_mailbox_create(None, "DefaultFolder", None, "mb-3g")
        .await;
    let (status, body) = h
        .create(Harness::create_body(
            None,
            "DefaultFolder",
            None,
            Some("mb-3g"),
            Some(&approval),
        ))
        .await;
    assert_eq!(status, 200, "default candidate: {body}");
    assert_eq!(body["candidate_id"], APPLE_CANDIDATE);
    assert_eq!(body["mailbox_id"], "mbox-2");
}

/// MB4: red lines — the `mailbox.created` payload is
/// exactly the whitelist (no folder-name plaintext, no
/// address plaintext); the name appears in no event
/// payload at all; the fold holds (a successful create
/// opens no Inbox rows); the name plaintext lives only
/// in the fact table.
#[tokio::test]
async fn mb4_red_lines() {
    let h = Harness::serve().await;
    h.verified_candidate(APPLE_CANDIDATE).await;
    let approval = h
        .approved_mailbox_create(Some(APPLE_CANDIDATE), "SecretFolder", None, "mb-4")
        .await;
    let (status, body) = h
        .create(Harness::create_body(
            Some(APPLE_CANDIDATE),
            "SecretFolder",
            None,
            Some("mb-4"),
            Some(&approval),
        ))
        .await;
    assert_eq!(status, 200, "create: {body}");
    for event in h.mailbox_events() {
        assert_eq!(
            payload_keys(&event),
            vec![
                "candidate_id".to_string(),
                "mailbox_id".to_string(),
                "name_hash".to_string(),
                "name_len".to_string(),
            ],
            "mailbox.created payload must be exactly the whitelist: {}",
            event.payload_json
        );
        assert_eq!(
            serde_json::from_str::<Value>(&event.payload_json).unwrap()["name_hash"],
            sha256_hex(b"SecretFolder"),
        );
        assert_eq!(
            serde_json::from_str::<Value>(&event.payload_json).unwrap()["name_len"],
            12,
        );
    }
    for event in h.all_events() {
        assert!(
            !event.payload_json.contains("SecretFolder"),
            "event {} leaks the folder name: {}",
            event.event_type,
            event.payload_json
        );
        assert!(
            !event.payload_json.contains(APPLE_ADDRESS),
            "event {} leaks the address: {}",
            event.event_type,
            event.payload_json
        );
    }
    // The fold ignores the new event kind: no Inbox
    // rows from a successful create.
    assert_eq!(h.inbox_rows().len(), 0, "mailbox events must not open Inbox rows");
    // The name plaintext lives only in the fact table.
    let rows = h.mailbox_rows();
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].name, "SecretFolder");
    // A nested create adds `parent_mailbox_id` to the
    // payload — and nothing else.
    let approval = h
        .approved_mailbox_create(
            Some(APPLE_CANDIDATE),
            "ChildFolder",
            Some("mbox-1"),
            "mb-4b",
        )
        .await;
    let (status, body) = h
        .create(Harness::create_body(
            Some(APPLE_CANDIDATE),
            "ChildFolder",
            Some("mbox-1"),
            Some("mb-4b"),
            Some(&approval),
        ))
        .await;
    assert_eq!(status, 200, "nested create: {body}");
    assert_eq!(body["mailbox_id"], "mbox-2");
    assert_eq!(body["parent_mailbox_id"], "mbox-1");
    let events = h.mailbox_events();
    assert_eq!(events.len(), 2);
    assert_eq!(
        payload_keys(&events[1]),
        vec![
            "candidate_id".to_string(),
            "mailbox_id".to_string(),
            "name_hash".to_string(),
            "name_len".to_string(),
            "parent_mailbox_id".to_string(),
        ],
        "nested payload must add only parent_mailbox_id: {}",
        events[1].payload_json
    );
}

/// MB5: error mapping — empty name 400; unknown
/// candidate 404; unknown parent 404; cross-account
/// parent 400; Mail not running 502; Automation
/// denied 403; script timeout 502 + Effect unknown +
/// Inbox row; non-macOS (Unavailable) 501 + Effect
/// failed.
#[tokio::test]
async fn mb5_error_mapping() {
    let h = Harness::serve().await;
    // Empty name -> 400 (validation runs before any
    // approval peek — no approval needed).
    let (status, body) = h
        .create(Harness::create_body(
            Some(APPLE_CANDIDATE),
            "",
            None,
            Some("mb-5a"),
            None,
        ))
        .await;
    assert_eq!(status, 400, "empty name: {body}");
    assert_eq!(body["error"], "name is required");
    let (status, body) = h
        .create(Harness::create_body(
            Some(APPLE_CANDIDATE),
            "   ",
            None,
            Some("mb-5a"),
            None,
        ))
        .await;
    assert_eq!(status, 400, "blank name: {body}");
    // Unknown candidate -> 404.
    let (status, body) = h
        .create(Harness::create_body(
            Some("owner-000000000000"),
            "NoCandidate",
            None,
            Some("mb-5b"),
            None,
        ))
        .await;
    assert_eq!(status, 404, "unknown candidate: {body}");
    assert_eq!(body["error"], "unknown candidate");
    // Unknown parent -> 404.
    let (status, body) = h
        .create(Harness::create_body(
            Some(APPLE_CANDIDATE),
            "Kid",
            Some("mbox-999"),
            Some("mb-5c"),
            None,
        ))
        .await;
    assert_eq!(status, 404, "unknown parent: {body}");
    assert_eq!(body["error"], "unknown parent mailbox");
    // Cross-account parent -> 400. First a folder
    // under apple, then a zebra create under it.
    h.verified_candidate(APPLE_CANDIDATE).await;
    let approval = h
        .approved_mailbox_create(Some(APPLE_CANDIDATE), "AppleFolder", None, "mb-5d")
        .await;
    let (status, body) = h
        .create(Harness::create_body(
            Some(APPLE_CANDIDATE),
            "AppleFolder",
            None,
            Some("mb-5d"),
            Some(&approval),
        ))
        .await;
    assert_eq!(status, 200, "apple folder: {body}");
    h.verified_candidate(ZEBRA_CANDIDATE).await;
    let (status, body) = h
        .create(Harness::create_body(
            Some(ZEBRA_CANDIDATE),
            "Kid",
            Some("mbox-1"),
            Some("mb-5e"),
            None,
        ))
        .await;
    assert_eq!(status, 400, "cross-account parent: {body}");
    assert_eq!(body["error"], "parent_mailbox_mismatch");
    // Mail not running -> 502 (the enumeration fails
    // before any approval peek).
    h.mail.set_resolve_mode(FakeMode::NotRunning);
    let (status, body) = h
        .create(Harness::create_body(
            Some(APPLE_CANDIDATE),
            "NoMail",
            None,
            Some("mb-5f"),
            None,
        ))
        .await;
    assert_eq!(status, 502, "not running: {body}");
    assert_eq!(body["error"], "mail source error");
    // Automation denied -> 403.
    h.mail.set_resolve_mode(FakeMode::Denied);
    let (status, body) = h
        .create(Harness::create_body(
            Some(APPLE_CANDIDATE),
            "Denied",
            None,
            Some("mb-5g"),
            None,
        ))
        .await;
    assert_eq!(status, 403, "denied: {body}");
    assert_eq!(body["error"], "mail automation denied");
    h.mail.set_resolve_mode(FakeMode::Ok);
    // Same-name check list failing -> 502, nothing
    // planned (the check runs before any Effect, and
    // the approval stays unconsumed).
    h.mail.set_list_mode(FakeMode::Timeout);
    let approval = h
        .approved_mailbox_create(Some(APPLE_CANDIDATE), "ListFail", None, "mb-5h0")
        .await;
    let (status, body) = h
        .create(Harness::create_body(
            Some(APPLE_CANDIDATE),
            "ListFail",
            None,
            Some("mb-5h0"),
            Some(&approval),
        ))
        .await;
    assert_eq!(status, 502, "list timeout: {body}");
    assert_eq!(body["error"], "mail source error");
    assert_eq!(h.mailbox_effects().len(), 1, "no Effect planned before the list");
    assert_eq!(h.mailbox_rows().len(), 1, "no row recorded");
    h.mail.set_list_mode(FakeMode::Ok);
    // Script timeout on the create itself -> 502 +
    // Effect unknown + one Inbox row (the send
    // precedent). Resolution and the same-name check
    // still succeed, so the create is reached.
    h.mail.set_create_mode(FakeMode::Timeout);
    let approval = h
        .approved_mailbox_create(Some(APPLE_CANDIDATE), "TimeoutFolder", None, "mb-5h")
        .await;
    let (status, body) = h
        .create(Harness::create_body(
            Some(APPLE_CANDIDATE),
            "TimeoutFolder",
            None,
            Some("mb-5h"),
            Some(&approval),
        ))
        .await;
    assert_eq!(status, 502, "timeout: {body}");
    assert_eq!(body["error"], "mail source error");
    let effect_id = body["effect_id"].as_str().unwrap().to_string();
    assert!(effect_id.starts_with("effect-"));
    let effects = h.mailbox_effects();
    assert_eq!(effects.len(), 2, "the timeout Effect joins the succeeded one");
    let unknown = effects
        .iter()
        .find(|e| e.effect_id == effect_id)
        .expect("timeout effect");
    assert_eq!(unknown.status, "unknown");
    assert_eq!(unknown.scope, "mb-5h");
    let inbox = h.inbox_rows();
    assert_eq!(inbox.len(), 1, "one unknown Inbox row");
    assert_eq!(inbox[0].kind, "unknown_requires_reconciliation");
    assert_eq!(inbox[0].effect_id.as_deref(), Some(effect_id.as_str()));
    assert_eq!(h.mailbox_rows().len(), 1, "a timed-out create records no row");
    assert_eq!(h.mailbox_events().len(), 1, "a timed-out create emits no event");
    h.mail.set_create_mode(FakeMode::Ok);
    // Non-macOS (source Unavailable) -> 501 + Effect
    // failed.
    h.mail.set_create_mode(FakeMode::Unavailable);
    let approval = h
        .approved_mailbox_create(Some(APPLE_CANDIDATE), "NoMacFolder", None, "mb-5i")
        .await;
    let (status, body) = h
        .create(Harness::create_body(
            Some(APPLE_CANDIDATE),
            "NoMacFolder",
            None,
            Some("mb-5i"),
            Some(&approval),
        ))
        .await;
    assert_eq!(status, 501, "unavailable: {body}");
    assert_eq!(body["error"], "mail create unavailable in tests");
    let effect_id = body["effect_id"].as_str().unwrap().to_string();
    let effects = h.mailbox_effects();
    let failed = effects
        .iter()
        .find(|e| e.effect_id == effect_id)
        .expect("unavailable effect");
    assert_eq!(failed.status, "failed");
    h.mail.set_create_mode(FakeMode::Ok);
}
