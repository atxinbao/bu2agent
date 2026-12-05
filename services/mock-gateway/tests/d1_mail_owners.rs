//! B2-1 tests (brief §3): owner-candidates list read
//! end to end — candidate ids, sorting, empty state,
//! red lines, and error mapping.
//!
//! HTTP routes only, plus `sqlite_store` reads (events
//! / schema version) where HTTP cannot reach the state.
//! The mail source is a test-only fake (no AppleScript,
//! no real Mail.app): it returns two addresses of one
//! multi-address account and can be switched into the
//! empty / not-running / denied / unavailable modes.
//! The production AppleScript source is never exercised
//! here (no Mail.app in the VM); the script form itself
//! is guarded by the `owner_candidates_script` unit
//! test in `mail_source.rs`, and window validation on a
//! real Mac is the proof of the real enumeration.

use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use mock_gateway::mail_source::{
    AttachmentData, MailError, MailSource, MailboxInfo, MessageView, OwnerCandidate, SentMessage,
    SetupInfo, ThreadView,
};
use mock_gateway::server::{app, AppState};
use mock_gateway::sqlite_store::{self, DB_SCHEMA_VERSION};
use serde_json::Value;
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

#[derive(Clone, Copy, PartialEq, Eq)]
enum FakeMode {
    Ok,
    Empty,
    NotRunning,
    Denied,
    Unavailable,
}

/// Test-only fake mail source: answers owner
/// candidates on demand. The two Ok-mode candidates
/// are the two addresses of ONE multi-address account
/// ("Multi") — deliberately returned in unsorted order
/// (zebra first) so OW1 proves the route sorts by
/// address. Every other method is a minimal stub.
struct FakeMailSource {
    mode: Mutex<FakeMode>,
}

impl FakeMailSource {
    fn new() -> Self {
        Self {
            mode: Mutex::new(FakeMode::Ok),
        }
    }

    fn set_mode(&self, mode: FakeMode) {
        *self.mode.lock().unwrap() = mode;
    }
}

impl MailSource for FakeMailSource {
    fn mailbox(&self) -> Result<MailboxInfo, MailError> {
        Ok(MailboxInfo {
            configured: true,
            address: Some("test@example.invalid".to_string()),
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

    fn send(&self, _to: &[String], _subject: &str, _body: &str) -> Result<SentMessage, MailError> {
        Err(MailError::Unavailable(
            "mail send unavailable in tests".to_string(),
        ))
    }

    fn owner_candidates(&self) -> Result<Vec<OwnerCandidate>, MailError> {
        match *self.mode.lock().unwrap() {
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
            FakeMode::Empty => Ok(vec![]),
            FakeMode::NotRunning => Err(MailError::NotRunning),
            FakeMode::Denied => Err(MailError::Denied),
            FakeMode::Unavailable => Err(MailError::Unavailable(
                "mail source unavailable in tests".to_string(),
            )),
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
        let dir = temp_dir("mail-owners");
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

    fn event_count(&self) -> usize {
        let conn = self.db();
        sqlite_store::list_events(&conn).expect("events").len()
    }

    async fn get_candidates(&self) -> (reqwest::StatusCode, String) {
        let resp = self
            .client
            .get(format!("{}/api/email/owner-candidates", self.url))
            .send()
            .await
            .expect("get owner-candidates");
        let status = resp.status();
        let body = resp.text().await.expect("body");
        (status, body)
    }
}

#[tokio::test]
async fn ow1_list_success_end_to_end() {
    // OW1: two candidates (two addresses of one
    // multi-address account) → 200; candidate ids match
    // the independently computed sha256(address) first
    // 12 hex (python hashlib, computed BEFORE writing
    // this test — never copied from code output);
    // addresses + names match; verified all false; list
    // sorted by address even though the fake returns
    // zebra first.
    let h = Harness::serve().await;
    let (status, body) = h.get_candidates().await;
    assert_eq!(status, reqwest::StatusCode::OK, "body: {body}");
    let value: Value = serde_json::from_str(&body).expect("json");
    let list = value.as_array().expect("array");
    assert_eq!(list.len(), 2, "body: {body}");
    assert_eq!(list[0]["address"], "apple@example.invalid");
    assert_eq!(list[0]["candidate_id"], "owner-75a6e12b16af");
    assert_eq!(list[0]["name"], "Multi");
    assert_eq!(list[0]["verified"], false);
    assert_eq!(list[1]["address"], "zebra@example.invalid");
    assert_eq!(list[1]["candidate_id"], "owner-ac827694ad50");
    assert_eq!(list[1]["name"], "Multi");
    assert_eq!(list[1]["verified"], false);
    // No account_id field: the probe proved it
    // unreadable, so the DTO must not carry it — not
    // even as null.
    assert!(
        list[0].get("account_id").is_none(),
        "account_id must be absent: {body}"
    );
    assert!(
        list[1].get("account_id").is_none(),
        "account_id must be absent: {body}"
    );
}

#[tokio::test]
async fn ow2_empty_state_is_empty_list() {
    // OW2: no configured account → 200 empty list (an
    // unconfigured state is normal, not a 404).
    let h = Harness::serve().await;
    h.mail.set_mode(FakeMode::Empty);
    let (status, body) = h.get_candidates().await;
    assert_eq!(status, reqwest::StatusCode::OK, "body: {body}");
    assert_eq!(body, "[]");
}

#[tokio::test]
async fn ow3_red_lines_no_events_no_secrets_no_bump() {
    // OW3: a read writes no events (the count before
    // and after the call is identical — the seed import
    // itself writes events, so the assertion is
    // "unchanged", not "zero"); the response carries no
    // secret-shaped strings; and the DB stays at v25
    // (B2-1 adds no table, no bump — the DB was v24
    // then; B2-3 is v25).
    let h = Harness::serve().await;
    let before = h.event_count();
    let (status, body) = h.get_candidates().await;
    assert_eq!(status, reqwest::StatusCode::OK, "body: {body}");
    for needle in ["secret", "password", "token", "code"] {
        assert!(
            !body.to_lowercase().contains(needle),
            "response must not contain {needle:?}: {body}"
        );
    }
    assert_eq!(
        h.event_count(),
        before,
        "a read must not write events"
    );
    assert_eq!(h.schema_version(), DB_SCHEMA_VERSION);
    assert_eq!(h.schema_version(), 25, "B2-3 bumps the schema to v25");
}

#[tokio::test]
async fn ow4_error_mapping() {
    // OW4: Mail not running → 502; automation denied →
    // 403; unavailable source (the non-macOS path) →
    // 501.
    let h = Harness::serve().await;
    h.mail.set_mode(FakeMode::NotRunning);
    let (status, body) = h.get_candidates().await;
    assert_eq!(status, reqwest::StatusCode::BAD_GATEWAY, "body: {body}");
    h.mail.set_mode(FakeMode::Denied);
    let (status, body) = h.get_candidates().await;
    assert_eq!(status, reqwest::StatusCode::FORBIDDEN, "body: {body}");
    h.mail.set_mode(FakeMode::Unavailable);
    let (status, body) = h.get_candidates().await;
    assert_eq!(
        status,
        reqwest::StatusCode::NOT_IMPLEMENTED,
        "body: {body}"
    );
}
