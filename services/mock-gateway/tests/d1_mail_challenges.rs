//! B2-2 tests (plan §3): owner challenges end to end —
//! digest-bound approval + write Execution +
//! single-tool Mandate + `owner_challenges` fact row +
//! `owner_challenge.*` events + Effect, idempotency,
//! approval gates, redaction, and error mapping.
//!
//! HTTP routes only, plus `sqlite_store` reads
//! (challenge rows / effects / mandates / events /
//! inbox) where HTTP cannot reach the state. The mail
//! source is a test-only fake (no AppleScript, no real
//! Mail.app): it resolves two candidates (zebra first,
//! to prove the route resolves by id, not by list
//! order) and records sends, and can be switched into
//! the failure modes independently for resolve and
//! send — so the send-timeout path (Effect unknown +
//! Inbox row) can be tested with resolution
//! succeeding. The code is never asserted from a
//! fixture: CH1 extracts it from the fake's recorded
//! send body (the delivery channel, like a real user
//! reading their inbox) and hashes it at runtime.
//! "Sent" means Mail.app accepted the message, never
//! that it was delivered (Q-D1-6b-06) — no test here
//! asserts delivery.

use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use mock_gateway::mail_owner::{
    challenge_address_hash, challenge_body, challenge_code_hash, challenge_subject,
    CHALLENGE_MAX_ATTEMPTS, CHALLENGE_TTL_MS,
};
use mock_gateway::mail_source::{
    AttachmentData, MailError, MailSource, MailboxInfo, MessageView, OwnerCandidate, SentMessage,
    SetupInfo, ThreadView,
};
use mock_gateway::operation_binding::{
    owner_challenge_create_digest, owner_challenge_verify_digest, sha256_hex,
};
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
}

/// Test-only fake mail source: two mode fields so the
/// send-timeout path can be tested with resolution
/// succeeding (B2-2-J: the CH5 timeout test sets
/// `send_mode` to Timeout while `resolve_mode` stays
/// Ok). Candidates are zebra-first (the owners fake's
/// order) to prove the create route resolves by
/// candidate id, not by list order.
struct FakeMailSource {
    resolve_mode: Mutex<FakeMode>,
    send_mode: Mutex<FakeMode>,
    send_count: AtomicUsize,
    sent: Mutex<Vec<(Vec<String>, String, String)>>,
}

impl FakeMailSource {
    fn new() -> Self {
        Self {
            resolve_mode: Mutex::new(FakeMode::Ok),
            send_mode: Mutex::new(FakeMode::Ok),
            send_count: AtomicUsize::new(0),
            sent: Mutex::new(Vec::new()),
        }
    }

    fn set_resolve_mode(&self, mode: FakeMode) {
        *self.resolve_mode.lock().unwrap() = mode;
    }

    fn set_send_mode(&self, mode: FakeMode) {
        *self.send_mode.lock().unwrap() = mode;
    }

    fn send_count(&self) -> usize {
        self.send_count.load(Ordering::SeqCst)
    }

    fn sent(&self) -> Vec<(Vec<String>, String, String)> {
        self.sent.lock().unwrap().clone()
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

    fn send(&self, to: &[String], subject: &str, body: &str) -> Result<SentMessage, MailError> {
        match *self.send_mode.lock().unwrap() {
            FakeMode::Ok => {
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
            FakeMode::Timeout => Err(MailError::Timeout("send")),
            FakeMode::Unavailable => Err(MailError::Unavailable(
                "mail source unavailable in tests".to_string(),
            )),
        }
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
            FakeMode::Timeout => Err(MailError::Timeout("mailbox")),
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

#[derive(Debug, serde::Serialize)]
struct ChallengeRow {
    challenge_id: String,
    candidate_id: String,
    address_hash: String,
    code_hash: String,
    status: String,
    attempts: i64,
    max_attempts: i64,
    expires_ms: i64,
    verified_ms: Option<i64>,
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
        let dir = temp_dir("mail-challenges");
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

    fn challenge_rows(&self) -> Vec<ChallengeRow> {
        let conn = self.db();
        let mut stmt = conn
            .prepare(
                "SELECT challenge_id, candidate_id, address_hash, code_hash, status, attempts, \
                 max_attempts, expires_ms, verified_ms, effect_id \
                 FROM owner_challenges ORDER BY challenge_id ASC",
            )
            .unwrap();
        stmt.query_map([], |row| {
            Ok(ChallengeRow {
                challenge_id: row.get(0)?,
                candidate_id: row.get(1)?,
                address_hash: row.get(2)?,
                code_hash: row.get(3)?,
                status: row.get(4)?,
                attempts: row.get(5)?,
                max_attempts: row.get(6)?,
                expires_ms: row.get(7)?,
                verified_ms: row.get(8)?,
                effect_id: row.get(9)?,
            })
        })
        .unwrap()
        .collect::<Result<Vec<_>, _>>()
        .unwrap()
    }

    fn challenge_effects(&self) -> Vec<mock_gateway::effect_store::EffectFileRecord> {
        let conn = self.db();
        sqlite_store::list_effects(&conn)
            .expect("effects")
            .into_iter()
            .filter(|e| e.capability == "mail-owner")
            .collect()
    }

    fn challenge_events(&self) -> Vec<sqlite_store::EventRow> {
        let conn = self.db();
        sqlite_store::list_events(&conn)
            .expect("events")
            .into_iter()
            .filter(|e| e.event_type.starts_with("owner_challenge."))
            .collect()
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

    /// Request a digest-bound challenge-create approval
    /// and decide it approved. Returns the tool_call_id.
    async fn approved_challenge_create(&self, candidate_id: &str, key: &str) -> String {
        let (status, requested) = self
            .post(
                "/approval/request",
                json!({"tool": "mail-owner.challenge-create", "candidate_id": candidate_id, "idempotency_key": key}),
            )
            .await;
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

    /// Request a digest-bound challenge-verify approval
    /// and decide it approved. The digest binds the
    /// sha256 of the typed code (computed here, the
    /// same way the view computes it); the code itself
    /// never enters the approval request.
    async fn approved_challenge_verify(&self, challenge_id: &str, code: &str) -> String {
        let code_hash = challenge_code_hash(code);
        let (status, requested) = self
            .post(
                "/approval/request",
                json!({"tool": "mail-owner.challenge-verify", "challenge_id": challenge_id, "code_hash": code_hash}),
            )
            .await;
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

    async fn create(&self, value: Value) -> (u16, Value) {
        self.post("/api/email/owners/challenges", value).await
    }

    async fn verify(&self, challenge_id: &str, value: Value) -> (u16, Value) {
        self.post(
            &format!("/api/email/owners/challenges/{challenge_id}/verify"),
            value,
        )
        .await
    }

    fn create_body(candidate_id: &str, key: &str, tool_call_id: Option<&str>) -> Value {
        let mut value = json!({
            "candidate_id": candidate_id,
            "idempotency_key": key,
        });
        if let Some(id) = tool_call_id {
            value["tool_call_id"] = json!(id);
        }
        value
    }

    fn verify_body(code: &str, tool_call_id: Option<&str>) -> Value {
        let mut value = json!({ "code": code });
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

/// CH1: create end to end — fake send + decided
/// digest-bound approval → 200, `challenge-1` row +
/// created event + Effect succeeded; `code_hash` ==
/// sha256(extracted code); the code and the address
/// are in neither the table nor the events; exactly
/// one fake send; replay returns the original row.
#[tokio::test]
async fn ch1_create_end_to_end() {
    let h = Harness::serve().await;
    assert_eq!(h.schema_version(), DB_SCHEMA_VERSION);
    // B2-3 bumps the schema to v25 (new
    // `mailboxes` table).
    assert_eq!(DB_SCHEMA_VERSION, 28);
    assert_eq!(CHALLENGE_TTL_MS, 600_000);
    assert_eq!(CHALLENGE_MAX_ATTEMPTS, 3);

    let approval = h
        .approved_challenge_create(APPLE_CANDIDATE, "key-ch1")
        .await;
    let (status, created) = h
        .create(Harness::create_body(
            APPLE_CANDIDATE,
            "key-ch1",
            Some(&approval),
        ))
        .await;
    assert_eq!(status, 200, "create: {created}");
    assert_eq!(created["challenge_id"], "challenge-1");
    assert_eq!(created["candidate_id"], APPLE_CANDIDATE);
    assert_eq!(created["delivery"], "email");
    assert_eq!(created["replayed"], false);
    // No code, no code hash, no address in the
    // response — it must not carry anything that lets
    // a reader verify guesses offline.
    assert!(created.get("code").is_none(), "response leaks code");
    assert!(created.get("code_hash").is_none(), "response leaks code_hash");
    assert!(created.get("address").is_none(), "response leaks address");
    let expires_ms = created["expires_ms"].as_i64().unwrap();
    let now = now_ms();
    assert!(
        expires_ms > now && expires_ms <= now + CHALLENGE_TTL_MS,
        "expires_ms {expires_ms} not within 10 min of {now}"
    );

    // The fake saw exactly one send, to the candidate
    // address only, with the challenge subject.
    assert_eq!(h.mail.send_count(), 1);
    let sent = h.mail.sent();
    assert_eq!(sent.len(), 1);
    assert_eq!(sent[0].0, vec![APPLE_ADDRESS.to_string()]);
    assert_eq!(sent[0].1, challenge_subject());
    assert_eq!(sent[0].2, challenge_body(&extract_code(&sent[0].2)));

    // The code comes from the delivery, never from a
    // fixture; its hash is computed at runtime.
    let code = extract_code(&sent[0].2);
    let code_hash = challenge_code_hash(&code);
    assert_eq!(code_hash, sha256_hex(code.as_bytes()));

    // The fact row.
    let rows = h.challenge_rows();
    assert_eq!(rows.len(), 1);
    let row = &rows[0];
    assert_eq!(row.challenge_id, "challenge-1");
    assert_eq!(row.candidate_id, APPLE_CANDIDATE);
    assert_eq!(row.address_hash, challenge_address_hash(APPLE_ADDRESS));
    assert_eq!(row.address_hash, sha256_hex(APPLE_ADDRESS.as_bytes()));
    assert_eq!(row.code_hash, code_hash);
    assert_eq!(row.status, "pending");
    assert_eq!(row.attempts, 0);
    assert_eq!(row.max_attempts, CHALLENGE_MAX_ATTEMPTS);
    assert_eq!(row.expires_ms, expires_ms);
    assert_eq!(row.verified_ms, None);
    assert!(row.effect_id.starts_with("effect-"));
    // The code and the address are in no column: the
    // row serializes without either.
    let row_json = serde_json::to_string(row).unwrap();
    assert!(!row_json.contains(&code), "row leaks code: {row_json}");
    assert!(
        !row_json.contains(APPLE_ADDRESS),
        "row leaks address: {row_json}"
    );

    // The Effect: ("mail-owner", "challenge-create",
    // idempotency_key), succeeded, bound to the
    // approval and the write Execution, digest-bound
    // to (candidate_id, idempotency_key).
    let effects = h.challenge_effects();
    assert_eq!(effects.len(), 1);
    let effect = &effects[0];
    assert_eq!(effect.effect_id, row.effect_id);
    assert_eq!(effect.capability, "mail-owner");
    assert_eq!(effect.operation, "challenge-create");
    assert_eq!(effect.scope, "key-ch1");
    assert_eq!(effect.status, "succeeded");
    assert_eq!(effect.approval_id.as_deref(), Some(approval.as_str()));
    let execution_id = effect.execution_id.clone().expect("write execution");
    assert_eq!(
        effect.input_digest.as_deref(),
        Some(owner_challenge_create_digest(APPLE_CANDIDATE, "key-ch1").as_str())
    );

    // The Mandate (Q-B2-22): one row on the write
    // Execution, tools = the single challenge tool.
    let conn = h.db();
    let mandates =
        sqlite_store::list_mandates(&conn, None, Some(&execution_id)).expect("mandates");
    assert_eq!(mandates.len(), 1, "one write mandate");
    let allowed: Value = serde_json::from_str(&mandates[0].allowed_json).expect("allowed_json");
    assert_eq!(allowed["tools"], json!(["mail-owner.challenge-create"]));
    assert_eq!(allowed["goal_id"], Value::Null);
    assert_eq!(allowed["entry"], "direct-write");
    drop(conn);

    // The events: exactly one `owner_challenge.created`
    // (payload only the three whitelisted fields) plus
    // the delivery's `mail.sent`.
    let events = h.challenge_events();
    assert_eq!(events.len(), 1);
    let event = &events[0];
    assert_eq!(event.event_type, "owner_challenge.created");
    assert_eq!(event.aggregate_kind, "mail-owner");
    assert_eq!(event.aggregate_id, "challenge-1");
    assert_eq!(
        payload_keys(event),
        vec!["address_hash".to_string(), "candidate_id".to_string(), "challenge_id".to_string()]
    );
    let payload: Value = serde_json::from_str(&event.payload_json).unwrap();
    assert_eq!(payload["challenge_id"], "challenge-1");
    assert_eq!(payload["candidate_id"], APPLE_CANDIDATE);
    assert_eq!(payload["address_hash"], challenge_address_hash(APPLE_ADDRESS));
    let payload_json = event.payload_json.clone();
    assert!(!payload_json.contains(&code), "event leaks code");
    assert!(
        !payload_json.contains(APPLE_ADDRESS),
        "event leaks address"
    );
    let conn = h.db();
    let sent_events = sqlite_store::list_events(&conn)
        .expect("events")
        .into_iter()
        .filter(|e| e.event_type == "mail.sent")
        .collect::<Vec<_>>();
    assert_eq!(sent_events.len(), 1, "one delivery event");
    assert_eq!(sent_events[0].aggregate_id, "sent-1");
    drop(conn);

    // The delivery row exists (the 6b-1 send fact row,
    // keyed by the derived send key) and carries no
    // code.
    let conn = h.db();
    let sent_rows = mock_gateway::mail_send::list_sent_messages(&conn).expect("sent rows");
    assert_eq!(sent_rows.len(), 1);
    assert_eq!(sent_rows[0].sent_id, "sent-1");
    assert_eq!(sent_rows[0].idempotency_key, "challenge-create:key-ch1");
    assert_eq!(sent_rows[0].subject, challenge_subject());
    assert_eq!(
        sent_rows[0].body_hash,
        mock_gateway::mail_send::mail_body_hash(&challenge_body(&code))
    );
    let sent_json = serde_json::to_string(&sent_rows[0]).unwrap();
    assert!(!sent_json.contains(&code), "sent row leaks code");
    drop(conn);

    // Replay: same key, no approval at all — the
    // replay check runs before the approval peek, so
    // a replay needs no second approval. Same row,
    // replayed: true, no second send, no second row.
    let (status, replayed) = h
        .create(Harness::create_body(APPLE_CANDIDATE, "key-ch1", None))
        .await;
    assert_eq!(status, 200, "replay: {replayed}");
    assert_eq!(replayed["challenge_id"], "challenge-1");
    assert_eq!(replayed["replayed"], true);
    assert_eq!(h.mail.send_count(), 1, "replay must not re-send");
    assert_eq!(h.challenge_rows().len(), 1, "replay must not re-record");
    assert_eq!(h.challenge_effects().len(), 1, "replay must not re-plan");
}

/// CH2: verify success — decided digest-bound approval
/// + the delivered code → 200 verified, `verified_ms`
/// present, verified event, replay → 409
/// `challenge_consumed`, no second Effect.
#[tokio::test]
async fn ch2_verify_success() {
    let h = Harness::serve().await;
    let approval = h
        .approved_challenge_create(APPLE_CANDIDATE, "key-ch2")
        .await;
    let (status, created) = h
        .create(Harness::create_body(
            APPLE_CANDIDATE,
            "key-ch2",
            Some(&approval),
        ))
        .await;
    assert_eq!(status, 200, "create: {created}");
    let code = extract_code(&h.mail.sent()[0].2);

    let verify_approval = h
        .approved_challenge_verify("challenge-1", &code)
        .await;
    let (status, verified) = h
        .verify(
            "challenge-1",
            Harness::verify_body(&code, Some(&verify_approval)),
        )
        .await;
    assert_eq!(status, 200, "verify: {verified}");
    assert_eq!(verified["challenge_id"], "challenge-1");
    assert_eq!(verified["candidate_id"], APPLE_CANDIDATE);
    assert_eq!(verified["status"], "verified");
    let verified_ms = verified["verified_ms"].as_i64().unwrap();
    assert!(verified_ms > 0);

    // The row: verified, verified_ms stored, attempts
    // untouched.
    let rows = h.challenge_rows();
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].status, "verified");
    assert_eq!(rows[0].verified_ms, Some(verified_ms));
    assert_eq!(rows[0].attempts, 0);

    // The verify Effect: ("mail-owner",
    // "challenge-verify", challenge_id), succeeded,
    // digest-bound to (challenge_id, code_hash).
    let effects = h.challenge_effects();
    assert_eq!(effects.len(), 2, "create + verify effects");
    let verify_effect = effects
        .iter()
        .find(|e| e.operation == "challenge-verify")
        .expect("verify effect");
    assert_eq!(verify_effect.scope, "challenge-1");
    assert_eq!(verify_effect.status, "succeeded");
    assert_eq!(
        verify_effect.approval_id.as_deref(),
        Some(verify_approval.as_str())
    );
    assert_eq!(
        verify_effect.input_digest.as_deref(),
        Some(owner_challenge_verify_digest("challenge-1", &challenge_code_hash(&code)).as_str())
    );

    // The events: created + verified, each payload
    // only the three whitelisted fields.
    let events = h.challenge_events();
    assert_eq!(events.len(), 2);
    assert_eq!(events[0].event_type, "owner_challenge.created");
    assert_eq!(events[1].event_type, "owner_challenge.verified");
    assert_eq!(events[1].aggregate_id, "challenge-1");
    assert_eq!(
        payload_keys(&events[1]),
        vec!["address_hash".to_string(), "candidate_id".to_string(), "challenge_id".to_string()]
    );

    // A verified challenge authorizes the candidate
    // for 10 minutes: the helper reads it back.
    {
        let conn = h.db();
        assert!(
            mock_gateway::mail_owner::has_verified_challenge(&conn, APPLE_CANDIDATE, now_ms())
                .expect("has_verified_challenge"),
            "verified challenge must authorize"
        );
    }

    // Replay: the same code + a fresh approval → 409
    // `challenge_consumed`, no second verify Effect.
    let second_approval = h
        .approved_challenge_verify("challenge-1", &code)
        .await;
    let (status, body) = h
        .verify(
            "challenge-1",
            Harness::verify_body(&code, Some(&second_approval)),
        )
        .await;
    assert_eq!(status, 409, "replay verify: {body}");
    assert_eq!(body["error"], "challenge_consumed");
    assert_eq!(
        h.challenge_effects()
            .iter()
            .filter(|e| e.operation == "challenge-verify")
            .count(),
        1,
        "no second verify Effect"
    );
}

/// CH3: verify failures — wrong code → 409
/// `challenge_mismatch` + attempts+1, no Effect, no
/// consumed approval; 3rd wrong code → 409
/// `challenge_locked`; superseded and time-expired
/// challenges → 409 `challenge_expired`; unknown id →
/// 409 `challenge_mismatch`.
#[tokio::test]
async fn ch3_verify_failures() {
    let h = Harness::serve().await;
    // Two creates: the second supersedes the first
    // (Q-B2-13 — one live challenge per candidate).
    let approval1 = h
        .approved_challenge_create(APPLE_CANDIDATE, "key-ch3a")
        .await;
    let (status, _) = h
        .create(Harness::create_body(
            APPLE_CANDIDATE,
            "key-ch3a",
            Some(&approval1),
        ))
        .await;
    assert_eq!(status, 200);
    let code1 = extract_code(&h.mail.sent()[0].2);
    let approval2 = h
        .approved_challenge_create(APPLE_CANDIDATE, "key-ch3b")
        .await;
    let (status, _) = h
        .create(Harness::create_body(
            APPLE_CANDIDATE,
            "key-ch3b",
            Some(&approval2),
        ))
        .await;
    assert_eq!(status, 200);
    let code2 = extract_code(&h.mail.sent()[1].2);
    assert_ne!(code1, code2, "two creates must differ");
    let rows = h.challenge_rows();
    assert_eq!(rows.len(), 2);
    assert_eq!(rows[0].status, "expired", "superseded challenge expires");
    assert_eq!(rows[1].status, "pending");

    // The superseded challenge: its own code no longer
    // verifies → 409 `challenge_expired`.
    let expired_approval = h
        .approved_challenge_verify("challenge-1", &code1)
        .await;
    let (status, body) = h
        .verify(
            "challenge-1",
            Harness::verify_body(&code1, Some(&expired_approval)),
        )
        .await;
    assert_eq!(status, 409, "superseded verify: {body}");
    assert_eq!(body["error"], "challenge_expired");

    // Time-expired: move challenge-2's expiry into the
    // past by direct SQL, then verify its real code →
    // 409 `challenge_expired` (read-time expiry).
    {
        let conn = h.db();
        conn.execute(
            "UPDATE owner_challenges SET expires_ms = ?1 WHERE challenge_id = 'challenge-2'",
            [now_ms() - 1],
        )
        .unwrap();
    }
    let time_expired_approval = h
        .approved_challenge_verify("challenge-2", &code2)
        .await;
    let (status, body) = h
        .verify(
            "challenge-2",
            Harness::verify_body(&code2, Some(&time_expired_approval)),
        )
        .await;
    assert_eq!(status, 409, "time-expired verify: {body}");
    assert_eq!(body["error"], "challenge_expired");

    // A fresh challenge for the lock test.
    let approval3 = h
        .approved_challenge_create(APPLE_CANDIDATE, "key-ch3c")
        .await;
    let (status, _) = h
        .create(Harness::create_body(
            APPLE_CANDIDATE,
            "key-ch3c",
            Some(&approval3),
        ))
        .await;
    assert_eq!(status, 200);
    let real_code = extract_code(&h.mail.sent()[2].2);
    assert_ne!(real_code, "000000", "test code must differ from the wrong code");

    // Wrong code, first attempt: 409 mismatch,
    // attempts 1, no verify Effect — and the approval
    // is NOT consumed (the same tool_call_id works
    // again below).
    let wrong_approval = h
        .approved_challenge_verify("challenge-3", "000000")
        .await;
    let (status, body) = h
        .verify(
            "challenge-3",
            Harness::verify_body("000000", Some(&wrong_approval)),
        )
        .await;
    assert_eq!(status, 409, "wrong code 1: {body}");
    assert_eq!(body["error"], "challenge_mismatch");
    assert_eq!(h.challenge_rows()[2].attempts, 1);
    assert_eq!(
        h.challenge_effects()
            .iter()
            .filter(|e| e.operation == "challenge-verify")
            .count(),
        0,
        "wrong code must not plan an Effect"
    );
    // The same (unconsumed) approval still peeks: a
    // second wrong code with it → mismatch again,
    // attempts 2.
    let (status, body) = h
        .verify(
            "challenge-3",
            Harness::verify_body("000000", Some(&wrong_approval)),
        )
        .await;
    assert_eq!(status, 409, "wrong code 2: {body}");
    assert_eq!(body["error"], "challenge_mismatch");
    assert_eq!(h.challenge_rows()[2].attempts, 2);
    // Third wrong code: the lock — 409
    // `challenge_locked`, attempts 3, status expired.
    let (status, body) = h
        .verify(
            "challenge-3",
            Harness::verify_body("000000", Some(&wrong_approval)),
        )
        .await;
    assert_eq!(status, 409, "wrong code 3: {body}");
    assert_eq!(body["error"], "challenge_locked");
    let row = &h.challenge_rows()[2];
    assert_eq!(row.attempts, 3);
    assert_eq!(row.status, "expired");
    // The real code no longer verifies a locked
    // challenge → 409 `challenge_expired`.
    let real_approval = h
        .approved_challenge_verify("challenge-3", &real_code)
        .await;
    let (status, body) = h
        .verify(
            "challenge-3",
            Harness::verify_body(&real_code, Some(&real_approval)),
        )
        .await;
    assert_eq!(status, 409, "locked then real code: {body}");
    assert_eq!(body["error"], "challenge_expired");

    // Unknown challenge id: indistinguishable from a
    // wrong code → 409 `challenge_mismatch`.
    let unknown_approval = h
        .approved_challenge_verify("challenge-999", "000000")
        .await;
    let (status, body) = h
        .verify(
            "challenge-999",
            Harness::verify_body("000000", Some(&unknown_approval)),
        )
        .await;
    assert_eq!(status, 409, "unknown id: {body}");
    assert_eq!(body["error"], "challenge_mismatch");
}

/// CH4: approval / digest gates — no approval → 403,
/// rejected → 403 `approval_rejected`, digest
/// mismatch → 409, consumed approval → 409
/// `approval_already_consumed`, same key different
/// content → 409 `idempotency_key_conflict`.
#[tokio::test]
async fn ch4_approval_digest_gates() {
    let h = Harness::serve().await;
    // No approval at all → 403 `approval_required`.
    let (status, body) = h
        .create(Harness::create_body(APPLE_CANDIDATE, "key-ch4a", None))
        .await;
    assert_eq!(status, 403, "no approval: {body}");
    assert_eq!(body["error"], "approval_required");

    // Rejected approval → 403 `approval_rejected`.
    let (status, requested) = h
        .post(
            "/approval/request",
            json!({"tool": "mail-owner.challenge-create", "candidate_id": APPLE_CANDIDATE, "idempotency_key": "key-ch4b"}),
        )
        .await;
    assert_eq!(status, 200, "approval request: {requested}");
    let rejected_id = requested["tool_call_id"].as_str().unwrap().to_string();
    let (status, _) = h
        .post(
            "/approval/decide",
            json!({"tool_call_id": rejected_id, "status": "rejected"}),
        )
        .await;
    assert_eq!(status, 200);
    let (status, body) = h
        .create(Harness::create_body(
            APPLE_CANDIDATE,
            "key-ch4b",
            Some(&rejected_id),
        ))
        .await;
    assert_eq!(status, 403, "rejected approval: {body}");
    assert_eq!(body["error"], "approval_rejected");

    // Digest mismatch: approval binds key-ch4c, the
    // create presents key-ch4d → 409.
    let approval = h
        .approved_challenge_create(APPLE_CANDIDATE, "key-ch4c")
        .await;
    let (status, body) = h
        .create(Harness::create_body(
            APPLE_CANDIDATE,
            "key-ch4d",
            Some(&approval),
        ))
        .await;
    assert_eq!(status, 409, "digest mismatch: {body}");
    assert_eq!(body["error"], "approval_digest_mismatch");

    // A consumed approval cannot authorize a different
    // key: create once (consumes), then reuse the same
    // tool_call_id with a new key → 409
    // `approval_already_consumed`.
    let approval2 = h
        .approved_challenge_create(APPLE_CANDIDATE, "key-ch4e")
        .await;
    let (status, _) = h
        .create(Harness::create_body(
            APPLE_CANDIDATE,
            "key-ch4e",
            Some(&approval2),
        ))
        .await;
    assert_eq!(status, 200);
    let (status, body) = h
        .create(Harness::create_body(
            APPLE_CANDIDATE,
            "key-ch4f",
            Some(&approval2),
        ))
        .await;
    assert_eq!(status, 409, "consumed approval: {body}");
    assert_eq!(body["error"], "approval_already_consumed");

    // Same key, different content: approval binds
    // (zebra, key-ch4e), create presents (zebra,
    // key-ch4e) — but key-ch4e already succeeded for
    // apple with a different digest → 409
    // `idempotency_key_conflict`.
    let zebra_approval = h
        .approved_challenge_create(ZEBRA_CANDIDATE, "key-ch4e")
        .await;
    let (status, body) = h
        .create(Harness::create_body(
            ZEBRA_CANDIDATE,
            "key-ch4e",
            Some(&zebra_approval),
        ))
        .await;
    assert_eq!(status, 409, "key conflict: {body}");
    assert_eq!(body["error"], "idempotency_key_conflict");
    assert_eq!(h.mail.send_count(), 1, "conflict must not send");

    // Verify gates: no approval → 403; digest
    // mismatch (approval binds code A, verify presents
    // code B) → 409 — the peek runs before the code
    // compare, so a mismatched approval is a digest
    // error, not a code error.
    let code = extract_code(&h.mail.sent()[0].2);
    let (status, body) = h
        .verify("challenge-1", Harness::verify_body(&code, None))
        .await;
    assert_eq!(status, 403, "verify no approval: {body}");
    assert_eq!(body["error"], "approval_required");
    let wrong_code_approval = h
        .approved_challenge_verify("challenge-1", "000000")
        .await;
    let (status, body) = h
        .verify(
            "challenge-1",
            Harness::verify_body(&code, Some(&wrong_code_approval)),
        )
        .await;
    assert_eq!(status, 409, "verify digest mismatch: {body}");
    assert_eq!(body["error"], "approval_digest_mismatch");
}

/// CH5: red lines — every `owner_challenge.*`
/// payload carries only the three whitelisted fields;
/// no address or code plaintext in the challenge table
/// or events; the challenge events open no Inbox rows
/// (the fold ignores them); a disconnected source
/// rejects new writes with 409 `source_disconnected`
/// while reads are unaffected; a non-macOS source
/// answers 501; a send timeout leaves the Effect
/// unknown + an Inbox row, and no challenge row.
#[tokio::test]
async fn ch5_red_lines() {
    let h = Harness::serve().await;
    let approval = h
        .approved_challenge_create(APPLE_CANDIDATE, "key-ch5")
        .await;
    let (status, _) = h
        .create(Harness::create_body(
            APPLE_CANDIDATE,
            "key-ch5",
            Some(&approval),
        ))
        .await;
    assert_eq!(status, 200);
    let code = extract_code(&h.mail.sent()[0].2);
    let verify_approval = h
        .approved_challenge_verify("challenge-1", &code)
        .await;
    let (status, _) = h
        .verify(
            "challenge-1",
            Harness::verify_body(&code, Some(&verify_approval)),
        )
        .await;
    assert_eq!(status, 200);

    // Every challenge event payload: exactly the
    // three whitelisted fields, no address, no code.
    for event in h.challenge_events() {
        assert_eq!(
            payload_keys(&event),
            vec!["address_hash".to_string(), "candidate_id".to_string(), "challenge_id".to_string()],
            "event {} leaks fields: {}",
            event.event_type,
            event.payload_json
        );
        assert!(
            !event.payload_json.contains(APPLE_ADDRESS),
            "event leaks address"
        );
        assert!(!event.payload_json.contains(&code), "event leaks code");
    }
    // The challenge table: no address, no code, in
    // any column.
    for row in h.challenge_rows() {
        let row_json = serde_json::to_string(&row).unwrap();
        assert!(!row_json.contains(APPLE_ADDRESS), "row leaks address");
        assert!(!row_json.contains(&code), "row leaks code");
    }
    // The fold ignores the new event kinds: no Inbox
    // rows from a successful create + verify.
    assert_eq!(h.inbox_rows().len(), 0, "challenge events must not open Inbox rows");

    // Disconnect: new writes refuse with 409, reads
    // are unaffected.
    let (status, disconnected) = h
        .post("/sources/mail-source/disconnect", json!({}))
        .await;
    assert_eq!(status, 200, "disconnect: {disconnected}");
    assert_eq!(disconnected["status"], "disconnected");
    let create_approval = h
        .approved_challenge_create(ZEBRA_CANDIDATE, "key-ch5b")
        .await;
    let (status, body) = h
        .create(Harness::create_body(
            ZEBRA_CANDIDATE,
            "key-ch5b",
            Some(&create_approval),
        ))
        .await;
    assert_eq!(status, 409, "disconnected create: {body}");
    assert_eq!(body["error"], "source_disconnected");
    let (status, body) = h
        .verify("challenge-1", Harness::verify_body(&code, None))
        .await;
    assert_eq!(status, 409, "disconnected verify: {body}");
    assert_eq!(body["error"], "source_disconnected");
    let (status, candidates) = h.get("/api/email/owner-candidates").await;
    assert_eq!(status, 200, "disconnected read: {candidates}");
    assert_eq!(candidates.as_array().unwrap().len(), 2, "reads unaffected");
    assert_eq!(h.mail.send_count(), 1, "disconnected must not send");

    // Non-macOS source: owner_candidates Unavailable
    // → 501 (the create resolves the candidate after
    // the approval peek, so the peek must pass first).
    let h2 = Harness::serve().await;
    h2.mail.set_resolve_mode(FakeMode::Unavailable);
    let approval2 = h2
        .approved_challenge_create(APPLE_CANDIDATE, "key-ch5c")
        .await;
    let (status, body) = h2
        .create(Harness::create_body(
            APPLE_CANDIDATE,
            "key-ch5c",
            Some(&approval2),
        ))
        .await;
    assert_eq!(status, 501, "unavailable resolve: {body}");
    assert_eq!(h2.challenge_rows().len(), 0, "no row on 501");
}

/// CH5b: send timeout — resolution succeeds, the send
/// fails ambiguously: the create answers 502, the
/// Effect is unknown, an
/// `unknown_requires_reconciliation` Inbox row opens,
/// and no challenge row (and no delivery row) is
/// written.
#[tokio::test]
async fn ch5b_send_timeout_unknown() {
    let h = Harness::serve().await;
    h.mail.set_send_mode(FakeMode::Timeout);
    let approval = h
        .approved_challenge_create(APPLE_CANDIDATE, "key-ch5t")
        .await;
    let (status, body) = h
        .create(Harness::create_body(
            APPLE_CANDIDATE,
            "key-ch5t",
            Some(&approval),
        ))
        .await;
    assert_eq!(status, 502, "timeout create: {body}");
    assert_eq!(body["error"], "mail source error");
    let effect_id = body["effect_id"].as_str().unwrap().to_string();
    assert!(effect_id.starts_with("effect-"));

    // No challenge row, no delivery row, no send
    // recorded — a pending challenge whose code never
    // arrived is useless.
    assert_eq!(h.challenge_rows().len(), 0);
    assert_eq!(h.mail.send_count(), 0);
    let conn = h.db();
    assert_eq!(
        mock_gateway::mail_send::list_sent_messages(&conn)
            .expect("sent rows")
            .len(),
        0
    );
    drop(conn);

    // The Effect is unknown (the code may or may not
    // have been delivered), and the transition opened
    // exactly one unknown Inbox row for it.
    let effects = h.challenge_effects();
    assert_eq!(effects.len(), 1);
    assert_eq!(effects[0].effect_id, effect_id);
    assert_eq!(effects[0].status, "unknown");
    let inbox = h.inbox_rows();
    assert_eq!(inbox.len(), 1, "one unknown Inbox row");
    assert_eq!(inbox[0].kind, "unknown_requires_reconciliation");
    assert_eq!(inbox[0].effect_id.as_deref(), Some(effect_id.as_str()));
}
