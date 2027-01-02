//! R4: the missed-commitment radar (`GET
//! /api/commitments`), the per-item confirm flow
//! (`POST /api/commitments/{edge_id}/confirm` +
//! the existing `POST /approval/decide`), and the
//! MCP activity summary (`GET /api/mcp/summary`).
//!
//! The confirm test is the §7 gate for Q-R4-03 (a):
//! approve-before effects must not exist, the edge
//! stays `candidate` until approval, exactly one
//! Effect lands on dispatch, and a replay never
//! creates a second one. It also exercises the R4
//! decide fallback in `approval_decide` — the
//! approval is created at runtime in SQLite, and
//! deciding it works with NO gateway restart (the
//! R5 pre-restart decide 404 gap, closed here).

use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use mock_gateway::calendar_backend::{
    CalendarBackend, CalendarError, CalendarEvent, CreatedCalendarEvent,
};
use mock_gateway::contacts_source::{
    ContactContent, ContactView, ContactsError, ContactsSource,
};
use mock_gateway::mail_source::{
    group_threads, AttachmentData, MailError, MailSource, MailboxInfo, MessageView,
    RawMessageMeta, SentMessage, SetupInfo, ThreadView,
};
use mock_gateway::server::{app, AppState};
use mock_gateway::sqlite_store::{self, DB_SCHEMA_VERSION};
use reqwest::StatusCode;
use serde_json::{json, Value};
use tokio::net::TcpListener;

static NEXT: AtomicUsize = AtomicUsize::new(1);

fn temp_dir(tag: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!(
        "bu2agent-r4-{tag}-{}-{}",
        std::process::id(),
        NEXT.fetch_add(1, Ordering::SeqCst)
    ));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    dir
}

fn mail_message(message_id: &str, from: &str, date: &str, subject: &str, body: &str) -> MessageView {
    MessageView {
        message_id: message_id.to_string(),
        from: from.to_string(),
        to: vec!["test@example.invalid".to_string()],
        date: date.to_string(),
        subject: subject.to_string(),
        body_text: body.to_string(),
        attachments: vec![],
    }
}

fn contact_view(native_id: &str, display_name: &str, emails: &[&str]) -> ContactView {
    ContactView {
        native_id: native_id.to_string(),
        display_name: display_name.to_string(),
        organization: String::new(),
        job_title: String::new(),
        phones: vec![],
        emails: emails.iter().map(|s| s.to_string()).collect(),
        addresses: vec![],
        birthday: None,
    }
}

/// Test-only fake mail source: seeded messages.
// Mail 1 promises "tomorrow" from `now - 2d`, so its
// due (`base_day + 1`) is yesterday UTC midnight —
// already past on any run. Mail 3 promises "next
// Wednesday" from the same relative anchor, so its
// due (`base_day + 7..13d`) is always in the future
// (`now + 5..11d`) — the overdue filter's contrast
// case. (A future mail DATE would not work: the
// edge's `valid_at` is the mail date, and the radar's
// currently-valid predicate hides edges whose
// `valid_at` has not passed yet.) Mail 2 carries no
// promise.
struct FakeMailSource {
    messages: Mutex<Vec<MessageView>>,
}

impl FakeMailSource {
    fn new(messages: Vec<MessageView>) -> Arc<Self> {
        Arc::new(Self {
            messages: Mutex::new(messages),
        })
    }
}

impl MailSource for FakeMailSource {
    fn mailbox(&self) -> Result<MailboxInfo, MailError> {
        Ok(MailboxInfo {
            configured: true,
            address: Some("test@example.invalid".to_string()),
            name: Some("Test".to_string()),
            source: "test-mock".to_string(),
        })
    }

    fn setup(&self) -> Result<SetupInfo, MailError> {
        Err(MailError::Unavailable(
            "mail unavailable in tests".to_string(),
        ))
    }

    fn threads(&self, limit: usize, offset: usize) -> Result<Vec<ThreadView>, MailError> {
        let window: Vec<MessageView> = self
            .messages
            .lock()
            .unwrap()
            .iter()
            .take(50)
            .cloned()
            .collect();
        let metas: Vec<RawMessageMeta> = window
            .iter()
            .map(|m| RawMessageMeta {
                id: m.message_id.clone(),
                subject: m.subject.clone(),
                sender: m.from.clone(),
                recipients: m.to.clone(),
                date: m.date.clone(),
            })
            .collect();
        let bodies: HashMap<String, String> = window
            .iter()
            .map(|m| (m.message_id.clone(), m.body_text.clone()))
            .collect();
        Ok(group_threads(&metas, &bodies)
            .into_iter()
            .skip(offset)
            .take(limit)
            .collect())
    }

    fn thread(&self, thread_id: &str) -> Result<ThreadView, MailError> {
        self.threads(200, 0)?
            .into_iter()
            .find(|t| t.thread_id == thread_id)
            .ok_or(MailError::NotFound("thread"))
    }

    fn message(&self, message_id: &str) -> Result<MessageView, MailError> {
        self.messages
            .lock()
            .unwrap()
            .iter()
            .find(|m| m.message_id == message_id)
            .cloned()
            .ok_or(MailError::NotFound("message"))
    }

    fn attachment(&self, _message_id: &str, _index: usize) -> Result<AttachmentData, MailError> {
        Err(MailError::NotFound("attachment"))
    }

    fn send(&self, _to: &[String], _subject: &str, _body: &str) -> Result<SentMessage, MailError> {
        Err(MailError::Unavailable(
            "mail send unavailable in tests".to_string(),
        ))
    }
}

/// Test-only fake calendar backend: one seeded event.
struct FakeCalendarBackend {
    events: Mutex<Vec<CalendarEvent>>,
}

impl FakeCalendarBackend {
    fn new(events: Vec<CalendarEvent>) -> Arc<Self> {
        Arc::new(Self {
            events: Mutex::new(events),
        })
    }
}

impl CalendarBackend for FakeCalendarBackend {
    fn list_events(&self) -> Result<Vec<CalendarEvent>, CalendarError> {
        let mut events = self.events.lock().unwrap().clone();
        events.sort_by_key(|e| (e.start_ms, e.event_id.clone()));
        Ok(events)
    }

    fn get_event(&self, event_id: &str) -> Result<Option<CalendarEvent>, CalendarError> {
        Ok(self
            .events
            .lock()
            .unwrap()
            .iter()
            .find(|e| e.event_id == event_id)
            .cloned())
    }

    fn calendar_exists(&self, calendar_id: &str) -> Result<bool, CalendarError> {
        Ok(calendar_id == "cal-work")
    }

    #[allow(clippy::too_many_arguments)]
    fn create_event(
        &self,
        _calendar_id: &str,
        _title: &str,
        _start_ms: i64,
        _end_ms: i64,
        _all_day: bool,
        _location: Option<&str>,
        _notes: Option<&str>,
    ) -> Result<CreatedCalendarEvent, CalendarError> {
        Err(CalendarError::Unavailable(
            "calendar create unavailable in tests".to_string(),
        ))
    }
}

/// Test-only fake contacts source: one seeded card.
struct FakeContactsSource {
    contacts: Mutex<Vec<ContactView>>,
}

impl FakeContactsSource {
    fn new(contacts: Vec<ContactView>) -> Arc<Self> {
        Arc::new(Self {
            contacts: Mutex::new(contacts),
        })
    }
}

impl ContactsSource for FakeContactsSource {
    fn contacts(&self, limit: usize, offset: usize) -> Result<Vec<ContactView>, ContactsError> {
        let views = self.contacts.lock().unwrap().clone();
        Ok(views.into_iter().skip(offset).take(limit).collect())
    }

    fn contact_content(&self, native_id: &str) -> Result<Option<ContactContent>, ContactsError> {
        Ok(self
            .contacts
            .lock()
            .unwrap()
            .iter()
            .find(|v| v.native_id == native_id)
            .map(|v| ContactContent {
                display_name: v.display_name.clone(),
                organization: v.organization.clone(),
                job_title: v.job_title.clone(),
                phones: v.phones.clone(),
                emails: v.emails.clone(),
            }))
    }

    fn create_contact(&self, _content: &ContactContent) -> Result<String, ContactsError> {
        Err(ContactsError::Unavailable(
            "contacts create unavailable in tests".to_string(),
        ))
    }

    fn update_contact(
        &self,
        _native_id: &str,
        _content: &ContactContent,
    ) -> Result<(), ContactsError> {
        Err(ContactsError::Unavailable(
            "contacts update unavailable in tests".to_string(),
        ))
    }

    fn delete_contact(&self, _native_id: &str) -> Result<(), ContactsError> {
        Err(ContactsError::Unavailable(
            "contacts delete unavailable in tests".to_string(),
        ))
    }
}

struct Harness {
    dir: PathBuf,
    url: String,
    client: reqwest::Client,
    #[allow(dead_code)]
    server: Option<tokio::task::JoinHandle<()>>,
}

impl Harness {
    async fn serve() -> Self {
        let dir = temp_dir("commitments");
        std::fs::create_dir_all(dir.join("files")).unwrap();
        let now = sqlite_store::now_ms() as i64;
        let base_ms = now - 2 * 86_400_000;
        let date_1 = mock_gateway::operation_binding::ms_to_iso8601_utc(base_ms);
        let date_2 = mock_gateway::operation_binding::ms_to_iso8601_utc(base_ms + 3_600_000);
        let date_3 = mock_gateway::operation_binding::ms_to_iso8601_utc(base_ms + 7_200_000);
        let mail = FakeMailSource::new(vec![
            mail_message(
                "mail-1",
                "dan@mock.invalid",
                &date_1,
                "资料",
                "资料\n我会明天把资料发你。",
            ),
            mail_message(
                "mail-2",
                "eve@mock.invalid",
                &date_2,
                "周会",
                "周会改到下周三。",
            ),
            mail_message(
                "mail-3",
                "dan@mock.invalid",
                &date_3,
                "报告",
                "报告\n我会下周三把报告发你。",
            ),
        ]);
        let calendar = FakeCalendarBackend::new(vec![CalendarEvent {
            event_id: "event-1".to_string(),
            title: "周会".to_string(),
            start_ms: now + 3_600_000,
            end_ms: now + 7_200_000,
            all_day: false,
            calendar_id: Some("cal-work".to_string()),
            calendar_title: Some("Work".to_string()),
            location: None,
            notes: Some("notes".to_string()),
        }]);
        let contacts = FakeContactsSource::new(vec![contact_view(
            "person-1",
            "Dan",
            &["dan@mock.invalid"],
        )]);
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
            mock_gateway::deepseek::DeepSeekCredentialBroker::test_key("fake-r4-key"),
        ))
        .with_auto_drive(false)
        .with_executions_path(dir.join("executions.jsonl"))
        .with_effects_path(dir.join("effects.jsonl"))
        .with_evidence_path(dir.join("evidence.jsonl"))
        .with_binding_state_path(dir.join("bindings.jsonl"))
        .with_project_state_path(dir.join("projects.jsonl"))
        .with_location_state_path(dir.join("locations.jsonl"))
        .with_worktree_state_path(dir.join("worktrees.jsonl"))
        .with_mail_source(mail)
        .with_calendar_backend(calendar)
        .with_contacts_source(contacts);
        let state = state.with_sqlite_path(dir.join("gateway.sqlite3"));
        state.sqlite_import_and_switch().expect("switch");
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
        }
    }

    async fn post_json(&self, path: &str, body: Value) -> (StatusCode, Value) {
        let resp = self
            .client
            .post(format!("{}{path}", self.url))
            .json(&body)
            .send()
            .await
            .unwrap();
        let status = resp.status();
        (status, resp.json().await.unwrap())
    }

    async fn post_empty(&self, path: &str) -> (StatusCode, Value) {
        let resp = self
            .client
            .post(format!("{}{path}", self.url))
            .send()
            .await
            .unwrap();
        let status = resp.status();
        (status, resp.json().await.unwrap())
    }

    async fn get_json(&self, path: &str) -> (StatusCode, Value) {
        let resp = self
            .client
            .get(format!("{}{path}", self.url))
            .send()
            .await
            .unwrap();
        let status = resp.status();
        (status, resp.json().await.unwrap())
    }

    fn db(&self) -> rusqlite::Connection {
        let conn = sqlite_store::open_db(&self.dir.join("gateway.sqlite3")).expect("open db");
        conn.busy_timeout(Duration::from_secs(5))
            .expect("busy timeout");
        conn
    }

    fn count(&self, sql: &str) -> i64 {
        let conn = self.db();
        conn.query_row(sql, [], |row| row.get(0)).unwrap()
    }

    /// The two promise edges, keyed by snippet text:
    /// ("资料" -> the overdue edge, "报告" -> the
    /// future-due edge).
    fn promise_edges(&self) -> HashMap<String, (String, i64)> {
        let conn = self.db();
        let mut stmt = conn
            .prepare(
                "SELECT edge_id, snippet, due_ms FROM bitemporal_edges \
                 WHERE edge_type = 'promised_to_send' ORDER BY due_ms ASC",
            )
            .unwrap();
        let rows = stmt
            .query_map([], |row| {
                Ok((
                    row.get::<_, String>(0)?,
                    row.get::<_, Option<String>>(1)?,
                    row.get::<_, Option<i64>>(2)?,
                ))
            })
            .unwrap()
            .collect::<Result<Vec<_>, _>>()
            .unwrap();
        rows.into_iter()
            .map(|(id, snippet, due)| {
                let key = if snippet.as_deref().unwrap_or("").contains("资料") {
                    "资料".to_string()
                } else {
                    "报告".to_string()
                };
                (key, (id, due.unwrap_or(0)))
            })
            .collect()
    }

    /// Drive one edge through the whole confirm flow:
    /// pending -> decide approved -> completed. Returns
    /// the (approval_id, effect_id).
    async fn confirm_approved(&self, edge_id: &str) -> (String, String) {
        let (status, first) = self
            .post_empty(&format!("/api/commitments/{edge_id}/confirm"))
            .await;
        assert_eq!(status, StatusCode::OK, "{first}");
        assert_eq!(first["status"], "pending", "{first}");
        let approval_id = first["approval_id"].as_str().unwrap().to_string();
        let (status, decided) = self
            .post_json(
                "/approval/decide",
                json!({ "tool_call_id": approval_id, "status": "approved" }),
            )
            .await;
        assert_eq!(status, StatusCode::OK, "{decided}");
        let (status, done) = self
            .post_empty(&format!("/api/commitments/{edge_id}/confirm"))
            .await;
        assert_eq!(status, StatusCode::OK, "{done}");
        assert_eq!(done["status"], "completed", "{done}");
        assert_eq!(done["replayed"], false, "{done}");
        let effect_id = done["effect_id"].as_str().unwrap().to_string();
        assert_eq!(done["approval_id"], approval_id, "{done}");
        (approval_id, effect_id)
    }
}

/// R4 Q-R4-03 (a): the confirm flow end to end —
/// pending creates no Effect and leaves the edge a
/// candidate; the approval is visible immediately
/// and decidable with NO restart; dispatch lands
/// exactly one succeeded Effect and flips the edge;
/// a replay replays it without a second Effect; a
/// rejection 409s and leaves the edge a candidate.
#[tokio::test]
async fn r4_commitments_confirm_flow_end_to_end() {
    assert_eq!(DB_SCHEMA_VERSION, 28);
    let h = Harness::serve().await;
    let (status, synced) = h.post_json("/api/email/sync", json!({})).await;
    assert_eq!(status, StatusCode::OK, "{synced}");
    assert_eq!(synced["synced_count"], 3, "{synced}");
    let edges = h.promise_edges();
    assert_eq!(edges.len(), 2, "two promise edges (资料 overdue, 报告 future)");
    let (edge_overdue, due_overdue) = edges["资料"].clone();
    let (edge_future, due_future) = edges["报告"].clone();
    assert!(due_overdue < due_future, "资料 due {due_overdue} before 报告 due {due_future}");
    assert!(
        due_overdue < sqlite_store::now_ms() as i64,
        "资料 due is already past"
    );
    assert!(
        due_future > sqlite_store::now_ms() as i64,
        "报告 due is still in the future"
    );

    // First call: pending, no Effect, edge candidate.
    let (status, first) = h
        .post_empty(&format!("/api/commitments/{edge_overdue}/confirm"))
        .await;
    assert_eq!(status, StatusCode::OK, "{first}");
    assert_eq!(first["status"], "pending", "{first}");
    let approval_id = first["approval_id"].as_str().unwrap().to_string();
    assert!(approval_id.starts_with("approval-"), "{first}");
    assert_eq!(
        h.count("SELECT COUNT(*) FROM effects"),
        0,
        "no Effect before approval"
    );
    let edge_status: String = h
        .db()
        .query_row(
            "SELECT status FROM bitemporal_edges WHERE edge_id = ?1",
            rusqlite::params![edge_overdue],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(edge_status, "candidate");

    // Second call before any decision: same approval,
    // still pending (idempotent).
    let (status, again) = h
        .post_empty(&format!("/api/commitments/{edge_overdue}/confirm"))
        .await;
    assert_eq!(status, StatusCode::OK, "{again}");
    assert_eq!(again["status"], "pending", "{again}");
    assert_eq!(again["approval_id"], approval_id, "{again}");

    // The approval is visible immediately (SQLite
    // read) — and decidable with NO restart (the R4
    // decide fallback; R5's pre-restart 404 gap).
    let (status, view) = h.get_json(&format!("/approvals/{approval_id}")).await;
    assert_eq!(status, StatusCode::OK, "{view}");
    assert_eq!(view["status"], "pending", "{view}");
    let (status, editable) = h
        .get_json(&format!("/approvals/{approval_id}/editable-message"))
        .await;
    assert_eq!(status, StatusCode::OK, "{editable}");
    assert_eq!(editable["editable"], false, "{editable}");
    let (status, decided) = h
        .post_json(
            "/approval/decide",
            json!({ "tool_call_id": approval_id, "status": "approved" }),
        )
        .await;
    assert_eq!(status, StatusCode::OK, "{decided}");
    assert_eq!(decided["status"], "approved", "{decided}");

    // Dispatch: exactly one succeeded Effect, edge
    // confirmed and bound to it.
    let (status, done) = h
        .post_empty(&format!("/api/commitments/{edge_overdue}/confirm"))
        .await;
    assert_eq!(status, StatusCode::OK, "{done}");
    assert_eq!(done["status"], "completed", "{done}");
    assert_eq!(done["replayed"], false, "{done}");
    let effect_id = done["effect_id"].as_str().unwrap().to_string();
    assert!(effect_id.starts_with("effect-"), "{done}");
    assert_eq!(done["approval_id"], approval_id, "{done}");
    assert_eq!(h.count("SELECT COUNT(*) FROM effects"), 1);
    let (effect_status, effect_approval): (String, Option<String>) = h
        .db()
        .query_row(
            "SELECT status, approval_id FROM effects WHERE effect_id = ?1",
            rusqlite::params![effect_id],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .unwrap();
    assert_eq!(effect_status, "succeeded");
    assert_eq!(effect_approval.as_deref(), Some(approval_id.as_str()));
    let (edge_status, edge_effect): (String, String) = h
        .db()
        .query_row(
            "SELECT status, effect_id FROM bitemporal_edges WHERE edge_id = ?1",
            rusqlite::params![edge_overdue],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .unwrap();
    assert_eq!(edge_status, "confirmed");
    assert_eq!(edge_effect, effect_id);

    // Replay: same Effect, no second row.
    let (status, replay) = h
        .post_empty(&format!("/api/commitments/{edge_overdue}/confirm"))
        .await;
    assert_eq!(status, StatusCode::OK, "{replay}");
    assert_eq!(replay["status"], "completed", "{replay}");
    assert_eq!(replay["replayed"], true, "{replay}");
    assert_eq!(replay["effect_id"], effect_id, "{replay}");
    assert_eq!(h.count("SELECT COUNT(*) FROM effects"), 1);

    // Unknown edge: 404.
    let (status, missing) = h
        .post_empty("/api/commitments/edge-nope/confirm")
        .await;
    assert_eq!(status, StatusCode::NOT_FOUND, "{missing}");
    assert_eq!(missing["error"], "edge_not_found", "{missing}");

    // Reject path on the future-due edge: pending ->
    // rejected -> 409, edge stays candidate, no new
    // Effect.
    let (status, first) = h
        .post_empty(&format!("/api/commitments/{edge_future}/confirm"))
        .await;
    assert_eq!(status, StatusCode::OK, "{first}");
    let approval2 = first["approval_id"].as_str().unwrap().to_string();
    assert_ne!(approval2, approval_id, "a second edge gets its own approval");
    let (status, decided) = h
        .post_json(
            "/approval/decide",
            json!({ "tool_call_id": approval2, "status": "rejected" }),
        )
        .await;
    assert_eq!(status, StatusCode::OK, "{decided}");
    let (status, rejected) = h
        .post_empty(&format!("/api/commitments/{edge_future}/confirm"))
        .await;
    assert_eq!(status, StatusCode::CONFLICT, "{rejected}");
    assert_eq!(rejected["error"], "approval_rejected", "{rejected}");
    assert_eq!(h.count("SELECT COUNT(*) FROM effects"), 1);
    let edge_status: String = h
        .db()
        .query_row(
            "SELECT status FROM bitemporal_edges WHERE edge_id = ?1",
            rusqlite::params![edge_future],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(edge_status, "candidate");
}

/// R4 Q-R4-04 (a): the radar lists confirmed +
/// overdue only; candidates never enter it, and a
/// confirmed edge whose due is still in the future
/// stays out until its due passes.
#[tokio::test]
async fn r4_commitments_radar_lists_overdue_confirmed_only() {
    let h = Harness::serve().await;
    let (status, synced) = h.post_json("/api/email/sync", json!({})).await;
    assert_eq!(status, StatusCode::OK, "{synced}");
    let edges = h.promise_edges();
    let (edge_overdue, _) = edges["资料"].clone();
    let (edge_future, _) = edges["报告"].clone();

    // Nothing confirmed yet: the radar is empty, the
    // queue holds both.
    let (status, radar) = h.get_json("/api/commitments").await;
    assert_eq!(status, StatusCode::OK, "{radar}");
    assert_eq!(radar["count"], 0, "{radar}");
    let (status, queue) = h.get_json("/api/commitments?status=candidate").await;
    assert_eq!(status, StatusCode::OK, "{queue}");
    assert_eq!(queue["count"], 2, "{queue}");
    // The queue defaults to everything; the overdue
    // flag narrows it explicitly.
    let (status, queue_overdue) = h
        .get_json("/api/commitments?status=candidate&overdue=1")
        .await;
    assert_eq!(status, StatusCode::OK, "{queue_overdue}");
    assert_eq!(queue_overdue["count"], 1, "{queue_overdue}");
    assert_eq!(
        queue_overdue["edges"][0]["edge_id"], edge_overdue,
        "{queue_overdue}"
    );
    let (status, bad) = h.get_json("/api/commitments?status=bogus").await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{bad}");

    // Confirm the overdue edge: it enters the radar.
    let (_, effect_id) = h.confirm_approved(&edge_overdue).await;
    let (status, radar) = h.get_json("/api/commitments").await;
    assert_eq!(status, StatusCode::OK, "{radar}");
    assert_eq!(radar["count"], 1, "{radar}");
    let row = &radar["edges"][0];
    assert_eq!(row["edge_id"], edge_overdue, "{row}");
    assert_eq!(row["edge_type"], "promised_to_send", "{row}");
    assert!(!row["subject_display"].as_str().unwrap().is_empty(), "{row}");
    assert!(!row["object_display"].as_str().unwrap().is_empty(), "{row}");
    assert!(row["due_ms"].as_i64().is_some(), "{row}");
    assert!(row["snippet"].as_str().is_some(), "{row}");
    // The queue lost it.
    let (status, queue) = h.get_json("/api/commitments?status=candidate").await;
    assert_eq!(status, StatusCode::OK, "{queue}");
    assert_eq!(queue["count"], 1, "{queue}");
    assert_eq!(queue["edges"][0]["edge_id"], edge_future, "{queue}");

    // Confirm the future-due edge: the radar still
    // holds only the overdue one, the unfiltered list
    // holds both.
    let (_, effect2) = h.confirm_approved(&edge_future).await;
    assert_ne!(effect2, effect_id, "each edge gets its own Effect");
    let (status, radar) = h.get_json("/api/commitments").await;
    assert_eq!(status, StatusCode::OK, "{radar}");
    assert_eq!(radar["count"], 1, "{radar}");
    assert_eq!(radar["edges"][0]["edge_id"], edge_overdue, "{radar}");
    let (status, all) = h.get_json("/api/commitments?overdue=0").await;
    assert_eq!(status, StatusCode::OK, "{all}");
    assert_eq!(all["count"], 2, "{all}");
}

/// R4 Q-R4-05 (b): the MCP summary counts
/// `mcp.read.*` / `mcp.write.*` events in the last
/// 24 hours and reports the latest write's suffix
/// and time; an empty store reports zeros and nulls.
#[tokio::test]
async fn r4_mcp_summary_counts_events() {
    let h = Harness::serve().await;
    let (status, empty) = h.get_json("/api/mcp/summary").await;
    assert_eq!(status, StatusCode::OK, "{empty}");
    assert_eq!(empty["reads_24h"], 0, "{empty}");
    assert_eq!(empty["writes_24h"], 0, "{empty}");
    assert!(empty["last_write_status"].is_null(), "{empty}");
    assert!(empty["last_write_at"].is_null(), "{empty}");

    let now = sqlite_store::now_ms() as i64;
    let insert = |aggregate_id: &str, event_type: &str, created_ms: i64| {
        h.db()
            .execute(
                "INSERT INTO events (aggregate_kind, aggregate_id, seq, event_type, payload_json, created_ms, origin_device_id, schema_version) \
                 VALUES ('mcp', ?1, 1, ?2, '{}', ?3, 'test-device', 1)",
                rusqlite::params![aggregate_id, event_type, created_ms],
            )
            .unwrap();
    };
    insert("read-1", "mcp.read.succeeded", now);
    insert("write-1", "mcp.write.pending", now - 1_000);
    insert("write-2", "mcp.write.completed", now);
    // Outside the 24h window: must not count.
    insert("read-old", "mcp.read.failed", now - 25 * 3_600_000);
    insert("write-old", "mcp.write.failed", now - 25 * 3_600_000);

    let (status, summary) = h.get_json("/api/mcp/summary").await;
    assert_eq!(status, StatusCode::OK, "{summary}");
    assert_eq!(summary["reads_24h"], 1, "{summary}");
    assert_eq!(summary["writes_24h"], 2, "{summary}");
    assert_eq!(summary["last_write_status"], "completed", "{summary}");
    assert_eq!(summary["last_write_at"], now, "{summary}");

    // A newer failed write becomes the latest.
    insert("write-3", "mcp.write.failed", now + 5_000);
    let (status, summary) = h.get_json("/api/mcp/summary").await;
    assert_eq!(status, StatusCode::OK, "{summary}");
    assert_eq!(summary["writes_24h"], 3, "{summary}");
    assert_eq!(summary["last_write_status"], "failed", "{summary}");
    assert_eq!(summary["last_write_at"], now + 5_000, "{summary}");
}

#[tokio::test]
async fn r4_mcp_summary_reflects_rejected_approval() {
    let h = Harness::serve().await;
    let now = sqlite_store::now_ms() as i64;
    let mut conn = h.db();
    sqlite_store::upsert_approval(
        &mut conn,
        &mock_gateway::approval_store::ApprovalFileRecord {
            tool_call_id: "approval-mcp-rej-1".to_string(),
            tool: "memory.save".to_string(),
            status: "pending".to_string(),
            binding: None,
            consumed: false,
            operation_digest: Some("d1".to_string()),
            action_binding: None,
            effect_binding: None,
            message: Some("memory.save layer=user chars=10".to_string()),
            command: None,
            consumed_by_worker_session_id: None,
            version: None,
            supersedes_version: None,
        },
    )
    .unwrap();
    conn.execute(
        "INSERT INTO events (aggregate_kind, aggregate_id, seq, event_type, payload_json, created_ms, origin_device_id, schema_version) \
         VALUES ('mcp', 'write-rej-1', 1, 'mcp.write.pending', ?1, ?2, 'test-device', 1)",
        rusqlite::params![
            r#"{"approval_id":"approval-mcp-rej-1","status":"pending","tool":"memory_save"}"#,
            now
        ],
    )
    .unwrap();

    let (status, summary) = h.get_json("/api/mcp/summary").await;
    assert_eq!(status, StatusCode::OK, "{summary}");
    assert_eq!(summary["last_write_status"], "pending", "{summary}");

    let (status, decided) = h
        .post_json(
            "/approval/decide",
            json!({"tool_call_id": "approval-mcp-rej-1", "status": "rejected"}),
        )
        .await;
    assert_eq!(status, StatusCode::OK, "{decided}");

    let (status, summary) = h.get_json("/api/mcp/summary").await;
    assert_eq!(status, StatusCode::OK, "{summary}");
    assert_eq!(summary["last_write_status"], "rejected", "{summary}");
    assert!(
        summary["last_write_at"].as_i64().unwrap() >= now,
        "{summary}"
    );

    // A newer mcp.write.failed event with status="rejected" also maps to "rejected".
    conn.execute(
        "INSERT INTO events (aggregate_kind, aggregate_id, seq, event_type, payload_json, created_ms, origin_device_id, schema_version) \
         VALUES ('mcp', 'write-rej-2', 2, 'mcp.write.failed', ?1, ?2, 'test-device', 1)",
        rusqlite::params![
            r#"{"approval_id":"approval-mcp-rej-1","status":"rejected","error_code":"ERR_APPROVAL_REJECTED"}"#,
            now + 5_000
        ],
    )
    .unwrap();
    let (status, summary) = h.get_json("/api/mcp/summary").await;
    assert_eq!(status, StatusCode::OK, "{summary}");
    assert_eq!(summary["last_write_status"], "rejected", "{summary}");
    assert_eq!(summary["last_write_at"], now + 5_000, "{summary}");
}
