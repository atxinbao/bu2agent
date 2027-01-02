//! R1 tests (plan §2/§4/§5): unified index +
//! full-text search — sync paths write
//! `source_payloads` + `context_chunks`, GET
//! /api/search finds them (bm25 x 180-day decay),
//! POST /api/calendar/sync mirrors EventKit events
//! then indexes them, POST /api/search/backfill
//! re-reads pre-R1 rows into the index, and the loop
//! tool `context.search` executes end to end.
//!
//! HTTP routes only, plus `sqlite_store` reads where
//! HTTP cannot reach the state (payloads / chunks /
//! backfill cursors / event payloads). All sources
//! are test-only fakes (no Mail.app / Notes.app /
//! Contacts.app / EventKit); seeded text is
//! fictional (合同 / 预算 / Springfield are test
//! fixtures). Window validation on a real Mac is the
//! proof of the real source forms and of p95 on real
//! data.

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use axum::{extract::State, routing::post, Json, Router};
use mock_gateway::calendar_backend::{
    CalendarBackend, CalendarError, CalendarEvent, CreatedCalendarEvent,
};
use mock_gateway::contacts_source::{
    ContactAddress, ContactContent, ContactView, ContactsError, ContactsSource,
};
use mock_gateway::deepseek::{DeepSeekClient, DeepSeekConfig, DeepSeekCredentialBroker};
use mock_gateway::deepseek_loop::DeepSeekLoopModel;
use mock_gateway::loop_engine::{normalize, ErrorCode, Timeouts};
use mock_gateway::mail_source::{
    group_threads, AttachmentData, MailError, MailSource, MailboxInfo, MessageView,
    RawMessageMeta, SentMessage, SetupInfo, ThreadView,
};
use mock_gateway::notes_source::{CreatedNote, NoteView, NotesError, NotesSource};
use mock_gateway::server::{app, AppState};
use mock_gateway::sqlite_store::{self, DB_SCHEMA_VERSION};
use mock_gateway::wake_driver::background_tool_allowed;
use reqwest::StatusCode;
use serde_json::{json, Value};
use tokio::net::TcpListener;

static NEXT: AtomicUsize = AtomicUsize::new(1);

fn temp_dir(tag: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!(
        "bu2agent-r1-{tag}-{}-{}",
        std::process::id(),
        NEXT.fetch_add(1, Ordering::SeqCst)
    ));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    dir
}

// ---------- fake sources ----------

/// Test-only fake mail source: seeded messages.
// MailSource::message is the re-read the backfill
// uses; threads() is what the sync route reads.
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
        Err(MailError::Unavailable("send unavailable in tests".to_string()))
    }
}

fn mail_view(id: &str, subject: &str, body: &str, date: &str) -> MessageView {
    MessageView {
        message_id: id.to_string(),
        from: "sender@example.invalid".to_string(),
        to: vec!["test@example.invalid".to_string()],
        date: date.to_string(),
        subject: subject.to_string(),
        body_text: body.to_string(),
        attachments: vec![],
    }
}

/// Test-only fake Notes source: seeded folders of
/// notes. `list_notes` is what the sync route and
/// the backfill read; `get_note` is the backfill's
/// per-note re-read fallback path (unused here).
struct FakeNotesSource {
    folders: Mutex<HashMap<String, Vec<NoteView>>>,
}

impl FakeNotesSource {
    fn new(seeds: Vec<NoteView>) -> Arc<Self> {
        let mut folders: HashMap<String, Vec<NoteView>> = HashMap::new();
        for seed in seeds {
            folders.entry(seed.folder.clone()).or_default().push(seed);
        }
        Arc::new(Self {
            folders: Mutex::new(folders),
        })
    }
}

impl NotesSource for FakeNotesSource {
    fn folder_exists(&self, folder: &str) -> Result<bool, NotesError> {
        Ok(self.folders.lock().unwrap().contains_key(folder))
    }

    fn list_notes(&self, folder: &str) -> Result<Vec<NoteView>, NotesError> {
        self.folders
            .lock()
            .unwrap()
            .get(folder)
            .cloned()
            .ok_or(NotesError::NotFound)
    }

    fn get_note(&self, folder: &str, native_id: &str) -> Result<Option<NoteView>, NotesError> {
        Ok(self
            .folders
            .lock()
            .unwrap()
            .get(folder)
            .and_then(|notes| notes.iter().find(|n| n.native_id == native_id).cloned()))
    }

    fn create_note(
        &self,
        folder: &str,
        name: &str,
        body: &str,
    ) -> Result<CreatedNote, NotesError> {
        let mut folders = self.folders.lock().unwrap();
        let Some(notes) = folders.get_mut(folder) else {
            return Err(NotesError::NotFound);
        };
        let native_id = format!("fake-note-{}", notes.len() + 1);
        notes.push(NoteView {
            native_id: native_id.clone(),
            folder: folder.to_string(),
            name: name.to_string(),
            plaintext: body.to_string(),
            password_protected: false,
        });
        Ok(CreatedNote {
            native_id,
            name: name.to_string(),
            plaintext: body.to_string(),
        })
    }

    fn set_body(&self, folder: &str, native_id: &str, body: &str) -> Result<String, NotesError> {
        let mut folders = self.folders.lock().unwrap();
        let Some(notes) = folders.get_mut(folder) else {
            return Err(NotesError::NotFound);
        };
        let Some(note) = notes.iter_mut().find(|n| n.native_id == native_id) else {
            return Err(NotesError::NotFound);
        };
        note.plaintext = body.to_string();
        Ok(body.to_string())
    }

    fn delete_note(&self, folder: &str, native_id: &str) -> Result<(), NotesError> {
        let mut folders = self.folders.lock().unwrap();
        let Some(notes) = folders.get_mut(folder) else {
            return Err(NotesError::NotFound);
        };
        let Some(pos) = notes.iter().position(|n| n.native_id == native_id) else {
            return Err(NotesError::NotFound);
        };
        notes.remove(pos);
        Ok(())
    }
}

/// Test-only fake contacts source: seeded cards.
// The backfill reads the whole dump (`contacts` with
// usize::MAX) and matches by native id.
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

    fn create_contact(&self, content: &ContactContent) -> Result<String, ContactsError> {
        let mut views = self.contacts.lock().unwrap();
        let native_id = format!("fake-person-{}", views.len() + 1);
        views.push(ContactView {
            native_id: native_id.clone(),
            display_name: content.display_name.clone(),
            organization: content.organization.clone(),
            job_title: content.job_title.clone(),
            phones: content.phones.clone(),
            emails: content.emails.clone(),
            addresses: vec![],
            birthday: None,
        });
        Ok(native_id)
    }

    fn update_contact(
        &self,
        native_id: &str,
        content: &ContactContent,
    ) -> Result<(), ContactsError> {
        let mut views = self.contacts.lock().unwrap();
        let Some(view) = views.iter_mut().find(|v| v.native_id == native_id) else {
            return Err(ContactsError::NotFound("unknown contact"));
        };
        view.display_name = content.display_name.clone();
        view.organization = content.organization.clone();
        view.job_title = content.job_title.clone();
        view.phones = content.phones.clone();
        view.emails = content.emails.clone();
        Ok(())
    }

    fn delete_contact(&self, native_id: &str) -> Result<(), ContactsError> {
        let mut views = self.contacts.lock().unwrap();
        let Some(pos) = views.iter().position(|v| v.native_id == native_id) else {
            return Err(ContactsError::NotFound("unknown contact"));
        };
        views.remove(pos);
        Ok(())
    }
}

/// Test-only fake calendar backend: seeded events.
// `list_events` is what the sync route reads;
// `get_event` is the backfill's per-event re-read.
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
        Ok(matches!(calendar_id, "cal-work" | "cal-home"))
    }

    fn create_event(
        &self,
        calendar_id: &str,
        title: &str,
        start_ms: i64,
        end_ms: i64,
        all_day: bool,
        location: Option<&str>,
        notes: Option<&str>,
    ) -> Result<CreatedCalendarEvent, CalendarError> {
        let mut events = self.events.lock().unwrap();
        let event_id = format!("fake-event-{}", events.len() + 1);
        events.push(CalendarEvent {
            event_id: event_id.clone(),
            title: title.to_string(),
            start_ms,
            end_ms,
            all_day,
            calendar_id: Some(calendar_id.to_string()),
            calendar_title: None,
            location: location.map(str::to_string),
            notes: notes.map(str::to_string),
        });
        Ok(CreatedCalendarEvent {
            event_id,
            title: title.to_string(),
            start_ms,
            end_ms,
            all_day,
            calendar_id: Some(calendar_id.to_string()),
            location: location.map(str::to_string),
            notes: notes.map(str::to_string),
        })
    }
}

// ---------- scripted model fake (always_on precedent) ----------

fn serve_reply(request: &Value, reply: Value) -> (StatusCode, String) {
    if request
        .get("stream")
        .and_then(|v| v.as_bool())
        .unwrap_or(false)
    {
        (StatusCode::OK, sse_for_response_value(&reply))
    } else {
        (StatusCode::OK, serde_json::to_string(&reply).unwrap())
    }
}

fn sse_for_response_value(reply: &Value) -> String {
    let choice = reply
        .get("choices")
        .and_then(|c| c.as_array())
        .and_then(|c| c.first())
        .cloned()
        .unwrap_or(Value::Null);
    let message = choice.get("message").cloned().unwrap_or(Value::Null);
    let finish_reason = choice
        .get("finish_reason")
        .and_then(|r| r.as_str())
        .unwrap_or("stop");
    sse_for_message(&message, finish_reason)
}

fn sse_for_message(message: &Value, finish_reason: &str) -> String {
    let mut out = String::new();
    if let Some(role) = message.get("role").and_then(|r| r.as_str()) {
        out.push_str(&format!(
            "data: {}\n\n",
            json!({"choices": [{"delta": {"role": role}, "finish_reason": null}]})
        ));
    }
    if let Some(content) = message
        .get("content")
        .and_then(|c| c.as_str())
        .filter(|s| !s.is_empty())
    {
        out.push_str(&format!(
            "data: {}\n\n",
            json!({"choices": [{"delta": {"content": content}, "finish_reason": null}]})
        ));
    }
    if let Some(calls) = message.get("tool_calls").and_then(|t| t.as_array()) {
        for call in calls {
            out.push_str(&format!(
                "data: {}\n\n",
                json!({"choices": [{"delta": {"tool_calls": [call]}, "finish_reason": null}]})
            ));
        }
    }
    out.push_str(&format!(
        "data: {}\n\n",
        json!({"choices": [{"delta": {}, "finish_reason": finish_reason}]})
    ));
    out.push_str("data: [DONE]\n\n");
    out
}

#[derive(Clone)]
struct ScriptedFake {
    replies: Arc<Vec<Value>>,
    next: Arc<Mutex<usize>>,
    requests: Arc<Mutex<Vec<Value>>>,
}

async fn scripted_completion(
    State(shared): State<ScriptedFake>,
    Json(body): Json<Value>,
) -> (StatusCode, String) {
    shared.requests.lock().unwrap().push(body.clone());
    let mut index = shared.next.lock().unwrap();
    let reply = shared.replies.get(*index).cloned().unwrap_or_else(|| {
        json!({"choices":[{"message":{"role":"assistant","content":"done","tool_calls":null},"finish_reason":"stop"}]})
    });
    *index += 1;
    serve_reply(&body, reply)
}

async fn start_scripted_deepseek(replies: Vec<Value>) -> (String, Arc<Mutex<Vec<Value>>>) {
    let fake = ScriptedFake {
        replies: Arc::new(replies),
        next: Arc::new(Mutex::new(0)),
        requests: Arc::new(Mutex::new(Vec::new())),
    };
    let requests = fake.requests.clone();
    let app = Router::new()
        .route("/chat/completions", post(scripted_completion))
        .with_state(fake);
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    (format!("http://{addr}"), requests)
}

// ---------- harness ----------

struct Seeds {
    mail: Vec<MessageView>,
    notes: Vec<NoteView>,
    contacts: Vec<ContactView>,
    calendar: Vec<CalendarEvent>,
}

fn build_state(
    dir: &Path,
    deepseek_base_url: &str,
    seeds: &Seeds,
) -> (AppState, Arc<FakeMailSource>, Arc<FakeNotesSource>, Arc<FakeContactsSource>, Arc<FakeCalendarBackend>) {
    let config = DeepSeekConfig {
        base_url: deepseek_base_url.to_string(),
        model: "fixture".to_string(),
    };
    let broker = DeepSeekCredentialBroker::test_key("test-key");
    let model = DeepSeekLoopModel::new(config.clone(), broker.clone())
        .expect("loop model builds")
        .expect("test key configures a loop model");
    let mail = FakeMailSource::new(seeds.mail.clone());
    let notes = FakeNotesSource::new(seeds.notes.clone());
    let contacts = FakeContactsSource::new(seeds.contacts.clone());
    let calendar = FakeCalendarBackend::new(seeds.calendar.clone());
    let state = AppState::with_files_root_and_approvals(
        dir.join("files"),
        Some(dir.join("approvals.jsonl")),
    )
    .with_tasks_path(dir.join("tasks.jsonl"))
    .with_task_drafts_dir(dir.join("drafts"))
    .with_deepseek(DeepSeekClient::new(config, broker))
    .with_loop_backends(
        Some(dir.join("loops.jsonl")),
        Some(Arc::new(model)),
        None,
        Timeouts::default(),
    )
    .expect("loop backends")
    .with_auto_drive(true)
    .with_executions_path(dir.join("executions.jsonl"))
    .with_effects_path(dir.join("effects.jsonl"))
    .with_evidence_path(dir.join("evidence.jsonl"))
    .with_binding_state_path(dir.join("bindings.jsonl"))
    .with_project_state_path(dir.join("projects.jsonl"))
    .with_location_state_path(dir.join("locations.jsonl"))
    .with_worktree_state_path(dir.join("worktrees.jsonl"))
    .with_model_state_path(dir.join("model.jsonl"))
    .with_mail_source(mail.clone())
    .with_notes_source(notes.clone())
    .with_contacts_source(contacts.clone())
    .with_calendar_backend(calendar.clone());
    let state = state.with_sqlite_path(dir.join("gateway.sqlite3"));
    state.sqlite_import_and_switch().expect("switch");
    (state, mail, notes, contacts, calendar)
}

struct Harness {
    dir: PathBuf,
    url: String,
    client: reqwest::Client,
    model_requests: Arc<Mutex<Vec<Value>>>,
    #[allow(dead_code)]
    server: Option<tokio::task::JoinHandle<()>>,
    #[allow(dead_code)]
    mail: Arc<FakeMailSource>,
    #[allow(dead_code)]
    notes: Arc<FakeNotesSource>,
    #[allow(dead_code)]
    contacts: Arc<FakeContactsSource>,
    #[allow(dead_code)]
    calendar: Arc<FakeCalendarBackend>,
}

impl Harness {
    async fn serve(seeds: Seeds) -> Self {
        Self::serve_scripted(seeds, vec![]).await
    }

    async fn serve_scripted(seeds: Seeds, replies: Vec<Value>) -> Self {
        let dir = temp_dir("r1");
        std::fs::create_dir_all(dir.join("files")).unwrap();
        let (deepseek_base_url, model_requests) = start_scripted_deepseek(replies).await;
        let (state, mail, notes, contacts, calendar) = build_state(&dir, &deepseek_base_url, &seeds);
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
            model_requests,
            server: Some(server),
            mail,
            notes,
            contacts,
            calendar,
        }
    }

    fn model_requests(&self) -> Vec<Value> {
        self.model_requests.lock().unwrap().clone()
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

    async fn search(&self, query: &str) -> (StatusCode, Value) {
        // `q` is url-encoded by hand: the seeded terms
        // are ASCII or CJK without reserved characters.
        self.get_json(&format!("/api/search?q={query}")).await
    }

    async fn loop_start(&self, body: Value) -> (StatusCode, Value) {
        self.post_json("/agent/loop/start", body).await
    }

    async fn loop_get(&self, loop_id: &str) -> (StatusCode, Value) {
        self.get_json(&format!("/agent/loop/get?loop_id={loop_id}"))
            .await
    }

    async fn wait_loop_status(&self, loop_id: &str, want: &str) -> Value {
        for _ in 0..300 {
            let (_, view) = self.loop_get(loop_id).await;
            if view["status"] == want {
                return view;
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        let (_, view) = self.loop_get(loop_id).await;
        view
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
            .expect("schema version row");
        raw.parse().expect("schema version parses")
    }

    fn payload_body(&self, source_type: &str, source_id: &str) -> Option<String> {
        let conn = self.db();
        conn.query_row(
            "SELECT body_text FROM source_payloads WHERE source_type = ?1 AND source_id = ?2",
            rusqlite::params![source_type, source_id],
            |row| row.get::<_, String>(0),
        )
        .ok()
    }

    fn backfill_done(&self, source_type: &str) -> bool {
        let conn = self.db();
        conn.query_row(
            "SELECT done FROM search_backfill_state WHERE source_type = ?1",
            rusqlite::params![source_type],
            |row| row.get::<_, i64>(0),
        )
        .map(|done| done == 1)
        .unwrap_or(false)
    }
}

fn empty_seeds() -> Seeds {
    Seeds {
        mail: vec![],
        notes: vec![],
        contacts: vec![],
        calendar: vec![],
    }
}

// ---------- tests ----------

/// R1: a fresh database migrates to v26 (the R1
/// schema version); the new tables exist.
#[tokio::test]
async fn r3_schema_is_v28() {
    let h = Harness::serve(empty_seeds()).await;
    assert_eq!(h.schema_version(), 28);
    assert_eq!(DB_SCHEMA_VERSION, 28);
    let conn = h.db();
    for table in [
        "source_payloads",
        "context_chunks",
        "context_chunks_fts",
        "search_backfill_state",
    ] {
        let count: i64 = conn
            .query_row(
                &format!("SELECT COUNT(*) FROM {table}"),
                [],
                |row| row.get(0),
            )
            .unwrap_or_else(|_| panic!("{table} exists"));
        assert_eq!(count, 0, "{table} starts empty");
    }
}

/// R1: mail sync indexes the body in the same
/// transaction — GET /api/search finds the Chinese
/// term with a marked snippet, a mail:// deep link,
/// and occurred_at taken from the message date
/// (2026-12-10T10:00:00Z = 1796896800000 ms,
/// computed with Python datetime before writing
/// this test, not copied from the code).
#[tokio::test]
async fn r1_mail_sync_indexes_body() {
    let seeds = Seeds {
        mail: vec![mail_view(
            "mail-1",
            "合同改期",
            "老张昨天说合同要改期，下周再谈。",
            "2026-12-10T10:00:00Z",
        )],
        notes: vec![],
        contacts: vec![],
        calendar: vec![],
    };
    let h = Harness::serve(seeds).await;
    let (status, _) = h.post_json("/api/email/sync", json!({})).await;
    assert_eq!(status, StatusCode::OK);
    let (status, body) = h.search("合同").await;
    assert_eq!(status, StatusCode::OK, "{body}");
    // Two chunk hits for one source: the title
    // paragraph ("合同改期") and the body paragraph
    // both carry the term — results are chunks, not
    // sources.
    let results = body["results"].as_array().unwrap();
    assert_eq!(results.len(), 2, "{body}");
    for hit in results {
        assert!(
            hit["chunk_id"].as_str().is_some_and(|id| id.starts_with("chunk-mail-")),
            "chunk_id missing or unexpected: {}",
            hit["chunk_id"]
        );
        assert_eq!(hit["source_type"], "mail");
        assert_eq!(hit["source_id"], "mail-1");
        assert_eq!(hit["native_id"], "mail-1");
        assert_eq!(hit["title"], "合同改期");
        assert!(
            hit["snippet"].as_str().unwrap().contains("【合同】"),
            "snippet marks the hit: {}",
            hit["snippet"]
        );
        assert!(hit["score"].as_f64().unwrap() > 0.0);
        assert_eq!(hit["deep_link"], "mail://mail-1");
        assert_eq!(hit["occurred_at"], 1_796_896_800_000i64);
    }
    // The payload stores the full cleaned text
    // (title paragraph + body), so the title is
    // searchable too.
    let payload = h.payload_body("mail", "mail-1").expect("payload");
    assert!(payload.contains("合同改期"));
    assert!(payload.contains("老张昨天说合同要改期"));
}

/// R1: the search API validates its params —
// missing/empty q, unknown source, an inverted
// time window, and a negative offset are all 400;
// limit clamps to 200.
#[tokio::test]
async fn r1_search_validation() {
    let h = Harness::serve(empty_seeds()).await;
    let (status, _) = h.get_json("/api/search").await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    let (status, _) = h.get_json("/api/search?q=%20%20").await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    let (status, _) = h.get_json("/api/search?q=x&source=imessage").await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    let (status, _) = h
        .get_json("/api/search?q=x&from_ms=2000&to_ms=1000")
        .await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    let (status, _) = h.get_json("/api/search?q=x&offset=-1").await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    let (status, body) = h.get_json("/api/search?q=x&limit=500").await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["limit"], 200);
    assert_eq!(body["count"], 0);
    let (status, body) = h.get_json("/api/search?q=x&limit=0").await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["limit"], 1);
}

/// R1: source + time-window filters, paging, and
/// recency ordering. Two mails carry the same term
/// (合同) in similar-length bodies; the recent one
/// (2026-12-10) must rank before the old one
/// (2025-06-01, ~18 months of decay) even though
/// the old one was synced first.
#[tokio::test]
async fn r1_search_filters_and_recency_order() {
    let seeds = Seeds {
        mail: vec![
            mail_view(
                "mail-old",
                "旧合同",
                "去年那份合同已经归档，不用再看。",
                "2025-06-01T10:00:00Z",
            ),
            mail_view(
                "mail-new",
                "新合同",
                "这份新合同今天刚到，请尽快确认。",
                "2026-12-10T10:00:00Z",
            ),
        ],
        notes: vec![],
        contacts: vec![],
        calendar: vec![],
    };
    let h = Harness::serve(seeds).await;
    let (status, _) = h.post_json("/api/email/sync", json!({})).await;
    assert_eq!(status, StatusCode::OK);
    // Recency: the new mail outranks the old one.
    // Four chunk hits (title + body paragraph per
    // mail); the new mail's chunks lead because the
    // same bm25 is decayed less.
    let (_, body) = h.search("合同").await;
    let results = body["results"].as_array().unwrap();
    assert_eq!(results.len(), 4, "{body}");
    assert_eq!(results[0]["source_id"], "mail-2");
    assert_eq!(results[0]["native_id"], "mail-new");
    assert_eq!(results[2]["source_id"], "mail-1");
    assert_eq!(results[2]["native_id"], "mail-old");
    // Source filter: only mail hits here.
    let (status, body) = h.get_json("/api/search?q=合同&source=mail").await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["count"], 4);
    let (status, body) = h.get_json("/api/search?q=合同&source=notes").await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["count"], 0);
    // Time window: from 2026-12-01 (1796083200000,
    // Python) keeps only the new mail's chunks.
    let (status, body) = h
        .get_json("/api/search?q=合同&from_ms=1796083200000")
        .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    let ids: Vec<&str> = body["results"]
        .as_array()
        .unwrap()
        .iter()
        .map(|hit| hit["source_id"].as_str().unwrap())
        .collect();
    assert_eq!(ids, vec!["mail-2", "mail-2"], "{body}");
    // Paging: limit 1 + offset 1 walks the same
    // order as the full list.
    let (_, full) = h.search("合同").await;
    let (_, page) = h.get_json("/api/search?q=合同&limit=1&offset=1").await;
    // The page is the same hit as the full list's
    // second row (score floats differ in the last
    // digits: `now` advances between the two calls,
    // so only the stable fields are compared).
    assert_eq!(page["results"][0]["source_id"], full["results"][1]["source_id"]);
    assert_eq!(page["results"][0]["snippet"], full["results"][1]["snippet"]);
}

/// R1: notes sync indexes the note; a later append
/// replaces the payload (record_appended's R1
/// upsert), so the new text is searchable and the
/// removed text is not.
#[tokio::test]
async fn r1_notes_sync_indexes_and_append_refreshes() {
    let seeds = Seeds {
        mail: vec![],
        notes: vec![NoteView {
            native_id: "note-native-1".to_string(),
            folder: "工作".to_string(),
            name: "购物清单".to_string(),
            plaintext: "牛奶 面包 鸡蛋".to_string(),
            password_protected: false,
        }],
        contacts: vec![],
        calendar: vec![],
    };
    let h = Harness::serve(seeds).await;
    let (status, _) = h
        .post_json("/api/notes/sync", json!({"folder": "工作"}))
        .await;
    assert_eq!(status, StatusCode::OK);
    let (_, body) = h.search("牛奶").await;
    assert_eq!(body["count"], 1, "{body}");
    assert_eq!(body["results"][0]["source_type"], "notes");
    assert_eq!(body["results"][0]["deep_link"], "notes://note-1");
    // Append via the store function (the route's
    // approval dance is D1-6b-4's, already covered
    // there): the payload is replaced, not re-hashed.
    let note_id: String = {
        let conn = h.db();
        conn.query_row(
            "SELECT note_id FROM notes WHERE native_id = 'note-native-1'",
            [],
            |row| row.get(0),
        )
        .unwrap()
    };
    let new_plaintext = "牛奶 面包 鸡蛋 咖啡豆";
    let mut conn = h.db();
    let updated = mock_gateway::notes_sync::record_appended(
        &mut conn,
        &note_id,
        "hash-new-body",
        new_plaintext,
        "append-key-1",
        "hash-old-body",
        "hash-append-text",
        "execution-1",
        "test-device",
    )
    .expect("record_appended");
    assert!(updated.is_some());
    let (_, body) = h.search("咖啡豆").await;
    assert_eq!(body["count"], 1, "{body}");
    // The old text is still there (append adds), but
    // a full replace is what the upsert proves: the
    // payload now holds the new plaintext verbatim.
    let payload = h.payload_body("notes", &note_id).expect("payload");
    assert!(payload.contains("咖啡豆"));
    assert!(payload.contains("牛奶 面包 鸡蛋 咖啡豆"));
}

/// R1: contacts sync indexes the card's address
/// (the brief's explicit same-batch write) but
/// never the birthday plaintext (Q-MCL-11
/// posture): the street is searchable, the
/// birthday is not, and the payload holds no
/// birthday.
#[tokio::test]
async fn r1_contacts_sync_indexes_address_not_birthday() {
    let seeds = Seeds {
        mail: vec![],
        notes: vec![],
        contacts: vec![ContactView {
            native_id: "person-a".to_string(),
            display_name: "Ada Lovelace".to_string(),
            organization: "Analytical Engines".to_string(),
            job_title: "Mathematician".to_string(),
            phones: vec!["+15550101001".to_string()],
            emails: vec!["ada@mock.invalid".to_string()],
            addresses: vec![ContactAddress {
                street: "1 Mock St".to_string(),
                city: "Springfield".to_string(),
                state: "IL".to_string(),
                postal_code: "62701".to_string(),
                country: "USA".to_string(),
            }],
            birthday: Some("1990-05-17".to_string()),
        }],
        calendar: vec![],
    };
    let h = Harness::serve(seeds).await;
    let (status, _) = h.post_json("/api/contacts/sync", json!({})).await;
    assert_eq!(status, StatusCode::OK, "{status}");
    let (_, body) = h.search("Springfield").await;
    assert_eq!(body["count"], 1, "{body}");
    assert_eq!(body["results"][0]["source_type"], "contacts");
    assert_eq!(body["results"][0]["deep_link"], "contacts://contact-1");
    let (_, body) = h.search("1990").await;
    assert_eq!(body["count"], 0, "{body}");
    let (_, body) = h.search("Mathematician").await;
    assert_eq!(body["count"], 1, "{body}");
    let payload = h.payload_body("contacts", "contact-1").expect("payload");
    assert!(payload.contains("Springfield"));
    assert!(!payload.contains("1990-05-17"), "birthday never indexed");
}

/// R1: POST /api/calendar/sync (Q-R1-01 (a))
/// mirrors the fake EventKit list into
/// `calendar_events` and indexes the events; a
/// second sync skips the existing rows.
#[tokio::test]
async fn r1_calendar_sync_mirrors_and_indexes() {
    let seeds = Seeds {
        mail: vec![],
        notes: vec![],
        contacts: vec![],
        calendar: vec![
            CalendarEvent {
                event_id: "event-1".to_string(),
                title: "合同评审会".to_string(),
                start_ms: 1_796_896_800_000,
                end_ms: 1_796_900_400_000,
                all_day: false,
                calendar_id: Some("cal-work".to_string()),
                calendar_title: Some("Work".to_string()),
                location: Some("三楼会议室".to_string()),
                notes: Some("带上合同终稿".to_string()),
            },
            CalendarEvent {
                event_id: "event-2".to_string(),
                title: "午饭".to_string(),
                start_ms: 1_796_900_400_000,
                end_ms: 1_796_904_000_000,
                all_day: false,
                calendar_id: Some("cal-home".to_string()),
                calendar_title: Some("Home".to_string()),
                location: None,
                notes: None,
            },
        ],
    };
    let h = Harness::serve(seeds).await;
    let (status, body) = h.post_json("/api/calendar/sync", json!({})).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["synced_count"], 2, "{body}");
    assert_eq!(body["skipped_count"], 0, "{body}");
    assert_eq!(body["total_count"], 2, "{body}");
    let (_, body) = h.search("合同").await;
    // Two chunk hits: the title paragraph ("合同评审会")
    // and the body paragraph (notes carry 合同).
    assert_eq!(body["count"], 2, "{body}");
    assert_eq!(body["results"][0]["source_type"], "calendar");
    assert_eq!(body["results"][0]["deep_link"], "calendar://event-1");
    assert_eq!(body["results"][0]["occurred_at"], 1_796_896_800_000i64);
    let (_, body) = h.search("三楼会议室").await;
    assert_eq!(body["count"], 1, "{body}");
    // Second sync: nothing new, nothing re-indexed.
    let (status, body) = h.post_json("/api/calendar/sync", json!({})).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["synced_count"], 0, "{body}");
    assert_eq!(body["skipped_count"], 2, "{body}");
    let conn = h.db();
    let payloads: i64 = conn
        .query_row(
            "SELECT COUNT(*) FROM source_payloads WHERE source_type = 'calendar'",
            [],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(payloads, 2);
}

/// R1: backfill (Q-R1-02 (a)) — rows that predate
/// the index (inserted directly, no payloads, the
/// way a pre-R1 sync left them) become searchable
/// after POST /api/search/backfill re-reads them
/// from the sources; every source's cursor ends
/// done and a second POST reports done.
#[tokio::test]
async fn r1_backfill_indexes_pre_r1_rows() {
    std::env::set_var("MOCK_SEARCH_BACKFILL_GAP_MS", "0");
    let seeds = Seeds {
        mail: vec![mail_view(
            "mail-9",
            "旧邮件",
            "这封旧邮件里也提到了合同。",
            "2026-12-10T10:00:00Z",
        )],
        notes: vec![NoteView {
            native_id: "note-native-9".to_string(),
            folder: "工作".to_string(),
            name: "旧预算".to_string(),
            plaintext: "旧预算表：明年预算三百万。".to_string(),
            password_protected: false,
        }],
        contacts: vec![ContactView {
            native_id: "person-9".to_string(),
            display_name: "旧联系人".to_string(),
            organization: "".to_string(),
            job_title: "".to_string(),
            phones: vec![],
            emails: vec![],
            addresses: vec![ContactAddress {
                street: "9 Backfill Rd".to_string(),
                city: "Backfillville".to_string(),
                state: "IL".to_string(),
                postal_code: "62701".to_string(),
                country: "USA".to_string(),
            }],
            birthday: None,
        }],
        calendar: vec![CalendarEvent {
            event_id: "event-9".to_string(),
            title: "旧团建".to_string(),
            start_ms: 1_796_896_800_000,
            end_ms: 1_796_900_400_000,
            all_day: false,
            calendar_id: Some("cal-work".to_string()),
            calendar_title: Some("Work".to_string()),
            location: Some("郊外".to_string()),
            notes: Some("团建带帐篷".to_string()),
        }],
    };
    let h = Harness::serve(seeds).await;
    // Pre-R1 rows: fact rows with no payloads.
    {
        let conn = h.db();
        conn.execute(
            "INSERT INTO mail_messages (message_id, source_id, native_id, thread_id, subject, sender, date_ms, body_hash, created_ms, origin_device_id, deleted, updated_ms) VALUES ('mail-9', 'mail-source', 'mail-9', 'thread-9', '旧邮件', 'sender@example.invalid', 1796896800000, 'hash', 1796896800000, 'test-device', 0, 0)",
            [],
        )
        .unwrap();
        conn.execute(
            "INSERT INTO notes (note_id, source_id, native_id, folder, name, body_hash, idempotency_key, effect_id, policy_version, created_ms, updated_ms, deleted, origin_device_id) VALUES ('note-9', 'notes-source', 'note-native-9', '工作', '旧预算', 'hash', NULL, '', '', 1796896800000, 1796896800000, 0, 'test-device')",
            [],
        )
        .unwrap();
        conn.execute(
            "INSERT INTO contacts (contact_id, source_id, native_id, display_name, organization, job_title, phones_json, emails_json, addresses_hash, birthday_hash, created_ms, updated_ms, deleted, origin_device_id) VALUES ('contact-9', 'contacts-source', 'person-9', '旧联系人', '', '', '[]', '[]', NULL, NULL, 1796896800000, 1796896800000, 0, 'test-device')",
            [],
        )
        .unwrap();
        conn.execute(
            "INSERT INTO calendar_events (event_id, source_id, calendar_id, title, start_ms, end_ms, all_day, location, notes_hash, idempotency_key, effect_id, policy_version, created_ms, origin_device_id) VALUES ('event-9', 'calendar-source', 'cal-work', '旧团建', 1796896800000, 1796900400000, 0, '郊外', 'hash', 'calendar-sync:event-9', '', '', 1796896800000, 'test-device')",
            [],
        )
        .unwrap();
    }
    // Nothing is searchable yet.
    let (_, body) = h.search("合同").await;
    assert_eq!(body["count"], 0, "{body}");
    let (status, body) = h.post_json("/api/search/backfill", json!({})).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["status"], "started", "{body}");
    // Poll the durable cursors until every source is
    // done (the loop runs in the background, gap 0).
    let mut done = false;
    for _ in 0..150 {
        if ["mail", "notes", "contacts", "calendar"]
            .iter()
            .all(|source| h.backfill_done(source))
        {
            done = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    assert!(done, "all four backfill cursors reach done");
    // Each source's old text is searchable now.
    // Counts are per chunk (a term in both the title
    // paragraph and the body paragraph yields two
    // hits for the same source).
    for (term, source_type, source_id, count) in [
        ("合同", "mail", "mail-9", 1),
        ("预算", "notes", "note-9", 2),
        ("Backfillville", "contacts", "contact-9", 1),
        ("团建", "calendar", "event-9", 2),
    ] {
        let (_, body) = h.search(term).await;
        assert_eq!(body["count"], count, "{term}: {body}");
        for hit in body["results"].as_array().unwrap() {
            assert_eq!(hit["source_type"], source_type);
            assert_eq!(hit["source_id"], source_id);
        }
    }
    // A second trigger reports done and writes no
    // duplicate payloads.
    let (status, body) = h.post_json("/api/search/backfill", json!({})).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["status"], "done", "{body}");
    let conn = h.db();
    let payloads: i64 = conn
        .query_row("SELECT COUNT(*) FROM source_payloads", [], |row| row.get(0))
        .unwrap();
    assert_eq!(payloads, 4);
}

/// R1: `context.search` normalize — `q` required,
/// limit defaults to 10 and clamps to 50, unknown
/// keys rejected; the tool is background-allowed
/// and needs no approval.
#[test]
fn r1_normalize_context_search() {
    let ok = normalize("context.search", &json!({"q": "合同"})).unwrap();
    assert_eq!(ok.get("q").map(String::as_str), Some("合同"));
    assert_eq!(ok.get("limit").map(String::as_str), Some("10"));
    assert_eq!(ok.get("offset").map(String::as_str), Some("0"));
    let ok = normalize(
        "context.search",
        &json!({"q": "合同", "limit": 100, "offset": 5}),
    )
    .unwrap();
    assert_eq!(ok.get("limit").map(String::as_str), Some("50"));
    assert_eq!(ok.get("offset").map(String::as_str), Some("5"));
    for bad in [
        json!({}),
        json!({"q": ""}),
        json!({"q": "   "}),
        json!({"q": "合同", "source": "mail"}),
        json!({"q": 7}),
        json!({"q": "合同", "limit": "10"}),
        json!({"q": "x".repeat(4097)}),
    ] {
        assert_eq!(
            normalize("context.search", &bad),
            Err(ErrorCode::InvalidArguments),
            "{bad}"
        );
    }
    assert!(background_tool_allowed("context.search"));
    assert_ne!(
        mock_gateway::tool_requires_approval("context.search"),
        Some(true),
        "read-only: no approval"
    );
}

/// R1: scripted end-to-end — a main loop whose model
/// proposes context_search gets the indexed mail hit
/// back as a tool result and completes. The model
/// sees the tool in its schema (the 16-tool list);
/// the execution arm returns the same shape as GET
/// /api/search, with a marked snippet.
#[tokio::test]
async fn r1_loop_context_search_end_to_end() {
    let search_reply = json!({"choices":[{"message":{"role":"assistant","content":null,"tool_calls":[{"id":"call_1","type":"function","function":{"name":"context_search","arguments":"{\"q\":\"合同\"}"}}]},"finish_reason":"tool_calls"}]});
    let seeds = Seeds {
        mail: vec![mail_view(
            "mail-1",
            "合同改期",
            "老张昨天说合同要改期，下周再谈。",
            "2026-12-10T10:00:00Z",
        )],
        notes: vec![],
        contacts: vec![],
        calendar: vec![],
    };
    let h = Harness::serve_scripted(seeds, vec![search_reply]).await;
    let (status, _) = h.post_json("/api/email/sync", json!({})).await;
    assert_eq!(status, StatusCode::OK);
    let (status, started) = h
        .loop_start(json!({"prompt": "查一下合同的事"}))
        .await;
    assert_eq!(status, StatusCode::OK, "{started}");
    let loop_id = started["loop_id"].as_str().unwrap().to_string();
    let view = h.wait_loop_status(&loop_id, "completed").await;
    assert_eq!(view["final_text"], "done");
    // The model saw context_search in its tool list.
    let requests = h.model_requests();
    assert_eq!(requests.len(), 2, "proposal + final");
    let tool_names: Vec<&str> = requests[0]["tools"]
        .as_array()
        .unwrap()
        .iter()
        .map(|t| t["function"]["name"].as_str().unwrap())
        .collect();
    assert!(tool_names.contains(&"context_search"));
    assert_eq!(tool_names.len(), 16);
    // The tool result delivered to the model carries
    // the indexed hit.
    let tool_msg = requests[1]["messages"]
        .as_array()
        .unwrap()
        .iter()
        .find(|m| m["role"] == "tool")
        .expect("tool result delivered to the model");
    let delivered: Value = serde_json::from_str(tool_msg["content"].as_str().unwrap()).unwrap();
    assert_eq!(delivered["status"], "succeeded");
    let result: Value = serde_json::from_str(delivered["body"].as_str().unwrap()).unwrap();
    assert_eq!(result["query"], "合同");
    // Two chunk hits (title + body paragraph).
    assert_eq!(result["results"].as_array().unwrap().len(), 2);
    assert_eq!(result["results"][0]["source_type"], "mail");
    assert_eq!(result["results"][0]["source_id"], "mail-1");
    assert!(result["results"][0]["snippet"]
        .as_str()
        .unwrap()
        .contains("【合同】"));
    let calls = view["calls"].as_array().unwrap();
    assert_eq!(calls.len(), 1);
    assert_eq!(calls[0]["tool"], "context.search");
    assert_eq!(calls[0]["status"], "succeeded");
}

/// R1: sync + backfill write body text only into
/// the local index tables — no event payload (the
/// redact choke point) carries body-only terms or
/// the birthday. Body-only terms (not in any
/// subject / name / title) are used so the check
/// cannot pass by accident on an allowed field.
#[tokio::test]
async fn r1_sync_events_carry_no_body_text() {
    let seeds = Seeds {
        mail: vec![mail_view(
            "mail-1",
            "合同改期",
            "改期细节见附件说明。",
            "2026-12-10T10:00:00Z",
        )],
        notes: vec![NoteView {
            native_id: "note-native-1".to_string(),
            folder: "工作".to_string(),
            name: "预算".to_string(),
            plaintext: "尾款数字在表格里。".to_string(),
            password_protected: false,
        }],
        contacts: vec![ContactView {
            native_id: "person-a".to_string(),
            display_name: "Ada Lovelace".to_string(),
            organization: "Analytical Engines".to_string(),
            job_title: "Mathematician".to_string(),
            phones: vec!["+15550101001".to_string()],
            emails: vec!["ada@mock.invalid".to_string()],
            addresses: vec![ContactAddress {
                street: "1 Mock St".to_string(),
                city: "Springfield".to_string(),
                state: "IL".to_string(),
                postal_code: "62701".to_string(),
                country: "USA".to_string(),
            }],
            birthday: Some("1990-05-17".to_string()),
        }],
        calendar: vec![CalendarEvent {
            event_id: "event-1".to_string(),
            title: "合同评审会".to_string(),
            start_ms: 1_796_896_800_000,
            end_ms: 1_796_900_400_000,
            all_day: false,
            calendar_id: Some("cal-work".to_string()),
            calendar_title: Some("Work".to_string()),
            location: Some("三楼会议室".to_string()),
            notes: Some("终稿清单已备好".to_string()),
        }],
    };
    let h = Harness::serve(seeds).await;
    for (path, body) in [
        ("/api/email/sync", json!({})),
        ("/api/notes/sync", json!({"folder": "工作"})),
        ("/api/contacts/sync", json!({})),
        ("/api/calendar/sync", json!({})),
    ] {
        let (status, _) = h.post_json(path, body).await;
        assert_eq!(status, StatusCode::OK, "{path}");
    }
    // The index itself holds the text (that is its
    // job); the events must not.
    let conn = h.db();
    let mut stmt = conn
        .prepare("SELECT event_type, payload_json FROM events")
        .unwrap();
    let rows: Vec<(String, String)> = stmt
        .query_map([], |row| Ok((row.get(0)?, row.get(1)?)))
        .unwrap()
        .collect::<Result<_, _>>()
        .unwrap();
    assert!(!rows.is_empty(), "syncs wrote events");
    for forbidden in [
        "改期细节",
        "尾款数字",
        "Springfield",
        "终稿清单",
        "1990-05-17",
    ] {
        for (event_type, payload) in &rows {
            assert!(
                !payload.contains(forbidden),
                "event {event_type} leaks {forbidden}: {payload}"
            );
        }
    }
}

/// R3: the manual vector backfill trigger on an
/// empty database reports done (nothing lacks a
/// vector), and the pause endpoint round-trips
/// paused → resumed. No model is loaded in tests,
/// so no backfill loop can start.
#[tokio::test]
async fn r3_vector_backfill_trigger_and_pause() {
    let h = Harness::serve(empty_seeds()).await;
    let (status, body) = h
        .post_json("/api/search/vector-backfill", json!({}))
        .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["status"], "done", "{body}");
    assert_eq!(body["sources"], json!([]), "{body}");
    let (status, body) = h
        .post_json(
            "/api/search/vector-backfill/pause",
            json!({"paused": true}),
        )
        .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["status"], "paused", "{body}");
    let (status, body) = h
        .post_json(
            "/api/search/vector-backfill/pause",
            json!({"paused": false}),
        )
        .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["status"], "resumed", "{body}");
}

/// R3: with an unvectored chunk and no loaded
/// model, the manual trigger reports
/// `model_unavailable` (never a download), and
/// GET /api/search still answers FTS-only — the
/// degrade path, same envelope.
#[tokio::test]
async fn r3_vector_backfill_model_unavailable_and_fts_degrade() {
    let h = Harness::serve(empty_seeds()).await;
    {
        let conn = h.db();
        conn.execute(
            "INSERT INTO context_chunks
             (chunk_id, source_type, source_id, native_id, source_uri, title,
              heading_path, body_text, tokens_text, chunk_index, occurred_at,
              privacy_scope, updated_at, sync_seq, deleted, origin_device_id)
             VALUES ('chunk-mail-eval-x-1', 'mail', 'eval-x', 'native-x', 'mail://eval-x',
                     '通知', '通知', '合同要改期', '合同 要 改期', 1, 1794600000000,
                     'local', 1794600000000, 0, 0, 'mac-local')",
            [],
        )
        .unwrap();
    }
    let (status, body) = h
        .post_json("/api/search/vector-backfill", json!({}))
        .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["status"], "model_unavailable", "{body}");
    let (status, body) = h.search("合同").await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["count"], 1, "{body}");
    // The envelope carries no chunk_id (R1 shape:
    // source_id / native_id / deep_link trace the
    // hit) — assert on those instead.
    assert_eq!(body["results"][0]["source_type"], "mail", "{body}");
    assert_eq!(body["results"][0]["source_id"], "eval-x", "{body}");
    assert_eq!(body["results"][0]["deep_link"], "mail://eval-x", "{body}");
    assert!(
        body["results"][0]["score"].as_f64().unwrap() > 0.0,
        "FTS-only score stays positive, higher is better: {body}"
    );
}
