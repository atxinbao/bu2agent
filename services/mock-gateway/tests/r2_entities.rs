//! R2 tests (brief §2/§7): entity unification +
//! bitemporal fact edges — contacts + mail sender
//! unification, deterministic promise rules over
//! mail bodies, schedule edges from calendar sync
//! diffs, GET /api/entities + detail, and the
//! manual backfill trigger.
//!
//! HTTP routes only, plus `sqlite_store` reads where
//! HTTP cannot reach the state (edges / links /
//! identifiers). All sources are test-only fakes
//! (no Mail.app / Contacts.app / EventKit); seeded
//! text is fictional. Window validation on a real
//! Mac is the proof of the real source forms.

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
    ContactContent, ContactView, ContactsError, ContactsSource,
};
use mock_gateway::deepseek::{DeepSeekClient, DeepSeekConfig, DeepSeekCredentialBroker};
use mock_gateway::deepseek_loop::DeepSeekLoopModel;
use mock_gateway::loop_engine::Timeouts;
use mock_gateway::mail_source::{
    group_threads, AttachmentData, MailError, MailSource, MailboxInfo, MessageView,
    RawMessageMeta, SentMessage, SetupInfo, ThreadView,
};
use mock_gateway::notes_source::{CreatedNote, NoteView, NotesError, NotesSource};
use mock_gateway::server::{app, AppState};
use mock_gateway::sqlite_store::{self, DB_SCHEMA_VERSION};
use reqwest::StatusCode;
use serde_json::{json, Value};
use tokio::net::TcpListener;

static NEXT: AtomicUsize = AtomicUsize::new(1);

fn temp_dir(tag: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!(
        "bu2agent-r2-{tag}-{}-{}",
        std::process::id(),
        NEXT.fetch_add(1, Ordering::SeqCst)
    ));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    dir
}

// ---------- fake sources (the r1_search.rs fakes, trimmed) ----------

/// Test-only fake mail source: seeded messages.
// The mailbox address is the owner entity in R2
// (Deviation D-1: inbound promises point at the
// mailbox owner).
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

fn mail_view(id: &str, from: &str, subject: &str, body: &str, date: &str) -> MessageView {
    MessageView {
        message_id: id.to_string(),
        from: from.to_string(),
        to: vec!["test@example.invalid".to_string()],
        date: date.to_string(),
        subject: subject.to_string(),
        body_text: body.to_string(),
        attachments: vec![],
    }
}

/// Test-only fake Notes source: seeded folders of
/// notes (the harness wires it; R2 does not read
/// notes).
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

fn contact_view(
    native_id: &str,
    display_name: &str,
    phones: &[&str],
    emails: &[&str],
) -> ContactView {
    ContactView {
        native_id: native_id.to_string(),
        display_name: display_name.to_string(),
        organization: String::new(),
        job_title: String::new(),
        phones: phones.iter().map(|s| s.to_string()).collect(),
        emails: emails.iter().map(|s| s.to_string()).collect(),
        addresses: vec![],
        birthday: None,
    }
}

/// Test-only fake calendar backend: seeded events.
// `set_events` lets a test change the live window
// (a reschedule) between two syncs.
struct FakeCalendarBackend {
    events: Mutex<Vec<CalendarEvent>>,
}

impl FakeCalendarBackend {
    fn new(events: Vec<CalendarEvent>) -> Arc<Self> {
        Arc::new(Self {
            events: Mutex::new(events),
        })
    }

    fn set_events(&self, events: Vec<CalendarEvent>) {
        *self.events.lock().unwrap() = events;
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

fn calendar_event(event_id: &str, title: &str, start_ms: i64, end_ms: i64) -> CalendarEvent {
    CalendarEvent {
        event_id: event_id.to_string(),
        title: title.to_string(),
        start_ms,
        end_ms,
        all_day: false,
        calendar_id: Some("cal-work".to_string()),
        calendar_title: Some("Work".to_string()),
        location: None,
        notes: Some("notes".to_string()),
    }
}

// ---------- scripted model fake (always_on precedent) ----------

fn serve_reply(request: &Value, reply: Value) -> (StatusCode, String) {
    if request
        .get("stream")
        .and_then(|v| v.as_bool())
        .unwrap_or(false)
    {
        let content = reply["choices"][0]["message"]["content"]
            .as_str()
            .unwrap_or("done");
        let sse = format!(
            "data: {{\"choices\":[{{\"delta\":{{\"content\":{}}},\"finish_reason\":null}}]}}\n\ndata: {{\"choices\":[{{\"delta\":{{}},\"finish_reason\":\"stop\",\"usage\":null}}]}}\n\ndata: [DONE]\n\n",
            serde_json::to_string(content).unwrap()
        );
        (StatusCode::OK, sse)
    } else {
        (StatusCode::OK, reply.to_string())
    }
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
) -> (
    AppState,
    Arc<FakeMailSource>,
    Arc<FakeNotesSource>,
    Arc<FakeContactsSource>,
    Arc<FakeCalendarBackend>,
) {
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
    #[allow(dead_code)]
    server: Option<tokio::task::JoinHandle<()>>,
    #[allow(dead_code)]
    mail: Arc<FakeMailSource>,
    #[allow(dead_code)]
    notes: Arc<FakeNotesSource>,
    #[allow(dead_code)]
    contacts: Arc<FakeContactsSource>,
    calendar: Arc<FakeCalendarBackend>,
}

impl Harness {
    async fn serve(seeds: Seeds) -> Self {
        let dir = temp_dir("r2");
        std::fs::create_dir_all(dir.join("files")).unwrap();
        let (deepseek_base_url, _model_requests) = start_scripted_deepseek(vec![]).await;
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
            server: Some(server),
            mail,
            notes,
            contacts,
            calendar,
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

    fn count(&self, sql: &str) -> i64 {
        let conn = self.db();
        conn.query_row(sql, [], |row| row.get(0)).unwrap()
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

/// R3: a fresh database migrates to v28; the four
/// new tables exist and start empty.
#[tokio::test]
async fn r3_schema_is_v28() {
    let h = Harness::serve(empty_seeds()).await;
    assert_eq!(h.schema_version(), 28);
    assert_eq!(DB_SCHEMA_VERSION, 28);
    for table in [
        "personal_entities",
        "entity_identifiers",
        "entity_links",
        "bitemporal_edges",
    ] {
        assert_eq!(
            h.count(&format!("SELECT COUNT(*) FROM {table}")),
            0,
            "{table} starts empty"
        );
    }
}

/// R2: two contact cards sharing one email unify
/// into one entity, and a mail sender with the same
/// email joins it — three links, one entity. The
/// owner entity (the fake mailbox address) is a
/// second entity. GET /api/entities?q= finds the
/// sender by email.
#[tokio::test]
async fn r2_same_email_cards_and_sender_unify() {
    let seeds = Seeds {
        mail: vec![mail_view(
            "mail-1",
            "Ada Lovelace <ada@mock.invalid>",
            "你好",
            "只是打个招呼。",
            "2026-12-14T10:00:00Z",
        )],
        notes: vec![],
        contacts: vec![
            contact_view(
                "person-a",
                "Ada Lovelace",
                &["+15550101001"],
                &["ada@mock.invalid"],
            ),
            contact_view(
                "person-b",
                "Ada",
                &[],
                &["ADA@mock.invalid"],
            ),
        ],
        calendar: vec![],
    };
    let h = Harness::serve(seeds).await;
    let (status, _) = h.post_json("/api/contacts/sync", json!({})).await;
    assert_eq!(status, StatusCode::OK);
    let (status, _) = h.post_json("/api/email/sync", json!({})).await;
    assert_eq!(status, StatusCode::OK);
    // Two entities: Ada (unified) + the owner.
    assert_eq!(h.count("SELECT COUNT(*) FROM personal_entities"), 2);
    // Ada's entity has three links (two cards +
    // one mail row) and one email identifier.
    let (status, body) = h
        .get_json("/api/entities?q=ada%40mock.invalid")
        .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    let entities = body["entities"].as_array().unwrap();
    assert_eq!(entities.len(), 1, "{body}");
    assert_eq!(entities[0]["display_name"], "Ada Lovelace");
    assert_eq!(entities[0]["link_count"], 3);
    assert_eq!(entities[0]["identifiers"].as_array().unwrap().len(), 2);
    let entity_id = entities[0]["entity_id"].as_str().unwrap().to_string();
    let (status, detail) = h.get_json(&format!("/api/entities/{entity_id}")).await;
    assert_eq!(status, StatusCode::OK, "{detail}");
    let links = detail["links"].as_array().unwrap();
    assert_eq!(links.len(), 3);
    assert!(links.iter().all(|l| !l["conflict"].as_bool().unwrap()));
    // The owner entity exists with the mailbox
    // address as its identifier.
    let (status, body) = h.get_json("/api/entities?q=test%40example.invalid").await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["entities"].as_array().unwrap().len(), 1, "{body}");
}

/// R2: a card whose identifiers span two entities
/// links to both with conflict=1 and merges nothing
/// — the entity count stays two, and no new
/// identifier is attached from the ambiguous card.
#[tokio::test]
async fn r2_conflict_card_links_both_without_merging() {
    let seeds = Seeds {
        mail: vec![],
        notes: vec![],
        contacts: vec![
            contact_view("person-a", "Ann", &["+15550101001"], &["ann@mock.invalid"]),
            contact_view("person-b", "Bob", &["+15550101002"], &["bob@mock.invalid"]),
            // Shares Ann's email and Bob's phone.
            contact_view(
                "person-c",
                "Ann Bob",
                &["+15550101002"],
                &["ann@mock.invalid"],
            ),
        ],
        calendar: vec![],
    };
    let h = Harness::serve(seeds).await;
    let (status, _) = h.post_json("/api/contacts/sync", json!({})).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(h.count("SELECT COUNT(*) FROM personal_entities"), 2);
    assert_eq!(
        h.count("SELECT COUNT(*) FROM entity_links WHERE conflict = 1"),
        2,
        "the ambiguous card links to both entities with conflict"
    );
    assert_eq!(
        h.count("SELECT COUNT(*) FROM entity_links WHERE conflict = 0"),
        2,
        "the two clean cards link without conflict"
    );
    // No identifier was attached from the ambiguous
    // card (each entity keeps exactly its own).
    assert_eq!(h.count("SELECT COUNT(*) FROM entity_identifiers"), 4);
}

/// R2: a mail promise is extracted at sync time —
/// the sender entity's detail shows one candidate
/// `promised_to_send` edge with rule id, UTC-midnight
/// Friday due date (mail Monday 2026-12-14 10:00 →
/// Friday 2026-12-18 00:00 UTC = 1797552000000,
/// computed with Python datetime before writing
/// this test), and the owner as object. A second
/// sync creates no duplicate edge.
#[tokio::test]
async fn r2_promise_edge_from_mail_sync() {
    let seeds = Seeds {
        mail: vec![mail_view(
            "mail-1",
            "Carol <carol@mock.invalid>",
            "报价",
            "你好，我会周五前把报价发你，请查收。",
            "2026-12-14T10:00:00Z",
        )],
        notes: vec![],
        contacts: vec![],
        calendar: vec![],
    };
    let h = Harness::serve(seeds).await;
    let (status, _) = h.post_json("/api/email/sync", json!({})).await;
    assert_eq!(status, StatusCode::OK);
    let (status, _) = h.post_json("/api/email/sync", json!({})).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(
        h.count("SELECT COUNT(*) FROM bitemporal_edges WHERE edge_type = 'promised_to_send'"),
        1,
        "re-sync does not duplicate the edge"
    );
    let (status, body) = h.get_json("/api/entities?q=carol%40mock.invalid").await;
    assert_eq!(status, StatusCode::OK, "{body}");
    let entity_id = body["entities"][0]["entity_id"]
        .as_str()
        .unwrap()
        .to_string();
    let (status, detail) = h.get_json(&format!("/api/entities/{entity_id}")).await;
    assert_eq!(status, StatusCode::OK, "{detail}");
    let edges = detail["edges"].as_array().unwrap();
    assert_eq!(edges.len(), 1, "{detail}");
    let edge = &edges[0];
    assert_eq!(edge["edge_type"], "promised_to_send");
    assert_eq!(edge["status"], "candidate");
    assert_eq!(edge["rule_id"], "promise-will-send");
    assert_eq!(edge["rule_version"], "1");
    assert_eq!(edge["due_ms"], 1_797_552_000_000i64);
    assert_eq!(edge["subject_kind"], "entity");
    assert_eq!(edge["subject_id"], entity_id);
    assert_eq!(edge["object_kind"], "entity");
    // The object is the owner entity.
    let (status, owner) = h.get_json("/api/entities?q=test%40example.invalid").await;
    assert_eq!(status, StatusCode::OK, "{owner}");
    assert_eq!(
        edge["object_id"],
        owner["entities"][0]["entity_id"],
        "the promise object is the mailbox owner"
    );
    assert!(edge["snippet"].as_str().unwrap().contains("周五前把报价发你"));
}

/// R2: calendar sync inserts one `scheduled` edge
/// per event; a reschedule (changed start/end)
/// updates the row, supersedes the old edge, and
/// inserts a new one; a third sync with no change
/// creates nothing more.
#[tokio::test]
async fn r2_calendar_reschedule_supersedes_edge() {
    // 2026-12-10 10:00–11:00 UTC and the rescheduled
    // 2026-12-11 10:00–11:00 UTC (Python datetime).
    let start_a = 1_796_896_800_000i64;
    let end_a = 1_796_900_400_000i64;
    let start_b = 1_796_983_200_000i64;
    let end_b = 1_796_986_800_000i64;
    let seeds = Seeds {
        mail: vec![],
        notes: vec![],
        contacts: vec![],
        calendar: vec![calendar_event("event-1", "合同评审会", start_a, end_a)],
    };
    let h = Harness::serve(seeds).await;
    let (status, body) = h.post_json("/api/calendar/sync", json!({})).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["synced_count"], 1, "{body}");
    assert_eq!(
        h.count("SELECT COUNT(*) FROM bitemporal_edges WHERE edge_type = 'scheduled'"),
        1
    );
    assert_eq!(
        h.count("SELECT COUNT(*) FROM bitemporal_edges WHERE edge_type = 'scheduled' AND invalid_at IS NULL"),
        1
    );
    // Reschedule the live event and sync again.
    h.calendar
        .set_events(vec![calendar_event("event-1", "合同评审会", start_b, end_b)]);
    let (status, body) = h.post_json("/api/calendar/sync", json!({})).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["synced_count"], 1, "{body}");
    assert_eq!(
        h.count("SELECT COUNT(*) FROM bitemporal_edges WHERE edge_type = 'scheduled'"),
        2,
        "old edge kept (superseded) + new edge"
    );
    assert_eq!(
        h.count("SELECT COUNT(*) FROM bitemporal_edges WHERE edge_type = 'scheduled' AND invalid_at IS NULL"),
        1,
        "exactly one live scheduled edge"
    );
    let live_valid: i64 = h.db().query_row(
        "SELECT valid_at FROM bitemporal_edges WHERE edge_type = 'scheduled' AND invalid_at IS NULL",
        [],
        |row| row.get(0),
    ).unwrap();
    assert_eq!(live_valid, start_b, "the live edge is the new time");
    let row_updated: i64 = h.db().query_row(
        "SELECT updated_ms FROM calendar_events WHERE event_id = 'event-1'",
        [],
        |row| row.get(0),
    ).unwrap();
    assert!(row_updated > 0, "the row records the reschedule");
    // A third sync with no change is a no-op.
    let (status, body) = h.post_json("/api/calendar/sync", json!({})).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["skipped_count"], 1, "{body}");
    assert_eq!(
        h.count("SELECT COUNT(*) FROM bitemporal_edges WHERE edge_type = 'scheduled'"),
        2
    );
}

/// R2: the backfill turns pre-R2 stored rows into
/// entities + promise edges + schedule edges, and a
/// second run creates nothing new.
#[tokio::test]
async fn r2_backfill_from_pre_r2_rows_is_idempotent() {
    let h = Harness::serve(empty_seeds()).await;
    {
        let conn = h.db();
        // A contact card synced before R2.
        conn.execute(
            "INSERT INTO contacts (contact_id, source_id, native_id, display_name, organization, \
             job_title, phones_json, emails_json, addresses_hash, birthday_hash, created_ms, \
             updated_ms, deleted, origin_device_id) \
             VALUES ('contact-1', 'contacts-source', 'person-a', 'Dan', '', '', '[\"+15550101003\"]', '[\"dan@mock.invalid\"]', NULL, NULL, 0, 0, 0, 'test-device')",
            [],
        )
        .unwrap();
        // A mail row + payload with a promise,
        // synced before R2.
        conn.execute(
            "INSERT INTO mail_messages (message_id, source_id, native_id, thread_id, subject, sender, date_ms, body_hash, created_ms, origin_device_id, deleted, updated_ms) VALUES ('mail-9', 'mail-source', 'mail-9', 'thread-9', '资料', 'Dan <dan@mock.invalid>', 1797278400000, 'aabbcc', 1797278400000, 'test-device', 0, 0)",
            [],
        )
        .unwrap();
        conn.execute(
            "INSERT INTO source_payloads (source_type, source_id, native_id, title, heading_path, body_text, body_hash, occurred_at, privacy_scope, updated_at, sync_seq, deleted, origin_device_id) VALUES ('mail', 'mail-9', 'mail-9', '资料', '资料', '资料\n我会明天把资料发你。', 'aabbcc', 1797278400000, 'local', 0, 0, 0, 'test-device')",
            [],
        )
        .unwrap();
        // A calendar row synced before R2.
        conn.execute(
            "INSERT INTO calendar_events (event_id, source_id, calendar_id, title, start_ms, end_ms, all_day, location, notes_hash, idempotency_key, effect_id, policy_version, created_ms, updated_ms, origin_device_id) VALUES ('event-9', 'calendar-source', 'cal-work', '旧团建', 1796896800000, 1796900400000, 0, NULL, 'nnhash', 'calendar-sync:event-9', '', '', 1796896800000, NULL, 'test-device')",
            [],
        )
        .unwrap();
    }
    let (status, report) = h.post_json("/api/entities/backfill", json!({})).await;
    assert_eq!(status, StatusCode::OK, "{report}");
    assert_eq!(report["entities_created"], 2, "{report}");
    assert_eq!(report["promise_edges_created"], 1, "{report}");
    assert_eq!(report["schedule_edges_created"], 1, "{report}");
    let (status, report2) = h.post_json("/api/entities/backfill", json!({})).await;
    assert_eq!(status, StatusCode::OK, "{report2}");
    assert_eq!(report2["entities_created"], 0, "{report2}");
    assert_eq!(report2["identifiers_added"], 0, "{report2}");
    assert_eq!(report2["links_added"], 0, "{report2}");
    assert_eq!(report2["promise_edges_created"], 0, "{report2}");
    assert_eq!(report2["schedule_edges_created"], 0, "{report2}");
}

/// R2: unknown entity id → 404; negative offset → 400.
#[tokio::test]
async fn r2_entity_endpoints_validate() {
    let h = Harness::serve(empty_seeds()).await;
    let (status, body) = h.get_json("/api/entities/no-such-entity").await;
    assert_eq!(status, StatusCode::NOT_FOUND, "{body}");
    let (status, body) = h.get_json("/api/entities?offset=-1").await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{body}");
    let (status, body) = h.get_json("/api/entities").await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["count"], 0);
    assert_eq!(body["limit"], 50);
}
