//! R4 spike 1b: the first-boot hot sync warms the
//! index on a fresh database — mail + calendar +
//! contacts in one run, promise edges produced,
//! cursors advanced, the `db_meta` mark set, and a
//! second run a no-op. A failed leg leaves the mark
//! unset so the next start retries.
//!
//! The production trigger (`main.rs` spawn) is not
//! exercised here — tests never run `main()` — so
//! this calls `run_first_boot_hot_sync` directly on
//! a state built through the real construction path
//! (`sqlite_import_and_switch`, which seeds the
//! `sources` rows the cursors advance).
//!
//! Expected values are computed independently in
//! the test (sha256 of the canonical JSON of the
//! sorted ids read back from the stored rows, the
//! documented cursor formula), never copied from
//! the sync's own output.

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use mock_gateway::calendar_backend::{
    CalendarBackend, CalendarError, CalendarEvent, CreatedCalendarEvent,
};
use mock_gateway::contacts_source::{
    ContactContent, ContactView, ContactsError, ContactsSource,
};
use mock_gateway::first_boot::run_first_boot_hot_sync;
use mock_gateway::mail_source::{
    group_threads, AttachmentData, MailError, MailSource, MailboxInfo, MessageView,
    RawMessageMeta, SentMessage, SetupInfo, ThreadView,
};
use mock_gateway::server::AppState;
use mock_gateway::sqlite_store::{self, sha256_hex};
use rusqlite::OptionalExtension;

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

fn mail_message(message_id: &str, from: &str, subject: &str, body: &str) -> MessageView {
    MessageView {
        message_id: message_id.to_string(),
        from: from.to_string(),
        to: vec!["test@example.invalid".to_string()],
        // Fixed old date: the promise below ("我会明天…")
        // is due 2026-12-21, already past at any run
        // after that — the edge is created regardless
        // of the due date; the overdue radar is the
        // confirm test's business, not this probe's.
        date: "2026-12-20T10:00:00+00:00".to_string(),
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

/// Test-only fake mail source: seeded messages, with
/// a fail switch for the retry test.
struct FakeMailSource {
    messages: Mutex<Vec<MessageView>>,
    fail: Mutex<bool>,
}

impl FakeMailSource {
    fn new(messages: Vec<MessageView>) -> Arc<Self> {
        Arc::new(Self {
            messages: Mutex::new(messages),
            fail: Mutex::new(false),
        })
    }

    fn set_fail(&self, fail: bool) {
        *self.fail.lock().unwrap() = fail;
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
        if *self.fail.lock().unwrap() {
            return Err(MailError::Unavailable(
                "mail unavailable in tests".to_string(),
            ));
        }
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

/// Test-only fake calendar backend: seeded events.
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

/// Test-only fake contacts source: seeded cards.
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

fn build_state(
    dir: &Path,
    mail: Arc<FakeMailSource>,
    calendar: Arc<FakeCalendarBackend>,
    contacts: Arc<FakeContactsSource>,
) -> AppState {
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
    state
}

fn open_db(dir: &Path) -> rusqlite::Connection {
    let conn = sqlite_store::open_db(&dir.join("gateway.sqlite3")).expect("open db");
    conn.busy_timeout(Duration::from_secs(5))
        .expect("busy timeout");
    conn
}

fn count(conn: &rusqlite::Connection, sql: &str) -> i64 {
    conn.query_row(sql, [], |row| row.get(0)).unwrap()
}

fn cursor(conn: &rusqlite::Connection, source_id: &str) -> String {
    conn.query_row(
        "SELECT cursor FROM sources WHERE source_id = ?1",
        rusqlite::params![source_id],
        |row| row.get(0),
    )
    .unwrap()
}

fn mark(conn: &rusqlite::Connection) -> Option<String> {
    conn.query_row(
        "SELECT value FROM db_meta WHERE key = 'first_boot_hot_sync_done'",
        [],
        |row| row.get(0),
    )
    .optional()
    .unwrap()
}

fn seeds() -> (
    Arc<FakeMailSource>,
    Arc<FakeCalendarBackend>,
    Arc<FakeContactsSource>,
) {
    let now = sqlite_store::now_ms() as i64;
    let mail = FakeMailSource::new(vec![
        mail_message(
            "mail-1",
            "dan@mock.invalid",
            "资料",
            "资料\n我会明天把资料发你。",
        ),
        mail_message("mail-2", "eve@mock.invalid", "周会", "周会改到下周三。"),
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
    (mail, calendar, contacts)
}

/// R4 spike 1b: one run warms all three sources —
/// hot rows in `source_payloads`, the promise edge,
/// cursors advanced, the mark set — and a second run
/// is a no-op.
#[test]
fn r4_first_boot_hot_sync_warms_three_sources() {
    let dir = temp_dir("first-boot");
    std::fs::create_dir_all(dir.join("files")).unwrap();
    let (mail, calendar, contacts) = seeds();
    let state = build_state(&dir, mail, calendar, contacts);

    let report = run_first_boot_hot_sync(&state, None).expect("hot sync runs");
    assert!(!report.already_done);
    assert_eq!(report.mail_synced, 2, "both seeded mails sync");
    assert_eq!(report.calendar_synced, 1, "the seeded event syncs");
    assert_eq!(report.contacts_synced, 1, "the seeded card syncs");

    let conn = open_db(&dir);
    // Hot rows are queryable.
    assert_eq!(
        count(
            &conn,
            "SELECT COUNT(*) FROM source_payloads WHERE source_type = 'mail'"
        ),
        2
    );
    assert_eq!(
        count(
            &conn,
            "SELECT COUNT(*) FROM source_payloads WHERE source_type = 'calendar'"
        ),
        1
    );
    assert_eq!(
        count(
            &conn,
            "SELECT COUNT(*) FROM source_payloads WHERE source_type = 'contacts'"
        ),
        1
    );
    // The promise edge was produced (inbound promise,
    // sender Dan -> owner test@example.invalid).
    assert_eq!(
        count(
            &conn,
            "SELECT COUNT(*) FROM bitemporal_edges WHERE edge_type = 'promised_to_send' AND status = 'candidate'"
        ),
        1
    );
    // Cursors advanced — recomputed independently from
    // the stored rows (the documented formulas: mail /
    // calendar are sha256 of the canonical JSON of the
    // sorted ids, contacts is sha256 of the sorted ids
    // joined with ",").
    let mail_ids: Vec<String> = conn
        .prepare("SELECT native_id FROM mail_messages ORDER BY native_id ASC")
        .unwrap()
        .query_map([], |row| row.get(0))
        .unwrap()
        .collect::<Result<Vec<_>, _>>()
        .unwrap();
    assert_eq!(mail_ids, vec!["mail-1".to_string(), "mail-2".to_string()]);
    assert_eq!(
        cursor(&conn, "mail-source"),
        sha256_hex(serde_json::to_string(&mail_ids).unwrap().as_bytes())
    );
    let event_ids: Vec<String> = conn
        .prepare("SELECT event_id FROM calendar_events ORDER BY event_id ASC")
        .unwrap()
        .query_map([], |row| row.get(0))
        .unwrap()
        .collect::<Result<Vec<_>, _>>()
        .unwrap();
    assert_eq!(event_ids, vec!["event-1".to_string()]);
    assert_eq!(
        cursor(&conn, "calendar-source"),
        sha256_hex(serde_json::to_string(&event_ids).unwrap().as_bytes())
    );
    let contact_ids: Vec<String> = conn
        .prepare("SELECT native_id FROM contacts ORDER BY native_id ASC")
        .unwrap()
        .query_map([], |row| row.get(0))
        .unwrap()
        .collect::<Result<Vec<_>, _>>()
        .unwrap();
    assert_eq!(contact_ids, vec!["person-1".to_string()]);
    assert_eq!(
        cursor(&conn, "contacts-source"),
        sha256_hex(contact_ids.join(",").as_bytes())
    );
    // The mark is set.
    assert_eq!(mark(&conn), Some("1".to_string()));
    let mail_cursor_before = cursor(&conn, "mail-source");
    let calendar_cursor_before = cursor(&conn, "calendar-source");
    let contacts_cursor_before = cursor(&conn, "contacts-source");

    // Second run: already done, nothing re-syncs,
    // cursors and edges unchanged.
    let report2 = run_first_boot_hot_sync(&state, None).expect("second run");
    assert!(report2.already_done);
    assert_eq!(report2.mail_synced, 0);
    assert_eq!(report2.calendar_synced, 0);
    assert_eq!(report2.contacts_synced, 0);
    let conn = open_db(&dir);
    assert_eq!(
        count(
            &conn,
            "SELECT COUNT(*) FROM bitemporal_edges WHERE edge_type = 'promised_to_send'"
        ),
        1
    );
    assert_eq!(cursor(&conn, "mail-source"), mail_cursor_before);
    assert_eq!(cursor(&conn, "calendar-source"), calendar_cursor_before);
    assert_eq!(cursor(&conn, "contacts-source"), contacts_cursor_before);
}

/// R4 W1 fix, Q-W1-02 (a): a failed leg no longer
/// aborts the run — the other legs still sync, the
/// mark stays unset, and the next start retries the
/// whole sync (the failed leg's rows land then; the
/// legs that already succeeded are idempotent).
#[test]
fn r4_first_boot_hot_sync_retries_after_failure() {
    let dir = temp_dir("first-boot-retry");
    std::fs::create_dir_all(dir.join("files")).unwrap();
    let (mail, calendar, contacts) = seeds();
    mail.set_fail(true);
    let state = build_state(&dir, mail.clone(), calendar, contacts);

    let report = run_first_boot_hot_sync(&state, None).expect("a failed leg still returns Ok");
    assert!(!report.already_done);
    assert!(!report.all_succeeded(), "mail failed, so not all legs succeeded");
    assert_eq!(report.mail_synced, 0, "the failed mail leg synced nothing");
    assert_eq!(report.calendar_synced, 1, "calendar still synced");
    assert_eq!(report.contacts_synced, 1, "contacts still synced");
    assert!(
        report
            .mail_error
            .as_deref()
            .map(|e| e.contains("mail fetch"))
            .unwrap_or(false),
        "mail error recorded: {:?}",
        report.mail_error
    );
    assert_eq!(report.calendar_error, None);
    assert_eq!(report.contacts_error, None);
    let conn = open_db(&dir);
    assert_eq!(mark(&conn), None, "no mark after a partial run");
    assert_eq!(
        count(&conn, "SELECT COUNT(*) FROM source_payloads"),
        2,
        "calendar + contacts synced; only mail is missing"
    );

    mail.set_fail(false);
    let report = run_first_boot_hot_sync(&state, None).expect("retry runs");
    assert!(!report.already_done);
    assert!(report.all_succeeded());
    assert_eq!(report.mail_synced, 2);
    // Calendar + contacts were already synced on the
    // first run, so the retry records nothing new
    // for them (idempotent skip).
    assert_eq!(report.calendar_synced, 0);
    assert_eq!(report.contacts_synced, 0);
    let conn = open_db(&dir);
    assert_eq!(mark(&conn), Some("1".to_string()));
    assert_eq!(
        count(&conn, "SELECT COUNT(*) FROM source_payloads"),
        4,
        "mail 2 + calendar 1 + contacts 1 after retry"
    );
}
