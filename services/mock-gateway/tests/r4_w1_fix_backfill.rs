//! R4 W1 fix, Q-W1-06 (a): a contacts backfill
//! batch with nothing missing must not dump the whole
//! address book — the dump is the call that timed out
//! in window round r1, and with no missing rows there
//! is nothing for it to feed. The batch returns
//! (0, 0) and the caller flips the source to done.
//!
//! The test drains all four sources on a fresh DB
//! (nothing synced, nothing missing) and asserts the
//! contacts source's `contacts()` was never called.

use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;

use mock_gateway::calendar_backend::{
    CalendarBackend, CalendarError, CalendarEvent, CreatedCalendarEvent,
};
use mock_gateway::contacts_source::{
    ContactContent, ContactView, ContactsError, ContactsSource,
};
use mock_gateway::mail_source::{
    AttachmentData, MailError, MailSource, MailboxInfo, MessageView, SentMessage, SetupInfo,
    ThreadView,
};
use mock_gateway::search_backfill::run_backfill_batch;
use mock_gateway::server::AppState;

static NEXT: AtomicUsize = AtomicUsize::new(1);

fn temp_dir(tag: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!(
        "bu2agent-r4w1-{tag}-{}-{}",
        std::process::id(),
        NEXT.fetch_add(1, Ordering::SeqCst)
    ));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    dir
}

/// Mail fake: an empty inbox — nothing to backfill.
struct FakeMailSource;

impl MailSource for FakeMailSource {
    fn mailbox(&self) -> Result<MailboxInfo, MailError> {
        Ok(MailboxInfo {
            configured: true,
            address: Some("test@example.invalid".to_string()),
            name: None,
            source: "test-mock".to_string(),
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
}

/// Calendar fake: no events.
struct FakeCalendarBackend;

impl CalendarBackend for FakeCalendarBackend {
    fn list_events(&self) -> Result<Vec<CalendarEvent>, CalendarError> {
        Ok(vec![])
    }

    fn get_event(&self, _event_id: &str) -> Result<Option<CalendarEvent>, CalendarError> {
        Ok(None)
    }

    fn calendar_exists(&self, _calendar_id: &str) -> Result<bool, CalendarError> {
        Ok(false)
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

/// Contacts fake that counts every full-dump call.
struct CountingContactsSource {
    dump_calls: AtomicUsize,
}

impl CountingContactsSource {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            dump_calls: AtomicUsize::new(0),
        })
    }

    fn dump_calls(&self) -> usize {
        self.dump_calls.load(Ordering::SeqCst)
    }
}

impl ContactsSource for CountingContactsSource {
    fn contacts(&self, _limit: usize, _offset: usize) -> Result<Vec<ContactView>, ContactsError> {
        self.dump_calls.fetch_add(1, Ordering::SeqCst);
        Ok(vec![])
    }

    fn contact_content(&self, _native_id: &str) -> Result<Option<ContactContent>, ContactsError> {
        Ok(None)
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

fn build_state(dir: &Path, contacts: Arc<CountingContactsSource>) -> AppState {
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
        mock_gateway::deepseek::DeepSeekCredentialBroker::test_key("fake-r4w1-key"),
    ))
    .with_auto_drive(false)
    .with_executions_path(dir.join("executions.jsonl"))
    .with_effects_path(dir.join("effects.jsonl"))
    .with_evidence_path(dir.join("evidence.jsonl"))
    .with_binding_state_path(dir.join("bindings.jsonl"))
    .with_project_state_path(dir.join("projects.jsonl"))
    .with_location_state_path(dir.join("locations.jsonl"))
    .with_worktree_state_path(dir.join("worktrees.jsonl"))
    .with_mail_source(Arc::new(FakeMailSource))
    .with_calendar_backend(Arc::new(FakeCalendarBackend))
    .with_contacts_source(contacts);
    let state = state.with_sqlite_path(dir.join("gateway.sqlite3"));
    state.sqlite_import_and_switch().expect("switch");
    state
}

#[test]
fn r4_w1_fix_backfill_contacts_missing_zero_skips_dump() {
    let dir = temp_dir("backfill-contacts");
    std::fs::create_dir_all(dir.join("files")).unwrap();
    let contacts = CountingContactsSource::new();
    let state = build_state(&dir, contacts.clone());

    // Drain all four sources; each has nothing
    // missing on this fresh DB.
    let mut seen: Vec<String> = vec![];
    while let Some(batch) = run_backfill_batch(&state).expect("backfill batch runs") {
        seen.push(batch.source_type.to_string());
        assert_eq!(batch.indexed, 0, "{} indexed nothing", batch.source_type);
        assert_eq!(batch.skipped, 0, "{} skipped nothing", batch.source_type);
        assert!(batch.done, "{} flips to done", batch.source_type);
    }
    assert_eq!(
        seen,
        vec!["mail", "notes", "contacts", "calendar"],
        "sources drain in SEARCH_SOURCES order"
    );
    assert_eq!(
        contacts.dump_calls(),
        0,
        "the contacts dump must never run when nothing is missing"
    );
    // The contacts source is done in the backfill
    // state, so a later run stays a no-op.
    assert!(run_backfill_batch(&state).expect("re-run").is_none());
}
