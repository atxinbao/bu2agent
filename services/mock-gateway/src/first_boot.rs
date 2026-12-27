//! R4 Q-R4-06 (a): first-boot hot sync.
//!
//! The 180-second cold-start clock runs from app start,
//! so the first launch warms the index itself: on the
//! first SQLite-mode start (and only the first — a
//! `db_meta` key records it) the gateway runs the three
//! existing manual syncs once, back to back — mail
//! (inbox window), calendar (7-day back / 90-day ahead
//! window), contacts (full) — then wakes the vector
//! backfill. Notes are NOT in this sync (the brief
//! deviation: `POST /api/notes/sync` needs a
//! user-specified folder and has no default, so there
//! is nothing automatic to run).
//!
//! The sync reuses the route-level calls verbatim
//! (same fetch outside the SQLite lock, same record
//! inside one transaction, same source ids and
//! cursors); it changes no sync semantics and no
//! window. Each leg is its own transaction, so a leg
//! that fails leaves the earlier legs committed —
//! the mark is only set when all three succeed, and a
//! failed boot retries the whole sync on the next
//! start (every leg is idempotent: already-synced
//! rows are skipped, cursors only advance on change).
//!
//! The spawn is fire-and-forget from `main.rs`: the
//! sync runs on a background thread and never blocks
//! startup; a failure only logs (the mark stays
//! unset, so the next start retries). The fetch calls
//! are blocking (AppleScript, like the manual routes)
//! and run on a DETACHED OS thread, not a runtime
//! worker — p0e (CI #210–#213, 5/5 on macOS): the
//! tokio runtime drop joins worker threads blocked
//! in synchronous calls, so a sync still running at
//! SIGINT held the process past the 15 s shutdown
//! deadline. A detached thread does not hold process
//! exit: quitting mid-sync is safe by design (each
//! leg is its own transaction, the mark is only set
//! when all three succeed, and the next start
//! retries the whole sync).

use rusqlite::params;
use rusqlite::OptionalExtension;

use crate::server::AppState;
use crate::sqlite_store::StateBackend;

/// `db_meta` key recording that the first-boot hot
/// sync completed. Set only after all three legs
/// succeed.
pub const FIRST_BOOT_HOT_SYNC_KEY: &str = "first_boot_hot_sync_done";

/// Whether the first-boot hot sync already ran.
pub fn first_boot_hot_sync_done(
    conn: &rusqlite::Connection,
) -> Result<bool, String> {
    let value: Option<String> = conn
        .query_row(
            "SELECT value FROM db_meta WHERE key = ?1",
            params![FIRST_BOOT_HOT_SYNC_KEY],
            |row| row.get(0),
        )
        .optional()
        .map_err(|e| e.to_string())?;
    Ok(value.as_deref() == Some("1"))
}

fn mark_first_boot_hot_sync_done(
    conn: &mut rusqlite::Connection,
) -> Result<(), String> {
    conn.execute(
        "INSERT INTO db_meta (key, value) VALUES (?1, '1')
         ON CONFLICT(key) DO UPDATE SET value = '1'",
        params![FIRST_BOOT_HOT_SYNC_KEY],
    )
    .map_err(|e| e.to_string())?;
    Ok(())
}

/// What one hot-sync run did. `already_done` is true
/// when the mark was already set (nothing ran).
/// Each leg reports its own error (R4 W1 fix,
/// Q-W1-02 (a)): a leg that fails records its error
/// here and does not stop the other legs — only the
/// mark still requires all three to succeed. `None`
/// means the leg succeeded.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct FirstBootHotSyncReport {
    pub already_done: bool,
    pub mail_synced: usize,
    pub calendar_synced: usize,
    pub contacts_synced: usize,
    pub mail_error: Option<String>,
    pub calendar_error: Option<String>,
    pub contacts_error: Option<String>,
}

impl FirstBootHotSyncReport {
    /// True when every leg ran without error. (An
    /// `already_done` report has no leg errors either;
    /// callers check `already_done` first.)
    pub fn all_succeeded(&self) -> bool {
        self.mail_error.is_none()
            && self.calendar_error.is_none()
            && self.contacts_error.is_none()
    }
}

/// Run the first-boot hot sync: mail + calendar +
/// contacts, once, then mark it done. Returns
/// `already_done` without touching any source when
/// the mark is set. Legs are independent (R4 W1 fix,
/// Q-W1-02 (a)): a leg that fails records its error
/// in the report and does not stop the other legs;
/// the run still returns `Ok` and the mark is set
/// only when all three succeeded. Legs that already
/// committed stay committed — they are idempotent on
/// re-run. `Err` is reserved for preconditions and
/// DB errors (SQLite mode, the mark read/write).
/// `rt` is the runtime handle the backfill wake
/// spawns on, if the caller has one: the sync runs
/// on a detached OS thread (no runtime context
/// there), so the production spawn passes the
/// handle captured at spawn time; callers without
/// a runtime pass `None` and the wake is skipped
/// (best-effort either way — the backfill is also
/// a no-op without a loaded model).
pub fn run_first_boot_hot_sync(
    state: &AppState,
    rt: Option<&tokio::runtime::Handle>,
) -> Result<FirstBootHotSyncReport, String> {
    let Some(sqlite) = &state.sqlite else {
        return Err("first-boot hot sync needs SQLite mode".to_string());
    };
    if state.sqlite_mode() != StateBackend::Sqlite {
        return Err("first-boot hot sync needs SQLite mode".to_string());
    }
    {
        let conn = sqlite.lock().expect("sqlite lock");
        if first_boot_hot_sync_done(&conn)? {
            return Ok(FirstBootHotSyncReport {
                already_done: true,
                ..Default::default()
            });
        }
    }
    // Mail: fetch outside the lock (AppleScript), record
    // inside it — the `POST /api/email/sync` shape.
    // A failed mailbox lookup only skips promise edges
    // (Deviation D-1); the sync still runs.
    let (mail_synced, mail_error) = match crate::mail_sync::fetch_window(state.mail_source.as_ref())
    {
        Ok(messages) => {
            let owner_email = state
                .mail_source
                .mailbox()
                .ok()
                .and_then(|info| info.address);
            let mut conn = sqlite.lock().expect("sqlite lock");
            match crate::mail_sync::record_sync(
                &mut conn,
                &messages,
                crate::mail_sync::MAIL_SOURCE_ID,
                &state.origin_device_id,
                owner_email.as_deref(),
            ) {
                Ok(result) => (result.synced_count, None),
                Err(e) => (
                    0,
                    Some(format!("first-boot hot sync: mail record failed: {e}")),
                ),
            }
        }
        Err(e) => (
            0,
            Some(format!("first-boot hot sync: mail fetch failed: {e:?}")),
        ),
    };
    // Calendar: same shape as `POST /api/calendar/sync`.
    let (calendar_synced, calendar_error) = match state.calendar_backend.list_events() {
        Ok(events) => {
            let mut conn = sqlite.lock().expect("sqlite lock");
            match crate::calendar_store::record_calendar_sync(
                &mut conn,
                &events,
                crate::calendar_store::CALENDAR_SOURCE_ID,
                &state.origin_device_id,
            ) {
                Ok(result) => (result.synced_count, None),
                Err(e) => (
                    0,
                    Some(format!(
                        "first-boot hot sync: calendar record failed: {e}"
                    )),
                ),
            }
        }
        Err(e) => (
            0,
            Some(format!(
                "first-boot hot sync: calendar list failed: {e:?}"
            )),
        ),
    };
    // Contacts: same shape as `POST /api/contacts/sync`.
    let (contacts_synced, contacts_error) = match state.contacts_source.contacts(usize::MAX, 0) {
        Ok(contacts) => {
            let mut conn = sqlite.lock().expect("sqlite lock");
            match crate::contacts_sync::record_sync(
                &mut conn,
                &contacts,
                crate::contacts_sync::CONTACTS_SOURCE_ID,
                &state.origin_device_id,
            ) {
                Ok(result) => (result.synced_count, None),
                Err(e) => (
                    0,
                    Some(format!(
                        "first-boot hot sync: contacts record failed: {e}"
                    )),
                ),
            }
        }
        Err(e) => (
            0,
            Some(format!(
                "first-boot hot sync: contacts list failed: {e:?}"
            )),
        ),
    };
    // All three legs succeeded: set the mark, then wake
    // the vector backfill for the new chunks (no-op
    // without a loaded model, no-op while one runs).
    // On a partial run the mark stays unset, the
    // backfill is not woken, and the next start retries
    // the whole sync (every leg is idempotent).
    let all_succeeded =
        mail_error.is_none() && calendar_error.is_none() && contacts_error.is_none();
    if all_succeeded {
        {
            let mut conn = sqlite.lock().expect("sqlite lock");
            mark_first_boot_hot_sync_done(&mut conn)?;
        }
        if let Some(rt) = rt {
            crate::vector_backfill::spawn_vector_backfill_on(rt, state);
        }
    }
    Ok(FirstBootHotSyncReport {
        already_done: false,
        mail_synced,
        calendar_synced,
        contacts_synced,
        mail_error,
        calendar_error,
        contacts_error,
    })
}

/// Spawn the first-boot hot sync as a background
/// thread (called from `main.rs` next to the search /
/// vector backfill spawns). Never blocks startup,
/// never panics: a partial run only logs — the mark
/// stays unset and the next start retries. The sync
/// runs on a detached OS thread, not a tokio task:
/// p0e proved the runtime drop waits for worker
/// threads blocked in synchronous calls (the
/// AppleScript fetch), so a tokio-spawned sync still
/// running at SIGINT held process exit past the 15 s
/// deadline. A detached thread does not hold exit.
/// The runtime handle is captured here (inside the
/// runtime context) so the sync can still wake the
/// vector backfill when it succeeds.
pub fn spawn_first_boot_hot_sync(state: &AppState) {
    let owned = state.clone();
    let handle = tokio::runtime::Handle::current();
    if let Err(detail) = std::thread::Builder::new()
        .name("first-boot-hot-sync".to_string())
        .spawn(move || match run_first_boot_hot_sync(&owned, Some(&handle)) {
            Ok(report) if report.already_done => {}
            Ok(report) if report.all_succeeded() => {
                eprintln!(
                    "[first-boot] hot sync done: mail={} calendar={} contacts={}",
                    report.mail_synced, report.calendar_synced, report.contacts_synced
                );
            }
            Ok(report) => {
                eprintln!(
                    "[first-boot] hot sync partial: mail={} calendar={} contacts={} (retries on next start)",
                    report.mail_synced, report.calendar_synced, report.contacts_synced
                );
            }
            Err(detail) => {
                eprintln!("[first-boot] hot sync failed: {detail} (retries on next start)");
            }
        })
    {
        eprintln!(
            "[first-boot] hot sync thread spawn failed: {detail} (retries on next start)"
        );
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::mail_source::{
        AttachmentData, MailError, MailSource, MailboxInfo, MessageView, SentMessage,
        SetupInfo, ThreadView,
    };
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::sync::Arc;
    use std::time::{Duration, Instant};

    /// A mail source whose `threads()` blocks for 15 s,
    /// standing in for the AppleScript fetch that blocks
    /// on macOS CI. Every other call fails fast. The
    /// `started` flag lets the test wait until the sync
    /// is provably inside the blocking call before it
    /// drops the runtime — otherwise the test could
    /// pass vacuously by dropping before the sync
    /// started.
    struct BlockingMailSource {
        started: Arc<AtomicBool>,
    }

    impl MailSource for BlockingMailSource {
        fn mailbox(&self) -> Result<MailboxInfo, MailError> {
            Err(MailError::Unavailable("test fake".to_string()))
        }

        fn setup(&self) -> Result<SetupInfo, MailError> {
            Err(MailError::Unavailable("test fake".to_string()))
        }

        fn threads(
            &self,
            _limit: usize,
            _offset: usize,
        ) -> Result<Vec<ThreadView>, MailError> {
            self.started.store(true, Ordering::SeqCst);
            std::thread::sleep(Duration::from_secs(15));
            Ok(Vec::new())
        }

        fn thread(&self, _thread_id: &str) -> Result<ThreadView, MailError> {
            Err(MailError::Unavailable("test fake".to_string()))
        }

        fn message(&self, _message_id: &str) -> Result<MessageView, MailError> {
            Err(MailError::Unavailable("test fake".to_string()))
        }

        fn attachment(
            &self,
            _message_id: &str,
            _index: usize,
        ) -> Result<AttachmentData, MailError> {
            Err(MailError::Unavailable("test fake".to_string()))
        }

        fn send(
            &self,
            _to: &[String],
            _subject: &str,
            _body: &str,
        ) -> Result<SentMessage, MailError> {
            Err(MailError::Unavailable("test fake".to_string()))
        }
    }

    /// p0e regression (CI #210–#213, 5/5 on macOS):
    /// dropping the runtime must not wait for a
    /// first-boot hot sync blocked in a synchronous
    /// fetch. The sync runs on a detached OS thread,
    /// so the drop returns at once even while the
    /// mail leg is still sleeping. With the old
    /// `tokio::spawn` the drop took the full 15 s
    /// and this test failed.
    #[test]
    fn first_boot_hot_sync_does_not_hold_runtime_shutdown() {
        let dir = std::env::temp_dir()
            .join(format!("bu2agent-p0e-fix-test-{}", std::process::id()));
        std::fs::create_dir_all(&dir).expect("create temp dir");
        let started = Arc::new(AtomicBool::new(false));
        let state = crate::server::new_state()
            .with_sqlite_path(dir.join("gateway.sqlite3"))
            .with_mail_source(Arc::new(BlockingMailSource {
                started: started.clone(),
            }));
        state
            .sqlite_import_and_switch()
            .expect("sqlite import and switch");
        let rt = tokio::runtime::Builder::new_multi_thread()
            .enable_all()
            .build()
            .expect("build runtime");
        rt.block_on(async {
            spawn_first_boot_hot_sync(&state);
        });
        // Wait until the sync is provably inside the
        // blocking mail fetch; fail loudly if it never
        // gets there (setup broken, not a pass).
        let wait_started = Instant::now();
        while !started.load(Ordering::SeqCst) {
            assert!(
                wait_started.elapsed() < Duration::from_secs(10),
                "hot sync never reached the blocking mail fetch"
            );
            std::thread::sleep(Duration::from_millis(10));
        }
        let drop_started = Instant::now();
        drop(rt);
        let elapsed = drop_started.elapsed();
        assert!(
            elapsed < Duration::from_secs(5),
            "runtime drop waited {elapsed:?} for the blocked hot sync"
        );
        // The detached sync thread still holds the temp
        // DB for the rest of its 15 s sleep; leave the
        // dir behind — the next full-suite run cleans
        // /tmp/bu2agent-* before it starts.
    }
}
