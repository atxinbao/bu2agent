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
//! sync runs on a background task and never blocks
//! startup; a failure only logs (the mark stays
//! unset, so the next start retries). The fetch calls
//! are blocking (AppleScript, like the manual routes)
//! and run on a runtime worker thread — the same
//! practice the route handlers use today.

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
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct FirstBootHotSyncReport {
    pub already_done: bool,
    pub mail_synced: usize,
    pub calendar_synced: usize,
    pub contacts_synced: usize,
}

/// Run the first-boot hot sync: mail + calendar +
/// contacts, once, then mark it done. Returns
/// `already_done` without touching any source when
/// the mark is set. Any leg's failure aborts the run
/// with `Err` and leaves the mark unset (the next
/// start retries); legs that already committed stay
/// committed — they are idempotent on re-run.
pub fn run_first_boot_hot_sync(
    state: &AppState,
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
    let messages = crate::mail_sync::fetch_window(state.mail_source.as_ref())
        .map_err(|e| format!("first-boot hot sync: mail fetch failed: {e:?}"))?;
    let owner_email = state
        .mail_source
        .mailbox()
        .ok()
        .and_then(|info| info.address);
    let mail_synced = {
        let mut conn = sqlite.lock().expect("sqlite lock");
        crate::mail_sync::record_sync(
            &mut conn,
            &messages,
            crate::mail_sync::MAIL_SOURCE_ID,
            &state.origin_device_id,
            owner_email.as_deref(),
        )
        .map_err(|e| format!("first-boot hot sync: mail record failed: {e}"))?
        .synced_count
    };
    // Calendar: same shape as `POST /api/calendar/sync`.
    let events = state
        .calendar_backend
        .list_events()
        .map_err(|e| format!("first-boot hot sync: calendar list failed: {e:?}"))?;
    let calendar_synced = {
        let mut conn = sqlite.lock().expect("sqlite lock");
        crate::calendar_store::record_calendar_sync(
            &mut conn,
            &events,
            crate::calendar_store::CALENDAR_SOURCE_ID,
            &state.origin_device_id,
        )
        .map_err(|e| format!("first-boot hot sync: calendar record failed: {e}"))?
        .synced_count
    };
    // Contacts: same shape as `POST /api/contacts/sync`.
    let contacts = state
        .contacts_source
        .contacts(usize::MAX, 0)
        .map_err(|e| format!("first-boot hot sync: contacts list failed: {e:?}"))?;
    let contacts_synced = {
        let mut conn = sqlite.lock().expect("sqlite lock");
        crate::contacts_sync::record_sync(
            &mut conn,
            &contacts,
            crate::contacts_sync::CONTACTS_SOURCE_ID,
            &state.origin_device_id,
        )
        .map_err(|e| format!("first-boot hot sync: contacts record failed: {e}"))?
        .synced_count
    };
    // All three legs succeeded: set the mark, then wake
    // the vector backfill for the new chunks (no-op
    // without a loaded model, no-op while one runs).
    {
        let mut conn = sqlite.lock().expect("sqlite lock");
        mark_first_boot_hot_sync_done(&mut conn)?;
    }
    crate::vector_backfill::spawn_vector_backfill(state);
    Ok(FirstBootHotSyncReport {
        already_done: false,
        mail_synced,
        calendar_synced,
        contacts_synced,
    })
}

/// Spawn the first-boot hot sync as a background task
/// (called from `main.rs` next to the search / vector
/// backfill spawns). Never blocks startup, never
/// panics: a failure only logs — the mark stays unset
/// and the next start retries.
pub fn spawn_first_boot_hot_sync(state: &AppState) {
    let owned = state.clone();
    tokio::spawn(async move {
        match run_first_boot_hot_sync(&owned) {
            Ok(report) if report.already_done => {}
            Ok(report) => {
                eprintln!(
                    "[first-boot] hot sync done: mail={} calendar={} contacts={}",
                    report.mail_synced, report.calendar_synced, report.contacts_synced
                );
            }
            Err(detail) => {
                eprintln!("[first-boot] hot sync failed: {detail} (retries on next start)");
            }
        }
    });
}
