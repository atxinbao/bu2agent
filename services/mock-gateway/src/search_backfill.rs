//! R1 search backfill (Q-R1-02 (a)): rows synced
//! before R1 carry only a body hash, and the four
//! sync paths skip existing rows — so history is
//! indexed by an independent re-read, not by
//! re-syncing. The background loop processes one
//! batch of 50 rows per source with at least 5 s
//! between batches (no AppleScript flood), records
//! progress in the `search_backfill_state` cursor
//! table (resumable after a crash or restart), and
//! shares its re-read code with the manual trigger
//! (`POST /api/search/backfill`).
//!
//! Driver note: the AO-2 `agent_timers` mechanism was
//! NOT reused as the driver — timers fire user-facing
//! wake prompts (`wake_driver.rs`), not silent
//! background jobs. The observable behaviour the
//! brief requires (background batches, 5 s gaps,
//! resumable cursor, manual trigger) is preserved;
//! the driver is a plain background task started at
//! gateway startup (`spawn_search_backfill`, called
//! from `main.rs`) and by the manual endpoint.

use std::collections::HashMap;
use std::time::Duration;

use crate::calendar_backend::CalendarError;
use crate::contacts_source::ContactsError;
use crate::mail_source::MailError;
use crate::notes_source::NotesError;
use crate::server::AppState;
use crate::sqlite_store::{
    advance_backfill_cursor, get_backfill_state, index_source_payload, join_title_body,
    list_backfill_states, now_ms, IndexInput, SEARCH_SOURCES, SOURCE_CALENDAR, SOURCE_CONTACTS,
    SOURCE_MAIL, SOURCE_NOTES,
};

/// Rows per backfill batch (Q-R1-02).
pub const BACKFILL_BATCH_SIZE: i64 = 50;

/// Minimum gap between batches (Q-R1-02: ≥5 s, so a
/// multi-thousand-mail backfill never floods
/// AppleScript). Overridable for tests via
/// `MOCK_SEARCH_BACKFILL_GAP_MS` (the NS-4
/// `MOCK_FILES_COLLECT_TIMEOUT_MS` precedent); an
/// unparsable value falls back to the default.
fn backfill_batch_gap() -> Duration {
    std::env::var("MOCK_SEARCH_BACKFILL_GAP_MS")
        .ok()
        .and_then(|value| value.trim().parse::<u64>().ok())
        .map(Duration::from_millis)
        .unwrap_or(Duration::from_secs(5))
}

/// One processed batch. `None` from
/// `run_backfill_batch` means every source is done.
pub struct BackfillBatch {
    pub source_type: &'static str,
    pub indexed: usize,
    pub skipped: usize,
    pub done: bool,
}

/// The next source that still has work, in
/// `SEARCH_SOURCES` order. `None` when all four
/// sources are done.
fn next_incomplete_source(
    conn: &rusqlite::Connection,
) -> Result<Option<&'static str>, String> {
    let states = list_backfill_states(conn)?;
    Ok(SEARCH_SOURCES.iter().copied().find(|source| {
        !states
            .iter()
            .any(|state| state.source_type == *source && state.done)
    }))
}

/// Record a failed batch against its source's cursor
/// row (the cursor does not move — the next run
/// retries from the same position).
fn record_backfill_error(
    conn: &mut rusqlite::Connection,
    source_type: &str,
    detail: &str,
) -> Result<(), String> {
    let state = get_backfill_state(conn, source_type)?;
    let (last_rowid, last_source_id) = state
        .as_ref()
        .map(|state| (state.last_rowid, state.last_source_id.clone()))
        .unwrap_or((0, String::new()));
    let tx = conn.transaction().map_err(|e| e.to_string())?;
    advance_backfill_cursor(
        &tx,
        source_type,
        last_rowid,
        &last_source_id,
        0,
        false,
        Some(detail),
        now_ms() as i64,
    )?;
    tx.commit().map_err(|e| e.to_string())?;
    Ok(())
}

/// Advance one source's cursor past one examined row
/// in its own transaction (one transaction per row,
/// so a crash resumes at the next unindexed row).
fn advance_one(
    conn: &mut rusqlite::Connection,
    source_type: &str,
    rowid: i64,
    source_id: &str,
    indexed: bool,
    done: bool,
) -> Result<(), String> {
    let tx = conn.transaction().map_err(|e| e.to_string())?;
    advance_backfill_cursor(
        &tx,
        source_type,
        rowid,
        source_id,
        if indexed { 1 } else { 0 },
        done,
        None,
        now_ms() as i64,
    )?;
    tx.commit().map_err(|e| e.to_string())?;
    Ok(())
}

/// Count the rows of one source that still lack a
/// payload above the cursor.
fn missing_count(
    conn: &rusqlite::Connection,
    source_type: &str,
    after_rowid: i64,
) -> Result<i64, String> {
    let (table, id_col) = match source_type {
        "mail" => ("mail_messages", "message_id"),
        "notes" => ("notes", "note_id"),
        "contacts" => ("contacts", "contact_id"),
        "calendar" => ("calendar_events", "event_id"),
        _ => return Err(format!("unknown backfill source {source_type}")),
    };
    let sql = format!(
        "SELECT COUNT(*) FROM {table}
         WHERE rowid > ?1 AND deleted = 0
           AND NOT EXISTS (SELECT 1 FROM source_payloads
                           WHERE source_type = ?2 AND source_id = {table}.{id_col})"
    );
    // Calendar rows have no `deleted` column (the
    // write path never tombstones them); the clause
    // above would fail there, so calendar counts
    // without it.
    let sql = if source_type == "calendar" {
        format!(
            "SELECT COUNT(*) FROM {table}
             WHERE rowid > ?1
               AND NOT EXISTS (SELECT 1 FROM source_payloads
                               WHERE source_type = ?2 AND source_id = {table}.{id_col})"
        )
    } else {
        sql
    };
    conn.query_row(&sql, rusqlite::params![after_rowid, source_type], |row| {
        row.get(0)
    })
    .map_err(|e| e.to_string())
}

struct MissingMail {
    rowid: i64,
    message_id: String,
    native_id: String,
    date_ms: i64,
    created_ms: i64,
}

struct MissingNote {
    rowid: i64,
    note_id: String,
    native_id: String,
    folder: String,
    name: String,
    updated_ms: i64,
}

struct MissingContact {
    rowid: i64,
    contact_id: String,
    native_id: String,
    updated_ms: i64,
}

struct MissingEvent {
    rowid: i64,
    event_id: String,
}

/// Mail batch: re-read each missing message body
/// (one osascript call per message, the `fetch_window`
/// cost — hence the 50-row batch and the 5 s gap). A
/// message that vanished since its sync is a benign
/// skip; any other source failure aborts the batch.
fn backfill_mail_batch(
    state: &AppState,
    after_rowid: i64,
) -> Result<(usize, usize), String> {
    let Some(sqlite) = &state.sqlite else {
        return Err("sqlite not configured".to_string());
    };
    let missing: Vec<MissingMail> = {
        let conn = sqlite.lock().expect("sqlite lock");
        let mut stmt = conn
            .prepare(
                "SELECT rowid, message_id, native_id, date_ms, created_ms
                 FROM mail_messages
                 WHERE rowid > ?1 AND deleted = 0
                   AND NOT EXISTS (SELECT 1 FROM source_payloads
                                   WHERE source_type = 'mail' AND source_id = mail_messages.message_id)
                 ORDER BY rowid ASC LIMIT ?2",
            )
            .map_err(|e| e.to_string())?;
        let rows = stmt
            .query_map(
                rusqlite::params![after_rowid, BACKFILL_BATCH_SIZE],
                |row| {
                    Ok(MissingMail {
                        rowid: row.get(0)?,
                        message_id: row.get(1)?,
                        native_id: row.get(2)?,
                        date_ms: row.get(3)?,
                        created_ms: row.get(4)?,
                    })
                },
            )
            .map_err(|e| e.to_string())?
            .collect::<Result<Vec<_>, _>>()
            .map_err(|e| e.to_string())?;
        rows
    };
    let mut indexed = 0usize;
    let mut skipped = 0usize;
    for row in &missing {
        match state.mail_source.message(&row.native_id) {
            Ok(message) => {
                let occurred_at = if row.date_ms > 0 {
                    row.date_ms
                } else {
                    row.created_ms
                };
                let mut conn = sqlite.lock().expect("sqlite lock");
                let tx = conn.transaction().map_err(|e| e.to_string())?;
                let fresh = index_source_payload(
                    &tx,
                    &IndexInput {
                        source_type: SOURCE_MAIL,
                        source_id: row.message_id.clone(),
                        native_id: row.native_id.clone(),
                        title: message.subject.clone(),
                        heading_path: message.subject.clone(),
                        body_text: join_title_body(&message.subject, &message.body_text),
                        occurred_at,
                        origin_device_id: state.origin_device_id.clone(),
                    },
                    now_ms() as i64,
                )?;
                advance_backfill_cursor(
                    &tx,
                    SOURCE_MAIL,
                    row.rowid,
                    &row.message_id,
                    if fresh { 1 } else { 0 },
                    false,
                    None,
                    now_ms() as i64,
                )?;
                tx.commit().map_err(|e| e.to_string())?;
                if fresh {
                    indexed += 1;
                } else {
                    skipped += 1;
                }
            }
            Err(MailError::NotFound(_)) => {
                let mut conn = sqlite.lock().expect("sqlite lock");
                advance_one(
                    &mut conn,
                    SOURCE_MAIL,
                    row.rowid,
                    &row.message_id,
                    false,
                    false,
                )?;
                skipped += 1;
            }
            Err(detail) => return Err(format!("mail backfill re-read failed: {detail:?}")),
        }
    }
    Ok((indexed, skipped))
}

/// Notes batch: one dump per folder in the batch
/// (cheap — a folder dump returns every note), then
/// match by native id. A locked note or a note that
/// left its folder is a benign skip.
fn backfill_notes_batch(
    state: &AppState,
    after_rowid: i64,
) -> Result<(usize, usize), String> {
    let Some(sqlite) = &state.sqlite else {
        return Err("sqlite not configured".to_string());
    };
    let missing: Vec<MissingNote> = {
        let conn = sqlite.lock().expect("sqlite lock");
        let mut stmt = conn
            .prepare(
                "SELECT rowid, note_id, native_id, folder, name, updated_ms
                 FROM notes
                 WHERE rowid > ?1 AND deleted = 0
                   AND NOT EXISTS (SELECT 1 FROM source_payloads
                                   WHERE source_type = 'notes' AND source_id = notes.note_id)
                 ORDER BY rowid ASC LIMIT ?2",
            )
            .map_err(|e| e.to_string())?;
        let rows = stmt
            .query_map(
                rusqlite::params![after_rowid, BACKFILL_BATCH_SIZE],
                |row| {
                    Ok(MissingNote {
                        rowid: row.get(0)?,
                        note_id: row.get(1)?,
                        native_id: row.get(2)?,
                        folder: row.get(3)?,
                        name: row.get(4)?,
                        updated_ms: row.get(5)?,
                    })
                },
            )
            .map_err(|e| e.to_string())?
            .collect::<Result<Vec<_>, _>>()
            .map_err(|e| e.to_string())?;
        rows
    };
    // One dump per folder in this batch.
    let mut folders: Vec<&str> = missing.iter().map(|row| row.folder.as_str()).collect();
    folders.sort_unstable();
    folders.dedup();
    let mut by_native: HashMap<String, crate::notes_source::NoteView> = HashMap::new();
    for folder in folders {
        match state.notes_source.list_notes(folder) {
            Ok(notes) => {
                for note in notes {
                    by_native.insert(note.native_id.clone(), note);
                }
            }
            Err(NotesError::NotFound) => continue,
            Err(detail) => return Err(format!("notes backfill re-read failed: {detail:?}")),
        }
    }
    let mut indexed = 0usize;
    let mut skipped = 0usize;
    for row in &missing {
        let view = by_native.get(&row.native_id);
        let usable = view.filter(|view| !view.password_protected);
        match usable {
            Some(view) => {
                let mut conn = sqlite.lock().expect("sqlite lock");
                let tx = conn.transaction().map_err(|e| e.to_string())?;
                let fresh = index_source_payload(
                    &tx,
                    &IndexInput {
                        source_type: SOURCE_NOTES,
                        source_id: row.note_id.clone(),
                        native_id: row.native_id.clone(),
                        title: row.name.clone(),
                        heading_path: format!("{}/{}", row.folder, row.name),
                        body_text: join_title_body(&row.name, &view.plaintext),
                        // The row's own updated_ms: a backfilled
                        // old note must not look fresh for decay.
                        occurred_at: row.updated_ms,
                        origin_device_id: state.origin_device_id.clone(),
                    },
                    now_ms() as i64,
                )?;
                advance_backfill_cursor(
                    &tx,
                    SOURCE_NOTES,
                    row.rowid,
                    &row.note_id,
                    if fresh { 1 } else { 0 },
                    false,
                    None,
                    now_ms() as i64,
                )?;
                tx.commit().map_err(|e| e.to_string())?;
                if fresh {
                    indexed += 1;
                } else {
                    skipped += 1;
                }
            }
            None => {
                let mut conn = sqlite.lock().expect("sqlite lock");
                advance_one(
                    &mut conn,
                    SOURCE_NOTES,
                    row.rowid,
                    &row.note_id,
                    false,
                    false,
                )?;
                skipped += 1;
            }
        }
    }
    Ok((indexed, skipped))
}

/// Contacts batch: one dump (cheap), then match by
/// native id. A card that left the source is a
/// benign skip.
fn backfill_contacts_batch(
    state: &AppState,
    after_rowid: i64,
) -> Result<(usize, usize), String> {
    let Some(sqlite) = &state.sqlite else {
        return Err("sqlite not configured".to_string());
    };
    let missing: Vec<MissingContact> = {
        let conn = sqlite.lock().expect("sqlite lock");
        let mut stmt = conn
            .prepare(
                "SELECT rowid, contact_id, native_id, updated_ms
                 FROM contacts
                 WHERE rowid > ?1 AND deleted = 0
                   AND NOT EXISTS (SELECT 1 FROM source_payloads
                                   WHERE source_type = 'contacts' AND source_id = contacts.contact_id)
                 ORDER BY rowid ASC LIMIT ?2",
            )
            .map_err(|e| e.to_string())?;
        let rows = stmt
            .query_map(
                rusqlite::params![after_rowid, BACKFILL_BATCH_SIZE],
                |row| {
                    Ok(MissingContact {
                        rowid: row.get(0)?,
                        contact_id: row.get(1)?,
                        native_id: row.get(2)?,
                        updated_ms: row.get(3)?,
                    })
                },
            )
            .map_err(|e| e.to_string())?
            .collect::<Result<Vec<_>, _>>()
            .map_err(|e| e.to_string())?;
        rows
    };
    // R4 W1 fix, Q-W1-06 (a): nothing missing means
    // no reason to dump the whole address book — the
    // caller flips the source to done when its own
    // missing_count is 0, so returning (0, 0) here is
    // safe and skips the (potentially timing-out) dump
    // entirely.
    if missing.is_empty() {
        return Ok((0, 0));
    }
    let by_native: HashMap<String, crate::contacts_source::ContactView> =
        match state.contacts_source.contacts(usize::MAX, 0) {
            Ok(contacts) => contacts
                .into_iter()
                .map(|view| (view.native_id.clone(), view))
                .collect(),
            Err(ContactsError::NotFound(_)) => HashMap::new(),
            Err(detail) => {
                return Err(format!("contacts backfill re-read failed: {detail:?}"));
            }
        };
    let mut indexed = 0usize;
    let mut skipped = 0usize;
    for row in &missing {
        match by_native.get(&row.native_id) {
            Some(view) => {
                let mut conn = sqlite.lock().expect("sqlite lock");
                let tx = conn.transaction().map_err(|e| e.to_string())?;
                let fresh = index_source_payload(
                    &tx,
                    &crate::contacts_sync::contact_index_input(
                        view,
                        &row.contact_id,
                        &state.origin_device_id,
                        // The row's own updated_ms: a backfilled
                        // old card must not look fresh for decay.
                        // (The helper's time feeds occurred_at
                        // only; the index-write now is passed
                        // separately below.)
                        row.updated_ms,
                    ),
                    now_ms() as i64,
                )?;
                advance_backfill_cursor(
                    &tx,
                    SOURCE_CONTACTS,
                    row.rowid,
                    &row.contact_id,
                    if fresh { 1 } else { 0 },
                    false,
                    None,
                    now_ms() as i64,
                )?;
                tx.commit().map_err(|e| e.to_string())?;
                if fresh {
                    indexed += 1;
                } else {
                    skipped += 1;
                }
            }
            None => {
                let mut conn = sqlite.lock().expect("sqlite lock");
                advance_one(
                    &mut conn,
                    SOURCE_CONTACTS,
                    row.rowid,
                    &row.contact_id,
                    false,
                    false,
                )?;
                skipped += 1;
            }
        }
    }
    Ok((indexed, skipped))
}

/// Calendar batch: one `get_event` per missing row.
/// A vanished event is a benign skip; any other
/// backend failure aborts the batch.
fn backfill_calendar_batch(
    state: &AppState,
    after_rowid: i64,
) -> Result<(usize, usize), String> {
    let Some(sqlite) = &state.sqlite else {
        return Err("sqlite not configured".to_string());
    };
    let missing: Vec<MissingEvent> = {
        let conn = sqlite.lock().expect("sqlite lock");
        let mut stmt = conn
            .prepare(
                "SELECT rowid, event_id
                 FROM calendar_events
                 WHERE rowid > ?1
                   AND NOT EXISTS (SELECT 1 FROM source_payloads
                                   WHERE source_type = 'calendar' AND source_id = calendar_events.event_id)
                 ORDER BY rowid ASC LIMIT ?2",
            )
            .map_err(|e| e.to_string())?;
        let rows = stmt
            .query_map(
                rusqlite::params![after_rowid, BACKFILL_BATCH_SIZE],
                |row| {
                    Ok(MissingEvent {
                        rowid: row.get(0)?,
                        event_id: row.get(1)?,
                    })
                },
            )
            .map_err(|e| e.to_string())?
            .collect::<Result<Vec<_>, _>>()
            .map_err(|e| e.to_string())?;
        rows
    };
    let mut indexed = 0usize;
    let mut skipped = 0usize;
    for row in &missing {
        match state.calendar_backend.get_event(&row.event_id) {
            Ok(Some(event)) => {
                let mut parts: Vec<&str> = Vec::new();
                if let Some(location) =
                    event.location.as_deref().filter(|s| !s.trim().is_empty())
                {
                    parts.push(location);
                }
                if let Some(notes) = event.notes.as_deref().filter(|s| !s.trim().is_empty()) {
                    parts.push(notes);
                }
                let mut conn = sqlite.lock().expect("sqlite lock");
                let tx = conn.transaction().map_err(|e| e.to_string())?;
                let fresh = index_source_payload(
                    &tx,
                    &IndexInput {
                        source_type: SOURCE_CALENDAR,
                        source_id: row.event_id.clone(),
                        native_id: row.event_id.clone(),
                        title: event.title.clone(),
                        heading_path: event.title.clone(),
                        body_text: join_title_body(&event.title, &parts.join("\n")),
                        occurred_at: event.start_ms,
                        origin_device_id: state.origin_device_id.clone(),
                    },
                    now_ms() as i64,
                )?;
                advance_backfill_cursor(
                    &tx,
                    SOURCE_CALENDAR,
                    row.rowid,
                    &row.event_id,
                    if fresh { 1 } else { 0 },
                    false,
                    None,
                    now_ms() as i64,
                )?;
                tx.commit().map_err(|e| e.to_string())?;
                if fresh {
                    indexed += 1;
                } else {
                    skipped += 1;
                }
            }
            Ok(None) => {
                let mut conn = sqlite.lock().expect("sqlite lock");
                advance_one(
                    &mut conn,
                    SOURCE_CALENDAR,
                    row.rowid,
                    &row.event_id,
                    false,
                    false,
                )?;
                skipped += 1;
            }
            Err(CalendarError::NotFound) => {
                let mut conn = sqlite.lock().expect("sqlite lock");
                advance_one(
                    &mut conn,
                    SOURCE_CALENDAR,
                    row.rowid,
                    &row.event_id,
                    false,
                    false,
                )?;
                skipped += 1;
            }
            Err(detail) => {
                return Err(format!("calendar backfill re-read failed: {detail:?}"));
            }
        }
    }
    Ok((indexed, skipped))
}

/// Run one batch (≤50 rows) for the next incomplete
/// source, in `SEARCH_SOURCES` order. Returns `None`
/// when every source is done. A batch that finds no
/// missing row flips its source to done; a batch
/// that fails records the error against the source's
/// cursor and leaves the cursor unmoved, so the next
/// run retries from the same position.
pub fn run_backfill_batch(state: &AppState) -> Result<Option<BackfillBatch>, String> {
    let Some(sqlite) = &state.sqlite else {
        return Err("sqlite not configured".to_string());
    };
    let (source_type, after_rowid) = {
        let conn = sqlite.lock().expect("sqlite lock");
        let Some(source_type) = next_incomplete_source(&conn)? else {
            return Ok(None);
        };
        let cursor = get_backfill_state(&conn, source_type)?
            .map(|state| state.last_rowid)
            .unwrap_or(0);
        (source_type, cursor)
    };
    let outcome = match source_type {
        "mail" => backfill_mail_batch(state, after_rowid),
        "notes" => backfill_notes_batch(state, after_rowid),
        "contacts" => backfill_contacts_batch(state, after_rowid),
        "calendar" => backfill_calendar_batch(state, after_rowid),
        _ => return Err(format!("unknown backfill source {source_type}")),
    };
    let (indexed, skipped) = match outcome {
        Ok(counts) => counts,
        Err(detail) => {
            let mut conn = sqlite.lock().expect("sqlite lock");
            let _ = record_backfill_error(&mut conn, source_type, &detail);
            return Err(detail);
        }
    };
    // Nothing was missing in this batch (or the batch
    // just consumed the tail): flip the source to done
    // when no missing row remains above the cursor.
    let done = {
        let conn = sqlite.lock().expect("sqlite lock");
        let cursor = get_backfill_state(&conn, source_type)?
            .map(|state| state.last_rowid)
            .unwrap_or(0);
        missing_count(&conn, source_type, cursor)? == 0
    };
    if done {
        let mut conn = sqlite.lock().expect("sqlite lock");
        let state_row = get_backfill_state(&conn, source_type)?;
        let (last_rowid, last_source_id) = state_row
            .as_ref()
            .map(|state| (state.last_rowid, state.last_source_id.clone()))
            .unwrap_or((0, String::new()));
        let tx = conn.transaction().map_err(|e| e.to_string())?;
        advance_backfill_cursor(
            &tx,
            source_type,
            last_rowid,
            &last_source_id,
            0,
            true,
            None,
            now_ms() as i64,
        )?;
        tx.commit().map_err(|e| e.to_string())?;
    }
    Ok(Some(BackfillBatch {
        source_type,
        indexed,
        skipped,
        done,
    }))
}

/// The background loop: batches until every source is
/// done, sleeping at least 5 s between batches. A
/// failed batch stops the loop (the error is already
/// recorded against the cursor; the next startup or
/// manual trigger retries). Clears the running flag
/// on every exit path.
async fn run_backfill_loop(state: AppState) {
    loop {
        let step = {
            let owned = state.clone();
            tokio::task::spawn_blocking(move || run_backfill_batch(&owned)).await
        };
        match step {
            Ok(Ok(None)) => break,
            Ok(Ok(Some(_))) => tokio::time::sleep(backfill_batch_gap()).await,
            Ok(Err(detail)) => {
                eprintln!("warning: search backfill batch failed ({detail})");
                break;
            }
            Err(_) => {
                eprintln!("warning: search backfill task failed");
                break;
            }
        }
    }
    *state
        .search_backfill_running
        .lock()
        .expect("backfill lock") = false;
}

/// Start the background backfill loop if one is not
/// already running. Idempotent: a second call while
/// running is a no-op. Called at gateway startup
/// (`main.rs`) and by `POST /api/search/backfill`.
pub fn spawn_search_backfill(state: &AppState) {
    {
        let mut running = state
            .search_backfill_running
            .lock()
            .expect("backfill lock");
        if *running {
            return;
        }
        *running = true;
    }
    let owned = state.clone();
    tokio::spawn(async move {
        run_backfill_loop(owned).await;
    });
}
