//! sqlite_store::sources — split from sqlite_store.rs in R0
//! (zero behavior change; pure file move).

use super::*;

/// One row of `sources`.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct SourceRow {
    pub source_id: String,
    pub kind: String,
    pub display_name: String,
    pub config_json: String,
    pub scope: String,
    pub health: String,
    pub cursor: String,
    pub dedup_key: String,
    pub status: String,
    pub created_ms: i64,
    pub updated_ms: i64,
    pub origin_device_id: String,
}

const SOURCE_COLS: &str =
    "source_id, kind, display_name, config_json, scope, health, cursor, dedup_key, status, created_ms, updated_ms, origin_device_id";

fn source_from_row(row: &rusqlite::Row<'_>) -> rusqlite::Result<SourceRow> {
    Ok(SourceRow {
        source_id: row.get(0)?,
        kind: row.get(1)?,
        display_name: row.get(2)?,
        config_json: row.get(3)?,
        scope: row.get(4)?,
        health: row.get(5)?,
        cursor: row.get(6)?,
        dedup_key: row.get(7)?,
        status: row.get(8)?,
        created_ms: row.get(9)?,
        updated_ms: row.get(10)?,
        origin_device_id: row.get(11)?,
    })
}

/// Register a source row, first-write-wins: when a row
/// with the same `source_id` already exists it is
/// returned untouched (no rewrite, no second event) and
/// `inserted` is false. A fresh insert and its
/// `source.registered` event commit in one transaction;
/// the payload is the post-state row serialization, same
/// shape as the policy/mandate events.
pub fn register_source_tx(
    tx: &rusqlite::Transaction<'_>,
    row: &SourceRow,
    origin_device_id: &str,
) -> Result<(SourceRow, bool), String> {
    let changed = tx
        .execute(
            "INSERT OR IGNORE INTO sources (source_id, kind, display_name, config_json, scope, health, cursor, dedup_key, status, created_ms, updated_ms, origin_device_id)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12)",
            params![
                row.source_id,
                row.kind,
                row.display_name,
                row.config_json,
                row.scope,
                row.health,
                row.cursor,
                row.dedup_key,
                row.status,
                row.created_ms,
                row.updated_ms,
                row.origin_device_id,
            ],
        )
        .map_err(err)?;
    if changed == 0 {
        let existing: SourceRow = tx
            .query_row(
                &format!("SELECT {SOURCE_COLS} FROM sources WHERE source_id = ?1"),
                params![row.source_id],
                source_from_row,
            )
            .map_err(err)?;
        return Ok((existing, false));
    }
    let payload = serde_json::to_string(row).map_err(|e| e.to_string())?;
    append_event(
        tx,
        "source",
        &row.source_id,
        "source.registered",
        &payload,
        origin_device_id,
        row.created_ms,
        1,
    )?;
    Ok((row.clone(), true))
}

/// All source rows, insertion order (rowid): the list
/// shows every status — a disconnected source is still
/// registered and readable, same as an archived goal's
/// detail (unlike the goals list, which hides archived
/// rows, disconnect is a live-state flag, not an archive).
pub fn list_sources(conn: &Connection) -> Result<Vec<SourceRow>, String> {
    let mut stmt = conn
        .prepare(&format!("SELECT {SOURCE_COLS} FROM sources ORDER BY rowid ASC"))
        .map_err(err)?;
    let rows = stmt
        .query_map([], source_from_row)
        .map_err(err)?
        .collect::<Result<Vec<_>, _>>()
        .map_err(err)?;
    Ok(rows)
}

pub fn get_source(conn: &Connection, source_id: &str) -> Result<Option<SourceRow>, String> {
    conn.query_row(
        &format!("SELECT {SOURCE_COLS} FROM sources WHERE source_id = ?1"),
        params![source_id],
        source_from_row,
    )
    .optional()
    .map_err(err)
}

/// Flip one source row's status and record the matching
/// event in the same transaction. Re-flipping to the
/// status the row already has is a 200 no-op (same as the
/// goal re-archive): no rewrite, no second event.
/// Disconnect is a flag flip only — the source's live
/// state stops updating, its history Effect/Inbox rows
/// are untouched, and nothing is deleted (Q-D1-42).
/// Reconnect is the reverse flip; it reuses the
/// `source.registered` event type (the plan names no
/// separate reconnect event) so the fold invariant —
/// last event payload == table row — still holds.
fn set_source_status_tx(
    tx: &rusqlite::Transaction<'_>,
    source_id: &str,
    status: &str,
    event_type: &str,
    origin_device_id: &str,
) -> Result<Option<SourceRow>, String> {
    let current: Option<SourceRow> = tx
        .query_row(
            &format!("SELECT {SOURCE_COLS} FROM sources WHERE source_id = ?1"),
            params![source_id],
            source_from_row,
        )
        .optional()
        .map_err(err)?;
    let Some(row) = current else {
        return Ok(None);
    };
    if row.status == status {
        return Ok(Some(row));
    }
    let now = now_ms() as i64;
    tx.execute(
        "UPDATE sources SET status = ?1, updated_ms = ?2 WHERE source_id = ?3",
        params![status, now, source_id],
    )
    .map_err(err)?;
    let updated: SourceRow = tx
        .query_row(
            &format!("SELECT {SOURCE_COLS} FROM sources WHERE source_id = ?1"),
            params![source_id],
            source_from_row,
        )
        .map_err(err)?;
    let payload = serde_json::to_string(&updated).map_err(|e| e.to_string())?;
    append_event(
        tx,
        "source",
        &updated.source_id,
        event_type,
        &payload,
        origin_device_id,
        now,
        1,
    )?;
    Ok(Some(updated))
}

pub fn disconnect_source(
    conn: &mut Connection,
    source_id: &str,
    origin_device_id: &str,
) -> Result<Option<SourceRow>, String> {
    let tx = conn.transaction().map_err(err)?;
    let row = set_source_status_tx(&tx, source_id, "disconnected", "source.disconnected", origin_device_id)?;
    if row.is_some() {
        // D1-5 (Q-D1-54): source-cleanup cascade — the
        // tombstones and their `memory.deleted` events
        // commit in the same transaction as the flag
        // flip. Idempotent: a re-disconnect finds no
        // live memory naming this source, so it writes
        // nothing. Memories of other sources are
        // untouched, and nothing goes into Inbox.
        crate::memory_store::tombstone_memories_for_source_tx(&tx, source_id, origin_device_id)?;
    }
    tx.commit().map_err(err)?;
    Ok(row)
}

pub fn reconnect_source(
    conn: &mut Connection,
    source_id: &str,
    origin_device_id: &str,
) -> Result<Option<SourceRow>, String> {
    let tx = conn.transaction().map_err(err)?;
    let row = set_source_status_tx(&tx, source_id, "active", "source.registered", origin_device_id)?;
    tx.commit().map_err(err)?;
    Ok(row)
}

/// Advance a source row's `cursor` only when the value
/// actually changes (a no-op write would move
/// `updated_ms` without a matching event and break the
/// fold). The update deliberately leaves `updated_ms`
/// alone: the cursor is a consumption high-water mark,
/// not registration state, and the change itself is
/// timestamped by the `file.changed` events — so the
/// fold (which excludes only `cursor`) still holds.
pub fn update_source_cursor_tx(
    tx: &rusqlite::Transaction<'_>,
    source_id: &str,
    cursor: &str,
) -> Result<bool, String> {
    let changed = tx
        .execute(
            "UPDATE sources SET cursor = ?1 WHERE source_id = ?2 AND cursor != ?1",
            params![cursor, source_id],
        )
        .map_err(err)?;
    Ok(changed > 0)
}

pub fn update_source_cursor(
    conn: &mut Connection,
    source_id: &str,
    cursor: &str,
) -> Result<bool, String> {
    let tx = conn.transaction().map_err(err)?;
    let changed = update_source_cursor_tx(&tx, source_id, cursor)?;
    tx.commit().map_err(err)?;
    Ok(changed)
}

