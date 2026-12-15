//! sqlite_store::agent_events — split from sqlite_store.rs in R0
//! (zero behavior change; pure file move).

use super::*;

/// AO-1 (Q-AO-04/05/06): the event inbox. One
/// `agent_events` row per ingested event (see
/// SCHEMA_V22): the internal source that produced
/// it, the source's own event id (UNIQUE — the
/// dedupe key), a summary + pointer payload (never
/// raw text, red line 7), and the optional session
/// the event belongs to. Status words: `pending`
/// (queued) → `claimed` (a driver owns it) → `done`
/// / `failed` (terminal). `failed` never
/// auto-retries (honest rules); the failure is
/// written to the events audit by `fail_agent_event`
/// (test A4). The inbox is a queue, not an audit
/// log and not an attention row: ingest writes the
/// fact record only — no Effect, no approval, no
/// Inbox row, no Outbox row (the D1-6a mail-sync
/// posture) — and the table has no JSONL export
/// (the `plans` precedent — SQLite-only).
///
/// AO1-J1: `session_id` is nullable; the
/// single-session gate applies only when it is
/// non-null (a NULL-session event claims
/// independently — there is no session to gate on).
/// AO1-J5: `delivered_ms` is set only on the done
/// transition (the event left the queue delivered);
/// a failed event keeps it NULL.
const AGENT_EVENT_COLS: &str = "event_id, seq, source_kind, source_event_id, payload_summary_json, session_id, status, created_ms, claimed_ms, delivered_ms";

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AgentEventRow {
    pub event_id: String,
    pub seq: i64,
    pub source_kind: String,
    pub source_event_id: String,
    pub payload_summary_json: String,
    pub session_id: Option<String>,
    pub status: String,
    pub created_ms: i64,
    pub claimed_ms: Option<i64>,
    pub delivered_ms: Option<i64>,
}

fn agent_event_from_row(row: &rusqlite::Row<'_>) -> rusqlite::Result<AgentEventRow> {
    Ok(AgentEventRow {
        event_id: row.get(0)?,
        seq: row.get(1)?,
        source_kind: row.get(2)?,
        source_event_id: row.get(3)?,
        payload_summary_json: row.get(4)?,
        session_id: row.get(5)?,
        status: row.get(6)?,
        created_ms: row.get(7)?,
        claimed_ms: row.get(8)?,
        delivered_ms: row.get(9)?,
    })
}

/// The events-audit payload for an agent event:
/// ids + status only (red line 7 — the payload
/// passes through `redact_event_payload` anyway,
/// but it must not need it). `source_kind` /
/// `source_event_id` are allowlisted with reasons
/// (AO1-J3).
fn agent_event_audit_payload(row: &AgentEventRow) -> String {
    canonical_json(&serde_json::json!({
        "event_id": row.event_id,
        "source_kind": row.source_kind,
        "source_event_id": row.source_event_id,
        "status": row.status,
    }))
}

/// Ingest one event. `INSERT OR IGNORE` on the
/// `UNIQUE(source_event_id)` constraint: a
/// re-delivered trigger returns the existing row
/// with `deduped: true` and writes nothing (the
/// `insert_inbox` precedent). Returns the row and
/// whether it already existed. Appends
/// `agent_event.created` to the events audit on a
/// fresh insert only (AO1-J4). All writers run
/// under the single SQLite mutex, so the
/// `next_seq_for` + insert pair inside this one
/// transaction cannot interleave with another
/// ingest.
pub fn ingest_agent_event(
    conn: &mut Connection,
    source_kind: &str,
    source_event_id: &str,
    payload_summary_json: &str,
    session_id: Option<&str>,
    origin_device_id: &str,
) -> Result<(AgentEventRow, bool), String> {
    let tx = conn.transaction().map_err(err)?;
    let seq = next_seq_for(&tx, "agent_events", "event_id")?;
    let now = now_ms() as i64;
    let event_id = format!("agent-event-{seq}");
    let changed = tx
        .execute(
            &format!(
                "INSERT OR IGNORE INTO agent_events ({AGENT_EVENT_COLS})
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6, 'pending', ?7, NULL, NULL)"
            ),
            params![
                event_id,
                seq,
                source_kind,
                source_event_id,
                payload_summary_json,
                session_id,
                now,
            ],
        )
        .map_err(err)?;
    if changed == 0 {
        let existing = tx
            .query_row(
                &format!(
                    "SELECT {AGENT_EVENT_COLS} FROM agent_events WHERE source_event_id = ?1"
                ),
                params![source_event_id],
                agent_event_from_row,
            )
            .map_err(err)?;
        tx.commit().map_err(err)?;
        return Ok((existing, true));
    }
    let row = AgentEventRow {
        event_id: event_id.clone(),
        seq,
        source_kind: source_kind.to_string(),
        source_event_id: source_event_id.to_string(),
        payload_summary_json: payload_summary_json.to_string(),
        session_id: session_id.map(str::to_string),
        status: "pending".to_string(),
        created_ms: now,
        claimed_ms: None,
        delivered_ms: None,
    };
    append_event(
        &tx,
        "agent_event",
        &event_id,
        "agent_event.created",
        &agent_event_audit_payload(&row),
        origin_device_id,
        now,
        1,
    )?;
    tx.commit().map_err(err)?;
    Ok((row, false))
}

/// Atomically claim a pending event for a driver.
/// One SQL statement, so two drivers racing the
/// same row serialize on the write: exactly one
/// sees `true` (the `mark_worker_run_running`
/// precedent). The single-session gate (Q-AO-06,
/// queue): the claim lands only when no OTHER
/// event of the same non-null session is already
/// claimed — a new event for a busy session stays
/// `pending` for a later tick. Returns whether
/// this call claimed the row.
pub fn claim_agent_event(
    conn: &mut Connection,
    event_id: &str,
    claimed_ms: i64,
) -> Result<bool, String> {
    let changed = conn
        .execute(
            "UPDATE agent_events SET status = 'claimed', claimed_ms = ?1
             WHERE event_id = ?2 AND status = 'pending'
             AND NOT EXISTS (
                 SELECT 1 FROM agent_events AS other
                 WHERE other.session_id IS NOT NULL
                   AND other.session_id = agent_events.session_id
                   AND other.status = 'claimed'
                   AND other.event_id <> agent_events.event_id
             )",
            params![claimed_ms, event_id],
        )
        .map_err(err)?;
    Ok(changed > 0)
}

/// Mark a claimed event done. Only a `claimed` row
/// moves; `false` means the row was already terminal
/// (or never claimed). Sets `delivered_ms`
/// (AO1-J5). No events-audit row: done is the
/// normal path, and the queue state itself is the
/// record (AO1-J4).
pub fn complete_agent_event(conn: &mut Connection, event_id: &str) -> Result<bool, String> {
    let tx = conn.transaction().map_err(err)?;
    let done = complete_agent_event_tx(&tx, event_id)?;
    tx.commit().map_err(err)?;
    Ok(done)
}

/// Tx variant of `complete_agent_event` (AO-3): the
/// wake success path commits the memory writeback,
/// the Outbox row and the event-done mark in one
/// transaction, so a Run never lands half-written.
pub fn complete_agent_event_tx(
    tx: &rusqlite::Transaction<'_>,
    event_id: &str,
) -> Result<bool, String> {
    let now = now_ms() as i64;
    let changed = tx
        .execute(
            "UPDATE agent_events SET status = 'done', delivered_ms = ?1 WHERE event_id = ?2 AND status = 'claimed'",
            params![now, event_id],
        )
        .map_err(err)?;
    Ok(changed > 0)
}

/// Mark a claimed event failed. Only a `claimed` row
/// moves; `false` means the row was already terminal
/// (or never claimed). No auto-retry (honest rules):
/// the failure is written to the events audit in the
/// same transaction (test A4), so a failed event is
/// never silent. `delivered_ms` stays NULL
/// (AO1-J5).
pub fn fail_agent_event(
    conn: &mut Connection,
    event_id: &str,
    origin_device_id: &str,
) -> Result<bool, String> {
    let tx = conn.transaction().map_err(err)?;
    let changed = tx
        .execute(
            "UPDATE agent_events SET status = 'failed' WHERE event_id = ?1 AND status = 'claimed'",
            params![event_id],
        )
        .map_err(err)?;
    if changed == 0 {
        tx.commit().map_err(err)?;
        return Ok(false);
    }
    let row = tx
        .query_row(
            &format!("SELECT {AGENT_EVENT_COLS} FROM agent_events WHERE event_id = ?1"),
            params![event_id],
            agent_event_from_row,
        )
        .map_err(err)?;
    let now = now_ms() as i64;
    append_event(
        &tx,
        "agent_event",
        event_id,
        "agent_event.failed",
        &agent_event_audit_payload(&row),
        origin_device_id,
        now,
        1,
    )?;
    tx.commit().map_err(err)?;
    Ok(true)
}

pub fn get_agent_event(conn: &Connection, event_id: &str) -> Result<Option<AgentEventRow>, String> {
    conn.query_row(
        &format!("SELECT {AGENT_EVENT_COLS} FROM agent_events WHERE event_id = ?1"),
        params![event_id],
        agent_event_from_row,
    )
    .optional()
    .map_err(err)
}

/// AO-3: pending events in wake order (oldest
/// first). The driver claims from this list, one
/// pass per tick.
pub fn list_pending_agent_events(
    conn: &Connection,
    limit: i64,
) -> Result<Vec<AgentEventRow>, String> {
    let mut stmt = conn
        .prepare(&format!(
            "SELECT {AGENT_EVENT_COLS} FROM agent_events WHERE status = 'pending' ORDER BY created_ms ASC, seq ASC LIMIT ?1"
        ))
        .map_err(err)?;
    let rows = stmt
        .query_map(params![limit], agent_event_from_row)
        .map_err(err)?
        .collect::<Result<Vec<_>, _>>()
        .map_err(err)?;
    Ok(rows)
}

/// AO-3 (Q-AO-12): wakes started since `since_ms`.
/// `claimed_ms` is set at claim and never cleared,
/// so done/failed rows still count — the cap counts
/// starts, not outcomes.
pub fn count_claimed_agent_events_since(
    conn: &Connection,
    since_ms: i64,
) -> Result<i64, String> {
    conn.query_row(
        "SELECT COUNT(*) FROM agent_events WHERE claimed_ms IS NOT NULL AND claimed_ms >= ?1",
        params![since_ms],
        |row| row.get(0),
    )
    .map_err(err)
}

/// AO-3: a claimed event whose Run never finished
/// (gateway died mid-Run) returns to pending so a
/// later tick can drive it. The cutoff must exceed
/// the longest possible Run (loop 120 s budget +
/// one final step), so 10 min cannot strand a live
/// Run. No audit row: the reset is recovery, not a
/// state transition — the claim itself was never
/// audited either (AO1-J4).
pub fn reset_stale_claimed_agent_events(
    conn: &mut Connection,
    cutoff_ms: i64,
) -> Result<usize, String> {
    let changed = conn
        .execute(
            "UPDATE agent_events SET status = 'pending', claimed_ms = NULL WHERE status = 'claimed' AND claimed_ms < ?1",
            params![cutoff_ms],
        )
        .map_err(err)?;
    Ok(changed)
}

/// AO-3 (Q-AO-12): one Inbox `failed` row per
/// budget breach, deduped on `source_event_id` by
/// the `insert_inbox` INSERT OR IGNORE — a second
/// breach of the same kind + scope writes nothing.
pub fn insert_inbox_failed(
    conn: &mut Connection,
    source_event_id: &str,
) -> Result<(), String> {
    let tx = conn.transaction().map_err(err)?;
    let now = now_ms() as i64;
    insert_inbox(&tx, "failed", None, None, None, source_event_id, now)?;
    tx.commit().map_err(err)?;
    Ok(())
}

