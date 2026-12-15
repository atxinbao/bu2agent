//! sqlite_store::outbox — split from sqlite_store.rs in R0
//! (zero behavior change; pure file move).

use super::*;

pub(crate) fn outbox_from_row(row: &rusqlite::Row<'_>) -> rusqlite::Result<OutboxRow> {
    Ok(OutboxRow {
        outbox_id: row.get(0)?,
        execution_id: row.get(1)?,
        payload_summary_json: row.get(2)?,
        destination_kind: row.get(3)?,
        status: row.get(4)?,
        attempts: row.get(5)?,
        dedup_key: row.get(6)?,
        created_ms: row.get(7)?,
        updated_at_ms: row.get(8)?,
        // Storage-class compatible: a pre-C-1 backfill (or a
        // hand-built legacy table) may hold this column as
        // TEXT; the E2-D `optional_i64_compat` precedent.
        deliver_at_ms: optional_i64_compat(row, 9)?,
    })
}

pub fn list_outbox(conn: &Connection) -> Result<Vec<OutboxRow>, String> {
    let mut stmt = conn
        .prepare("SELECT outbox_id, execution_id, payload_summary_json, destination_kind, status, attempts, dedup_key, created_ms, updated_at_ms, deliver_at_ms FROM outbox ORDER BY seq ASC")
        .map_err(err)?;
    let rows = stmt
        .query_map([], outbox_from_row)
        .map_err(err)?
        .collect::<Result<Vec<_>, _>>()
        .map_err(err)?;
    Ok(rows)
}

pub fn get_outbox(conn: &Connection, outbox_id: &str) -> Result<Option<OutboxRow>, String> {
    conn.query_row(
        "SELECT outbox_id, execution_id, payload_summary_json, destination_kind, status, attempts, dedup_key, created_ms, updated_at_ms, deliver_at_ms FROM outbox WHERE outbox_id = ?1",
        params![outbox_id],
        outbox_from_row,
    )
    .optional()
    .map_err(err)
}

/// Enqueue a local-notification outbox row for one execution.
/// Dedup: one row per (execution, destination_kind); re-enqueue
/// returns the existing row with no new event. P0-D has exactly
/// one destination kind, `local_notification`.
/// D1-3 (plan §4): the transaction-level enqueue. The
/// dedup check, the row insert, and the `outbox.enqueued`
/// event all run inside the caller's transaction and commit
/// with it — this is what lets the Execution terminal
/// transition enqueue its notification atomically (the
/// producer) instead of in a second transaction that could
/// split from the transition.
pub fn enqueue_outbox_tx(
    tx: &rusqlite::Transaction<'_>,
    execution_id: &str,
    payload_summary_json: &str,
) -> Result<OutboxRow, String> {
    let (row, _) = enqueue_outbox_kind_tx(
        tx,
        execution_id,
        payload_summary_json,
        "local_notification",
        &format!("{execution_id}:local_notification"),
        None,
    )?;
    Ok(row)
}

/// Enqueue one Outbox row of any kind, one transaction.
/// The dedup key is the caller's (UNIQUE in the table):
/// a row with the same key already present is returned
/// unchanged with `created = false` — no second row, no
/// second event. The local-notification wrapper above
/// keeps the D1-3 producer's
/// `{execution_id}:local_notification` key; C-2 passes
/// the send's `idempotency_key` so a second schedule
/// with the same key replays the first row.
pub fn enqueue_outbox_kind_tx(
    tx: &rusqlite::Transaction<'_>,
    execution_id: &str,
    payload_summary_json: &str,
    destination_kind: &str,
    dedup_key: &str,
    deliver_at_ms: Option<i64>,
) -> Result<(OutboxRow, bool), String> {
    if let Some(existing) = tx
        .query_row(
            "SELECT outbox_id, execution_id, payload_summary_json, destination_kind, status, attempts, dedup_key, created_ms, updated_at_ms, deliver_at_ms FROM outbox WHERE dedup_key = ?1",
            params![dedup_key],
            outbox_from_row,
        )
        .optional()
        .map_err(err)?
    {
        return Ok((existing, false));
    }
    let now = now_ms() as i64;
    let seq = next_seq_for(tx, "outbox", "outbox_id")?;
    let outbox_id = format!("outbox-{seq}");
    tx.execute(
        "INSERT INTO outbox (seq, outbox_id, execution_id, payload_summary_json, destination_kind, status, attempts, dedup_key, created_ms, updated_at_ms, deliver_at_ms)
         VALUES (?1, ?2, ?3, ?4, ?5, 'pending', 0, ?6, ?7, ?7, ?8)",
        params![seq, outbox_id, execution_id, payload_summary_json, destination_kind, dedup_key, now, deliver_at_ms],
    )
    .map_err(err)?;
    let row = OutboxRow {
        outbox_id: outbox_id.clone(),
        execution_id: execution_id.to_string(),
        payload_summary_json: payload_summary_json.to_string(),
        destination_kind: destination_kind.to_string(),
        status: "pending".to_string(),
        attempts: 0,
        dedup_key: dedup_key.to_string(),
        created_ms: now,
        updated_at_ms: now,
        deliver_at_ms,
    };
    let payload = serde_json::to_string(&row).map_err(|e| e.to_string())?;
    append_event(tx, "outbox", &outbox_id, "outbox.enqueued", &payload, "unknown", now, 1)?;
    Ok((row, true))
}

pub fn enqueue_outbox(
    conn: &mut Connection,
    execution_id: &str,
    payload_summary_json: &str,
) -> Result<OutboxRow, String> {
    let tx = conn.transaction().map_err(err)?;
    let row = enqueue_outbox_tx(&tx, execution_id, payload_summary_json)?;
    tx.commit().map_err(err)?;
    Ok(row)
}

pub(crate) fn set_outbox_status(
    tx: &rusqlite::Transaction<'_>,
    outbox_id: &str,
    status: &str,
    event_type: &str,
) -> Result<Option<OutboxRow>, String> {
    let current: Option<OutboxRow> = tx
        .query_row(
            "SELECT outbox_id, execution_id, payload_summary_json, destination_kind, status, attempts, dedup_key, created_ms, updated_at_ms, deliver_at_ms FROM outbox WHERE outbox_id = ?1",
            params![outbox_id],
            outbox_from_row,
        )
        .optional()
        .map_err(err)?;
    let Some(mut row) = current else {
        return Ok(None);
    };
    if row.status != "pending" {
        return Ok(Some(row));
    }
    let now = now_ms() as i64;
    tx.execute(
        "UPDATE outbox SET status = ?1, attempts = attempts + 1, updated_at_ms = ?2 WHERE outbox_id = ?3",
        params![status, now, outbox_id],
    )
    .map_err(err)?;
    row.status = status.to_string();
    row.attempts += 1;
    row.updated_at_ms = now;
    let payload = serde_json::to_string(&row).map_err(|e| e.to_string())?;
    append_event(tx, "outbox", outbox_id, event_type, &payload, "unknown", now, 1)?;
    Ok(Some(row))
}

/// Mark a pending row sent or failed (one attempt). A failed row
/// is never retried automatically: it stays `failed` until an
/// explicit `requeue_outbox` call.
pub fn deliver_outbox(
    conn: &mut Connection,
    outbox_id: &str,
    success: bool,
) -> Result<Option<OutboxRow>, String> {
    let tx = conn.transaction().map_err(err)?;
    let row = set_outbox_status(&tx, outbox_id, if success { "sent" } else { "failed" }, if success {
        "outbox.sent"
    } else {
        "outbox.failed"
    })?;
    tx.commit().map_err(err)?;
    Ok(row)
}

/// Explicit requeue only: `failed -> pending` with an
/// `outbox.requeued` event. No route exposes this in P0-D.
pub fn requeue_outbox(conn: &mut Connection, outbox_id: &str) -> Result<Option<OutboxRow>, String> {
    let tx = conn.transaction().map_err(err)?;
    let current: Option<OutboxRow> = tx
        .query_row(
            "SELECT outbox_id, execution_id, payload_summary_json, destination_kind, status, attempts, dedup_key, created_ms, updated_at_ms, deliver_at_ms FROM outbox WHERE outbox_id = ?1",
            params![outbox_id],
            outbox_from_row,
        )
        .optional()
        .map_err(err)?;
    let Some(mut row) = current else {
        return Ok(None);
    };
    if row.status == "failed" {
        let now = now_ms() as i64;
        tx.execute(
            "UPDATE outbox SET status = 'pending', updated_at_ms = ?1 WHERE outbox_id = ?2",
            params![now, outbox_id],
        )
        .map_err(err)?;
        row.status = "pending".to_string();
        row.updated_at_ms = now;
        let payload = serde_json::to_string(&row).map_err(|e| e.to_string())?;
        append_event(&tx, "outbox", outbox_id, "outbox.requeued", &payload, "unknown", now, 1)?;
    }
    tx.commit().map_err(err)?;
    Ok(Some(row))
}

/// The P0-D delivery sink: log only, no external call. Marks
/// the row sent through the same transactional path as any
/// delivery, so the log line and the state change cannot split.
pub fn deliver_outbox_via_log_sink(
    conn: &mut Connection,
    outbox_id: &str,
) -> Result<Option<OutboxRow>, String> {
    let row = deliver_outbox(conn, outbox_id, true)?;
    if let Some(row) = &row {
        eprintln!(
            "outbox local_notification delivered: execution {} summary {}",
            row.execution_id, row.payload_summary_json
        );
    }
    Ok(row)
}

/// D1-3 C-1: timed rows whose due time has arrived, in
/// delivery order — earliest due first, then oldest first
/// (`(deliver_at_ms ASC, seq ASC)`; no priority column,
/// Q-C-10). Only rows with a stored `deliver_at_ms` can
/// match, so immediate rows (NULL) never appear here.
/// The comparison is CAST to INTEGER: old databases may
/// store this column as TEXT (the generic backfiller
/// created it untyped before the typed backfill), and
/// without the CAST the ORDER BY compares
/// lexicographically ('9…' before '10…' as TEXT) — the
/// E2-D batch 2 lesson (`due_deferred_worker_runs`).
pub fn due_outbox_rows(conn: &Connection, now_ms: i64) -> Result<Vec<OutboxRow>, String> {
    let mut stmt = conn
        .prepare("SELECT outbox_id, execution_id, payload_summary_json, destination_kind, status, attempts, dedup_key, created_ms, updated_at_ms, deliver_at_ms FROM outbox WHERE status = 'pending' AND deliver_at_ms IS NOT NULL AND CAST(deliver_at_ms AS INTEGER) <= ?1 ORDER BY CAST(deliver_at_ms AS INTEGER) ASC, seq ASC")
        .map_err(err)?;
    let rows = stmt
        .query_map(params![now_ms], outbox_from_row)
        .map_err(err)?
        .collect::<Result<Vec<_>, _>>()
        .map_err(err)?;
    Ok(rows)
}

/// D1-3 C-1: set (or reschedule) a pending row's due
/// time, one transaction. A non-pending row is returned
/// unchanged — no write, no event (the deliver/requeue
/// idempotence precedent). A repeated call moves the due
/// time; every write appends an `outbox.rescheduled`
/// event carrying the post-state row, so the old due time
/// stays auditable. The payload is a row serialization
/// (`outbox` is in `ROW_SERIALIZATION_KINDS`), so it
/// passes the redact choke point byte-identical — no
/// allowlist change. Unknown id returns None.
pub fn schedule_outbox(
    conn: &mut Connection,
    outbox_id: &str,
    deliver_at_ms: i64,
) -> Result<Option<OutboxRow>, String> {
    let tx = conn.transaction().map_err(err)?;
    let row = set_outbox_due_tx(&tx, outbox_id, deliver_at_ms)?;
    tx.commit().map_err(err)?;
    Ok(row)
}

