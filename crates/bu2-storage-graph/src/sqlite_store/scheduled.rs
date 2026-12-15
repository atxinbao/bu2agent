//! sqlite_store::scheduled — split from sqlite_store.rs in R0
//! (zero behavior change; pure file move).

use super::*;

/// No serde derives on purpose — the body must never be
/// serialized into an event payload, an HTTP response,
/// or an export; it is read only by the delivery execute
/// (which hands it straight to the send implementation).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ScheduledIMessageSendRow {
    pub outbox_id: String,
    pub thread_id: String,
    pub body: String,
    pub body_hash: String,
    pub idempotency_key: String,
    pub approval_id: String,
    pub created_ms: i64,
}

fn scheduled_send_from_row(row: &rusqlite::Row<'_>) -> rusqlite::Result<ScheduledIMessageSendRow> {
    Ok(ScheduledIMessageSendRow {
        outbox_id: row.get(0)?,
        thread_id: row.get(1)?,
        body: row.get(2)?,
        body_hash: row.get(3)?,
        idempotency_key: row.get(4)?,
        approval_id: row.get(5)?,
        created_ms: row.get(6)?,
    })
}

const SCHEDULED_SEND_COLS: &str =
    "outbox_id, thread_id, body, body_hash, idempotency_key, approval_id, created_ms";

fn insert_scheduled_imessage_send_tx(
    tx: &rusqlite::Transaction<'_>,
    outbox_id: &str,
    thread_id: &str,
    body: &str,
    body_hash: &str,
    idempotency_key: &str,
    approval_id: &str,
) -> Result<(), String> {
    let now = now_ms() as i64;
    tx.execute(
        &format!(
            "INSERT INTO scheduled_imessage_sends ({SCHEDULED_SEND_COLS}) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)"
        ),
        params![outbox_id, thread_id, body, body_hash, idempotency_key, approval_id, now],
    )
    .map_err(err)?;
    Ok(())
}

/// One scheduled-send body row by Outbox id, if any.
pub fn get_scheduled_imessage_send(
    conn: &Connection,
    outbox_id: &str,
) -> Result<Option<ScheduledIMessageSendRow>, String> {
    conn.query_row(
        &format!("SELECT {SCHEDULED_SEND_COLS} FROM scheduled_imessage_sends WHERE outbox_id = ?1"),
        params![outbox_id],
        scheduled_send_from_row,
    )
    .optional()
    .map_err(err)
}

/// Delete one scheduled-send body row (idempotent: a
/// missing row is a no-op). Called when its Outbox row
/// reaches `sent` — never on failure (a failed row keeps
/// its body for a manual requeue).
pub fn delete_scheduled_imessage_send(
    conn: &mut Connection,
    outbox_id: &str,
) -> Result<(), String> {
    conn.execute(
        "DELETE FROM scheduled_imessage_sends WHERE outbox_id = ?1",
        params![outbox_id],
    )
    .map_err(err)?;
    Ok(())
}

/// One Outbox row by dedup key, if any. The schedule
/// path checks this BEFORE consuming the approval: a
/// second schedule with the same key replays the first
/// row (same content) or 409s (different content)
/// without burning the new approval.
pub fn get_outbox_by_dedup_key(
    conn: &Connection,
    dedup_key: &str,
) -> Result<Option<OutboxRow>, String> {
    conn.query_row(
        "SELECT outbox_id, execution_id, payload_summary_json, destination_kind, status, attempts, dedup_key, created_ms, updated_at_ms, deliver_at_ms FROM outbox WHERE dedup_key = ?1",
        params![dedup_key],
        outbox_from_row,
    )
    .optional()
    .map_err(err)
}

/// D1-3 C-2: enqueue one `imessage_send` Outbox row plus
/// its body row in ONE transaction. The dedup key is the
/// send's `idempotency_key`: a row with the same key
/// already present is returned with `created = false`
/// (the caller compares `body_hash` for the
/// conflict/replay decision) — no second row, no second
/// body row, no second event. The Outbox row's
/// `payload_summary_json` carries ids + hashes only,
/// never the body.
#[allow(clippy::too_many_arguments)]
pub fn enqueue_scheduled_imessage_send(
    conn: &mut Connection,
    execution_id: &str,
    payload_summary_json: &str,
    deliver_at_ms: i64,
    thread_id: &str,
    body: &str,
    body_hash: &str,
    idempotency_key: &str,
    approval_id: &str,
) -> Result<(OutboxRow, bool), String> {
    let tx = conn.transaction().map_err(err)?;
    let (row, created) = enqueue_outbox_kind_tx(
        &tx,
        execution_id,
        payload_summary_json,
        "imessage_send",
        idempotency_key,
        Some(deliver_at_ms),
    )?;
    if created {
        insert_scheduled_imessage_send_tx(
            &tx,
            &row.outbox_id,
            thread_id,
            body,
            body_hash,
            idempotency_key,
            approval_id,
        )?;
    }
    tx.commit().map_err(err)?;
    Ok((row, created))
}

// --- D1-3: event_cursors + the Outbox consumer ---
//
// The consumer (`outbox-deliverer`) reads the event log
// from its cursor and delivers every `outbox.enqueued`
// or `outbox.requeued` row it has not seen yet. Cursor
// advance and the delivery side effects commit in ONE
// transaction, so the cursor can never run ahead of the
// effect (a crash before commit replays from the old
// cursor) nor lag behind it without an idempotent replay
// (re-delivering an already `sent` row is a no-op:
// `set_outbox_status` returns the row unchanged and
// appends no second event). Event id + consumer name is
// the idempotency key.
//
// A `requeued` event is a delivery trigger too: the
// operator's requeue is the manual decision, and the next
// tick carries the delivery out — "no auto-retry" (plan §4,
// Q-D1-33) means a `failed` row is never retried on its
// own, not that a requeued row needs a second manual call.
// A requeued row is equally deliverable through the manual
// `POST /outbox/{id}/deliver` route; whichever runs first
// wins, the other is a no-op.
//
// The consumer deliberately does NOT call `deliver_outbox`
// / `deliver_outbox_via_log_sink`: those open their own
// transactions, which cannot run inside the consumer's.
// The delivery state machine is the same (`set_outbox_status`
// to `sent`, which appends the `outbox.sent` event), and the
// log line below is printed after commit, in the same
// format, so log and state cannot split.
//
// Timed delivery is NOT here: it hooks on after
// E2-D batch 2 lands (Q-D1-35). — D1-3 C-1 landed it:
// the event channel above skips timed rows (the guard
// in `consume_outbox_events`), and the row scan
// (`due_outbox_rows`, driven by
// `AppState::deliver_due_outbox` on the same sweeper
// tick) delivers them when due.

