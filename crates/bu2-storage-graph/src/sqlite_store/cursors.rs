//! sqlite_store::cursors — split from sqlite_store.rs in R0
//! (zero behavior change; pure file move).

use super::*;

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct EventCursorRow {
    pub consumer_name: String,
    pub last_event_id: i64,
    pub updated_ms: i64,
    pub origin_device_id: String,
}

/// The consumer's high-water mark, 0 when it has never run.
pub fn get_event_cursor(conn: &Connection, consumer_name: &str) -> Result<i64, String> {
    let last: Option<i64> = conn
        .query_row(
            "SELECT last_event_id FROM event_cursors WHERE consumer_name = ?1",
            params![consumer_name],
            |row| row.get(0),
        )
        .optional()
        .map_err(err)?;
    Ok(last.unwrap_or(0))
}

pub fn list_event_cursors(conn: &Connection) -> Result<Vec<EventCursorRow>, String> {
    let mut stmt = conn
        .prepare("SELECT consumer_name, last_event_id, updated_ms, origin_device_id FROM event_cursors ORDER BY consumer_name ASC")
        .map_err(err)?;
    let rows = stmt
        .query_map([], |row| {
            Ok(EventCursorRow {
                consumer_name: row.get(0)?,
                last_event_id: row.get(1)?,
                updated_ms: row.get(2)?,
                origin_device_id: row.get(3)?,
            })
        })
        .map_err(err)?
        .collect::<Result<Vec<_>, _>>()
        .map_err(err)?;
    Ok(rows)
}

/// Advance the cursor and deliver every unseen
/// `outbox.enqueued` / `outbox.requeued` row, in one
/// transaction. Returns the rows delivered in this run
/// (empty when there is nothing new — the cursor is not
/// written in that case, so a no-op run leaves the row
/// untouched).
pub fn consume_outbox_events(
    conn: &mut Connection,
    consumer_name: &str,
    origin_device_id: &str,
) -> Result<Vec<OutboxRow>, String> {
    consume_outbox_events_with_clock(conn, consumer_name, origin_device_id, None)
}

/// AO-5: the event channel with the Dispatcher gates.
/// `clock_override` is the test seam: `None` derives
/// the real device-local clock (production path);
/// tests pass a fixed clock so delivery does not
/// depend on the wall-clock hour the suite runs in.
/// The gates run once over the whole pass's candidate
/// set (pending + immediate rows only — the D1-3 C-1
/// dual-channel split is unchanged: a timed row is
/// skipped here and the cursor still advances past
/// its enqueued event). Held rows are deferred to
/// the next 08:00 (they become timed rows owned by
/// the due scan); folded rows resolve as merged;
/// survivors are delivered as before. Cursor advance
/// + all writes commit in one transaction.
pub fn consume_outbox_events_with_clock(
    conn: &mut Connection,
    consumer_name: &str,
    origin_device_id: &str,
    clock_override: Option<&DispatcherClock>,
) -> Result<Vec<OutboxRow>, String> {
    let tx = conn.transaction().map_err(err)?;
    let last: i64 = tx
        .query_row(
            "SELECT last_event_id FROM event_cursors WHERE consumer_name = ?1",
            params![consumer_name],
            |row| row.get(0),
        )
        .optional()
        .map_err(err)?
        .unwrap_or(0);
    let events: Vec<(i64, String, String, String)> = {
        let mut stmt = tx
            .prepare("SELECT id, aggregate_kind, aggregate_id, event_type FROM events WHERE id > ?1 ORDER BY id ASC")
            .map_err(err)?;
        let rows = stmt
            .query_map(params![last], |row| {
                Ok((
                    row.get::<_, i64>(0)?,
                    row.get::<_, String>(1)?,
                    row.get::<_, String>(2)?,
                    row.get::<_, String>(3)?,
                ))
            })
            .map_err(err)?
            .collect::<Result<Vec<_>, _>>()
            .map_err(err)?;
        rows
    };
    if events.is_empty() {
        return Ok(Vec::new());
    }
    let max_id = events.last().map(|(id, _, _, _)| *id).unwrap_or(last);
    let mut candidates: Vec<OutboxRow> = Vec::new();
    for (_, kind, aggregate_id, event_type) in &events {
        if kind != "outbox" || (event_type != "outbox.enqueued" && event_type != "outbox.requeued") {
            continue;
        }
        // D1-3 C-1 dual-channel split: the event channel
        // owns immediate rows only (`deliver_at_ms IS
        // NULL`). A timed row is skipped here — the cursor
        // still advances past its enqueued event (the
        // row scan owns it from then on, so a row whose
        // event the cursor has passed is never lost).
        let (pending, timed): (bool, bool) = tx
            .query_row(
                "SELECT status = 'pending', deliver_at_ms IS NOT NULL FROM outbox WHERE outbox_id = ?1",
                params![aggregate_id],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .optional()
            .map_err(err)?
            .unwrap_or((false, false));
        if !pending || timed {
            continue;
        }
        if let Some(row) = tx
            .query_row(
                "SELECT outbox_id, execution_id, payload_summary_json, destination_kind, status, attempts, dedup_key, created_ms, updated_at_ms, deliver_at_ms FROM outbox WHERE outbox_id = ?1",
                params![aggregate_id],
                outbox_from_row,
            )
            .optional()
            .map_err(err)?
        {
            candidates.push(row);
        }
    }
    let now = now_ms() as i64;
    let clock = match clock_override {
        Some(clock) => clock.clone(),
        None => dispatcher_clock(&tx, now)?,
    };
    let sent_today = dispatcher_sent_today(&tx, clock.day_start_ms)?;
    let plan = plan_outbox_delivery(&candidates, sent_today, &clock);
    for outbox_id in &plan.hold {
        set_outbox_due_tx(&tx, outbox_id, clock.next_0800_ms())?;
    }
    for (folded_id, survivor_id) in &plan.fold {
        mark_outbox_merged_tx(&tx, folded_id, survivor_id)?;
    }
    let mut delivered: Vec<OutboxRow> = Vec::new();
    for outbox_id in &plan.deliver {
        if let Some(row) = set_outbox_status(&tx, outbox_id, "sent", "outbox.sent")? {
            delivered.push(row);
        }
    }
    tx.execute(
        "INSERT INTO event_cursors (consumer_name, last_event_id, updated_ms, origin_device_id)
         VALUES (?1, ?2, ?3, ?4)
         ON CONFLICT(consumer_name) DO UPDATE SET last_event_id = excluded.last_event_id, updated_ms = excluded.updated_ms, origin_device_id = excluded.origin_device_id",
        params![consumer_name, max_id, now, origin_device_id],
    )
    .map_err(err)?;
    tx.commit().map_err(err)?;
    for row in &delivered {
        eprintln!(
            "outbox local_notification delivered: execution {} summary {}",
            row.execution_id, row.payload_summary_json
        );
    }
    Ok(delivered)
}

// --- P0-E tables: test-seam inserts only (no production driver) ---
//
// P0-E drives these tables through the transactional functions
// further below (recovery scan, takeover, transition, snapshot
// creation); the seams stay for unit-level tests. Row structs
// are Serialize so event payloads and HTTP responses can carry
// the post-state row verbatim.

