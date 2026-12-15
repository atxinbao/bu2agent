//! sqlite_store::inbox — split from sqlite_store.rs in R0
//! (zero behavior change; pure file move).

use super::*;

// --- Inbox / Outbox ---

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct InboxRow {
    pub inbox_id: String,
    pub kind: String,
    pub execution_id: Option<String>,
    pub effect_id: Option<String>,
    pub approval_id: Option<String>,
    pub source_event_id: String,
    pub created_ms: i64,
    pub resolved_ms: Option<i64>,
    pub resolved_reason: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct OutboxRow {
    pub outbox_id: String,
    pub execution_id: String,
    pub payload_summary_json: String,
    pub destination_kind: String,
    pub status: String,
    pub attempts: i64,
    pub dedup_key: String,
    pub created_ms: i64,
    pub updated_at_ms: i64,
    /// D1-3 C-1: epoch ms the row becomes deliverable.
    /// NULL = immediate row (all pre-C-1 rows); non-NULL =
    /// timed row, delivered by the row scan at/after it.
    pub deliver_at_ms: Option<i64>,
}

fn inbox_from_row(row: &rusqlite::Row<'_>) -> rusqlite::Result<InboxRow> {
    Ok(InboxRow {
        inbox_id: row.get(0)?,
        kind: row.get(1)?,
        execution_id: row.get(2)?,
        effect_id: row.get(3)?,
        approval_id: row.get(4)?,
        source_event_id: row.get(5)?,
        created_ms: row.get(6)?,
        resolved_ms: row.get(7)?,
        resolved_reason: row.get(8)?,
    })
}

pub fn list_inbox(
    conn: &Connection,
    kind: Option<&str>,
    open_only: bool,
) -> Result<Vec<InboxRow>, String> {
    let sql = match (kind, open_only) {
        (Some(_), true) => "SELECT inbox_id, kind, execution_id, effect_id, approval_id, source_event_id, created_ms, resolved_ms, resolved_reason FROM inbox WHERE kind = ?1 AND resolved_ms IS NULL ORDER BY seq ASC",
        (Some(_), false) => "SELECT inbox_id, kind, execution_id, effect_id, approval_id, source_event_id, created_ms, resolved_ms, resolved_reason FROM inbox WHERE kind = ?1 ORDER BY seq ASC",
        (None, true) => "SELECT inbox_id, kind, execution_id, effect_id, approval_id, source_event_id, created_ms, resolved_ms, resolved_reason FROM inbox WHERE resolved_ms IS NULL ORDER BY seq ASC",
        (None, false) => "SELECT inbox_id, kind, execution_id, effect_id, approval_id, source_event_id, created_ms, resolved_ms, resolved_reason FROM inbox ORDER BY seq ASC",
    };
    let mut stmt = conn.prepare(sql).map_err(err)?;
    let rows = match kind {
        Some(k) => stmt
            .query_map(params![k], inbox_from_row)
            .map_err(err)?
            .collect::<Result<Vec<_>, _>>()
            .map_err(err)?,
        None => stmt
            .query_map([], inbox_from_row)
            .map_err(err)?
            .collect::<Result<Vec<_>, _>>()
            .map_err(err)?,
    };
    Ok(rows)
}

pub fn get_inbox(conn: &Connection, inbox_id: &str) -> Result<Option<InboxRow>, String> {
    conn.query_row(
        "SELECT inbox_id, kind, execution_id, effect_id, approval_id, source_event_id, created_ms, resolved_ms, resolved_reason FROM inbox WHERE inbox_id = ?1",
        params![inbox_id],
        inbox_from_row,
    )
    .optional()
    .map_err(err)
}

/// User ack: closes an open row with reason `acked`. Acking an
/// already-resolved row is a no-op returning the row (idempotent
/// ack). The ack itself is an `inbox.acked` event, so the action
/// is auditable; Inbox creation has no event by design (the
/// triggering transition's event already exists).
pub fn ack_inbox(conn: &mut Connection, inbox_id: &str) -> Result<Option<InboxRow>, String> {
    let tx = conn.transaction().map_err(err)?;
    let current: Option<InboxRow> = tx
        .query_row(
            "SELECT inbox_id, kind, execution_id, effect_id, approval_id, source_event_id, created_ms, resolved_ms, resolved_reason FROM inbox WHERE inbox_id = ?1",
            params![inbox_id],
            inbox_from_row,
        )
        .optional()
        .map_err(err)?;
    let Some(mut row) = current else {
        return Ok(None);
    };
    if row.resolved_ms.is_none() {
        let now = now_ms() as i64;
        tx.execute(
            "UPDATE inbox SET resolved_ms = ?1, resolved_reason = 'acked' WHERE inbox_id = ?2",
            params![now, inbox_id],
        )
        .map_err(err)?;
        row.resolved_ms = Some(now);
        row.resolved_reason = Some("acked".to_string());
        let payload = serde_json::to_string(&row).map_err(|e| e.to_string())?;
        append_event(&tx, "inbox", inbox_id, "inbox.acked", &payload, "unknown", now, 1)?;
    }
    tx.commit().map_err(err)?;
    Ok(Some(row))
}

