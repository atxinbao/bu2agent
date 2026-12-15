//! sqlite_store::mandates — split from sqlite_store.rs in R0
//! (zero behavior change; pure file move).

use super::*;

/// One row of `mandates`: an authorization snapshot
/// binding a Task (task-level row, `execution_id` NULL)
/// or one Execution to a goal text, an allowed tool set
/// (`allowed_json`, canonical JSON) and the policy
/// version live at its creation. Superseded rows are
/// kept, never deleted.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct MandateRow {
    pub mandate_id: String,
    pub task_id: Option<String>,
    pub execution_id: Option<String>,
    pub goal: String,
    pub allowed_json: String,
    pub policy_version_id: String,
    pub status: String,
    pub created_ms: i64,
    pub origin_device_id: String,
}

const MANDATE_COLS: &str =
    "mandate_id, task_id, execution_id, goal, allowed_json, policy_version_id, status, created_ms, origin_device_id";

fn mandate_from_row(row: &rusqlite::Row<'_>) -> rusqlite::Result<MandateRow> {
    Ok(MandateRow {
        mandate_id: row.get(0)?,
        task_id: row.get(1)?,
        execution_id: row.get(2)?,
        goal: row.get(3)?,
        allowed_json: row.get(4)?,
        policy_version_id: row.get(5)?,
        status: row.get(6)?,
        created_ms: row.get(7)?,
        origin_device_id: row.get(8)?,
    })
}

/// D1-3 (Q-D1-34): the insert and its `mandate.created`
/// event commit in one transaction, so the fold (last event
/// per aggregate == table row) can cover this domain. The
/// payload is the post-state row serialization.
pub fn insert_mandate(conn: &mut Connection, row: &MandateRow) -> Result<(), String> {
    let tx = conn.transaction().map_err(err)?;
    tx.execute(
        "INSERT INTO mandates (mandate_id, task_id, execution_id, goal, allowed_json, policy_version_id, status, created_ms, origin_device_id)
         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9)",
        params![
            row.mandate_id,
            row.task_id,
            row.execution_id,
            row.goal,
            row.allowed_json,
            row.policy_version_id,
            row.status,
            row.created_ms,
            row.origin_device_id,
        ],
    )
    .map_err(err)?;
    let payload = serde_json::to_string(row).map_err(|e| e.to_string())?;
    append_event(
        &tx,
        "mandate",
        &row.mandate_id,
        "mandate.created",
        &payload,
        &row.origin_device_id,
        row.created_ms,
        1,
    )?;
    tx.commit().map_err(err)?;
    Ok(())
}

/// Mandates, oldest first, optionally filtered by task
/// and/or execution (both filters are exact matches).
pub fn list_mandates(
    conn: &Connection,
    task_id: Option<&str>,
    execution_id: Option<&str>,
) -> Result<Vec<MandateRow>, String> {
    let mut sql = format!("SELECT {MANDATE_COLS} FROM mandates");
    let mut clauses: Vec<String> = Vec::new();
    if task_id.is_some() {
        clauses.push("task_id = ?1".to_string());
    }
    if execution_id.is_some() {
        clauses.push(format!("execution_id = ?{}", clauses.len() + 1));
    }
    if !clauses.is_empty() {
        sql.push_str(" WHERE ");
        sql.push_str(&clauses.join(" AND "));
    }
    sql.push_str(" ORDER BY created_ms ASC, mandate_id ASC");
    let mut stmt = conn.prepare(&sql).map_err(err)?;
    let rows = match (task_id, execution_id) {
        (Some(task_id), Some(execution_id)) => {
            stmt.query_map(params![task_id, execution_id], mandate_from_row)
        }
        (Some(task_id), None) => stmt.query_map(params![task_id], mandate_from_row),
        (None, Some(execution_id)) => stmt.query_map(params![execution_id], mandate_from_row),
        (None, None) => stmt.query_map([], mandate_from_row),
    }
    .map_err(err)?
    .collect::<Result<Vec<_>, _>>()
    .map_err(err)?;
    Ok(rows)
}

pub fn get_mandate(conn: &Connection, mandate_id: &str) -> Result<Option<MandateRow>, String> {
    conn.query_row(
        &format!("SELECT {MANDATE_COLS} FROM mandates WHERE mandate_id = ?1"),
        params![mandate_id],
        mandate_from_row,
    )
    .optional()
    .map_err(err)
}

/// The Task's active task-level Mandates (execution_id
/// NULL): at most one in practice, but the query does not
/// assume it — supersede marks all of them.
pub fn list_active_task_mandates(
    conn: &Connection,
    task_id: &str,
) -> Result<Vec<MandateRow>, String> {
    let mut stmt = conn
        .prepare(&format!(
            "SELECT {MANDATE_COLS} FROM mandates WHERE task_id = ?1 AND execution_id IS NULL AND status = 'active' ORDER BY created_ms ASC, mandate_id ASC"
        ))
        .map_err(err)?;
    let rows = stmt
        .query_map(params![task_id], mandate_from_row)
        .map_err(err)?
        .collect::<Result<Vec<_>, _>>()
        .map_err(err)?;
    Ok(rows)
}

/// Supersede a Task's active task-level Mandates (old
/// rows are kept, never deleted). Returns the number of
/// rows superseded.
///
/// D1-3 (Q-D1-34): the status update and one
/// `mandate.superseded` event per superseded row (payload
/// = post-state row serialization) commit in one
/// transaction, so the fold's last-event-per-aggregate rule
/// still reproduces the table exactly.
pub fn supersede_mandates_for_task(conn: &mut Connection, task_id: &str) -> Result<usize, String> {
    let tx = conn.transaction().map_err(err)?;
    let active: Vec<MandateRow> = {
        let mut stmt = tx
            .prepare(&format!(
                "SELECT {MANDATE_COLS} FROM mandates WHERE task_id = ?1 AND execution_id IS NULL AND status = 'active' ORDER BY created_ms ASC, mandate_id ASC"
            ))
            .map_err(err)?;
        let rows = stmt
            .query_map(params![task_id], mandate_from_row)
            .map_err(err)?
            .collect::<Result<Vec<_>, _>>()
            .map_err(err)?;
        rows
    };
    let changed = tx
        .execute(
            "UPDATE mandates SET status = 'superseded' WHERE task_id = ?1 AND execution_id IS NULL AND status = 'active'",
            params![task_id],
        )
        .map_err(err)?;
    for mut row in active {
        row.status = "superseded".to_string();
        let payload = serde_json::to_string(&row).map_err(|e| e.to_string())?;
        append_event(
            &tx,
            "mandate",
            &row.mandate_id,
            "mandate.superseded",
            &payload,
            &row.origin_device_id,
            now_ms() as i64,
            1,
        )?;
    }
    tx.commit().map_err(err)?;
    Ok(changed)
}

/// Next mandate number (max `mandate-<n>` suffix + 1,
/// same shape as `next_goal_number`).
pub fn next_mandate_number(conn: &Connection) -> Result<u64, String> {
    let mut stmt = conn
        .prepare("SELECT mandate_id FROM mandates")
        .map_err(err)?;
    let ids = stmt
        .query_map([], |row| row.get::<_, String>(0))
        .map_err(err)?
        .collect::<Result<Vec<String>, _>>()
        .map_err(err)?;
    Ok(ids
        .iter()
        .map(|id| id_suffix(id))
        .filter(|n| *n > 0)
        .max()
        .map(|n| (n + 1) as u64)
        .unwrap_or(1))
}

