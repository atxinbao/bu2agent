//! sqlite_store::goals — split from sqlite_store.rs in R0
//! (zero behavior change; pure file move).

use super::*;

/// D1-1 Goal row (SQLite only, no JSONL mirror): a Goal is
/// a first-class object a Task can link to (`goal_id`),
/// managed directly like Project — no Effect, no approval.
/// Archive is a status flip, never a delete; the list hides
/// archived rows, detail still reads them.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct GoalRow {
    pub goal_id: String,
    pub title: String,
    pub description: String,
    pub status: String,
    pub created_ms: u64,
    pub updated_ms: u64,
    pub origin_device_id: String,
    pub schema_version: i64,
}

fn goal_from_row(row: &rusqlite::Row<'_>) -> rusqlite::Result<GoalRow> {
    Ok(GoalRow {
        goal_id: row.get(0)?,
        title: row.get(1)?,
        description: row.get(2)?,
        status: row.get(3)?,
        created_ms: row.get::<_, i64>(4)? as u64,
        updated_ms: row.get::<_, i64>(5)? as u64,
        origin_device_id: row.get(6)?,
        schema_version: row.get(7)?,
    })
}

const GOAL_COLS: &str =
    "goal_id, title, description, status, created_ms, updated_ms, origin_device_id, schema_version";

pub fn insert_goal(conn: &mut Connection, row: &GoalRow) -> Result<(), String> {
    conn.execute(
        "INSERT INTO goals (goal_id, title, description, status, created_ms, updated_ms, origin_device_id, schema_version)
         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8)",
        params![
            row.goal_id,
            row.title,
            row.description,
            row.status,
            row.created_ms as i64,
            row.updated_ms as i64,
            row.origin_device_id,
            row.schema_version,
        ],
    )
    .map_err(err)?;
    Ok(())
}

/// Active goals only, insertion order (rowid): the list
/// hides archived rows, same as the Project list.
pub fn list_goals(conn: &Connection) -> Result<Vec<GoalRow>, String> {
    let mut stmt = conn
        .prepare(&format!(
            "SELECT {GOAL_COLS} FROM goals WHERE status = 'active' ORDER BY rowid ASC"
        ))
        .map_err(err)?;
    let rows = stmt
        .query_map([], goal_from_row)
        .map_err(err)?
        .collect::<Result<Vec<_>, _>>()
        .map_err(err)?;
    Ok(rows)
}

/// Detail reads any status: an archived goal is still
/// readable, same as the Project detail.
pub fn get_goal(conn: &Connection, goal_id: &str) -> Result<Option<GoalRow>, String> {
    conn.query_row(
        &format!("SELECT {GOAL_COLS} FROM goals WHERE goal_id = ?1"),
        params![goal_id],
        goal_from_row,
    )
    .optional()
    .map_err(err)
}

/// Archive is a status flip, never a delete. Re-archiving
/// an already-archived goal returns the current row, same
/// as the Project archive. Returns None when the goal does
/// not exist.
pub fn archive_goal(conn: &mut Connection, goal_id: &str) -> Result<Option<GoalRow>, String> {
    let now = now_ms() as i64;
    let changed = conn
        .execute(
            "UPDATE goals SET status = 'archived', updated_ms = ?1 WHERE goal_id = ?2 AND status = 'active'",
            params![now, goal_id],
        )
        .map_err(err)?;
    if changed == 0 {
        return get_goal(conn, goal_id);
    }
    get_goal(conn, goal_id)
}

/// Next goal number (max `goal-N` suffix + 1, else 1),
/// for seeding the in-memory `next_goal_id` counter on
/// restart — same shape as `next_numbers`.
pub fn next_goal_number(conn: &Connection) -> Result<u64, String> {
    let mut stmt = conn
        .prepare("SELECT goal_id FROM goals")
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

// --- D1-2: Policy versions + Mandates ---

// --- D1-4: Source Registry ---
//
// One row per source instance (plan §5, Q-D1-41): a
// connector account, a device backend, a mail source, a
// file root — never a capability group. Registration and
// disconnect both commit the row write and its event in
// one transaction (D1-3's policy/mandate pattern), so the
// fold (last event per aggregate == table row) can cover
// this domain. The only fold exception is the `cursor`
// field (see fold_matches_tables): it is a consumption
// high-water mark that advances with `file.changed`
// events, not a registration fact.

