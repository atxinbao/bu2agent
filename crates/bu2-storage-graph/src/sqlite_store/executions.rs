//! sqlite_store::executions — split from sqlite_store.rs in R0
//! (zero behavior change; pure file move).

use super::*;

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct AssignmentRow {
    pub assignment_id: String,
    pub execution_id: Option<String>,
    pub worker_session_id: Option<String>,
    pub origin_device_id: String,
    pub status: String,
    pub detail: Option<String>,
    pub lease_expires_ms: Option<i64>,
    pub heartbeat_ms: Option<i64>,
    pub schema_version: i64,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct WorkerSessionRow {
    pub worker_session_id: String,
    pub origin_device_id: String,
    pub status: String,
    /// P0-E scan / shutdown note ("process ended" /
    /// "clean shutdown"); NULL for rows that never ended that
    /// way. Added as a nullable column, not a v2 migration.
    pub detail: Option<String>,
    pub schema_version: i64,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct CheckpointRow {
    pub checkpoint_id: String,
    pub execution_id: Option<String>,
    pub execution_seq: i64,
    pub kind: String,
    pub payload_json: String,
    pub origin_device_id: String,
    pub schema_version: i64,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct SnapshotRow {
    pub snapshot_id: String,
    pub content_sha256: String,
    pub files_root: String,
    pub connector_ids_json: String,
    pub device_ids_json: String,
    pub policy_binding_ids_json: String,
    pub memory_scope: String,
    pub instruction_digest: String,
    pub origin_device_id: String,
    pub schema_version: i64,
    /// P3-A: frozen binding (NULL when the execution is
    /// unbound): the Location id, the Worktree id, and the
    /// Location's root_sha256 fingerprint.
    pub binding_location_id: Option<String>,
    pub binding_worktree_id: Option<String>,
    pub binding_root_digest: Option<String>,
}

fn seam_seq(conn: &Connection, table: &str, id: &str) -> Result<i64, String> {
    let suffix = id_suffix(id);
    if suffix > 0 {
        return Ok(suffix);
    }
    let max: Option<i64> = conn
        .query_row(&format!("SELECT MAX(seq) FROM {table}"), [], |row| row.get(0))
        .map_err(err)?;
    Ok(max.unwrap_or(0) + 1)
}

/// Test seam: insert an assignment row directly. P0-D leaves
/// lease / heartbeat columns empty in production; the seam may
/// set them to prove the columns exist. No production event.
pub fn insert_assignment(conn: &mut Connection, row: &AssignmentRow) -> Result<(), String> {
    let seq = seam_seq(conn, "assignments", &row.assignment_id)?;
    let now = now_ms() as i64;
    conn.execute(
        "INSERT INTO assignments (seq, assignment_id, execution_id, worker_session_id, origin_device_id, status, detail, lease_expires_ms, heartbeat_ms, schema_version, created_ms, updated_at_ms)
         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?11)",
        params![seq, row.assignment_id, row.execution_id, row.worker_session_id, row.origin_device_id, row.status, row.detail, row.lease_expires_ms, row.heartbeat_ms, row.schema_version, now],
    )
    .map_err(err)?;
    Ok(())
}

pub fn insert_worker_session(conn: &mut Connection, row: &WorkerSessionRow) -> Result<(), String> {
    let seq = seam_seq(conn, "worker_sessions", &row.worker_session_id)?;
    let now = now_ms() as i64;
    conn.execute(
        "INSERT INTO worker_sessions (seq, worker_session_id, origin_device_id, status, detail, schema_version, created_ms, updated_at_ms)
         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?7)",
        params![seq, row.worker_session_id, row.origin_device_id, row.status, row.detail, row.schema_version, now],
    )
    .map_err(err)?;
    Ok(())
}

pub fn insert_checkpoint(conn: &mut Connection, row: &CheckpointRow) -> Result<(), String> {
    let seq = seam_seq(conn, "checkpoints", &row.checkpoint_id)?;
    let now = now_ms() as i64;
    conn.execute(
        "INSERT INTO checkpoints (seq, checkpoint_id, execution_id, execution_seq, kind, payload_json, origin_device_id, schema_version, created_ms)
         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9)",
        params![seq, row.checkpoint_id, row.execution_id, row.execution_seq, row.kind, row.payload_json, row.origin_device_id, row.schema_version, now],
    )
    .map_err(err)?;
    Ok(())
}

pub fn insert_snapshot(conn: &mut Connection, row: &SnapshotRow) -> Result<(), String> {
    let seq = seam_seq(conn, "workspace_snapshots", &row.snapshot_id)?;
    let now = now_ms() as i64;
    conn.execute(
        "INSERT INTO workspace_snapshots (seq, snapshot_id, content_sha256, files_root, connector_ids_json, device_ids_json, policy_binding_ids_json, memory_scope, instruction_digest, origin_device_id, schema_version, binding_location_id, binding_worktree_id, binding_root_digest, created_ms)
         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13, ?14, ?15)",
        params![seq, row.snapshot_id, row.content_sha256, row.files_root, row.connector_ids_json, row.device_ids_json, row.policy_binding_ids_json, row.memory_scope, row.instruction_digest, row.origin_device_id, row.schema_version, row.binding_location_id, row.binding_worktree_id, row.binding_root_digest, now],
    )
    .map_err(err)?;
    Ok(())
}

pub fn count_table(conn: &Connection, table: &str) -> Result<i64, String> {
    conn.query_row(&format!("SELECT COUNT(*) FROM {table}"), [], |row| row.get(0))
        .map_err(err)
}

/// Test-only integrity check. Production startup never runs
/// this (cost); a damaged DB surfaces as fail-closed errors.
pub fn integrity_check(conn: &Connection) -> Result<String, String> {
    conn.query_row("PRAGMA integrity_check", [], |row| row.get::<_, String>(0))
        .map_err(err)
}

/// D2 shadow comparison (test seam, never a production route):
/// folded JSONL rows vs SQLite rows, field by field. Returns
/// human-readable mismatches; empty means shadow == JSONL.
#[derive(Debug, Default, PartialEq, Eq)]
pub struct ShadowReport {
    pub mismatches: Vec<String>,
}

pub fn shadow_compare(
    conn: &Connection,
    executions: &[ExecutionFileRecord],
    effects: &[EffectFileRecord],
    approvals: &[ApprovalFileRecord],
) -> Result<ShadowReport, String> {
    let mut report = ShadowReport::default();
    let sqlite_executions = list_executions(conn)?;
    let folded_executions = fold_executions(executions);
    for row in &folded_executions {
        match sqlite_executions.iter().find(|r| r.execution_id == row.execution_id) {
            Some(found) if found == row => {}
            Some(found) => report.mismatches.push(format!(
                "execution {} differs: jsonl {found:?} vs sqlite {row:?}",
                row.execution_id
            )),
            None => report
                .mismatches
                .push(format!("execution {} missing in sqlite", row.execution_id)),
        }
    }
    let sqlite_effects = list_effects(conn)?;
    for row in &fold_effects(effects) {
        match sqlite_effects.iter().find(|r| r.effect_id == row.effect_id) {
            Some(found) if found == row => {}
            Some(found) => report.mismatches.push(format!(
                "effect {} differs: jsonl {found:?} vs sqlite {row:?}",
                row.effect_id
            )),
            None => report
                .mismatches
                .push(format!("effect {} missing in sqlite", row.effect_id)),
        }
    }
    let sqlite_approvals = list_approvals(conn)?;
    for row in &fold_approvals(approvals) {
        // D1-2: `version` / `supersedes_version` are
        // assigned by `upsert_approval_tx`, not by the
        // writer — the JSONL record carries None while the
        // stored row carries the assigned version. Compare
        // with both cleared (versioning itself is covered
        // by the fold test + d1_policy P3, which compare
        // payload against row).
        let mut row = row.clone();
        row.version = None;
        row.supersedes_version = None;
        match sqlite_approvals.iter().find(|r| r.tool_call_id == row.tool_call_id) {
            Some(found) => {
                let mut found = found.clone();
                found.version = None;
                found.supersedes_version = None;
                if found != row {
                    report.mismatches.push(format!(
                        "approval {} differs: jsonl {found:?} vs sqlite {row:?}",
                        row.tool_call_id
                    ));
                }
            }
            None => report
                .mismatches
                .push(format!("approval {} missing in sqlite", row.tool_call_id)),
        }
    }
    Ok(report)
}

// --- P0-E: recovery scan, takeover, execution transition,
// workspace-snapshot creation, checkpoints ---
//
// All production writes here are single transactions: the state
// row, its event row and any derived Assignment / Checkpoint
// rows commit together or not at all. Event payloads are
// post-state snapshots, exactly as in P0-D; `fold_matches_tables`
// ignores the `assignment` / `worker_session` / `checkpoint` /
// `workspace_snapshot` aggregate kinds, so the new event types
// cannot break the execution / effect / approval fold — but the
// execution events below (reassigned, transitioned) DO carry the
// full execution record and therefore MUST match the executions
// table row, or the fold fails. Both writers below guarantee
// that by serializing the same record they just wrote.

/// Canonical JSON for snapshot hashing (plan §3.2): object keys
/// sorted recursively, UTF-8, compact, no whitespace. Sorting is
/// done explicitly so the guarantee does not depend on
/// serde_json's map implementation.
pub fn canonical_json(value: &serde_json::Value) -> String {
    match value {
        serde_json::Value::Object(map) => {
            let mut keys: Vec<&String> = map.keys().collect();
            keys.sort();
            let mut out = String::from("{");
            for (i, key) in keys.iter().enumerate() {
                if i > 0 {
                    out.push(',');
                }
                out.push_str(&serde_json::to_string(key).expect("canonical key"));
                out.push(':');
                out.push_str(&canonical_json(&map[*key]));
            }
            out.push('}');
            out
        }
        serde_json::Value::Array(items) => {
            let parts: Vec<String> = items.iter().map(canonical_json).collect();
            format!("[{}]", parts.join(","))
        }
        other => serde_json::to_string(other).expect("canonical value"),
    }
}

/// SHA-256 hex, single implementation for the whole crate
/// (operation_binding owns the hasher).
pub fn sha256_hex(data: &[u8]) -> String {
    bu2_agent_runtime::operation_binding::sha256_hex(data)
}

/// Content hash of a snapshot row (plan §3.2): canonical JSON
/// of the row's content fields exactly as stored (the *_json
/// fields as strings, not re-parsed), excluding content_sha256
/// itself and the snapshot_id / seq / time columns.
pub fn snapshot_content_sha256(row: &SnapshotRow) -> String {
    let value = serde_json::json!({
        "binding_location_id": row.binding_location_id,
        "binding_root_digest": row.binding_root_digest,
        "binding_worktree_id": row.binding_worktree_id,
        "connector_ids_json": row.connector_ids_json,
        "device_ids_json": row.device_ids_json,
        "files_root": row.files_root,
        "instruction_digest": row.instruction_digest,
        "memory_scope": row.memory_scope,
        "policy_binding_ids_json": row.policy_binding_ids_json,
    });
    sha256_hex(canonical_json(&value).as_bytes())
}

fn execution_from_row(row: &rusqlite::Row<'_>) -> rusqlite::Result<ExecutionFileRecord> {
    Ok(ExecutionFileRecord {
        execution_id: row.get(0)?,
        task_id: row.get(1)?,
        loop_id: row.get(2)?,
        session_id: row.get(3)?,
        worker_session_id: row.get(4)?,
        workspace_snapshot_id: row.get(5)?,
        status: row.get(6)?,
        origin_device_id: row.get(7)?,
        schema_version: row.get::<_, i64>(8)? as u64,
        // D1-1: NULL for executions created before the v5
        // backfill (unlinked); the v5 step adds the column.
        goal_id: row.get(9)?,
    })
}

fn effect_from_row(row: &rusqlite::Row<'_>) -> rusqlite::Result<EffectFileRecord> {
    let (recon_result, recon_detail, recon_checked): (Option<String>, Option<String>, Option<i64>) =
        (row.get(9)?, row.get(10)?, row.get(11)?);
    let reconciliation = match (recon_result, recon_checked) {
        (Some(result), Some(checked_ms)) => Some(bu2_agent_runtime::effect_store::Reconciliation {
            result,
            checked_ms: checked_ms as u64,
            detail: recon_detail,
        }),
        (Some(result), None) => Some(bu2_agent_runtime::effect_store::Reconciliation {
            result,
            checked_ms: 0,
            detail: recon_detail,
        }),
        _ => None,
    };
    Ok(EffectFileRecord {
        effect_id: row.get(0)?,
        execution_id: row.get(1)?,
        capability: row.get(2)?,
        operation: row.get(3)?,
        scope: row.get(4)?,
        input_digest: row.get(5)?,
        approval_id: row.get(6)?,
        idempotency_key: row.get(7)?,
        status: row.get(8)?,
        reconciliation,
        detail: row.get(12)?,
        origin_device_id: row.get(13)?,
        schema_version: row.get::<_, i64>(14)? as u64,
    })
}

fn assignment_from_row(row: &rusqlite::Row<'_>) -> rusqlite::Result<AssignmentRow> {
    Ok(AssignmentRow {
        assignment_id: row.get(0)?,
        execution_id: row.get(1)?,
        worker_session_id: row.get(2)?,
        origin_device_id: row.get(3)?,
        status: row.get(4)?,
        detail: row.get(5)?,
        lease_expires_ms: row.get(6)?,
        heartbeat_ms: row.get(7)?,
        schema_version: row.get(8)?,
    })
}

fn worker_from_row(row: &rusqlite::Row<'_>) -> rusqlite::Result<WorkerSessionRow> {
    Ok(WorkerSessionRow {
        worker_session_id: row.get(0)?,
        origin_device_id: row.get(1)?,
        status: row.get(2)?,
        detail: row.get(3)?,
        schema_version: row.get(4)?,
    })
}

fn checkpoint_from_row(row: &rusqlite::Row<'_>) -> rusqlite::Result<CheckpointRow> {
    Ok(CheckpointRow {
        checkpoint_id: row.get(0)?,
        execution_id: row.get(1)?,
        execution_seq: row.get(2)?,
        kind: row.get(3)?,
        payload_json: row.get(4)?,
        origin_device_id: row.get(5)?,
        schema_version: row.get(6)?,
    })
}

fn snapshot_from_row(row: &rusqlite::Row<'_>) -> rusqlite::Result<SnapshotRow> {
    Ok(SnapshotRow {
        snapshot_id: row.get(0)?,
        content_sha256: row.get(1)?,
        files_root: row.get(2)?,
        connector_ids_json: row.get(3)?,
        device_ids_json: row.get(4)?,
        policy_binding_ids_json: row.get(5)?,
        memory_scope: row.get(6)?,
        instruction_digest: row.get(7)?,
        origin_device_id: row.get(8)?,
        schema_version: row.get(9)?,
        binding_location_id: row.get(10)?,
        binding_worktree_id: row.get(11)?,
        binding_root_digest: row.get(12)?,
    })
}

const EXECUTION_COLS: &str = "execution_id, task_id, loop_id, session_id, worker_session_id, workspace_snapshot_id, status, origin_device_id, schema_version, goal_id";
const EFFECT_COLS: &str = "effect_id, execution_id, capability, operation, scope, input_digest, approval_id, idempotency_key, status, reconciliation_result, reconciliation_detail, reconciliation_checked_ms, detail, origin_device_id, schema_version";
const ASSIGNMENT_COLS: &str = "assignment_id, execution_id, worker_session_id, origin_device_id, status, detail, lease_expires_ms, heartbeat_ms, schema_version";
const WORKER_COLS: &str = "worker_session_id, origin_device_id, status, detail, schema_version";
const CHECKPOINT_COLS: &str = "checkpoint_id, execution_id, execution_seq, kind, payload_json, origin_device_id, schema_version";
const SNAPSHOT_COLS: &str = "snapshot_id, content_sha256, files_root, connector_ids_json, device_ids_json, policy_binding_ids_json, memory_scope, instruction_digest, origin_device_id, schema_version, binding_location_id, binding_worktree_id, binding_root_digest";

/// One transaction-local seq: the id suffix when the id carries
/// one, else MAX(seq) + 1 (mirrors the seam convention).
pub(crate) fn tx_seq(tx: &rusqlite::Transaction<'_>, table: &str, id: &str) -> Result<i64, String> {
    let suffix = id_suffix(id);
    if suffix > 0 {
        return Ok(suffix);
    }
    let max: Option<i64> = tx
        .query_row(&format!("SELECT MAX(seq) FROM {table}"), [], |row| row.get(0))
        .map_err(err)?;
    Ok(max.unwrap_or(0) + 1)
}

/// Next `prefix-N` id in a table: one past the largest numeric
/// suffix present. Computed inside the caller's transaction, so
/// under the single-writer connection mutex it cannot race.
pub(crate) fn next_prefixed_id(
    tx: &rusqlite::Transaction<'_>,
    table: &str,
    id_col: &str,
    prefix: &str,
) -> Result<String, String> {
    let mut stmt = tx
        .prepare(&format!("SELECT {id_col} FROM {table}"))
        .map_err(err)?;
    let ids = stmt
        .query_map([], |row| row.get::<_, String>(0))
        .map_err(err)?
        .collect::<Result<Vec<String>, _>>()
        .map_err(err)?;
    let max = ids
        .iter()
        .filter_map(|id| id.strip_prefix(prefix)?.parse::<i64>().ok())
        .max()
        .unwrap_or(0);
    Ok(format!("{prefix}{}", max + 1))
}

fn insert_worker_session_tx(
    tx: &rusqlite::Transaction<'_>,
    row: &WorkerSessionRow,
) -> Result<(), String> {
    let seq = tx_seq(tx, "worker_sessions", &row.worker_session_id)?;
    let now = now_ms() as i64;
    tx.execute(
        "INSERT INTO worker_sessions (seq, worker_session_id, origin_device_id, status, detail, schema_version, created_ms, updated_at_ms)
         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?7)",
        params![seq, row.worker_session_id, row.origin_device_id, row.status, row.detail, row.schema_version, now],
    )
    .map_err(err)?;
    Ok(())
}

fn insert_assignment_tx(
    tx: &rusqlite::Transaction<'_>,
    row: &AssignmentRow,
) -> Result<(), String> {
    let seq = tx_seq(tx, "assignments", &row.assignment_id)?;
    let now = now_ms() as i64;
    tx.execute(
        "INSERT INTO assignments (seq, assignment_id, execution_id, worker_session_id, origin_device_id, status, detail, lease_expires_ms, heartbeat_ms, schema_version, created_ms, updated_at_ms)
         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?11)",
        params![seq, row.assignment_id, row.execution_id, row.worker_session_id, row.origin_device_id, row.status, row.detail, row.lease_expires_ms, row.heartbeat_ms, row.schema_version, now],
    )
    .map_err(err)?;
    Ok(())
}

pub(crate) fn insert_checkpoint_tx(
    tx: &rusqlite::Transaction<'_>,
    row: &CheckpointRow,
) -> Result<(), String> {
    let seq = tx_seq(tx, "checkpoints", &row.checkpoint_id)?;
    let now = now_ms() as i64;
    tx.execute(
        "INSERT INTO checkpoints (seq, checkpoint_id, execution_id, execution_seq, kind, payload_json, origin_device_id, schema_version, created_ms)
         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9)",
        params![seq, row.checkpoint_id, row.execution_id, row.execution_seq, row.kind, row.payload_json, row.origin_device_id, row.schema_version, now],
    )
    .map_err(err)?;
    Ok(())
}

fn insert_snapshot_tx(
    tx: &rusqlite::Transaction<'_>,
    row: &SnapshotRow,
) -> Result<(), String> {
    let seq = tx_seq(tx, "workspace_snapshots", &row.snapshot_id)?;
    let now = now_ms() as i64;
    tx.execute(
        "INSERT INTO workspace_snapshots (seq, snapshot_id, content_sha256, files_root, connector_ids_json, device_ids_json, policy_binding_ids_json, memory_scope, instruction_digest, origin_device_id, schema_version, binding_location_id, binding_worktree_id, binding_root_digest, created_ms)
         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13, ?14, ?15)",
        params![seq, row.snapshot_id, row.content_sha256, row.files_root, row.connector_ids_json, row.device_ids_json, row.policy_binding_ids_json, row.memory_scope, row.instruction_digest, row.origin_device_id, row.schema_version, row.binding_location_id, row.binding_worktree_id, row.binding_root_digest, now],
    )
    .map_err(err)?;
    Ok(())
}

fn append_assignment_event(
    tx: &rusqlite::Transaction<'_>,
    event_type: &str,
    row: &AssignmentRow,
) -> Result<i64, String> {
    let payload =
        serde_json::to_string(row).map_err(|e| format!("sqlite: cannot encode assignment: {e}"))?;
    append_event(
        tx,
        "assignment",
        &row.assignment_id,
        event_type,
        &payload,
        &row.origin_device_id,
        now_ms() as i64,
        row.schema_version,
    )
}

fn execution_row_tx(
    tx: &rusqlite::Transaction<'_>,
    execution_id: &str,
) -> Result<Option<ExecutionFileRecord>, String> {
    tx.query_row(
        &format!("SELECT {EXECUTION_COLS} FROM executions WHERE execution_id = ?1"),
        params![execution_id],
        execution_from_row,
    )
    .optional()
    .map_err(err)
}

fn assignment_row_tx(
    tx: &rusqlite::Transaction<'_>,
    assignment_id: &str,
) -> Result<Option<AssignmentRow>, String> {
    tx.query_row(
        &format!("SELECT {ASSIGNMENT_COLS} FROM assignments WHERE assignment_id = ?1"),
        params![assignment_id],
        assignment_from_row,
    )
    .optional()
    .map_err(err)
}

pub(crate) fn execution_seq_tx(tx: &rusqlite::Transaction<'_>, execution_id: &str) -> Result<i64, String> {
    tx.query_row(
        "SELECT seq FROM executions WHERE execution_id = ?1",
        params![execution_id],
        |row| row.get(0),
    )
    .map_err(err)
}

fn worker_row_tx(
    tx: &rusqlite::Transaction<'_>,
    worker_session_id: &str,
) -> Result<Option<WorkerSessionRow>, String> {
    tx.query_row(
        &format!("SELECT {WORKER_COLS} FROM worker_sessions WHERE worker_session_id = ?1"),
        params![worker_session_id],
        worker_from_row,
    )
    .optional()
    .map_err(err)
}

/// Assignments currently driving an execution: status
/// `assigned` or `active`. `lost` and `done` are history, never
/// drivers (plan §2.2 recoverability definition).
fn active_assignments_tx(
    tx: &rusqlite::Transaction<'_>,
    execution_id: &str,
) -> Result<Vec<AssignmentRow>, String> {
    let mut stmt = tx
        .prepare(&format!(
            "SELECT {ASSIGNMENT_COLS} FROM assignments WHERE execution_id = ?1 AND status IN ('assigned', 'active') ORDER BY seq ASC"
        ))
        .map_err(err)?;
    let rows = stmt
        .query_map(params![execution_id], assignment_from_row)
        .map_err(err)?
        .collect::<Result<Vec<_>, _>>()
        .map_err(err)?;
    Ok(rows)
}

fn active_assignments_for_worker_tx(
    tx: &rusqlite::Transaction<'_>,
    worker_session_id: &str,
) -> Result<Vec<AssignmentRow>, String> {
    let mut stmt = tx
        .prepare(&format!(
            "SELECT {ASSIGNMENT_COLS} FROM assignments WHERE worker_session_id = ?1 AND status IN ('assigned', 'active') ORDER BY seq ASC"
        ))
        .map_err(err)?;
    let rows = stmt
        .query_map(params![worker_session_id], assignment_from_row)
        .map_err(err)?
        .collect::<Result<Vec<_>, _>>()
        .map_err(err)?;
    Ok(rows)
}

pub(crate) fn effects_for_execution_tx(
    tx: &rusqlite::Transaction<'_>,
    execution_id: &str,
) -> Result<Vec<EffectFileRecord>, String> {
    let mut stmt = tx
        .prepare(&format!(
            "SELECT {EFFECT_COLS} FROM effects WHERE execution_id = ?1 ORDER BY seq ASC, effect_id ASC"
        ))
        .map_err(err)?;
    let rows = stmt
        .query_map(params![execution_id], effect_from_row)
        .map_err(err)?
        .collect::<Result<Vec<_>, _>>()
        .map_err(err)?;
    Ok(rows)
}

fn mark_assignment_tx(
    tx: &rusqlite::Transaction<'_>,
    row: &AssignmentRow,
    status: &str,
    detail: &str,
    event_type: Option<&str>,
) -> Result<(AssignmentRow, i64), String> {
    let now = now_ms() as i64;
    let mut updated = row.clone();
    updated.status = status.to_string();
    updated.detail = Some(detail.to_string());
    tx.execute(
        "UPDATE assignments SET status = ?1, detail = ?2, updated_at_ms = ?3 WHERE assignment_id = ?4",
        params![status, detail, now, row.assignment_id],
    )
    .map_err(err)?;
    // E2-B: the appended event's id is the Inbox source for
    // rows opened off this transition (the sweeper's unknown
    // row); `event-0` when no event is appended.
    let event_id = match event_type {
        Some(event_type) => append_assignment_event(tx, event_type, &updated)?,
        None => 0,
    };
    Ok((updated, event_id))
}

// --- P0-E reads (connection-level, for routes and tests) ---

pub fn get_execution(conn: &Connection, execution_id: &str) -> Result<Option<ExecutionFileRecord>, String> {
    conn.query_row(
        &format!("SELECT {EXECUTION_COLS} FROM executions WHERE execution_id = ?1"),
        params![execution_id],
        execution_from_row,
    )
    .optional()
    .map_err(err)
}

pub fn list_assignments(conn: &Connection) -> Result<Vec<AssignmentRow>, String> {
    let mut stmt = conn
        .prepare(&format!(
            "SELECT {ASSIGNMENT_COLS} FROM assignments ORDER BY seq ASC, assignment_id ASC"
        ))
        .map_err(err)?;
    let rows = stmt
        .query_map([], assignment_from_row)
        .map_err(err)?
        .collect::<Result<Vec<_>, _>>()
        .map_err(err)?;
    Ok(rows)
}

pub fn get_assignment(conn: &Connection, assignment_id: &str) -> Result<Option<AssignmentRow>, String> {
    conn.query_row(
        &format!("SELECT {ASSIGNMENT_COLS} FROM assignments WHERE assignment_id = ?1"),
        params![assignment_id],
        assignment_from_row,
    )
    .optional()
    .map_err(err)
}

/// E2-B §3.1: the driving worker's heartbeat. `lease_expires_ms`
/// is always the heartbeat + 30 s (WORKER_LEASE_TTL_MS in
/// worker.rs); the driver calls this every 5 s while a run is
/// in flight. A failed write must never kill a run — the
/// driver logs it and carries on (a heartbeat is a liveness
/// signal, not a side effect).
pub fn update_assignment_heartbeat(
    conn: &Connection,
    assignment_id: &str,
    heartbeat_ms: i64,
    lease_expires_ms: i64,
) -> Result<(), String> {
    conn.execute(
        "UPDATE assignments SET heartbeat_ms = ?1, lease_expires_ms = ?2, updated_at_ms = ?1 WHERE assignment_id = ?3",
        params![heartbeat_ms, lease_expires_ms, assignment_id],
    )
    .map_err(err)?;
    Ok(())
}

/// E2-B §3.2: still-driving assignments whose lease has
/// passed. A row with no lease (never heartbeated, e.g.
/// takeover-held) is never expired.
pub fn expired_active_assignments(
    conn: &Connection,
    now_ms: i64,
) -> Result<Vec<AssignmentRow>, String> {
    let mut stmt = conn
        .prepare(&format!(
            "SELECT {ASSIGNMENT_COLS} FROM assignments WHERE status IN ('assigned', 'active') AND lease_expires_ms IS NOT NULL AND lease_expires_ms <= ?1 ORDER BY seq ASC, assignment_id ASC"
        ))
        .map_err(err)?;
    let rows = stmt
        .query_map(params![now_ms], assignment_from_row)
        .map_err(err)?
        .collect::<Result<Vec<_>, _>>()
        .map_err(err)?;
    Ok(rows)
}

/// Outcome of sweeping one expired assignment.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SweepOutcome {
    /// The assignment was marked lost.
    pub assignment_lost: bool,
    /// Its Execution went to `needs_review` (false when the
    /// Execution was already terminal or missing: the
    /// assignment is still lost, there is just nothing to
    /// review).
    pub execution_transitioned: bool,
}

/// E2-B §3.2: sweep one expired assignment, one transaction.
/// The assignment goes to the same lost terminal state as
/// `shutdown_cleanup` (detail "heartbeat expired"), and — when
/// its Execution is still non-terminal — the Execution goes to
/// `needs_review` with the recovery-scan Inbox shape: a
/// `review_required` row (opened by the transition, same as
/// any status write) plus an `unknown_requires_reconciliation`
/// row sourced from the `assignment.lost` event, with no
/// Effect row (expiry records no Effect; see the sweeper in
/// server.rs). The lease is re-checked inside the transaction:
/// a heartbeat that landed after the list was read wins and
/// the assignment is left alone. Never touches `worker_runs`.
pub fn sweep_expired_assignment(
    conn: &mut Connection,
    assignment_id: &str,
) -> Result<SweepOutcome, String> {
    let tx = conn.transaction().map_err(err)?;
    let outcome = (|| -> Result<SweepOutcome, String> {
        let Some(row) = assignment_row_tx(&tx, assignment_id)? else {
            return Ok(SweepOutcome { assignment_lost: false, execution_transitioned: false });
        };
        if !matches!(row.status.as_str(), "assigned" | "active") {
            return Ok(SweepOutcome { assignment_lost: false, execution_transitioned: false });
        }
        let expired = match row.lease_expires_ms {
            Some(lease) => lease <= now_ms() as i64,
            None => false,
        };
        if !expired {
            return Ok(SweepOutcome { assignment_lost: false, execution_transitioned: false });
        }
        let (_, event_id) = mark_assignment_tx(
            &tx,
            &row,
            "lost",
            "heartbeat expired",
            Some("assignment.lost"),
        )?;
        let Some(execution_id) = row.execution_id.clone() else {
            return Ok(SweepOutcome { assignment_lost: true, execution_transitioned: false });
        };
        let Some(mut execution) = execution_row_tx(&tx, &execution_id)? else {
            return Ok(SweepOutcome { assignment_lost: true, execution_transitioned: false });
        };
        if !crate::execution_store::valid_execution_transition(&execution.status, "needs_review")
        {
            return Ok(SweepOutcome { assignment_lost: true, execution_transitioned: false });
        }
        execution.status = "needs_review".to_string();
        upsert_execution_tx(&tx, &execution, "execution.transitioned", false, None)?;
        // D1-3 (Q-D1-34附带项): the second dedupe hole.
        // The sweep row is execution-keyed (no effect_id),
        // so the guard counts open `unknown_requires_
        // reconciliation` rows for this execution_id. A
        // second sweep of a second lost assignment for the
        // same still-unreviewed execution must not open a
        // second row — the first one is still the open
        // audit item.
        let open: i64 = tx
            .query_row(
                "SELECT COUNT(*) FROM inbox WHERE kind = 'unknown_requires_reconciliation' AND execution_id = ?1 AND resolved_ms IS NULL",
                params![execution_id],
                |row| row.get(0),
            )
            .map_err(err)?;
        if open == 0 {
            insert_inbox(
                &tx,
                "unknown_requires_reconciliation",
                Some(&execution_id),
                None,
                None,
                &format!("event-{event_id}"),
                now_ms() as i64,
            )?;
        }
        Ok(SweepOutcome { assignment_lost: true, execution_transitioned: true })
    })();
    match outcome {
        Ok(result) => {
            tx.commit().map_err(err)?;
            Ok(result)
        }
        Err(detail) => Err(detail),
    }
}

pub fn list_worker_sessions(conn: &Connection) -> Result<Vec<WorkerSessionRow>, String> {
    let mut stmt = conn
        .prepare(&format!(
            "SELECT {WORKER_COLS} FROM worker_sessions ORDER BY seq ASC, worker_session_id ASC"
        ))
        .map_err(err)?;
    let rows = stmt
        .query_map([], worker_from_row)
        .map_err(err)?
        .collect::<Result<Vec<_>, _>>()
        .map_err(err)?;
    Ok(rows)
}

/// The single driving assignment of an execution, if any.
/// At most one exists in practice (takeover 409s on a second
/// driver); the earliest wins if history ever disagrees.
pub fn active_assignment_for_execution(
    conn: &Connection,
    execution_id: &str,
) -> Result<Option<AssignmentRow>, String> {
    conn.query_row(
        &format!(
            "SELECT {ASSIGNMENT_COLS} FROM assignments WHERE execution_id = ?1 AND status IN ('assigned', 'active') ORDER BY seq ASC LIMIT 1"
        ),
        params![execution_id],
        assignment_from_row,
    )
    .optional()
    .map_err(err)
}

/// Driving assignment per execution, for the derived read
/// fields on executions/list (one query, not one per row).
pub fn active_assignments_map(
    conn: &Connection,
) -> Result<std::collections::HashMap<String, String>, String> {
    let mut stmt = conn
        .prepare(
            "SELECT execution_id, assignment_id FROM assignments WHERE execution_id IS NOT NULL AND status IN ('assigned', 'active') ORDER BY seq ASC",
        )
        .map_err(err)?;
    let rows = stmt
        .query_map([], |row| {
            Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?))
        })
        .map_err(err)?
        .collect::<Result<Vec<(String, String)>, _>>()
        .map_err(err)?;
    let mut map = std::collections::HashMap::new();
    for (execution_id, assignment_id) in rows {
        map.entry(execution_id).or_insert(assignment_id);
    }
    Ok(map)
}

pub fn list_checkpoints_for_execution(
    conn: &Connection,
    execution_id: &str,
) -> Result<Vec<CheckpointRow>, String> {
    let mut stmt = conn
        .prepare(&format!(
            "SELECT {CHECKPOINT_COLS} FROM checkpoints WHERE execution_id = ?1 ORDER BY seq ASC, checkpoint_id ASC"
        ))
        .map_err(err)?;
    let rows = stmt
        .query_map(params![execution_id], checkpoint_from_row)
        .map_err(err)?
        .collect::<Result<Vec<_>, _>>()
        .map_err(err)?;
    Ok(rows)
}

/// Latest `execution.plan_position` checkpoint for an
/// execution: highest checkpoint seq (insertion order).
/// NOTE on plan §4.3's "按 execution_seq 最大": a checkpoint's
/// execution_seq is its execution's seq, constant across all
/// checkpoints of one execution, so it cannot order them; the
/// checkpoint's own seq is the insertion order and is what
/// "latest" means here. Checkpoint rows are append-only.
pub fn latest_plan_position(
    conn: &Connection,
    execution_id: &str,
) -> Result<Option<CheckpointRow>, String> {
    conn.query_row(
        &format!(
            "SELECT {CHECKPOINT_COLS} FROM checkpoints WHERE execution_id = ?1 AND kind = 'execution.plan_position' ORDER BY seq DESC LIMIT 1"
        ),
        params![execution_id],
        checkpoint_from_row,
    )
    .optional()
    .map_err(err)
}

pub fn get_snapshot(conn: &Connection, snapshot_id: &str) -> Result<Option<SnapshotRow>, String> {
    conn.query_row(
        &format!("SELECT {SNAPSHOT_COLS} FROM workspace_snapshots WHERE snapshot_id = ?1"),
        params![snapshot_id],
        snapshot_from_row,
    )
    .optional()
    .map_err(err)
}

// --- P0-E writes ---

/// P0-E startup recovery scan (plan §2.2, SQLite mode only).
/// One transaction: every still-`active` WorkerSession →
/// `ended` (detail "process ended"); each such session's
/// `assigned` / `active` Assignments → `lost` (detail
/// "worker stopped", with an `assignment.lost` event each);
/// then a new `active` WorkerSession for this process, whose
/// id is returned and becomes the process's current worker.
/// Assignments under sessions that were already ended, or
/// with no session at all, are untouched: the scan closes
/// exactly the sessions it ends, nothing it did not see die.
/// A failure leaves the transaction uncommitted; the caller
/// fails the startup closed (no partial scan ever lands).
/// E2-A §2.5: a stale worker run the startup probe found,
/// with the outcome the pid probe decided. `detail` is the
/// probe outcome string ("worker run never started" /
/// "worker process survived gateway" / "worker process ended
/// with gateway"); it is stamped onto the scan's unknown
/// Effect by the server, not stored here.
pub struct StaleWorkerRun {
    pub run: WorkerRunRow,
    pub status: String,
    pub detail: String,
}

/// E2-A §2.5: read-only probe (no transaction held): select
/// the queued/running runs, decide orphaned/lost by pid, and
/// kill the process group of a live orphan (the kill sleeps,
/// so it must not hold a transaction). The unknown Effect is
/// NOT created here — the server creates it through
/// `record_effect` between probe and finalize, so the key is
/// computed centrally and the row is exported like every
/// other Effect. Both outcomes get an `unknown` Effect (which
/// opens the Inbox row through the normal upsert trigger) and
/// never an automatic retry: whether the command landed is
/// unknown, and a retried write could land twice. The scan
/// runs before the new worker session is created, so a run
/// finalized here can never be re-driven by this process.
pub fn recovery_probe(conn: &Connection) -> Result<Vec<StaleWorkerRun>, String> {
    let stale_runs: Vec<WorkerRunRow> = {
        let mut stmt = conn
            .prepare(&format!(
                "SELECT {WORKER_RUN_COLS} FROM worker_runs WHERE status IN ('queued', 'running') ORDER BY seq ASC"
            ))
            .map_err(err)?;
        let rows = stmt
            .query_map([], worker_run_from_row)
            .map_err(err)?
            .collect::<Result<Vec<_>, _>>()
            .map_err(err)?;
        rows
    };
    let mut out = Vec::new();
    for run in stale_runs {
        // queued 运行尚未领取 worker，不代表执行结果未知。重启时保留
        // 其排队状态，让新的 sweeper 按 start_at_ms/priority 继续领取；
        // 只有 running（或已经带 pid 的排队异常行）才进入 lost/orphaned
        // 恢复路径。否则到期前重启会错误地把合法排队任务终结为 lost。
        if run.status == "queued" && run.pid.is_none() {
            continue;
        }
        let (status, detail) = match run.pid {
            None => ("lost", "worker run never started"),
            Some(pid) if bu2_agent_runtime::process::process_alive(pid) => {
                ("orphaned", "worker process survived gateway")
            }
            Some(_) => ("lost", "worker process ended with gateway"),
        };
        if status == "orphaned" {
            if let Some(pid) = run.pid {
                bu2_agent_runtime::process::kill_process_group(pid, "TERM");
                std::thread::sleep(std::time::Duration::from_millis(500));
                if bu2_agent_runtime::process::process_alive(pid) {
                    bu2_agent_runtime::process::kill_process_group(pid, "KILL");
                }
            }
        }
        out.push(StaleWorkerRun {
            run,
            status: status.to_string(),
            detail: detail.to_string(),
        });
    }
    Ok(out)
}

/// E2-A §2.5: the finalizing transaction for a probe: end
/// the active worker sessions, lose their assignments, mark
/// each probed run with its outcome + Effect id, and create
/// the new worker session. `stale` carries
/// (run_id, status, effect_id) per probed run.
pub fn recovery_finalize(
    conn: &mut Connection,
    origin_device_id: &str,
    stale: &[(String, String, String)],
) -> Result<String, String> {
    let tx = conn.transaction().map_err(err)?;
    let now = now_ms() as i64;
    let ended: Vec<String> = {
        let mut stmt = tx
            .prepare("SELECT worker_session_id FROM worker_sessions WHERE status = 'active'")
            .map_err(err)?;
        let rows = stmt
            .query_map([], |row| row.get::<_, String>(0))
            .map_err(err)?
            .collect::<Result<Vec<_>, _>>()
            .map_err(err)?;
        rows
    };
    for worker_id in &ended {
        tx.execute(
            "UPDATE worker_sessions SET status = 'ended', detail = 'process ended', updated_at_ms = ?1 WHERE worker_session_id = ?2",
            params![now, worker_id],
        )
        .map_err(err)?;
    }
    for worker_id in &ended {
        for row in active_assignments_for_worker_tx(&tx, worker_id)? {
            mark_assignment_tx(&tx, &row, "lost", "worker stopped", Some("assignment.lost"))?;
        }
    }
    for (run_id, status, effect_id) in stale {
        tx.execute(
            "UPDATE worker_runs SET status = ?1, finished_ms = ?2, effect_id = ?3, updated_at_ms = ?2 WHERE run_id = ?4",
            params![status, now, effect_id, run_id],
        )
        .map_err(err)?;
    }
    let new_id = next_prefixed_id(&tx, "worker_sessions", "worker_session_id", "worker-")?;
    insert_worker_session_tx(
        &tx,
        &WorkerSessionRow {
            worker_session_id: new_id.clone(),
            origin_device_id: origin_device_id.to_string(),
            status: "active".to_string(),
            detail: None,
            schema_version: 1,
        },
    )?;
    tx.commit().map_err(err)?;
    Ok(new_id)
}

/// Clean-shutdown counterpart of the scan (plan §2.1), in
/// one transaction. JUDGEMENT CALL on the plan's singular
/// "current WorkerSession": this gateway is the sole writer
/// of its database, so every still-`active` session belongs
/// to this process's lineage (scan worker plus any takeover
/// workers it created) — ending only the one remembered as
/// "current" would leave a takeover worker active and its
/// assignment un-lost after a clean exit, breaking the plan's
/// own convergence claim ("after shutdown, old workers are
/// all ended, their assignments all lost"). So shutdown ends
/// ALL active sessions (detail "clean shutdown") and loses
/// all their active assignments (detail "worker stopped",
/// with `assignment.lost` events each), converging exactly to
/// the post-scan state, one step earlier. Best-effort at the
/// call site: a failure here never blocks exiting, and a
/// kill -9 simply skips this and lets the next scan close it.
pub fn shutdown_cleanup(conn: &mut Connection) -> Result<(), String> {
    let tx = conn.transaction().map_err(err)?;
    let now = now_ms() as i64;
    let active: Vec<String> = {
        let mut stmt = tx
            .prepare("SELECT worker_session_id FROM worker_sessions WHERE status = 'active'")
            .map_err(err)?;
        let rows = stmt
            .query_map([], |row| row.get::<_, String>(0))
            .map_err(err)?
            .collect::<Result<Vec<_>, _>>()
            .map_err(err)?;
        rows
    };
    for worker_id in &active {
        tx.execute(
            "UPDATE worker_sessions SET status = 'ended', detail = 'clean shutdown', updated_at_ms = ?1 WHERE worker_session_id = ?2",
            params![now, worker_id],
        )
        .map_err(err)?;
    }
    for worker_id in &active {
        for row in active_assignments_for_worker_tx(&tx, worker_id)? {
            mark_assignment_tx(&tx, &row, "lost", "worker stopped", Some("assignment.lost"))?;
        }
    }
    tx.commit().map_err(err)?;
    Ok(())
}

/// One transaction: upsert one execution row (with its
/// `execution.created` event and derived Inbox rows) plus its
/// creation-time workspace snapshot row. The snapshot id is
/// chosen by the caller (the server ties it to the execution
/// number, so no second counter can race the execution id).
pub fn upsert_execution_with_snapshot(
    conn: &mut Connection,
    record: &ExecutionFileRecord,
    snapshot: &SnapshotRow,
) -> Result<(), String> {
    let tx = conn.transaction().map_err(err)?;
    upsert_execution_tx(&tx, record, "execution.created", false, None)?;
    insert_snapshot_tx(&tx, snapshot)?;
    tx.commit().map_err(err)?;
    Ok(())
}

/// Takeover refusal: a stable error code the route maps to
/// 409, versus an internal failure the route maps to 500.
/// Nothing is written on a refusal: the whole operation is
/// one transaction that only commits on success, so even a
/// worker row created for an omitted id rolls back with it.
#[derive(Debug)]
pub enum TakeoverError {
    Refused(&'static str),
    Internal(String),
}

impl TakeoverError {
    pub fn code(&self) -> String {
        match self {
            TakeoverError::Refused(code) => (*code).to_string(),
            TakeoverError::Internal(_) => "takeover_failed".to_string(),
        }
    }
}

fn takeover_internal<T>(result: Result<T, String>) -> Result<T, TakeoverError> {
    result.map_err(TakeoverError::Internal)
}

/// Outcome of a successful takeover: the new driving
/// assignment, the execution row after its worker update, the
/// plan-position checkpoint written at takeover, and any old
/// driving assignments this takeover superseded (normally
/// empty: validation refuses when one exists, see below).
#[derive(Debug, Clone)]
pub struct TakeoverResult {
    pub assignment: AssignmentRow,
    pub execution: ExecutionFileRecord,
    pub checkpoint: CheckpointRow,
    pub superseded: Vec<AssignmentRow>,
}

/// POST /assignments/takeover (plan §2.3), one transaction.
/// Validation, in order: execution exists, execution is not
/// terminal, the named worker (when given) exists and is
/// active, no driving assignment exists. The last check is
/// strict: ANY `assigned` / `active` row for the execution
/// refuses with `assignment_active` — that is what "no double
/// driving" means, and what makes a second takeover 409. The
/// supersede loop after validation is therefore defensive
/// only: it marks any driving row the check somehow missed
/// `lost` ("superseded by takeover") rather than ever leaving
/// two drivers, but under the strict check it finds none.
/// Success writes: the new `active` assignment, the
/// execution's worker update (with an `execution.reassigned`
/// event carrying the post-state record, no Inbox side
/// effects — takeover changes no status, so no status trigger
/// may fire), and one `execution.plan_position` checkpoint
/// snapshotting the Effect list (terminal keys completed, the
/// first non-terminal key next, or null when none remains).
/// Takeover changes no Execution status, no Conversation
/// Session and no Effect row.
pub fn takeover_assignment(
    conn: &mut Connection,
    execution_id: &str,
    worker_session_id: Option<&str>,
    origin_device_id: &str,
) -> Result<TakeoverResult, TakeoverError> {
    let tx = conn.transaction().map_err(err).map_err(TakeoverError::Internal)?;
    let run = || -> Result<TakeoverResult, TakeoverError> {
        let Some(mut execution) = takeover_internal(execution_row_tx(&tx, execution_id))? else {
            return Err(TakeoverError::Refused("execution_not_found"));
        };
        if crate::execution_store::execution_status_group(&execution.status)
            == Some("terminal")
        {
            return Err(TakeoverError::Refused("execution_terminal"));
        }
        let worker_id = match worker_session_id {
            Some(id) => {
                match takeover_internal(worker_row_tx(&tx, id))? {
                    None => return Err(TakeoverError::Refused("worker_session_not_found")),
                    Some(row) if row.status != "active" => {
                        return Err(TakeoverError::Refused("worker_session_not_active"))
                    }
                    Some(_) => id.to_string(),
                }
            }
            None => {
                let id = takeover_internal(next_prefixed_id(
                    &tx,
                    "worker_sessions",
                    "worker_session_id",
                    "worker-",
                ))?;
                takeover_internal(insert_worker_session_tx(
                    &tx,
                    &WorkerSessionRow {
                        worker_session_id: id.clone(),
                        origin_device_id: origin_device_id.to_string(),
                        status: "active".to_string(),
                        detail: None,
                        schema_version: 1,
                    },
                ))?;
                id
            }
        };
        let active = takeover_internal(active_assignments_tx(&tx, execution_id))?;
        if !active.is_empty() {
            return Err(TakeoverError::Refused("assignment_active"));
        }
        // Defensive only (see doc comment): validation above
        // already refused on any driving row.
        let mut superseded = Vec::new();
        for row in &active {
            let (lost, _) = takeover_internal(mark_assignment_tx(
                &tx,
                row,
                "lost",
                "superseded by takeover",
                Some("assignment.lost"),
            ))?;
            superseded.push(lost);
        }
        // E2-B §3.3, Reader 1: the takeover reads
        // `latest_plan_position` and writes the resume point
        // into the takeover event — here, the new assignment's
        // `detail`, which the `assignment.created` event
        // carries in its payload (the `execution.reassigned`
        // event must keep the full execution record for the
        // fold, so it cannot carry the point). The value is
        // the previous checkpoint's raw payload
        // (`{"next_effect_key","completed_keys"}`), or None
        // when no checkpoint exists yet. Audit only: the
        // fresh checkpoint written below already subsumes the
        // previous position (Effects are append-only).
        let resume_point =
            takeover_internal(latest_plan_position(&tx, execution_id))?
                .map(|row| row.payload_json);
        let assignment = AssignmentRow {
            assignment_id: takeover_internal(next_prefixed_id(
                &tx,
                "assignments",
                "assignment_id",
                "assignment-",
            ))?,
            execution_id: Some(execution_id.to_string()),
            worker_session_id: Some(worker_id.clone()),
            origin_device_id: origin_device_id.to_string(),
            status: "active".to_string(),
            detail: resume_point,
            lease_expires_ms: None,
            heartbeat_ms: None,
            schema_version: 1,
        };
        takeover_internal(insert_assignment_tx(&tx, &assignment))?;
        takeover_internal(append_assignment_event(&tx, "assignment.created", &assignment))?;
        // Worker update only: no status change, so no Inbox
        // trigger may fire. The event payload is the updated
        // record, keeping fold(events) == tables exact.
        let now = now_ms() as i64;
        takeover_internal(
            tx.execute(
                "UPDATE executions SET worker_session_id = ?1, updated_at_ms = ?2 WHERE execution_id = ?3",
                params![worker_id, now, execution_id],
            )
            .map_err(err),
        )?;
        execution.worker_session_id = Some(worker_id);
        let payload = serde_json::to_string(&execution)
            .map_err(|e| TakeoverError::Internal(format!("sqlite: cannot encode execution: {e}")))?;
        takeover_internal(append_event(
            &tx,
            "execution",
            execution_id,
            "execution.reassigned",
            &payload,
            &execution.origin_device_id,
            now,
            execution.schema_version as i64,
        ))?;
        // Plan-position checkpoint from the Effect list.
        let effects = takeover_internal(effects_for_execution_tx(&tx, execution_id))?;
        let mut completed_keys: Vec<String> = Vec::new();
        let mut next_effect_key: Option<String> = None;
        for effect in &effects {
            let terminal = bu2_agent_runtime::effect_store::is_terminal_effect_status(&effect.status);
            match (&effect.idempotency_key, terminal) {
                (Some(key), true) => completed_keys.push(key.clone()),
                (Some(key), false) if next_effect_key.is_none() => {
                    next_effect_key = Some(key.clone());
                }
                _ => {}
            }
        }
        let checkpoint = CheckpointRow {
            checkpoint_id: takeover_internal(next_prefixed_id(
                &tx,
                "checkpoints",
                "checkpoint_id",
                "checkpoint-",
            ))?,
            execution_id: Some(execution_id.to_string()),
            execution_seq: takeover_internal(execution_seq_tx(&tx, execution_id))?,
            kind: "execution.plan_position".to_string(),
            payload_json: serde_json::to_string(&serde_json::json!({
                "next_effect_key": next_effect_key,
                "completed_keys": completed_keys,
            }))
            .map_err(|e| TakeoverError::Internal(format!("sqlite: cannot encode checkpoint: {e}")))?,
            origin_device_id: origin_device_id.to_string(),
            schema_version: 1,
        };
        takeover_internal(insert_checkpoint_tx(&tx, &checkpoint))?;
        Ok(TakeoverResult { assignment, execution, checkpoint, superseded })
    };
    let result = run();
    match result {
        Ok(outcome) => {
            tx.commit().map_err(err).map_err(TakeoverError::Internal)?;
            Ok(outcome)
        }
        Err(error) => Err(error),
    }
}

/// Execution transition refusal: unknown id vs illegal edge.
/// The unknown-word case (400) is checked by the route before
/// calling here, from the same vocabulary function.
#[derive(Debug)]
pub enum ExecutionTransitionError {
    NotFound,
    Illegal,
    Internal(String),
}

/// POST /executions/transition (plan §4.2), one transaction:
/// the execution row (with an `execution.transitioned` event
/// and the P0-D Inbox status triggers — a real status change,
/// so review/failed rows open and close exactly as a status
/// write always did) plus, on a terminal landing, its driving
/// assignments → `done` (work under this assignment ended;
/// distinct from takeover's `lost`). Non-terminal landings
/// leave assignments untouched.
pub fn transition_execution(
    conn: &mut Connection,
    execution_id: &str,
    status: &str,
) -> Result<ExecutionFileRecord, ExecutionTransitionError> {
    transition_execution_with_event(conn, execution_id, status, "execution.transitioned", false, None)
}

/// ORC-3 (Q-R3-04): like `transition_execution`, but the
/// review_required row the needs_review close opens
/// names the failed step's Effect (`effect_id` when
/// one exists, else None — the old behaviour). The
/// `source_event_id` stays the Execution transition
/// event's id: Evidence rows produce no events, so
/// there is no Evidence event id to reference (R3-J11).
pub fn transition_execution_with_inbox(
    conn: &mut Connection,
    execution_id: &str,
    status: &str,
    effect_id: Option<&str>,
) -> Result<ExecutionFileRecord, ExecutionTransitionError> {
    transition_execution_with_event(
        conn,
        execution_id,
        status,
        "execution.transitioned",
        false,
        effect_id,
    )
}

/// E2-A §2.3 + P3-C §5.4: like `transition_execution`, but
/// the close opens no Inbox row. Only the Worker driver uses
/// it, for a test run (see `upsert_execution_tx`).
pub fn transition_execution_no_inbox(
    conn: &mut Connection,
    execution_id: &str,
    status: &str,
) -> Result<ExecutionFileRecord, ExecutionTransitionError> {
    transition_execution_with_event(conn, execution_id, status, "execution.transitioned", true, None)
}

/// E2-A §2.8: reconcile one stranded "running" Execution to
/// its §2.3 target, writing the audit event as
/// `execution.reconciled` (full post-state payload, so the
/// fold invariant holds exactly like `execution.transitioned`).
/// Same edge validation and terminal-Assignment discipline as
/// `transition_execution`; the event type is the audit trail
/// that distinguishes a reconciliation from a live transition.
pub fn reconcile_execution(
    conn: &mut Connection,
    execution_id: &str,
    status: &str,
) -> Result<ExecutionFileRecord, ExecutionTransitionError> {
    transition_execution_with_event(conn, execution_id, status, "execution.reconciled", false, None)
}

fn transition_execution_with_event(
    conn: &mut Connection,
    execution_id: &str,
    status: &str,
    event_type: &str,
    suppress_inbox: bool,
    inbox_effect_id: Option<&str>,
) -> Result<ExecutionFileRecord, ExecutionTransitionError> {
    let tx = conn.transaction().map_err(err).map_err(ExecutionTransitionError::Internal)?;
    let run = || -> Result<ExecutionFileRecord, ExecutionTransitionError> {
        let Some(mut record) = execution_row_tx(&tx, execution_id)
            .map_err(ExecutionTransitionError::Internal)?
        else {
            return Err(ExecutionTransitionError::NotFound);
        };
        if !crate::execution_store::valid_execution_transition(&record.status, status) {
            return Err(ExecutionTransitionError::Illegal);
        }
        record.status = status.to_string();
        upsert_execution_tx(&tx, &record, event_type, suppress_inbox, inbox_effect_id)
            .map_err(ExecutionTransitionError::Internal)?;
        if crate::execution_store::execution_status_group(status) == Some("terminal") {
            let now = now_ms() as i64;
            for row in active_assignments_tx(&tx, execution_id)
                .map_err(ExecutionTransitionError::Internal)?
            {
                tx.execute(
                    "UPDATE assignments SET status = 'done', updated_at_ms = ?1 WHERE assignment_id = ?2",
                    params![now, row.assignment_id],
                )
                .map_err(err)
                .map_err(ExecutionTransitionError::Internal)?;
            }
            // D1-3 (plan §4): the Outbox producer. Every
            // terminal transition enqueues exactly one
            // local_notification row, in the SAME transaction
            // as the transition itself — the notification can
            // never exist without the terminal state, nor the
            // terminal state without its notification. The
            // `dedup_key` UNIQUE makes a second terminal
            // attempt a no-op even if this branch ran twice.
            // The summary carries ids and the terminal status
            // only (no payload content, no secrets).
            let summary = canonical_json(&serde_json::json!({
                "execution_id": execution_id,
                "status": status,
            }));
            enqueue_outbox_tx(&tx, execution_id, &summary)
                .map_err(ExecutionTransitionError::Internal)?;
        }
        Ok(record)
    };
    match run() {
        Ok(record) => {
            tx.commit().map_err(err).map_err(ExecutionTransitionError::Internal)?;
            Ok(record)
        }
        Err(error) => Err(error),
    }
}

// --- E2 slice: worker_runs, execution deadlines, run
// checkpoints ---
//
// One writer (the single SQLite connection mutex) and one
// driver (worker.rs): there is no second Worker anywhere.
// Every run-row write that moves a run forward is
// conditional on the row still being `queued` / `running`,
// so a recovery scan that already finalized the row wins
// over a late driver write.

/// Write one `execution.plan_position` checkpoint for an
/// Execution (plan §3.7): the completed-keys / next-key
/// payload is recomputed from the current Effect list,
/// exactly as takeover does. The only checkpoint kind in
/// the system; no new kind is added (plan §2.2).
pub fn write_plan_position_checkpoint(
    conn: &mut Connection,
    execution_id: &str,
    origin_device_id: &str,
) -> Result<CheckpointRow, String> {
    let tx = conn.transaction().map_err(err)?;
    let effects = effects_for_execution_tx(&tx, execution_id)?;
    let mut completed_keys: Vec<String> = Vec::new();
    let mut next_effect_key: Option<String> = None;
    for effect in &effects {
        let terminal = bu2_agent_runtime::effect_store::is_terminal_effect_status(&effect.status);
        match (&effect.idempotency_key, terminal) {
            (Some(key), true) => completed_keys.push(key.clone()),
            (Some(key), false) if next_effect_key.is_none() => {
                next_effect_key = Some(key.clone());
            }
            _ => {}
        }
    }
    let checkpoint = CheckpointRow {
        checkpoint_id: next_prefixed_id(&tx, "checkpoints", "checkpoint_id", "checkpoint-")?,
        execution_id: Some(execution_id.to_string()),
        execution_seq: execution_seq_tx(&tx, execution_id)?,
        kind: "execution.plan_position".to_string(),
        payload_json: serde_json::to_string(&serde_json::json!({
            "next_effect_key": next_effect_key,
            "completed_keys": completed_keys,
        }))
        .map_err(|e| format!("sqlite: cannot encode checkpoint: {e}"))?,
        origin_device_id: origin_device_id.to_string(),
        schema_version: 1,
    };
    insert_checkpoint_tx(&tx, &checkpoint)?;
    tx.commit().map_err(err)?;
    Ok(checkpoint)
}

