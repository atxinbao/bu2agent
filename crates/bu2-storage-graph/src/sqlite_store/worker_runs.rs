//! sqlite_store::worker_runs — split from sqlite_store.rs in R0
//! (zero behavior change; pure file move).

use super::*;

pub use bu2_agent_runtime::process::WorkerRunRow;

pub(crate) const WORKER_RUN_COLS: &str = "run_id, execution_id, assignment_id, worker_session_id, command, argv_json, cwd, timeout_ms, status, exit_code, pid, started_ms, finished_ms, tail, truncated, effect_id, binding_location_id, binding_worktree_id, binding_root_digest, schema_version, approval_id, progress_json, start_at_ms, priority, swarm_id";

// E2-D 批 2 的新增列是回填列。早期数据库的通用回填器把
// 它们建成 TEXT，而新库的基表定义是 INTEGER；读取时必须兼容
// 两种 SQLite storage class，不能让旧库的类型差异把整个读路由
// 映射成 sqlite_unavailable。
pub(crate) fn optional_i64_compat(row: &rusqlite::Row<'_>, index: usize) -> rusqlite::Result<Option<i64>> {
    match row.get_ref(index)? {
        ValueRef::Null => Ok(None),
        ValueRef::Integer(value) => Ok(Some(value)),
        ValueRef::Real(value) => Ok(Some(value as i64)),
        ValueRef::Text(value) => {
            let text = std::str::from_utf8(value)
                .map_err(|error| FromSqlError::Other(Box::new(error)))?;
            text.parse::<i64>()
                .map(Some)
                .map_err(|error| FromSqlError::Other(Box::new(error)).into())
        }
        ValueRef::Blob(_) => Err(FromSqlError::InvalidType.into()),
    }
}

pub(crate) fn worker_run_from_row(row: &rusqlite::Row<'_>) -> rusqlite::Result<WorkerRunRow> {
    Ok(WorkerRunRow {
        run_id: row.get(0)?,
        execution_id: row.get(1)?,
        assignment_id: row.get(2)?,
        worker_session_id: row.get(3)?,
        command: row.get(4)?,
        argv_json: row.get(5)?,
        cwd: row.get(6)?,
        timeout_ms: row.get(7)?,
        status: row.get(8)?,
        exit_code: row.get(9)?,
        pid: row.get(10)?,
        started_ms: row.get(11)?,
        finished_ms: row.get(12)?,
        tail: row.get(13)?,
        truncated: row.get::<_, i64>(14)? != 0,
        effect_id: row.get(15)?,
        binding_location_id: row.get(16)?,
        binding_worktree_id: row.get(17)?,
        binding_root_digest: row.get(18)?,
        schema_version: row.get(19)?,
        approval_id: row.get(20)?,
        progress_json: row.get(21)?,
        start_at_ms: optional_i64_compat(row, 22)?,
        priority: optional_i64_compat(row, 23)?,
        // ORC-5 (Q-R5-09): NULL on pre-ORC-5 rows (the
        // backfill adds the column; the reader treats
        // NULL as absent, not as a zero-length id).
        swarm_id: row.get(24)?,
    })
}

/// Read worker runs by their swarm. The swarm drive
/// aggregates run terminals per swarm; the swarm view
/// shows each step's run status. Empty (not an error)
/// when the swarm has no runs yet.
pub fn list_worker_runs_by_swarm(
    conn: &Connection,
    swarm_id: &str,
) -> Result<Vec<WorkerRunRow>, String> {
    let mut stmt = conn
        .prepare(&format!(
            "SELECT {WORKER_RUN_COLS} FROM worker_runs WHERE swarm_id = ?1 ORDER BY run_id ASC"
        ))
        .map_err(err)?;
    let rows = stmt
        .query_map(params![swarm_id], worker_run_from_row)
        .map_err(err)?
        .collect::<Result<Vec<_>, _>>()
        .map_err(err)?;
    Ok(rows)
}

/// Create a run row, one transaction: a second running run
/// for the same Execution refuses with
/// `execution_has_running_worker` (plan §3.1). The run id
/// is assigned here, from the table max, so a restart can
/// never reuse a counter (C20). The caller's `run_id` is
/// ignored.
pub fn create_worker_run(
    conn: &mut Connection,
    row: &WorkerRunRow,
) -> Result<WorkerRunRow, String> {
    let tx = conn.transaction().map_err(err)?;
    // P3-C run-creation failure (D2): a run on an
    // Execution that already has a queued or running
    // run is an error — UNLESS the run carries a
    // swarm_id. ORC-5 fan-out runs N parallel worker
    // steps on the SAME Execution by design (Q-R5-04,
    // one approval per step, sweeper builds N runs):
    // the swarm's runs are the only runs that bypass
    // this guard, and the swarm drive owns their
    // terminal close (the task stays draft_ready with
    // executor_step_no set, so the run finisher's
    // executor_step_run check skips the Execution
    // close for swarm runs).
    if row.swarm_id.is_none() {
        if let Some(execution_id) = &row.execution_id {
            let running: i64 = tx
                .query_row(
                    "SELECT COUNT(*) FROM worker_runs WHERE execution_id = ?1 AND status IN ('queued', 'running')",
                    params![execution_id],
                    |r| r.get(0),
                )
                .map_err(err)?;
            if running > 0 {
                return Err("execution_has_running_worker".to_string());
            }
        }
    }
    // P3-C: a presented approval authorizes at most one run.
    // The UNIQUE index is the atomic guard; this check in the
    // same transaction turns a concurrent replay into a clean
    // `approval_already_used` instead of a constraint error.
    if let Some(approval_id) = &row.approval_id {
        let used: i64 = tx
            .query_row(
                "SELECT COUNT(*) FROM worker_runs WHERE approval_id = ?1",
                params![approval_id],
                |r| r.get(0),
            )
            .map_err(err)?;
        if used > 0 {
            return Err("approval_already_used".to_string());
        }
    }
    let mut inserted = row.clone();
    inserted.run_id = next_prefixed_id(&tx, "worker_runs", "run_id", "run-")?;
    let seq = tx_seq(&tx, "worker_runs", &inserted.run_id)?;
    let now = now_ms() as i64;
    tx.execute(
        "INSERT INTO worker_runs (seq, run_id, execution_id, assignment_id, worker_session_id, command, argv_json, cwd, timeout_ms, status, exit_code, pid, started_ms, finished_ms, tail, truncated, effect_id, binding_location_id, binding_worktree_id, binding_root_digest, schema_version, created_ms, updated_at_ms, approval_id, progress_json, start_at_ms, priority, swarm_id)
         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13, ?14, ?15, ?16, ?17, ?18, ?19, ?20, ?21, ?22, ?22, ?23, ?24, ?25, ?26, ?27)",
        params![seq, inserted.run_id, inserted.execution_id, inserted.assignment_id, inserted.worker_session_id, inserted.command, inserted.argv_json, inserted.cwd, inserted.timeout_ms, inserted.status, inserted.exit_code, inserted.pid, inserted.started_ms, inserted.finished_ms, inserted.tail, inserted.truncated as i64, inserted.effect_id, inserted.binding_location_id, inserted.binding_worktree_id, inserted.binding_root_digest, inserted.schema_version, now, inserted.approval_id, inserted.progress_json, inserted.start_at_ms, inserted.priority, inserted.swarm_id],
    )
    .map_err(err)?;
    // E2-A §2.7: write the consuming worker session back onto
    // the approval in the SAME transaction as the run insert
    // (plan §2.7): the run row and the approval back-pointer
    // land or roll back together. This is a bare audit-field
    // update, not a lifecycle change — the consumption event
    // was already written when the approval was consumed — so
    // it bypasses `upsert_approval_tx`'s event logic. The
    // in-memory map is updated by the server right after the
    // insert returns; a crash between the two loses only the
    // cache entry (startup reloads it from SQLite).
    //
    // D1-2 (Q-D1-24): the backfill DOES emit its own event
    // now — an explicit `approval.bound` in the same
    // transaction, carrying the stored row after the update,
    // so the folded event log still reproduces the table
    // exactly. No event when the run has no approval (or
    // the row is missing, defensively skipped).
    if let (Some(approval_id), Some(worker_session_id)) =
        (&inserted.approval_id, &inserted.worker_session_id)
    {
        tx.execute(
            "UPDATE approvals SET consumed_by_worker_session_id = ?1, updated_at_ms = ?2 WHERE approval_id = ?3",
            params![worker_session_id, now, approval_id],
        )
        .map_err(err)?;
        if let Some(row) = get_approval(&tx, approval_id)? {
            let payload = serde_json::to_string(&row)
                .map_err(|e| format!("sqlite: cannot encode approval: {e}"))?;
            append_event(
                &tx,
                "approval",
                approval_id,
                "approval.bound",
                &payload,
                "unknown",
                now,
                1,
            )?;
        }
    }
    tx.commit().map_err(err)?;
    Ok(inserted)
}

/// Whether any run row already carries an approval id
/// (P3-C: the route's fast-path replay check for loop-bound
/// approvals, before an Execution is created; the atomic
/// guard is the UNIQUE index, checked in `create_worker_run`).
pub fn worker_run_exists_for_approval(
    conn: &Connection,
    approval_id: &str,
) -> Result<bool, String> {
    let count: i64 = conn
        .query_row(
            "SELECT COUNT(*) FROM worker_runs WHERE approval_id = ?1",
            params![approval_id],
            |row| row.get(0),
        )
        .map_err(err)?;
    Ok(count > 0)
}

pub fn get_worker_run(conn: &Connection, run_id: &str) -> Result<Option<WorkerRunRow>, String> {
    conn.query_row(
        &format!("SELECT {WORKER_RUN_COLS} FROM worker_runs WHERE run_id = ?1"),
        params![run_id],
        worker_run_from_row,
    )
    .optional()
    .map_err(err)
}

/// E2-D batch 2: deferred runs whose due time has arrived,
/// in the order the sweeper starts them — higher priority
/// first, then oldest first (`(priority DESC, seq ASC)`).
/// Only rows with a stored `start_at_ms` can match, so
/// immediate runs (NULL) never appear here. `COALESCE`
/// orders pre-batch-2 rows (NULL priority) as 0.
/// Both comparisons are CAST to INTEGER: old databases
/// store these two columns as TEXT (the generic backfiller
/// created them untyped), and without the CAST the ORDER BY
/// compares lexicographically ('5' before '10') while the
/// WHERE relies on 13-digit strings sorting numerically.
/// Returns full rows; the sweeper applies the
/// per-Execution gate before spawning each one.
pub fn due_deferred_worker_runs(
    conn: &Connection,
    now_ms: i64,
) -> Result<Vec<WorkerRunRow>, String> {
    let mut stmt = conn
        .prepare(&format!(
            "SELECT {WORKER_RUN_COLS} FROM worker_runs WHERE status = 'queued' AND start_at_ms IS NOT NULL AND CAST(start_at_ms AS INTEGER) <= ?1 ORDER BY CAST(COALESCE(priority, 0) AS INTEGER) DESC, seq ASC"
        ))
        .map_err(err)?;
    let rows = stmt
        .query_map(params![now_ms], worker_run_from_row)
        .map_err(err)?
        .collect::<rusqlite::Result<Vec<_>>>()
        .map_err(err)?;
    Ok(rows)
}

/// E2-D batch 2: the run ids of an Execution's
/// queued/running runs — the per-Execution gate's raw
/// material. The caller (the sweeper) filters out the
/// current due set and executions it already started
/// this pass; a run id left over after that filtering
/// means the Execution is genuinely busy (a running run,
/// or a queued immediate run about to be claimed) and
/// the due candidate must wait for a later tick.
pub fn active_run_ids_for_execution(
    conn: &Connection,
    execution_id: &str,
) -> Result<Vec<String>, String> {
    let mut stmt = conn
        .prepare(
            "SELECT run_id FROM worker_runs WHERE execution_id = ?1 AND status IN ('queued', 'running')",
        )
        .map_err(err)?;
    let rows = stmt
        .query_map(params![execution_id], |row| row.get::<_, String>(0))
        .map_err(err)?
        .collect::<rusqlite::Result<Vec<_>>>()
        .map_err(err)?;
    Ok(rows)
}

/// The run that produced an Effect, by the run row's
/// `effect_id` (P3-C: the Evidence observe path re-derives
/// the run's argv/cwd from it). None for Effects no run
/// produced (legacy / hand-made rows).
pub fn get_worker_run_by_effect_id(
    conn: &Connection,
    effect_id: &str,
) -> Result<Option<WorkerRunRow>, String> {
    conn.query_row(
        &format!("SELECT {WORKER_RUN_COLS} FROM worker_runs WHERE effect_id = ?1"),
        params![effect_id],
        worker_run_from_row,
    )
    .optional()
    .map_err(err)
}

pub fn list_worker_runs(
    conn: &Connection,
    execution_id: Option<&str>,
    status: Option<&str>,
) -> Result<Vec<WorkerRunRow>, String> {
    let mut sql = format!("SELECT {WORKER_RUN_COLS} FROM worker_runs");
    let mut clauses: Vec<String> = Vec::new();
    if execution_id.is_some() {
        clauses.push("execution_id = ?1".to_string());
    }
    if status.is_some() {
        clauses.push(format!("status = ?{}", clauses.len() + 1));
    }
    if !clauses.is_empty() {
        sql.push_str(&format!(" WHERE {}", clauses.join(" AND ")));
    }
    sql.push_str(" ORDER BY seq ASC, run_id ASC");
    let mut stmt = conn.prepare(&sql).map_err(err)?;
    let rows = match (execution_id, status) {
        (Some(execution), Some(status)) => stmt
            .query_map(params![execution, status], worker_run_from_row)
            .map_err(err)?
            .collect::<Result<Vec<_>, _>>()
            .map_err(err)?,
        (Some(execution), None) => stmt
            .query_map(params![execution], worker_run_from_row)
            .map_err(err)?
            .collect::<Result<Vec<_>, _>>()
            .map_err(err)?,
        (None, Some(status)) => stmt
            .query_map(params![status], worker_run_from_row)
            .map_err(err)?
            .collect::<Result<Vec<_>, _>>()
            .map_err(err)?,
        (None, None) => stmt
            .query_map([], worker_run_from_row)
            .map_err(err)?
            .collect::<Result<Vec<_>, _>>()
            .map_err(err)?,
    };
    Ok(rows)
}

/// Claim a queued run as running (pid + start time). Only
/// a `queued` row moves: `false` means the scan (or a
/// cancel that already finalized it) owns the run now.
pub fn mark_worker_run_running(
    conn: &mut Connection,
    run_id: &str,
    pid: Option<i64>,
    started_ms: i64,
) -> Result<bool, String> {
    let changed = conn
        .execute(
            "UPDATE worker_runs SET status = 'running', pid = ?1, started_ms = ?2, updated_at_ms = ?2 WHERE run_id = ?3 AND status = 'queued'",
            params![pid, started_ms, run_id],
        )
        .map_err(err)?;
    Ok(changed > 0)
}

/// Terminal write for a run. Only a `queued` / `running`
/// row moves: `false` means the row was already finalized
/// (recovery scan) and the caller must write nothing else.
#[derive(Debug, Clone)]
pub struct RunFinish {
    pub status: String,
    pub exit_code: Option<i64>,
    pub tail: String,
    pub truncated: bool,
    pub effect_id: Option<String>,
}

pub fn finish_worker_run(
    conn: &mut Connection,
    run_id: &str,
    finish: &RunFinish,
) -> Result<bool, String> {
    let now = now_ms() as i64;
    let changed = conn
        .execute(
            "UPDATE worker_runs SET status = ?1, exit_code = ?2, finished_ms = ?3, tail = ?4, truncated = ?5, effect_id = ?6, updated_at_ms = ?3 WHERE run_id = ?7 AND status IN ('queued', 'running')",
            params![finish.status, finish.exit_code, now, finish.tail, finish.truncated as i64, finish.effect_id, run_id],
        )
        .map_err(err)?;
    Ok(changed > 0)
}

/// E2-D §5: rewrite a run's in-flight progress. Same
/// conditional-write discipline as `finish_worker_run`:
/// the update lands only while the row is still
/// `queued`/`running`, so a recovery scan that already
/// finalized the row (orphaned/lost) wins and a terminal
/// row is never overwritten. Returns whether a row changed.
pub fn update_worker_progress(
    conn: &mut Connection,
    run_id: &str,
    progress_json: &str,
) -> Result<bool, String> {
    let now = now_ms() as i64;
    let changed = conn
        .execute(
            "UPDATE worker_runs SET progress_json = ?1, updated_at_ms = ?2 WHERE run_id = ?3 AND status IN ('queued', 'running')",
            params![progress_json, now, run_id],
        )
        .map_err(err)?;
    Ok(changed > 0)
}

