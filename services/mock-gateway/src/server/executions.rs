//! server::executions — split from server.rs in R0
//! (zero behavior change; pure file move).

use super::*;

/// Execution of the attempt a loop belongs to. Phase 1 creates
/// exactly one Execution per loop_start, so a loop id maps to at
/// most one record; a loop started before phase 1 (or before
/// executions were persisted) has none, and its effects carry
/// `None` rather than a fabricated id.
pub(crate) fn execution_for_loop(state: &AppState, loop_id: &str) -> Option<String> {
    // P0-D: SQLite snapshot in SQLite mode (None when broken).
    executions_snapshot(state)?
        .into_iter()
        .find(|r| r.loop_id.as_deref() == Some(loop_id))
        .map(|r| r.execution_id.clone())
}

/// P3-A: the worktree id frozen in an Execution's snapshot,
/// if any. SQLite mode only: JSONL mode has no snapshot rows,
/// so the caller falls back to the files root.
fn execution_snapshot_binding_worktree(state: &AppState, execution_id: &str) -> Option<String> {
    let sqlite = state.sqlite.as_ref()?;
    if state.sqlite_is_broken() {
        return None;
    }
    let conn = sqlite.lock().expect("sqlite lock");
    let executions = sqlite_store::list_executions(&conn).ok()?;
    let execution = executions
        .into_iter()
        .find(|e| e.execution_id == execution_id)?;
    let snapshot_id = execution.workspace_snapshot_id?;
    sqlite_store::get_snapshot(&conn, &snapshot_id)
        .ok()?
        .and_then(|row| row.binding_worktree_id)
}

/// R4-F2: read one text file under a loop-resolved
/// root. Path rules mirror `search_code`:
/// `normalize_search_path` rejects `..`, absolute
/// paths, backslashes and NUL lexically; the joined
/// path must canonicalize inside the (already
/// canonical) root, so a symlinked escape fails.
/// A missing file is ToolFailed and other read
/// failures (non-UTF-8, directory) are ToolFailed
/// too — the same outcome the files_root fallthrough
/// maps a 404 / bad read to today.
pub(crate) fn read_loop_file(root: &Path, raw_path: &str) -> Result<String, ErrorCode> {
    let normalized = crate::code_search::normalize_search_path(raw_path)
        .ok_or(ErrorCode::InvalidArguments)?;
    if normalized.is_empty() {
        return Err(ErrorCode::InvalidArguments);
    }
    let canonical_root = root
        .canonicalize()
        .map_err(|_| ErrorCode::InvalidArguments)?;
    let joined =
        canonical_root.join(normalized.replace('/', std::path::MAIN_SEPARATOR_STR));
    let canonical = joined.canonicalize().map_err(|e| match e.kind() {
        std::io::ErrorKind::NotFound | std::io::ErrorKind::PermissionDenied => {
            ErrorCode::ToolFailed
        }
        _ => ErrorCode::InvalidArguments,
    })?;
    if !canonical.starts_with(&canonical_root) {
        return Err(ErrorCode::InvalidArguments);
    }
    std::fs::read_to_string(&canonical).map_err(|_| ErrorCode::ToolFailed)
}

/// P3-A: resolve the search root for a code.search call. An
/// explicit worktree_id wins (it must exist and be active);
/// otherwise the calling loop's Execution snapshot supplies
/// the bound worktree; an unbound execution falls back to the
/// files root (today's file-tool behaviour).
pub(crate) fn resolve_code_search_root(
    state: &AppState,
    worktree_id: Option<&str>,
    binding: Option<&ApprovalBinding>,
) -> Result<PathBuf, &'static str> {
    if let Some(id) = worktree_id.filter(|id| !id.is_empty()) {
        let worktree = {
            let worktrees = state.worktrees.lock().expect("worktree lock");
            let Some(worktree) = worktrees.get(id) else {
                return Err("unknown worktree");
            };
            if worktree.status != WORKTREE_ACTIVE {
                return Err("worktree is archived");
            }
            worktree.clone()
        };
        return worktree_canonical_root(state, &worktree).ok_or("worktree directory unavailable");
    }
    if let Some(binding) = binding {
        if let Some(execution_id) = execution_for_loop(state, &binding.loop_id) {
            if let Some(bound_id) = execution_snapshot_binding_worktree(state, &execution_id) {
                let worktree = {
                    let worktrees = state.worktrees.lock().expect("worktree lock");
                    worktrees
                        .get(&bound_id)
                        .filter(|w| w.status == WORKTREE_ACTIVE)
                        .cloned()
                };
                if let Some(worktree) = worktree {
                    if let Some(root) = worktree_canonical_root(state, &worktree) {
                        return Ok(root);
                    }
                }
            }
        }
    }
    Ok(state.files_root.clone())
}

/// Execution of the current attempt of a task. A task resume spawns
/// a fresh runner attempt and a fresh Execution, so the latest
/// (largest execution-N) record for the task is the current
/// attempt. Whether a resume continues the same Execution is a
/// phase 4 (Q6) decision; until then, latest-wins is the honest
/// mapping for the attempt that just wrote.
pub(crate) fn execution_for_task(state: &AppState, task_id: &str) -> Option<String> {
    // P0-D: SQLite snapshot in SQLite mode (None when broken).
    executions_snapshot(state)?
        .into_iter()
        .filter(|r| r.task_id.as_deref() == Some(task_id))
        .max_by_key(|r| execution_number(&r.execution_id))
        .map(|r| r.execution_id.clone())
}

/// E2-A §2.2: Task status → Execution status. Terminal Task
/// words mirror to the Execution terminal (Q2 mapping):
/// completed→completed, failed/rejected→failed (Execution has
/// no `rejected` word; the in-repo precedent
/// `map_legacy_status_to_new` in effect_store.rs folds
/// "failed"|"rejected" to `failed`), cancelled→cancelled.
/// Non-terminal words (created/running/draft_ready/
/// interrupted) map to `running`: the attempt is still live.
/// A `rejected` Task is terminal, so its Execution closes as
/// `failed`, never as a still-running shell.
pub(crate) fn task_status_to_execution(task_status: &str) -> &'static str {
    match task_status {
        "completed" => "completed",
        "failed" | "rejected" => "failed",
        "cancelled" => "cancelled",
        _ => "running",
    }
}

/// E2-A §2.2: Loop status → Execution status. Completed→
/// completed, Failed→failed, Cancelled→cancelled,
/// NeedsReview→needs_review (Execution `needs_review` is a
/// non-terminal recoverable word while Loop `NeedsReview` ends
/// the round — the words are not equated, only mapped).
/// Created/Running/AwaitingApproval map to `running`.
/// Interrupted maps to `running` but is NEVER used to close an
/// Execution: a Loop Interrupted closes no Execution (the Task
/// stays resumable); only an explicit cancel path closes it.
/// The coupling helper only consults this for terminal Loop
/// statuses, so the Interrupted arm is a statement of that
/// rule, not a transition source.
/// (The plan's reverse display mapping — Execution status →
/// Task/Loop display word — has no gateway consumer: the
/// forward maps are many-to-one, so the reverse is only a
/// display hint, and the web UI reads Execution.status
/// directly. It is deferred rather than added as dead code.)
pub(crate) fn loop_status_to_execution(loop_status: &crate::loop_engine::LoopStatus) -> &'static str {
    use crate::loop_engine::LoopStatus;
    match loop_status {
        LoopStatus::Completed => "completed",
        LoopStatus::Failed => "failed",
        LoopStatus::Cancelled => "cancelled",
        LoopStatus::NeedsReview => "needs_review",
        _ => "running",
    }
}

/// E2-A §2.3: close one Execution to a terminal (or
/// `needs_review`) status, in both backends. In SQLite mode
/// the close runs `sqlite_store::transition_execution`
/// (validates the edge and sets the driving Assignment done
/// on terminal landing), then refreshes the in-memory map
/// and exports the audit. In JSONL/Shadow mode it validates
/// the edge against `valid_execution_transition`, updates
/// the map record and appends the line. A missing Execution,
/// an already-terminal one, or an illegal edge is a no-op
/// (the caller already decided the source is terminal;
/// closing twice must not error). Returns the new status
/// when a transition landed.
pub(crate) fn close_execution(state: &AppState, execution_id: &str, to: &str) -> Option<String> {
    close_execution_inner(state, execution_id, to, false, None)
}

/// ORC-3 (Q-R3-04): like `close_execution`, but the
/// review_required row the needs_review close opens
/// names the failed step's Effect. Only the hand-back
/// path passes one; every other caller keeps the old
/// behaviour (no effect named).
pub(crate) fn close_execution_with_inbox(
    state: &AppState,
    execution_id: &str,
    to: &str,
    effect_id: Option<&str>,
) -> Option<String> {
    close_execution_inner(state, execution_id, to, false, effect_id)
}

/// ORC-3 (R3-J6): the current status word of one
/// Execution, for the resume transition in
/// `begin_execution` (a needs_review Execution
/// returns to running when execution resumes).
pub(crate) fn execution_status(state: &AppState, execution_id: &str) -> Option<String> {
    executions_snapshot(state)?
        .into_iter()
        .find(|record| record.execution_id == execution_id)
        .map(|record| record.status)
}

/// E2-A §2.3 + P3-C §5.4: like `close_execution`, but the
/// close opens no Inbox row. The Worker driver uses it
/// for a test run (a test result is a result, not
/// something to review); ORC-3 (R3-J18b) the Executor
/// step logic uses it too, for a failed cargo-test
/// step — the finalizer no longer closes Executor-step
/// runs, so the step logic suppresses the row itself.
/// In JSONL/Shadow modes there is no Inbox side
/// effect to suppress; the flag only threads the SQLite path.
pub(crate) fn close_execution_no_inbox(
    state: &AppState,
    execution_id: &str,
    to: &str,
) -> Option<String> {
    close_execution_inner(state, execution_id, to, true, None)
}

fn close_execution_inner(
    state: &AppState,
    execution_id: &str,
    to: &str,
    suppress_inbox: bool,
    inbox_effect_id: Option<&str>,
) -> Option<String> {
    if state.sqlite_mode() == StateBackend::Sqlite {
        if state.sqlite_is_broken() {
            return None;
        }
        let Some(sqlite) = &state.sqlite else {
            return None;
        };
        let result = {
            let mut conn = sqlite.lock().expect("sqlite lock");
            if suppress_inbox {
                sqlite_store::transition_execution_no_inbox(&mut conn, execution_id, to)
            } else if let Some(effect_id) = inbox_effect_id {
                sqlite_store::transition_execution_with_inbox(
                    &mut conn,
                    execution_id,
                    to,
                    Some(effect_id),
                )
            } else {
                sqlite_store::transition_execution(&mut conn, execution_id, to)
            }
        };
        match result {
            Ok(record) => {
                state
                    .executions
                    .lock()
                    .expect("execution lock")
                    .insert(record.execution_id.clone(), record.clone());
                refresh_executions_export(state);
                Some(record.status)
            }
            Err(sqlite_store::ExecutionTransitionError::NotFound)
            | Err(sqlite_store::ExecutionTransitionError::Illegal) => None,
            Err(sqlite_store::ExecutionTransitionError::Internal(detail)) => {
                *state.sqlite_broken.lock().expect("sqlite broken lock") = true;
                eprintln!("warning: E2-A execution close failed: {detail}");
                None
            }
        }
    } else {
        let mut executions = state.executions.lock().expect("execution lock");
        let record = executions.get_mut(execution_id)?;
        if !crate::execution_store::valid_execution_transition(&record.status, to) {
            return None;
        }
        record.status = to.to_string();
        let updated = record.clone();
        drop(executions);
        persist_execution_with_snapshot(state, &updated, None);
        Some(updated.status)
    }
}

/// E2-A §2.3: mirror a terminal Task status onto its
/// Execution. Non-terminal Task words are no-ops.
pub(crate) fn close_execution_for_task(state: &AppState, task_id: &str, task_status: &str) {
    if !matches!(task_status, "completed" | "failed" | "rejected" | "cancelled") {
        return;
    }
    let Some(execution_id) = execution_for_task(state, task_id) else {
        return;
    };
    close_execution(state, &execution_id, task_status_to_execution(task_status));
}

/// E2-A §2.3: mirror a terminal Loop status onto its
/// Execution. Interrupted never closes (see
/// `loop_status_to_execution`); non-terminal words are no-ops.
pub(crate) fn close_execution_for_loop(
    state: &AppState,
    loop_id: &str,
    loop_status: &crate::loop_engine::LoopStatus,
) {
    use crate::loop_engine::LoopStatus;
    if !matches!(
        loop_status,
        LoopStatus::Completed | LoopStatus::NeedsReview | LoopStatus::Failed | LoopStatus::Cancelled
    ) {
        return;
    }
    let Some(execution_id) = execution_for_loop(state, loop_id) else {
        return;
    };
    close_execution(state, &execution_id, loop_status_to_execution(loop_status));
}

/// E2-A §2.8: one-time reconciliation of historical stranded
/// "running" Executions (their Task/Loop/Worker already
/// terminal). Applies the §2.3 mapping as transitions, one
/// `execution.reconciled` audit event per row in SQLite mode
/// — never a silent rewrite. Idempotent: after the first run
/// there are no stranded rows left, and the §2.3 coupling
/// prevents new ones, so later startups reconcile zero rows.
/// A Task/Loop/Worker that is itself still non-terminal leaves
/// its Execution running; an adapter Execution with no source
/// is left alone (nothing to map from); a superseded Worker's
/// Execution belongs to the takeover owner and is not touched.
/// Returns the reconciled count (logged when non-zero).
pub(crate) fn reconcile_stranded_executions(state: &AppState) -> usize {
    let executions = match executions_snapshot(state) {
        Some(records) => records,
        None => return 0,
    };
    let runs: Vec<crate::worker::WorkerRunRow> =
        if state.sqlite_mode() == StateBackend::Sqlite {
            match &state.sqlite {
                Some(sqlite) => {
                    let conn = sqlite.lock().expect("sqlite lock");
                    sqlite_store::list_worker_runs(&conn, None, None).unwrap_or_default()
                }
                None => Vec::new(),
            }
        } else {
            Vec::new()
        };
    let mut reconciled = 0usize;
    for exec in executions {
        if exec.status != "running" {
            continue;
        }
        let target: Option<&'static str> = if let Some(task_id) = &exec.task_id {
            state
                .tasks
                .lock()
                .expect("task lock")
                .get(task_id)
                .map(|t| task_status_to_execution(&t.status))
                .filter(|s| *s != "running")
        } else if let Some(loop_id) = &exec.loop_id {
            state
                .loops
                .get(loop_id)
                .ok()
                .map(|v| loop_status_to_execution(&v.record.status))
                .filter(|s| *s != "running")
        } else {
            runs.iter()
                .find(|r| r.execution_id.as_deref() == Some(exec.execution_id.as_str()))
                .and_then(|r| crate::worker::run_status_to_execution(&r.status))
        };
        let Some(target) = target else {
            continue;
        };
        // SQLite mode: reconcile_execution (audit event
        // `execution.reconciled`); other modes: close_execution
        // (the appended JSONL line is the audit).
        let landed = if state.sqlite_mode() == StateBackend::Sqlite {
            let Some(sqlite) = &state.sqlite else {
                continue;
            };
            if state.sqlite_is_broken() {
                continue;
            }
            let mut conn = sqlite.lock().expect("sqlite lock");
            match sqlite_store::reconcile_execution(&mut conn, &exec.execution_id, target) {
                Ok(record) => {
                    drop(conn);
                    state
                        .executions
                        .lock()
                        .expect("execution lock")
                        .insert(record.execution_id.clone(), record.clone());
                    refresh_executions_export(state);
                    true
                }
                Err(_) => false,
            }
        } else {
            close_execution(state, &exec.execution_id, target).is_some()
        };
        if landed {
            reconciled += 1;
        }
    }
    if reconciled > 0 {
        eprintln!("E2-A §2.8: reconciled {reconciled} stranded running executions");
    }
    reconciled
}

/// P0-B adapter: a minimal Execution for a write with no task or
/// loop attempt of its own (direct REST writes, connector/vault
/// management writes). One per write: the write IS the attempt.
/// The status stays "running": the adapter must not invent the
/// phase 4 transitions, and a failed write never reaches this
/// call because every call site records its Effect only on
/// success. Task, loop and device attempts never use this: they
/// resolve their own Execution (execution_for_task,
/// execution_for_loop, or the action record's execution id).
pub(crate) fn adapter_execution(state: &AppState) -> String {
    create_execution(state, None, None).execution_id
}

/// P0-E: after a takeover or transition rewrites an execution
/// row in SQLite mode, regenerate the JSONL audit export
/// best-effort (the P0-D rule: exports refresh on writes, and
/// a takeover/transition is a write even though it is not a
/// persist_execution call).
pub(crate) fn refresh_executions_export(state: &AppState) {
    if state.sqlite_mode() != StateBackend::Sqlite {
        return;
    }
    let (Some(sqlite), Some(path)) = (&state.sqlite, &state.executions_path) else {
        return;
    };
    let conn = sqlite.lock().expect("sqlite lock");
    if let Err(detail) = sqlite_store::export_executions(&conn, path) {
        eprintln!("warning: P0-E executions audit export failed: {detail}");
    }
}

// --- E2 slice: Worker runs (P3-C plan §3.6) ---
//
// SQLite mode only, like takeover/transition: the
// `worker_runs` table is SQLite. Read templates only in
// this slice, so no approval is required and no Effect is
// produced on success.

