//! server::worker_runs — split from server.rs in R0
//! (zero behavior change; pure file move).

use super::*;

#[derive(Debug, Deserialize)]
pub(crate) struct WorkerRunCreateDto {
    pub(crate) worktree_id: String,
    pub(crate) command: String,
    #[serde(default)]
    pub(crate) params: Option<serde_json::Value>,
    #[serde(default)]
    pub(crate) timeout_ms: Option<u64>,
    #[serde(default)]
    pub(crate) execution_id: Option<String>,
    /// P3-C: the approval authorizing this run, when one was
    /// presented. Reads need none; writes and tests carry one
    /// from the loop (already consumed there) or from a
    /// digest-bound /approval/request (consumed at creation).
    /// Stored on the run row for Effect attribution.
    #[serde(default)]
    pub(crate) approval_id: Option<String>,
    /// E2-D batch 2: run-at time (epoch ms). A future value
    /// defers the run until the sweeper's due pass; a past
    /// or absent value means immediate. Normalized at
    /// creation: only a future value is stored (NULL
    /// otherwise), so `start_at_ms IS NOT NULL` is exactly
    /// "deferred run awaiting due". Not covered by the
    /// approval digest (a scheduling parameter, not the
    /// executed command — plan §2.2).
    #[serde(default)]
    pub(crate) start_at_ms: Option<i64>,
    /// E2-D batch 2: plain integer priority, default 0,
    /// larger first. Effective only at the sweeper's
    /// due-fetch ordering (`(priority DESC, seq ASC)`).
    /// Not covered by the approval digest (plan §2.2).
    #[serde(default)]
    pub(crate) priority: Option<i64>,
    /// ORC-5 (Q-R5-09): the swarm this run belongs to.
    /// Set only by the swarm drive (fan-out add-runs
    /// and step runs); the public route DTO never sets
    /// it (a caller cannot attach an arbitrary run to a
    /// swarm). A run carrying a swarm_id bypasses the
    /// one-run-per-Execution guard — see
    /// `create_worker_run` in sqlite_store.
    #[serde(default)]
    pub(crate) swarm_id: Option<String>,
}

impl WorkerRunCreateDto {
    /// ORC-2 (J3): build a run request from inside the
    /// gateway (the Executor). The fields are private
    /// to this module; the constructor is the exact
    /// equivalent of the JSON the POST /worker/runs
    /// handler deserializes — immediate, default
    /// priority, no timeout override.
    pub(crate) fn internal(
        worktree_id: String,
        command: String,
        params: Option<serde_json::Value>,
        execution_id: Option<String>,
        approval_id: Option<String>,
    ) -> Self {
        Self {
            worktree_id,
            command,
            params,
            timeout_ms: None,
            execution_id,
            approval_id,
            start_at_ms: None,
            priority: None,
            swarm_id: None,
        }
    }

    /// ORC-5: attach the run to a swarm (fan-out
    /// add-runs and step runs only — the public route
    /// DTO never carries a swarm_id).
    pub(crate) fn with_swarm_id(mut self, swarm_id: String) -> Self {
        self.swarm_id = Some(swarm_id);
        self
    }

    /// ORC-5 (Q-R5-03): the fan-out priority, recorded
    /// on the copy add-runs. Immediate runs are not
    /// ordered by it (E2-D: priority orders the due
    /// pass only); it is accepted and stored, not
    /// silently dropped.
    pub(crate) fn with_priority(mut self, priority: Option<i64>) -> Self {
        self.priority = priority;
        self
    }
}

/// P3-C run-creation failure: an HTTP status + a short
/// error code. The route renders it as JSON; the loop
/// `worker.run` arm maps it to a ToolOutcome.
pub(crate) struct WorkerCreateError {
    pub status: StatusCode,
    pub code: &'static str,
}

fn worker_create_error(status: StatusCode, code: &'static str) -> WorkerCreateError {
    WorkerCreateError { status, code }
}

fn worker_binding_code(detail: &'static str) -> &'static str {
    match detail {
        "unknown worktree" => "unknown_worktree",
        "worktree is archived" => "worktree_archived",
        "unknown location" => "unknown_location",
        "location is archived" => "location_archived",
        other => other,
    }
}

/// P3-C: the binary for a template. git templates use the
/// startup-resolved git; cargo-test uses cargo. None fails
/// closed with the template's 503 code.
pub(crate) fn worker_binary_for_command(
    state: &AppState,
    command: &str,
) -> Result<PathBuf, WorkerCreateError> {
    if command == "cargo-test" {
        state.cargo_path.clone().ok_or_else(|| {
            worker_create_error(StatusCode::SERVICE_UNAVAILABLE, "cargo_unavailable")
        })
    } else {
        state.git_path.clone().ok_or_else(|| {
            worker_create_error(StatusCode::SERVICE_UNAVAILABLE, "git_unavailable")
        })
    }
}

/// P3-C (§4.2): the worktree-add preconditions, checked
/// before the run is created (branch must not exist, target
/// path must be free, parent must exist). These are
/// best-effort gates, not guarantees: a concurrent creation
/// still fails the git command itself (exit != 0 → failed
/// run, known result). The branch check reads the repo
/// (`git show-ref` in the parent worktree); the path check
/// reads the filesystem under the Location root.
fn check_worktree_add_preconditions(
    state: &AppState,
    git: &Path,
    location_root: &Path,
    repo_root: &Path,
    path: &str,
    branch: &str,
) -> Result<(), WorkerCreateError> {
    let target = crate::worker::contained_path(location_root, path)
        .ok_or_else(|| worker_create_error(StatusCode::BAD_REQUEST, "invalid_path"))?;
    if target.exists() {
        return Err(worker_create_error(
            StatusCode::CONFLICT,
            "worktree_path_exists",
        ));
    }
    if let Some(parent) = target.parent() {
        if !parent.is_dir() {
            return Err(worker_create_error(StatusCode::BAD_REQUEST, "invalid_path"));
        }
    }
    let refname = format!("refs/heads/{branch}");
    let out = crate::worker::run_command_sync(
        state,
        &[
            git.to_string_lossy().into_owned(),
            "show-ref".to_string(),
            "--verify".to_string(),
            "--quiet".to_string(),
            refname,
        ],
        repo_root,
        git,
        std::time::Duration::from_secs(10),
    );
    if !out.timed_out && out.exit_code == Some(0) {
        return Err(worker_create_error(
            StatusCode::CONFLICT,
            "worktree_branch_exists",
        ));
    }
    Ok(())
}

/// Rebuild the run-route params JSON from flat loop-normalized
/// args (P3-C): the loop stores each parameter as its own
/// string key; the allowlist takes a JSON object. Only the
/// template's own keys are copied.
pub(crate) fn worker_run_params_from_args(
    args: &std::collections::BTreeMap<String, String>,
) -> serde_json::Value {
    let mut map = serde_json::Map::new();
    for key in ["path", "branch", "message", "package"] {
        if let Some(value) = args.get(key) {
            map.insert(
                key.to_string(),
                serde_json::Value::String(value.clone()),
            );
        }
    }
    serde_json::Value::Object(map)
}

/// P3-C (§7): the command digest for a loop `worker.run`
/// proposal, computed from the resolved command (never from
/// a client hash). Resolves the worktree (binding + Location
/// root), the binary, and the allowlisted command, then
/// returns the digest + the CommandSpec the approval carries.
/// The loop planning branch calls this — `complete_work` has
/// no AppState, so the proposal-time digest is only the
/// normalized-args digest, overwritten here.
pub(crate) fn worker_command_digest(
    state: &AppState,
    args: &std::collections::BTreeMap<String, String>,
) -> Result<(String, CommandSpec), WorkerCreateError> {
    let worktree_id = args
        .get("worktree_id")
        .ok_or_else(|| worker_create_error(StatusCode::BAD_REQUEST, "missing worktree_id"))?;
    let command = args
        .get("command")
        .ok_or_else(|| worker_create_error(StatusCode::BAD_REQUEST, "missing command"))?;
    let timeout_ms = args
        .get("timeout_ms")
        .and_then(|s| s.parse::<u64>().ok());
    let params = worker_run_params_from_args(args);
    let binding = resolve_worktree_binding(state, worktree_id)
        .map_err(|detail| worker_create_error(StatusCode::BAD_REQUEST, worker_binding_code(detail)))?;
    let worktree = {
        let worktrees = state.worktrees.lock().expect("worktree lock");
        worktrees
            .get(worktree_id)
            .cloned()
            .ok_or_else(|| worker_create_error(StatusCode::BAD_REQUEST, "unknown_worktree"))?
    };
    let cwd = worktree_canonical_root(state, &worktree)
        .ok_or_else(|| worker_create_error(StatusCode::BAD_REQUEST, "worktree_directory_missing"))?;
    let location_root = location_root_for_id(state, &binding.location_id)
        .ok_or_else(|| worker_create_error(StatusCode::BAD_REQUEST, "unknown_location"))?;
    let binary = worker_binary_for_command(state, command)?;
    let resolved = crate::worker::resolve_command(
        command,
        Some(&params),
        &binary,
        &cwd,
        timeout_ms,
        Some(&location_root),
    )
    .map_err(|error| worker_create_error(StatusCode::BAD_REQUEST, error.code()))?;
    if command == "git-worktree-add" {
        // The preconditions are 409s on the route; here a
        // failure fails the loop call (the model proposed a
        // command that cannot run as stated).
        let (path, branch) = match (args.get("path"), args.get("branch")) {
            (Some(p), Some(b)) => (p.as_str(), b.as_str()),
            _ => {
                return Err(worker_create_error(
                    StatusCode::BAD_REQUEST,
                    "invalid_params",
                ));
            }
        };
        check_worktree_add_preconditions(
            state,
            &binary,
            &location_root,
            &cwd,
            path,
            branch,
        )?;
    }
    let cwd_str = cwd.to_string_lossy().into_owned();
    let argv_sha256 = crate::operation_binding::sha256_hex(
        serde_json::to_string(&resolved.argv)
            .unwrap_or_default()
            .as_bytes(),
    );
    let spec = CommandSpec {
        argv_template: command.clone(),
        argv_sha256,
        cwd: cwd_str.clone(),
        timeout_ms: resolved.timeout_ms,
    };
    let digest = crate::operation_binding::command_digest(
        &resolved.argv,
        &cwd_str,
        resolved.timeout_ms,
    );
    Ok((digest, spec))
}

/// P3-C (§7): validate a presented approval_id for a run
/// creation. Digest-bound approvals (from /approval/request)
/// are consumed here, under the approvals lock (tool +
/// approved + unconsumed + digest match, single-use); a
/// second presentation fails (already consumed).
/// Loop-bound approvals (from a loop's worker.run call,
/// already consumed by the loop in resume()) are verified
/// here: approved + consumed + the same tool + the same
/// digest. Their single-use rule is the run row's UNIQUE
/// index on approval_id (checked atomically at insert, and
/// fast-pathed by the caller before an Execution is made).
/// A missing approval, a wrong tool, or a digest mismatch
/// fails closed. Returns the approval id to store on the run
/// row (None when no approval was presented).
fn validate_worker_approval(
    state: &AppState,
    approval_id: &Option<String>,
    digest: &str,
) -> Result<Option<String>, WorkerCreateError> {
    let Some(id) = approval_id else {
        return Ok(None);
    };
    let is_loop_bound = {
        let approvals = state.approvals.lock().expect("approval lock");
        let Some(record) = approvals.get(id) else {
            return Err(worker_create_error(
                StatusCode::NOT_FOUND,
                "unknown_approval",
            ));
        };
        if record.tool != "worker.run" {
            return Err(worker_create_error(
                StatusCode::FORBIDDEN,
                "approval_required",
            ));
        }
        if record.status == ApprovalStatus::Rejected {
            return Err(worker_create_error(
                StatusCode::FORBIDDEN,
                "approval_rejected",
            ));
        }
        if record.status != ApprovalStatus::Approved {
            return Err(worker_create_error(
                StatusCode::FORBIDDEN,
                "approval_required",
            ));
        }
        if record.binding.is_some() {
            if !record.consumed
                || record.operation_digest.as_deref() != Some(digest)
            {
                return Err(worker_create_error(
                    StatusCode::FORBIDDEN,
                    "approval_binding_mismatch",
                ));
            }
            true
        } else {
            false
        }
    };
    if is_loop_bound {
        return Ok(Some(id.clone()));
    }
    // Digest-bound: consume atomically (the check above
    // already failed closed on status; the consume re-checks
    // tool + digest + unconsumed under the same lock).
    consume_bound_approval(state, "worker.run", approval_id, digest).map_err(|_| {
        worker_create_error(StatusCode::FORBIDDEN, "approval_binding_mismatch")
    })?;
    Ok(Some(id.clone()))
}

/// E2-C §4.1: the shared ledger entry for every synchronous
/// write (Device direct + loop, Connector). Only the ENTRY
/// bookkeeping is shared — resolve or build the Execution,
/// record the planned Effect, run the idempotency gate, drive
/// the row to its terminal status — and the drivers stay as
/// they are: nothing here spawns, queues, or runs a Worker,
/// and execution stays synchronous in the caller.
///
/// Shape note (deviation from the plan sketch, forced by the
/// code): the sketch shows one callback-shaped function
/// (plan → gate → execute → terminal). Every current caller
/// is two-phase — the planned row is created in one request
/// (actions_create / plan_loop_effect / the connector
/// handler) and executed in a later one, after an approval
/// is decided — and the Device execution is
/// `spawn_blocking` + await, which a synchronous closure
/// cannot hold. A literal callback parameter would therefore
/// have no caller, and an uncalled `pub(crate)` generic
/// function fails clippy's dead_code lint under `-D
/// warnings`. So the entry is split in two: `ledger_entry`
/// (plan + gate) and `ledger_entry_finish` (terminal
/// transition), and the caller's synchronous execution runs
/// between them. The "no spawn, no queue" discipline is
/// preserved: neither function spawns or queues.
///
/// Gate ordering (deliberate): the gate runs BEFORE the
/// planned row is recorded, so a Replay/Blocked refusal
/// leaves no stray planned row behind.
///
/// Device recovery semantics (§4.2): a Device write has no
/// worker_runs row for the recovery scan to claim. It either
/// completes inside the call — the Effect reaching a terminal
/// status through `ledger_entry_finish` — or the caller gets
/// an error and a failed/unknown Effect is recorded (the
/// timeout arm in `device_set` / the loop tool, and the
/// fallback terminal record in `device_set`).
pub(crate) enum LedgerOutcome {
    Succeeded,
    Failed,
    Unknown,
}

pub(crate) struct LedgerEntry {
    pub execution_id: String,
    pub effect: EffectFileRecord,
}

pub(crate) enum LedgerEntryDecision {
    Entered(LedgerEntry),
    Replay(EffectFileRecord),
    Blocked(EffectFileRecord),
}

/// E2-C §4.1 plan step: resolve the Execution (reuse the
/// caller's when given, else build a minimal one — exactly
/// `adapter_execution`) and record the planned Effect, after
/// the idempotency gate. A Replay/Blocked decision means the
/// caller must NOT execute: an identical write is already
/// settled (Replay) or still unsettled (Blocked), and the
/// existing row is the audit trail. `Unavailable` (broken
/// store, no snapshot to dedupe against) proceeds: recording
/// itself is best-effort and warns the same way.
pub(crate) fn ledger_entry(
    state: &AppState,
    execution_id: Option<String>,
    capability: &str,
    operation: &str,
    scope: &str,
    input_digest: Option<String>,
    approval_id: Option<String>,
) -> LedgerEntryDecision {
    let execution_id = execution_id.unwrap_or_else(|| adapter_execution(state));
    if let Some(digest) = &input_digest {
        match check_idempotency(
            state,
            Some(&execution_id),
            capability,
            operation,
            scope,
            Some(digest),
            None,
        ) {
            IdempotencyDecision::Proceed => {}
            IdempotencyDecision::Replay(other) => return LedgerEntryDecision::Replay(other),
            IdempotencyDecision::Blocked(other) => return LedgerEntryDecision::Blocked(other),
            IdempotencyDecision::Unavailable => {}
        }
    }
    let effect = record_effect(
        state,
        NewEffect {
            execution_id: Some(execution_id.clone()),
            capability: capability.to_string(),
            operation: operation.to_string(),
            scope: scope.to_string(),
            input_digest,
            approval_id,
            status: "planned".to_string(),
        },
    );
    LedgerEntryDecision::Entered(LedgerEntry {
        execution_id,
        effect,
    })
}

/// E2-C §4.1 finish step: drive a planned/authorized/
/// started Effect to its terminal status through the single
/// transition enforcement point (`transition_effect_chain`).
/// The chain is built from the row's current status, so a
/// caller that already drove the row part-way (approval
/// consume → authorized) lands on the same terminal path.
/// An already-terminal row with the same word is returned
/// unchanged (idempotent finish); a different terminal word
/// is a 409, and a missing row is a 404.
pub(crate) fn ledger_entry_finish(
    state: &AppState,
    effect_id: &str,
    outcome: LedgerOutcome,
) -> Result<EffectFileRecord, u16> {
    let terminal = match outcome {
        LedgerOutcome::Succeeded => "succeeded",
        LedgerOutcome::Failed => "failed",
        LedgerOutcome::Unknown => "unknown",
    };
    let Some(current) = effect_by_id(state, effect_id) else {
        return Err(404);
    };
    if current.status == terminal {
        return Ok(current);
    }
    if crate::effect_store::is_terminal_effect_status(&current.status) {
        return Err(409);
    }
    let steps: &[&str] = match current.status.as_str() {
        "planned" => &["authorized", "started", terminal],
        "authorized" => &["started", terminal],
        "started" => &[terminal],
        _ => return Err(409),
    };
    transition_effect_chain(state, effect_id, steps)
}

/// P3-C: the shared run-creation path (the HTTP route and the
/// loop `worker.run` arm). Validates the binding, resolves
/// the command, checks the worktree-add preconditions,
/// validates + consumes a presented approval, creates (or
/// reuses) the Execution, sets the deadline, inserts the run
/// row, and spawns the driver. The loop arm uses the same
/// helper, so a loop-proposed command and a direct route call
/// can never drift apart.
pub(crate) async fn create_worker_run_internal(
    state: &AppState,
    req: WorkerRunCreateDto,
) -> Result<crate::worker::WorkerRunRow, WorkerCreateError> {
    if state.sqlite_is_broken() {
        return Err(worker_create_error(
            StatusCode::INTERNAL_SERVER_ERROR,
            "sqlite_unavailable",
        ));
    }
    let Some(sqlite) = &state.sqlite else {
        return Err(worker_create_error(
            StatusCode::INTERNAL_SERVER_ERROR,
            "sqlite_not_configured",
        ));
    };
    if state.sqlite_mode() != StateBackend::Sqlite {
        return Err(worker_create_error(
            StatusCode::INTERNAL_SERVER_ERROR,
            "sqlite_not_configured",
        ));
    }
    let binary = worker_binary_for_command(state, &req.command)?;
    let binding = match resolve_worktree_binding(state, &req.worktree_id) {
        Ok(binding) => binding,
        Err(detail) => {
            return Err(worker_create_error(
                StatusCode::BAD_REQUEST,
                worker_binding_code(detail),
            ));
        }
    };
    let worktree = match state
        .worktrees
        .lock()
        .expect("worktree lock")
        .get(&req.worktree_id)
        .cloned()
    {
        Some(worktree) => worktree,
        None => {
            return Err(worker_create_error(
                StatusCode::BAD_REQUEST,
                "unknown_worktree",
            ));
        }
    };
    let Some(cwd) = worktree_canonical_root(state, &worktree) else {
        return Err(worker_create_error(
            StatusCode::BAD_REQUEST,
            "worktree_directory_missing",
        ));
    };
    let location_root = location_root_for_id(state, &binding.location_id);
    let resolved = match crate::worker::resolve_command(
        &req.command,
        req.params.as_ref(),
        &binary,
        &cwd,
        req.timeout_ms,
        location_root.as_deref(),
    ) {
        Ok(resolved) => resolved,
        Err(error) => {
            return Err(worker_create_error(
                StatusCode::BAD_REQUEST,
                error.code(),
            ));
        }
    };
    if req.command == "git-worktree-add" {
        let (path, branch) = match req.params.as_ref() {
            Some(serde_json::Value::Object(map)) => {
                let path = map
                    .get("path")
                    .and_then(|v| v.as_str())
                    .unwrap_or_default();
                let branch = map
                    .get("branch")
                    .and_then(|v| v.as_str())
                    .unwrap_or_default();
                (path, branch)
            }
            _ => ("", ""),
        };
        let Some(location_root) = &location_root else {
            return Err(worker_create_error(
                StatusCode::BAD_REQUEST,
                "unknown_location",
            ));
        };
        check_worktree_add_preconditions(
            state,
            &binary,
            location_root,
            &cwd,
            path,
            branch,
        )?;
    }
    // The approval gate (§7): the digest commits the exact
    // resolved argv + cwd + timeout. A digest-bound approval
    // is consumed here; a loop-bound approval was already
    // consumed by the loop and is verified here. The gate
    // runs before any Execution is created, so a rejected
    // approval never leaves a stray Execution behind.
    let cwd_str = cwd.to_string_lossy().into_owned();
    let digest = crate::operation_binding::command_digest(
        &resolved.argv,
        &cwd_str,
        resolved.timeout_ms,
    );
    let approval_id = validate_worker_approval(state, &req.approval_id, &digest)?;
    // Loop-bound replay fast-path (before an Execution is
    // created; the atomic guard is the UNIQUE index at
    // insert).
    if let Some(id) = &approval_id {
        let exists = {
            let conn = sqlite.lock().expect("sqlite lock");
            sqlite_store::worker_run_exists_for_approval(&conn, id)
        };
        match exists {
            Ok(true) => {
                return Err(worker_create_error(
                    StatusCode::CONFLICT,
                    "approval_already_used",
                ));
            }
            Ok(false) => {}
            Err(detail) => {
                eprintln!("warning: E2 worker run approval check failed: {detail}");
                return Err(worker_create_error(
                    StatusCode::INTERNAL_SERVER_ERROR,
                    "sqlite_unavailable",
                ));
            }
        }
    }
    // A named Execution must exist, be non-terminal, and —
    // when its snapshot carries a binding — agree with the
    // requested worktree. An unnamed run gets a minimal
    // Execution frozen to this binding (P0-B precedent).
    let execution_id = match &req.execution_id {
        Some(execution_id) => {
            let execution = {
                let conn = sqlite.lock().expect("sqlite lock");
                sqlite_store::get_execution(&conn, execution_id)
            };
            let execution = match execution {
                Ok(Some(execution)) => execution,
                Ok(None) => {
                    return Err(worker_create_error(
                        StatusCode::NOT_FOUND,
                        "unknown_execution",
                    ));
                }
                Err(detail) => {
                    eprintln!("warning: E2 worker run execution read failed: {detail}");
                    return Err(worker_create_error(
                        StatusCode::INTERNAL_SERVER_ERROR,
                        "sqlite_unavailable",
                    ));
                }
            };
            if crate::execution_store::execution_status_group(&execution.status) == Some("terminal")
            {
                return Err(worker_create_error(
                    StatusCode::CONFLICT,
                    "execution_terminal",
                ));
            }
            if let Some(snapshot_id) = &execution.workspace_snapshot_id {
                let snapshot = {
                    let conn = sqlite.lock().expect("sqlite lock");
                    sqlite_store::get_snapshot(&conn, snapshot_id)
                };
                if let Ok(Some(snapshot)) = snapshot {
                    if let Some(bound) = snapshot.binding_worktree_id {
                        if bound != req.worktree_id {
                            return Err(worker_create_error(
                                StatusCode::CONFLICT,
                                "execution_binding_mismatch",
                            ));
                        }
                    }
                }
            }
            // ORC-5 (Q-R5-04/Q-R5-09): a run carrying a
            // swarm_id bypasses the one-run-per-Execution
            // guard — fan-out runs N steps on the same
            // Execution in parallel by design. The same
            // bypass lives in `create_worker_run`
            // (sqlite_store); both gates must agree.
            let busy = if req.swarm_id.is_some() {
                Ok(Vec::new())
            } else {
                let conn = sqlite.lock().expect("sqlite lock");
                sqlite_store::list_worker_runs(&conn, Some(execution_id), None)
            };
            match busy {
                Ok(rows)
                    if rows
                        .iter()
                        .any(|row| matches!(row.status.as_str(), "queued" | "running")) =>
                {
                    return Err(worker_create_error(
                        StatusCode::CONFLICT,
                        "execution_has_running_worker",
                    ));
                }
                Ok(_) => {}
                Err(detail) => {
                    eprintln!("warning: E2 worker run busy check failed: {detail}");
                    return Err(worker_create_error(
                        StatusCode::INTERNAL_SERVER_ERROR,
                        "sqlite_unavailable",
                    ));
                }
            }
            execution_id.clone()
        }
        None => {
            create_execution_with_binding(
                state,
                None,
                None,
                Some(SnapshotBinding {
                    location_id: binding.location_id.clone(),
                    worktree_id: binding.worktree_id.clone(),
                    root_digest: binding.root_digest.clone(),
                }),
                None,
                None,
            )
            .execution_id
        }
    };
    // Attribution (plan §2.3): the driving assignment, when
    // one exists, and this process's worker session.
    let (assignment_id, worker_session_id) = {
        let conn = sqlite.lock().expect("sqlite lock");
        match sqlite_store::active_assignment_for_execution(&conn, &execution_id) {
            Ok(Some(assignment)) => (
                Some(assignment.assignment_id),
                assignment
                    .worker_session_id
                    .or_else(|| state.current_worker_session()),
            ),
            _ => (None, state.current_worker_session()),
        }
    };
    // E2-D batch 2 (Q-D2 (b)): normalize the deferred start
    // here, once. Only a future `start_at_ms` is a deferred
    // run; a past or absent value is immediate (NULL in the
    // row, so `start_at_ms IS NOT NULL` is exactly
    // "deferred run awaiting due"). The deadline anchors at
    // START, not at creation — a deferred run's budget
    // starts when it starts, so a run deferred an hour
    // cannot expire before it runs. `set_execution_deadline`
    // takes the max, so each run's budget is independent
    // and a run deferred an hour cannot expire before it
    // runs — nor can a later run be refused by an earlier
    // run's short timeout (R5-F2, Q-R5F2-01(a)).
    let now = crate::effect_store::now_ms() as i64;
    let deferred_start_at = req.start_at_ms.filter(|&at| at > now);
    {
        let mut conn = sqlite.lock().expect("sqlite lock");
        let deadline = match deferred_start_at {
            Some(at) => at + resolved.timeout_ms as i64,
            None => now + resolved.timeout_ms as i64,
        };
        if let Err(detail) = sqlite_store::set_execution_deadline(
            &mut conn,
            &execution_id,
            deadline,
        ) {
            eprintln!("warning: E2 worker run deadline write failed: {detail}");
            return Err(worker_create_error(
                StatusCode::INTERNAL_SERVER_ERROR,
                "sqlite_unavailable",
            ));
        }
    }
    let row = crate::worker::WorkerRunRow {
        run_id: String::new(),
        execution_id: Some(execution_id),
        assignment_id,
        worker_session_id,
        command: resolved.template.to_string(),
        argv_json: serde_json::to_string(&resolved.argv).unwrap_or_default(),
        cwd: cwd.to_string_lossy().into_owned(),
        timeout_ms: resolved.timeout_ms as i64,
        status: "queued".to_string(),
        exit_code: None,
        pid: None,
        started_ms: None,
        finished_ms: None,
        tail: String::new(),
        truncated: false,
        effect_id: None,
        approval_id,
        binding_location_id: Some(binding.location_id),
        binding_worktree_id: Some(binding.worktree_id),
        binding_root_digest: Some(binding.root_digest),
        schema_version: 1,
        progress_json: None,
        start_at_ms: deferred_start_at,
        priority: Some(req.priority.unwrap_or(0)),
        swarm_id: req.swarm_id.clone(),
    };
    let row = {
        let mut conn = sqlite.lock().expect("sqlite lock");
        sqlite_store::create_worker_run(&mut conn, &row)
    };
    let row = match row {
        Ok(row) => row,
        Err(detail) if detail == "execution_has_running_worker" => {
            return Err(worker_create_error(
                StatusCode::CONFLICT,
                "execution_has_running_worker",
            ));
        }
        Err(detail) if detail == "approval_already_used" => {
            return Err(worker_create_error(
                StatusCode::CONFLICT,
                "approval_already_used",
            ));
        }
        Err(detail) => {
            eprintln!("warning: E2 worker run create failed: {detail}");
            return Err(worker_create_error(
                StatusCode::INTERNAL_SERVER_ERROR,
                "sqlite_unavailable",
            ));
        }
    };
    // E2-A §2.7: mirror the same-tx writeback into the
    // in-memory map (the HTTP read side in SQLite mode reads
    // SQLite, but the gate paths read the map). No persist
    // call: the SQLite row is already updated by the insert
    // transaction, and a persist would write a spurious
    // `approval.decided` event for a field-only change.
    if let (Some(approval_id), Some(worker_session_id)) =
        (&row.approval_id, &row.worker_session_id)
    {
        let mut approvals = state.approvals.lock().expect("approval lock");
        if let Some(approval) = approvals.get_mut(approval_id) {
            approval.consumed_by_worker_session_id = Some(worker_session_id.clone());
        }
    }
    // E2-D batch 2: a deferred run is only a row until its
    // due time — the sweeper starts it. An immediate run
    // spawns here, as before. Double-spawn is impossible by
    // construction: immediate runs have NULL `start_at_ms`
    // (the sweeper's due query never matches them) and
    // deferred runs are never spawned here.
    if deferred_start_at.is_none() {
        tokio::spawn(crate::worker::drive_worker_run(
            state.clone(),
            row.run_id.clone(),
        ));
    }
    Ok(row)
}

// --- Device loop (B-layer single-device validation) ---
//
// The gateway owns the device backend (Fake for now, EventKit later)
// and the action records. The frontend drives the fixed steps
// (create -> approve -> set -> re-query); the gateway only stores
// action records and executes approved sets. Records persist as
// JSONL when MOCK_DEVICE_ACTIONS_PATH is set, mirroring tasks.
//
// The view drives actions sequentially; concurrent set/reject on
// one action is out of scope for this Mock.

