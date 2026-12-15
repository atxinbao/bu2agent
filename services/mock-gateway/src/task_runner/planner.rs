//! task_runner::planner — split from task_runner.rs in R0
//! (zero behavior change; pure file move).

use super::*;

/// ORC-2: resolve the Planner/Executor models for this
/// run, live from the staged record (J6).
pub(crate) fn role_models(state: &AppState) -> (String, String) {
    let staged = state
        .model_staged
        .lock()
        .expect("model staged lock")
        .clone()
        .unwrap_or_default();
    resolve_role_models(&staged, &state.deepseek.config().model)
}

/// ORC-3 (Q-R3-01): the Planner slot, live from the
/// staged record — the re-plan judge and the replan
/// route's Planner round both call the planner slot,
/// never the executor slot and never a hardcoded
/// model. pub(crate): the replan route resolves it.
pub(crate) fn planner_model_for(state: &AppState) -> String {
    role_models(state).0
}

/// E2-B §3.4 (snapshot gate), shared by the Planner and
/// Executor calls: the model call for this task's
/// Execution is denied by the rules frozen in the
/// Execution's snapshot at creation. No Execution yet
/// (the Planner round runs before one exists) → live
/// policy, exactly as the old draft flow did.
/// pub(crate): the replan route's Planner round calls
/// with the same rules.
pub(crate) fn frozen_rules_for(
    state: &AppState,
    task_id: &str,
) -> Option<Vec<crate::policy_store::NetworkRule>> {
    execution_for_task(state, task_id)
        .and_then(|execution_id| crate::server::frozen_network_rules_for_execution(state, &execution_id))
}

/// ORC-2: one audit Evidence row for a Planner/Executor
/// decision (triage, step failure). Best-effort like
/// every other Evidence write: a failure warns, never
/// fails the step it records. pub(crate): the replan
/// route writes its `replan_exhausted` row with it.
pub(crate) fn record_orc_evidence(
    state: &AppState,
    effect_id: &str,
    execution_id: Option<&str>,
    source: &str,
    verdict: &str,
    reason: &str,
    observed: serde_json::Value,
) -> Option<String> {
    let draft = OwnedEvidence {
        effect_id: effect_id.to_string(),
        execution_id: execution_id.map(str::to_string),
        source: source.to_string(),
        verdict: verdict.to_string(),
        reason: reason.to_string(),
        observed_json: serde_json::to_string(&observed).unwrap_or_else(|_| "{}".to_string()),
        checked_ms: now_ms() as i64,
        origin_device_id: state.origin_device_id.clone(),
        schema_version: 1,
    };
    // ORC-4 (R4-J6): the new row's id, so the
    // research report can be named in the second
    // Planner prompt. Existing callers ignore it.
    record_evidence_best_effort(state, &draft)
}

/// ORC-3 (Q-R3-01): the Re-plan-if judge's reply,
/// parsed strictly. `triggered` is the one field the
/// evaluator cannot default; `signal` must name a
/// signal from the step's list when triggered.
#[derive(Debug, Deserialize)]
struct ReplanJudgment {
    triggered: bool,
    #[serde(default)]
    signal: Option<String>,
}

/// ORC-3 (Q-R3-01/02): the outcome of one trigger
/// evaluation. Triggered = the failure matched a
/// signal and the hand-back already landed;
/// NotTriggered = the evaluation ran (one
/// `replan_not_triggered` row) and the caller keeps
/// its original failure path; Aborted = the run was
/// cancelled while the judge call was in flight, so
/// the caller writes nothing and fails nothing.
pub(crate) enum ReplanEvaluation {
    Triggered,
    NotTriggered,
    Aborted,
}

/// ORC-3 (Q-R3-01): build the judge prompt for one
/// step failure: the failure facts plus the step's
/// `replan_if` signal list. The judge returns only a
/// verdict + the matched signal, never a blueprint.
#[allow(clippy::too_many_arguments)]
pub(crate) fn replan_judge_prompt(
    task_id: &str,
    plan: &PlanRow,
    step_no: i64,
    step_kind: &str,
    failure: &str,
    signals: &[crate::plan_store::ReplanIf],
    run_id: Option<&str>,
    run_status: Option<&str>,
    exit_code: Option<i64>,
) -> String {
    let signal_list = signals
        .iter()
        .map(|condition| format!("- {}", condition.signal))
        .collect::<Vec<_>>()
        .join("\n");
    format!(
        "你是任务的重规划判定者。只做判定，不产新蓝图、不写文件、不执行命令。\n\n失败事实如下：\n- 任务：{task_id}\n- 蓝图：{plan_id}\n- 步骤号：{step_no}（kind：{step_kind}）\n- 失败：{failure}\n- worker run：{run_id}，状态：{run_status}，退出码：{exit_code}\n\n该步骤的 replan_if 信号列表如下：\n{signal_list}\n{contract}",
        plan_id = plan.plan_id,
        run_id = run_id.unwrap_or("无"),
        run_status = run_status.unwrap_or("无"),
        exit_code = exit_code
            .map(|code| code.to_string())
            .unwrap_or_else(|| "无".to_string()),
        contract = REPLAN_JUDGE_CONTRACT,
    )
}

/// ORC-3 (Q-R3-05): build the replan route's Planner
/// prompt: the file context plus the old blueprint,
/// the stopped step number and the trigger signal.
/// pub(crate): the replan route builds it.
pub(crate) fn replan_planner_prompt(
    file_context: &str,
    old_plan: &PlanRow,
    step_no: i64,
    signal: Option<&str>,
) -> String {
    format!(
        "{PLANNER_PROMPT_PREFIX}{file_context}{PLANNER_JSON_CONTRACT}\n\n本次为重新规划：旧蓝图如下（JSON）：\n{steps_json}\n停住的步骤号：{step_no}\n触发信号：{signal}\n请基于旧蓝图重新规划：保留仍有效的步骤，修正导致失败的步骤；返回完整的新蓝图（steps 非空，needs_file_change 为 true）。",
        steps_json = old_plan.steps_json,
        signal = signal.unwrap_or("未记录——本次为手动重新规划"),
    )
}

/// ORC-3 (Q-R3-01/02/03/04): evaluate one step
/// failure against the step's `replan_if` signals and,
/// when one matches, hand the task back instead of
/// failing it. Exactly one `replan_*` Evidence row is
/// written per evaluation (R3-J10): `replan_triggered`
/// on a match, `replan_not_triggered` otherwise; the
/// observed carries only the Q-R3-04 fields (no
/// `failure` text — the pre-existing `step_failed`
/// row, when the caller writes one, keeps it).
#[allow(clippy::too_many_arguments)]
pub(crate) async fn evaluate_step_failure(
    state: &AppState,
    task_id: &str,
    plan: &PlanRow,
    step_no: i64,
    step_kind: &str,
    failure: &str,
    execution_id: Option<&str>,
    effect_id: Option<&str>,
    run_id: Option<&str>,
    run_status: Option<&str>,
    exit_code: Option<i64>,
) -> ReplanEvaluation {
    let observed = |signal: Option<&str>| {
        serde_json::json!({
            "task_id": task_id,
            "plan_id": plan.plan_id,
            "step_no": step_no,
            "step_kind": step_kind,
            "signal": signal,
            "run_id": run_id,
            "run_status": run_status,
            "exit_code": exit_code,
        })
    };
    let evidence_effect = effect_id
        .map(str::to_string)
        .unwrap_or_else(|| format!("executor:{task_id}:{step_no}"));
    let record = |reason: &str, signal: Option<&str>| {
        record_orc_evidence(
            state,
            &evidence_effect,
            execution_id,
            "executor",
            "verified",
            reason,
            observed(signal),
        );
    };
    let signals = match plan.replan_if() {
        Ok(signals) => signals,
        Err(_) => {
            // A plan whose replan_if cannot parse is
            // corrupt; the evaluation cannot match
            // anything — record the miss and keep the
            // original failure path.
            record("replan_not_triggered", None);
            return ReplanEvaluation::NotTriggered;
        }
    };
    if signals.is_empty() {
        // R3-J12: no signals, no judge call — a match
        // is impossible by construction.
        record("replan_not_triggered", None);
        return ReplanEvaluation::NotTriggered;
    }
    let planner_model = planner_model_for(state);
    let prompt = replan_judge_prompt(
        task_id,
        plan,
        step_no,
        step_kind,
        failure,
        &signals,
        run_id,
        run_status,
        exit_code,
    );
    let reply = match state
        .deepseek
        .reply_with_rules_and_model(frozen_rules_for(state, task_id), &planner_model, &prompt)
        .await
    {
        DeepseekOutcome::Replied(text) => text,
        // R3-J2: the judge is best-effort — a disabled
        // model, a denied call, or a failed call
        // degrades to NOT triggered and must never
        // change the failure path.
        DeepseekOutcome::Disabled | DeepseekOutcome::Denied(_) | DeepseekOutcome::Failed(_) => {
            record("replan_not_triggered", None);
            return ReplanEvaluation::NotTriggered;
        }
    };
    // Cancel checkpoint: a cancelled run discards the
    // judgment — the cancel path owns the audit, so
    // this evaluation writes nothing.
    if !task_is_active(state, task_id) {
        return ReplanEvaluation::Aborted;
    }
    let judgment = match serde_json::from_str::<ReplanJudgment>(reply.trim()) {
        Ok(judgment) => judgment,
        Err(_) => {
            record("replan_not_triggered", None);
            return ReplanEvaluation::NotTriggered;
        }
    };
    let Some(signal) = judgment
        .signal
        .as_deref()
        .filter(|_| judgment.triggered)
    else {
        record("replan_not_triggered", None);
        return ReplanEvaluation::NotTriggered;
    };
    if !signals.iter().any(|condition| condition.signal == signal) {
        record("replan_not_triggered", None);
        return ReplanEvaluation::NotTriggered;
    }
    record("replan_triggered", Some(signal));
    if hand_back(state, task_id, execution_id, effect_id) {
        ReplanEvaluation::Triggered
    } else {
        ReplanEvaluation::Aborted
    }
}

/// ORC-3 (Q-R3-03/04): hand a task back after a
/// triggered failure. The task stays `draft_ready`
/// (direct assignment — `running → draft_ready` is
/// not a legal edge, and the hand-back is not a
/// failure); the Execution goes `needs_review`, which
/// opens the `review_required` Inbox row naming the
/// failed step's Effect when one exists. The Evidence
/// row is written before the transition (in the
/// caller). With no Execution there is nothing to
/// transition — the task still lands, and the gap is
/// a warning, not an error. The status check and the
/// assignment share one lock acquisition, so a cancel
/// cannot slip between them. Returns false when the
/// task is no longer active (the caller then treats
/// the evaluation as aborted).
pub(crate) fn hand_back(
    state: &AppState,
    task_id: &str,
    execution_id: Option<&str>,
    effect_id: Option<&str>,
) -> bool {
    {
        let mut tasks = state.tasks.lock().expect("task lock");
        let Some(current) = tasks.get_mut(task_id) else {
            return false;
        };
        if !matches!(current.status.as_str(), "running" | "draft_ready") {
            return false;
        }
        current.status = "draft_ready".to_string();
        current.error = None;
        let updated = current.clone();
        persist_task(state, &updated);
    }
    match execution_id {
        Some(id) => {
            close_execution_with_inbox(state, id, "needs_review", effect_id);
        }
        None => {
            eprintln!(
                "warning: ORC-3 hand-back for task {task_id} has no Execution; no Inbox row opened"
            );
        }
    }
    true
}

/// ORC-2: the run's Execution is created here — at the
/// point execution actually starts — not in the run /
/// resume handlers. A triage run never reaches this
/// call, so it never has an Execution (Q-ORC-07).
/// A fresh attempt supersedes any still-running
/// Execution a crashed earlier attempt left behind.
fn begin_execution(state: &AppState, task_id: &str) -> String {
    // ORC-3 (R3-J6): resuming after a hand-back closes
    // the review row: a `needs_review` Execution for
    // the task returns to `running` before the new
    // Execution is created. `supersede_old_task_executions`
    // only touches `running` ones, so without this the
    // row would stay open forever. The transition is
    // what auto-closes it (any non-review status does).
    if let Some(old_id) = execution_for_task(state, task_id) {
        if execution_status(state, &old_id).as_deref() == Some("needs_review") {
            close_execution(state, &old_id, "running");
        }
    }
    let execution = create_execution(state, Some(task_id.to_string()), None);
    crate::server::supersede_old_task_executions(state, task_id, &execution.execution_id);
    execution.execution_id
}

/// ORC-2 (J20): a run that fails in the Planner round
/// still gets an Execution — the E2-A §2.3 invariant
/// (every terminal task closes its Execution) holds for
/// failed attempts. The Execution is created here and
/// closed by `fail()` immediately after. Triage (a
/// successful no-change judgment) is the only run with
/// no Execution (Q-ORC-07).
fn fail_plan_round(state: &AppState, task_id: &str, error: &str) {
    begin_execution(state, task_id);
    fail(state, task_id, error);
}

/// ORC-2 (J20): the Planner-round failure path when
/// the task may already have been cancelled while the
/// model call was in flight. A cancelled run is a
/// cancellation, not a failure: create the Execution
/// shell and close it as cancelled at once, instead
/// of creating a stranded running Execution that
/// `fail()` would then refuse to close.
fn fail_or_cancel_plan_round(state: &AppState, task_id: &str, error: &str) {
    let status = state
        .tasks
        .lock()
        .expect("task lock")
        .get(task_id)
        .map(|r| r.status.clone());
    if status.as_deref() == Some("cancelled") {
        begin_execution(state, task_id);
        crate::server::close_execution_for_task(state, task_id, "cancelled");
        return;
    }
    fail_plan_round(state, task_id, error);
}

/// ORC-2: fail the task for a step failure (Q-ORC-11)
/// and leave the audit row. The step never retries in
/// this batch, the batch never skips ahead, no Inbox
/// row is opened and nothing is re-planned (ORC-3).
/// Ten arguments is deliberate: the failure record
/// carries the step identity plus the worker run's
/// outcome, and no caller bundles them.
///
/// ORC-3 (Q-R3-02): the failure is evaluated against
/// the step's `replan_if` signals BEFORE it is
/// recorded. A match hands the task back (no
/// `step_failed` row, no `fail()`); a cancelled run
/// writes nothing; anything else keeps the original
/// failure path below. No Effect exists yet at the
/// prepare-time failures this covers, so the
/// evaluation's `effect_id` is None here — the
/// worker-run branch passes the run's Effect itself.
#[allow(clippy::too_many_arguments)]
pub(crate) async fn fail_step(
    state: &AppState,
    task_id: &str,
    plan: &PlanRow,
    step_no: i64,
    step_kind: &str,
    failure: &str,
    execution_id: Option<&str>,
    run_id: Option<&str>,
    run_status: Option<&str>,
    exit_code: Option<i64>,
) {
    match evaluate_step_failure(
        state,
        task_id,
        plan,
        step_no,
        step_kind,
        failure,
        execution_id,
        None,
        run_id,
        run_status,
        exit_code,
    )
    .await
    {
        ReplanEvaluation::Triggered | ReplanEvaluation::Aborted => return,
        ReplanEvaluation::NotTriggered => {}
    }
    record_orc_evidence(
        state,
        &format!("executor:{task_id}:{step_no}"),
        execution_id,
        "executor",
        "verified",
        "step_failed",
        serde_json::json!({
            "task_id": task_id,
            "plan_id": plan.plan_id,
            "step_no": step_no,
            "step_kind": step_kind,
            "failure": failure,
            "run_id": run_id,
            "run_status": run_status,
            "exit_code": exit_code,
        }),
    );
    fail(state, task_id, &format!("步骤 {step_no} 失败：{failure}"));
}

/// ORC-2: create a bound `worker.run` approval for one
/// Executor step, mirroring `create_bound_write_approval`:
/// the digest is server-computed from the resolved
/// command (argv + cwd + timeout) via
/// `worker_command_digest`, never from a client hash.
/// The approval is decided by the user in the window;
/// the run creation consumes it (the `worker.run`
/// precedent). Reads need no approval and never call
/// this.
pub(crate) fn create_bound_worker_approval(
    state: &AppState,
    worktree_id: &str,
    command: &str,
    params: &serde_json::Value,
) -> Result<String, String> {
    let mut flat = std::collections::BTreeMap::new();
    flat.insert("worktree_id".to_string(), worktree_id.to_string());
    flat.insert("command".to_string(), command.to_string());
    if let Some(map) = params.as_object() {
        for (key, value) in map {
            if let serde_json::Value::String(s) = value {
                flat.insert(key.clone(), s.clone());
            }
        }
    }
    let (digest, _spec) = worker_command_digest(state, &flat)
        .map_err(|e| format!("worker digest failed: {}", e.code))?;
    let mut next = state.next_approval_id.lock().expect("approval id lock");
    let id = format!("approval-{}", *next);
    *next += 1;
    let record = ApprovalState::new(
        "worker.run".to_string(),
        ApprovalStatus::Pending,
        None,
        false,
        Some(digest),
    );
    if let Err(detail) = persist_approval(state, &id, &record) {
        return Err(format!("approval_audit_failed: {detail}"));
    }
    state.approvals.lock().expect("approval lock").insert(id.clone(), record);
    Ok(id)
}

/// ORC-2 (J7): map a step's `verify_cmd` to a worker-run
/// template, strictly. Worker runs only accept the
/// allowlisted templates (`git-status`, `git-diff`,
/// `git-worktree-add`, `git-commit`, `cargo-test`);
/// an arbitrary shell string can never run through
/// them, and the Executor never invents a shell of its
/// own — an unmappable command is a step failure, not
/// a guess. Only the read/test shapes a plan step can
/// honestly name are mapped here: `git-worktree-add`
/// and `git-commit` are writes the Planner must not
/// emit as a verify step, so they are deliberately
/// absent.
pub(crate) fn resolve_verify_command(
    verify_cmd: &str,
) -> Result<(String, serde_json::Value), String> {
    let cmd = verify_cmd.trim();
    if cmd == "git status" {
        return Ok(("git-status".to_string(), serde_json::json!({})));
    }
    if cmd == "git diff" {
        return Ok(("git-diff".to_string(), serde_json::json!({})));
    }
    if let Some(path) = cmd.strip_prefix("git diff -- ") {
        let path = path.trim();
        if path.is_empty() || path.contains(char::is_whitespace) {
            return Err(format!("verify command not allowlisted: {cmd}"));
        }
        return Ok(("git-diff".to_string(), serde_json::json!({ "path": path })));
    }
    if let Some(package) = cmd.strip_prefix("cargo test -p ") {
        let package = package.trim();
        if package.is_empty() || package.contains(char::is_whitespace) {
            return Err(format!("verify command not allowlisted: {cmd}"));
        }
        return Ok(("cargo-test".to_string(), serde_json::json!({ "package": package })));
    }
    Err(format!("verify command not allowlisted: {cmd}"))
}

fn draft_file_name(task_id: &str) -> String {
    format!("{task_id}.md")
}

/// Draft lookup: the memory map is authoritative for the run; the
/// sidecar files only reload it after a restart.
pub(crate) fn load_draft(state: &AppState, task_id: &str) -> Option<String> {
    state.task_drafts.lock().expect("draft lock").get(task_id).cloned()
}

/// Store a draft in memory and, when a drafts dir is configured,
/// mirror it to `<task_id>.md`. A file failure is a stderr warning
/// only, like every other store here; memory stays authoritative.
pub(crate) fn persist_draft(state: &AppState, task_id: &str, draft: &str) {
    state.task_drafts.lock().expect("draft lock").insert(task_id.to_string(), draft.to_string());
    if let Some(dir) = &state.task_drafts_dir {
        if std::fs::create_dir_all(dir).is_err() {
            eprintln!("warning: cannot create task drafts dir {}", dir.display());
            return;
        }
        let path = dir.join(draft_file_name(task_id));
        if let Err(e) = std::fs::write(&path, draft) {
            eprintln!("warning: cannot write task draft to {}: {e}", path.display());
        }
    }
}

/// Load `<task_id>.md` sidecars into memory. Malformed file names
/// and unreadable files are skipped with a warning.
pub(crate) fn load_draft_dir(dir: &std::path::Path) -> std::collections::HashMap<String, String> {
    let mut out = std::collections::HashMap::new();
    let Ok(entries) = std::fs::read_dir(dir) else {
        return out;
    };
    for entry in entries.flatten() {
        let name = entry.file_name().to_string_lossy().into_owned();
        let Some(task_id) = name.strip_suffix(".md") else {
            continue;
        };
        match std::fs::read_to_string(entry.path()) {
            Ok(draft) => {
                out.insert(task_id.to_string(), draft);
            }
            Err(e) => {
                eprintln!("warning: cannot read task draft {}: {e}", entry.path().display());
            }
        }
    }
    out
}

fn set_status(state: &AppState, task_id: &str, status: &str, error: Option<String>) {
    let mut tasks = state.tasks.lock().expect("task lock");
    if let Some(record) = tasks.get_mut(task_id) {
        record.status = status.to_string();
        record.error = error;
        let updated = record.clone();
        persist_task(state, &updated);
    }
}

pub(crate) fn fail(state: &AppState, task_id: &str, error: &str) {
    // E2-A §2.2: `failed` is only reachable from running /
    // interrupted / draft_ready (the fail call sites). A fail
    // raced past a terminal transition (cancelled / completed /
    // rejected) is dropped, not forced: terminal is terminal.
    let from = state
        .tasks
        .lock()
        .expect("task lock")
        .get(task_id)
        .map(|r| r.status.clone());
    match from.as_deref() {
        Some(from) if crate::task_store::valid_task_status_transition(from, "failed") => {}
        _ => {
            eprintln!(
                "warning: refusing to fail task {} from {}",
                task_id,
                from.as_deref().unwrap_or("?")
            );
            return;
        }
    }
    set_status(state, task_id, "failed", Some(error.to_string()));
    // E2-A §2.3: the terminal Task closes its Execution.
    crate::server::close_execution_for_task(state, task_id, "failed");
}

/// Create a bound fs.write approval for a draft, mirroring the
/// approval_request handler: the digest is server-computed from
/// path + bytes + overwrite mode, and a persist failure fails
/// closed with no id issued.
pub(crate) fn create_bound_write_approval(
    state: &AppState,
    path: &str,
    data: &[u8],
) -> Result<String, String> {
    let Some(digest) = operation_binding::write_digest(path, data, false) else {
        return Err("产物路径无效".to_string());
    };
    let mut next = state.next_approval_id.lock().expect("approval id lock");
    let id = format!("approval-{}", *next);
    *next += 1;
    let record = ApprovalState::new(
        "fs.write".to_string(),
        ApprovalStatus::Pending,
        None,
        false,
        Some(digest),
    );
    if let Err(detail) = persist_approval(state, &id, &record) {
        return Err(format!("approval_audit_failed: {detail}"));
    }
    state.approvals.lock().expect("approval lock").insert(id.clone(), record);
    Ok(id)
}

/// Decide an approval rejected, failing closed like
/// approval_decide: a persist failure restores Pending and the
/// caller sees the error, never a silent rejection. The field
/// access lives in server.rs because ApprovalState fields are
/// private to that module.
pub(crate) fn decide_rejected(state: &AppState, approval_id: &str) -> Result<(), String> {
    decide_approval_rejected(state, approval_id)
}

/// Default artifact path, same rule as the manual flow: root tasks
/// write `report.md`, directory tasks write `{directory}/report.md`.
fn default_artifact_path(directory: &str) -> String {
    if directory.is_empty() {
        "report.md".to_string()
    } else {
        format!("{directory}/report.md")
    }
}

/// Entry point for the run/resume handlers. Handlers validate the
/// entry status; the runner re-checks under the lock so a second
/// spawn can never double-generate.
///
/// ORC-2: `force_execute` is the user's override of the
/// Planner's triage judgment (`tasks_run` +
/// `force_execute: true`, Q-ORC-07); `advance_to` is
/// Some(step_no) only when `tasks_execute` just applied
/// a step and the runner must continue with the next
/// one — the Planner round is skipped on that path (the
/// triage judgment was already made at the start of
/// the run). A fresh run always goes through the
/// Planner round, even for a task that already has a
/// plan (the plan is reused, not re-planned; J5).
pub(crate) async fn run_task(
    state: AppState,
    task_id: String,
    force_execute: bool,
    advance_to: Option<i64>,
) {
    let record = state.tasks.lock().expect("task lock").get(&task_id).cloned();
    let Some(record) = record else {
        return;
    };
    // ORC-5: a task with an active swarm is driven by
    // the swarm drive, not the serial runner — a
    // re-spawned runner would prepare the serial
    // step-1 approval over the swarm's steps. The
    // merge continuation spawns `run_task` only after
    // the swarm row is `completed`, so this guard
    // never blocks it.
    if let Some(sqlite) = &state.sqlite {
        let conn = sqlite.lock().expect("sqlite lock");
        if let Ok(Some(_)) = crate::swarm_store::active_swarm_for_task(&conn, &task_id) {
            return;
        }
    }
    match record.status.as_str() {
        "created" => {
            // The run handler already claimed created -> running;
            // claim here too so a direct spawn is still safe.
            // The guard lives in its own block: a guard whose
            // scope spans the await below would make this future
            // non-Send, even after an explicit drop, because its
            // Drop must run past the await.
            {
                let mut tasks = state.tasks.lock().expect("task lock");
                if let Some(current) = tasks.get_mut(&task_id) {
                    if current.status == "created" {
                        current.status = "running".to_string();
                        current.error = None;
                        let updated = current.clone();
                        persist_task(&state, &updated);
                    }
                }
            }
            dispatch_body(state, record, force_execute, advance_to).await;
        }
        "running" => {
            // Claimed by the run handler; drive straight on.
            dispatch_body(state, record, force_execute, advance_to).await;
        }
        "completed" | "failed" => {
            // E2-A fix F-3 (Q1a): a terminal task re-run (run or
            // resume) claims `running` first, exactly like
            // `created`, then regenerates the draft and a fresh
            // approval. Without this arm the resume handler
            // would accept the completed/failed→running edge and
            // spawn a runner that silently does nothing, leaving
            // a stranded `running` Execution behind.
            {
                let mut tasks = state.tasks.lock().expect("task lock");
                if let Some(current) = tasks.get_mut(&task_id) {
                    if current.status == "completed" || current.status == "failed" {
                        current.status = "running".to_string();
                        current.error = None;
                        let updated = current.clone();
                        persist_task(&state, &updated);
                    }
                }
            }
            dispatch_body(state, record, force_execute, advance_to).await;
        }
        "interrupted" => {
            restore_or_regenerate(state, record).await;
        }
        "draft_ready" if advance_to.is_none() => {
            // ORC-2: the Executor's worker step, spawned by
            // `tasks_execute` after the user approved the
            // step. File steps never reach this arm —
            // `tasks_execute` applies them itself. A compat
            // task (no `executor_step_no`) is left alone:
            // its draft is applied by `tasks_execute`, never
            // by a re-spawned runner.
            execute_current_worker_step(state, record).await;
        }
        _ => {}
    }
}

/// ORC-2: a run that continues mid-Executor (the
/// previous step was just applied) skips the Planner
/// round and prepares the next step directly; every
/// other entry goes through the Planner round.
async fn dispatch_body(
    state: AppState,
    record: TaskFileRecord,
    force_execute: bool,
    advance_to: Option<i64>,
) {
    match advance_to {
        Some(step_no) => {
            continue_executor(state, record, step_no).await;
        }
        None => {
            plan_or_generate(state, record, force_execute).await;
        }
    }
}

/// ORC-2: continue the Executor at the given step
/// (called only from the `tasks_execute` advance).
/// The plan is re-read from SQLite; a missing plan
/// or step fails the task — the runner never guesses
/// which step comes next.
async fn continue_executor(state: AppState, record: TaskFileRecord, step_no: i64) {
    let task_id = record.task_id.clone();
    let Some(plan) = load_current_plan(&state, &task_id) else {
        fail(&state, &task_id, "蓝图缺失，无法继续执行");
        return;
    };
    prepare_executor_step(state, &task_id, &plan, step_no).await;
}

/// ORC-2: load the task's current plan from SQLite.
/// `None` when SQLite is unavailable or the task has
/// no plan row (the caller decides whether that is a
/// failure or a fresh-plan case).
pub(crate) fn load_current_plan(state: &AppState, task_id: &str) -> Option<PlanRow> {
    let sqlite = state.sqlite.as_ref()?;
    if state.sqlite_is_broken() {
        return None;
    }
    let conn = sqlite.lock().ok()?;
    current_plan_for_task(&conn, task_id).ok().flatten()
}

/// ORC-2 (J11): the `tasks_execute` gate for a worker
/// step — the step's approval (when one exists) must
/// already be Approved. A pending approval is not a
/// step failure; the user may still approve it. A
/// read step carries no approval and is always ready.
pub(crate) fn step_approval_ready(state: &AppState, approval_id: Option<&str>) -> bool {
    match approval_id {
        None => true,
        Some(id) => approval_status(state, id) == Some(ApprovalStatus::Approved),
    }
}

/// Interrupted tasks: a surviving draft returns straight to the
/// approval point (its approval is fully persisted, unlike a
/// loop's lost in-memory state); a rejected approval restores
/// the task to rejected, never to draft_ready; no draft means
/// regenerate from scratch.
async fn restore_or_regenerate(state: AppState, record: TaskFileRecord) {
    let Some(draft) = load_draft(&state, &record.task_id) else {
        // Same block-scope rule as run_task: the guard must not
        // span the generate await below.
        {
            let mut tasks = state.tasks.lock().expect("task lock");
            if let Some(current) = tasks.get_mut(&record.task_id) {
                if current.status != "interrupted" {
                    return;
                }
                current.status = "running".to_string();
                current.error = None;
                let updated = current.clone();
                persist_task(&state, &updated);
            }
        }
        plan_or_generate(state, record, false).await;
        return;
    };
    let artifact_path =
        record.artifact_path.clone().unwrap_or_else(|| default_artifact_path(&record.directory));
    let approval_id = match &record.approval_id {
        Some(id) => id.clone(),
        None => {
            // Crash window: the draft sidecar landed but the
            // draft_ready transition did not. Create the approval
            // now from the stored draft; it binds exactly this
            // draft, so no user decision is skipped.
            match create_bound_write_approval(&state, &artifact_path, draft.as_bytes()) {
                Ok(id) => id,
                Err(error) => {
                    fail(&state, &record.task_id, &error);
                    return;
                }
            }
        }
    };
    let mut tasks = state.tasks.lock().expect("task lock");
    let Some(current) = tasks.get_mut(&record.task_id) else {
        return;
    };
    if current.status != "interrupted" {
        return;
    }
    let approval_status = approval_status(&state, &approval_id);
    if approval_status == Some(ApprovalStatus::Rejected) {
        current.status = "rejected".to_string();
    } else {
        current.status = "draft_ready".to_string();
        current.artifact_path = Some(artifact_path);
        current.approval_id = Some(approval_id);
        current.draft_sha256 = Some(operation_binding::sha256_hex(draft.as_bytes()));
        current.draft_bytes = Some(draft.len() as u64);
    }
    let updated = current.clone();
    persist_task(&state, &updated);
}

/// ORC-2: read the task directory's files — the
/// listing rule and per-file cap of the old draft
/// flow, kept verbatim — and render them as prompt
/// context. Errors keep the old draft flow's messages.
/// pub(crate): the replan route reads the same file
/// context the Planner round reads.
pub(crate) fn read_task_files(state: &AppState, directory: &str) -> Result<Vec<String>, String> {
    if ensure_root(&state.files_root).is_err() {
        return Err("无法创建文件根".to_string());
    }
    let Ok(dir) = resolve_file(&state.files_root, directory) else {
        return Err("任务目录不在文件根内".to_string());
    };
    let Ok(entries) = std::fs::read_dir(&dir) else {
        return Err("任务目录不存在或不可读".to_string());
    };
    // Same listing rule as files_list: metadata follows symlinks,
    // directories are skipped, results sort by root-relative path.
    let mut files: Vec<(String, PathBuf)> = Vec::new();
    for entry in entries.flatten() {
        let Ok(metadata) = entry.metadata() else {
            continue;
        };
        if metadata.is_dir() {
            continue;
        }
        let name = entry.file_name().to_string_lossy().into_owned();
        let path = if directory.is_empty() { name } else { format!("{directory}/{name}") };
        files.push((path, entry.path()));
    }
    files.sort_by(|a, b| a.0.cmp(&b.0));
    if files.is_empty() {
        return Err("目录下没有可读文件".to_string());
    }
    let mut parts: Vec<String> = Vec::new();
    for (path, full) in &files {
        let Ok(bytes) = std::fs::read(full) else {
            return Err(format!("生成失败：无法读取文件 {path}"));
        };
        // Per-file cap, cut at a UTF-8 boundary (the frontend's
        // TextDecoder would show a replacement char for a split
        // tail; dropping the tail is the same content, cleaner).
        let mut capped = &bytes[..bytes.len().min(MAX_FILE_BYTES)];
        while !capped.is_empty() && std::str::from_utf8(capped).is_err() {
            capped = &capped[..capped.len() - 1];
        }
        let text = String::from_utf8_lossy(capped);
        parts.push(format!("## {path}\n{text}"));
    }
    Ok(parts)
}

/// ORC-2 (J1): parse the Planner's reply as strict
/// JSON. `serde_json` accepts trailing whitespace and
/// nothing else — a fenced or commentary-wrapped reply
/// fails here, and the task fails with it.
/// pub(crate): the replan route parses the Planner
/// round's reply with the same strict rule.
pub(crate) fn parse_planner_output(text: &str) -> Result<PlannerOutput, String> {
    serde_json::from_str::<PlannerOutput>(text.trim()).map_err(|e| e.to_string())
}

/// ORC-2 (J15): plans live in SQLite (ORC-1's routes
/// are SQLite-only too). Return the shared connection
/// when SQLite mode is active, else None.
fn sqlite_for_plans(
    state: &AppState,
) -> Option<std::sync::Arc<std::sync::Mutex<rusqlite::Connection>>> {
    if state.sqlite_is_broken() {
        return None;
    }
    let sqlite = state.sqlite.as_ref()?;
    if state.sqlite_mode() != crate::sqlite_store::StateBackend::Sqlite {
        return None;
    }
    Some(sqlite.clone())
}

/// ORC-2 (J15 revised): JSONL mode keeps the old
/// single-file draft flow. Plans live in SQLite and a
/// Planner round cannot write a plans row without it,
/// so when the state is not in SQLite mode the run
/// falls back to the pre-ORC-2 draft flow (model text
/// → draft → bound write approval → draft_ready).
/// Production always runs in SQLite mode, so option A
/// (every run plans first) holds there; the fallback
/// covers only the MOCK_STATE_BACKEND=jsonl emergency
/// override and the JSONL-mode tests that pin it.
async fn generate_body(state: AppState, record: TaskFileRecord) {
    let task_id = record.task_id.clone();
    let directory = record.directory.clone();
    let parts = match read_task_files(&state, &directory) {
        Ok(parts) => parts,
        Err(error) => {
            fail(&state, &task_id, &error);
            return;
        }
    };
    let prompt = format!("{PROMPT_PREFIX}{}", parts.join("\n\n"));
    // E2-B §3.4 (snapshot gate): the model call for this
    // task's Execution is denied by the rules frozen in the
    // Execution's snapshot at creation, not by live policy —
    // a mid-flight policy change must not change an in-flight
    // execution's permissions. No frozen rules resolve (no
    // Execution yet, JSONL mode, or an unretained version) →
    // live policy, exactly as before.
    let frozen_rules = crate::server::execution_for_task(&state, &task_id)
        .and_then(|execution_id| {
            crate::server::frozen_network_rules_for_execution(&state, &execution_id)
        });
    // ST-3: the draft call streams (ST-1 layer) and accumulates
    // in memory only. The four failure arms keep today's exact
    // messages; nothing is persisted until a non-empty Finished.
    let draft = match state
        .deepseek
        .reply_stream_with_rules(frozen_rules, &[], &prompt)
        .await
    {
        Err(StreamStartError::Disabled) => {
            fail(&state, &task_id, "模型未配置");
            return;
        }
        Err(StreamStartError::Denied(pattern)) => {
            fail(&state, &task_id, &format!("网络规则拒绝模型调用：{pattern}"));
            return;
        }
        Ok(mut handle) => {
            let mut text = String::new();
            let mut chunks: usize = 0;
            let mut failed = false;
            loop {
                // Cancel checkpoint per event (ST2-J1 pattern:
                // a 100 ms tick, so a cancel lands even when
                // the stream stalls between chunks). A
                // cancelled run aborts the provider request
                // and discards the accumulated text.
                {
                    let tasks = state.tasks.lock().expect("task lock");
                    if tasks.get(&task_id).map(|r| r.status.as_str()) != Some("running") {
                        handle.abort();
                        return;
                    }
                }
                tokio::select! {
                    event = handle.events().recv() => match event {
                        Some(StreamEvent::TextDelta(chunk)) => {
                            chunks += 1;
                            text.push_str(&chunk);
                            eprintln!(
                                "task draft stream: task={task_id} chunk={chunks} bytes={}",
                                text.len()
                            );
                        }
                        Some(StreamEvent::ReasoningDelta(_)) => {}
                        Some(StreamEvent::Finished { .. }) => break,
                        Some(StreamEvent::StreamFailed { .. }) | None => {
                            failed = true;
                            break;
                        }
                    },
                    _ = tokio::time::sleep(std::time::Duration::from_millis(100)) => {}
                }
            }
            if failed {
                fail(&state, &task_id, "模型调用失败");
                return;
            }
            eprintln!(
                "task draft stream settled: task={task_id} chunks={chunks} bytes={}",
                text.len()
            );
            if text.trim().is_empty() {
                fail(&state, &task_id, "模型没有返回报告草稿");
                return;
            }
            text
        }
    };
    // Cancel checkpoint: a cancelled run discards the draft.
    {
        let tasks = state.tasks.lock().expect("task lock");
        if tasks.get(&task_id).map(|r| r.status.as_str()) != Some("running") {
            return;
        }
    }
    let artifact_path = default_artifact_path(&directory);
    persist_draft(&state, &task_id, &draft);
    let approval_id = match create_bound_write_approval(&state, &artifact_path, draft.as_bytes()) {
        Ok(id) => id,
        Err(error) => {
            fail(&state, &task_id, &error);
            return;
        }
    };
    // Final transition shares one lock acquisition with its
    // running check, so a cancel cannot slip between them.
    let mut tasks = state.tasks.lock().expect("task lock");
    if let Some(current) = tasks.get_mut(&task_id) {
        if current.status != "running" {
            return;
        }
        current.status = "draft_ready".to_string();
        current.error = None;
        current.artifact_path = Some(artifact_path);
        current.approval_id = Some(approval_id);
        current.draft_sha256 = Some(operation_binding::sha256_hex(draft.as_bytes()));
        current.draft_bytes = Some(draft.len() as u64);
        let updated = current.clone();
        persist_task(&state, &updated);
    }
}

/// ORC-2: the Planner round replaces the old
/// single-file draft flow. Every `tasks_run` starts
/// here (option A); `draft_ready` compat tasks never
/// reach it — their draft is applied by
/// `tasks_execute` directly (Q-ORC-02).
///
/// The round:
///   1. reads the task files (same listing/caps as
///      the old draft flow);
///   2. JSONL mode (no plans table) falls back to the
///      old single-file draft flow (`generate_body`,
///      J15 revised) — the Planner round needs
///      SQLite, and production always runs there;
///   3. reuses an existing plan when the task has a
///      `plan_id` (the Planner still runs for the
///      triage judgment; J5);
///   4. triages (J4/J9/J13/J14): no file change and
///      no force → answer as the draft, Evidence
///      `no_file_change`, `running → draft_ready →
///      completed` in this run, no Execution, no
///      plan row, no write approval;
///   5. otherwise creates the Execution (only now —
///      a triage run never has one) and prepares
///      step 1. A run that FAILS in the Planner round
///      also gets an Execution (failed, J20) — the
///      E2-A §2.3 invariant holds for failed attempts;
///      triage is the only run with no Execution.
///
/// Cancel is observed at the lock point after the
/// model call: a cancelled run discards the plan but
/// still gets an Execution (cancelled, J20).
/// ORC-4 (Q-R4-05): the research summary is the
/// report's final text truncated to 4000 chars
/// (char-boundary safe).
fn truncate_chars(text: &str, max_chars: usize) -> String {
    if text.chars().count() <= max_chars {
        return text.to_string();
    }
    text.chars().take(max_chars).collect()
}

/// ORC-4: the outcome of one Planner research round.
enum ResearchOutcome {
    /// Report ready: summary + Evidence row id.
    Reported { summary: String, evidence_id: Option<String> },
    /// No report (start failed, loop failed, timed
    /// out): the Planner continues without one.
    Failed,
    /// The task was cancelled mid-research.
    Aborted,
}

/// ORC-4: one Planner model call; a model-side
/// failure fails the plan round exactly like the
/// first-round call does. None means the round
/// already failed and the caller returns.
async fn planner_round_reply(
    state: &AppState,
    task_id: &str,
    frozen_rules: Option<Vec<crate::policy_store::NetworkRule>>,
    planner_model: &str,
    prompt: &str,
) -> Option<String> {
    match state
        .deepseek
        .reply_with_rules_and_model(frozen_rules, planner_model, prompt)
        .await
    {
        DeepseekOutcome::Disabled => {
            fail_or_cancel_plan_round(state, task_id, "模型未配置");
            None
        }
        DeepseekOutcome::Denied(pattern) => {
            fail_or_cancel_plan_round(
                state,
                task_id,
                &format!("网络规则拒绝模型调用：{pattern}"),
            );
            None
        }
        DeepseekOutcome::Failed(_) => {
            fail_or_cancel_plan_round(state, task_id, "模型调用失败");
            None
        }
        DeepseekOutcome::Replied(text) => Some(text),
    }
}

/// ORC-4 (Q-R4-01/Q-R4-09, R4-J3): run one research
/// loop for the Planner's question and write its
/// report (or failure) to Evidence. The internal
/// call goes through the same `start_research` the
/// HTTP route uses (R4-J2), so it gets the same
/// phase check. Best-effort: any failure leaves one
/// `research_failed` row and the Planner continues
/// without a report; the run never fails for
/// research alone. Polls get() every 500 ms until
/// terminal; the deadline is the loop's own budget
/// plus 30 s grace for the last step to land.
async fn run_planner_research(
    state: &AppState,
    task_id: &str,
    file_context: &str,
    question: &str,
    worktree_id: Option<String>,
) -> ResearchOutcome {
    let prompt = crate::routes_loop::research_prompt(file_context, worktree_id.as_deref(), Some(question));
    let loop_id = match crate::routes_loop::start_research(
        state, task_id, prompt, worktree_id, None, None,
    ) {
        Ok(view) => view.record.loop_id,
        Err(LoopError(_, code)) => {
            // R4-J8: no loop was started, so the row
            // carries task_id + the failure code only.
            record_orc_evidence(
                state,
                &format!("research:{task_id}"),
                None,
                "planner",
                "verified",
                "research_failed",
                serde_json::json!({
                    "task_id": task_id,
                    "error": code,
                }),
            );
            return ResearchOutcome::Failed;
        }
    };
    let budget_ms = state
        .loops
        .get(&loop_id)
        .map(|v| v.record.budget_ms)
        .unwrap_or(120_000);
    let deadline =
        std::time::Instant::now() + std::time::Duration::from_millis(budget_ms + 30_000);
    loop {
        if std::time::Instant::now() >= deadline {
            record_orc_evidence(
                state,
                &format!("research:{task_id}"),
                None,
                "planner",
                "verified",
                "research_failed",
                serde_json::json!({
                    "loop_id": loop_id,
                    "task_id": task_id,
                    "error": "research_timeout",
                }),
            );
            return ResearchOutcome::Failed;
        }
        // Cancel checkpoint: a cancelled run stops
        // waiting; the caller handles the close.
        {
            let tasks = state.tasks.lock().expect("task lock");
            if tasks.get(task_id).map(|r| r.status.as_str()) != Some("running") {
                return ResearchOutcome::Aborted;
            }
        }
        match state.loops.get(&loop_id) {
            Ok(view) if view.record.status.terminal() => {
                if view.record.status == LoopStatus::Completed {
                    if let Some(text) = view.final_text.filter(|t| !t.trim().is_empty()) {
                        let summary = truncate_chars(&text, 4000);
                        let evidence_id = record_orc_evidence(
                            state,
                            &format!("research:{task_id}"),
                            None,
                            "planner",
                            "verified",
                            "research_report",
                            serde_json::json!({
                                "loop_id": loop_id,
                                "task_id": task_id,
                                "report_len": text.len(),
                                "report_sha256": operation_binding::sha256_hex(text.as_bytes()),
                                "summary_len": summary.len(),
                                // Q-R4-04 (user-approved
                                // exception): the report text
                                // itself, breaking the
                                // hash/count/id-only convention
                                // for observed_json.
                                "report_text": text,
                            }),
                        );
                        return ResearchOutcome::Reported { summary, evidence_id };
                    }
                }
                let error = view
                    .record
                    .error
                    .as_ref()
                    .and_then(|e| serde_json::to_value(e).ok())
                    .and_then(|v| v.as_str().map(str::to_string))
                    .unwrap_or_else(|| "unknown".to_string());
                record_orc_evidence(
                    state,
                    &format!("research:{task_id}"),
                    None,
                    "planner",
                    "verified",
                    "research_failed",
                    serde_json::json!({
                        "loop_id": loop_id,
                        "task_id": task_id,
                        "error": error,
                    }),
                );
                return ResearchOutcome::Failed;
            }
            Ok(_) => {}
            Err(_) => {
                record_orc_evidence(
                    state,
                    &format!("research:{task_id}"),
                    None,
                    "planner",
                    "verified",
                    "research_failed",
                    serde_json::json!({
                        "loop_id": loop_id,
                        "task_id": task_id,
                        "error": "unknown_loop",
                    }),
                );
                return ResearchOutcome::Failed;
            }
        }
        tokio::time::sleep(std::time::Duration::from_millis(500)).await;
    }
}

pub(crate) async fn plan_or_generate(state: AppState, record: TaskFileRecord, force_execute: bool) {
    let task_id = record.task_id.clone();
    let parts = match read_task_files(&state, &record.directory) {
        Ok(parts) => parts,
        Err(error) => {
            // J20: a failed attempt still gets an
            // Execution (failed) — see fail_plan_round.
            fail_or_cancel_plan_round(&state, &task_id, &error);
            return;
        }
    };
    let file_context = parts.join("\n\n");
    let sqlite = match sqlite_for_plans(&state) {
        Some(sqlite) => sqlite,
        None => {
            // J15 revised: JSONL mode cannot host a
            // Planner round (no plans table) — fall
            // back to the old single-file draft flow
            // instead of failing the run.
            generate_body(state, record).await;
            return;
        }
    };
    let (planner_model, _executor_model) = role_models(&state);
    let frozen_rules = frozen_rules_for(&state, &task_id);
    let existing_plan: Option<PlanRow> = record.plan_id.as_deref().and_then(|plan_id| {
        let conn = sqlite.lock().ok()?;
        crate::plan_store::get_plan(&conn, plan_id).ok().flatten()
    });
    let prompt = match &existing_plan {
        Some(plan) => format!(
            "{PLANNER_PROMPT_PREFIX}{file_context}{PLANNER_REUSE_SUFFIX}{}",
            plan.steps_json
        ),
        None => {
            let mut prompt =
                format!("{PLANNER_PROMPT_PREFIX}{file_context}{PLANNER_JSON_CONTRACT}");
            if force_execute {
                prompt.push_str(PLANNER_FORCE_SUFFIX);
            }
            prompt
        }
    };
    let reply = match state
        .deepseek
        .reply_with_rules_and_model(frozen_rules.clone(), &planner_model, &prompt)
        .await
    {
        DeepseekOutcome::Disabled => {
            fail_or_cancel_plan_round(&state, &task_id, "模型未配置");
            return;
        }
        DeepseekOutcome::Denied(pattern) => {
            fail_or_cancel_plan_round(
                &state,
                &task_id,
                &format!("网络规则拒绝模型调用：{pattern}"),
            );
            return;
        }
        DeepseekOutcome::Failed(_) => {
            fail_or_cancel_plan_round(&state, &task_id, "模型调用失败");
            return;
        }
        DeepseekOutcome::Replied(text) => text,
    };
    // Cancel checkpoint: a cancelled run discards the
    // reply BEFORE parsing — parsing a stale reply must
    // not create a failed Execution for a cancelled
    // task. The run still gets an Execution (J20) —
    // the cancel route already ran before the runner
    // observed the cancel, so the runner creates the
    // shell here and closes it as cancelled at once.
    {
        let tasks = state.tasks.lock().expect("task lock");
        let status = tasks.get(&task_id).map(|r| r.status.clone());
        if status.as_deref() != Some("running") {
            drop(tasks);
            if status.as_deref() == Some("cancelled") {
                begin_execution(&state, &task_id);
                crate::server::close_execution_for_task(&state, &task_id, "cancelled");
            }
            return;
        }
    }
    let mut output = match parse_planner_output(&reply) {
        Ok(output) => output,
        Err(detail) => {
            fail_or_cancel_plan_round(&state, &task_id, &format!("规划回合输出无效：{detail}"));
            return;
        }
    };
    // ORC-4 (Q-R4-01): the Planner asked for research
    // instead of a blueprint — and only on a fresh
    // plan (Q-R4-11: replan rounds never research).
    // R4-J7: a research request wins over any steps
    // the reply also carried; the contract says
    // return only the question. Exactly one research
    // round runs: a second-round reply that asks
    // again is parsed as a normal (failing) blueprint.
    if output.research.is_some() && existing_plan.is_none() {
        let question = output
            .research
            .as_ref()
            .map(|r| r.question.clone())
            .unwrap_or_default();
        let worktree_id = record
            .execute_binding
            .as_ref()
            .map(|b| b.worktree_id.clone());
        let research =
            run_planner_research(&state, &task_id, &file_context, &question, worktree_id).await;
        // A cancelled run stops here (same shell-close
        // as the cancel checkpoint above); a failed
        // research still gets its second Planner call,
        // without a report section (Q-R4-09).
        let prompt2 = match &research {
            ResearchOutcome::Aborted => {
                begin_execution(&state, &task_id);
                crate::server::close_execution_for_task(&state, &task_id, "cancelled");
                return;
            }
            ResearchOutcome::Reported { summary, evidence_id } => format!(
                "{prompt}\n\n调研报告摘要（research 报告，证据行 {}）：\n{}\n请基于以上调研产出蓝图。",
                evidence_id.as_deref().unwrap_or("未记录"),
                summary
            ),
            ResearchOutcome::Failed => prompt.clone(),
        };
        let Some(reply2) = planner_round_reply(
            &state,
            &task_id,
            frozen_rules.clone(),
            &planner_model,
            &prompt2,
        )
        .await
        else {
            return;
        };
        {
            let tasks = state.tasks.lock().expect("task lock");
            let status = tasks.get(&task_id).map(|r| r.status.clone());
            if status.as_deref() != Some("running") {
                drop(tasks);
                if status.as_deref() == Some("cancelled") {
                    begin_execution(&state, &task_id);
                    crate::server::close_execution_for_task(&state, &task_id, "cancelled");
                }
                return;
            }
        }
        output = match parse_planner_output(&reply2) {
            Ok(output) => output,
            Err(detail) => {
                fail_or_cancel_plan_round(&state, &task_id, &format!("规划回合输出无效：{detail}"));
                return;
            }
        };
    }
    if !output.needs_file_change && !force_execute {
        triage_answer(state, record, output, planner_model, existing_plan).await;
        return;
    }
    // Execution proceeds: resolve the plan (reuse, or
    // write the new one — validation first, so a bad
    // blueprint never reaches the plans table).
    let plan = match existing_plan {
        Some(plan) => plan,
        None => {
            let steps = match validate_plan_steps(&output.steps) {
                Ok(steps) => steps,
                Err(detail) => {
                    fail_or_cancel_plan_round(&state, &task_id, &format!("规划回合蓝图无效：{detail}"));
                    return;
                }
            };
            let replan_if = match validate_replan_if(&output.replan_if) {
                Ok(replan_if) => replan_if,
                Err(detail) => {
                    fail_or_cancel_plan_round(&state, &task_id, &format!("规划回合蓝图无效：{detail}"));
                    return;
                }
            };
            let steps_value = serde_json::to_value(&steps).unwrap_or(serde_json::Value::Null);
            let replan_value =
                serde_json::to_value(&replan_if).unwrap_or(serde_json::Value::Null);
            let digest = operation_binding::plan_digest(
                &task_id,
                &canonical_json(&steps_value),
                &canonical_json(&replan_value),
            );
            let row = {
                let mut conn = sqlite.lock().expect("sqlite lock");
                match create_plan(
                    &mut conn,
                    &task_id,
                    &steps,
                    &replan_if,
                    &planner_model,
                    &digest,
                    &state.origin_device_id,
                    false,
                    &[],
                ) {
                    Ok(row) => row,
                    Err(detail) => {
                        fail_or_cancel_plan_round(&state, &task_id, &format!("蓝图写入失败：{detail}"));
                        return;
                    }
                }
            };
            // Point the task at its new plan.
            {
                let mut tasks = state.tasks.lock().expect("task lock");
                if let Some(current) = tasks.get_mut(&task_id) {
                    current.plan_id = Some(row.plan_id.clone());
                    let updated = current.clone();
                    persist_task(&state, &updated);
                }
            }
            row
        }
    };
    let _execution_id = begin_execution(&state, &task_id);
    prepare_executor_step(state, &task_id, &plan, 1).await;
}

/// ORC-2 (J4/J9/J13/J14): the fast-triage terminal
/// path. The Planner judged "no file change", so the
/// answer IS the deliverable: it goes into the task
/// draft (no write approval — there is nothing to
/// write), one Evidence row records the judgment
/// (`no_file_change`, answer hash + length only, never
/// the answer text), and the task walks the two legal
/// edges `running → draft_ready → completed` inside
/// this run. No plan row is created, no Execution
/// exists (a triage run never reaches
/// `begin_execution`), and a forced run never reaches
/// this function at all.
async fn triage_answer(
    state: AppState,
    record: TaskFileRecord,
    output: PlannerOutput,
    planner_model: String,
    existing_plan: Option<PlanRow>,
) {
    let task_id = record.task_id.clone();
    let answer = match output.answer.as_deref().map(str::trim).filter(|s| !s.is_empty()) {
        Some(answer) => answer.to_string(),
        None => {
            fail_or_cancel_plan_round(&state, &task_id, "规划回合分流回答缺失");
            return;
        }
    };
    // J8: a missing or blank answer is a Planner
    // failure, not a silent completion — the caller
    // already returned on that case.
    record_orc_evidence(
        &state,
        &format!("triage:{task_id}"),
        None,
        "planner",
        "verified",
        "no_file_change",
        serde_json::json!({
            "task_id": task_id,
            "plan_id": existing_plan.as_ref().map(|p| p.plan_id.clone()),
            "planner_model": planner_model,
            "answer_len": answer.len(),
            "answer_sha256": operation_binding::sha256_hex(answer.as_bytes()),
        }),
    );
    persist_draft(&state, &task_id, &answer);
    // The two transitions share no lock acquisition: the
    // first guard MUST be dropped before the second lock
    // (std Mutex is not reentrant — a second lock in the
    // same scope deadlocks the runner and every tasks
    // reader with it).
    {
        let mut tasks = state.tasks.lock().expect("task lock");
        if let Some(current) = tasks.get_mut(&task_id) {
            if current.status != "running" {
                return;
            }
            current.status = "draft_ready".to_string();
            current.error = None;
            current.artifact_path = None;
            current.approval_id = None;
            current.draft_sha256 = Some(operation_binding::sha256_hex(answer.as_bytes()));
            current.draft_bytes = Some(answer.len() as u64);
            let updated = current.clone();
            persist_task(&state, &updated);
        }
    }
    // draft_ready → completed, in the same run. The
    // answer needs no approval (nothing is written),
    // so there is no user step between the two edges.
    {
        let mut tasks = state.tasks.lock().expect("task lock");
        if let Some(current) = tasks.get_mut(&task_id) {
            if current.status != "draft_ready" {
                return;
            }
            current.status = "completed".to_string();
            let updated = current.clone();
            persist_task(&state, &updated);
        }
    }
    close_execution_for_task(&state, &task_id, "completed");
}

