//! task_runner::executor — split from task_runner.rs in R0
//! (zero behavior change; pure file move).

use super::*;

/// ORC-2: the Executor's prepare checkpoints accept
/// a task that is `running` (a fresh step) or
/// `draft_ready` (the previous worker step just
/// executed — the task stays `draft_ready` across
/// worker steps, because `draft_ready → running` is
/// NOT a legal edge and no new edge may be added).
/// Any other status (cancelled, rejected, failed,
/// completed) means the run is over: prepare returns
/// without doing anything.
pub(crate) fn task_is_active(state: &AppState, task_id: &str) -> bool {
    matches!(
        state
            .tasks
            .lock()
            .expect("task lock")
            .get(task_id)
            .map(|r| r.status.as_str()),
        Some("running") | Some("draft_ready")
    )
}
///
/// - `file_write`: the Executor model produces the
///   step's file content (J2), then the runner creates
///   the bound fs.write approval. The draft is the
///   step's content; `artifact_path` is the step path.
/// - `command` / `verify` / `review`: the step's
///   `verify_cmd` is resolved to a worker-run template
///   (J7); effect commands get a bound worker.run
///   approval, reads get none. The draft is a
///   machine-readable step record (the step's
///   `verify_cmd`); the approval (when one exists) is
///   what `tasks_execute` checks before spawning.
///
/// A prepare-time failure (unmappable command, no
/// bound worktree, model failure, approval failure)
/// is a step failure (Q-ORC-11): Evidence +
/// task failed, no skip, no retry.
/// ORC-3 (R3-J16): prepare step 1 of a freshly
/// re-planned plan — the replan route's equivalent of
/// the step-1 prepare `plan_or_generate` runs after
/// its Planner round. Without it the re-planned batch
/// could not resume through `tasks_execute`: a file
/// step would 500 on the missing approval (the old
/// step's `artifact_path` still set) and a worker
/// step would run, but a file step reached through
/// the worker branch is a silent no-op. The task
/// stays `draft_ready`; the user approves + executes
/// exactly like an ORC-2 run.
pub(crate) async fn prepare_replanned_first_step(state: AppState, task_id: &str, plan: &PlanRow) {
    prepare_executor_step(state, task_id, plan, 1).await;
}

pub(crate) async fn prepare_executor_step(state: AppState, task_id: &str, plan: &PlanRow, step_no: i64) {
    let steps = match plan.steps() {
        Ok(steps) => steps,
        Err(detail) => {
            fail(&state, task_id, &format!("蓝图步骤解析失败：{detail}"));
            return;
        }
    };
    let Some(step) = steps.iter().find(|s| s.step_no == step_no) else {
        fail_step(
            &state,
            task_id,
            plan,
            step_no,
            "unknown",
            "蓝图步骤缺失",
            execution_for_task(&state, task_id).as_deref(),
            None,
            None,
            None,
        ).await;
        return;
    };
    // Cancel checkpoint: only prepare while the run is
    // active (running, or draft_ready across worker
    // steps — see `task_is_active`).
    if !task_is_active(&state, task_id) {
        return;
    }
    match step.kind.as_str() {
        "file_write" => {
            prepare_file_write_step(state, task_id, plan, step).await;
        }
        "command" | "verify" | "review" => {
            prepare_worker_step(state, task_id, plan, step).await;
        }
        other => {
            fail_step(
                &state,
                task_id,
                plan,
                step_no,
                other,
                "蓝图步骤 kind 非法",
                execution_for_task(&state, task_id).as_deref(),
                None,
                None,
                None,
            ).await;
        }
    }
}

/// ORC-2 (J2): a file-write step. The Executor model
/// produces the step's file content from the step's
/// change description plus the file's current content
/// (empty when the file does not exist yet); the
/// runner then creates the bound fs.write approval
/// for it. The content is the step's draft and the
/// step's path is its artifact_path — `tasks_execute`
/// applies exactly this pair.
pub(crate) async fn prepare_file_write_step(
    state: AppState,
    task_id: &str,
    plan: &PlanRow,
    step: &crate::plan_store::PlanStep,
) {
    let (_planner_model, executor_model) = role_models(&state);
    let current = read_step_file(&state, &step.path);
    let prompt = format!(
        "{EXECUTOR_PROMPT_PREFIX}步骤 {step_no}（共 {total} 步），蓝图 {plan_id}：\n- 文件：{path}\n- 符号：{symbol}\n- 改动：{change}\n- 验证：{verify_cmd}，预期：{expected}\n\n文件当前内容（不存在时为空）：\n{current}\n\n只返回改动后的文件完整内容，不要 markdown 围栏、不要解释文字。",
        step_no = step.step_no,
        total = plan.steps().map(|s| s.len()).unwrap_or(0),
        plan_id = plan.plan_id,
        path = step.path,
        symbol = step.symbol,
        change = step.change,
        verify_cmd = step.verify_cmd,
        expected = step.expected,
        current = current,
    );
    let frozen_rules = frozen_rules_for(&state, task_id);
    let content = match state
        .deepseek
        .reply_with_rules_and_model(frozen_rules, &executor_model, &prompt)
        .await
    {
        DeepseekOutcome::Disabled => {
            fail_step(
                &state,
                task_id,
                plan,
                step.step_no,
                &step.kind,
                "模型未配置",
                execution_for_task(&state, task_id).as_deref(),
                None,
                None,
                None,
            ).await;
            return;
        }
        DeepseekOutcome::Denied(pattern) => {
            fail_step(
                &state,
                task_id,
                plan,
                step.step_no,
                &step.kind,
                &format!("网络规则拒绝模型调用：{pattern}"),
                execution_for_task(&state, task_id).as_deref(),
                None,
                None,
                None,
            ).await;
            return;
        }
        DeepseekOutcome::Failed(_) => {
            fail_step(
                &state,
                task_id,
                plan,
                step.step_no,
                &step.kind,
                "模型调用失败",
                execution_for_task(&state, task_id).as_deref(),
                None,
                None,
                None,
            ).await;
            return;
        }
        DeepseekOutcome::Replied(text) => {
            if text.trim().is_empty() {
                fail_step(
                    &state,
                    task_id,
                    plan,
                    step.step_no,
                    &step.kind,
                    "执行回合未返回文件内容",
                    execution_for_task(&state, task_id).as_deref(),
                    None,
                    None,
                    None,
                ).await;
                return;
            }
            text
        }
    };
    // Cancel checkpoint: a cancelled run discards the
    // step content and creates no approval.
    if !task_is_active(&state, task_id) {
        return;
    }
    persist_draft(&state, task_id, &content);
    let approval_id = match create_bound_write_approval(&state, &step.path, content.as_bytes()) {
        Ok(id) => id,
        Err(error) => {
            fail_step(
                &state,
                task_id,
                plan,
                step.step_no,
                &step.kind,
                &error,
                execution_for_task(&state, task_id).as_deref(),
                None,
                None,
                None,
            ).await;
            return;
        }
    };
    // Final transition shares one lock acquisition with
    // its running check, so a cancel cannot slip
    // between them. (A worker step's prepare runs while
    // the task is `draft_ready` — the status stays
    // `draft_ready`, only the step's draft + approval
    // change.)
    let mut tasks = state.tasks.lock().expect("task lock");
    if let Some(current) = tasks.get_mut(task_id) {
        if !matches!(current.status.as_str(), "running" | "draft_ready") {
            return;
        }
        current.status = "draft_ready".to_string();
        current.error = None;
        current.artifact_path = Some(step.path.clone());
        current.approval_id = Some(approval_id);
        current.executor_step_no = Some(step.step_no);
        current.draft_sha256 = Some(operation_binding::sha256_hex(content.as_bytes()));
        current.draft_bytes = Some(content.len() as u64);
        let updated = current.clone();
        persist_task(&state, &updated);
    }
}

/// ORC-2: read a step's target file (files_root
/// relative) for the Executor prompt. A missing or
/// unreadable file is not an error — the step may be
/// creating it — so the current content is empty.
pub(crate) fn read_step_file(state: &AppState, path: &str) -> String {
    let Ok(full) = resolve_file(&state.files_root, path) else {
        return String::new();
    };
    let Ok(bytes) = std::fs::read(full) else {
        return String::new();
    };
    let mut capped = &bytes[..bytes.len().min(MAX_FILE_BYTES)];
    while !capped.is_empty() && std::str::from_utf8(capped).is_err() {
        capped = &capped[..capped.len() - 1];
    }
    String::from_utf8_lossy(capped).into_owned()
}

/// ORC-2: prepare a worker step (`command` / `verify` /
/// `review`). The step's `verify_cmd` maps to a
/// worker-run template (J7); effect commands get a
/// bound worker.run approval, reads get none. The
/// draft is the step's `verify_cmd` itself — the
/// machine-readable record of what the step runs —
/// so `tasks_execute` can apply it without guessing.
pub(crate) async fn prepare_worker_step(
    state: AppState,
    task_id: &str,
    plan: &PlanRow,
    step: &crate::plan_store::PlanStep,
) {
    let execution_id = execution_for_task(&state, task_id);
    let (template, params) = match resolve_verify_command(&step.verify_cmd) {
        Ok(resolved) => resolved,
        Err(detail) => {
            fail_step(
                &state,
                task_id,
                plan,
                step.step_no,
                &step.kind,
                &detail,
                execution_id.as_deref(),
                None,
                None,
                None,
            ).await;
            return;
        }
    };
    // J10: worker steps run in the task's frozen
    // execute binding. No binding → the step cannot
    // run anywhere; fail it rather than guessing a
    // worktree.
    let worktree_id = {
        let tasks = state.tasks.lock().expect("task lock");
        tasks
            .get(task_id)
            .and_then(|r| r.execute_binding.as_ref())
            .map(|binding| binding.worktree_id.clone())
    };
    let Some(worktree_id) = worktree_id else {
        fail_step(
            &state,
            task_id,
            plan,
            step.step_no,
            &step.kind,
            "任务未绑定工作区，请在任务详情里选择工作区后重试",
            execution_id.as_deref(),
            None,
            None,
            None,
        ).await;
        return;
    };
    let approval_id = if is_effect_command(&template) {
        match create_bound_worker_approval(&state, &worktree_id, &template, &params) {
            Ok(id) => Some(id),
            Err(detail) => {
                fail_step(
                    &state,
                    task_id,
                    plan,
                    step.step_no,
                    &step.kind,
                    &detail,
                    execution_id.as_deref(),
                    None,
                    None,
                    None,
                ).await;
                return;
            }
        }
    } else {
        None
    };
    let draft = step.verify_cmd.clone();
    persist_draft(&state, task_id, &draft);
    // Final transition shares one lock acquisition with
    // its running check, so a cancel cannot slip
    // between them. (A worker step's prepare runs while
    // the task is `draft_ready` — the status stays
    // `draft_ready`, only the step's draft + approval
    // change.)
    let mut tasks = state.tasks.lock().expect("task lock");
    if let Some(current) = tasks.get_mut(task_id) {
        if !matches!(current.status.as_str(), "running" | "draft_ready") {
            return;
        }
        current.status = "draft_ready".to_string();
        current.error = None;
        current.artifact_path = None;
        current.approval_id = approval_id;
        current.executor_step_no = Some(step.step_no);
        current.draft_sha256 = Some(operation_binding::sha256_hex(draft.as_bytes()));
        current.draft_bytes = Some(draft.len() as u64);
        let updated = current.clone();
        persist_task(&state, &updated);
    }
}

/// ORC-2 (J11): the Executor's worker-step execution,
/// spawned by `tasks_execute` after the user approved
/// the step. The in-memory claim guards a double
/// `tasks_execute` on a read step — the
/// approval-consumption guard that protects file steps
/// does not exist for reads (no approval), so the
/// claim is the guard. The claim is held only for
/// the create + wait; it is released on every exit
/// path (the inner function returns, the outer
/// removes the claim).
pub(crate) async fn execute_current_worker_step(state: AppState, record: TaskFileRecord) {
    let task_id = record.task_id.clone();
    let Some(step_no) = record.executor_step_no else {
        return;
    };
    let claimed = {
        let mut claims = state
            .executor_step_claims
            .lock()
            .expect("executor claim lock");
        claims.insert((task_id.clone(), step_no))
    };
    if !claimed {
        return;
    }
    execute_worker_step_inner(state.clone(), &record, step_no).await;
    state
        .executor_step_claims
        .lock()
        .expect("executor claim lock")
        .remove(&(task_id, step_no));
}

/// R5-F2 (Q-R5F2-03): only a `budget_exceeded` tail is
/// safe to surface — it is a fixed system string, never
/// command output. Any other tail stays in the run row
/// only (`GET /worker/runs/{id}`), out of the task error
/// and the Evidence row.
pub(crate) fn disclosable_failure_tail(tail: &str) -> Option<&str> {
    if tail.starts_with("budget_exceeded") {
        Some(tail)
    } else {
        None
    }
}

/// R5-F2 (Q-R5F2-03): the step-failure task error. When
/// the failed run was refused by the Execution deadline,
/// the cause goes into the error verbatim; otherwise the
/// error keeps the old status-only shape.
pub(crate) fn step_run_failed_error(step_no: i64, status: &str, tail: &str) -> String {
    match disclosable_failure_tail(tail) {
        Some(tail) => format!("步骤 {step_no} 的 worker run 失败：{status}（{tail}）"),
        None => format!("步骤 {step_no} 的 worker run 失败：{status}"),
    }
}

/// ORC-2 (J11): run one worker step to its terminal
/// status, then advance or fail. The worker run is
/// created through the internal `/worker/runs`
/// creation path (`create_worker_run_internal`,
/// J3) — no HTTP loopback — and driven by the
/// sweeper like any other run. The run's own Effect
/// and Evidence are recorded by the worker machinery;
/// this function only decides the batch's fate:
/// succeeded → next step (or complete the task when
/// the last step succeeded); any other terminal
/// status → step failure (Q-ORC-11).
async fn execute_worker_step_inner(state: AppState, record: &TaskFileRecord, step_no: i64) {
    let task_id = record.task_id.clone();
    let Some(plan) = load_current_plan(&state, &task_id) else {
        fail(&state, &task_id, "蓝图缺失，无法执行步骤");
        return;
    };
    let steps = match plan.steps() {
        Ok(steps) => steps,
        Err(detail) => {
            fail(&state, &task_id, &format!("蓝图步骤解析失败：{detail}"));
            return;
        }
    };
    let Some(step) = steps.iter().find(|s| s.step_no == step_no) else {
        fail_step(
            &state,
            &task_id,
            &plan,
            step_no,
            "unknown",
            "蓝图步骤缺失",
            execution_for_task(&state, &task_id).as_deref(),
            None,
            None,
            None,
        ).await;
        return;
    };
    if !matches!(step.kind.as_str(), "command" | "verify" | "review") {
        // File steps never reach here (tasks_execute
        // applies them); a stale advance is a no-op.
        return;
    }
    let execution_id = execution_for_task(&state, &task_id);
    let (template, params) = match resolve_verify_command(&step.verify_cmd) {
        Ok(resolved) => resolved,
        Err(detail) => {
            fail_step(
                &state,
                &task_id,
                &plan,
                step.step_no,
                &step.kind,
                &detail,
                execution_id.as_deref(),
                None,
                None,
                None,
            ).await;
            return;
        }
    };
    let worktree_id = {
        let tasks = state.tasks.lock().expect("task lock");
        tasks
            .get(&task_id)
            .and_then(|r| r.execute_binding.as_ref())
            .map(|binding| binding.worktree_id.clone())
    };
    let Some(worktree_id) = worktree_id else {
        fail_step(
            &state,
            &task_id,
            &plan,
            step.step_no,
            &step.kind,
            "任务未绑定工作区，请在任务详情里选择工作区后重试",
            execution_id.as_deref(),
            None,
            None,
            None,
        ).await;
        return;
    };
    // Effect steps carry the approval the user decided
    // at the step's prepare; reads carry none. A
    // consumed or missing approval here means the step
    // was never properly approved — do not run it, and
    // do not fail the task (the user may still approve;
    // `tasks_execute` already 409s in that case).
    if is_effect_command(&template) {
        let approved = record.approval_id.as_deref().is_some_and(|approval_id| {
            approval_status(&state, approval_id) == Some(ApprovalStatus::Approved)
        });
        if !approved {
            return;
        }
    }
    let run = match create_worker_run_internal(
        &state,
        WorkerRunCreateDto::internal(
            worktree_id,
            template.clone(),
            Some(params),
            execution_id.clone(),
            record.approval_id.clone(),
        ),
    )
    .await
    {
        Ok(run) => run,
        Err(err) => {
            fail_step(
                &state,
                &task_id,
                &plan,
                step.step_no,
                &step.kind,
                &format!("worker run 创建失败：{}", err.code),
                execution_id.as_deref(),
                None,
                None,
                None,
            ).await;
            return;
        }
    };
    // Wait for the run's terminal status (the sweeper
    // drives it). The wait is bounded: a run that
    // never reaches a terminal status within its
    // timeout + 60 s is a step failure, not an
    // indefinite hang.
    let run_id = run.run_id.clone();
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(120);
    let (status, exit_code, effect_id, tail) = loop {
        if std::time::Instant::now() > deadline {
            fail_step(
                &state,
                &task_id,
                &plan,
                step.step_no,
                &step.kind,
                "worker run 等待超时",
                execution_id.as_deref(),
                Some(&run_id),
                None,
                None,
            ).await;
            return;
        }
        let row = {
            let Some(sqlite) = state.sqlite.as_ref() else {
                fail_step(
                    &state,
                    &task_id,
                    &plan,
                    step.step_no,
                    &step.kind,
                    "SQLite 不可用",
                    execution_id.as_deref(),
                    Some(&run_id),
                    None,
                    None,
                ).await;
                return;
            };
            let conn = sqlite.lock().expect("sqlite lock");
            crate::sqlite_store::get_worker_run(&conn, &run_id)
        };
        match row {
            Ok(Some(run_row)) => {
                if is_terminal_run_status(&run_row.status) {
                    break (
                        run_row.status.clone(),
                        run_row.exit_code,
                        run_row.effect_id.clone(),
                        run_row.tail.clone(),
                    );
                }
            }
            Ok(None) => {
                fail_step(
                    &state,
                    &task_id,
                    &plan,
                    step.step_no,
                    &step.kind,
                    "worker run 记录缺失",
                    execution_id.as_deref(),
                    Some(&run_id),
                    None,
                    None,
                ).await;
                return;
            }
            Err(detail) => {
                fail_step(
                    &state,
                    &task_id,
                    &plan,
                    step.step_no,
                    &step.kind,
                    &format!("worker run 读取失败：{detail}"),
                    execution_id.as_deref(),
                    Some(&run_id),
                    None,
                    None,
                ).await;
                return;
            }
        }
        tokio::time::sleep(std::time::Duration::from_millis(500)).await;
    };
    if status != "succeeded" {
        // ORC-3 (Q-R3-02): the worker-run failure is
        // evaluated before its `step_failed` row is
        // written. A match hands back with only the
        // `replan_triggered` row; a cancelled run
        // writes nothing; anything else keeps the
        // original `step_failed` row + `fail()` below.
        // The judge sees the run's outcome in words,
        // not just the `worker_run_failed` tag.
        let judge_failure = format!(
            "worker run 失败，状态 {status}，退出码 {}",
            exit_code
                .map(|code| code.to_string())
                .unwrap_or_else(|| "无".to_string())
        );
        match evaluate_step_failure(
            &state,
            &task_id,
            &plan,
            step_no,
            &step.kind,
            &judge_failure,
            execution_id.as_deref(),
            effect_id.as_deref(),
            Some(&run_id),
            Some(&status),
            exit_code,
        )
        .await
        {
            ReplanEvaluation::Triggered | ReplanEvaluation::Aborted => return,
            ReplanEvaluation::NotTriggered => {}
        }
        // ORC-3 (R3-J18b): P3-C §5.4 — a test step's
        // failure opens no `failed` Inbox row. The
        // worker-run finalizer used to close the
        // Execution suppressed for cargo-test runs,
        // but Executor-step runs no longer get that
        // close (R3-J18: the step logic owns it), so
        // the step logic suppresses here instead: close
        // the Execution as failed with no Inbox row
        // first, and `fail()` below then finds it
        // already terminal, so its close is a no-op.
        // Any other template keeps the unsuppressed
        // close (the finalizer's old behaviour).
        if template == "cargo-test" {
            if let Some(execution_id) = execution_id.as_deref() {
                crate::server::close_execution_no_inbox(&state, execution_id, "failed");
            }
        }
        // R5-F2 (Q-R5F2-03): the deadline-refusal cause is
        // a fixed system string, so it goes into the
        // Evidence row too, under the same prefix gate as
        // the task error. Any other tail stays out.
        let mut observed = serde_json::json!({
            "task_id": task_id,
            "plan_id": plan.plan_id,
            "step_no": step_no,
            "step_kind": step.kind,
            "failure": "worker_run_failed",
            "run_id": run_id,
            "run_status": status,
            "exit_code": exit_code,
        });
        if let Some(failure_tail) = disclosable_failure_tail(&tail) {
            observed["failure_tail"] = serde_json::json!(failure_tail);
        }
        record_orc_evidence(
            &state,
            effect_id
                .as_deref()
                .unwrap_or(&format!("executor:{task_id}:{step_no}")),
            execution_id.as_deref(),
            "executor",
            "verified",
            "step_failed",
            observed,
        );
        fail(
            &state,
            &task_id,
            &step_run_failed_error(step_no, &status, &tail),
        );
        return;
    }
    // The step succeeded. Advance: the next step, or
    // complete the task when the plan is exhausted.
    // The worker step executes while the task is
    // `draft_ready` (its approval point), and the task
    // STAYS `draft_ready` across worker steps —
    // `draft_ready → running` is not a legal edge and
    // no new edge may be added. Only the last step's
    // success walks the legal `draft_ready →
    // completed` edge. (The draft_ready arm only fires
    // from a fresh `tasks_execute` call, never from
    // this path.)
    let next = step_no + 1;
    let total = steps.len() as i64;
    if next > total {
        let updated = {
            let mut tasks = state.tasks.lock().expect("task lock");
            let Some(current) = tasks.get_mut(&task_id) else {
                return;
            };
            if current.status != "draft_ready" {
                return;
            }
            current.status = "completed".to_string();
            current.error = None;
            current.executor_step_no = None;
            current.clone()
        };
        persist_task(&state, &updated);
        close_execution_for_task(&state, &task_id, "completed");
        return;
    }
    {
        let mut tasks = state.tasks.lock().expect("task lock");
        if let Some(current) = tasks.get_mut(&task_id) {
            if !matches!(current.status.as_str(), "running" | "draft_ready") {
                return;
            }
            current.executor_step_no = Some(next);
            let updated = current.clone();
            persist_task(&state, &updated);
        }
    }
    prepare_executor_step(state, &task_id, &plan, next).await;
}

// --- ORC-5 swarm drive (Q-R5-04/05/06/07/10) ---
//
// The sweeper's new pass: after `start_due_worker_runs`
// in the same 10 s tick (appendix pin), it drives every
// non-terminal swarm one step. One pass per tick,
// swarms in creation order, each drive awaited in
// turn — a model-backed file-write prepare can stretch
// a tick, but it never blocks the other passes of the
// SAME tick (they already ran), and no lock is held
// across an await.
//
// State machine (swarm_store.rs): created (idle,
// fanout not yet called) → fanning_out (copy
// add-runs) → running (prepare + approvals +
// executions) → verifying (cross-check) → merging
// (diffs applied to the main worktree) → completed /
// failed / conflict (terminal). The task stays
// `draft_ready` through the whole swarm — there is
// NO `draft_ready → running` edge — so the swarm's
// own status carries progress; completion walks the
// legal `draft_ready → completed` edge, failure the
// legal `draft_ready → failed` edge.

/// ORC-5 (Q-R5-04): the swarm sweeper pass. Called
/// from `spawn_assignment_sweeper` after
/// `start_due_worker_runs`, same tick. Directly
/// callable in tests (the test harness serves with
/// no sweeper — the `e2d_long_tasks` precedent of
/// calling the pass directly).
pub(crate) async fn drive_ready_swarms(state: AppState) {
    let Some(sqlite) = &state.sqlite else {
        return;
    };
    let swarms = {
        let conn = sqlite.lock().expect("sqlite lock");
        match crate::swarm_store::list_swarms(&conn) {
            Ok(rows) => rows,
            Err(detail) => {
                eprintln!("warning: swarm drive list failed ({detail})");
                return;
            }
        }
    };
    for swarm in swarms {
        if matches!(
            swarm.status.as_str(),
            "completed" | "failed" | "conflict"
        ) {
            continue;
        }
        drive_swarm(state.clone(), swarm).await;
    }
}

