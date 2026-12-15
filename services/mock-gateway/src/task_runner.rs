//! Deterministic task runner (Round 3, 3b): the gateway runs a task
//! from `created` to the approval point without the window, and from
//! `interrupted` back to the approval point when the draft survived.
//!
//! The runner reuses the manual flow's contract exactly: the same
//! fixed prompt, the same per-file caps, the same bound-approval
//! digest (overwrite), the same atomic consume on execute. The
//! window only changes who drives the steps, never what is
//! approved: a task approval is a file-write authorization (path +
//! content digest + mode), not a task-state lock. Execute therefore
//! never approves its own approval; the window decides approved
//! first, then calls execute. Reject only removes power, so it
//! decides rejected itself.
//!
//! Draft bodies live in the task_drafts sidecar (memory map plus
//! `<task_id>.md` files when a drafts dir is configured), never in
//! tasks.jsonl: the record carries only the digest and byte count.
//! Drafts are kept after reject/fail/cancel, inspectable, never
//! silently deleted; tasks have no delete endpoint in this round.
//!
//! Cancel is checked between steps, never by aborting an in-flight
//! model call: the call finishes, its result is discarded, and no
//! approval is created. A cancel that lands after the final
//! draft_ready check cannot interleave, because that check and
//! the transition share one lock acquisition.
//!
//! ST-3: the draft call is the one exception — its stream is
//! aborted on cancel (the accumulated text is discarded before
//! any persist), because a stream can stall between chunks for
//! far longer than a single non-streaming call.

use std::path::PathBuf;

use agent_desktop::approval::ApprovalStatus;
use serde::Deserialize;

use crate::deepseek::{DeepseekOutcome, StreamStartError};
use crate::sse::StreamEvent;
use crate::loop_engine::{LoopError, LoopStatus};
use crate::evidence::OwnedEvidence;
use crate::model_store::resolve_role_models;
use crate::operation_binding;
use crate::plan_store::{
    create_plan, current_plan_for_task, validate_plan_steps, validate_replan_if, PlanReplanIfDto,
    PlanRow, PlanStepDto,
};
use crate::effect_store::NewEffect;
use crate::server::{
    approval_status, check_idempotency, close_execution, close_execution_for_task,
    close_execution_with_inbox, consume_bound_approval_for_effect, create_execution,
    create_worker_run_internal, decide_approval_rejected, ensure_root, execution_for_task,
    execution_status, persist_approval, persist_task, persist_worktree, record_effect,
    record_evidence_best_effort, resolve_file, start_bound_effect, transition_effect,
    worktree_canonical_root, worker_command_digest, ApprovalState, AppState, IdempotencyDecision,
    WorkerRunCreateDto,
};
use crate::sqlite_store::{canonical_json, get_worker_run, now_ms};
use crate::swarm_store::{SwarmRow, SwarmStep};
use crate::task_store::TaskFileRecord;
use crate::worker::{is_effect_command, is_terminal_run_status};

/// Frontend parity (TasksView): chunk size is irrelevant gateway
/// side (whole-file read), per-file cap is 262144 bytes.
const MAX_FILE_BYTES: usize = 262144;

/// Verbatim fixed prompt from the manual flow (TasksView).
/// pub(crate): P0-E snapshots digest the driving template, so
/// the server's snapshot builder reads this constant rather
/// than a copy that could drift from it.
pub(crate) const PROMPT_PREFIX: &str =
    "请把以下目录文本整理成一份结构清晰的报告（标题、要点、结论）：\n\n";

/// ORC-2 (J1): the Planner prompt (LOCAL DEFINITION).
/// The Planner answers one question — does this task need
/// files changed — and, when it does, produces the
/// blueprint as strict JSON. The model returns JSON only:
/// no markdown fences, no commentary. A reply that is
/// not strict JSON, or whose steps fail the shared
/// ORC-1 validation, is a Planner failure (the task
/// fails; the runner never guesses or repairs it).
/// `verify_cmd` is constrained to the worker-run
/// allowlist shapes (J7): anything else cannot run
/// and fails the step at prepare time.
pub(crate) const PLANNER_PROMPT_PREFIX: &str =
    "你是任务的规划者（Planner）。只做规划，不写文件、不执行命令。\n\n任务目录下的文件内容如下：\n\n";

/// ORC-2 (J1): the Planner's strict-JSON contract,
/// appended to the file context. `answer` is required
/// exactly when `needs_file_change` is false; `steps`
/// must be non-empty exactly when it is true.
pub(crate) const PLANNER_JSON_CONTRACT: &str = "\n\n请判断这个任务是否需要修改文件。只返回一个严格 JSON 对象，不要 markdown 围栏、不要解释文字：\n{\"needs_file_change\": true|false, \"answer\": \"无需改文件时直接回答任务问题的文字；需要改文件时可省略\", \"steps\": [{\"step_no\": 1, \"kind\": \"file_write|command|verify|review\", \"path\": \"相对路径\", \"symbol\": \"函数或符号名\", \"change\": \"改动描述\", \"verify_cmd\": \"验证命令\", \"expected\": \"预期输出\"}], \"research\": {\"question\": \"需要先调研的问题；不需要调研时省略\"}, \"replan_if\": [{\"signal\": \"触发信号描述\", \"action\": \"stop_and_hand_back\"}]}\n规则：\n- needs_file_change 为 false 时，steps 用空数组，answer 必须给出直接回答。\n- 需要先调研代码或现状才能定蓝图时，只返回 research（needs_file_change 填 false，steps 用空数组，不产蓝图）；不需要调研时直接产蓝图，research 省略。\n- 需要改文件时，steps 至少 1 步，step_no 从 1 连续编号；每步四件套 path/symbol/change/verify_cmd/expected 都必填。\n- verify_cmd 只允许以下形式：cargo test -p <包名>、git status、git diff、git diff -- <路径>；不许写其他命令。\n- replan_if 可为空；有信号时 action 只能是 stop_and_hand_back。\n";

/// ORC-2: when the user forces execution, the Planner
/// is told to produce steps even if it judges no file
/// change — the force overrides the judgment, but the
/// Executor still needs a blueprint. A model that
/// still returns no steps fails the plan validation
/// (the task fails honestly; there is nothing to run).
/// Only the fresh-plan prompt carries this note: a
/// reused plan already has its steps.
const PLANNER_FORCE_SUFFIX: &str = "\n\n注意：用户已选择强制执行。即使你判断无需修改文件，也必须给出可执行的步骤：将 needs_file_change 设为 true 并填写 steps，不要只返回直接回答。";
const PLANNER_REUSE_SUFFIX: &str = "\n\n任务已有蓝图，不要重新规划；只判断这次运行是否仍需修改文件。只返回一个严格 JSON 对象，不要 markdown 围栏、不要解释文字：\n{\"needs_file_change\": true|false, \"answer\": \"无需改文件时直接回答任务问题的文字\"}\n已有蓝图步骤如下：\n";

/// ORC-3 (Q-R3-01): the Re-plan-if judge prompt
/// (LOCAL DEFINITION). The judge answers one
/// question — does this step failure match one of the
/// step's `replan_if` signals — and returns only the
/// verdict plus the matched signal, never a new
/// blueprint. Strict JSON only, like the Planner
/// contract above. The prompt is built per failure by
/// `replan_judge_prompt`; this constant is the tail
/// (the contract + rules).
const REPLAN_JUDGE_CONTRACT: &str = "\n\n请判断这次步骤失败是否命中上面任一信号。只返回一个严格 JSON 对象，不要 markdown 围栏、不要解释文字：\n{\"triggered\": true|false, \"signal\": \"命中的信号原文，未命中时为 null\"}\n规则：\n- 只有当失败事实与某个信号描述的情形相符时，才返回 triggered true，并原样返回该信号。\n- 不相符、无法判断时，返回 triggered false、signal null。\n";

/// ORC-2 (J2): the Executor's per-step file-content
/// prompt (LOCAL DEFINITION). The model returns the
/// step's finished file content verbatim — no fences,
/// no commentary. An empty reply is a step failure.
const EXECUTOR_PROMPT_PREFIX: &str =
    "你是任务的执行者（Executor）。只产出文件内容，不解释。\n\n";

/// ORC-2 (J1): the Planner's reply, parsed strictly.
/// Unknown fields are ignored; a missing or mistyped
/// `needs_file_change` fails the parse (the judgment
/// is the one field the runner cannot default).
/// pub(crate): the replan route parses the Planner
/// round's reply with the same struct.
#[derive(Debug, Deserialize)]
pub(crate) struct PlannerOutput {
    pub(crate) needs_file_change: bool,
    #[serde(default)]
    pub(crate) answer: Option<String>,
    #[serde(default)]
    pub(crate) steps: Vec<PlanStepDto>,
    #[serde(default)]
    pub(crate) replan_if: Vec<PlanReplanIfDto>,
    /// ORC-4 (Q-R4-01): a first-round Planner reply
    /// that asks for research instead of a blueprint.
    /// The runner runs the research loop, injects the
    /// report summary into a second Planner prompt,
    /// and only then expects a blueprint.
    #[serde(default)]
    pub(crate) research: Option<ResearchRequest>,
}

/// ORC-4 (Q-R4-01): the Planner's research ask.
#[derive(Debug, Deserialize)]
pub(crate) struct ResearchRequest {
    pub(crate) question: String,
}

// R0: split into submodules under `task_runner/`; every item
// is re-exported below, so `crate::task_runner::<item>` paths keep working.
pub mod planner;
pub mod executor;
pub mod swarm;

pub(crate) use self::planner::*;
pub(crate) use self::executor::*;
pub(crate) use self::swarm::*;

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn step_run_failed_error_carries_budget_exceeded_tail() {
        assert_eq!(
            step_run_failed_error(
                5,
                "failed",
                "budget_exceeded: execution deadline passed before start"
            ),
            "步骤 5 的 worker run 失败：failed（budget_exceeded: execution deadline passed before start）"
        );
    }

    #[test]
    fn step_run_failed_error_keeps_other_tails_out() {
        assert_eq!(
            step_run_failed_error(2, "failed", "error: package `does-not-exist` not found"),
            "步骤 2 的 worker run 失败：failed"
        );
        assert_eq!(
            step_run_failed_error(2, "failed", ""),
            "步骤 2 的 worker run 失败：failed"
        );
    }

    #[test]
    fn disclosable_failure_tail_only_matches_the_prefix() {
        assert_eq!(
            disclosable_failure_tail("budget_exceeded: execution deadline passed before start"),
            Some("budget_exceeded: execution deadline passed before start")
        );
        assert_eq!(disclosable_failure_tail("error: boom"), None);
        assert_eq!(disclosable_failure_tail(""), None);
    }
}
