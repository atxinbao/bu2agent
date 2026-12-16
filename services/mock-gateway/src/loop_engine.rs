//! 单轮工具循环：网关推进一步，审批等待不计预算，终态只归档迟到结果。
//! 模型通过 trait 接入；未配置模型时不启动循环，测试使用假模型/假工具。

use std::collections::{BTreeMap, HashMap};
use std::future::Future;
use std::path::{Component, Path, PathBuf};
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use serde::{Deserialize, Serialize};
use serde_json::Value;
use sha2::{Digest, Sha256};

use crate::server::AppState;

// R0: `ApprovalBinding` and `binding_ref_matches` moved verbatim
// to bu2-agent-runtime (`approval_store`); re-exported so
// `crate::loop_engine::{ApprovalBinding, binding_ref_matches}`
// keeps working.
pub use crate::approval_store::{ApprovalBinding, binding_ref_matches};

pub type BackendFuture<T> = Pin<Box<dyn Future<Output = T> + Send>>;

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum LoopStatus {
    Created,
    Running,
    AwaitingApproval,
    Completed,
    NeedsReview,
    Failed,
    Cancelled,
    Interrupted,
}

impl LoopStatus {
    pub fn terminal(&self) -> bool {
        !matches!(self, Self::Created | Self::Running | Self::AwaitingApproval)
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum CallStatus {
    Proposed,
    AwaitingApproval,
    Running,
    Succeeded,
    Failed,
    Unknown,
    Rejected,
    Duplicate,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum ErrorCode {
    InvalidTool,
    InvalidArguments,
    CapExceeded,
    BudgetExceeded,
    ModelFailed,
    ModelTimeout,
    ToolFailed,
    Unconfirmed,
    UserRejected,
    Interrupted,
    AuditUnavailable,
    /// The auto-run driver exceeded its step cap. A loop step always
    /// advances state (a model attempt, a call transition, or a
    /// terminal state), so reaching the cap means a logic bug, not
    /// a long loop; failing loudly beats spinning silently.
    DriverLimit,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct ContentDigest {
    pub sha256: String,
    pub bytes: usize,
}

/// ORC-4 (Q-R4-03): old JSONL rows carry no kind.
fn default_loop_kind() -> String {
    "main".to_string()
}

pub fn digest(text: &str) -> ContentDigest {
    ContentDigest {
        sha256: format!("{:x}", Sha256::digest(text.as_bytes())),
        bytes: text.len(),
    }
}


#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ResultSummary {
    pub status: CallStatus,
    pub error: Option<ErrorCode>,
    pub body_digest: ContentDigest,
    pub truncated: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct LateResult {
    pub arrived_at_ms: u64,
    pub result: ResultSummary,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CallRecord {
    pub call_id: usize,
    pub tool: String,
    pub path: Option<String>,
    pub args_sha256: String,
    pub content_digest: Option<ContentDigest>,
    pub status: CallStatus,
    pub error: Option<ErrorCode>,
    pub approval_id: Option<String>,
    pub binding: Option<ApprovalBinding>,
    pub submitted: bool,
    pub duplicate_of: Option<usize>,
    pub result: Option<ResultSummary>,
    pub late: Option<LateResult>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct LoopRecord {
    pub loop_id: String,
    /// ORC-4 (Q-R4-03): "research" for a Planner
    /// research loop, "main" for a user loop. Old
    /// JSONL rows carry no kind and load as "main".
    #[serde(default = "default_loop_kind")]
    pub kind: String,
    pub prompt_digest: ContentDigest,
    pub model: String,
    pub status: LoopStatus,
    pub error: Option<ErrorCode>,
    pub max_calls: usize,
    pub proposal_count: usize,
    pub model_attempts: usize,
    pub budget_ms: u64,
    pub used_ms: u64,
    pub created_at_ms: u64,
    pub updated_at_ms: u64,
    pub queue_position: usize,
    pub calls: Vec<CallRecord>,
    pub unknown_writes: Vec<usize>,
    pub unknown_reads: Vec<usize>,
    pub late_model_arrivals_ms: Vec<u64>,
    pub final_digest: Option<ContentDigest>,
    /// AO-3 (Q-AO-09): an unattended wake run — the
    /// background whitelist gate applies to its tool
    /// proposals. Old JSONL rows carry no flag and
    /// load as foreground (false).
    #[serde(default)]
    pub background: bool,
    /// AO-3 (Q-AO-12): estimated tokens spent by this
    /// run (AO-4 estimator over input messages +
    /// reply text), accumulated per model round.
    /// Memory of the estimate only — the loop never
    /// sees API usage data. Old rows load as 0.
    #[serde(default)]
    pub estimated_tokens: usize,
}

#[derive(Debug, Clone, Serialize)]
pub struct LoopView {
    #[serde(flatten)]
    pub record: LoopRecord,
    pub in_flight: bool,
    pub remaining_ms: u64,
    /// 最终回答只在当前进程内可用；重启后保留摘要和结构化未知项。
    pub final_text: Option<String>,
    /// ST-4: 当前模型回合已流到的累计文本，只在
    /// 回合进行中可用；结算（最终、提议、失败、
    /// 超时、取消）时清掉，`final_text` 接管。内存
    /// 态，与 `final_text` 同，不进入 LoopRecord 或 JSONL。
    pub streaming_text: Option<String>,
    /// 仅待审批时展示内存中的拟写全文；不进入 LoopRecord 或 JSONL。
    pub pending_write: Option<PendingWrite>,
    /// 仅提醒事项审批时由服务端填充的内存视图，不进入 LoopRecord 或 JSONL。
    pub pending_reminder: Option<PendingReminder>,
    pub approval_status: Option<String>,
}

#[derive(Debug, Clone, Serialize)]
pub struct PendingWrite {
    pub call_id: usize,
    pub path: String,
    pub text: String,
    pub args_sha256: String,
}

#[derive(Debug, Clone, Serialize)]
pub struct PendingReminder {
    pub call_id: usize,
    pub reminder_id: String,
    pub title: String,
    pub target_completed: bool,
    pub args_sha256: String,
}

#[derive(Debug, Clone)]
pub struct Proposal {
    pub tool: String,
    pub args: Value,
    /// 提供方协议原文只留内存，不参与执行参数或审计序列化。
    pub wire: Option<WireCall>,
}

#[derive(Debug, Clone)]
pub struct WireCall {
    pub id: String,
    pub name: String,
    pub arguments: String,
}

#[derive(Debug, Clone)]
pub enum ModelReply {
    Calls {
        proposals: Vec<Proposal>,
        content: Option<String>,
    },
    Final(String),
}

#[derive(Debug, Clone)]
pub enum Message {
    User(String),
    AssistantCalls {
        proposals: Vec<Proposal>,
        content: Option<String>,
    },
    Tool {
        call_id: usize,
        result: ToolMessage,
        duplicate_of: Option<usize>,
    },
}

#[derive(Debug, Clone)]
pub struct ToolMessage {
    pub body: String,
    pub summary: ResultSummary,
}

impl ToolMessage {
    fn from_outcome(outcome: ToolOutcome) -> Self {
        let body_digest = digest(&outcome.body);
        let mut end = outcome.body.len().min(4096);
        while !outcome.body.is_char_boundary(end) {
            end -= 1;
        }
        Self {
            summary: ResultSummary {
                status: outcome.status,
                error: outcome.error,
                truncated: end < outcome.body.len(),
                body_digest,
            },
            body: outcome.body[..end].to_string(),
        }
    }
}

#[derive(Debug, Clone)]
pub struct ToolOutcome {
    pub status: CallStatus,
    pub error: Option<ErrorCode>,
    pub body: String,
}

impl ToolOutcome {
    pub fn success(body: String) -> Self {
        Self {
            status: CallStatus::Succeeded,
            error: None,
            body,
        }
    }
    pub fn failed(error: ErrorCode) -> Self {
        Self {
            status: CallStatus::Failed,
            error: Some(error),
            body: String::new(),
        }
    }
    pub fn unknown() -> Self {
        Self {
            status: CallStatus::Unknown,
            error: Some(ErrorCode::Unconfirmed),
            body: String::new(),
        }
    }
}

#[derive(Debug, Clone)]
pub enum ModelError {
    Failed,
    Timeout,
    /// Task 13: a network rule denied the call before any
    /// POST was made (the pattern is user-visible; the key
    /// was never sent).
    Denied(String),
}

/// ST-4: progress sink for a streaming model round.
/// Called with the full accumulated text so far
/// (idempotent overwrite), not deltas — a late or
/// repeated call can never reorder the text.
pub type ProgressSink = Arc<dyn Fn(String) + Send + Sync>;

/// ST-4: shared cancel flag for an in-flight model
/// stream (Q-ST4-02 (a)). `cancel()` sets it; the
/// stream drain checks it per event and aborts the
/// provider request, so a cancelled loop no longer
/// leaves a late model arrival behind.
pub type StreamCancel = Arc<AtomicBool>;

pub trait LoopModel: Send + Sync {
    fn name(&self) -> &str;
    fn complete(
        &self,
        messages: Vec<Message>,
        timeout: Duration,
    ) -> BackendFuture<Result<ModelReply, ModelError>>;

    /// E2-B §3.4 (snapshot gate): like `complete`, but the
    /// deny check runs against the given frozen rules when
    /// present (an Execution's snapshot rules, resolved by
    /// the engine from `frozen_network_rules_for_execution`);
    /// None falls back to the model's live rules exactly as
    /// `complete` does. The default delegates to `complete`,
    /// so scripted/fake models are unaffected.
    fn complete_with_rules(
        &self,
        _rules: Option<Vec<crate::policy_store::NetworkRule>>,
        messages: Vec<Message>,
        timeout: Duration,
    ) -> BackendFuture<Result<ModelReply, ModelError>> {
        self.complete(messages, timeout)
    }

    /// ORC-4: a research loop is a Planner sub-loop.
    /// It uses the research SYSTEM + tool subset (see
    /// `DeepSeekLoopModel::complete_with_rules_research`)
    /// and its model comes from the planner_model slot;
    /// the engine default is only the fallback (R4-J4).
    /// The default delegates to `complete_with_rules`,
    /// so scripted/fake models are unaffected.
    fn complete_with_rules_research(
        &self,
        rules: Option<Vec<crate::policy_store::NetworkRule>>,
        messages: Vec<Message>,
        timeout: Duration,
    ) -> BackendFuture<Result<ModelReply, ModelError>> {
        self.complete_with_rules(rules, messages, timeout)
    }

    /// ST-4: streaming version of `complete_with_rules`.
    /// The model reads the reply as a stream, reporting
    /// the accumulated text through `progress` as it
    /// arrives, and returns the same complete
    /// `ModelReply` a non-streaming call would — tool
    /// calls are only decided on the assembled complete
    /// message, never incrementally. The default
    /// ignores progress/cancel and delegates to
    /// `complete_with_rules`, so scripted/fake models
    /// are unaffected.
    fn complete_with_progress(
        &self,
        rules: Option<Vec<crate::policy_store::NetworkRule>>,
        messages: Vec<Message>,
        timeout: Duration,
        _progress: ProgressSink,
        _cancel: StreamCancel,
    ) -> BackendFuture<Result<ModelReply, ModelError>> {
        self.complete_with_rules(rules, messages, timeout)
    }

    /// ST-4: streaming version of
    /// `complete_with_rules_research`. The default
    /// delegates to `complete_with_rules_research`
    /// (mirroring the non-streaming chain), so
    /// scripted/fake models are unaffected.
    fn complete_with_progress_research(
        &self,
        rules: Option<Vec<crate::policy_store::NetworkRule>>,
        messages: Vec<Message>,
        timeout: Duration,
        _progress: ProgressSink,
        _cancel: StreamCancel,
    ) -> BackendFuture<Result<ModelReply, ModelError>> {
        self.complete_with_rules_research(rules, messages, timeout)
    }
}

pub trait LoopTools: Send + Sync {
    fn execute(&self, tool: String, args: BTreeMap<String, String>) -> BackendFuture<ToolOutcome>;
}

#[derive(Clone)]
pub struct Timeouts {
    pub model: Duration,
    pub tool: Duration,
}
impl Default for Timeouts {
    fn default() -> Self {
        Self {
            model: Duration::from_secs(30),
            tool: Duration::from_secs(10),
        }
    }
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct StartLoop {
    pub prompt: String,
    pub max_calls: Option<usize>,
    pub budget_ms: Option<u64>,
    /// P3-A: optional bound worktree. The loop's Execution
    /// snapshot freezes this worktree's location, id, and root
    /// digest; absent means unbound (today's behaviour).
    pub worktree_id: Option<String>,
    /// D1-1: originating conversation session, when one
    /// exists. Passed through to the loop's Execution
    /// (create_execution_with_binding); absent stays None.
    pub session_id: Option<String>,
    /// D1-1: goal the loop serves, when one is linked.
    /// Passed through to the loop's Execution; absent stays
    /// None.
    pub goal_id: Option<String>,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ResumeLoop {
    pub loop_id: String,
    pub approval_id: Option<String>,
    pub binding: Option<ApprovalBinding>,
}

#[derive(Debug, Clone)]
pub struct LoopError(pub u16, pub &'static str);

/// ORC-4 R4-F3: closing nudge. Appended as a `Message::User`
/// to the live history on every closing model call, so the
/// model is told its proposal budget is spent before it can
/// propose again. Generic on purpose: the engine is shared
/// by main and research loops, and the research report shape
/// is already defined by RESEARCH_SYSTEM.
pub const CLOSING_NUDGE: &str = "工具提议次数已用完，请直接给出最终回答，不要再提议工具。";

struct LiveLoop {
    record: LoopRecord,
    messages: Vec<Message>,
    arguments: Vec<Option<BTreeMap<String, String>>>,
    results: Vec<Option<ToolMessage>>,
    final_text: Option<String>,
    /// ST-4: 当前模型回合已流到的累计文本（内存
    /// 态，见 `LoopView::streaming_text`）；`view()`
    /// 读它，`complete_work` / `cancel()` 清它。
    streaming_text: Option<String>,
    /// ST-4: 取消标志（Q-ST4-02 (a)）。`cancel()`
    /// 置位；在途流的 drain 每事件检查，置位即
    /// 中断供应商请求。内存态。
    stream_cancel: StreamCancel,
    active: Option<(Instant, Duration)>,
    /// ORC-4 (Q-R4-06): per-loop model override
    /// (planner_model slot for research loops); None
    /// means the engine default. Memory-only, never
    /// serialized into LoopRecord or JSONL.
    model_override: Option<Arc<dyn LoopModel>>,
    /// ORC-4 R4-F3: whether this loop already used its
    /// one closing retry (a closing-turn Calls reply
    /// that did not finish the loop). Memory-only, never
    /// serialized: after a restart a non-terminal loop
    /// becomes Interrupted anyway.
    closing_retried: bool,
    /// AO-4 (J4/J5): whether this loop reloads memory
    /// on every model round — true for kind "main"
    /// only; research loops never carry memory.
    /// Memory-only, never serialized.
    memory_active: bool,
    /// AO-4 (J5): whether live.messages[0] is
    /// currently the memory prefix (inserted at start,
    /// synced on resume). Memory-only.
    memory_loaded: bool,
    /// AO-4 (J7): the session the memory was loaded
    /// for; None means no progress layer, but the
    /// instruction/notes layers still load.
    /// Memory-only.
    memory_session_id: Option<String>,
}

impl LiveLoop {
    fn update_unknown(&mut self) {
        self.record.unknown_writes = self
            .record
            .calls
            .iter()
            .filter(|c| {
                loop_tool_requires_approval(&c.tool)
                    && c.submitted
                    && matches!(c.status, CallStatus::Unknown | CallStatus::Running)
            })
            .map(|c| c.call_id)
            .collect();
        self.record.unknown_reads = self
            .record
            .calls
            .iter()
            .filter(|c| c.tool != "fs.write" && c.status == CallStatus::Unknown)
            .map(|c| c.call_id)
            .collect();
    }
    fn view(&self) -> LoopView {
        let mut record = self.record.clone();
        if let Some((start, limit)) = self.active {
            record.used_ms = record
                .used_ms
                .saturating_add(millis(start.elapsed().min(limit)))
                .min(record.budget_ms);
        }
        LoopView {
            remaining_ms: record.budget_ms.saturating_sub(record.used_ms),
            record,
            in_flight: self.active.is_some(),
            final_text: self.final_text.clone(),
            streaming_text: self.streaming_text.clone(),
            pending_write: if self.record.status == LoopStatus::AwaitingApproval {
                let i = self.record.queue_position;
                self.arguments
                    .get(i)
                    .and_then(Option::as_ref)
                    .and_then(|args| {
                        Some(PendingWrite {
                            call_id: self.record.calls.get(i)?.call_id,
                            path: args.get("path")?.clone(),
                            text: args.get("text")?.clone(),
                            args_sha256: self.record.calls.get(i)?.args_sha256.clone(),
                        })
                    })
            } else {
                None
            },
            pending_reminder: if self.record.status == LoopStatus::AwaitingApproval {
                let i = self.record.queue_position;
                self.arguments
                    .get(i)
                    .and_then(Option::as_ref)
                    .and_then(|args| {
                        if self.record.calls.get(i)?.tool != "reminders.set_completed" {
                            return None;
                        }
                        Some(PendingReminder {
                            call_id: self.record.calls.get(i)?.call_id,
                            reminder_id: args.get("id")?.clone(),
                            title: String::new(),
                            target_completed: args.get("completed")?.parse().ok()?,
                            args_sha256: self.record.calls.get(i)?.args_sha256.clone(),
                        })
                    })
            } else {
                None
            },
            approval_status: None,
        }
    }
    fn finish(&mut self, status: LoopStatus, error: Option<ErrorCode>) {
        self.record.status = status;
        self.record.error = error;
        self.update_unknown();
        if self.record.status != LoopStatus::Completed {
            // 非干净完成由程序给出说明，不让模型文字冒充已确认成功。
            self.final_text = Some(format!(
                "循环状态 {:?}，原因 {:?}；未确认写入 {:?}；未确认读取 {:?}",
                self.record.status,
                self.record.error,
                self.record.unknown_writes,
                self.record.unknown_reads
            ));
        }
    }
    fn deliver(&mut self, index: usize, result: ToolMessage, duplicate_of: Option<usize>) {
        let call = &mut self.record.calls[index];
        call.status = if duplicate_of.is_some() {
            CallStatus::Duplicate
        } else {
            result.summary.status.clone()
        };
        call.error = result.summary.error.clone();
        call.duplicate_of = duplicate_of;
        call.result = Some(result.summary.clone());
        self.messages.push(Message::Tool {
            call_id: call.call_id,
            result: result.clone(),
            duplicate_of,
        });
        self.results[index] = Some(result);
        self.record.queue_position = index + 1;
        self.record.status = LoopStatus::Running;
        self.update_unknown();
    }
}

struct EngineState {
    loops: HashMap<String, LiveLoop>,
    next_id: u64,
}

pub struct LoopEngine {
    state: Mutex<EngineState>,
    path: Option<PathBuf>,
    model: Option<Arc<dyn LoopModel>>,
    tools: Option<Arc<dyn LoopTools>>,
    timeouts: Timeouts,
    /// True in production: start/resume spawn a driver that runs
    /// steps until a stopping point. Tests that assert single-step
    /// states turn it off and drive explicitly; the driver itself
    /// is covered by driver_smoke with the flag on.
    auto_drive: AtomicBool,
}

fn now() -> u64 {
    millis(
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default(),
    )
}
fn millis(d: Duration) -> u64 {
    u64::try_from(d.as_millis()).unwrap_or(u64::MAX)
}

/// 参数只接受现有文件工具模式；写入仅覆盖，不默默接受额外字段。
pub fn loop_tool_requires_approval(tool: &str) -> bool {
    matches!(
        tool,
        "fs.write" | "reminders.set_completed" | "worker.run"
    )
}

/// AO-3 (Q-AO-12): render a round's input messages
/// to plain text for the token estimator. The wire
/// JSON would also do, but the estimate is defined
/// over content, not envelope bytes.
fn messages_estimate_text(messages: &[Message]) -> String {
    let mut out = String::new();
    for message in messages {
        match message {
            Message::User(text) => out.push_str(text),
            Message::AssistantCalls { proposals, content } => {
                if let Some(content) = content {
                    out.push_str(content);
                }
                for proposal in proposals {
                    out.push_str(&proposal.tool);
                    out.push_str(&serde_json::to_string(&proposal.args).unwrap_or_default());
                }
            }
            Message::Tool { result, .. } => out.push_str(&result.body),
        }
        out.push('\n');
    }
    out
}

/// AO-3 (Q-AO-12): render a model reply to plain
/// text for the token estimator.
fn reply_estimate_text(reply: &Result<ModelReply, ModelError>) -> String {
    match reply {
        Ok(ModelReply::Final(text)) => text.clone(),
        Ok(ModelReply::Calls { proposals, content }) => {
            let mut out = content.clone().unwrap_or_default();
            for proposal in proposals {
                out.push_str(&proposal.tool);
                out.push_str(&serde_json::to_string(&proposal.args).unwrap_or_default());
            }
            out
        }
        Err(_) => String::new(),
    }
}

pub fn normalize(tool: &str, args: &Value) -> Result<BTreeMap<String, String>, ErrorCode> {
    if !matches!(tool, "fs.list" | "fs.read" | "fs.write" | "reminders.list" | "reminders.set_completed" | "email.threads" | "email.message" | "imessage.threads" | "contacts.search" | "location.current" | "code.search" | "git.read" | "worker.run" | "worker.wait" | "memory.read" | "context.search") {
        return Err(ErrorCode::InvalidTool);
    }
    let object = args.as_object().ok_or(ErrorCode::InvalidArguments)?;
    if tool == "email.threads" {
        // P2: read-only mail listing. Both args optional; limit
        // clamps like the /api/email/threads route (default 50,
        // max 200), offset defaults to 0. Values stay strings in
        // the normalized map; the dispatcher parses them back.
        if object
            .keys()
            .any(|k| !matches!(k.as_str(), "limit" | "offset"))
        {
            return Err(ErrorCode::InvalidArguments);
        }
        let limit = match object.get("limit") {
            None => crate::mail_source::clamp_limit(None).to_string(),
            Some(Value::Number(n)) => {
                let v = n.as_u64().ok_or(ErrorCode::InvalidArguments)?;
                crate::mail_source::clamp_limit(Some(v as usize)).to_string()
            }
            Some(_) => return Err(ErrorCode::InvalidArguments),
        };
        let offset = match object.get("offset") {
            None => "0".to_string(),
            Some(Value::Number(n)) => {
                let v = n.as_u64().ok_or(ErrorCode::InvalidArguments)?;
                v.to_string()
            }
            Some(_) => return Err(ErrorCode::InvalidArguments),
        };
        return Ok(BTreeMap::from([
            ("limit".into(), limit),
            ("offset".into(), offset),
        ]));
    }
    if tool == "imessage.threads" {
        // MCL-1: read-only iMessage thread listing. Both
        // args optional; limit clamps like the
        // /api/imessage/threads route (default 50, max
        // 200), offset defaults to 0. Values stay strings
        // in the normalized map; the dispatcher parses
        // them back. The email.threads arm is the model.
        if object
            .keys()
            .any(|k| !matches!(k.as_str(), "limit" | "offset"))
        {
            return Err(ErrorCode::InvalidArguments);
        }
        let limit = match object.get("limit") {
            None => crate::imessage_source::clamp_limit(None).to_string(),
            Some(Value::Number(n)) => {
                let v = n.as_u64().ok_or(ErrorCode::InvalidArguments)?;
                crate::imessage_source::clamp_limit(Some(v as usize)).to_string()
            }
            Some(_) => return Err(ErrorCode::InvalidArguments),
        };
        let offset = match object.get("offset") {
            None => "0".to_string(),
            Some(Value::Number(n)) => {
                let v = n.as_u64().ok_or(ErrorCode::InvalidArguments)?;
                v.to_string()
            }
            Some(_) => return Err(ErrorCode::InvalidArguments),
        };
        return Ok(BTreeMap::from([
            ("limit".into(), limit),
            ("offset".into(), offset),
        ]));
    }
    if tool == "contacts.search" {
        // MCL-2: read-only contacts search. `q` is
        // optional — a missing or empty query behaves
        // like the list route (same limit / offset);
        // limit clamps like the /api/contacts route
        // (default 50, max 200), offset defaults to 0.
        // Values stay strings in the normalized map;
        // the dispatcher parses them back. The
        // imessage.threads arm is the model.
        if object
            .keys()
            .any(|k| !matches!(k.as_str(), "q" | "limit" | "offset"))
        {
            return Err(ErrorCode::InvalidArguments);
        }
        let query = match object.get("q") {
            None => String::new(),
            Some(Value::String(q)) if q.len() <= 4096 => q.to_string(),
            Some(_) => return Err(ErrorCode::InvalidArguments),
        };
        let limit = match object.get("limit") {
            None => crate::contacts_source::clamp_limit(None).to_string(),
            Some(Value::Number(n)) => {
                let v = n.as_u64().ok_or(ErrorCode::InvalidArguments)?;
                crate::contacts_source::clamp_limit(Some(v as usize)).to_string()
            }
            Some(_) => return Err(ErrorCode::InvalidArguments),
        };
        let offset = match object.get("offset") {
            None => "0".to_string(),
            Some(Value::Number(n)) => {
                let v = n.as_u64().ok_or(ErrorCode::InvalidArguments)?;
                v.to_string()
            }
            Some(_) => return Err(ErrorCode::InvalidArguments),
        };
        return Ok(BTreeMap::from([
            ("q".into(), query),
            ("limit".into(), limit),
            ("offset".into(), offset),
        ]));
    }
    if tool == "location.current" {
        // MCL-3: read the latest recorded sample. No
        // args at all (the reminders.list pattern): the
        // tool never triggers a live fix (Q-MCL-18), it
        // reads the newest `device_locations` row from
        // SQLite. No args means no normalized values —
        // the dispatcher takes no parameters.
        if !object.is_empty() {
            return Err(ErrorCode::InvalidArguments);
        }
        return Ok(BTreeMap::new());
    }
    if tool == "email.message" {
        // P2: read one message by id. The id is validated like
        // the reminders.set_completed id (non-empty, bounded);
        // the body itself is never a digest input.
        if object.keys().any(|k| k.as_str() != "id") {
            return Err(ErrorCode::InvalidArguments);
        }
        let id = object
            .get("id")
            .and_then(Value::as_str)
            .filter(|id| !id.trim().is_empty() && id.len() <= 4096)
            .ok_or(ErrorCode::InvalidArguments)?;
        return Ok(BTreeMap::from([("id".into(), id.to_string())]));
    }
    if tool == "memory.read" {
        // AO4-J9: fetch one memory row by id. The id is
        // validated exactly like the email.message id
        // (non-empty, bounded); only memory_id is
        // accepted, nothing else.
        if object.keys().any(|k| k.as_str() != "memory_id") {
            return Err(ErrorCode::InvalidArguments);
        }
        let memory_id = object
            .get("memory_id")
            .and_then(Value::as_str)
            .filter(|id| !id.trim().is_empty() && id.len() <= 4096)
            .ok_or(ErrorCode::InvalidArguments)?;
        return Ok(BTreeMap::from([(
            "memory_id".into(),
            memory_id.to_string(),
        )]));
    }
    if tool == "context.search" {
        // R1: cross-source full-text search. `q` is
        // required (non-empty, bounded like the
        // contacts.search query); `limit` / `offset`
        // are optional (limit defaults to 10, clamps
        // 1..=50 — the loop's wire body is capped at
        // 4096 bytes, so a loop search stays small).
        // Only q / limit / offset are accepted.
        if object
            .keys()
            .any(|k| !matches!(k.as_str(), "q" | "limit" | "offset"))
        {
            return Err(ErrorCode::InvalidArguments);
        }
        let query = object
            .get("q")
            .and_then(Value::as_str)
            .filter(|q| !q.trim().is_empty() && q.len() <= 4096)
            .ok_or(ErrorCode::InvalidArguments)?;
        let limit = match object.get("limit") {
            None => "10".to_string(),
            Some(Value::Number(n)) => {
                let v = n.as_u64().ok_or(ErrorCode::InvalidArguments)?;
                (v.clamp(1, 50)).to_string()
            }
            Some(_) => return Err(ErrorCode::InvalidArguments),
        };
        let offset = match object.get("offset") {
            None => "0".to_string(),
            Some(Value::Number(n)) => {
                let v = n.as_u64().ok_or(ErrorCode::InvalidArguments)?;
                v.to_string()
            }
            Some(_) => return Err(ErrorCode::InvalidArguments),
        };
        return Ok(BTreeMap::from([
            ("q".into(), query.to_string()),
            ("limit".into(), limit),
            ("offset".into(), offset),
        ]));
    }
    if tool == "git.read" {
        // P3-C: read-only git status/diff. operation is
        // required (status | diff); worktree_id and path are
        // optional (path is a worktree-relative diff path, ""
        // = whole worktree). No Effect, no approval. The path
        // charset is the allowlist's rule; the allowlist
        // re-validates + containment-checks it at dispatch.
        if object
            .keys()
            .any(|k| !matches!(k.as_str(), "operation" | "worktree_id" | "path"))
        {
            return Err(ErrorCode::InvalidArguments);
        }
        let operation = object
            .get("operation")
            .and_then(Value::as_str)
            .filter(|op| matches!(*op, "status" | "diff"))
            .ok_or(ErrorCode::InvalidArguments)?;
        let worktree_id = match object.get("worktree_id") {
            None => String::new(),
            Some(Value::String(id)) if !id.trim().is_empty() && id.len() <= 4096 => {
                id.to_string()
            }
            Some(_) => return Err(ErrorCode::InvalidArguments),
        };
        let path = match object.get("path") {
            None => String::new(),
            Some(Value::String(p)) if p.is_empty() => String::new(),
            Some(Value::String(p)) => {
                crate::worker::validate_diff_path(p)
                    .map_err(|_| ErrorCode::InvalidArguments)?;
                p.to_string()
            }
            Some(_) => return Err(ErrorCode::InvalidArguments),
        };
        return Ok(BTreeMap::from([
            ("operation".into(), operation.to_string()),
            ("worktree_id".into(), worktree_id),
            ("path".into(), path),
        ]));
    }
    if tool == "worker.run" {
        // P3-C: enqueue a Worker command (git-status /
        // git-diff / git-worktree-add / git-commit /
        // cargo-test). command + worktree_id are required;
        // timeout_ms is optional (1..=3600000); the
        // template's params are flat string keys (path,
        // branch, message, package). The digest that binds
        // the approval is the command digest, computed at
        // planning time (resume()); the proposal-time digest
        // (args_digest) commits only the normalized args.
        if object.keys().any(|k| {
            !matches!(
                k.as_str(),
                "command"
                    | "worktree_id"
                    | "timeout_ms"
                    | "path"
                    | "branch"
                    | "message"
                    | "package"
            )
        }) {
            return Err(ErrorCode::InvalidArguments);
        }
        let command = object
            .get("command")
            .and_then(Value::as_str)
            .filter(|c| {
                matches!(
                    *c,
                    "git-status"
                        | "git-diff"
                        | "git-worktree-add"
                        | "git-commit"
                        | "cargo-test"
                )
            })
            .ok_or(ErrorCode::InvalidArguments)?;
        let worktree_id = object
            .get("worktree_id")
            .and_then(Value::as_str)
            .filter(|id| !id.trim().is_empty() && id.len() <= 4096)
            .ok_or(ErrorCode::InvalidArguments)?;
        let timeout_ms = match object.get("timeout_ms") {
            None => None,
            Some(Value::Number(n)) => {
                let v = n.as_u64().ok_or(ErrorCode::InvalidArguments)?;
                if v == 0 || v > crate::worker::WORKER_MAX_TIMEOUT_MS {
                    return Err(ErrorCode::InvalidArguments);
                }
                Some(v.to_string())
            }
            Some(_) => return Err(ErrorCode::InvalidArguments),
        };
        // No stray keys for the template (a path on a commit,
        // a branch on a test, ...).
        let allowed: &[&str] = match command {
            "git-diff" => &["path"],
            "git-worktree-add" => &["path", "branch"],
            "git-commit" => &["message"],
            "cargo-test" => &["package"],
            _ => &[],
        };
        if object.keys().any(|k| {
            matches!(k.as_str(), "path" | "branch" | "message" | "package")
                && !allowed.contains(&k.as_str())
        }) {
            return Err(ErrorCode::InvalidArguments);
        }
        let mut out = BTreeMap::from([
            ("command".into(), command.to_string()),
            ("worktree_id".into(), worktree_id.to_string()),
        ]);
        if let Some(t) = timeout_ms {
            out.insert("timeout_ms".into(), t);
        }
        // Per-template params, by shape here; the allowlist
        // re-validates (charset) + containment-checks them.
        match command {
            "git-diff" => {
                if let Some(Value::String(p)) = object.get("path") {
                    if !p.is_empty() {
                        crate::worker::validate_diff_path(p)
                            .map_err(|_| ErrorCode::InvalidArguments)?;
                        out.insert("path".into(), p.clone());
                    }
                }
            }
            "git-worktree-add" => {
                let path = object
                    .get("path")
                    .and_then(Value::as_str)
                    .ok_or(ErrorCode::InvalidArguments)?;
                crate::worker::validate_diff_path(path)
                    .map_err(|_| ErrorCode::InvalidArguments)?;
                let branch = object
                    .get("branch")
                    .and_then(Value::as_str)
                    .filter(|b| !b.is_empty() && b.len() <= 200)
                    .ok_or(ErrorCode::InvalidArguments)?;
                out.insert("path".into(), path.to_string());
                out.insert("branch".into(), branch.to_string());
            }
            "git-commit" => {
                let message = object
                    .get("message")
                    .and_then(Value::as_str)
                    .filter(|m| !m.trim().is_empty() && m.chars().count() <= 2000)
                    .ok_or(ErrorCode::InvalidArguments)?;
                out.insert("message".into(), message.to_string());
            }
            "cargo-test" => {
                let package = object
                    .get("package")
                    .and_then(Value::as_str)
                    .filter(|p| !p.is_empty() && p.len() <= 200)
                    .ok_or(ErrorCode::InvalidArguments)?;
                out.insert("package".into(), package.to_string());
            }
            _ => {}
        }
        return Ok(out);
    }
    if tool == "worker.wait" {
        // E2-D §6: poll-only wait for a run. run_id is
        // required; timeout_ms is optional (1..=10000) — the
        // 10 s cap is the loop tool timeout, not the 1 h run
        // cap: a wait never runs anything, it only polls the
        // run row. No template params, no stray keys.
        if object
            .keys()
            .any(|k| !matches!(k.as_str(), "run_id" | "timeout_ms"))
        {
            return Err(ErrorCode::InvalidArguments);
        }
        let run_id = object
            .get("run_id")
            .and_then(Value::as_str)
            .filter(|id| !id.trim().is_empty() && id.len() <= 4096)
            .ok_or(ErrorCode::InvalidArguments)?;
        let timeout_ms = match object.get("timeout_ms") {
            None => None,
            Some(Value::Number(n)) => {
                let v = n.as_u64().ok_or(ErrorCode::InvalidArguments)?;
                if v == 0 || v > crate::worker::WORKER_WAIT_MAX_TIMEOUT_MS {
                    return Err(ErrorCode::InvalidArguments);
                }
                Some(v.to_string())
            }
            Some(_) => return Err(ErrorCode::InvalidArguments),
        };
        let mut out = BTreeMap::from([("run_id".into(), run_id.to_string())]);
        if let Some(t) = timeout_ms {
            out.insert("timeout_ms".into(), t);
        }
        return Ok(out);
    }
    if tool == "code.search" {
        // P3-A: read-only content search. query is required and
        // non-empty; worktree_id and path are optional (path is
        // a worktree-relative prefix, "" = the worktree root);
        // max_results defaults to 50 and clamps to 50. Values
        // stay strings in the normalized map; the dispatcher
        // parses them back.
        if object
            .keys()
            .any(|k| !matches!(k.as_str(), "query" | "worktree_id" | "path" | "max_results"))
        {
            return Err(ErrorCode::InvalidArguments);
        }
        let query = object
            .get("query")
            .and_then(Value::as_str)
            .filter(|q| !q.trim().is_empty() && q.len() <= 4096)
            .ok_or(ErrorCode::InvalidArguments)?;
        let worktree_id = match object.get("worktree_id") {
            None => String::new(),
            Some(Value::String(id)) if !id.trim().is_empty() && id.len() <= 4096 => {
                id.to_string()
            }
            Some(_) => return Err(ErrorCode::InvalidArguments),
        };
        let path = match object.get("path") {
            None => String::new(),
            Some(Value::String(p)) => {
                crate::code_search::normalize_search_path(p).ok_or(ErrorCode::InvalidArguments)?
            }
            Some(_) => return Err(ErrorCode::InvalidArguments),
        };
        let max_results = match object.get("max_results") {
            None => 50usize,
            Some(Value::Number(n)) => {
                let v = n.as_u64().ok_or(ErrorCode::InvalidArguments)? as usize;
                if v == 0 {
                    50
                } else {
                    v.min(crate::code_search::CODE_SEARCH_MAX_RESULTS)
                }
            }
            Some(_) => return Err(ErrorCode::InvalidArguments),
        };
        return Ok(BTreeMap::from([
            ("query".into(), query.to_string()),
            ("worktree_id".into(), worktree_id),
            ("path".into(), path),
            ("max_results".into(), max_results.to_string()),
        ]));
    }
    if tool == "reminders.list" {
        if !object.is_empty() {
            return Err(ErrorCode::InvalidArguments);
        }
        return Ok(BTreeMap::new());
    }
    if tool == "reminders.set_completed" {
        if object.keys().any(|k| !matches!(k.as_str(), "id" | "completed")) {
            return Err(ErrorCode::InvalidArguments);
        }
        let id = object
            .get("id")
            .and_then(Value::as_str)
            .filter(|id| !id.trim().is_empty() && id.len() <= 4096)
            .ok_or(ErrorCode::InvalidArguments)?;
        let completed = object
            .get("completed")
            .and_then(Value::as_bool)
            .ok_or(ErrorCode::InvalidArguments)?;
        return Ok(BTreeMap::from([
            ("id".into(), id.to_string()),
            ("completed".into(), completed.to_string()),
        ]));
    }
    // R4-F2 (Q-R4F-01/02): fs.read takes an optional
    // worktree_id (same extraction as git.read) so the
    // loop arm can read a worktree file; without it the
    // normalized map carries "" and the arm falls back
    // to files_root. fs.list keeps path-only.
    let allowed = if tool == "fs.write" {
        vec!["path", "text"]
    } else if tool == "fs.read" {
        vec!["path", "worktree_id"]
    } else {
        vec!["path"]
    };
    if object.keys().any(|k| !allowed.contains(&k.as_str())) {
        return Err(ErrorCode::InvalidArguments);
    }
    let raw = match object.get("path") {
        Some(Value::String(s)) => s.as_str(),
        None if tool == "fs.list" => "",
        _ => return Err(ErrorCode::InvalidArguments),
    };
    // Phase 2 (Q5): path normalization lives in operation_binding
    // now; the loop keeps only its fs.list root allowance (an empty
    // or dot-only path addresses the file root). Anything the shared
    // normalizer rejects is still rejected here, including paths
    // over 4096 bytes, which the shared function bounds.
    let path = if tool == "fs.list"
        && Path::new(raw)
            .components()
            .all(|c| matches!(c, Component::CurDir))
    {
        String::new()
    } else {
        crate::operation_binding::normalize_path(raw).ok_or(ErrorCode::InvalidArguments)?
    };
    let mut out = BTreeMap::from([("path".into(), path)]);
    if tool == "fs.read" {
        let worktree_id = match object.get("worktree_id") {
            None => String::new(),
            Some(Value::String(id)) if !id.trim().is_empty() && id.len() <= 4096 => {
                id.to_string()
            }
            Some(_) => return Err(ErrorCode::InvalidArguments),
        };
        out.insert("worktree_id".into(), worktree_id);
    }
    if tool == "fs.write" {
        let text = object
            .get("text")
            .and_then(Value::as_str)
            .ok_or(ErrorCode::InvalidArguments)?;
        if text.len() > 1024 * 1024 {
            return Err(ErrorCode::InvalidArguments);
        }
        out.insert("text".into(), text.to_string());
    }
    Ok(out)
}

pub fn args_digest(tool: &str, args: &BTreeMap<String, String>) -> String {
    // Phase 2 (Q5): the loop digest is the unified operation digest.
    // The one loop-specific rule that survives is the fs.write text
    // indirection: a loop write commits to the SHA-256 of its text,
    // never the text itself, exactly as the direct write digest
    // commits to the SHA-256 of the decoded bytes. Same text, same
    // normalized path, same mode => same digest on both paths.
    // Every write semantic keeps its own mode label, so a reminder
    // authorization can never authorize a file write (or reverse).
    if tool == "fs.write" {
        let params = BTreeMap::from([
            (
                "content_sha256".to_string(),
                crate::operation_binding::sha256_hex(
                    args.get("text").map(String::as_str).unwrap_or_default().as_bytes(),
                ),
            ),
            ("path".to_string(), args.get("path").cloned().unwrap_or_default()),
        ]);
        return crate::operation_binding::operation_digest("fs.write", Some("overwrite"), &params);
    }
    if tool == "worker.run" {
        // P3-C: the proposal-time digest commits the normalized
        // args only (command, worktree, params, timeout). The
        // command digest — argv + cwd + timeout, which needs
        // AppState to resolve the worktree + binary — overwrites
        // this at planning time in resume(), before the approval
        // is requested. Duplicate detection uses this digest.
        return crate::operation_binding::operation_digest(tool, None, args);
    }
    if tool == "worker.wait" {
        // E2-D §6: the proposal-time digest commits the
        // normalized args only (run_id, timeout), same shape
        // as worker.run. The wait dispatches no command, so
        // there is no command digest to overwrite this with.
        return crate::operation_binding::operation_digest(tool, None, args);
    }
    let mode = if tool == "reminders.set_completed" {
        "set_completed"
    } else {
        "overwrite"
    };
    crate::operation_binding::operation_digest(tool, Some(mode), args)
}

impl LoopEngine {
    pub fn new(
        root: &Path,
        path: Option<PathBuf>,
        model: Option<Arc<dyn LoopModel>>,
        tools: Option<Arc<dyn LoopTools>>,
        timeouts: Timeouts,
    ) -> Result<Self, String> {
        if timeouts.model > Duration::from_secs(30)
            || timeouts.tool > Duration::from_secs(10)
            || timeouts.model.is_zero()
            || timeouts.tool.is_zero()
        {
            return Err("invalid_loop_timeouts".into());
        }
        let mut loops = HashMap::new();
        let mut next_id = 1;
        if let Some(p) = &path {
            crate::loop_store::outside_root(root, p)?;
            for mut record in crate::loop_store::load(p)? {
                if let Some(n) = record
                    .loop_id
                    .strip_prefix("loop-")
                    .and_then(|x| x.parse::<u64>().ok())
                {
                    next_id = next_id.max(n.saturating_add(1));
                }
                if !record.status.terminal() {
                    record.status = LoopStatus::Interrupted;
                    record.error = Some(ErrorCode::Interrupted);
                    record.updated_at_ms = now();
                }
                // 已取消循环也可能还有在途写；重启后同样不能把它留作 running。
                for call in &mut record.calls {
                    if call.status == CallStatus::Running {
                        call.status = CallStatus::Unknown;
                        call.error = Some(ErrorCode::Interrupted);
                    }
                }
                let mut live = LiveLoop {
                    record,
                    messages: vec![],
                    arguments: vec![],
                    results: vec![],
                    final_text: None,
                    streaming_text: None,
                    stream_cancel: Arc::new(AtomicBool::new(false)),
                    active: None,
                    model_override: None,
                    closing_retried: false,
                    memory_active: false,
                    memory_loaded: false,
                    memory_session_id: None,
                };
                live.update_unknown();
                crate::loop_store::append(p, &live.record)?;
                loops.insert(live.record.loop_id.clone(), live);
            }
        }
        Ok(Self {
            state: Mutex::new(EngineState { loops, next_id }),
            path,
            model,
            tools,
            timeouts,
            auto_drive: AtomicBool::new(true),
        })
    }

    fn save(&self, live: &mut LiveLoop) -> Result<(), LoopError> {
        live.record.updated_at_ms = now();
        live.update_unknown();
        if let Some(path) = &self.path {
            if crate::loop_store::append(path, &live.record).is_err() {
                live.active = None;
                live.finish(LoopStatus::Failed, Some(ErrorCode::AuditUnavailable));
                return Err(LoopError(500, "loop_audit_write_failed"));
            }
        }
        Ok(())
    }

    pub fn start(&self, request: StartLoop) -> Result<LoopView, LoopError> {
        self.start_with_kind(request, "main", None, None, false)
    }

    /// AO-4 (J4): start a main loop with memory
    /// already loaded by the handler (the handler owns
    /// AppState/SQLite; the engine only inserts the
    /// rendered text). `start` stays the no-memory
    /// entry point.
    pub fn start_with_memory(
        &self,
        request: StartLoop,
        memory: Option<crate::memory_context::MemoryContext>,
    ) -> Result<LoopView, LoopError> {
        self.start_with_kind(request, "main", None, memory, false)
    }

    /// AO-3 (Q-AO-09): start a main loop as an
    /// unattended wake run — kind stays "main" so
    /// AO-4 memory loading works unchanged; the
    /// `background` flag is what the whitelist gate
    /// and the token cap key on.
    pub fn start_background_with_memory(
        &self,
        request: StartLoop,
        memory: Option<crate::memory_context::MemoryContext>,
    ) -> Result<LoopView, LoopError> {
        self.start_with_kind(request, "main", None, memory, true)
    }

    /// ORC-4: start a loop of the given kind, with an
    /// optional per-loop model override (research uses
    /// the planner_model slot; None keeps the engine
    /// default — R4-J4). Limits and the 503/400 codes
    /// are exactly `start`'s (Q-R4-10).
    ///
    /// AO-4 (J4): `memory` is the rendered context
    /// for a main loop (None for research, which never
    /// carries memory); a non-empty text becomes
    /// messages[0], ahead of the user's prompt, so
    /// every model round in this loop sees it.
    pub fn start_with_kind(
        &self,
        request: StartLoop,
        kind: &str,
        model_override: Option<Arc<dyn LoopModel>>,
        memory: Option<crate::memory_context::MemoryContext>,
        background: bool,
    ) -> Result<LoopView, LoopError> {
        let model = model_override
            .as_ref()
            .or(self.model.as_ref())
            .ok_or(LoopError(503, "loop_model_not_configured"))?;
        let max_calls = request.max_calls.unwrap_or(5);
        let budget_ms = request.budget_ms.unwrap_or(120_000);
        if max_calls == 0
            || max_calls > 5
            || budget_ms == 0
            || budget_ms > 120_000
            || request.prompt.trim().is_empty()
            || request.prompt.len() > 64 * 1024
        {
            return Err(LoopError(400, "invalid_loop_limits_or_prompt"));
        }
        let mut state = self.state.lock().unwrap();
        let id = format!("loop-{}", state.next_id);
        state.next_id += 1;
        let record = LoopRecord {
            loop_id: id.clone(),
            kind: kind.to_string(),
            prompt_digest: digest(&request.prompt),
            model: model.name().into(),
            status: LoopStatus::Created,
            error: None,
            max_calls,
            proposal_count: 0,
            model_attempts: 0,
            budget_ms,
            used_ms: 0,
            created_at_ms: now(),
            updated_at_ms: now(),
            queue_position: 0,
            calls: vec![],
            unknown_writes: vec![],
            unknown_reads: vec![],
            late_model_arrivals_ms: vec![],
            final_digest: None,
            background,
            estimated_tokens: 0,
        };
        let memory_session_id = request.session_id.clone();
        let (messages, memory_loaded) = match &memory {
            Some(ctx) if !ctx.text.is_empty() => (
                vec![
                    Message::User(ctx.text.clone()),
                    Message::User(request.prompt),
                ],
                true,
            ),
            _ => (vec![Message::User(request.prompt)], false),
        };
        let mut live = LiveLoop {
            record,
            messages,
            arguments: vec![],
            results: vec![],
            final_text: None,
            streaming_text: None,
            stream_cancel: Arc::new(AtomicBool::new(false)),
            active: None,
            model_override,
            closing_retried: false,
            memory_active: kind == "main",
            memory_loaded,
            memory_session_id,
        };
        self.save(&mut live)?;
        let view = live.view();
        state.loops.insert(id, live);
        Ok(view)
    }

    pub fn get(&self, id: &str) -> Result<LoopView, LoopError> {
        self.state
            .lock()
            .unwrap()
            .loops
            .get(id)
            .map(LiveLoop::view)
            .ok_or(LoopError(404, "unknown_loop"))
    }

    /// All loops, oldest first, for the workbench list. Snapshots
    /// only: no execution is started, resumed, or cancelled here.
    pub fn list(&self) -> Vec<LoopView> {
        let state = self.state.lock().unwrap();
        let mut views: Vec<LoopView> = state.loops.values().map(LiveLoop::view).collect();
        views.sort_by_key(|view| {
            view.record.loop_id.strip_prefix("loop-").and_then(|n| n.parse::<u64>().ok()).unwrap_or(0)
        });
        views
    }

    pub fn cancel(&self, id: &str) -> Result<LoopView, LoopError> {
        let mut state = self.state.lock().unwrap();
        let live = state
            .loops
            .get_mut(id)
            .ok_or(LoopError(404, "unknown_loop"))?;
        if !live.record.status.terminal() {
            // ST-4 (Q-ST4-02 (a)): set the stream cancel
            // flag first so the in-flight drain aborts the
            // provider request instead of running it out
            // and archiving a late arrival; the in-flight
            // text is gone with the round.
            live.stream_cancel.store(true, Ordering::SeqCst);
            live.streaming_text = None;
            live.finish(LoopStatus::Cancelled, None);
            self.save(live)?;
        }
        Ok(live.view())
    }

    /// Test seam: disable the auto-run driver. Production never
    /// calls this; loop_smoke turns it off so single-step states
    /// stay deterministic, and driver_smoke leaves it on.
    pub fn set_auto_drive(&self, enabled: bool) {
        self.auto_drive.store(enabled, Ordering::SeqCst);
    }

    pub fn auto_drive(&self) -> bool {
        self.auto_drive.load(Ordering::SeqCst)
    }

    /// Run steps until a stopping point: awaiting_approval or a
    /// terminal state. This composes the same single-step resume
    /// the manual flow used; it adds no step logic of its own.
    /// A driver that loses a race exits quietly: the winning
    /// step's owner continues the loop (a manual resume restarts
    /// a driver after its step; a concurrent driver keeps going).
    /// Budget, proposal-cap and model failures are terminal states
    /// produced by resume itself, so the driver never interprets
    /// them. Hard cap 50 steps: a step always advances state, so
    /// the cap only trips on a logic bug, and then the loop fails
    /// loudly instead of spinning.
    pub(crate) async fn drive_until_stopped(self: &Arc<Self>, app: AppState, loop_id: String) {
        if !self.auto_drive() {
            return;
        }
        let mut steps = 0usize;
        loop {
            let view = match self.get(&loop_id) {
                Ok(view) => view,
                Err(_) => return,
            };
            if view.record.status.terminal() || view.record.status == LoopStatus::AwaitingApproval {
                // E2-A §2.3: a terminal observation closes the
                // Execution (idempotent: an already-closed one
                // is a no-op). AwaitingApproval is not terminal
                // and closes nothing.
                if view.record.status.terminal() {
                    crate::server::close_execution_for_loop(&app, &loop_id, &view.record.status);
                }
                return;
            }
            if steps >= 50 {
                // E2-A §2.3: the DriverLimit failure closes the
                // Execution (the status is cloned out so the
                // close runs after the engine borrow ends).
                let mut failed_status: Option<LoopStatus> = None;
                {
                    let mut state = self.state.lock().unwrap();
                    if let Some(live) = state.loops.get_mut(&loop_id) {
                        if !live.record.status.terminal() {
                            live.finish(LoopStatus::Failed, Some(ErrorCode::DriverLimit));
                            failed_status = Some(live.record.status.clone());
                            let _ = self.save(live);
                        }
                    }
                }
                if let Some(status) = failed_status {
                    crate::server::close_execution_for_loop(&app, &loop_id, &status);
                }
                return;
            }
            steps += 1;
            match self
                .resume(
                    app.clone(),
                    ResumeLoop { loop_id: loop_id.clone(), approval_id: None, binding: None },
                )
                .await
            {
                Ok(view) => {
                    if view.record.status.terminal() || view.record.status == LoopStatus::AwaitingApproval {
                        // E2-A §2.3: the resumed step ended the
                        // loop; close its Execution.
                        if view.record.status.terminal() {
                            crate::server::close_execution_for_loop(
                                &app,
                                &loop_id,
                                &view.record.status,
                            );
                        }
                        return;
                    }
                }
                // 409: another step is in flight; its owner
                // continues. 403: an approval decision landed
                // meanwhile; the user resumes with the approval.
                // 404: loop gone. Any other error: resume already
                // failed the loop or the loop is terminal; do not
                // spin.
                Err(_) => return,
            }
        }
    }

    pub async fn resume(
        self: &Arc<Self>,
        app: AppState,
        request: ResumeLoop,
    ) -> Result<LoopView, LoopError> {
        let work;
        let limit;
        {
            let mut state = self.state.lock().unwrap();
            let live = state
                .loops
                .get_mut(&request.loop_id)
                .ok_or(LoopError(404, "unknown_loop"))?;
            if live.record.status.terminal() {
                return Err(LoopError(409, "loop_is_terminal"));
            }
            if live.active.is_some() {
                return Err(LoopError(409, "loop_step_in_flight"));
            }
            let remaining = live.record.budget_ms.saturating_sub(live.record.used_ms);
            if remaining == 0 {
                live.finish(LoopStatus::Failed, Some(ErrorCode::BudgetExceeded));
                self.save(live)?;
                return Ok(live.view());
            }
            let index = live.record.queue_position;
            if index < live.record.calls.len() {
                if live.record.calls[index].status == CallStatus::AwaitingApproval {
                    // P3-B: a plain step (no approval carried) on
                    // a parked loop is a no-op returning the
                    // awaiting view — the loop cannot advance
                    // without a decision. Only a WRONG approval
                    // is a binding mismatch. Without this, the
                    // driver (spawned after a replay resume)
                    // parking the loop at the next approval and
                    // a concurrent plain step would 403 the drive
                    // for a loop that is merely waiting.
                    if request.approval_id.is_none() && request.binding.is_none() {
                        return Ok(live.view());
                    }
                    let call = &live.record.calls[index];
                    if request.approval_id != call.approval_id || request.binding != call.binding {
                        return Err(LoopError(403, "approval_binding_mismatch"));
                    }
                    let status = match app.loop_approval_status(
                        call.approval_id.as_ref().unwrap(),
                        call.binding.as_ref().unwrap(),
                    ) {
                        Ok(status) => status,
                        Err(e) => {
                            // P3-B: the write may already have
                            // landed through the apply command,
                            // which consumed this approval and
                            // drove the bound Effect to succeeded.
                            // In that case the call replays (the
                            // same gate execute_loop_tool applies:
                            // "replayed from existing effect")
                            // instead of failing the resume —
                            // otherwise every apply-command write
                            // would strand its loop at
                            // awaiting_approval. Only a succeeded
                            // (or reconciled-completed) Effect
                            // replays; any other state keeps the
                            // error.
                            let replayed = call
                                .approval_id
                                .as_ref()
                                .and_then(|id| {
                                    crate::server::effect_for_approval(&app, id, None)
                                })
                                .is_some_and(|effect| {
                                    effect.status == "succeeded"
                                        || (effect.status == "reconciled"
                                            && effect.reconciliation.as_ref().is_some_and(
                                                |r| r.result == "completed",
                                            ))
                                });
                            if replayed {
                                let result = ToolMessage::from_outcome(
                                    ToolOutcome::success(
                                        "replayed from existing effect".to_string(),
                                    ),
                                );
                                live.deliver(index, result, None);
                                self.save(live)?;
                                return Ok(live.view());
                            }
                            return Err(e);
                        }
                    };
                    match status {
                        agent_desktop::approval::ApprovalStatus::Rejected => {
                            let result = ToolMessage::from_outcome(ToolOutcome {
                                status: CallStatus::Rejected,
                                error: Some(ErrorCode::UserRejected),
                                body: String::new(),
                            });
                            live.deliver(index, result, None);
                            self.save(live)?;
                            return Ok(live.view());
                        }
                        agent_desktop::approval::ApprovalStatus::Approved => {}
                        _ => return Err(LoopError(409, "approval_not_approved")),
                    }
                } else {
                    if request.approval_id.is_some() || request.binding.is_some() {
                        return Err(LoopError(403, "unexpected_approval"));
                    }
                    if let Some(error) = live.record.calls[index].error.clone() {
                        live.deliver(
                            index,
                            ToolMessage::from_outcome(ToolOutcome::failed(error)),
                            None,
                        );
                        self.save(live)?;
                        return Ok(live.view());
                    }
                    if loop_tool_requires_approval(&live.record.calls[index].tool) {
                        let duplicate = (0..index).find(|&i| {
                            let old = &live.record.calls[i];
                            old.args_sha256 == live.record.calls[index].args_sha256
                                && (old.submitted || old.status == CallStatus::Rejected)
                        });
                        if let Some(old) = duplicate {
                            let result = live.results[old].clone().expect("delivered result");
                            live.deliver(index, result, Some(old + 1));
                            self.save(live)?;
                            return Ok(live.view());
                        }
                        // P0-C: the proposed call is planned
                        // here. The arguments are validated and
                        // stored alongside the call, so the
                        // planned Effect can be built now and
                        // the approval bound to it; the engine
                        // itself is not rewritten, only this
                        // planning call is added.
                        let planned_args =
                            live.arguments[index].clone().expect("validated arguments");
                        // P3-C: worker.run's approval digest is
                        // the command digest (argv + cwd +
                        // timeout), computed here — complete_work
                        // has no AppState, so the proposal-time
                        // digest is only the normalized-args
                        // digest. A resolution failure (unknown
                        // worktree, unallowlisted command,
                        // branch already exists, ...) fails the
                        // call: the model proposed a command that
                        // cannot run as stated.
                        let mut command_spec = None;
                        if live.record.calls[index].tool == "worker.run" {
                            match crate::server::worker_command_digest(&app, &planned_args) {
                                Ok((digest, spec)) => {
                                    live.record.calls[index].args_sha256 = digest;
                                    command_spec = Some(spec);
                                }
                                Err(_) => {
                                    live.deliver(
                                        index,
                                        ToolMessage::from_outcome(ToolOutcome::failed(
                                            ErrorCode::InvalidArguments,
                                        )),
                                        None,
                                    );
                                    self.save(live)?;
                                    return Ok(live.view());
                                }
                            }
                        }
                        let call = &mut live.record.calls[index];
                        let binding = ApprovalBinding {
                            loop_id: live.record.loop_id.clone(),
                            call_id: call.call_id,
                            tool: call.tool.clone(),
                            args_sha256: call.args_sha256.clone(),
                        };
                        let approval_id = app.request_loop_approval(
                            binding.clone(),
                            call.args_sha256.clone(),
                            command_spec,
                        )?;
                        crate::server::plan_loop_effect(
                            &app,
                            &approval_id,
                            &binding,
                            &planned_args,
                        );
                        call.approval_id = Some(approval_id);
                        call.binding = Some(binding);
                        call.status = CallStatus::AwaitingApproval;
                        live.record.status = LoopStatus::AwaitingApproval;
                        self.save(live)?;
                        return Ok(live.view());
                    }
                }
                let call = &mut live.record.calls[index];
                let args = live.arguments[index].clone().expect("validated arguments");
                // 消费批准、预留执行与取消共享循环锁；预留是步骤开始的线性化点。
                if let (Some(id), Some(binding)) = (&call.approval_id, &call.binding) {
                    app.consume_loop_approval(id, binding, &call.args_sha256)?;
                }
                call.status = CallStatus::Running;
                call.submitted = true;
                work = Work::Tool {
                    index,
                    tool: call.tool.clone(),
                    args,
                    binding: call.binding.clone(),
                    approval_id: call.approval_id.clone(),
                };
                limit = self.timeouts.tool.min(Duration::from_millis(remaining));
            } else {
                if request.approval_id.is_some() || request.binding.is_some() {
                    return Err(LoopError(403, "unexpected_approval"));
                }
                let closing = live.record.proposal_count >= live.record.max_calls;
                if closing {
                    // ORC-4 R4-F3: tell the model this is the
                    // closing turn. The nudge goes into the
                    // live history (not only the cloned Work)
                    // so the retry round carries it too, and
                    // the history shows what the model was
                    // told. Messages never enter JSONL.
                    live.messages.push(Message::User(CLOSING_NUDGE.to_string()));
                }
                // AO-4 (J5): a main loop reloads memory on
                // every model round, so instructions saved
                // mid-loop reach the next round. The prefix
                // is live.messages[0] exactly when
                // memory_loaded; a failed reload keeps the
                // stale prefix rather than blanking context
                // mid-loop (J6 fail-soft).
                if live.memory_active {
                    let fresh = crate::memory_context::load_loop_memory(
                        &app,
                        live.memory_session_id.as_deref(),
                    );
                    match (live.memory_loaded, fresh) {
                        (true, Some(ctx)) if !ctx.text.is_empty() => {
                            live.messages[0] = Message::User(ctx.text);
                        }
                        (true, Some(ctx)) if ctx.text.is_empty() => {
                            live.messages.remove(0);
                            live.memory_loaded = false;
                        }
                        (false, Some(ctx)) if !ctx.text.is_empty() => {
                            live.messages.insert(0, Message::User(ctx.text));
                            live.memory_loaded = true;
                        }
                        _ => {}
                    }
                }
                work = Work::Model {
                    messages: live.messages.clone(),
                    closing,
                };
                live.record.model_attempts += 1;
                limit = self.timeouts.model.min(Duration::from_millis(remaining));
            }
            live.record.status = LoopStatus::Running;
            live.active = Some((Instant::now(), limit));
            self.save(live)?;
        }
        // 独立任务拥有推进过程；HTTP 客户端断连不能遗失步骤结果或解锁状态。
        let engine = Arc::clone(self);
        let id = request.loop_id;
        tokio::spawn(async move { engine.run_work(app, id, work, limit).await })
            .await
            .map_err(|_| LoopError(500, "loop_worker_failed"))?
    }

    async fn run_work(
        self: Arc<Self>,
        app: AppState,
        id: String,
        work: Work,
        limit: Duration,
    ) -> Result<LoopView, LoopError> {
        let mut job = match &work {
            Work::Model { messages, .. } => {
                // ORC-4 (Q-R4-06): a research loop runs on
                // its per-loop model override (planner slot)
                // with the research SYSTEM + tool subset;
                // a main loop keeps the engine default.
                // The override falls back to the engine
                // model when unset (R4-J4); a loop with
                // neither cannot have started (start
                // returns 503), so the expect holds.
                // ST-4: the progress sink writes the round's
                // accumulated text into the loop's memory-only
                // `streaming_text`. A late drain (after the
                // round settled) finds a terminal status and
                // writes nothing, so no stale progress can
                // reappear on a finished loop.
                let engine = Arc::clone(&self);
                let (model, research, progress, cancel) = {
                    let state = self.state.lock().unwrap();
                    match state.loops.get(&id) {
                        Some(live) => (
                            live.model_override
                                .clone()
                                .or_else(|| self.model.clone())
                                .expect("configured model"),
                            live.record.kind == "research",
                            {
                                let engine = Arc::clone(&engine);
                                let loop_id = id.clone();
                                Arc::new(move |text: String| {
                                    let mut state = engine.state.lock().unwrap();
                                    if let Some(live) = state.loops.get_mut(&loop_id) {
                                        if !live.record.status.terminal() {
                                            live.streaming_text = Some(text);
                                        }
                                    }
                                }) as ProgressSink
                            },
                            live.stream_cancel.clone(),
                        ),
                        None => (
                            self.model.clone().expect("configured model"),
                            false,
                            Arc::new(|_| {}) as ProgressSink,
                            Arc::new(AtomicBool::new(false)),
                        ),
                    }
                };
                let messages = messages.clone();
                // E2-B §3.4 (snapshot gate): the model call for
                // this loop's Execution is denied by the rules
                // frozen in the Execution's snapshot at
                // creation, not by live policy. No frozen rules
                // resolve → the model falls back to its live
                // rules exactly as before.
                let frozen_rules =
                    crate::server::execution_for_loop(&app, &id).and_then(|execution_id| {
                        crate::server::frozen_network_rules_for_execution(&app, &execution_id)
                    });
                tokio::spawn(async move {
                    let reply = if research {
                        model
                            .complete_with_progress_research(
                                frozen_rules, messages, limit, progress, cancel,
                            )
                            .await
                    } else {
                        model
                            .complete_with_progress(
                                frozen_rules, messages, limit, progress, cancel,
                            )
                            .await
                    };
                    WorkResult::Model(reply)
                })
            }
            Work::Tool {
                tool,
                args,
                binding,
                approval_id,
                ..
            } => {
                let (tool, args, binding, approval_id) = (
                    tool.clone(),
                    args.clone(),
                    binding.clone(),
                    approval_id.clone(),
                );
                let tools = self.tools.clone();
                tokio::spawn(async move {
                    WorkResult::Tool(
                        app.execute_loop_tool(tool, args, approval_id, binding, tools)
                            .await,
                    )
                })
            }
        };
        match tokio::time::timeout(limit, &mut job).await {
            Ok(result) => self.complete_work(&id, &work, result.ok(), false),
            Err(_) => {
                let view = self.complete_work(&id, &work, None, true);
                let engine = Arc::clone(&self);
                tokio::spawn(async move {
                    let result = job.await.ok();
                    engine.archive_late(&id, &work, result);
                });
                view
            }
        }
    }

    fn complete_work(
        &self,
        id: &str,
        work: &Work,
        result: Option<WorkResult>,
        timeout: bool,
    ) -> Result<LoopView, LoopError> {
        let mut state = self.state.lock().unwrap();
        let live = state.loops.get_mut(id).unwrap();
        if let Some((start, limit)) = live.active.take() {
            live.record.used_ms = live
                .record
                .used_ms
                .saturating_add(millis(start.elapsed().min(limit)))
                .min(live.record.budget_ms);
        }
        // ST-4: a round's progress text lives only while
        // the round is in flight. Any settle — final,
        // calls, error, timeout, terminal — clears it;
        // the Final arm's `final_text` (or the Calls
        // arm's history entry) takes over from here.
        live.streaming_text = None;
        if live.record.status.terminal() {
            if timeout {
                // 到达等待截止不等于结果已到达；真正的迟到时间由归档任务记录。
                if let Work::Tool { index, .. } = work {
                    live.record.calls[*index].status = CallStatus::Unknown;
                    live.record.calls[*index].error = Some(ErrorCode::Unconfirmed);
                }
                live.update_unknown();
            } else {
                Self::record_late(live, work, result);
            }
            live.finish(live.record.status.clone(), live.record.error.clone());
            self.save(live)?;
            return Ok(live.view());
        }
        let exhausted = live.record.used_ms >= live.record.budget_ms;
        match work {
            Work::Model { closing, messages, .. } => {
                // AO-3 (Q-AO-12): per-run token estimate.
                // The loop never sees API usage data, so
                // the 100k/run cap is enforced on the AO-4
                // estimator over the input messages plus
                // the reply text, accumulated per model
                // round. The fail below is background-only;
                // foreground/research loops only accumulate.
                if let Some(WorkResult::Model(reply)) = &result {
                    let input = messages_estimate_text(messages);
                    let output = reply_estimate_text(reply);
                    live.record.estimated_tokens +=
                        crate::memory_context::estimate_tokens(&input)
                            + crate::memory_context::estimate_tokens(&output);
                }
                if exhausted {
                    live.finish(LoopStatus::Failed, Some(ErrorCode::BudgetExceeded));
                    if result.is_some() {
                        live.record.late_model_arrivals_ms.push(now());
                    }
                } else if live.record.background
                    && live.record.estimated_tokens > crate::wake_driver::WAKE_RUN_TOKEN_CAP
                {
                    // AO-3 (Q-AO-12): the run spent past its
                    // 100k estimate — stop it. The waiter maps
                    // Failed + BudgetExceeded + an over-cap
                    // estimate to the event-failed path plus
                    // its own Inbox row (wake-token-*).
                    live.finish(LoopStatus::Failed, Some(ErrorCode::BudgetExceeded));
                } else if timeout
                    || matches!(result, Some(WorkResult::Model(Err(ModelError::Timeout))))
                {
                    live.finish(LoopStatus::Failed, Some(ErrorCode::ModelTimeout));
                } else if let Some(WorkResult::Model(Ok(reply))) = result {
                    match reply {
                        ModelReply::Final(text) if !text.trim().is_empty() => {
                            live.record.final_digest = Some(digest(&text));
                            live.final_text = Some(text);
                            live.update_unknown();
                            if live.record.unknown_writes.is_empty() {
                                live.finish(LoopStatus::Completed, None);
                                if !live.record.unknown_reads.is_empty() {
                                    live.final_text.as_mut().unwrap().push_str(&format!(
                                        "\n未确认读取：{:?}",
                                        live.record.unknown_reads
                                    ));
                                }
                            } else {
                                live.finish(LoopStatus::NeedsReview, None);
                            }
                        }
                        ModelReply::Calls { proposals, content } if !proposals.is_empty() => {
                            live.messages.push(Message::AssistantCalls {
                                proposals: proposals.clone(),
                                content,
                            });
                            for proposal in proposals {
                                live.record.proposal_count += 1;
                                let normal = normalize(&proposal.tool, &proposal.args);
                                let error = if *closing
                                    || live.record.proposal_count > live.record.max_calls
                                {
                                    Some(ErrorCode::CapExceeded)
                                } else {
                                    normal.as_ref().err().cloned()
                                };
                                // ORC-4 (Q-R4-02): the research
                                // read-only hard gate. It sits
                                // here — after normalize(), before
                                // the call lands in `calls` — and
                                // does NOT touch normalize()'s own
                                // 14-item whitelist. A research
                                // proposal outside code.search /
                                // fs.read / git.read is recorded
                                // Failed + InvalidTool, never
                                // dispatched, never parked for
                                // approval (resume delivers a
                                // Failed call without dispatching).
                                // The real tool name stays on the
                                // record so S1 can name it.
                                let error = if live.record.kind == "research"
                                    && error.is_none()
                                    && !matches!(
                                        proposal.tool.as_str(),
                                        "code.search" | "fs.read" | "git.read"
                                    ) {
                                    Some(ErrorCode::InvalidTool)
                                } else {
                                    error
                                };
                                // AO-3 (Q-AO-09): the background
                                // read-only hard gate, same shape
                                // as the research gate above. A
                                // wake-run proposal outside the
                                // read + search whitelist is
                                // recorded Failed + InvalidTool,
                                // never dispatched, never parked
                                // for approval. The three denied
                                // tools are exactly the three
                                // that require approval
                                // (loop_tool_requires_approval),
                                // so a background loop can never
                                // park on AwaitingApproval.
                                let error = if live.record.background
                                    && error.is_none()
                                    && !crate::wake_driver::background_tool_allowed(
                                        proposal.tool.as_str(),
                                    ) {
                                    Some(ErrorCode::InvalidTool)
                                } else {
                                    error
                                };
                                // AO-6 (Q-AO6-03c/Q-AO6-04): the
                                // code-gate deny, same shape as
                                // the two gates above. A proposal
                                // that writes into the runtime
                                // library is recorded Failed +
                                // InvalidTool — it never enters
                                // the approval flow, so no
                                // approval, not even one the user
                                // grants on the spot, can ever
                                // authorize it (deny beats
                                // approval). The worker.run half
                                // of the gate needs no check here:
                                // normalize() already rejects any
                                // command outside the five
                                // allowlisted templates, so a
                                // git-push proposal never reaches
                                // this gate — it is Failed +
                                // InvalidArguments at normalize,
                                // and resolve_command() names it
                                // `remote_write_denied` for any
                                // non-loop path that reaches it.
                                let error = if error.is_none()
                                    && proposal.tool == "fs.write"
                                    && normal
                                        .as_ref()
                                        .ok()
                                        .and_then(|args| args.get("path"))
                                        .is_some_and(|path| {
                                            crate::operation_binding::is_runtime_library_path(path)
                                        }) {
                                    Some(ErrorCode::InvalidTool)
                                } else {
                                    error
                                };
                                let args = normal.ok();
                                let call_id = live.record.calls.len() + 1;
                                // 非法工具名不原样写盘，避免把模型任意文本带入审计。
                                // E2-D: this allowlist must track
                                // normalize()'s whitelist above —
                                // P3-A (git.read) and P3-C
                                // (worker.run) added tools to
                                // normalize but not here, so their
                                // loop proposals were recorded as
                                // "invalid_tool" and dispatched to
                                // the file fallthrough (which
                                // indexes args["path"] and panics
                                // for args without one). worker.wait
                                // joins them here.
                                let tool = if matches!(
                                    proposal.tool.as_str(),
                                    "fs.list" | "fs.read" | "fs.write" | "reminders.list" | "reminders.set_completed" | "email.threads" | "email.message" | "imessage.threads" | "contacts.search" | "location.current" | "code.search" | "git.read" | "worker.run" | "worker.wait" | "memory.read" | "context.search"
                                ) {
                                    proposal.tool.clone()
                                } else {
                                    "invalid_tool".into()
                                };
                                let hash = args
                                    .as_ref()
                                    .map(|a| args_digest(&proposal.tool, a))
                                    .unwrap_or_else(|| digest(&proposal.args.to_string()).sha256);
                                live.record.calls.push(CallRecord {
                                    call_id,
                                    tool,
                                    path: args.as_ref().and_then(|a| a.get("path").cloned()),
                                    args_sha256: hash,
                                    content_digest: args
                                        .as_ref()
                                        .and_then(|a| a.get("text").map(|t| digest(t))),
                                    status: if error.is_some() {
                                        CallStatus::Failed
                                    } else {
                                        CallStatus::Proposed
                                    },
                                    error,
                                    approval_id: None,
                                    binding: None,
                                    submitted: false,
                                    duplicate_of: None,
                                    result: None,
                                    late: None,
                                });
                                live.arguments.push(args);
                                live.results.push(None);
                            }
                            if *closing {
                                if !live.closing_retried {
                                    // ORC-4 R4-F3: one closing
                                    // retry. Do not finish: the
                                    // loop stays Running, the
                                    // driver delivers these
                                    // CapExceeded failures as tool
                                    // results (resume's failed-call
                                    // branch) and issues one more
                                    // closing model call. A second
                                    // closing-turn Calls reply
                                    // finishes as before.
                                    live.closing_retried = true;
                                } else {
                                    live.finish(LoopStatus::Failed, Some(ErrorCode::CapExceeded));
                                }
                            }
                        }
                        _ => live.finish(LoopStatus::Failed, Some(ErrorCode::ModelFailed)),
                    }
                } else {
                    live.finish(LoopStatus::Failed, Some(ErrorCode::ModelFailed));
                }
            }
            Work::Tool { index, .. } => {
                let outcome = match result {
                    Some(WorkResult::Tool(outcome)) => outcome,
                    _ => ToolOutcome::unknown(),
                };
                if exhausted {
                    live.record.calls[*index].status = CallStatus::Unknown;
                    live.record.calls[*index].error = Some(ErrorCode::Unconfirmed);
                    if !timeout {
                        live.record.calls[*index].late = Some(LateResult {
                            arrived_at_ms: now(),
                            result: ToolMessage::from_outcome(outcome).summary,
                        });
                    }
                    live.finish(LoopStatus::Failed, Some(ErrorCode::BudgetExceeded));
                } else {
                    live.deliver(*index, ToolMessage::from_outcome(outcome), None);
                }
            }
        }
        self.save(live)?;
        Ok(live.view())
    }

    fn record_late(live: &mut LiveLoop, work: &Work, result: Option<WorkResult>) {
        match work {
            Work::Model { .. } => live.record.late_model_arrivals_ms.push(now()),
            Work::Tool { index, .. } => {
                let outcome = match result {
                    Some(WorkResult::Tool(outcome)) => outcome,
                    _ => ToolOutcome::unknown(),
                };
                let summary = ToolMessage::from_outcome(outcome).summary;
                let call = &mut live.record.calls[*index];
                if call.status == CallStatus::Running {
                    call.status = summary.status.clone();
                    call.result = Some(summary.clone());
                }
                // 已经给模型的 unknown 不回写为成功；迟到结果另行归档。
                call.late = Some(LateResult {
                    arrived_at_ms: now(),
                    result: summary,
                });
                live.update_unknown();
            }
        }
    }

    fn archive_late(&self, id: &str, work: &Work, result: Option<WorkResult>) {
        let mut state = self.state.lock().unwrap();
        if let Some(live) = state.loops.get_mut(id) {
            Self::record_late(live, work, result);
            if live.record.status.terminal() {
                live.finish(live.record.status.clone(), live.record.error.clone());
            }
            if self.save(live).is_err() {
                eprintln!("warning: cannot persist late loop metadata");
            }
        }
    }
}

enum Work {
    Model {
        messages: Vec<Message>,
        closing: bool,
    },
    Tool {
        index: usize,
        tool: String,
        args: BTreeMap<String, String>,
        binding: Option<ApprovalBinding>,
        approval_id: Option<String>,
    },
}
enum WorkResult {
    Model(Result<ModelReply, ModelError>),
    Tool(ToolOutcome),
}
