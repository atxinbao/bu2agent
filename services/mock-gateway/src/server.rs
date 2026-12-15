//! Axum HTTP transport for the Mock Gateway.
//!
//! This module is additive only: it exposes the pure-logic rules
//! already defined in `lib.rs` (seed history, stream sequences
//! 1..=4, dedup, cancel, approval gate) over HTTP. It must not
//! change any of those rules. If a rule needs to change, change
//! `lib.rs` and its unit tests first, then re-check this module.
//!
//! 聊天：无 key 时 Mock 回显；配置 key 后（env DEEPSEEK_API_KEY 或 Keychain deepseek）调用 DeepSeek deepseek-flash，失败返回 502。
//!
//! File scope: every file path is relative to one root (default
//! `./mock-files`, overridable with MOCK_FILES_ROOT). Absolute
//! paths and `..` are rejected, so a request can never escape
//! the root by path construction. Symlink escape is NOT checked
//! in this Mock -- the real client must check canonical paths.
//!
//! The server binds to 127.0.0.1:3001 by default (see `main.rs`,
//! overridable with MOCK_GATEWAY_ADDR). It is a Mock, never a
//! production gateway, and must not be exposed beyond localhost.
//!
//! Approval persistence (stage 2): when MOCK_APPROVALS_PATH is set,
//! approval records are appended as JSONL (one object per line)
//! on every request and decision, and reloaded at startup, so a
//! restart keeps approved records usable. When unset, records
//! stay memory-only: that keeps unit tests and throwaway runs
//! isolated. Append/load failures are stderr warnings, never
//! fatal; the in-memory map stays authoritative for the run.

use std::collections::HashMap;
use std::path::{Component, Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use agent_desktop::approval::ApprovalStatus;
use axum::{
    Json, Router,
    http::{header, HeaderValue, Method, StatusCode},
    response::{IntoResponse, Response},
    routing::{delete, get, patch, post},
};
use tower_http::cors::{AllowOrigin, CorsLayer};
use serde::{Deserialize, Serialize};

use crate::approval_store::{append_record, load_records, next_id_number, ApprovalFileRecord};
use crate::routes_common::{bad_request, now_ms};
use crate::routes_files::FileEntryDto;
use crate::routes_chat::StreamState;
use crate::routes_connectors::{MockNote, MockMessage};
use crate::loop_engine::{
    loop_tool_requires_approval, ApprovalBinding, LoopEngine, LoopError, LoopModel,
    LoopTools, Timeouts, ToolOutcome, ErrorCode,
};
use crate::device_backend::{
    execute_set, resolve_unknown, ExecuteOutcome, FakeReminderBackend,
    Reminder, ReminderBackend, ResolveOutcome,
};
#[cfg(target_os = "macos")]
use crate::eventkit_backend::EventKitReminderBackend;
use crate::device_store::{
    append_action, load_actions, next_action_number, DeviceActionRecord,
};
use crate::task_store::{append_task, load_tasks, next_task_number, TaskFileRecord};
use crate::execution_store::{
    append_execution, load_executions, next_execution_number, ExecutionFileRecord,
};
use crate::effect_store::{
    append_effect, load_effects, next_effect_number, EffectFileRecord, NewEffect,
    Reconciliation,
};
use crate::sqlite_store::{self, StateBackend};
use rusqlite::Connection;
use crate::session_store::{load_sessions, next_session_number, SessionRecord};
use crate::connector_store::{
    load_connector_state, next_account_number, ConnectorAccount,
};
use crate::vault_store::{
    load_vault_state, next_ticket_number, CatalogEntry, CaptureTicket, CredentialSlot,
    CustomConnectorDef,
};
use crate::policy_store::{
    effective_policy, load_policy_state, ConnectorPolicy, EffectivePolicy, NetworkRule,
    PolicyDefaults, PolicyOverrides, ScopeRecord,
};
use crate::model_store::{load_model_state, StagedModel};
use crate::peer_store::{
    load_peer_state, Peer, PeerInboxMessage, PeerInvite, PeerRequest,
};
use crate::space_store::{load_space_state, Space};
use crate::feed_store::{load_feed_state, seed_feed_units, FeedUnit};
use crate::chat_store::{
    load_chat_state, DEFAULT_CHAT_THEME,
};
use crate::node_store::{
    load_nodes, next_node_number, Node,
};
use crate::binding_store::{
    append_binding, load_bindings, next_workspace_number, WorkspaceBinding,
};
use crate::project_store::{
    append_project, load_projects, next_project_number, Project,
};
use crate::location_store::{
    append_location, load_locations, next_location_number, Location, LOCATION_ACTIVE,
};
use crate::worktree_store::{
    append_worktree, load_worktrees, next_worktree_number, Worktree, WORKTREE_ACTIVE,
};
use crate::stream_store::{
    load_stream_state, next_poke_order, next_stream_number, next_subscription_number,
    StreamPoke, StreamSubscription, SxsSelection,
};
use crate::mail_source::{MailError, MailSource, UnavailableMailSource};
use crate::contacts_source::{ContactsSource, UnavailableContactsSource};
use crate::imessage_source::{IMessageError, IMessageSource, UnavailableIMessageSource};
use crate::notes_source::NotesSource;
use crate::calendar_backend::{default_calendar_backend, CalendarBackend};
use crate::voice_store::{load_voice_state, merged_custom_voices, CustomVoice};
use agent_desktop::credential_store::{CredentialStore, KeychainCredentialStore};
use crate::deepseek::{DeepSeekClient, DeepSeekConfig, DeepSeekCredentialBroker};
use crate::may_execute_tool;

// R0: `CommandSpec` moved verbatim to bu2-agent-runtime
// (`approval_store`); re-exported so `crate::server::CommandSpec`
// keeps working.
pub use crate::approval_store::CommandSpec;



#[derive(Clone)]
pub(crate) struct ApprovalState {
    pub(crate) tool: String,
    pub(crate) status: ApprovalStatus,
    pub(crate) binding: Option<ApprovalBinding>,
    pub(crate) consumed: bool,
    pub(crate) operation_digest: Option<String>,
    /// Phase 2 (Q4): device action id this approval was consumed
    /// for, set at first device use. Never set on loop-bound or
    /// digest-bound records.
    pub(crate) action_binding: Option<String>,
    /// P0-C (contract §5): the Effect this approval authorizes,
    /// set when the Effect is planned (loop proposal, device
    /// action creation, digest-bound approval request) or at
    /// first consume for approvals planned elsewhere (task
    /// execute). The binding is `effect_id + input_digest`:
    /// the gate checks both, never the execution device and
    /// never the action record alone. None for legacy approvals
    /// issued before P0-C, which keep their old gate.
    pub(crate) effect_binding: Option<String>,
    pub(crate) message: Option<String>,
    /// P3-C (§7): the resolved Worker command this approval
    /// authorizes. None for every other tool.
    pub(crate) command: Option<CommandSpec>,
    /// E2-A §2.7: the worker session that consumed this
    /// approval to create a run. None for old rows and for
    /// approvals never used to create a run.
    pub(crate) consumed_by_worker_session_id: Option<String>,
}

impl ApprovalState {
    /// Cross-module constructor: fields stay private to this
    /// module, so other modules build records through here.
    /// (A struct literal with any private field fails E0451
    /// outside this module, even when every field is given.)
    pub(crate) fn new(
        tool: String,
        status: ApprovalStatus,
        binding: Option<ApprovalBinding>,
        consumed: bool,
        operation_digest: Option<String>,
    ) -> Self {
        ApprovalState { tool, status, binding, consumed, operation_digest, action_binding: None, effect_binding: None, message: None, command: None, consumed_by_worker_session_id: None }
    }

    pub(crate) fn is_bound(&self) -> bool {
        self.binding.is_some() || self.operation_digest.is_some() || self.effect_binding.is_some()
    }
}


// R0: split into submodules under `server/`; every item
// is re-exported below, so `crate::server::<item>` paths keep working.
pub mod state;
pub mod state_loop;
pub mod state_drive;
pub mod state_config;
pub mod approvals;
pub mod policy;
pub mod effects;
pub mod patches;
pub mod executions;
pub mod worker_runs;
pub mod router;
pub mod serve;

pub use self::state::*;
pub(crate) use self::approvals::*;
pub use self::policy::*;
pub(crate) use self::effects::*;
pub use self::patches::*;
pub(crate) use self::executions::*;
pub(crate) use self::worker_runs::*;
pub use self::router::*;
pub use self::serve::*;
