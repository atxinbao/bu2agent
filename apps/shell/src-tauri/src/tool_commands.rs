//! Tauri commands for the file, agent, connector, task, and device views.
//!
//! Same pattern as gateway_commands.rs: each command builds its
//! Rust client per call against the localhost Mock Gateway, and
//! errors report only the UnifiedError code plus its redacted
//! detail, never a response body. DTOs are `pub` on purpose:
//! the command macro generates wrappers that reference them from
//! outside this module, so a private DTO fails the build (that
//! exact error was caught by the first Mac build of the chat
//! commands and is not repeated here).
//!
//! Approval errors from the agent loop use one marker string,
//! `approval_pending:<tool_call_id>`, so the TS invoke clients
//! can turn it back into ApprovalPendingError. The views
//! confirm before they call, so they normally pass "approve"
//! and never see this marker; it exists for parity with the
//! HTTP clients, which throw ApprovalPendingError on "ask".
//!
//! Commitments confirm refusals use the same device, one
//! marker string, `commitments_error:<status>:<error_code>:<approval_id>`
//! (empty segments when the gateway names no code or approval),
//! so the TS invoke client can throw the same CommitmentsError
//! the HTTP client throws for a 409 `approval_rejected` /
//! `edge_not_candidate` or a 404 `edge_not_found`.

use std::collections::HashMap;

use serde::Serialize;

use agent_desktop::agent_client::{AgentClient, AgentError, ToolDecision, ToolResult};
use agent_desktop::connector_client::{
    ConnectorAccount, ConnectorClient, ConnectorConnectInfo, ConnectorInfo, MockMessage, MockNote,
};
use agent_desktop::credential_vault_client::{
    CaptureTicketView, CatalogEntryView, CredentialSlotView, CredentialVaultClient, CustomConnectorView,
};
use agent_desktop::permission_policy_client::{
    ConnectorPolicyView, EffectivePolicyView, HitlView, NetworkRuleView, PermissionPolicyClient,
    PolicyDefaultsView, PolicyInventoryView, PolicyView, RevokeView, ScopeView, SwitchView,
};
use agent_desktop::model_client::{ModelClient, ModelView};
use agent_desktop::config_client::{ConfigClient, ConfigView};
use agent_desktop::peer_client::{Peer, PeerClient, PeerInboxMessage, PeerInvite, PeerRequest, PeerStatus};
use agent_desktop::space_client::{Space, SpaceClient, SpaceItem};
use agent_desktop::goals_client::{Goal, GoalClient};
use agent_desktop::sources_client::{Source, SourceClient};
use agent_desktop::memories_client::{Memory, MemoryClient, MemoryScope, MemorySource};
use agent_desktop::feed_client::{FeedClient, FeedSeenResult, FeedStatus, FeedUnit};
use agent_desktop::chat_records_client::{
    ChatRecordsClient, ChatThemes, ChatTurnView, HistoryWindow, SearchMatch, SeenResult,
    UnreadCount,
};
use agent_desktop::node_client::{Node, NodeClient};
use agent_desktop::engineering_client::{
    EngineeringClient, Location, Patch, PatchApplyResult, PatchDetail, Project, WorkerRun,
    Worktree, WorkspaceBinding,
};
use tauri::AppHandle;
use tauri_plugin_dialog::DialogExt;
use agent_desktop::stream_client::{
    StreamCancelResult, StreamClient, StreamEvents, StreamOpen, StreamPoke, StreamSubscription,
    SxsSelection,
};
use agent_desktop::email_client::{
    EmailClient, MailDeleteResponse, MailMessageRow, MailSyncResult, MailboxCreate,
    MailboxCreateInput, MailboxInfo, MailboxRow, MailboxSetup, MessageView, OwnerCandidate,
    OwnerChallengeCreate, OwnerChallengeCreateInput, OwnerChallengeVerify,
    OwnerChallengeVerifyInput, SendMailInput, SentMessageRow, ThreadView,
};
use agent_desktop::imessage_client::{IMessageClient, IMessageSyncResult, IMessageThreadRow, SendIMessageInput, SentIMessageRow};
use agent_desktop::contacts_client::{
    ContactRow, ContactsClient, ContactsSyncResult, CreateContactInput, DeleteContactInput,
    UpdateContactInput,
};
use agent_desktop::location_client::{DeviceLocationRow, LocationClient, ShellFixInput};
use agent_desktop::calendar_client::{
    CalendarClient, CalendarEvent, CreateCalendarEventInput, CreatedCalendarEventRow,
};
use agent_desktop::search_client::{SearchClient, SearchEnvelope, SearchParams};
use agent_desktop::commitments_client::{
    CommitmentsClient, CommitmentsEnvelope, ConfirmError, ConfirmResult, ListCommitmentsParams,
};
use agent_desktop::mcp_client::{McpClient, McpSummary};
use agent_desktop::entities_client::{EntitiesClient, EntitiesEnvelope, ListEntitiesParams};
use agent_desktop::notes_client::{
    AppendNoteInput, CreateNoteInput, NoteDeleteResponse, NoteRow, NoteSyncResult, NotesClient,
};
use agent_desktop::voice_client::{
    ActiveVoice, CatalogFilters, CatalogVoice, CustomVoice, OnboardingReset, PipelineProfile,
    PipelineSelection, VoiceClient,
};
use agent_desktop::device_client::{DeviceActionRecord, DeviceClient, DeviceReminder};
use agent_desktop::task_client::{TaskClient, TaskExecuteBinding, TaskRecord};
use agent_desktop::plan_client::{
    PlanClient, PlanDraftInput, PlanRecord, PlanReplanIfInput, PlanStepInput,
};
use agent_desktop::swarm_client::{SwarmClient, SwarmCreateInput, SwarmFanoutInput, SwarmView};
use agent_desktop::timers_client::{TimerClient, TimerCreateInput, TimerView};
use agent_desktop::file_gateway_client::{FileGatewayClient, GatewayFileEntry, GatewayFileStat, GatewayBatchReadItem, GatewayBatchReadResult, GatewayBatchStatResult, GatewaySearchResult, GatewayThumbnail, GatewayLibraryResult};
use agent_desktop::{ErrorCode, UnifiedError, UserAction};

fn err_string(error: &UnifiedError) -> String {
    format!("{:?}: {}", error.code, error.redacted_detail)
}

fn agent_err_string(error: AgentError) -> String {
    match error {
        AgentError::Unified(inner) => err_string(&inner),
        AgentError::ApprovalPending { tool_call_id } => {
            format!("approval_pending:{tool_call_id}")
        }
    }
}

fn parse_decision(decision: &str) -> Result<ToolDecision, String> {
    match decision {
        "ask" => Ok(ToolDecision::Ask),
        "approve" => Ok(ToolDecision::Approve),
        "reject" => Ok(ToolDecision::Reject),
        other => Err(format!("unknown tool decision: {other}")),
    }
}

fn denied(detail: &str) -> UnifiedError {
    UnifiedError {
        code: ErrorCode::PermissionDenied,
        capability: Some("tools".to_string()),
        retryable: false,
        user_action: UserAction::RequestApproval,
        redacted_detail: detail.to_string(),
    }
}

#[derive(Debug, Serialize)]
pub struct ApprovalRequestOut {
    pub tool_call_id: Option<String>,
    pub requires_approval: bool,
    pub status: String,
}

#[derive(Debug, Serialize)]
pub struct ToolResultOut {
    pub tool: String,
    pub result: serde_json::Value,
}

impl From<ToolResult> for ToolResultOut {
    fn from(value: ToolResult) -> Self {
        ToolResultOut { tool: value.tool, result: value.result }
    }
}

fn file_client() -> Result<FileGatewayClient, String> {
    FileGatewayClient::new(&crate::gateway_endpoint::base_url()).map_err(|e| err_string(&e))
}

fn agent_client() -> Result<AgentClient, String> {
    AgentClient::new(&crate::gateway_endpoint::base_url()).map_err(|e| err_string(&e))
}

fn connector_client() -> Result<ConnectorClient, String> {
    ConnectorClient::new(&crate::gateway_endpoint::base_url()).map_err(|e| err_string(&e))
}

fn vault_client() -> Result<CredentialVaultClient, String> {
    CredentialVaultClient::new(&crate::gateway_endpoint::base_url()).map_err(|e| err_string(&e))
}

// --- Files (Phase 2 file gateway) ---

#[tauri::command]
pub fn file_list(path: String) -> Result<Vec<GatewayFileEntry>, String> {
    file_client()?.list(&path).map_err(|e| err_string(&e))
}

#[tauri::command]
pub fn file_stat(path: String) -> Result<GatewayFileStat, String> {
    file_client()?.stat(&path).map_err(|e| err_string(&e))
}

#[tauri::command(rename_all = "snake_case")]
pub fn file_read_text(
    path: String,
    chunk_len: u64,
    max_total: u64,
) -> Result<String, String> {
    let bytes = file_client()?
        .read_all_chunked(&path, chunk_len, max_total)
        .map_err(|e| err_string(&e))?;
    Ok(String::from_utf8_lossy(&bytes).into_owned())
}

#[tauri::command]
pub fn file_write(
    path: String,
    text: String,
    approved: bool,
    append: bool,
) -> Result<u64, String> {
    if !approved {
        return Err(err_string(&denied("file write requires approval")));
    }
    file_client()?
        .write(&path, text.as_bytes(), true, append)
        .map_err(|e| err_string(&e))
}

#[tauri::command]
pub fn file_delete(path: String, approved: bool) -> Result<(), String> {
    if !approved {
        return Err(err_string(&denied("file delete requires approval")));
    }
    file_client()?.delete(&path, true).map_err(|e| err_string(&e))
}

#[tauri::command(rename_all = "snake_case")]
pub fn file_rename(from_path: String, to_path: String, approved: bool) -> Result<(), String> {
    if !approved {
        return Err(err_string(&denied("file rename requires approval")));
    }
    file_client()?.rename(&from_path, &to_path, true).map_err(|e| err_string(&e))
}

#[tauri::command]
pub fn file_mkdir(path: String, approved: bool) -> Result<(), String> {
    if !approved {
        return Err(err_string(&denied("file mkdir requires approval")));
    }
    file_client()?.mkdir(&path, true).map_err(|e| err_string(&e))
}

#[tauri::command]
pub fn file_reads(items: Vec<GatewayBatchReadItem>) -> Result<Vec<GatewayBatchReadResult>, String> { file_client()?.reads(&items).map_err(|e| err_string(&e)) }

#[tauri::command]
pub fn file_stats(paths: Vec<String>) -> Result<Vec<GatewayBatchStatResult>, String> { file_client()?.stats(&paths).map_err(|e| err_string(&e)) }

#[tauri::command(rename_all = "snake_case")]
pub fn file_search(query: String, start_path: String) -> Result<GatewaySearchResult, String> { file_client()?.search(&query, &start_path).map_err(|e| err_string(&e)) }

#[tauri::command(rename_all = "snake_case")]
pub async fn file_subscribe(path: String, cursor: Option<String>, wait_ms: u64) -> Result<serde_json::Value, String> {
    // 长轮询必须放到阻塞线程，不能占住 Tauri 异步运行时；否则切换 Files/工作台时其它 invoke 会排队。
    tauri::async_runtime::spawn_blocking(move || {
        file_client()?.subscribe(&path, cursor.as_deref(), wait_ms).map_err(|e| err_string(&e))
    }).await.map_err(|e| format!("file subscribe task failed: {e}"))?
}

#[tauri::command(rename_all = "snake_case")]
pub fn file_thumbnail(path: String, width: u32) -> Result<GatewayThumbnail, String> { file_client()?.thumbnail(&path, width).map_err(|e| err_string(&e)) }

#[tauri::command(rename_all = "snake_case")]
pub fn file_export(from_path: String, to_path: String, approved: bool) -> Result<u64, String> { file_client()?.export(&from_path, &to_path, approved).map_err(|e| err_string(&e)) }

#[tauri::command]
pub fn file_library(kinds: Option<Vec<String>>, limit: Option<usize>) -> Result<GatewayLibraryResult, String> { file_client()?.library(&kinds.unwrap_or_default(), limit.unwrap_or(200)).map_err(|e| err_string(&e)) }

// --- Agent tools (Phase 3 approval loop) ---

/// `args` carries the exact operation for file tools (fs.write:
/// path + text, fs.delete: path) so the Rust client can request
/// a bound approval; other tools ignore it. Absent args for a
/// file tool is a client-side error, not a tool-only request.
#[tauri::command(rename_all = "snake_case")]
pub fn agent_request_approval(
    tool: String,
    args: Option<HashMap<String, String>>,
) -> Result<ApprovalRequestOut, String> {
    let request = agent_client()?
        .request_approval_for(&tool, args.as_ref())
        .map_err(agent_err_string)?;
    Ok(ApprovalRequestOut {
        tool_call_id: request.tool_call_id,
        requires_approval: request.requires_approval,
        status: request.status,
    })
}

#[tauri::command(rename_all = "snake_case")]
pub fn agent_decide_approval(
    tool_call_id: String,
    decision: String,
) -> Result<(), String> {
    let decision = parse_decision(&decision)?;
    if decision == ToolDecision::Ask {
        return Err("ask is not a decision".to_string());
    }
    agent_client()?
        .decide_approval(&tool_call_id, decision)
        .map_err(agent_err_string)
}

#[tauri::command(rename_all = "snake_case")]
pub fn agent_call_tool(
    tool: String,
    args: HashMap<String, String>,
    tool_call_id: Option<String>,
) -> Result<ToolResultOut, String> {
    let result = agent_client()?
        .call_tool(&tool, &args, tool_call_id.as_deref())
        .map_err(agent_err_string)?;
    Ok(result.into())
}

#[tauri::command]
pub fn agent_run_tool(
    tool: String,
    args: HashMap<String, String>,
    decision: String,
) -> Result<ToolResultOut, String> {
    let decision = parse_decision(&decision)?;
    let result = agent_client()?
        .run_tool(&tool, &args, decision)
        .map_err(agent_err_string)?;
    Ok(result.into())
}

// --- Connectors (Phase 4 Mock connectors) ---

#[tauri::command]
pub fn connector_notes_list() -> Result<Vec<MockNote>, String> {
    connector_client()?.notes_list().map_err(agent_err_string)
}

#[tauri::command]
pub fn connector_mail_list() -> Result<Vec<MockMessage>, String> {
    connector_client()?.mail_list().map_err(agent_err_string)
}

#[tauri::command]
pub fn connector_notes_create(
    title: String,
    body: String,
    decision: String,
) -> Result<MockNote, String> {
    let decision = parse_decision(&decision)?;
    connector_client()?
        .notes_create(&title, &body, decision)
        .map_err(agent_err_string)
}

#[tauri::command]
pub fn connector_mail_send(
    to: String,
    subject: String,
    body: String,
    decision: String,
) -> Result<MockMessage, String> {
    let decision = parse_decision(&decision)?;
    connector_client()?
        .mail_send(&to, &subject, &body, decision)
        .map_err(agent_err_string)
}

// --- Connector registry (Task 9) ---

#[tauri::command]
pub fn connector_list() -> Result<Vec<ConnectorInfo>, String> {
    connector_client()?.registry_list().map_err(agent_err_string)
}

#[tauri::command]
pub fn connector_get(id: String) -> Result<ConnectorInfo, String> {
    connector_client()?.registry_get(&id).map_err(agent_err_string)
}

#[tauri::command]
pub fn connector_accounts(id: String) -> Result<Vec<ConnectorAccount>, String> {
    connector_client()?.accounts(&id).map_err(agent_err_string)
}

#[tauri::command(rename_all = "snake_case")]
pub fn connector_account_link(id: String, display_name: Option<String>) -> Result<ConnectorAccount, String> {
    connector_client()?.link_account(&id, display_name.as_deref()).map_err(agent_err_string)
}

#[tauri::command(rename_all = "snake_case")]
pub fn connector_account_unlink(id: String, account_id: String) -> Result<ConnectorAccount, String> {
    connector_client()?.unlink_account(&id, &account_id).map_err(agent_err_string)
}

#[tauri::command]
pub fn connector_connect_info(id: String) -> Result<ConnectorConnectInfo, String> {
    connector_client()?.connect_info(&id).map_err(agent_err_string)
}

#[tauri::command]
pub fn connector_connect(id: String) -> Result<ConnectorInfo, String> {
    connector_client()?.connect(&id).map_err(agent_err_string)
}

#[tauri::command]
pub fn connector_disconnect(id: String) -> Result<ConnectorInfo, String> {
    connector_client()?.disconnect(&id).map_err(agent_err_string)
}

// --- Vault: credentials, catalog, custom connectors (Task 10) ---
//
// Every command carries rename_all = "snake_case": the Task 9
// link/unlink failure was exactly these two attributes missing
// while the frontend sent snake_case keys.

#[tauri::command(rename_all = "snake_case")]
pub fn vault_credentials_list() -> Result<Vec<CredentialSlotView>, String> {
    vault_client()?.list_credentials().map_err(agent_err_string)
}

#[tauri::command(rename_all = "snake_case")]
pub fn vault_credential_register(
    handle: String,
    secret: String,
    provider: Option<String>,
) -> Result<CredentialSlotView, String> {
    vault_client()?.register_credential(&handle, &secret, provider.as_deref()).map_err(agent_err_string)
}

#[tauri::command(rename_all = "snake_case")]
pub fn vault_credential_delete(handle: String) -> Result<CredentialSlotView, String> {
    vault_client()?.delete_credential(&handle).map_err(agent_err_string)
}

#[tauri::command(rename_all = "snake_case")]
pub fn vault_credential_capture(handle: String, secret: String) -> Result<CredentialSlotView, String> {
    vault_client()?.capture(&handle, &secret).map_err(agent_err_string)
}

#[tauri::command(rename_all = "snake_case")]
pub fn vault_capture_request(provider: String, handle: String) -> Result<CaptureTicketView, String> {
    vault_client()?.capture_request(&provider, &handle).map_err(agent_err_string)
}

#[tauri::command(rename_all = "snake_case")]
pub fn vault_capture_fulfill(ticket_id: String, secret: String) -> Result<CredentialSlotView, String> {
    vault_client()?.capture_fulfill(&ticket_id, &secret).map_err(agent_err_string)
}

#[tauri::command(rename_all = "snake_case")]
pub fn vault_catalog_list() -> Result<Vec<CatalogEntryView>, String> {
    vault_client()?.catalog_list().map_err(agent_err_string)
}

#[tauri::command(rename_all = "snake_case")]
pub fn vault_catalog_details(id: String) -> Result<CatalogEntryView, String> {
    vault_client()?.catalog_details(&id).map_err(agent_err_string)
}

#[tauri::command(rename_all = "snake_case")]
pub fn vault_catalog_update(
    id: String,
    display_name: Option<String>,
    description: Option<String>,
) -> Result<CatalogEntryView, String> {
    vault_client()?.catalog_update(&id, display_name.as_deref(), description.as_deref()).map_err(agent_err_string)
}

#[tauri::command(rename_all = "snake_case")]
pub fn vault_catalog_delete(id: String) -> Result<CatalogEntryView, String> {
    vault_client()?.catalog_delete(&id).map_err(agent_err_string)
}

#[tauri::command(rename_all = "snake_case")]
pub fn vault_custom_register(
    id: String,
    display_name: String,
    description: Option<String>,
) -> Result<CustomConnectorView, String> {
    vault_client()?.custom_register(&id, &display_name, description.as_deref()).map_err(agent_err_string)
}

#[tauri::command(rename_all = "snake_case")]
pub fn vault_custom_list() -> Result<Vec<CustomConnectorView>, String> {
    vault_client()?.custom_list().map_err(agent_err_string)
}

#[tauri::command(rename_all = "snake_case")]
pub fn vault_custom_delete(id: String) -> Result<CustomConnectorView, String> {
    vault_client()?.custom_delete(&id).map_err(agent_err_string)
}

// --- Permissions policy (Task 11) ---
//
// Every command carries rename_all = "snake_case": the Task 9
// link/unlink failure was exactly these attributes missing
// while the frontend sent snake_case keys. Policy calls carry
// no approval loop (same decision as the Task 9/10 registry
// and vault calls); the gateway stores policy data only.

fn policy_client() -> Result<PermissionPolicyClient, String> {
    PermissionPolicyClient::new(&crate::gateway_endpoint::base_url()).map_err(|e| err_string(&e))
}

#[tauri::command(rename_all = "snake_case")]
pub fn policy_get() -> Result<PolicyView, String> {
    policy_client()?.get_policy().map_err(agent_err_string)
}

#[tauri::command(rename_all = "snake_case")]
pub fn policy_active_get() -> Result<EffectivePolicyView, String> {
    policy_client()?.get_active().map_err(agent_err_string)
}

#[tauri::command(rename_all = "snake_case")]
pub fn policy_active_update(
    hitl_enabled: Option<bool>,
    mitm_enabled: Option<bool>,
    tproxy_enabled: Option<bool>,
    sni_rejection_enabled: Option<bool>,
    hitl_snoozed_until_ms: Option<Option<u64>>,
) -> Result<EffectivePolicyView, String> {
    policy_client()?
        .update_active(
            hitl_enabled,
            mitm_enabled,
            tproxy_enabled,
            sni_rejection_enabled,
            hitl_snoozed_until_ms,
        )
        .map_err(agent_err_string)
}

#[tauri::command(rename_all = "snake_case")]
pub fn policy_connector_update(
    connector: String,
    allowed: bool,
) -> Result<ConnectorPolicyView, String> {
    policy_client()?.update_connector(&connector, allowed).map_err(agent_err_string)
}

#[tauri::command(rename_all = "snake_case")]
pub fn policy_connector_reset(connector: String) -> Result<ConnectorPolicyView, String> {
    policy_client()?.reset_connector(&connector).map_err(agent_err_string)
}

#[tauri::command(rename_all = "snake_case")]
pub fn policy_hitl_update(
    enabled: Option<bool>,
    snoozed_until_ms: Option<Option<u64>>,
) -> Result<HitlView, String> {
    policy_client()?.update_hitl(enabled, snoozed_until_ms).map_err(agent_err_string)
}

#[tauri::command(rename_all = "snake_case")]
pub fn policy_hitl_snooze_delete() -> Result<HitlView, String> {
    policy_client()?.delete_hitl_snooze().map_err(agent_err_string)
}

#[tauri::command(rename_all = "snake_case")]
pub fn policy_mitm_update(enabled: bool) -> Result<SwitchView, String> {
    policy_client()?.update_mitm(enabled).map_err(agent_err_string)
}

#[tauri::command(rename_all = "snake_case")]
pub fn policy_tproxy_update(enabled: bool) -> Result<SwitchView, String> {
    policy_client()?.update_tproxy(enabled).map_err(agent_err_string)
}

#[tauri::command(rename_all = "snake_case")]
pub fn policy_sni_rejection_update(enabled: bool) -> Result<SwitchView, String> {
    policy_client()?.update_sni_rejection(enabled).map_err(agent_err_string)
}

#[tauri::command(rename_all = "snake_case")]
pub fn policy_network_rules_update(rules: Vec<NetworkRuleView>) -> Result<Vec<NetworkRuleView>, String> {
    policy_client()?.update_network_rules(rules).map_err(agent_err_string)
}

#[tauri::command(rename_all = "snake_case")]
pub fn policy_reset() -> Result<PolicyView, String> {
    policy_client()?.reset_policy().map_err(agent_err_string)
}

#[tauri::command(rename_all = "snake_case")]
pub fn policy_revoke(
    scope_type: Option<String>,
    scope_id: Option<String>,
) -> Result<RevokeView, String> {
    policy_client()?.revoke(scope_type.as_deref(), scope_id.as_deref()).map_err(agent_err_string)
}

#[tauri::command(rename_all = "snake_case")]
pub fn policy_scope_get(scope_type: String, scope_id: String) -> Result<ScopeView, String> {
    policy_client()?.get_scope(&scope_type, &scope_id).map_err(agent_err_string)
}

#[tauri::command(rename_all = "snake_case")]
pub fn policy_scope_update(
    scope_type: String,
    scope_id: String,
    granted: Option<bool>,
) -> Result<ScopeView, String> {
    policy_client()?.update_scope(&scope_type, &scope_id, granted).map_err(agent_err_string)
}

#[tauri::command(rename_all = "snake_case")]
pub fn policy_inventory() -> Result<PolicyInventoryView, String> {
    policy_client()?.get_inventory().map_err(agent_err_string)
}

#[tauri::command(rename_all = "snake_case")]
pub fn policy_settings_get() -> Result<PolicyDefaultsView, String> {
    policy_client()?.get_settings().map_err(agent_err_string)
}

#[tauri::command(rename_all = "snake_case")]
pub fn policy_settings_update(
    hitl_enabled: Option<bool>,
    mitm_enabled: Option<bool>,
    tproxy_enabled: Option<bool>,
    sni_rejection_enabled: Option<bool>,
) -> Result<PolicyDefaultsView, String> {
    policy_client()?
        .update_settings(hitl_enabled, mitm_enabled, tproxy_enabled, sni_rejection_enabled)
        .map_err(agent_err_string)
}

#[tauri::command(rename_all = "snake_case")]
pub fn policy_connector_permissions(connector: String) -> Result<ConnectorPolicyView, String> {
    policy_client()?.connector_permissions(&connector).map_err(agent_err_string)
}

// --- Model surface (Task 12) ---
//
// Every command carries rename_all = "snake_case" (Task 9
// lesson). Model calls carry no approval loop (same decision
// as the Task 9/10/11 metadata calls). POST stages a
// selection that takes effect only after a gateway restart;
// the running client is never rebuilt here, and no key is
// ever accepted or returned on this surface.

fn model_client() -> Result<ModelClient, String> {
    ModelClient::new(&crate::gateway_endpoint::base_url()).map_err(|e| err_string(&e))
}

#[tauri::command(rename_all = "snake_case")]
pub fn model_get() -> Result<ModelView, String> {
    model_client()?.get_model().map_err(agent_err_string)
}

#[tauri::command(rename_all = "snake_case")]
pub fn model_set(
    model: Option<String>,
    base_url: Option<String>,
    planner_model: Option<String>,
    executor_model: Option<String>,
) -> Result<ModelView, String> {
    model_client()?
        .set_model(
            model.as_deref(),
            base_url.as_deref(),
            planner_model.as_deref(),
            executor_model.as_deref(),
        )
        .map_err(agent_err_string)
}

// --- Config surface (Task 14, GET only) ---
//
// No config_set command exists on purpose: the gateway
// has no runtime-mutable self-owned config to write.

fn config_client() -> Result<ConfigClient, String> {
    ConfigClient::new(&crate::gateway_endpoint::base_url()).map_err(|e| err_string(&e))
}

#[tauri::command(rename_all = "snake_case")]
pub fn config_get() -> Result<ConfigView, String> {
    config_client()?.get_config().map_err(agent_err_string)
}

// --- Peers surface (Task 15, record subset) ---
//
// All commands carry rename_all = "snake_case" (Task 9
// lesson): the invoke client sends snake_case params.

fn peer_client() -> Result<PeerClient, String> {
    PeerClient::new(&crate::gateway_endpoint::base_url()).map_err(|e| err_string(&e))
}

#[tauri::command(rename_all = "snake_case")]
pub fn peer_list() -> Result<Vec<Peer>, String> {
    peer_client()?.list_peers().map_err(agent_err_string)
}

#[tauri::command(rename_all = "snake_case")]
pub fn peer_get(muse_id: String) -> Result<Peer, String> {
    peer_client()?.get_peer(&muse_id).map_err(agent_err_string)
}

#[tauri::command(rename_all = "snake_case")]
pub fn peer_update(
    muse_id: String,
    display_name: Option<String>,
    status: Option<String>,
) -> Result<Peer, String> {
    peer_client()?.update_peer(&muse_id, display_name.as_deref(), status.as_deref()).map_err(agent_err_string)
}

#[tauri::command(rename_all = "snake_case")]
pub fn peer_disconnect(muse_id: String) -> Result<Peer, String> {
    peer_client()?.disconnect_peer(&muse_id).map_err(agent_err_string)
}

#[tauri::command(rename_all = "snake_case")]
pub fn peer_invites_list() -> Result<Vec<PeerInvite>, String> {
    peer_client()?.list_invites().map_err(agent_err_string)
}

#[tauri::command(rename_all = "snake_case")]
pub fn peer_invite_create(muse_id: String, display_name: String) -> Result<PeerInvite, String> {
    peer_client()?.create_invite(&muse_id, &display_name).map_err(agent_err_string)
}

#[tauri::command(rename_all = "snake_case")]
pub fn peer_invite_accept(invite_id: String) -> Result<PeerInvite, String> {
    peer_client()?.accept_invite(&invite_id).map_err(agent_err_string)
}

#[tauri::command(rename_all = "snake_case")]
pub fn peer_invite_open(invite_id: String) -> Result<PeerInvite, String> {
    peer_client()?.open_invite(&invite_id).map_err(agent_err_string)
}

#[tauri::command(rename_all = "snake_case")]
pub fn peer_invite_revoke(invite_id: String) -> Result<PeerInvite, String> {
    peer_client()?.revoke_invite(&invite_id).map_err(agent_err_string)
}

#[tauri::command(rename_all = "snake_case")]
pub fn peer_inbox_list() -> Result<Vec<PeerInboxMessage>, String> {
    peer_client()?.list_inbox().map_err(agent_err_string)
}

#[tauri::command(rename_all = "snake_case")]
pub fn peer_inbox_deliver(from_muse_id: String, text: String) -> Result<PeerInboxMessage, String> {
    peer_client()?.deliver_inbox(&from_muse_id, &text).map_err(agent_err_string)
}

#[tauri::command(rename_all = "snake_case")]
pub fn peer_inbox_decline(message_id: String) -> Result<PeerInboxMessage, String> {
    peer_client()?.decline_inbox(&message_id).map_err(agent_err_string)
}

#[tauri::command(rename_all = "snake_case")]
pub fn peer_requests_list() -> Result<Vec<PeerRequest>, String> {
    peer_client()?.list_requests().map_err(agent_err_string)
}

#[tauri::command(rename_all = "snake_case")]
pub fn peer_status() -> Result<PeerStatus, String> {
    peer_client()?.get_status().map_err(agent_err_string)
}

// --- Spaces surface (Task 16, v2 record subset) ---
//
// All commands carry rename_all = "snake_case" (Task 9
// lesson): the invoke client sends snake_case params.

fn space_client() -> Result<SpaceClient, String> {
    SpaceClient::new(&crate::gateway_endpoint::base_url()).map_err(|e| err_string(&e))
}

#[tauri::command(rename_all = "snake_case")]
pub fn space_list() -> Result<Vec<Space>, String> {
    space_client()?.list_spaces().map_err(agent_err_string)
}

#[tauri::command(rename_all = "snake_case")]
pub fn space_save(
    slug: String,
    title: Option<String>,
    items: Vec<SpaceItem>,
) -> Result<Space, String> {
    space_client()?.save_space(&slug, title.as_deref(), &items).map_err(agent_err_string)
}

#[tauri::command(rename_all = "snake_case")]
pub fn space_delete(slug: String) -> Result<Space, String> {
    space_client()?.delete_space(&slug).map_err(agent_err_string)
}

// --- Goals surface (D1-1, minimal list/detail) ---
//
// All commands carry rename_all = "snake_case" (Task 9
// lesson): the invoke client sends snake_case params.

fn goal_client() -> Result<GoalClient, String> {
    GoalClient::new(&crate::gateway_endpoint::base_url()).map_err(|e| err_string(&e))
}

#[tauri::command(rename_all = "snake_case")]
pub fn goal_list() -> Result<Vec<Goal>, String> {
    goal_client()?.list_goals().map_err(agent_err_string)
}

#[tauri::command(rename_all = "snake_case")]
pub fn goal_get(goal_id: String) -> Result<Goal, String> {
    goal_client()?.get_goal(&goal_id).map_err(agent_err_string)
}

#[tauri::command(rename_all = "snake_case")]
pub fn goal_create(title: String, description: Option<String>) -> Result<Goal, String> {
    goal_client()?
        .create_goal(&title, description.as_deref())
        .map_err(agent_err_string)
}

#[tauri::command(rename_all = "snake_case")]
pub fn goal_archive(goal_id: String) -> Result<Goal, String> {
    goal_client()?.archive_goal(&goal_id).map_err(agent_err_string)
}

// --- Sources surface (D1-4, minimal list/detail/disconnect) ---
//
// All commands carry rename_all = "snake_case" (Task 9
// lesson): the invoke client sends snake_case params.

fn source_client() -> Result<SourceClient, String> {
    SourceClient::new(&crate::gateway_endpoint::base_url()).map_err(|e| err_string(&e))
}

#[tauri::command(rename_all = "snake_case")]
pub fn source_list() -> Result<Vec<Source>, String> {
    source_client()?.list_sources().map_err(agent_err_string)
}

#[tauri::command(rename_all = "snake_case")]
pub fn source_get(source_id: String) -> Result<Source, String> {
    source_client()?.get_source(&source_id).map_err(agent_err_string)
}

#[tauri::command(rename_all = "snake_case")]
pub fn source_disconnect(source_id: String) -> Result<Source, String> {
    source_client()?
        .disconnect_source(&source_id)
        .map_err(agent_err_string)
}

#[tauri::command(rename_all = "snake_case")]
pub fn source_reconnect(source_id: String) -> Result<Source, String> {
    source_client()?
        .reconnect_source(&source_id)
        .map_err(agent_err_string)
}

// --- Memories surface (D1-5, minimal save/list/detail/delete) ---
//
// All commands carry rename_all = "snake_case" (Task 9
// lesson): the invoke client sends snake_case params.
// The scope triple and the provenance record arrive as
// plain snake_case structs, the same shape the gateway
// expects, so they pass through unchanged.

fn memory_client() -> Result<MemoryClient, String> {
    MemoryClient::new(&crate::gateway_endpoint::base_url()).map_err(|e| err_string(&e))
}

#[tauri::command(rename_all = "snake_case")]
pub fn memory_save(
    layer: String,
    content: String,
    scope: MemoryScope,
    current_scope: MemoryScope,
    source: MemorySource,
) -> Result<Memory, String> {
    memory_client()?
        .save_memory(&layer, &content, &scope, &current_scope, &source)
        .map_err(agent_err_string)
}

#[tauri::command(rename_all = "snake_case")]
pub fn memory_list(
    workspace_id: Option<String>,
    project_id: Option<String>,
    session_id: Option<String>,
    layer: Option<String>,
) -> Result<Vec<Memory>, String> {
    memory_client()?
        .list_memories(
            workspace_id.as_deref(),
            project_id.as_deref(),
            session_id.as_deref(),
            layer.as_deref(),
        )
        .map_err(agent_err_string)
}

#[tauri::command(rename_all = "snake_case")]
pub fn memory_get(memory_id: String) -> Result<Memory, String> {
    memory_client()?.get_memory(&memory_id).map_err(agent_err_string)
}

#[tauri::command(rename_all = "snake_case")]
pub fn memory_delete(memory_id: String) -> Result<Memory, String> {
    memory_client()?
        .delete_memory(&memory_id)
        .map_err(agent_err_string)
}

// --- Feed surface (Task 17, unit subset) ---
//
// All commands carry rename_all = "snake_case" (Task 9
// lesson): the invoke client sends snake_case params.

fn feed_client() -> Result<FeedClient, String> {
    FeedClient::new(&crate::gateway_endpoint::base_url()).map_err(|e| err_string(&e))
}

#[tauri::command(rename_all = "snake_case")]
pub fn feed_list() -> Result<Vec<FeedUnit>, String> {
    feed_client()?.list_units().map_err(agent_err_string)
}

#[tauri::command(rename_all = "snake_case")]
pub fn feed_get(unit_id: String) -> Result<FeedUnit, String> {
    feed_client()?.get_unit(&unit_id).map_err(agent_err_string)
}

#[tauri::command(rename_all = "snake_case")]
pub fn feed_delete(unit_id: String) -> Result<FeedUnit, String> {
    feed_client()?.delete_unit(&unit_id).map_err(agent_err_string)
}

#[tauri::command(rename_all = "snake_case")]
pub fn feed_react(unit_id: String, reaction: String) -> Result<FeedUnit, String> {
    feed_client()?.react_unit(&unit_id, &reaction).map_err(agent_err_string)
}

#[tauri::command(rename_all = "snake_case")]
pub fn feed_tap(unit_id: String) -> Result<FeedUnit, String> {
    feed_client()?.tap_unit(&unit_id).map_err(agent_err_string)
}

#[tauri::command(rename_all = "snake_case")]
pub fn feed_seen(unit_ids: Vec<String>) -> Result<FeedSeenResult, String> {
    feed_client()?.seen_units(&unit_ids).map_err(agent_err_string)
}

#[tauri::command(rename_all = "snake_case")]
pub fn feed_status() -> Result<FeedStatus, String> {
    feed_client()?.get_status().map_err(agent_err_string)
}

// --- Tasks (deterministic task loop) ---

#[derive(Debug, Serialize)]
pub struct TaskOut {
    pub task_id: String,
    pub directory: String,
    pub artifact_path: Option<String>,
    pub status: String,
    pub error: Option<String>,
    pub approval_id: Option<String>,
    pub draft_sha256: Option<String>,
    pub draft_bytes: Option<u64>,
    /// FU-2 (Q-R0-03): D1-1 link fields, previously dropped here too —
    /// the shell is the second silent truncation on the invoke path.
    pub execute_binding: Option<TaskExecuteBinding>,
    pub goal_id: Option<String>,
    pub project_id: Option<String>,
    pub workspace_id: Option<String>,
    /// ORC-1 (Q-ORC-03): the task's current plan id.
    pub plan_id: Option<String>,
}

impl From<TaskRecord> for TaskOut {
    fn from(value: TaskRecord) -> Self {
        TaskOut {
            task_id: value.task_id,
            directory: value.directory,
            artifact_path: value.artifact_path,
            status: value.status,
            error: value.error,
            approval_id: value.approval_id,
            draft_sha256: value.draft_sha256,
            draft_bytes: value.draft_bytes,
            execute_binding: value.execute_binding,
            goal_id: value.goal_id,
            project_id: value.project_id,
            workspace_id: value.workspace_id,
            plan_id: value.plan_id,
        }
    }
}

#[derive(Debug, Serialize)]
pub struct TaskDraftOut {
    pub task_id: String,
    pub draft: String,
    pub draft_sha256: Option<String>,
    pub draft_bytes: Option<u64>,
}

fn task_client() -> Result<TaskClient, String> {
    TaskClient::new(&crate::gateway_endpoint::base_url()).map_err(|e| err_string(&e))
}

#[tauri::command]
pub fn task_create(directory: String) -> Result<TaskOut, String> {
    task_client()?.create(&directory).map_err(|e| err_string(&e)).map(TaskOut::from)
}

#[tauri::command]
pub fn task_list() -> Result<Vec<TaskOut>, String> {
    let records = task_client()?.list().map_err(|e| err_string(&e))?;
    Ok(records.into_iter().map(TaskOut::from).collect())
}

#[tauri::command(rename_all = "snake_case")]
pub fn task_get(task_id: String) -> Result<TaskOut, String> {
    task_client()?.get(&task_id).map_err(|e| err_string(&e)).map(TaskOut::from)
}

#[tauri::command(rename_all = "snake_case")]
pub fn task_update(
    task_id: String,
    status: String,
    artifact_path: Option<String>,
) -> Result<TaskOut, String> {
    task_client()?
        .update(&task_id, &status, artifact_path.as_deref())
        .map_err(|e| err_string(&e))
        .map(TaskOut::from)
}

// --- Task runner (Round 3b): one command per gateway endpoint.
// `run` / `run_force` / `execute` take an optional
// worktree id (W4-1, Q-FW-13): when given, the gateway
// freezes the task's execute binding to it; absent means
// no freeze. Execute never self-approves, the window
// decides approved first, then calls task_execute.

#[tauri::command(rename_all = "snake_case")]
pub fn task_run(task_id: String, worktree_id: Option<String>) -> Result<TaskOut, String> {
    task_client()?
        .run(&task_id, worktree_id.as_deref())
        .map_err(|e| err_string(&e))
        .map(TaskOut::from)
}

/// ORC-2 (Q-ORC-07): run with the triage override —
/// the Planner's "no file change" judgment is bypassed
/// and the Executor runs anyway.
#[tauri::command(rename_all = "snake_case")]
pub fn task_run_force(task_id: String, worktree_id: Option<String>) -> Result<TaskOut, String> {
    task_client()?
        .run_force(&task_id, worktree_id.as_deref())
        .map_err(|e| err_string(&e))
        .map(TaskOut::from)
}

#[tauri::command(rename_all = "snake_case")]
pub fn task_draft(task_id: String) -> Result<TaskDraftOut, String> {
    let draft = task_client()?.draft(&task_id).map_err(|e| err_string(&e))?;
    Ok(TaskDraftOut {
        task_id: draft.task_id,
        draft: draft.draft,
        draft_sha256: draft.draft_sha256,
        draft_bytes: draft.draft_bytes,
    })
}

#[tauri::command(rename_all = "snake_case")]
pub fn task_execute(task_id: String, worktree_id: Option<String>) -> Result<TaskOut, String> {
    task_client()?
        .execute(&task_id, worktree_id.as_deref())
        .map_err(|e| err_string(&e))
        .map(TaskOut::from)
}

#[tauri::command(rename_all = "snake_case")]
pub fn task_reject(task_id: String) -> Result<TaskOut, String> {
    task_client()?.reject(&task_id).map_err(|e| err_string(&e)).map(TaskOut::from)
}

#[tauri::command(rename_all = "snake_case")]
pub fn task_resume(task_id: String) -> Result<TaskOut, String> {
    task_client()?.resume(&task_id).map_err(|e| err_string(&e)).map(TaskOut::from)
}

#[tauri::command(rename_all = "snake_case")]
pub fn task_cancel(task_id: String) -> Result<TaskOut, String> {
    task_client()?.cancel(&task_id).map_err(|e| err_string(&e)).map(TaskOut::from)
}

// --- Plan surface (ORC-1) ---
//
// Two commands mirror the ORC-1 plan routes (draft /
// get-by-id; the current-plan read is `plan_get` with
// the task id). ORC-1 has no approval flow: drafting
// a plan is a plain SQLite write, not a write through
// the approval machinery, so these commands never
// request or decide an approval. The digest is
// computed gateway-side; the draft input carries no
// digest field and no execution_id (a draft has no
// Execution yet).
fn plan_client() -> Result<PlanClient, String> {
    PlanClient::new(&crate::gateway_endpoint::base_url()).map_err(|e| err_string(&e))
}

#[tauri::command(rename_all = "snake_case")]
pub fn plan_draft(
    task_id: String,
    steps: Vec<PlanStepInput>,
    replan_if: Option<Vec<PlanReplanIfInput>>,
    planner_model: Option<String>,
) -> Result<PlanRecord, String> {
    plan_client()?
        .draft_plan(&PlanDraftInput {
            task_id,
            steps,
            replan_if: replan_if.unwrap_or_default(),
            planner_model,
        })
        .map_err(agent_err_string)
}

#[tauri::command(rename_all = "snake_case")]
pub fn plan_get(plan_id: String) -> Result<PlanRecord, String> {
    plan_client()?.plan_get(&plan_id).map_err(agent_err_string)
}

#[tauri::command(rename_all = "snake_case")]
pub fn plan_current(task_id: String) -> Result<PlanRecord, String> {
    plan_client()?.current_plan(&task_id).map_err(agent_err_string)
}

// --- Plan replan (ORC-3) ---
//
// One command mirrors the ORC-3 replan route: the
// gateway runs a Planner round inside the route and
// writes the new plan version (count + 1, old
// version's unconsumed approvals superseded in the
// same transaction). The caller passes only the plan
// id (and an optional planner_model override); the
// gateway resolves the task, the trigger and the file
// context itself.
#[tauri::command(rename_all = "snake_case")]
pub fn plan_replan(plan_id: String, planner_model: Option<String>) -> Result<PlanRecord, String> {
    plan_client()?
        .replan_plan(&plan_id, planner_model)
        .map_err(agent_err_string)
}

// --- Swarm (ORC-5) ---
//
// Three commands mirror the swarm routes (create /
// fanout / get). The client never requests or decides
// an approval: the step approvals are built
// gateway-side by the sweeper drive, and the user
// decides them through the existing approval surface.
fn swarm_client() -> Result<SwarmClient, String> {
    SwarmClient::new(&crate::gateway_endpoint::base_url()).map_err(|e| err_string(&e))
}

#[tauri::command(rename_all = "snake_case")]
pub fn swarm_create(task_id: String) -> Result<SwarmView, String> {
    swarm_client()?
        .swarm_create(&SwarmCreateInput { task_id })
        .map_err(agent_err_string)
}

#[tauri::command(rename_all = "snake_case")]
pub fn swarm_fanout(
    swarm_id: String,
    step_nos: Vec<i64>,
    priority: Option<i64>,
) -> Result<SwarmView, String> {
    swarm_client()?
        .swarm_fanout(&swarm_id, &SwarmFanoutInput { step_nos, priority })
        .map_err(agent_err_string)
}

#[tauri::command(rename_all = "snake_case")]
pub fn swarm_get(swarm_id: String) -> Result<SwarmView, String> {
    swarm_client()?.swarm_get(&swarm_id).map_err(agent_err_string)
}

// --- Timers (AO-2) ---

// Three commands mirror the timer routes (create /
// list / revoke). A timer is a fact row, not an
// Agent run: the commands only record when it
// should fire. The sweeper drive fires due rows by
// writing an event through AO-1's ingest path — a
// timer NEVER starts an Agent directly.
fn timer_client() -> Result<TimerClient, String> {
    TimerClient::new(&crate::gateway_endpoint::base_url()).map_err(|e| err_string(&e))
}

#[tauri::command(rename_all = "snake_case")]
pub fn timer_create(
    kind: String,
    next_fire_ms: i64,
    recurrence_json: Option<serde_json::Value>,
    payload_summary_json: Option<serde_json::Value>,
    session_id: Option<String>,
) -> Result<TimerView, String> {
    timer_client()?
        .timer_create(&TimerCreateInput {
            kind,
            next_fire_ms,
            recurrence_json,
            payload_summary_json,
            session_id,
        })
        .map_err(agent_err_string)
}

#[tauri::command(rename_all = "snake_case")]
pub fn timer_list(limit: Option<i64>) -> Result<Vec<TimerView>, String> {
    timer_client()?.timer_list(limit).map_err(agent_err_string)
}

#[tauri::command(rename_all = "snake_case")]
pub fn timer_delete(timer_id: String) -> Result<TimerView, String> {
    timer_client()?.timer_delete(&timer_id).map_err(agent_err_string)
}

// --- Devices (B-layer single-device validation) ---

#[derive(Debug, Serialize)]
pub struct DeviceReminderOut {
    pub id: String,
    pub title: String,
    pub completed: bool,
}

#[derive(Debug, Serialize)]
pub struct DeviceActionOut {
    pub action_id: String,
    pub device: String,
    pub action: String,
    pub reminder_id: String,
    pub target_completed: bool,
    pub status: String,
    pub detail: Option<String>,
}

impl From<DeviceReminder> for DeviceReminderOut {
    fn from(value: DeviceReminder) -> Self {
        DeviceReminderOut { id: value.id, title: value.title, completed: value.completed }
    }
}

impl From<DeviceActionRecord> for DeviceActionOut {
    fn from(value: DeviceActionRecord) -> Self {
        DeviceActionOut {
            action_id: value.action_id,
            device: value.device,
            action: value.action,
            reminder_id: value.reminder_id,
            target_completed: value.target_completed,
            status: value.status,
            detail: value.detail,
        }
    }
}

fn device_client() -> Result<DeviceClient, String> {
    DeviceClient::new(&crate::gateway_endpoint::base_url()).map_err(|e| err_string(&e))
}

#[tauri::command]
pub fn device_reminders_list() -> Result<Vec<DeviceReminderOut>, String> {
    let reminders = device_client()?.list_reminders().map_err(|e| err_string(&e))?;
    Ok(reminders.into_iter().map(DeviceReminderOut::from).collect())
}

#[tauri::command(rename_all = "snake_case")]
pub fn device_actions_create(
    reminder_id: String,
    target_completed: bool,
) -> Result<DeviceActionOut, String> {
    device_client()?
        .create_action(&reminder_id, target_completed)
        .map_err(|e| err_string(&e))
        .map(DeviceActionOut::from)
}

#[tauri::command(rename_all = "snake_case")]
pub fn device_reminder_set(
    action_id: String,
    tool_call_id: String,
) -> Result<DeviceActionOut, String> {
    device_client()?
        .set_reminder(&action_id, &tool_call_id)
        .map_err(|e| err_string(&e))
        .map(DeviceActionOut::from)
}

#[tauri::command(rename_all = "snake_case")]
pub fn device_action_mark_rejected(
    action_id: String,
    tool_call_id: String,
) -> Result<DeviceActionOut, String> {
    device_client()?
        .mark_rejected(&action_id, &tool_call_id)
        .map_err(|e| err_string(&e))
        .map(DeviceActionOut::from)
}

#[tauri::command(rename_all = "snake_case")]
pub fn device_action_refresh(action_id: String) -> Result<DeviceActionOut, String> {
    device_client()?
        .refresh_action(&action_id)
        .map_err(|e| err_string(&e))
        .map(DeviceActionOut::from)
}

#[tauri::command]
pub fn device_actions_list() -> Result<Vec<DeviceActionOut>, String> {
    let records = device_client()?.list_actions().map_err(|e| err_string(&e))?;
    Ok(records.into_iter().map(DeviceActionOut::from).collect())
}

#[tauri::command(rename_all = "snake_case")]
pub fn device_action_get(action_id: String) -> Result<DeviceActionOut, String> {
    device_client()?
        .get_action(&action_id)
        .map_err(|e| err_string(&e))
        .map(DeviceActionOut::from)
}

// --- Chat records surface (Task 18, record subset) ---
//
// All commands carry rename_all = "snake_case" (Task 9
// lesson): the invoke client sends snake_case params.

fn chat_records_client() -> Result<ChatRecordsClient, String> {
    ChatRecordsClient::new(&crate::gateway_endpoint::base_url()).map_err(|e| err_string(&e))
}

#[tauri::command(rename_all = "snake_case")]
pub fn chat_themes_get() -> Result<ChatThemes, String> {
    chat_records_client()?.themes().map_err(agent_err_string)
}

#[tauri::command(rename_all = "snake_case")]
pub fn chat_themes_set(theme: String) -> Result<ChatThemes, String> {
    chat_records_client()?.set_theme(&theme).map_err(agent_err_string)
}

#[tauri::command(rename_all = "snake_case")]
pub fn chat_unread_count() -> Result<UnreadCount, String> {
    chat_records_client()?.unread_count().map_err(agent_err_string)
}

#[tauri::command(rename_all = "snake_case")]
pub fn chat_mark_seen(thread_id: String, index: Option<usize>) -> Result<SeenResult, String> {
    chat_records_client()?.mark_seen(&thread_id, index).map_err(agent_err_string)
}

#[tauri::command(rename_all = "snake_case")]
pub fn chat_delete_turn(thread_id: String, index: usize) -> Result<ChatTurnView, String> {
    chat_records_client()?.delete_turn(&thread_id, index).map_err(agent_err_string)
}

#[tauri::command(rename_all = "snake_case")]
pub fn chat_message_get(thread_id: String, index: usize) -> Result<ChatTurnView, String> {
    chat_records_client()?.message(&thread_id, index).map_err(agent_err_string)
}

#[tauri::command(rename_all = "snake_case")]
pub fn chat_history_window(
    thread_id: String,
    offset: usize,
    limit: usize,
) -> Result<HistoryWindow, String> {
    chat_records_client()?.history_window(&thread_id, offset, limit).map_err(agent_err_string)
}

#[tauri::command(rename_all = "snake_case")]
pub fn chat_search(query: String) -> Result<Vec<SearchMatch>, String> {
    chat_records_client()?.search(&query).map_err(agent_err_string)
}

// --- Node registry surface (Task 19, record subset) ---
//
// All commands carry rename_all = "snake_case" (Task 9
// lesson): the invoke client sends snake_case params.

fn node_client() -> Result<NodeClient, String> {
    NodeClient::new(&crate::gateway_endpoint::base_url()).map_err(|e| err_string(&e))
}

#[tauri::command(rename_all = "snake_case")]
pub fn node_register(name: Option<String>) -> Result<Node, String> {
    node_client()?.register_node(name.as_deref()).map_err(agent_err_string)
}

#[tauri::command(rename_all = "snake_case")]
pub fn node_list(status: Option<String>) -> Result<Vec<Node>, String> {
    node_client()?.list_nodes(status.as_deref()).map_err(agent_err_string)
}

#[tauri::command(rename_all = "snake_case")]
pub fn node_heartbeat(node_id: String) -> Result<Node, String> {
    node_client()?.heartbeat_node(&node_id).map_err(agent_err_string)
}

#[tauri::command(rename_all = "snake_case")]
pub fn node_disconnect(node_id: String) -> Result<Node, String> {
    node_client()?.disconnect_node(&node_id).map_err(agent_err_string)
}

#[tauri::command(rename_all = "snake_case")]
pub fn node_unpair(node_id: String) -> Result<Node, String> {
    node_client()?.unpair_node(&node_id).map_err(agent_err_string)
}

// --- Engineering record surface (P3-A, record subset) ---
//
// All commands carry rename_all = "snake_case" (Task 9
// lesson): the invoke client sends snake_case params.
// DTOs mirror the HTTP routes field for field (C1).

fn engineering_client() -> Result<EngineeringClient, String> {
    EngineeringClient::new(&crate::gateway_endpoint::base_url()).map_err(|e| err_string(&e))
}

#[tauri::command(rename_all = "snake_case")]
pub fn engineering_binding_create(
    display_name: String,
    path: String,
) -> Result<WorkspaceBinding, String> {
    engineering_client()?
        .create_binding(&display_name, &path)
        .map_err(|e| err_string(&e))
}

#[tauri::command(rename_all = "snake_case")]
pub fn engineering_binding_list() -> Result<Vec<WorkspaceBinding>, String> {
    engineering_client()?.list_bindings().map_err(|e| err_string(&e))
}

#[tauri::command(rename_all = "snake_case")]
pub fn engineering_binding_get(workspace_id: String) -> Result<WorkspaceBinding, String> {
    engineering_client()?.get_binding(&workspace_id).map_err(|e| err_string(&e))
}

#[tauri::command(rename_all = "snake_case")]
pub fn engineering_binding_archive(workspace_id: String) -> Result<WorkspaceBinding, String> {
    engineering_client()?.archive_binding(&workspace_id).map_err(|e| err_string(&e))
}

#[tauri::command(rename_all = "snake_case")]
pub fn engineering_project_create(
    name: String,
    description: String,
) -> Result<Project, String> {
    engineering_client()?.create_project(&name, &description).map_err(|e| err_string(&e))
}

#[tauri::command(rename_all = "snake_case")]
pub fn engineering_project_list() -> Result<Vec<Project>, String> {
    engineering_client()?.list_projects().map_err(|e| err_string(&e))
}

#[tauri::command(rename_all = "snake_case")]
pub fn engineering_project_get(project_id: String) -> Result<Project, String> {
    engineering_client()?.get_project(&project_id).map_err(|e| err_string(&e))
}

#[tauri::command(rename_all = "snake_case")]
pub fn engineering_project_archive(project_id: String) -> Result<Project, String> {
    engineering_client()?.archive_project(&project_id).map_err(|e| err_string(&e))
}

#[tauri::command(rename_all = "snake_case")]
pub fn engineering_location_create(
    workspace_id: String,
    name: String,
    path: String,
) -> Result<Location, String> {
    engineering_client()?
        .create_location(&workspace_id, &name, &path)
        .map_err(|e| err_string(&e))
}

#[tauri::command(rename_all = "snake_case")]
pub fn engineering_location_list() -> Result<Vec<Location>, String> {
    engineering_client()?.list_locations().map_err(|e| err_string(&e))
}

#[tauri::command(rename_all = "snake_case")]
pub fn engineering_location_get(location_id: String) -> Result<Location, String> {
    engineering_client()?.get_location(&location_id).map_err(|e| err_string(&e))
}

#[tauri::command(rename_all = "snake_case")]
pub fn engineering_location_archive(location_id: String) -> Result<Location, String> {
    engineering_client()?.archive_location(&location_id).map_err(|e| err_string(&e))
}

#[tauri::command(rename_all = "snake_case")]
pub fn engineering_worktree_create(
    location_id: String,
    directory_relative: String,
    branch_label: String,
    project_id: Option<String>,
) -> Result<Worktree, String> {
    engineering_client()?
        .create_worktree(&location_id, &directory_relative, &branch_label, project_id.as_deref())
        .map_err(|e| err_string(&e))
}

#[tauri::command(rename_all = "snake_case")]
pub fn engineering_worktree_list() -> Result<Vec<Worktree>, String> {
    engineering_client()?.list_worktrees().map_err(|e| err_string(&e))
}

#[tauri::command(rename_all = "snake_case")]
pub fn engineering_worktree_get(worktree_id: String) -> Result<Worktree, String> {
    engineering_client()?.get_worktree(&worktree_id).map_err(|e| err_string(&e))
}

#[tauri::command(rename_all = "snake_case")]
pub fn engineering_worktree_archive(worktree_id: String) -> Result<Worktree, String> {
    engineering_client()?.archive_worktree(&worktree_id).map_err(|e| err_string(&e))
}

// --- Patches (P3-B, plan §4.7) ---
//
// The four Patch routes over invoke. DTOs mirror the HTTP
// routes field for field (C1); the list filter is an
// Option, so the invoke client sends null for "all".

#[tauri::command(rename_all = "snake_case")]
pub fn engineering_patch_list(status: Option<String>) -> Result<Vec<Patch>, String> {
    engineering_client()?
        .list_patches(status.as_deref())
        .map_err(|e| err_string(&e))
}

#[tauri::command(rename_all = "snake_case")]
pub fn engineering_patch_get(patch_id: String) -> Result<PatchDetail, String> {
    engineering_client()?.get_patch(&patch_id).map_err(|e| err_string(&e))
}

#[tauri::command(rename_all = "snake_case")]
pub fn engineering_patch_apply(
    patch_id: String,
    patch_file_id: String,
    expected_old_sha256: Option<String>,
    approval_id: String,
) -> Result<PatchApplyResult, String> {
    engineering_client()?
        .apply_patch(
            &patch_id,
            &patch_file_id,
            expected_old_sha256.as_deref(),
            &approval_id,
        )
        .map_err(|e| err_string(&e))
}

#[tauri::command(rename_all = "snake_case")]
pub fn engineering_patch_reject(patch_id: String) -> Result<PatchDetail, String> {
    engineering_client()?.reject_patch(&patch_id).map_err(|e| err_string(&e))
}

/// P3-C: Worker run commands. `params` is the template's
/// raw JSON object (path/branch/message/package); the
/// gateway resolves the worktree + binary + allowlist and
/// computes the digest server-side. A UI direct click
/// carries no approval_id — the click is the
/// authorization; a loop `worker.run` carries its approval.
#[tauri::command(rename_all = "snake_case")]
pub fn engineering_worker_run_create(
    worktree_id: String,
    command: String,
    params: Option<serde_json::Value>,
    timeout_ms: Option<u64>,
    approval_id: Option<String>,
) -> Result<WorkerRun, String> {
    engineering_client()?
        .create_worker_run(
            &worktree_id,
            &command,
            params,
            timeout_ms,
            approval_id.as_deref(),
        )
        .map_err(|e| err_string(&e))
}

#[tauri::command(rename_all = "snake_case")]
pub fn engineering_worker_run_list(
    execution_id: Option<String>,
    status: Option<String>,
) -> Result<Vec<WorkerRun>, String> {
    engineering_client()?
        .list_worker_runs(execution_id.as_deref(), status.as_deref())
        .map_err(|e| err_string(&e))
}

#[tauri::command(rename_all = "snake_case")]
pub fn engineering_worker_run_get(run_id: String) -> Result<WorkerRun, String> {
    engineering_client()?
        .get_worker_run(&run_id)
        .map_err(|e| err_string(&e))
}

#[tauri::command(rename_all = "snake_case")]
pub fn engineering_worker_run_cancel(run_id: String) -> Result<WorkerRun, String> {
    engineering_client()?
        .cancel_worker_run(&run_id)
        .map_err(|e| err_string(&e))
}

/// P3-A: directory picker shell command for the
/// EngineeringView "bind repository" flow. The dialog plugin
/// is already a dependency and initialized in main.rs; the
/// capability file grants `dialog:default`. The gateway
/// canonicalizes and validates the picked directory at
/// binding creation, so this command validates nothing — a
/// cancelled picker returns `None`.
#[tauri::command(rename_all = "snake_case")]
pub async fn pick_directory(app: AppHandle) -> Result<Option<String>, String> {
    let (tx, mut rx) = tauri::async_runtime::channel(1);
    app.dialog()
        .file()
        .set_title("选择仓库目录")
        .pick_folder(move |picked| {
            let _ = tx.try_send(picked.and_then(|p| p.into_path().ok()));
        });
    let picked = rx
        .recv()
        .await
        .ok_or_else(|| "directory picker closed unexpectedly".to_string())?;
    Ok(picked.map(|p| p.to_string_lossy().into_owned()))
}

// --- Chat stream surface (Task 20, stream form subset) ---
//
// All commands carry rename_all = "snake_case" (Task 9
// lesson): the invoke client sends snake_case params.

fn stream_client() -> Result<StreamClient, String> {
    StreamClient::new(&crate::gateway_endpoint::base_url()).map_err(|e| err_string(&e))
}

#[tauri::command(rename_all = "snake_case")]
pub fn chat_subscribe(thread_id: String) -> Result<StreamSubscription, String> {
    stream_client()?.subscribe(&thread_id).map_err(agent_err_string)
}

#[tauri::command(rename_all = "snake_case")]
pub fn chat_stream_events(
    subscription_id: String,
    cursor: Option<String>,
    wait_ms: Option<u64>,
) -> Result<StreamEvents, String> {
    stream_client()?
        .stream_events(&subscription_id, cursor.as_deref(), wait_ms)
        .map_err(agent_err_string)
}

#[tauri::command(rename_all = "snake_case")]
pub fn chat_cancel(thread_id: String) -> Result<StreamCancelResult, String> {
    stream_client()?.cancel(&thread_id).map_err(agent_err_string)
}

#[tauri::command(rename_all = "snake_case")]
pub fn chat_stream_open(thread_id: String) -> Result<StreamOpen, String> {
    stream_client()?.open_stream(&thread_id).map_err(agent_err_string)
}

#[tauri::command(rename_all = "snake_case")]
pub fn chat_poke(thread_id: String) -> Result<StreamPoke, String> {
    stream_client()?.poke(&thread_id).map_err(agent_err_string)
}

#[tauri::command(rename_all = "snake_case")]
pub fn chat_sxs_select(thread_id: String, index: usize) -> Result<SxsSelection, String> {
    stream_client()?.sxs_select(&thread_id, index).map_err(agent_err_string)
}

// --- Voice record surface (Task 21, record subset, D2) ---
//
// All commands carry rename_all = "snake_case" (Task 9
// lesson): the invoke client sends snake_case params.

fn voice_client() -> Result<VoiceClient, String> {
    VoiceClient::new(&crate::gateway_endpoint::base_url()).map_err(|e| err_string(&e))
}

#[tauri::command(rename_all = "snake_case")]
pub fn voice_catalog() -> Result<Vec<CatalogVoice>, String> {
    voice_client()?.catalog().map_err(agent_err_string)
}

#[tauri::command(rename_all = "snake_case")]
pub fn voice_catalog_filters() -> Result<CatalogFilters, String> {
    voice_client()?.catalog_filters().map_err(agent_err_string)
}

#[tauri::command(rename_all = "snake_case")]
pub fn voice_available_voices() -> Result<Vec<CatalogVoice>, String> {
    voice_client()?.available_voices().map_err(agent_err_string)
}

#[tauri::command(rename_all = "snake_case")]
pub fn voice_pipeline_profiles() -> Result<Vec<PipelineProfile>, String> {
    voice_client()?.pipeline_profiles().map_err(agent_err_string)
}

#[tauri::command(rename_all = "snake_case")]
pub fn voice_pipeline_profile_select(profile_id: String) -> Result<PipelineSelection, String> {
    voice_client()?.select_pipeline_profile(&profile_id).map_err(agent_err_string)
}

#[tauri::command(rename_all = "snake_case")]
pub fn voice_custom_voices_list() -> Result<Vec<CustomVoice>, String> {
    voice_client()?.custom_voices().map_err(agent_err_string)
}

#[tauri::command(rename_all = "snake_case")]
pub fn voice_custom_voice_rename(
    saved_voice_id: String,
    name: String,
) -> Result<CustomVoice, String> {
    voice_client()?.rename_custom_voice(&saved_voice_id, &name).map_err(agent_err_string)
}

#[tauri::command(rename_all = "snake_case")]
pub fn voice_custom_voice_delete(saved_voice_id: String) -> Result<CustomVoice, String> {
    voice_client()?.delete_custom_voice(&saved_voice_id).map_err(agent_err_string)
}

#[tauri::command(rename_all = "snake_case")]
pub fn voice_active_voice_get() -> Result<ActiveVoice, String> {
    voice_client()?.active_voice().map_err(agent_err_string)
}

#[tauri::command(rename_all = "snake_case")]
pub fn voice_active_voice_save(voice_id: String) -> Result<ActiveVoice, String> {
    voice_client()?.save_active_voice(&voice_id).map_err(agent_err_string)
}

#[tauri::command(rename_all = "snake_case")]
pub fn voice_onboarding_reset() -> Result<OnboardingReset, String> {
    voice_client()?.onboarding_reset().map_err(agent_err_string)
}

// --- Email read surface (Task 22, batch 1, option A) ---
//
// All commands carry rename_all = "snake_case" (Task 9
// lesson). Reads only; the attachment command returns
// raw bytes (Tauri serializes Vec<u8> as a number array).

fn email_client() -> Result<EmailClient, String> {
    EmailClient::new(&crate::gateway_endpoint::base_url()).map_err(|e| err_string(&e))
}

#[tauri::command(rename_all = "snake_case")]
pub fn email_mailbox() -> Result<MailboxInfo, String> {
    email_client()?.mailbox().map_err(agent_err_string)
}

/// B2-1: list owner candidates (one per address of
/// every configured Mail.app account). A plain read,
/// same as `email_mailbox`.
#[tauri::command(rename_all = "snake_case")]
pub fn email_owner_candidates() -> Result<Vec<OwnerCandidate>, String> {
    email_client()?.list_owner_candidates().map_err(agent_err_string)
}

/// B2-2: issue a one-time code to a candidate address.
/// The create carries the decided digest-bound
/// approval id and the client-supplied idempotency
/// key; the gateway binds, consumes, and records the
/// Effect + challenge row + delivery row.
#[tauri::command(rename_all = "snake_case")]
pub fn mail_challenge_create(
    candidate_id: String,
    idempotency_key: String,
    tool_call_id: String,
) -> Result<OwnerChallengeCreate, String> {
    email_client()?
        .create_challenge(&OwnerChallengeCreateInput {
            candidate_id,
            idempotency_key,
            tool_call_id,
        })
        .map_err(agent_err_string)
}

/// B2-2: verify a typed code against a challenge. The
/// verify carries the decided digest-bound approval
/// id; the gateway binds, consumes, and records the
/// Effect + verified row + event. The typed code
/// travels here — the shell never stores it.
#[tauri::command(rename_all = "snake_case")]
pub fn mail_challenge_verify(
    challenge_id: String,
    code: String,
    tool_call_id: String,
) -> Result<OwnerChallengeVerify, String> {
    email_client()?
        .verify_challenge(
            &challenge_id,
            &OwnerChallengeVerifyInput { code, tool_call_id },
        )
        .map_err(agent_err_string)
}

/// B2-3: create one mail folder. The create carries
/// the decided digest-bound approval id and the
/// client-supplied idempotency key; the gateway binds,
/// consumes, and records the Effect + mailbox row +
/// event, then readbacks by name enumeration.
/// `candidate_id` is optional — absent, the gateway
/// resolves the default via `mailbox()` first address
/// (Q-B2-15 (a)).
#[tauri::command(rename_all = "snake_case")]
pub fn mailbox_create(
    candidate_id: Option<String>,
    name: String,
    parent_mailbox_id: Option<String>,
    idempotency_key: String,
    tool_call_id: String,
) -> Result<MailboxCreate, String> {
    email_client()?
        .create_mailbox(&MailboxCreateInput {
            candidate_id,
            name,
            parent_mailbox_id,
            idempotency_key,
            tool_call_id,
        })
        .map_err(agent_err_string)
}

/// B2-3: list created folders, oldest first. A plain
/// read — no approval, no Effect.
#[tauri::command(rename_all = "snake_case")]
pub fn mailbox_list() -> Result<Vec<MailboxRow>, String> {
    email_client()?.list_mailboxes().map_err(agent_err_string)
}

/// B2-3: one created folder by `mbox-N`, or a
/// gateway 404 `unknown mailbox`.
#[tauri::command(rename_all = "snake_case")]
pub fn mailbox_get(mailbox_id: String) -> Result<MailboxRow, String> {
    email_client()?
        .get_mailbox(&mailbox_id)
        .map_err(agent_err_string)
}

#[tauri::command(rename_all = "snake_case")]
pub fn email_mailbox_setup() -> Result<MailboxSetup, String> {
    email_client()?.mailbox_setup().map_err(agent_err_string)
}

#[tauri::command(rename_all = "snake_case")]
pub fn email_threads_list(limit: Option<usize>, offset: Option<usize>) -> Result<Vec<ThreadView>, String> {
    email_client()?.threads_list(limit, offset).map_err(agent_err_string)
}

#[tauri::command(rename_all = "snake_case")]
pub fn email_thread_get(thread_id: String) -> Result<ThreadView, String> {
    email_client()?.thread_get(&thread_id).map_err(agent_err_string)
}

#[tauri::command(rename_all = "snake_case")]
pub fn email_message_get(message_id: String) -> Result<MessageView, String> {
    email_client()?.message_get(&message_id).map_err(agent_err_string)
}

#[tauri::command(rename_all = "snake_case")]
pub fn email_message_attachment(message_id: String, index: usize) -> Result<Vec<u8>, String> {
    email_client()?.attachment_download(&message_id, index).map_err(agent_err_string)
}

// --- Calendar surface (D1-6a, read-only list/detail) ---
//
// All commands carry rename_all = "snake_case" (Task 9
// lesson): the invoke client sends snake_case params.
fn calendar_client() -> Result<CalendarClient, String> {
    CalendarClient::new(&crate::gateway_endpoint::base_url()).map_err(|e| err_string(&e))
}

#[tauri::command(rename_all = "snake_case")]
pub fn calendar_list() -> Result<Vec<CalendarEvent>, String> {
    calendar_client()?.list_events().map_err(agent_err_string)
}

#[tauri::command(rename_all = "snake_case")]
pub fn calendar_get(event_id: String) -> Result<CalendarEvent, String> {
    calendar_client()?.get_event(&event_id).map_err(agent_err_string)
}

// D1-6b-2: real calendar create. The create carries the
// decided digest-bound approval id and the
// client-supplied idempotency key; the gateway binds,
// consumes, and records the Effect + fact row.
#[tauri::command(rename_all = "snake_case")]
pub fn calendar_create(
    calendar_id: String,
    title: String,
    start_ms: i64,
    end_ms: i64,
    all_day: bool,
    location: Option<String>,
    notes: Option<String>,
    idempotency_key: String,
    tool_call_id: Option<String>,
) -> Result<CreatedCalendarEventRow, String> {
    calendar_client()?
        .create_event(&CreateCalendarEventInput {
            calendar_id,
            title,
            start_ms,
            end_ms,
            all_day,
            location,
            notes,
            idempotency_key,
            tool_call_id,
        })
        .map_err(agent_err_string)
}

// --- R4 war-room surface (R4 W1 fix, Q-W1-04 (a)) ---
//
// The search / commitments / mcp / entities views used to
// fetch the gateway over plain HTTP at a hardcoded 3001,
// which is dead when the shell attached to an isolated
// gateway on another port (window round r1: the status
// line said `gateway: ok (端口 3106)` while every card
// fetch went nowhere). These five commands route the
// same four surfaces through the Rust clients built
// against the shell-resolved endpoint, the way every
// other view already does.

fn search_client() -> Result<SearchClient, String> {
    SearchClient::new(&crate::gateway_endpoint::base_url()).map_err(|e| err_string(&e))
}

fn commitments_client() -> Result<CommitmentsClient, String> {
    CommitmentsClient::new(&crate::gateway_endpoint::base_url()).map_err(|e| err_string(&e))
}

fn mcp_client() -> Result<McpClient, String> {
    McpClient::new(&crate::gateway_endpoint::base_url()).map_err(|e| err_string(&e))
}

fn entities_client() -> Result<EntitiesClient, String> {
    EntitiesClient::new(&crate::gateway_endpoint::base_url()).map_err(|e| err_string(&e))
}

#[tauri::command(rename_all = "snake_case")]
pub fn search_query(
    q: String,
    limit: Option<u32>,
    offset: Option<u32>,
    source: Option<String>,
    from_ms: Option<i64>,
    to_ms: Option<i64>,
) -> Result<SearchEnvelope, String> {
    search_client()?
        .search(&SearchParams {
            q,
            limit,
            offset,
            source,
            from_ms,
            to_ms,
        })
        .map_err(agent_err_string)
}

#[tauri::command(rename_all = "snake_case")]
pub fn commitments_list(
    status: Option<String>,
    overdue: Option<i64>,
    limit: Option<u32>,
    offset: Option<u32>,
) -> Result<CommitmentsEnvelope, String> {
    commitments_client()?
        .list(&ListCommitmentsParams {
            status,
            overdue,
            limit,
            offset,
        })
        .map_err(agent_err_string)
}

#[tauri::command(rename_all = "snake_case")]
pub fn commitments_confirm(edge_id: String) -> Result<ConfirmResult, String> {
    match commitments_client()?.confirm(&edge_id) {
        Ok(result) => Ok(result),
        Err(ConfirmError::Conflict(conflict)) => Err(format!(
            "commitments_error:{}:{}:{}",
            conflict.status,
            conflict.error_code.as_deref().unwrap_or(""),
            conflict.approval_id.as_deref().unwrap_or(""),
        )),
        Err(ConfirmError::Transport(error)) => Err(agent_err_string(error)),
    }
}

#[tauri::command(rename_all = "snake_case")]
pub fn mcp_summary() -> Result<McpSummary, String> {
    mcp_client()?.summary().map_err(agent_err_string)
}

#[tauri::command(rename_all = "snake_case")]
pub fn entities_list(
    q: Option<String>,
    limit: Option<u32>,
    offset: Option<u32>,
) -> Result<EntitiesEnvelope, String> {
    entities_client()?
        .list(&ListEntitiesParams { q, limit, offset })
        .map_err(agent_err_string)
}

#[tauri::command(rename_all = "snake_case")]
pub fn mail_sync() -> Result<MailSyncResult, String> {
    email_client()?.sync_mail().map_err(agent_err_string)
}

// D1-6b-1: real mail send + sent readers. The send
// carries the decided digest-bound approval id and the
// client-supplied idempotency key; the gateway binds,
// consumes, and records the Effect + fact row.
#[tauri::command(rename_all = "snake_case")]
pub fn mail_send(
    to: Vec<String>,
    subject: String,
    body: String,
    idempotency_key: String,
    tool_call_id: Option<String>,
) -> Result<SentMessageRow, String> {
    email_client()?
        .send_mail(&SendMailInput {
            to,
            subject,
            body,
            idempotency_key,
            tool_call_id,
        })
        .map_err(agent_err_string)
}

#[tauri::command(rename_all = "snake_case")]
pub fn mail_sent_list() -> Result<Vec<SentMessageRow>, String> {
    email_client()?.list_sent().map_err(agent_err_string)
}

#[tauri::command(rename_all = "snake_case")]
pub fn mail_sent_get(sent_id: String) -> Result<SentMessageRow, String> {
    email_client()?.sent_get(&sent_id).map_err(agent_err_string)
}

// D1-6b-3: mail delete + synced readers. The delete
// carries the decided digest-bound approval id; the
// gateway binds, consumes, and records the Effect +
// tombstone. Trash only, never purge (Q-D1-6b-12).
#[tauri::command(rename_all = "snake_case")]
pub fn mail_delete(
    message_id: String,
    tool_call_id: String,
) -> Result<MailDeleteResponse, String> {
    email_client()?
        .delete_message(&message_id, &tool_call_id)
        .map_err(agent_err_string)
}

#[tauri::command(rename_all = "snake_case")]
pub fn mail_synced_list() -> Result<Vec<MailMessageRow>, String> {
    email_client()?.list_synced().map_err(agent_err_string)
}

#[tauri::command(rename_all = "snake_case")]
pub fn mail_synced_get(message_id: String) -> Result<MailMessageRow, String> {
    email_client()?.synced_get(&message_id).map_err(agent_err_string)
}

// --- iMessage surface (MCL-1 threads-only + MCL-4 send) ---
//
// Six commands mirror the six gateway routes
// (sync / list / get / send / sent-list / sent-get).
// Reads only, plus the MCL-4 send; no message detail
// exists — the list method is `threads_list` in the
// desktop client and `threads` in the TS clients (the
// plan's "threads" token), not a fourth command: the
// gateway has one SQLite-backed list route, so a
// separate live-threads command would duplicate
// `imessage_list`.
fn imessage_client() -> Result<IMessageClient, String> {
    IMessageClient::new(&crate::gateway_endpoint::base_url()).map_err(|e| err_string(&e))
}

#[tauri::command(rename_all = "snake_case")]
pub fn imessage_sync() -> Result<IMessageSyncResult, String> {
    imessage_client()?.sync_imessage().map_err(agent_err_string)
}

#[tauri::command(rename_all = "snake_case")]
pub fn imessage_list(
    limit: Option<usize>,
    offset: Option<usize>,
) -> Result<Vec<IMessageThreadRow>, String> {
    imessage_client()?.threads_list(limit, offset).map_err(agent_err_string)
}

#[tauri::command(rename_all = "snake_case")]
pub fn imessage_get(thread_id: String) -> Result<IMessageThreadRow, String> {
    imessage_client()?.thread_get(&thread_id).map_err(agent_err_string)
}

// MCL-4: real iMessage send + sent readers. The send
// carries the decided digest-bound approval id and the
// client-supplied idempotency key; the gateway binds,
// consumes, and records the Effect + fact row. "Sent"
// means Messages.app accepted the message, never that
// the other side received it (Q-MCL-21).
#[tauri::command(rename_all = "snake_case")]
pub fn imessage_send(
    thread_id: String,
    body: String,
    idempotency_key: String,
    tool_call_id: Option<String>,
) -> Result<SentIMessageRow, String> {
    imessage_client()?
        .send_imessage(&SendIMessageInput {
            thread_id,
            body,
            idempotency_key,
            tool_call_id,
        })
        .map_err(agent_err_string)
}

#[tauri::command(rename_all = "snake_case")]
pub fn imessage_sent_list() -> Result<Vec<SentIMessageRow>, String> {
    imessage_client()?.list_sent().map_err(agent_err_string)
}

#[tauri::command(rename_all = "snake_case")]
pub fn imessage_sent_get(sent_id: String) -> Result<SentIMessageRow, String> {
    imessage_client()?.sent_get(&sent_id).map_err(agent_err_string)
}

// --- Contacts surface (MCL-2 read, MCL-5 write) ---
//
// Seven commands mirror the seven gateway routes
// (sync / list / get / search + create / update /
// delete). Reads only need no approval; the three
// writes each carry the decided digest-bound approval
// id and a client-supplied idempotency key, and the
// gateway binds, consumes, and records the Effect +
// fact row. A delete tombstones the row, never
// hard-deletes. Address / birthday values are never
// stored, so they cannot be searched or returned.
fn contacts_client() -> Result<ContactsClient, String> {
    ContactsClient::new(&crate::gateway_endpoint::base_url()).map_err(|e| err_string(&e))
}

#[tauri::command(rename_all = "snake_case")]
pub fn contacts_sync() -> Result<ContactsSyncResult, String> {
    contacts_client()?.sync_contacts().map_err(agent_err_string)
}

#[tauri::command(rename_all = "snake_case")]
pub fn contacts_list(
    limit: Option<usize>,
    offset: Option<usize>,
) -> Result<Vec<ContactRow>, String> {
    contacts_client()?.contacts_list(limit, offset).map_err(agent_err_string)
}

#[tauri::command(rename_all = "snake_case")]
pub fn contacts_get(contact_id: String) -> Result<ContactRow, String> {
    contacts_client()?.contact_get(&contact_id).map_err(agent_err_string)
}

#[tauri::command(rename_all = "snake_case")]
pub fn contacts_search(
    query: String,
    limit: Option<usize>,
    offset: Option<usize>,
) -> Result<Vec<ContactRow>, String> {
    contacts_client()?.contacts_search(&query, limit, offset).map_err(agent_err_string)
}

// MCL-5: contacts writes. Each carries the decided
// digest-bound approval id and the client-supplied
// idempotency key; the gateway binds, consumes, and
// records the Effect + fact row. "已创建 / 已更新"
// means Contacts.app accepted the write, never more.
// A delete tombstones the row (deleted: true, still
// listed) — it never hard-deletes.
#[tauri::command(rename_all = "snake_case")]
pub fn contacts_create(
    display_name: String,
    organization: String,
    job_title: String,
    phones: Vec<String>,
    emails: Vec<String>,
    idempotency_key: String,
    tool_call_id: Option<String>,
) -> Result<ContactRow, String> {
    contacts_client()?
        .create_contact(&CreateContactInput {
            display_name,
            organization,
            job_title,
            phones,
            emails,
            idempotency_key,
            tool_call_id,
        })
        .map_err(agent_err_string)
}

#[tauri::command(rename_all = "snake_case")]
pub fn contacts_update(
    contact_id: String,
    display_name: String,
    organization: String,
    job_title: String,
    phones: Vec<String>,
    emails: Vec<String>,
    base_content_hash: String,
    idempotency_key: String,
    tool_call_id: Option<String>,
) -> Result<ContactRow, String> {
    contacts_client()?
        .update_contact(
            &contact_id,
            &UpdateContactInput {
                display_name,
                organization,
                job_title,
                phones,
                emails,
                base_content_hash,
                idempotency_key,
                tool_call_id,
            },
        )
        .map_err(agent_err_string)
}

#[tauri::command(rename_all = "snake_case")]
pub fn contacts_delete(
    contact_id: String,
    idempotency_key: String,
    tool_call_id: Option<String>,
) -> Result<ContactRow, String> {
    contacts_client()?
        .delete_contact(
            &contact_id,
            &DeleteContactInput { idempotency_key, tool_call_id },
        )
        .map_err(agent_err_string)
}

// --- Location surface (MCL-3, manual record + read) ---
//
// Three commands mirror the three gateway routes
// (record-from-shell / list / get). Manual trigger
// only: record acquires one fix in THIS (shell) process
// and POSTs it to the gateway with the startup token;
// there is no auto-collection and no background track.
// Raw coordinates are stored in SQLite (Q-MCL-17); the
// UI shows exact values only locally in the packaged
// app. The shell never logs the fix or the token.
fn location_client() -> Result<LocationClient, String> {
    LocationClient::new(&crate::gateway_endpoint::base_url()).map_err(|e| err_string(&e))
}

#[tauri::command(rename_all = "snake_case")]
pub fn location_record() -> Result<DeviceLocationRow, String> {
    // S-1 (Q-S-01 form (i)): the fix is acquired here,
    // in the shell main process — the gateway sidecar
    // cannot present the authorization prompt (its
    // CLLocationManager has no bundle identity). The
    // acquisition blocks up to 60 s while the user
    // answers the prompt (Q-S-05: the timeout belongs
    // to the shell); the POST after it is a fast insert
    // on the desktop client's default 10 s client.
    // The token comes from the shell's own env, set by
    // `start_owned` from the same generation the
    // gateway received — never regenerated here (see
    // `gateway_home::shell_token`). Absent (an attached
    // gateway this shell did not start) or invalid, the
    // command fails here, before any HTTP call, so the
    // error names the real cause instead of a 403.
    let fix = crate::location_shell::acquire_fix()?;
    let token = std::env::var(crate::gateway_home::LOCATION_SHELL_TOKEN_ENV)
        .ok()
        .filter(|token| crate::gateway_home::shell_token_is_valid(token))
        .ok_or_else(|| {
            "location shell token is not set (the gateway was not started by this shell)"
                .to_string()
        })?;
    let fix = ShellFixInput {
        latitude: fix.latitude,
        longitude: fix.longitude,
        accuracy_meters: fix.accuracy_meters,
    };
    location_client()?
        .record_from_shell(&fix, &token)
        .map_err(agent_err_string)
}

#[tauri::command(rename_all = "snake_case")]
pub fn location_list(
    limit: Option<usize>,
    offset: Option<usize>,
) -> Result<Vec<DeviceLocationRow>, String> {
    location_client()?.samples_list(limit, offset).map_err(agent_err_string)
}

#[tauri::command(rename_all = "snake_case")]
pub fn location_get(sample_id: String) -> Result<DeviceLocationRow, String> {
    location_client()?.sample_get(&sample_id).map_err(agent_err_string)
}

// --- Notes surface (D1-6b-4, read + write) ---
//
// All commands carry rename_all = "snake_case" (Task 9
// lesson): the invoke client sends snake_case params.
fn notes_client() -> Result<NotesClient, String> {
    NotesClient::new(&crate::gateway_endpoint::base_url()).map_err(|e| err_string(&e))
}

#[tauri::command(rename_all = "snake_case")]
pub fn notes_sync(folder: String) -> Result<NoteSyncResult, String> {
    notes_client()?.sync_notes(&folder).map_err(agent_err_string)
}

#[tauri::command(rename_all = "snake_case")]
pub fn notes_list() -> Result<Vec<NoteRow>, String> {
    notes_client()?.list_notes().map_err(agent_err_string)
}

#[tauri::command(rename_all = "snake_case")]
pub fn notes_get(note_id: String) -> Result<NoteRow, String> {
    notes_client()?.get_note(&note_id).map_err(agent_err_string)
}

// D1-6b-4: real note create / append / delete. Each
// write carries the decided digest-bound approval id
// and the client-supplied idempotency key; the gateway
// binds, consumes, and records the Effect + fact row
// (or tombstone). Append 409s `note_changed` when the
// live text moved since the approved base.
#[tauri::command(rename_all = "snake_case")]
pub fn notes_create(
    folder: String,
    name: String,
    body: String,
    idempotency_key: String,
    tool_call_id: Option<String>,
) -> Result<NoteRow, String> {
    notes_client()?
        .create_note(&CreateNoteInput {
            folder,
            name,
            body,
            idempotency_key,
            tool_call_id,
        })
        .map_err(agent_err_string)
}

#[tauri::command(rename_all = "snake_case")]
pub fn notes_append(
    note_id: String,
    text: String,
    base_body_hash: String,
    idempotency_key: String,
    tool_call_id: Option<String>,
) -> Result<NoteRow, String> {
    notes_client()?
        .append_note(
            &note_id,
            &AppendNoteInput {
                text,
                base_body_hash,
                idempotency_key,
                tool_call_id,
            },
        )
        .map_err(agent_err_string)
}

#[tauri::command(rename_all = "snake_case")]
pub fn notes_delete(
    note_id: String,
    tool_call_id: String,
) -> Result<NoteDeleteResponse, String> {
    notes_client()?
        .delete_note(&note_id, &tool_call_id)
        .map_err(agent_err_string)
}

// --- Effects / Executions / Inbox / Assignments / Evidence (P0-R R4) ---
//
// One command per gateway route, each backed by its desktop
// client. Every command carries rename_all = "snake_case"
// (Task 9 lesson: without it, multi-word invoke arguments
// never arrive). Errors use the err_string form, never a
// response body. The returned record types are the desktop
// client types verbatim (they already serialize snake_case),
// so no Out wrappers are needed here.

use agent_desktop::effects_client::{EffectRecord, EffectsClient};
use agent_desktop::executions_client::{ExecutionRecord, ExecutionsClient};
use agent_desktop::inbox_client::{InboxClient, InboxRow};
use agent_desktop::approvals_client::{ApprovalView, ApprovalsClient, EditableMessage};
use agent_desktop::outbox_client::{OutboxClient, OutboxRow};
use agent_desktop::policies_client::{PoliciesClient, PolicyVersionRow};
use agent_desktop::mandates_client::{MandateRow, MandatesClient};
use agent_desktop::assignments_client::{AssignmentRow, AssignmentsClient, TakeoverOutcome};
use agent_desktop::evidence_client::{EvidenceClient, EvidenceRow};

fn effects_client() -> Result<EffectsClient, String> {
    EffectsClient::new(&crate::gateway_endpoint::base_url()).map_err(|e| err_string(&e))
}

fn executions_client() -> Result<ExecutionsClient, String> {
    ExecutionsClient::new(&crate::gateway_endpoint::base_url()).map_err(|e| err_string(&e))
}

fn inbox_client() -> Result<InboxClient, String> {
    InboxClient::new(&crate::gateway_endpoint::base_url()).map_err(|e| err_string(&e))
}

fn approvals_client() -> Result<ApprovalsClient, String> {
    ApprovalsClient::new(&crate::gateway_endpoint::base_url()).map_err(|e| err_string(&e))
}

fn outbox_client() -> Result<OutboxClient, String> {
    OutboxClient::new(&crate::gateway_endpoint::base_url()).map_err(|e| err_string(&e))
}

fn policies_client() -> Result<PoliciesClient, String> {
    PoliciesClient::new(&crate::gateway_endpoint::base_url()).map_err(|e| err_string(&e))
}

fn mandates_client() -> Result<MandatesClient, String> {
    MandatesClient::new(&crate::gateway_endpoint::base_url()).map_err(|e| err_string(&e))
}

fn assignments_client() -> Result<AssignmentsClient, String> {
    AssignmentsClient::new(&crate::gateway_endpoint::base_url()).map_err(|e| err_string(&e))
}

fn evidence_client() -> Result<EvidenceClient, String> {
    EvidenceClient::new(&crate::gateway_endpoint::base_url()).map_err(|e| err_string(&e))
}

#[tauri::command(rename_all = "snake_case")]
pub fn effect_list() -> Result<Vec<EffectRecord>, String> {
    effects_client()?.list().map_err(|e| err_string(&e))
}

#[tauri::command(rename_all = "snake_case")]
pub fn effect_get(effect_id: String) -> Result<EffectRecord, String> {
    effects_client()?.get(&effect_id).map_err(|e| err_string(&e))
}

#[tauri::command(rename_all = "snake_case")]
pub fn effect_reconcile(effect_id: String) -> Result<EffectRecord, String> {
    effects_client()?.reconcile(&effect_id).map_err(|e| err_string(&e))
}

#[tauri::command(rename_all = "snake_case")]
pub fn effect_verify(effect_id: String) -> Result<EvidenceRow, String> {
    effects_client()?.verify(&effect_id).map_err(|e| err_string(&e))
}

#[tauri::command(rename_all = "snake_case")]
pub fn execution_list() -> Result<Vec<ExecutionRecord>, String> {
    executions_client()?.list().map_err(|e| err_string(&e))
}

#[tauri::command(rename_all = "snake_case")]
pub fn execution_get(execution_id: String) -> Result<ExecutionRecord, String> {
    executions_client()?.get(&execution_id).map_err(|e| err_string(&e))
}

#[tauri::command(rename_all = "snake_case")]
pub fn execution_transition(
    execution_id: String,
    status: String,
) -> Result<ExecutionRecord, String> {
    executions_client()?.transition(&execution_id, &status).map_err(|e| err_string(&e))
}

#[tauri::command(rename_all = "snake_case")]
pub fn inbox_list(kind: Option<String>, open_only: bool) -> Result<Vec<InboxRow>, String> {
    inbox_client()?.list(kind.as_deref(), open_only).map_err(|e| err_string(&e))
}

#[tauri::command(rename_all = "snake_case")]
pub fn inbox_get(inbox_id: String) -> Result<InboxRow, String> {
    inbox_client()?.get(&inbox_id).map_err(|e| err_string(&e))
}

#[tauri::command(rename_all = "snake_case")]
pub fn inbox_ack(inbox_id: String) -> Result<InboxRow, String> {
    inbox_client()?.ack(&inbox_id).map_err(|e| err_string(&e))
}

#[tauri::command(rename_all = "snake_case")]
pub fn approvals_list() -> Result<Vec<ApprovalView>, String> {
    approvals_client()?.list().map_err(|e| err_string(&e))
}

#[tauri::command(rename_all = "snake_case")]
pub fn approvals_get(approval_id: String) -> Result<ApprovalView, String> {
    approvals_client()?
        .get(&approval_id)
        .map_err(|e| err_string(&e))
}

#[tauri::command(rename_all = "snake_case")]
pub fn approvals_editable_message(approval_id: String) -> Result<EditableMessage, String> {
    approvals_client()?
        .editable_message(&approval_id)
        .map_err(|e| err_string(&e))
}

#[tauri::command(rename_all = "snake_case")]
pub fn approvals_edit_message(
    approval_id: String,
    message: String,
) -> Result<ApprovalView, String> {
    approvals_client()?
        .edit_message(&approval_id, &message)
        .map_err(|e| err_string(&e))
}

#[tauri::command(rename_all = "snake_case")]
pub fn outbox_list() -> Result<Vec<OutboxRow>, String> {
    outbox_client()?.list().map_err(|e| err_string(&e))
}

#[tauri::command(rename_all = "snake_case")]
pub fn outbox_get(outbox_id: String) -> Result<OutboxRow, String> {
    outbox_client()?.get(&outbox_id).map_err(|e| err_string(&e))
}

#[tauri::command(rename_all = "snake_case")]
pub fn outbox_deliver(outbox_id: String) -> Result<OutboxRow, String> {
    outbox_client()?.deliver(&outbox_id).map_err(|e| err_string(&e))
}

#[tauri::command(rename_all = "snake_case")]
pub fn outbox_requeue(outbox_id: String) -> Result<OutboxRow, String> {
    outbox_client()?.requeue(&outbox_id).map_err(|e| err_string(&e))
}

#[tauri::command(rename_all = "snake_case")]
pub fn outbox_schedule(outbox_id: String, deliver_at_ms: i64) -> Result<OutboxRow, String> {
    outbox_client()?
        .schedule(&outbox_id, deliver_at_ms)
        .map_err(|e| err_string(&e))
}

#[tauri::command(rename_all = "snake_case")]
pub fn policies_versions_list() -> Result<Vec<PolicyVersionRow>, String> {
    policies_client()?.list_versions().map_err(|e| err_string(&e))
}

#[tauri::command(rename_all = "snake_case")]
pub fn mandates_list(
    task_id: Option<String>,
    execution_id: Option<String>,
) -> Result<Vec<MandateRow>, String> {
    mandates_client()?
        .list(task_id.as_deref(), execution_id.as_deref())
        .map_err(|e| err_string(&e))
}

#[tauri::command(rename_all = "snake_case")]
pub fn mandates_get(mandate_id: String) -> Result<MandateRow, String> {
    mandates_client()?.get(&mandate_id).map_err(|e| err_string(&e))
}

#[tauri::command(rename_all = "snake_case")]
pub fn assignment_list() -> Result<Vec<AssignmentRow>, String> {
    assignments_client()?.list().map_err(|e| err_string(&e))
}

#[tauri::command(rename_all = "snake_case")]
pub fn assignment_get(assignment_id: String) -> Result<AssignmentRow, String> {
    assignments_client()?.get(&assignment_id).map_err(|e| err_string(&e))
}

#[tauri::command(rename_all = "snake_case")]
pub fn assignment_takeover(execution_id: String) -> Result<TakeoverOutcome, String> {
    assignments_client()?.takeover(&execution_id).map_err(|e| err_string(&e))
}

#[tauri::command(rename_all = "snake_case")]
pub fn evidence_list() -> Result<Vec<EvidenceRow>, String> {
    evidence_client()?.list().map_err(|e| err_string(&e))
}

#[tauri::command(rename_all = "snake_case")]
pub fn evidence_get(evidence_id: String) -> Result<EvidenceRow, String> {
    evidence_client()?.get(&evidence_id).map_err(|e| err_string(&e))
}

#[tauri::command(rename_all = "snake_case")]
pub fn evidence_export() -> Result<String, String> {
    evidence_client()?.export().map_err(|e| err_string(&e))
}
