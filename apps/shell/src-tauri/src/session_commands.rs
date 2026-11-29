//! Tauri commands for workbench sessions (Round 3, 3a).
//!
//! Thin forwarding to the desktop SessionClient over the shared
//! gateway endpoint: no state machine lives here, and sending
//! never auto-approves or resumes anything else. Invoke argument
//! keys are snake_case, matching the frontend clients.

use agent_desktop::session_client::{SessionClient, SessionRecord, SessionStreamStart, SessionSummary};
use agent_desktop::UnifiedError;

use crate::gateway_endpoint;

fn err_string(error: &UnifiedError) -> String {
    format!("{:?}: {}", error.code, error.redacted_detail)
}

fn client() -> Result<SessionClient, String> {
    SessionClient::new(&gateway_endpoint::base_url()).map_err(|e| err_string(&e))
}

#[tauri::command(rename_all = "snake_case")]
pub fn session_create(title: Option<String>) -> Result<SessionRecord, String> {
    client()?.create(title.as_deref()).map_err(|e| err_string(&e))
}

#[tauri::command(rename_all = "snake_case")]
pub fn session_list() -> Result<Vec<SessionSummary>, String> {
    client()?.list().map_err(|e| err_string(&e))
}

#[tauri::command(rename_all = "snake_case")]
pub fn session_get(session_id: String) -> Result<SessionRecord, String> {
    client()?.get(&session_id).map_err(|e| err_string(&e))
}

#[tauri::command(rename_all = "snake_case")]
pub fn session_send(session_id: String, text: String) -> Result<SessionRecord, String> {
    client()?.send(&session_id, &text).map_err(|e| err_string(&e))
}

/// ST-2: start a streaming send. Returns the stream start
/// (202) or, with no key, the echo record (200) — the
/// same two shapes the HTTP gateway returns.
#[tauri::command(rename_all = "snake_case")]
pub fn session_send_stream(session_id: String, text: String) -> Result<SessionStreamStart, String> {
    client()?.send_stream(&session_id, &text).map_err(|e| err_string(&e))
}

#[tauri::command(rename_all = "snake_case")]
pub fn session_delete(session_id: String) -> Result<(), String> {
    client()?.delete(&session_id).map_err(|e| err_string(&e))
}

#[tauri::command(rename_all = "snake_case")]
pub fn session_list_including_archived() -> Result<Vec<SessionSummary>, String> {
    client()?.list_including_archived().map_err(|e| err_string(&e))
}

#[tauri::command(rename_all = "snake_case")]
pub fn session_pin(session_id: String) -> Result<SessionSummary, String> {
    client()?.pin(&session_id).map_err(|e| err_string(&e))
}

#[tauri::command(rename_all = "snake_case")]
pub fn session_unpin(session_id: String) -> Result<SessionSummary, String> {
    client()?.unpin(&session_id).map_err(|e| err_string(&e))
}

#[tauri::command(rename_all = "snake_case")]
pub fn session_archive(session_id: String) -> Result<SessionSummary, String> {
    client()?.archive(&session_id).map_err(|e| err_string(&e))
}

#[tauri::command(rename_all = "snake_case")]
pub fn session_unarchive(session_id: String) -> Result<SessionSummary, String> {
    client()?.unarchive(&session_id).map_err(|e| err_string(&e))
}

#[tauri::command(rename_all = "snake_case")]
pub fn session_rename(session_id: String, title: String) -> Result<SessionSummary, String> {
    client()?.rename(&session_id, &title).map_err(|e| err_string(&e))
}
