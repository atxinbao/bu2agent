//! Commitments client: Rust shell -> Mock Gateway
//! commitments surface (R4; GET /api/commitments +
//! POST /api/commitments/{edge_id}/confirm,
//! routes_commitments.rs).
//!
//! Read list + the per-item confirm flow. Mirrors the
//! calendar_client.rs shape (`HttpClient::new(base_url)`
//! behind the mock egress policy, snake_case DTOs).
//! The frontend's `InvokeCommitmentsClient` (R4 W1 fix,
//! Q-W1-04 (a)) calls this through the shell's
//! `commitments_list` / `commitments_confirm` commands,
//! so the packaged app reaches the attached gateway
//! instead of the hardcoded 3001 the HTTP client used.
//!
//! Confirm errors keep the gateway's structured shape:
//! a non-2xx answer parses the body's `error` code and
//! `approval_id` into `CommitmentsConflict` (the 409
//! `approval_rejected` / `edge_not_candidate` /
//! `effect_blocked` cases and the 404 `edge_not_found`
//! case), so the Tauri command can encode them as the
//! marker string `commitments_error:{status}:{code}:{approval_id}`
//! (the `approval_pending:<tool_call_id>` precedent)
//! and the TS invoke client can throw the same
//! `CommitmentsError` the HTTP client throws. Only a
//! transport failure or an undecodable success body is
//! a plain `AgentError`.

use serde::{Deserialize, Serialize};

use crate::agent_client::AgentError;
use crate::egress::EgressPolicy;
use crate::http_client::{transport_error, HttpClient};
use crate::{Result, UnifiedError};

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CommitmentEdge {
    pub edge_id: String,
    pub edge_type: String,
    pub subject_kind: String,
    pub subject_id: String,
    pub subject_display: String,
    pub object_kind: String,
    pub object_id: String,
    pub object_display: String,
    pub due_ms: Option<i64>,
    pub snippet: Option<String>,
    pub source_type: String,
    pub source_id: String,
    pub rule_id: Option<String>,
    pub created_at: i64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CommitmentsEnvelope {
    pub edges: Vec<CommitmentEdge>,
    pub count: usize,
    pub limit: usize,
    pub offset: usize,
}

/// List parameters. Mirrors the gateway's query string
/// (routes_commitments.rs): `status`, `overdue` (1 =
/// overdue only), `limit`, `offset`.
#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
pub struct ListCommitmentsParams {
    pub status: Option<String>,
    pub overdue: Option<i64>,
    pub limit: Option<u32>,
    pub offset: Option<u32>,
}

/// One confirm answer. `effect_id` and `replayed` are
/// absent on the pending answer, so they default.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ConfirmResult {
    pub status: String,
    pub approval_id: Option<String>,
    #[serde(default)]
    pub effect_id: Option<String>,
    pub edge_id: String,
    #[serde(default)]
    pub replayed: bool,
}

/// A structured gateway refusal to confirm: the HTTP
/// status plus the body's machine `error` code and,
/// when the gateway names one, the approval id.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CommitmentsConflict {
    pub status: u16,
    pub error_code: Option<String>,
    pub approval_id: Option<String>,
}

/// Confirm failure: either the gateway refused with a
/// structured error, or the call never completed.
#[derive(Debug)]
pub enum ConfirmError {
    Transport(AgentError),
    Conflict(CommitmentsConflict),
}

impl From<AgentError> for ConfirmError {
    fn from(e: AgentError) -> Self {
        ConfirmError::Transport(e)
    }
}

impl From<UnifiedError> for ConfirmError {
    fn from(e: UnifiedError) -> Self {
        ConfirmError::Transport(AgentError::Unified(e))
    }
}

/// `base_url` must look like `http://127.0.0.1:3001` and pass
/// the egress allowlist (localhost Mock only).
#[derive(Debug, Clone)]
pub struct CommitmentsClient {
    http: HttpClient,
}

impl CommitmentsClient {
    pub fn new(base_url: &str) -> Result<Self> {
        let policy = EgressPolicy::mock();
        policy.check_url(base_url)?;
        Ok(Self {
            http: HttpClient::new(base_url)?,
        })
    }

    pub fn list(
        &self,
        params: &ListCommitmentsParams,
    ) -> std::result::Result<CommitmentsEnvelope, AgentError> {
        let mut path = "/api/commitments".to_string();
        let mut query = String::new();
        if let Some(status) = &params.status {
            query.push_str(&format!("status={}", encode_query(status)));
        }
        if let Some(overdue) = params.overdue {
            if !query.is_empty() {
                query.push('&');
            }
            query.push_str(&format!("overdue={overdue}"));
        }
        if let Some(limit) = params.limit {
            if !query.is_empty() {
                query.push('&');
            }
            query.push_str(&format!("limit={limit}"));
        }
        if let Some(offset) = params.offset {
            if !query.is_empty() {
                query.push('&');
            }
            query.push_str(&format!("offset={offset}"));
        }
        if !query.is_empty() {
            path.push('?');
            path.push_str(&query);
        }
        Ok(self.http.get_json(&path)?)
    }

    pub fn confirm(&self, edge_id: &str) -> std::result::Result<ConfirmResult, ConfirmError> {
        let path = format!(
            "/api/commitments/{}/confirm",
            encode_query(edge_id)
        );
        let (status, body) = self.http.request("POST", &path, None)?;
        if (200..300).contains(&status) {
            return serde_json::from_str(&body)
                .map_err(|_| ConfirmError::Transport(AgentError::Unified(transport_error(
                    "mock gateway returned invalid JSON",
                ))));
        }
        let parsed: serde_json::Value =
            serde_json::from_str(&body).unwrap_or(serde_json::Value::Null);
        Err(ConfirmError::Conflict(CommitmentsConflict {
            status,
            error_code: parsed
                .get("error")
                .and_then(|v| v.as_str())
                .map(str::to_string),
            approval_id: parsed
                .get("approval_id")
                .and_then(|v| v.as_str())
                .map(str::to_string),
        }))
    }
}

/// Minimal query percent-encoding (no urlencoding crate in
/// this workspace): unreserved ASCII passes through, every
/// other byte is %XX. The chat_records_client.rs /
/// contacts_client.rs precedent.
fn encode_query(query: &str) -> String {
    let mut out = String::new();
    for byte in query.bytes() {
        match byte {
            b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'_' | b'.' | b'~' => {
                out.push(byte as char)
            }
            _ => out.push_str(&format!("%{byte:02X}")),
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::{Read, Write};
    use std::net::TcpListener;
    use std::sync::mpsc;
    use std::time::Duration;

    /// The capture server answers one request with a
    /// canned status + JSON body and reports the request
    /// line it saw (the agent_client.rs precedent).
    fn spawn_capture_server(status: u16, body: &str) -> (u16, mpsc::Receiver<String>) {
        let listener = TcpListener::bind("127.0.0.1:0").expect("bind capture server");
        let port = listener.local_addr().expect("capture port").port();
        let body = body.to_string();
        let (tx, rx) = mpsc::channel();
        std::thread::spawn(move || {
            let (mut stream, _) = listener.accept().expect("capture accept");
            let _ = stream.set_read_timeout(Some(Duration::from_secs(2)));
            let mut buf = Vec::new();
            let mut chunk = [0u8; 1024];
            loop {
                match stream.read(&mut chunk) {
                    Ok(0) => break,
                    Ok(n) => {
                        buf.extend_from_slice(&chunk[..n]);
                        if buf.windows(4).any(|w| w == b"\r\n\r\n") {
                            break;
                        }
                    }
                    Err(_) => break,
                }
            }
            let text = String::from_utf8_lossy(&buf).into_owned();
            let _ = tx.send(text);
            let reason = if status == 200 { "OK" } else { "Error" };
            let _ = write!(
                stream,
                "HTTP/1.1 {status} {reason}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                body.len(),
                body
            );
        });
        (port, rx)
    }

    fn edge_json() -> &'static str {
        r#"{"edge_id":"edge-1","edge_type":"promised_to_send","subject_kind":"person","subject_id":"p1","subject_display":"Dan","object_kind":"person","object_id":"p2","object_display":"Me","due_ms":null,"snippet":null,"source_type":"mail","source_id":"mail-1","rule_id":null,"created_at":7}"#
    }

    #[test]
    fn list_routes_to_the_configured_base_url() {
        let envelope = format!(
            r#"{{"edges":[{0}],"count":1,"limit":50,"offset":0}}"#,
            edge_json()
        );
        let (port, rx) = spawn_capture_server(200, &envelope);
        let client = CommitmentsClient::new(&format!("http://127.0.0.1:{port}")).expect("client");
        let found = client
            .list(&ListCommitmentsParams {
                status: Some("candidate".to_string()),
                ..Default::default()
            })
            .expect("list runs");
        assert_eq!(found.count, 1);
        assert_eq!(found.edges[0].edge_id, "edge-1");
        let request = rx.recv_timeout(Duration::from_secs(2)).expect("request seen");
        assert!(
            request.starts_with("GET /api/commitments?status=candidate HTTP/1.1"),
            "list must hit the configured endpoint: {request}"
        );
    }

    #[test]
    fn confirm_pending_answer_decodes_without_effect_or_replay() {
        let (port, rx) = spawn_capture_server(
            200,
            r#"{"status":"pending","approval_id":"approval-1","edge_id":"edge-1"}"#,
        );
        let client = CommitmentsClient::new(&format!("http://127.0.0.1:{port}")).expect("client");
        let result = client.confirm("edge-1").expect("confirm runs");
        assert_eq!(result.status, "pending");
        assert_eq!(result.approval_id.as_deref(), Some("approval-1"));
        assert_eq!(result.effect_id, None);
        assert!(!result.replayed);
        let request = rx.recv_timeout(Duration::from_secs(2)).expect("request seen");
        assert!(
            request.starts_with("POST /api/commitments/edge-1/confirm HTTP/1.1"),
            "confirm must hit the configured endpoint: {request}"
        );
    }

    #[test]
    fn confirm_rejected_approval_maps_to_the_structured_conflict() {
        let (port, _rx) = spawn_capture_server(
            409,
            r#"{"error":"approval_rejected","approval_id":"approval-1","edge_id":"edge-1"}"#,
        );
        let client = CommitmentsClient::new(&format!("http://127.0.0.1:{port}")).expect("client");
        match client.confirm("edge-1") {
            Err(ConfirmError::Conflict(conflict)) => {
                assert_eq!(conflict.status, 409);
                assert_eq!(conflict.error_code.as_deref(), Some("approval_rejected"));
                assert_eq!(conflict.approval_id.as_deref(), Some("approval-1"));
            }
            other => panic!("expected a 409 conflict, got {other:?}"),
        }
    }

    #[test]
    fn confirm_non_candidate_maps_to_a_conflict_without_approval() {
        let (port, _rx) = spawn_capture_server(
            409,
            r#"{"error":"edge_not_candidate","edge_id":"edge-1","status":"confirmed"}"#,
        );
        let client = CommitmentsClient::new(&format!("http://127.0.0.1:{port}")).expect("client");
        match client.confirm("edge-1") {
            Err(ConfirmError::Conflict(conflict)) => {
                assert_eq!(conflict.status, 409);
                assert_eq!(conflict.error_code.as_deref(), Some("edge_not_candidate"));
                assert_eq!(conflict.approval_id, None);
            }
            other => panic!("expected a 409 conflict, got {other:?}"),
        }
    }
}
