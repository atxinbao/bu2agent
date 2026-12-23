//! Entities client: Rust shell -> Mock Gateway entity
//! surface (R4; GET /api/entities, routes_entities.rs).
//!
//! Read-only. Mirrors the calendar_client.rs shape:
//! `HttpClient::new(base_url)` behind the mock egress
//! policy, snake_case DTOs, `get_json`. The frontend's
//! `InvokeEntitiesClient` (R4 W1 fix, Q-W1-04 (a))
//! calls this through the shell's `entities_list`
//! command, so the packaged app reaches the attached
//! gateway instead of the hardcoded 3001 the HTTP
//! client used.

use serde::{Deserialize, Serialize};

use crate::agent_client::AgentError;
use crate::egress::EgressPolicy;
use crate::http_client::HttpClient;
use crate::Result;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct EntityIdentifier {
    pub kind: String,
    pub value_normalized: String,
    pub source_type: String,
    pub source_id: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct EntitySummary {
    pub entity_id: String,
    pub display_name: String,
    pub organization: Option<String>,
    pub job_title: Option<String>,
    pub created_at: i64,
    pub updated_at: i64,
    pub deleted: bool,
    pub identifiers: Vec<EntityIdentifier>,
    pub link_count: usize,
    pub valid_edge_count: usize,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct EntitiesEnvelope {
    pub entities: Vec<EntitySummary>,
    pub count: usize,
    pub limit: usize,
    pub offset: usize,
}

/// List parameters. Mirrors the gateway's query string
/// (routes_entities.rs): `q`, `limit`, `offset`.
#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
pub struct ListEntitiesParams {
    pub q: Option<String>,
    pub limit: Option<u32>,
    pub offset: Option<u32>,
}

/// `base_url` must look like `http://127.0.0.1:3001` and pass
/// the egress allowlist (localhost Mock only).
#[derive(Debug, Clone)]
pub struct EntitiesClient {
    http: HttpClient,
}

impl EntitiesClient {
    pub fn new(base_url: &str) -> Result<Self> {
        let policy = EgressPolicy::mock();
        policy.check_url(base_url)?;
        Ok(Self {
            http: HttpClient::new(base_url)?,
        })
    }

    pub fn list(
        &self,
        params: &ListEntitiesParams,
    ) -> std::result::Result<EntitiesEnvelope, AgentError> {
        let mut path = "/api/entities".to_string();
        let mut query = String::new();
        if let Some(q) = &params.q {
            query.push_str(&format!("q={}", encode_query(q)));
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
    /// canned 200 JSON body and reports the request
    /// line it saw (the agent_client.rs precedent).
    fn spawn_capture_server(body: &str) -> (u16, mpsc::Receiver<String>) {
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
            let _ = write!(
                stream,
                "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                body.len(),
                body
            );
        });
        (port, rx)
    }

    #[test]
    fn list_routes_to_the_configured_base_url() {
        let envelope = r#"{"entities":[{"entity_id":"e1","display_name":"Dan","organization":null,"job_title":null,"created_at":1,"updated_at":2,"deleted":false,"identifiers":[],"link_count":0,"valid_edge_count":0}],"count":1,"limit":50,"offset":0}"#;
        let (port, rx) = spawn_capture_server(envelope);
        let client = EntitiesClient::new(&format!("http://127.0.0.1:{port}")).expect("client");
        let found = client
            .list(&ListEntitiesParams {
                q: Some("dan".to_string()),
                ..Default::default()
            })
            .expect("list runs");
        assert_eq!(found.count, 1);
        assert_eq!(found.entities[0].entity_id, "e1");
        let request = rx.recv_timeout(Duration::from_secs(2)).expect("request seen");
        assert!(
            request.starts_with("GET /api/entities?q=dan HTTP/1.1"),
            "list must hit the configured endpoint: {request}"
        );
    }
}
