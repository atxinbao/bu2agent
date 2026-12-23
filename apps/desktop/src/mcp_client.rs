//! MCP summary client: Rust shell -> Mock Gateway MCP
//! audit surface (R4, Q-R4-05(b); GET /api/mcp/summary,
//! routes_commitments.rs).
//!
//! Read-only. Mirrors the calendar_client.rs shape:
//! `HttpClient::new(base_url)` behind the mock egress
//! policy, snake_case DTOs, `get_json`. The frontend's
//! `InvokeMcpClient` (R4 W1 fix, Q-W1-04 (a)) calls
//! this through the shell's `mcp_summary` command, so
//! the packaged app reaches the attached gateway
//! instead of the hardcoded 3001 the HTTP client used.

use serde::{Deserialize, Serialize};

use crate::agent_client::AgentError;
use crate::egress::EgressPolicy;
use crate::http_client::HttpClient;
use crate::Result;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct McpSummary {
    pub reads_24h: usize,
    pub writes_24h: usize,
    pub last_write_status: Option<String>,
    pub last_write_at: Option<i64>,
}

/// `base_url` must look like `http://127.0.0.1:3001` and pass
/// the egress allowlist (localhost Mock only).
#[derive(Debug, Clone)]
pub struct McpClient {
    http: HttpClient,
}

impl McpClient {
    pub fn new(base_url: &str) -> Result<Self> {
        let policy = EgressPolicy::mock();
        policy.check_url(base_url)?;
        Ok(Self {
            http: HttpClient::new(base_url)?,
        })
    }

    pub fn summary(&self) -> std::result::Result<McpSummary, AgentError> {
        Ok(self.http.get_json("/api/mcp/summary")?)
    }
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
    fn summary_routes_to_the_configured_base_url() {
        let (port, rx) = spawn_capture_server(
            r#"{"reads_24h":6,"writes_24h":5,"last_write_status":"completed","last_write_at":42}"#,
        );
        let client = McpClient::new(&format!("http://127.0.0.1:{port}")).expect("client");
        let summary = client.summary().expect("summary runs");
        assert_eq!(summary.reads_24h, 6);
        assert_eq!(summary.writes_24h, 5);
        assert_eq!(summary.last_write_status.as_deref(), Some("completed"));
        assert_eq!(summary.last_write_at, Some(42));
        let request = rx.recv_timeout(Duration::from_secs(2)).expect("request seen");
        assert!(
            request.starts_with("GET /api/mcp/summary HTTP/1.1"),
            "summary must hit the configured endpoint: {request}"
        );
    }
}
