//! Search client: Rust shell -> Mock Gateway search
//! surface (R4; GET /api/search, routes_search.rs).
//!
//! Read-only. Mirrors the calendar_client.rs shape:
//! `HttpClient::new(base_url)` behind the mock egress
//! policy, snake_case DTOs, `get_json`. The frontend's
//! `InvokeSearchClient` (R4 W1 fix, Q-W1-04 (a)) calls
//! this through the shell's `search_query` command, so
//! the packaged app reaches the attached gateway
//! (3106 in window validation) instead of the hardcoded
//! 3001 the HTTP client used.

use serde::{Deserialize, Serialize};

use crate::agent_client::AgentError;
use crate::egress::EgressPolicy;
use crate::http_client::HttpClient;
use crate::Result;

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct SearchResult {
    #[serde(default)]
    pub chunk_id: String,
    pub source_type: String,
    pub source_id: String,
    pub native_id: String,
    pub title: String,
    pub snippet: String,
    pub score: f64,
    pub deep_link: String,
    pub occurred_at: i64,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct SearchEnvelope {
    pub query: String,
    pub results: Vec<SearchResult>,
    pub count: usize,
    pub limit: usize,
    pub offset: usize,
}

/// Search parameters. `q` is required; the rest
/// mirror the gateway's query string (routes_search.rs).
#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
pub struct SearchParams {
    pub q: String,
    pub limit: Option<u32>,
    pub offset: Option<u32>,
    pub source: Option<String>,
    pub from_ms: Option<i64>,
    pub to_ms: Option<i64>,
}

/// `base_url` must look like `http://127.0.0.1:3001` and pass
/// the egress allowlist (localhost Mock only).
#[derive(Debug, Clone)]
pub struct SearchClient {
    http: HttpClient,
}

impl SearchClient {
    pub fn new(base_url: &str) -> Result<Self> {
        let policy = EgressPolicy::mock();
        policy.check_url(base_url)?;
        Ok(Self {
            http: HttpClient::new(base_url)?,
        })
    }

    pub fn search(&self, params: &SearchParams) -> std::result::Result<SearchEnvelope, AgentError> {
        let mut path = format!("/api/search?q={}", encode_query(&params.q));
        if let Some(limit) = params.limit {
            path.push_str(&format!("&limit={limit}"));
        }
        if let Some(offset) = params.offset {
            path.push_str(&format!("&offset={offset}"));
        }
        if let Some(source) = &params.source {
            path.push_str(&format!("&source={}", encode_query(source)));
        }
        if let Some(from_ms) = params.from_ms {
            path.push_str(&format!("&from_ms={from_ms}"));
        }
        if let Some(to_ms) = params.to_ms {
            path.push_str(&format!("&to_ms={to_ms}"));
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

    #[test]
    fn query_encoding_covers_spaces_and_unicode() {
        assert_eq!(encode_query("hello world"), "hello%20world");
        assert_eq!(encode_query("a+b"), "a%2Bb");
        assert_eq!(encode_query("你好"), "%E4%BD%A0%E5%A5%BD");
    }

    /// The capture server answers one request with a
    /// canned 200 JSON body and reports the request
    /// line it saw (the agent_client.rs precedent).
    fn spawn_capture_server(
        status: u16,
        body: &str,
    ) -> (u16, mpsc::Receiver<String>) {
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

    #[test]
    fn search_routes_to_the_configured_base_url() {
        let envelope = r#"{"query":"hello","results":[{"chunk_id":"chunk-mail-mail-1-0","source_type":"mail","source_id":"mail-1","native_id":"1","title":"t","snippet":"s","score":0.5,"deep_link":"","occurred_at":7}],"count":1,"limit":50,"offset":0}"#;
        let (port, rx) = spawn_capture_server(200, envelope);
        let client = SearchClient::new(&format!("http://127.0.0.1:{port}")).expect("client");
        let found = client
            .search(&SearchParams {
                q: "hello world".to_string(),
                limit: Some(50),
                ..Default::default()
            })
            .expect("search runs");
        assert_eq!(found.query, "hello");
        assert_eq!(found.count, 1);
        assert_eq!(found.results[0].chunk_id, "chunk-mail-mail-1-0");
        assert_eq!(found.results[0].source_type, "mail");
        let request = rx.recv_timeout(Duration::from_secs(2)).expect("request seen");
        assert!(
            request.starts_with("GET /api/search?q=hello%20world&limit=50 HTTP/1.1"),
            "search must hit the configured endpoint, encoded: {request}"
        );
    }
}
