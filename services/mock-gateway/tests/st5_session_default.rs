//! ST-5 (S-10) session default tests: `POST /sessions/send`
//! without a `stream` field now streams (202 + stream_id),
//! explicit `stream: false` keeps the non-streaming path
//! byte for byte, explicit `stream: true` is unchanged, and
//! the no-key echo still answers synchronously (200).
//! Expected texts and usage numbers are written by hand
//! from the canned payloads below, not copied from the
//! code's output. The fake key is `test-key`; no real
//! credential is used anywhere.

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use mock_gateway::deepseek::{DeepSeekClient, DeepSeekConfig, DeepSeekCredentialBroker};
use mock_gateway::policy_store::NetworkRule;
use mock_gateway::server::{app, AppState};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};

fn temp_root(name: &str) -> std::path::PathBuf {
    let dir = std::env::temp_dir().join(format!("mock-st5-{name}-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).expect("create temp dir");
    dir
}

async fn start_server(state: AppState) -> (std::net::SocketAddr, tokio::task::JoinHandle<()>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind test listener");
    let addr = listener.local_addr().expect("test listener addr");
    let handle = tokio::spawn(async move {
        axum::serve(listener, app(state)).await.expect("serve test server");
    });
    (addr, handle)
}

async fn raw(addr: std::net::SocketAddr, request: &str) -> (String, String) {
    let mut stream = TcpStream::connect(addr).await.expect("connect test server");
    stream.write_all(request.as_bytes()).await.expect("write test request");
    let mut buf = Vec::new();
    stream.read_to_end(&mut buf).await.expect("read test response");
    let text = String::from_utf8_lossy(&buf).into_owned();
    let (head, body) = text.split_once("\r\n\r\n").unwrap_or((&text, ""));
    (head.lines().next().unwrap_or("").to_string(), body.to_string())
}

async fn call(addr: std::net::SocketAddr, method: &str, path: &str, body: &str) -> (u16, serde_json::Value) {
    let request = format!(
        "{method} {path} HTTP/1.1\r\nHost: x\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
        body.len()
    );
    let (head, resp_body) = raw(addr, &request).await;
    let status = head.split_whitespace().nth(1).and_then(|c| c.parse().ok()).unwrap_or(0);
    let value: serde_json::Value = serde_json::from_str(&resp_body).unwrap_or(serde_json::Value::Null);
    (status, value)
}

fn find_subslice(haystack: &[u8], needle: &[u8]) -> Option<usize> {
    haystack.windows(needle.len()).position(|w| w == needle)
}

fn sse_head() -> &'static str {
    "HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nCache-Control: no-cache\r\nConnection: close\r\n\r\n"
}

fn sse_chunk(json: &str) -> String {
    format!("data: {json}\n\n")
}

/// Slow fake: writes one complete SSE chunk per write,
/// sleeping `delay_ms` between chunks, so the test can
/// observe the in-flight stream before it settles.
async fn start_fake_sse_slow(
    chunks: &[String],
    delay_ms: u64,
) -> (
    std::net::SocketAddr,
    Arc<Mutex<String>>,
    Arc<AtomicUsize>,
    tokio::task::JoinHandle<()>,
) {
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind fake sse");
    let addr = listener.local_addr().expect("fake sse addr");
    let seen = Arc::new(Mutex::new(String::new()));
    let seen_clone = seen.clone();
    let connections = Arc::new(AtomicUsize::new(0));
    let connections_clone = connections.clone();
    let chunks = chunks.to_vec();
    let handle = tokio::spawn(async move {
        let Ok((mut socket, _)) = listener.accept().await else {
            return;
        };
        connections_clone.fetch_add(1, Ordering::SeqCst);
        let mut buf = Vec::new();
        let mut chunk = [0u8; 4096];
        let mut header_end = None;
        let mut content_length = 0usize;
        while header_end.is_none() {
            let Ok(n) = socket.read(&mut chunk).await else {
                return;
            };
            if n == 0 {
                return;
            }
            buf.extend_from_slice(&chunk[..n]);
            if let Some(pos) = find_subslice(&buf, b"\r\n\r\n") {
                header_end = Some(pos + 4);
                let head_text = String::from_utf8_lossy(&buf[..pos]).into_owned();
                for line in head_text.lines().skip(1) {
                    if let Some((name, value)) = line.split_once(':') {
                        if name.trim().eq_ignore_ascii_case("content-length") {
                            content_length = value.trim().parse().unwrap_or(0);
                        }
                    }
                }
            }
        }
        let end = header_end.expect("header end") + content_length;
        while buf.len() < end {
            let Ok(n) = socket.read(&mut chunk).await else {
                return;
            };
            if n == 0 {
                return;
            }
            buf.extend_from_slice(&chunk[..n]);
        }
        *seen_clone.lock().expect("seen lock") = String::from_utf8_lossy(&buf).into_owned();
        if socket.write_all(sse_head().as_bytes()).await.is_err() {
            return;
        }
        for piece in &chunks {
            if socket.write_all(piece.as_bytes()).await.is_err() {
                return;
            }
            let _ = socket.flush().await;
            tokio::time::sleep(Duration::from_millis(delay_ms)).await;
        }
    });
    (addr, seen, connections, handle)
}

/// One-shot fake JSON provider: reads one POST, records
/// it, then answers with the canned completion body.
async fn start_fake_json(
    body: &str,
) -> (
    std::net::SocketAddr,
    Arc<Mutex<String>>,
    tokio::task::JoinHandle<()>,
) {
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind fake json");
    let addr = listener.local_addr().expect("fake json addr");
    let seen = Arc::new(Mutex::new(String::new()));
    let seen_clone = seen.clone();
    let body = body.to_string();
    let handle = tokio::spawn(async move {
        let Ok((mut socket, _)) = listener.accept().await else {
            return;
        };
        let mut buf = Vec::new();
        let mut chunk = [0u8; 4096];
        let mut header_end = None;
        let mut content_length = 0usize;
        while header_end.is_none() {
            let Ok(n) = socket.read(&mut chunk).await else {
                return;
            };
            if n == 0 {
                return;
            }
            buf.extend_from_slice(&chunk[..n]);
            if let Some(pos) = find_subslice(&buf, b"\r\n\r\n") {
                header_end = Some(pos + 4);
                let head_text = String::from_utf8_lossy(&buf[..pos]).into_owned();
                for line in head_text.lines().skip(1) {
                    if let Some((name, value)) = line.split_once(':') {
                        if name.trim().eq_ignore_ascii_case("content-length") {
                            content_length = value.trim().parse().unwrap_or(0);
                        }
                    }
                }
            }
        }
        let end = header_end.expect("header end") + content_length;
        while buf.len() < end {
            let Ok(n) = socket.read(&mut chunk).await else {
                return;
            };
            if n == 0 {
                return;
            }
            buf.extend_from_slice(&chunk[..n]);
        }
        *seen_clone.lock().expect("seen lock") = String::from_utf8_lossy(&buf).into_owned();
        let response = format!(
            "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
            body.len(),
            body
        );
        let _ = socket.write_all(response.as_bytes()).await;
    });
    (addr, seen, handle)
}

fn configured_state(
    files_root: std::path::PathBuf,
    sessions_path: std::path::PathBuf,
    stream_path: std::path::PathBuf,
    fake_addr: std::net::SocketAddr,
    rules: Arc<Mutex<Option<Vec<NetworkRule>>>>,
) -> AppState {
    let config = DeepSeekConfig {
        base_url: format!("http://{fake_addr}"),
        model: "deepseek-flash".to_string(),
    };
    let client = DeepSeekClient::new(config, DeepSeekCredentialBroker::test_key("test-key"))
        .with_network_rules(rules);
    AppState::with_files_root_and_approvals(files_root, None)
        .with_deepseek(client)
        .with_sessions_path(sessions_path)
        .with_stream_state_path(stream_path)
}

fn disabled_state(
    files_root: std::path::PathBuf,
    sessions_path: std::path::PathBuf,
    stream_path: std::path::PathBuf,
) -> AppState {
    AppState::with_files_root_and_approvals(files_root, None)
        .with_sessions_path(sessions_path)
        .with_stream_state_path(stream_path)
}

async fn create_session(addr: std::net::SocketAddr) -> String {
    let (_, created) = call(addr, "POST", "/sessions/create", r#"{"title":"st5"}"#).await;
    created["session_id"].as_str().expect("session_id").to_string()
}

async fn get_session(addr: std::net::SocketAddr, session_id: &str) -> serde_json::Value {
    let (status, record) = call(addr, "GET", &format!("/sessions/get?session_id={session_id}"), "").await;
    assert_eq!(status, 200, "get session must succeed");
    record
}

/// Poll the session until an assistant turn appears, or
/// the deadline (seconds) passes.
async fn wait_for_assistant_turn(
    addr: std::net::SocketAddr,
    session_id: &str,
    deadline_secs: u64,
) -> Option<serde_json::Value> {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(deadline_secs);
    while tokio::time::Instant::now() < deadline {
        let record = get_session(addr, session_id).await;
        if let Some(turns) = record["turns"].as_array() {
            if let Some(turn) = turns.iter().find(|t| t["role"] == "assistant") {
                return Some(turn.clone());
            }
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    None
}

/// Canned sequence, ST-0 shape: reasoning first, then
/// content in two chunks, final chunk with finish_reason
/// "stop" + usage, then [DONE]. Hand-computed
/// expectations: text "Hello world", reasoning "think",
/// usage 10 / 4 / 2.
fn slow_chunks() -> Vec<String> {
    vec![
        sse_chunk(r#"{"choices":[{"delta":{"role":"assistant","reasoning_content":"think"},"finish_reason":null}]}"#),
        sse_chunk(r#"{"choices":[{"delta":{"content":"Hello"},"finish_reason":null}]}"#),
        sse_chunk(r#"{"choices":[{"delta":{"content":" world"},"finish_reason":null}]}"#),
        sse_chunk(r#"{"choices":[{"delta":{},"finish_reason":"stop"}],"usage":{"prompt_tokens":10,"completion_tokens":4,"completion_tokens_details":{"reasoning_tokens":2}}}"#),
        "data: [DONE]\n\n".to_string(),
    ]
}

#[tokio::test]
async fn st5_default_send_streams_and_settles() {
    let (fake_addr, seen, _connections, fake) = start_fake_sse_slow(&slow_chunks(), 400).await;
    let dir = temp_root("default");
    let state = configured_state(
        dir.clone(),
        dir.join("sessions.jsonl"),
        dir.join("stream.jsonl"),
        fake_addr,
        Arc::new(Mutex::new(None)),
    );
    let (addr, server) = start_server(state).await;
    let session_id = create_session(addr).await;

    // No `stream` field: ST-5 default is streaming.
    let (status, started) = call(
        addr,
        "POST",
        "/sessions/send",
        &format!(r#"{{"session_id":"{session_id}","text":"hello"}}"#),
    )
    .await;
    assert_eq!(status, 202, "default send must return 202: {started}");
    assert_eq!(started["stream_id"].as_str(), Some("stream-1"));
    assert_eq!(started["session_id"].as_str(), Some(session_id.as_str()));
    assert!(started["turns"].is_null(), "default send must not return a record: {started}");

    let turn = wait_for_assistant_turn(addr, &session_id, 15)
        .await
        .expect("assistant turn must settle");
    assert_eq!(turn["text"].as_str(), Some("Hello world"));
    assert_eq!(turn["finish_reason"].as_str(), Some("stop"));
    assert_eq!(turn["model"].as_str(), Some("deepseek-flash"));
    assert_eq!(turn["reasoning"].as_str(), Some("think"));
    assert_eq!(turn["usage_prompt_tokens"].as_u64(), Some(10));
    assert_eq!(turn["usage_completion_tokens"].as_u64(), Some(4));
    assert_eq!(turn["usage_reasoning_tokens"].as_u64(), Some(2));

    // The provider request really was a stream request.
    let request = seen.lock().expect("seen lock").clone();
    assert!(request.contains("\"stream\":true"), "request must carry stream:true: {request}");

    fake.abort();
    server.abort();
}

#[tokio::test]
async fn st5_explicit_stream_false_returns_full_record() {
    // Canned JSON completion, model_smoke shape:
    // assistant text "stub reply", finish "stop".
    let canned = r#"{"choices":[{"message":{"content":"stub reply"},"finish_reason":"stop"}]}"#;
    let (fake_addr, seen, fake) = start_fake_json(canned).await;
    let dir = temp_root("explicit-false");
    let state = configured_state(
        dir.clone(),
        dir.join("sessions.jsonl"),
        dir.join("stream.jsonl"),
        fake_addr,
        Arc::new(Mutex::new(None)),
    );
    let (addr, server) = start_server(state).await;
    let session_id = create_session(addr).await;

    let (status, sent) = call(
        addr,
        "POST",
        "/sessions/send",
        &format!(r#"{{"session_id":"{session_id}","text":"hello","stream":false}}"#),
    )
    .await;
    assert_eq!(status, 200, "explicit stream:false must return 200: {sent}");
    let turns = sent["turns"].as_array().expect("turns array");
    assert_eq!(turns.len(), 2);
    assert_eq!(turns[0]["role"], "user");
    assert_eq!(turns[0]["text"], "hello");
    assert_eq!(turns[1]["role"], "assistant");
    assert_eq!(turns[1]["text"], "stub reply");
    assert_eq!(turns[1]["model"].as_str(), Some("deepseek-flash"));
    assert_eq!(turns[1]["finish_reason"].as_str(), Some("stop"));

    // The provider request really was a non-stream request.
    let request = seen.lock().expect("seen lock").clone();
    assert!(request.contains("\"stream\":false"), "request must carry stream:false: {request}");

    fake.abort();
    server.abort();
}

#[tokio::test]
async fn st5_explicit_stream_true_unchanged() {
    let (fake_addr, _seen, _connections, fake) = start_fake_sse_slow(&slow_chunks(), 400).await;
    let dir = temp_root("explicit-true");
    let state = configured_state(
        dir.clone(),
        dir.join("sessions.jsonl"),
        dir.join("stream.jsonl"),
        fake_addr,
        Arc::new(Mutex::new(None)),
    );
    let (addr, server) = start_server(state).await;
    let session_id = create_session(addr).await;

    let (status, started) = call(
        addr,
        "POST",
        "/sessions/send",
        &format!(r#"{{"session_id":"{session_id}","text":"hello","stream":true}}"#),
    )
    .await;
    assert_eq!(status, 202, "explicit stream:true must return 202: {started}");
    assert_eq!(started["stream_id"].as_str(), Some("stream-1"));

    let turn = wait_for_assistant_turn(addr, &session_id, 15)
        .await
        .expect("assistant turn must settle");
    assert_eq!(turn["text"].as_str(), Some("Hello world"));
    assert_eq!(turn["finish_reason"].as_str(), Some("stop"));

    fake.abort();
    server.abort();
}

#[tokio::test]
async fn st5_no_key_echo_still_returns_record() {
    // No key, no fake provider: S-12 echo answers
    // synchronously with a full record, whatever the
    // (absent) stream flag is.
    let dir = temp_root("echo");
    let state = disabled_state(
        dir.clone(),
        dir.join("sessions.jsonl"),
        dir.join("stream.jsonl"),
    );
    let (addr, server) = start_server(state).await;
    let session_id = create_session(addr).await;

    let (status, sent) = call(
        addr,
        "POST",
        "/sessions/send",
        &format!(r#"{{"session_id":"{session_id}","text":"hello echo"}}"#),
    )
    .await;
    assert_eq!(status, 200, "no-key echo must return 200: {sent}");
    let turns = sent["turns"].as_array().expect("turns array");
    assert_eq!(turns.len(), 2);
    assert_eq!(turns[0]["role"], "user");
    assert_eq!(turns[0]["text"], "hello echo");
    assert_eq!(turns[1]["role"], "assistant");
    assert_eq!(turns[1]["text"], "hello echo");
    assert!(turns[1]["model"].is_null());

    server.abort();
}
