//! ST-2 session streaming tests: `POST /sessions/send`
//! with `stream: true` against a canned-SSE fake provider
//! on 127.0.0.1. The fake key is `test-key`; no real
//! credential is used anywhere. Expected texts, event ids
//! and usage numbers are written by hand from the canned
//! payloads below, not copied from the code's output.
//!
//! Fake shape follows `sse_smoke.rs` (one-shot TCP fake
//! that reads one POST, records it, writes the head +
//! body in small pieces); the hold variant additionally
//! waits after the first chunk so the test can cancel
//! mid-stream and watch the provider connection close.

use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use mock_gateway::deepseek::{DeepSeekClient, DeepSeekConfig, DeepSeekCredentialBroker};
use mock_gateway::policy_store::NetworkRule;
use mock_gateway::server::{app, AppState};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};

fn temp_root(name: &str) -> std::path::PathBuf {
    let dir = std::env::temp_dir().join(format!("mock-st2-{name}-{}", std::process::id()));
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

/// One-shot fake SSE provider: reads one POST, records it,
/// then writes the head + body in small pieces and closes.
async fn start_fake_sse(
    head: &str,
    body: &[u8],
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
    let head = head.to_string();
    let body = body.to_vec();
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
        if socket.write_all(head.as_bytes()).await.is_err() {
            return;
        }
        for piece in body.chunks(13) {
            if socket.write_all(piece).await.is_err() {
                return;
            }
            let _ = socket.flush().await;
            tokio::time::sleep(Duration::from_millis(2)).await;
        }
    });
    (addr, seen, connections, handle)
}

/// Slow fake: writes one complete SSE chunk per write,
/// sleeping `delay_ms` between chunks, so the test can
/// observe in-flight deltas before the stream settles.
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
async fn start_fake_sse_hold(
    first_chunk: &str,
    rest: &str,
) -> (
    std::net::SocketAddr,
    Arc<AtomicBool>,
    Arc<AtomicBool>,
    tokio::task::JoinHandle<()>,
) {
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind fake sse");
    let addr = listener.local_addr().expect("fake sse addr");
    let closed = Arc::new(AtomicBool::new(false));
    let closed_clone = closed.clone();
    let release = Arc::new(AtomicBool::new(false));
    let release_clone = release.clone();
    let first_chunk = first_chunk.to_string();
    let rest = rest.to_string();
    let head = sse_head().to_string();
    let handle = tokio::spawn(async move {
        let Ok((mut socket, _)) = listener.accept().await else {
            return;
        };
        // Read and discard the POST head + body (fixed-size
        // read loop: the gateway request is one small write).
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
        if socket.write_all(head.as_bytes()).await.is_err() {
            return;
        }
        if socket.write_all(first_chunk.as_bytes()).await.is_err() {
            return;
        }
        let _ = socket.flush().await;
        // Hold: poll for a client close (read EOF) or the
        // test's release signal, 100 ms at a time.
        loop {
            let mut probe = [0u8; 1];
            match tokio::time::timeout(Duration::from_millis(100), socket.read(&mut probe)).await {
                Ok(Ok(0)) | Ok(Err(_)) => {
                    closed_clone.store(true, Ordering::SeqCst);
                    return;
                }
                Ok(Ok(_)) => {}
                Err(_) => {}
            }
            if release_clone.load(Ordering::SeqCst) {
                break;
            }
        }
        let _ = socket.write_all(rest.as_bytes()).await;
        let _ = socket.flush().await;
    });
    (addr, closed, release, handle)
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
    let (_, created) = call(addr, "POST", "/sessions/create", r#"{"title":"st2"}"#).await;
    created["session_id"].as_str().expect("session_id").to_string()
}

async fn get_session(addr: std::net::SocketAddr, session_id: &str) -> serde_json::Value {
    let (status, record) = call(addr, "GET", &format!("/sessions/get?session_id={session_id}"), "").await;
    assert_eq!(status, 200, "get session must succeed");
    record
}

async fn subscribe(addr: std::net::SocketAddr, session_id: &str) -> (String, String) {
    let (status, sub) = call(
        addr,
        "POST",
        "/chat/subscribe",
        &format!(r#"{{"thread_id":"{session_id}"}}"#),
    )
    .await;
    assert_eq!(status, 200, "subscribe must succeed: {sub}");
    (
        sub["subscription_id"].as_str().expect("subscription_id").to_string(),
        sub["cursor"].as_str().unwrap_or("").to_string(),
    )
}

async fn poll_page(
    addr: std::net::SocketAddr,
    subscription_id: &str,
    cursor: &str,
) -> (u16, serde_json::Value) {
    call(
        addr,
        "POST",
        "/chat/stream-events",
        &format!(
            r#"{{"subscription_id":"{subscription_id}","cursor":"{cursor}","wait_ms":1000}}"#
        ),
    )
    .await
}

/// Poll stream-events until an event of `want_type`
/// appears, or the deadline (seconds) passes. Returns
/// all events seen and the last cursor. Handles the
/// S-09 cursor transition: a 400 "unknown cursor" means
/// the stream settled and the in-flight cursor died, so
/// re-subscribe and keep polling; also returns early
/// once the assistant turn exists (terminal via settle),
/// so a test never hangs on a signal that can only
/// arrive through the persisted turn.
async fn poll_until_event(
    addr: std::net::SocketAddr,
    session_id: &str,
    mut subscription_id: String,
    mut cursor: String,
    want_type: &str,
    deadline_secs: u64,
) -> (Vec<serde_json::Value>, String) {
    let mut seen = Vec::new();
    let deadline = tokio::time::Instant::now() + Duration::from_secs(deadline_secs);
    while tokio::time::Instant::now() < deadline {
        let (status, page) = poll_page(addr, &subscription_id, &cursor).await;
        if status == 400 {
            let (sub, cur) = subscribe(addr, session_id).await;
            subscription_id = sub;
            cursor = cur;
            continue;
        }
        assert_eq!(status, 200, "stream-events must succeed: {page}");
        let events = page["events"].as_array().cloned().unwrap_or_default();
        for event in &events {
            if event["type"].as_str() == Some(want_type) {
                seen.extend(events);
                return (seen, page["cursor"].as_str().unwrap_or("").to_string());
            }
        }
        seen.extend(events);
        cursor = page["cursor"].as_str().unwrap_or("").to_string();
        if page["cancelled"].as_bool().unwrap_or(false) {
            return (seen, cursor);
        }
        // Terminal via settle: the turn is persisted.
        let record = get_session(addr, session_id).await;
        if record["turns"]
            .as_array()
            .map(|t| t.iter().any(|turn| turn["role"] == "assistant"))
            .unwrap_or(false)
        {
            return (seen, cursor);
        }
    }
    (seen, cursor)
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

#[tokio::test]
async fn st2_stream_completes_and_settles_with_reasoning_and_usage() {
    // Canned sequence, ST-0 shape: reasoning first, then
    // content in two chunks, final chunk with finish_reason
    // "stop" + usage, then [DONE]. Hand-computed
    // expectations: text "Hello world", reasoning "think",
    // usage 10 / 4 / 2. Chunks arrive 400 ms apart so the
    // test observes the in-flight deltas before settle.
    let chunks = vec![
        sse_chunk(r#"{"choices":[{"delta":{"role":"assistant","reasoning_content":"think"},"finish_reason":null}]}"#),
        sse_chunk(r#"{"choices":[{"delta":{"content":"Hello"},"finish_reason":null}]}"#),
        sse_chunk(r#"{"choices":[{"delta":{"content":" world"},"finish_reason":null}]}"#),
        sse_chunk(r#"{"choices":[{"delta":{},"finish_reason":"stop"}],"usage":{"prompt_tokens":10,"completion_tokens":4,"completion_tokens_details":{"reasoning_tokens":2}}}"#),
        "data: [DONE]\n\n".to_string(),
    ];
    let (fake_addr, seen, _connections, fake) = start_fake_sse_slow(&chunks, 400).await;
    let dir = temp_root("complete");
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
    assert_eq!(status, 202, "stream send must return 202: {started}");
    // First stream on a fresh gateway: the shared stream
    // counter starts at 1.
    assert_eq!(started["stream_id"].as_str(), Some("stream-1"));
    assert_eq!(started["session_id"].as_str(), Some(session_id.as_str()));

    let (sub_id, cursor) = subscribe(addr, &session_id).await;
    let (events, _) =
        poll_until_event(addr, &session_id, sub_id, cursor, "delta.message_done", 15).await;
    let appends: Vec<&str> = events
        .iter()
        .filter(|e| e["type"] == "delta.text_append")
        .filter_map(|e| e["text"].as_str())
        .collect();
    // Two in-flight chunks, in order. (The settled
    // full-text append is not double-counted: the poll
    // stops at the first message_done, and the cursor
    // transition re-subscribes instead of replaying.)
    assert_eq!(appends.first(), Some(&"Hello"));
    assert!(appends.contains(&" world"));

    let turn = wait_for_assistant_turn(addr, &session_id, 5)
        .await
        .expect("assistant turn must settle");
    assert_eq!(turn["text"].as_str(), Some("Hello world"));
    assert_eq!(turn["finish_reason"].as_str(), Some("stop"));
    assert_eq!(turn["model"].as_str(), Some("deepseek-flash"));
    assert_eq!(turn["reasoning"].as_str(), Some("think"));
    assert_eq!(turn["usage_prompt_tokens"].as_u64(), Some(10));
    assert_eq!(turn["usage_completion_tokens"].as_u64(), Some(4));
    assert_eq!(turn["usage_reasoning_tokens"].as_u64(), Some(2));

    // No failure event for a completed stream: replay the
    // full projection from the start.
    let (sub2, _) = subscribe(addr, &session_id).await;
    let (replay, _) =
        poll_until_event(addr, &session_id, sub2, String::new(), "delta.message_done", 5).await;
    assert!(replay.iter().all(|e| e["type"] != "delta.stream_failed"));

    // The provider request really was a stream request.
    let request = seen.lock().expect("seen lock").clone();
    assert!(request.contains("\"stream\":true"), "request must carry stream:true: {request}");

    fake.abort();
    server.abort();
}

#[tokio::test]
async fn st2_mid_stream_drop_settles_failed_and_projects_stream_failed() {
    // One content chunk, then the connection closes with
    // no [DONE] and no finish_reason: the S-11 (b) cut.
    // Hand-computed: settled text "Hel", finish "failed".
    let body = sse_chunk(r#"{"choices":[{"delta":{"content":"Hel"},"finish_reason":null}]}"#);
    let (fake_addr, _seen, _connections, fake) = start_fake_sse(sse_head(), body.as_bytes()).await;
    let dir = temp_root("drop");
    let state = configured_state(
        dir.clone(),
        dir.join("sessions.jsonl"),
        dir.join("stream.jsonl"),
        fake_addr,
        Arc::new(Mutex::new(None)),
    );
    let (addr, server) = start_server(state).await;
    let session_id = create_session(addr).await;

    let (status, _) = call(
        addr,
        "POST",
        "/sessions/send",
        &format!(r#"{{"session_id":"{session_id}","text":"hello","stream":true}}"#),
    )
    .await;
    assert_eq!(status, 202);

    let (sub_id, _) = subscribe(addr, &session_id).await;
    // Poll from the start: the stream may already have
    // settled, and the signal lives on the persisted turn.
    let (events, _) =
        poll_until_event(addr, &session_id, sub_id, String::new(), "delta.stream_failed", 10)
            .await;
    assert!(
        events.iter().any(|e| e["type"] == "delta.stream_failed"),
        "stream_failed must be projected: {events:?}"
    );

    let turn = wait_for_assistant_turn(addr, &session_id, 5)
        .await
        .expect("failed turn must settle");
    assert_eq!(turn["text"].as_str(), Some("Hel"));
    assert_eq!(turn["finish_reason"].as_str(), Some("failed"));

    // Exactly one stream_failed in a full replay.
    let (sub2, _) = subscribe(addr, &session_id).await;
    let (replay, _) =
        poll_until_event(addr, &session_id, sub2, String::new(), "delta.stream_failed", 5).await;
    assert_eq!(
        replay.iter().filter(|e| e["type"] == "delta.stream_failed").count(),
        1,
        "exactly one stream_failed: {replay:?}"
    );

    fake.abort();
    server.abort();
}

#[tokio::test]
async fn st2_cancel_aborts_provider_request_and_settles_cancelled() {
    let first = sse_chunk(r#"{"choices":[{"delta":{"content":"Hel"},"finish_reason":null}]}"#);
    let rest = [
        sse_chunk(r#"{"choices":[{"delta":{"content":"lo"},"finish_reason":null}]}"#),
        sse_chunk(r#"{"choices":[{"delta":{},"finish_reason":"stop"}]}"#),
        "data: [DONE]\n\n".to_string(),
    ]
    .concat();
    let (fake_addr, closed, release, fake) = start_fake_sse_hold(&first, &rest).await;
    let dir = temp_root("cancel");
    let state = configured_state(
        dir.clone(),
        dir.join("sessions.jsonl"),
        dir.join("stream.jsonl"),
        fake_addr,
        Arc::new(Mutex::new(None)),
    );
    let (addr, server) = start_server(state).await;
    let session_id = create_session(addr).await;

    let (status, _) = call(
        addr,
        "POST",
        "/sessions/send",
        &format!(r#"{{"session_id":"{session_id}","text":"hello","stream":true}}"#),
    )
    .await;
    assert_eq!(status, 202);

    let (sub_id, cursor) = subscribe(addr, &session_id).await;
    let (events, _) =
        poll_until_event(addr, &session_id, sub_id, cursor, "delta.text_append", 10).await;
    assert!(
        events.iter().any(|e| e["text"].as_str() == Some("Hel")),
        "first chunk must arrive before cancel: {events:?}"
    );

    let (status, cancelled) = call(
        addr,
        "POST",
        "/chat/cancel",
        &format!(r#"{{"thread_id":"{session_id}"}}"#),
    )
    .await;
    assert_eq!(status, 200, "cancel must succeed: {cancelled}");

    // The provider connection must really close: the fake
    // sees EOF within 3 s of the cancel.
    let deadline = tokio::time::Instant::now() + Duration::from_secs(3);
    while tokio::time::Instant::now() < deadline {
        if closed.load(Ordering::SeqCst) {
            break;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    assert!(closed.load(Ordering::SeqCst), "cancel must close the provider connection");

    let turn = wait_for_assistant_turn(addr, &session_id, 5)
        .await
        .expect("cancelled turn must settle");
    assert_eq!(turn["text"].as_str(), Some("Hel"));
    assert_eq!(turn["finish_reason"].as_str(), Some("cancelled"));

    // A cancelled turn is not a failure: no stream_failed.
    let (sub2, _) = subscribe(addr, &session_id).await;
    let (replay, _) =
        poll_until_event(addr, &session_id, sub2, String::new(), "delta.message_done", 5).await;
    assert!(replay.iter().all(|e| e["type"] != "delta.stream_failed"));

    release.store(true, Ordering::SeqCst);
    fake.abort();
    server.abort();
}

#[tokio::test]
async fn st2_stream_denied_before_post_sends_no_request() {
    let body = [
        sse_chunk(r#"{"choices":[{"delta":{"content":"hi"},"finish_reason":null}]}"#),
        sse_chunk(r#"{"choices":[{"delta":{},"finish_reason":"stop"}]}"#),
        "data: [DONE]\n\n".to_string(),
    ]
    .concat();
    let (fake_addr, _seen, connections, fake) = start_fake_sse(sse_head(), body.as_bytes()).await;
    let rules = Arc::new(Mutex::new(Some(vec![NetworkRule {
        pattern: "127.0.0.1".to_string(),
        action: "deny".to_string(),
    }])));
    let dir = temp_root("deny");
    let state = configured_state(
        dir.clone(),
        dir.join("sessions.jsonl"),
        dir.join("stream.jsonl"),
        fake_addr,
        rules.clone(),
    );
    let (addr, server) = start_server(state).await;
    let session_id = create_session(addr).await;

    let (status, denied) = call(
        addr,
        "POST",
        "/sessions/send",
        &format!(r#"{{"session_id":"{session_id}","text":"hello","stream":true}}"#),
    )
    .await;
    assert_eq!(status, 403, "denied stream must be 403: {denied}");
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert_eq!(connections.load(Ordering::SeqCst), 0, "deny must send 0 requests");

    // The denied send appended its user turn (like the
    // non-stream path) but no assistant turn.
    let record = get_session(addr, &session_id).await;
    let turns = record["turns"].as_array().expect("turns");
    assert_eq!(turns.len(), 1);
    assert_eq!(turns[0]["role"], "user");

    // Clearing the rule re-allows the send, and the denied
    // attempt left no guard behind: a stream starts.
    *rules.lock().expect("rules lock") = None;
    let (status, started) = call(
        addr,
        "POST",
        "/sessions/send",
        &format!(r#"{{"session_id":"{session_id}","text":"hello again","stream":true}}"#),
    )
    .await;
    assert_eq!(status, 202, "send after clearing deny must start: {started}");

    fake.abort();
    server.abort();
}

#[tokio::test]
async fn st2_no_key_stream_falls_back_to_echo() {
    let dir = temp_root("echo");
    let state = disabled_state(dir.clone(), dir.join("sessions.jsonl"), dir.join("stream.jsonl"));
    let (addr, server) = start_server(state).await;
    let session_id = create_session(addr).await;

    let (status, record) = call(
        addr,
        "POST",
        "/sessions/send",
        &format!(r#"{{"session_id":"{session_id}","text":"hello","stream":true}}"#),
    )
    .await;
    // S-12: no key echoes once, synchronously — no 202,
    // no stream.
    assert_eq!(status, 200, "echo fallback must be 200: {record}");
    assert!(record["stream_id"].is_null(), "echo must not start a stream");
    let turns = record["turns"].as_array().expect("turns");
    assert_eq!(turns.len(), 2);
    assert_eq!(turns[1]["role"], "assistant");
    assert_eq!(turns[1]["text"], "hello");
    assert!(turns[1]["model"].is_null());
    assert!(turns[1]["finish_reason"].is_null());

    server.abort();
}

#[tokio::test]
async fn st2_second_send_while_streaming_gets_409() {
    let first = sse_chunk(r#"{"choices":[{"delta":{"content":"Hel"},"finish_reason":null}]}"#);
    let rest = [
        sse_chunk(r#"{"choices":[{"delta":{"content":"lo"},"finish_reason":null}]}"#),
        sse_chunk(r#"{"choices":[{"delta":{},"finish_reason":"stop"}]}"#),
        "data: [DONE]\n\n".to_string(),
    ]
    .concat();
    let (fake_addr, closed, release, fake) = start_fake_sse_hold(&first, &rest).await;
    let dir = temp_root("singleflight");
    let state = configured_state(
        dir.clone(),
        dir.join("sessions.jsonl"),
        dir.join("stream.jsonl"),
        fake_addr,
        Arc::new(Mutex::new(None)),
    );
    let (addr, server) = start_server(state).await;
    let session_id = create_session(addr).await;

    let (status, _) = call(
        addr,
        "POST",
        "/sessions/send",
        &format!(r#"{{"session_id":"{session_id}","text":"one","stream":true}}"#),
    )
    .await;
    assert_eq!(status, 202);

    // A non-stream send during the flight is a 409 and
    // appends no user turn.
    let (status, conflict) = call(
        addr,
        "POST",
        "/sessions/send",
        &format!(r#"{{"session_id":"{session_id}","text":"two"}}"#),
    )
    .await;
    assert_eq!(status, 409, "second send must be 409: {conflict}");
    assert_eq!(conflict["error"].as_str(), Some("stream already in flight"));
    // A second stream send is a 409 too.
    let (status, _) = call(
        addr,
        "POST",
        "/sessions/send",
        &format!(r#"{{"session_id":"{session_id}","text":"two again","stream":true}}"#),
    )
    .await;
    assert_eq!(status, 409);

    let record = get_session(addr, &session_id).await;
    let turns = record["turns"].as_array().expect("turns");
    assert_eq!(turns.len(), 1, "rejected sends append no user turn");
    assert_eq!(turns[0]["text"], "one");

    // Cancel the first stream; once it settles the guard
    // is released and a new stream starts (202, not 409).
    // The fake is one-shot, so the new stream's POST is
    // refused — that only affects its settlement, not the
    // 202 that proves the guard was released.
    let (status, _) = call(
        addr,
        "POST",
        "/chat/cancel",
        &format!(r#"{{"thread_id":"{session_id}"}}"#),
    )
    .await;
    assert_eq!(status, 200);
    let turn = wait_for_assistant_turn(addr, &session_id, 5)
        .await
        .expect("cancelled turn must settle");
    assert_eq!(turn["finish_reason"].as_str(), Some("cancelled"));
    let (status, started) = call(
        addr,
        "POST",
        "/sessions/send",
        &format!(r#"{{"session_id":"{session_id}","text":"three","stream":true}}"#),
    )
    .await;
    assert_eq!(status, 202, "send after settle must start: {started}");

    // The first stream's provider connection was closed by
    // the cancel (same proof as the cancel test).
    assert!(closed.load(Ordering::SeqCst), "cancel must close the provider connection");

    release.store(true, Ordering::SeqCst);
    fake.abort();
    server.abort();
}

#[tokio::test]
async fn st2_zero_text_failure_writes_no_turn_but_signals() {
    // Provider HTTP 500 before any chunk: the stream
    // fails with zero text (Q-ST2-02a).
    let head = "HTTP/1.1 500 Internal Server Error\r\nContent-Length: 0\r\nConnection: close\r\n\r\n";
    let (fake_addr, _seen, _connections, fake) = start_fake_sse(head, b"").await;
    let dir = temp_root("zerotext");
    let state = configured_state(
        dir.clone(),
        dir.join("sessions.jsonl"),
        dir.join("stream.jsonl"),
        fake_addr,
        Arc::new(Mutex::new(None)),
    );
    let (addr, server) = start_server(state).await;
    let session_id = create_session(addr).await;

    let (status, _) = call(
        addr,
        "POST",
        "/sessions/send",
        &format!(r#"{{"session_id":"{session_id}","text":"hello","stream":true}}"#),
    )
    .await;
    assert_eq!(status, 202);

    // The retained entry projects the stream_failed signal
    // even though no turn was written. Poll from the start:
    // the signal lives on the retained entry, not on a turn.
    let (sub_id, _) = subscribe(addr, &session_id).await;
    let (events, _) =
        poll_until_event(addr, &session_id, sub_id, String::new(), "delta.stream_failed", 10)
            .await;
    assert!(
        events.iter().any(|e| e["type"] == "delta.stream_failed"),
        "zero-text failure must still signal stream_failed: {events:?}"
    );

    // No assistant turn was written.
    let record = get_session(addr, &session_id).await;
    let turns = record["turns"].as_array().expect("turns");
    assert_eq!(turns.len(), 1, "zero-text failure writes no turn");
    assert_eq!(turns[0]["role"], "user");

    fake.abort();
    server.abort();
}

#[tokio::test]
async fn st2_content_filter_discards_text_and_reasoning() {
    // Q-ST2-01a: content_filter finishes the stream, but
    // the arrived text and reasoning are discarded at
    // settle: the turn is written empty, marked failed.
    let body = [
        sse_chunk(r#"{"choices":[{"delta":{"reasoning_content":"secret-thought"},"finish_reason":null}]}"#),
        sse_chunk(r#"{"choices":[{"delta":{"content":"partial"},"finish_reason":null}]}"#),
        sse_chunk(r#"{"choices":[{"delta":{},"finish_reason":"content_filter"}]}"#),
        "data: [DONE]\n\n".to_string(),
    ]
    .concat();
    let (fake_addr, _seen, _connections, fake) = start_fake_sse(sse_head(), body.as_bytes()).await;
    let dir = temp_root("contentfilter");
    let state = configured_state(
        dir.clone(),
        dir.join("sessions.jsonl"),
        dir.join("stream.jsonl"),
        fake_addr,
        Arc::new(Mutex::new(None)),
    );
    let (addr, server) = start_server(state).await;
    let session_id = create_session(addr).await;

    let (status, _) = call(
        addr,
        "POST",
        "/sessions/send",
        &format!(r#"{{"session_id":"{session_id}","text":"hello","stream":true}}"#),
    )
    .await;
    assert_eq!(status, 202);

    let turn = wait_for_assistant_turn(addr, &session_id, 5)
        .await
        .expect("content_filter turn must settle");
    assert_eq!(turn["text"].as_str(), Some(""), "content_filter text must be discarded");
    assert_eq!(turn["finish_reason"].as_str(), Some("failed"));
    assert!(turn["reasoning"].is_null(), "content_filter reasoning must be discarded");

    let (sub_id, _) = subscribe(addr, &session_id).await;
    let (replay, _) =
        poll_until_event(addr, &session_id, sub_id, String::new(), "delta.stream_failed", 5)
            .await;
    assert_eq!(
        replay.iter().filter(|e| e["type"] == "delta.stream_failed").count(),
        1,
        "content_filter must project stream_failed: {replay:?}"
    );

    fake.abort();
    server.abort();
}
