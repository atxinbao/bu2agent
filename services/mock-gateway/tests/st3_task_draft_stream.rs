//! ST-3: the Task draft call streams — the draft accumulates from
//! SSE chunks in memory only; a mid-stream failure fails the task
//! with no draft anywhere, and a clean finish persists a draft
//! byte-identical to the streamed text. The model is a local
//! canned-SSE fake, never the real API and never a real credential.

use mock_gateway::deepseek::{DeepSeekClient, DeepSeekConfig, DeepSeekCredentialBroker};
use mock_gateway::policy_store::NetworkRule;
use mock_gateway::server::{app, AppState};
use serde_json::{json, Value};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};

/// The draft text, split into the chunks the fake streams. The
/// test's expected value is this fixture's concatenation — never
/// copied from the gateway's output.
const CHUNKS: &[&str] = &["# 报告\n\n要点：", "alpha 与 beta。\n\n", "结论：完成。"];
const MODEL_TEXT: &str = "# 报告\n\n要点：alpha 与 beta。\n\n结论：完成。";

fn sse_chunk(delta: Value, finish_reason: Option<&str>, usage: bool) -> String {
    let mut choice = json!({ "delta": delta });
    if let Some(fr) = finish_reason {
        choice["finish_reason"] = json!(fr);
    } else {
        choice["finish_reason"] = Value::Null;
    }
    let mut payload = json!({ "choices": [choice] });
    if usage {
        payload["usage"] = json!({
            "prompt_tokens": 11,
            "completion_tokens": 9,
            "completion_tokens_details": { "reasoning_tokens": 3 },
        });
    }
    format!("data: {}\n\n", payload)
}

#[derive(Clone, Copy, PartialEq)]
enum FakeMode {
    /// All chunks, then a stop chunk with usage, then [DONE].
    Normal,
    /// Two chunks, then the socket closes with no [DONE].
    Drop,
    /// The socket closes before any chunk.
    Zerotext,
    /// A clean finish with no text at all.
    EmptyFinish,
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

fn find_subslice(haystack: &[u8], needle: &[u8]) -> Option<usize> {
    haystack.windows(needle.len()).position(|w| w == needle)
}

/// One-connection canned-SSE fake. Records the request body it
/// received and counts connections, so the deny test can prove
/// no request was sent.
async fn start_fake(
    mode: FakeMode,
) -> (
    std::net::SocketAddr,
    Arc<Mutex<String>>,
    Arc<AtomicUsize>,
    tokio::task::JoinHandle<()>,
) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let seen = Arc::new(Mutex::new(String::new()));
    let seen_clone = seen.clone();
    let connections = Arc::new(AtomicUsize::new(0));
    let connections_clone = connections.clone();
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
                let head = String::from_utf8_lossy(&buf[..pos]).into_owned();
                for line in head.lines() {
                    if let Some(v) = line.strip_prefix("Content-Length:") {
                        content_length = v.trim().parse().unwrap_or(0);
                    }
                }
            }
        }
        let header_end = header_end.unwrap();
        while buf.len() < header_end + content_length {
            let Ok(n) = socket.read(&mut chunk).await else {
                return;
            };
            if n == 0 {
                return;
            }
            buf.extend_from_slice(&chunk[..n]);
        }
        *seen_clone.lock().expect("seen lock") = String::from_utf8_lossy(&buf).into_owned();
        let head = "HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nCache-Control: no-cache\r\n\r\n";
        if socket.write_all(head.as_bytes()).await.is_err() {
            return;
        }
        match mode {
            FakeMode::Zerotext => (),
            FakeMode::Drop => {
                for (i, text) in CHUNKS.iter().take(2).enumerate() {
                    let mut delta = json!({ "content": text });
                    if i == 0 {
                        delta["reasoning_content"] = json!("thinking through the draft");
                    }
                    let piece = sse_chunk(delta, None, false);
                    if socket.write_all(piece.as_bytes()).await.is_err() {
                        return;
                    }
                    let _ = socket.flush().await;
                    tokio::time::sleep(Duration::from_millis(5)).await;
                }
            }
            FakeMode::EmptyFinish => {
                let piece = sse_chunk(json!({}), Some("stop"), true);
                let _ = socket.write_all(piece.as_bytes()).await;
                let _ = socket.write_all(b"data: [DONE]\n\n").await;
            }
            FakeMode::Normal => {
                for (i, text) in CHUNKS.iter().enumerate() {
                    let mut delta = json!({ "content": text });
                    if i == 0 {
                        delta["reasoning_content"] = json!("thinking through the draft");
                    }
                    let piece = sse_chunk(delta, None, false);
                    if socket.write_all(piece.as_bytes()).await.is_err() {
                        return;
                    }
                    let _ = socket.flush().await;
                    tokio::time::sleep(Duration::from_millis(5)).await;
                }
                let piece = sse_chunk(json!({}), Some("stop"), true);
                if socket.write_all(piece.as_bytes()).await.is_err() {
                    return;
                }
                let _ = socket.write_all(b"data: [DONE]\n\n").await;
            }
        }
    });
    (addr, seen, connections, handle)
}

fn temp_dir(name: &str) -> std::path::PathBuf {
    static NEXT: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(1);
    let dir = std::env::temp_dir().join(format!(
        "bu2agent-st3-{name}-{}",
        NEXT.fetch_add(1, std::sync::atomic::Ordering::SeqCst)
    ));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).expect("create temp dir");
    dir
}

fn build_state(
    dir: &std::path::Path,
    files_root: std::path::PathBuf,
    model_url: Option<String>,
    rules: Option<Arc<Mutex<Option<Vec<NetworkRule>>>>>,
) -> AppState {
    let mut state =
        AppState::with_files_root_and_approvals(files_root, Some(dir.join("approvals.jsonl")))
            .with_tasks_path(dir.join("tasks.jsonl"))
            .with_task_drafts_dir(dir.join("drafts"));
    if let Some(base) = model_url {
        let client = DeepSeekClient::new(
            DeepSeekConfig {
                base_url: base,
                model: "fixture-3b".to_string(),
            },
            DeepSeekCredentialBroker::test_key("fixture-not-real"),
        );
        let client = match rules {
            Some(rules) => client.with_network_rules(rules),
            None => client,
        };
        state = state.with_deepseek(client);
    }
    state
}

struct Harness {
    dir: std::path::PathBuf,
    files_root: std::path::PathBuf,
    addr: std::net::SocketAddr,
    server: tokio::task::JoinHandle<()>,
}

impl Harness {
    async fn new(
        model_url: Option<String>,
        rules: Option<Arc<Mutex<Option<Vec<NetworkRule>>>>>,
    ) -> Self {
        let dir = temp_dir("harness");
        let files_root = dir.join("files");
        std::fs::create_dir_all(&files_root).unwrap();
        let state = build_state(&dir, files_root.clone(), model_url, rules);
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server = tokio::spawn(async move { axum::serve(listener, app(state)).await.unwrap() });
        Self {
            dir,
            files_root,
            addr,
            server,
        }
    }

    async fn post(&self, path: &str, json: &str) -> (String, Value) {
        let (head, body) = raw(
            self.addr,
            &format!(
                "POST {path} HTTP/1.1\r\nHost: 127.0.0.1\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                json.len(),
                json
            ),
        )
        .await;
        (head, serde_json::from_str(&body).unwrap_or(Value::Null))
    }

    async fn get(&self, path: &str) -> (String, Value) {
        let (head, body) = raw(
            self.addr,
            &format!("GET {path} HTTP/1.1\r\nHost: 127.0.0.1\r\nConnection: close\r\n\r\n"),
        )
        .await;
        (head, serde_json::from_str(&body).unwrap_or(Value::Null))
    }

    async fn task(&self, task_id: &str) -> Value {
        let (head, body) = self.get(&format!("/tasks/get?task_id={task_id}")).await;
        assert!(head.contains("200"), "get task: {head} {body}");
        body
    }

    async fn poll_status(&self, task_id: &str, want: &str) -> Value {
        let deadline = tokio::time::Instant::now() + Duration::from_secs(15);
        loop {
            let record = self.task(task_id).await;
            if record["status"].as_str() == Some(want) {
                return record;
            }
            assert!(
                tokio::time::Instant::now() < deadline,
                "timed out waiting for {want}: {record}"
            );
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    }

    async fn create(&self, directory: &str) -> String {
        let (head, body) = self
            .post(
                "/tasks/create",
                &serde_json::to_string(&json!({ "directory": directory })).unwrap(),
            )
            .await;
        assert!(head.contains("200"), "create: {head} {body}");
        body["task_id"].as_str().unwrap().to_string()
    }

    async fn run(&self, task_id: &str) {
        let (head, body) = self
            .post("/tasks/run", &format!(r#"{{"task_id":"{task_id}"}}"#))
            .await;
        assert!(head.contains("200"), "run: {head} {body}");
        assert_eq!(body["status"], "running");
    }

    fn draft_file(&self, task_id: &str) -> std::path::PathBuf {
        self.dir.join("drafts").join(format!("{task_id}.md"))
    }
}

impl Drop for Harness {
    fn drop(&mut self) {
        self.server.abort();
        let _ = std::fs::remove_dir_all(&self.dir);
    }
}

async fn seed_notes(h: &Harness) {
    let notes = h.files_root.join("notes");
    std::fs::create_dir_all(&notes).unwrap();
    std::fs::write(notes.join("a.txt"), "alpha").unwrap();
    std::fs::write(notes.join("b.txt"), "beta").unwrap();
}

#[tokio::test]
async fn st3_streamed_draft_completes_byte_identical() {
    assert_eq!(CHUNKS.concat(), MODEL_TEXT, "fixture must join to the full text");
    let (model_addr, seen, _connections, fake) = start_fake(FakeMode::Normal).await;
    let h = Harness::new(Some(format!("http://{model_addr}")), None).await;
    seed_notes(&h).await;
    let task_id = h.create("notes").await;
    h.run(&task_id).await;
    let record = h.poll_status(&task_id, "draft_ready").await;
    assert_eq!(record["artifact_path"], "notes/report.md");
    assert_eq!(record["draft_bytes"], MODEL_TEXT.len() as u64);
    assert!(record["draft_sha256"].as_str().map(|s| s.len()) == Some(64));
    assert!(record["approval_id"].as_str().is_some(), "draft_ready needs its approval");
    let (head, draft) = h.get(&format!("/tasks/draft?task_id={task_id}")).await;
    assert!(head.contains("200"), "draft: {head} {draft}");
    assert_eq!(draft["draft"], MODEL_TEXT);
    let on_disk = std::fs::read_to_string(h.draft_file(&task_id)).expect("draft file on disk");
    assert_eq!(on_disk, MODEL_TEXT);
    // The draft call went through the streaming funnel.
    let request = seen.lock().expect("seen lock").clone();
    assert!(request.contains(r#""stream":true"#), "draft request must stream: {request}");
    fake.abort();
}

#[tokio::test]
async fn st3_stream_drop_fails_with_no_draft_anywhere() {
    let (model_addr, _seen, _connections, fake) = start_fake(FakeMode::Drop).await;
    let h = Harness::new(Some(format!("http://{model_addr}")), None).await;
    seed_notes(&h).await;
    let task_id = h.create("notes").await;
    h.run(&task_id).await;
    let record = h.poll_status(&task_id, "failed").await;
    assert_eq!(record["error"], "模型调用失败");
    let (head, body) = h.get(&format!("/tasks/draft?task_id={task_id}")).await;
    assert!(head.contains("404"), "no draft must be readable: {head} {body}");
    assert_eq!(body["error"], "no draft");
    assert!(
        !h.draft_file(&task_id).exists(),
        "a dropped stream must not write a partial draft file"
    );
    fake.abort();
}

#[tokio::test]
async fn st3_stream_zerotext_fails_with_no_draft() {
    let (model_addr, _seen, _connections, fake) = start_fake(FakeMode::Zerotext).await;
    let h = Harness::new(Some(format!("http://{model_addr}")), None).await;
    seed_notes(&h).await;
    let task_id = h.create("notes").await;
    h.run(&task_id).await;
    let record = h.poll_status(&task_id, "failed").await;
    assert_eq!(record["error"], "模型调用失败");
    let (head, _) = h.get(&format!("/tasks/draft?task_id={task_id}")).await;
    assert!(head.contains("404"), "zero-text stream must leave no draft");
    assert!(!h.draft_file(&task_id).exists());
    fake.abort();
}

#[tokio::test]
async fn st3_stream_empty_finish_fails_as_no_draft_returned() {
    let (model_addr, _seen, _connections, fake) = start_fake(FakeMode::EmptyFinish).await;
    let h = Harness::new(Some(format!("http://{model_addr}")), None).await;
    seed_notes(&h).await;
    let task_id = h.create("notes").await;
    h.run(&task_id).await;
    let record = h.poll_status(&task_id, "failed").await;
    assert_eq!(record["error"], "模型没有返回报告草稿");
    let (head, _) = h.get(&format!("/tasks/draft?task_id={task_id}")).await;
    assert!(head.contains("404"), "an empty finished stream must leave no draft");
    assert!(!h.draft_file(&task_id).exists());
    fake.abort();
}

#[tokio::test]
async fn st3_stream_no_key_fails_without_echo_draft() {
    let h = Harness::new(None, None).await;
    seed_notes(&h).await;
    let task_id = h.create("notes").await;
    // No model, no run: the run handler refuses outright (503)
    // before the runner ever starts — never an echo draft.
    let (head, body) = h
        .post("/tasks/run", &format!(r#"{{"task_id":"{task_id}"}}"#))
        .await;
    assert!(head.contains("503"), "no-key run must be refused: {head} {body}");
    assert_eq!(body["error"], "model_not_configured");
    let record = h.task(&task_id).await;
    assert_eq!(record["status"], "created");
    let (head, _) = h.get(&format!("/tasks/draft?task_id={task_id}")).await;
    assert!(head.contains("404"), "a refused run must leave no draft");
    assert!(!h.draft_file(&task_id).exists());
}

#[tokio::test]
async fn st3_stream_denied_before_post_sends_no_request() {
    let (model_addr, _seen, connections, fake) = start_fake(FakeMode::Normal).await;
    let rules = Arc::new(Mutex::new(Some(vec![NetworkRule {
        pattern: "127.0.0.1".to_string(),
        action: "deny".to_string(),
    }])));
    let h = Harness::new(Some(format!("http://{model_addr}")), Some(rules)).await;
    seed_notes(&h).await;
    let task_id = h.create("notes").await;
    h.run(&task_id).await;
    let record = h.poll_status(&task_id, "failed").await;
    assert!(
        record["error"].as_str().unwrap_or("").contains("网络规则拒绝模型调用"),
        "deny must fail with the rule message: {record}"
    );
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert_eq!(
        connections.load(Ordering::SeqCst),
        0,
        "deny must send 0 requests"
    );
    let (head, _) = h.get(&format!("/tasks/draft?task_id={task_id}")).await;
    assert!(head.contains("404"), "a denied call must leave no draft");
    assert!(!h.draft_file(&task_id).exists());
    fake.abort();
}
