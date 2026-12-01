//! ST-4: loop streaming — the loop model now drains a
//! stream (deepseek_loop.rs) instead of one JSON reply.
//! The fake below is a raw-TCP canned provider: it
//! serves each canned reply as SSE when the request
//! carries `stream: true` (every loop-model request)
//! and as one JSON reply when the request carries
//! `stream: false` (the non-streaming chat funnel —
//! the control). Loop requests (which carry `tools`)
//! and chat requests draw from separate queues, so a
//! test's replies are never consumed by the wrong
//! funnel.

use std::collections::{BTreeMap, VecDeque};
use std::path::PathBuf;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use axum::Router;
use mock_gateway::deepseek::{DeepSeekClient, DeepSeekConfig, DeepSeekCredentialBroker};
use mock_gateway::deepseek_loop::DeepSeekLoopModel;
use mock_gateway::loop_engine::*;
use mock_gateway::policy_store::NetworkRule;
use mock_gateway::server::{app, AppState};
use serde_json::{json, Value};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;

// ---------- fixtures ----------

/// Pure-text fixture. The expected text is the test's
/// own constant (the chunks joined) — never copied
/// from the loop's output.
const TEXT_CHUNKS: [&str; 3] = ["流式报告：", "第一段。", "第二段完成。"];
const TEXT: &str = "流式报告：第一段。第二段完成。";

/// Research report fixture.
const REPORT: &str = "调研结论：notes.txt 定义了问候语。";

fn write_call() -> Value {
    json!({"id": "st4-write-1", "type": "function", "function": {"name": "fs_write", "arguments": "{\"path\":\"report\",\"text\":\"private write sentinel\"}"}})
}

fn read_call() -> Value {
    json!({"id": "st4-read-1", "type": "function", "function": {"name": "fs_read", "arguments": "{\"path\":\"seed\"}"}})
}

// ---------- canned fake ----------

#[derive(Clone, Copy, PartialEq, Eq)]
enum Behaviour {
    Normal,
    Drop,
    Zerotext,
}

#[derive(Clone)]
struct Canned {
    chunks: Vec<String>,
    calls: Vec<Value>,
    finish_reason: &'static str,
    behaviour: Behaviour,
    gap_ms: u64,
}

impl Canned {
    fn text(chunks: &[&str]) -> Self {
        Self {
            chunks: chunks.iter().map(|s| s.to_string()).collect(),
            calls: vec![],
            finish_reason: "stop",
            behaviour: Behaviour::Normal,
            gap_ms: 0,
        }
    }

    fn text_slow(chunks: &[&str], gap_ms: u64) -> Self {
        Self {
            gap_ms,
            ..Self::text(chunks)
        }
    }

    fn tool_calls(content: &str, calls: Vec<Value>) -> Self {
        Self {
            chunks: vec![content.to_string()],
            calls,
            finish_reason: "tool_calls",
            behaviour: Behaviour::Normal,
            gap_ms: 0,
        }
    }

    fn drop(chunks: &[&str]) -> Self {
        Self {
            behaviour: Behaviour::Drop,
            ..Self::text(chunks)
        }
    }

    fn zerotext() -> Self {
        Self {
            chunks: vec![],
            calls: vec![],
            finish_reason: "stop",
            behaviour: Behaviour::Zerotext,
            gap_ms: 0,
        }
    }

    fn empty_finish() -> Self {
        Self::text(&[])
    }
}

#[derive(Clone, Default)]
struct Fake {
    loop_replies: Arc<Mutex<VecDeque<Canned>>>,
    chat_replies: Arc<Mutex<VecDeque<Canned>>>,
    seen: Arc<Mutex<Vec<Value>>>,
}

fn sse_head() -> &'static str {
    "HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nCache-Control: no-cache\r\nConnection: close\r\n\r\n"
}

fn sse_line(value: &Value) -> String {
    format!("data: {}\n\n", serde_json::to_string(value).unwrap())
}

fn find_subslice(haystack: &[u8], needle: &[u8]) -> Option<usize> {
    haystack
        .windows(needle.len())
        .position(|window| window == needle)
}

async fn start_fake(
    loop_replies: Vec<Canned>,
    chat_replies: Vec<Canned>,
) -> (String, Fake, tokio::task::JoinHandle<()>) {
    let fake = Fake {
        loop_replies: Arc::new(Mutex::new(VecDeque::from(loop_replies))),
        chat_replies: Arc::new(Mutex::new(VecDeque::from(chat_replies))),
        seen: Arc::new(Mutex::new(Vec::new())),
    };
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let shared = fake.clone();
    let handle = tokio::spawn(async move {
        loop {
            let Ok((socket, _)) = listener.accept().await else {
                return;
            };
            let fake = shared.clone();
            tokio::spawn(async move {
                serve_one(socket, fake).await;
            });
        }
    });
    (format!("http://{addr}"), fake, handle)
}

async fn serve_one(mut socket: tokio::net::TcpStream, fake: Fake) {
    // Read the request head + body (e2b pattern:
    // Content-Length is case-insensitive; the body
    // must be read in full before answering).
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
            for line in head.lines().skip(1) {
                if let Some((name, value)) = line.split_once(':') {
                    if name.trim().eq_ignore_ascii_case("content-length") {
                        content_length = value.trim().parse().unwrap_or(0);
                    }
                }
            }
        }
    }
    let header_end = header_end.unwrap();
    let end = header_end + content_length;
    while buf.len() < end {
        let Ok(n) = socket.read(&mut chunk).await else {
            return;
        };
        if n == 0 {
            return;
        }
        buf.extend_from_slice(&chunk[..n]);
    }
    let request: Value = serde_json::from_slice(&buf[header_end..end]).unwrap_or(Value::Null);
    fake.seen.lock().unwrap().push(request.clone());
    // Loop requests carry `tools`; chat requests do
    // not — each funnel draws from its own queue, so
    // a reply is never consumed by the wrong funnel.
    let is_loop = request.get("tools").is_some();
    let reply = {
        let queue = if is_loop {
            &fake.loop_replies
        } else {
            &fake.chat_replies
        };
        queue.lock().unwrap().pop_front().unwrap_or_else(|| {
            panic!(
                "st4 fake: no canned reply left for {} request",
                if is_loop { "loop" } else { "chat" }
            )
        })
    };
    let streaming = request
        .get("stream")
        .and_then(|v| v.as_bool())
        .unwrap_or(false);
    if !streaming {
        // Non-streaming control: one JSON reply with
        // the same message (content = chunks joined,
        // calls verbatim, same finish_reason).
        let message = json!({
            "role": "assistant",
            "content": if reply.chunks.is_empty() { Value::Null } else { Value::String(reply.chunks.concat()) },
            "tool_calls": if reply.calls.is_empty() { Value::Null } else { Value::Array(reply.calls.clone()) },
        });
        let body =
            json!({"choices": [{"message": message, "finish_reason": reply.finish_reason}]})
                .to_string();
        let response = format!(
            "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
            body.len(),
            body
        );
        let _ = socket.write_all(response.as_bytes()).await;
        return;
    }
    // Streaming: SSE head, then one `data:` line per
    // piece, `gap_ms` apart; Drop closes after the
    // content with no finish and no [DONE]; Zerotext
    // closes at once with nothing after the head.
    if socket.write_all(sse_head().as_bytes()).await.is_err() {
        return;
    }
    if reply.behaviour == Behaviour::Zerotext {
        return;
    }
    let mut lines: Vec<Value> = vec![
        json!({"choices": [{"delta": {"role": "assistant"}, "finish_reason": null}]}),
    ];
    for chunk in &reply.chunks {
        lines.push(json!({"choices": [{"delta": {"content": chunk}, "finish_reason": null}]}));
    }
    for call in &reply.calls {
        lines.push(json!({"choices": [{"delta": {"tool_calls": [call]}, "finish_reason": null}]}));
    }
    for line in lines {
        if socket
            .write_all(sse_line(&line).as_bytes())
            .await
            .is_err()
        {
            return;
        }
        let _ = socket.flush().await;
        if reply.gap_ms > 0 {
            tokio::time::sleep(Duration::from_millis(reply.gap_ms)).await;
        }
    }
    if reply.behaviour == Behaviour::Drop {
        return;
    }
    let finish = json!({"choices": [{"delta": {}, "finish_reason": reply.finish_reason}]});
    if socket
        .write_all(sse_line(&finish).as_bytes())
        .await
        .is_err()
    {
        return;
    }
    let _ = socket.write_all(b"data: [DONE]\n\n").await;
}

// ---------- harness ----------

#[derive(Clone, Default)]
struct MemoryTools {
    files: Arc<Mutex<BTreeMap<String, String>>>,
    executions: Arc<AtomicUsize>,
}

impl LoopTools for MemoryTools {
    fn execute(&self, tool: String, args: BTreeMap<String, String>) -> BackendFuture<ToolOutcome> {
        self.executions.fetch_add(1, Ordering::SeqCst);
        let this = self.clone();
        Box::pin(async move {
            let mut files = this.files.lock().unwrap();
            match tool.as_str() {
                "fs.list" => ToolOutcome::success(
                    serde_json::to_string(&files.keys().collect::<Vec<_>>()).unwrap(),
                ),
                "fs.read" => files
                    .get(&args["path"])
                    .map(|s| ToolOutcome::success(s.clone()))
                    .unwrap_or_else(|| ToolOutcome::failed(ErrorCode::ToolFailed)),
                "fs.write" => {
                    files.insert(args["path"].clone(), args["text"].clone());
                    ToolOutcome::success("memory write confirmed".into())
                }
                _ => panic!("invalid tool reached executor"),
            }
        })
    }
}

async fn serve(router: Router) -> (String, tokio::task::JoinHandle<()>) {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    (
        url,
        tokio::spawn(async move { axum::serve(listener, router).await.unwrap() }),
    )
}

static NEXT: AtomicUsize = AtomicUsize::new(1);

struct Harness {
    dir: PathBuf,
    fake: Fake,
    tools: MemoryTools,
    url: String,
    client: reqwest::Client,
    servers: Vec<tokio::task::JoinHandle<()>>,
}

#[derive(Default)]
struct Options {
    rules: Option<Arc<Mutex<Option<Vec<NetworkRule>>>>>,
    planner_model: Option<String>,
    disabled: bool,
}

impl Harness {
    async fn new(loop_replies: Vec<Canned>, chat_replies: Vec<Canned>) -> Self {
        Self::new_with(loop_replies, chat_replies, Options::default()).await
    }

    async fn new_with(
        loop_replies: Vec<Canned>,
        chat_replies: Vec<Canned>,
        options: Options,
    ) -> Self {
        let dir = std::env::temp_dir().join(format!(
            "bu2agent-st4-loop-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::SeqCst)
        ));
        std::fs::create_dir_all(dir.join("files").join("notes")).unwrap();
        std::fs::write(dir.join("files").join("notes").join("a.txt"), "alpha\n").unwrap();
        let (base, fake, fake_server) = start_fake(loop_replies, chat_replies).await;
        let config = DeepSeekConfig {
            base_url: format!("{base}/"),
            model: "fake-model-override".into(),
        };
        let broker = DeepSeekCredentialBroker::test_key("fake-loop-key");
        let mut state = AppState::with_files_root_and_approvals(
            dir.join("files"),
            Some(dir.join("approvals.jsonl")),
        )
        .with_tasks_path(dir.join("tasks.jsonl"))
        .with_task_drafts_dir(dir.join("drafts"));
        if let Some(planner_model) = &options.planner_model {
            // Stage a distinct planner model so the
            // research test can prove the request came
            // from the planner_model override slot.
            std::fs::write(
                dir.join("model.jsonl"),
                format!(
                    "{{\"kind\":\"model\",\"model\":null,\"base_url\":null,\"planner_model\":\"{planner_model}\",\"executor_model\":null,\"updated_ms\":0}}\n"
                ),
            )
            .unwrap();
            state = state.with_model_state_path(dir.join("model.jsonl"));
        }
        let tools = MemoryTools::default();
        tools
            .files
            .lock()
            .unwrap()
            .insert("seed".into(), "private seed sentinel".into());
        if options.disabled {
            // No key anywhere: the loop model cannot be
            // built, so loop_start 503s.
            let model = DeepSeekLoopModel::new(
                DeepSeekConfig::disabled(),
                DeepSeekCredentialBroker::disabled(),
            )
            .unwrap();
            assert!(model.is_none());
            state = state
                .with_deepseek(DeepSeekClient::new(
                    DeepSeekConfig::disabled(),
                    DeepSeekCredentialBroker::disabled(),
                ))
                .with_loop_backends(
                    Some(dir.join("loops.jsonl")),
                    None,
                    Some(Arc::new(tools.clone())),
                    Timeouts::default(),
                )
                .unwrap();
        } else {
            let mut model = DeepSeekLoopModel::new(config.clone(), broker.clone())
                .unwrap()
                .unwrap();
            if let Some(rules) = &options.rules {
                model = model.with_network_rules(rules.clone());
            }
            let mut client = DeepSeekClient::new(config.clone(), broker.clone());
            if let Some(rules) = &options.rules {
                client = client.with_network_rules(rules.clone());
            }
            state = state
                .with_deepseek(client)
                .with_loop_backends(
                    Some(dir.join("loops.jsonl")),
                    Some(Arc::new(model)),
                    Some(Arc::new(tools.clone())),
                    Timeouts::default(),
                )
                .unwrap();
        }
        state = state.with_auto_drive(false);
        let (url, gateway) = serve(app(state)).await;
        Self {
            dir,
            fake,
            tools,
            url,
            client: reqwest::Client::new(),
            servers: vec![fake_server, gateway],
        }
    }

    async fn post(&self, path: &str, value: Value) -> (u16, Value) {
        let response = self
            .client
            .post(format!("{}{path}", self.url))
            .json(&value)
            .send()
            .await
            .unwrap();
        (
            response.status().as_u16(),
            response.json().await.unwrap(),
        )
    }

    async fn ok(&self, path: &str, value: Value) -> Value {
        let (status, body) = self.post(path, value).await;
        assert_eq!(status, 200, "{body}");
        body
    }

    async fn get(&self, path: &str) -> (u16, Value) {
        let response = self
            .client
            .get(format!("{}{path}", self.url))
            .send()
            .await
            .unwrap();
        (
            response.status().as_u16(),
            response.json().await.unwrap(),
        )
    }

    async fn start(&self) -> String {
        self.ok(
            "/agent/loop/start",
            json!({"prompt": "private prompt sentinel"}),
        )
        .await["loop_id"]
            .as_str()
            .unwrap()
            .into()
    }

    async fn step(&self, id: &str) -> Value {
        self.ok("/agent/loop/resume", json!({"loop_id": id})).await
    }

    async fn loop_get(&self, id: &str) -> Value {
        let (status, view) = self.get(&format!("/agent/loop/get?loop_id={id}")).await;
        assert_eq!(status, 200, "{view}");
        view
    }

    async fn decide(&self, view: &Value, decision: &str) -> Value {
        let call = &view["calls"][view["queue_position"].as_u64().unwrap() as usize];
        self.ok(
            "/approval/decide",
            json!({"tool_call_id": call["approval_id"], "status": decision}),
        )
        .await;
        self.ok(
            "/agent/loop/resume",
            json!({"loop_id": view["loop_id"], "approval_id": call["approval_id"], "binding": call["binding"]}),
        )
        .await
    }

    fn requests(&self) -> Vec<Value> {
        self.fake.seen.lock().unwrap().clone()
    }
}

impl Drop for Harness {
    fn drop(&mut self) {
        for server in &self.servers {
            server.abort();
        }
        let _ = std::fs::remove_dir_all(&self.dir);
    }
}

/// A failed loop settles with no model final text, no
/// in-flight text, and no proposals (brief §4). Note
/// `final_text` on failure is the loop's own failure
/// summary ("循环状态 Failed，原因 ..."), not a model
/// reply — the assertion is that no model text
/// survived into it.
fn assert_failed_clean(view: &Value) {
    assert_eq!(view["status"], "failed", "{view}");
    assert_eq!(view["error"], "model_failed", "{view}");
    if let Some(text) = view["final_text"].as_str() {
        assert!(
            !text.contains("流式报告"),
            "model text must not survive as final_text on failure: {view}"
        );
    }
    assert!(
        view["streaming_text"].is_null(),
        "in-flight text is cleared at settle: {view}"
    );
    assert_eq!(view["proposal_count"], 0, "{view}");
}

/// A cancelled loop settles with no model final text
/// and no in-flight text either (same summary rule as
/// failure: `final_text` may carry the loop's own
/// status summary, never model text).
fn assert_no_model_final_text(view: &Value) {
    if let Some(text) = view["final_text"].as_str() {
        assert!(
            !text.contains("流式报告"),
            "model text must not survive as final_text: {view}"
        );
    }
    assert!(
        view["streaming_text"].is_null(),
        "in-flight text is cleared at settle: {view}"
    );
}

// ---------- tests ----------

#[tokio::test]
async fn st4_streamed_text_matches_nonstreaming_control() {
    assert_eq!(TEXT_CHUNKS.concat(), TEXT);
    let h = Harness::new(
        vec![Canned::text(&TEXT_CHUNKS)],
        vec![Canned::text(&TEXT_CHUNKS)],
    )
    .await;
    // Streaming: the loop drains SSE.
    let id = h.start().await;
    let view = h.step(&id).await;
    assert_eq!(view["status"], "completed", "{view}");
    assert_eq!(view["final_text"], TEXT);
    assert!(view["streaming_text"].is_null());
    // Control: the same fake, non-streaming chat
    // funnel (stream: false) — the same text, one
    // JSON reply.
    let session = h.ok("/sessions/create", json!({})).await["session_id"]
        .as_str()
        .unwrap()
        .to_string();
    let record = h
        .ok(
            "/sessions/send",
            // ST-5 (S-10): the default is streaming now; the
            // control is the explicitly non-streaming path.
            json!({"session_id": session, "text": "hello", "stream": false}),
        )
        .await;
    let turns = record["turns"].as_array().unwrap();
    let assistant = turns
        .iter()
        .rev()
        .find(|t| t["role"] == "assistant")
        .unwrap();
    assert_eq!(assistant["text"], TEXT);
    // The two funnels agree byte for byte.
    assert_eq!(
        view["final_text"].as_str().unwrap(),
        assistant["text"].as_str().unwrap()
    );
    // The loop request streamed; the chat request
    // did not.
    let requests = h.requests();
    assert_eq!(requests.len(), 2);
    assert_eq!(requests[0]["stream"], true);
    assert_eq!(requests[1]["stream"], false);
}

#[tokio::test]
async fn st4_slow_stream_exposes_incremental_text() {
    let h = Harness::new(vec![Canned::text_slow(&TEXT_CHUNKS, 700)], vec![]).await;
    let id = h.start().await;
    // Drive the round in the background (resume
    // blocks until the round settles) and poll
    // loop_get while the stream is in flight.
    let client = h.client.clone();
    let url = h.url.clone();
    let loop_id = id.clone();
    let resume = tokio::spawn(async move {
        let response = client
            .post(format!("{url}/agent/loop/resume"))
            .json(&json!({"loop_id": loop_id}))
            .send()
            .await
            .unwrap();
        response.json::<Value>().await.unwrap()
    });
    let mut seen_texts: Vec<String> = Vec::new();
    let deadline = tokio::time::Instant::now() + Duration::from_secs(15);
    loop {
        let view = h.loop_get(&id).await;
        if let Some(text) = view["streaming_text"].as_str() {
            if !text.is_empty() && !seen_texts.contains(&text.to_string()) {
                seen_texts.push(text.to_string());
            }
        }
        if resume.is_finished() {
            break;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "slow stream did not settle in time; saw {seen_texts:?}"
        );
        tokio::time::sleep(Duration::from_millis(150)).await;
    }
    let view = resume.await.unwrap();
    assert_eq!(view["status"], "completed", "{view}");
    assert_eq!(view["final_text"], TEXT);
    assert!(view["streaming_text"].is_null());
    // At least two distinct non-empty in-flight
    // values: the text really arrived incrementally.
    assert!(
        seen_texts.len() >= 2,
        "expected >= 2 distinct streaming_text values, saw {seen_texts:?}"
    );
    for text in &seen_texts {
        assert!(
            TEXT.starts_with(text.as_str()),
            "in-flight text must be a prefix of the final text: {text}"
        );
    }
    // Settled: a fresh get shows no in-flight text.
    assert!(h.loop_get(&id).await["streaming_text"].is_null());
}

#[tokio::test]
async fn st4_tool_call_round_matches_control() {
    let h = Harness::new(
        vec![
            Canned::tool_calls(
                "我来写报告并读种子。",
                vec![write_call(), read_call()],
            ),
            Canned::text(&TEXT_CHUNKS),
        ],
        vec![],
    )
    .await;
    let id = h.start().await;
    let mut view = h.step(&id).await;
    // Proposals identical to the control (the canned
    // message itself — what a non-streaming reply
    // would carry): tool, arguments, order, count.
    // The loop has no non-streaming path anymore, so
    // the fixture message IS the control.
    assert_eq!(view["proposal_count"], 2, "{view}");
    let calls = view["calls"].as_array().unwrap();
    assert_eq!(calls.len(), 2);
    assert_eq!(calls[0]["tool"], "fs.write");
    assert_eq!(calls[0]["path"], "report");
    assert_eq!(calls[1]["tool"], "fs.read");
    assert_eq!(calls[1]["path"], "seed");
    // Drive until the write parks for approval — the
    // binding is only attached when the engine
    // reaches the call in dispatch (one unit of work
    // per resume, like the smoke tests).
    for _ in 0..5 {
        if view["status"] == "awaiting_approval" {
            break;
        }
        view = h.step(&id).await;
    }
    assert_eq!(view["status"], "awaiting_approval", "{view}");
    let calls = view["calls"].as_array().unwrap();
    // The write's arguments, via its binding digest
    // (computed independently from the fixture).
    assert_eq!(
        calls[0]["binding"]["args_sha256"],
        args_digest(
            "fs.write",
            &BTreeMap::from([
                ("path".to_string(), "report".to_string()),
                ("text".to_string(), "private write sentinel".to_string()),
            ])
        )
    );
    // Approve it and drive the loop on to the final
    // round.
    let mut view = h.decide(&view, "approved").await;
    for _ in 0..5 {
        if view["status"] == "completed" {
            break;
        }
        view = h.step(&id).await;
    }
    assert_eq!(view["status"], "completed", "{view}");
    assert_eq!(view["final_text"], TEXT);
    // Both tools ran: the write landed, the read saw
    // the seed.
    assert_eq!(
        h.tools
            .files
            .lock()
            .unwrap()
            .get("report")
            .map(|s| s.as_str()),
        Some("private write sentinel")
    );
    assert!(h.tools.executions.load(Ordering::SeqCst) >= 2);
    // The assembled message round-tripped verbatim
    // into history: the next round's request carries
    // both calls with their exact arguments.
    let requests = h.requests();
    assert_eq!(requests.len(), 2);
    for (call_id, arguments) in [
        (
            "st4-write-1",
            "{\"path\":\"report\",\"text\":\"private write sentinel\"}",
        ),
        ("st4-read-1", "{\"path\":\"seed\"}"),
    ] {
        let found = requests[1]["messages"]
            .as_array()
            .unwrap()
            .iter()
            .find_map(|m| {
                m["tool_calls"].as_array()?.iter().find_map(|c| {
                    if c["id"] == call_id {
                        Some(c["function"]["arguments"].as_str().unwrap().to_string())
                    } else {
                        None
                    }
                })
            });
        assert_eq!(found.as_deref(), Some(arguments), "call {call_id} in history");
    }
}

#[tokio::test]
async fn st4_mid_stream_drop_fails_with_no_final_text() {
    let h = Harness::new(vec![Canned::drop(&TEXT_CHUNKS[..2])], vec![]).await;
    let id = h.start().await;
    let view = h.step(&id).await;
    assert_failed_clean(&view);
    // The stream did arrive (the request streamed)
    // — it was cut, not refused.
    assert_eq!(h.requests().len(), 1);
    assert_eq!(h.requests()[0]["stream"], true);
}

#[tokio::test]
async fn st4_zerotext_fails_with_no_final_text() {
    let h = Harness::new(vec![Canned::zerotext()], vec![]).await;
    let id = h.start().await;
    let view = h.step(&id).await;
    assert_failed_clean(&view);
}

#[tokio::test]
async fn st4_empty_finish_fails_with_no_final_text() {
    let h = Harness::new(vec![Canned::empty_finish()], vec![]).await;
    let id = h.start().await;
    let view = h.step(&id).await;
    assert_failed_clean(&view);
}

#[tokio::test]
async fn st4_denied_before_post_sends_no_request() {
    let rules = Arc::new(Mutex::new(Some(vec![NetworkRule {
        pattern: "127.0.0.1".to_string(),
        action: "deny".to_string(),
    }])));
    let h = Harness::new_with(
        vec![Canned::text(&TEXT_CHUNKS)],
        vec![],
        Options {
            rules: Some(rules),
            ..Default::default()
        },
    )
    .await;
    let id = h.start().await;
    let view = h.step(&id).await;
    assert_failed_clean(&view);
    assert!(
        h.requests().is_empty(),
        "deny must happen before the first POST"
    );
}

#[tokio::test]
async fn st4_no_key_loop_start_is_503() {
    let h = Harness::new_with(
        vec![],
        vec![],
        Options {
            disabled: true,
            ..Default::default()
        },
    )
    .await;
    let (status, body) = h.post("/agent/loop/start", json!({"prompt": "task"})).await;
    assert_eq!(status, 503, "{body}");
    assert!(
        body.to_string().contains("loop_model_not_configured"),
        "{body}"
    );
}

#[tokio::test]
async fn st4_research_round_streams_through_planner_model_slot() {
    let h = Harness::new_with(
        vec![Canned::text(&[REPORT])],
        vec![Canned::text_slow(&TEXT_CHUNKS, 1000)],
        Options {
            planner_model: Some("fake-planner-model".to_string()),
            ..Default::default()
        },
    )
    .await;
    // A task, running: its JSONL draft call is the
    // slow chat reply, so the task stays "running"
    // while the research loop starts.
    let task_id = h
        .ok("/tasks/create", json!({"directory": "notes"}))
        .await["task_id"]
        .as_str()
        .unwrap()
        .to_string();
    let (status, run) = h.post("/tasks/run", json!({"task_id": task_id})).await;
    assert_eq!(status, 200, "{run}");
    assert_eq!(run["status"], "running");
    let (status, started) = h
        .post(
            "/agent/loop/research/start",
            json!({"task_id": task_id}),
        )
        .await;
    assert_eq!(status, 200, "{started}");
    let loop_id = started["loop_id"].as_str().unwrap().to_string();
    assert_eq!(started["kind"], "research");
    let view = h.step(&loop_id).await;
    assert_eq!(view["status"], "completed", "{view}");
    assert_eq!(view["final_text"], REPORT);
    assert!(view["streaming_text"].is_null());
    // The research request came from the
    // planner_model override slot, and it streamed.
    let requests = h.requests();
    let research = requests
        .iter()
        .find(|r| {
            r["messages"]
                .as_array()
                .map(|m| {
                    m.iter().any(|msg| {
                        msg["content"]
                            .as_str()
                            .map(|c| c.contains("只读调研员"))
                            .unwrap_or(false)
                    })
                })
                .unwrap_or(false)
        })
        .expect("research request not seen");
    assert_eq!(research["model"], "fake-planner-model");
    assert_eq!(research["stream"], true);
}

#[tokio::test]
async fn st4_cancel_mid_stream_clears_in_flight_text() {
    let h = Harness::new(vec![Canned::text_slow(&TEXT_CHUNKS, 1000)], vec![]).await;
    let id = h.start().await;
    // Drive the round in the background, wait until
    // in-flight text is visible, then cancel.
    let client = h.client.clone();
    let url = h.url.clone();
    let loop_id = id.clone();
    let resume = tokio::spawn(async move {
        let response = client
            .post(format!("{url}/agent/loop/resume"))
            .json(&json!({"loop_id": loop_id}))
            .send()
            .await
            .unwrap();
        response.json::<Value>().await.unwrap()
    });
    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    loop {
        let view = h.loop_get(&id).await;
        if view["streaming_text"]
            .as_str()
            .map(|s| !s.is_empty())
            .unwrap_or(false)
        {
            break;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "no in-flight text appeared before the cancel"
        );
        tokio::time::sleep(Duration::from_millis(150)).await;
    }
    let cancelled = h.ok("/agent/loop/cancel", json!({"loop_id": id})).await;
    assert_eq!(cancelled["status"], "cancelled", "{cancelled}");
    let view = resume.await.unwrap();
    assert_eq!(view["status"], "cancelled", "{view}");
    assert_no_model_final_text(&view);
    assert_eq!(view["proposal_count"], 0);
}
