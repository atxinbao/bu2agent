//! Integration tests verifying `POST /sessions/send` injects long-term
//! memories (`user_memories`, `project_memories`, and session execution
//! progress via `memory_context::load_loop_memory`) as a transient leading
//! `system` message for both non-streaming and streaming calls, without
//! persisting the `system` turn into `record.turns`.

use std::sync::{Arc, Mutex};
use std::time::Duration;

use axum::{
    extract::State,
    http::header,
    response::IntoResponse,
    routing::post,
    Json, Router,
};
use mock_gateway::deepseek::{DeepSeekClient, DeepSeekConfig, DeepSeekCredentialBroker};
use mock_gateway::server::{app, AppState};
use serde_json::{json, Value};
use tokio::net::TcpListener;

#[derive(Clone, Default)]
struct RecordingFake {
    requests: Arc<Mutex<Vec<Value>>>,
}

async fn handle_chat_completions(
    State(fake): State<RecordingFake>,
    Json(body): Json<Value>,
) -> impl IntoResponse {
    let stream = body["stream"].as_bool().unwrap_or(false);
    fake.requests.lock().expect("requests lock").push(body);
    if stream {
        let sse = concat!(
            "data: {\"choices\":[{\"delta\":{\"content\":\"收到\"},\"finish_reason\":null}]}\n\n",
            "data: {\"choices\":[{\"delta\":{},\"finish_reason\":\"stop\"}],\"usage\":{\"prompt_tokens\":10,\"completion_tokens\":2,\"reasoning_tokens\":0}}\n\n",
            "data: [DONE]\n\n"
        );
        (
            [(header::CONTENT_TYPE, "text/event-stream")],
            sse.to_string(),
        )
            .into_response()
    } else {
        Json(json!({
            "choices": [{
                "message": { "role": "assistant", "content": "收到" },
                "finish_reason": "stop"
            }]
        }))
        .into_response()
    }
}

async fn start_recording_fake() -> (String, Arc<Mutex<Vec<Value>>>, tokio::task::JoinHandle<()>) {
    let fake = RecordingFake::default();
    let requests = fake.requests.clone();
    let router = Router::new()
        .route("/chat/completions", post(handle_chat_completions))
        .with_state(fake);
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind fake");
    let addr = listener.local_addr().expect("fake addr");
    let handle = tokio::spawn(async move {
        axum::serve(listener, router).await.expect("serve fake");
    });
    (format!("http://{addr}"), requests, handle)
}

fn temp_dir(name: &str) -> std::path::PathBuf {
    let dir = std::env::temp_dir().join(format!("mock-session-memory-{name}-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(dir.join("files")).expect("create temp dir");
    dir
}

async fn wait_for_turn_count(client: &reqwest::Client, base_url: &str, session_id: &str, expected: usize) -> Value {
    for _ in 0..100 {
        let resp = client
            .get(format!("{base_url}/sessions/get?session_id={session_id}"))
            .send()
            .await
            .expect("get session");
        let body: Value = resp.json().await.expect("session json");
        if body["turns"].as_array().is_some_and(|turns| turns.len() >= expected) {
            return body;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    panic!("timed out waiting for {expected} turns on {session_id}");
}

#[tokio::test]
async fn sessions_send_injects_memories_without_persisting_system_turn() {
    let dir = temp_dir("inject");
    let (fake_url, requests, fake_handle) = start_recording_fake().await;
    let config = DeepSeekConfig {
        base_url: fake_url,
        model: "fixture".to_string(),
    };
    let broker = DeepSeekCredentialBroker::test_key("test-key");
    let state = AppState::with_files_root_and_approvals(
        dir.join("files"),
        Some(dir.join("approvals.jsonl")),
    )
    .with_sessions_path(dir.join("sessions.jsonl"))
    .with_deepseek(DeepSeekClient::new(config, broker))
    .with_sqlite_path(dir.join("gateway.sqlite3"));
    state.sqlite_import_and_switch().expect("switch sqlite");

    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind gateway");
    let base_url = format!("http://{}", listener.local_addr().expect("gateway addr"));
    let server = tokio::spawn(async move {
        axum::serve(listener, app(state)).await.expect("serve gateway");
    });

    let client = reqwest::Client::new();

    // Save a global user memory and a project memory.
    let user_resp: Value = client
        .post(format!("{base_url}/memories/save"))
        .json(&json!({
            "layer": "user",
            "content": "周五下午通常留给家人",
            "source": { "author": "user" }
        }))
        .send()
        .await
        .expect("save user memory")
        .error_for_status()
        .expect("user memory ok")
        .json()
        .await
        .expect("user memory json");
    let user_memory_id = user_resp["memory_id"].as_str().expect("memory_id").to_string();

    client
        .post(format!("{base_url}/memories/save"))
        .json(&json!({
            "layer": "project",
            "content": "小林负责项目 A",
            "source": { "author": "user" }
        }))
        .send()
        .await
        .expect("save project memory")
        .error_for_status()
        .expect("project memory ok");

    // Create a brand new session and send a non-streaming message.
    let created: Value = client
        .post(format!("{base_url}/sessions/create"))
        .json(&json!({}))
        .send()
        .await
        .expect("create session")
        .json()
        .await
        .expect("created json");
    let session_id = created["session_id"].as_str().expect("session_id").to_string();

    let send_resp = client
        .post(format!("{base_url}/sessions/send"))
        .json(&json!({
            "session_id": session_id,
            "text": "帮我准备周五的安排",
            "stream": false
        }))
        .send()
        .await
        .expect("non-stream send");
    assert_eq!(send_resp.status(), reqwest::StatusCode::OK);

    let session = client
        .get(format!("{base_url}/sessions/get?session_id={session_id}"))
        .send()
        .await
        .expect("get session")
        .json::<Value>()
        .await
        .expect("session json");
    let turns = session["turns"].as_array().expect("turns");
    assert_eq!(turns.len(), 2, "system memory prefix must not be persisted: {session}");
    assert_eq!(turns[0]["role"], "user");
    assert_eq!(turns[1]["role"], "assistant");

    {
        let recorded = requests.lock().expect("requests lock");
        assert_eq!(recorded.len(), 1);
        let messages = recorded[0]["messages"].as_array().expect("messages");
        assert_eq!(messages[0]["role"], "system");
        let sys = messages[0]["content"].as_str().expect("system content");
        assert!(sys.contains("[记忆·指令]"), "missing instruction header: {sys}");
        assert!(sys.contains("周五下午通常留给家人"), "missing user memory: {sys}");
        assert!(sys.contains("[记忆·笔记]"), "missing notes header: {sys}");
        assert!(sys.contains("小林负责项目 A"), "missing project memory: {sys}");
        assert_eq!(messages[1]["role"], "user");
        assert_eq!(messages[1]["content"], "帮我准备周五的安排");
    }

    // Streaming send on a fresh session also gets the system memory prefix.
    let created2: Value = client
        .post(format!("{base_url}/sessions/create"))
        .json(&json!({}))
        .send()
        .await
        .expect("create session 2")
        .json()
        .await
        .expect("created2 json");
    let session_id2 = created2["session_id"].as_str().expect("session_id2").to_string();

    let stream_resp = client
        .post(format!("{base_url}/sessions/send"))
        .json(&json!({
            "session_id": session_id2,
            "text": "小林负责哪个项目",
            "stream": true
        }))
        .send()
        .await
        .expect("stream send");
    assert_eq!(stream_resp.status(), reqwest::StatusCode::ACCEPTED);
    let session2 = wait_for_turn_count(&client, &base_url, &session_id2, 2).await;
    assert_eq!(session2["turns"][0]["role"], "user");
    assert_eq!(session2["turns"][1]["role"], "assistant");

    {
        let recorded = requests.lock().expect("requests lock");
        assert_eq!(recorded.len(), 2);
        let messages = recorded[1]["messages"].as_array().expect("messages");
        assert_eq!(messages[0]["role"], "system");
        let sys = messages[0]["content"].as_str().expect("system content");
        assert!(sys.contains("周五下午通常留给家人"), "missing user memory in stream: {sys}");
        assert!(sys.contains("小林负责项目 A"), "missing project memory in stream: {sys}");
    }

    // Tombstoning the user memory excludes it from subsequent sends.
    client
        .post(format!("{base_url}/memories/{user_memory_id}/delete"))
        .send()
        .await
        .expect("delete memory")
        .error_for_status()
        .expect("delete ok");

    let send_resp3 = client
        .post(format!("{base_url}/sessions/send"))
        .json(&json!({
            "session_id": session_id2,
            "text": "周五下午有什么限制吗",
            "stream": false
        }))
        .send()
        .await
        .expect("send after delete");
    assert_eq!(send_resp3.status(), reqwest::StatusCode::OK);

    {
        let recorded = requests.lock().expect("requests lock");
        assert_eq!(recorded.len(), 3);
        let messages = recorded[2]["messages"].as_array().expect("messages");
        assert_eq!(messages[0]["role"], "system");
        let sys = messages[0]["content"].as_str().expect("system content");
        assert!(!sys.contains("周五下午通常留给家人"), "deleted memory leaked: {sys}");
        assert!(sys.contains("小林负责项目 A"), "active project memory dropped: {sys}");
    }

    server.abort();
    fake_handle.abort();
    let _ = std::fs::remove_dir_all(&dir);
}
