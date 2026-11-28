//! ST-1 streaming tests: `reply_stream` against a canned-SSE
//! fake provider on 127.0.0.1. The fake key is `test-key`;
//! no real credential is used anywhere. Expected event
//! sequences are written by hand from the canned payloads
//! below, not copied from the code's output.

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use mock_gateway::deepseek::{
    DeepSeekClient, DeepSeekConfig, DeepSeekCredentialBroker, StreamStartError,
};
use mock_gateway::policy_store::NetworkRule;
use mock_gateway::sse::{StreamEvent, StreamUsage};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;

/// One-shot fake SSE provider: reads one POST, records it,
/// then writes the head + body in small pieces (so the
/// client's `chunk()` sees split lines and split multi-byte
/// characters) and closes the connection.
async fn start_fake_sse(
    head: &str,
    body: &[u8],
) -> (
    std::net::SocketAddr,
    Arc<Mutex<String>>,
    Arc<AtomicUsize>,
    tokio::task::JoinHandle<()>,
) {
    let listener = TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind fake sse");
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
        // Small pieces + flush: the client must reassemble
        // split lines and split multi-byte characters.
        for piece in body.chunks(13) {
            if socket.write_all(piece).await.is_err() {
                return;
            }
            let _ = socket.flush().await;
            tokio::time::sleep(std::time::Duration::from_millis(2)).await;
        }
    });
    (addr, seen, connections, handle)
}

fn find_subslice(haystack: &[u8], needle: &[u8]) -> Option<usize> {
    haystack.windows(needle.len()).position(|w| w == needle)
}

fn sse_head() -> &'static str {
    "HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nCache-Control: no-cache\r\nConnection: close\r\n\r\n"
}

fn client_for(fake_addr: std::net::SocketAddr) -> DeepSeekClient {
    DeepSeekClient::new(
        DeepSeekConfig {
            base_url: format!("http://{fake_addr}"),
            model: "deepseek-flash".to_string(),
        },
        DeepSeekCredentialBroker::test_key("test-key"),
    )
}

async fn collect_events(handle: &mut mock_gateway::deepseek::StreamHandle) -> Vec<StreamEvent> {
    let mut events = Vec::new();
    while let Some(event) = handle.events().recv().await {
        let terminal = matches!(
            event,
            StreamEvent::Finished { .. } | StreamEvent::StreamFailed { .. }
        );
        events.push(event);
        if terminal {
            break;
        }
    }
    events
}

fn sse_chunk(json: &str) -> String {
    format!("data: {json}\n\n")
}

#[tokio::test]
async fn reply_stream_delivers_reasoning_content_and_usage_then_done() {
    // Canned sequence, ST-0 shape: role-only first chunk,
    // reasoning first, then content, final chunk with usage,
    // then [DONE]. Expected events are read off this payload
    // by hand.
    let body = [
        sse_chunk(r#"{"choices":[{"delta":{"role":"assistant","content":null,"reasoning_content":""},"finish_reason":null}]}"#),
        sse_chunk(r#"{"choices":[{"delta":{"reasoning_content":"思"},"finish_reason":null}]}"#),
        sse_chunk(r#"{"choices":[{"delta":{"reasoning_content":"考"},"finish_reason":null}]}"#),
        sse_chunk(r#"{"choices":[{"delta":{"content":"你"},"finish_reason":null}]}"#),
        sse_chunk(r#"{"choices":[{"delta":{"content":"好"},"finish_reason":null}]}"#),
        sse_chunk(r#"{"choices":[{"delta":{"content":""},"finish_reason":"stop"}],"usage":{"prompt_tokens":10,"completion_tokens":8,"completion_tokens_details":{"reasoning_tokens":3}}}"#),
        "data: [DONE]\n\n".to_string(),
    ]
    .concat();
    let (fake_addr, seen, _connections, fake) = start_fake_sse(sse_head(), body.as_bytes()).await;
    let client = client_for(fake_addr);
    let mut handle = client
        .reply_stream(&[], "你好")
        .await
        .expect("stream must start");
    let events = collect_events(&mut handle).await;
    assert_eq!(
        events,
        vec![
            StreamEvent::ReasoningDelta("思".to_string()),
            StreamEvent::ReasoningDelta("考".to_string()),
            StreamEvent::TextDelta("你".to_string()),
            StreamEvent::TextDelta("好".to_string()),
            StreamEvent::Finished {
                finish_reason: "stop".to_string(),
                usage: Some(StreamUsage {
                    prompt_tokens: 10,
                    completion_tokens: 8,
                    reasoning_tokens: Some(3),
                }),
            },
        ]
    );

    // Request assertions (AO-6 F1 same shape): stream true,
    // no stream_options (S-06 corrected), Bearer test-key,
    // and the full key nowhere in the body.
    let request = seen.lock().expect("seen lock").clone();
    assert!(
        request.starts_with("POST /chat/completions "),
        "path: {request}"
    );
    let (head, body) = request.split_once("\r\n\r\n").expect("request head/body");
    assert!(
        body.contains("\"stream\":true"),
        "request must ask for a stream: {body}"
    );
    assert!(
        !body.contains("stream_options"),
        "S-06: no include_usage is sent: {body}"
    );
    assert!(
        !body.contains("test-key"),
        "the key must never be in the body"
    );
    assert!(
        head.lines().any(|line| {
            line.split_once(':').is_some_and(|(name, value)| {
                name.eq_ignore_ascii_case("authorization") && value.trim() == "Bearer test-key"
            })
        }),
        "request must carry Bearer test-key"
    );
    fake.abort();
}

#[tokio::test]
async fn reply_stream_reports_failure_when_connection_drops_mid_stream() {
    // Two chunks, then the provider closes the connection:
    // no [DONE], no finish_reason.
    let body = [
        sse_chunk(r#"{"choices":[{"delta":{"reasoning_content":"思"},"finish_reason":null}]}"#),
        sse_chunk(r#"{"choices":[{"delta":{"content":"你"},"finish_reason":null}]}"#),
    ]
    .concat();
    let (fake_addr, _seen, _connections, fake) = start_fake_sse(sse_head(), body.as_bytes()).await;
    let client = client_for(fake_addr);
    let mut handle = client
        .reply_stream(&[], "你好")
        .await
        .expect("stream must start");
    let events = collect_events(&mut handle).await;
    assert_eq!(
        events,
        vec![
            StreamEvent::ReasoningDelta("思".to_string()),
            StreamEvent::TextDelta("你".to_string()),
            StreamEvent::StreamFailed {
                reason: "stream ended without [DONE]".to_string(),
            },
        ],
        "events received before the cut must be kept"
    );
    fake.abort();
}

#[tokio::test]
async fn reply_stream_denied_before_post_sends_no_request() {
    let (fake_addr, _seen, connections, fake) = start_fake_sse(sse_head(), b"").await;
    let rules = Arc::new(Mutex::new(Some(vec![NetworkRule {
        pattern: "127.0.0.1".to_string(),
        action: "deny".to_string(),
    }])));
    let client = client_for(fake_addr).with_network_rules(rules);
    let err = match client.reply_stream(&[], "你好").await {
        Ok(_) => panic!("deny must refuse"),
        Err(err) => err,
    };
    assert_eq!(err, StreamStartError::Denied("127.0.0.1".to_string()));
    // Give a denied client no chance to connect in the
    // background: the count must stay zero.
    tokio::time::sleep(std::time::Duration::from_millis(100)).await;
    assert_eq!(
        connections.load(Ordering::SeqCst),
        0,
        "deny must send 0 requests"
    );
    fake.abort();
}

#[tokio::test]
async fn reply_stream_disabled_without_key() {
    let client = DeepSeekClient::new(
        DeepSeekConfig {
            base_url: "http://127.0.0.1:1".to_string(),
            model: "deepseek-flash".to_string(),
        },
        DeepSeekCredentialBroker::disabled(),
    );
    let err = match client.reply_stream(&[], "你好").await {
        Ok(_) => panic!("no key must refuse"),
        Err(err) => err,
    };
    assert_eq!(err, StreamStartError::Disabled);
}

#[tokio::test]
async fn reply_stream_reports_provider_http_status_as_failure() {
    let head =
        "HTTP/1.1 401 Unauthorized\r\nContent-Type: application/json\r\nConnection: close\r\n\r\n";
    let body = br#"{"error":{"message":"Incorrect API key","type":"authentication_error"}}"#;
    let (fake_addr, _seen, _connections, fake) = start_fake_sse(head, body).await;
    let client = client_for(fake_addr);
    let mut handle = client
        .reply_stream(&[], "你好")
        .await
        .expect("stream must start: the POST itself succeeds");
    let events = collect_events(&mut handle).await;
    assert_eq!(
        events,
        vec![StreamEvent::StreamFailed {
            reason: "provider HTTP 401".to_string(),
        }]
    );
    // The error body must never be surfaced in the event.
    assert!(!format!("{events:?}").contains("Incorrect API key"));
    fake.abort();
}

#[tokio::test]
async fn reply_still_sends_stream_false() {
    // Regression: the old path is untouched by this batch.
    let body = serde_json::json!({
        "id": "chatcmpl-test",
        "object": "chat.completion",
        "model": "deepseek-flash",
        "choices": [{ "index": 0, "message": { "role": "assistant", "content": "模型回复" }, "finish_reason": "stop" }],
    })
    .to_string();
    let head = format!(
        "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
        body.len()
    );
    let (fake_addr, seen, _connections, fake) = start_fake_sse(&head, body.as_bytes()).await;
    let client = client_for(fake_addr);
    let outcome = client.reply("你好").await;
    assert_eq!(
        outcome,
        mock_gateway::deepseek::DeepseekOutcome::Replied("模型回复".to_string())
    );
    let request = seen.lock().expect("seen lock").clone();
    let (_head, body) = request.split_once("\r\n\r\n").expect("request head/body");
    assert!(
        body.contains("\"stream\":false"),
        "old path still asks stream:false: {body}"
    );
    fake.abort();
}
