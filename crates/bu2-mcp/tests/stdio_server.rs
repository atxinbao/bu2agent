//! Stdio server test (spike gate (a) + stdout purity):
//! the built `bu2-mcp-server` binary opens a real DB file,
//! answers initialize / tools/list / tools/call over stdin,
//! every stdout line parses as JSON, and it exits 0 on stdin
//! EOF. The probe's driver pattern, against the product
//! binary.

#[path = "common/mod.rs"]
mod common;

use std::io::{BufRead, BufReader, Write};
use std::process::{Child, Command, Stdio};
use std::sync::mpsc;
use std::time::Duration;

use bu2_storage_graph::sqlite_store::open_db;

fn temp_dir() -> std::path::PathBuf {
    let dir = std::env::temp_dir().join(format!("bu2-mcp-stdio-test-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).expect("mkdir");
    dir
}

struct Driver {
    child: Child,
    stdin: std::process::ChildStdin,
    lines: mpsc::Receiver<String>,
    next_id: u64,
}

impl Driver {
    fn spawn(db_path: &std::path::Path) -> Self {
        let mut child = Command::new(env!("CARGO_BIN_EXE_bu2-mcp-server"))
            .env("MOCK_SQLITE_PATH", db_path)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .expect("spawn server");
        let stdin = child.stdin.take().expect("stdin");
        let stdout = child.stdout.take().expect("stdout");
        let (tx, rx) = mpsc::channel();
        std::thread::spawn(move || {
            let reader = BufReader::new(stdout);
            for line in reader.lines() {
                match line {
                    Ok(line) => {
                        if tx.send(line).is_err() {
                            break;
                        }
                    }
                    Err(_) => break,
                }
            }
        });
        Self {
            child,
            stdin,
            lines: rx,
            next_id: 1,
        }
    }

    fn send(&mut self, text: &str) {
        self.stdin
            .write_all(text.as_bytes())
            .expect("write stdin");
        self.stdin.write_all(b"\n").expect("write newline");
        self.stdin.flush().expect("flush stdin");
    }

    fn request(&mut self, method: &str, params: serde_json::Value) -> u64 {
        let id = self.next_id;
        self.next_id += 1;
        self.send(
            &serde_json::json!({
                "jsonrpc": "2.0",
                "id": id,
                "method": method,
                "params": params,
            })
            .to_string(),
        );
        id
    }

    fn notify(&mut self, method: &str) {
        self.send(
            &serde_json::json!({
                "jsonrpc": "2.0",
                "method": method,
            })
            .to_string(),
        );
    }

    /// Next stdout line, parsed as JSON. Any line that is not
    /// valid JSON fails the test: stdout purity is the red
    /// line (a stray log line breaks the protocol).
    fn next_json(&self) -> serde_json::Value {
        let line = self
            .lines
            .recv_timeout(Duration::from_secs(30))
            .expect("server answered");
        serde_json::from_str(&line).unwrap_or_else(|_| panic!("stdout line is not JSON: {line}"))
    }
}

#[test]
fn stdio_server_answers_real_search_and_exits_cleanly() {
    let dir = temp_dir();
    let db_path = dir.join("gateway.sqlite3");
    {
        let mut conn = open_db(&db_path).expect("open db");
        common::seed_mail(&mut conn, "m1", "zebra", "zebra-quokka-8391");
    }
    let mut driver = Driver::spawn(&db_path);

    // initialize: protocol 2025-11-25, serverInfo names this product.
    let init_id = driver.request(
        "initialize",
        serde_json::json!({
            "protocolVersion": "2025-11-25",
            "capabilities": {},
            "clientInfo": {"name": "r5-test-driver", "version": "0.1.0"},
        }),
    );
    let init = driver.next_json();
    assert_eq!(init["id"], serde_json::json!(init_id));
    assert_eq!(
        init["result"]["serverInfo"]["name"],
        serde_json::json!("bu2agent-mcp")
    );
    assert_eq!(
        init["result"]["serverInfo"]["version"],
        serde_json::json!("0.1.0")
    );
    assert_eq!(
        init["result"]["protocolVersion"],
        serde_json::json!("2025-11-25")
    );
    driver.notify("notifications/initialized");

    // tools/list: the eleven tools, each with an input schema.
    let list_id = driver.request("tools/list", serde_json::json!({}));
    let list = driver.next_json();
    assert_eq!(list["id"], serde_json::json!(list_id));
    let tools = list["result"]["tools"].as_array().expect("tools array");
    assert_eq!(tools.len(), 11, "5 reads + 6 approval-gated writes");
    let names: Vec<&str> = tools
        .iter()
        .map(|tool| tool["name"].as_str().expect("tool name"))
        .collect();
    for name in [
        "search",
        "entity_search",
        "entity_get",
        "memory_list",
        "memory_read",
        "reminders_set_completed",
        "reminders_create",
        "calendar_create",
        "memory_save",
        "memory_deactivate",
        "commitments_confirm",
    ] {
        assert!(names.contains(&name), "missing tool {name}: {names:?}");
    }
    for tool in tools {
        assert!(
            tool["inputSchema"].is_object(),
            "tool {} must carry an inputSchema",
            tool["name"]
        );
    }
    // search's schema requires q.
    let search_tool = tools.iter().find(|tool| tool["name"] == "search").expect("search");
    let required = search_tool["inputSchema"]["required"]
        .as_array()
        .expect("required");
    assert!(required.iter().any(|field| field == "q"));

    // tools/call search: the seeded chunk comes back.
    let call_id = driver.request(
        "tools/call",
        serde_json::json!({
            "name": "search",
            "arguments": {"q": "zebra"},
        }),
    );
    let call = driver.next_json();
    assert_eq!(call["id"], serde_json::json!(call_id));
    assert_eq!(call["result"]["isError"], serde_json::json!(false));
    let text = call["result"]["content"][0]["text"]
        .as_str()
        .expect("text content");
    let envelope: serde_json::Value = serde_json::from_str(text).expect("envelope json");
    assert_eq!(envelope["count"], serde_json::json!(1));
    assert!(envelope["results"][0]["chunk_id"]
        .as_str()
        .expect("chunk id")
        .contains("m1"));

    // tools/call with a missing required argument is an error
    // (JSON-RPC error or isError result — either shape counts
    // as an error, never a success).
    let bad_id = driver.request(
        "tools/call",
        serde_json::json!({
            "name": "search",
            "arguments": {},
        }),
    );
    let bad = driver.next_json();
    assert_eq!(bad["id"], serde_json::json!(bad_id));
    let is_error = bad.get("error").is_some()
        || bad["result"]["isError"].as_bool().unwrap_or(false);
    assert!(is_error, "missing q must error: {bad}");

    // Close stdin: the server exits on EOF.
    drop(driver.stdin);
    let status = driver
        .child
        .wait_timeout(Duration::from_secs(10))
        .expect("wait")
        .expect("server exited");
    assert!(status.success(), "server exit status: {status}");
    let mut stderr = String::new();
    use std::io::Read;
    if let Some(mut err) = driver.child.stderr.take() {
        let _ = err.read_to_string(&mut stderr);
    }
    assert!(
        !stderr.contains("zebra-quokka-8391"),
        "stderr must never carry content: {stderr}"
    );

    // The server's calls left audit rows in the real DB file:
    // the successful search. (The missing-q call never reached
    // the tool — rmcp rejects it at argument parsing, so there
    // is no tool execution to audit; audit covers every tool
    // execution, success or failure inside the tool.)
    let conn = open_db(&db_path).expect("reopen db");
    let rows = common::audit_rows(&conn, "mcp.read");
    assert_eq!(rows.len(), 1, "one audited search execution");
    assert_eq!(rows[0].0, "mcp.read.succeeded");
    let _ = std::fs::remove_dir_all(&dir);
}

// `wait_timeout` needs the process to be waited on without
// blocking the test thread forever; std's `Child` has no
// `wait_timeout`, so add it here via a helper trait.
trait WaitTimeout {
    fn wait_timeout(&mut self, timeout: Duration) -> std::io::Result<Option<std::process::ExitStatus>>;
}

impl WaitTimeout for Child {
    fn wait_timeout(&mut self, timeout: Duration) -> std::io::Result<Option<std::process::ExitStatus>> {
        let start = std::time::Instant::now();
        loop {
            match self.try_wait()? {
                Some(status) => return Ok(Some(status)),
                None => {
                    if start.elapsed() > timeout {
                        return Ok(None);
                    }
                    std::thread::sleep(Duration::from_millis(50));
                }
            }
        }
    }
}
