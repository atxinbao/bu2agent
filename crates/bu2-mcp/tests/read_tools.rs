//! Read-tool tests (brief §4): MCP results match the direct
//! store calls, audit rows match call counts, and audit
//! payloads never carry body text.

#[path = "common/mod.rs"]
mod common;

use bu2_mcp::{EntityGetParams, EntitySearchParams, MemoryListParams, MemoryReadParams, SearchParams};
use bu2_storage_graph::sqlite_store::{
    append_event, now_ms, search_chunks_hybrid, SearchMode, DB_SCHEMA_VERSION,
};
use rusqlite::params;

// sha256("zebra"), computed independently with Python
// (hashlib.sha256(b"zebra").hexdigest()) — the audit payload
// must carry this hash of the query, never the query text.
const ZEBRA_HASH: &str = "676cb75018edccf10fce6f376f2124e02c3293fa3fe8f953c75386198c714514";

#[test]
fn mcp_search_returns_same_chunk_ids_as_direct_search() {
    let mut conn = common::open_test_db();
    common::seed_mail(&mut conn, "m1", "zebra", "zebra-quokka-8391");
    common::seed_mail(&mut conn, "m2", "giraffe", "giraffe-quokka-8391");
    let state = common::make_state(conn, common::fake_backend());

    let text = state
        .search(SearchParams {
            q: "zebra".to_string(),
            limit: None,
            offset: None,
        })
        .expect("search");
    let value: serde_json::Value = serde_json::from_str(&text).expect("json");
    assert_eq!(value["query"], serde_json::json!("zebra"));
    assert_eq!(value["limit"], serde_json::json!(10));
    assert_eq!(value["offset"], serde_json::json!(0));
    let mcp_ids: Vec<String> = value["results"]
        .as_array()
        .expect("results")
        .iter()
        .map(|hit| hit["chunk_id"].as_str().expect("chunk_id").to_string())
        .collect();
    assert_eq!(value["count"], serde_json::json!(mcp_ids.len()));
    assert!(!mcp_ids.is_empty(), "zebra mail must match");
    assert!(
        mcp_ids.iter().all(|id| id.contains("m1")),
        "only the zebra mail matches: {mcp_ids:?}"
    );

    // Same query, direct store call: the same chunk id set.
    let direct = {
        let conn = state.db.lock().expect("db lock");
        search_chunks_hybrid(
            &conn,
            "zebra",
            None,
            None,
            None,
            10,
            0,
            now_ms() as i64,
            SearchMode::Hybrid,
            None,
        )
        .expect("direct search")
    };
    let mut direct_ids: Vec<String> = direct.into_iter().map(|hit| hit.chunk_id).collect();
    let mut mcp_sorted = mcp_ids.clone();
    direct_ids.sort();
    mcp_sorted.sort();
    assert_eq!(mcp_sorted, direct_ids);
}

#[test]
fn mcp_search_limit_defaults_and_clamps() {
    let mut conn = common::open_test_db();
    common::seed_mail(&mut conn, "m1", "planning", "marker-one");
    common::seed_mail(&mut conn, "m2", "planning", "marker-two");
    let state = common::make_state(conn, common::fake_backend());

    let one = state
        .search(SearchParams {
            q: "planning".to_string(),
            limit: Some(1),
            offset: None,
        })
        .expect("limit 1");
    let one: serde_json::Value = serde_json::from_str(&one).expect("json");
    assert_eq!(one["count"], serde_json::json!(1));
    assert_eq!(one["limit"], serde_json::json!(1));

    // limit 500 clamps to 50 (the loop-arm clamp, not HTTP's 200).
    let clamped = state
        .search(SearchParams {
            q: "planning".to_string(),
            limit: Some(500),
            offset: None,
        })
        .expect("clamped");
    let clamped: serde_json::Value = serde_json::from_str(&clamped).expect("json");
    assert_eq!(clamped["limit"], serde_json::json!(50));
    assert_eq!(clamped["count"], serde_json::json!(2));

    // offset pages past the first hit.
    let paged = state
        .search(SearchParams {
            q: "planning".to_string(),
            limit: None,
            offset: Some(1),
        })
        .expect("offset 1");
    let paged: serde_json::Value = serde_json::from_str(&paged).expect("json");
    assert_eq!(paged["count"], serde_json::json!(1));
    assert_ne!(
        paged["results"][0]["chunk_id"], one["results"][0]["chunk_id"],
        "offset 1 must return the other chunk"
    );
}

#[test]
fn mcp_search_empty_q_fails_and_is_audited() {
    let conn = common::open_test_db();
    let state = common::make_state(conn, common::fake_backend());
    let err = state
        .search(SearchParams {
            q: "   ".to_string(),
            limit: None,
            offset: None,
        })
        .expect_err("empty q must fail");
    assert!(err.contains("invalid arguments"), "{err}");
    let conn = state.db.lock().expect("db lock");
    let rows = common::audit_rows(&conn, "mcp.read");
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].0, "mcp.read.failed");
    let payload: serde_json::Value = serde_json::from_str(&rows[0].1).expect("json");
    assert_eq!(payload["error"], serde_json::json!("invalid_arguments"));
    assert_eq!(payload["tool"], serde_json::json!("search"));
}

#[test]
fn entity_search_and_get_match_store_calls() {
    let mut conn = common::open_test_db();
    common::seed_entity(&mut conn, "ent-1", "Ada Lovelace", "ada@example.com");
    common::seed_entity(&mut conn, "ent-2", "Grace Hopper", "grace@example.com");
    let state = common::make_state(conn, common::fake_backend());

    let text = state
        .entity_search(EntitySearchParams {
            q: "ada".to_string(),
            limit: None,
            offset: None,
        })
        .expect("entity search");
    let value: serde_json::Value = serde_json::from_str(&text).expect("json");
    assert_eq!(value["count"], serde_json::json!(1));
    assert_eq!(value["limit"], serde_json::json!(50));
    assert_eq!(value["entities"][0]["entity_id"], serde_json::json!("ent-1"));
    assert_eq!(value["entities"][0]["display_name"], serde_json::json!("Ada Lovelace"));

    // Empty q lists all.
    let all = state
        .entity_search(EntitySearchParams {
            q: "".to_string(),
            limit: None,
            offset: None,
        })
        .expect("list all");
    let all: serde_json::Value = serde_json::from_str(&all).expect("json");
    assert_eq!(all["count"], serde_json::json!(2));

    let detail = state
        .entity_get(EntityGetParams {
            entity_id: "ent-1".to_string(),
        })
        .expect("entity get");
    let detail: serde_json::Value = serde_json::from_str(&detail).expect("json");
    assert_eq!(detail["entity"]["entity_id"], serde_json::json!("ent-1"));
    assert_eq!(detail["entity"]["link_count"], serde_json::json!(0));
    assert_eq!(detail["entity"]["valid_edge_count"], serde_json::json!(0));
    assert_eq!(detail["links"], serde_json::json!([]));
    assert_eq!(detail["edges"], serde_json::json!([]));

    let err = state
        .entity_get(EntityGetParams {
            entity_id: "ent-404".to_string(),
        })
        .expect_err("unknown entity must fail");
    assert!(err.contains("unknown entity_id"), "{err}");
}

#[test]
fn memory_list_is_index_only_and_memory_read_truncates_like_the_loop_arm() {
    let mut conn = common::open_test_db();
    common::seed_memory(&mut conn, "memory-1", "user", "short note");
    // 5000 chars: the test knows the length, so the expected
    // truncation note is computed here, not read from the code.
    let long = "a".repeat(5000);
    common::seed_memory(&mut conn, "memory-2", "project", &long);
    common::seed_tombstoned_memory(&mut conn, "memory-3");
    let state = common::make_state(conn, common::fake_backend());

    let list = state
        .memory_list(MemoryListParams { layer: None })
        .expect("memory list");
    let list: serde_json::Value = serde_json::from_str(&list).expect("json");
    assert_eq!(list["count"], serde_json::json!(2), "tombstone hidden");
    let summaries: Vec<&str> = list["memories"]
        .as_array()
        .expect("memories")
        .iter()
        .map(|row| row["summary"].as_str().expect("summary"))
        .collect();
    assert!(summaries.contains(&"short note"));
    // 40-char summary + ellipsis for the long row; the full
    // 5000-char text must not be in the list response.
    assert!(summaries.iter().any(|s| *s == "a".repeat(40) + "…"));
    assert!(!list.to_string().contains(&"a".repeat(100)));

    // Project layer only.
    let project = state
        .memory_list(MemoryListParams {
            layer: Some("project".to_string()),
        })
        .expect("project list");
    let project: serde_json::Value = serde_json::from_str(&project).expect("json");
    assert_eq!(project["count"], serde_json::json!(1));

    // Short read: full text, no truncation note.
    let short = state
        .memory_read(MemoryReadParams {
            memory_id: "memory-1".to_string(),
        })
        .expect("short read");
    assert_eq!(short, "[memory-1 user] short note");

    // Long read: the loop arm's exact rendering — leading note
    // names the full length (5000), head is the first 4000 chars.
    let expected_head = "a".repeat(4000);
    let expected = format!("[memory-2 project] （全文共 5000 字，已截断）\n{expected_head}");
    let read = state
        .memory_read(MemoryReadParams {
            memory_id: "memory-2".to_string(),
        })
        .expect("long read");
    assert_eq!(read, expected);

    // Tombstone and unknown ids answer as not found.
    let err = state
        .memory_read(MemoryReadParams {
            memory_id: "memory-3".to_string(),
        })
        .expect_err("tombstone must fail");
    assert!(err.contains("memory not found"), "{err}");
    let err = state
        .memory_read(MemoryReadParams {
            memory_id: "memory-404".to_string(),
        })
        .expect_err("unknown must fail");
    assert!(err.contains("memory not found"), "{err}");
}

#[test]
fn audit_row_count_matches_call_count_and_payloads_carry_no_body_text() {
    let mut conn = common::open_test_db();
    common::seed_mail(&mut conn, "m1", "zebra", "zebra-quokka-8391");
    common::seed_memory(&mut conn, "memory-1", "user", "zebra-quokka-8391 secret note");
    let state = common::make_state(conn, common::fake_backend());

    // Two successes + one failure = three audit rows.
    state
        .search(SearchParams {
            q: "zebra".to_string(),
            limit: None,
            offset: None,
        })
        .expect("search");
    state
        .memory_read(MemoryReadParams {
            memory_id: "memory-1".to_string(),
        })
        .expect("memory read");
    state
        .search(SearchParams {
            q: "".to_string(),
            limit: None,
            offset: None,
        })
        .expect_err("empty q fails");

    let conn = state.db.lock().expect("db lock");
    let rows = common::audit_rows(&conn, "mcp.read");
    assert_eq!(rows.len(), 3);
    assert_eq!(rows[0].0, "mcp.read.succeeded");
    assert_eq!(rows[1].0, "mcp.read.succeeded");
    assert_eq!(rows[2].0, "mcp.read.failed");
    // Grep-level: no audit payload contains the seeded body
    // marker, and no payload contains the memory full text.
    for (_, payload) in &rows {
        assert!(
            !payload.contains("zebra-quokka-8391"),
            "audit payload leaks body text: {payload}"
        );
        assert!(
            !payload.contains("secret note"),
            "audit payload leaks body text: {payload}"
        );
    }
    // The search payload carries the query hash, not the query.
    let payload: serde_json::Value = serde_json::from_str(&rows[0].1).expect("json");
    assert_eq!(payload["query_hash"], serde_json::json!(ZEBRA_HASH));
    assert!(payload.get("q").is_none(), "raw query must not be stored");
    assert_eq!(payload["count"], serde_json::json!(1));
    assert_eq!(payload["tool"], serde_json::json!("search"));
    assert_eq!(state.audit_failure_count(), 0);
}

#[test]
fn redact_allowlist_keeps_mcp_fields_and_drops_body_text() {
    let mut conn = common::open_test_db();
    // Write an mcp.read row whose payload smuggles a body-text
    // field next to the allowlisted ones: the choke point must
    // keep the allowlisted fields and drop the smuggled one.
    let tx = conn.transaction().expect("tx");
    append_event(
        &tx,
        "mcp.read",
        "search",
        "mcp.read.succeeded",
        r#"{"tool":"search","query_hash":"abc","count":1,"result_ids":["chunk-mail-m1-0"],"body_text":"zebra-quokka-8391 secret","snippet":"zebra-quokka-8391 secret"}"#,
        "test-mcp",
        now_ms() as i64,
        DB_SCHEMA_VERSION,
    )
    .expect("append");
    tx.commit().expect("commit");
    let rows = common::audit_rows(&conn, "mcp.read");
    assert_eq!(rows.len(), 1);
    let payload: serde_json::Value = serde_json::from_str(&rows[0].1).expect("json");
    assert_eq!(payload["tool"], serde_json::json!("search"));
    assert_eq!(payload["query_hash"], serde_json::json!("abc"));
    assert_eq!(payload["count"], serde_json::json!(1));
    assert_eq!(
        payload["result_ids"],
        serde_json::json!(["chunk-mail-m1-0"])
    );
    assert!(payload.get("body_text").is_none(), "body_text must be dropped");
    assert!(payload.get("snippet").is_none(), "snippet must be dropped");
    assert!(!rows[0].1.contains("zebra-quokka-8391"));
    // The same choke point drops unknown fields on the write kind.
    let tx = conn.transaction().expect("tx");
    append_event(
        &tx,
        "mcp.write",
        "reminders_set_completed",
        "mcp.write.pending",
        r#"{"tool":"reminders_set_completed","reminder_id":"reminder-1","approval_id":"approval-mcp-1","status":"pending","title":"secret title"}"#,
        "test-mcp",
        now_ms() as i64,
        DB_SCHEMA_VERSION,
    )
    .expect("append");
    tx.commit().expect("commit");
    let rows = common::audit_rows(&conn, "mcp.write");
    assert_eq!(rows.len(), 1);
    let payload: serde_json::Value = serde_json::from_str(&rows[0].1).expect("json");
    assert_eq!(payload["reminder_id"], serde_json::json!("reminder-1"));
    assert_eq!(payload["approval_id"], serde_json::json!("approval-mcp-1"));
    assert_eq!(payload["status"], serde_json::json!("pending"));
    assert!(payload.get("title").is_none(), "title must be dropped");
    // The `error` field survives (fixed code word only).
    let _ = conn.execute(
        "DELETE FROM events WHERE aggregate_kind = 'mcp.write'",
        params![],
    );
    let tx = conn.transaction().expect("tx");
    append_event(
        &tx,
        "mcp.write",
        "reminders_set_completed",
        "mcp.write.failed",
        r#"{"tool":"reminders_set_completed","reminder_id":"reminder-1","status":"failed","error":"approval_rejected"}"#,
        "test-mcp",
        now_ms() as i64,
        DB_SCHEMA_VERSION,
    )
    .expect("append");
    tx.commit().expect("commit");
    let rows = common::audit_rows(&conn, "mcp.write");
    let payload: serde_json::Value = serde_json::from_str(&rows[0].1).expect("json");
    assert_eq!(payload["error"], serde_json::json!("approval_rejected"));
}
