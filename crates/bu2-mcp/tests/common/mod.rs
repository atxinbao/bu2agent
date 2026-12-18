//! Shared fixtures for bu2-mcp integration tests: an
//! in-memory migrated DB, seeded index / memory / entity rows,
//! and audit/effect/approval readers.
//!
//! Helpers are used unevenly across the test binaries that
//! include this module, so dead-code warnings are silenced
//! here (each binary compiles its own copy).
#![allow(dead_code)]

use std::sync::Arc;

use bu2_agent_runtime::effect_store::EffectFileRecord;
use bu2_agent_runtime::approval_store::ApprovalFileRecord;
use bu2_connectors::device_backend::{FakeReminderBackend, ReminderBackend};
use bu2_mcp::McpState;
use bu2_storage_graph::memory_store::{insert_memory, MemoryRow, MemoryScope};
use bu2_storage_graph::sqlite_store::{
    apply_migrations, index_source_payload, schema_version, IndexInput,
};
use rusqlite::{params, Connection};

pub fn open_test_db() -> Connection {
    let mut conn = Connection::open_in_memory().expect("in-memory db");
    apply_migrations(&mut conn).expect("migrate");
    assert_eq!(schema_version(&conn).expect("version"), 28);
    conn
}

/// One mail item whose body carries `marker` (a distinctive
/// string the audit-grep tests assert never appears in any
/// audit payload). `keyword` is a plain English word the FTS
/// query matches on.
pub fn seed_mail(conn: &mut Connection, id: &str, keyword: &str, marker: &str) {
    let body = format!("{keyword} planning note {marker}");
    let input = IndexInput {
        source_type: "mail",
        source_id: id.to_string(),
        native_id: format!("native-{id}"),
        title: format!("subject {id}"),
        heading_path: format!("subject {id}"),
        body_text: format!("subject {id} {body}"),
        occurred_at: 1_794_600_000_000,
        origin_device_id: "test-mcp".to_string(),
    };
    let tx = conn.transaction().expect("tx");
    index_source_payload(&tx, &input, 1_794_600_000_000).expect("index");
    tx.commit().expect("commit");
}

pub fn seed_memory(conn: &mut Connection, id: &str, layer: &str, content: &str) {
    insert_memory(
        conn,
        &MemoryRow {
            memory_id: id.to_string(),
            layer: layer.to_string(),
            scope_json: MemoryScope::default().canonical(),
            content: content.to_string(),
            source_json: "{}".to_string(),
            created_ms: 1_794_600_000_000,
            updated_ms: 1_794_600_000_000,
            deleted: false,
            origin_device_id: "test-mcp".to_string(),
            schema_version: 1,
        },
    )
    .expect("insert memory");
}

pub fn seed_tombstoned_memory(conn: &mut Connection, id: &str) {
    insert_memory(
        conn,
        &MemoryRow {
            memory_id: id.to_string(),
            layer: "user".to_string(),
            scope_json: MemoryScope::default().canonical(),
            content: "deleted content".to_string(),
            source_json: "{}".to_string(),
            created_ms: 1_794_600_000_000,
            updated_ms: 1_794_600_000_000,
            deleted: true,
            origin_device_id: "test-mcp".to_string(),
            schema_version: 1,
        },
    )
    .expect("insert tombstone");
}

pub fn seed_entity(conn: &mut Connection, id: &str, name: &str, email: &str) {
    conn.execute(
        "INSERT INTO personal_entities (entity_id, display_name, organization, job_title, created_at, updated_at, deleted, origin_device_id)
         VALUES (?1, ?2, '', '', 1, 1, 0, 'test-mcp')",
        params![id, name],
    )
    .expect("insert entity");
    conn.execute(
        "INSERT INTO entity_identifiers (entity_id, kind, value_normalized, source_type, source_id, created_at)
         VALUES (?1, 'email', ?2, 'contacts', ?1, 1)",
        params![id, email],
    )
    .expect("insert identifier");
}

pub fn make_state(conn: Connection, backend: Arc<dyn ReminderBackend>) -> Arc<McpState> {
    Arc::new(McpState::new(conn, None, backend, "test-mcp".to_string()))
}

pub fn fake_backend() -> Arc<FakeReminderBackend> {
    Arc::new(FakeReminderBackend::new())
}

/// (event_type, payload_json) for one audit kind, in row order.
pub fn audit_rows(conn: &Connection, kind: &str) -> Vec<(String, String)> {
    let mut stmt = conn
        .prepare(
            "SELECT event_type, payload_json FROM events
             WHERE aggregate_kind = ?1 ORDER BY rowid ASC",
        )
        .expect("prepare");
    stmt.query_map(params![kind], |row| {
        Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?))
    })
    .expect("query")
    .collect::<Result<Vec<_>, _>>()
    .expect("collect")
}

pub fn list_effects(conn: &Connection) -> Vec<EffectFileRecord> {
    bu2_storage_graph::sqlite_store::list_effects(conn).expect("list effects")
}

pub fn list_approvals(conn: &Connection) -> Vec<ApprovalFileRecord> {
    bu2_storage_graph::sqlite_store::list_approvals(conn).expect("list approvals")
}
