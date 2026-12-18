//! sqlite_store::migrations — split from sqlite_store.rs in R0
//! (zero behavior change; pure file move).

use super::*;

pub(crate) fn err(e: rusqlite::Error) -> String {
    format!("sqlite: {e}")
}

/// Open (creating parent directories) and migrate a database
/// file. Idempotent: re-opening an already-migrated file is a
/// no-op, and the schema version ends at 28 either way.
pub fn open_db(path: &Path) -> Result<Connection, String> {
    if let Some(parent) = path.parent() {
        if !parent.as_os_str().is_empty() {
            std::fs::create_dir_all(parent).map_err(|e| format!("sqlite: cannot create db dir: {e}"))?;
        }
    }
    let mut conn = Connection::open(path).map_err(err)?;
    // R1 CI #201: the migration below runs under a write
    // lock. Without a busy timeout, opening the file
    // while another connection holds a write lock (e.g.
    // the search backfill writing a batch) fails at once
    // with "database is locked" — the Windows
    // `r1_backfill_indexes_pre_r1_rows` failure. Wait up
    // to 5s, like the test helpers already do after open
    // (too late for the migration itself).
    conn.busy_timeout(std::time::Duration::from_secs(5))
        .map_err(err)?;
    conn.execute_batch("PRAGMA journal_mode=WAL; PRAGMA synchronous=FULL;")
        .map_err(err)?;
    apply_migrations(&mut conn)?;
    Ok(conn)
}

pub fn apply_migrations(conn: &mut Connection) -> Result<(), String> {
    // IMMEDIATE, not deferred: a deferred transaction
    // upgrades from read to write at the first real
    // write, and that upgrade fails at once with
    // "database is locked" when another connection
    // holds the write lock — the busy timeout does not
    // cover it (probe: UPDATE after reads fails in
    // ~30us, BEGIN IMMEDIATE waits and succeeds).
    // Taking the write lock up front makes the whole
    // migration wait it out instead (R1 CI #201).
    let tx = conn
        .transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)
        .map_err(err)?;
    tx.execute_batch("CREATE TABLE IF NOT EXISTS db_meta (key TEXT PRIMARY KEY, value TEXT NOT NULL);")
        .map_err(err)?;
    let version: i64 = tx
        .query_row(
            "SELECT value FROM db_meta WHERE key = 'db_schema_version'",
            [],
            |row| row.get::<_, String>(0),
        )
        .optional()
        .map_err(err)?
        .and_then(|v| v.parse::<i64>().ok())
        .unwrap_or(0);
    if version < 1 {
        tx.execute_batch(SCHEMA_V1).map_err(err)?;
        tx.execute(
            "INSERT INTO db_meta (key, value) VALUES ('db_schema_version', '1')
             ON CONFLICT(key) DO UPDATE SET value = excluded.value",
            [],
        )
        .map_err(err)?;
        tx.execute(
            "INSERT OR IGNORE INTO db_meta (key, value) VALUES ('import_done', '0')",
            [],
        )
        .map_err(err)?;
    }
    // P0-R v2 step: evidence table only. A fresh database runs
    // v1 then v2 in the same transaction; a v1 database runs
    // v2 only; an already-v2 database skips both. The version
    // is advanced to 2 only after the v2 DDL succeeds.
    if version < 2 {
        tx.execute_batch(SCHEMA_V2).map_err(err)?;
        tx.execute(
            "INSERT INTO db_meta (key, value) VALUES ('db_schema_version', '2')
             ON CONFLICT(key) DO UPDATE SET value = excluded.value",
            [],
        )
        .map_err(err)?;
    }
    // P3-B v3 step: patches + patch_files tables only, same
    // shape as the v2 step. The version is advanced to 3 only
    // after the v3 DDL succeeds; a fresh database runs v1, v2
    // and v3 in the same transaction.
    if version < 3 {
        tx.execute_batch(SCHEMA_V3).map_err(err)?;
        tx.execute(
            "INSERT INTO db_meta (key, value) VALUES ('db_schema_version', '3')
             ON CONFLICT(key) DO UPDATE SET value = excluded.value",
            [],
        )
        .map_err(err)?;
    }
    // E2-slice v4 step: worker_runs table only, plus the
    // executions.deadline_ms column backfill in the same
    // step. The version is advanced to 4 only after both
    // succeed; a fresh database runs v1, v2, v3, v4 and v5
    // in the same transaction.
    if version < 4 {
        tx.execute_batch(SCHEMA_V4).map_err(err)?;
        backfill_column_typed(&tx, "executions", "deadline_ms", "INTEGER")?;
        tx.execute(
            "INSERT INTO db_meta (key, value) VALUES ('db_schema_version', '4')
             ON CONFLICT(key) DO UPDATE SET value = excluded.value",
            [],
        )
        .map_err(err)?;
    }
    // D1-1 v5 step: goals table only, plus the
    // executions.goal_id column backfill in the same step.
    // The version is advanced to 5 (DB_SCHEMA_VERSION)
    // only after both succeed.
    if version < 5 {
        tx.execute_batch(SCHEMA_V5).map_err(err)?;
        backfill_column_typed(&tx, "executions", "goal_id", "TEXT")?;
        tx.execute(
            "INSERT INTO db_meta (key, value) VALUES ('db_schema_version', ?1)
             ON CONFLICT(key) DO UPDATE SET value = excluded.value",
            params![DB_SCHEMA_VERSION.to_string()],
        )
        .map_err(err)?;
    }
    // D1-2 v6 step: policy_versions + mandates tables,
    // plus the approvals version columns in the same step.
    // The version is advanced to 6 only after all three
    // succeed; a fresh database runs v1–v6 in the same
    // transaction. Pre-D1-2 approval rows read as version
    // 1 (the backfilled value); `supersedes_version` stays
    // NULL until a decided/edited write supersedes one.
    if version < 6 {
        tx.execute_batch(SCHEMA_V6).map_err(err)?;
        backfill_column_typed(&tx, "approvals", "version", "INTEGER")?;
        backfill_column_typed(&tx, "approvals", "supersedes_version", "INTEGER")?;
        // Pre-D1-2 approval rows read as version 1. The
        // table may be absent in a partial fixture (same
        // precedent as the backfills below: a missing table
        // is a no-op, not an error).
        if table_exists(&tx, "approvals")? {
            tx.execute(
                "UPDATE approvals SET version = 1 WHERE version IS NULL",
                [],
            )
            .map_err(err)?;
        }
        tx.execute(
            "INSERT INTO db_meta (key, value) VALUES ('db_schema_version', '6')
             ON CONFLICT(key) DO UPDATE SET value = excluded.value",
            [],
        )
        .map_err(err)?;
    }
    // D1-3: event_cursors (consumer high-water marks for
    // the event log). One transaction, v5/v6 style.
    if version < 7 {
        tx.execute_batch(SCHEMA_V7).map_err(err)?;
        tx.execute(
            "INSERT INTO db_meta (key, value) VALUES ('db_schema_version', '7')
             ON CONFLICT(key) DO UPDATE SET value = excluded.value",
            [],
        )
        .map_err(err)?;
    }
    // D1-4: sources (one row per source instance, plan
    // §5). One transaction, v5/v6/v7 style; a fresh
    // database runs v1–v8 in the same transaction. The
    // table starts empty — rows are seeded at v8 startup
    // from existing state (see source_registry::seed_sources),
    // never by the migration itself.
    if version < 8 {
        tx.execute_batch(SCHEMA_V8).map_err(err)?;
        tx.execute(
            "INSERT INTO db_meta (key, value) VALUES ('db_schema_version', '8')
             ON CONFLICT(key) DO UPDATE SET value = excluded.value",
            [],
        )
        .map_err(err)?;
    }
    if version < 9 {
        tx.execute_batch(SCHEMA_V9).map_err(err)?;
        tx.execute(
            "INSERT INTO db_meta (key, value) VALUES ('db_schema_version', '9')
             ON CONFLICT(key) DO UPDATE SET value = excluded.value",
            [],
        )
        .map_err(err)?;
    }
    // D1-6a v10 step: mail_messages table only. One
    // transaction, v5–v9 style; a fresh database runs
    // v1–v10 in the same transaction. The table starts
    // empty — rows arrive only from POST /api/email/sync.
    if version < 10 {
        tx.execute_batch(SCHEMA_V10).map_err(err)?;
        tx.execute(
            "INSERT INTO db_meta (key, value) VALUES ('db_schema_version', '10')
             ON CONFLICT(key) DO UPDATE SET value = excluded.value",
            [],
        )
        .map_err(err)?;
    }
    // D1-6b-1 v11 step: sent_messages table only. One
    // transaction, v5–v10 style; a fresh database runs
    // v1–v11 in the same transaction. The table starts
    // empty — rows arrive only from POST /api/email/send.
    if version < 11 {
        tx.execute_batch(SCHEMA_V11).map_err(err)?;
        tx.execute(
            "INSERT INTO db_meta (key, value) VALUES ('db_schema_version', '11')
             ON CONFLICT(key) DO UPDATE SET value = excluded.value",
            [],
        )
        .map_err(err)?;
    }
    // D1-6b-2 v12 step: calendar_events table only. One
    // transaction, v5–v11 style; a fresh database runs
    // v1–v12 in the same transaction. The table starts
    // empty — rows arrive only from POST /api/calendar/events.
    if version < 12 {
        tx.execute_batch(SCHEMA_V12).map_err(err)?;
        tx.execute(
            "INSERT INTO db_meta (key, value) VALUES ('db_schema_version', '12')
             ON CONFLICT(key) DO UPDATE SET value = excluded.value",
            [],
        )
        .map_err(err)?;
    }
    // D1-6b-4 v13 step: notes table only. One
    // transaction, v5–v12 style; a fresh database runs
    // v1–v13 in the same transaction. The table starts
    // empty — rows arrive only from POST /api/notes/sync
    // and POST /api/notes/create.
    if version < 13 {
        tx.execute_batch(SCHEMA_V13).map_err(err)?;
        tx.execute(
            "INSERT INTO db_meta (key, value) VALUES ('db_schema_version', '13')
             ON CONFLICT(key) DO UPDATE SET value = excluded.value",
            [],
        )
        .map_err(err)?;
    }
    // MCL-1 v14 step: imessage_threads table only. One
    // transaction, v5–v13 style; a fresh database runs
    // v1–v14 in the same transaction. The table starts
    // empty — rows arrive only from POST /api/imessage/sync.
    if version < 14 {
        tx.execute_batch(SCHEMA_V14).map_err(err)?;
        tx.execute(
            "INSERT INTO db_meta (key, value) VALUES ('db_schema_version', '14')
             ON CONFLICT(key) DO UPDATE SET value = excluded.value",
            [],
        )
        .map_err(err)?;
    }
    // MCL-2 v15 step: contacts table only. One
    // transaction, v5–v14 style; a fresh database runs
    // v1–v15 in the same transaction. The table starts
    // empty — rows arrive only from POST /api/contacts/sync.
    if version < 15 {
        tx.execute_batch(SCHEMA_V15).map_err(err)?;
        tx.execute(
            "INSERT INTO db_meta (key, value) VALUES ('db_schema_version', '15')
             ON CONFLICT(key) DO UPDATE SET value = excluded.value",
            [],
        )
        .map_err(err)?;
    }
    // MCL-3 v16 step: device_locations table only. One
    // transaction, v5–v15 style; a fresh database runs
    // v1–v16 in the same transaction. The table starts
    // empty — rows arrive only from POST
    // /api/location/record-from-shell (S-1).
    if version < 16 {
        tx.execute_batch(SCHEMA_V16).map_err(err)?;
        tx.execute(
            "INSERT INTO db_meta (key, value) VALUES ('db_schema_version', '16')
             ON CONFLICT(key) DO UPDATE SET value = excluded.value",
            [],
        )
        .map_err(err)?;
    }
    // MCL-4 v17 step: sent_imessages table only. One
    // transaction, v5–v16 style; a fresh database runs
    // v1–v17 in the same transaction. The table starts
    // empty — rows arrive only from POST /api/imessage/send.
    if version < 17 {
        tx.execute_batch(SCHEMA_V17).map_err(err)?;
        tx.execute(
            "INSERT INTO db_meta (key, value) VALUES ('db_schema_version', '17')
             ON CONFLICT(key) DO UPDATE SET value = excluded.value",
            [],
        )
        .map_err(err)?;
    }
    // v18 与事实行迁移共用事务，旧库从空幂等索引开始。
    if version < 18 {
        tx.execute_batch(SCHEMA_V18).map_err(err)?;
        tx.execute(
            "INSERT INTO db_meta (key, value) VALUES ('db_schema_version', '18')
             ON CONFLICT(key) DO UPDATE SET value = excluded.value",
            [],
        )
        .map_err(err)?;
    }
    // D1-3 C-2 v19 step: scheduled_imessage_sends table
    // only. One transaction, v5–v18 style; the table
    // starts empty — rows arrive only from a scheduled
    // POST /api/imessage/send (deliver_at_ms present).
    if version < 19 {
        tx.execute_batch(SCHEMA_V19).map_err(err)?;
        tx.execute(
            "INSERT INTO db_meta (key, value) VALUES ('db_schema_version', '19')
             ON CONFLICT(key) DO UPDATE SET value = excluded.value",
            [],
        )
        .map_err(err)?;
    }
    // ORC-1 v20 step: plans table only. One
    // transaction, v5–v19 style; the table starts
    // empty — rows arrive only from POST
    // /tasks/plan/draft.
    if version < 20 {
        tx.execute_batch(SCHEMA_V20).map_err(err)?;
        tx.execute(
            "INSERT INTO db_meta (key, value) VALUES ('db_schema_version', '20')
             ON CONFLICT(key) DO UPDATE SET value = excluded.value",
            [],
        )
        .map_err(err)?;
    }
    // ORC-5 v21 step: swarms + swarm_messages tables
    // only. One transaction, v5–v20 style; both tables
    // start empty — rows arrive only from POST
    // /swarm/create and the sweeper drive.
    if version < 21 {
        tx.execute_batch(SCHEMA_V21).map_err(err)?;
        tx.execute(
            "INSERT INTO db_meta (key, value) VALUES ('db_schema_version', '21')
             ON CONFLICT(key) DO UPDATE SET value = excluded.value",
            [],
        )
        .map_err(err)?;
    }
    if version < 22 {
        tx.execute_batch(SCHEMA_V22).map_err(err)?;
        tx.execute(
            "INSERT INTO db_meta (key, value) VALUES ('db_schema_version', '22')
             ON CONFLICT(key) DO UPDATE SET value = excluded.value",
            [],
        )
        .map_err(err)?;
    }
    if version < 23 {
        tx.execute_batch(SCHEMA_V23).map_err(err)?;
        tx.execute(
            "INSERT INTO db_meta (key, value) VALUES ('db_schema_version', '23')
             ON CONFLICT(key) DO UPDATE SET value = excluded.value",
            [],
        )
        .map_err(err)?;
    }
    if version < 24 {
        tx.execute_batch(SCHEMA_V24).map_err(err)?;
        tx.execute(
            "INSERT INTO db_meta (key, value) VALUES ('db_schema_version', '24')
             ON CONFLICT(key) DO UPDATE SET value = excluded.value",
            [],
        )
        .map_err(err)?;
    }
    if version < 25 {
        tx.execute_batch(SCHEMA_V25).map_err(err)?;
        tx.execute(
            "INSERT INTO db_meta (key, value) VALUES ('db_schema_version', '25')
             ON CONFLICT(key) DO UPDATE SET value = excluded.value",
            [],
        )
        .map_err(err)?;
    }
    // R1 v26 step: unified search index
    // (source_payloads + context_chunks + FTS5
    // external-content table + backfill cursor).
    // One transaction, v5–v25 style; the tables
    // start empty — rows arrive only from the sync
    // write paths and the backfill runner.
    if version < 26 {
        tx.execute_batch(SCHEMA_V26).map_err(err)?;
        tx.execute(
            "INSERT INTO db_meta (key, value) VALUES ('db_schema_version', '26')
             ON CONFLICT(key) DO UPDATE SET value = excluded.value",
            [],
        )
        .map_err(err)?;
    }
    // R2 v27 step: entity unification + bitemporal
    // fact edges (personal_entities +
    // entity_identifiers + entity_links +
    // bitemporal_edges). One transaction, v5–v26
    // style; the tables start empty — rows arrive
    // only from the sync write paths and the backfill
    // runner.
    if version < 27 {
        tx.execute_batch(SCHEMA_V27).map_err(err)?;
        tx.execute(
            "INSERT INTO db_meta (key, value) VALUES ('db_schema_version', '27')
             ON CONFLICT(key) DO UPDATE SET value = excluded.value",
            [],
        )
        .map_err(err)?;
    }
    // R3 v28 step: the vector layer for hybrid search
    // (context_chunks_vec + vector_backfill_state).
    // One transaction, v5–v27 style; the tables
    // start empty — rows arrive only from the chunk
    // write paths (which embed new chunks) and the
    // vector backfill runner.
    if version < 28 {
        tx.execute_batch(SCHEMA_V28).map_err(err)?;
        tx.execute(
            "INSERT INTO db_meta (key, value) VALUES ('db_schema_version', '28')
             ON CONFLICT(key) DO UPDATE SET value = excluded.value",
            [],
        )
        .map_err(err)?;
    }
    // R2 additive column: databases migrated before R2
    // have no calendar_events.updated_ms. Nullable
    // INTEGER backfill, idempotent, schema version
    // stays 28 (column backfill, not a version step
    // — the mail_messages.deleted / updated_ms
    // precedent). Old rows read NULL,
    // which the row reader treats as updated_ms = 0
    // (never rescheduled — the pre-R2 sync never
    // diffed, so no reschedule was ever recorded).
    backfill_column_typed(&tx, "calendar_events", "updated_ms", "INTEGER")?;
    // P0-E additive column: databases migrated by P0-D have no
    // worker_sessions.detail, but the approved plan's recovery
    // scan records its note ("process ended" / "clean shutdown")
    // there. Nullable, idempotent, schema version stays 1: this
    // is a column backfill, not a v2 migration, and it changes
    // no existing row (old rows read detail as NULL). A missing
    // table (a partial fixture, never a real migrated database)
    // is a no-op, not an error: ALTER TABLE on a missing table
    // would fail the whole migration.
    backfill_column(&tx, "worker_sessions", "detail")?;
    // P3-A additive columns: databases migrated before P3-A
    // have no binding columns on workspace_snapshots. Nullable,
    // idempotent, schema version stays 2: this is a column
    // backfill, not a v3 migration, and it changes no existing
    // row (old rows read the three bindings as NULL).
    for column in [
        "binding_location_id",
        "binding_worktree_id",
        "binding_root_digest",
    ] {
        backfill_column(&tx, "workspace_snapshots", column)?;
    }
    // P3-C additive column + index: databases migrated by
    // the E2 slice have no worker_runs.approval_id. Nullable,
    // idempotent, schema version stays 4 (column backfill,
    // not a v5 migration). The UNIQUE index enforces the
    // single-use rule for loop-bound approvals atomically:
    // SQLite UNIQUE treats NULLs as distinct, so runs without
    // an approval are unaffected.
    backfill_column(&tx, "worker_runs", "approval_id")?;
    ensure_unique_index(&tx, "worker_runs", "idx_worker_runs_approval", "approval_id")?;
    // E2-D §5 additive column: databases created before E2-D
    // have no worker_runs.progress_json. Nullable, idempotent,
    // schema version stays 4 (column backfill, not a v5
    // migration). Old rows read NULL (no progress yet).
    backfill_column(&tx, "worker_runs", "progress_json")?;
    // E2-D batch 2 additive columns: databases created before
    // batch 2 have no worker_runs.start_at_ms / priority.
    // Nullable, idempotent, schema version stays 13
    // (column backfill, not a v14 migration — the E2-D
    // progress_json precedent). Old rows read NULL:
    // start_at_ms NULL means immediate (no delay),
    // priority NULL orders as 0 (COALESCE at fetch).
    backfill_column_typed(&tx, "worker_runs", "start_at_ms", "INTEGER")?;
    backfill_column_typed(&tx, "worker_runs", "priority", "INTEGER")?;
    // ORC-5 additive column: databases created before
    // ORC-5 have no worker_runs.swarm_id. Nullable TEXT
    // backfill (a swarm id is a string, so TEXT storage
    // is correct by construction — the MCL-5 precedent),
    // idempotent, schema version stays 20 (column
    // backfill, not a v22 migration — the E2-D
    // progress_json precedent). Old rows read NULL (no
    // swarm); the row reader treats NULL as absent. The
    // plain index is the swarm-progress lookup key
    // (`GET /swarm/{id}` aggregates runs by swarm).
    backfill_column(&tx, "worker_runs", "swarm_id")?;
    ensure_index(&tx, "worker_runs", "idx_worker_runs_swarm", "swarm_id")?;
    // D1-3 C-1 additive column: databases created before
    // C-1 have no outbox.deliver_at_ms. Nullable, idempotent,
    // schema version stays 13 (column backfill, not a v14
    // migration — the E2-D progress_json precedent). Old rows
    // read NULL: deliver_at_ms NULL means immediate (no
    // delay), non-NULL means timed (deliver at/after it).
    // Typed INTEGER, not the generic TEXT backfill: the due
    // query CASTs anyway (the E2-D TEXT lesson), but the
    // column must never be TEXT by construction.
    backfill_column_typed(&tx, "outbox", "deliver_at_ms", "INTEGER")?;
    // P3-C: the approval CommandSpec (JSON, like binding_json).
    // Databases migrated before P3-C have no approvals
    // .command_json; same backfill precedent, version stays 4.
    backfill_column(&tx, "approvals", "command_json")?;
    // E2-A §2.7: the consuming worker session (nullable,
    // backfill only, version stays 4). Old rows stay NULL.
    backfill_column(&tx, "approvals", "consumed_by_worker_session_id")?;
    // D1-6b-3 additive columns: databases migrated before
    // 6b-3 have no mail_messages.deleted / updated_ms.
    // Nullable INTEGER backfill, idempotent, schema
    // version stays 12 (column backfill, not a v13
    // migration — the E2-D progress_json precedent). Old
    // rows read NULL, which the row reader treats as
    // deleted = false / updated_ms = 0.
    backfill_column_typed(&tx, "mail_messages", "deleted", "INTEGER")?;
    backfill_column_typed(&tx, "mail_messages", "updated_ms", "INTEGER")?;
    // MCL-5 additive columns: databases migrated before
    // MCL-5 have no contacts.idempotency_key /
    // effect_id / policy_version — the write audit trail
    // for the create / update / delete routes. Nullable
    // TEXT backfill (these are strings, so TEXT storage
    // is correct by construction — the E2-D TEXT lesson
    // is about INTEGER columns), idempotent, schema
    // version stays 17 (column backfill, not a v18
    // migration — the E2-D progress_json precedent).
    // Old rows read NULL (synced rows never had a
    // write); the row reader treats NULL as absent.
    // The UNIQUE index is the replay backstop: one
    // idempotency key names one write (SQLite UNIQUE
    // treats NULLs as distinct, so synced rows are
    // unaffected — the worker_runs.approval_id
    // precedent).
    backfill_column(&tx, "contacts", "idempotency_key")?;
    backfill_column(&tx, "contacts", "effect_id")?;
    backfill_column(&tx, "contacts", "policy_version")?;
    ensure_unique_index(&tx, "contacts", "idx_contacts_idempotency", "idempotency_key")?;
    // ORC-3 (Q-R3-09) additive column: databases
    // created before ORC-3 have no plans.replan_count.
    // Nullable INTEGER backfill, idempotent, schema
    // version stays 20 (column backfill, not a v21
    // migration — the E2-D progress_json precedent).
    // Old rows read NULL, which the row reader treats
    // as 0 (no re-plan yet).
    backfill_column_typed(&tx, "plans", "replan_count", "INTEGER")?;
    if table_exists(&tx, "plans")? {
        tx.execute(
            "UPDATE plans SET replan_count = 0 WHERE replan_count IS NULL",
            [],
        )
        .map_err(err)?;
    }
    tx.commit().map_err(err)?;
    Ok(())
}

/// Whether a table exists (partial fixtures may lack one;
/// see the backfill precedent below).
fn table_exists(tx: &rusqlite::Transaction<'_>, table: &str) -> Result<bool, String> {
    tx.query_row(
        "SELECT COUNT(*) FROM sqlite_master WHERE type = 'table' AND name = ?1",
        params![table],
        |row| row.get::<_, i64>(0),
    )
    .map_err(err)
    .map(|count| count > 0)
}

/// Add a nullable TEXT column when the table exists and the
/// column is missing. Idempotent; a missing table is a no-op.
fn backfill_column(tx: &rusqlite::Transaction<'_>, table: &str, column: &str) -> Result<(), String> {
    backfill_column_typed(tx, table, column, "TEXT")
}

/// Typed variant of `backfill_column`: the E2-slice
/// `executions.deadline_ms` backfill is INTEGER, not TEXT.
fn backfill_column_typed(
    tx: &rusqlite::Transaction<'_>,
    table: &str,
    column: &str,
    sql_type: &str,
) -> Result<(), String> {
    let table_exists: bool = tx
        .query_row(
            "SELECT COUNT(*) FROM sqlite_master WHERE type = 'table' AND name = ?1",
            params![table],
            |row| row.get::<_, i64>(0),
        )
        .map_err(err)
        .map(|count| count > 0)?;
    if !table_exists {
        return Ok(());
    }
    let has_column: bool = {
        let mut stmt = tx
            .prepare(&format!("PRAGMA table_info({table})"))
            .map_err(err)?;
        let names = stmt
            .query_map([], |row| row.get::<_, String>(1))
            .map_err(err)?
            .collect::<Result<Vec<String>, _>>()
            .map_err(err)?;
        names.iter().any(|name| name == column)
    };
    if !has_column {
        tx.execute(
            &format!("ALTER TABLE {table} ADD COLUMN {column} {sql_type}"),
            [],
        )
        .map_err(err)?;
    }
    Ok(())
}

/// Create a UNIQUE index when the table exists and the index
/// is missing. Idempotent; a missing table is a no-op (same
/// partial-fixture rule as `backfill_column`: CREATE INDEX on
/// a missing table would fail the whole migration).
fn ensure_unique_index(
    tx: &rusqlite::Transaction<'_>,
    table: &str,
    index: &str,
    column: &str,
) -> Result<(), String> {
    let table_exists: bool = tx
        .query_row(
            "SELECT COUNT(*) FROM sqlite_master WHERE type = 'table' AND name = ?1",
            params![table],
            |row| row.get::<_, i64>(0),
        )
        .map_err(err)
        .map(|count| count > 0)?;
    if !table_exists {
        return Ok(());
    }
    tx.execute(
        &format!("CREATE UNIQUE INDEX IF NOT EXISTS {index} ON {table}({column})"),
        [],
    )
    .map_err(err)?;
    Ok(())
}

/// Create a plain (non-unique) index when the table
/// exists and the index is missing. Idempotent; a
/// missing table is a no-op (same partial-fixture rule
/// as `ensure_unique_index`).
fn ensure_index(
    tx: &rusqlite::Transaction<'_>,
    table: &str,
    index: &str,
    column: &str,
) -> Result<(), String> {
    let table_exists: bool = tx
        .query_row(
            "SELECT COUNT(*) FROM sqlite_master WHERE type = 'table' AND name = ?1",
            params![table],
            |row| row.get::<_, i64>(0),
        )
        .map_err(err)
        .map(|count| count > 0)?;
    if !table_exists {
        return Ok(());
    }
    tx.execute(
        &format!("CREATE INDEX IF NOT EXISTS {index} ON {table}({column})"),
        [],
    )
    .map_err(err)?;
    Ok(())
}

pub fn schema_version(conn: &Connection) -> Result<i64, String> {
    conn.query_row(
        "SELECT value FROM db_meta WHERE key = 'db_schema_version'",
        [],
        |row| row.get::<_, String>(0),
    )
    .optional()
    .map_err(err)?
    .and_then(|v| v.parse::<i64>().ok())
    .ok_or_else(|| "sqlite: db_schema_version missing".to_string())
}

pub fn import_done(conn: &Connection) -> Result<bool, String> {
    Ok(conn
        .query_row(
            "SELECT value FROM db_meta WHERE key = 'import_done'",
            [],
            |row| row.get::<_, String>(0),
        )
        .optional()
        .map_err(err)?
        .as_deref()
        == Some("1"))
}

pub(crate) fn set_import_done(tx: &rusqlite::Transaction<'_>) -> Result<(), String> {
    tx.execute(
        "INSERT INTO db_meta (key, value) VALUES ('import_done', '1')
         ON CONFLICT(key) DO UPDATE SET value = excluded.value",
        [],
    )
    .map_err(err)?;
    Ok(())
}

/// Numeric suffix of an `execution-N` / `effect-N` /
/// `approval-N` id, or 0 when the id does not carry one. The
/// `seq` column of a migrated row is exactly this suffix, so
/// counters are `MAX(seq) + 1` across both sources.
pub fn id_suffix(id: &str) -> i64 {
    id.rsplit('-')
        .next()
        .and_then(|n| n.parse::<i64>().ok())
        .unwrap_or(0)
}

pub(crate) fn next_seq_for(tx: &rusqlite::Transaction<'_>, table: &str, id_col: &str) -> Result<i64, String> {
    let max: Option<i64> = tx
        .query_row(
            &format!("SELECT MAX(seq) FROM {table}"),
            [],
            |row| row.get(0),
        )
        .map_err(err)?;
    let _ = id_col;
    Ok(max.unwrap_or(0) + 1)
}

/// Next id numbers (one past the largest suffix) per migrated
/// domain, from SQLite rows alone. Callers take the max of this
/// and the JSONL-derived counter when both sources exist.
pub fn next_numbers(conn: &Connection) -> Result<(u64, u64, u64), String> {
    let next = |table: &str, col: &str| -> Result<u64, String> {
        let mut stmt = conn
            .prepare(&format!("SELECT {col} FROM {table}"))
            .map_err(err)?;
        let ids = stmt
            .query_map([], |row| row.get::<_, String>(0))
            .map_err(err)?
            .collect::<Result<Vec<String>, _>>()
            .map_err(err)?;
        Ok(ids
            .iter()
            .map(|id| id_suffix(id))
            .filter(|n| *n > 0)
            .max()
            .map(|n| (n + 1) as u64)
            .unwrap_or(1))
    };
    Ok((
        next("executions", "execution_id")?,
        next("effects", "effect_id")?,
        next("approvals", "approval_id")?,
    ))
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::mpsc;
    use std::time::Duration;

    /// R1 CI #201: `open_db` migrates under a write
    /// lock. A deferred transaction upgrades from read
    /// to write at the first real write, and that
    /// upgrade fails at once with "database is locked"
    /// when another connection holds the write lock
    /// (e.g. the search backfill writing a batch) —
    /// the busy timeout does not cover the upgrade
    /// (probe: UPDATE after reads fails in ~30us).
    /// The migration must take the write lock up front
    /// (BEGIN IMMEDIATE, which does wait) instead.
    /// This is the Windows
    /// `r1_backfill_indexes_pre_r1_rows` failure.
    #[test]
    fn open_db_waits_for_write_lock() {
        let dir = std::env::temp_dir().join(format!(
            "bu2agent-open-db-lock-{}",
            std::process::id()
        ));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join("gateway.sqlite3");
        drop(open_db(&path).expect("seed open"));
        // Hold the write lock on a separate connection.
        let holder = Connection::open(&path).expect("holder open");
        holder
            .execute_batch("BEGIN IMMEDIATE")
            .expect("begin immediate");
        let (tx, rx) = mpsc::channel();
        let path2 = path.clone();
        let handle = std::thread::spawn(move || {
            let opened = open_db(&path2);
            tx.send(opened.map(|_| ())).unwrap();
        });
        // Release the lock shortly after the opener
        // starts waiting; it must succeed, not fail
        // with "database is locked".
        std::thread::sleep(Duration::from_millis(200));
        holder.execute_batch("COMMIT").expect("commit");
        let opened = rx.recv().expect("opener result");
        assert!(
            opened.is_ok(),
            "open_db waits out a held write lock: {opened:?}"
        );
        handle.join().unwrap();
        let _ = std::fs::remove_dir_all(&dir);
    }
}
