//! P0-D SQLite persistence for the unified execution plane.
//!
//! One database file (`gateway.sqlite3`, opened through
//! `MOCK_SQLITE_PATH`) holds the migrated domains
//! (executions / effects / approvals) plus the event log, the
//! Inbox / Outbox, and the P0-E-driven tables (assignments,
//! worker sessions, checkpoints, workspace snapshots). The
//! remaining planes (tasks / loops / actions / sessions /
//! policies / chat) stay on JSONL and are untouched here.
//!
//! Rules frozen by the approved P0-D plan (pa-p0d-plan-draft.md):
//! - schema v1, hand-written ordered migrations, no
//!   down-migration, no v1 foreign keys, `db_meta` holds
//!   `db_schema_version` and `import_done`;
//! - one domain operation = one SQLite transaction (event row +
//!   state row + derived Inbox / Outbox rows commit together);
//! - `journal_mode = WAL` + `synchronous = FULL` on every table;
//! - a single `Mutex<Connection>` (held by `AppState`) serializes
//!   writers; this module never holds a lock across `.await`
//!   (all functions are synchronous; callers lock, call, drop);
//! - event payloads are post-state snapshots, never deltas;
//!   ordering is `seq` per aggregate and `id` globally, never
//!   wall-clock (`created_ms` is audit / display only);
//! - `idempotency_key` is UNIQUE at the DB level (application
//!   layer checks first, the DB is the backstop);
//! - Inbox dedup key is `source_event_id` UNIQUE; Outbox dedup
//!   key is `(execution_id, destination_kind)` UNIQUE;
//! - imported rows keep `schema_version = 0` / origin
//!   `"unknown"` verbatim, `created_ms` NULL (original time
//!   unknown, honestly empty), `updated_at_ms` = import time;
//! - the JSONL files are never deleted by this module.
//!
//! This module knows SQLite rows, not HTTP semantics: the server
//! maps its in-memory records to the file-record structs shared
//! with the JSONL stores and calls the `upsert_*` / import /
//! export functions here. `fold_matches_tables` is the test
//! proof that `fold(events) == tables` for the migrated domains.

use rusqlite::{params, types::{FromSqlError, ValueRef}, Connection, OptionalExtension};
use serde::{Deserialize, Serialize};
use std::path::Path;

use bu2_agent_runtime::approval_store::ApprovalFileRecord;
use bu2_agent_runtime::effect_store::EffectFileRecord;
use crate::execution_store::ExecutionFileRecord;

// R0: split into submodules under `sqlite_store/`; every item
// is re-exported below, so `crate::sqlite_store::<item>` and
// `bu2_storage_graph::sqlite_store::<item>` paths keep working.
pub mod schema;
pub mod migrations;
pub mod goals;
pub mod sources;
pub mod files;
pub mod policies;
pub mod mandates;
pub mod ledger;
pub mod events;
pub mod inbox;
pub mod evidence;
pub mod outbox;
pub mod dispatcher;
pub mod scheduled;
pub mod cursors;
pub mod executions;
pub mod worker_runs;
pub mod agent_events;
pub mod agent_timers;
pub mod search;
pub mod embedder;
pub mod entities;
pub mod promise_rules;

pub use self::schema::*;
pub use self::migrations::*;
pub use self::goals::*;
pub use self::sources::*;
pub use self::files::*;
pub use self::policies::*;
pub use self::mandates::*;
pub use self::ledger::*;
pub use self::events::*;
pub use self::inbox::*;
pub use self::evidence::*;
pub use self::outbox::*;
pub use self::dispatcher::*;
pub use self::scheduled::*;
pub use self::cursors::*;
pub use self::executions::*;
pub use self::worker_runs::*;
pub use self::agent_events::*;
pub use self::agent_timers::*;
pub use self::search::*;
pub use self::embedder::*;
pub use self::entities::*;
pub use self::promise_rules::*;

#[cfg(test)]
mod tests {
    use super::*;
    use bu2_agent_runtime::effect_store::Reconciliation;

    fn temp_db(name: &str) -> std::path::PathBuf {
        let dir = std::env::temp_dir()
            .join(format!("mock-sqlite-{name}-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).expect("create temp dir");
        dir.join("gateway.sqlite3")
    }

    fn execution(id: &str, status: &str) -> ExecutionFileRecord {
        ExecutionFileRecord {
            execution_id: id.to_string(),
            task_id: Some("task-1".to_string()),
            loop_id: None,
            session_id: None,
            goal_id: None,
            worker_session_id: None,
            workspace_snapshot_id: None,
            status: status.to_string(),
            origin_device_id: "mac-local".to_string(),
            schema_version: 1,
        }
    }

    fn effect(id: &str, status: &str) -> EffectFileRecord {
        EffectFileRecord {
            effect_id: id.to_string(),
            execution_id: Some("execution-1".to_string()),
            capability: "fs".to_string(),
            operation: "write".to_string(),
            scope: "a.txt".to_string(),
            input_digest: Some("abc".to_string()),
            approval_id: Some("approval-1".to_string()),
            status: status.to_string(),
            idempotency_key: Some(bu2_agent_runtime::effect_store::idempotency_key(
                "execution-1",
                "fs",
                "write",
                "a.txt",
                "abc",
            )),
            origin_device_id: "mac-local".to_string(),
            schema_version: 1,
            reconciliation: None,
            detail: None,
        }
    }

    #[test]
    fn worker_run_time_fields_accept_integer_and_legacy_text_storage() {
        let conn = Connection::open_in_memory().expect("open sqlite");
        let (null_value, text_value, integer_value): (Option<i64>, Option<i64>, Option<i64>) =
            conn.query_row("SELECT NULL, '123', 7", [], |row| {
                Ok((
                    optional_i64_compat(row, 0)?,
                    optional_i64_compat(row, 1)?,
                    optional_i64_compat(row, 2)?,
                ))
            })
            .expect("read compatible values");
        assert_eq!(null_value, None);
        assert_eq!(text_value, Some(123));
        assert_eq!(integer_value, Some(7));
    }

    #[test]
    fn due_deferred_worker_runs_orders_legacy_text_priorities_numerically() {
        // Regression test for the E2-D batch 2 window finding:
        // old databases store start_at_ms/priority as TEXT (the
        // generic backfiller created them untyped), so the due
        // query must compare them numerically, not
        // lexicographically ('5' sorts before '10' as TEXT).
        // Build the legacy column typing by hand: running
        // apply_migrations would create INTEGER columns and
        // TEXT-looking inserts would be converted on storage.
        // ORC-5: the fixture also carries swarm_id TEXT —
        // the migration backfills it onto pre-ORC-5
        // databases, and the reader selects it for
        // every row.
        let conn = Connection::open_in_memory().expect("open sqlite");
        conn.execute_batch(
            "CREATE TABLE worker_runs (
                seq INTEGER NOT NULL,
                run_id TEXT PRIMARY KEY,
                execution_id TEXT,
                assignment_id TEXT,
                worker_session_id TEXT,
                command TEXT NOT NULL,
                argv_json TEXT NOT NULL,
                cwd TEXT NOT NULL,
                timeout_ms INTEGER NOT NULL,
                status TEXT NOT NULL,
                exit_code INTEGER,
                pid INTEGER,
                started_ms INTEGER,
                finished_ms INTEGER,
                tail TEXT NOT NULL,
                truncated INTEGER NOT NULL,
                effect_id TEXT,
                approval_id TEXT,
                progress_json TEXT,
                start_at_ms TEXT,
                priority TEXT,
                swarm_id TEXT,
                binding_location_id TEXT,
                binding_worktree_id TEXT,
                binding_root_digest TEXT,
                schema_version INTEGER NOT NULL,
                created_ms INTEGER,
                updated_at_ms INTEGER
            );",
        )
        .expect("create legacy worker_runs");
        // Same due time for all three, created low-priority
        // first so seq order disagrees with priority order.
        let start_at = "1794601299000";
        for (seq, run_id, priority) in [
            (1_i64, "run-0", "0"),
            (2_i64, "run-5", "5"),
            (3_i64, "run-10", "10"),
        ] {
            conn.execute(
                "INSERT INTO worker_runs (seq, run_id, command, argv_json, cwd, timeout_ms, status, tail, truncated, schema_version, start_at_ms, priority) VALUES (?1, ?2, 'git-worktree-add', '[]', '.', 60000, 'queued', '', 0, 1, ?3, ?4)",
                rusqlite::params![seq, run_id, start_at, priority],
            )
            .expect("insert legacy run");
        }
        // A TEXT start_at_ms in the future must stay out.
        conn.execute(
            "INSERT INTO worker_runs (seq, run_id, command, argv_json, cwd, timeout_ms, status, tail, truncated, schema_version, start_at_ms, priority) VALUES (4, 'run-future', 'git-worktree-add', '[]', '.', 60000, 'queued', '', 0, 1, '1794601400000', '99')",
            [],
        )
        .expect("insert future run");
        // Sanity: the values really are stored as TEXT.
        let stored: String = conn
            .query_row(
                "SELECT typeof(priority) FROM worker_runs WHERE run_id = 'run-10'",
                [],
                |row| row.get(0),
            )
            .expect("typeof");
        assert_eq!(stored, "text");
        let due = due_deferred_worker_runs(&conn, 1_794_601_300_000).expect("due");
        let ids: Vec<&str> = due.iter().map(|row| row.run_id.as_str()).collect();
        assert_eq!(ids, vec!["run-10", "run-5", "run-0"]);
        assert_eq!(
            due.iter().map(|row| row.priority).collect::<Vec<_>>(),
            vec![Some(10), Some(5), Some(0)]
        );
    }

    fn approval(id: &str, status: &str) -> ApprovalFileRecord {
        ApprovalFileRecord {
            tool_call_id: id.to_string(),
            tool: "fs.write".to_string(),
            status: status.to_string(),
            binding: None,
            consumed: false,
            operation_digest: Some("digest-1".to_string()),
            action_binding: None,
            effect_binding: Some("effect-1".to_string()),
            message: Some("please write".to_string()),
            command: None,
            consumed_by_worker_session_id: None,
            version: None,
            supersedes_version: None,
        }
    }

    #[test]
    fn p0d_schema_applies_cleanly_and_reapply_is_idempotent() {
        let path = temp_db("schema");
        let mut conn = open_db(&path).expect("open");
        assert_eq!(schema_version(&conn).expect("version"), DB_SCHEMA_VERSION);
        assert!(!import_done(&conn).expect("import flag"));
        // Re-applying migrations changes nothing.
        apply_migrations(&mut conn).expect("reapply");
        assert_eq!(
            schema_version(&conn).expect("version again"),
            DB_SCHEMA_VERSION
        );
        // db_meta holds the two bootstrap rows (schema version
        // + import flag); every other table starts empty.
        assert_eq!(count_table(&conn, "db_meta").expect("count"), 2);
        for table in [
            "events",
            "executions",
            "effects",
            "approvals",
            "assignments",
            "workspace_snapshots",
            "worker_sessions",
            "checkpoints",
            "inbox",
            "outbox",
            "evidence",
            "patches",
            "patch_files",
            "worker_runs",
        ] {
            assert_eq!(count_table(&conn, table).expect("count"), 0, "{table}");
        }
        // WAL + FULL are the durable settings for every table.
        let journal: String = conn
            .query_row("PRAGMA journal_mode", [], |row| row.get(0))
            .expect("journal_mode");
        assert_eq!(journal, "wal");
        let sync: i64 = conn
            .query_row("PRAGMA synchronous", [], |row| row.get(0))
            .expect("synchronous");
        // synchronous=FULL reads back as 2.
        assert_eq!(sync, 2);
        assert_eq!(integrity_check(&conn).expect("integrity"), "ok");
    }

    #[test]
    fn p0d_upserts_events_fold_back_to_tables() {
        let path = temp_db("fold");
        let mut conn = open_db(&path).expect("open");
        upsert_execution(&mut conn, &execution("execution-1", "running")).expect("exec");
        upsert_effect(&mut conn, &effect("effect-1", "planned")).expect("effect");
        upsert_approval(&mut conn, &approval("approval-1", "pending")).expect("approval");
        // Drive the effect through transitions; each is an event.
        let mut moved = effect("effect-1", "authorized");
        upsert_effect(&mut conn, &moved).expect("authorized");
        moved.status = "started".to_string();
        upsert_effect(&mut conn, &moved).expect("started");
        moved.status = "unknown".to_string();
        upsert_effect(&mut conn, &moved).expect("unknown");
        moved.status = "reconciled".to_string();
        moved.reconciliation = Some(Reconciliation {
            result: "completed".to_string(),
            checked_ms: 42,
            detail: None,
        });
        upsert_effect(&mut conn, &moved).expect("reconciled");
        assert!(fold_matches_tables(&conn).expect("fold"));
        let events = list_events(&conn).expect("events");
        // Per-aggregate seq is monotone from 1, global id order
        // is the insertion order, never wall-clock order.
        let effect_events: Vec<&EventRow> = events
            .iter()
            .filter(|e| e.aggregate_kind == "effect")
            .collect();
        let seqs: Vec<i64> = effect_events.iter().map(|e| e.seq).collect();
        assert_eq!(seqs, vec![1, 2, 3, 4, 5]);
        assert!(events.windows(2).all(|w| w[0].id < w[1].id));
        // Inbox: unknown created a row, reconciled auto-closed it.
        let inbox = list_inbox(&conn, Some("unknown_requires_reconciliation"), false).expect("inbox");
        assert_eq!(inbox.len(), 1);
        assert_eq!(inbox[0].resolved_reason.as_deref(), Some("auto"));
        // Approval pending + bound created approval_required;
        // deciding it auto-closes that row.
        let inbox = list_inbox(&conn, Some("approval_required"), false).expect("approval inbox");
        assert_eq!(inbox.len(), 1);
        assert_eq!(inbox[0].resolved_ms, None);
        let mut decided = approval("approval-1", "approved");
        decided.consumed = false;
        upsert_approval(&mut conn, &decided).expect("decide");
        let inbox = list_inbox(&conn, Some("approval_required"), false).expect("approval inbox 2");
        assert_eq!(inbox[0].resolved_reason.as_deref(), Some("auto"));
        assert!(fold_matches_tables(&conn).expect("fold after decide"));
    }

    #[test]
    fn p0d_failed_inbox_closes_only_by_ack() {
        let path = temp_db("failed-inbox");
        let mut conn = open_db(&path).expect("open");
        upsert_effect(&mut conn, &effect("effect-1", "failed")).expect("failed");
        let open = list_inbox(&conn, Some("failed"), true).expect("open failed");
        assert_eq!(open.len(), 1);
        // A later non-failed write to the same effect does NOT
        // auto-close a failed row (failed is ack-only).
        let mut moved = effect("effect-1", "planned");
        moved.idempotency_key = None;
        upsert_effect(&mut conn, &moved).expect("replan");
        let open = list_inbox(&conn, Some("failed"), true).expect("open failed 2");
        assert_eq!(open.len(), 1);
        let acked = ack_inbox(&mut conn, &open[0].inbox_id)
            .expect("ack")
            .expect("row");
        assert_eq!(acked.resolved_reason.as_deref(), Some("acked"));
        assert!(list_inbox(&conn, Some("failed"), true).expect("open 3").is_empty());
        // Ack is idempotent: a second ack returns the row, no
        // second event.
        let events_before = list_events(&conn).expect("events").len();
        ack_inbox(&mut conn, &open[0].inbox_id).expect("ack again");
        assert_eq!(list_events(&conn).expect("events 2").len(), events_before);
    }

    #[test]
    fn p0d_outbox_dedup_no_auto_retry_and_explicit_requeue() {
        let path = temp_db("outbox");
        let mut conn = open_db(&path).expect("open");
        let first = enqueue_outbox(&mut conn, "execution-1", "{\"result\":\"ok\"}").expect("enqueue");
        assert_eq!(first.status, "pending");
        let again = enqueue_outbox(&mut conn, "execution-1", "{\"result\":\"other\"}").expect("dedup");
        assert_eq!(again.outbox_id, first.outbox_id);
        assert_eq!(again.payload_summary_json, "{\"result\":\"ok\"}");
        let failed = deliver_outbox(&mut conn, &first.outbox_id, false)
            .expect("fail")
            .expect("row");
        assert_eq!(failed.status, "failed");
        assert_eq!(failed.attempts, 1);
        // No automatic retry: the row stays failed, attempts
        // frozen, until an explicit requeue.
        let still = get_outbox(&conn, &first.outbox_id).expect("get").expect("row");
        assert_eq!(still.status, "failed");
        assert_eq!(still.attempts, 1);
        let queued = requeue_outbox(&mut conn, &first.outbox_id).expect("requeue").expect("row");
        assert_eq!(queued.status, "pending");
        let sent = deliver_outbox_via_log_sink(&mut conn, &first.outbox_id)
            .expect("sink")
            .expect("row");
        assert_eq!(sent.status, "sent");
        assert_eq!(sent.attempts, 2);
    }

    #[test]
    fn p0d_import_folds_preserves_old_rows_and_is_idempotent() {
        let path = temp_db("import");
        let mut conn = open_db(&path).expect("open");
        // Shadow row first: import must never overwrite it.
        upsert_execution(&mut conn, &execution("execution-1", "running")).expect("shadow");
        let mut old_execution = execution("execution-1", "failed");
        old_execution.origin_device_id = "unknown".to_string();
        old_execution.schema_version = 0;
        let old_effect = effect("effect-9", "completed");
        let mut old_effect = old_effect;
        old_effect.origin_device_id = "unknown".to_string();
        old_effect.schema_version = 0;
        // The imported row must not share the sample's
        // idempotency key with the later duplicate-key probe.
        old_effect.idempotency_key = Some("imported-old-key".to_string());
        let jsonl_executions = vec![old_execution, execution("execution-2", "running")];
        let report = import_folded(
            &mut conn,
            &fold_executions(&jsonl_executions),
            &fold_effects(&[old_effect]),
            &fold_approvals(&[approval("approval-3", "pending")]),
            1_700_000_000_000,
        )
        .expect("import");
        assert!(!report.already_done);
        // execution-1 was already a shadow row: not re-imported.
        assert_eq!(report.executions, 1);
        assert_eq!(report.effects, 1);
        assert_eq!(report.approvals, 1);
        assert!(import_done(&conn).expect("import flag set"));
        // Shadow row survived verbatim; imported execution-2
        // has NULL created_ms (honest unknown) in the table.
        let executions = list_executions(&conn).expect("list");
        let shadow = executions.iter().find(|r| r.execution_id == "execution-1").expect("shadow row");
        assert_eq!(shadow.status, "running");
        let created: Option<i64> = conn
            .query_row(
                "SELECT created_ms FROM executions WHERE execution_id = 'execution-2'",
                [],
                |row| row.get(0),
            )
            .expect("created_ms");
        assert_eq!(created, None);
        // Every imported aggregate has exactly one imported event.
        let all_events = list_events(&conn).expect("events");
        let imported: Vec<&EventRow> = all_events
            .iter()
            .filter(|e| e.event_type == "imported")
            .collect();
        assert_eq!(imported.len(), 3);
        assert!(imported.iter().all(|e| e.origin_device_id == "import"));
        // Counters take the max of both sources: imported
        // effect-9 pushes the effect counter past 9.
        let (next_exec, next_effect, next_appr) = next_numbers(&conn).expect("counters");
        assert_eq!(next_exec, 3);
        assert_eq!(next_effect, 10);
        assert_eq!(next_appr, 4);
        assert!(fold_matches_tables(&conn).expect("fold after import"));
        // Re-running import is a no-op (single transaction,
        // import_done gate), even with different input.
        let again = import_folded(&mut conn, &[], &[], &[], 1_700_000_000_001).expect("reimport");
        assert!(again.already_done);
        assert_eq!(list_executions(&conn).expect("list 2").len(), 2);
        // Idempotency key UNIQUE is a DB-level backstop: a
        // second effect row with the same key fails the write.
        let mut dup = effect("effect-2", "planned");
        upsert_effect(&mut conn, &dup).expect("first key row");
        dup.effect_id = "effect-3".to_string();
        assert!(upsert_effect(&mut conn, &dup).is_err());
        assert_eq!(integrity_check(&conn).expect("integrity"), "ok");
    }

    #[test]
    fn p0d_import_keeps_both_device_label_sets_verbatim() {
        let path = temp_db("labels");
        let mut conn = open_db(&path).expect("open");
        // P0-D imports device effects verbatim, never relabels:
        // the old (devices, set) triple and the new
        // (device, reminders.set_completed) triple coexist.
        let mut old_device = effect("effect-1", "completed");
        old_device.capability = "devices".to_string();
        old_device.operation = "set".to_string();
        old_device.scope = "action-1".to_string();
        let mut new_device = effect("effect-2", "completed");
        new_device.capability = "device".to_string();
        new_device.operation = "reminders.set_completed".to_string();
        new_device.scope = "reminder-1".to_string();
        new_device.idempotency_key = Some("other-key".to_string());
        import_folded(&mut conn, &[], &fold_effects(&[old_device, new_device]), &[], 1000)
            .expect("import");
        let effects = list_effects(&conn).expect("list");
        assert_eq!(effects[0].capability, "devices");
        assert_eq!(effects[0].operation, "set");
        assert_eq!(effects[1].capability, "device");
        assert_eq!(effects[1].operation, "reminders.set_completed");
    }

    #[test]
    fn p0d_shadow_compare_and_export_roundtrip() {
        let path = temp_db("shadow-export");
        let mut conn = open_db(&path).expect("open");
        upsert_execution(&mut conn, &execution("execution-1", "running")).expect("exec");
        upsert_effect(&mut conn, &effect("effect-1", "planned")).expect("effect");
        upsert_approval(&mut conn, &approval("approval-1", "pending")).expect("approval");
        let report = shadow_compare(
            &conn,
            &[execution("execution-1", "running")],
            &[effect("effect-1", "planned")],
            &[approval("approval-1", "pending")],
        )
        .expect("compare");
        assert!(report.mismatches.is_empty(), "{:?}", report.mismatches);
        // A divergent JSONL row is reported, not silently fixed.
        let divergent = shadow_compare(
            &conn,
            &[execution("execution-1", "failed")],
            &[],
            &[],
        )
        .expect("compare 2");
        assert_eq!(divergent.mismatches.len(), 1);
        // Export: SQLite state -> JSONL -> load_* reads it back.
        let dir = path.parent().unwrap().to_path_buf();
        export_executions(&conn, &dir.join("executions.jsonl")).expect("export exec");
        export_effects(&conn, &dir.join("effects.jsonl")).expect("export effects");
        export_approvals(&conn, &dir.join("approvals.jsonl")).expect("export approvals");
        assert_eq!(crate::execution_store::load_executions(&dir.join("executions.jsonl")).len(), 1);
        assert_eq!(bu2_agent_runtime::effect_store::load_effects(&dir.join("effects.jsonl")).len(), 1);
        assert_eq!(bu2_agent_runtime::approval_store::load_records(&dir.join("approvals.jsonl")).len(), 1);
    }

    #[test]
    fn p0d_p0e_tables_exist_and_seam_rows_insert() {
        let path = temp_db("p0e-tables");
        let mut conn = open_db(&path).expect("open");
        // P0-D only builds these tables; P0-E drives them. The
        // seam proves the columns (including the reserved lease
        // columns, empty in P0-D production) exist and accept rows.
        insert_assignment(
            &mut conn,
            &AssignmentRow {
                assignment_id: "assignment-1".to_string(),
                execution_id: Some("execution-1".to_string()),
                worker_session_id: None,
                origin_device_id: "mac-local".to_string(),
                status: "assigned".to_string(),
                detail: None,
                lease_expires_ms: None,
                heartbeat_ms: None,
                schema_version: 1,
            },
        )
        .expect("assignment");
        insert_worker_session(
            &mut conn,
            &WorkerSessionRow {
                worker_session_id: "worker-1".to_string(),
                origin_device_id: "mac-local".to_string(),
                status: "active".to_string(),
                detail: None,
                schema_version: 1,
            },
        )
        .expect("worker");
        insert_checkpoint(
            &mut conn,
            &CheckpointRow {
                checkpoint_id: "checkpoint-1".to_string(),
                execution_id: Some("execution-1".to_string()),
                execution_seq: 1,
                kind: "paused".to_string(),
                payload_json: "{}".to_string(),
                origin_device_id: "mac-local".to_string(),
                schema_version: 1,
            },
        )
        .expect("checkpoint");
        insert_snapshot(
            &mut conn,
            &SnapshotRow {
                snapshot_id: "snapshot-1".to_string(),
                content_sha256: "abc".to_string(),
                files_root: "/tmp/root".to_string(),
                connector_ids_json: "[]".to_string(),
                device_ids_json: "[]".to_string(),
                policy_binding_ids_json: "[]".to_string(),
                memory_scope: "session".to_string(),
                instruction_digest: "def".to_string(),
                origin_device_id: "mac-local".to_string(),
                schema_version: 1,
                binding_location_id: None,
                binding_worktree_id: None,
                binding_root_digest: None,
            },
        )
        .expect("snapshot");
        assert_eq!(count_table(&conn, "assignments").expect("count"), 1);
        assert_eq!(count_table(&conn, "worker_sessions").expect("count"), 1);
        assert_eq!(count_table(&conn, "checkpoints").expect("count"), 1);
        assert_eq!(count_table(&conn, "workspace_snapshots").expect("count"), 1);
        // A failed transaction leaves no partial rows (atomicity
        // is the durability primitive the kill-9 test also leans on).
        {
            let mut tx_conn = open_db(&path).expect("reopen");
            let tx = tx_conn.transaction().expect("tx");
            tx.execute(
                "INSERT INTO assignments (seq, assignment_id, execution_id, worker_session_id, origin_device_id, status, detail, lease_expires_ms, heartbeat_ms, schema_version, created_ms, updated_at_ms) VALUES (99, 'assignment-99', NULL, NULL, 'mac-local', 'assigned', NULL, NULL, NULL, 1, 0, 0)",
                [],
            )
            .expect("insert in tx");
            // Deliberately drop without commit: rollback.
            drop(tx);
        }
        assert_eq!(count_table(&conn, "assignments").expect("count after rollback"), 1);
        // WAL replay: a second connection sees committed rows.
        let conn2 = open_db(&path).expect("reopen 2");
        assert_eq!(count_table(&conn2, "assignments").expect("count conn2"), 1);
        assert_eq!(integrity_check(&conn2).expect("integrity"), "ok");
    }

    #[test]
    fn p0d_event_payloads_carry_no_new_privacy_fields() {
        let path = temp_db("privacy");
        let mut conn = open_db(&path).expect("open");
        upsert_approval(&mut conn, &approval("approval-1", "pending")).expect("approval");
        let events = list_events(&conn).expect("events");
        assert_eq!(events.len(), 1);
        let payload: serde_json::Value =
            serde_json::from_str(&events[0].payload_json).expect("payload json");
        // The event payload field set is exactly the approval
        // file-record field set (Task 7 message included, same
        // as the JSONL line); no credential / body / context field.
        let keys: Vec<&str> = payload
            .as_object()
            .expect("object")
            .keys()
            .map(|k| k.as_str())
            .collect();
        for forbidden in ["secret", "password", "token", "api_key", "body", "context"] {
            assert!(!keys.contains(&forbidden), "{keys:?}");
        }
        assert!(keys.contains(&"message"));
    }

    // --- P0-E unit tests (seam-level; HTTP串联见 tests/p0e_recovery.rs) ---

    fn effect_with_key(id: &str, execution_id: &str, status: &str, key: &str) -> EffectFileRecord {
        EffectFileRecord {
            effect_id: id.to_string(),
            execution_id: Some(execution_id.to_string()),
            capability: "fs".to_string(),
            operation: "write".to_string(),
            scope: format!("{id}.txt"),
            input_digest: Some(format!("digest-{id}")),
            approval_id: None,
            status: status.to_string(),
            idempotency_key: Some(key.to_string()),
            origin_device_id: "mac-local".to_string(),
            schema_version: 1,
            reconciliation: None,
            detail: None,
        }
    }

    #[test]
    fn p0e_canonical_json_sorts_keys_and_snapshot_hash_is_stable() {
        let value: serde_json::Value =
            serde_json::from_str(r#"{"b":1,"a":{"d":2,"c":3}}"#).expect("json");
        assert_eq!(canonical_json(&value), r#"{"a":{"c":3,"d":2},"b":1}"#);
        let row = SnapshotRow {
            snapshot_id: "snapshot-1".to_string(),
            content_sha256: String::new(),
            files_root: "/tmp/root".to_string(),
            connector_ids_json: "[]".to_string(),
            device_ids_json: "[]".to_string(),
            policy_binding_ids_json: "[]".to_string(),
            memory_scope: "default".to_string(),
            instruction_digest: "abc".to_string(),
            origin_device_id: "mac-local".to_string(),
            schema_version: 1,
            binding_location_id: None,
            binding_worktree_id: None,
            binding_root_digest: None,
        };
        let hash = snapshot_content_sha256(&row);
        assert_eq!(hash, snapshot_content_sha256(&row));
        assert_eq!(hash.len(), 64);
        let mut changed = row.clone();
        changed.policy_binding_ids_json = "[\"network-rules:sha256:x\"]".to_string();
        assert_ne!(hash, snapshot_content_sha256(&changed));
    }

    #[test]
    fn p0e_migration_backfills_worker_detail_column() {
        // A database migrated by P0-D: schema version 1, but the
        // worker_sessions table predates the detail column.
        let dir = std::env::temp_dir()
            .join(format!("mock-sqlite-p0e-old-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).expect("create temp dir");
        let path = dir.join("gateway.sqlite3");
        {
            let conn = Connection::open(&path).expect("open raw");
            conn.execute_batch(
                "CREATE TABLE db_meta (key TEXT PRIMARY KEY, value TEXT NOT NULL);
                 INSERT INTO db_meta VALUES ('db_schema_version', '1'), ('import_done', '0');
                 CREATE TABLE worker_sessions (seq INTEGER NOT NULL, worker_session_id TEXT PRIMARY KEY, origin_device_id TEXT NOT NULL, status TEXT NOT NULL, schema_version INTEGER NOT NULL, created_ms INTEGER, updated_at_ms INTEGER);",
            )
            .expect("old schema");
        }
        let mut conn = open_db(&path).expect("reopen");
        apply_migrations(&mut conn).expect("migrate");
        let mut stmt = conn
            .prepare("PRAGMA table_info(worker_sessions)")
            .expect("pragma");
        let names: Vec<String> = stmt
            .query_map([], |row| row.get::<_, String>(1))
            .expect("query")
            .collect::<Result<Vec<_>, _>>()
            .expect("collect");
        assert!(names.contains(&"detail".to_string()), "{names:?}");
        // P0-R: the v1 fixture migrates to v2 (evidence table)
        // as well as gaining the detail column; P3-B carries it
        // on to the current version (patches tables).
        assert_eq!(schema_version(&conn).expect("version"), DB_SCHEMA_VERSION);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn p3a_migration_backfills_snapshot_binding_columns() {
        // A database migrated before P3-A: schema version 2,
        // but the workspace_snapshots table predates the three
        // binding columns. The backfill adds them nullable and
        // the version stays 2 (column backfill, not a v3).
        let dir = std::env::temp_dir()
            .join(format!("mock-sqlite-p3a-old-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).expect("create temp dir");
        let path = dir.join("gateway.sqlite3");
        {
            let conn = Connection::open(&path).expect("open raw");
            conn.execute_batch(
                "CREATE TABLE db_meta (key TEXT PRIMARY KEY, value TEXT NOT NULL);
                 INSERT INTO db_meta VALUES ('db_schema_version', '2'), ('import_done', '0');
                 CREATE TABLE workspace_snapshots (seq INTEGER NOT NULL, snapshot_id TEXT PRIMARY KEY, content_sha256 TEXT NOT NULL, files_root TEXT NOT NULL, connector_ids_json TEXT NOT NULL, device_ids_json TEXT NOT NULL, policy_binding_ids_json TEXT NOT NULL, memory_scope TEXT NOT NULL, instruction_digest TEXT NOT NULL, origin_device_id TEXT NOT NULL, schema_version INTEGER NOT NULL, created_ms INTEGER);",
            )
            .expect("old schema");
        }
        let mut conn = open_db(&path).expect("reopen");
        apply_migrations(&mut conn).expect("migrate");
        let mut stmt = conn
            .prepare("PRAGMA table_info(workspace_snapshots)")
            .expect("pragma");
        let names: Vec<String> = stmt
            .query_map([], |row| row.get::<_, String>(1))
            .expect("query")
            .collect::<Result<Vec<_>, _>>()
            .expect("collect");
        assert!(names.contains(&"binding_location_id".to_string()), "{names:?}");
        assert!(names.contains(&"binding_worktree_id".to_string()), "{names:?}");
        assert!(names.contains(&"binding_root_digest".to_string()), "{names:?}");
        assert_eq!(schema_version(&conn).expect("version"), DB_SCHEMA_VERSION);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn p3a_snapshot_hash_covers_binding_keys() {
        let row = SnapshotRow {
            snapshot_id: "snapshot-1".to_string(),
            content_sha256: String::new(),
            files_root: "/tmp/root".to_string(),
            connector_ids_json: "[]".to_string(),
            device_ids_json: "[]".to_string(),
            policy_binding_ids_json: "[]".to_string(),
            memory_scope: "default".to_string(),
            instruction_digest: "abc".to_string(),
            origin_device_id: "mac-local".to_string(),
            schema_version: 1,
            binding_location_id: None,
            binding_worktree_id: None,
            binding_root_digest: None,
        };
        let hash = snapshot_content_sha256(&row);
        let mut bound = row.clone();
        bound.binding_location_id = Some("location-1".to_string());
        bound.binding_worktree_id = Some("worktree-1".to_string());
        bound.binding_root_digest = Some("deadbeef".to_string());
        assert_ne!(hash, snapshot_content_sha256(&bound));
    }

    #[test]
    fn p0e_recovery_scan_ends_only_active_and_loses_their_assignments() {
        let path = temp_db("p0e-scan");
        let mut conn = open_db(&path).expect("open");
        insert_worker_session(
            &mut conn,
            &WorkerSessionRow {
                worker_session_id: "worker-1".to_string(),
                origin_device_id: "mac-local".to_string(),
                status: "active".to_string(),
                detail: None,
                schema_version: 1,
            },
        )
        .expect("worker-1");
        insert_worker_session(
            &mut conn,
            &WorkerSessionRow {
                worker_session_id: "worker-2".to_string(),
                origin_device_id: "mac-local".to_string(),
                status: "ended".to_string(),
                detail: Some("clean shutdown".to_string()),
                schema_version: 1,
            },
        )
        .expect("worker-2");
        insert_assignment(
            &mut conn,
            &AssignmentRow {
                assignment_id: "assignment-1".to_string(),
                execution_id: Some("execution-1".to_string()),
                worker_session_id: Some("worker-1".to_string()),
                origin_device_id: "mac-local".to_string(),
                status: "active".to_string(),
                detail: None,
                lease_expires_ms: None,
                heartbeat_ms: None,
                schema_version: 1,
            },
        )
        .expect("assignment-1");
        insert_assignment(
            &mut conn,
            &AssignmentRow {
                assignment_id: "assignment-2".to_string(),
                execution_id: Some("execution-2".to_string()),
                worker_session_id: Some("worker-2".to_string()),
                origin_device_id: "mac-local".to_string(),
                status: "lost".to_string(),
                detail: Some("worker stopped".to_string()),
                lease_expires_ms: None,
                heartbeat_ms: None,
                schema_version: 1,
            },
        )
        .expect("assignment-2");
        // E2-A §2.5: probe (no stale runs here) + finalize.
        let stale = recovery_probe(&conn).expect("probe");
        assert!(stale.is_empty());
        let new_worker = recovery_finalize(&mut conn, "mac-local", &[]).expect("scan");
        assert_eq!(new_worker, "worker-3");
        let workers = list_worker_sessions(&conn).expect("workers");
        let w1 = workers.iter().find(|w| w.worker_session_id == "worker-1").unwrap();
        assert_eq!(w1.status, "ended");
        assert_eq!(w1.detail.as_deref(), Some("process ended"));
        let w2 = workers.iter().find(|w| w.worker_session_id == "worker-2").unwrap();
        assert_eq!(w2.status, "ended");
        assert_eq!(w2.detail.as_deref(), Some("clean shutdown"));
        let w3 = workers.iter().find(|w| w.worker_session_id == "worker-3").unwrap();
        assert_eq!(w3.status, "active");
        let assignments = list_assignments(&conn).expect("assignments");
        let a1 = assignments.iter().find(|a| a.assignment_id == "assignment-1").unwrap();
        assert_eq!(a1.status, "lost");
        assert_eq!(a1.detail.as_deref(), Some("worker stopped"));
        let a2 = assignments.iter().find(|a| a.assignment_id == "assignment-2").unwrap();
        assert_eq!(a2.status, "lost");
        assert_eq!(a2.detail.as_deref(), Some("worker stopped"));
        // The scan's lost assignment carries an assignment.lost event.
        let events = list_events(&conn).expect("events");
        assert!(events.iter().any(|e| e.aggregate_kind == "assignment"
            && e.event_type == "assignment.lost"
            && e.aggregate_id == "assignment-1"));
    }

    #[test]
    fn p0e_takeover_writes_checkpoint_and_refuses_cleanly() {
        let path = temp_db("p0e-takeover");
        let mut conn = open_db(&path).expect("open");
        upsert_execution(&mut conn, &execution("execution-1", "running")).expect("exec");
        upsert_effect(
            &mut conn,
            &effect_with_key("effect-1", "execution-1", "succeeded", "key-1"),
        )
        .expect("effect-1");
        upsert_effect(
            &mut conn,
            &effect_with_key("effect-2", "execution-1", "planned", "key-2"),
        )
        .expect("effect-2");
        // Unknown execution: refused, nothing written.
        assert!(matches!(
            takeover_assignment(&mut conn, "execution-9", None, "mac-local"),
            Err(TakeoverError::Refused("execution_not_found"))
        ));
        assert_eq!(count_table(&conn, "worker_sessions").expect("count"), 0);
        let outcome =
            takeover_assignment(&mut conn, "execution-1", None, "mac-local").expect("takeover");
        assert_eq!(outcome.assignment.status, "active");
        assert_eq!(outcome.assignment.worker_session_id.as_deref(), Some("worker-1"));
        assert_eq!(outcome.execution.worker_session_id.as_deref(), Some("worker-1"));
        assert_eq!(outcome.checkpoint.kind, "execution.plan_position");
        let payload: serde_json::Value =
            serde_json::from_str(&outcome.checkpoint.payload_json).expect("checkpoint json");
        assert_eq!(payload["completed_keys"], serde_json::json!(["key-1"]));
        assert_eq!(payload["next_effect_key"], serde_json::json!("key-2"));
        assert!(outcome.superseded.is_empty());
        // Second takeover: the driving assignment refuses it,
        // and the refused (omitted-worker) attempt writes no
        // worker row either — refusal rolls the whole tx back.
        assert!(matches!(
            takeover_assignment(&mut conn, "execution-1", None, "mac-local"),
            Err(TakeoverError::Refused("assignment_active"))
        ));
        assert_eq!(count_table(&conn, "worker_sessions").expect("count"), 1);
        assert_eq!(count_table(&conn, "assignments").expect("count"), 1);
        // Ended worker named explicitly: refused as not active.
        insert_worker_session(
            &mut conn,
            &WorkerSessionRow {
                worker_session_id: "worker-9".to_string(),
                origin_device_id: "mac-local".to_string(),
                status: "ended".to_string(),
                detail: Some("process ended".to_string()),
                schema_version: 1,
            },
        )
        .expect("worker-9");
        // (Need a free execution for this check: execution-1 is
        // driven, so use a fresh one.)
        upsert_execution(&mut conn, &execution("execution-2", "running")).expect("exec-2");
        assert!(matches!(
            takeover_assignment(&mut conn, "execution-2", Some("worker-9"), "mac-local"),
            Err(TakeoverError::Refused("worker_session_not_active"))
        ));
        // Terminal execution: refused.
        upsert_execution(&mut conn, &execution("execution-3", "completed")).expect("exec-3");
        assert!(matches!(
            takeover_assignment(&mut conn, "execution-3", None, "mac-local"),
            Err(TakeoverError::Refused("execution_terminal"))
        ));
        // The reassigned event keeps fold(events) == tables.
        assert!(fold_matches_tables(&conn).expect("fold"));
        let events = list_events(&conn).expect("events");
        assert!(events.iter().any(|e| e.event_type == "execution.reassigned"));
        assert!(events.iter().any(|e| e.event_type == "assignment.created"));
    }

    #[test]
    fn p0e_transition_moves_status_and_dones_assignments_on_terminal() {
        let path = temp_db("p0e-transition");
        let mut conn = open_db(&path).expect("open");
        upsert_execution(&mut conn, &execution("execution-1", "running")).expect("exec");
        insert_worker_session(
            &mut conn,
            &WorkerSessionRow {
                worker_session_id: "worker-1".to_string(),
                origin_device_id: "mac-local".to_string(),
                status: "active".to_string(),
                detail: None,
                schema_version: 1,
            },
        )
        .expect("worker");
        insert_assignment(
            &mut conn,
            &AssignmentRow {
                assignment_id: "assignment-1".to_string(),
                execution_id: Some("execution-1".to_string()),
                worker_session_id: Some("worker-1".to_string()),
                origin_device_id: "mac-local".to_string(),
                status: "active".to_string(),
                detail: None,
                lease_expires_ms: None,
                heartbeat_ms: None,
                schema_version: 1,
            },
        )
        .expect("assignment");
        assert!(matches!(
            transition_execution(&mut conn, "execution-9", "running"),
            Err(ExecutionTransitionError::NotFound)
        ));
        assert!(transition_execution(&mut conn, "execution-1", "completed").is_ok());
        // Illegal: terminal has no outgoing edge; the row is
        // untouched by the refused attempt.
        assert!(matches!(
            transition_execution(&mut conn, "execution-1", "running"),
            Err(ExecutionTransitionError::Illegal)
        ));
        let record = get_execution(&conn, "execution-1").expect("get").unwrap();
        assert_eq!(record.status, "completed");
        let assignment = get_assignment(&conn, "assignment-1").expect("get").unwrap();
        assert_eq!(assignment.status, "done");
        // Non-terminal landing leaves assignments alone.
        upsert_execution(&mut conn, &execution("execution-2", "running")).expect("exec-2");
        let moved = transition_execution(&mut conn, "execution-2", "needs_review")
            .expect("to review");
        assert_eq!(moved.status, "needs_review");
        assert!(fold_matches_tables(&conn).expect("fold"));
        let events = list_events(&conn).expect("events");
        assert!(events.iter().any(|e| e.event_type == "execution.transitioned"));
    }

    #[test]
    fn redact_passes_row_serializations_byte_identical() {
        // D1-6a red line 7: the fold requires the last
        // event payload to equal the row serialization
        // exactly, so every row-serialization kind must
        // survive redact untouched — including a memory
        // row whose `content` is arbitrary user text.
        let memory = serde_json::json!({
            "memory_id": "memory-1",
            "layer": "project",
            "scope_json": "{}",
            "content": "password hunter2, body text, anything at all",
            "source_json": "{\"author\":\"tester\",\"created_ms\":1}",
            "created_ms": 1,
            "updated_ms": 1,
            "deleted": false,
            "origin_device_id": "mac-local",
            "schema_version": 1
        });
        let raw = serde_json::to_string(&memory).unwrap();
        for kind in [
            "execution",
            "effect",
            "approval",
            "policy_version",
            "mandate",
            "source",
            "memory",
            "outbox",
            "inbox",
            "assignment",
        ] {
            assert_eq!(redact_event_payload(kind, &raw), raw, "kind {kind}");
        }
    }

    #[test]
    fn redact_keeps_file_changed_unchanged() {
        // The only pre-existing non-row payload: its
        // three fields are all on the whitelist, and the
        // canonical re-serialization must equal the
        // canonical input (keys already sorted).
        let raw = canonical_json(&serde_json::json!({
            "path_hash": "abc",
            "old_cursor": "c0",
            "new_cursor": "c1",
        }));
        assert_eq!(redact_event_payload("file", &raw), raw);
    }

    #[test]
    fn redact_keeps_file_changed_overflow_unchanged() {
        // NS-4: the overflow payload's three fields are
        // all on the whitelist (`overflow_count` is a
        // count only, like `count`), so the canonical
        // re-serialization must equal the canonical
        // input — and a smuggled path field must still
        // be dropped, so an overflow payload can never
        // carry a path through the choke point.
        let raw = canonical_json(&serde_json::json!({
            "overflow_count": 100,
            "old_cursor": "c0",
            "new_cursor": "c1",
        }));
        assert_eq!(redact_event_payload("file", &raw), raw);
        let smuggled = canonical_json(&serde_json::json!({
            "overflow_count": 100,
            "old_cursor": "c0",
            "new_cursor": "c1",
            "path": "secret.txt",
        }));
        assert_eq!(redact_event_payload("file", &smuggled), raw);
    }

    #[test]
    fn redact_drops_body_and_secrets_from_new_kinds() {
        let raw = serde_json::to_string(&serde_json::json!({
            "message_id": "mail-1",
            "source_id": "mail-source",
            "native_id": "42",
            "thread_id": "thread-abc",
            "body_hash": "deadbeef",
            "subject_len": 12,
            "sender_hash": "cafe",
            "date_ms": 1794000000000i64,
            "created_ms": 1794000000001i64,
            "subject": "Quarterly results (confidential)",
            "sender": "boss@example.invalid",
            "body": "The secret launch code is hunter2.",
            "body_text": "The secret launch code is hunter2.",
            "secret": "sk-live-abc123",
            "password": "hunter2",
            "token": "tok-abc",
            "content": "full note text"
        }))
        .unwrap();
        let redacted = redact_event_payload("mail", &raw);
        let value: serde_json::Value = serde_json::from_str(&redacted).unwrap();
        for kept in [
            "message_id",
            "source_id",
            "native_id",
            "thread_id",
            "body_hash",
            "subject_len",
            "sender_hash",
            "date_ms",
            "created_ms",
        ] {
            assert!(value.get(kept).is_some(), "kept {kept}");
        }
        for dropped in [
            "subject", "sender", "body", "body_text", "secret", "password", "token", "content",
        ] {
            assert!(value.get(dropped).is_none(), "dropped {dropped}");
        }
        assert!(!redacted.contains("hunter2"));
        assert!(!redacted.contains("confidential"));
        assert!(!redacted.contains("sk-live"));
        // Unknown kinds get the same strict treatment.
        assert_eq!(redact_event_payload("future-kind", &raw), redacted);
    }

    #[test]
    fn redact_fails_closed_on_unparseable_payloads() {
        assert_eq!(redact_event_payload("mail", "not json at all"), "{}");
        assert_eq!(redact_event_payload("mail", "[1,2,3]"), "{}");
        assert_eq!(redact_event_payload("mail", "\"a string\""), "{}");
        assert_eq!(redact_event_payload("mail", ""), "{}");
    }

    #[test]
    fn redact_runs_inside_append_event_and_fold_still_holds() {
        let path = temp_db("d1-6a-redact");
        let mut conn = open_db(&path).expect("open");
        // A row-serialization event still folds.
        upsert_execution(&mut conn, &execution("execution-1", "running")).expect("exec");
        // A mail event through the real choke point: the
        // body/secret never reach the log.
        let tx = conn.transaction().expect("tx");
        append_event(
            &tx,
            "mail",
            "mail-1",
            "mail.synced",
            "{\"message_id\":\"mail-1\",\"body\":\"hunter2 secret body\",\"body_hash\":\"abc\"}",
            "mac-local",
            1,
            1,
        )
        .expect("event");
        tx.commit().expect("commit");
        assert!(fold_matches_tables(&conn).expect("fold"));
        let events = list_events(&conn).expect("events");
        let mail = events
            .iter()
            .find(|e| e.event_type == "mail.synced")
            .expect("mail event");
        assert!(!mail.payload_json.contains("hunter2"));
        assert_eq!(
            mail.payload_json,
            canonical_json(&serde_json::json!({
                "body_hash": "abc",
                "message_id": "mail-1",
            }))
        );
    }

    #[test]
    fn r5f2_execution_deadline_takes_the_later_write() {
        let path = temp_db("deadline-max");
        let mut conn = open_db(&path).expect("open");
        upsert_execution(&mut conn, &execution("execution-1", "running")).expect("exec");
        // No deadline yet.
        assert_eq!(
            get_execution_deadline(&conn, "execution-1").expect("read"),
            None
        );
        // First run anchors at its start + timeout.
        set_execution_deadline(&mut conn, "execution-1", 1_000).expect("first");
        assert_eq!(
            get_execution_deadline(&conn, "execution-1").expect("read"),
            Some(1_000)
        );
        // A later run extends the deadline to its own
        // start + timeout (R5-F2: max, not min).
        set_execution_deadline(&mut conn, "execution-1", 2_000).expect("second");
        assert_eq!(
            get_execution_deadline(&conn, "execution-1").expect("read"),
            Some(2_000)
        );
        // An earlier write after that does not move it back.
        set_execution_deadline(&mut conn, "execution-1", 1_500).expect("third");
        assert_eq!(
            get_execution_deadline(&conn, "execution-1").expect("read"),
            Some(2_000)
        );
    }

    /// AO-5 (AO5-J8 regression): `dispatcher_clock`
    /// must return TRUE local-midnight / 08:00
    /// boundaries, not wall-clock readings mistaken
    /// for UTC. SQLite's `localtime` shifts the value
    /// and `start of day` truncates the shifted value,
    /// so without the trailing `utc` modifier every
    /// boundary lands late by the UTC offset (the live
    /// HTTP check caught +13 h under
    /// TZ=Pacific/Tongatapu). Expected values below
    /// are computed independently in Python
    /// (timezone-aware datetime), not copied from
    /// gateway output. The test sets TZ in-process and
    /// calls `tzset()` after each change: glibc runs
    /// tzset only on the first localtime call, so a
    /// bare `set_var` would leave the second case
    /// stuck on the first zone. Unix-only: Windows
    /// has no `tzset`, and no other test in this
    /// binary reads localtime, so the mutation cannot
    /// leak into another test.
    #[test]
    #[cfg(unix)]
    fn dispatcher_clock_uses_true_local_midnight() {
        let path = temp_db("dispatcher-clock");
        let conn = open_db(&path).expect("open");
        let prev_tz = std::env::var("TZ").ok();
        // 2026-11-26 18:56:06.589 UTC.
        let now_ms = 1_795_719_366_589i64;
        let cases = [
            (
                "Pacific/Tongatapu",
                7u8,
                56u8,
                1_795_690_800_000i64,
                "2026-11-27",
                1_795_719_600_000i64,
                1_795_806_000_000i64,
            ),
            (
                "America/Los_Angeles",
                10u8,
                56u8,
                1_795_680_000_000i64,
                "2026-11-26",
                1_795_708_800_000i64,
                1_795_795_200_000i64,
            ),
        ];
        for (tz, hour, minute, day_start, date, today_0800, tomorrow_0800) in cases {
            std::env::set_var("TZ", tz);
            unsafe { tzset() };
            let clock = dispatcher_clock(&conn, now_ms).expect("clock");
            assert_eq!(clock.hour, hour, "TZ={tz}");
            assert_eq!(clock.minute, minute, "TZ={tz}");
            assert_eq!(clock.now_ms, now_ms, "TZ={tz}");
            assert_eq!(clock.day_start_ms, day_start, "TZ={tz}");
            assert_eq!(clock.local_date, date, "TZ={tz}");
            assert_eq!(clock.today_0800_ms, today_0800, "TZ={tz}");
            assert_eq!(clock.tomorrow_0800_ms, tomorrow_0800, "TZ={tz}");
        }
        match prev_tz {
            Some(tz) => std::env::set_var("TZ", tz),
            None => std::env::remove_var("TZ"),
        }
        unsafe { tzset() };
    }

    #[cfg(unix)]
    extern "C" {
        fn tzset();
    }
}
