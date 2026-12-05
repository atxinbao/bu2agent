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

use crate::approval_store::ApprovalFileRecord;
use crate::effect_store::EffectFileRecord;
use crate::execution_store::ExecutionFileRecord;

/// DB schema version. v1 is the P0-D baseline (10 tables);
/// v2 adds the P0-R evidence table (see SCHEMA_V2); v3 adds
/// the P3-B patches + patch_files tables (see SCHEMA_V3);
/// v4 adds the E2-slice worker_runs table (see SCHEMA_V4);
/// v5 adds the D1-1 goals table (see SCHEMA_V5);
/// v6 adds the D1-2 policy_versions + mandates tables
/// (see SCHEMA_V6); v7 adds the D1-3 event_cursors
/// table (see SCHEMA_V7); v8 adds the D1-4 sources
/// table (see SCHEMA_V8); v9 adds the D1-5
/// project_memories + user_memories tables (see
/// SCHEMA_V9).
/// Row-level `schema_version` fields are a separate concept
/// (the record contract version, still 1 for P0-A+ rows) and
/// are untouched. v15 adds the MCL-2 `contacts` table
/// (see SCHEMA_V15); v16 adds the MCL-3
/// `device_locations` table (see SCHEMA_V16); v17 adds
/// the MCL-4 `sent_imessages` table (see SCHEMA_V17).
/// v18 adds the MCL-5 `contact_idempotency` table (see
/// SCHEMA_V18); v19 adds the D1-3 C-2
/// `scheduled_imessage_sends` table (see SCHEMA_V19);
/// v20 adds the ORC-1 `plans` table (see SCHEMA_V20);
/// v21 adds the ORC-5 `swarms` + `swarm_messages`
/// tables (see SCHEMA_V21); v22 adds the AO-1
/// `agent_events` table (see SCHEMA_V22); v23 adds
/// the AO-2 `agent_timers` table (see SCHEMA_V23).
// v18 新增 contacts 历史写入幂等索引。
// v19 新增 D1-3 C-2 定时发送正文表（Q-C2-01）。
// v20 新增 ORC-1 蓝图表（Q-ORC-03）。
// v21 新增 ORC-5 Swarm 表（Q-R5-01）。
// v22 新增 AO-1 事件收件箱表（Q-AO-04）。
// v23 新增 AO-2 通用定时器表（Q-AO-07）。
// v24 新增 B2-2 owner_challenges 表（Q-B2-11）。
// v25 新增 B2-3 mailboxes 表（Q-B2-17）。
pub const DB_SCHEMA_VERSION: i64 = 25;

/// Backend mode for the migrated domains. `Jsonl` is the
/// pre-P0-D behaviour (SQLite absent or the emergency diagnostic
/// override); `Shadow` is D2 (JSONL authoritative, SQLite
/// shadow-written, failures warned + counted, never fatal);
/// `Sqlite` is D4 (SQLite authoritative, JSONL appends stopped,
/// JSONL files become generated audit exports).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StateBackend {
    Jsonl,
    Shadow,
    Sqlite,
}

impl StateBackend {
    pub fn name(self) -> &'static str {
        match self {
            StateBackend::Jsonl => "jsonl",
            StateBackend::Shadow => "shadow",
            StateBackend::Sqlite => "sqlite",
        }
    }
}

/// `MOCK_STATE_BACKEND=jsonl` is the emergency diagnostic
/// override (loud log at startup, non-steady-state). Any other
/// value (including unset) means SQLite is used when configured.
pub fn backend_override_from_env(value: Option<&str>) -> bool {
    value == Some("jsonl")
}

pub fn now_ms() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_millis() as u64)
        .unwrap_or(0)
}

const SCHEMA_V1: &str = "
CREATE TABLE IF NOT EXISTS db_meta (
    key TEXT PRIMARY KEY,
    value TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS events (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    aggregate_kind TEXT NOT NULL,
    aggregate_id TEXT NOT NULL,
    seq INTEGER NOT NULL,
    event_type TEXT NOT NULL,
    payload_json TEXT NOT NULL,
    created_ms INTEGER NOT NULL,
    origin_device_id TEXT NOT NULL,
    schema_version INTEGER NOT NULL,
    UNIQUE (aggregate_kind, aggregate_id, seq)
);
CREATE TABLE IF NOT EXISTS executions (
    seq INTEGER NOT NULL,
    execution_id TEXT PRIMARY KEY,
    task_id TEXT,
    loop_id TEXT,
    session_id TEXT,
    worker_session_id TEXT,
    workspace_snapshot_id TEXT,
    status TEXT NOT NULL,
    origin_device_id TEXT NOT NULL,
    schema_version INTEGER NOT NULL,
    created_ms INTEGER,
    updated_at_ms INTEGER
);
CREATE TABLE IF NOT EXISTS effects (
    seq INTEGER NOT NULL,
    effect_id TEXT PRIMARY KEY,
    execution_id TEXT,
    capability TEXT NOT NULL,
    operation TEXT NOT NULL,
    scope TEXT NOT NULL,
    input_digest TEXT,
    approval_id TEXT,
    idempotency_key TEXT UNIQUE,
    status TEXT NOT NULL,
    reconciliation_result TEXT,
    reconciliation_detail TEXT,
    reconciliation_checked_ms INTEGER,
    detail TEXT,
    origin_device_id TEXT NOT NULL,
    schema_version INTEGER NOT NULL,
    created_ms INTEGER,
    updated_at_ms INTEGER
);
CREATE TABLE IF NOT EXISTS approvals (
    seq INTEGER NOT NULL,
    approval_id TEXT PRIMARY KEY,
    tool TEXT NOT NULL,
    status TEXT NOT NULL,
    binding_json TEXT,
    consumed INTEGER NOT NULL,
    operation_digest TEXT,
    action_binding TEXT,
    effect_binding TEXT,
    message TEXT,
    command_json TEXT,
    consumed_by_worker_session_id TEXT,
    origin_device_id TEXT NOT NULL,
    schema_version INTEGER NOT NULL,
    created_ms INTEGER,
    updated_at_ms INTEGER
);
CREATE TABLE IF NOT EXISTS assignments (
    seq INTEGER NOT NULL,
    assignment_id TEXT PRIMARY KEY,
    execution_id TEXT,
    worker_session_id TEXT,
    origin_device_id TEXT NOT NULL,
    status TEXT NOT NULL,
    detail TEXT,
    lease_expires_ms INTEGER,
    heartbeat_ms INTEGER,
    schema_version INTEGER NOT NULL,
    created_ms INTEGER,
    updated_at_ms INTEGER
);
CREATE TABLE IF NOT EXISTS workspace_snapshots (
    seq INTEGER NOT NULL,
    snapshot_id TEXT PRIMARY KEY,
    content_sha256 TEXT NOT NULL,
    files_root TEXT NOT NULL,
    connector_ids_json TEXT NOT NULL,
    device_ids_json TEXT NOT NULL,
    policy_binding_ids_json TEXT NOT NULL,
    memory_scope TEXT NOT NULL,
    instruction_digest TEXT NOT NULL,
    origin_device_id TEXT NOT NULL,
    schema_version INTEGER NOT NULL,
    binding_location_id TEXT,
    binding_worktree_id TEXT,
    binding_root_digest TEXT,
    created_ms INTEGER
);
CREATE TABLE IF NOT EXISTS worker_sessions (
    seq INTEGER NOT NULL,
    worker_session_id TEXT PRIMARY KEY,
    origin_device_id TEXT NOT NULL,
    status TEXT NOT NULL,
    detail TEXT,
    schema_version INTEGER NOT NULL,
    created_ms INTEGER,
    updated_at_ms INTEGER
);
CREATE TABLE IF NOT EXISTS checkpoints (
    seq INTEGER NOT NULL,
    checkpoint_id TEXT PRIMARY KEY,
    execution_id TEXT,
    execution_seq INTEGER NOT NULL,
    kind TEXT NOT NULL,
    payload_json TEXT NOT NULL,
    origin_device_id TEXT NOT NULL,
    schema_version INTEGER NOT NULL,
    created_ms INTEGER
);
CREATE TABLE IF NOT EXISTS inbox (
    seq INTEGER NOT NULL,
    inbox_id TEXT PRIMARY KEY,
    kind TEXT NOT NULL,
    execution_id TEXT,
    effect_id TEXT,
    approval_id TEXT,
    source_event_id TEXT NOT NULL UNIQUE,
    created_ms INTEGER NOT NULL,
    resolved_ms INTEGER,
    resolved_reason TEXT
);
CREATE TABLE IF NOT EXISTS outbox (
    seq INTEGER NOT NULL,
    outbox_id TEXT PRIMARY KEY,
    execution_id TEXT NOT NULL,
    payload_summary_json TEXT NOT NULL,
    destination_kind TEXT NOT NULL,
    status TEXT NOT NULL,
    attempts INTEGER NOT NULL,
    dedup_key TEXT NOT NULL UNIQUE,
    created_ms INTEGER NOT NULL,
    updated_at_ms INTEGER,
    deliver_at_ms INTEGER
);
";

/// P0-R v2 migration: the evidence table only. No FKs (same
/// convention as v1), no changes to existing tables, and no
/// backfill: evidence exists only for rows observed from P0-R
/// on. `observed_json` is a serialized JSON object; it never
/// carries file bytes, credential values, or session text
/// (enforced at the observation site, not by the schema).
const SCHEMA_V2: &str = "
CREATE TABLE IF NOT EXISTS evidence (
    seq INTEGER NOT NULL,
    evidence_id TEXT PRIMARY KEY,
    effect_id TEXT NOT NULL,
    execution_id TEXT,
    source TEXT NOT NULL,
    verdict TEXT NOT NULL,
    reason TEXT NOT NULL,
    observed_json TEXT NOT NULL,
    checked_ms INTEGER NOT NULL,
    origin_device_id TEXT NOT NULL,
    schema_version INTEGER NOT NULL,
    created_ms INTEGER NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_evidence_effect ON evidence(effect_id);
";

/// P3-B v3 migration: the patches + patch_files tables only.
/// No FKs (same convention as v1/v2), no changes to existing
/// tables, and no backfill: patches exist only for proposals
/// made after P3-B, like v2 evidence. `new_text` on a
/// patch_files row is the proposed file bytes verbatim (the
/// execution input for apply); it is `skip_serializing` on
/// the row struct so it never leaves the gateway — the API
/// shape carries the review artifact (`diff`) only. P3-A
/// JSONL records (bindings/projects/locations/worktrees)
/// stay JSONL; this migration touches no store but SQLite.
const SCHEMA_V3: &str = "
CREATE TABLE IF NOT EXISTS patches (
    seq INTEGER NOT NULL,
    patch_id TEXT PRIMARY KEY,
    execution_id TEXT NOT NULL,
    workspace_snapshot_id TEXT,
    worktree_id TEXT NOT NULL,
    project_id TEXT,
    status TEXT NOT NULL,
    created_ms INTEGER NOT NULL,
    updated_at_ms INTEGER
);
CREATE TABLE IF NOT EXISTS patch_files (
    seq INTEGER NOT NULL,
    patch_file_id TEXT PRIMARY KEY,
    patch_id TEXT NOT NULL,
    path_relative TEXT NOT NULL,
    old_sha256 TEXT,
    new_sha256 TEXT NOT NULL,
    diff TEXT NOT NULL,
    new_text TEXT NOT NULL,
    effect_id TEXT NOT NULL,
    approval_id TEXT,
    status TEXT NOT NULL,
    created_ms INTEGER NOT NULL,
    updated_at_ms INTEGER
);
CREATE INDEX IF NOT EXISTS idx_patch_files_patch ON patch_files(patch_id);
CREATE INDEX IF NOT EXISTS idx_patch_files_effect ON patch_files(effect_id);
";

/// E2 prerequisite slice v4 migration: the `worker_runs`
/// table only, plus the `executions.deadline_ms` column
/// backfill in the same step (P0-E column-backfill
/// precedent: the column is added here, no version beyond
/// v4). No FKs (same convention as v1–v3), no changes to
/// existing rows: old executions read `deadline_ms` as NULL
/// (no deadline), and worker runs exist only for runs
/// created after this slice. `tail` is the stdout+stderr
/// tail, ≤4096 bytes; `truncated` says whether it was cut.
/// The three `binding_*` columns freeze the run's
/// Workspace/Worktree binding at run start (plan §2.3).
const SCHEMA_V4: &str = "
CREATE TABLE IF NOT EXISTS worker_runs (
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
    start_at_ms INTEGER,
    priority INTEGER,
    swarm_id TEXT,
    binding_location_id TEXT,
    binding_worktree_id TEXT,
    binding_root_digest TEXT,
    schema_version INTEGER NOT NULL,
    created_ms INTEGER,
    updated_at_ms INTEGER
);
CREATE INDEX IF NOT EXISTS idx_worker_runs_execution ON worker_runs(execution_id);
CREATE INDEX IF NOT EXISTS idx_worker_runs_status ON worker_runs(status);
CREATE UNIQUE INDEX IF NOT EXISTS idx_worker_runs_approval ON worker_runs(approval_id);
CREATE INDEX IF NOT EXISTS idx_worker_runs_swarm ON worker_runs(swarm_id);
";

/// D1-1 v5 migration: the `goals` table only, plus the
/// `executions.goal_id` column backfill in the same step
/// (P0-E column-backfill precedent: the column is added
/// here, no version beyond v5). No FKs (same convention
/// as v1–v4), no changes to existing rows: old executions
/// read `goal_id` as NULL (unlinked). A Goal is a direct
/// management record like Project (no Effect, no approval):
/// archive is a status flip, never a delete; the list
/// hides archived rows, detail still reads them.
const SCHEMA_V5: &str = "
CREATE TABLE IF NOT EXISTS goals (
    goal_id TEXT PRIMARY KEY,
    title TEXT NOT NULL,
    description TEXT NOT NULL,
    status TEXT NOT NULL,
    created_ms INTEGER NOT NULL,
    updated_ms INTEGER NOT NULL,
    origin_device_id TEXT NOT NULL,
    schema_version INTEGER NOT NULL
);
";

/// D1-2 v6 step: `policy_versions` (one row per Policy
/// document version, supersedes chain) and `mandates`
/// (authorization snapshots binding a task/execution to a
/// goal, a tool set and a policy version). Mandate lookups
/// filter by task/execution, hence the two indexes.
const SCHEMA_V6: &str = "
CREATE TABLE IF NOT EXISTS policy_versions (
    version_id TEXT PRIMARY KEY,
    version INTEGER NOT NULL UNIQUE,
    document_json TEXT NOT NULL,
    digest TEXT NOT NULL,
    supersedes TEXT,
    created_ms INTEGER NOT NULL,
    origin_device_id TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS mandates (
    mandate_id TEXT PRIMARY KEY,
    task_id TEXT,
    execution_id TEXT,
    goal TEXT NOT NULL,
    allowed_json TEXT NOT NULL,
    policy_version_id TEXT NOT NULL,
    status TEXT NOT NULL,
    created_ms INTEGER NOT NULL,
    origin_device_id TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_mandates_task ON mandates(task_id);
CREATE INDEX IF NOT EXISTS idx_mandates_execution ON mandates(execution_id);
";

/// D1-3 (plan §4, Q-D1-32): the consumption cursor for one
/// event-log consumer. `consumer_name` is the idempotency
/// key (event id + consumer name); `last_event_id` is the
/// high-water mark — the consumer reads only events with
/// `id > last_event_id`. `origin_device_id` names the
/// device that last advanced the cursor (same convention as
/// the events table); the cursor never carries a payload.
const SCHEMA_V7: &str = "
CREATE TABLE IF NOT EXISTS event_cursors (
    consumer_name TEXT PRIMARY KEY,
    last_event_id INTEGER NOT NULL,
    updated_ms INTEGER NOT NULL,
    origin_device_id TEXT NOT NULL
);
";

/// D1-4 (plan §5, Q-D1-41): one row per source instance —
/// a connector account, a device backend, a mail source,
/// a file root — not per capability group. `kind` is one
/// of `connector|device|file|mail`; `health` is
/// `unknown|ok|degraded` (unknown at registration — no
/// live health probe exists in D1-4); `cursor` is the
/// source's consumption cursor (for the file source, the
/// last whole-tree hash seen by `files_subscribe`);
/// `dedup_key` is `{kind}:{scope}` (recorded, not
/// enforced — the plan names the column but no UNIQUE);
/// `status` is `active|disconnected` (a disconnect flips
/// this flag only — never a delete). `config_json` holds
/// connection params only, never secrets.
const SCHEMA_V8: &str = "
CREATE TABLE IF NOT EXISTS sources (
    source_id TEXT PRIMARY KEY,
    kind TEXT NOT NULL,
    display_name TEXT NOT NULL,
    config_json TEXT NOT NULL,
    scope TEXT NOT NULL,
    health TEXT NOT NULL,
    cursor TEXT NOT NULL,
    dedup_key TEXT NOT NULL,
    status TEXT NOT NULL,
    created_ms INTEGER NOT NULL,
    updated_ms INTEGER NOT NULL,
    origin_device_id TEXT NOT NULL
);
";

/// D1-5 (Q-D1-51): the two memory tables share one
/// shape. `scope_json` is the canonical scope triple,
/// `source_json` the provenance record; `deleted` is
/// the tombstone (text stays on disk).
const SCHEMA_V9: &str = "
CREATE TABLE IF NOT EXISTS project_memories (
    memory_id TEXT PRIMARY KEY,
    layer TEXT NOT NULL,
    scope_json TEXT NOT NULL,
    content TEXT NOT NULL,
    source_json TEXT NOT NULL,
    created_ms INTEGER NOT NULL,
    updated_ms INTEGER NOT NULL,
    deleted INTEGER NOT NULL,
    origin_device_id TEXT NOT NULL,
    schema_version INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS user_memories (
    memory_id TEXT PRIMARY KEY,
    layer TEXT NOT NULL,
    scope_json TEXT NOT NULL,
    content TEXT NOT NULL,
    source_json TEXT NOT NULL,
    created_ms INTEGER NOT NULL,
    updated_ms INTEGER NOT NULL,
    deleted INTEGER NOT NULL,
    origin_device_id TEXT NOT NULL,
    schema_version INTEGER NOT NULL
);
";

/// D1-6a (Q-D1-64): one table, the mail sync fact
/// record. `message_id` is the local stable id
/// (`mail-N`, assigned in first-seen scan order);
/// `(source_id, native_id)` is the dedupe key and the
/// rebuild remap key — a re-sync after a rebuild
/// reassigns the same local ids because the scan order
/// is deterministic. `body_hash` is a SHA-256 hex of
/// the body text; the body itself is never stored
/// (plan §7 item 5: body_hash only, full text needs a
/// separate approval). `subject`/`sender` live in this
/// user-local table but never enter the event log (the
/// `mail.synced` payload carries only lengths and
/// hashes — see `redact_event_payload`).
const SCHEMA_V10: &str = "
CREATE TABLE IF NOT EXISTS mail_messages (
    message_id TEXT PRIMARY KEY,
    source_id TEXT NOT NULL,
    native_id TEXT NOT NULL,
    thread_id TEXT NOT NULL,
    subject TEXT NOT NULL,
    sender TEXT NOT NULL,
    date_ms INTEGER NOT NULL,
    body_hash TEXT NOT NULL,
    created_ms INTEGER NOT NULL,
    origin_device_id TEXT NOT NULL,
    deleted INTEGER NOT NULL DEFAULT 0,
    updated_ms INTEGER NOT NULL DEFAULT 0,
    UNIQUE (source_id, native_id)
);
";

/// D1-6b-1 (Q-D1-6b-05/08/23): one table, the mail send
/// fact record. `sent_id` is the local stable id
/// (`sent-N`, a distinct shape from `mail-N`);
/// `idempotency_key` is UNIQUE — the replay backstop
/// (same key + same content replays the original row,
/// same key + different content is a 409). `native_id`
/// is nullable (Mail.app may accept a send whose id the
/// script cannot read back). `body_hash` is a SHA-256
/// hex of the body text; the body itself is never
/// stored. `policy_version` is the current Policy
/// version at write time, for the Mandate audit trail.
const SCHEMA_V11: &str = "
CREATE TABLE IF NOT EXISTS sent_messages (
    sent_id TEXT PRIMARY KEY,
    source_id TEXT NOT NULL,
    native_id TEXT,
    idempotency_key TEXT NOT NULL UNIQUE,
    to_json TEXT NOT NULL,
    subject TEXT NOT NULL,
    body_hash TEXT NOT NULL,
    sent_ms INTEGER NOT NULL,
    effect_id TEXT NOT NULL,
    policy_version TEXT NOT NULL,
    created_ms INTEGER NOT NULL,
    origin_device_id TEXT NOT NULL
);
";

/// D1-6b-4 (Q-D1-6b-16–21): one table, the Notes fact
/// record. `note_id` is the local stable id (`note-N`,
/// a distinct shape from `mail-N` / `sent-N`);
/// `idempotency_key` is UNIQUE on created rows — the
/// create replay backstop (the 6b-2 D-1 precedent: the
/// plan's §3 column list omits it, but the §5 replay
/// rule needs it stored). `effect_id` / `policy_version`
/// are the create Effect and the Policy version at
/// write time (the 6b-1/6b-2 audit trail). The
/// `last_append_*` columns are the append replay state
/// (same key + same (note_id, base, new text) replays
/// 200); sync rows carry empty keys / effect ids.
/// `body_hash` is a SHA-256 hex of the re-read
/// `plaintext`; the body itself is never stored.
const SCHEMA_V13: &str = "
CREATE TABLE IF NOT EXISTS notes (
    note_id TEXT PRIMARY KEY,
    source_id TEXT NOT NULL,
    native_id TEXT NOT NULL,
    folder TEXT NOT NULL,
    name TEXT NOT NULL,
    body_hash TEXT NOT NULL,
    idempotency_key TEXT UNIQUE,
    effect_id TEXT NOT NULL DEFAULT '',
    policy_version TEXT NOT NULL DEFAULT '',
    created_ms INTEGER NOT NULL,
    updated_ms INTEGER NOT NULL,
    deleted INTEGER NOT NULL DEFAULT 0,
    origin_device_id TEXT NOT NULL,
    last_append_key TEXT,
    last_append_base_hash TEXT,
    last_append_text_hash TEXT,
    UNIQUE (source_id, native_id)
);
";
/// MCL-1 v14 step: `imessage_threads` fact table
/// (threads-only). `thread_id` is the local `thread-N`
/// id; `native_id` is the chat's AppleScript id;
/// `service` stores the account's service type verbatim
/// ("iMessage" / "SMS" / "RCS"); `participant_hash` is
/// the sha256 of the canonical JSON of the sorted
/// per-handle sha256 hexes (Q-MCL-07) — no handle or
/// name is ever stored. `last_message_ms` /
/// `unread_count` stay NULL under AppleScript sync (no
/// message data source — never fabricated). Typed DDL
/// for every ms/count column (the E2-D batch-2 lesson:
/// untyped backfill columns land as TEXT on old DBs).
/// `(source_id, native_id)` is UNIQUE — the tombstone
/// anti-resurrect key.
const SCHEMA_V14: &str = "
CREATE TABLE IF NOT EXISTS imessage_threads (
    thread_id TEXT PRIMARY KEY,
    source_id TEXT NOT NULL,
    native_id TEXT NOT NULL,
    service TEXT NOT NULL,
    is_group INTEGER NOT NULL DEFAULT 0,
    participant_count INTEGER NOT NULL DEFAULT 0,
    participant_hash TEXT NOT NULL,
    last_message_ms INTEGER,
    unread_count INTEGER,
    created_ms INTEGER NOT NULL,
    updated_ms INTEGER NOT NULL,
    deleted INTEGER NOT NULL DEFAULT 0,
    origin_device_id TEXT NOT NULL,
    UNIQUE (source_id, native_id)
);
";
/// MCL-2 v15 step: `contacts` fact table. `contact_id`
/// is the local `contact-N` id; `native_id` is the
/// card's AppleScript id (a `UUID:ABPerson` string,
/// Q-MCL-10). `display_name` / `organization` /
/// `job_title` and `phones_json` / `emails_json` are
/// PLAINTEXT (Q-MCL-11: display, dial, and send need
/// them); `addresses_hash` is the sha256 of the
/// canonical JSON of the sorted address list, NULL when
/// the card has no addresses; `birthday_hash` is the
/// sha256 of the ISO-8601 date string, NULL when there
/// is no birth date — NULL is the existence flag, and
/// no address / birthday VALUE is ever stored. Typed
/// DDL for every ms column (the E2-D batch-2 lesson:
/// untyped backfill columns land as TEXT on old DBs).
/// `(source_id, native_id)` is UNIQUE — the tombstone
/// anti-resurrect key, and the no-merge key (Q-MCL-12:
/// one person with several cards has several rows).
const SCHEMA_V15: &str = "
CREATE TABLE IF NOT EXISTS contacts (
    contact_id TEXT PRIMARY KEY,
    source_id TEXT NOT NULL,
    native_id TEXT NOT NULL,
    display_name TEXT NOT NULL,
    organization TEXT NOT NULL DEFAULT '',
    job_title TEXT NOT NULL DEFAULT '',
    phones_json TEXT NOT NULL DEFAULT '[]',
    emails_json TEXT NOT NULL DEFAULT '[]',
    addresses_hash TEXT,
    birthday_hash TEXT,
    created_ms INTEGER NOT NULL,
    updated_ms INTEGER NOT NULL,
    deleted INTEGER NOT NULL DEFAULT 0,
    origin_device_id TEXT NOT NULL,
    UNIQUE (source_id, native_id)
);
";
/// MCL-3 v16 step: `device_locations` fact table.
/// `sample_id` is the local `loc-sample-N` id
/// (max-suffix + 1 in the record transaction — COUNT +
/// 1 would reuse ids after a 30-day prune, and rows ARE
/// deleted here, Q-MCL-16). `latitude` / `longitude` /
/// `accuracy_meters` are the raw fix (Q-MCL-17: SQLite
/// stores raw coordinates; events get the grid hash
/// only); `locality_hash` is the sha256 of the 1 km grid
/// cell index, `country_code` the source-reported
/// country (NULL in MCL-3: Core Location alone has no
/// country). Typed DDL for every ms / real column (the
/// E2-D batch-2 lesson: untyped backfill columns land as
/// TEXT on old DBs). NO `deleted` column: deletion is
/// the 30-day rolling prune at record time (Q-MCL-16),
/// not a tombstone.
const SCHEMA_V16: &str = "
CREATE TABLE IF NOT EXISTS device_locations (
    sample_id TEXT PRIMARY KEY,
    source_id TEXT NOT NULL,
    latitude REAL NOT NULL,
    longitude REAL NOT NULL,
    accuracy_meters REAL NOT NULL,
    locality_hash TEXT NOT NULL,
    country_code TEXT,
    recorded_ms INTEGER NOT NULL,
    created_ms INTEGER NOT NULL,
    origin_device_id TEXT NOT NULL
);
";
// 每次 contacts 写入独占一个幂等键；只追加，不从旧列回填。
const SCHEMA_V18: &str = "
CREATE TABLE IF NOT EXISTS contact_idempotency (
    idempotency_key TEXT PRIMARY KEY,
    contact_id TEXT NOT NULL,
    operation TEXT NOT NULL,
    content_digest TEXT NOT NULL,
    effect_id TEXT NOT NULL,
    created_ms INTEGER NOT NULL,
    origin_device_id TEXT NOT NULL
);
";

/// D1-3 C-2 v19 step: `scheduled_imessage_sends`, the
/// scheduled-send body store (Q-C2-01). One row per
/// scheduled `imessage_send` Outbox row, keyed by
/// `outbox_id`: `thread_id` + `body` (plaintext — the
/// delivery execute needs the real text; the body lives
/// NOWHERE else durable after the approval request) +
/// `body_hash` + `idempotency_key` + `approval_id`.
/// The body is NEVER copied into any event payload, any
/// Evidence, or the Outbox row itself (red line 7): the
/// `outbox.*` events serialize the Outbox row, whose
/// `payload_summary_json` carries ids + hashes only.
/// A row is deleted when its Outbox row is delivered
/// (`sent`); it is RETAINED on failure so a manual
/// requeue can redeliver (delete-on-sent /
/// retain-on-failed; stale bodies of never-requeued
/// failed rows have no cleanup yet — recorded residual).
const SCHEMA_V19: &str = "
CREATE TABLE IF NOT EXISTS scheduled_imessage_sends (
    outbox_id TEXT PRIMARY KEY,
    thread_id TEXT NOT NULL,
    body TEXT NOT NULL,
    body_hash TEXT NOT NULL,
    idempotency_key TEXT NOT NULL,
    approval_id TEXT NOT NULL,
    created_ms INTEGER NOT NULL
);
";

/// ORC-1 v20 step: `plans`, the Plan first-class
/// object (Q-ORC-03). One row per plan version: the
/// task's current plan is the highest `version` row;
/// supersede flips the old row's `status`, never
/// deletes it (red line 9). `steps_json` /
/// `replan_if_json` are canonical JSON arrays (see
/// `plan_store.rs`); the blueprint body text lives
/// only here — events carry counts + digest only
/// (Q-ORC-04). `execution_id` is NULL at draft time
/// (no Execution exists yet); `planner_model` is the
/// model string of the planning round, a fact record.
const SCHEMA_V20: &str = "
CREATE TABLE IF NOT EXISTS plans (
    plan_id TEXT PRIMARY KEY,
    task_id TEXT NOT NULL,
    execution_id TEXT,
    version INTEGER NOT NULL,
    status TEXT NOT NULL,
    steps_json TEXT NOT NULL,
    replan_if_json TEXT NOT NULL,
    planner_model TEXT NOT NULL,
    digest TEXT NOT NULL,
    created_ms INTEGER NOT NULL,
    updated_ms INTEGER NOT NULL,
    origin_device_id TEXT NOT NULL
);
";

/// ORC-5 v21 step: `swarms` + `swarm_messages`
/// (Q-R5-01/02). `swarms` is the fan-out object itself
/// (one row per `POST /swarm/create`): the task + plan
/// it belongs to, its status word, and the
/// steps-to-runs mapping as canonical JSON
/// (`steps_json`: step_no / worker_id / worktree_id /
/// add_run_id / run_id / approval_id / approval_kind /
/// run_status / effect_id / content_base64 /
/// content_sha256). `swarm_messages` is the message
/// board (Q-ORC-17): `body_hash` only — the board
/// text is NEVER stored (red line 7), and board rows
/// never enter the events table (the board is
/// coordination state, not an audit log). Both tables
/// start empty; rows arrive only from the swarm
/// routes and the sweeper drive. Neither table has a
/// JSONL export (the `plans` precedent — SQLite-only,
/// no `*.jsonl` file).
const SCHEMA_V21: &str = "
CREATE TABLE IF NOT EXISTS swarms (
    swarm_id TEXT PRIMARY KEY,
    task_id TEXT NOT NULL,
    plan_id TEXT NOT NULL,
    status TEXT NOT NULL,
    steps_json TEXT NOT NULL,
    created_ms INTEGER NOT NULL,
    updated_ms INTEGER NOT NULL,
    origin_device_id TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS swarm_messages (
    message_id TEXT PRIMARY KEY,
    swarm_id TEXT NOT NULL,
    sender_worker_id TEXT NOT NULL,
    kind TEXT NOT NULL,
    body_hash TEXT NOT NULL,
    created_ms INTEGER NOT NULL,
    origin_device_id TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_swarm_messages_swarm ON swarm_messages (swarm_id, created_ms);
";

/// AO-1 v22 step: `agent_events` (Q-AO-04). One row
/// per ingested event: the internal source that
/// produced it (`source_kind`), the source's own
/// event id (`source_event_id`, UNIQUE — the dedupe
/// key), a summary + pointer payload
/// (`payload_summary_json`, never raw text, red
/// line 7), and the optional session the event
/// belongs to (`session_id`, NULL when the event is
/// session-less). Status words: `pending` (queued)
/// → `claimed` (a driver owns it) → `done` /
/// `failed` (terminal). `claimed_ms` is set on
/// claim; `delivered_ms` is set only on done (the
/// event left the queue delivered — AO1-J5). The
/// table has no JSONL export (the `plans`
/// precedent — SQLite-only).
const SCHEMA_V22: &str = "
CREATE TABLE IF NOT EXISTS agent_events (
    event_id TEXT PRIMARY KEY,
    seq INTEGER NOT NULL,
    source_kind TEXT NOT NULL,
    source_event_id TEXT NOT NULL UNIQUE,
    payload_summary_json TEXT NOT NULL,
    session_id TEXT,
    status TEXT NOT NULL,
    created_ms INTEGER NOT NULL,
    claimed_ms INTEGER,
    delivered_ms INTEGER
);
CREATE INDEX IF NOT EXISTS idx_agent_events_status ON agent_events (status, created_ms);
CREATE INDEX IF NOT EXISTS idx_agent_events_session ON agent_events (session_id, status);
";

/// AO-2 v23 step: `agent_timers` (Q-AO-07). One row
/// per timer: `kind` is `follow_up` (one-shot —
/// fires once, then `done`) or `schedule`
/// (periodic — fires every
/// `recurrence_json.interval_ms`, `next_fire_ms`
/// advances). `payload_summary_json` is a summary +
/// pointer payload (never raw text, red line 7);
/// `session_id` is copied onto the event the fire
/// writes, so the AO-3 driver knows the session.
/// Status words: `active` (live) → `done` /
/// `cancelled` (terminal). A schedule row stays
/// `active` across fires. `seq` is the
/// `timer-{seq}` id counter (the `agent_events`
/// precedent — `next_seq_for` reads `MAX(seq)`).
/// The table has no JSONL export (the `plans`
/// precedent — SQLite-only).
const SCHEMA_V23: &str = "
CREATE TABLE IF NOT EXISTS agent_timers (
    timer_id TEXT PRIMARY KEY,
    seq INTEGER NOT NULL,
    kind TEXT NOT NULL,
    payload_summary_json TEXT NOT NULL,
    session_id TEXT,
    next_fire_ms INTEGER NOT NULL,
    recurrence_json TEXT,
    status TEXT NOT NULL,
    created_ms INTEGER NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_agent_timers_due ON agent_timers (status, next_fire_ms);
";

/// B2-2 v24 step: the `owner_challenges` fact table.
/// `challenge_id` is the local `challenge-N` id
/// (max-suffix + 1 in the record transaction — the
/// `sent-N` precedent in `mail_send.rs`);
/// `address_hash` is sha256(address) and `code_hash`
/// is sha256(code) — the address and the code
/// themselves are never stored (red line 14).
/// `verified_ms` is nullable, set only by a successful
/// verify (the approved verify response carries it).
/// `status` is one of pending / verified / expired /
/// consumed; only the first three are written by B2-2.
const SCHEMA_V24: &str = "
CREATE TABLE IF NOT EXISTS owner_challenges (
    challenge_id TEXT PRIMARY KEY,
    candidate_id TEXT NOT NULL,
    address_hash TEXT NOT NULL,
    code_hash TEXT NOT NULL,
    status TEXT NOT NULL,
    attempts INTEGER NOT NULL,
    max_attempts INTEGER NOT NULL,
    expires_ms INTEGER NOT NULL,
    verified_ms INTEGER,
    effect_id TEXT NOT NULL,
    policy_version TEXT NOT NULL,
    created_ms INTEGER NOT NULL,
    origin_device_id TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_owner_challenges_candidate ON owner_challenges (candidate_id, status);
";

/// B2-3 v25 step: `mailboxes` fact table.
/// `mailbox_id` is the local `mbox-N` id (max-suffix +
/// 1 in the record transaction — the `sent-N`
/// precedent in `mail_send.rs`). `account_id` stores
/// the candidate id (Q-B2-15 — never a Mail.app
/// account id, which the B2-0 probe proved
/// unreadable). `name` is stored in plaintext
/// (Q-B2-17 (a) — the folder's identity, readable by
/// the list/detail readers). `parent_mailbox_id` is a
/// `mbox-N` or NULL for a top-level folder.
/// `native_id` is always NULL in B2-3 (the B2-0 probe
/// proved it unreadable; the column is kept for a
/// later batch). `idempotency_key` is UNIQUE — the
/// replay backstop (same key + same content replays
/// the original row, same key + different content is
/// a 409). No `deleted` column in B2-3 — B2-4 adds it
/// via PRAGMA backfill (draft §1). Typed DDL for every
/// ms column (the E2-D batch-2 lesson: untyped
/// backfill columns land as TEXT on old DBs).
const SCHEMA_V25: &str = "
CREATE TABLE IF NOT EXISTS mailboxes (
    mailbox_id TEXT PRIMARY KEY,
    source_id TEXT NOT NULL,
    native_id TEXT,
    account_id TEXT NOT NULL,
    name TEXT NOT NULL,
    parent_mailbox_id TEXT,
    idempotency_key TEXT NOT NULL UNIQUE,
    effect_id TEXT NOT NULL,
    policy_version TEXT NOT NULL,
    created_ms INTEGER NOT NULL,
    origin_device_id TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_mailboxes_account ON mailboxes (account_id);
CREATE INDEX IF NOT EXISTS idx_mailboxes_parent ON mailboxes (parent_mailbox_id);
";

/// MCL-4 v17 step: `sent_imessages` fact table.
/// `sent_id` is the local `sent-imsg-N` id
/// (max-suffix + 1 in the record transaction — the
/// `sent-N` precedent in `mail_send.rs`). `thread_id`
/// is the local `thread-N` the message was sent to;
/// `native_id` is the sent message's Messages id when
/// the script can read it back, NULL otherwise (the
/// send script has no read-back: reading the sent
/// message would need message history, which the MCL-0
/// probe falsified — so NULL is the normal case, never
/// fabricated). `body_hash` is the sha256 of the body;
/// the body itself is NEVER stored (red line 7).
/// `idempotency_key` is UNIQUE — the replay backstop
/// (same key + same content replays the original row,
/// same key + different content is a 409). Typed DDL
/// for every ms column (the E2-D batch-2 lesson:
/// untyped backfill columns land as TEXT on old DBs).
const SCHEMA_V17: &str = "
CREATE TABLE IF NOT EXISTS sent_imessages (
    sent_id TEXT PRIMARY KEY,
    source_id TEXT NOT NULL,
    thread_id TEXT NOT NULL,
    native_id TEXT,
    idempotency_key TEXT NOT NULL UNIQUE,
    body_hash TEXT NOT NULL,
    sent_ms INTEGER NOT NULL,
    effect_id TEXT NOT NULL,
    policy_version TEXT NOT NULL,
    created_ms INTEGER NOT NULL,
    origin_device_id TEXT NOT NULL
);
";
/// create fact record. `event_id` is the EventKit
/// identifier itself (the stable system id, so no local
/// number is assigned); `idempotency_key` is UNIQUE —
/// the replay backstop (same key + same content replays
/// the original row, same key + different content is a
/// 409). `title` / `location` are stored; the notes body
/// never is — only `notes_hash`. `policy_version` is the
/// current Policy version at write time, for the Mandate
/// audit trail.
const SCHEMA_V12: &str = "
CREATE TABLE IF NOT EXISTS calendar_events (
    event_id TEXT PRIMARY KEY,
    source_id TEXT NOT NULL,
    calendar_id TEXT NOT NULL,
    title TEXT NOT NULL,
    start_ms INTEGER NOT NULL,
    end_ms INTEGER NOT NULL,
    all_day INTEGER NOT NULL,
    location TEXT,
    notes_hash TEXT NOT NULL,
    idempotency_key TEXT NOT NULL UNIQUE,
    effect_id TEXT NOT NULL,
    policy_version TEXT NOT NULL,
    created_ms INTEGER NOT NULL,
    origin_device_id TEXT NOT NULL
);
";

fn err(e: rusqlite::Error) -> String {
    format!("sqlite: {e}")
}

/// Open (creating parent directories) and migrate a database
/// file. Idempotent: re-opening an already-migrated file is a
/// no-op, and the schema version ends at 4 either way.
pub fn open_db(path: &Path) -> Result<Connection, String> {
    if let Some(parent) = path.parent() {
        if !parent.as_os_str().is_empty() {
            std::fs::create_dir_all(parent).map_err(|e| format!("sqlite: cannot create db dir: {e}"))?;
        }
    }
    let mut conn = Connection::open(path).map_err(err)?;
    conn.execute_batch("PRAGMA journal_mode=WAL; PRAGMA synchronous=FULL;")
        .map_err(err)?;
    apply_migrations(&mut conn)?;
    Ok(conn)
}

pub fn apply_migrations(conn: &mut Connection) -> Result<(), String> {
    let tx = conn.transaction().map_err(err)?;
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

fn set_import_done(tx: &rusqlite::Transaction<'_>) -> Result<(), String> {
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

fn next_seq_for(tx: &rusqlite::Transaction<'_>, table: &str, id_col: &str) -> Result<i64, String> {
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

/// D1-1 Goal row (SQLite only, no JSONL mirror): a Goal is
/// a first-class object a Task can link to (`goal_id`),
/// managed directly like Project — no Effect, no approval.
/// Archive is a status flip, never a delete; the list hides
/// archived rows, detail still reads them.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct GoalRow {
    pub goal_id: String,
    pub title: String,
    pub description: String,
    pub status: String,
    pub created_ms: u64,
    pub updated_ms: u64,
    pub origin_device_id: String,
    pub schema_version: i64,
}

fn goal_from_row(row: &rusqlite::Row<'_>) -> rusqlite::Result<GoalRow> {
    Ok(GoalRow {
        goal_id: row.get(0)?,
        title: row.get(1)?,
        description: row.get(2)?,
        status: row.get(3)?,
        created_ms: row.get::<_, i64>(4)? as u64,
        updated_ms: row.get::<_, i64>(5)? as u64,
        origin_device_id: row.get(6)?,
        schema_version: row.get(7)?,
    })
}

const GOAL_COLS: &str =
    "goal_id, title, description, status, created_ms, updated_ms, origin_device_id, schema_version";

pub fn insert_goal(conn: &mut Connection, row: &GoalRow) -> Result<(), String> {
    conn.execute(
        "INSERT INTO goals (goal_id, title, description, status, created_ms, updated_ms, origin_device_id, schema_version)
         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8)",
        params![
            row.goal_id,
            row.title,
            row.description,
            row.status,
            row.created_ms as i64,
            row.updated_ms as i64,
            row.origin_device_id,
            row.schema_version,
        ],
    )
    .map_err(err)?;
    Ok(())
}

/// Active goals only, insertion order (rowid): the list
/// hides archived rows, same as the Project list.
pub fn list_goals(conn: &Connection) -> Result<Vec<GoalRow>, String> {
    let mut stmt = conn
        .prepare(&format!(
            "SELECT {GOAL_COLS} FROM goals WHERE status = 'active' ORDER BY rowid ASC"
        ))
        .map_err(err)?;
    let rows = stmt
        .query_map([], goal_from_row)
        .map_err(err)?
        .collect::<Result<Vec<_>, _>>()
        .map_err(err)?;
    Ok(rows)
}

/// Detail reads any status: an archived goal is still
/// readable, same as the Project detail.
pub fn get_goal(conn: &Connection, goal_id: &str) -> Result<Option<GoalRow>, String> {
    conn.query_row(
        &format!("SELECT {GOAL_COLS} FROM goals WHERE goal_id = ?1"),
        params![goal_id],
        goal_from_row,
    )
    .optional()
    .map_err(err)
}

/// Archive is a status flip, never a delete. Re-archiving
/// an already-archived goal returns the current row, same
/// as the Project archive. Returns None when the goal does
/// not exist.
pub fn archive_goal(conn: &mut Connection, goal_id: &str) -> Result<Option<GoalRow>, String> {
    let now = now_ms() as i64;
    let changed = conn
        .execute(
            "UPDATE goals SET status = 'archived', updated_ms = ?1 WHERE goal_id = ?2 AND status = 'active'",
            params![now, goal_id],
        )
        .map_err(err)?;
    if changed == 0 {
        return get_goal(conn, goal_id);
    }
    get_goal(conn, goal_id)
}

/// Next goal number (max `goal-N` suffix + 1, else 1),
/// for seeding the in-memory `next_goal_id` counter on
/// restart — same shape as `next_numbers`.
pub fn next_goal_number(conn: &Connection) -> Result<u64, String> {
    let mut stmt = conn
        .prepare("SELECT goal_id FROM goals")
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
}

// --- D1-2: Policy versions + Mandates ---

// --- D1-4: Source Registry ---
//
// One row per source instance (plan §5, Q-D1-41): a
// connector account, a device backend, a mail source, a
// file root — never a capability group. Registration and
// disconnect both commit the row write and its event in
// one transaction (D1-3's policy/mandate pattern), so the
// fold (last event per aggregate == table row) can cover
// this domain. The only fold exception is the `cursor`
// field (see fold_matches_tables): it is a consumption
// high-water mark that advances with `file.changed`
// events, not a registration fact.

/// One row of `sources`.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct SourceRow {
    pub source_id: String,
    pub kind: String,
    pub display_name: String,
    pub config_json: String,
    pub scope: String,
    pub health: String,
    pub cursor: String,
    pub dedup_key: String,
    pub status: String,
    pub created_ms: i64,
    pub updated_ms: i64,
    pub origin_device_id: String,
}

const SOURCE_COLS: &str =
    "source_id, kind, display_name, config_json, scope, health, cursor, dedup_key, status, created_ms, updated_ms, origin_device_id";

fn source_from_row(row: &rusqlite::Row<'_>) -> rusqlite::Result<SourceRow> {
    Ok(SourceRow {
        source_id: row.get(0)?,
        kind: row.get(1)?,
        display_name: row.get(2)?,
        config_json: row.get(3)?,
        scope: row.get(4)?,
        health: row.get(5)?,
        cursor: row.get(6)?,
        dedup_key: row.get(7)?,
        status: row.get(8)?,
        created_ms: row.get(9)?,
        updated_ms: row.get(10)?,
        origin_device_id: row.get(11)?,
    })
}

/// Register a source row, first-write-wins: when a row
/// with the same `source_id` already exists it is
/// returned untouched (no rewrite, no second event) and
/// `inserted` is false. A fresh insert and its
/// `source.registered` event commit in one transaction;
/// the payload is the post-state row serialization, same
/// shape as the policy/mandate events.
pub fn register_source_tx(
    tx: &rusqlite::Transaction<'_>,
    row: &SourceRow,
    origin_device_id: &str,
) -> Result<(SourceRow, bool), String> {
    let changed = tx
        .execute(
            "INSERT OR IGNORE INTO sources (source_id, kind, display_name, config_json, scope, health, cursor, dedup_key, status, created_ms, updated_ms, origin_device_id)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12)",
            params![
                row.source_id,
                row.kind,
                row.display_name,
                row.config_json,
                row.scope,
                row.health,
                row.cursor,
                row.dedup_key,
                row.status,
                row.created_ms,
                row.updated_ms,
                row.origin_device_id,
            ],
        )
        .map_err(err)?;
    if changed == 0 {
        let existing: SourceRow = tx
            .query_row(
                &format!("SELECT {SOURCE_COLS} FROM sources WHERE source_id = ?1"),
                params![row.source_id],
                source_from_row,
            )
            .map_err(err)?;
        return Ok((existing, false));
    }
    let payload = serde_json::to_string(row).map_err(|e| e.to_string())?;
    append_event(
        tx,
        "source",
        &row.source_id,
        "source.registered",
        &payload,
        origin_device_id,
        row.created_ms,
        1,
    )?;
    Ok((row.clone(), true))
}

/// All source rows, insertion order (rowid): the list
/// shows every status — a disconnected source is still
/// registered and readable, same as an archived goal's
/// detail (unlike the goals list, which hides archived
/// rows, disconnect is a live-state flag, not an archive).
pub fn list_sources(conn: &Connection) -> Result<Vec<SourceRow>, String> {
    let mut stmt = conn
        .prepare(&format!("SELECT {SOURCE_COLS} FROM sources ORDER BY rowid ASC"))
        .map_err(err)?;
    let rows = stmt
        .query_map([], source_from_row)
        .map_err(err)?
        .collect::<Result<Vec<_>, _>>()
        .map_err(err)?;
    Ok(rows)
}

pub fn get_source(conn: &Connection, source_id: &str) -> Result<Option<SourceRow>, String> {
    conn.query_row(
        &format!("SELECT {SOURCE_COLS} FROM sources WHERE source_id = ?1"),
        params![source_id],
        source_from_row,
    )
    .optional()
    .map_err(err)
}

/// Flip one source row's status and record the matching
/// event in the same transaction. Re-flipping to the
/// status the row already has is a 200 no-op (same as the
/// goal re-archive): no rewrite, no second event.
/// Disconnect is a flag flip only — the source's live
/// state stops updating, its history Effect/Inbox rows
/// are untouched, and nothing is deleted (Q-D1-42).
/// Reconnect is the reverse flip; it reuses the
/// `source.registered` event type (the plan names no
/// separate reconnect event) so the fold invariant —
/// last event payload == table row — still holds.
fn set_source_status_tx(
    tx: &rusqlite::Transaction<'_>,
    source_id: &str,
    status: &str,
    event_type: &str,
    origin_device_id: &str,
) -> Result<Option<SourceRow>, String> {
    let current: Option<SourceRow> = tx
        .query_row(
            &format!("SELECT {SOURCE_COLS} FROM sources WHERE source_id = ?1"),
            params![source_id],
            source_from_row,
        )
        .optional()
        .map_err(err)?;
    let Some(row) = current else {
        return Ok(None);
    };
    if row.status == status {
        return Ok(Some(row));
    }
    let now = now_ms() as i64;
    tx.execute(
        "UPDATE sources SET status = ?1, updated_ms = ?2 WHERE source_id = ?3",
        params![status, now, source_id],
    )
    .map_err(err)?;
    let updated: SourceRow = tx
        .query_row(
            &format!("SELECT {SOURCE_COLS} FROM sources WHERE source_id = ?1"),
            params![source_id],
            source_from_row,
        )
        .map_err(err)?;
    let payload = serde_json::to_string(&updated).map_err(|e| e.to_string())?;
    append_event(
        tx,
        "source",
        &updated.source_id,
        event_type,
        &payload,
        origin_device_id,
        now,
        1,
    )?;
    Ok(Some(updated))
}

pub fn disconnect_source(
    conn: &mut Connection,
    source_id: &str,
    origin_device_id: &str,
) -> Result<Option<SourceRow>, String> {
    let tx = conn.transaction().map_err(err)?;
    let row = set_source_status_tx(&tx, source_id, "disconnected", "source.disconnected", origin_device_id)?;
    if row.is_some() {
        // D1-5 (Q-D1-54): source-cleanup cascade — the
        // tombstones and their `memory.deleted` events
        // commit in the same transaction as the flag
        // flip. Idempotent: a re-disconnect finds no
        // live memory naming this source, so it writes
        // nothing. Memories of other sources are
        // untouched, and nothing goes into Inbox.
        crate::memory_store::tombstone_memories_for_source_tx(&tx, source_id, origin_device_id)?;
    }
    tx.commit().map_err(err)?;
    Ok(row)
}

pub fn reconnect_source(
    conn: &mut Connection,
    source_id: &str,
    origin_device_id: &str,
) -> Result<Option<SourceRow>, String> {
    let tx = conn.transaction().map_err(err)?;
    let row = set_source_status_tx(&tx, source_id, "active", "source.registered", origin_device_id)?;
    tx.commit().map_err(err)?;
    Ok(row)
}

/// Advance a source row's `cursor` only when the value
/// actually changes (a no-op write would move
/// `updated_ms` without a matching event and break the
/// fold). The update deliberately leaves `updated_ms`
/// alone: the cursor is a consumption high-water mark,
/// not registration state, and the change itself is
/// timestamped by the `file.changed` events — so the
/// fold (which excludes only `cursor`) still holds.
pub fn update_source_cursor_tx(
    tx: &rusqlite::Transaction<'_>,
    source_id: &str,
    cursor: &str,
) -> Result<bool, String> {
    let changed = tx
        .execute(
            "UPDATE sources SET cursor = ?1 WHERE source_id = ?2 AND cursor != ?1",
            params![cursor, source_id],
        )
        .map_err(err)?;
    Ok(changed > 0)
}

pub fn update_source_cursor(
    conn: &mut Connection,
    source_id: &str,
    cursor: &str,
) -> Result<bool, String> {
    let tx = conn.transaction().map_err(err)?;
    let changed = update_source_cursor_tx(&tx, source_id, cursor)?;
    tx.commit().map_err(err)?;
    Ok(changed)
}

/// Record one `file.changed` event per changed file path
/// (Q-D1-44): payload is canonical JSON
/// `{path_hash, old_cursor, new_cursor}` — a path hash
/// and the cursor transition only, never file content
/// (red line 7). In the same transaction, the file source
/// row's cursor advances to `new_cursor` and the
/// `files-watcher` event_cursors row advances to the
/// highest event id written, so a restart neither replays
/// consumed changes nor loses the cursor. No changes
/// means no writes at all. Returns the event ids written.
/// NS-4 (Q-NS-13, settled): one observation writes at
/// most `MAX_FILE_CHANGED_PER_TICK` path events; when
/// the change set is larger, the first 500 path events
/// are written plus one `file.changed_overflow`
/// aggregate event (payload `{overflow_count,
/// old_cursor, new_cursor}` — no paths listed), and
/// the cursor still advances to `new_cursor` in the
/// same transaction, so the excess changes are never
/// re-reported by a later observation. The overflow
/// event is filed under the source itself —
/// aggregate ("file", "files-root") — because it has
/// no single path, and its id counts toward the
/// `files-watcher` advance. The cap bounds one
/// observation's output; it is not a per-path dedup —
/// the same path changing in consecutive observations
/// still writes one event per observation (no
/// debounce, §5.2). `file.changed` and
/// `file.changed_overflow` events are kept permanently
/// — no trimming, no retention job (Q-NS-15).
/// 500 is a local definition, kept after measurement
/// (see the NS-4 commit message): a capped tick costs
/// ~100–170 ms even on a 5,000-file tree, while an
/// uncapped one grows linearly with the change set.
pub const MAX_FILE_CHANGED_PER_TICK: usize = 500;

pub fn record_file_changes(
    conn: &mut Connection,
    source_id: &str,
    path_hashes: &[String],
    old_cursor: &str,
    new_cursor: &str,
    origin_device_id: &str,
) -> Result<Vec<i64>, String> {
    if path_hashes.is_empty() {
        return Ok(Vec::new());
    }
    let tx = conn.transaction().map_err(err)?;
    let now = now_ms() as i64;
    let mut ids: Vec<i64> = Vec::new();
    let overflow = path_hashes.len().saturating_sub(MAX_FILE_CHANGED_PER_TICK);
    for path_hash in path_hashes.iter().take(MAX_FILE_CHANGED_PER_TICK) {
        let payload = canonical_json(&serde_json::json!({
            "path_hash": path_hash,
            "old_cursor": old_cursor,
            "new_cursor": new_cursor,
        }));
        let id = append_event(
            &tx,
            "file",
            path_hash,
            "file.changed",
            &payload,
            origin_device_id,
            now,
            1,
        )?;
        ids.push(id);
    }
    if overflow > 0 {
        let payload = canonical_json(&serde_json::json!({
            "overflow_count": overflow,
            "old_cursor": old_cursor,
            "new_cursor": new_cursor,
        }));
        let id = append_event(
            &tx,
            "file",
            "files-root",
            "file.changed_overflow",
            &payload,
            origin_device_id,
            now,
            1,
        )?;
        ids.push(id);
    }
    let max_id = *ids.iter().max().unwrap_or(&0);
    update_source_cursor_tx(&tx, source_id, new_cursor)?;
    tx.execute(
        "INSERT INTO event_cursors (consumer_name, last_event_id, updated_ms, origin_device_id)
         VALUES ('files-watcher', ?1, ?2, ?3)
         ON CONFLICT(consumer_name) DO UPDATE SET last_event_id = excluded.last_event_id, updated_ms = excluded.updated_ms, origin_device_id = excluded.origin_device_id",
        params![max_id, now, origin_device_id],
    )
    .map_err(err)?;
    tx.commit().map_err(err)?;
    Ok(ids)
}

// --- D1-2: Policy versions + Mandates ---
//
// A Policy version is one immutable document snapshot:
// the five-component policy document as canonical JSON,
// its sha256 digest, and the previous version it
// supersedes. Versions are insert-only (old versions are
// never deleted or rewritten); the current version is
// simply the highest `version`.

/// One row of `policy_versions`.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct PolicyVersionRow {
    pub version_id: String,
    pub version: i64,
    pub document_json: String,
    pub digest: String,
    pub supersedes: Option<String>,
    pub created_ms: i64,
    pub origin_device_id: String,
}

const POLICY_VERSION_COLS: &str =
    "version_id, version, document_json, digest, supersedes, created_ms, origin_device_id";

fn policy_version_from_row(row: &rusqlite::Row<'_>) -> rusqlite::Result<PolicyVersionRow> {
    Ok(PolicyVersionRow {
        version_id: row.get(0)?,
        version: row.get(1)?,
        document_json: row.get(2)?,
        digest: row.get(3)?,
        supersedes: row.get(4)?,
        created_ms: row.get(5)?,
        origin_device_id: row.get(6)?,
    })
}

/// Insert the next Policy version: `version = MAX+1`,
/// `version_id = "policy-v{version}"`, `supersedes` = the
/// previous version's id (None for v1). The caller owns
/// the document (canonical JSON) and its digest.
///
/// D1-3 (Q-D1-34): the insert and its `policy_version.created`
/// event commit in one transaction, so the fold (last event
/// per aggregate == table row) can cover this domain. The
/// payload is the post-state row serialization, same shape
/// as the execution/effect/approval events.
pub fn insert_policy_version(
    conn: &mut Connection,
    document_json: &str,
    digest: &str,
    created_ms: u64,
    origin_device_id: &str,
) -> Result<PolicyVersionRow, String> {
    let tx = conn.transaction().map_err(err)?;
    let prev: Option<(String, i64)> = tx
        .query_row(
            "SELECT version_id, version FROM policy_versions ORDER BY version DESC LIMIT 1",
            [],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .optional()
        .map_err(err)?;
    let version = prev.as_ref().map(|(_, v)| v + 1).unwrap_or(1);
    let row = PolicyVersionRow {
        version_id: format!("policy-v{version}"),
        version,
        document_json: document_json.to_string(),
        digest: digest.to_string(),
        supersedes: prev.map(|(id, _)| id),
        created_ms: created_ms as i64,
        origin_device_id: origin_device_id.to_string(),
    };
    tx.execute(
        "INSERT INTO policy_versions (version_id, version, document_json, digest, supersedes, created_ms, origin_device_id)
         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)",
        params![
            row.version_id,
            row.version,
            row.document_json,
            row.digest,
            row.supersedes,
            row.created_ms,
            row.origin_device_id,
        ],
    )
    .map_err(err)?;
    let payload = serde_json::to_string(&row).map_err(|e| e.to_string())?;
    append_event(
        &tx,
        "policy_version",
        &row.version_id,
        "policy_version.created",
        &payload,
        &row.origin_device_id,
        row.created_ms,
        1,
    )?;
    tx.commit().map_err(err)?;
    Ok(row)
}

/// All versions, oldest first.
pub fn list_policy_versions(conn: &Connection) -> Result<Vec<PolicyVersionRow>, String> {
    let mut stmt = conn
        .prepare(&format!(
            "SELECT {POLICY_VERSION_COLS} FROM policy_versions ORDER BY version ASC"
        ))
        .map_err(err)?;
    let rows = stmt
        .query_map([], policy_version_from_row)
        .map_err(err)?
        .collect::<Result<Vec<_>, _>>()
        .map_err(err)?;
    Ok(rows)
}

/// The current version (highest `version`), if any.
pub fn latest_policy_version(conn: &Connection) -> Result<Option<PolicyVersionRow>, String> {
    conn.query_row(
        &format!(
            "SELECT {POLICY_VERSION_COLS} FROM policy_versions ORDER BY version DESC LIMIT 1"
        ),
        [],
        policy_version_from_row,
    )
    .optional()
    .map_err(err)
}

/// One row of `mandates`: an authorization snapshot
/// binding a Task (task-level row, `execution_id` NULL)
/// or one Execution to a goal text, an allowed tool set
/// (`allowed_json`, canonical JSON) and the policy
/// version live at its creation. Superseded rows are
/// kept, never deleted.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct MandateRow {
    pub mandate_id: String,
    pub task_id: Option<String>,
    pub execution_id: Option<String>,
    pub goal: String,
    pub allowed_json: String,
    pub policy_version_id: String,
    pub status: String,
    pub created_ms: i64,
    pub origin_device_id: String,
}

const MANDATE_COLS: &str =
    "mandate_id, task_id, execution_id, goal, allowed_json, policy_version_id, status, created_ms, origin_device_id";

fn mandate_from_row(row: &rusqlite::Row<'_>) -> rusqlite::Result<MandateRow> {
    Ok(MandateRow {
        mandate_id: row.get(0)?,
        task_id: row.get(1)?,
        execution_id: row.get(2)?,
        goal: row.get(3)?,
        allowed_json: row.get(4)?,
        policy_version_id: row.get(5)?,
        status: row.get(6)?,
        created_ms: row.get(7)?,
        origin_device_id: row.get(8)?,
    })
}

/// D1-3 (Q-D1-34): the insert and its `mandate.created`
/// event commit in one transaction, so the fold (last event
/// per aggregate == table row) can cover this domain. The
/// payload is the post-state row serialization.
pub fn insert_mandate(conn: &mut Connection, row: &MandateRow) -> Result<(), String> {
    let tx = conn.transaction().map_err(err)?;
    tx.execute(
        "INSERT INTO mandates (mandate_id, task_id, execution_id, goal, allowed_json, policy_version_id, status, created_ms, origin_device_id)
         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9)",
        params![
            row.mandate_id,
            row.task_id,
            row.execution_id,
            row.goal,
            row.allowed_json,
            row.policy_version_id,
            row.status,
            row.created_ms,
            row.origin_device_id,
        ],
    )
    .map_err(err)?;
    let payload = serde_json::to_string(row).map_err(|e| e.to_string())?;
    append_event(
        &tx,
        "mandate",
        &row.mandate_id,
        "mandate.created",
        &payload,
        &row.origin_device_id,
        row.created_ms,
        1,
    )?;
    tx.commit().map_err(err)?;
    Ok(())
}

/// Mandates, oldest first, optionally filtered by task
/// and/or execution (both filters are exact matches).
pub fn list_mandates(
    conn: &Connection,
    task_id: Option<&str>,
    execution_id: Option<&str>,
) -> Result<Vec<MandateRow>, String> {
    let mut sql = format!("SELECT {MANDATE_COLS} FROM mandates");
    let mut clauses: Vec<String> = Vec::new();
    if task_id.is_some() {
        clauses.push("task_id = ?1".to_string());
    }
    if execution_id.is_some() {
        clauses.push(format!("execution_id = ?{}", clauses.len() + 1));
    }
    if !clauses.is_empty() {
        sql.push_str(" WHERE ");
        sql.push_str(&clauses.join(" AND "));
    }
    sql.push_str(" ORDER BY created_ms ASC, mandate_id ASC");
    let mut stmt = conn.prepare(&sql).map_err(err)?;
    let rows = match (task_id, execution_id) {
        (Some(task_id), Some(execution_id)) => {
            stmt.query_map(params![task_id, execution_id], mandate_from_row)
        }
        (Some(task_id), None) => stmt.query_map(params![task_id], mandate_from_row),
        (None, Some(execution_id)) => stmt.query_map(params![execution_id], mandate_from_row),
        (None, None) => stmt.query_map([], mandate_from_row),
    }
    .map_err(err)?
    .collect::<Result<Vec<_>, _>>()
    .map_err(err)?;
    Ok(rows)
}

pub fn get_mandate(conn: &Connection, mandate_id: &str) -> Result<Option<MandateRow>, String> {
    conn.query_row(
        &format!("SELECT {MANDATE_COLS} FROM mandates WHERE mandate_id = ?1"),
        params![mandate_id],
        mandate_from_row,
    )
    .optional()
    .map_err(err)
}

/// The Task's active task-level Mandates (execution_id
/// NULL): at most one in practice, but the query does not
/// assume it — supersede marks all of them.
pub fn list_active_task_mandates(
    conn: &Connection,
    task_id: &str,
) -> Result<Vec<MandateRow>, String> {
    let mut stmt = conn
        .prepare(&format!(
            "SELECT {MANDATE_COLS} FROM mandates WHERE task_id = ?1 AND execution_id IS NULL AND status = 'active' ORDER BY created_ms ASC, mandate_id ASC"
        ))
        .map_err(err)?;
    let rows = stmt
        .query_map(params![task_id], mandate_from_row)
        .map_err(err)?
        .collect::<Result<Vec<_>, _>>()
        .map_err(err)?;
    Ok(rows)
}

/// Supersede a Task's active task-level Mandates (old
/// rows are kept, never deleted). Returns the number of
/// rows superseded.
///
/// D1-3 (Q-D1-34): the status update and one
/// `mandate.superseded` event per superseded row (payload
/// = post-state row serialization) commit in one
/// transaction, so the fold's last-event-per-aggregate rule
/// still reproduces the table exactly.
pub fn supersede_mandates_for_task(conn: &mut Connection, task_id: &str) -> Result<usize, String> {
    let tx = conn.transaction().map_err(err)?;
    let active: Vec<MandateRow> = {
        let mut stmt = tx
            .prepare(&format!(
                "SELECT {MANDATE_COLS} FROM mandates WHERE task_id = ?1 AND execution_id IS NULL AND status = 'active' ORDER BY created_ms ASC, mandate_id ASC"
            ))
            .map_err(err)?;
        let rows = stmt
            .query_map(params![task_id], mandate_from_row)
            .map_err(err)?
            .collect::<Result<Vec<_>, _>>()
            .map_err(err)?;
        rows
    };
    let changed = tx
        .execute(
            "UPDATE mandates SET status = 'superseded' WHERE task_id = ?1 AND execution_id IS NULL AND status = 'active'",
            params![task_id],
        )
        .map_err(err)?;
    for mut row in active {
        row.status = "superseded".to_string();
        let payload = serde_json::to_string(&row).map_err(|e| e.to_string())?;
        append_event(
            &tx,
            "mandate",
            &row.mandate_id,
            "mandate.superseded",
            &payload,
            &row.origin_device_id,
            now_ms() as i64,
            1,
        )?;
    }
    tx.commit().map_err(err)?;
    Ok(changed)
}

/// Next mandate number (max `mandate-<n>` suffix + 1,
/// same shape as `next_goal_number`).
pub fn next_mandate_number(conn: &Connection) -> Result<u64, String> {
    let mut stmt = conn
        .prepare("SELECT mandate_id FROM mandates")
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
}

/// D1-6a (Q-D1-64, §11 red line 7): the privacy red
/// line, mechanized. `append_event` is the single choke
/// point for event-payload writes — every producer in
/// the crate funnels through it — and it calls this
/// helper before inserting.
///
/// Two shapes, by aggregate kind:
///
/// - Row-serialization kinds (`execution`, `effect`,
///   `approval`, `policy_version`, `mandate`, `source`,
///   `memory`, `outbox`, `inbox`, `assignment`): the
///   payload IS the post-state row, and
///   `fold_matches_tables` requires the last event
///   payload to equal the row serialization exactly.
///   These pass through byte-identical — redacting them
///   would break the fold. They are secret-free by
///   construction (no credential, body, or full-content
///   field lives in those rows; memory `content` is
///   user-saved text, not a secret).
///
/// - Every other kind (today `file` and `mail`): the
///   payload must be an object carrying only whitelisted
///   fields — ids, hashes, counts, kinds, flags,
///   timestamps, cursors. Anything else (body text,
///   subjects, senders, secrets, full content) is
///   dropped. A payload that is not a JSON object, or
///   that does not parse at all, fails closed to `"{}"`:
///   an unparseable string must never reach the log,
///   because it could carry anything.
///
/// The whitelist is deliberately narrow: a new event
/// type that needs a field not listed here must add it
/// here (and say why) instead of routing around the
/// helper. `file.changed` passes unchanged in practice
/// — its three fields are all on the list — and so does
/// `file.changed_overflow` (NS-4, same three-field
/// shape with `overflow_count` in place of
/// `path_hash`), and the tests lock both in, so the
/// choke point cannot silently mangle an existing
/// payload.
const ROW_SERIALIZATION_KINDS: &[&str] = &[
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
];

/// Fields a non-row event payload may carry. Ids,
/// hashes, counts, kinds, flags, timestamps, cursors
/// only — never body text, subjects, senders, secrets,
/// or full content.
const REDACTED_PAYLOAD_FIELDS: &[&str] = &[
    "message_id",
    "source_id",
    "native_id",
    "thread_id",
    "contact_id",
    "display_name_hash",
    "organization_hash",
    "phone_count",
    "phone_hash",
    "email_count",
    "email_hash",
    "has_address",
    "has_birthday",
    "body_hash",
    "subject_len",
    "sender_hash",
    "date_ms",
    "created_ms",
    "updated_ms",
    "origin_device_id",
    "schema_version",
    "synced_count",
    "skipped_count",
    "total_count",
    "count",
    // NS-4 `file.changed_overflow` field (each added
    // with its reason, per this helper's own rule):
    // `overflow_count` — how many path events the
    // per-observation cap cut, a count only, like
    // `count`: the overflow is auditable for size
    // without naming any path.
    "overflow_count",
    "cursor",
    "old_cursor",
    "new_cursor",
    "path_hash",
    "execution_id",
    "status",
    "kind",
    "seq",
    // D1-6b-1 `mail.sent` fields (each added with its
    // reason, per this helper's own rule):
    // `sent_id` — the sent message's local id, like
    // `message_id` for synced mail.
    "sent_id",
    // `recipient_count` — how many recipients, a count
    // only, never the addresses themselves.
    "recipient_count",
    // `recipient_hash` — sha256 of the canonical
    // recipient list, like `sender_hash` for synced
    // mail: the set is auditable without naming anyone.
    "recipient_hash",
    // D1-6b-2 `calendar.created` fields (each added with
    // its reason, per this helper's own rule):
    // `event_id` — the created event's EventKit
    // identifier, like `message_id` for synced mail.
    "event_id",
    // `calendar_id` — which calendar the event landed
    // in, an id only, never a calendar name.
    "calendar_id",
    // `title_len` — the title's character count, like
    // `subject_len` for mail: the title is auditable
    // for size without naming the event.
    "title_len",
    // `start_ms` / `end_ms` — the event's epoch
    // milliseconds, timestamps only, like `date_ms`.
    "start_ms",
    "end_ms",
    // `all_day` — the all-day flag, like `status`: a
    // boolean about the event, never its content.
    "all_day",
    // D1-6b-4 `note.*` fields (each added with its
    // reason, per this helper's own rule):
    // `note_id` — the note's local id, like
    // `message_id` for synced mail.
    "note_id",
    // `folder_hash` — sha256 of the folder name, like
    // `sender_hash` for synced mail: the folder is
    // auditable without naming it.
    "folder_hash",
    // `name_len` — the title's character count, like
    // `subject_len` for mail: the title is auditable
    // for size without naming the note.
    "name_len",
    // MCL-1 `imessage.synced` fields (each added with
    // its reason, per this helper's own rule):
    // `service` — the chat account's service type
    // ("iMessage" / "SMS" / "RCS"), a kind only, never
    // a handle or a name.
    "service",
    // `is_group` — the group flag, a boolean about the
    // thread, like `all_day`: no content.
    "is_group",
    // `participant_count` — how many participants, a
    // count only, never the handles themselves.
    "participant_count",
    // `participant_hash` — sha256 of the canonical
    // JSON of the sorted per-handle sha256 hexes, like
    // `recipient_hash` for sent mail: the set is
    // auditable without naming anyone.
    "participant_hash",
    // MCL-3 `location.recorded` fields (each added with
    // its reason, per this helper's own rule):
    // `sample_id` — the recorded sample's local id, like
    // `message_id` for synced mail.
    "sample_id",
    // `grid_hash` — sha256 of the 1 km grid cell center,
    // like `participant_hash`: the blurred position is
    // auditable without naming the fix.
    "grid_hash",
    // `locality_hash` — sha256 of the 1 km grid cell
    // index, a place key, never a coordinate.
    "locality_hash",
    // `accuracy_meters` — the fix's horizontal accuracy
    // in meters, a measurement only, never a position.
    "accuracy_meters",
    // `recorded_ms` — the record time, a timestamp only,
    // like `date_ms`.
    "recorded_ms",
    // MCL-5 `contact.created` / `contact.updated` /
    // `contact.deleted` field (added with its reason,
    // per this helper's own rule):
    // `content_hash` — sha256 of the canonical JSON of
    // the written display name / organization / job
    // title / phones / emails, like `body_hash` for sent
    // mail: the written version is auditable without
    // naming anyone.
    "content_hash",
    // ORC-1 `plan.created` / `plan.superseded` fields
    // (each added with its reason, per this helper's
    // own rule):
    // `plan_id` — the plan's local id, like
    // `message_id` for synced mail.
    "plan_id",
    // `task_id` — which task the plan belongs to, an
    // id only, never the task's content.
    "task_id",
    // `version` — the plan version number, like
    // `schema_version`: a number about the record,
    // never its content.
    "version",
    // `step_count` — how many blueprint steps, a count
    // only, like `recipient_count`: the blueprint is
    // auditable for size without naming any step.
    "step_count",
    // `digest` — sha256 of the canonical plan JSON,
    // like `body_hash` for sent mail: the planned
    // version is auditable without naming any step.
    "digest",
    // AO-1 `agent_event.created` / `agent_event.failed`
    // fields (each added with its reason, per this
    // helper's own rule):
    // `source_kind` — which internal source produced
    // the event ("file.changed" / "timers" / ...), a
    // kind only, never content.
    "source_kind",
    // `source_event_id` — the source's own event id,
    // an id only, like `message_id` for synced mail.
    "source_event_id",
    // B2-2 `owner_challenge.created` /
    // `owner_challenge.verified` fields (each added with
    // its reason, per this helper's own rule):
    // `challenge_id` — the challenge's local id, like
    // `message_id` for synced mail.
    "challenge_id",
    // `candidate_id` — the candidate's product-side
    // alias (`owner-` + 12 hex), an id only, never the
    // address it aliases.
    "candidate_id",
    // `address_hash` — sha256 of the candidate address,
    // like `sender_hash` for synced mail: the address
    // is auditable without naming it.
    "address_hash",
    // B2-3 `mailbox.created` fields (each added with
    // its reason, per this helper's own rule):
    // `mailbox_id` — the folder's local id (`mbox-N`),
    // like `message_id` for synced mail.
    "mailbox_id",
    // `name_hash` — sha256 of the folder name, like
    // `subject_hash` for sent mail: the folder is
    // auditable without naming it.
    "name_hash",
    // `parent_mailbox_id` — the parent folder's local
    // id (`mbox-N`) when nested, an id only, never the
    // parent's name.
    "parent_mailbox_id",
];

pub(crate) fn redact_event_payload(kind: &str, payload_json: &str) -> String {
    if ROW_SERIALIZATION_KINDS.contains(&kind) {
        return payload_json.to_string();
    }
    let Ok(value) = serde_json::from_str::<serde_json::Value>(payload_json) else {
        return "{}".to_string();
    };
    let Some(obj) = value.as_object() else {
        return "{}".to_string();
    };
    let mut kept = serde_json::Map::new();
    for (key, val) in obj {
        if REDACTED_PAYLOAD_FIELDS.contains(&key.as_str()) {
            kept.insert(key.clone(), val.clone());
        }
    }
    canonical_json(&serde_json::Value::Object(kept))
}

// Eight arguments because an event row has eight meaningful
// fields; grouping them into a struct would only move the
// field list, not shrink it, and every producer site already
// passes them in this order.
#[allow(clippy::too_many_arguments)]
pub(crate) fn append_event(
    tx: &rusqlite::Transaction<'_>,
    kind: &str,
    aggregate_id: &str,
    event_type: &str,
    payload_json: &str,
    origin_device_id: &str,
    created_ms: i64,
    schema_version: i64,
) -> Result<i64, String> {
    // D1-6a red line 7: every payload passes the redact
    // choke point before it reaches the log. Row
    // serializations pass through byte-identical (the
    // fold depends on it); anything else is whitelisted
    // down to ids/hashes/counts.
    let payload_json = redact_event_payload(kind, payload_json);
    let seq: i64 = tx
        .query_row(
            "SELECT MAX(seq) FROM events WHERE aggregate_kind = ?1 AND aggregate_id = ?2",
            params![kind, aggregate_id],
            |row| row.get::<_, Option<i64>>(0),
        )
        .map_err(err)?
        .unwrap_or(0)
        + 1;
    tx.execute(
        "INSERT INTO events (aggregate_kind, aggregate_id, seq, event_type, payload_json, created_ms, origin_device_id, schema_version)
         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8)",
        params![kind, aggregate_id, seq, event_type, payload_json, created_ms, origin_device_id, schema_version],
    )
    .map_err(err)?;
    Ok(tx.last_insert_rowid())
}

fn insert_inbox(
    tx: &rusqlite::Transaction<'_>,
    kind: &str,
    execution_id: Option<&str>,
    effect_id: Option<&str>,
    approval_id: Option<&str>,
    source_event_id: &str,
    created_ms: i64,
) -> Result<(), String> {
    let seq = next_seq_for(tx, "inbox", "inbox_id")?;
    // Dedup: one row per triggering event, enforced by the
    // UNIQUE(source_event_id) constraint; INSERT OR IGNORE
    // keeps a re-delivered trigger from duplicating a row.
    tx.execute(
        "INSERT OR IGNORE INTO inbox (seq, inbox_id, kind, execution_id, effect_id, approval_id, source_event_id, created_ms, resolved_ms, resolved_reason)
         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, NULL, NULL)",
        params![seq, format!("inbox-{seq}"), kind, execution_id, effect_id, approval_id, source_event_id, created_ms],
    )
    .map_err(err)?;
    Ok(())
}

fn auto_close_inbox(
    tx: &rusqlite::Transaction<'_>,
    kind: &str,
    id_col: &str,
    id_value: &str,
    resolved_ms: i64,
) -> Result<(), String> {
    tx.execute(
        &format!(
            "UPDATE inbox SET resolved_ms = ?1, resolved_reason = 'auto'
             WHERE kind = ?2 AND {id_col} = ?3 AND resolved_ms IS NULL"
        ),
        params![resolved_ms, kind, id_value],
    )
    .map_err(err)?;
    Ok(())
}

fn upsert_execution_tx(
    tx: &rusqlite::Transaction<'_>,
    record: &ExecutionFileRecord,
    event_type: &str,
    suppress_inbox: bool,
    // ORC-3 (Q-R3-04): the failed step's Effect for the
    // review_required row the needs_review close opens.
    // None keeps the old behaviour (no effect named);
    // only the hand-back path passes one.
    inbox_effect_id: Option<&str>,
) -> Result<(), String> {
    let now = now_ms() as i64;
    let created_ms: Option<i64> = tx
        .query_row(
            "SELECT created_ms FROM executions WHERE execution_id = ?1",
            params![record.execution_id],
            |row| row.get(0),
        )
        .optional()
        .map_err(err)?
        .flatten();
    let created_ms = created_ms.unwrap_or(now);
    let seq = {
        let suffix = id_suffix(&record.execution_id);
        if suffix > 0 {
            suffix
        } else {
            next_seq_for(tx, "executions", "execution_id")?
        }
    };
    tx.execute(
        "INSERT INTO executions (seq, execution_id, task_id, loop_id, session_id, worker_session_id, workspace_snapshot_id, status, origin_device_id, schema_version, created_ms, updated_at_ms, goal_id)
         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13)
         ON CONFLICT(execution_id) DO UPDATE SET
           seq = excluded.seq, task_id = excluded.task_id, loop_id = excluded.loop_id,
           session_id = excluded.session_id, worker_session_id = excluded.worker_session_id,
           workspace_snapshot_id = excluded.workspace_snapshot_id, status = excluded.status,
           origin_device_id = excluded.origin_device_id, schema_version = excluded.schema_version,
           created_ms = excluded.created_ms, updated_at_ms = excluded.updated_at_ms,
           goal_id = excluded.goal_id",
        params![
            seq,
            record.execution_id,
            record.task_id,
            record.loop_id,
            record.session_id,
            record.worker_session_id,
            record.workspace_snapshot_id,
            record.status,
            record.origin_device_id,
            record.schema_version as i64,
            created_ms,
            now,
            record.goal_id,
        ],
    )
    .map_err(err)?;
    let payload = serde_json::to_string(record).map_err(|e| format!("sqlite: cannot encode execution: {e}"))?;
    let event_id = append_event(
        tx,
        "execution",
        &record.execution_id,
        event_type,
        &payload,
        &record.origin_device_id,
        now,
        record.schema_version as i64,
    )?;
    let source = format!("event-{event_id}");
    // E2-A §2.3 + P3-C §5.4: a close suppressed by the caller
    // opens no Inbox row. Only the Worker driver suppresses,
    // for a test run: a test result is a result, not something
    // to review (P3-C locks "no Inbox row" for (test,run)
    // failures), while the Execution still closes to `failed`.
    // A suppressed close also skips the review auto-close:
    // it does nothing to the Inbox at all. Every other
    // failed/needs_review close opens its row; a failed
    // close also auto-closes the review row (R3-J20).
    match record.status.as_str() {
        "needs_review" if !suppress_inbox => insert_inbox(
            tx,
            "review_required",
            Some(&record.execution_id),
            inbox_effect_id,
            None,
            &source,
            now,
        )?,
        "failed" if !suppress_inbox => {
            insert_inbox(
                tx,
                "failed",
                Some(&record.execution_id),
                None,
                None,
                &source,
                now,
            )?;
            // R3-J20 (user decision 2026-11-24): a failed
            // close auto-closes this execution's open
            // review_required row — the hand-back is over
            // once the Execution is terminally failed, so
            // the review prompt must not outlive it. This
            // is the same auto-close the running/completed/
            // cancelled arm already does; `failed` was the
            // only leaving-needs_review edge that skipped
            // it. The failed row itself is never
            // auto-closed (ack-only, see ack_inbox).
            auto_close_inbox(tx, "review_required", "execution_id", &record.execution_id, now)?;
        }
        "needs_review" | "failed" => {}
        _ => {
            // A non-review status closes open review rows for
            // this execution; failed rows are never auto-closed
            // (they close only by user ack, see ack_inbox).
            auto_close_inbox(tx, "review_required", "execution_id", &record.execution_id, now)?;
        }
    }
    Ok(())
}

fn upsert_effect_tx(
    tx: &rusqlite::Transaction<'_>,
    record: &EffectFileRecord,
) -> Result<(), String> {
    let now = now_ms() as i64;
    let created_ms: Option<i64> = tx
        .query_row(
            "SELECT created_ms FROM effects WHERE effect_id = ?1",
            params![record.effect_id],
            |row| row.get(0),
        )
        .optional()
        .map_err(err)?
        .flatten();
    let created_ms = created_ms.unwrap_or(now);
    let seq = {
        let suffix = id_suffix(&record.effect_id);
        if suffix > 0 {
            suffix
        } else {
            next_seq_for(tx, "effects", "effect_id")?
        }
    };
    let (recon_result, recon_detail, recon_checked) = match &record.reconciliation {
        Some(r) => (
            Some(r.result.clone()),
            r.detail.clone(),
            Some(r.checked_ms as i64),
        ),
        None => (None, None, None),
    };
    tx.execute(
        "INSERT INTO effects (seq, effect_id, execution_id, capability, operation, scope, input_digest, approval_id, idempotency_key, status, reconciliation_result, reconciliation_detail, reconciliation_checked_ms, detail, origin_device_id, schema_version, created_ms, updated_at_ms)
         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13, ?14, ?15, ?16, ?17, ?18)
         ON CONFLICT(effect_id) DO UPDATE SET
           seq = excluded.seq, execution_id = excluded.execution_id, capability = excluded.capability,
           operation = excluded.operation, scope = excluded.scope, input_digest = excluded.input_digest,
           approval_id = excluded.approval_id, idempotency_key = excluded.idempotency_key,
           status = excluded.status, reconciliation_result = excluded.reconciliation_result,
           reconciliation_detail = excluded.reconciliation_detail,
           reconciliation_checked_ms = excluded.reconciliation_checked_ms, detail = excluded.detail,
           origin_device_id = excluded.origin_device_id, schema_version = excluded.schema_version,
           created_ms = excluded.created_ms, updated_at_ms = excluded.updated_at_ms",
        params![
            seq,
            record.effect_id,
            record.execution_id,
            record.capability,
            record.operation,
            record.scope,
            record.input_digest,
            record.approval_id,
            record.idempotency_key,
            record.status,
            recon_result,
            recon_detail,
            recon_checked,
            record.detail,
            record.origin_device_id,
            record.schema_version as i64,
            created_ms,
            now,
        ],
    )
    .map_err(err)?;
    let payload = serde_json::to_string(record).map_err(|e| format!("sqlite: cannot encode effect: {e}"))?;
    let event_id = append_event(
        tx,
        "effect",
        &record.effect_id,
        "effect.transitioned",
        &payload,
        &record.origin_device_id,
        now,
        record.schema_version as i64,
    )?;
    let source = format!("event-{event_id}");
    match record.status.as_str() {
        // 测试失败是已知结果，不进 Inbox；其他失败仍保留待处理行。
        // D1-3 (Q-D1-34附带项): the same open-row guard as
        // the unknown branch — a second upsert of the same
        // still-failed row (e.g. a re-persist through
        // `persist_effect`) must not open a second `failed`
        // row for the same effect_id. The P3-C §5.4
        // exception is unchanged: (`test`, `run`) Effects
        // never open a `failed` Inbox row.
        "failed" if !(record.capability == "test" && record.operation == "run") => {
            let open: i64 = tx
                .query_row(
                    "SELECT COUNT(*) FROM inbox WHERE kind = 'failed' AND effect_id = ?1 AND resolved_ms IS NULL",
                    params![record.effect_id],
                    |row| row.get(0),
                )
                .map_err(err)?;
            if open == 0 {
                insert_inbox(
                    tx,
                    "failed",
                    record.execution_id.as_deref(),
                    Some(&record.effect_id),
                    None,
                    &source,
                    now,
                )?;
            }
        }
        // E2-A §2.6: the unknown branch used to insert
        // unconditionally, so a second upsert of the same
        // still-unknown row (e.g. a re-persist through
        // `persist_effect`) opened a second
        // `unknown_requires_reconciliation` row for the same
        // effect_id — the dedupe hole behind inbox-59/60/61
        // and inbox-64/65/66. Same open-row guard as the
        // approval branch below: insert only when no open row
        // for this effect_id exists. (The `failed` branch
        // above had the same unconditional shape; D1-3 now
        // guards it too — see the comment there.)
        "unknown" => {
            let open: i64 = tx
                .query_row(
                    "SELECT COUNT(*) FROM inbox WHERE kind = 'unknown_requires_reconciliation' AND effect_id = ?1 AND resolved_ms IS NULL",
                    params![record.effect_id],
                    |row| row.get(0),
                )
                .map_err(err)?;
            if open == 0 {
                insert_inbox(
                    tx,
                    "unknown_requires_reconciliation",
                    record.execution_id.as_deref(),
                    Some(&record.effect_id),
                    None,
                    &source,
                    now,
                )?;
            }
        }
        "reconciled" => {
            auto_close_inbox(
                tx,
                "unknown_requires_reconciliation",
                "effect_id",
                &record.effect_id,
                now,
            )?;
        }
        _ => {}
    }
    Ok(())
}

/// The previous approval row's lifecycle head, for event
/// inference + versioning in `upsert_approval_tx` (a named
/// struct instead of a 6-tuple: clippy `type_complexity`).
struct OldApprovalHead {
    status: String,
    consumed: bool,
    message: Option<String>,
    effect_binding: Option<String>,
    version: Option<i64>,
    supersedes_version: Option<i64>,
}

fn upsert_approval_tx(
    tx: &rusqlite::Transaction<'_>,
    record: &ApprovalFileRecord,
) -> Result<(), String> {
    let now = now_ms() as i64;
    // The event type is inferred from the previous SQLite row,
    // so the server does not need to thread a reason through
    // every persist call site: new row -> requested, consumed
    // flip -> consumed, message change -> edited, status change
    // -> decided, binding-only change -> bound.
    let old: Option<OldApprovalHead> = tx
        .query_row(
            "SELECT status, consumed, message, effect_binding, version, supersedes_version FROM approvals WHERE approval_id = ?1",
            params![record.tool_call_id],
            |row| {
                Ok(OldApprovalHead {
                    status: row.get::<_, String>(0)?,
                    consumed: row.get::<_, i64>(1)? != 0,
                    message: row.get::<_, Option<String>>(2)?,
                    effect_binding: row.get::<_, Option<String>>(3)?,
                    version: row.get::<_, Option<i64>>(4)?,
                    supersedes_version: row.get::<_, Option<i64>>(5)?,
                })
            },
        )
        .optional()
        .map_err(err)?;
    let old_created: Option<i64> = tx
        .query_row(
            "SELECT created_ms FROM approvals WHERE approval_id = ?1",
            params![record.tool_call_id],
            |row| row.get(0),
        )
        .optional()
        .map_err(err)?
        .flatten();
    let created_ms = old_created.unwrap_or(now);
    let event_type = match &old {
        None => "approval.requested",
        Some(head) => {
            if !head.consumed && record.consumed {
                "approval.consumed"
            } else if head.message.as_deref() != record.message.as_deref() {
                "approval.edited"
            } else if head.status != record.status {
                "approval.decided"
            } else if head.effect_binding.as_deref() != record.effect_binding.as_deref() {
                "approval.bound"
            } else {
                "approval.decided"
            }
        }
    };
    // D1-2 (Q-D1-24): versioning. A new row starts at 1.
    // A decided/edited write bumps the version by one and
    // records the superseded version; every other write
    // keeps both (a pre-D1-2 / JSONL-imported row with a
    // NULL version reads as 1). The version rides in the
    // event payload, so the supersede chain is readable
    // from the event log without a second table.
    let old_version = old.as_ref().and_then(|head| head.version);
    let old_supersedes = old.as_ref().and_then(|head| head.supersedes_version);
    let is_versioned_write = event_type == "approval.decided" || event_type == "approval.edited";
    let new_version: i64 = match &old {
        None => 1,
        Some(_) if is_versioned_write => old_version.unwrap_or(1) + 1,
        Some(_) => old_version.unwrap_or(1),
    };
    let new_supersedes: Option<i64> = if is_versioned_write && old.is_some() {
        Some(old_version.unwrap_or(1))
    } else {
        old_supersedes
    };
    let seq = {
        let suffix = id_suffix(&record.tool_call_id);
        if suffix > 0 {
            suffix
        } else {
            next_seq_for(tx, "approvals", "approval_id")?
        }
    };
    let binding_json = match &record.binding {
        Some(b) => Some(serde_json::to_string(b).map_err(|e| format!("sqlite: cannot encode binding: {e}"))?),
        None => None,
    };
    let command_json = match &record.command {
        Some(c) => Some(serde_json::to_string(c).map_err(|e| format!("sqlite: cannot encode command: {e}"))?),
        None => None,
    };
    tx.execute(
        "INSERT INTO approvals (seq, approval_id, tool, status, binding_json, consumed, operation_digest, action_binding, effect_binding, message, command_json, consumed_by_worker_session_id, origin_device_id, schema_version, created_ms, updated_at_ms, version, supersedes_version)
         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13, ?14, ?15, ?16, ?17, ?18)
         ON CONFLICT(approval_id) DO UPDATE SET
           seq = excluded.seq, tool = excluded.tool, status = excluded.status,
           binding_json = excluded.binding_json, consumed = excluded.consumed,
           operation_digest = excluded.operation_digest, action_binding = excluded.action_binding,
           effect_binding = excluded.effect_binding, message = excluded.message,
           command_json = excluded.command_json,
           consumed_by_worker_session_id = excluded.consumed_by_worker_session_id,
           origin_device_id = excluded.origin_device_id, schema_version = excluded.schema_version,
           created_ms = excluded.created_ms, updated_at_ms = excluded.updated_at_ms,
           version = excluded.version, supersedes_version = excluded.supersedes_version",
        params![
            seq,
            record.tool_call_id,
            record.tool,
            record.status,
            binding_json,
            if record.consumed { 1 } else { 0 },
            record.operation_digest,
            record.action_binding,
            record.effect_binding,
            record.message,
            command_json,
            record.consumed_by_worker_session_id,
            // Approvals predate the P0-A origin field in the
            // file record; new server rows carry "unknown" here
            // only when the caller did not stamp one. The file
            // record has no origin column, so "unknown" is the
            // honest value for rows imported through this path.
            "unknown",
            1i64,
            created_ms,
            now,
            new_version,
            new_supersedes,
        ],
    )
    .map_err(err)?;
    // The payload is the stored row: the record with the
    // computed version fields set, so the folded event log
    // reproduces the table exactly (see fold_matches_tables).
    let mut payload_record = record.clone();
    payload_record.version = Some(new_version as u64);
    payload_record.supersedes_version = new_supersedes.map(|v| v as u64);
    let payload = serde_json::to_string(&payload_record).map_err(|e| format!("sqlite: cannot encode approval: {e}"))?;
    let event_id = append_event(
        tx,
        "approval",
        &record.tool_call_id,
        event_type,
        &payload,
        "unknown",
        now,
        1,
    )?;
    let source = format!("event-{event_id}");
    // A pending, Effect-bound approval needs an approval_required
    // row. The binding often lands after the request (the
    // request handler plans the Effect, then binds it), so the
    // trigger is "pending + bound + no open row", not "new row":
    // a second bind write must not duplicate the row.
    if record.status == "pending" && record.effect_binding.is_some() {
        let open: i64 = tx
            .query_row(
                "SELECT COUNT(*) FROM inbox WHERE kind = 'approval_required' AND approval_id = ?1 AND resolved_ms IS NULL",
                params![record.tool_call_id],
                |row| row.get(0),
            )
            .map_err(err)?;
        if open == 0 {
            insert_inbox(
                tx,
                "approval_required",
                None,
                None,
                Some(&record.tool_call_id),
                &source,
                now,
            )?;
        }
    }
    if record.status != "pending" || record.consumed {
        auto_close_inbox(
            tx,
            "approval_required",
            "approval_id",
            &record.tool_call_id,
            now,
        )?;
    }
    Ok(())
}

/// ORC-3 (Q-R3-07): supersede one unconsumed approval
/// in the re-plan transaction — a no-decision version
/// write (`version` +1, `supersedes_version` = the
/// superseded version, status word unchanged) plus
/// one `approval.superseded` event. The payload is
/// the FULL updated row serialization, exactly like
/// every other approval event: `fold_matches_tables`
/// requires the last approval event per id to equal
/// the row, so a three-key payload would break the
/// fold (R3-J14). The approval row carries no body
/// text, so the full-row payload keeps the Q-R3-12
/// substance (no blueprint / model / file content in
/// events). A missing or already-consumed approval is
/// a no-op (Ok(false)), never an error: the re-plan
/// must not fail on an approval that is already
/// spent. An open `approval_required` row for the
/// approval is auto-closed — a superseded approval
/// can no longer be acted on (R3-J15).
pub fn supersede_approval_tx(
    tx: &rusqlite::Transaction<'_>,
    approval_id: &str,
) -> Result<bool, String> {
    let old: Option<ApprovalFileRecord> = tx
        .query_row(
            "SELECT seq, approval_id, tool, status, binding_json, consumed, operation_digest, action_binding, effect_binding, message, command_json, consumed_by_worker_session_id, version, supersedes_version FROM approvals WHERE approval_id = ?1",
            params![approval_id],
            approval_from_row,
        )
        .optional()
        .map_err(err)?;
    let Some(old) = old else {
        return Ok(false);
    };
    if old.consumed {
        return Ok(false);
    }
    let old_version = old.version.unwrap_or(1) as i64;
    let new_version = old_version + 1;
    let now = now_ms() as i64;
    tx.execute(
        "UPDATE approvals SET version = ?1, supersedes_version = ?2, updated_at_ms = ?3 WHERE approval_id = ?4",
        params![new_version, old_version, now, approval_id],
    )
    .map_err(err)?;
    let mut payload_record = old.clone();
    payload_record.version = Some(new_version as u64);
    payload_record.supersedes_version = Some(old_version as u64);
    let payload = serde_json::to_string(&payload_record)
        .map_err(|e| format!("sqlite: cannot encode approval: {e}"))?;
    append_event(
        tx,
        "approval",
        approval_id,
        "approval.superseded",
        &payload,
        "unknown",
        now,
        1,
    )?;
    auto_close_inbox(tx, "approval_required", "approval_id", approval_id, now)?;
    Ok(true)
}

/// One transaction: upsert one execution row + its event (+
/// derived Inbox rows). Callers hold the `Mutex<Connection>`.
pub fn upsert_execution(conn: &mut Connection, record: &ExecutionFileRecord) -> Result<(), String> {
    let tx = conn.transaction().map_err(err)?;
    upsert_execution_tx(&tx, record, "execution.created", false, None)?;
    tx.commit().map_err(err)?;
    Ok(())
}

pub fn upsert_effect(conn: &mut Connection, record: &EffectFileRecord) -> Result<(), String> {
    let tx = conn.transaction().map_err(err)?;
    upsert_effect_tx(&tx, record)?;
    tx.commit().map_err(err)?;
    Ok(())
}

pub fn upsert_approval(conn: &mut Connection, record: &ApprovalFileRecord) -> Result<(), String> {
    let tx = conn.transaction().map_err(err)?;
    upsert_approval_tx(&tx, record)?;
    tx.commit().map_err(err)?;
    Ok(())
}

// --- Reads (migrated domains) ---

pub fn list_executions(conn: &Connection) -> Result<Vec<ExecutionFileRecord>, String> {
    let mut stmt = conn
        .prepare("SELECT execution_id, task_id, loop_id, session_id, worker_session_id, workspace_snapshot_id, status, origin_device_id, schema_version, goal_id FROM executions ORDER BY seq ASC, execution_id ASC")
        .map_err(err)?;
    let rows = stmt
        .query_map([], |row| {
            Ok(ExecutionFileRecord {
                execution_id: row.get(0)?,
                task_id: row.get(1)?,
                loop_id: row.get(2)?,
                session_id: row.get(3)?,
                worker_session_id: row.get(4)?,
                workspace_snapshot_id: row.get(5)?,
                status: row.get(6)?,
                origin_device_id: row.get(7)?,
                schema_version: row.get::<_, i64>(8)? as u64,
                goal_id: row.get(9)?,
            })
        })
        .map_err(err)?
        .collect::<Result<Vec<_>, _>>()
        .map_err(err)?;
    Ok(rows)
}

pub fn list_effects(conn: &Connection) -> Result<Vec<EffectFileRecord>, String> {
    let mut stmt = conn
        .prepare("SELECT effect_id, execution_id, capability, operation, scope, input_digest, approval_id, idempotency_key, status, reconciliation_result, reconciliation_detail, reconciliation_checked_ms, detail, origin_device_id, schema_version FROM effects ORDER BY seq ASC, effect_id ASC")
        .map_err(err)?;
    let rows = stmt
        .query_map([], |row| {
            let (recon_result, recon_detail, recon_checked): (Option<String>, Option<String>, Option<i64>) =
                (row.get(9)?, row.get(10)?, row.get(11)?);
            let reconciliation = match (recon_result, recon_checked) {
                (Some(result), Some(checked_ms)) => Some(crate::effect_store::Reconciliation {
                    result,
                    checked_ms: checked_ms as u64,
                    detail: recon_detail,
                }),
                (Some(result), None) => Some(crate::effect_store::Reconciliation {
                    result,
                    checked_ms: 0,
                    detail: recon_detail,
                }),
                _ => None,
            };
            Ok(EffectFileRecord {
                effect_id: row.get(0)?,
                execution_id: row.get(1)?,
                capability: row.get(2)?,
                operation: row.get(3)?,
                scope: row.get(4)?,
                input_digest: row.get(5)?,
                approval_id: row.get(6)?,
                idempotency_key: row.get(7)?,
                status: row.get(8)?,
                reconciliation,
                detail: row.get(12)?,
                origin_device_id: row.get(13)?,
                schema_version: row.get::<_, i64>(14)? as u64,
            })
        })
        .map_err(err)?
        .collect::<Result<Vec<_>, _>>()
        .map_err(err)?;
    Ok(rows)
}

fn approval_from_row(row: &rusqlite::Row<'_>) -> rusqlite::Result<ApprovalFileRecord> {
    let binding_json: Option<String> = row.get(4)?;
    let binding = match binding_json {
        Some(json) => Some(serde_json::from_str(&json).map_err(|_| rusqlite::Error::InvalidQuery)?),
        None => None,
    };
    let command_json: Option<String> = row.get(10)?;
    let command = match command_json {
        Some(json) => Some(serde_json::from_str(&json).map_err(|_| rusqlite::Error::InvalidQuery)?),
        None => None,
    };
    Ok(ApprovalFileRecord {
        tool_call_id: row.get(1)?,
        tool: row.get(2)?,
        status: row.get(3)?,
        binding,
        consumed: row.get::<_, i64>(5)? != 0,
        operation_digest: row.get(6)?,
        action_binding: row.get(7)?,
        effect_binding: row.get(8)?,
        message: row.get(9)?,
        command,
        consumed_by_worker_session_id: row.get(11)?,
        version: row.get::<_, Option<i64>>(12)?.map(|v| v as u64),
        supersedes_version: row.get::<_, Option<i64>>(13)?.map(|v| v as u64),
    })
}

pub fn list_approvals(conn: &Connection) -> Result<Vec<ApprovalFileRecord>, String> {
    let mut stmt = conn
        .prepare("SELECT seq, approval_id, tool, status, binding_json, consumed, operation_digest, action_binding, effect_binding, message, command_json, consumed_by_worker_session_id, version, supersedes_version FROM approvals ORDER BY seq ASC, approval_id ASC")
        .map_err(err)?;
    let rows = stmt
        .query_map([], approval_from_row)
        .map_err(err)?
        .collect::<Result<Vec<_>, _>>()
        .map_err(err)?;
    Ok(rows)
}

pub fn get_approval(conn: &Connection, approval_id: &str) -> Result<Option<ApprovalFileRecord>, String> {
    conn.query_row(
        "SELECT seq, approval_id, tool, status, binding_json, consumed, operation_digest, action_binding, effect_binding, message, command_json, consumed_by_worker_session_id, version, supersedes_version FROM approvals WHERE approval_id = ?1",
        params![approval_id],
        approval_from_row,
    )
    .optional()
    .map_err(err)
}

/// Event row (audit shape, not a domain record).
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct EventRow {
    pub id: i64,
    pub aggregate_kind: String,
    pub aggregate_id: String,
    pub seq: i64,
    pub event_type: String,
    pub payload_json: String,
    pub created_ms: i64,
    pub origin_device_id: String,
    pub schema_version: i64,
}

pub fn list_events(conn: &Connection) -> Result<Vec<EventRow>, String> {
    let mut stmt = conn
        .prepare("SELECT id, aggregate_kind, aggregate_id, seq, event_type, payload_json, created_ms, origin_device_id, schema_version FROM events ORDER BY id ASC")
        .map_err(err)?;
    let rows = stmt
        .query_map([], |row| {
            Ok(EventRow {
                id: row.get(0)?,
                aggregate_kind: row.get(1)?,
                aggregate_id: row.get(2)?,
                seq: row.get(3)?,
                event_type: row.get(4)?,
                payload_json: row.get(5)?,
                created_ms: row.get(6)?,
                origin_device_id: row.get(7)?,
                schema_version: row.get(8)?,
            })
        })
        .map_err(err)?
        .collect::<Result<Vec<_>, _>>()
        .map_err(err)?;
    Ok(rows)
}

/// Events for one aggregate, oldest first (the
/// `Source::events` read path).
pub fn list_events_for(
    conn: &Connection,
    aggregate_kind: &str,
    aggregate_id: &str,
) -> Result<Vec<EventRow>, String> {
    let mut stmt = conn
        .prepare("SELECT id, aggregate_kind, aggregate_id, seq, event_type, payload_json, created_ms, origin_device_id, schema_version FROM events WHERE aggregate_kind = ?1 AND aggregate_id = ?2 ORDER BY id ASC")
        .map_err(err)?;
    let rows = stmt
        .query_map(params![aggregate_kind, aggregate_id], |row| {
            Ok(EventRow {
                id: row.get(0)?,
                aggregate_kind: row.get(1)?,
                aggregate_id: row.get(2)?,
                seq: row.get(3)?,
                event_type: row.get(4)?,
                payload_json: row.get(5)?,
                created_ms: row.get(6)?,
                origin_device_id: row.get(7)?,
                schema_version: row.get(8)?,
            })
        })
        .map_err(err)?
        .collect::<Result<Vec<_>, _>>()
        .map_err(err)?;
    Ok(rows)
}

/// Projection equivalence for the migrated domains: folding the
/// event log (last payload per aggregate, in `seq` order) must
/// reproduce the state tables exactly. Inbox / Outbox events
/// are not part of this check (Inbox creation has no event by
/// design; Outbox rows are delivery state, not domain state).
/// D1-3 extends the fold to `policy_versions` and `mandates`
/// (their writers emit `policy_version.created` /
/// `mandate.created` / `mandate.superseded` with the post-state
/// row as payload). D1-4 extends it to `sources` the same
/// way — except the `cursor` field, which is a consumption
/// high-water mark, not registration state: it advances with
/// `file.changed` events (which carry their own old/new
/// cursor and are not source events), so the fold compares
/// source rows with `cursor` excluded on both sides. The
/// durable record of the cursor is the `files-watcher`
/// event_cursors row plus the `file.changed` events
/// themselves. `file.changed_overflow` (NS-4, Q-NS-13)
/// is the same kind of audit-only event, not a source
/// event: it carries the overflow count and its own
/// old/new cursor, and the `files-watcher` advance
/// covers its id too. `event_cursors` cannot be folded
/// the same way — a cursor event per advance would be self-referential
/// (each advance creates a higher-id event, so the cursor
/// could never catch up) — so the check for cursors is a
/// reference invariant instead: every cursor's `last_event_id`
/// is 0 or the id of an event that exists. D1-5 extends the
/// fold to `memory` the same way (one map keyed by
/// `memory_id` across both memory tables — ids are a
/// global sequence, so the key stays unique).
pub fn fold_matches_tables(conn: &Connection) -> Result<bool, String> {
    let events = list_events(conn)?;
    let mut folded_executions: std::collections::HashMap<String, serde_json::Value> =
        std::collections::HashMap::new();
    let mut folded_effects: std::collections::HashMap<String, serde_json::Value> =
        std::collections::HashMap::new();
    let mut folded_approvals: std::collections::HashMap<String, serde_json::Value> =
        std::collections::HashMap::new();
    let mut folded_policy_versions: std::collections::HashMap<String, serde_json::Value> =
        std::collections::HashMap::new();
    let mut folded_mandates: std::collections::HashMap<String, serde_json::Value> =
        std::collections::HashMap::new();
    let mut folded_sources: std::collections::HashMap<String, serde_json::Value> =
        std::collections::HashMap::new();
    let mut folded_memories: std::collections::HashMap<String, serde_json::Value> =
        std::collections::HashMap::new();
    for event in &events {
        let payload: serde_json::Value =
            serde_json::from_str(&event.payload_json).map_err(|e| format!("sqlite: bad event payload: {e}"))?;
        match event.aggregate_kind.as_str() {
            "execution" => {
                folded_executions.insert(event.aggregate_id.clone(), payload);
            }
            "effect" => {
                folded_effects.insert(event.aggregate_id.clone(), payload);
            }
            "approval" => {
                folded_approvals.insert(event.aggregate_id.clone(), payload);
            }
            "policy_version" => {
                folded_policy_versions.insert(event.aggregate_id.clone(), payload);
            }
            "mandate" => {
                folded_mandates.insert(event.aggregate_id.clone(), payload);
            }
            "source" => {
                folded_sources.insert(event.aggregate_id.clone(), payload);
            }
            "memory" => {
                folded_memories.insert(event.aggregate_id.clone(), payload);
            }
            _ => {}
        }
    }
    let table_value = |json: &str| -> Result<serde_json::Value, String> {
        serde_json::from_str(json).map_err(|e| format!("sqlite: bad table encoding: {e}"))
    };
    for row in list_executions(conn)? {
        let key = row.execution_id.clone();
        let expected = table_value(&serde_json::to_string(&row).map_err(|e| e.to_string())?)?;
        if folded_executions.get(&key) != Some(&expected) {
            return Ok(false);
        }
    }
    if folded_executions.len() != list_executions(conn)?.len() {
        return Ok(false);
    }
    for row in list_effects(conn)? {
        let key = row.effect_id.clone();
        let expected = table_value(&serde_json::to_string(&row).map_err(|e| e.to_string())?)?;
        if folded_effects.get(&key) != Some(&expected) {
            return Ok(false);
        }
    }
    if folded_effects.len() != list_effects(conn)?.len() {
        return Ok(false);
    }
    for row in list_approvals(conn)? {
        let key = row.tool_call_id.clone();
        let expected = table_value(&serde_json::to_string(&row).map_err(|e| e.to_string())?)?;
        if folded_approvals.get(&key) != Some(&expected) {
            return Ok(false);
        }
    }
    if folded_approvals.len() != list_approvals(conn)?.len() {
        return Ok(false);
    }
    for row in list_policy_versions(conn)? {
        let key = row.version_id.clone();
        let expected = table_value(&serde_json::to_string(&row).map_err(|e| e.to_string())?)?;
        if folded_policy_versions.get(&key) != Some(&expected) {
            return Ok(false);
        }
    }
    if folded_policy_versions.len() != list_policy_versions(conn)?.len() {
        return Ok(false);
    }
    for row in list_mandates(conn, None, None)? {
        let key = row.mandate_id.clone();
        let expected = table_value(&serde_json::to_string(&row).map_err(|e| e.to_string())?)?;
        if folded_mandates.get(&key) != Some(&expected) {
            return Ok(false);
        }
    }
    if folded_mandates.len() != list_mandates(conn, None, None)?.len() {
        return Ok(false);
    }
    for row in list_sources(conn)? {
        let key = row.source_id.clone();
        let mut expected = table_value(&serde_json::to_string(&row).map_err(|e| e.to_string())?)?;
        // D1-4: the `cursor` is a consumption high-water
        // mark, not registration state — compare with it
        // excluded on both sides (see the fold doc comment).
        if let Some(obj) = expected.as_object_mut() {
            obj.remove("cursor");
        }
        let mut folded = folded_sources.get(&key).cloned().unwrap_or(serde_json::Value::Null);
        if let Some(obj) = folded.as_object_mut() {
            obj.remove("cursor");
        }
        if folded != expected {
            return Ok(false);
        }
    }
    if folded_sources.len() != list_sources(conn)?.len() {
        return Ok(false);
    }
    // D1-5: one map across both memory tables (ids are a
    // global sequence). Tombstoned rows are included —
    // their `memory.deleted` event carries the post-state
    // row, so the last event still equals the table row.
    let project_memories = crate::memory_store::list_project_memories_all(conn)?;
    let user_memories = crate::memory_store::list_user_memories_all(conn)?;
    for row in project_memories.iter().chain(user_memories.iter()) {
        let key = row.memory_id.clone();
        let expected = table_value(&serde_json::to_string(&row).map_err(|e| e.to_string())?)?;
        if folded_memories.get(&key) != Some(&expected) {
            return Ok(false);
        }
    }
    if folded_memories.len() != project_memories.len() + user_memories.len() {
        return Ok(false);
    }
    let event_ids: std::collections::HashSet<i64> = events.iter().map(|e| e.id).collect();
    for cursor in list_event_cursors(conn)? {
        if cursor.last_event_id != 0 && !event_ids.contains(&cursor.last_event_id) {
            return Ok(false);
        }
    }
    Ok(true)
}

// --- D3 import ---

/// Folded (last-line-wins) JSONL rows for one domain, in file
/// order of their last occurrence.
pub fn fold_executions(records: &[ExecutionFileRecord]) -> Vec<ExecutionFileRecord> {
    let mut map: std::collections::HashMap<String, ExecutionFileRecord> =
        std::collections::HashMap::new();
    for record in records {
        map.insert(record.execution_id.clone(), record.clone());
    }
    let mut rows: Vec<ExecutionFileRecord> = map.into_values().collect();
    rows.sort_by_key(|r| id_suffix(&r.execution_id));
    rows
}

pub fn fold_effects(records: &[EffectFileRecord]) -> Vec<EffectFileRecord> {
    let mut map: std::collections::HashMap<String, EffectFileRecord> =
        std::collections::HashMap::new();
    for record in records {
        map.insert(record.effect_id.clone(), record.clone());
    }
    let mut rows: Vec<EffectFileRecord> = map.into_values().collect();
    rows.sort_by_key(|r| id_suffix(&r.effect_id));
    rows
}

pub fn fold_approvals(records: &[ApprovalFileRecord]) -> Vec<ApprovalFileRecord> {
    let mut map: std::collections::HashMap<String, ApprovalFileRecord> =
        std::collections::HashMap::new();
    for record in records {
        map.insert(record.tool_call_id.clone(), record.clone());
    }
    let mut rows: Vec<ApprovalFileRecord> = map.into_values().collect();
    rows.sort_by_key(|r| id_suffix(&r.tool_call_id));
    rows
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ImportReport {
    pub executions: usize,
    pub effects: usize,
    pub approvals: usize,
    pub already_done: bool,
}

/// D3: import folded JSONL state in a single transaction.
/// Existing SQLite rows are never overwritten (shadow rows are
/// newer than the JSONL snapshot); only missing aggregates are
/// inserted, each with one synthetic `imported` event
/// (`origin = import`, payload = the imported row). Re-running
/// after `import_done = 1` is a no-op.
pub fn import_folded(
    conn: &mut Connection,
    executions: &[ExecutionFileRecord],
    effects: &[EffectFileRecord],
    approvals: &[ApprovalFileRecord],
    import_ms: u64,
) -> Result<ImportReport, String> {
    if import_done(conn)? {
        return Ok(ImportReport {
            executions: 0,
            effects: 0,
            approvals: 0,
            already_done: true,
        });
    }
    let import_ms = import_ms as i64;
    let tx = conn.transaction().map_err(err)?;
    let mut report = ImportReport {
        executions: 0,
        effects: 0,
        approvals: 0,
        already_done: false,
    };
    for record in executions {
        let seq = {
            let suffix = id_suffix(&record.execution_id);
            if suffix > 0 {
                suffix
            } else {
                next_seq_for(&tx, "executions", "execution_id")?
            }
        };
        let changed = tx
            .execute(
                "INSERT OR IGNORE INTO executions (seq, execution_id, task_id, loop_id, session_id, worker_session_id, workspace_snapshot_id, status, origin_device_id, schema_version, created_ms, updated_at_ms)
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, NULL, ?11)",
                params![
                    seq,
                    record.execution_id,
                    record.task_id,
                    record.loop_id,
                    record.session_id,
                    record.worker_session_id,
                    record.workspace_snapshot_id,
                    record.status,
                    record.origin_device_id,
                    record.schema_version as i64,
                    import_ms,
                ],
            )
            .map_err(err)?;
        if changed == 1 {
            let payload = serde_json::to_string(record).map_err(|e| e.to_string())?;
            append_event(
                &tx,
                "execution",
                &record.execution_id,
                "imported",
                &payload,
                "import",
                import_ms,
                record.schema_version as i64,
            )?;
            report.executions += 1;
        }
    }
    for record in effects {
        let seq = {
            let suffix = id_suffix(&record.effect_id);
            if suffix > 0 {
                suffix
            } else {
                next_seq_for(&tx, "effects", "effect_id")?
            }
        };
        let (recon_result, recon_detail, recon_checked) = match &record.reconciliation {
            Some(r) => (
                Some(r.result.clone()),
                r.detail.clone(),
                Some(r.checked_ms as i64),
            ),
            None => (None, None, None),
        };
        let changed = tx
            .execute(
                "INSERT OR IGNORE INTO effects (seq, effect_id, execution_id, capability, operation, scope, input_digest, approval_id, idempotency_key, status, reconciliation_result, reconciliation_detail, reconciliation_checked_ms, detail, origin_device_id, schema_version, created_ms, updated_at_ms)
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13, ?14, ?15, ?16, NULL, ?17)",
                params![
                    seq,
                    record.effect_id,
                    record.execution_id,
                    record.capability,
                    record.operation,
                    record.scope,
                    record.input_digest,
                    record.approval_id,
                    record.idempotency_key,
                    record.status,
                    recon_result,
                    recon_detail,
                    recon_checked,
                    record.detail,
                    record.origin_device_id,
                    record.schema_version as i64,
                    import_ms,
                ],
            )
            .map_err(err)?;
        if changed == 1 {
            let payload = serde_json::to_string(record).map_err(|e| e.to_string())?;
            append_event(
                &tx,
                "effect",
                &record.effect_id,
                "imported",
                &payload,
                "import",
                import_ms,
                record.schema_version as i64,
            )?;
            report.effects += 1;
        }
    }
    for record in approvals {
        let seq = {
            let suffix = id_suffix(&record.tool_call_id);
            if suffix > 0 {
                suffix
            } else {
                next_seq_for(&tx, "approvals", "approval_id")?
            }
        };
        let binding_json = match &record.binding {
            Some(b) => Some(serde_json::to_string(b).map_err(|e| e.to_string())?),
            None => None,
        };
        let changed = tx
            .execute(
                "INSERT OR IGNORE INTO approvals (seq, approval_id, tool, status, binding_json, consumed, operation_digest, action_binding, effect_binding, message, origin_device_id, schema_version, created_ms, updated_at_ms)
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, NULL, ?13)",
                params![
                    seq,
                    record.tool_call_id,
                    record.tool,
                    record.status,
                    binding_json,
                    if record.consumed { 1 } else { 0 },
                    record.operation_digest,
                    record.action_binding,
                    record.effect_binding,
                    record.message,
                    "unknown",
                    0i64,
                    import_ms,
                ],
            )
            .map_err(err)?;
        if changed == 1 {
            let payload = serde_json::to_string(record).map_err(|e| e.to_string())?;
            append_event(
                &tx,
                "approval",
                &record.tool_call_id,
                "imported",
                &payload,
                "import",
                import_ms,
                0,
            )?;
            report.approvals += 1;
        }
    }
    set_import_done(&tx)?;
    tx.commit().map_err(err)?;
    Ok(report)
}

// --- Audit export (D4: generated JSONL, best-effort) ---

fn export_lines(path: &Path, lines: &[String]) -> Result<(), String> {
    let parent = path.parent().unwrap_or(Path::new("."));
    if !parent.as_os_str().is_empty() {
        std::fs::create_dir_all(parent).map_err(|e| format!("sqlite: cannot create export dir: {e}"))?;
    }
    let tmp = path.with_extension("jsonl.tmp");
    let body = if lines.is_empty() {
        String::new()
    } else {
        format!("{}\n", lines.join("\n"))
    };
    std::fs::write(&tmp, body).map_err(|e| format!("sqlite: cannot write export temp: {e}"))?;
    std::fs::rename(&tmp, path).map_err(|e| format!("sqlite: cannot publish export: {e}"))?;
    Ok(())
}

pub fn export_executions(conn: &Connection, path: &Path) -> Result<(), String> {
    let lines: Vec<String> = list_executions(conn)?
        .iter()
        .map(|r| serde_json::to_string(r).map_err(|e| e.to_string()))
        .collect::<Result<Vec<_>, _>>()?;
    export_lines(path, &lines)
}

pub fn export_effects(conn: &Connection, path: &Path) -> Result<(), String> {
    let lines: Vec<String> = list_effects(conn)?
        .iter()
        .map(|r| serde_json::to_string(r).map_err(|e| e.to_string()))
        .collect::<Result<Vec<_>, _>>()?;
    export_lines(path, &lines)
}

/// E2-C §4.5: same shape as `export_effects` — one JSON line
/// per Evidence row, written by the Evidence write points.
/// The rows are serialized as stored; `observed_json` already
/// holds only hashes, lengths, kinds, and flags (never file
/// bytes, credential values, or session text).
pub fn export_evidence(conn: &Connection, path: &Path) -> Result<(), String> {
    let lines: Vec<String> = list_evidence(conn)?
        .iter()
        .map(|r| serde_json::to_string(r).map_err(|e| e.to_string()))
        .collect::<Result<Vec<_>, _>>()?;
    export_lines(path, &lines)
}

pub fn export_approvals(conn: &Connection, path: &Path) -> Result<(), String> {
    let lines: Vec<String> = list_approvals(conn)?
        .iter()
        .map(|r| serde_json::to_string(r).map_err(|e| e.to_string()))
        .collect::<Result<Vec<_>, _>>()?;
    export_lines(path, &lines)
}

// --- Inbox / Outbox ---

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct InboxRow {
    pub inbox_id: String,
    pub kind: String,
    pub execution_id: Option<String>,
    pub effect_id: Option<String>,
    pub approval_id: Option<String>,
    pub source_event_id: String,
    pub created_ms: i64,
    pub resolved_ms: Option<i64>,
    pub resolved_reason: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct OutboxRow {
    pub outbox_id: String,
    pub execution_id: String,
    pub payload_summary_json: String,
    pub destination_kind: String,
    pub status: String,
    pub attempts: i64,
    pub dedup_key: String,
    pub created_ms: i64,
    pub updated_at_ms: i64,
    /// D1-3 C-1: epoch ms the row becomes deliverable.
    /// NULL = immediate row (all pre-C-1 rows); non-NULL =
    /// timed row, delivered by the row scan at/after it.
    pub deliver_at_ms: Option<i64>,
}

fn inbox_from_row(row: &rusqlite::Row<'_>) -> rusqlite::Result<InboxRow> {
    Ok(InboxRow {
        inbox_id: row.get(0)?,
        kind: row.get(1)?,
        execution_id: row.get(2)?,
        effect_id: row.get(3)?,
        approval_id: row.get(4)?,
        source_event_id: row.get(5)?,
        created_ms: row.get(6)?,
        resolved_ms: row.get(7)?,
        resolved_reason: row.get(8)?,
    })
}

pub fn list_inbox(
    conn: &Connection,
    kind: Option<&str>,
    open_only: bool,
) -> Result<Vec<InboxRow>, String> {
    let sql = match (kind, open_only) {
        (Some(_), true) => "SELECT inbox_id, kind, execution_id, effect_id, approval_id, source_event_id, created_ms, resolved_ms, resolved_reason FROM inbox WHERE kind = ?1 AND resolved_ms IS NULL ORDER BY seq ASC",
        (Some(_), false) => "SELECT inbox_id, kind, execution_id, effect_id, approval_id, source_event_id, created_ms, resolved_ms, resolved_reason FROM inbox WHERE kind = ?1 ORDER BY seq ASC",
        (None, true) => "SELECT inbox_id, kind, execution_id, effect_id, approval_id, source_event_id, created_ms, resolved_ms, resolved_reason FROM inbox WHERE resolved_ms IS NULL ORDER BY seq ASC",
        (None, false) => "SELECT inbox_id, kind, execution_id, effect_id, approval_id, source_event_id, created_ms, resolved_ms, resolved_reason FROM inbox ORDER BY seq ASC",
    };
    let mut stmt = conn.prepare(sql).map_err(err)?;
    let rows = match kind {
        Some(k) => stmt
            .query_map(params![k], inbox_from_row)
            .map_err(err)?
            .collect::<Result<Vec<_>, _>>()
            .map_err(err)?,
        None => stmt
            .query_map([], inbox_from_row)
            .map_err(err)?
            .collect::<Result<Vec<_>, _>>()
            .map_err(err)?,
    };
    Ok(rows)
}

pub fn get_inbox(conn: &Connection, inbox_id: &str) -> Result<Option<InboxRow>, String> {
    conn.query_row(
        "SELECT inbox_id, kind, execution_id, effect_id, approval_id, source_event_id, created_ms, resolved_ms, resolved_reason FROM inbox WHERE inbox_id = ?1",
        params![inbox_id],
        inbox_from_row,
    )
    .optional()
    .map_err(err)
}

/// User ack: closes an open row with reason `acked`. Acking an
/// already-resolved row is a no-op returning the row (idempotent
/// ack). The ack itself is an `inbox.acked` event, so the action
/// is auditable; Inbox creation has no event by design (the
/// triggering transition's event already exists).
pub fn ack_inbox(conn: &mut Connection, inbox_id: &str) -> Result<Option<InboxRow>, String> {
    let tx = conn.transaction().map_err(err)?;
    let current: Option<InboxRow> = tx
        .query_row(
            "SELECT inbox_id, kind, execution_id, effect_id, approval_id, source_event_id, created_ms, resolved_ms, resolved_reason FROM inbox WHERE inbox_id = ?1",
            params![inbox_id],
            inbox_from_row,
        )
        .optional()
        .map_err(err)?;
    let Some(mut row) = current else {
        return Ok(None);
    };
    if row.resolved_ms.is_none() {
        let now = now_ms() as i64;
        tx.execute(
            "UPDATE inbox SET resolved_ms = ?1, resolved_reason = 'acked' WHERE inbox_id = ?2",
            params![now, inbox_id],
        )
        .map_err(err)?;
        row.resolved_ms = Some(now);
        row.resolved_reason = Some("acked".to_string());
        let payload = serde_json::to_string(&row).map_err(|e| e.to_string())?;
        append_event(&tx, "inbox", inbox_id, "inbox.acked", &payload, "unknown", now, 1)?;
    }
    tx.commit().map_err(err)?;
    Ok(Some(row))
}

/// P0-R evidence row: one observation of one Effect's
/// concluded state. `source` is `write` (observed at write
/// time, verdict `verified`), `verify` (a later read-only
/// observation), or `reconcile` (the mirror of a reconcile
/// conclusion). `verdict` is `verified`, `mismatch`, or
/// `inconclusive`. `observed_json` is a serialized JSON object
/// describing only what was observed (hashes, lengths, flags,
/// kinds) — never file bytes, credential values, or session
/// text. `schema_version` is the record contract version (1,
/// same as P0-A rows), not the database schema version.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct EvidenceRow {
    pub evidence_id: String,
    pub effect_id: String,
    pub execution_id: Option<String>,
    pub source: String,
    pub verdict: String,
    pub reason: String,
    pub observed_json: String,
    pub checked_ms: i64,
    pub origin_device_id: String,
    pub schema_version: i64,
    pub created_ms: i64,
}

/// Draft for one evidence insert. `observed_json` must already
/// be serialized by the caller (observation site).
pub struct EvidenceDraft<'a> {
    pub effect_id: &'a str,
    pub execution_id: Option<&'a str>,
    pub source: &'a str,
    pub verdict: &'a str,
    pub reason: &'a str,
    pub observed_json: &'a str,
    pub checked_ms: i64,
    pub origin_device_id: &'a str,
    pub schema_version: i64,
}

fn evidence_from_row(row: &rusqlite::Row<'_>) -> rusqlite::Result<EvidenceRow> {
    Ok(EvidenceRow {
        evidence_id: row.get(1)?,
        effect_id: row.get(2)?,
        execution_id: row.get(3)?,
        source: row.get(4)?,
        verdict: row.get(5)?,
        reason: row.get(6)?,
        observed_json: row.get(7)?,
        checked_ms: row.get(8)?,
        origin_device_id: row.get(9)?,
        schema_version: row.get(10)?,
        created_ms: row.get(11)?,
    })
}

fn insert_evidence_tx(
    tx: &rusqlite::Transaction<'_>,
    draft: &EvidenceDraft<'_>,
) -> Result<EvidenceRow, String> {
    let seq: i64 = tx
        .query_row(
            "SELECT COALESCE(MAX(seq), 0) + 1 FROM evidence",
            [],
            |row| row.get::<_, i64>(0),
        )
        .map_err(err)?;
    let evidence_id = format!("evidence-{seq}");
    tx.execute(
        "INSERT INTO evidence (seq, evidence_id, effect_id, execution_id, source, verdict, reason, observed_json, checked_ms, origin_device_id, schema_version, created_ms) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12)",
        params![
            seq,
            evidence_id,
            draft.effect_id,
            draft.execution_id,
            draft.source,
            draft.verdict,
            draft.reason,
            draft.observed_json,
            draft.checked_ms,
            draft.origin_device_id,
            draft.schema_version,
            draft.checked_ms,
        ],
    )
    .map_err(err)?;
    Ok(EvidenceRow {
        evidence_id,
        effect_id: draft.effect_id.to_string(),
        execution_id: draft.execution_id.map(str::to_string),
        source: draft.source.to_string(),
        verdict: draft.verdict.to_string(),
        reason: draft.reason.to_string(),
        observed_json: draft.observed_json.to_string(),
        checked_ms: draft.checked_ms,
        origin_device_id: draft.origin_device_id.to_string(),
        schema_version: draft.schema_version,
        created_ms: draft.checked_ms,
    })
}

/// Insert one evidence row in its own transaction. Evidence is
/// derived data: callers treat failure as best-effort (warn,
/// never fail the effect write that produced it).
pub fn insert_evidence(
    conn: &mut Connection,
    draft: &EvidenceDraft<'_>,
) -> Result<EvidenceRow, String> {
    let tx = conn.transaction().map_err(err)?;
    let row = insert_evidence_tx(&tx, draft)?;
    tx.commit().map_err(err)?;
    Ok(row)
}

// ---------------------------------------------------------------------------
// P3-B patches. One Patch is one loop execution's change set
// inside one Worktree (grouping key (execution_id,
// worktree_id), plan §4.2); each PatchFile is one proposed
// file write with its own planned fs.write Effect and its own
// approval. Patch status is STORED state maintained by the
// single recompute function below (plan §4.5); read paths
// never recompute.
// ---------------------------------------------------------------------------

/// One Patch row (plan §4.1). `workspace_snapshot_id` is the
/// proposing execution's snapshot id when one exists.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PatchRecord {
    pub patch_id: String,
    pub execution_id: String,
    pub workspace_snapshot_id: Option<String>,
    pub worktree_id: String,
    pub project_id: Option<String>,
    pub status: String,
    pub created_ms: i64,
    pub updated_at_ms: Option<i64>,
}

/// One PatchFile row (plan §4.1). `old_sha256` is None when
/// the file did not exist at proposal time (`/dev/null`
/// semantics). `new_text` is the proposed bytes verbatim —
/// the execution input for apply (the loop's proposed text
/// lives only in memory, so without this column an apply
/// after a gateway restart would have no bytes to write;
/// reconstructing bytes from the diff was rejected as
/// fragile). It is `skip_serializing` so it never leaves
/// the gateway in an API response.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PatchFileRecord {
    pub patch_file_id: String,
    pub patch_id: String,
    pub path_relative: String,
    pub old_sha256: Option<String>,
    pub new_sha256: String,
    pub diff: String,
    #[serde(skip_serializing, default)]
    pub new_text: String,
    pub effect_id: String,
    pub approval_id: Option<String>,
    pub status: String,
    pub created_ms: i64,
    pub updated_at_ms: Option<i64>,
}

const PATCH_COLS: &str = "seq, patch_id, execution_id, workspace_snapshot_id, worktree_id, project_id, status, created_ms, updated_at_ms";
const PATCH_FILE_COLS: &str = "seq, patch_file_id, patch_id, path_relative, old_sha256, new_sha256, diff, new_text, effect_id, approval_id, status, created_ms, updated_at_ms";

fn patch_from_row(row: &rusqlite::Row<'_>) -> rusqlite::Result<PatchRecord> {
    Ok(PatchRecord {
        patch_id: row.get(1)?,
        execution_id: row.get(2)?,
        workspace_snapshot_id: row.get(3)?,
        worktree_id: row.get(4)?,
        project_id: row.get(5)?,
        status: row.get(6)?,
        created_ms: row.get(7)?,
        updated_at_ms: row.get(8)?,
    })
}

fn patch_file_from_row(row: &rusqlite::Row<'_>) -> rusqlite::Result<PatchFileRecord> {
    Ok(PatchFileRecord {
        patch_file_id: row.get(1)?,
        patch_id: row.get(2)?,
        path_relative: row.get(3)?,
        old_sha256: row.get(4)?,
        new_sha256: row.get(5)?,
        diff: row.get(6)?,
        new_text: row.get(7)?,
        effect_id: row.get(8)?,
        approval_id: row.get(9)?,
        status: row.get(10)?,
        created_ms: row.get(11)?,
        updated_at_ms: row.get(12)?,
    })
}

/// Patch status truth table (plan §4.5 + §10-3 precedence):
/// all applied -> applied; any applied -> partially_applied;
/// any stale (with 0 applied) -> stale; all rejected ->
/// rejected; otherwise proposed (>= 1 pending/failed).
/// Explicit reject bypasses this function and stores
/// `rejected` directly: a patch whose files are [stale,
/// rejected] must read `rejected` after an explicit reject,
/// not `stale`.
pub fn recompute_patch_status(files: &[PatchFileRecord]) -> &'static str {
    if files.is_empty() {
        return "proposed";
    }
    if files.iter().all(|f| f.status == "applied") {
        return "applied";
    }
    if files.iter().any(|f| f.status == "applied") {
        return "partially_applied";
    }
    if files.iter().any(|f| f.status == "stale") {
        return "stale";
    }
    if files.iter().all(|f| f.status == "rejected") {
        return "rejected";
    }
    "proposed"
}

fn list_patch_files_tx(
    tx: &rusqlite::Transaction<'_>,
    patch_id: &str,
) -> Result<Vec<PatchFileRecord>, String> {
    let mut stmt = tx
        .prepare(&format!(
            "SELECT {PATCH_FILE_COLS} FROM patch_files WHERE patch_id = ?1 ORDER BY seq ASC"
        ))
        .map_err(err)?;
    let rows = stmt
        .query_map(params![patch_id], patch_file_from_row)
        .map_err(err)?
        .collect::<Result<Vec<PatchFileRecord>, _>>()
        .map_err(err)?;
    Ok(rows)
}

fn update_patch_status_tx(
    tx: &rusqlite::Transaction<'_>,
    patch_id: &str,
    status: &str,
    now_ms: i64,
) -> Result<PatchRecord, String> {
    tx.execute(
        "UPDATE patches SET status = ?1, updated_at_ms = ?2 WHERE patch_id = ?3",
        params![status, now_ms, patch_id],
    )
    .map_err(err)?;
    let patch = tx
        .query_row(
            &format!("SELECT {PATCH_COLS} FROM patches WHERE patch_id = ?1"),
            params![patch_id],
            patch_from_row,
        )
        .optional()
        .map_err(err)?
        .ok_or_else(|| "sqlite: patch row missing after status update".to_string())?;
    Ok(patch)
}

/// Create a Patch in `proposed` status. Caller is inside a
/// transaction (grouping holds the SQLite connection mutex
/// for the whole get-or-create, so two proposals for the
/// same (execution, worktree) cannot create two patches).
pub fn insert_patch_tx(
    tx: &rusqlite::Transaction<'_>,
    execution_id: &str,
    workspace_snapshot_id: Option<&str>,
    worktree_id: &str,
    project_id: Option<&str>,
    now_ms: i64,
) -> Result<PatchRecord, String> {
    let seq: i64 = tx
        .query_row(
            "SELECT COALESCE(MAX(seq), 0) + 1 FROM patches",
            [],
            |row| row.get::<_, i64>(0),
        )
        .map_err(err)?;
    let patch_id = next_prefixed_id(tx, "patches", "patch_id", "patch-")?;
    tx.execute(
        "INSERT INTO patches (seq, patch_id, execution_id, workspace_snapshot_id, worktree_id, project_id, status, created_ms, updated_at_ms) VALUES (?1, ?2, ?3, ?4, ?5, ?6, 'proposed', ?7, ?7)",
        params![seq, patch_id, execution_id, workspace_snapshot_id, worktree_id, project_id, now_ms],
    )
    .map_err(err)?;
    Ok(PatchRecord {
        patch_id,
        execution_id: execution_id.to_string(),
        workspace_snapshot_id: workspace_snapshot_id.map(str::to_string),
        worktree_id: worktree_id.to_string(),
        project_id: project_id.map(str::to_string),
        status: "proposed".to_string(),
        created_ms: now_ms,
        updated_at_ms: Some(now_ms),
    })
}

/// Append a PatchFile in `pending` status to a Patch.
#[allow(clippy::too_many_arguments)]
pub fn insert_patch_file_tx(
    tx: &rusqlite::Transaction<'_>,
    patch_id: &str,
    path_relative: &str,
    old_sha256: Option<&str>,
    new_sha256: &str,
    diff: &str,
    new_text: &str,
    effect_id: &str,
    approval_id: Option<&str>,
    now_ms: i64,
) -> Result<PatchFileRecord, String> {
    let seq: i64 = tx
        .query_row(
            "SELECT COALESCE(MAX(seq), 0) + 1 FROM patch_files",
            [],
            |row| row.get::<_, i64>(0),
        )
        .map_err(err)?;
    let patch_file_id = next_prefixed_id(tx, "patch_files", "patch_file_id", "patchfile-")?;
    tx.execute(
        "INSERT INTO patch_files (seq, patch_file_id, patch_id, path_relative, old_sha256, new_sha256, diff, new_text, effect_id, approval_id, status, created_ms, updated_at_ms) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, 'pending', ?11, ?11)",
        params![seq, patch_file_id, patch_id, path_relative, old_sha256, new_sha256, diff, new_text, effect_id, approval_id, now_ms],
    )
    .map_err(err)?;
    // Appending a file changes the Patch's derived status
    // (e.g. an `applied` Patch with a new pending file is
    // `partially_applied` again), so recompute here too —
    // the insert is the only other PatchFile change besides
    // update_patch_file_status_tx.
    let files = list_patch_files_tx(tx, patch_id)?;
    let patch_status = recompute_patch_status(&files);
    update_patch_status_tx(tx, patch_id, patch_status, now_ms)?;
    Ok(PatchFileRecord {
        patch_file_id,
        patch_id: patch_id.to_string(),
        path_relative: path_relative.to_string(),
        old_sha256: old_sha256.map(str::to_string),
        new_sha256: new_sha256.to_string(),
        diff: diff.to_string(),
        new_text: new_text.to_string(),
        effect_id: effect_id.to_string(),
        approval_id: approval_id.map(str::to_string),
        status: "pending".to_string(),
        created_ms: now_ms,
        updated_at_ms: Some(now_ms),
    })
}

/// The Patch for (execution, worktree), if any: the newest
/// one, whatever its status. Grouping is keyed on
/// (execution, worktree) alone (plan §4.2: "later
/// same-(execution, worktree) proposals append PatchFile"),
/// so there is exactly one Patch per key and a later
/// proposal always appends to it — even after the Patch went
/// `applied` (a new file flips it back to
/// `partially_applied`) or `rejected` (a new file flips it
/// back to `proposed`; the rejected files stay rejected).
/// Patch status is a derived summary of its files, not a
/// lifecycle lock on the aggregate.
pub fn find_latest_patch_tx(
    tx: &rusqlite::Transaction<'_>,
    execution_id: &str,
    worktree_id: &str,
) -> Result<Option<PatchRecord>, String> {
    tx.query_row(
        &format!(
            "SELECT {PATCH_COLS} FROM patches WHERE execution_id = ?1 AND worktree_id = ?2 ORDER BY seq DESC LIMIT 1"
        ),
        params![execution_id, worktree_id],
        patch_from_row,
    )
    .optional()
    .map_err(err)
}

pub fn list_patches(conn: &Connection) -> Result<Vec<PatchRecord>, String> {
    let mut stmt = conn
        .prepare(&format!(
            "SELECT {PATCH_COLS} FROM patches ORDER BY seq ASC"
        ))
        .map_err(err)?;
    let rows = stmt
        .query_map([], patch_from_row)
        .map_err(err)?
        .collect::<Result<Vec<PatchRecord>, _>>()
        .map_err(err)?;
    Ok(rows)
}

pub fn get_patch(conn: &Connection, patch_id: &str) -> Result<Option<PatchRecord>, String> {
    conn.query_row(
        &format!("SELECT {PATCH_COLS} FROM patches WHERE patch_id = ?1"),
        params![patch_id],
        patch_from_row,
    )
    .optional()
    .map_err(err)
}

pub fn list_patch_files(conn: &Connection, patch_id: &str) -> Result<Vec<PatchFileRecord>, String> {
    let mut stmt = conn
        .prepare(&format!(
            "SELECT {PATCH_FILE_COLS} FROM patch_files WHERE patch_id = ?1 ORDER BY seq ASC"
        ))
        .map_err(err)?;
    let rows = stmt
        .query_map(params![patch_id], patch_file_from_row)
        .map_err(err)?
        .collect::<Result<Vec<PatchFileRecord>, _>>()
        .map_err(err)?;
    Ok(rows)
}

pub fn get_patch_file(
    conn: &Connection,
    patch_file_id: &str,
) -> Result<Option<PatchFileRecord>, String> {
    conn.query_row(
        &format!("SELECT {PATCH_FILE_COLS} FROM patch_files WHERE patch_file_id = ?1"),
        params![patch_file_id],
        patch_file_from_row,
    )
    .optional()
    .map_err(err)
}

/// The PatchFile whose fs.write Effect this is, if any
/// (loop entry + apply look the PatchFile up by effect).
pub fn patch_file_by_effect(
    conn: &Connection,
    effect_id: &str,
) -> Result<Option<PatchFileRecord>, String> {
    conn.query_row(
        &format!("SELECT {PATCH_FILE_COLS} FROM patch_files WHERE effect_id = ?1"),
        params![effect_id],
        patch_file_from_row,
    )
    .optional()
    .map_err(err)
}

/// The PatchFile bound to this approval, if any
/// (approval-reject linkage).
pub fn patch_file_by_approval(
    conn: &Connection,
    approval_id: &str,
) -> Result<Option<PatchFileRecord>, String> {
    conn.query_row(
        &format!("SELECT {PATCH_FILE_COLS} FROM patch_files WHERE approval_id = ?1"),
        params![approval_id],
        patch_file_from_row,
    )
    .optional()
    .map_err(err)
}

/// Set a PatchFile's status and recompute its Patch status
/// in the same transaction; returns the updated file row
/// and the updated patch row. This is the ONE recompute
/// call site: every PatchFile change flows through here.
pub fn update_patch_file_status_tx(
    tx: &rusqlite::Transaction<'_>,
    patch_file_id: &str,
    status: &str,
    now_ms: i64,
) -> Result<(PatchFileRecord, PatchRecord), String> {
    tx.execute(
        "UPDATE patch_files SET status = ?1, updated_at_ms = ?2 WHERE patch_file_id = ?3",
        params![status, now_ms, patch_file_id],
    )
    .map_err(err)?;
    let file = tx
        .query_row(
            &format!("SELECT {PATCH_FILE_COLS} FROM patch_files WHERE patch_file_id = ?1"),
            params![patch_file_id],
            patch_file_from_row,
        )
        .optional()
        .map_err(err)?
        .ok_or_else(|| "sqlite: patch file row missing after status update".to_string())?;
    let files = list_patch_files_tx(tx, &file.patch_id)?;
    let patch_status = recompute_patch_status(&files);
    let patch = update_patch_status_tx(tx, &file.patch_id, patch_status, now_ms)?;
    Ok((file, patch))
}

/// The record update for a failed apply attempt, in ONE
/// transaction: the Effect to `failed` and the PatchFile to
/// `failed` + Patch recompute. Best-effort: the caller warns
/// on failure but still reports the write failure (the file
/// is retryable through a fresh proposal, not stuck pending).
pub fn fail_patch_records_tx(
    tx: &rusqlite::Transaction<'_>,
    effect: &EffectFileRecord,
    patch_file_id: &str,
    now_ms: i64,
) -> Result<(PatchFileRecord, PatchRecord), String> {
    upsert_effect_tx(tx, effect)?;
    update_patch_file_status_tx(tx, patch_file_id, "failed", now_ms)
}

/// The post-write record update for a successful apply, in
/// ONE transaction: the Effect's terminal transition, the
/// write-time Evidence row (when the observation exists),
/// and the PatchFile -> applied + Patch recompute. The
/// caller has already written the file (or skipped the
/// write on the AlreadyNew branch); a failure here leaves
/// the file new and the records old, and the next apply
/// recovers through the AlreadyNew branch.
pub fn apply_patch_records_tx(
    tx: &rusqlite::Transaction<'_>,
    effect: &EffectFileRecord,
    evidence: Option<&EvidenceDraft<'_>>,
    patch_file_id: &str,
    now_ms: i64,
) -> Result<(PatchFileRecord, PatchRecord), String> {
    upsert_effect_tx(tx, effect)?;
    if let Some(draft) = evidence {
        insert_evidence_tx(tx, draft)?;
    }
    update_patch_file_status_tx(tx, patch_file_id, "applied", now_ms)
}

/// Reject a whole Patch. Fails with `patch_has_applied_files`
/// when any file is already applied (409 at the route);
/// otherwise pending/failed files become `rejected`, stale
/// files stay `stale`, and the Patch is stored as `rejected`
/// directly (NOT via the recompute function — see its doc
/// comment). Returns `patch_not_found` when the patch does
/// not exist.
pub fn reject_patch_tx(
    tx: &rusqlite::Transaction<'_>,
    patch_id: &str,
    now_ms: i64,
) -> Result<PatchRecord, String> {
    let exists: Option<String> = tx
        .query_row(
            "SELECT patch_id FROM patches WHERE patch_id = ?1",
            params![patch_id],
            |row| row.get(0),
        )
        .optional()
        .map_err(err)?;
    if exists.is_none() {
        return Err("patch_not_found".to_string());
    }
    let files = list_patch_files_tx(tx, patch_id)?;
    if files.iter().any(|f| f.status == "applied") {
        return Err("patch_has_applied_files".to_string());
    }
    for file in &files {
        if file.status == "pending" || file.status == "failed" {
            tx.execute(
                "UPDATE patch_files SET status = 'rejected', updated_at_ms = ?1 WHERE patch_file_id = ?2",
                params![now_ms, file.patch_file_id],
            )
            .map_err(err)?;
        }
    }
    update_patch_status_tx(tx, patch_id, "rejected", now_ms)
}

/// Archive guard (P3-A §3.8 "non-terminal Patch"): a
/// Worktree is blocked while any of its PatchFiles is
/// pending or failed — the work the Patch still owes. A
/// stale Patch with no pending/failed file does not block:
/// its files are terminally refused and the Patch is an
/// audit row.
pub fn worktree_has_actionable_patch(
    conn: &Connection,
    worktree_id: &str,
) -> Result<bool, String> {
    let count: i64 = conn
        .query_row(
            "SELECT COUNT(*) FROM patch_files pf JOIN patches p ON p.patch_id = pf.patch_id WHERE p.worktree_id = ?1 AND pf.status IN ('pending', 'failed')",
            params![worktree_id],
            |row| row.get(0),
        )
        .map_err(err)?;
    Ok(count > 0)
}

pub fn list_evidence(conn: &Connection) -> Result<Vec<EvidenceRow>, String> {
    let mut stmt = conn
        .prepare("SELECT seq, evidence_id, effect_id, execution_id, source, verdict, reason, observed_json, checked_ms, origin_device_id, schema_version, created_ms FROM evidence ORDER BY seq ASC")
        .map_err(err)?;
    let rows = stmt
        .query_map([], evidence_from_row)
        .map_err(err)?
        .collect::<Result<Vec<EvidenceRow>, _>>()
        .map_err(err)?;
    Ok(rows)
}

pub fn get_evidence(
    conn: &Connection,
    evidence_id: &str,
) -> Result<Option<EvidenceRow>, String> {
    conn.query_row(
        "SELECT seq, evidence_id, effect_id, execution_id, source, verdict, reason, observed_json, checked_ms, origin_device_id, schema_version, created_ms FROM evidence WHERE evidence_id = ?1",
        params![evidence_id],
        evidence_from_row,
    )
    .optional()
    .map_err(err)
}

pub fn latest_evidence_for_effect(
    conn: &Connection,
    effect_id: &str,
) -> Result<Option<EvidenceRow>, String> {
    conn.query_row(
        "SELECT seq, evidence_id, effect_id, execution_id, source, verdict, reason, observed_json, checked_ms, origin_device_id, schema_version, created_ms FROM evidence WHERE effect_id = ?1 ORDER BY seq DESC LIMIT 1",
        params![effect_id],
        evidence_from_row,
    )
    .optional()
    .map_err(err)
}

/// Latest Evidence for an effect with a given source (P3-C:
/// the test verify path reads the source-`test` row; the
/// write-time baseline stays source `write`). Same
/// newest-first rule as the other latest-* helpers.
pub fn latest_evidence_for_effect_by_source(
    conn: &Connection,
    effect_id: &str,
    source: &str,
) -> Result<Option<EvidenceRow>, String> {
    conn.query_row(
        "SELECT seq, evidence_id, effect_id, execution_id, source, verdict, reason, observed_json, checked_ms, origin_device_id, schema_version, created_ms FROM evidence WHERE effect_id = ?1 AND source = ?2 ORDER BY seq DESC LIMIT 1",
        params![effect_id, source],
        evidence_from_row,
    )
    .optional()
    .map_err(err)
}

/// Latest write-time Evidence (source `write`) for an effect.
/// Verify compares against this baseline, never against a later
/// verify/reconcile row: a drifted file verified once as
/// `mismatch` must verify as `verified` again once restored,
/// which only the write-time baseline can express.
pub fn latest_write_evidence_for_effect(
    conn: &Connection,
    effect_id: &str,
) -> Result<Option<EvidenceRow>, String> {
    conn.query_row(
        "SELECT seq, evidence_id, effect_id, execution_id, source, verdict, reason, observed_json, checked_ms, origin_device_id, schema_version, created_ms FROM evidence WHERE effect_id = ?1 AND source = 'write' ORDER BY seq DESC LIMIT 1",
        params![effect_id],
        evidence_from_row,
    )
    .optional()
    .map_err(err)
}

/// Record one verify observation together with its Inbox
/// side effects, in a single transaction: a `mismatch` verdict
/// opens a `verification_mismatch` row (deduped against an
/// already-open row for the same effect), a `verified` verdict
/// auto-closes any open `verification_mismatch` row for the
/// effect. An `inconclusive` verdict touches no Inbox row.
/// The verify handler uses this; write-time and reconcile
/// mirrors use `insert_evidence` (they never open Inbox rows).
pub fn record_verification(
    conn: &mut Connection,
    draft: &EvidenceDraft<'_>,
) -> Result<EvidenceRow, String> {
    let tx = conn.transaction().map_err(err)?;
    let row = insert_evidence_tx(&tx, draft)?;
    if draft.verdict == "mismatch" {
        let open: i64 = tx
            .query_row(
                "SELECT COUNT(*) FROM inbox WHERE kind = 'verification_mismatch' AND effect_id = ?1 AND resolved_ms IS NULL",
                params![draft.effect_id],
                |r| r.get::<_, i64>(0),
            )
            .map_err(err)?;
        if open == 0 {
            let source_event_id = format!("evidence:{}", row.evidence_id);
            insert_inbox(
                &tx,
                "verification_mismatch",
                draft.execution_id,
                Some(draft.effect_id),
                None,
                &source_event_id,
                draft.checked_ms,
            )?;
        }
    } else if draft.verdict == "verified" {
        auto_close_inbox(
            &tx,
            "verification_mismatch",
            "effect_id",
            draft.effect_id,
            draft.checked_ms,
        )?;
    }
    tx.commit().map_err(err)?;
    Ok(row)
}

fn outbox_from_row(row: &rusqlite::Row<'_>) -> rusqlite::Result<OutboxRow> {
    Ok(OutboxRow {
        outbox_id: row.get(0)?,
        execution_id: row.get(1)?,
        payload_summary_json: row.get(2)?,
        destination_kind: row.get(3)?,
        status: row.get(4)?,
        attempts: row.get(5)?,
        dedup_key: row.get(6)?,
        created_ms: row.get(7)?,
        updated_at_ms: row.get(8)?,
        // Storage-class compatible: a pre-C-1 backfill (or a
        // hand-built legacy table) may hold this column as
        // TEXT; the E2-D `optional_i64_compat` precedent.
        deliver_at_ms: optional_i64_compat(row, 9)?,
    })
}

pub fn list_outbox(conn: &Connection) -> Result<Vec<OutboxRow>, String> {
    let mut stmt = conn
        .prepare("SELECT outbox_id, execution_id, payload_summary_json, destination_kind, status, attempts, dedup_key, created_ms, updated_at_ms, deliver_at_ms FROM outbox ORDER BY seq ASC")
        .map_err(err)?;
    let rows = stmt
        .query_map([], outbox_from_row)
        .map_err(err)?
        .collect::<Result<Vec<_>, _>>()
        .map_err(err)?;
    Ok(rows)
}

pub fn get_outbox(conn: &Connection, outbox_id: &str) -> Result<Option<OutboxRow>, String> {
    conn.query_row(
        "SELECT outbox_id, execution_id, payload_summary_json, destination_kind, status, attempts, dedup_key, created_ms, updated_at_ms, deliver_at_ms FROM outbox WHERE outbox_id = ?1",
        params![outbox_id],
        outbox_from_row,
    )
    .optional()
    .map_err(err)
}

/// Enqueue a local-notification outbox row for one execution.
/// Dedup: one row per (execution, destination_kind); re-enqueue
/// returns the existing row with no new event. P0-D has exactly
/// one destination kind, `local_notification`.
/// D1-3 (plan §4): the transaction-level enqueue. The
/// dedup check, the row insert, and the `outbox.enqueued`
/// event all run inside the caller's transaction and commit
/// with it — this is what lets the Execution terminal
/// transition enqueue its notification atomically (the
/// producer) instead of in a second transaction that could
/// split from the transition.
pub fn enqueue_outbox_tx(
    tx: &rusqlite::Transaction<'_>,
    execution_id: &str,
    payload_summary_json: &str,
) -> Result<OutboxRow, String> {
    let (row, _) = enqueue_outbox_kind_tx(
        tx,
        execution_id,
        payload_summary_json,
        "local_notification",
        &format!("{execution_id}:local_notification"),
        None,
    )?;
    Ok(row)
}

/// Enqueue one Outbox row of any kind, one transaction.
/// The dedup key is the caller's (UNIQUE in the table):
/// a row with the same key already present is returned
/// unchanged with `created = false` — no second row, no
/// second event. The local-notification wrapper above
/// keeps the D1-3 producer's
/// `{execution_id}:local_notification` key; C-2 passes
/// the send's `idempotency_key` so a second schedule
/// with the same key replays the first row.
pub fn enqueue_outbox_kind_tx(
    tx: &rusqlite::Transaction<'_>,
    execution_id: &str,
    payload_summary_json: &str,
    destination_kind: &str,
    dedup_key: &str,
    deliver_at_ms: Option<i64>,
) -> Result<(OutboxRow, bool), String> {
    if let Some(existing) = tx
        .query_row(
            "SELECT outbox_id, execution_id, payload_summary_json, destination_kind, status, attempts, dedup_key, created_ms, updated_at_ms, deliver_at_ms FROM outbox WHERE dedup_key = ?1",
            params![dedup_key],
            outbox_from_row,
        )
        .optional()
        .map_err(err)?
    {
        return Ok((existing, false));
    }
    let now = now_ms() as i64;
    let seq = next_seq_for(tx, "outbox", "outbox_id")?;
    let outbox_id = format!("outbox-{seq}");
    tx.execute(
        "INSERT INTO outbox (seq, outbox_id, execution_id, payload_summary_json, destination_kind, status, attempts, dedup_key, created_ms, updated_at_ms, deliver_at_ms)
         VALUES (?1, ?2, ?3, ?4, ?5, 'pending', 0, ?6, ?7, ?7, ?8)",
        params![seq, outbox_id, execution_id, payload_summary_json, destination_kind, dedup_key, now, deliver_at_ms],
    )
    .map_err(err)?;
    let row = OutboxRow {
        outbox_id: outbox_id.clone(),
        execution_id: execution_id.to_string(),
        payload_summary_json: payload_summary_json.to_string(),
        destination_kind: destination_kind.to_string(),
        status: "pending".to_string(),
        attempts: 0,
        dedup_key: dedup_key.to_string(),
        created_ms: now,
        updated_at_ms: now,
        deliver_at_ms,
    };
    let payload = serde_json::to_string(&row).map_err(|e| e.to_string())?;
    append_event(tx, "outbox", &outbox_id, "outbox.enqueued", &payload, "unknown", now, 1)?;
    Ok((row, true))
}

pub fn enqueue_outbox(
    conn: &mut Connection,
    execution_id: &str,
    payload_summary_json: &str,
) -> Result<OutboxRow, String> {
    let tx = conn.transaction().map_err(err)?;
    let row = enqueue_outbox_tx(&tx, execution_id, payload_summary_json)?;
    tx.commit().map_err(err)?;
    Ok(row)
}

fn set_outbox_status(
    tx: &rusqlite::Transaction<'_>,
    outbox_id: &str,
    status: &str,
    event_type: &str,
) -> Result<Option<OutboxRow>, String> {
    let current: Option<OutboxRow> = tx
        .query_row(
            "SELECT outbox_id, execution_id, payload_summary_json, destination_kind, status, attempts, dedup_key, created_ms, updated_at_ms, deliver_at_ms FROM outbox WHERE outbox_id = ?1",
            params![outbox_id],
            outbox_from_row,
        )
        .optional()
        .map_err(err)?;
    let Some(mut row) = current else {
        return Ok(None);
    };
    if row.status != "pending" {
        return Ok(Some(row));
    }
    let now = now_ms() as i64;
    tx.execute(
        "UPDATE outbox SET status = ?1, attempts = attempts + 1, updated_at_ms = ?2 WHERE outbox_id = ?3",
        params![status, now, outbox_id],
    )
    .map_err(err)?;
    row.status = status.to_string();
    row.attempts += 1;
    row.updated_at_ms = now;
    let payload = serde_json::to_string(&row).map_err(|e| e.to_string())?;
    append_event(tx, "outbox", outbox_id, event_type, &payload, "unknown", now, 1)?;
    Ok(Some(row))
}

/// Mark a pending row sent or failed (one attempt). A failed row
/// is never retried automatically: it stays `failed` until an
/// explicit `requeue_outbox` call.
pub fn deliver_outbox(
    conn: &mut Connection,
    outbox_id: &str,
    success: bool,
) -> Result<Option<OutboxRow>, String> {
    let tx = conn.transaction().map_err(err)?;
    let row = set_outbox_status(&tx, outbox_id, if success { "sent" } else { "failed" }, if success {
        "outbox.sent"
    } else {
        "outbox.failed"
    })?;
    tx.commit().map_err(err)?;
    Ok(row)
}

/// Explicit requeue only: `failed -> pending` with an
/// `outbox.requeued` event. No route exposes this in P0-D.
pub fn requeue_outbox(conn: &mut Connection, outbox_id: &str) -> Result<Option<OutboxRow>, String> {
    let tx = conn.transaction().map_err(err)?;
    let current: Option<OutboxRow> = tx
        .query_row(
            "SELECT outbox_id, execution_id, payload_summary_json, destination_kind, status, attempts, dedup_key, created_ms, updated_at_ms, deliver_at_ms FROM outbox WHERE outbox_id = ?1",
            params![outbox_id],
            outbox_from_row,
        )
        .optional()
        .map_err(err)?;
    let Some(mut row) = current else {
        return Ok(None);
    };
    if row.status == "failed" {
        let now = now_ms() as i64;
        tx.execute(
            "UPDATE outbox SET status = 'pending', updated_at_ms = ?1 WHERE outbox_id = ?2",
            params![now, outbox_id],
        )
        .map_err(err)?;
        row.status = "pending".to_string();
        row.updated_at_ms = now;
        let payload = serde_json::to_string(&row).map_err(|e| e.to_string())?;
        append_event(&tx, "outbox", outbox_id, "outbox.requeued", &payload, "unknown", now, 1)?;
    }
    tx.commit().map_err(err)?;
    Ok(Some(row))
}

/// The P0-D delivery sink: log only, no external call. Marks
/// the row sent through the same transactional path as any
/// delivery, so the log line and the state change cannot split.
pub fn deliver_outbox_via_log_sink(
    conn: &mut Connection,
    outbox_id: &str,
) -> Result<Option<OutboxRow>, String> {
    let row = deliver_outbox(conn, outbox_id, true)?;
    if let Some(row) = &row {
        eprintln!(
            "outbox local_notification delivered: execution {} summary {}",
            row.execution_id, row.payload_summary_json
        );
    }
    Ok(row)
}

/// D1-3 C-1: timed rows whose due time has arrived, in
/// delivery order — earliest due first, then oldest first
/// (`(deliver_at_ms ASC, seq ASC)`; no priority column,
/// Q-C-10). Only rows with a stored `deliver_at_ms` can
/// match, so immediate rows (NULL) never appear here.
/// The comparison is CAST to INTEGER: old databases may
/// store this column as TEXT (the generic backfiller
/// created it untyped before the typed backfill), and
/// without the CAST the ORDER BY compares
/// lexicographically ('9…' before '10…' as TEXT) — the
/// E2-D batch 2 lesson (`due_deferred_worker_runs`).
pub fn due_outbox_rows(conn: &Connection, now_ms: i64) -> Result<Vec<OutboxRow>, String> {
    let mut stmt = conn
        .prepare("SELECT outbox_id, execution_id, payload_summary_json, destination_kind, status, attempts, dedup_key, created_ms, updated_at_ms, deliver_at_ms FROM outbox WHERE status = 'pending' AND deliver_at_ms IS NOT NULL AND CAST(deliver_at_ms AS INTEGER) <= ?1 ORDER BY CAST(deliver_at_ms AS INTEGER) ASC, seq ASC")
        .map_err(err)?;
    let rows = stmt
        .query_map(params![now_ms], outbox_from_row)
        .map_err(err)?
        .collect::<Result<Vec<_>, _>>()
        .map_err(err)?;
    Ok(rows)
}

/// D1-3 C-1: set (or reschedule) a pending row's due
/// time, one transaction. A non-pending row is returned
/// unchanged — no write, no event (the deliver/requeue
/// idempotence precedent). A repeated call moves the due
/// time; every write appends an `outbox.rescheduled`
/// event carrying the post-state row, so the old due time
/// stays auditable. The payload is a row serialization
/// (`outbox` is in `ROW_SERIALIZATION_KINDS`), so it
/// passes the redact choke point byte-identical — no
/// allowlist change. Unknown id returns None.
pub fn schedule_outbox(
    conn: &mut Connection,
    outbox_id: &str,
    deliver_at_ms: i64,
) -> Result<Option<OutboxRow>, String> {
    let tx = conn.transaction().map_err(err)?;
    let row = set_outbox_due_tx(&tx, outbox_id, deliver_at_ms)?;
    tx.commit().map_err(err)?;
    Ok(row)
}

/// AO-5 (Q-AO-11/Q-AO-12/Q-AO-13): the Outbox
/// Dispatcher — three gates + retry backoff, all
/// riding the existing deliverers (no new table, no
/// new route, no version bump; DB stays v23).
///
/// The gates live at the row-fetch point of the two
/// deliverers (`consume_outbox_events` for immediate
/// rows, `deliver_due_outbox` for timed rows):
///   1. merge window — same-destination, same-session,
///      same-topic rows created within 10 minutes of
///      each other fold into one delivery;
///   2. daily cap — 20 user-visible deliveries per
///      local day; over-limit rows stay pending and
///      are deferred to the next 08:00;
///   3. quiet hours — 23:00–08:00 device-local: rows
///      are held (deferred to the next 08:00), and at
///      08:00 the held local notifications fold into
///      one morning digest row.
///
/// A held row is never dropped: holding rewrites its
/// `deliver_at_ms` (an `outbox.rescheduled` event),
/// so the due scan owns it from then on. A failed
/// delivery attempt consumes backoff (1/5/15 min);
/// the 4th failed attempt marks the row failed.
///
/// `attempts` (pinned this batch — the investigation
/// §5 item 4): attempts counts delivery attempts
/// that produced an outcome. Insert sets 0. Each
/// attempt ends in sent, failed, or a scheduled
/// retry, and increments attempts by exactly 1. A
/// row is marked failed after its 4th failed attempt.
/// `requeue_outbox` never touches attempts (the
/// P0-D test `p0d_outbox_dedup_no_auto_retry_and_explicit_requeue`
/// pins failed attempts = 1, sent-after-requeue = 2).
pub const DISPATCHER_MERGE_WINDOW_MS: i64 = 600_000;
pub const DISPATCHER_DAILY_CAP: i64 = 20;
pub const DISPATCHER_QUIET_START_HOUR: u8 = 23;
pub const DISPATCHER_QUIET_END_HOUR: u8 = 8;
pub const DISPATCHER_BACKOFF_MS: [i64; 3] = [60_000, 300_000, 900_000];
pub const DISPATCHER_MAX_ATTEMPTS: i64 = 4;

/// AO-5: the dispatcher's view of device-local time,
/// derived from SQLite's `localtime` (no new
/// dependency, no unsafe code — the bundled SQLite
/// already links the platform C library). All
/// boundaries are local: the daily cap resets at
/// local midnight, quiet hours are local 23:00–08:00.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DispatcherClock {
    pub hour: u8,
    pub minute: u8,
    /// The instant this clock was derived from — the
    /// due scan's "now" (production: real now; tests:
    /// the fixture's anchor). Keeping it in the clock
    /// makes the whole due pass deterministic under a
    /// fixed clock instead of mixing a fixed hour with
    /// a wall-clock due scan.
    pub now_ms: i64,
    pub day_start_ms: i64,
    pub local_date: String,
    pub today_0800_ms: i64,
    pub tomorrow_0800_ms: i64,
}

impl DispatcherClock {
    pub fn is_quiet(&self) -> bool {
        self.hour >= DISPATCHER_QUIET_START_HOUR || self.hour < DISPATCHER_QUIET_END_HOUR
    }

    /// The next 08:00 after this clock's instant: today
    /// 08:00 if before 08:00, else tomorrow 08:00.
    pub fn next_0800_ms(&self) -> i64 {
        if self.hour < DISPATCHER_QUIET_END_HOUR {
            self.today_0800_ms
        } else {
            self.tomorrow_0800_ms
        }
    }

    /// Deterministic fixture for tests: a clock pinned
    /// to (`hour`, `minute`) on the local day containing
    /// `now_ms`, where "local" is the fixture's own
    /// day (midnight = `now_ms` rounded down to a whole
    /// UTC day). The production path never builds a
    /// clock this way — it always derives via
    /// `dispatcher_clock` (SQLite localtime). The date
    /// uses the days-to-civil algorithm (Howard
    /// Hinnant, public domain), verified against
    /// Python's datetime for epoch 0 and 2026-11-26/27.
    pub fn fixed_for_test(hour: u8, minute: u8, now_ms: i64) -> Self {
        let day_start_ms = now_ms - now_ms.rem_euclid(86_400_000);
        let days = day_start_ms / 86_400_000;
        let (year, month, day) = civil_from_days(days);
        DispatcherClock {
            hour,
            minute,
            now_ms,
            day_start_ms,
            local_date: format!("{year:04}-{month:02}-{day:02}"),
            today_0800_ms: day_start_ms + 28_800_000,
            tomorrow_0800_ms: day_start_ms + 115_200_000,
        }
    }
}

fn civil_from_days(days: i64) -> (i64, u32, u32) {
    let z = days + 719_468;
    let era = z.div_euclid(146_097);
    let doe = (z - era * 146_097) as u64;
    let yoe = (doe - doe / 1_460 + doe / 36_524 - doe / 146_096) / 365;
    let y = yoe as i64 + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = (doy - (153 * mp + 2) / 5 + 1) as u32;
    let m = if mp < 10 { mp + 3 } else { mp - 9 } as u32;
    (if m <= 2 { y + 1 } else { y }, m, d)
}

/// AO-5: derive the dispatcher's clock from
/// `now_ms` via SQLite localtime — one query, all
/// fields. The `start of day` / `+8 hours` /
/// `+1 day` modifiers make the 08:00 boundaries
/// exact across DST transitions (no ms addition on
/// a local midnight). The trailing `utc` modifier
/// is load-bearing, not cosmetic: after `localtime`
/// the value is the local wall-clock reading, and
/// `start of day` truncates THAT — `%s` would then
/// read local midnight as if it were UTC, shifting
/// every boundary late by the UTC offset (verified
/// firsthand: under TZ=Pacific/Tongatapu the
/// un-`utc` query put "today 08:00" 13 h late, and
/// the live HTTP check caught the hold landing on
/// it). `utc` shifts back to the true instant.
pub fn dispatcher_clock(conn: &Connection, now_ms: i64) -> Result<DispatcherClock, String> {
    let (hour, minute, now_ms_out, day_start_ms, local_date, today_0800_ms, tomorrow_0800_ms) = conn
        .query_row(
            "SELECT CAST(strftime('%H', ?1/1000, 'unixepoch', 'localtime') AS INTEGER), CAST(strftime('%M', ?1/1000, 'unixepoch', 'localtime') AS INTEGER), ?1, CAST(strftime('%s', ?1/1000, 'unixepoch', 'localtime', 'start of day', 'utc') AS INTEGER) * 1000, CAST(strftime('%Y-%m-%d', ?1/1000, 'unixepoch', 'localtime') AS TEXT), CAST(strftime('%s', ?1/1000, 'unixepoch', 'localtime', 'start of day', '+8 hours', 'utc') AS INTEGER) * 1000, CAST(strftime('%s', ?1/1000, 'unixepoch', 'localtime', 'start of day', '+1 day', '+8 hours', 'utc') AS INTEGER) * 1000",
            params![now_ms],
            |row| {
                Ok((
                    row.get::<_, i64>(0)?,
                    row.get::<_, i64>(1)?,
                    row.get::<_, i64>(2)?,
                    row.get::<_, i64>(3)?,
                    row.get::<_, String>(4)?,
                    row.get::<_, i64>(5)?,
                    row.get::<_, i64>(6)?,
                ))
            },
        )
        .map_err(err)?;
    Ok(DispatcherClock {
        hour: hour as u8,
        minute: minute as u8,
        now_ms: now_ms_out,
        day_start_ms,
        local_date,
        today_0800_ms,
        tomorrow_0800_ms,
    })
}

/// AO-5: user-visible deliveries today — the count
/// of `outbox.sent` events since local midnight.
/// Folded rows carry `outbox.merged`, not
/// `outbox.sent`, so a merged delivery counts once
/// (the survivor); a digest counts once (its own
/// sent event). Manual delivers also append
/// `outbox.sent`, so they count too.
pub fn dispatcher_sent_today(conn: &Connection, day_start_ms: i64) -> Result<i64, String> {
    conn.query_row(
        "SELECT COUNT(*) FROM events WHERE aggregate_kind = 'outbox' AND event_type = 'outbox.sent' AND CAST(created_ms AS INTEGER) >= ?1",
        params![day_start_ms],
        |row| row.get(0),
    )
    .map_err(err)
}

/// AO-5 (AO5-J1): the merge key. "Session" is the
/// summary's `session_id` when present; today's rows
/// carry none, so they share the default (empty)
/// session — AO-3 rows that carry a session_id will
/// group tighter, with no code change here. "Topic"
/// is the summary's `topic`, else `kind`, else
/// `status`, else the whole summary JSON.
fn outbox_merge_key(row: &OutboxRow) -> (String, String, String) {
    let summary: serde_json::Value =
        serde_json::from_str(&row.payload_summary_json).unwrap_or(serde_json::Value::Null);
    let session = summary
        .get("session_id")
        .and_then(|v| v.as_str())
        .map(|s| s.to_string())
        .unwrap_or_default();
    let topic = summary
        .get("topic")
        .and_then(|v| v.as_str())
        .map(|s| s.to_string())
        .or_else(|| {
            summary
                .get("kind")
                .and_then(|v| v.as_str())
                .map(|s| s.to_string())
        })
        .or_else(|| {
            summary
                .get("status")
                .and_then(|v| v.as_str())
                .map(|s| s.to_string())
        })
        .unwrap_or_else(|| row.payload_summary_json.clone());
    (row.destination_kind.clone(), session, topic)
}

/// AO-5: the pass plan — a pure function of the
/// candidate rows, today's sent count, and the
/// clock, so tests can pin it without a database.
/// Each candidate lands in exactly one list.
/// Order is preserved: delivery order is input order.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct DeliveryPlan {
    pub deliver: Vec<String>,
    pub fold: Vec<(String, String)>,
    pub hold: Vec<String>,
}

pub fn plan_outbox_delivery(
    rows: &[OutboxRow],
    sent_today: i64,
    clock: &DispatcherClock,
) -> DeliveryPlan {
    let mut plan = DeliveryPlan::default();
    if clock.is_quiet() {
        plan.hold = rows.iter().map(|r| r.outbox_id.clone()).collect();
        return plan;
    }
    // Group mergeable rows by key in input order. A
    // row joins the open group for its key only within
    // the merge window of that group's first row
    // (AO5-J1); a later row starts a new group. Only
    // `local_notification` rows merge (AO5-J2): folding
    // an `imessage_send` row would silently drop a
    // user message, so each message is its own group.
    struct Group<'a> {
        survivor: &'a OutboxRow,
        first_created_ms: i64,
        folds: Vec<&'a OutboxRow>,
    }
    let mut groups: Vec<Group<'_>> = Vec::new();
    for row in rows {
        let key = if row.destination_kind == "local_notification" {
            Some(outbox_merge_key(row))
        } else {
            None
        };
        let mut joined = false;
        if let Some(key) = key {
            for group in groups.iter_mut().rev() {
                if outbox_merge_key(group.survivor) != key {
                    continue;
                }
                if row.created_ms - group.first_created_ms <= DISPATCHER_MERGE_WINDOW_MS {
                    group.folds.push(row);
                    joined = true;
                }
                break;
            }
        }
        if !joined {
            groups.push(Group {
                survivor: row,
                first_created_ms: row.created_ms,
                folds: Vec::new(),
            });
        }
    }
    // The cap counts user-visible deliveries: each
    // delivered survivor counts 1, folded rows count
    // 0. A group whose survivor is over the cap holds
    // whole (its folds cannot merge into a delivery
    // that never happens).
    let mut delivered_count = sent_today;
    for group in groups {
        if delivered_count >= DISPATCHER_DAILY_CAP {
            plan.hold.push(group.survivor.outbox_id.clone());
            for folded in group.folds {
                plan.hold.push(folded.outbox_id.clone());
            }
        } else {
            plan.deliver.push(group.survivor.outbox_id.clone());
            for folded in group.folds {
                plan.fold
                    .push((folded.outbox_id.clone(), group.survivor.outbox_id.clone()));
            }
            delivered_count += 1;
        }
    }
    plan
}

/// AO-5: mark a pending row resolved by a merge —
// status `sent` (AO5-J3: "sent" means resolved by
// delivery, direct or merged), attempts + 1, and an
// `outbox.merged` event naming the survivor, so the
// audit log distinguishes a folded row from a
// directly delivered one. Non-pending rows are
// returned unchanged (the `set_outbox_status`
// precedent).
pub fn mark_outbox_merged(
    conn: &mut Connection,
    outbox_id: &str,
    merged_into: &str,
) -> Result<Option<OutboxRow>, String> {
    let tx = conn.transaction().map_err(err)?;
    let row = mark_outbox_merged_tx(&tx, outbox_id, merged_into)?;
    tx.commit().map_err(err)?;
    Ok(row)
}

fn mark_outbox_merged_tx(
    tx: &rusqlite::Transaction<'_>,
    outbox_id: &str,
    merged_into: &str,
) -> Result<Option<OutboxRow>, String> {
    let current: Option<OutboxRow> = tx
        .query_row(
            "SELECT outbox_id, execution_id, payload_summary_json, destination_kind, status, attempts, dedup_key, created_ms, updated_at_ms, deliver_at_ms FROM outbox WHERE outbox_id = ?1",
            params![outbox_id],
            outbox_from_row,
        )
        .optional()
        .map_err(err)?;
    let Some(mut row) = current else {
        return Ok(None);
    };
    if row.status != "pending" {
        return Ok(Some(row));
    }
    let now = now_ms() as i64;
    tx.execute(
        "UPDATE outbox SET status = 'sent', attempts = attempts + 1, updated_at_ms = ?1 WHERE outbox_id = ?2",
        params![now, outbox_id],
    )
    .map_err(err)?;
    row.status = "sent".to_string();
    row.attempts += 1;
    row.updated_at_ms = now;
    let mut payload = serde_json::to_value(&row).map_err(|e| e.to_string())?;
    payload["merged_into"] = serde_json::Value::String(merged_into.to_string());
    let payload = serde_json::to_string(&payload).map_err(|e| e.to_string())?;
    append_event(tx, "outbox", outbox_id, "outbox.merged", &payload, "unknown", now, 1)?;
    Ok(Some(row))
}

/// AO-5: the transaction-level due-time write,
/// shared by the manual `schedule_outbox` route and
/// the Dispatcher holds (both append one
/// `outbox.rescheduled` event carrying the post-state
/// row). Pending-only, like every other outbox write.
fn set_outbox_due_tx(
    tx: &rusqlite::Transaction<'_>,
    outbox_id: &str,
    deliver_at_ms: i64,
) -> Result<Option<OutboxRow>, String> {
    let current: Option<OutboxRow> = tx
        .query_row(
            "SELECT outbox_id, execution_id, payload_summary_json, destination_kind, status, attempts, dedup_key, created_ms, updated_at_ms, deliver_at_ms FROM outbox WHERE outbox_id = ?1",
            params![outbox_id],
            outbox_from_row,
        )
        .optional()
        .map_err(err)?;
    let Some(mut row) = current else {
        return Ok(None);
    };
    if row.status != "pending" {
        return Ok(Some(row));
    }
    let now = now_ms() as i64;
    tx.execute(
        "UPDATE outbox SET deliver_at_ms = ?1, updated_at_ms = ?2 WHERE outbox_id = ?3",
        params![deliver_at_ms, now, outbox_id],
    )
    .map_err(err)?;
    row.deliver_at_ms = Some(deliver_at_ms);
    row.updated_at_ms = now;
    let payload = serde_json::to_string(&row).map_err(|e| e.to_string())?;
    append_event(tx, "outbox", outbox_id, "outbox.rescheduled", &payload, "unknown", now, 1)?;
    Ok(Some(row))
}

/// AO-5: hold one pending row to a due time
/// (connection-level wrapper for the deliverers).
pub fn defer_outbox(
    conn: &mut Connection,
    outbox_id: &str,
    deliver_at_ms: i64,
) -> Result<Option<OutboxRow>, String> {
    let tx = conn.transaction().map_err(err)?;
    let row = set_outbox_due_tx(&tx, outbox_id, deliver_at_ms)?;
    tx.commit().map_err(err)?;
    Ok(row)
}

/// AO-5: one failed delivery attempt. Attempts + 1.
/// The 1st/2nd/3rd failures reschedule the row to
/// now + 1/5/15 minutes (still pending, one
/// `outbox.rescheduled` event); the 4th failure
/// marks it failed (one `outbox.failed` event, via
/// the same `set_outbox_status` path as every other
/// terminal transition). A non-pending row is
/// returned unchanged and consumes no attempt.
pub fn fail_outbox_with_backoff(
    conn: &mut Connection,
    outbox_id: &str,
    now_ms: i64,
) -> Result<Option<OutboxRow>, String> {
    let tx = conn.transaction().map_err(err)?;
    let current: Option<OutboxRow> = tx
        .query_row(
            "SELECT outbox_id, execution_id, payload_summary_json, destination_kind, status, attempts, dedup_key, created_ms, updated_at_ms, deliver_at_ms FROM outbox WHERE outbox_id = ?1",
            params![outbox_id],
            outbox_from_row,
        )
        .optional()
        .map_err(err)?;
    let Some(row) = current else {
        return Ok(None);
    };
    if row.status != "pending" {
        return Ok(Some(row));
    }
    let attempts = row.attempts + 1;
    if attempts >= DISPATCHER_MAX_ATTEMPTS {
        let row = set_outbox_status(&tx, outbox_id, "failed", "outbox.failed")?;
        tx.commit().map_err(err)?;
        return Ok(row);
    }
    let delay = DISPATCHER_BACKOFF_MS[(attempts - 1) as usize];
    let due = now_ms + delay;
    let now = now_ms;
    tx.execute(
        "UPDATE outbox SET attempts = attempts + 1, deliver_at_ms = ?1, updated_at_ms = ?2 WHERE outbox_id = ?3",
        params![due, now, outbox_id],
    )
    .map_err(err)?;
    let mut row = row;
    row.attempts = attempts;
    row.deliver_at_ms = Some(due);
    row.updated_at_ms = now;
    let payload = serde_json::to_string(&row).map_err(|e| e.to_string())?;
    append_event(&tx, "outbox", outbox_id, "outbox.rescheduled", &payload, "unknown", now, 1)?;
    tx.commit().map_err(err)?;
    Ok(Some(row))
}

/// AO-5: the morning digest. After 08:00, pending
/// `local_notification` rows deferred to today's
/// 08:00 fold into one digest row — but only when
/// there are at least 2 (a single row is delivered
/// directly, no digest needed). The digest insert
/// and the folds commit in one transaction, so the
/// folded rows are never marked sent without a
/// durable digest row behind them. The digest row's
/// summary is ids + count only (no content); its
/// dedup key is `digest:<local date>`, so a second
/// call the same day folds further rows into the
/// existing digest instead of creating a second one
/// (the summary then lists only the first batch —
/// the `outbox.merged` events are the authoritative
/// record of what folded where). The digest row is
/// itself an immediate row: the event channel
/// delivers it on a later tick, subject to the same
/// gates (including the daily cap). Never runs
/// during quiet hours (AO5-J5).
pub fn create_morning_digest(
    conn: &mut Connection,
    clock: &DispatcherClock,
) -> Result<Option<OutboxRow>, String> {
    if clock.is_quiet() {
        return Ok(None);
    }
    let tx = conn.transaction().map_err(err)?;
    let due = {
        let mut stmt = tx
            .prepare("SELECT outbox_id, execution_id, payload_summary_json, destination_kind, status, attempts, dedup_key, created_ms, updated_at_ms, deliver_at_ms FROM outbox WHERE status = 'pending' AND destination_kind = 'local_notification' AND CAST(deliver_at_ms AS INTEGER) = ?1 ORDER BY seq ASC")
            .map_err(err)?;
        let rows = stmt
            .query_map(params![clock.today_0800_ms], outbox_from_row)
            .map_err(err)?
            .collect::<Result<Vec<_>, _>>()
            .map_err(err)?;
        rows
    };
    if due.len() < 2 {
        return Ok(None);
    }
    let ids: Vec<String> = due.iter().map(|r| r.outbox_id.clone()).collect();
    let summary = canonical_json(&serde_json::json!({
        "kind": "digest",
        "date": clock.local_date,
        "count": due.len(),
        "outbox_ids": ids,
    }));
    let (digest, _) = enqueue_outbox_kind_tx(
        &tx,
        "dispatcher",
        &summary,
        "local_notification",
        &format!("digest:{}", clock.local_date),
        None,
    )?;
    for row in &due {
        mark_outbox_merged_tx(&tx, &row.outbox_id, &digest.outbox_id)?;
    }
    tx.commit().map_err(err)?;
    Ok(Some(digest))
}
/// No serde derives on purpose — the body must never be
/// serialized into an event payload, an HTTP response,
/// or an export; it is read only by the delivery execute
/// (which hands it straight to the send implementation).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ScheduledIMessageSendRow {
    pub outbox_id: String,
    pub thread_id: String,
    pub body: String,
    pub body_hash: String,
    pub idempotency_key: String,
    pub approval_id: String,
    pub created_ms: i64,
}

fn scheduled_send_from_row(row: &rusqlite::Row<'_>) -> rusqlite::Result<ScheduledIMessageSendRow> {
    Ok(ScheduledIMessageSendRow {
        outbox_id: row.get(0)?,
        thread_id: row.get(1)?,
        body: row.get(2)?,
        body_hash: row.get(3)?,
        idempotency_key: row.get(4)?,
        approval_id: row.get(5)?,
        created_ms: row.get(6)?,
    })
}

const SCHEDULED_SEND_COLS: &str =
    "outbox_id, thread_id, body, body_hash, idempotency_key, approval_id, created_ms";

fn insert_scheduled_imessage_send_tx(
    tx: &rusqlite::Transaction<'_>,
    outbox_id: &str,
    thread_id: &str,
    body: &str,
    body_hash: &str,
    idempotency_key: &str,
    approval_id: &str,
) -> Result<(), String> {
    let now = now_ms() as i64;
    tx.execute(
        &format!(
            "INSERT INTO scheduled_imessage_sends ({SCHEDULED_SEND_COLS}) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)"
        ),
        params![outbox_id, thread_id, body, body_hash, idempotency_key, approval_id, now],
    )
    .map_err(err)?;
    Ok(())
}

/// One scheduled-send body row by Outbox id, if any.
pub fn get_scheduled_imessage_send(
    conn: &Connection,
    outbox_id: &str,
) -> Result<Option<ScheduledIMessageSendRow>, String> {
    conn.query_row(
        &format!("SELECT {SCHEDULED_SEND_COLS} FROM scheduled_imessage_sends WHERE outbox_id = ?1"),
        params![outbox_id],
        scheduled_send_from_row,
    )
    .optional()
    .map_err(err)
}

/// Delete one scheduled-send body row (idempotent: a
/// missing row is a no-op). Called when its Outbox row
/// reaches `sent` — never on failure (a failed row keeps
/// its body for a manual requeue).
pub fn delete_scheduled_imessage_send(
    conn: &mut Connection,
    outbox_id: &str,
) -> Result<(), String> {
    conn.execute(
        "DELETE FROM scheduled_imessage_sends WHERE outbox_id = ?1",
        params![outbox_id],
    )
    .map_err(err)?;
    Ok(())
}

/// One Outbox row by dedup key, if any. The schedule
/// path checks this BEFORE consuming the approval: a
/// second schedule with the same key replays the first
/// row (same content) or 409s (different content)
/// without burning the new approval.
pub fn get_outbox_by_dedup_key(
    conn: &Connection,
    dedup_key: &str,
) -> Result<Option<OutboxRow>, String> {
    conn.query_row(
        "SELECT outbox_id, execution_id, payload_summary_json, destination_kind, status, attempts, dedup_key, created_ms, updated_at_ms, deliver_at_ms FROM outbox WHERE dedup_key = ?1",
        params![dedup_key],
        outbox_from_row,
    )
    .optional()
    .map_err(err)
}

/// D1-3 C-2: enqueue one `imessage_send` Outbox row plus
/// its body row in ONE transaction. The dedup key is the
/// send's `idempotency_key`: a row with the same key
/// already present is returned with `created = false`
/// (the caller compares `body_hash` for the
/// conflict/replay decision) — no second row, no second
/// body row, no second event. The Outbox row's
/// `payload_summary_json` carries ids + hashes only,
/// never the body.
#[allow(clippy::too_many_arguments)]
pub fn enqueue_scheduled_imessage_send(
    conn: &mut Connection,
    execution_id: &str,
    payload_summary_json: &str,
    deliver_at_ms: i64,
    thread_id: &str,
    body: &str,
    body_hash: &str,
    idempotency_key: &str,
    approval_id: &str,
) -> Result<(OutboxRow, bool), String> {
    let tx = conn.transaction().map_err(err)?;
    let (row, created) = enqueue_outbox_kind_tx(
        &tx,
        execution_id,
        payload_summary_json,
        "imessage_send",
        idempotency_key,
        Some(deliver_at_ms),
    )?;
    if created {
        insert_scheduled_imessage_send_tx(
            &tx,
            &row.outbox_id,
            thread_id,
            body,
            body_hash,
            idempotency_key,
            approval_id,
        )?;
    }
    tx.commit().map_err(err)?;
    Ok((row, created))
}

// --- D1-3: event_cursors + the Outbox consumer ---
//
// The consumer (`outbox-deliverer`) reads the event log
// from its cursor and delivers every `outbox.enqueued`
// or `outbox.requeued` row it has not seen yet. Cursor
// advance and the delivery side effects commit in ONE
// transaction, so the cursor can never run ahead of the
// effect (a crash before commit replays from the old
// cursor) nor lag behind it without an idempotent replay
// (re-delivering an already `sent` row is a no-op:
// `set_outbox_status` returns the row unchanged and
// appends no second event). Event id + consumer name is
// the idempotency key.
//
// A `requeued` event is a delivery trigger too: the
// operator's requeue is the manual decision, and the next
// tick carries the delivery out — "no auto-retry" (plan §4,
// Q-D1-33) means a `failed` row is never retried on its
// own, not that a requeued row needs a second manual call.
// A requeued row is equally deliverable through the manual
// `POST /outbox/{id}/deliver` route; whichever runs first
// wins, the other is a no-op.
//
// The consumer deliberately does NOT call `deliver_outbox`
// / `deliver_outbox_via_log_sink`: those open their own
// transactions, which cannot run inside the consumer's.
// The delivery state machine is the same (`set_outbox_status`
// to `sent`, which appends the `outbox.sent` event), and the
// log line below is printed after commit, in the same
// format, so log and state cannot split.
//
// Timed delivery is NOT here: it hooks on after
// E2-D batch 2 lands (Q-D1-35). — D1-3 C-1 landed it:
// the event channel above skips timed rows (the guard
// in `consume_outbox_events`), and the row scan
// (`due_outbox_rows`, driven by
// `AppState::deliver_due_outbox` on the same sweeper
// tick) delivers them when due.

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct EventCursorRow {
    pub consumer_name: String,
    pub last_event_id: i64,
    pub updated_ms: i64,
    pub origin_device_id: String,
}

/// The consumer's high-water mark, 0 when it has never run.
pub fn get_event_cursor(conn: &Connection, consumer_name: &str) -> Result<i64, String> {
    let last: Option<i64> = conn
        .query_row(
            "SELECT last_event_id FROM event_cursors WHERE consumer_name = ?1",
            params![consumer_name],
            |row| row.get(0),
        )
        .optional()
        .map_err(err)?;
    Ok(last.unwrap_or(0))
}

pub fn list_event_cursors(conn: &Connection) -> Result<Vec<EventCursorRow>, String> {
    let mut stmt = conn
        .prepare("SELECT consumer_name, last_event_id, updated_ms, origin_device_id FROM event_cursors ORDER BY consumer_name ASC")
        .map_err(err)?;
    let rows = stmt
        .query_map([], |row| {
            Ok(EventCursorRow {
                consumer_name: row.get(0)?,
                last_event_id: row.get(1)?,
                updated_ms: row.get(2)?,
                origin_device_id: row.get(3)?,
            })
        })
        .map_err(err)?
        .collect::<Result<Vec<_>, _>>()
        .map_err(err)?;
    Ok(rows)
}

/// Advance the cursor and deliver every unseen
/// `outbox.enqueued` / `outbox.requeued` row, in one
/// transaction. Returns the rows delivered in this run
/// (empty when there is nothing new — the cursor is not
/// written in that case, so a no-op run leaves the row
/// untouched).
pub fn consume_outbox_events(
    conn: &mut Connection,
    consumer_name: &str,
    origin_device_id: &str,
) -> Result<Vec<OutboxRow>, String> {
    consume_outbox_events_with_clock(conn, consumer_name, origin_device_id, None)
}

/// AO-5: the event channel with the Dispatcher gates.
/// `clock_override` is the test seam: `None` derives
/// the real device-local clock (production path);
/// tests pass a fixed clock so delivery does not
/// depend on the wall-clock hour the suite runs in.
/// The gates run once over the whole pass's candidate
/// set (pending + immediate rows only — the D1-3 C-1
/// dual-channel split is unchanged: a timed row is
/// skipped here and the cursor still advances past
/// its enqueued event). Held rows are deferred to
/// the next 08:00 (they become timed rows owned by
/// the due scan); folded rows resolve as merged;
/// survivors are delivered as before. Cursor advance
/// + all writes commit in one transaction.
pub fn consume_outbox_events_with_clock(
    conn: &mut Connection,
    consumer_name: &str,
    origin_device_id: &str,
    clock_override: Option<&DispatcherClock>,
) -> Result<Vec<OutboxRow>, String> {
    let tx = conn.transaction().map_err(err)?;
    let last: i64 = tx
        .query_row(
            "SELECT last_event_id FROM event_cursors WHERE consumer_name = ?1",
            params![consumer_name],
            |row| row.get(0),
        )
        .optional()
        .map_err(err)?
        .unwrap_or(0);
    let events: Vec<(i64, String, String, String)> = {
        let mut stmt = tx
            .prepare("SELECT id, aggregate_kind, aggregate_id, event_type FROM events WHERE id > ?1 ORDER BY id ASC")
            .map_err(err)?;
        let rows = stmt
            .query_map(params![last], |row| {
                Ok((
                    row.get::<_, i64>(0)?,
                    row.get::<_, String>(1)?,
                    row.get::<_, String>(2)?,
                    row.get::<_, String>(3)?,
                ))
            })
            .map_err(err)?
            .collect::<Result<Vec<_>, _>>()
            .map_err(err)?;
        rows
    };
    if events.is_empty() {
        return Ok(Vec::new());
    }
    let max_id = events.last().map(|(id, _, _, _)| *id).unwrap_or(last);
    let mut candidates: Vec<OutboxRow> = Vec::new();
    for (_, kind, aggregate_id, event_type) in &events {
        if kind != "outbox" || (event_type != "outbox.enqueued" && event_type != "outbox.requeued") {
            continue;
        }
        // D1-3 C-1 dual-channel split: the event channel
        // owns immediate rows only (`deliver_at_ms IS
        // NULL`). A timed row is skipped here — the cursor
        // still advances past its enqueued event (the
        // row scan owns it from then on, so a row whose
        // event the cursor has passed is never lost).
        let (pending, timed): (bool, bool) = tx
            .query_row(
                "SELECT status = 'pending', deliver_at_ms IS NOT NULL FROM outbox WHERE outbox_id = ?1",
                params![aggregate_id],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .optional()
            .map_err(err)?
            .unwrap_or((false, false));
        if !pending || timed {
            continue;
        }
        if let Some(row) = tx
            .query_row(
                "SELECT outbox_id, execution_id, payload_summary_json, destination_kind, status, attempts, dedup_key, created_ms, updated_at_ms, deliver_at_ms FROM outbox WHERE outbox_id = ?1",
                params![aggregate_id],
                outbox_from_row,
            )
            .optional()
            .map_err(err)?
        {
            candidates.push(row);
        }
    }
    let now = now_ms() as i64;
    let clock = match clock_override {
        Some(clock) => clock.clone(),
        None => dispatcher_clock(&tx, now)?,
    };
    let sent_today = dispatcher_sent_today(&tx, clock.day_start_ms)?;
    let plan = plan_outbox_delivery(&candidates, sent_today, &clock);
    for outbox_id in &plan.hold {
        set_outbox_due_tx(&tx, outbox_id, clock.next_0800_ms())?;
    }
    for (folded_id, survivor_id) in &plan.fold {
        mark_outbox_merged_tx(&tx, folded_id, survivor_id)?;
    }
    let mut delivered: Vec<OutboxRow> = Vec::new();
    for outbox_id in &plan.deliver {
        if let Some(row) = set_outbox_status(&tx, outbox_id, "sent", "outbox.sent")? {
            delivered.push(row);
        }
    }
    tx.execute(
        "INSERT INTO event_cursors (consumer_name, last_event_id, updated_ms, origin_device_id)
         VALUES (?1, ?2, ?3, ?4)
         ON CONFLICT(consumer_name) DO UPDATE SET last_event_id = excluded.last_event_id, updated_ms = excluded.updated_ms, origin_device_id = excluded.origin_device_id",
        params![consumer_name, max_id, now, origin_device_id],
    )
    .map_err(err)?;
    tx.commit().map_err(err)?;
    for row in &delivered {
        eprintln!(
            "outbox local_notification delivered: execution {} summary {}",
            row.execution_id, row.payload_summary_json
        );
    }
    Ok(delivered)
}

// --- P0-E tables: test-seam inserts only (no production driver) ---
//
// P0-E drives these tables through the transactional functions
// further below (recovery scan, takeover, transition, snapshot
// creation); the seams stay for unit-level tests. Row structs
// are Serialize so event payloads and HTTP responses can carry
// the post-state row verbatim.

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct AssignmentRow {
    pub assignment_id: String,
    pub execution_id: Option<String>,
    pub worker_session_id: Option<String>,
    pub origin_device_id: String,
    pub status: String,
    pub detail: Option<String>,
    pub lease_expires_ms: Option<i64>,
    pub heartbeat_ms: Option<i64>,
    pub schema_version: i64,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct WorkerSessionRow {
    pub worker_session_id: String,
    pub origin_device_id: String,
    pub status: String,
    /// P0-E scan / shutdown note ("process ended" /
    /// "clean shutdown"); NULL for rows that never ended that
    /// way. Added as a nullable column, not a v2 migration.
    pub detail: Option<String>,
    pub schema_version: i64,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct CheckpointRow {
    pub checkpoint_id: String,
    pub execution_id: Option<String>,
    pub execution_seq: i64,
    pub kind: String,
    pub payload_json: String,
    pub origin_device_id: String,
    pub schema_version: i64,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct SnapshotRow {
    pub snapshot_id: String,
    pub content_sha256: String,
    pub files_root: String,
    pub connector_ids_json: String,
    pub device_ids_json: String,
    pub policy_binding_ids_json: String,
    pub memory_scope: String,
    pub instruction_digest: String,
    pub origin_device_id: String,
    pub schema_version: i64,
    /// P3-A: frozen binding (NULL when the execution is
    /// unbound): the Location id, the Worktree id, and the
    /// Location's root_sha256 fingerprint.
    pub binding_location_id: Option<String>,
    pub binding_worktree_id: Option<String>,
    pub binding_root_digest: Option<String>,
}

fn seam_seq(conn: &Connection, table: &str, id: &str) -> Result<i64, String> {
    let suffix = id_suffix(id);
    if suffix > 0 {
        return Ok(suffix);
    }
    let max: Option<i64> = conn
        .query_row(&format!("SELECT MAX(seq) FROM {table}"), [], |row| row.get(0))
        .map_err(err)?;
    Ok(max.unwrap_or(0) + 1)
}

/// Test seam: insert an assignment row directly. P0-D leaves
/// lease / heartbeat columns empty in production; the seam may
/// set them to prove the columns exist. No production event.
pub fn insert_assignment(conn: &mut Connection, row: &AssignmentRow) -> Result<(), String> {
    let seq = seam_seq(conn, "assignments", &row.assignment_id)?;
    let now = now_ms() as i64;
    conn.execute(
        "INSERT INTO assignments (seq, assignment_id, execution_id, worker_session_id, origin_device_id, status, detail, lease_expires_ms, heartbeat_ms, schema_version, created_ms, updated_at_ms)
         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?11)",
        params![seq, row.assignment_id, row.execution_id, row.worker_session_id, row.origin_device_id, row.status, row.detail, row.lease_expires_ms, row.heartbeat_ms, row.schema_version, now],
    )
    .map_err(err)?;
    Ok(())
}

pub fn insert_worker_session(conn: &mut Connection, row: &WorkerSessionRow) -> Result<(), String> {
    let seq = seam_seq(conn, "worker_sessions", &row.worker_session_id)?;
    let now = now_ms() as i64;
    conn.execute(
        "INSERT INTO worker_sessions (seq, worker_session_id, origin_device_id, status, detail, schema_version, created_ms, updated_at_ms)
         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?7)",
        params![seq, row.worker_session_id, row.origin_device_id, row.status, row.detail, row.schema_version, now],
    )
    .map_err(err)?;
    Ok(())
}

pub fn insert_checkpoint(conn: &mut Connection, row: &CheckpointRow) -> Result<(), String> {
    let seq = seam_seq(conn, "checkpoints", &row.checkpoint_id)?;
    let now = now_ms() as i64;
    conn.execute(
        "INSERT INTO checkpoints (seq, checkpoint_id, execution_id, execution_seq, kind, payload_json, origin_device_id, schema_version, created_ms)
         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9)",
        params![seq, row.checkpoint_id, row.execution_id, row.execution_seq, row.kind, row.payload_json, row.origin_device_id, row.schema_version, now],
    )
    .map_err(err)?;
    Ok(())
}

pub fn insert_snapshot(conn: &mut Connection, row: &SnapshotRow) -> Result<(), String> {
    let seq = seam_seq(conn, "workspace_snapshots", &row.snapshot_id)?;
    let now = now_ms() as i64;
    conn.execute(
        "INSERT INTO workspace_snapshots (seq, snapshot_id, content_sha256, files_root, connector_ids_json, device_ids_json, policy_binding_ids_json, memory_scope, instruction_digest, origin_device_id, schema_version, binding_location_id, binding_worktree_id, binding_root_digest, created_ms)
         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13, ?14, ?15)",
        params![seq, row.snapshot_id, row.content_sha256, row.files_root, row.connector_ids_json, row.device_ids_json, row.policy_binding_ids_json, row.memory_scope, row.instruction_digest, row.origin_device_id, row.schema_version, row.binding_location_id, row.binding_worktree_id, row.binding_root_digest, now],
    )
    .map_err(err)?;
    Ok(())
}

pub fn count_table(conn: &Connection, table: &str) -> Result<i64, String> {
    conn.query_row(&format!("SELECT COUNT(*) FROM {table}"), [], |row| row.get(0))
        .map_err(err)
}

/// Test-only integrity check. Production startup never runs
/// this (cost); a damaged DB surfaces as fail-closed errors.
pub fn integrity_check(conn: &Connection) -> Result<String, String> {
    conn.query_row("PRAGMA integrity_check", [], |row| row.get::<_, String>(0))
        .map_err(err)
}

/// D2 shadow comparison (test seam, never a production route):
/// folded JSONL rows vs SQLite rows, field by field. Returns
/// human-readable mismatches; empty means shadow == JSONL.
#[derive(Debug, Default, PartialEq, Eq)]
pub struct ShadowReport {
    pub mismatches: Vec<String>,
}

pub fn shadow_compare(
    conn: &Connection,
    executions: &[ExecutionFileRecord],
    effects: &[EffectFileRecord],
    approvals: &[ApprovalFileRecord],
) -> Result<ShadowReport, String> {
    let mut report = ShadowReport::default();
    let sqlite_executions = list_executions(conn)?;
    let folded_executions = fold_executions(executions);
    for row in &folded_executions {
        match sqlite_executions.iter().find(|r| r.execution_id == row.execution_id) {
            Some(found) if found == row => {}
            Some(found) => report.mismatches.push(format!(
                "execution {} differs: jsonl {found:?} vs sqlite {row:?}",
                row.execution_id
            )),
            None => report
                .mismatches
                .push(format!("execution {} missing in sqlite", row.execution_id)),
        }
    }
    let sqlite_effects = list_effects(conn)?;
    for row in &fold_effects(effects) {
        match sqlite_effects.iter().find(|r| r.effect_id == row.effect_id) {
            Some(found) if found == row => {}
            Some(found) => report.mismatches.push(format!(
                "effect {} differs: jsonl {found:?} vs sqlite {row:?}",
                row.effect_id
            )),
            None => report
                .mismatches
                .push(format!("effect {} missing in sqlite", row.effect_id)),
        }
    }
    let sqlite_approvals = list_approvals(conn)?;
    for row in &fold_approvals(approvals) {
        // D1-2: `version` / `supersedes_version` are
        // assigned by `upsert_approval_tx`, not by the
        // writer — the JSONL record carries None while the
        // stored row carries the assigned version. Compare
        // with both cleared (versioning itself is covered
        // by the fold test + d1_policy P3, which compare
        // payload against row).
        let mut row = row.clone();
        row.version = None;
        row.supersedes_version = None;
        match sqlite_approvals.iter().find(|r| r.tool_call_id == row.tool_call_id) {
            Some(found) => {
                let mut found = found.clone();
                found.version = None;
                found.supersedes_version = None;
                if found != row {
                    report.mismatches.push(format!(
                        "approval {} differs: jsonl {found:?} vs sqlite {row:?}",
                        row.tool_call_id
                    ));
                }
            }
            None => report
                .mismatches
                .push(format!("approval {} missing in sqlite", row.tool_call_id)),
        }
    }
    Ok(report)
}

// --- P0-E: recovery scan, takeover, execution transition,
// workspace-snapshot creation, checkpoints ---
//
// All production writes here are single transactions: the state
// row, its event row and any derived Assignment / Checkpoint
// rows commit together or not at all. Event payloads are
// post-state snapshots, exactly as in P0-D; `fold_matches_tables`
// ignores the `assignment` / `worker_session` / `checkpoint` /
// `workspace_snapshot` aggregate kinds, so the new event types
// cannot break the execution / effect / approval fold — but the
// execution events below (reassigned, transitioned) DO carry the
// full execution record and therefore MUST match the executions
// table row, or the fold fails. Both writers below guarantee
// that by serializing the same record they just wrote.

/// Canonical JSON for snapshot hashing (plan §3.2): object keys
/// sorted recursively, UTF-8, compact, no whitespace. Sorting is
/// done explicitly so the guarantee does not depend on
/// serde_json's map implementation.
pub fn canonical_json(value: &serde_json::Value) -> String {
    match value {
        serde_json::Value::Object(map) => {
            let mut keys: Vec<&String> = map.keys().collect();
            keys.sort();
            let mut out = String::from("{");
            for (i, key) in keys.iter().enumerate() {
                if i > 0 {
                    out.push(',');
                }
                out.push_str(&serde_json::to_string(key).expect("canonical key"));
                out.push(':');
                out.push_str(&canonical_json(&map[*key]));
            }
            out.push('}');
            out
        }
        serde_json::Value::Array(items) => {
            let parts: Vec<String> = items.iter().map(canonical_json).collect();
            format!("[{}]", parts.join(","))
        }
        other => serde_json::to_string(other).expect("canonical value"),
    }
}

/// SHA-256 hex, single implementation for the whole crate
/// (operation_binding owns the hasher).
pub fn sha256_hex(data: &[u8]) -> String {
    crate::operation_binding::sha256_hex(data)
}

/// Content hash of a snapshot row (plan §3.2): canonical JSON
/// of the row's content fields exactly as stored (the *_json
/// fields as strings, not re-parsed), excluding content_sha256
/// itself and the snapshot_id / seq / time columns.
pub fn snapshot_content_sha256(row: &SnapshotRow) -> String {
    let value = serde_json::json!({
        "binding_location_id": row.binding_location_id,
        "binding_root_digest": row.binding_root_digest,
        "binding_worktree_id": row.binding_worktree_id,
        "connector_ids_json": row.connector_ids_json,
        "device_ids_json": row.device_ids_json,
        "files_root": row.files_root,
        "instruction_digest": row.instruction_digest,
        "memory_scope": row.memory_scope,
        "policy_binding_ids_json": row.policy_binding_ids_json,
    });
    sha256_hex(canonical_json(&value).as_bytes())
}

fn execution_from_row(row: &rusqlite::Row<'_>) -> rusqlite::Result<ExecutionFileRecord> {
    Ok(ExecutionFileRecord {
        execution_id: row.get(0)?,
        task_id: row.get(1)?,
        loop_id: row.get(2)?,
        session_id: row.get(3)?,
        worker_session_id: row.get(4)?,
        workspace_snapshot_id: row.get(5)?,
        status: row.get(6)?,
        origin_device_id: row.get(7)?,
        schema_version: row.get::<_, i64>(8)? as u64,
        // D1-1: NULL for executions created before the v5
        // backfill (unlinked); the v5 step adds the column.
        goal_id: row.get(9)?,
    })
}

fn effect_from_row(row: &rusqlite::Row<'_>) -> rusqlite::Result<EffectFileRecord> {
    let (recon_result, recon_detail, recon_checked): (Option<String>, Option<String>, Option<i64>) =
        (row.get(9)?, row.get(10)?, row.get(11)?);
    let reconciliation = match (recon_result, recon_checked) {
        (Some(result), Some(checked_ms)) => Some(crate::effect_store::Reconciliation {
            result,
            checked_ms: checked_ms as u64,
            detail: recon_detail,
        }),
        (Some(result), None) => Some(crate::effect_store::Reconciliation {
            result,
            checked_ms: 0,
            detail: recon_detail,
        }),
        _ => None,
    };
    Ok(EffectFileRecord {
        effect_id: row.get(0)?,
        execution_id: row.get(1)?,
        capability: row.get(2)?,
        operation: row.get(3)?,
        scope: row.get(4)?,
        input_digest: row.get(5)?,
        approval_id: row.get(6)?,
        idempotency_key: row.get(7)?,
        status: row.get(8)?,
        reconciliation,
        detail: row.get(12)?,
        origin_device_id: row.get(13)?,
        schema_version: row.get::<_, i64>(14)? as u64,
    })
}

fn assignment_from_row(row: &rusqlite::Row<'_>) -> rusqlite::Result<AssignmentRow> {
    Ok(AssignmentRow {
        assignment_id: row.get(0)?,
        execution_id: row.get(1)?,
        worker_session_id: row.get(2)?,
        origin_device_id: row.get(3)?,
        status: row.get(4)?,
        detail: row.get(5)?,
        lease_expires_ms: row.get(6)?,
        heartbeat_ms: row.get(7)?,
        schema_version: row.get(8)?,
    })
}

fn worker_from_row(row: &rusqlite::Row<'_>) -> rusqlite::Result<WorkerSessionRow> {
    Ok(WorkerSessionRow {
        worker_session_id: row.get(0)?,
        origin_device_id: row.get(1)?,
        status: row.get(2)?,
        detail: row.get(3)?,
        schema_version: row.get(4)?,
    })
}

fn checkpoint_from_row(row: &rusqlite::Row<'_>) -> rusqlite::Result<CheckpointRow> {
    Ok(CheckpointRow {
        checkpoint_id: row.get(0)?,
        execution_id: row.get(1)?,
        execution_seq: row.get(2)?,
        kind: row.get(3)?,
        payload_json: row.get(4)?,
        origin_device_id: row.get(5)?,
        schema_version: row.get(6)?,
    })
}

fn snapshot_from_row(row: &rusqlite::Row<'_>) -> rusqlite::Result<SnapshotRow> {
    Ok(SnapshotRow {
        snapshot_id: row.get(0)?,
        content_sha256: row.get(1)?,
        files_root: row.get(2)?,
        connector_ids_json: row.get(3)?,
        device_ids_json: row.get(4)?,
        policy_binding_ids_json: row.get(5)?,
        memory_scope: row.get(6)?,
        instruction_digest: row.get(7)?,
        origin_device_id: row.get(8)?,
        schema_version: row.get(9)?,
        binding_location_id: row.get(10)?,
        binding_worktree_id: row.get(11)?,
        binding_root_digest: row.get(12)?,
    })
}

const EXECUTION_COLS: &str = "execution_id, task_id, loop_id, session_id, worker_session_id, workspace_snapshot_id, status, origin_device_id, schema_version, goal_id";
const EFFECT_COLS: &str = "effect_id, execution_id, capability, operation, scope, input_digest, approval_id, idempotency_key, status, reconciliation_result, reconciliation_detail, reconciliation_checked_ms, detail, origin_device_id, schema_version";
const ASSIGNMENT_COLS: &str = "assignment_id, execution_id, worker_session_id, origin_device_id, status, detail, lease_expires_ms, heartbeat_ms, schema_version";
const WORKER_COLS: &str = "worker_session_id, origin_device_id, status, detail, schema_version";
const CHECKPOINT_COLS: &str = "checkpoint_id, execution_id, execution_seq, kind, payload_json, origin_device_id, schema_version";
const SNAPSHOT_COLS: &str = "snapshot_id, content_sha256, files_root, connector_ids_json, device_ids_json, policy_binding_ids_json, memory_scope, instruction_digest, origin_device_id, schema_version, binding_location_id, binding_worktree_id, binding_root_digest";

/// One transaction-local seq: the id suffix when the id carries
/// one, else MAX(seq) + 1 (mirrors the seam convention).
fn tx_seq(tx: &rusqlite::Transaction<'_>, table: &str, id: &str) -> Result<i64, String> {
    let suffix = id_suffix(id);
    if suffix > 0 {
        return Ok(suffix);
    }
    let max: Option<i64> = tx
        .query_row(&format!("SELECT MAX(seq) FROM {table}"), [], |row| row.get(0))
        .map_err(err)?;
    Ok(max.unwrap_or(0) + 1)
}

/// Next `prefix-N` id in a table: one past the largest numeric
/// suffix present. Computed inside the caller's transaction, so
/// under the single-writer connection mutex it cannot race.
fn next_prefixed_id(
    tx: &rusqlite::Transaction<'_>,
    table: &str,
    id_col: &str,
    prefix: &str,
) -> Result<String, String> {
    let mut stmt = tx
        .prepare(&format!("SELECT {id_col} FROM {table}"))
        .map_err(err)?;
    let ids = stmt
        .query_map([], |row| row.get::<_, String>(0))
        .map_err(err)?
        .collect::<Result<Vec<String>, _>>()
        .map_err(err)?;
    let max = ids
        .iter()
        .filter_map(|id| id.strip_prefix(prefix)?.parse::<i64>().ok())
        .max()
        .unwrap_or(0);
    Ok(format!("{prefix}{}", max + 1))
}

fn insert_worker_session_tx(
    tx: &rusqlite::Transaction<'_>,
    row: &WorkerSessionRow,
) -> Result<(), String> {
    let seq = tx_seq(tx, "worker_sessions", &row.worker_session_id)?;
    let now = now_ms() as i64;
    tx.execute(
        "INSERT INTO worker_sessions (seq, worker_session_id, origin_device_id, status, detail, schema_version, created_ms, updated_at_ms)
         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?7)",
        params![seq, row.worker_session_id, row.origin_device_id, row.status, row.detail, row.schema_version, now],
    )
    .map_err(err)?;
    Ok(())
}

fn insert_assignment_tx(
    tx: &rusqlite::Transaction<'_>,
    row: &AssignmentRow,
) -> Result<(), String> {
    let seq = tx_seq(tx, "assignments", &row.assignment_id)?;
    let now = now_ms() as i64;
    tx.execute(
        "INSERT INTO assignments (seq, assignment_id, execution_id, worker_session_id, origin_device_id, status, detail, lease_expires_ms, heartbeat_ms, schema_version, created_ms, updated_at_ms)
         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?11)",
        params![seq, row.assignment_id, row.execution_id, row.worker_session_id, row.origin_device_id, row.status, row.detail, row.lease_expires_ms, row.heartbeat_ms, row.schema_version, now],
    )
    .map_err(err)?;
    Ok(())
}

fn insert_checkpoint_tx(
    tx: &rusqlite::Transaction<'_>,
    row: &CheckpointRow,
) -> Result<(), String> {
    let seq = tx_seq(tx, "checkpoints", &row.checkpoint_id)?;
    let now = now_ms() as i64;
    tx.execute(
        "INSERT INTO checkpoints (seq, checkpoint_id, execution_id, execution_seq, kind, payload_json, origin_device_id, schema_version, created_ms)
         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9)",
        params![seq, row.checkpoint_id, row.execution_id, row.execution_seq, row.kind, row.payload_json, row.origin_device_id, row.schema_version, now],
    )
    .map_err(err)?;
    Ok(())
}

fn insert_snapshot_tx(
    tx: &rusqlite::Transaction<'_>,
    row: &SnapshotRow,
) -> Result<(), String> {
    let seq = tx_seq(tx, "workspace_snapshots", &row.snapshot_id)?;
    let now = now_ms() as i64;
    tx.execute(
        "INSERT INTO workspace_snapshots (seq, snapshot_id, content_sha256, files_root, connector_ids_json, device_ids_json, policy_binding_ids_json, memory_scope, instruction_digest, origin_device_id, schema_version, binding_location_id, binding_worktree_id, binding_root_digest, created_ms)
         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13, ?14, ?15)",
        params![seq, row.snapshot_id, row.content_sha256, row.files_root, row.connector_ids_json, row.device_ids_json, row.policy_binding_ids_json, row.memory_scope, row.instruction_digest, row.origin_device_id, row.schema_version, row.binding_location_id, row.binding_worktree_id, row.binding_root_digest, now],
    )
    .map_err(err)?;
    Ok(())
}

fn append_assignment_event(
    tx: &rusqlite::Transaction<'_>,
    event_type: &str,
    row: &AssignmentRow,
) -> Result<i64, String> {
    let payload =
        serde_json::to_string(row).map_err(|e| format!("sqlite: cannot encode assignment: {e}"))?;
    append_event(
        tx,
        "assignment",
        &row.assignment_id,
        event_type,
        &payload,
        &row.origin_device_id,
        now_ms() as i64,
        row.schema_version,
    )
}

fn execution_row_tx(
    tx: &rusqlite::Transaction<'_>,
    execution_id: &str,
) -> Result<Option<ExecutionFileRecord>, String> {
    tx.query_row(
        &format!("SELECT {EXECUTION_COLS} FROM executions WHERE execution_id = ?1"),
        params![execution_id],
        execution_from_row,
    )
    .optional()
    .map_err(err)
}

fn assignment_row_tx(
    tx: &rusqlite::Transaction<'_>,
    assignment_id: &str,
) -> Result<Option<AssignmentRow>, String> {
    tx.query_row(
        &format!("SELECT {ASSIGNMENT_COLS} FROM assignments WHERE assignment_id = ?1"),
        params![assignment_id],
        assignment_from_row,
    )
    .optional()
    .map_err(err)
}

fn execution_seq_tx(tx: &rusqlite::Transaction<'_>, execution_id: &str) -> Result<i64, String> {
    tx.query_row(
        "SELECT seq FROM executions WHERE execution_id = ?1",
        params![execution_id],
        |row| row.get(0),
    )
    .map_err(err)
}

fn worker_row_tx(
    tx: &rusqlite::Transaction<'_>,
    worker_session_id: &str,
) -> Result<Option<WorkerSessionRow>, String> {
    tx.query_row(
        &format!("SELECT {WORKER_COLS} FROM worker_sessions WHERE worker_session_id = ?1"),
        params![worker_session_id],
        worker_from_row,
    )
    .optional()
    .map_err(err)
}

/// Assignments currently driving an execution: status
/// `assigned` or `active`. `lost` and `done` are history, never
/// drivers (plan §2.2 recoverability definition).
fn active_assignments_tx(
    tx: &rusqlite::Transaction<'_>,
    execution_id: &str,
) -> Result<Vec<AssignmentRow>, String> {
    let mut stmt = tx
        .prepare(&format!(
            "SELECT {ASSIGNMENT_COLS} FROM assignments WHERE execution_id = ?1 AND status IN ('assigned', 'active') ORDER BY seq ASC"
        ))
        .map_err(err)?;
    let rows = stmt
        .query_map(params![execution_id], assignment_from_row)
        .map_err(err)?
        .collect::<Result<Vec<_>, _>>()
        .map_err(err)?;
    Ok(rows)
}

fn active_assignments_for_worker_tx(
    tx: &rusqlite::Transaction<'_>,
    worker_session_id: &str,
) -> Result<Vec<AssignmentRow>, String> {
    let mut stmt = tx
        .prepare(&format!(
            "SELECT {ASSIGNMENT_COLS} FROM assignments WHERE worker_session_id = ?1 AND status IN ('assigned', 'active') ORDER BY seq ASC"
        ))
        .map_err(err)?;
    let rows = stmt
        .query_map(params![worker_session_id], assignment_from_row)
        .map_err(err)?
        .collect::<Result<Vec<_>, _>>()
        .map_err(err)?;
    Ok(rows)
}

fn effects_for_execution_tx(
    tx: &rusqlite::Transaction<'_>,
    execution_id: &str,
) -> Result<Vec<EffectFileRecord>, String> {
    let mut stmt = tx
        .prepare(&format!(
            "SELECT {EFFECT_COLS} FROM effects WHERE execution_id = ?1 ORDER BY seq ASC, effect_id ASC"
        ))
        .map_err(err)?;
    let rows = stmt
        .query_map(params![execution_id], effect_from_row)
        .map_err(err)?
        .collect::<Result<Vec<_>, _>>()
        .map_err(err)?;
    Ok(rows)
}

fn mark_assignment_tx(
    tx: &rusqlite::Transaction<'_>,
    row: &AssignmentRow,
    status: &str,
    detail: &str,
    event_type: Option<&str>,
) -> Result<(AssignmentRow, i64), String> {
    let now = now_ms() as i64;
    let mut updated = row.clone();
    updated.status = status.to_string();
    updated.detail = Some(detail.to_string());
    tx.execute(
        "UPDATE assignments SET status = ?1, detail = ?2, updated_at_ms = ?3 WHERE assignment_id = ?4",
        params![status, detail, now, row.assignment_id],
    )
    .map_err(err)?;
    // E2-B: the appended event's id is the Inbox source for
    // rows opened off this transition (the sweeper's unknown
    // row); `event-0` when no event is appended.
    let event_id = match event_type {
        Some(event_type) => append_assignment_event(tx, event_type, &updated)?,
        None => 0,
    };
    Ok((updated, event_id))
}

// --- P0-E reads (connection-level, for routes and tests) ---

pub fn get_execution(conn: &Connection, execution_id: &str) -> Result<Option<ExecutionFileRecord>, String> {
    conn.query_row(
        &format!("SELECT {EXECUTION_COLS} FROM executions WHERE execution_id = ?1"),
        params![execution_id],
        execution_from_row,
    )
    .optional()
    .map_err(err)
}

pub fn list_assignments(conn: &Connection) -> Result<Vec<AssignmentRow>, String> {
    let mut stmt = conn
        .prepare(&format!(
            "SELECT {ASSIGNMENT_COLS} FROM assignments ORDER BY seq ASC, assignment_id ASC"
        ))
        .map_err(err)?;
    let rows = stmt
        .query_map([], assignment_from_row)
        .map_err(err)?
        .collect::<Result<Vec<_>, _>>()
        .map_err(err)?;
    Ok(rows)
}

pub fn get_assignment(conn: &Connection, assignment_id: &str) -> Result<Option<AssignmentRow>, String> {
    conn.query_row(
        &format!("SELECT {ASSIGNMENT_COLS} FROM assignments WHERE assignment_id = ?1"),
        params![assignment_id],
        assignment_from_row,
    )
    .optional()
    .map_err(err)
}

/// E2-B §3.1: the driving worker's heartbeat. `lease_expires_ms`
/// is always the heartbeat + 30 s (WORKER_LEASE_TTL_MS in
/// worker.rs); the driver calls this every 5 s while a run is
/// in flight. A failed write must never kill a run — the
/// driver logs it and carries on (a heartbeat is a liveness
/// signal, not a side effect).
pub fn update_assignment_heartbeat(
    conn: &Connection,
    assignment_id: &str,
    heartbeat_ms: i64,
    lease_expires_ms: i64,
) -> Result<(), String> {
    conn.execute(
        "UPDATE assignments SET heartbeat_ms = ?1, lease_expires_ms = ?2, updated_at_ms = ?1 WHERE assignment_id = ?3",
        params![heartbeat_ms, lease_expires_ms, assignment_id],
    )
    .map_err(err)?;
    Ok(())
}

/// E2-B §3.2: still-driving assignments whose lease has
/// passed. A row with no lease (never heartbeated, e.g.
/// takeover-held) is never expired.
pub fn expired_active_assignments(
    conn: &Connection,
    now_ms: i64,
) -> Result<Vec<AssignmentRow>, String> {
    let mut stmt = conn
        .prepare(&format!(
            "SELECT {ASSIGNMENT_COLS} FROM assignments WHERE status IN ('assigned', 'active') AND lease_expires_ms IS NOT NULL AND lease_expires_ms <= ?1 ORDER BY seq ASC, assignment_id ASC"
        ))
        .map_err(err)?;
    let rows = stmt
        .query_map(params![now_ms], assignment_from_row)
        .map_err(err)?
        .collect::<Result<Vec<_>, _>>()
        .map_err(err)?;
    Ok(rows)
}

/// Outcome of sweeping one expired assignment.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SweepOutcome {
    /// The assignment was marked lost.
    pub assignment_lost: bool,
    /// Its Execution went to `needs_review` (false when the
    /// Execution was already terminal or missing: the
    /// assignment is still lost, there is just nothing to
    /// review).
    pub execution_transitioned: bool,
}

/// E2-B §3.2: sweep one expired assignment, one transaction.
/// The assignment goes to the same lost terminal state as
/// `shutdown_cleanup` (detail "heartbeat expired"), and — when
/// its Execution is still non-terminal — the Execution goes to
/// `needs_review` with the recovery-scan Inbox shape: a
/// `review_required` row (opened by the transition, same as
/// any status write) plus an `unknown_requires_reconciliation`
/// row sourced from the `assignment.lost` event, with no
/// Effect row (expiry records no Effect; see the sweeper in
/// server.rs). The lease is re-checked inside the transaction:
/// a heartbeat that landed after the list was read wins and
/// the assignment is left alone. Never touches `worker_runs`.
pub fn sweep_expired_assignment(
    conn: &mut Connection,
    assignment_id: &str,
) -> Result<SweepOutcome, String> {
    let tx = conn.transaction().map_err(err)?;
    let outcome = (|| -> Result<SweepOutcome, String> {
        let Some(row) = assignment_row_tx(&tx, assignment_id)? else {
            return Ok(SweepOutcome { assignment_lost: false, execution_transitioned: false });
        };
        if !matches!(row.status.as_str(), "assigned" | "active") {
            return Ok(SweepOutcome { assignment_lost: false, execution_transitioned: false });
        }
        let expired = match row.lease_expires_ms {
            Some(lease) => lease <= now_ms() as i64,
            None => false,
        };
        if !expired {
            return Ok(SweepOutcome { assignment_lost: false, execution_transitioned: false });
        }
        let (_, event_id) = mark_assignment_tx(
            &tx,
            &row,
            "lost",
            "heartbeat expired",
            Some("assignment.lost"),
        )?;
        let Some(execution_id) = row.execution_id.clone() else {
            return Ok(SweepOutcome { assignment_lost: true, execution_transitioned: false });
        };
        let Some(mut execution) = execution_row_tx(&tx, &execution_id)? else {
            return Ok(SweepOutcome { assignment_lost: true, execution_transitioned: false });
        };
        if !crate::execution_store::valid_execution_transition(&execution.status, "needs_review")
        {
            return Ok(SweepOutcome { assignment_lost: true, execution_transitioned: false });
        }
        execution.status = "needs_review".to_string();
        upsert_execution_tx(&tx, &execution, "execution.transitioned", false, None)?;
        // D1-3 (Q-D1-34附带项): the second dedupe hole.
        // The sweep row is execution-keyed (no effect_id),
        // so the guard counts open `unknown_requires_
        // reconciliation` rows for this execution_id. A
        // second sweep of a second lost assignment for the
        // same still-unreviewed execution must not open a
        // second row — the first one is still the open
        // audit item.
        let open: i64 = tx
            .query_row(
                "SELECT COUNT(*) FROM inbox WHERE kind = 'unknown_requires_reconciliation' AND execution_id = ?1 AND resolved_ms IS NULL",
                params![execution_id],
                |row| row.get(0),
            )
            .map_err(err)?;
        if open == 0 {
            insert_inbox(
                &tx,
                "unknown_requires_reconciliation",
                Some(&execution_id),
                None,
                None,
                &format!("event-{event_id}"),
                now_ms() as i64,
            )?;
        }
        Ok(SweepOutcome { assignment_lost: true, execution_transitioned: true })
    })();
    match outcome {
        Ok(result) => {
            tx.commit().map_err(err)?;
            Ok(result)
        }
        Err(detail) => Err(detail),
    }
}

pub fn list_worker_sessions(conn: &Connection) -> Result<Vec<WorkerSessionRow>, String> {
    let mut stmt = conn
        .prepare(&format!(
            "SELECT {WORKER_COLS} FROM worker_sessions ORDER BY seq ASC, worker_session_id ASC"
        ))
        .map_err(err)?;
    let rows = stmt
        .query_map([], worker_from_row)
        .map_err(err)?
        .collect::<Result<Vec<_>, _>>()
        .map_err(err)?;
    Ok(rows)
}

/// The single driving assignment of an execution, if any.
/// At most one exists in practice (takeover 409s on a second
/// driver); the earliest wins if history ever disagrees.
pub fn active_assignment_for_execution(
    conn: &Connection,
    execution_id: &str,
) -> Result<Option<AssignmentRow>, String> {
    conn.query_row(
        &format!(
            "SELECT {ASSIGNMENT_COLS} FROM assignments WHERE execution_id = ?1 AND status IN ('assigned', 'active') ORDER BY seq ASC LIMIT 1"
        ),
        params![execution_id],
        assignment_from_row,
    )
    .optional()
    .map_err(err)
}

/// Driving assignment per execution, for the derived read
/// fields on executions/list (one query, not one per row).
pub fn active_assignments_map(
    conn: &Connection,
) -> Result<std::collections::HashMap<String, String>, String> {
    let mut stmt = conn
        .prepare(
            "SELECT execution_id, assignment_id FROM assignments WHERE execution_id IS NOT NULL AND status IN ('assigned', 'active') ORDER BY seq ASC",
        )
        .map_err(err)?;
    let rows = stmt
        .query_map([], |row| {
            Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?))
        })
        .map_err(err)?
        .collect::<Result<Vec<(String, String)>, _>>()
        .map_err(err)?;
    let mut map = std::collections::HashMap::new();
    for (execution_id, assignment_id) in rows {
        map.entry(execution_id).or_insert(assignment_id);
    }
    Ok(map)
}

pub fn list_checkpoints_for_execution(
    conn: &Connection,
    execution_id: &str,
) -> Result<Vec<CheckpointRow>, String> {
    let mut stmt = conn
        .prepare(&format!(
            "SELECT {CHECKPOINT_COLS} FROM checkpoints WHERE execution_id = ?1 ORDER BY seq ASC, checkpoint_id ASC"
        ))
        .map_err(err)?;
    let rows = stmt
        .query_map(params![execution_id], checkpoint_from_row)
        .map_err(err)?
        .collect::<Result<Vec<_>, _>>()
        .map_err(err)?;
    Ok(rows)
}

/// Latest `execution.plan_position` checkpoint for an
/// execution: highest checkpoint seq (insertion order).
/// NOTE on plan §4.3's "按 execution_seq 最大": a checkpoint's
/// execution_seq is its execution's seq, constant across all
/// checkpoints of one execution, so it cannot order them; the
/// checkpoint's own seq is the insertion order and is what
/// "latest" means here. Checkpoint rows are append-only.
pub fn latest_plan_position(
    conn: &Connection,
    execution_id: &str,
) -> Result<Option<CheckpointRow>, String> {
    conn.query_row(
        &format!(
            "SELECT {CHECKPOINT_COLS} FROM checkpoints WHERE execution_id = ?1 AND kind = 'execution.plan_position' ORDER BY seq DESC LIMIT 1"
        ),
        params![execution_id],
        checkpoint_from_row,
    )
    .optional()
    .map_err(err)
}

pub fn get_snapshot(conn: &Connection, snapshot_id: &str) -> Result<Option<SnapshotRow>, String> {
    conn.query_row(
        &format!("SELECT {SNAPSHOT_COLS} FROM workspace_snapshots WHERE snapshot_id = ?1"),
        params![snapshot_id],
        snapshot_from_row,
    )
    .optional()
    .map_err(err)
}

// --- P0-E writes ---

/// P0-E startup recovery scan (plan §2.2, SQLite mode only).
/// One transaction: every still-`active` WorkerSession →
/// `ended` (detail "process ended"); each such session's
/// `assigned` / `active` Assignments → `lost` (detail
/// "worker stopped", with an `assignment.lost` event each);
/// then a new `active` WorkerSession for this process, whose
/// id is returned and becomes the process's current worker.
/// Assignments under sessions that were already ended, or
/// with no session at all, are untouched: the scan closes
/// exactly the sessions it ends, nothing it did not see die.
/// A failure leaves the transaction uncommitted; the caller
/// fails the startup closed (no partial scan ever lands).
/// E2-A §2.5: a stale worker run the startup probe found,
/// with the outcome the pid probe decided. `detail` is the
/// probe outcome string ("worker run never started" /
/// "worker process survived gateway" / "worker process ended
/// with gateway"); it is stamped onto the scan's unknown
/// Effect by the server, not stored here.
pub struct StaleWorkerRun {
    pub run: WorkerRunRow,
    pub status: String,
    pub detail: String,
}

/// E2-A §2.5: read-only probe (no transaction held): select
/// the queued/running runs, decide orphaned/lost by pid, and
/// kill the process group of a live orphan (the kill sleeps,
/// so it must not hold a transaction). The unknown Effect is
/// NOT created here — the server creates it through
/// `record_effect` between probe and finalize, so the key is
/// computed centrally and the row is exported like every
/// other Effect. Both outcomes get an `unknown` Effect (which
/// opens the Inbox row through the normal upsert trigger) and
/// never an automatic retry: whether the command landed is
/// unknown, and a retried write could land twice. The scan
/// runs before the new worker session is created, so a run
/// finalized here can never be re-driven by this process.
pub fn recovery_probe(conn: &Connection) -> Result<Vec<StaleWorkerRun>, String> {
    let stale_runs: Vec<WorkerRunRow> = {
        let mut stmt = conn
            .prepare(&format!(
                "SELECT {WORKER_RUN_COLS} FROM worker_runs WHERE status IN ('queued', 'running') ORDER BY seq ASC"
            ))
            .map_err(err)?;
        let rows = stmt
            .query_map([], worker_run_from_row)
            .map_err(err)?
            .collect::<Result<Vec<_>, _>>()
            .map_err(err)?;
        rows
    };
    let mut out = Vec::new();
    for run in stale_runs {
        // queued 运行尚未领取 worker，不代表执行结果未知。重启时保留
        // 其排队状态，让新的 sweeper 按 start_at_ms/priority 继续领取；
        // 只有 running（或已经带 pid 的排队异常行）才进入 lost/orphaned
        // 恢复路径。否则到期前重启会错误地把合法排队任务终结为 lost。
        if run.status == "queued" && run.pid.is_none() {
            continue;
        }
        let (status, detail) = match run.pid {
            None => ("lost", "worker run never started"),
            Some(pid) if crate::worker::process_alive(pid) => {
                ("orphaned", "worker process survived gateway")
            }
            Some(_) => ("lost", "worker process ended with gateway"),
        };
        if status == "orphaned" {
            if let Some(pid) = run.pid {
                crate::worker::kill_process_group(pid, "TERM");
                std::thread::sleep(std::time::Duration::from_millis(500));
                if crate::worker::process_alive(pid) {
                    crate::worker::kill_process_group(pid, "KILL");
                }
            }
        }
        out.push(StaleWorkerRun {
            run,
            status: status.to_string(),
            detail: detail.to_string(),
        });
    }
    Ok(out)
}

/// E2-A §2.5: the finalizing transaction for a probe: end
/// the active worker sessions, lose their assignments, mark
/// each probed run with its outcome + Effect id, and create
/// the new worker session. `stale` carries
/// (run_id, status, effect_id) per probed run.
pub fn recovery_finalize(
    conn: &mut Connection,
    origin_device_id: &str,
    stale: &[(String, String, String)],
) -> Result<String, String> {
    let tx = conn.transaction().map_err(err)?;
    let now = now_ms() as i64;
    let ended: Vec<String> = {
        let mut stmt = tx
            .prepare("SELECT worker_session_id FROM worker_sessions WHERE status = 'active'")
            .map_err(err)?;
        let rows = stmt
            .query_map([], |row| row.get::<_, String>(0))
            .map_err(err)?
            .collect::<Result<Vec<_>, _>>()
            .map_err(err)?;
        rows
    };
    for worker_id in &ended {
        tx.execute(
            "UPDATE worker_sessions SET status = 'ended', detail = 'process ended', updated_at_ms = ?1 WHERE worker_session_id = ?2",
            params![now, worker_id],
        )
        .map_err(err)?;
    }
    for worker_id in &ended {
        for row in active_assignments_for_worker_tx(&tx, worker_id)? {
            mark_assignment_tx(&tx, &row, "lost", "worker stopped", Some("assignment.lost"))?;
        }
    }
    for (run_id, status, effect_id) in stale {
        tx.execute(
            "UPDATE worker_runs SET status = ?1, finished_ms = ?2, effect_id = ?3, updated_at_ms = ?2 WHERE run_id = ?4",
            params![status, now, effect_id, run_id],
        )
        .map_err(err)?;
    }
    let new_id = next_prefixed_id(&tx, "worker_sessions", "worker_session_id", "worker-")?;
    insert_worker_session_tx(
        &tx,
        &WorkerSessionRow {
            worker_session_id: new_id.clone(),
            origin_device_id: origin_device_id.to_string(),
            status: "active".to_string(),
            detail: None,
            schema_version: 1,
        },
    )?;
    tx.commit().map_err(err)?;
    Ok(new_id)
}

/// Clean-shutdown counterpart of the scan (plan §2.1), in
/// one transaction. JUDGEMENT CALL on the plan's singular
/// "current WorkerSession": this gateway is the sole writer
/// of its database, so every still-`active` session belongs
/// to this process's lineage (scan worker plus any takeover
/// workers it created) — ending only the one remembered as
/// "current" would leave a takeover worker active and its
/// assignment un-lost after a clean exit, breaking the plan's
/// own convergence claim ("after shutdown, old workers are
/// all ended, their assignments all lost"). So shutdown ends
/// ALL active sessions (detail "clean shutdown") and loses
/// all their active assignments (detail "worker stopped",
/// with `assignment.lost` events each), converging exactly to
/// the post-scan state, one step earlier. Best-effort at the
/// call site: a failure here never blocks exiting, and a
/// kill -9 simply skips this and lets the next scan close it.
pub fn shutdown_cleanup(conn: &mut Connection) -> Result<(), String> {
    let tx = conn.transaction().map_err(err)?;
    let now = now_ms() as i64;
    let active: Vec<String> = {
        let mut stmt = tx
            .prepare("SELECT worker_session_id FROM worker_sessions WHERE status = 'active'")
            .map_err(err)?;
        let rows = stmt
            .query_map([], |row| row.get::<_, String>(0))
            .map_err(err)?
            .collect::<Result<Vec<_>, _>>()
            .map_err(err)?;
        rows
    };
    for worker_id in &active {
        tx.execute(
            "UPDATE worker_sessions SET status = 'ended', detail = 'clean shutdown', updated_at_ms = ?1 WHERE worker_session_id = ?2",
            params![now, worker_id],
        )
        .map_err(err)?;
    }
    for worker_id in &active {
        for row in active_assignments_for_worker_tx(&tx, worker_id)? {
            mark_assignment_tx(&tx, &row, "lost", "worker stopped", Some("assignment.lost"))?;
        }
    }
    tx.commit().map_err(err)?;
    Ok(())
}

/// One transaction: upsert one execution row (with its
/// `execution.created` event and derived Inbox rows) plus its
/// creation-time workspace snapshot row. The snapshot id is
/// chosen by the caller (the server ties it to the execution
/// number, so no second counter can race the execution id).
pub fn upsert_execution_with_snapshot(
    conn: &mut Connection,
    record: &ExecutionFileRecord,
    snapshot: &SnapshotRow,
) -> Result<(), String> {
    let tx = conn.transaction().map_err(err)?;
    upsert_execution_tx(&tx, record, "execution.created", false, None)?;
    insert_snapshot_tx(&tx, snapshot)?;
    tx.commit().map_err(err)?;
    Ok(())
}

/// Takeover refusal: a stable error code the route maps to
/// 409, versus an internal failure the route maps to 500.
/// Nothing is written on a refusal: the whole operation is
/// one transaction that only commits on success, so even a
/// worker row created for an omitted id rolls back with it.
#[derive(Debug)]
pub enum TakeoverError {
    Refused(&'static str),
    Internal(String),
}

impl TakeoverError {
    pub fn code(&self) -> String {
        match self {
            TakeoverError::Refused(code) => (*code).to_string(),
            TakeoverError::Internal(_) => "takeover_failed".to_string(),
        }
    }
}

fn takeover_internal<T>(result: Result<T, String>) -> Result<T, TakeoverError> {
    result.map_err(TakeoverError::Internal)
}

/// Outcome of a successful takeover: the new driving
/// assignment, the execution row after its worker update, the
/// plan-position checkpoint written at takeover, and any old
/// driving assignments this takeover superseded (normally
/// empty: validation refuses when one exists, see below).
#[derive(Debug, Clone)]
pub struct TakeoverResult {
    pub assignment: AssignmentRow,
    pub execution: ExecutionFileRecord,
    pub checkpoint: CheckpointRow,
    pub superseded: Vec<AssignmentRow>,
}

/// POST /assignments/takeover (plan §2.3), one transaction.
/// Validation, in order: execution exists, execution is not
/// terminal, the named worker (when given) exists and is
/// active, no driving assignment exists. The last check is
/// strict: ANY `assigned` / `active` row for the execution
/// refuses with `assignment_active` — that is what "no double
/// driving" means, and what makes a second takeover 409. The
/// supersede loop after validation is therefore defensive
/// only: it marks any driving row the check somehow missed
/// `lost` ("superseded by takeover") rather than ever leaving
/// two drivers, but under the strict check it finds none.
/// Success writes: the new `active` assignment, the
/// execution's worker update (with an `execution.reassigned`
/// event carrying the post-state record, no Inbox side
/// effects — takeover changes no status, so no status trigger
/// may fire), and one `execution.plan_position` checkpoint
/// snapshotting the Effect list (terminal keys completed, the
/// first non-terminal key next, or null when none remains).
/// Takeover changes no Execution status, no Conversation
/// Session and no Effect row.
pub fn takeover_assignment(
    conn: &mut Connection,
    execution_id: &str,
    worker_session_id: Option<&str>,
    origin_device_id: &str,
) -> Result<TakeoverResult, TakeoverError> {
    let tx = conn.transaction().map_err(err).map_err(TakeoverError::Internal)?;
    let run = || -> Result<TakeoverResult, TakeoverError> {
        let Some(mut execution) = takeover_internal(execution_row_tx(&tx, execution_id))? else {
            return Err(TakeoverError::Refused("execution_not_found"));
        };
        if crate::execution_store::execution_status_group(&execution.status)
            == Some("terminal")
        {
            return Err(TakeoverError::Refused("execution_terminal"));
        }
        let worker_id = match worker_session_id {
            Some(id) => {
                match takeover_internal(worker_row_tx(&tx, id))? {
                    None => return Err(TakeoverError::Refused("worker_session_not_found")),
                    Some(row) if row.status != "active" => {
                        return Err(TakeoverError::Refused("worker_session_not_active"))
                    }
                    Some(_) => id.to_string(),
                }
            }
            None => {
                let id = takeover_internal(next_prefixed_id(
                    &tx,
                    "worker_sessions",
                    "worker_session_id",
                    "worker-",
                ))?;
                takeover_internal(insert_worker_session_tx(
                    &tx,
                    &WorkerSessionRow {
                        worker_session_id: id.clone(),
                        origin_device_id: origin_device_id.to_string(),
                        status: "active".to_string(),
                        detail: None,
                        schema_version: 1,
                    },
                ))?;
                id
            }
        };
        let active = takeover_internal(active_assignments_tx(&tx, execution_id))?;
        if !active.is_empty() {
            return Err(TakeoverError::Refused("assignment_active"));
        }
        // Defensive only (see doc comment): validation above
        // already refused on any driving row.
        let mut superseded = Vec::new();
        for row in &active {
            let (lost, _) = takeover_internal(mark_assignment_tx(
                &tx,
                row,
                "lost",
                "superseded by takeover",
                Some("assignment.lost"),
            ))?;
            superseded.push(lost);
        }
        // E2-B §3.3, Reader 1: the takeover reads
        // `latest_plan_position` and writes the resume point
        // into the takeover event — here, the new assignment's
        // `detail`, which the `assignment.created` event
        // carries in its payload (the `execution.reassigned`
        // event must keep the full execution record for the
        // fold, so it cannot carry the point). The value is
        // the previous checkpoint's raw payload
        // (`{"next_effect_key","completed_keys"}`), or None
        // when no checkpoint exists yet. Audit only: the
        // fresh checkpoint written below already subsumes the
        // previous position (Effects are append-only).
        let resume_point =
            takeover_internal(latest_plan_position(&tx, execution_id))?
                .map(|row| row.payload_json);
        let assignment = AssignmentRow {
            assignment_id: takeover_internal(next_prefixed_id(
                &tx,
                "assignments",
                "assignment_id",
                "assignment-",
            ))?,
            execution_id: Some(execution_id.to_string()),
            worker_session_id: Some(worker_id.clone()),
            origin_device_id: origin_device_id.to_string(),
            status: "active".to_string(),
            detail: resume_point,
            lease_expires_ms: None,
            heartbeat_ms: None,
            schema_version: 1,
        };
        takeover_internal(insert_assignment_tx(&tx, &assignment))?;
        takeover_internal(append_assignment_event(&tx, "assignment.created", &assignment))?;
        // Worker update only: no status change, so no Inbox
        // trigger may fire. The event payload is the updated
        // record, keeping fold(events) == tables exact.
        let now = now_ms() as i64;
        takeover_internal(
            tx.execute(
                "UPDATE executions SET worker_session_id = ?1, updated_at_ms = ?2 WHERE execution_id = ?3",
                params![worker_id, now, execution_id],
            )
            .map_err(err),
        )?;
        execution.worker_session_id = Some(worker_id);
        let payload = serde_json::to_string(&execution)
            .map_err(|e| TakeoverError::Internal(format!("sqlite: cannot encode execution: {e}")))?;
        takeover_internal(append_event(
            &tx,
            "execution",
            execution_id,
            "execution.reassigned",
            &payload,
            &execution.origin_device_id,
            now,
            execution.schema_version as i64,
        ))?;
        // Plan-position checkpoint from the Effect list.
        let effects = takeover_internal(effects_for_execution_tx(&tx, execution_id))?;
        let mut completed_keys: Vec<String> = Vec::new();
        let mut next_effect_key: Option<String> = None;
        for effect in &effects {
            let terminal = crate::effect_store::is_terminal_effect_status(&effect.status);
            match (&effect.idempotency_key, terminal) {
                (Some(key), true) => completed_keys.push(key.clone()),
                (Some(key), false) if next_effect_key.is_none() => {
                    next_effect_key = Some(key.clone());
                }
                _ => {}
            }
        }
        let checkpoint = CheckpointRow {
            checkpoint_id: takeover_internal(next_prefixed_id(
                &tx,
                "checkpoints",
                "checkpoint_id",
                "checkpoint-",
            ))?,
            execution_id: Some(execution_id.to_string()),
            execution_seq: takeover_internal(execution_seq_tx(&tx, execution_id))?,
            kind: "execution.plan_position".to_string(),
            payload_json: serde_json::to_string(&serde_json::json!({
                "next_effect_key": next_effect_key,
                "completed_keys": completed_keys,
            }))
            .map_err(|e| TakeoverError::Internal(format!("sqlite: cannot encode checkpoint: {e}")))?,
            origin_device_id: origin_device_id.to_string(),
            schema_version: 1,
        };
        takeover_internal(insert_checkpoint_tx(&tx, &checkpoint))?;
        Ok(TakeoverResult { assignment, execution, checkpoint, superseded })
    };
    let result = run();
    match result {
        Ok(outcome) => {
            tx.commit().map_err(err).map_err(TakeoverError::Internal)?;
            Ok(outcome)
        }
        Err(error) => Err(error),
    }
}

/// Execution transition refusal: unknown id vs illegal edge.
/// The unknown-word case (400) is checked by the route before
/// calling here, from the same vocabulary function.
#[derive(Debug)]
pub enum ExecutionTransitionError {
    NotFound,
    Illegal,
    Internal(String),
}

/// POST /executions/transition (plan §4.2), one transaction:
/// the execution row (with an `execution.transitioned` event
/// and the P0-D Inbox status triggers — a real status change,
/// so review/failed rows open and close exactly as a status
/// write always did) plus, on a terminal landing, its driving
/// assignments → `done` (work under this assignment ended;
/// distinct from takeover's `lost`). Non-terminal landings
/// leave assignments untouched.
pub fn transition_execution(
    conn: &mut Connection,
    execution_id: &str,
    status: &str,
) -> Result<ExecutionFileRecord, ExecutionTransitionError> {
    transition_execution_with_event(conn, execution_id, status, "execution.transitioned", false, None)
}

/// ORC-3 (Q-R3-04): like `transition_execution`, but the
/// review_required row the needs_review close opens
/// names the failed step's Effect (`effect_id` when
/// one exists, else None — the old behaviour). The
/// `source_event_id` stays the Execution transition
/// event's id: Evidence rows produce no events, so
/// there is no Evidence event id to reference (R3-J11).
pub fn transition_execution_with_inbox(
    conn: &mut Connection,
    execution_id: &str,
    status: &str,
    effect_id: Option<&str>,
) -> Result<ExecutionFileRecord, ExecutionTransitionError> {
    transition_execution_with_event(
        conn,
        execution_id,
        status,
        "execution.transitioned",
        false,
        effect_id,
    )
}

/// E2-A §2.3 + P3-C §5.4: like `transition_execution`, but
/// the close opens no Inbox row. Only the Worker driver uses
/// it, for a test run (see `upsert_execution_tx`).
pub fn transition_execution_no_inbox(
    conn: &mut Connection,
    execution_id: &str,
    status: &str,
) -> Result<ExecutionFileRecord, ExecutionTransitionError> {
    transition_execution_with_event(conn, execution_id, status, "execution.transitioned", true, None)
}

/// E2-A §2.8: reconcile one stranded "running" Execution to
/// its §2.3 target, writing the audit event as
/// `execution.reconciled` (full post-state payload, so the
/// fold invariant holds exactly like `execution.transitioned`).
/// Same edge validation and terminal-Assignment discipline as
/// `transition_execution`; the event type is the audit trail
/// that distinguishes a reconciliation from a live transition.
pub fn reconcile_execution(
    conn: &mut Connection,
    execution_id: &str,
    status: &str,
) -> Result<ExecutionFileRecord, ExecutionTransitionError> {
    transition_execution_with_event(conn, execution_id, status, "execution.reconciled", false, None)
}

fn transition_execution_with_event(
    conn: &mut Connection,
    execution_id: &str,
    status: &str,
    event_type: &str,
    suppress_inbox: bool,
    inbox_effect_id: Option<&str>,
) -> Result<ExecutionFileRecord, ExecutionTransitionError> {
    let tx = conn.transaction().map_err(err).map_err(ExecutionTransitionError::Internal)?;
    let run = || -> Result<ExecutionFileRecord, ExecutionTransitionError> {
        let Some(mut record) = execution_row_tx(&tx, execution_id)
            .map_err(ExecutionTransitionError::Internal)?
        else {
            return Err(ExecutionTransitionError::NotFound);
        };
        if !crate::execution_store::valid_execution_transition(&record.status, status) {
            return Err(ExecutionTransitionError::Illegal);
        }
        record.status = status.to_string();
        upsert_execution_tx(&tx, &record, event_type, suppress_inbox, inbox_effect_id)
            .map_err(ExecutionTransitionError::Internal)?;
        if crate::execution_store::execution_status_group(status) == Some("terminal") {
            let now = now_ms() as i64;
            for row in active_assignments_tx(&tx, execution_id)
                .map_err(ExecutionTransitionError::Internal)?
            {
                tx.execute(
                    "UPDATE assignments SET status = 'done', updated_at_ms = ?1 WHERE assignment_id = ?2",
                    params![now, row.assignment_id],
                )
                .map_err(err)
                .map_err(ExecutionTransitionError::Internal)?;
            }
            // D1-3 (plan §4): the Outbox producer. Every
            // terminal transition enqueues exactly one
            // local_notification row, in the SAME transaction
            // as the transition itself — the notification can
            // never exist without the terminal state, nor the
            // terminal state without its notification. The
            // `dedup_key` UNIQUE makes a second terminal
            // attempt a no-op even if this branch ran twice.
            // The summary carries ids and the terminal status
            // only (no payload content, no secrets).
            let summary = canonical_json(&serde_json::json!({
                "execution_id": execution_id,
                "status": status,
            }));
            enqueue_outbox_tx(&tx, execution_id, &summary)
                .map_err(ExecutionTransitionError::Internal)?;
        }
        Ok(record)
    };
    match run() {
        Ok(record) => {
            tx.commit().map_err(err).map_err(ExecutionTransitionError::Internal)?;
            Ok(record)
        }
        Err(error) => Err(error),
    }
}

// --- E2 slice: worker_runs, execution deadlines, run
// checkpoints ---
//
// One writer (the single SQLite connection mutex) and one
// driver (worker.rs): there is no second Worker anywhere.
// Every run-row write that moves a run forward is
// conditional on the row still being `queued` / `running`,
// so a recovery scan that already finalized the row wins
// over a late driver write.

pub use crate::worker::WorkerRunRow;

const WORKER_RUN_COLS: &str = "run_id, execution_id, assignment_id, worker_session_id, command, argv_json, cwd, timeout_ms, status, exit_code, pid, started_ms, finished_ms, tail, truncated, effect_id, binding_location_id, binding_worktree_id, binding_root_digest, schema_version, approval_id, progress_json, start_at_ms, priority, swarm_id";

// E2-D 批 2 的新增列是回填列。早期数据库的通用回填器把
// 它们建成 TEXT，而新库的基表定义是 INTEGER；读取时必须兼容
// 两种 SQLite storage class，不能让旧库的类型差异把整个读路由
// 映射成 sqlite_unavailable。
fn optional_i64_compat(row: &rusqlite::Row<'_>, index: usize) -> rusqlite::Result<Option<i64>> {
    match row.get_ref(index)? {
        ValueRef::Null => Ok(None),
        ValueRef::Integer(value) => Ok(Some(value)),
        ValueRef::Real(value) => Ok(Some(value as i64)),
        ValueRef::Text(value) => {
            let text = std::str::from_utf8(value)
                .map_err(|error| FromSqlError::Other(Box::new(error)))?;
            text.parse::<i64>()
                .map(Some)
                .map_err(|error| FromSqlError::Other(Box::new(error)).into())
        }
        ValueRef::Blob(_) => Err(FromSqlError::InvalidType.into()),
    }
}

fn worker_run_from_row(row: &rusqlite::Row<'_>) -> rusqlite::Result<WorkerRunRow> {
    Ok(WorkerRunRow {
        run_id: row.get(0)?,
        execution_id: row.get(1)?,
        assignment_id: row.get(2)?,
        worker_session_id: row.get(3)?,
        command: row.get(4)?,
        argv_json: row.get(5)?,
        cwd: row.get(6)?,
        timeout_ms: row.get(7)?,
        status: row.get(8)?,
        exit_code: row.get(9)?,
        pid: row.get(10)?,
        started_ms: row.get(11)?,
        finished_ms: row.get(12)?,
        tail: row.get(13)?,
        truncated: row.get::<_, i64>(14)? != 0,
        effect_id: row.get(15)?,
        binding_location_id: row.get(16)?,
        binding_worktree_id: row.get(17)?,
        binding_root_digest: row.get(18)?,
        schema_version: row.get(19)?,
        approval_id: row.get(20)?,
        progress_json: row.get(21)?,
        start_at_ms: optional_i64_compat(row, 22)?,
        priority: optional_i64_compat(row, 23)?,
        // ORC-5 (Q-R5-09): NULL on pre-ORC-5 rows (the
        // backfill adds the column; the reader treats
        // NULL as absent, not as a zero-length id).
        swarm_id: row.get(24)?,
    })
}

/// Read worker runs by their swarm. The swarm drive
/// aggregates run terminals per swarm; the swarm view
/// shows each step's run status. Empty (not an error)
/// when the swarm has no runs yet.
pub fn list_worker_runs_by_swarm(
    conn: &Connection,
    swarm_id: &str,
) -> Result<Vec<WorkerRunRow>, String> {
    let mut stmt = conn
        .prepare(&format!(
            "SELECT {WORKER_RUN_COLS} FROM worker_runs WHERE swarm_id = ?1 ORDER BY run_id ASC"
        ))
        .map_err(err)?;
    let rows = stmt
        .query_map(params![swarm_id], worker_run_from_row)
        .map_err(err)?
        .collect::<Result<Vec<_>, _>>()
        .map_err(err)?;
    Ok(rows)
}

/// Create a run row, one transaction: a second running run
/// for the same Execution refuses with
/// `execution_has_running_worker` (plan §3.1). The run id
/// is assigned here, from the table max, so a restart can
/// never reuse a counter (C20). The caller's `run_id` is
/// ignored.
pub fn create_worker_run(
    conn: &mut Connection,
    row: &WorkerRunRow,
) -> Result<WorkerRunRow, String> {
    let tx = conn.transaction().map_err(err)?;
    // P3-C run-creation failure (D2): a run on an
    // Execution that already has a queued or running
    // run is an error — UNLESS the run carries a
    // swarm_id. ORC-5 fan-out runs N parallel worker
    // steps on the SAME Execution by design (Q-R5-04,
    // one approval per step, sweeper builds N runs):
    // the swarm's runs are the only runs that bypass
    // this guard, and the swarm drive owns their
    // terminal close (the task stays draft_ready with
    // executor_step_no set, so the run finisher's
    // executor_step_run check skips the Execution
    // close for swarm runs).
    if row.swarm_id.is_none() {
        if let Some(execution_id) = &row.execution_id {
            let running: i64 = tx
                .query_row(
                    "SELECT COUNT(*) FROM worker_runs WHERE execution_id = ?1 AND status IN ('queued', 'running')",
                    params![execution_id],
                    |r| r.get(0),
                )
                .map_err(err)?;
            if running > 0 {
                return Err("execution_has_running_worker".to_string());
            }
        }
    }
    // P3-C: a presented approval authorizes at most one run.
    // The UNIQUE index is the atomic guard; this check in the
    // same transaction turns a concurrent replay into a clean
    // `approval_already_used` instead of a constraint error.
    if let Some(approval_id) = &row.approval_id {
        let used: i64 = tx
            .query_row(
                "SELECT COUNT(*) FROM worker_runs WHERE approval_id = ?1",
                params![approval_id],
                |r| r.get(0),
            )
            .map_err(err)?;
        if used > 0 {
            return Err("approval_already_used".to_string());
        }
    }
    let mut inserted = row.clone();
    inserted.run_id = next_prefixed_id(&tx, "worker_runs", "run_id", "run-")?;
    let seq = tx_seq(&tx, "worker_runs", &inserted.run_id)?;
    let now = now_ms() as i64;
    tx.execute(
        "INSERT INTO worker_runs (seq, run_id, execution_id, assignment_id, worker_session_id, command, argv_json, cwd, timeout_ms, status, exit_code, pid, started_ms, finished_ms, tail, truncated, effect_id, binding_location_id, binding_worktree_id, binding_root_digest, schema_version, created_ms, updated_at_ms, approval_id, progress_json, start_at_ms, priority, swarm_id)
         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13, ?14, ?15, ?16, ?17, ?18, ?19, ?20, ?21, ?22, ?22, ?23, ?24, ?25, ?26, ?27)",
        params![seq, inserted.run_id, inserted.execution_id, inserted.assignment_id, inserted.worker_session_id, inserted.command, inserted.argv_json, inserted.cwd, inserted.timeout_ms, inserted.status, inserted.exit_code, inserted.pid, inserted.started_ms, inserted.finished_ms, inserted.tail, inserted.truncated as i64, inserted.effect_id, inserted.binding_location_id, inserted.binding_worktree_id, inserted.binding_root_digest, inserted.schema_version, now, inserted.approval_id, inserted.progress_json, inserted.start_at_ms, inserted.priority, inserted.swarm_id],
    )
    .map_err(err)?;
    // E2-A §2.7: write the consuming worker session back onto
    // the approval in the SAME transaction as the run insert
    // (plan §2.7): the run row and the approval back-pointer
    // land or roll back together. This is a bare audit-field
    // update, not a lifecycle change — the consumption event
    // was already written when the approval was consumed — so
    // it bypasses `upsert_approval_tx`'s event logic. The
    // in-memory map is updated by the server right after the
    // insert returns; a crash between the two loses only the
    // cache entry (startup reloads it from SQLite).
    //
    // D1-2 (Q-D1-24): the backfill DOES emit its own event
    // now — an explicit `approval.bound` in the same
    // transaction, carrying the stored row after the update,
    // so the folded event log still reproduces the table
    // exactly. No event when the run has no approval (or
    // the row is missing, defensively skipped).
    if let (Some(approval_id), Some(worker_session_id)) =
        (&inserted.approval_id, &inserted.worker_session_id)
    {
        tx.execute(
            "UPDATE approvals SET consumed_by_worker_session_id = ?1, updated_at_ms = ?2 WHERE approval_id = ?3",
            params![worker_session_id, now, approval_id],
        )
        .map_err(err)?;
        if let Some(row) = get_approval(&tx, approval_id)? {
            let payload = serde_json::to_string(&row)
                .map_err(|e| format!("sqlite: cannot encode approval: {e}"))?;
            append_event(
                &tx,
                "approval",
                approval_id,
                "approval.bound",
                &payload,
                "unknown",
                now,
                1,
            )?;
        }
    }
    tx.commit().map_err(err)?;
    Ok(inserted)
}

/// Whether any run row already carries an approval id
/// (P3-C: the route's fast-path replay check for loop-bound
/// approvals, before an Execution is created; the atomic
/// guard is the UNIQUE index, checked in `create_worker_run`).
pub fn worker_run_exists_for_approval(
    conn: &Connection,
    approval_id: &str,
) -> Result<bool, String> {
    let count: i64 = conn
        .query_row(
            "SELECT COUNT(*) FROM worker_runs WHERE approval_id = ?1",
            params![approval_id],
            |row| row.get(0),
        )
        .map_err(err)?;
    Ok(count > 0)
}

pub fn get_worker_run(conn: &Connection, run_id: &str) -> Result<Option<WorkerRunRow>, String> {
    conn.query_row(
        &format!("SELECT {WORKER_RUN_COLS} FROM worker_runs WHERE run_id = ?1"),
        params![run_id],
        worker_run_from_row,
    )
    .optional()
    .map_err(err)
}

/// E2-D batch 2: deferred runs whose due time has arrived,
/// in the order the sweeper starts them — higher priority
/// first, then oldest first (`(priority DESC, seq ASC)`).
/// Only rows with a stored `start_at_ms` can match, so
/// immediate runs (NULL) never appear here. `COALESCE`
/// orders pre-batch-2 rows (NULL priority) as 0.
/// Both comparisons are CAST to INTEGER: old databases
/// store these two columns as TEXT (the generic backfiller
/// created them untyped), and without the CAST the ORDER BY
/// compares lexicographically ('5' before '10') while the
/// WHERE relies on 13-digit strings sorting numerically.
/// Returns full rows; the sweeper applies the
/// per-Execution gate before spawning each one.
pub fn due_deferred_worker_runs(
    conn: &Connection,
    now_ms: i64,
) -> Result<Vec<WorkerRunRow>, String> {
    let mut stmt = conn
        .prepare(&format!(
            "SELECT {WORKER_RUN_COLS} FROM worker_runs WHERE status = 'queued' AND start_at_ms IS NOT NULL AND CAST(start_at_ms AS INTEGER) <= ?1 ORDER BY CAST(COALESCE(priority, 0) AS INTEGER) DESC, seq ASC"
        ))
        .map_err(err)?;
    let rows = stmt
        .query_map(params![now_ms], worker_run_from_row)
        .map_err(err)?
        .collect::<rusqlite::Result<Vec<_>>>()
        .map_err(err)?;
    Ok(rows)
}

/// E2-D batch 2: the run ids of an Execution's
/// queued/running runs — the per-Execution gate's raw
/// material. The caller (the sweeper) filters out the
/// current due set and executions it already started
/// this pass; a run id left over after that filtering
/// means the Execution is genuinely busy (a running run,
/// or a queued immediate run about to be claimed) and
/// the due candidate must wait for a later tick.
pub fn active_run_ids_for_execution(
    conn: &Connection,
    execution_id: &str,
) -> Result<Vec<String>, String> {
    let mut stmt = conn
        .prepare(
            "SELECT run_id FROM worker_runs WHERE execution_id = ?1 AND status IN ('queued', 'running')",
        )
        .map_err(err)?;
    let rows = stmt
        .query_map(params![execution_id], |row| row.get::<_, String>(0))
        .map_err(err)?
        .collect::<rusqlite::Result<Vec<_>>>()
        .map_err(err)?;
    Ok(rows)
}

/// The run that produced an Effect, by the run row's
/// `effect_id` (P3-C: the Evidence observe path re-derives
/// the run's argv/cwd from it). None for Effects no run
/// produced (legacy / hand-made rows).
pub fn get_worker_run_by_effect_id(
    conn: &Connection,
    effect_id: &str,
) -> Result<Option<WorkerRunRow>, String> {
    conn.query_row(
        &format!("SELECT {WORKER_RUN_COLS} FROM worker_runs WHERE effect_id = ?1"),
        params![effect_id],
        worker_run_from_row,
    )
    .optional()
    .map_err(err)
}

pub fn list_worker_runs(
    conn: &Connection,
    execution_id: Option<&str>,
    status: Option<&str>,
) -> Result<Vec<WorkerRunRow>, String> {
    let mut sql = format!("SELECT {WORKER_RUN_COLS} FROM worker_runs");
    let mut clauses: Vec<String> = Vec::new();
    if execution_id.is_some() {
        clauses.push("execution_id = ?1".to_string());
    }
    if status.is_some() {
        clauses.push(format!("status = ?{}", clauses.len() + 1));
    }
    if !clauses.is_empty() {
        sql.push_str(&format!(" WHERE {}", clauses.join(" AND ")));
    }
    sql.push_str(" ORDER BY seq ASC, run_id ASC");
    let mut stmt = conn.prepare(&sql).map_err(err)?;
    let rows = match (execution_id, status) {
        (Some(execution), Some(status)) => stmt
            .query_map(params![execution, status], worker_run_from_row)
            .map_err(err)?
            .collect::<Result<Vec<_>, _>>()
            .map_err(err)?,
        (Some(execution), None) => stmt
            .query_map(params![execution], worker_run_from_row)
            .map_err(err)?
            .collect::<Result<Vec<_>, _>>()
            .map_err(err)?,
        (None, Some(status)) => stmt
            .query_map(params![status], worker_run_from_row)
            .map_err(err)?
            .collect::<Result<Vec<_>, _>>()
            .map_err(err)?,
        (None, None) => stmt
            .query_map([], worker_run_from_row)
            .map_err(err)?
            .collect::<Result<Vec<_>, _>>()
            .map_err(err)?,
    };
    Ok(rows)
}

/// Claim a queued run as running (pid + start time). Only
/// a `queued` row moves: `false` means the scan (or a
/// cancel that already finalized it) owns the run now.
pub fn mark_worker_run_running(
    conn: &mut Connection,
    run_id: &str,
    pid: Option<i64>,
    started_ms: i64,
) -> Result<bool, String> {
    let changed = conn
        .execute(
            "UPDATE worker_runs SET status = 'running', pid = ?1, started_ms = ?2, updated_at_ms = ?2 WHERE run_id = ?3 AND status = 'queued'",
            params![pid, started_ms, run_id],
        )
        .map_err(err)?;
    Ok(changed > 0)
}

/// Terminal write for a run. Only a `queued` / `running`
/// row moves: `false` means the row was already finalized
/// (recovery scan) and the caller must write nothing else.
#[derive(Debug, Clone)]
pub struct RunFinish {
    pub status: String,
    pub exit_code: Option<i64>,
    pub tail: String,
    pub truncated: bool,
    pub effect_id: Option<String>,
}

pub fn finish_worker_run(
    conn: &mut Connection,
    run_id: &str,
    finish: &RunFinish,
) -> Result<bool, String> {
    let now = now_ms() as i64;
    let changed = conn
        .execute(
            "UPDATE worker_runs SET status = ?1, exit_code = ?2, finished_ms = ?3, tail = ?4, truncated = ?5, effect_id = ?6, updated_at_ms = ?3 WHERE run_id = ?7 AND status IN ('queued', 'running')",
            params![finish.status, finish.exit_code, now, finish.tail, finish.truncated as i64, finish.effect_id, run_id],
        )
        .map_err(err)?;
    Ok(changed > 0)
}

/// E2-D §5: rewrite a run's in-flight progress. Same
/// conditional-write discipline as `finish_worker_run`:
/// the update lands only while the row is still
/// `queued`/`running`, so a recovery scan that already
/// finalized the row (orphaned/lost) wins and a terminal
/// row is never overwritten. Returns whether a row changed.
pub fn update_worker_progress(
    conn: &mut Connection,
    run_id: &str,
    progress_json: &str,
) -> Result<bool, String> {
    let now = now_ms() as i64;
    let changed = conn
        .execute(
            "UPDATE worker_runs SET progress_json = ?1, updated_at_ms = ?2 WHERE run_id = ?3 AND status IN ('queued', 'running')",
            params![progress_json, now, run_id],
        )
        .map_err(err)?;
    Ok(changed > 0)
}

/// AO-1 (Q-AO-04/05/06): the event inbox. One
/// `agent_events` row per ingested event (see
/// SCHEMA_V22): the internal source that produced
/// it, the source's own event id (UNIQUE — the
/// dedupe key), a summary + pointer payload (never
/// raw text, red line 7), and the optional session
/// the event belongs to. Status words: `pending`
/// (queued) → `claimed` (a driver owns it) → `done`
/// / `failed` (terminal). `failed` never
/// auto-retries (honest rules); the failure is
/// written to the events audit by `fail_agent_event`
/// (test A4). The inbox is a queue, not an audit
/// log and not an attention row: ingest writes the
/// fact record only — no Effect, no approval, no
/// Inbox row, no Outbox row (the D1-6a mail-sync
/// posture) — and the table has no JSONL export
/// (the `plans` precedent — SQLite-only).
///
/// AO1-J1: `session_id` is nullable; the
/// single-session gate applies only when it is
/// non-null (a NULL-session event claims
/// independently — there is no session to gate on).
/// AO1-J5: `delivered_ms` is set only on the done
/// transition (the event left the queue delivered);
/// a failed event keeps it NULL.
const AGENT_EVENT_COLS: &str = "event_id, seq, source_kind, source_event_id, payload_summary_json, session_id, status, created_ms, claimed_ms, delivered_ms";

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AgentEventRow {
    pub event_id: String,
    pub seq: i64,
    pub source_kind: String,
    pub source_event_id: String,
    pub payload_summary_json: String,
    pub session_id: Option<String>,
    pub status: String,
    pub created_ms: i64,
    pub claimed_ms: Option<i64>,
    pub delivered_ms: Option<i64>,
}

fn agent_event_from_row(row: &rusqlite::Row<'_>) -> rusqlite::Result<AgentEventRow> {
    Ok(AgentEventRow {
        event_id: row.get(0)?,
        seq: row.get(1)?,
        source_kind: row.get(2)?,
        source_event_id: row.get(3)?,
        payload_summary_json: row.get(4)?,
        session_id: row.get(5)?,
        status: row.get(6)?,
        created_ms: row.get(7)?,
        claimed_ms: row.get(8)?,
        delivered_ms: row.get(9)?,
    })
}

/// The events-audit payload for an agent event:
/// ids + status only (red line 7 — the payload
/// passes through `redact_event_payload` anyway,
/// but it must not need it). `source_kind` /
/// `source_event_id` are allowlisted with reasons
/// (AO1-J3).
fn agent_event_audit_payload(row: &AgentEventRow) -> String {
    canonical_json(&serde_json::json!({
        "event_id": row.event_id,
        "source_kind": row.source_kind,
        "source_event_id": row.source_event_id,
        "status": row.status,
    }))
}

/// Ingest one event. `INSERT OR IGNORE` on the
/// `UNIQUE(source_event_id)` constraint: a
/// re-delivered trigger returns the existing row
/// with `deduped: true` and writes nothing (the
/// `insert_inbox` precedent). Returns the row and
/// whether it already existed. Appends
/// `agent_event.created` to the events audit on a
/// fresh insert only (AO1-J4). All writers run
/// under the single SQLite mutex, so the
/// `next_seq_for` + insert pair inside this one
/// transaction cannot interleave with another
/// ingest.
pub fn ingest_agent_event(
    conn: &mut Connection,
    source_kind: &str,
    source_event_id: &str,
    payload_summary_json: &str,
    session_id: Option<&str>,
    origin_device_id: &str,
) -> Result<(AgentEventRow, bool), String> {
    let tx = conn.transaction().map_err(err)?;
    let seq = next_seq_for(&tx, "agent_events", "event_id")?;
    let now = now_ms() as i64;
    let event_id = format!("agent-event-{seq}");
    let changed = tx
        .execute(
            &format!(
                "INSERT OR IGNORE INTO agent_events ({AGENT_EVENT_COLS})
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6, 'pending', ?7, NULL, NULL)"
            ),
            params![
                event_id,
                seq,
                source_kind,
                source_event_id,
                payload_summary_json,
                session_id,
                now,
            ],
        )
        .map_err(err)?;
    if changed == 0 {
        let existing = tx
            .query_row(
                &format!(
                    "SELECT {AGENT_EVENT_COLS} FROM agent_events WHERE source_event_id = ?1"
                ),
                params![source_event_id],
                agent_event_from_row,
            )
            .map_err(err)?;
        tx.commit().map_err(err)?;
        return Ok((existing, true));
    }
    let row = AgentEventRow {
        event_id: event_id.clone(),
        seq,
        source_kind: source_kind.to_string(),
        source_event_id: source_event_id.to_string(),
        payload_summary_json: payload_summary_json.to_string(),
        session_id: session_id.map(str::to_string),
        status: "pending".to_string(),
        created_ms: now,
        claimed_ms: None,
        delivered_ms: None,
    };
    append_event(
        &tx,
        "agent_event",
        &event_id,
        "agent_event.created",
        &agent_event_audit_payload(&row),
        origin_device_id,
        now,
        1,
    )?;
    tx.commit().map_err(err)?;
    Ok((row, false))
}

/// Atomically claim a pending event for a driver.
/// One SQL statement, so two drivers racing the
/// same row serialize on the write: exactly one
/// sees `true` (the `mark_worker_run_running`
/// precedent). The single-session gate (Q-AO-06,
/// queue): the claim lands only when no OTHER
/// event of the same non-null session is already
/// claimed — a new event for a busy session stays
/// `pending` for a later tick. Returns whether
/// this call claimed the row.
pub fn claim_agent_event(
    conn: &mut Connection,
    event_id: &str,
    claimed_ms: i64,
) -> Result<bool, String> {
    let changed = conn
        .execute(
            "UPDATE agent_events SET status = 'claimed', claimed_ms = ?1
             WHERE event_id = ?2 AND status = 'pending'
             AND NOT EXISTS (
                 SELECT 1 FROM agent_events AS other
                 WHERE other.session_id IS NOT NULL
                   AND other.session_id = agent_events.session_id
                   AND other.status = 'claimed'
                   AND other.event_id <> agent_events.event_id
             )",
            params![claimed_ms, event_id],
        )
        .map_err(err)?;
    Ok(changed > 0)
}

/// Mark a claimed event done. Only a `claimed` row
/// moves; `false` means the row was already terminal
/// (or never claimed). Sets `delivered_ms`
/// (AO1-J5). No events-audit row: done is the
/// normal path, and the queue state itself is the
/// record (AO1-J4).
pub fn complete_agent_event(conn: &mut Connection, event_id: &str) -> Result<bool, String> {
    let tx = conn.transaction().map_err(err)?;
    let done = complete_agent_event_tx(&tx, event_id)?;
    tx.commit().map_err(err)?;
    Ok(done)
}

/// Tx variant of `complete_agent_event` (AO-3): the
/// wake success path commits the memory writeback,
/// the Outbox row and the event-done mark in one
/// transaction, so a Run never lands half-written.
pub fn complete_agent_event_tx(
    tx: &rusqlite::Transaction<'_>,
    event_id: &str,
) -> Result<bool, String> {
    let now = now_ms() as i64;
    let changed = tx
        .execute(
            "UPDATE agent_events SET status = 'done', delivered_ms = ?1 WHERE event_id = ?2 AND status = 'claimed'",
            params![now, event_id],
        )
        .map_err(err)?;
    Ok(changed > 0)
}

/// Mark a claimed event failed. Only a `claimed` row
/// moves; `false` means the row was already terminal
/// (or never claimed). No auto-retry (honest rules):
/// the failure is written to the events audit in the
/// same transaction (test A4), so a failed event is
/// never silent. `delivered_ms` stays NULL
/// (AO1-J5).
pub fn fail_agent_event(
    conn: &mut Connection,
    event_id: &str,
    origin_device_id: &str,
) -> Result<bool, String> {
    let tx = conn.transaction().map_err(err)?;
    let changed = tx
        .execute(
            "UPDATE agent_events SET status = 'failed' WHERE event_id = ?1 AND status = 'claimed'",
            params![event_id],
        )
        .map_err(err)?;
    if changed == 0 {
        tx.commit().map_err(err)?;
        return Ok(false);
    }
    let row = tx
        .query_row(
            &format!("SELECT {AGENT_EVENT_COLS} FROM agent_events WHERE event_id = ?1"),
            params![event_id],
            agent_event_from_row,
        )
        .map_err(err)?;
    let now = now_ms() as i64;
    append_event(
        &tx,
        "agent_event",
        event_id,
        "agent_event.failed",
        &agent_event_audit_payload(&row),
        origin_device_id,
        now,
        1,
    )?;
    tx.commit().map_err(err)?;
    Ok(true)
}

pub fn get_agent_event(conn: &Connection, event_id: &str) -> Result<Option<AgentEventRow>, String> {
    conn.query_row(
        &format!("SELECT {AGENT_EVENT_COLS} FROM agent_events WHERE event_id = ?1"),
        params![event_id],
        agent_event_from_row,
    )
    .optional()
    .map_err(err)
}

/// AO-3: pending events in wake order (oldest
/// first). The driver claims from this list, one
/// pass per tick.
pub fn list_pending_agent_events(
    conn: &Connection,
    limit: i64,
) -> Result<Vec<AgentEventRow>, String> {
    let mut stmt = conn
        .prepare(&format!(
            "SELECT {AGENT_EVENT_COLS} FROM agent_events WHERE status = 'pending' ORDER BY created_ms ASC, seq ASC LIMIT ?1"
        ))
        .map_err(err)?;
    let rows = stmt
        .query_map(params![limit], agent_event_from_row)
        .map_err(err)?
        .collect::<Result<Vec<_>, _>>()
        .map_err(err)?;
    Ok(rows)
}

/// AO-3 (Q-AO-12): wakes started since `since_ms`.
/// `claimed_ms` is set at claim and never cleared,
/// so done/failed rows still count — the cap counts
/// starts, not outcomes.
pub fn count_claimed_agent_events_since(
    conn: &Connection,
    since_ms: i64,
) -> Result<i64, String> {
    conn.query_row(
        "SELECT COUNT(*) FROM agent_events WHERE claimed_ms IS NOT NULL AND claimed_ms >= ?1",
        params![since_ms],
        |row| row.get(0),
    )
    .map_err(err)
}

/// AO-3: a claimed event whose Run never finished
/// (gateway died mid-Run) returns to pending so a
/// later tick can drive it. The cutoff must exceed
/// the longest possible Run (loop 120 s budget +
/// one final step), so 10 min cannot strand a live
/// Run. No audit row: the reset is recovery, not a
/// state transition — the claim itself was never
/// audited either (AO1-J4).
pub fn reset_stale_claimed_agent_events(
    conn: &mut Connection,
    cutoff_ms: i64,
) -> Result<usize, String> {
    let changed = conn
        .execute(
            "UPDATE agent_events SET status = 'pending', claimed_ms = NULL WHERE status = 'claimed' AND claimed_ms < ?1",
            params![cutoff_ms],
        )
        .map_err(err)?;
    Ok(changed)
}

/// AO-3 (Q-AO-12): one Inbox `failed` row per
/// budget breach, deduped on `source_event_id` by
/// the `insert_inbox` INSERT OR IGNORE — a second
/// breach of the same kind + scope writes nothing.
pub fn insert_inbox_failed(
    conn: &mut Connection,
    source_event_id: &str,
) -> Result<(), String> {
    let tx = conn.transaction().map_err(err)?;
    let now = now_ms() as i64;
    insert_inbox(&tx, "failed", None, None, None, source_event_id, now)?;
    tx.commit().map_err(err)?;
    Ok(())
}

/// `agent_timers` row (see SCHEMA_V23). Status
/// words: `active` (live) → `done` / `cancelled`
/// (terminal). A `schedule` row stays `active`
/// across fires; only its `next_fire_ms` moves.
/// `recurrence_json` is `{"interval_ms": N}` for a
/// schedule row, NULL for a follow-up (AO2-J2).
const AGENT_TIMER_COLS: &str = "timer_id, seq, kind, payload_summary_json, session_id, next_fire_ms, recurrence_json, status, created_ms";

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AgentTimerRow {
    pub timer_id: String,
    pub seq: i64,
    pub kind: String,
    pub payload_summary_json: String,
    pub session_id: Option<String>,
    pub next_fire_ms: i64,
    pub recurrence_json: Option<String>,
    pub status: String,
    pub created_ms: i64,
}

fn agent_timer_from_row(row: &rusqlite::Row<'_>) -> rusqlite::Result<AgentTimerRow> {
    Ok(AgentTimerRow {
        timer_id: row.get(0)?,
        seq: row.get(1)?,
        kind: row.get(2)?,
        payload_summary_json: row.get(3)?,
        session_id: row.get(4)?,
        next_fire_ms: row.get(5)?,
        recurrence_json: row.get(6)?,
        status: row.get(7)?,
        created_ms: row.get(8)?,
    })
}

/// Create one timer, live from the start
/// (`active` — a past `next_fire_ms` is due on
/// the first tick, the D1-3 C-1 "past = due"
/// rule, test B4). The id is `timer-{seq}` (the
/// `agent-event-{seq}` precedent). No audit row
/// (AO2-J5): the fired event's `agent_event.created`
/// row is the audit trail for a fire.
pub fn create_agent_timer(
    conn: &mut Connection,
    kind: &str,
    payload_summary_json: &str,
    session_id: Option<&str>,
    next_fire_ms: i64,
    recurrence_json: Option<&str>,
) -> Result<AgentTimerRow, String> {
    let tx = conn.transaction().map_err(err)?;
    let seq = next_seq_for(&tx, "agent_timers", "timer_id")?;
    let now = now_ms() as i64;
    let timer_id = format!("timer-{seq}");
    tx.execute(
        &format!(
            "INSERT INTO agent_timers ({AGENT_TIMER_COLS})
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, 'active', ?8)"
        ),
        params![
            timer_id,
            seq,
            kind,
            payload_summary_json,
            session_id,
            next_fire_ms,
            recurrence_json,
            now,
        ],
    )
    .map_err(err)?;
    let row = AgentTimerRow {
        timer_id,
        seq,
        kind: kind.to_string(),
        payload_summary_json: payload_summary_json.to_string(),
        session_id: session_id.map(str::to_string),
        next_fire_ms,
        recurrence_json: recurrence_json.map(str::to_string),
        status: "active".to_string(),
        created_ms: now,
    };
    tx.commit().map_err(err)?;
    Ok(row)
}

pub fn get_agent_timer(
    conn: &Connection,
    timer_id: &str,
) -> Result<Option<AgentTimerRow>, String> {
    conn.query_row(
        &format!("SELECT {AGENT_TIMER_COLS} FROM agent_timers WHERE timer_id = ?1"),
        params![timer_id],
        agent_timer_from_row,
    )
    .optional()
    .map_err(err)
}

/// List timers, soonest first (AO2-J7). `limit`
/// is clamped by the caller (the swarm GET
/// precedent: default 50, 1..=200).
pub fn list_agent_timers(conn: &Connection, limit: i64) -> Result<Vec<AgentTimerRow>, String> {
    let mut stmt = conn
        .prepare(&format!(
            "SELECT {AGENT_TIMER_COLS} FROM agent_timers
             ORDER BY CAST(next_fire_ms AS INTEGER) ASC, timer_id ASC LIMIT ?1"
        ))
        .map_err(err)?;
    let rows = stmt
        .query_map(params![limit], agent_timer_from_row)
        .map_err(err)?
        .collect::<Result<Vec<_>, _>>()
        .map_err(err)?;
    Ok(rows)
}

/// Revoke a timer (AO2-J6): an `active` row moves
/// to `cancelled`; an already-terminal row is
/// returned unchanged (idempotent — the
/// deliver/requeue precedent); an unknown id
/// returns None. The row is never deleted
/// (red line 9).
pub fn revoke_agent_timer(
    conn: &mut Connection,
    timer_id: &str,
) -> Result<Option<AgentTimerRow>, String> {
    conn.execute(
        "UPDATE agent_timers SET status = 'cancelled'
         WHERE timer_id = ?1 AND status = 'active'",
        params![timer_id],
    )
    .map_err(err)?;
    get_agent_timer(conn, timer_id)
}

/// Due timers for the sweeper drive: `active`
/// rows whose `next_fire_ms` has passed. The
/// `CAST` is the E2-D batch-2 lesson — a TEXT
/// comparison would order lexicographically and
/// miss rows on old databases.
pub fn due_agent_timers(conn: &Connection, now_ms: i64) -> Result<Vec<AgentTimerRow>, String> {
    let mut stmt = conn
        .prepare(&format!(
            "SELECT {AGENT_TIMER_COLS} FROM agent_timers
             WHERE status = 'active' AND CAST(next_fire_ms AS INTEGER) <= ?1
             ORDER BY CAST(next_fire_ms AS INTEGER) ASC, timer_id ASC"
        ))
        .map_err(err)?;
    let rows = stmt
        .query_map(params![now_ms], agent_timer_from_row)
        .map_err(err)?
        .collect::<Result<Vec<_>, _>>()
        .map_err(err)?;
    Ok(rows)
}

/// AO2-J4: finalize one fire. Conditional on the
/// row still being `active` at exactly the fired
/// `next_fire_ms`, so a double-drive is a no-op
/// (the ingest in the same lock hold already
/// deduped through AO-1). Returns whether this
/// call moved the row.
pub fn finalize_timer_fire(
    conn: &mut Connection,
    timer_id: &str,
    fire_ms: i64,
    new_status: &str,
    new_next_fire_ms: i64,
) -> Result<bool, String> {
    let changed = conn
        .execute(
            "UPDATE agent_timers SET status = ?1, next_fire_ms = ?2
             WHERE timer_id = ?3 AND status = 'active'
             AND CAST(next_fire_ms AS INTEGER) = ?4",
            params![new_status, new_next_fire_ms, timer_id, fire_ms],
        )
        .map_err(err)?;
    Ok(changed > 0)
}

/// AO2-J2: the schedule recurrence is one number,
/// `{"interval_ms": N}` with N > 0. Anything else
/// (missing, non-object, non-positive) is None —
/// the create route rejects it with 400, and the
/// drive skips a row that somehow carries it.
pub fn recurrence_interval_ms(recurrence_json: &str) -> Option<i64> {
    let value: serde_json::Value = serde_json::from_str(recurrence_json).ok()?;
    let interval = value.get("interval_ms")?.as_i64()?;
    if interval > 0 {
        Some(interval)
    } else {
        None
    }
}

/// Execution deadline (plan §2.4): NULL means no
/// deadline. `set` keeps the later of the stored value
/// and the new one — a later run extends the Execution's
/// deadline to its own start + timeout; each run's budget
/// is independent, and the Execution deadline is the
/// latest run's deadline (R5-F2, Q-R5F2-01(a)).
pub fn get_execution_deadline(
    conn: &Connection,
    execution_id: &str,
) -> Result<Option<i64>, String> {
    conn.query_row(
        "SELECT deadline_ms FROM executions WHERE execution_id = ?1",
        params![execution_id],
        |row| row.get::<_, Option<i64>>(0),
    )
    .optional()
    .map_err(err)
    .map(|row| row.flatten())
}

pub fn set_execution_deadline(
    conn: &mut Connection,
    execution_id: &str,
    deadline_ms: i64,
) -> Result<(), String> {
    conn.execute(
        "UPDATE executions SET deadline_ms = max(COALESCE(deadline_ms, ?1), ?1) WHERE execution_id = ?2",
        params![deadline_ms, execution_id],
    )
    .map_err(err)?;
    Ok(())
}

/// Write one `execution.plan_position` checkpoint for an
/// Execution (plan §3.7): the completed-keys / next-key
/// payload is recomputed from the current Effect list,
/// exactly as takeover does. The only checkpoint kind in
/// the system; no new kind is added (plan §2.2).
pub fn write_plan_position_checkpoint(
    conn: &mut Connection,
    execution_id: &str,
    origin_device_id: &str,
) -> Result<CheckpointRow, String> {
    let tx = conn.transaction().map_err(err)?;
    let effects = effects_for_execution_tx(&tx, execution_id)?;
    let mut completed_keys: Vec<String> = Vec::new();
    let mut next_effect_key: Option<String> = None;
    for effect in &effects {
        let terminal = crate::effect_store::is_terminal_effect_status(&effect.status);
        match (&effect.idempotency_key, terminal) {
            (Some(key), true) => completed_keys.push(key.clone()),
            (Some(key), false) if next_effect_key.is_none() => {
                next_effect_key = Some(key.clone());
            }
            _ => {}
        }
    }
    let checkpoint = CheckpointRow {
        checkpoint_id: next_prefixed_id(&tx, "checkpoints", "checkpoint_id", "checkpoint-")?,
        execution_id: Some(execution_id.to_string()),
        execution_seq: execution_seq_tx(&tx, execution_id)?,
        kind: "execution.plan_position".to_string(),
        payload_json: serde_json::to_string(&serde_json::json!({
            "next_effect_key": next_effect_key,
            "completed_keys": completed_keys,
        }))
        .map_err(|e| format!("sqlite: cannot encode checkpoint: {e}"))?,
        origin_device_id: origin_device_id.to_string(),
        schema_version: 1,
    };
    insert_checkpoint_tx(&tx, &checkpoint)?;
    tx.commit().map_err(err)?;
    Ok(checkpoint)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::effect_store::Reconciliation;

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
            idempotency_key: Some(crate::effect_store::idempotency_key(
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
        assert_eq!(crate::effect_store::load_effects(&dir.join("effects.jsonl")).len(), 1);
        assert_eq!(crate::approval_store::load_records(&dir.join("approvals.jsonl")).len(), 1);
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
