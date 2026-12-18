//! sqlite_store::schema — split from sqlite_store.rs in R0
//! (zero behavior change; pure file move).


pub const DB_SCHEMA_VERSION: i64 = 28;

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

pub(crate) const SCHEMA_V1: &str = "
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
pub(crate) const SCHEMA_V2: &str = "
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
pub(crate) const SCHEMA_V3: &str = "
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
pub(crate) const SCHEMA_V4: &str = "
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
pub(crate) const SCHEMA_V5: &str = "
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
pub(crate) const SCHEMA_V6: &str = "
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
pub(crate) const SCHEMA_V7: &str = "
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
pub(crate) const SCHEMA_V8: &str = "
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
pub(crate) const SCHEMA_V9: &str = "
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
pub(crate) const SCHEMA_V10: &str = "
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
pub(crate) const SCHEMA_V11: &str = "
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
pub(crate) const SCHEMA_V13: &str = "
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
pub(crate) const SCHEMA_V14: &str = "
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
pub(crate) const SCHEMA_V15: &str = "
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
pub(crate) const SCHEMA_V16: &str = "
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
pub(crate) const SCHEMA_V18: &str = "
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
pub(crate) const SCHEMA_V19: &str = "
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
pub(crate) const SCHEMA_V20: &str = "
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
pub(crate) const SCHEMA_V21: &str = "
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
pub(crate) const SCHEMA_V22: &str = "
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
pub(crate) const SCHEMA_V23: &str = "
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
pub(crate) const SCHEMA_V24: &str = "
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
pub(crate) const SCHEMA_V25: &str = "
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

/// R1 v26 step: unified search index — `source_payloads`
/// (the single local fact source for item text),
/// `context_chunks` (derived, discardable slices),
/// the FTS5 external-content index over the chunks'
/// jieba token stream, and the backfill cursor table.
///
/// `source_payloads.body_text` is the item's full
/// cleaned searchable text: title line + body (mail:
/// subject + body; notes: name + plaintext; contacts:
/// display name / org / title / phones / emails /
/// addresses joined; calendar: title + location +
/// notes). `body_hash` is its sha256. The chunk layer
/// is a pure function of this row (title /
/// heading_path / occurred_at are stored here so a
/// rebuild needs no other table). `deleted` is the
/// tombstone, `privacy_scope` defaults `local`,
/// `sync_seq` is the R6 sync reservation (0 in R1),
/// `updated_at` is the last index write (ms).
/// `context_chunks.chunk_id` is deterministic
/// (`chunk-{source_type}-{source_id}-{n}`) so a
/// rebuild re-inserts identical rows. `tokens_text`
/// is the jieba space-joined token stream the FTS
/// index is built from — derived data at the chunk
/// layer, like `body_text`; the FTS table itself
/// stores no content (`content='context_chunks'`).
/// Triggers keep the FTS index in sync with chunk
/// writes; the `content_rowid` is the chunks rowid.
pub(crate) const SCHEMA_V26: &str = "
CREATE TABLE IF NOT EXISTS source_payloads (
    source_type TEXT NOT NULL,
    source_id TEXT NOT NULL,
    native_id TEXT NOT NULL,
    title TEXT NOT NULL,
    heading_path TEXT NOT NULL,
    body_text TEXT NOT NULL,
    body_hash TEXT NOT NULL,
    occurred_at INTEGER NOT NULL,
    privacy_scope TEXT NOT NULL DEFAULT 'local',
    updated_at INTEGER NOT NULL,
    sync_seq INTEGER NOT NULL DEFAULT 0,
    deleted INTEGER NOT NULL DEFAULT 0,
    origin_device_id TEXT NOT NULL,
    PRIMARY KEY (source_type, source_id)
);
CREATE INDEX IF NOT EXISTS idx_source_payloads_native ON source_payloads (source_type, native_id);
CREATE TABLE IF NOT EXISTS context_chunks (
    chunk_id TEXT PRIMARY KEY,
    source_type TEXT NOT NULL,
    source_id TEXT NOT NULL,
    native_id TEXT NOT NULL,
    source_uri TEXT NOT NULL,
    title TEXT NOT NULL,
    heading_path TEXT NOT NULL,
    body_text TEXT NOT NULL,
    tokens_text TEXT NOT NULL,
    chunk_index INTEGER NOT NULL,
    occurred_at INTEGER NOT NULL,
    privacy_scope TEXT NOT NULL DEFAULT 'local',
    updated_at INTEGER NOT NULL,
    sync_seq INTEGER NOT NULL DEFAULT 0,
    deleted INTEGER NOT NULL DEFAULT 0,
    origin_device_id TEXT NOT NULL,
    UNIQUE (source_type, source_id, chunk_index)
);
CREATE INDEX IF NOT EXISTS idx_context_chunks_source_time ON context_chunks (source_type, occurred_at);
CREATE INDEX IF NOT EXISTS idx_context_chunks_source ON context_chunks (source_id);
CREATE VIRTUAL TABLE IF NOT EXISTS context_chunks_fts USING fts5(
    tokens_text, content='context_chunks', content_rowid='rowid',
    tokenize='unicode61'
);
CREATE TRIGGER IF NOT EXISTS trg_context_chunks_ai AFTER INSERT ON context_chunks BEGIN
    INSERT INTO context_chunks_fts(rowid, tokens_text) VALUES (new.rowid, new.tokens_text);
END;
CREATE TRIGGER IF NOT EXISTS trg_context_chunks_ad AFTER DELETE ON context_chunks BEGIN
    INSERT INTO context_chunks_fts(context_chunks_fts, rowid, tokens_text) VALUES ('delete', old.rowid, old.tokens_text);
END;
CREATE TRIGGER IF NOT EXISTS trg_context_chunks_au AFTER UPDATE ON context_chunks BEGIN
    INSERT INTO context_chunks_fts(context_chunks_fts, rowid, tokens_text) VALUES ('delete', old.rowid, old.tokens_text);
    INSERT INTO context_chunks_fts(rowid, tokens_text) VALUES (new.rowid, new.tokens_text);
END;
CREATE TABLE IF NOT EXISTS search_backfill_state (
    source_type TEXT PRIMARY KEY,
    last_rowid INTEGER NOT NULL DEFAULT 0,
    last_source_id TEXT NOT NULL DEFAULT '',
    processed INTEGER NOT NULL DEFAULT 0,
    done INTEGER NOT NULL DEFAULT 0,
    last_error TEXT,
    updated_ms INTEGER NOT NULL
);
";

/// R2 v27 step: entity unification + bitemporal
/// fact edges (`personal_entities` /
/// `entity_identifiers` / `entity_links` /
/// `bitemporal_edges`).
///
/// `personal_entities` is the unified person: one
/// row per real person, built from contacts cards
/// (the backbone) plus mail senders. `display_name` /
/// `organization` / `job_title` come from the most
/// complete card (most non-empty fields wins, ties
/// break by latest `updated_ms`); `deleted` is the
/// tombstone (an entity is voided, never hard
/// deleted — Q-R2-07).
///
/// `entity_identifiers` is one row per deterministic
/// identity: `kind` is `email` or `phone`
/// (`imessage_handle` / `git_email` reserved, not
/// built in R2); `value_normalized` is the lowercase
/// email or the de-formatted phone digits; UNIQUE
/// (`kind`, `value_normalized`) is the hard merge
/// constraint — one identifier belongs to exactly one
/// entity.
///
/// `entity_links` is the traceability: one row per
/// (entity, source row) pair, so an entity lookup can
/// list every source row behind it. `conflict` marks
/// links whose source row's identifiers resolve to
/// more than one entity (no auto-merge; the conflict
/// is visible, human disambiguation is later).
///
/// `bitemporal_edges` is the minimal fact-edge table:
/// only two `edge_type` values in R2
/// (`promised_to_send`, `scheduled`). `status` is the
/// confirmation axis (`candidate` / `confirmed`),
/// separate from the time axis. The four timestamps
/// are the whole validity story (Q-R2-06 (a)): no
/// `deleted` column on this table — `valid_at` is
/// when the fact becomes true, `invalid_at` when it
/// stops being true, `created_at` when the row was
/// written, `expired_at` when the row was superseded;
/// NULL means "not yet". Evidence is the A anchor
/// (`source_type` / `source_id` / `body_hash`) plus
/// the B auxiliary (`chunk_id` / `snippet`,
/// nullable). `rule_id` / `rule_version` are filled
/// only for rule-produced edges; `effect_id` only
/// when a confirmation binds an Effect.
pub(crate) const SCHEMA_V27: &str = "
CREATE TABLE IF NOT EXISTS personal_entities (
    entity_id TEXT PRIMARY KEY,
    display_name TEXT NOT NULL,
    organization TEXT NOT NULL DEFAULT '',
    job_title TEXT NOT NULL DEFAULT '',
    created_at INTEGER NOT NULL,
    updated_at INTEGER NOT NULL,
    deleted INTEGER NOT NULL DEFAULT 0,
    sync_seq INTEGER NOT NULL DEFAULT 0,
    privacy_scope TEXT NOT NULL DEFAULT 'local',
    origin_device_id TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS entity_identifiers (
    entity_id TEXT NOT NULL,
    kind TEXT NOT NULL,
    value_normalized TEXT NOT NULL,
    source_type TEXT NOT NULL,
    source_id TEXT NOT NULL,
    created_at INTEGER NOT NULL,
    UNIQUE (kind, value_normalized)
);
CREATE INDEX IF NOT EXISTS idx_entity_identifiers_entity ON entity_identifiers (entity_id);
CREATE TABLE IF NOT EXISTS entity_links (
    entity_id TEXT NOT NULL,
    source_type TEXT NOT NULL,
    source_id TEXT NOT NULL,
    native_id TEXT NOT NULL,
    conflict INTEGER NOT NULL DEFAULT 0,
    created_at INTEGER NOT NULL,
    UNIQUE (entity_id, source_type, source_id)
);
CREATE INDEX IF NOT EXISTS idx_entity_links_source ON entity_links (source_type, source_id);
CREATE TABLE IF NOT EXISTS bitemporal_edges (
    edge_id TEXT PRIMARY KEY,
    edge_type TEXT NOT NULL,
    subject_kind TEXT NOT NULL,
    subject_id TEXT NOT NULL,
    object_kind TEXT NOT NULL,
    object_id TEXT NOT NULL,
    due_ms INTEGER,
    end_ms INTEGER,
    status TEXT NOT NULL,
    valid_at INTEGER NOT NULL,
    invalid_at INTEGER,
    created_at INTEGER NOT NULL,
    expired_at INTEGER,
    source_type TEXT NOT NULL,
    source_id TEXT NOT NULL,
    body_hash TEXT NOT NULL,
    chunk_id TEXT,
    snippet TEXT,
    rule_id TEXT NOT NULL DEFAULT '',
    rule_version TEXT NOT NULL DEFAULT '',
    effect_id TEXT NOT NULL DEFAULT '',
    updated_at INTEGER NOT NULL,
    sync_seq INTEGER NOT NULL DEFAULT 0,
    privacy_scope TEXT NOT NULL DEFAULT 'local',
    origin_device_id TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_bitemporal_edges_subject ON bitemporal_edges (subject_id, valid_at);
CREATE INDEX IF NOT EXISTS idx_bitemporal_edges_type ON bitemporal_edges (edge_type, valid_at);
CREATE INDEX IF NOT EXISTS idx_bitemporal_edges_object ON bitemporal_edges (object_id, valid_at);
";

/// R3 v28 step: the vector layer for hybrid search
/// (`context_chunks_vec` + `vector_backfill_state`).
///
/// `context_chunks_vec` is a plain table (no vec0
/// virtual table — the v1 sqlite-vec route is dead,
/// see the R3 brief): one row per chunk, the
/// embedding a 512-dim f32 little-endian BLOB
/// (2,048 B/row) from `bge-small-zh-v1.5`
/// (Q-R3-01 (a)). `chunk_id` is the deterministic
/// chunk id, one-to-one with
/// `context_chunks.chunk_id`; the vector layer is
/// derived and discardable (a rebuild re-derives it
/// from the chunks), so deleting a vector row when
/// its chunk is deleted or rewritten is derived-layer
/// maintenance, not a fact delete — it rides the
/// same transaction as the chunk write. The body
/// text itself is stored exactly once
/// (`source_payloads` is the fact source).
///
/// `vector_backfill_state` is the vector backfill
/// cursor, shaped like `search_backfill_state`
/// (`source_type` PK, `last_rowid`,
/// `last_chunk_id`, `processed`, `done`,
/// `last_error`, `updated_ms`), plus the R6 sync
/// reservations the draft's correction 4 requires
/// on new tables: `updated_at` / `sync_seq`, a
/// `deleted` tombstone, and `privacy_scope`.
pub(crate) const SCHEMA_V28: &str = "
CREATE TABLE IF NOT EXISTS context_chunks_vec (
    chunk_id TEXT PRIMARY KEY,
    embedding BLOB NOT NULL,
    updated_ms INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS vector_backfill_state (
    source_type TEXT PRIMARY KEY,
    last_rowid INTEGER NOT NULL DEFAULT 0,
    last_chunk_id TEXT NOT NULL DEFAULT '',
    processed INTEGER NOT NULL DEFAULT 0,
    done INTEGER NOT NULL DEFAULT 0,
    last_error TEXT,
    updated_ms INTEGER NOT NULL,
    updated_at INTEGER NOT NULL DEFAULT 0,
    sync_seq INTEGER NOT NULL DEFAULT 0,
    deleted INTEGER NOT NULL DEFAULT 0,
    privacy_scope TEXT NOT NULL DEFAULT 'local'
);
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
pub(crate) const SCHEMA_V17: &str = "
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
pub(crate) const SCHEMA_V12: &str = "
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

