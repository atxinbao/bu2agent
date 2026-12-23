//! server::effects — split from server.rs in R0
//! (zero behavior change; pure file move).

use super::*;

pub(crate) fn unknown_record(what: &str) -> Response {
    (
        StatusCode::NOT_FOUND,
        Json(serde_json::json!({ "error": format!("unknown {what}") })),
    )
        .into_response()
}

/// Create a Worktree record (P3-A records, P3-C driver):
/// validates the Location (exists, active), normalizes the
/// relative directory, requires the directory to already
/// exist inside the Location root, then allocates the id and
/// persists. Returns the record or a short error code (the
/// HTTP route maps it to 400; the driver only warns). P3-A
/// creates no directories and runs no `git worktree add` —
/// the P3-C driver calls this after the command created it.
pub(crate) fn create_worktree_record(
    state: &AppState,
    location_id: String,
    directory_relative: String,
    branch_label: String,
    project_id: Option<String>,
) -> Result<Worktree, &'static str> {
    if branch_label.len() > 4096 {
        return Err("branch_label is too long");
    }
    // The location must exist and be active.
    let canonical_root = {
        let locations = state.locations.lock().expect("location lock");
        let Some(location) = locations.get(&location_id) else {
            return Err("unknown location");
        };
        if location.status != LOCATION_ACTIVE {
            return Err("location is archived");
        }
        match location_canonical_root(location) {
            Some(root) => root,
            None => return Err("location directory is unavailable"),
        }
    };
    // A stated project must exist (an archived project may
    // still be referenced; it reads back with its status).
    if let Some(project_id) = &project_id {
        let projects = state.projects.lock().expect("project lock");
        if !projects.contains_key(project_id) {
            return Err("unknown project");
        }
    }
    // `directory_relative` is lexically normalized (`..` and
    // absolute paths rejected); "" means the Location root.
    let relative = if directory_relative.is_empty() {
        String::new()
    } else {
        match crate::operation_binding::normalize_path(&directory_relative) {
            Some(normalized) => normalized,
            None => return Err("directory escapes the location"),
        }
    };
    // Join, canonicalize, and containment-check back inside
    // the root; the directory must already exist.
    let Some(_target) =
        crate::code_search::worktree_canonical_dir(&canonical_root, &relative)
    else {
        return Err("directory does not exist or escapes the location");
    };
    let mut next = state.next_worktree_id.lock().expect("worktree id lock");
    let id = format!("worktree-{}", *next);
    *next += 1;
    drop(next);
    let now = now_ms();
    let record = Worktree {
        worktree_id: id.clone(),
        location_id,
        directory_relative: relative,
        branch_label,
        project_id,
        status: WORKTREE_ACTIVE.to_string(),
        created_ms: now,
        updated_ms: now,
    };
    state
        .worktrees
        .lock()
        .expect("worktree lock")
        .insert(record.worktree_id.clone(), record.clone());
    persist_worktree(state, &record);
    Ok(record)
}

// --- Email read surface (Task 22, batch 1, option A) ---
//
// Live queries against the configured MailSource, no
// sync cache, no approval loop (reads). Error mapping:
// NotFound -> 404, Unavailable -> 501, Denied -> 403,
// Upstream -> 502. The packaged Mac app uses the
// AppleScript source; other platforms answer 501.

/// P2: loop-tool rendering for mail reads. Plain text so the model
/// can cite message/thread ids directly. When the rendering exceeds
/// the loop's 4096-byte tool-result bound, a truncation notice
/// leads: it survives ToolMessage::from_outcome's cut from the
/// start, while the summary's truncated flag still reports the cut.
/// Bodies are never logged; only the rendered tool result (which
/// the model sees) carries the notice.
const EMAIL_TRUNCATION_NOTICE: &str =
    "（注：内容过长已截断，仅展示前一部分；摘要/引用时请注明基于已读部分。）";

pub(crate) fn email_rendered(rendered: String) -> String {
    if rendered.len() > 4096 {
        format!("{EMAIL_TRUNCATION_NOTICE}\n{rendered}")
    } else {
        rendered
    }
}

/// P2: generic loop-tool error text for mail failures. Mirrors
/// mail_error_response's public strings, never the underlying
/// detail (stderr may contain local paths).
pub(crate) fn email_error_text(err: MailError) -> String {
    match err {
        MailError::NotFound(what) => format!("unknown {what}"),
        MailError::Unavailable(_) => "mail source unavailable".to_string(),
        MailError::Denied => "mail automation denied".to_string(),
        MailError::Upstream(_) => "mail source error".to_string(),
        // D1-6b-1: the loop-tool text stays generic —
        // the send route distinguishes these itself.
        MailError::NotRunning | MailError::Timeout(_) => "mail source error".to_string(),
    }
}

/// MCL-1: the imessage loop-tool error text (the
/// `email_error_text` precedent — generic, never a
/// mail error string).
pub(crate) fn imessage_error_text(err: IMessageError) -> String {
    match err {
        IMessageError::NotFound(what) => format!("unknown {what}"),
        IMessageError::Unavailable(_) => "imessage source unavailable".to_string(),
        IMessageError::Denied => "imessage automation denied".to_string(),
        IMessageError::Upstream(_) => "imessage source error".to_string(),
        IMessageError::NotRunning | IMessageError::Timeout => "imessage source error".to_string(),
    }
}

// --- Tasks (deterministic task loop) ---
//
// A task is a directory + a report artifact. The manual flow stays
// frontend-driven (read -> generate -> approve -> write) through
// tasks_update. Round 3b adds a gateway runner (task_runner):
// run/resume spawn it, it generates to draft_ready, execute
// consumes the bound approval and writes, reject decides the
// approval rejected, cancel stops it between steps. Records
// persist as JSONL when MOCK_TASKS_PATH is set, mirroring the
// approval store; draft bodies live in the task_drafts sidecar,
// never in the record.

/// Append one task record to the persistence file, when configured.
/// Best-effort, mirroring persist_approval.
pub(crate) fn persist_task(state: &AppState, record: &TaskFileRecord) {
    let Some(path) = &state.tasks_path else { return };
    append_task(path, record);
}

/// Migrated-domain read snapshots. In SQLite mode these read
/// SQLite (the authority); in shadow / JSONL mode they read
/// the in-memory maps. `None` means SQLite mode with no usable
/// connection (broken): callers must fail closed, never fall
/// back to the maps or to JSONL.
pub(crate) fn executions_snapshot(state: &AppState) -> Option<Vec<ExecutionFileRecord>> {
    if state.sqlite_mode() == StateBackend::Sqlite {
        if state.sqlite_is_broken() {
            return None;
        }
        let sqlite = state.sqlite.as_ref()?;
        let conn = sqlite.lock().expect("sqlite lock");
        return sqlite_store::list_executions(&conn).ok();
    }
    Some(
        state
            .executions
            .lock()
            .expect("execution lock")
            .values()
            .cloned()
            .collect(),
    )
}

pub(crate) fn effects_snapshot(state: &AppState) -> Option<Vec<EffectFileRecord>> {
    if state.sqlite_mode() == StateBackend::Sqlite {
        if state.sqlite_is_broken() {
            return None;
        }
        let sqlite = state.sqlite.as_ref()?;
        let conn = sqlite.lock().expect("sqlite lock");
        return sqlite_store::list_effects(&conn).ok();
    }
    Some(
        state
            .effects
            .lock()
            .expect("effect lock")
            .values()
            .cloned()
            .collect(),
    )
}

/// P0-D persist for executions. Shadow mode appends JSONL
/// (authoritative) and shadow-writes SQLite (failure warns +
/// counts, never changes the response). SQLite mode writes
/// SQLite in one transaction (event + state + derived Inbox)
/// and regenerates the JSONL audit export best-effort; no
/// JSONL append happens. A SQLite-mode failure marks the state
/// broken so migrated-domain routes fail closed.
/// Plus the P0-E creation-time workspace snapshot, written in
/// the SAME SQLite transaction
/// as the execution row (never a second transaction: a crash
/// between the two would leave an execution without its locked
/// snapshot, or a snapshot without its execution). Only
/// `create_execution` passes a snapshot; every later write of
/// the same execution passes None, so the snapshot row is
/// created exactly once and never rewritten.
pub(crate) fn persist_execution_with_snapshot(
    state: &AppState,
    record: &ExecutionFileRecord,
    snapshot: Option<&sqlite_store::SnapshotRow>,
) {
    match state.sqlite_mode() {
        StateBackend::Sqlite => {
            let Some(sqlite) = &state.sqlite else {
                *state.sqlite_broken.lock().expect("sqlite broken lock") = true;
                eprintln!("warning: P0-D SQLite unavailable for execution {}", record.execution_id);
                return;
            };
            let mut conn = sqlite.lock().expect("sqlite lock");
            let result = match snapshot {
                Some(row) => sqlite_store::upsert_execution_with_snapshot(&mut conn, record, row),
                None => sqlite_store::upsert_execution(&mut conn, record),
            };
            match result {
                Ok(()) => {
                    if let Some(path) = &state.executions_path {
                        if let Err(detail) = sqlite_store::export_executions(&conn, path) {
                            eprintln!("warning: P0-D executions audit export failed: {detail}");
                        }
                    }
                }
                Err(detail) => {
                    *state.sqlite_broken.lock().expect("sqlite broken lock") = true;
                    eprintln!("warning: P0-D SQLite execution persist failed: {detail}");
                }
            }
        }
        StateBackend::Shadow => {
            if let Some(path) = &state.executions_path {
                append_execution(path, record);
            }
            if let Some(sqlite) = &state.sqlite {
                let mut conn = sqlite.lock().expect("sqlite lock");
                let result = match snapshot {
                    Some(row) => {
                        sqlite_store::upsert_execution_with_snapshot(&mut conn, record, row)
                    }
                    None => sqlite_store::upsert_execution(&mut conn, record),
                };
                if let Err(detail) = result {
                    *state.sqlite_shadow_failures.lock().expect("shadow failures lock") += 1;
                    eprintln!("warning: P0-D shadow execution write failed: {detail}");
                }
            }
        }
        StateBackend::Jsonl => {
            if let Some(path) = &state.executions_path {
                append_execution(path, record);
            }
        }
    }
}

pub(crate) fn execution_number(execution_id: &str) -> u64 {
    execution_id.strip_prefix("execution-").and_then(|n| n.parse::<u64>().ok()).unwrap_or(0)
}

/// Phase 1 creation entry: Task Runner and Loop Engine each call
/// this when they start an attempt. The old task-N / loop-N id is
/// kept as a reference; exactly one of the two is set. The record
/// is created with status "running" and is not transitioned by
/// phase 1 (state convergence is phase 4). A task resume spawns a
/// fresh runner attempt, so it gets a fresh Execution; whether a
/// resume continues the same Execution is a phase 4 (Q6) decision,
/// not something this shell may pre-decide. Old paths are
/// untouched: this only adds a record.
/// P0-E snapshot content for one new Execution (plan §3.2).
/// Every value comes from a store this process already holds;
/// nothing is invented. `files_root` is the gateway state home
/// (the SQLite file's parent directory when SQLite is
/// configured, else the files root), made absolute — an
/// APPROXIMATION, not a modelled Workspace root: no Workspace
/// object exists yet, and this comment must stay attached to
/// the value until one does. `policy_binding_ids_json` holds
/// content digests, not record ids, because the policy store
/// has no policy-record ids to reference (network rules are a
/// list, permissions are a settings block). `memory_scope` is
/// the literal "default" placeholder (no memory-scope concept
/// exists yet; the column is NOT NULL, so it cannot be empty).
/// The snapshot id is tied to the execution number
/// (`snapshot-N` for `execution-N`): one execution, one
/// snapshot, no second counter that could race the id lock.
/// P3-A: the two policy digests the snapshot freezes as
/// `policy_binding_ids_json` entries, shared with the
/// binding's single `policy_digest` so no third digest
/// vocabulary exists. `network-rules` is the live network
/// rule list; `permissions` is the effective policy.
fn policy_digests(state: &AppState) -> (String, String) {
    let rules = state.policy_rules.lock().expect("policy rules lock").clone().unwrap_or_default();
    let rules_digest = crate::policy_store::network_rules_digest(&rules);
    let effective = policy_effective(state);
    let effective_json = serde_json::to_value(&effective).expect("effective policy serialize");
    let permissions_digest =
        sqlite_store::sha256_hex(sqlite_store::canonical_json(&effective_json).as_bytes());
    (rules_digest, permissions_digest)
}

/// E2-B §3.4: retain one network rules version under its
/// snapshot digest, so an Execution created while these rules
/// were live keeps resolving to them after a later change.
/// Old versions are never evicted (see the field doc).
pub(crate) fn retain_policy_rules_version(state: &AppState, rules: &[NetworkRule]) {
    let digest = crate::policy_store::network_rules_digest(rules);
    state
        .policy_rule_versions
        .lock()
        .expect("policy rule versions lock")
        .insert(digest, rules.to_vec());
}

/// E2-B §3.4 (snapshot gate): the network rules an
/// Execution was created under, resolved from its frozen
/// snapshot digest — NOT live policy. Returns None when the
/// Execution has no snapshot (JSONL mode), the snapshot
/// carries no network-rules digest, or the version is not
/// retained; the caller falls back to live rules then. Only
/// the network-rules component is gated: it is the only
/// policy enforced at execution time (the model deny check);
/// the snapshot's `permissions` digest has no execution-time
/// enforcement point to gate — its readers are config routes
/// and creation-time snapshots.
pub(crate) fn frozen_network_rules_for_execution(
    state: &AppState,
    execution_id: &str,
) -> Option<Vec<NetworkRule>> {
    let sqlite = state.sqlite.as_ref()?;
    if state.sqlite_is_broken() {
        return None;
    }
    let conn = sqlite.lock().expect("sqlite lock");
    let execution = sqlite_store::get_execution(&conn, execution_id).ok()??;
    let snapshot_id = execution.workspace_snapshot_id?;
    let snapshot = sqlite_store::get_snapshot(&conn, &snapshot_id).ok()??;
    let ids: Vec<String> = serde_json::from_str(&snapshot.policy_binding_ids_json).ok()?;
    let digest = ids.iter().find_map(|entry| {
        entry
            .strip_prefix("network-rules:sha256:")
            .map(|hex| hex.to_string())
    })?;
    state
        .policy_rule_versions
        .lock()
        .expect("policy rule versions lock")
        .get(&digest)
        .cloned()
}

/// P3-A: the binding's single policy digest, frozen at
/// binding creation: `sha256(canonical_json({network_rules,
/// effective_permissions}))` over the two digests above.
pub(crate) fn compute_policy_digest(state: &AppState) -> String {
    let (rules_digest, permissions_digest) = policy_digests(state);
    let value = serde_json::json!({
        "network_rules": rules_digest,
        "effective_permissions": permissions_digest,
    });
    sqlite_store::sha256_hex(sqlite_store::canonical_json(&value).as_bytes())
}

/// P3-A: a Location's root fingerprint:
/// `sha256(canonical_json({workspace_id, canonical_root}))`.
/// It detects "the root was rebound", not content drift.
pub(crate) fn location_root_sha256(workspace_id: &str, canonical_root: &str) -> String {
    let value = serde_json::json!({
        "workspace_id": workspace_id,
        "canonical_root": canonical_root,
    });
    sqlite_store::sha256_hex(sqlite_store::canonical_json(&value).as_bytes())
}

/// P3-A: the binding frozen into a new Execution's snapshot.
/// All three values come from the bound Worktree's Location;
/// `root_digest` is that Location's `root_sha256`.
#[derive(Debug, Clone)]
pub(crate) struct SnapshotBinding {
    pub location_id: String,
    pub worktree_id: String,
    pub root_digest: String,
}

/// Resolve a worktree id to its snapshot binding. The
/// worktree must exist and be active, and its Location must
/// exist and be active; anything else is a caller error.
pub(crate) fn resolve_worktree_binding(
    state: &AppState,
    worktree_id: &str,
) -> Result<SnapshotBinding, &'static str> {
    let worktrees = state.worktrees.lock().expect("worktree lock");
    let Some(worktree) = worktrees.get(worktree_id) else {
        return Err("unknown worktree");
    };
    if worktree.status != WORKTREE_ACTIVE {
        return Err("worktree is archived");
    }
    let location_id = worktree.location_id.clone();
    let worktree_id = worktree.worktree_id.clone();
    drop(worktrees);
    let locations = state.locations.lock().expect("location lock");
    let Some(location) = locations.get(&location_id) else {
        return Err("unknown location");
    };
    if location.status != LOCATION_ACTIVE {
        return Err("location is archived");
    }
    Ok(SnapshotBinding {
        location_id,
        worktree_id,
        root_digest: location.root_sha256.clone(),
    })
}

/// Canonical directory of a worktree: its Location's
/// canonical root joined with `directory_relative`, then
/// canonicalized and containment-checked back inside the
/// root (a symlinked `directory_relative` that escapes is
/// rejected). `None` when the directory does not exist or
/// escapes.
pub(crate) fn worktree_canonical_root(state: &AppState, worktree: &Worktree) -> Option<PathBuf> {
    let locations = state.locations.lock().expect("location lock");
    let location = locations.get(&worktree.location_id)?;
    let root = Path::new(&location.canonical_root);
    crate::code_search::worktree_canonical_dir(root, &worktree.directory_relative)
}

/// P3-A: the canonical root of a Location, for containment
/// checks. The stored `canonical_root` was canonicalized at
/// creation; re-canonicalizing here keeps the check honest
/// if the directory was replaced by a symlink since.
/// Canonical root of a Location, by id (P3-C: the driver
/// and the observe path relativize run paths against it).
/// None when the Location is missing, archived, or its
/// directory is unavailable.
pub(crate) fn location_root_for_id(state: &AppState, location_id: &str) -> Option<PathBuf> {
    let locations = state.locations.lock().expect("location lock");
    let location = locations.get(location_id)?;
    if location.status != LOCATION_ACTIVE {
        return None;
    }
    location_canonical_root(location)
}

fn location_canonical_root(location: &Location) -> Option<PathBuf> {
    let canonical = Path::new(&location.canonical_root).canonicalize().ok()?;
    if !canonical.is_dir() {
        return None;
    }
    Some(canonical)
}

fn build_workspace_snapshot(
    state: &AppState,
    snapshot_id: &str,
    instruction_digest: &str,
    binding: Option<&SnapshotBinding>,
    scope: &crate::memory_store::MemoryScope,
) -> sqlite_store::SnapshotRow {
    let home = match &state.sqlite_path {
        Some(path) => path.parent().map(|parent| parent.to_path_buf()),
        None => None,
    }
    .unwrap_or_else(|| state.files_root.clone());
    let absolute = if home.is_absolute() {
        home.clone()
    } else {
        std::env::current_dir().unwrap_or_default().join(&home)
    };
    let files_root = absolute
        .canonicalize()
        .unwrap_or(absolute)
        .to_string_lossy()
        .into_owned();
    // D1-1 content digest: same canonical-JSON + SHA-256
    // algorithm as `snapshot_content_sha256`, applied to one
    // source's content (handle + status, no secret, no
    // timestamps) so a config drift changes the snapshot
    // hash while a routine heartbeat does not.
    let content_digest = |value: serde_json::Value| {
        sqlite_store::sha256_hex(sqlite_store::canonical_json(&value).as_bytes())
    };
    // Connector entries: connected connections, excluding a
    // connector whose accounts are all unlinked (connected
    // lives on the connection row, unlinked on the account row;
    // a connector with no accounts at all still counts when its
    // connection says connected). Each entry is
    // "<id>:sha256:<digest>" where the digest covers the
    // connection state and the account handles only.
    // Sorted, deduplicated.
    let connections = state.connector_connections.lock().expect("connector connections lock");
    let accounts = state.connector_accounts.lock().expect("connector accounts lock");
    let mut connector_ids: Vec<String> = connections
        .iter()
        .filter(|(_, connected)| **connected)
        .map(|(id, _)| id.clone())
        .filter(|id| {
            let rows: Vec<_> = accounts.values().filter(|a| &a.connector_id == id).collect();
            rows.is_empty() || rows.iter().any(|a| !a.unlinked)
        })
        .map(|id| {
            let mut handles: Vec<(&str, bool)> = accounts
                .values()
                .filter(|a| a.connector_id == id)
                .map(|a| (a.account_id.as_str(), a.unlinked))
                .collect();
            handles.sort();
            let digest = content_digest(serde_json::json!({
                "accounts": handles
                    .iter()
                    .map(|(account_id, unlinked)| serde_json::json!({
                        "account_id": account_id,
                        "unlinked": unlinked,
                    }))
                    .collect::<Vec<_>>(),
                "connected": true,
                "connector_id": id,
            }));
            format!("{id}:sha256:{digest}")
        })
        .collect();
    drop(accounts);
    drop(connections);
    connector_ids.sort();
    connector_ids.dedup();
    // Device entries: non-unpaired nodes, same
    // "<id>:sha256:<digest>" shape. The digest covers the
    // node's identity and status only — no heartbeat or
    // creation timestamps.
    let mut device_ids: Vec<String> = state
        .nodes
        .lock()
        .expect("node lock")
        .values()
        .filter(|node| !node.unpaired)
        .map(|node| {
            let digest = content_digest(serde_json::json!({
                "name": node.name,
                "node_id": node.node_id,
                "status": node.status,
                "unpaired": node.unpaired,
            }));
            format!("{}:sha256:{digest}", node.node_id)
        })
        .collect();
    device_ids.sort();
    device_ids.dedup();
    let (rules_digest, permissions_digest) = policy_digests(state);
    let policy_binding_ids_json = serde_json::to_string(&[
        format!("network-rules:sha256:{rules_digest}"),
        format!("permissions:sha256:{permissions_digest}"),
    ])
    .expect("policy bindings serialize");
    let mut row = sqlite_store::SnapshotRow {
        snapshot_id: snapshot_id.to_string(),
        content_sha256: String::new(),
        files_root,
        connector_ids_json: serde_json::to_string(&connector_ids).expect("connector ids serialize"),
        device_ids_json: serde_json::to_string(&device_ids).expect("device ids serialize"),
        policy_binding_ids_json,
        // D1-5 (Q-D1-52): the snapshot freezes the scope
        // triple of the Execution's binding — the Task's
        // workspace/project links plus the caller's
        // session. No binding at all means the all-empty
        // (global) triple, canonical "{}". Old rows are
        // untouched (insert-only), so their frozen scope
        // stays byte-identical.
        memory_scope: scope.canonical(),
        instruction_digest: instruction_digest.to_string(),
        origin_device_id: state.origin_device_id.clone(),
        schema_version: 1,
        binding_location_id: binding.map(|b| b.location_id.clone()),
        binding_worktree_id: binding.map(|b| b.worktree_id.clone()),
        binding_root_digest: binding.map(|b| b.root_digest.clone()),
    };
    row.content_sha256 = sqlite_store::snapshot_content_sha256(&row);
    row
}

/// P0-E: a fresh attempt supersedes any still-running
/// Execution a crashed earlier attempt left behind.
/// (Moved from routes_tasks.rs for the ORC-2 runner:
/// the Execution is now created in the runner, at the
/// point execution actually starts, not in the run /
/// resume handlers.)
pub(crate) fn supersede_old_task_executions(
    state: &AppState,
    task_id: &str,
    keep_execution_id: &str,
) {
    let Some(records) = executions_snapshot(state) else {
        return;
    };
    for record in records {
        if record.task_id.as_deref() != Some(task_id) {
            continue;
        }
        if record.execution_id == keep_execution_id {
            continue;
        }
        if record.status != "running" {
            continue;
        }
        close_execution(state, &record.execution_id, "cancelled");
    }
}

pub(crate) fn create_execution(
    state: &AppState,
    task_id: Option<String>,
    loop_id: Option<String>,
) -> ExecutionFileRecord {
    // D1-1: a task execution serves the task's linked goal,
    // resolved from the Task record here. Tasks carry no
    // session in their request, so session_id stays None
    // for task executions (loop executions pass theirs
    // from the loop start caller).
    let goal_id = task_id.as_ref().and_then(|id| {
        state
            .tasks
            .lock()
            .expect("task lock")
            .get(id)
            .and_then(|record| record.goal_id.clone())
    });
    create_execution_with_binding(state, task_id, loop_id, None, None, goal_id)
}

/// P3-A: Execution creation with an optional frozen binding.
/// The snapshot's three binding columns come from here; every
/// other creation path passes `None` and keeps them NULL.
/// D1-1: `session_id` and `goal_id` are passed through by
/// the caller that has them (loop start passes both from
/// the StartLoop request; task executions resolve the goal
/// from the Task record in `create_execution` above and
/// pass no session; worker runs and adapters pass neither).
pub(crate) fn create_execution_with_binding(
    state: &AppState,
    task_id: Option<String>,
    loop_id: Option<String>,
    binding: Option<SnapshotBinding>,
    session_id: Option<String>,
    goal_id: Option<String>,
) -> ExecutionFileRecord {
    let mut next = state.next_execution_id.lock().expect("execution id lock");
    let number = *next;
    *next += 1;
    drop(next);
    let id = format!("execution-{number}");
    // P0-E fills the two P0-A reserved fields at creation.
    // Worker: the process's current WorkerSession, when one
    // exists (SQLite mode after the recovery scan; pure JSONL
    // mode has no WorkerSession concept, so this stays None).
    // Instruction template digest (plan §3.3): the task prompt
    // prefix, the loop system constant, or the empty string for
    // adapter executions — the template, never a synthesized
    // prompt (synthesis happens after creation, inside the
    // driver, and cannot be snapshotted here).
    let instruction_digest = if task_id.is_some() {
        sqlite_store::sha256_hex(crate::task_runner::PROMPT_PREFIX.as_bytes())
    } else if loop_id.is_some() {
        sqlite_store::sha256_hex(crate::deepseek_loop::SYSTEM.as_bytes())
    } else {
        sqlite_store::sha256_hex(b"")
    };
    let worker_session_id = state.current_worker_session();
    // D1-5 (Q-D1-52): the scope triple frozen into the
    // snapshot is derived from the Execution's binding —
    // the Task record's workspace/project links (when
    // this is a task execution) plus the caller's
    // session_id. There is no server-side "current
    // scope": loop executions without a task carry no
    // workspace/project, adapter executions carry none
    // of the three. goal_id is NOT part of the triple.
    let scope = {
        let tasks = state.tasks.lock().expect("task lock");
        let task = task_id.as_ref().and_then(|id| tasks.get(id));
        crate::memory_store::MemoryScope {
            workspace_id: task.and_then(|t| t.workspace_id.clone()),
            project_id: task.and_then(|t| t.project_id.clone()),
            session_id: session_id.clone(),
        }
    };
    let snapshot = if state.sqlite.is_some() {
        Some(build_workspace_snapshot(
            state,
            &format!("snapshot-{number}"),
            &instruction_digest,
            binding.as_ref(),
            &scope,
        ))
    } else {
        None
    };
    let record = ExecutionFileRecord {
        execution_id: id,
        task_id,
        loop_id,
        session_id,
        goal_id,
        worker_session_id,
        workspace_snapshot_id: snapshot.as_ref().map(|row| row.snapshot_id.clone()),
        status: "running".to_string(),
        origin_device_id: state.origin_device_id.clone(),
        schema_version: 1,
    };
    state.executions.lock().expect("execution lock").insert(record.execution_id.clone(), record.clone());
    persist_execution_with_snapshot(state, &record, snapshot.as_ref());
    // D1-2 (Q-D1-22): bind (or reuse) a Mandate for this
    // Execution.
    bind_execution_mandate(state, &record);
    record
}

pub(crate) fn effect_number(effect_id: &str) -> u64 {
    effect_id.strip_prefix("effect-").and_then(|n| n.parse::<u64>().ok()).unwrap_or(0)
}

/// P0-D persist for effects: same mode rules as
/// `persist_execution` (shadow dual-write; SQLite primary +
/// audit export; failure marks the state broken).
pub(crate) fn persist_effect(state: &AppState, record: &EffectFileRecord) {
    match state.sqlite_mode() {
        StateBackend::Sqlite => {
            let Some(sqlite) = &state.sqlite else {
                *state.sqlite_broken.lock().expect("sqlite broken lock") = true;
                eprintln!("warning: P0-D SQLite unavailable for effect {}", record.effect_id);
                return;
            };
            let mut conn = sqlite.lock().expect("sqlite lock");
            match sqlite_store::upsert_effect(&mut conn, record) {
                Ok(()) => {
                    if let Some(path) = &state.effects_path {
                        if let Err(detail) = sqlite_store::export_effects(&conn, path) {
                            eprintln!("warning: P0-D effects audit export failed: {detail}");
                        }
                    }
                }
                Err(detail) => {
                    *state.sqlite_broken.lock().expect("sqlite broken lock") = true;
                    eprintln!("warning: P0-D SQLite effect persist failed: {detail}");
                }
            }
        }
        StateBackend::Shadow => {
            if let Some(path) = &state.effects_path {
                append_effect(path, record);
            }
            if let Some(sqlite) = &state.sqlite {
                let mut conn = sqlite.lock().expect("sqlite lock");
                if let Err(detail) = sqlite_store::upsert_effect(&mut conn, record) {
                    *state.sqlite_shadow_failures.lock().expect("shadow failures lock") += 1;
                    eprintln!("warning: P0-D shadow effect write failed: {detail}");
                }
            }
        }
        StateBackend::Jsonl => {
            if let Some(path) = &state.effects_path {
                append_effect(path, record);
            }
        }
    }
}

/// P0-R: write one write-time Evidence row for a just-succeeded
/// Effect, best-effort. Evidence is derived data: it never fails
/// the effect write, never marks SQLite broken, and never runs
/// without a configured SQLite connection (the events-table
/// precedent: in pure JSONL mode Evidence simply does not
/// exist). Device rows are excluded here (their mirror comes
/// from reconcile, not from the write); export rows are
/// excluded (the target path is not on the Effect row — the
/// export sites call `record_export_evidence` explicitly).
/// Observation failure means no row, never a fabricated row.
pub(crate) fn record_write_time_evidence(state: &AppState, record: &EffectFileRecord) {
    if record.status != "succeeded" {
        return;
    }
    if matches!(record.capability.as_str(), "device" | "devices") {
        return;
    }
    if record.capability == "fs" && record.operation == "export" {
        return;
    }
    let Some(draft) = crate::evidence::write_time_observation(state, record) else {
        return;
    };
    record_evidence_best_effort(state, &draft);
}

/// Best-effort Evidence insert: warn-only, never
/// broken-marking, never counted as a shadow failure (Evidence
/// is derived, not authoritative state). No-op without a
/// configured SQLite connection.
///
/// E2-C §4.5: a successful insert also regenerates the
/// Evidence audit export (evidence.jsonl) when an export path
/// is configured — same best-effort contract as the insert
/// itself; an export failure only warns.
/// ORC-4 (R4-J6): returns the new row's id on
/// success, so a caller that must name the row in a
/// follow-up prompt (the research report) can. None
/// keeps the old best-effort contract: a failure
/// warns, never fails the step it records. Existing
/// callers ignore the value.
pub(crate) fn record_evidence_best_effort(
    state: &AppState,
    draft: &crate::evidence::OwnedEvidence,
) -> Option<String> {
    let Some(sqlite) = &state.sqlite else {
        return None;
    };
    let Ok(mut conn) = sqlite.lock() else {
        eprintln!("warning: evidence insert skipped (sqlite lock)");
        return None;
    };
    let row = match crate::sqlite_store::insert_evidence(&mut conn, &draft.as_draft()) {
        Ok(row) => row,
        Err(detail) => {
            eprintln!("warning: evidence insert failed: {detail}");
            return None;
        }
    };
    export_evidence_best_effort(state, &conn);
    Some(row.evidence_id)
}

/// E2-C §4.5: regenerate the Evidence audit export
/// (evidence.jsonl) from the connection the caller already
/// holds, when an export path is configured. Best-effort,
/// warn-only — an export failure never changes the caller's
/// response.
pub(crate) fn export_evidence_best_effort(state: &AppState, conn: &Connection) {
    if let Some(path) = &state.evidence_path {
        if let Err(detail) = crate::sqlite_store::export_evidence(conn, path) {
            eprintln!("warning: evidence export failed: {detail}");
        }
    }
}

/// P0-R: write-time Evidence for an export success, from the
/// absolute target path the Effect row does not carry.
/// Best-effort, same contract as `record_evidence_best_effort`.
pub(crate) fn record_export_evidence(
    state: &AppState,
    effect_id: &str,
    execution_id: Option<&str>,
    target_abs: &std::path::Path,
) {
    let Some(draft) = crate::evidence::export_write_time(state, effect_id, execution_id, target_abs)
    else {
        return;
    };
    record_evidence_best_effort(state, &draft);
}

/// Phase 2 dual-write entry: append one Effect line mirroring a
/// durable side effect, and keep it in the in-memory map for the
/// read-only `/effects` routes. Best-effort like every other JSONL
/// append here: a missing path means effects are not persisted for
/// this run, and an append failure only warns. The caller has
/// already produced the mirrored outcome; this never changes the
/// caller's response and never gates execution.
pub(crate) fn record_effect(state: &AppState, effect: NewEffect) -> EffectFileRecord {
    let mut next = state.next_effect_id.lock().expect("effect id lock");
    let id = format!("effect-{}", *next);
    *next += 1;
    // P0-A only adds the idempotency key and provenance. The key
    // is computed here, centrally, from the record's own fields:
    // it exists exactly when the execution id and the digest are
    // both present, so direct writes without an execution keep a
    // null key (forcing attribution is P0-B's job). No gate reads
    // the key yet, and no call site changes shape.
    let idempotency_key = match (&effect.execution_id, &effect.input_digest) {
        (Some(execution_id), Some(digest)) => Some(crate::effect_store::idempotency_key(
            execution_id,
            &effect.capability,
            &effect.operation,
            &effect.scope,
            digest,
        )),
        _ => None,
    };
    let record = EffectFileRecord {
        effect_id: id,
        execution_id: effect.execution_id,
        capability: effect.capability,
        operation: effect.operation,
        scope: effect.scope,
        input_digest: effect.input_digest,
        approval_id: effect.approval_id,
        status: effect.status,
        idempotency_key,
        origin_device_id: state.origin_device_id.clone(),
        schema_version: 1,
        reconciliation: None,
        detail: None,
    };
    state.effects.lock().expect("effect lock").insert(record.effect_id.clone(), record.clone());
    persist_effect(state, &record);
    // P0-R: a directly recorded `succeeded` row gets its
    // write-time baseline now (planned/failed rows: no-op).
    record_write_time_evidence(state, &record);
    record
}

/// P0-C lifecycle driver: append one transition line for an
/// existing Effect and keep the in-memory map on the last line.
/// Returns the new row, or an HTTP status: 404 for an unknown
/// effect, 409 for a refused transition (including a legacy row
/// whose old status word is not in the lifecycle vocabulary:
/// history rows are never translated, so they cannot be driven
/// forward). A transition never rewrites history: the old line
/// stays in the JSONL file, last line wins. Persist appends are
/// best-effort like every other store here (memory is
/// authoritative for the run); a failed append only warns.
pub(crate) fn transition_effect(
    state: &AppState,
    effect_id: &str,
    to: &str,
    reconciliation: Option<Reconciliation>,
    detail: Option<String>,
) -> Result<EffectFileRecord, u16> {
    if !crate::effect_store::is_new_effect_status(to) {
        return Err(400);
    }
    // P0-D: in SQLite mode the current row comes from SQLite
    // (broken SQLite -> 500, never a stale map row).
    if state.sqlite_mode() == StateBackend::Sqlite {
        let Some(records) = effects_snapshot(state) else {
            return Err(500);
        };
        let Some(current) = records.into_iter().find(|r| r.effect_id == effect_id) else {
            return Err(404);
        };
        if !crate::effect_store::valid_effect_transition(&current.status, to) {
            return Err(409);
        }
        let mut next = current.clone();
        next.status = to.to_string();
        if reconciliation.is_some() {
            next.reconciliation = reconciliation;
        }
        if detail.is_some() {
            next.detail = detail;
        }
        state.effects.lock().expect("effect lock").insert(next.effect_id.clone(), next.clone());
        persist_effect(state, &next);
        if state.sqlite_is_broken() {
            return Err(500);
        }
        // P0-R: a transition to `succeeded` gets its write-time
        // baseline now (other targets: no-op).
        record_write_time_evidence(state, &next);
        return Ok(next);
    }
    let mut effects = state.effects.lock().expect("effect lock");
    let Some(current) = effects.get(effect_id).cloned() else {
        return Err(404);
    };
    if !crate::effect_store::valid_effect_transition(&current.status, to) {
        return Err(409);
    }
    let mut next = current.clone();
    next.status = to.to_string();
    if reconciliation.is_some() {
        next.reconciliation = reconciliation;
    }
    if detail.is_some() {
        next.detail = detail;
    }
    effects.insert(next.effect_id.clone(), next.clone());
    drop(effects);
    persist_effect(state, &next);
    // P0-R: same write-time baseline as the SQLite branch.
    record_write_time_evidence(state, &next);
    Ok(next)
}

/// Drive an Effect through a compressed chain (contract §4:
/// process states may be compressed, order never changes). Used
/// by flows with no waiting step between states, e.g. connector
/// writes. Stops at the first refused transition and reports it.
pub(crate) fn transition_effect_chain(
    state: &AppState,
    effect_id: &str,
    steps: &[&str],
) -> Result<EffectFileRecord, u16> {
    let mut last = state
        .effects
        .lock()
        .expect("effect lock")
        .get(effect_id)
        .cloned()
        .ok_or(404u16)?;
    for step in steps {
        last = transition_effect(state, effect_id, step, None, None)?;
    }
    Ok(last)
}

/// P0-C attribution update, not a transition: stamp the
/// authorizing approval onto an Effect whose approval was
/// unknown at plan time (device actions are planned at creation,
/// before any approval exists). Appends a same-status line so
/// the JSONL history stays last-line-wins; it never changes the
/// status and never gates anything.
pub(crate) fn stamp_effect_approval(
    state: &AppState,
    effect_id: &str,
    approval_id: &str,
) {
    // P0-D: in SQLite mode the row comes from SQLite; a broken
    // database stamps nothing.
    if state.sqlite_mode() == StateBackend::Sqlite {
        let Some(records) = effects_snapshot(state) else {
            return;
        };
        let Some(mut record) = records.into_iter().find(|r| r.effect_id == effect_id) else {
            return;
        };
        record.approval_id = Some(approval_id.to_string());
        state.effects.lock().expect("effect lock").insert(record.effect_id.clone(), record.clone());
        persist_effect(state, &record);
        return;
    }
    let mut effects = state.effects.lock().expect("effect lock");
    let Some(mut record) = effects.get(effect_id).cloned() else {
        return;
    };
    record.approval_id = Some(approval_id.to_string());
    effects.insert(record.effect_id.clone(), record.clone());
    drop(effects);
    persist_effect(state, &record);
}

pub(crate) fn effect_by_id(state: &AppState, effect_id: &str) -> Option<EffectFileRecord> {
    effects_snapshot(state)?.into_iter().find(|r| r.effect_id == effect_id)
}

/// The Effect an approval authorizes, resolved through the
/// P0-C binding first and, for approvals issued before P0-C
/// (whose planned row survives in the effects file even though
/// the approval row carries no binding), through the planned
/// row's `approval_id` as a fallback. The digest must match
/// when one is given: a bound Effect for different parameters
/// is a mismatch, never a candidate.
pub(crate) fn effect_for_approval(
    state: &AppState,
    approval_id: &str,
    digest: Option<&str>,
) -> Option<EffectFileRecord> {
    // Lock order discipline: never hold the effects lock while
    // taking the approvals lock (consume paths take approvals
    // first, then effects). Snapshot effects, release, then read
    // the approval binding. P0-D: the snapshot is SQLite in
    // SQLite mode; a broken database yields no candidate (the
    // caller treats that as a binding mismatch, fail closed).
    let mut records = effects_snapshot(state)?;
    records.sort_by_key(|r| effect_number(&r.effect_id));
    // Prefer the approval's own binding when it resolves.
    let bound = {
        let approvals = state.approvals.lock().expect("approval lock");
        approvals
            .get(approval_id)
            .and_then(|r| r.effect_binding.clone())
    };
    if let Some(bound) = bound {
        if let Some(record) = records.iter().find(|r| r.effect_id == bound).cloned() {
            if digest.is_none_or(|d| record.input_digest.as_deref() == Some(d)) {
                return Some(record);
            }
            return None;
        }
    }
    records.into_iter().find(|r| {
        r.approval_id.as_deref() == Some(approval_id)
            && digest.is_none_or(|d| r.input_digest.as_deref() == Some(d))
    })
}

