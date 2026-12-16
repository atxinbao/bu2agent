//! server::policy — split from server.rs in R0
//! (zero behavior change; pure file move).

use super::*;

pub(crate) struct ConnectorEntry {
    pub(crate) id: &'static str,
    pub(crate) name: &'static str,
    pub(crate) capabilities: &'static [&'static str],
}

pub(crate) const CONNECTOR_REGISTRY: &[ConnectorEntry] = &[
    ConnectorEntry { id: "notes", name: "Mock Notes", capabilities: &["notes.list", "notes.create"] },
    ConnectorEntry { id: "mail", name: "Mock Mail", capabilities: &["mail.list", "mail.send"] },
];

pub(crate) fn registry_entry(id: &str) -> Option<&'static ConnectorEntry> {
    CONNECTOR_REGISTRY.iter().find(|e| e.id == id)
}

pub(crate) fn unknown_connector() -> Response {
    (StatusCode::NOT_FOUND, Json(serde_json::json!({ "error": "unknown connector" }))).into_response()
}

/// CORS for browser/WebView clients. The Rust CLIs and curl
/// are not subject to CORS, which is why every CLI and smoke
/// test passed while the Tauri window (page origin
/// http://localhost:5173) saw the gateway as unreachable: the
/// browser blocks cross-origin reads without these headers.
/// The allowlist is the Vite dev-server origin only, never a
/// wildcard: the Mock binds loopback only, and no other
/// website may read its responses.
pub(crate) fn cors_layer() -> CorsLayer {
    CorsLayer::new()
        .allow_origin(AllowOrigin::list([
            HeaderValue::from_static("http://localhost:5173"),
            HeaderValue::from_static("http://127.0.0.1:5173"),
        ]))
        .allow_methods([Method::GET, Method::POST, Method::PATCH, Method::DELETE])
        .allow_headers([header::CONTENT_TYPE])
}

// --- Permissions policy (Task 11) ---
//
// Local policy DATA surface: defaults, overrides, per-connector
// policies, network rules, and scopes. Nothing here enforces
// anything: the approval gates and the EgressPolicy allowlist
// keep their existing behaviour, and the mitm/tproxy/sni
// switches do not intercept real traffic (the Mock has no
// network machinery for that). The Settings UI says so plainly.
// Persistence is tagged JSONL in policy_store.rs; reset and
// revoke append tombstones so a restart cannot resurrect
// cleared records.


// --- D1-2: Policy versions (Q-D1-21) ---
//
// Policy is one document with one version number. The
// document is the five policy components as canonical
// JSON; every /permissions/* write records the post-write
// document as a new row in `policy_versions` (SQLite mode
// only), and the JSONL file stops being appended — after
// the one-time v6 import it is a read-only archive.
//
// Ordering note (plan §3 reads "insert the version row,
// then update the memory map"): the write path updates
// the memory map first and the version row records the
// post-write document, so the helper always runs AFTER
// the map mutation. The version row therefore contains
// exactly the document the write produced; the plan's
// atomicity intent (one version row per write, never a
// stale document) is preserved, the literal order is not.

/// The five-component Policy document (Q-D1-21): the
/// versioned unit. `network_rules` is null when no rules
/// were ever set (distinct from an explicitly empty list).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub(crate) struct PolicyDocument {
    defaults: PolicyDefaults,
    overrides: PolicyOverrides,
    #[serde(default)]
    connector_policies: Vec<ConnectorPolicy>,
    #[serde(default)]
    network_rules: Option<Vec<NetworkRule>>,
    #[serde(default)]
    scopes: Vec<ScopeRecord>,
}

/// The current Policy document, built from the in-memory
/// maps (same five components as `policy_view`, but with
/// the raw records instead of view shapes, and rules as
/// an Option so "never set" stays null).
pub(crate) fn current_policy_document(state: &AppState) -> PolicyDocument {
    let mut connectors: Vec<ConnectorPolicy> = state
        .policy_connectors
        .lock()
        .expect("policy connectors lock")
        .values()
        .filter(|r| !r.deleted)
        .cloned()
        .collect();
    connectors.sort_by(|a, b| a.connector_id.cmp(&b.connector_id));
    let mut scopes: Vec<ScopeRecord> = state
        .policy_scopes
        .lock()
        .expect("policy scopes lock")
        .values()
        .filter(|r| !r.deleted)
        .cloned()
        .collect();
    scopes.sort_by(|a, b| {
        (a.scope_type.clone(), a.scope_id.clone())
            .cmp(&(b.scope_type.clone(), b.scope_id.clone()))
    });
    PolicyDocument {
        defaults: policy_defaults(state),
        overrides: policy_overrides(state),
        connector_policies: connectors,
        network_rules: state
            .policy_rules
            .lock()
            .expect("policy rules lock")
            .clone(),
        scopes,
    }
}

/// Apply a stored Policy document to the in-memory maps
/// (restart recovery: the versions table overrides the
/// JSONL-loaded state).
fn apply_policy_document(state: &AppState, doc: &PolicyDocument) {
    *state
        .policy_defaults
        .lock()
        .expect("policy defaults lock") = Some(doc.defaults.clone());
    *state
        .policy_overrides
        .lock()
        .expect("policy overrides lock") = Some(doc.overrides.clone());
    let mut connectors = HashMap::new();
    for record in &doc.connector_policies {
        connectors.insert(record.connector_id.clone(), record.clone());
    }
    *state
        .policy_connectors
        .lock()
        .expect("policy connectors lock") = connectors;
    *state.policy_rules.lock().expect("policy rules lock") = doc.network_rules.clone();
    let mut scopes = HashMap::new();
    for record in &doc.scopes {
        scopes.insert(record.key(), record.clone());
    }
    *state.policy_scopes.lock().expect("policy scopes lock") = scopes;
}


/// One-time import of the JSONL policy as version 1, run
/// at v6 startup when `policy_versions` is empty and a
/// policy JSONL file exists. The document is passed in
/// pre-built (maps only, no SQLite lock held by the
/// caller). After the import the file is a read-only
/// archive. Returns true when a version was imported.
pub(crate) fn import_policy_version_once(
    state: &AppState,
    conn: &mut Connection,
    document: &PolicyDocument,
) -> Result<bool, String> {
    let Some(path) = &state.policy_state_path else {
        return Ok(false);
    };
    if !path.exists() {
        return Ok(false);
    }
    if !sqlite_store::list_policy_versions(conn)?.is_empty() {
        return Ok(false);
    }
    let document_value =
        serde_json::to_value(document).map_err(|e| format!("sqlite: cannot encode policy: {e}"))?;
    let document_json = sqlite_store::canonical_json(&document_value);
    let digest = sqlite_store::sha256_hex(document_json.as_bytes());
    sqlite_store::insert_policy_version(
        conn,
        &document_json,
        &digest,
        sqlite_store::now_ms(),
        &state.origin_device_id,
    )?;
    Ok(true)
}

/// Apply stored Policy versions to the in-memory maps:
/// retain every version's network rules (the frozen-rules
/// gate resolves by digest, so all versions stay
/// available) and apply the latest version's document.
/// No-op when the table is empty.
pub(crate) fn apply_policy_versions(state: &AppState, versions: &[sqlite_store::PolicyVersionRow]) {
    for version in versions {
        if let Ok(doc) = serde_json::from_str::<serde_json::Value>(&version.document_json) {
            if let Some(rules) = doc
                .get("network_rules")
                .and_then(|r| serde_json::from_value::<Vec<NetworkRule>>(r.clone()).ok())
            {
                retain_policy_rules_version(state, &rules);
            }
        }
    }
    if let Some(latest) = versions.last() {
        match serde_json::from_str::<PolicyDocument>(&latest.document_json) {
            Ok(doc) => apply_policy_document(state, &doc),
            Err(detail) => eprintln!(
                "warning: D1-2 latest policy version {} does not parse ({detail}); keeping loaded policy",
                latest.version_id
            ),
        }
    }
}

// --- D1-4: Source Registry seed ---
//
// The v8 seed reads existing state (static connector
// entries, linked connector accounts, the mail source,
// the reminder backend, the files root) into the
// `sources` table — the D1-2 Policy one-time-import
// pattern. The seed inputs are snapshotted from the
// in-memory maps BEFORE taking the SQLite lock (the
// D1-2 rule: map locks first, never under the SQLite
// lock). A seed failure warns only: the registry is
// metadata, and a failed seed must never fail startup.

/// Snapshot the v8 seed inputs from AppState. Call
/// before taking the SQLite lock.
pub(crate) fn snapshot_seed_inputs(state: &AppState) -> crate::source_registry::SeedInputs {
    let accounts = state
        .connector_accounts
        .lock()
        .expect("connector accounts lock")
        .values()
        .cloned()
        .collect();
    crate::source_registry::SeedInputs {
        accounts,
        files_root: state.files_root.clone(),
        origin_device_id: state.origin_device_id.clone(),
        device_backend: if std::env::var("MOCK_DEVICE_BACKEND").as_deref() == Ok("eventkit") {
            "eventkit"
        } else {
            "fake"
        },
    }
}

/// Seed the registry from `inputs` and rebuild the read
/// cache. First-write-wins, so a restart is a no-op for
/// rows that already exist.
pub(crate) fn seed_sources_from(
    state: &AppState,
    conn: &mut Connection,
    inputs: &crate::source_registry::SeedInputs,
) {
    let entries: Vec<(&'static str, &'static str, &'static [&'static str])> = CONNECTOR_REGISTRY
        .iter()
        .map(|e| (e.id, e.name, e.capabilities))
        .collect();
    match crate::source_registry::seed_sources(conn, inputs, &entries) {
        Ok(_) => {
            if let Err(detail) = state.source_registry.load(conn) {
                eprintln!("warning: D1-4 source registry load failed: {detail}");
            }
        }
        Err(detail) => eprintln!("warning: D1-4 source seed failed: {detail}"),
    }
}

// --- D1-2: Mandates (Q-D1-22) ---
//
// A Mandate is an authorization snapshot: the goal text,
// the tool set the entry point may invoke, and the policy
// version live at its creation. Policy changes never
// re-approve a Mandate — the Mandate pins its creation
// version; a new Task/Execution binds the then-current
// version. Creation is SQLite-mode only and best-effort:
// a mandate failure must never fail the Task/Execution
// creation that triggered it (warn only).

/// D1-2 (Q-D1-22): the tool set a Mandate may authorize.
/// Task records declare no tool set of their own, so the
/// loop engine's whitelist stands in as the declared set
/// — the only tools an entry point can invoke today.
/// Local definition (no runtime evidence behind the
/// choice beyond the whitelist itself); keep in sync with
/// `loop_engine::normalize` (same 15 names, same order).
const MANDATE_TOOLS: &[&str] = &[
    "fs.list",
    "fs.read",
    "fs.write",
    "reminders.list",
    "reminders.set_completed",
    "email.threads",
    "email.message",
    "imessage.threads",
    "contacts.search",
    "location.current",
    "code.search",
    "git.read",
    "worker.run",
    "worker.wait",
    "memory.read",
    "context.search",
];

/// The `allowed_json` document for a new Mandate
/// (canonical JSON): the goal, the entry point kind and
/// the tool set it may invoke. The policy's granted
/// scopes are NOT duplicated here — the bound
/// `policy_version_id` names the document that holds them.
fn mandate_allowed_json(goal_id: Option<&str>, goal: &str, entry: &str) -> String {
    mandate_allowed_json_for_tools(goal_id, goal, entry, MANDATE_TOOLS)
}

/// The `allowed_json` document for a direct-write
/// Mandate (D1-6b-1, Q-D1-6b-23): same shape, but the
/// tool set is the single write tool the Execution may
/// invoke, not the full loop tool list.
fn mandate_allowed_json_for_tools(
    goal_id: Option<&str>,
    goal: &str,
    entry: &str,
    tools: &[&str],
) -> String {
    let value = serde_json::json!({
        "goal_id": goal_id,
        "goal": goal,
        "entry": entry,
        "tools": tools,
    });
    sqlite_store::canonical_json(&value)
}

/// The policy version a new Mandate binds: the latest
/// stored version, or a v1 recorded from the current
/// document when none exists yet (first-use baseline).
/// SQLite mode only; None otherwise. The document is
/// built from the maps before any SQLite lock is taken.
pub(crate) fn current_policy_version_id(state: &AppState) -> Option<String> {
    if state.sqlite.is_none() || state.sqlite_mode() != StateBackend::Sqlite {
        return None;
    }
    let latest = {
        let Some(sqlite) = &state.sqlite else {
            return None;
        };
        let conn = sqlite.lock().expect("sqlite lock");
        sqlite_store::latest_policy_version(&conn)
    };
    match latest {
        Ok(Some(row)) => Some(row.version_id),
        Ok(None) => {
            let document = current_policy_document(state);
            let Ok(document_value) = serde_json::to_value(&document) else {
                eprintln!(
                    "warning: D1-2 mandate policy baseline skipped (cannot encode document)"
                );
                return None;
            };
            let document_json = sqlite_store::canonical_json(&document_value);
            let digest = sqlite_store::sha256_hex(document_json.as_bytes());
            let Some(sqlite) = &state.sqlite else {
                return None;
            };
            let mut conn = sqlite.lock().expect("sqlite lock");
            match sqlite_store::insert_policy_version(
                &mut conn,
                &document_json,
                &digest,
                sqlite_store::now_ms(),
                &state.origin_device_id,
            ) {
                Ok(row) => Some(row.version_id),
                Err(detail) => {
                    eprintln!("warning: D1-2 mandate policy baseline failed: {detail}");
                    None
                }
            }
        }
        Err(detail) => {
            eprintln!("warning: D1-2 mandate policy lookup failed: {detail}");
            None
        }
    }
}

/// The goal title for a Mandate's `goal` text: the goals
/// table title when the goal exists, else the raw goal id,
/// else the empty string (no goal was named — the Mandate
/// still records the tool set + policy version).
fn mandate_goal_text(state: &AppState, goal_id: Option<&str>) -> String {
    let Some(goal_id) = goal_id else {
        return String::new();
    };
    let Some(sqlite) = &state.sqlite else {
        return goal_id.to_string();
    };
    let conn = sqlite.lock().expect("sqlite lock");
    match sqlite_store::get_goal(&conn, goal_id) {
        Ok(Some(row)) => row.title,
        _ => goal_id.to_string(),
    }
}

/// Create one Mandate row. SQLite mode only, best-effort
/// (warn only, never fail the caller). Returns the row.
pub(crate) fn create_mandate(
    state: &AppState,
    task_id: Option<String>,
    execution_id: Option<String>,
    goal_id: Option<String>,
    entry: &str,
) -> Option<sqlite_store::MandateRow> {
    if state.sqlite.is_none() || state.sqlite_mode() != StateBackend::Sqlite {
        return None;
    }
    let policy_version_id = current_policy_version_id(state)?;
    let mut next = state.next_mandate_id.lock().expect("mandate id lock");
    let number = *next;
    *next += 1;
    drop(next);
    let goal = mandate_goal_text(state, goal_id.as_deref());
    let row = sqlite_store::MandateRow {
        mandate_id: format!("mandate-{number}"),
        task_id,
        execution_id,
        goal: goal.clone(),
        allowed_json: mandate_allowed_json(goal_id.as_deref(), &goal, entry),
        policy_version_id,
        status: "active".to_string(),
        created_ms: sqlite_store::now_ms() as i64,
        origin_device_id: state.origin_device_id.clone(),
    };
    let Some(sqlite) = &state.sqlite else {
        return None;
    };
    let mut conn = sqlite.lock().expect("sqlite lock");
    match sqlite_store::insert_mandate(&mut conn, &row) {
        Ok(()) => Some(row),
        Err(detail) => {
            eprintln!("warning: D1-2 mandate insert failed: {detail}");
            None
        }
    }
}

/// Create one Mandate row for a direct write Execution
/// (D1-6b-1, Q-D1-6b-23). `create_execution_with_binding`
/// binds no Mandate for executions without a task or a
/// loop, so the write route calls this explicitly after
/// building its Execution: `allowed_json.tools` is the
/// single write tool, `goal_id` is empty, the entry is
/// `direct-write`. SQLite mode only, best-effort (warn
/// only, never fail the caller), like `create_mandate`.
pub(crate) fn create_write_mandate(
    state: &AppState,
    execution_id: &str,
    tool: &str,
) -> Option<sqlite_store::MandateRow> {
    if state.sqlite.is_none() || state.sqlite_mode() != StateBackend::Sqlite {
        return None;
    }
    let policy_version_id = current_policy_version_id(state)?;
    let mut next = state.next_mandate_id.lock().expect("mandate id lock");
    let number = *next;
    *next += 1;
    drop(next);
    let row = sqlite_store::MandateRow {
        mandate_id: format!("mandate-{number}"),
        task_id: None,
        execution_id: Some(execution_id.to_string()),
        goal: String::new(),
        allowed_json: mandate_allowed_json_for_tools(None, "", "direct-write", &[tool]),
        policy_version_id,
        status: "active".to_string(),
        created_ms: sqlite_store::now_ms() as i64,
        origin_device_id: state.origin_device_id.clone(),
    };
    let Some(sqlite) = &state.sqlite else {
        return None;
    };
    let mut conn = sqlite.lock().expect("sqlite lock");
    match sqlite_store::insert_mandate(&mut conn, &row) {
        Ok(()) => Some(row),
        Err(detail) => {
            eprintln!("warning: D1-6b-1 write mandate insert failed: {detail}");
            None
        }
    }
}

/// The Mandate hook for Execution creation. Adapter/direct
/// executions (no task, no loop) carry no goal and no
/// entry-point tool set: no Mandate. A task execution
/// reuses the task's active Mandate when it already binds
/// the current policy version; otherwise (policy changed
/// since the task was created) a fresh execution-level
/// row binds the current version — a new Execution binds
/// the new version (plan §3 item 2). A loop execution
/// always gets a fresh row.
pub(crate) fn bind_execution_mandate(state: &AppState, record: &ExecutionFileRecord) {
    if record.task_id.is_none() && record.loop_id.is_none() {
        return;
    }
    if state.sqlite.is_none() || state.sqlite_mode() != StateBackend::Sqlite {
        return;
    }
    if let Some(task_id) = &record.task_id {
        let current = current_policy_version_id(state);
        let reuse = {
            let Some(sqlite) = &state.sqlite else {
                return;
            };
            let conn = sqlite.lock().expect("sqlite lock");
            sqlite_store::list_active_task_mandates(&conn, task_id)
                .map(|rows| {
                    rows.iter()
                        .any(|row| current.as_deref() == Some(row.policy_version_id.as_str()))
                })
                .unwrap_or(false)
        };
        if reuse {
            return;
        }
        create_mandate(
            state,
            Some(task_id.clone()),
            Some(record.execution_id.clone()),
            record.goal_id.clone(),
            "task",
        );
        return;
    }
    create_mandate(
        state,
        None,
        Some(record.execution_id.clone()),
        record.goal_id.clone(),
        "loop",
    );
}

pub(crate) fn policy_defaults(state: &AppState) -> PolicyDefaults {
    state
        .policy_defaults
        .lock()
        .expect("policy defaults lock")
        .clone()
        .unwrap_or_default()
}

pub(crate) fn policy_overrides(state: &AppState) -> PolicyOverrides {
    state
        .policy_overrides
        .lock()
        .expect("policy overrides lock")
        .clone()
        .unwrap_or_default()
}

pub(crate) fn policy_effective(state: &AppState) -> EffectivePolicy {
    effective_policy(&policy_defaults(state), &policy_overrides(state))
}


#[derive(Debug, Serialize)]
pub(crate) struct ConnectorPolicyView {
    pub(crate) connector_id: String,
    pub(crate) allowed: bool,
    pub(crate) updated_ms: u64,
}

pub(crate) fn connector_policy_view(state: &AppState, connector_id: &str) -> ConnectorPolicyView {
    let map = state.policy_connectors.lock().expect("policy connectors lock");
    match map.get(connector_id).filter(|r| !r.deleted) {
        Some(record) => ConnectorPolicyView {
            connector_id: record.connector_id.clone(),
            allowed: record.allowed,
            updated_ms: record.updated_ms,
        },
        None => ConnectorPolicyView { connector_id: connector_id.to_string(), allowed: true, updated_ms: 0 },
    }
}




/// Merge a staged model selection over a running config.
/// An explicit env value wins over staged on every restart;
/// otherwise a staged field replaces the running one. Pure
/// (env values passed in) so tests can cover it without
/// mutating process env. Public so the smoke test can build
/// a restarted state through the same merge production
/// uses at startup (from_deepseek_config).
pub fn merge_staged_config(
    mut config: DeepSeekConfig,
    staged: &Option<StagedModel>,
    env_model: Option<String>,
    env_base_url: Option<String>,
) -> DeepSeekConfig {
    let Some(staged) = staged else { return config };
    if env_model.as_ref().is_none_or(|m| m.is_empty()) {
        if let Some(m) = &staged.model {
            config.model = m.clone();
        }
    }
    if env_base_url.as_ref().is_none_or(|u| u.is_empty()) {
        if let Some(u) = &staged.base_url {
            config.base_url = u.clone();
        }
    }
    config
}

pub(crate) fn persist_binding(state: &AppState, record: &WorkspaceBinding) {
    let Some(path) = &state.binding_state_path else { return };
    append_binding(path, record);
}

pub(crate) fn persist_project(state: &AppState, record: &Project) {
    let Some(path) = &state.project_state_path else { return };
    append_project(path, record);
}

pub(crate) fn persist_location(state: &AppState, record: &Location) {
    let Some(path) = &state.location_state_path else { return };
    append_location(path, record);
}

pub(crate) fn persist_worktree(state: &AppState, record: &Worktree) {
    let Some(path) = &state.worktree_state_path else { return };
    append_worktree(path, record);
}

