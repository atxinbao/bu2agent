//! server::state — split from server.rs in R0
//! (zero behavior change; pure file move).

use super::*;

fn seed_notes() -> Vec<MockNote> {
    vec![
        MockNote { id: "note-1".to_string(), title: "Mock note 1".to_string(), body: "Fake seed data for the Mock connector demo.".to_string() },
        MockNote { id: "note-2".to_string(), title: "Mock note 2".to_string(), body: "Created by the server, never read from a real account.".to_string() },
    ]
}

fn seed_messages() -> Vec<MockMessage> {
    vec![
        MockMessage { id: "mail-1".to_string(), from: "alice@mock.local".to_string(), to: "me@mock.local".to_string(), subject: "Mock welcome".to_string(), body: "Fake seed message.".to_string() },
        MockMessage { id: "mail-2".to_string(), from: "bob@mock.local".to_string(), to: "me@mock.local".to_string(), subject: "Mock reminder".to_string(), body: "Fake seed message.".to_string() },
    ]
}

#[derive(Clone)]
// The type stays pub (as before Round 3b): integration tests
// and the pub constructors/serve functions expose it, and
// narrowing it to pub(crate) produced private_interfaces
// warnings on all of them. Fields stay pub(crate); other
// modules reach them only through server-side helpers.
pub struct AppState {
    pub(crate) loops: Arc<LoopEngine>,
    pub(crate) loop_fault: crate::loop_fault::LoopFault,
    pub(crate) deepseek: DeepSeekClient,
    pub(crate) streams: Arc<Mutex<HashMap<String, StreamState>>>,
    pub(crate) files_root: PathBuf,
    pub(crate) approvals: Arc<Mutex<HashMap<String, ApprovalState>>>,
    pub(crate) next_approval_id: Arc<Mutex<u64>>,
    pub(crate) approvals_path: Option<PathBuf>,
    pub(crate) tasks: Arc<Mutex<HashMap<String, TaskFileRecord>>>,
    pub(crate) next_task_id: Arc<Mutex<u64>>,
    pub(crate) tasks_path: Option<PathBuf>,
    pub(crate) executions: Arc<Mutex<HashMap<String, ExecutionFileRecord>>>,
    pub(crate) next_execution_id: Arc<Mutex<u64>>,
    pub(crate) executions_path: Option<PathBuf>,
    pub(crate) effects: Arc<Mutex<HashMap<String, EffectFileRecord>>>,
    pub(crate) next_effect_id: Arc<Mutex<u64>>,
    pub(crate) effects_path: Option<PathBuf>,
    /// E2-C §4.5: the Evidence audit export path
    /// (evidence.jsonl). A derived audit copy only — Evidence
    /// lives in SQLite and has no in-memory map; the export
    /// route reads SQLite directly, and the file is regenerated
    /// at every Evidence write point.
    pub(crate) evidence_path: Option<PathBuf>,
    /// P0-D SQLite connection, when configured. `None` means
    /// pure JSONL behaviour. The in-memory maps above stay as a
    /// write-through cache in SQLite mode (every persist updates
    /// both); the migrated-domain list / get / history routes
    /// read SQLite, and a restart reloads the maps from SQLite,
    /// so SQLite is the authority and JSONL appends stop.
    pub(crate) sqlite: Option<Arc<Mutex<Connection>>>,
    pub(crate) sqlite_path: Option<PathBuf>,
    pub(crate) sqlite_backend: Arc<Mutex<StateBackend>>,
    pub(crate) sqlite_shadow_failures: Arc<Mutex<u64>>,
    pub(crate) sqlite_broken: Arc<Mutex<bool>>,
    /// P0-E: the WorkerSession this process created at startup
    /// (recovery scan) and stamps on new Executions. None in
    /// pure JSONL mode (no WorkerSession concept there) and
    /// before any SQLite-mode scan has run.
    pub(crate) current_worker_session: Arc<Mutex<Option<String>>>,
    /// P0-E: the recovery scan runs at most once per AppState
    /// instance, so the with_sqlite_path and import-and-switch
    /// call sites cannot scan twice (a second scan would end
    /// the worker the first scan just created).
    pub(crate) recovery_scanned: Arc<Mutex<bool>>,
    /// R1: the search backfill loop is running. The
    /// flag lives in memory only (a crash clears it);
    /// the durable resume state is the
    /// `search_backfill_state` cursor table, so a
    /// restart re-spawns the loop and resumes.
    pub(crate) search_backfill_running: Arc<Mutex<bool>>,
    /// R3: the loaded local embedder, when the model
    /// is cached (Q-R3-02 (a)). `None` until the
    /// background load at startup succeeds — and
    /// forever when the model is not pre-placed, in
    /// which case search stays FTS-only and the
    /// vector backfill reports `model_unavailable`
    /// instead of downloading. The `Arc` is cloned
    /// out under the lock, so embedding never holds
    /// the AppState mutex.
    pub(crate) embedder: Arc<Mutex<Option<Arc<crate::sqlite_store::Embedder>>>>,
    /// R3: the vector backfill loop is running (same
    /// shape as `search_backfill_running`; the
    /// durable resume state is the
    /// `vector_backfill_state` table).
    pub(crate) vector_backfill_running: Arc<Mutex<bool>>,
    /// R3: the vector backfill loop is paused
    /// (Q-R3-07 (a) — the manual equivalent of
    /// battery-mode throttling). Set by `POST
    /// /api/search/vector-backfill/pause`; the loop
    /// sleeps while set and resumes where it left
    /// off. In-memory only (a restart resumes).
    pub(crate) vector_backfill_paused: Arc<Mutex<bool>>,
    /// P0-E: the recovery scan failed. The migrated-domain
    /// surface is fail-closed (sqlite_broken is also set) and
    /// the production binary refuses to start (see main.rs).
    pub(crate) recovery_failed: Arc<Mutex<bool>>,
    /// Device this gateway instance records as the origin of new
    /// Execution and Effect rows (P0-A provenance). Resolved once
    /// at startup from MOCK_ORIGIN_DEVICE_ID, default "mac-local";
    /// never mixed into ids or idempotency keys.
    pub(crate) origin_device_id: String,
    /// ORC-2: Executor worker steps currently being driven
    /// (task_id, step_no). A double `tasks_execute` for the
    /// same read step must not create two worker runs — the
    /// approval-consumption guard that protects file steps
    /// does not exist for reads (no approval), so the
    /// in-memory claim is the guard. Held only for the
    /// create + wait; released on every exit path. A crash
    /// mid-step leaves a stale claim until restart (same
    /// class as the other in-memory crash windows).
    pub(crate) executor_step_claims: Arc<Mutex<std::collections::HashSet<(String, i64)>>>,
    pub(crate) task_drafts: Arc<Mutex<HashMap<String, String>>>,
    pub(crate) task_drafts_dir: Option<PathBuf>,
    pub(crate) sessions: Arc<Mutex<HashMap<String, SessionRecord>>>,
    pub(crate) next_session_id: Arc<Mutex<u64>>,
    pub(crate) sessions_path: Option<PathBuf>,
    pub(crate) actions: Arc<Mutex<HashMap<String, DeviceActionRecord>>>,
    pub(crate) next_action_id: Arc<Mutex<u64>>,
    pub(crate) actions_path: Option<PathBuf>,
    pub(crate) device_backend: Arc<dyn ReminderBackend>,
    pub(crate) device_reminder_pin: Option<String>,
    pub(crate) notes: Arc<Mutex<Vec<MockNote>>>,
    pub(crate) messages: Arc<Mutex<Vec<MockMessage>>>,
    pub(crate) next_note_id: Arc<Mutex<u64>>,
    pub(crate) next_message_id: Arc<Mutex<u64>>,
    pub(crate) connector_accounts: Arc<Mutex<HashMap<String, ConnectorAccount>>>,
    pub(crate) next_account_id: Arc<Mutex<u64>>,
    pub(crate) connector_connections: Arc<Mutex<HashMap<String, bool>>>,
    pub(crate) connector_state_path: Option<PathBuf>,
    pub(crate) vault_slots: Arc<Mutex<HashMap<String, CredentialSlot>>>,
    pub(crate) vault_catalog: Arc<Mutex<HashMap<String, CatalogEntry>>>,
    pub(crate) vault_custom: Arc<Mutex<HashMap<String, CustomConnectorDef>>>,
    pub(crate) vault_tickets: Arc<Mutex<HashMap<String, CaptureTicket>>>,
    pub(crate) next_ticket_id: Arc<Mutex<u64>>,
    pub(crate) vault_state_path: Option<PathBuf>,
    pub(crate) vault_secrets: Arc<dyn CredentialStore + Send + Sync>,
    pub(crate) policy_defaults: Arc<Mutex<Option<PolicyDefaults>>>,
    pub(crate) policy_overrides: Arc<Mutex<Option<PolicyOverrides>>>,
    pub(crate) policy_connectors: Arc<Mutex<HashMap<String, ConnectorPolicy>>>,
    pub(crate) policy_rules: Arc<Mutex<Option<Vec<NetworkRule>>>>,
    /// E2-B §3.4 (snapshot gate): network rules versions
    /// retained by their snapshot digest,
    /// `sha256(canonical_json(rules))`, so an Execution's
    /// frozen snapshot can resolve to the rules list that
    /// was live at its creation. Every set/load inserts the
    /// new version and keeps the old ones (policy changes
    /// are rare operator actions; the map grows by one entry
    /// per change). The initial empty list is present from
    /// construction, so an Execution created before any rule
    /// was ever set still resolves. A digest that does not
    /// resolve (a version predating this process that was
    /// never persisted) falls back to live rules at the call
    /// site — the gate degrades, it never refuses.
    pub(crate) policy_rule_versions: Arc<Mutex<HashMap<String, Vec<NetworkRule>>>>,
    pub(crate) policy_scopes: Arc<Mutex<HashMap<String, ScopeRecord>>>,
    pub(crate) policy_state_path: Option<PathBuf>,
    pub(crate) model_staged: Arc<Mutex<Option<StagedModel>>>,
    pub(crate) model_state_path: Option<PathBuf>,
    pub(crate) peer_peers: Arc<Mutex<HashMap<String, Peer>>>,
    pub(crate) peer_invites: Arc<Mutex<HashMap<String, PeerInvite>>>,
    pub(crate) peer_inbox: Arc<Mutex<HashMap<String, PeerInboxMessage>>>,
    pub(crate) peer_requests: Arc<Mutex<HashMap<String, PeerRequest>>>,
    pub(crate) peer_state_path: Option<PathBuf>,
    pub(crate) spaces: Arc<Mutex<HashMap<String, Space>>>,
    pub(crate) space_state_path: Option<PathBuf>,
    pub(crate) feed_units: Arc<Mutex<HashMap<String, FeedUnit>>>,
    pub(crate) feed_state_path: Option<PathBuf>,
    pub(crate) chat_seen: Arc<Mutex<HashMap<String, usize>>>,
    pub(crate) chat_theme: Arc<Mutex<String>>,
    pub(crate) chat_state_path: Option<PathBuf>,
    pub(crate) nodes: Arc<Mutex<HashMap<String, Node>>>,
    pub(crate) next_node_id: Arc<Mutex<u64>>,
    pub(crate) node_state_path: Option<PathBuf>,
    pub(crate) bindings: Arc<Mutex<HashMap<String, WorkspaceBinding>>>,
    pub(crate) next_workspace_id: Arc<Mutex<u64>>,
    pub(crate) binding_state_path: Option<PathBuf>,
    pub(crate) projects: Arc<Mutex<HashMap<String, Project>>>,
    pub(crate) next_project_id: Arc<Mutex<u64>>,
    pub(crate) project_state_path: Option<PathBuf>,
    // D1-1: goals live in SQLite only (no JSONL mirror, no
    // in-memory map); the counter is the id allocator,
    // seeded from the goals table on restart.
    pub(crate) next_goal_id: Arc<Mutex<u64>>,
    // D1-2: mandates live in SQLite only (same shape as
    // goals); the counter is the id allocator, seeded from
    // the mandates table on restart.
    pub(crate) next_mandate_id: Arc<Mutex<u64>>,
    // D1-5: memories live in SQLite only (same shape as
    // goals/mandates); the counter is the id allocator,
    // seeded from both memory tables on restart. One
    // global `memory-N` sequence across the two tables.
    pub(crate) next_memory_id: Arc<Mutex<u64>>,
    // D1-4: the Source Registry read cache (the SQLite
    // `sources` table is the fact source; this map is
    // rebuilt from it at startup). Empty until a SQLite
    // path is opened and seeded.
    pub(crate) source_registry: crate::source_registry::SourceRegistry,
    // D1-4: the last tree `files_subscribe` observed per
    // subscribed path (in-memory diff cache only — the
    // durable record is the `file.changed` events +
    // the `files-watcher` cursor in SQLite). A restart
    // clears it, so the first post-restart subscribe
    // re-establishes the baseline instead of replaying.
    pub(crate) files_last_tree: Arc<Mutex<HashMap<String, Vec<FileEntryDto>>>>,
    /// NS-3 (Q-NS-12, settled): the background
    /// observation switch, read once at construction
    /// from `MOCK_FILES_BACKGROUND_OBSERVE` ("0" /
    /// "false" turns the tick observation off, anything
    /// else — including unset — leaves it on). A plain
    /// bool, not an Arc: the value is fixed for the
    /// process lifetime.
    pub(crate) background_observe: bool,
    /// NS-4 (§5.3, settled): the per-tick
    /// `collect_tree` time budget in milliseconds, read
    /// once at construction from
    /// `MOCK_FILES_COLLECT_TIMEOUT_MS` (default 5000;
    /// unparsable values fall back to the default). A
    /// plain u64, not an Arc: the value is fixed for
    /// the process lifetime. 0 means any collection
    /// trips the limit (used by tests to force the
    /// skip deterministically).
    pub(crate) files_collect_timeout_ms: u64,
    pub(crate) locations: Arc<Mutex<HashMap<String, Location>>>,
    pub(crate) next_location_id: Arc<Mutex<u64>>,
    pub(crate) location_state_path: Option<PathBuf>,
    pub(crate) worktrees: Arc<Mutex<HashMap<String, Worktree>>>,
    pub(crate) next_worktree_id: Arc<Mutex<u64>>,
    pub(crate) worktree_state_path: Option<PathBuf>,
    pub(crate) stream_subscriptions: Arc<Mutex<HashMap<String, StreamSubscription>>>,
    pub(crate) next_subscription_id: Arc<Mutex<u64>>,
    pub(crate) next_stream_id: Arc<Mutex<u64>>,
    pub(crate) stream_pokes: Arc<Mutex<Vec<StreamPoke>>>,
    pub(crate) next_poke_order: Arc<Mutex<u64>>,
    pub(crate) stream_selections: Arc<Mutex<HashMap<String, SxsSelection>>>,
    pub(crate) stream_state_path: Option<PathBuf>,
    /// ST-2: in-flight session streams, keyed by
    /// `session_id` (S-13 single-flight guard and S-09
    /// in-flight projection share this table: an entry
    /// with status `Streaming` means a stream is in
    /// flight for that session). Memory only, never
    /// persisted; a restart drops it. A retained
    /// zero-text failed entry (Q-ST2-02a) stays until its
    /// retention window passes, and never blocks a send.
    pub(crate) session_streams: Arc<Mutex<HashMap<String, crate::SessionStreamState>>>,
    pub(crate) voice_custom: Arc<Mutex<HashMap<String, CustomVoice>>>,
    pub(crate) voice_active: Arc<Mutex<Option<String>>>,
    pub(crate) voice_pipeline: Arc<Mutex<Option<String>>>,
    pub(crate) voice_state_path: Option<PathBuf>,
    /// D1-6b-3: `pub(crate)` like `calendar_backend`
    /// below — the Evidence readback in `evidence.rs`
    /// needs the mail source for the delete re-read.
    pub(crate) mail_source: Arc<dyn MailSource>,
    /// MCL-1: the iMessage source (AppleScript
    /// Messages.app on macOS, the 501 stub elsewhere).
    /// Reads go through this trait so tests can
    /// substitute a fake; the loop tool and the sync
    /// route both read through it.
    pub(crate) imessage_source: Arc<dyn IMessageSource>,
    /// MCL-2: the contacts source (AppleScript
    /// Contacts.app on macOS, the 501 stub elsewhere).
    /// Reads go through this trait so tests can
    /// substitute a fake; the sync route reads through
    /// it (the loop tool reads SQLite, not the source).
    pub(crate) contacts_source: Arc<dyn ContactsSource>,
    /// MCL-3 shell route (S-1, Q-S-02): the startup
    /// token the shell hands the sidecar at launch
    /// (`MOCK_LOCATION_SHELL_TOKEN` env). The shell
    /// must present it as `X-Shell-Token` on
    /// `POST /api/location/record-from-shell`; without
    /// it no fix is ever recorded. Memory only: never
    /// persisted, never logged, rotated on every
    /// gateway start. `None` (tests, or a gateway
    /// started without the token) means the route
    /// always rejects.
    pub(crate) location_shell_token: Option<String>,
    /// D1-6b-2: the calendar backend (EventKit on macOS,
    /// the 501 stub elsewhere). Reads delegate to the
    /// D1-6a free functions; writes go through this
    /// trait so tests can substitute a fake.
    pub(crate) calendar_backend: Arc<dyn CalendarBackend>,
    /// D1-6b-4: the notes source (AppleScript Notes.app
    /// on macOS, the 501 stub elsewhere). Reads and
    /// writes go through this trait so tests can
    /// substitute a fake.
    pub(crate) notes_source: Arc<dyn NotesSource>,
    /// E2 slice: git binary resolved once at startup (PATH
    /// search + optional MOCK_GIT_PATH override, plan §3.4).
    /// None means Worker git commands fail closed with 503
    /// `git_unavailable`.
    pub(crate) git_path: Option<PathBuf>,
    /// P3-C: cargo binary resolved once at startup (PATH
    /// search + optional MOCK_CARGO_PATH override, §3.4).
    /// None means `cargo-test` runs fail closed with 503
    /// `cargo_unavailable`.
    pub(crate) cargo_path: Option<PathBuf>,
    /// E2 slice: run ids a cancel request has claimed. The
    /// driver checks this before spawning and after the
    /// child exits; the set is the cancel signal, the kill
    /// itself happens in the cancel route.
    pub(crate) worker_cancelled: Arc<Mutex<std::collections::HashSet<String>>>,
}

impl Default for AppState {
    fn default() -> Self {
        Self::from_deepseek_config(
            DeepSeekConfig::disabled(),
            DeepSeekCredentialBroker::disabled(),
        )
    }
}

/// P0-A origin device id resolution (contract §9): the gateway
/// stamps new Execution and Effect rows with the device it runs
/// on. An explicitly set, non-empty value wins; anything else
/// (unset or empty) falls back to "mac-local", the current
/// machine's standing value. The fallback is a value, not a
/// model constant: ids and idempotency keys never contain it.
pub fn resolve_origin_device_id(value: Option<String>) -> String {
    match value {
        Some(v) if !v.is_empty() => v,
        _ => "mac-local".to_string(),
    }
}

/// NS-3 (Q-NS-12, settled): the background
/// observation switch, read once at construction.
/// `MOCK_FILES_BACKGROUND_OBSERVE` set to "0" or
/// "false" (trimmed, case-insensitive) turns the tick
/// observation off; unset, empty, or anything else
/// leaves it on. Read in `with_files_root_and_approvals`
/// — the single funnel constructor — so the production
/// gateway (via `from_deepseek_config`) and the test
/// harnesses all get the value from the same place.
pub(crate) fn background_observe_from_env() -> bool {
    match std::env::var("MOCK_FILES_BACKGROUND_OBSERVE") {
        Ok(v) => !matches!(v.trim().to_ascii_lowercase().as_str(), "0" | "false"),
        Err(_) => true,
    }
}

/// NS-4 (§5.3, settled): the per-tick `collect_tree`
/// time budget in milliseconds, read once at
/// construction. `MOCK_FILES_COLLECT_TIMEOUT_MS`
/// overrides the 5000 ms default; an unparsable value
/// falls back to the default. Read in
/// `with_files_root_and_approvals` — the single funnel
/// constructor — so the production gateway (via
/// `from_deepseek_config`) and the test harnesses all
/// get the value from the same place. 5 s is a local
/// definition, kept after measurement (see the NS-4
/// commit message): collect + cursor stays under
/// 400 ms even on a 20,000-file tree, so the limit
/// only trips on a pathological tree.
pub(crate) fn files_collect_timeout_from_env() -> u64 {
    std::env::var("MOCK_FILES_COLLECT_TIMEOUT_MS")
        .ok()
        .and_then(|v| v.trim().parse::<u64>().ok())
        .unwrap_or(5000)
}


pub fn new_state() -> AppState {
    AppState::default()
}

pub fn new_state_with_files_root(root: PathBuf) -> AppState {
    AppState::with_files_root_and_approvals(root, None)
}

impl AppState {
    /// 正常启动共用一次凭据解析结果；测试构造器不读取环境凭据。
    /// AO-6 (Q-AO6-02): the broker carries the key; the config
    /// is keyless. Both are resolved once, in main, and passed
    /// in together — AppState never re-resolves credentials.
    pub fn from_deepseek_config(config: DeepSeekConfig, broker: DeepSeekCredentialBroker) -> Self {
        let root = std::env::var("MOCK_FILES_ROOT").unwrap_or_else(|_| "mock-files".to_string());
        let approvals_path = std::env::var("MOCK_APPROVALS_PATH").ok().map(PathBuf::from);
        let mut state = AppState::with_files_root_and_approvals(PathBuf::from(root), approvals_path);
        state.loop_fault = crate::loop_fault::LoopFault::from_env(&state.files_root)
            .expect("invalid test-only loop fault configuration");
        // Task 12 U4 fix: the staged model selection must be
        // merged into the config BEFORE the backends are
        // built, because with_deepseek_backends builds both
        // the chat client and the loop model from this one
        // config. Merging only state.deepseek afterwards
        // would leave chat and loops on different models.
        // The staged record is kept as the persisted
        // preference (not consumed), so a second restart
        // keeps the applied model; an explicit env value
        // still wins over staged on every restart.
        let mut config = config;
        let model_path = std::env::var("MOCK_MODEL_STATE_PATH").ok().map(PathBuf::from);
        if let Some(path) = &model_path {
            let staged = load_model_state(path);
            let env_model = std::env::var("DEEPSEEK_MODEL").ok().filter(|s| !s.is_empty());
            let env_base = std::env::var("DEEPSEEK_BASE_URL").ok().filter(|s| !s.is_empty());
            config = merge_staged_config(config, &staged, env_model, env_base);
        }
        let loops_path = std::env::var("MOCK_LOOPS_PATH").ok().map(PathBuf::from);
        let network_rules = state.policy_rules.clone();
        state = state.with_deepseek_backends(config, broker, loops_path, Some(network_rules))
            .expect("invalid loop configuration or audit");
        if let Some(path) = model_path {
            state = state.with_model_state_path(path);
        }
        if let Ok(tasks_path) = std::env::var("MOCK_TASKS_PATH") {
            state = state.with_tasks_path(PathBuf::from(tasks_path));
        }
        if let Ok(drafts_dir) = std::env::var("MOCK_TASK_DRAFTS_PATH") {
            state = state.with_task_drafts_dir(PathBuf::from(drafts_dir));
        }
        if let Ok(executions_path) = std::env::var("MOCK_EXECUTIONS_PATH") {
            state = state.with_executions_path(PathBuf::from(executions_path));
        }
        if let Ok(effects_path) = std::env::var("MOCK_EFFECTS_PATH") {
            state = state.with_effects_path(PathBuf::from(effects_path));
        }
        // E2-C §4.5: the Evidence audit export path. (The
        // packaged-app shell does not wire this env yet — see
        // the with_evidence_path note — so the file is only
        // written when the variable is set; the export route
        // reads SQLite and does not depend on the file.)
        if let Ok(evidence_path) = std::env::var("MOCK_EVIDENCE_PATH") {
            state = state.with_evidence_path(PathBuf::from(evidence_path));
        }
        // D1-2 (Q-D1-21): the JSONL policy load must run
        // BEFORE the SQLite path is opened. The v6
        // migration's one-time import reads
        // `current_policy_document` from the maps (so it
        // needs the JSONL-loaded document), and
        // `apply_policy_versions` runs last inside
        // with_sqlite_path / sqlite_import_and_switch so the
        // versions table — not the JSONL file — is the fact
        // source after v6. Loading the JSONL after SQLite
        // overwrote the restored maps with the stale default
        // on every restart (window: updated_ms reverted to
        // the default-doc time).
        if let Ok(policy_state_path) = std::env::var("MOCK_POLICY_STATE_PATH") {
            state = state.with_policy_state_path(PathBuf::from(policy_state_path));
        }
        // D1-4 (Q-D1-41): the connector JSONL load must run
        // BEFORE the SQLite path is opened, same as the
        // D1-2 policy load (F-1). The v8 seed reads the
        // linked accounts from the in-memory map, so
        // loading the JSONL after SQLite would seed a
        // registry with no account rows on first boot.
        if let Ok(connector_state_path) = std::env::var("MOCK_CONNECTOR_STATE_PATH") {
            state = state.with_connector_state_path(PathBuf::from(connector_state_path));
        }
        // P0-D: MOCK_SQLITE_PATH opens the unified-plane SQLite
        // database; when it opens in shadow mode the explicit
        // D4 switch (import + read-path switch) runs here, so a
        // production gateway with a SQLite path is SQLite-
        // authoritative. MOCK_STATE_BACKEND=jsonl is the loud
        // emergency diagnostic override: it skips SQLite
        // entirely and keeps the JSONL read path.
        if sqlite_store::backend_override_from_env(std::env::var("MOCK_STATE_BACKEND").ok().as_deref()) {
            eprintln!("P0-D WARNING: MOCK_STATE_BACKEND=jsonl override active: SQLite is disabled, JSONL read path in use for diagnosis only (non-steady-state, never a silent fallback)");
        } else if let Ok(sqlite_path) = std::env::var("MOCK_SQLITE_PATH") {
            state = state.with_sqlite_path(PathBuf::from(sqlite_path));
            if state.sqlite_backend_name() == "shadow" {
                match state.sqlite_import_and_switch() {
                    Ok(report) => eprintln!(
                        "P0-D: SQLite read path active (imported {} executions, {} effects, {} approvals)",
                        report.executions, report.effects, report.approvals
                    ),
                    Err(detail) => eprintln!(
                        "warning: P0-D SQLite import/switch failed ({detail}); staying on the JSONL read path in shadow mode"
                    ),
                }
            }
        }
        // P0-A provenance: the origin device id is a value, never
        // part of any id. Shell packaging keeps the default: no
        // gateway_home wiring is needed for the default to hold.
        state = state.with_origin_device_id(resolve_origin_device_id(
            std::env::var("MOCK_ORIGIN_DEVICE_ID").ok(),
        ));
        if let Ok(sessions_path) = std::env::var("MOCK_SESSIONS_PATH") {
            state = state.with_sessions_path(PathBuf::from(sessions_path));
        }
        if let Ok(actions_path) = std::env::var("MOCK_DEVICE_ACTIONS_PATH") {
            state = state.with_actions_path(PathBuf::from(actions_path));
        }
        if let Ok(vault_state_path) = std::env::var("MOCK_VAULT_STATE_PATH") {
            state = state.with_vault_state_path(PathBuf::from(vault_state_path));
        }
        if let Ok(peer_state_path) = std::env::var("MOCK_PEER_STATE_PATH") {
            state = state.with_peer_state_path(PathBuf::from(peer_state_path));
        }
        if let Ok(space_state_path) = std::env::var("MOCK_SPACE_STATE_PATH") {
            state = state.with_space_state_path(PathBuf::from(space_state_path));
        }
        if let Ok(feed_state_path) = std::env::var("MOCK_FEED_STATE_PATH") {
            state = state.with_feed_state_path(PathBuf::from(feed_state_path));
        }
        if let Ok(chat_state_path) = std::env::var("MOCK_CHAT_STATE_PATH") {
            state = state.with_chat_state_path(PathBuf::from(chat_state_path));
        }
        if let Ok(node_state_path) = std::env::var("MOCK_NODE_STATE_PATH") {
            state = state.with_node_state_path(PathBuf::from(node_state_path));
        }
        if let Ok(stream_state_path) = std::env::var("MOCK_STREAM_STATE_PATH") {
            state = state.with_stream_state_path(PathBuf::from(stream_state_path));
        }
        if let Ok(voice_state_path) = std::env::var("MOCK_VOICE_STATE_PATH") {
            state = state.with_voice_state_path(PathBuf::from(voice_state_path));
        }
        // P3-A: engineering record stores. Production state
        // reads MOCK_*_STATE_PATH; the shell wires these from
        // the fixed record directory (gateway_home.rs).
        if let Ok(binding_state_path) = std::env::var("MOCK_BINDING_STATE_PATH") {
            state = state.with_binding_state_path(PathBuf::from(binding_state_path));
        }
        if let Ok(project_state_path) = std::env::var("MOCK_PROJECT_STATE_PATH") {
            state = state.with_project_state_path(PathBuf::from(project_state_path));
        }
        if let Ok(location_state_path) = std::env::var("MOCK_LOCATION_STATE_PATH") {
            state = state.with_location_state_path(PathBuf::from(location_state_path));
        }
        if let Ok(worktree_state_path) = std::env::var("MOCK_WORKTREE_STATE_PATH") {
            state = state.with_worktree_state_path(PathBuf::from(worktree_state_path));
        }
        // Task 22: on macOS the production mail source asks
        // Mail.app via AppleScript; every other platform
        // keeps the Unavailable source (501, never fake
        // data). Tests override via with_mail_source.
        #[cfg(target_os = "macos")]
        {
            state = state.with_mail_source(Arc::new(crate::mail_source::AppleScriptMailSource::new()));
        }
        // MCL-1: on macOS the production iMessage source
        // asks Messages.app via AppleScript; every other
        // platform keeps the Unavailable source (501, never
        // fake data). Tests override via with_imessage_source.
        #[cfg(target_os = "macos")]
        {
            state = state.with_imessage_source(Arc::new(
                crate::imessage_source::AppleScriptIMessageSource::new(),
            ));
        }
        // MCL-2: on macOS the production contacts source
        // asks Contacts.app via AppleScript; every other
        // platform keeps the Unavailable source (501, never
        // fake data). Tests override via with_contacts_source.
        #[cfg(target_os = "macos")]
        {
            state = state.with_contacts_source(Arc::new(
                crate::contacts_source::AppleScriptContactsSource::new(),
            ));
        }
        if let Ok(pin) = std::env::var("MOCK_DEVICE_REMINDER_ID") {
            state = state.with_device_reminder_pin(pin);
        }
        // MCL-3 shell route (S-1, Q-S-02): the startup
        // token, read the same way as the reminder pin
        // above. Absent in tests (the test seam sets
        // it); absent in production only if the shell
        // never passed one — then the record-from-shell
        // route rejects every call (safe default).
        if let Ok(token) = std::env::var("MOCK_LOCATION_SHELL_TOKEN") {
            if !token.is_empty() {
                state = state.with_location_shell_token(token);
            }
        }
        // EventKit backend selection: only the production Default
        // reads this env var, never the test constructors (which
        // always start from the Fake backend). On non-macOS the
        // var is ignored with a warning: the EventKit backend
        // does not exist there.
        #[cfg(target_os = "macos")]
        if std::env::var("MOCK_DEVICE_BACKEND").as_deref() == Ok("eventkit") {
            state = state.with_device_backend(Arc::new(EventKitReminderBackend));
        }
        #[cfg(not(target_os = "macos"))]
        if std::env::var("MOCK_DEVICE_BACKEND").as_deref() == Ok("eventkit") {
            eprintln!("warning: eventkit backend is macOS-only; using the Fake backend");
        }
        state
    }

    /// Build state, reloading persisted approvals when a path is
    /// given. Unknown-status lines are skipped with a warning;
    /// the id counter continues past the largest persisted id.
    pub fn with_files_root_and_approvals(root: PathBuf, approvals_path: Option<PathBuf>) -> AppState {
        let mut approvals = HashMap::new();
        let mut next_approval_id: u64 = 1;
        if let Some(path) = &approvals_path {
            let records = load_records(path);
            for record in &records {
                match parse_approval_status(&record.status) {
                    Some(status) => {
                        approvals.insert(
                            record.tool_call_id.clone(),
                            ApprovalState { tool: record.tool.clone(), status, binding: record.binding.clone(), consumed: record.consumed, operation_digest: record.operation_digest.clone(), action_binding: record.action_binding.clone(), effect_binding: record.effect_binding.clone(), message: record.message.clone(), command: record.command.clone(), consumed_by_worker_session_id: record.consumed_by_worker_session_id.clone() },
                        );
                    }
                    None => {
                        eprintln!(
                            "warning: skipping approval record with unknown status {} in {}",
                            record.status,
                            path.display()
                        );
                    }
                }
            }
            next_approval_id = next_id_number(&records);
        }
        AppState {
            loop_fault: crate::loop_fault::LoopFault::default(),
            loops: Arc::new(LoopEngine::new(&root, None, None, None, Timeouts::default()).expect("memory loop engine")),
            deepseek: DeepSeekClient::new(DeepSeekConfig::disabled(), DeepSeekCredentialBroker::disabled()),
            streams: Arc::new(Mutex::new(HashMap::new())),
            files_root: root,
            approvals: Arc::new(Mutex::new(approvals)),
            next_approval_id: Arc::new(Mutex::new(next_approval_id)),
            approvals_path,
            tasks: Arc::new(Mutex::new(HashMap::new())),
            next_task_id: Arc::new(Mutex::new(1)),
            tasks_path: None,
            executions: Arc::new(Mutex::new(HashMap::new())),
            next_execution_id: Arc::new(Mutex::new(1)),
            executions_path: None,
            effects: Arc::new(Mutex::new(HashMap::new())),
            next_effect_id: Arc::new(Mutex::new(1)),
            effects_path: None,
            evidence_path: None,
            sqlite: None,
            sqlite_path: None,
            sqlite_backend: Arc::new(Mutex::new(StateBackend::Jsonl)),
            sqlite_shadow_failures: Arc::new(Mutex::new(0)),
            sqlite_broken: Arc::new(Mutex::new(false)),
            current_worker_session: Arc::new(Mutex::new(None)),
            recovery_scanned: Arc::new(Mutex::new(false)),
            search_backfill_running: Arc::new(Mutex::new(false)),
            embedder: Arc::new(Mutex::new(None)),
            vector_backfill_running: Arc::new(Mutex::new(false)),
            vector_backfill_paused: Arc::new(Mutex::new(false)),
            recovery_failed: Arc::new(Mutex::new(false)),
            origin_device_id: "mac-local".to_string(),
            executor_step_claims: Arc::new(Mutex::new(std::collections::HashSet::new())),
            task_drafts: Arc::new(Mutex::new(HashMap::new())),
            task_drafts_dir: None,
            sessions: Arc::new(Mutex::new(HashMap::new())),
            next_session_id: Arc::new(Mutex::new(1)),
            sessions_path: None,
            actions: Arc::new(Mutex::new(HashMap::new())),
            next_action_id: Arc::new(Mutex::new(1)),
            actions_path: None,
            device_backend: default_device_backend(),
            device_reminder_pin: None,
            notes: Arc::new(Mutex::new(seed_notes())),
            messages: Arc::new(Mutex::new(seed_messages())),
            next_note_id: Arc::new(Mutex::new(3)),
            next_message_id: Arc::new(Mutex::new(3)),
            connector_accounts: Arc::new(Mutex::new(HashMap::new())),
            next_account_id: Arc::new(Mutex::new(1)),
            connector_connections: Arc::new(Mutex::new(HashMap::new())),
            connector_state_path: None,
            vault_slots: Arc::new(Mutex::new(HashMap::new())),
            vault_catalog: Arc::new(Mutex::new(HashMap::new())),
            vault_custom: Arc::new(Mutex::new(HashMap::new())),
            vault_tickets: Arc::new(Mutex::new(HashMap::new())),
            next_ticket_id: Arc::new(Mutex::new(1)),
            vault_state_path: None,
            vault_secrets: Arc::new(KeychainCredentialStore::new()),
            policy_defaults: Arc::new(Mutex::new(None)),
            policy_overrides: Arc::new(Mutex::new(None)),
            policy_connectors: Arc::new(Mutex::new(HashMap::new())),
            policy_rules: Arc::new(Mutex::new(None)),
            policy_rule_versions: Arc::new(Mutex::new(HashMap::from([(
                crate::policy_store::network_rules_digest(&[]),
                Vec::new(),
            )]))),
            policy_scopes: Arc::new(Mutex::new(HashMap::new())),
            policy_state_path: None,
            model_staged: Arc::new(Mutex::new(None)),
            model_state_path: None,
            peer_peers: Arc::new(Mutex::new(HashMap::new())),
            peer_invites: Arc::new(Mutex::new(HashMap::new())),
            peer_inbox: Arc::new(Mutex::new(HashMap::new())),
            peer_requests: Arc::new(Mutex::new(HashMap::new())),
            peer_state_path: None,
            spaces: Arc::new(Mutex::new(HashMap::new())),
            space_state_path: None,
            feed_units: Arc::new(Mutex::new(
                seed_feed_units().into_iter().map(|u| (u.unit_id.clone(), u)).collect(),
            )),
            feed_state_path: None,
            chat_seen: Arc::new(Mutex::new(HashMap::new())),
            chat_theme: Arc::new(Mutex::new(DEFAULT_CHAT_THEME.to_string())),
            chat_state_path: None,
            nodes: Arc::new(Mutex::new(HashMap::new())),
            next_node_id: Arc::new(Mutex::new(1)),
            node_state_path: None,
            bindings: Arc::new(Mutex::new(HashMap::new())),
            next_workspace_id: Arc::new(Mutex::new(1)),
            binding_state_path: None,
            projects: Arc::new(Mutex::new(HashMap::new())),
            next_project_id: Arc::new(Mutex::new(1)),
            next_goal_id: Arc::new(Mutex::new(1)),
            next_mandate_id: Arc::new(Mutex::new(1)),
            next_memory_id: Arc::new(Mutex::new(1)),
            source_registry: crate::source_registry::SourceRegistry::new(),
            files_last_tree: Arc::new(Mutex::new(HashMap::new())),
            background_observe: background_observe_from_env(),
            files_collect_timeout_ms: files_collect_timeout_from_env(),
            project_state_path: None,
            locations: Arc::new(Mutex::new(HashMap::new())),
            next_location_id: Arc::new(Mutex::new(1)),
            location_state_path: None,
            worktrees: Arc::new(Mutex::new(HashMap::new())),
            next_worktree_id: Arc::new(Mutex::new(1)),
            worktree_state_path: None,
            stream_subscriptions: Arc::new(Mutex::new(HashMap::new())),
            next_subscription_id: Arc::new(Mutex::new(1)),
            next_stream_id: Arc::new(Mutex::new(1)),
            stream_pokes: Arc::new(Mutex::new(Vec::new())),
            next_poke_order: Arc::new(Mutex::new(1)),
            stream_selections: Arc::new(Mutex::new(HashMap::new())),
            stream_state_path: None,
            session_streams: Arc::new(Mutex::new(HashMap::new())),
            voice_custom: Arc::new(Mutex::new(
                crate::voice_store::custom_voice_seeds()
                    .into_iter()
                    .map(|v| (v.saved_voice_id.clone(), v))
                    .collect(),
            )),
            voice_active: Arc::new(Mutex::new(None)),
            voice_pipeline: Arc::new(Mutex::new(None)),
            voice_state_path: None,
            mail_source: Arc::new(UnavailableMailSource),
            imessage_source: Arc::new(UnavailableIMessageSource),
            contacts_source: Arc::new(UnavailableContactsSource),
            location_shell_token: None,
            calendar_backend: default_calendar_backend(),
            notes_source: crate::notes_source::default_notes_source(),
            git_path: crate::worker::resolve_git_path(),
            cargo_path: crate::worker::resolve_cargo_path(),
            worker_cancelled: Arc::new(Mutex::new(std::collections::HashSet::new())),
        }
    }

    /// 注入模型客户端；基础构造器不读取凭据，正常启动在 main 中加载 env 与 Keychain。
    pub fn with_deepseek(mut self, client: DeepSeekClient) -> Self {
        self.deepseek = client;
        self
    }

    /// 聊天与循环共用配置；缺少 key 时聊天回显、循环不可用。
    /// Task 13: `network_rules` is the AppState policy_rules
    /// Arc (or None in tests). It is shared, not copied, so
    /// rule edits apply to in-flight clients live. Callers
    /// must pass the Arc that later loads will fill in
    /// place (see with_policy_state_path), never a copy.
    pub fn with_deepseek_backends(
        self,
        config: DeepSeekConfig,
        broker: DeepSeekCredentialBroker,
        path: Option<PathBuf>,
        network_rules: Option<Arc<Mutex<Option<Vec<NetworkRule>>>>>,
    ) -> Result<Self, String> {
        let model = crate::deepseek_loop::DeepSeekLoopModel::new(config.clone(), broker.clone())?
            .map(|m| {
                let m = match &network_rules {
                    Some(rules) => m.with_network_rules(rules.clone()),
                    None => m,
                };
                Arc::new(m) as Arc<dyn LoopModel>
            });
        let timeouts = self.loop_fault.timeouts();
        let deepseek = match &network_rules {
            Some(rules) => DeepSeekClient::new(config, broker).with_network_rules(rules.clone()),
            None => DeepSeekClient::new(config, broker),
        };
        self.with_deepseek(deepseek)
            .with_loop_backends(path, model, None, timeouts)
    }

    /// 测试显式装配，不修改环境；仅影响循环的默认文件分派。
    pub fn with_loop_fault(mut self, fault: crate::loop_fault::LoopFault) -> Self {
        self.loop_fault = fault;
        self
    }

    /// 测试可注入循环模型和工具；未配置模型时 start 返回 503。
    pub fn with_loop_backends(
        mut self,
        path: Option<PathBuf>,
        model: Option<Arc<dyn LoopModel>>,
        tools: Option<Arc<dyn LoopTools>>,
        timeouts: Timeouts,
    ) -> Result<Self, String> {
        self.loops = Arc::new(LoopEngine::new(
            &self.files_root,
            path,
            model,
            tools,
            timeouts,
        )?);
        Ok(self)
    }

    pub(crate) fn request_loop_approval(
        &self,
        binding: ApprovalBinding,
        digest: String,
        command: Option<CommandSpec>,
    ) -> Result<String, LoopError> {
        let mut next = self.next_approval_id.lock().unwrap();
        let id = format!("approval-{}", *next);
        *next += 1;
        let record = ApprovalState {
            tool: binding.tool.clone(),
            status: ApprovalStatus::Pending,
            binding: Some(binding),
            consumed: false,
            // Phase 2 (Q5): the loop approval carries the unified
            // digest from creation, so the gate no longer depends
            // on the binding's wire field for parameter binding.
            operation_digest: Some(digest),
            action_binding: None,
            effect_binding: None,
            message: None,
            // P3-C: a worker.run approval also carries the
            // resolved command spec (argv digest, cwd, timeout).
            command,
            // E2-A §2.7: no consumer yet at plan time.
            consumed_by_worker_session_id: None,
        };
        let mut approvals = self.approvals.lock().unwrap();
        persist_approval(self, &id, &record)
            .map_err(|_| LoopError(500, "approval_audit_failed"))?;
        approvals.insert(id.clone(), record);
        Ok(id)
    }

    pub(crate) fn loop_approval_status(
        &self,
        id: &str,
        binding: &ApprovalBinding,
    ) -> Result<ApprovalStatus, LoopError> {
        let approvals = self.approvals.lock().unwrap();
        let record = approvals
            .get(id)
            .ok_or(LoopError(403, "approval_required"))?;
        // Phase 2 (Q5): the reference triple identifies the call;
        // the digest is checked at consume/execute time, not here.
        if record
            .binding
            .as_ref()
            .is_none_or(|b| !crate::loop_engine::binding_ref_matches(b, binding))
            || record.tool != binding.tool
            || record.consumed
        {
            return Err(LoopError(403, "approval_binding_mismatch"));
        }
        Ok(record.status)
    }

    pub(crate) fn consume_loop_approval(
        &self,
        id: &str,
        binding: &ApprovalBinding,
        digest: &str,
    ) -> Result<(), LoopError> {
        let mut approvals = self.approvals.lock().unwrap();
        let record = approvals
            .get_mut(id)
            .ok_or(LoopError(403, "approval_required"))?;
        // Phase 2 (Q5): reference triple + unified digest, both
        // under the same lock as consumption, so a concurrent
        // execution of one approval still serializes and only the
        // first consumes it. The wire args_sha256 is not consulted.
        if record
            .binding
            .as_ref()
            .is_none_or(|b| !crate::loop_engine::binding_ref_matches(b, binding))
            || record.status != ApprovalStatus::Approved
            || record.consumed
            || record.operation_digest.as_deref() != Some(digest)
        {
            return Err(LoopError(403, "approval_binding_mismatch"));
        }
        // P0-C (contract §5): when the approval is bound to an
        // Effect, the Effect must exist, carry the same digest,
        // and sit at `planned` (or already `authorized`, which
        // a retried consume after a crash may meet). The check
        // runs before consumption, so a mismatched Effect never
        // burns the approval; legacy approvals without an
        // effect_binding keep the old gate above, unchanged.
        let effect_id = record.effect_binding.clone();
        if let Some(effect_id) = &effect_id {
            let effect = effect_by_id(self, effect_id);
            match effect {
                Some(effect)
                    if effect.input_digest.as_deref() == Some(digest)
                        && (effect.status == "planned" || effect.status == "authorized") => {}
                _ => return Err(LoopError(403, "approval_binding_mismatch")),
            }
        }
        record.consumed = true;
        persist_approval(self, id, record).map_err(|_| LoopError(500, "approval_audit_failed"))?;
        // Authorization lands the Effect at `authorized`. The
        // persist above already failed closed on error, so this
        // transition only runs for a consumed approval; an
        // already-authorized Effect is left alone.
        if let Some(effect_id) = &effect_id {
            if effect_by_id(self, effect_id).is_some_and(|e| e.status == "planned") {
                let _ = transition_effect(self, effect_id, "authorized", None, None);
            }
        }
        Ok(())
    }

    /// P0-C: drive a bound loop Effect to its terminal state.
    /// Returns true when a bound Effect was found and driven
    /// (an `authorized` Effect takes the compressed
    /// `authorized -> started -> terminal` chain). False means
    /// the caller must fall back to recording a terminal row.
    fn transition_bound_loop_effect(&self, approval_id: &str, terminal: &str) -> bool {
        let Some(effect) = effect_for_approval(self, approval_id, None) else {
            return false;
        };
        if effect.status == "authorized" {
            let _ = transition_effect(self, &effect.effect_id, "started", None, None);
        }
        transition_effect(self, &effect.effect_id, terminal, None, None).is_ok()
    }

    /// P0-C loop-call Effect: drives the planned Effect created
    /// at proposal time through its terminal transition. Only
    /// the two approval-gated tools produce effects; reads never
    /// do, and neither do gate failures or pre-dispatch refusals
    /// (nothing was attempted). The outcome's CallStatus maps
    /// by contract §4: `succeeded`/`failed`/`unknown` are already
    /// lifecycle words; `Running` never reaches here post-
    /// dispatch. When no planned Effect exists (a legacy approval
    /// from before P0-C, or a dispatch without a proposal-time
    /// plan), the old behaviour applies: one terminal row is
    /// recorded directly, in the new word.
    pub(crate) fn record_loop_effect(
        &self,
        tool: &str,
        args: &std::collections::BTreeMap<String, String>,
        approval_id: &Option<String>,
        binding: &Option<ApprovalBinding>,
        outcome: &ToolOutcome,
    ) {
        let (capability, operation, scope) = match tool {
            "fs.write" => (
                "fs",
                "write",
                args.get("path").cloned().unwrap_or_default(),
            ),
            // E2-C unification: loop device writes use the
            // contract triple (device, reminders.set_completed),
            // the same identity the direct route records.
            "reminders.set_completed" => (
                "device",
                "reminders.set_completed",
                args.get("id").cloned().unwrap_or_default(),
            ),
            _ => return,
        };
        let status = serde_json::to_string(&outcome.status)
            .unwrap_or_else(|_| "\"unknown\"".to_string());
        let status = status.trim_matches('"');
        let terminal = crate::effect_store::map_legacy_status_to_new(status)
            .unwrap_or("failed");
        if let Some(approval_id) = approval_id {
            if self.transition_bound_loop_effect(approval_id, terminal) {
                sync_patch_file_after_loop_write(self, approval_id, terminal);
                return;
            }
        }
        // E2-C §4.2: the unbound fallback (no bound Effect for
        // this approval — a legacy dispatch, or a proposal whose
        // plan step recorded nothing) also goes through the
        // shared ledger entry: plan + gate, then the terminal
        // transition. A Replay/Blocked answer means an
        // identical row already covers this write — a duplicate
        // proposal of the same tool call — so nothing more is
        // recorded (a second row would collide on the UNIQUE
        // idempotency key and mark the store broken).
        let execution_id =
            binding.as_ref().and_then(|b| execution_for_loop(self, &b.loop_id));
        if let LedgerEntryDecision::Entered(entry) = ledger_entry(
            self,
            execution_id,
            capability,
            operation,
            &scope,
            Some(crate::loop_engine::args_digest(tool, args)),
            approval_id.clone(),
        ) {
            let outcome = match terminal {
                "succeeded" => LedgerOutcome::Succeeded,
                "failed" => LedgerOutcome::Failed,
                _ => LedgerOutcome::Unknown,
            };
            let _ = ledger_entry_finish(self, &entry.effect.effect_id, outcome);
        }
    }

    /// P3-C: the digest the approval gate checks for a loop
    /// tool call. worker.run's gate digest is the command
    /// digest (argv + cwd + timeout, resolved with AppState);
    /// every other tool uses the pure args digest. None when
    /// the command cannot be resolved (the gate fails closed).
    pub(crate) fn loop_gate_digest(
        &self,
        tool: &str,
        args: &std::collections::BTreeMap<String, String>,
    ) -> Option<String> {
        if tool == "worker.run" {
            return worker_command_digest(self, args)
                .ok()
                .map(|(digest, _)| digest);
        }
        Some(crate::loop_engine::args_digest(tool, args))
    }

}
