//! server::state_config — split from server.rs in R0
//! (zero behavior change; pure file move).

use super::*;

impl AppState {
    pub(crate) fn sqlite_mode(&self) -> StateBackend {
        *self.sqlite_backend.lock().expect("sqlite backend lock")
    }

    /// P0-D D4 explicit switch point: import folded JSONL state
    /// (D3, single transaction, re-runnable) and then switch
    /// the migrated-domain read path to SQLite. After this
    /// returns Ok, JSONL appends for the migrated domains stop
    /// and the JSONL files become generated audit exports
    /// (rewritten best-effort on later writes). The JSONL files
    /// themselves are never deleted. An import failure leaves
    /// the backend in shadow mode (JSONL authoritative).
    pub fn sqlite_import_and_switch(&self) -> Result<sqlite_store::ImportReport, String> {
        let Some(sqlite) = &self.sqlite else {
            return Err("sqlite not configured".to_string());
        };
        // D1-2 (Q-D1-21): build the candidate v1 Policy
        // document from the maps BEFORE taking the SQLite
        // lock (map locks first, never under the SQLite
        // lock — see the comment below).
        let policy_document = current_policy_document(self);
        // D1-4: snapshot the seed inputs BEFORE taking
        // the SQLite lock (D1-2 policy-import rule).
        let seed_inputs = snapshot_seed_inputs(self);
        let mut guard = sqlite.lock().expect("sqlite lock");
        let conn = &mut *guard;
        let executions = match &self.executions_path {
            Some(path) => sqlite_store::fold_executions(&load_executions(path)),
            None => Vec::new(),
        };
        let effects = match &self.effects_path {
            Some(path) => sqlite_store::fold_effects(&load_effects(path)),
            None => Vec::new(),
        };
        let approvals = match &self.approvals_path {
            Some(path) => sqlite_store::fold_approvals(&crate::approval_store::load_records(path)),
            None => Vec::new(),
        };
        let report = sqlite_store::import_folded(
            conn,
            &executions,
            &effects,
            &approvals,
            sqlite_store::now_ms(),
        )?;
        // D1-2 (Q-D1-21): one-time Policy import (v1 from
        // the JSONL-loaded document when the table is empty
        // and a policy file exists).
        if let Err(detail) = import_policy_version_once(self, &mut *conn, &policy_document) {
            eprintln!("warning: D1-2 policy import failed: {detail}");
        }
        // D1-4 (Q-D1-41): one-time Source Registry seed
        // from existing state (same pattern as the Policy
        // import above).
        seed_sources_from(self, &mut *conn, &seed_inputs);
        // Reload the write-through cache from SQLite while the
        // connection is still in hand, then release it before
        // touching any map lock (persist call sites take the
        // SQLite lock while holding a map lock; reversing the
        // order here would risk deadlock under concurrency).
        let exec_rows = sqlite_store::list_executions(conn);
        let effect_rows = sqlite_store::list_effects(conn);
        let approval_rows = sqlite_store::list_approvals(conn);
        let numbers = sqlite_store::next_numbers(conn);
        let policy_versions = sqlite_store::list_policy_versions(conn);
        let next_mandate = sqlite_store::next_mandate_number(conn);
        drop(guard);
        if let Ok(rows) = exec_rows {
            let mut map = HashMap::new();
            for row in &rows {
                map.insert(row.execution_id.clone(), row.clone());
            }
            *self.executions.lock().expect("execution lock") = map;
        }
        if let Ok(rows) = effect_rows {
            let mut map = HashMap::new();
            for row in &rows {
                map.insert(row.effect_id.clone(), row.clone());
            }
            *self.effects.lock().expect("effect lock") = map;
        }
        if let Ok(rows) = approval_rows {
            let mut map = HashMap::new();
            for row in &rows {
                if let Some(status) = parse_approval_status(&row.status) {
                    map.insert(
                        row.tool_call_id.clone(),
                        ApprovalState {
                            tool: row.tool.clone(),
                            status,
                            binding: row.binding.clone(),
                            consumed: row.consumed,
                            operation_digest: row.operation_digest.clone(),
                            action_binding: row.action_binding.clone(),
                            effect_binding: row.effect_binding.clone(),
                            message: row.message.clone(),
                            command: row.command.clone(),
                            consumed_by_worker_session_id: row.consumed_by_worker_session_id.clone(),
                        },
                    );
                }
            }
            *self.approvals.lock().expect("approval lock") = map;
        }
        if let Ok((next_exec, next_effect, next_appr)) = numbers {
            let mut current = self.next_execution_id.lock().expect("execution id lock");
            *current = (*current).max(next_exec);
            drop(current);
            let mut current = self.next_effect_id.lock().expect("effect id lock");
            *current = (*current).max(next_effect);
            drop(current);
            let mut current = self.next_approval_id.lock().expect("approval id lock");
            *current = (*current).max(next_appr);
        }
        // D1-2 (Q-D1-21): the versions table overrides the
        // JSONL-loaded policy (map locks only — the SQLite
        // guard is already released).
        if let Ok(versions) = policy_versions {
            apply_policy_versions(self, &versions);
        }
        if let Ok(next_mandate) = next_mandate {
            let mut current = self.next_mandate_id.lock().expect("mandate id lock");
            *current = (*current).max(next_mandate);
        }
        *self.sqlite_backend.lock().expect("sqlite backend lock") = StateBackend::Sqlite;
        *self.sqlite_broken.lock().expect("sqlite broken lock") = false;
        // P0-E: first entry into SQLite mode on this instance
        // runs the recovery scan (guarded: a restart that
        // already scanned in with_sqlite_path skips it).
        // A scan failure marks the state broken again (see
        // run_recovery_scan); the import itself still reports
        // Ok, and the failure surfaces through
        // sqlite_recovery_failed / sqlite_is_broken.
        self.run_recovery_scan();
        Ok(report)
    }

    /// Test seam for P0-A provenance: override the origin device
    /// id this instance stamps on new Execution and Effect rows.
    /// Production resolves it once at startup from
    /// MOCK_ORIGIN_DEVICE_ID (see `resolve_origin_device_id`).
    pub fn with_origin_device_id(mut self, id: String) -> Self {
        self.origin_device_id = id;
        self
    }

    /// Test seam for the loop auto-run driver (see LoopEngine).
    pub fn with_auto_drive(self, enabled: bool) -> Self {
        self.loops.set_auto_drive(enabled);
        self
    }

    /// Test seam: load session records from a JSONL file, mirroring
    /// with_tasks_path. Production state reads MOCK_SESSIONS_PATH.
    pub fn with_sessions_path(mut self, path: PathBuf) -> Self {
        let records = load_sessions(&path);
        let mut sessions = HashMap::new();
        for record in &records {
            sessions.insert(record.session_id.clone(), record.clone());
        }
        self.next_session_id = Arc::new(Mutex::new(next_session_number(&records)));
        self.sessions = Arc::new(Mutex::new(sessions));
        self.sessions_path = Some(path);
        self
    }

    /// Test seam: load connector accounts and connection flags
    /// from a tagged JSONL file, mirroring with_sessions_path.
    /// Production state reads MOCK_CONNECTOR_STATE_PATH.
    pub fn with_connector_state_path(mut self, path: PathBuf) -> Self {
        let (accounts, connections) = load_connector_state(&path);
        let mut account_map = HashMap::new();
        for record in &accounts {
            account_map.insert(record.account_id.clone(), record.clone());
        }
        let mut connection_map = HashMap::new();
        for record in &connections {
            connection_map.insert(record.connector_id.clone(), record.connected);
        }
        self.next_account_id = Arc::new(Mutex::new(next_account_number(&accounts)));
        self.connector_accounts = Arc::new(Mutex::new(account_map));
        self.connector_connections = Arc::new(Mutex::new(connection_map));
        self.connector_state_path = Some(path);
        self
    }

    /// Test seam: load vault metadata from a tagged JSONL file,
    /// mirroring with_connector_state_path. Production state reads
    /// MOCK_VAULT_STATE_PATH. The secret backend is untouched: tests
    /// swap it with with_vault_secrets, production keeps Keychain.
    pub fn with_vault_state_path(mut self, path: PathBuf) -> Self {
        let (slots, catalog, custom, tickets) = load_vault_state(&path);
        let mut slot_map = HashMap::new();
        for record in &slots {
            slot_map.insert(record.handle.clone(), record.clone());
        }
        let mut catalog_map = HashMap::new();
        for record in &catalog {
            catalog_map.insert(record.id.clone(), record.clone());
        }
        let mut custom_map = HashMap::new();
        for record in &custom {
            custom_map.insert(record.id.clone(), record.clone());
        }
        let mut ticket_map = HashMap::new();
        for record in &tickets {
            ticket_map.insert(record.ticket_id.clone(), record.clone());
        }
        self.next_ticket_id = Arc::new(Mutex::new(next_ticket_number(&tickets)));
        self.vault_slots = Arc::new(Mutex::new(slot_map));
        self.vault_catalog = Arc::new(Mutex::new(catalog_map));
        self.vault_custom = Arc::new(Mutex::new(custom_map));
        self.vault_tickets = Arc::new(Mutex::new(ticket_map));
        self.vault_state_path = Some(path);
        self
    }

    /// Test seam: swap the secret backend (memory store in tests).
    pub fn with_vault_secrets(mut self, backend: Arc<dyn CredentialStore + Send + Sync>) -> Self {
        self.vault_secrets = backend;
        self
    }

    /// Test seam: load the staged model selection from a
    /// tagged JSONL file, mirroring with_policy_state_path.
    /// Production state reads MOCK_MODEL_STATE_PATH.
    pub fn with_model_state_path(mut self, path: PathBuf) -> Self {
        let staged = load_model_state(&path);
        self.model_staged = Arc::new(Mutex::new(staged));
        self.model_state_path = Some(path);
        self
    }

    /// Test seam: load peer relationship state from a
    /// tagged JSONL file, mirroring with_connector_state_path.
    /// Production state reads MOCK_PEER_STATE_PATH.
    pub fn with_peer_state_path(mut self, path: PathBuf) -> Self {
        let (peers, invites, inbox, requests) = load_peer_state(&path);
        let mut peer_map = HashMap::new();
        for record in &peers {
            peer_map.insert(record.muse_id.clone(), record.clone());
        }
        let mut invite_map = HashMap::new();
        for record in &invites {
            invite_map.insert(record.invite_id.clone(), record.clone());
        }
        let mut inbox_map = HashMap::new();
        for record in &inbox {
            inbox_map.insert(record.message_id.clone(), record.clone());
        }
        let mut request_map = HashMap::new();
        for record in &requests {
            request_map.insert(record.relationship_generation_id.clone(), record.clone());
        }
        self.peer_peers = Arc::new(Mutex::new(peer_map));
        self.peer_invites = Arc::new(Mutex::new(invite_map));
        self.peer_inbox = Arc::new(Mutex::new(inbox_map));
        self.peer_requests = Arc::new(Mutex::new(request_map));
        self.peer_state_path = Some(path);
        self
    }

    /// Test seam: load saved-space state from a tagged
    /// JSONL file, mirroring with_peer_state_path.
    /// Production state reads MOCK_SPACE_STATE_PATH.
    pub fn with_space_state_path(mut self, path: PathBuf) -> Self {
        let spaces = load_space_state(&path);
        let mut space_map = HashMap::new();
        for record in &spaces {
            space_map.insert(record.slug.clone(), record.clone());
        }
        self.spaces = Arc::new(Mutex::new(space_map));
        self.space_state_path = Some(path);
        self
    }

    /// Test seam: load feed overlays from a tagged JSONL
    /// file over the Mock seeds (last-wins by unit_id),
    /// mirroring with_space_state_path. Production state
    /// reads MOCK_FEED_STATE_PATH.
    pub fn with_feed_state_path(mut self, path: PathBuf) -> Self {
        let mut unit_map: HashMap<String, FeedUnit> =
            seed_feed_units().into_iter().map(|u| (u.unit_id.clone(), u)).collect();
        for record in load_feed_state(&path) {
            unit_map.insert(record.unit_id.clone(), record);
        }
        self.feed_units = Arc::new(Mutex::new(unit_map));
        self.feed_state_path = Some(path);
        self
    }

    /// Test seam: load chat seen markers and theme from a
    /// tagged JSONL file, mirroring with_feed_state_path.
    /// Production state reads MOCK_CHAT_STATE_PATH.
    pub fn with_chat_state_path(mut self, path: PathBuf) -> Self {
        let (markers, theme) = load_chat_state(&path);
        let mut seen_map = HashMap::new();
        for marker in &markers {
            seen_map.insert(marker.thread_id.clone(), marker.marker);
        }
        self.chat_seen = Arc::new(Mutex::new(seen_map));
        self.chat_theme = Arc::new(Mutex::new(theme));
        self.chat_state_path = Some(path);
        self
    }

    /// Test seam: load node records from a JSONL file,
    /// mirroring with_sessions_path. Production state reads
    /// MOCK_NODE_STATE_PATH.
    pub fn with_node_state_path(mut self, path: PathBuf) -> Self {
        let records = load_nodes(&path);
        let mut nodes = HashMap::new();
        for record in &records {
            nodes.insert(record.node_id.clone(), record.clone());
        }
        self.next_node_id = Arc::new(Mutex::new(next_node_number(&records)));
        self.nodes = Arc::new(Mutex::new(nodes));
        self.node_state_path = Some(path);
        self
    }

    /// Test seam: load workspace bindings from a JSONL file,
    /// mirroring with_node_state_path. Production state reads
    /// MOCK_BINDING_STATE_PATH.
    pub fn with_binding_state_path(mut self, path: PathBuf) -> Self {
        let records = load_bindings(&path);
        let mut bindings = HashMap::new();
        for record in &records {
            bindings.insert(record.workspace_id.clone(), record.clone());
        }
        self.next_workspace_id = Arc::new(Mutex::new(next_workspace_number(&records)));
        self.bindings = Arc::new(Mutex::new(bindings));
        self.binding_state_path = Some(path);
        self
    }

    /// Test seam: load projects from a JSONL file, mirroring
    /// with_node_state_path. Production state reads
    /// MOCK_PROJECT_STATE_PATH.
    pub fn with_project_state_path(mut self, path: PathBuf) -> Self {
        let records = load_projects(&path);
        let mut projects = HashMap::new();
        for record in &records {
            projects.insert(record.project_id.clone(), record.clone());
        }
        self.next_project_id = Arc::new(Mutex::new(next_project_number(&records)));
        self.projects = Arc::new(Mutex::new(projects));
        self.project_state_path = Some(path);
        self
    }

    /// Test seam: load locations from a JSONL file, mirroring
    /// with_node_state_path. Production state reads
    /// MOCK_LOCATION_STATE_PATH.
    pub fn with_location_state_path(mut self, path: PathBuf) -> Self {
        let records = load_locations(&path);
        let mut locations = HashMap::new();
        for record in &records {
            locations.insert(record.location_id.clone(), record.clone());
        }
        self.next_location_id = Arc::new(Mutex::new(next_location_number(&records)));
        self.locations = Arc::new(Mutex::new(locations));
        self.location_state_path = Some(path);
        self
    }

    /// Test seam: load worktrees from a JSONL file, mirroring
    /// with_node_state_path. Production state reads
    /// MOCK_WORKTREE_STATE_PATH.
    pub fn with_worktree_state_path(mut self, path: PathBuf) -> Self {
        let records = load_worktrees(&path);
        let mut worktrees = HashMap::new();
        for record in &records {
            worktrees.insert(record.worktree_id.clone(), record.clone());
        }
        self.next_worktree_id = Arc::new(Mutex::new(next_worktree_number(&records)));
        self.worktrees = Arc::new(Mutex::new(worktrees));
        self.worktree_state_path = Some(path);
        self
    }

    /// Test seam: load stream subscriptions, opens, pokes,
    /// and selections from a tagged JSONL file, mirroring
    /// with_node_state_path. Production state reads
    /// MOCK_STREAM_STATE_PATH.
    pub fn with_stream_state_path(mut self, path: PathBuf) -> Self {
        let data = load_stream_state(&path);
        let mut subscriptions = HashMap::new();
        for record in &data.subscriptions {
            subscriptions.insert(record.subscription_id.clone(), record.clone());
        }
        let mut selections = HashMap::new();
        for record in &data.selections {
            selections.insert(record.thread_id.clone(), record.clone());
        }
        self.next_subscription_id =
            Arc::new(Mutex::new(next_subscription_number(&data.subscriptions)));
        self.next_stream_id = Arc::new(Mutex::new(next_stream_number(&data.opens)));
        self.next_poke_order = Arc::new(Mutex::new(next_poke_order(&data.pokes)));
        self.stream_subscriptions = Arc::new(Mutex::new(subscriptions));
        self.stream_pokes = Arc::new(Mutex::new(data.pokes));
        self.stream_selections = Arc::new(Mutex::new(selections));
        self.stream_state_path = Some(path);
        self
    }

    /// Test seam: load voice records from a tagged JSONL
    /// file, mirroring with_stream_state_path. Custom voice
    /// seeds are merged with overlays (tombstones kept in
    /// the map so delete can tell unknown from deleted).
    /// Production state reads MOCK_VOICE_STATE_PATH.
    pub fn with_voice_state_path(mut self, path: PathBuf) -> Self {
        let data = load_voice_state(&path);
        let mut customs = HashMap::new();
        for record in merged_custom_voices(&data.custom_voices) {
            customs.insert(record.saved_voice_id.clone(), record);
        }
        self.voice_custom = Arc::new(Mutex::new(customs));
        self.voice_active = Arc::new(Mutex::new(data.active_voice.and_then(|r| r.voice_id)));
        self.voice_pipeline =
            Arc::new(Mutex::new(data.pipeline_selection.and_then(|r| r.profile_id)));
        self.voice_state_path = Some(path);
        self
    }

    /// Test seam: replace the mail source (tests use the
    /// mock source; production macOS uses AppleScript,
    /// other platforms keep the Unavailable source).
    pub fn with_mail_source(mut self, source: Arc<dyn MailSource>) -> Self {
        self.mail_source = source;
        self
    }

    /// Test seam: replace the iMessage source (tests use
    /// the fake source; production macOS uses AppleScript,
    /// other platforms keep the Unavailable source).
    pub fn with_imessage_source(mut self, source: Arc<dyn IMessageSource>) -> Self {
        self.imessage_source = source;
        self
    }

    /// Test seam: replace the contacts source (tests use
    /// the fake source; production macOS uses AppleScript,
    /// other platforms keep the Unavailable source).
    pub fn with_contacts_source(mut self, source: Arc<dyn ContactsSource>) -> Self {
        self.contacts_source = source;
        self
    }

    /// Test seam: set the shell token the
    /// record-from-shell route accepts (tests use a
    /// fixed token; production reads the env var in
    /// `from_deepseek_config`).
    pub fn with_location_shell_token(mut self, token: String) -> Self {
        self.location_shell_token = Some(token);
        self
    }

    /// Test seam: replace the calendar backend (tests use
    /// the fake backend; production macOS uses EventKit,
    /// other platforms keep the Unavailable backend).
    pub fn with_calendar_backend(mut self, backend: Arc<dyn CalendarBackend>) -> Self {
        self.calendar_backend = backend;
        self
    }

    /// Test seam: replace the notes source (tests use
    /// the fake source; production macOS uses
    /// AppleScript, other platforms keep the Unavailable
    /// source).
    pub fn with_notes_source(mut self, source: Arc<dyn NotesSource>) -> Self {
        self.notes_source = source;
        self
    }

    /// Test seam: load permission policy state from a tagged
    /// JSONL file, mirroring with_vault_state_path. Production
    /// state reads MOCK_POLICY_STATE_PATH.
    pub fn with_policy_state_path(mut self, path: PathBuf) -> Self {
        let (defaults, overrides, connectors, rules, scopes, rules_history) =
            load_policy_state(&path);
        let mut connector_map = HashMap::new();
        for record in &connectors {
            connector_map.insert(record.connector_id.clone(), record.clone());
        }
        let mut scope_map = HashMap::new();
        for record in &scopes {
            scope_map.insert(record.key(), record.clone());
        }
        self.policy_defaults = Arc::new(Mutex::new(defaults));
        self.policy_overrides = Arc::new(Mutex::new(overrides));
        self.policy_connectors = Arc::new(Mutex::new(connector_map));
        // Task 13: fill the rules Arc in place, do NOT
        // replace it — the DeepSeek clients built earlier
        // hold this exact Arc, and replacing it would
        // silently unplug enforcement.
        *self.policy_rules.lock().expect("policy rules lock") = rules;
        // E2-B §3.4: retain the loaded version and every
        // historical version, so snapshots created before
        // this restart still resolve to their frozen rules.
        if let Some(loaded) = self.policy_rules.lock().expect("policy rules lock").clone() {
            retain_policy_rules_version(&self, &loaded);
        } else {
            retain_policy_rules_version(&self, &[]);
        }
        for version in &rules_history {
            retain_policy_rules_version(&self, version);
        }
        self.policy_scopes = Arc::new(Mutex::new(scope_map));
        self.policy_state_path = Some(path);
        self
    }

    /// Test seam: load action records from a JSONL file, mirroring
    /// with_tasks_path. Production state reads MOCK_DEVICE_ACTIONS_PATH.
    pub fn with_actions_path(mut self, path: PathBuf) -> Self {
        let records = load_actions(&path);
        let mut actions = HashMap::new();
        for record in &records {
            actions.insert(record.action_id.clone(), record.clone());
        }
        self.next_action_id = Arc::new(Mutex::new(next_action_number(&records)));
        self.actions = Arc::new(Mutex::new(actions));
        self.actions_path = Some(path);
        self
    }

    /// Test seam: replace the device backend (Fake by default).
    pub fn with_device_backend(mut self, backend: Arc<dyn ReminderBackend>) -> Self {
        self.device_backend = backend;
        self
    }

    /// Pin the single allowed test reminder id. When set, create/set
    /// for any other id are refused; when unset, any existing
    /// reminder may be used (the view only ever uses the recorded id).
    pub fn with_device_reminder_pin(mut self, pin: String) -> Self {
        self.device_reminder_pin = Some(pin);
        self
    }
}
