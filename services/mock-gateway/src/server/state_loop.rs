//! server::state_loop — split from server.rs in R0
//! (zero behavior change; pure file move).

use super::*;

impl AppState {
    /// 循环与 POST /agent/tool/call 共用服务端分派。绑定凭据不能从公共端点重放。
    ///
    /// E2-D §6 (`worker.wait`): default wait budget 10 s
    /// (the loop tool timeout caps it — normalize rejects
    /// anything above 10 s), polled every 500 ms against
    /// the run row. A default-budget wait can be cut off by
    /// the engine's 10 s tool timeout at the boundary; the
    /// loop then sees a timed-out tool call and may wait
    /// again next round.
    pub(crate) async fn execute_loop_tool(
        &self,
        tool: String,
        args: std::collections::BTreeMap<String, String>,
        approval_id: Option<String>,
        binding: Option<ApprovalBinding>,
        backend: Option<Arc<dyn LoopTools>>,
    ) -> ToolOutcome {
        if loop_tool_requires_approval(&tool) {
            let Some(digest) = self.loop_gate_digest(&tool, &args) else {
                return ToolOutcome::failed(ErrorCode::InvalidArguments);
            };
            let valid = {
                let approvals = self.approvals.lock().unwrap();
                approval_id
                    .as_ref()
                    .and_then(|id| approvals.get(id))
                    .is_some_and(|record| {
                        // Phase 2 (Q5): reference triple + unified
                        // digest, never the binding's wire field.
                        // The digest is recomputed from the exact
                        // args about to be dispatched.
                        record.status == ApprovalStatus::Approved
                            && record.consumed
                            && record
                                .binding
                                .as_ref()
                                .is_some_and(|b| binding
                                    .as_ref()
                                    .is_some_and(|given| crate::loop_engine::binding_ref_matches(b, given)))
                            && record.operation_digest.as_deref()
                                == Some(digest.as_str())
                    })
            };
            if !valid {
                return ToolOutcome::failed(ErrorCode::InvalidArguments);
            }
            // P0-C: the bound Effect gates dispatch too. A
            // terminal Effect means this write already happened:
            // replay its outcome, never dispatch twice. An
            // `unknown` or `reconciling` Effect means the outcome
            // is unsettled: report unknown, never dispatch twice.
            // A `started` Effect means a dispatch is already in
            // flight: refuse. Otherwise drive `authorized ->
            // started` now; the outcome transition happens in
            // record_loop_effect after dispatch.
            let digest = crate::loop_engine::args_digest(&tool, &args);
            if let Some(approval_id) = &approval_id {
                if let Some(effect) = effect_for_approval(self, approval_id, Some(&digest)) {
                    match effect.status.as_str() {
                        "succeeded" => {
                            return ToolOutcome::success(
                                "replayed from existing effect".to_string(),
                            );
                        }
                        "failed" => {
                            return ToolOutcome::failed(ErrorCode::ToolFailed);
                        }
                        "reconciled" => {
                            return match effect
                                .reconciliation
                                .as_ref()
                                .map(|r| r.result.as_str())
                            {
                                Some("completed") => ToolOutcome::success(
                                    "replayed from reconciled effect".to_string(),
                                ),
                                Some("failed") => {
                                    ToolOutcome::failed(ErrorCode::ToolFailed)
                                }
                                _ => ToolOutcome::unknown(),
                            };
                        }
                        "unknown" | "reconciling" => return ToolOutcome::unknown(),
                        "started" => {
                            return ToolOutcome::failed(ErrorCode::InvalidArguments);
                        }
                        "authorized" => {
                            let _ = transition_effect(
                                self,
                                &effect.effect_id,
                                "started",
                                None,
                                None,
                            );
                        }
                        "planned" => {
                            let _ = transition_effect_chain(
                                self,
                                &effect.effect_id,
                                &["authorized", "started"],
                            );
                        }
                        _ => {
                            return ToolOutcome::failed(ErrorCode::InvalidArguments);
                        }
                    }
                }
            }
            // Defensive idempotency check for a *different*
            // Effect with the same key in this execution (the
            // bound Effect itself is handled above).
            if let (Some(binding), Some(approval_id)) = (&binding, &approval_id) {
                let triple = match tool.as_str() {
                    "fs.write" => Some((
                        "fs",
                        "write",
                        args.get("path").cloned().unwrap_or_default(),
                    )),
                    // E2-C unification: same contract triple as
                    // plan_loop_effect / record_loop_effect.
                    "reminders.set_completed" => Some((
                        "device",
                        "reminders.set_completed",
                        args.get("id").cloned().unwrap_or_default(),
                    )),
                    // P3-C: worker.run has no planned Effect
                    // (digest-only approval); the run's own
                    // idempotency key + the approval single-use
                    // + execution_has_running_worker are the
                    // dedup gates. Skipping the check is not a
                    // hole: a replayed approval cannot create a
                    // second run (UNIQUE index on approval_id).
                    "worker.run" => None,
                    _ => return ToolOutcome::failed(ErrorCode::InvalidArguments),
                };
                if let Some((capability, operation, scope)) = triple {
                let bound_id = effect_for_approval(self, approval_id, Some(&digest))
                    .map(|e| e.effect_id);
                match check_idempotency(
                    self,
                    execution_for_loop(self, &binding.loop_id).as_deref(),
                    capability,
                    operation,
                    &scope,
                    Some(&digest),
                    bound_id.as_deref(),
                ) {
                    IdempotencyDecision::Proceed => {}
                    IdempotencyDecision::Blocked(_) => return ToolOutcome::unknown(),
                    // P0-D: broken migrated-domain store refuses
                    // the loop write rather than guessing.
                    IdempotencyDecision::Unavailable => return ToolOutcome::unknown(),
                    IdempotencyDecision::Replay(other) => {
                        return match other.status.as_str() {
                            "succeeded" => ToolOutcome::success(
                                "replayed from existing effect".to_string(),
                            ),
                            "failed" => ToolOutcome::failed(ErrorCode::ToolFailed),
                            "reconciled" => match other
                                .reconciliation
                                .as_ref()
                                .map(|r| r.result.as_str())
                            {
                                Some("completed") => ToolOutcome::success(
                                    "replayed from reconciled effect".to_string(),
                                ),
                                Some("failed") => {
                                    ToolOutcome::failed(ErrorCode::ToolFailed)
                                }
                                _ => ToolOutcome::unknown(),
                            },
                            _ => ToolOutcome::unknown(),
                        };
                    }
                }
                }
            }
        }
        if tool == "reminders.list" {
            let device_backend = Arc::clone(&self.device_backend);
            return match tokio::task::spawn_blocking(move || device_backend.list()).await {
                Ok(Ok(reminders)) => ToolOutcome::success(
                    serde_json::to_string(
                        &reminders
                            .iter()
                            .map(|reminder| {
                                serde_json::json!({
                                    "id": reminder.id.clone(),
                                    "title": reminder.title.clone(),
                                    "completed": reminder.completed,
                                })
                            })
                            .collect::<Vec<_>>(),
                    )
                    .unwrap_or_else(|_| "[]".to_string()),
                ),
                _ => ToolOutcome {
                    status: crate::loop_engine::CallStatus::Failed,
                    error: Some(ErrorCode::ToolFailed),
                    body: "reminders list failed".to_string(),
                },
            };
        }
        if tool == "reminders.set_completed" {
            let Some(id) = args.get("id").cloned() else {
                return ToolOutcome::failed(ErrorCode::InvalidArguments);
            };
            let Some(completed) = args.get("completed").and_then(|value| value.parse::<bool>().ok()) else {
                return ToolOutcome::failed(ErrorCode::InvalidArguments);
            };
            if self.device_reminder_pin.as_ref().is_some_and(|pin| pin != &id) {
                return ToolOutcome {
                    status: crate::loop_engine::CallStatus::Failed,
                    error: Some(ErrorCode::ToolFailed),
                    body: "reminder is outside the configured allowlist".to_string(),
                };
            }
            let device_backend = Arc::clone(&self.device_backend);
            // Every arm below is post-dispatch: the backend was
            // invoked and reported a terminal outcome, so each one
            // mirrors into an Effect (including Unknown and
            // AwaitingAuthorization, which are terminal reports,
            // not refusals to attempt).
            // E2-C §4.2: one Device budget only — the loop path
            // used 8s while the direct route used
            // DEVICE_TIMEOUT_SECS (10s); both now use the
            // constant, so a slow backend reports the same
            // outcome on either path.
            let outcome = match tokio::task::spawn_blocking(move || {
                execute_set(
                    &device_backend,
                    &id,
                    completed,
                    Duration::from_secs(DEVICE_TIMEOUT_SECS),
                )
            })
            .await
            {
                Ok(ExecuteOutcome::Completed(reminder)) => ToolOutcome::success(
                    serde_json::to_string(&serde_json::json!({
                        "id": reminder.id,
                        "title": reminder.title,
                        "completed": reminder.completed,
                    }))
                    .unwrap_or_else(|_| "{}".to_string()),
                ),
                Ok(ExecuteOutcome::Unknown) => ToolOutcome {
                    status: crate::loop_engine::CallStatus::Unknown,
                    error: Some(ErrorCode::Unconfirmed),
                    body: "reminder set result unknown; query the reminder to observe its state".to_string(),
                },
                Ok(ExecuteOutcome::AwaitingAuthorization) => ToolOutcome {
                    status: crate::loop_engine::CallStatus::Failed,
                    error: Some(ErrorCode::ToolFailed),
                    body: "reminders authorization is not granted; authorize it in Devices first".to_string(),
                },
                Ok(ExecuteOutcome::Failed(error)) => ToolOutcome {
                    status: crate::loop_engine::CallStatus::Failed,
                    error: Some(ErrorCode::ToolFailed),
                    body: format!("reminder operation failed: {}", error.kind.as_str()),
                },
                Err(_) => ToolOutcome::unknown(),
            };
            self.record_loop_effect(&tool, &args, &approval_id, &binding, &outcome);
            return outcome;
        }
        // P2: read-only mail tools. They mirror reminders.list, not
        // fs.read: the source is AppState.mail_source (the same
        // MailSource the /api/email/* routes use, never the mock
        // connector list), and the call runs on a blocking thread
        // because AppleScript is synchronous. Reads produce no
        // Effect and need no approval (registered Some(false)).
        // Deliberately not added to dispatch_agent_tool: like
        // reminders.*, these are loop-only tools, and the file
        // fallthrough below indexes args["path"], which mail args
        // do not carry.
        if tool == "email.threads" {
            let limit = args
                .get("limit")
                .and_then(|v| v.parse::<usize>().ok())
                .unwrap_or(50);
            let offset = args
                .get("offset")
                .and_then(|v| v.parse::<usize>().ok())
                .unwrap_or(0);
            let source = Arc::clone(&self.mail_source);
            return match tokio::task::spawn_blocking(move || source.threads(limit, offset))
                .await
            {
                Ok(Ok(threads)) => {
                    let mut out = String::new();
                    for t in &threads {
                        out.push_str(&format!(
                            "thread: {} | subject: {} | messages: {} | snippet: {}\n",
                            t.thread_id,
                            t.subject,
                            t.message_ids.join(", "),
                            t.snippet,
                        ));
                    }
                    if out.is_empty() {
                        out.push_str("（收件箱暂无线程。）\n");
                    }
                    ToolOutcome::success(email_rendered(out))
                }
                Ok(Err(err)) => ToolOutcome {
                    status: crate::loop_engine::CallStatus::Failed,
                    error: Some(ErrorCode::ToolFailed),
                    body: email_error_text(err),
                },
                Err(_) => ToolOutcome::unknown(),
            };
        }
        // MCL-1: read-only iMessage thread listing. The
        // email.threads arm is the model: the source is
        // AppState.imessage_source (the same source the
        // /api/imessage/* routes use), the call runs on a
        // blocking thread because AppleScript is
        // synchronous. Reads produce no Effect and need no
        // approval (registered Some(false)). The render
        // carries the thread's native id + service +
        // participant count / hash as the citation anchor;
        // there is no message content to render (message
        // history is not readable). Deliberately not added
        // to dispatch_agent_tool, like the mail tools.
        if tool == "imessage.threads" {
            let limit = args
                .get("limit")
                .and_then(|v| v.parse::<usize>().ok())
                .unwrap_or(50);
            let offset = args
                .get("offset")
                .and_then(|v| v.parse::<usize>().ok())
                .unwrap_or(0);
            let source = Arc::clone(&self.imessage_source);
            return match tokio::task::spawn_blocking(move || source.threads(limit, offset))
                .await
            {
                Ok(Ok(threads)) => {
                    let mut out = String::new();
                    for t in &threads {
                        out.push_str(&format!(
                            "thread: {} | service: {} | participants: {} | group: {} | participants_hash: {}\n",
                            t.native_id,
                            t.service,
                            t.participant_count,
                            t.is_group,
                            t.participant_hash,
                        ));
                    }
                    if out.is_empty() {
                        out.push_str("（信息暂无会话。）\n");
                    }
                    // `email_rendered` is the shared 4096-char
                    // truncation helper (the notice is generic);
                    // no mail-specific text is rendered here.
                    ToolOutcome::success(email_rendered(out))
                }
                Ok(Err(err)) => ToolOutcome {
                    status: crate::loop_engine::CallStatus::Failed,
                    error: Some(ErrorCode::ToolFailed),
                    body: imessage_error_text(err),
                },
                Err(_) => ToolOutcome::unknown(),
            };
        }
        // MCL-2: read-only contacts search. Unlike the
        // imessage.threads arm, this reads the SQLite
        // table (not the live source): the search is a
        // fact-table query, so it works off a synced
        // snapshot and never touches Contacts.app. Reads
        // produce no Effect and need no approval
        // (registered Some(false)). The render carries
        // contact_id + display_name + organization +
        // phones + emails (plaintext per Q-MCL-11) plus
        // the has_address / has_birthday flags; address
        // and birthday VALUES are never rendered (they
        // are never stored). Deliberately not added to
        // dispatch_agent_tool, like the mail tools.
        if tool == "contacts.search" {
            let query = args.get("q").cloned().unwrap_or_default();
            let limit = args
                .get("limit")
                .and_then(|v| v.parse::<usize>().ok())
                .unwrap_or(50);
            let offset = args
                .get("offset")
                .and_then(|v| v.parse::<usize>().ok())
                .unwrap_or(0);
            let Some(sqlite) = &self.sqlite else {
                return ToolOutcome {
                    status: crate::loop_engine::CallStatus::Failed,
                    error: Some(ErrorCode::ToolFailed),
                    body: "contacts search unavailable: SQLite is not configured".to_string(),
                };
            };
            let conn = sqlite.lock().expect("sqlite lock");
            return match crate::contacts_sync::search_contacts(
                &conn,
                crate::contacts_sync::CONTACTS_SOURCE_ID,
                &query,
                limit,
                offset,
            ) {
                Ok(rows) => {
                    let mut out = String::new();
                    for row in &rows {
                        out.push_str(&format!(
                            "contact: {} | name: {} | organization: {} | phones: {} | emails: {} | has_address: {} | has_birthday: {}\n",
                            row.contact_id,
                            row.display_name,
                            row.organization,
                            row.phones.join(", "),
                            row.emails.join(", "),
                            row.addresses_hash.is_some(),
                            row.birthday_hash.is_some(),
                        ));
                    }
                    if out.is_empty() {
                        out.push_str("（通讯录暂无匹配联系人。）\n");
                    }
                    ToolOutcome::success(email_rendered(out))
                }
                Err(detail) => ToolOutcome {
                    status: crate::loop_engine::CallStatus::Failed,
                    error: Some(ErrorCode::ToolFailed),
                    body: detail,
                },
            };
        }
        // MCL-3: the latest recorded sample, read from
        // SQLite (the contacts.search arm is the model).
        // Deliberately NOT a live fix: a loop call must
        // never trigger Core Location (Q-MCL-18, manual
        // trigger only), and the render carries the grid
        // hash — never raw coordinates (Q-MCL-17: exact
        // values are shown only locally in the packaged
        // app, never exported; the model is an export).
        // Reads produce no Effect and need no approval
        // (registered Some(false)). Deliberately not
        // added to dispatch_agent_tool, like the mail
        // tools.
        if tool == "location.current" {
            let Some(sqlite) = &self.sqlite else {
                return ToolOutcome {
                    status: crate::loop_engine::CallStatus::Failed,
                    error: Some(ErrorCode::ToolFailed),
                    body: "location current unavailable: SQLite is not configured".to_string(),
                };
            };
            let conn = sqlite.lock().expect("sqlite lock");
            return match crate::location_record::latest_device_location(
                &conn,
                crate::location_record::LOCATION_SOURCE_ID,
            ) {
                Ok(Some(row)) => {
                    let grid_hash = crate::location_source::grid_hash_for(
                        row.latitude,
                        row.longitude,
                    );
                    let out = format!(
                        "sample: {} | grid_hash: {} | locality_hash: {} | accuracy_meters: {} | recorded_ms: {}\n",
                        row.sample_id,
                        grid_hash,
                        row.locality_hash,
                        row.accuracy_meters,
                        row.recorded_ms,
                    );
                    ToolOutcome::success(email_rendered(out))
                }
                Ok(None) => {
                    ToolOutcome::success(email_rendered("（尚未记录当前位置。）\n".to_string()))
                }
                Err(detail) => ToolOutcome {
                    status: crate::loop_engine::CallStatus::Failed,
                    error: Some(ErrorCode::ToolFailed),
                    body: detail,
                },
            };
        }
        if tool == "email.message" {
            let Some(id) = args.get("id").cloned() else {
                return ToolOutcome::failed(ErrorCode::InvalidArguments);
            };
            let source = Arc::clone(&self.mail_source);
            return match tokio::task::spawn_blocking(move || source.message(&id)).await {
                Ok(Ok(message)) => {
                    // MessageView carries no thread id; derive it
                    // with the same functions the routes use, so the
                    // citation anchor matches the thread listing.
                    let thread_id = crate::mail_source::thread_id_for(
                        &crate::mail_source::normalize_subject(&message.subject),
                    );
                    let attachments = if message.attachments.is_empty() {
                        "none".to_string()
                    } else {
                        message
                            .attachments
                            .iter()
                            .map(|a| format!("{} ({})", a.name, a.index))
                            .collect::<Vec<_>>()
                            .join(", ")
                    };
                    let out = format!(
                        "message: {}\nthread: {}\nsubject: {}\nfrom: {}\nto: {}\ndate: {}\nattachments: {}\nbody:\n{}",
                        message.message_id,
                        thread_id,
                        message.subject,
                        message.from,
                        message.to.join(", "),
                        message.date,
                        attachments,
                        message.body_text,
                    );
                    ToolOutcome::success(email_rendered(out))
                }
                Ok(Err(err)) => ToolOutcome {
                    status: crate::loop_engine::CallStatus::Failed,
                    error: Some(ErrorCode::ToolFailed),
                    body: email_error_text(err),
                },
                Err(_) => ToolOutcome::unknown(),
            };
        }
        // P3-A: read-only code search. Deliberately not added
        // to dispatch_agent_tool: like the mail tools, this is
        // a loop-only tool and the file fallthrough below
        // indexes args["path"], which code.search args do not
        // carry. Zero Effect; results go only to the model
        // context — the query and the hits are never logged.
        if tool == "code.search" {
            let query = args.get("query").cloned().unwrap_or_default();
            let worktree_id = args
                .get("worktree_id")
                .filter(|id| !id.is_empty())
                .map(String::as_str);
            let path = args.get("path").cloned().unwrap_or_default();
            let max_results = args
                .get("max_results")
                .and_then(|v| v.parse::<usize>().ok())
                .unwrap_or(crate::code_search::CODE_SEARCH_MAX_RESULTS);
            if query.trim().is_empty() {
                return ToolOutcome::failed(ErrorCode::InvalidArguments);
            }
            let root = match resolve_code_search_root(self, worktree_id, binding.as_ref()) {
                Ok(root) => root,
                Err(_) => return ToolOutcome::failed(ErrorCode::InvalidArguments),
            };
            let outcome = tokio::task::spawn_blocking(move || {
                crate::code_search::search_code(&root, &query, &path, max_results)
            })
            .await;
            return match outcome {
                Ok(Ok(found)) => ToolOutcome::success(
                    serde_json::to_string(&found).unwrap_or_else(|_| {
                        "{\"results\":[],\"truncated\":false}".to_string()
                    }),
                ),
                Ok(Err(_)) => ToolOutcome::failed(ErrorCode::InvalidArguments),
                Err(_) => ToolOutcome::unknown(),
            };
        }
        if tool == "git.read" {
            // P3-C (§6): read-only git status/diff. No Effect,
            // no approval. The root resolves like code.search
            // (explicit worktree wins, else the loop's binding,
            // else files_root); a root that is not a git
            // worktree fails the command (ToolFailed), never
            // invents output. Synchronous, 10s budget, 4096 B
            // truncation with a flag.
            let operation = args.get("operation").cloned().unwrap_or_default();
            let root = match resolve_code_search_root(
                self,
                args.get("worktree_id")
                    .filter(|id| !id.is_empty())
                    .map(String::as_str),
                binding.as_ref(),
            ) {
                Ok(root) => root,
                Err(_) => return ToolOutcome::failed(ErrorCode::InvalidArguments),
            };
            let command = if operation == "diff" {
                "git-diff"
            } else {
                "git-status"
            };
            let binary = match worker_binary_for_command(self, command) {
                Ok(path) => path,
                Err(_) => return ToolOutcome::failed(ErrorCode::ToolFailed),
            };
            let params = match args.get("path") {
                Some(p) if !p.is_empty() => Some(serde_json::json!({ "path": p })),
                _ => None,
            };
            let resolved = match crate::worker::resolve_command(
                command,
                params.as_ref(),
                &binary,
                &root,
                Some(10_000),
                None,
            ) {
                Ok(resolved) => resolved,
                Err(_) => return ToolOutcome::failed(ErrorCode::InvalidArguments),
            };
            let state = self.clone();
            let argv = resolved.argv.clone();
            let output = tokio::task::spawn_blocking(move || {
                crate::worker::run_command_sync(
                    &state,
                    &argv,
                    &root,
                    &binary,
                    std::time::Duration::from_millis(10_000),
                )
            })
            .await;
            let output = match output {
                Ok(output) => output,
                Err(_) => return ToolOutcome::unknown(),
            };
            if output.timed_out {
                return ToolOutcome::unknown();
            }
            if output.exit_code != Some(0) {
                // Not a git worktree, or git failed: the tool
                // fails, never invents output.
                return ToolOutcome::failed(ErrorCode::ToolFailed);
            }
            let mut output_text = output.stdout.clone();
            let mut truncated = false;
            if output_text.len() > 4096 {
                let mut end = 4096;
                while !output_text.is_char_boundary(end) {
                    end -= 1;
                }
                output_text.truncate(end);
                truncated = true;
            }
            return ToolOutcome::success(
                serde_json::to_string(&serde_json::json!({
                    "command": command,
                    "output": output_text,
                    "truncated": truncated,
                    "exit_code": 0,
                }))
                .unwrap_or_default(),
            );
        }
        if tool == "worker.run" {
            // P3-C (§6): enqueue-only. The approval was already
            // enforced by the gate above (loop-bound approvals
            // were consumed by the loop; the run row's UNIQUE
            // index on approval_id makes the enqueue single-use).
            // The run completes asynchronously; the Effect is
            // recorded by the driver at completion, never here.
            let dto = WorkerRunCreateDto {
                worktree_id: args.get("worktree_id").cloned().unwrap_or_default(),
                command: args.get("command").cloned().unwrap_or_default(),
                params: Some(worker_run_params_from_args(&args)),
                timeout_ms: args.get("timeout_ms").and_then(|s| s.parse::<u64>().ok()),
                execution_id: binding
                    .as_ref()
                    .and_then(|b| execution_for_loop(self, &b.loop_id)),
                approval_id: approval_id.clone(),
                // E2-D batch 2: loop runs are immediate and
                // unprioritized — the loop has no deferred
                // start or priority vocabulary (no new loop
                // tool, plan §2.2).
                start_at_ms: None,
                priority: None,
                // ORC-5: loop runs are never part of a
                // swarm — only the swarm drive sets this.
                swarm_id: None,
            };
            return match create_worker_run_internal(self, dto).await {
                Ok(run) => ToolOutcome::success(
                    serde_json::to_string(&serde_json::json!({
                        "run_id": run.run_id,
                        "status": "queued",
                        "execution_id": run.execution_id,
                    }))
                    .unwrap_or_default(),
                ),
                Err(err) => match err.status {
                    StatusCode::BAD_REQUEST => {
                        ToolOutcome::failed(ErrorCode::InvalidArguments)
                    }
                    StatusCode::NOT_FOUND
                    | StatusCode::CONFLICT
                    | StatusCode::SERVICE_UNAVAILABLE => {
                        ToolOutcome::failed(ErrorCode::ToolFailed)
                    }
                    _ => ToolOutcome::unknown(),
                },
            };
        }
        if tool == "worker.wait" {
            // E2-D (§6): poll-only wait for a run. No Effect,
            // no overwrite, no dispatch: the arm only reads the
            // run row (the same read path as `worker_run_get`)
            // until the run reaches a terminal status or the
            // budget runs out. Terminal returns the run's
            // terminal status + effect_id (null for read runs,
            // which record no Effect); budget-exhausted returns
            // "still running" + the run's current progress_json
            // (null before the driver's first 5 s write). The
            // loop-tool timeout (10 s) bounds the wait from
            // outside; the default budget is that same 10 s, so
            // a default wait can be cut off by the engine's
            // tool timeout at the boundary — the loop then sees
            // a timed-out tool call and may wait again next
            // round. Unknown run_id maps to ToolFailed: loop
            // tools carry no HTTP status, so the plan's "404"
            // is the HTTP-route analog (the same mapping the
            // worker.run arm uses for NOT_FOUND).
            let run_id = args.get("run_id").cloned().unwrap_or_default();
            let budget_ms = args
                .get("timeout_ms")
                .and_then(|s| s.parse::<u64>().ok())
                .unwrap_or(WORKER_WAIT_DEFAULT_TIMEOUT_MS);
            let deadline = std::time::Instant::now() + Duration::from_millis(budget_ms);
            loop {
                let row = {
                    let Some(sqlite) = &self.sqlite else {
                        return ToolOutcome::unknown();
                    };
                    if self.sqlite_is_broken() {
                        return ToolOutcome::unknown();
                    }
                    let conn = sqlite.lock().expect("sqlite lock");
                    match sqlite_store::get_worker_run(&conn, &run_id) {
                        Ok(row) => row,
                        Err(_) => return ToolOutcome::unknown(),
                    }
                };
                let Some(row) = row else {
                    return ToolOutcome::failed(ErrorCode::ToolFailed);
                };
                if crate::worker::is_terminal_run_status(&row.status) {
                    return ToolOutcome::success(
                        serde_json::to_string(&serde_json::json!({
                            "effect_id": row.effect_id,
                            "run_id": row.run_id,
                            "status": row.status,
                        }))
                        .unwrap_or_default(),
                    );
                }
                if std::time::Instant::now() >= deadline {
                    let progress: serde_json::Value = row
                        .progress_json
                        .as_deref()
                        .and_then(|text| serde_json::from_str(text).ok())
                        .unwrap_or(serde_json::Value::Null);
                    return ToolOutcome::success(
                        serde_json::to_string(&serde_json::json!({
                            "progress": progress,
                            "run_id": row.run_id,
                            "status": "running",
                        }))
                        .unwrap_or_default(),
                    );
                }
                let remaining = deadline.saturating_duration_since(std::time::Instant::now());
                tokio::time::sleep(remaining.min(WORKER_WAIT_POLL_INTERVAL)).await;
            }
        }
        if let Some(backend) = backend {
            // P3-B (§10-8a): the SAME three-way stale check as
            // the apply command, for a tool backend that
            // executes fs.write. The production backend is
            // None (the fallthrough below dispatches), but a
            // custom backend must not bypass the check either.
            if tool == "fs.write" {
                if let Some(outcome) = check_loop_patch_write(self, &approval_id, &|outcome| {
                    self.record_loop_effect(&tool, &args, &approval_id, &binding, outcome)
                }) {
                    return outcome;
                }
            }
            let outcome = backend.execute(tool.clone(), args.clone()).await;
            if tool == "fs.write" {
                self.record_loop_effect(&tool, &args, &approval_id, &binding, &outcome);
            }
            return outcome;
        }
        // AO4-J9: loop-only read of one memory row by id —
        // the on-demand half of "index first, full text on
        // demand". The id comes from the notes index lines
        // ([memory-N layer 索引] ...) the loop sees in its
        // memory prefix. Read-only: no Effect, no approval.
        // A tombstoned row answers as unknown (a deleted
        // memory stays deleted; the loop is not an audit
        // reader), and an unconfigured SQLite answers as
        // unconfigured, never as an empty success. The arm
        // sits BEFORE the file fallthrough below (like
        // fs.read): the fallthrough indexes args["path"],
        // which memory.read args do not carry.
        if tool == "memory.read" {
            let Some(memory_id) = args.get("memory_id").cloned() else {
                return ToolOutcome::failed(ErrorCode::InvalidArguments);
            };
            if memory_id.is_empty() {
                return ToolOutcome::failed(ErrorCode::InvalidArguments);
            }
            let Some(sqlite) = &self.sqlite else {
                return ToolOutcome {
                    status: crate::loop_engine::CallStatus::Failed,
                    error: Some(ErrorCode::ToolFailed),
                    body: "memory not configured".to_string(),
                };
            };
            let row = {
                let conn = sqlite.lock().expect("sqlite lock");
                match crate::memory_store::get_memory(&conn, &memory_id) {
                    Ok(row) => row,
                    Err(_) => {
                        return ToolOutcome {
                            status: crate::loop_engine::CallStatus::Failed,
                            error: Some(ErrorCode::ToolFailed),
                            body: "memory read failed".to_string(),
                        };
                    }
                }
            };
            let Some(row) = row.filter(|row| !row.deleted) else {
                return ToolOutcome {
                    status: crate::loop_engine::CallStatus::Failed,
                    error: Some(ErrorCode::ToolFailed),
                    body: "memory not found".to_string(),
                };
            };
            // The saver caps nothing, so one row could eat
            // the round's budget whole: truncate like
            // email.message does, and name the full length
            // so the model knows there is more. The note
            // goes BEFORE the head, not after it: the wire
            // body is capped at 4096 bytes
            // (ToolMessage::from_outcome), so a trailing
            // note is cut off for CJK-heavy rows while a
            // leading note always reaches the model
            // (J7J9-J8).
            const MEMORY_READ_CHARS: usize = 4000;
            let total = row.content.chars().count();
            if total > MEMORY_READ_CHARS {
                let head: String = row.content.chars().take(MEMORY_READ_CHARS).collect();
                return ToolOutcome::success(format!(
                    "[{} {}] （全文共 {} 字，已截断）\n{}",
                    row.memory_id, row.layer, total, head
                ));
            }
            return ToolOutcome::success(format!(
                "[{} {}] {}",
                row.memory_id, row.layer, row.content
            ));
        }
        // R1/R3: loop-only cross-source hybrid search
        // — the read half of the unified index. The
        // query comes from the loop's normalized args
        // (q / limit / offset); the search itself is
        // the same RRF fusion (FTS + vector, k=60, x
        // time decay) as GET /api/search. Read-only:
        // no Effect, no approval. An unconfigured
        // SQLite answers as unconfigured, never as an
        // empty success. The arm sits BEFORE the file
        // fallthrough below (like memory.read): the
        // fallthrough indexes args["path"], which
        // context.search args do not carry.
        if tool == "context.search" {
            let Some(query) = args.get("q").cloned() else {
                return ToolOutcome::failed(ErrorCode::InvalidArguments);
            };
            if query.trim().is_empty() {
                return ToolOutcome::failed(ErrorCode::InvalidArguments);
            }
            let limit: i64 = args
                .get("limit")
                .and_then(|value| value.parse::<i64>().ok())
                .unwrap_or(10);
            let offset: i64 = args
                .get("offset")
                .and_then(|value| value.parse::<i64>().ok())
                .unwrap_or(0);
            let Some(sqlite) = &self.sqlite else {
                return ToolOutcome {
                    status: crate::loop_engine::CallStatus::Failed,
                    error: Some(ErrorCode::ToolFailed),
                    body: "search not configured".to_string(),
                };
            };
            // R3: the query embedding is computed
            // outside the SQLite lock (candle, ~13ms
            // warm); no loaded model degrades to
            // FTS-only, and a failed embedding logs
            // and degrades the same way.
            let query_embedding = self
                .embedder
                .lock()
                .expect("embedder lock")
                .as_ref()
                .map(|embedder| embedder.embed_one(&query));
            let query_embedding = match query_embedding {
                Some(Ok(vector)) => Some(vector),
                Some(Err(detail)) => {
                    eprintln!("warning: query embedding failed ({detail}); falling back to FTS-only");
                    None
                }
                None => None,
            };
            let hits = {
                let conn = sqlite.lock().expect("sqlite lock");
                crate::sqlite_store::search_chunks_hybrid(
                    &conn,
                    &query,
                    None,
                    None,
                    None,
                    limit,
                    offset,
                    crate::sqlite_store::now_ms() as i64,
                    crate::sqlite_store::SearchMode::Hybrid,
                    query_embedding.as_deref(),
                )
            };
            let hits = match hits {
                Ok(hits) => hits,
                Err(_) => {
                    return ToolOutcome {
                        status: crate::loop_engine::CallStatus::Failed,
                        error: Some(ErrorCode::ToolFailed),
                        body: "search failed".to_string(),
                    };
                }
            };
            let results: Vec<serde_json::Value> = hits
                .iter()
                .map(|hit| {
                    serde_json::json!({
                        "chunk_id": hit.chunk_id,
                        "source_type": hit.source_type,
                        "source_id": hit.source_id,
                        "native_id": hit.native_id,
                        "title": hit.title,
                        "snippet": hit.snippet,
                        "score": hit.score,
                        "deep_link": hit.deep_link,
                    })
                })
                .collect();
            return ToolOutcome::success(
                serde_json::to_string(&serde_json::json!({
                    "query": query,
                    "results": results,
                }))
                .unwrap_or_default(),
            );
        }
        // R4-F2 (Q-R4F-01/02): loop-only read of one text
        // file under the resolved root — explicit
        // worktree_id wins, else the loop's binding, else
        // files_root (the same root code.search uses).
        // Read-only: no Effect, no approval. The arm sits
        // AFTER the backend seam above (R4F-J1): a custom
        // backend owns fs.read in tests, and production
        // runs with backend None. The dispatch_agent_tool
        // fs.read arm is untouched: the HTTP agent-tools
        // route keeps its files_root-only read.
        if tool == "fs.read" {
            let path = args.get("path").cloned().unwrap_or_default();
            if path.is_empty() {
                return ToolOutcome::failed(ErrorCode::InvalidArguments);
            }
            let root = match resolve_code_search_root(
                self,
                args.get("worktree_id")
                    .filter(|id| !id.is_empty())
                    .map(String::as_str),
                binding.as_ref(),
            ) {
                Ok(root) => root,
                Err(_) => return ToolOutcome::failed(ErrorCode::InvalidArguments),
            };
            let outcome =
                tokio::task::spawn_blocking(move || read_loop_file(&root, &path)).await;
            return match outcome {
                Ok(Ok(text)) => ToolOutcome::success(text),
                Ok(Err(code)) => ToolOutcome::failed(code),
                Err(_) => ToolOutcome::unknown(),
            };
        }
        // 真实文件分派继续限制单根；拒绝路径中的符号链接，不能用链接绕开参数校验。
        let mut checked = self.files_root.clone();
        for component in Path::new(&args["path"]).components() {
            checked.push(component);
            if std::fs::symlink_metadata(&checked).is_ok_and(|m| m.file_type().is_symlink()) {
                return ToolOutcome::failed(ErrorCode::InvalidArguments);
            }
        }
        let state = self.clone();
        let write_target =
            (tool == "fs.write").then(|| (args["path"].clone(), args["text"].clone()));
        // Post-dispatch Effect context for fs.write, cloned before
        // args/approval_id move into the blocking task. Reads never
        // produce an Effect, so the context exists only for writes.
        // E2-A §2.3: the single record path is record_loop_effect
        // (the old inline dispatch closure is deleted — A12 locks
        // the identical output). The digest, scope, approval and
        // binding all come from these clones, exactly as the
        // closure computed them from the same args.
        let effect_args = (tool == "fs.write").then(|| args.clone());
        let effect_approval = approval_id.clone();
        let effect_binding = binding.clone();
        let record_fs_effect = |outcome: &ToolOutcome| {
            if let Some(args) = &effect_args {
                // `effect_args` exists only for fs.write, so the
                // tool word is the literal, not the borrowed `tool`
                // (the spawn below moves it into the dispatch).
                self.record_loop_effect("fs.write", args, &effect_approval, &effect_binding, outcome);
            }
        };
        // P3-B (§10-8a): the loop entry calls the SAME
        // three-way stale check as the apply command, before
        // the fs.write dispatch. A drifted proposal fails
        // here (patch_stale), the PatchFile goes stale in the
        // same tx, and the file is untouched.
        if tool == "fs.write" {
            if let Some(outcome) = check_loop_patch_write(self, &approval_id, &record_fs_effect) {
                return outcome;
            }
        }
        let response = tokio::task::spawn_blocking(move || {
            let write_path = write_target.as_ref().map(|(path, _)| state.files_root.join(path));
            let response = state.loop_fault.dispatch(write_path.as_deref(), || dispatch_agent_tool(
                &state,
                ToolCallDto {
                    tool,
                    args: args.into_iter().collect(),
                    tool_call_id: approval_id,
                },
            ));
            if response.status().is_success() {
                if let Some((path, text)) = write_target {
                    // 写入和重读都在同一阻塞任务内，等待预算才能覆盖两者。
                    if std::fs::read_to_string(state.files_root.join(path))
                        .ok()
                        .as_deref()
                        != Some(&text)
                    {
                        return Err(ToolOutcome::unknown());
                    }
                }
            }
            Ok(response)
        })
        .await;
        let response = match response {
            Ok(Ok(response)) => response,
            // The write was dispatched and its verification failed:
            // an attempted execution with an Unknown report.
            Ok(Err(outcome)) => {
                record_fs_effect(&outcome);
                return outcome;
            }
            // The blocking task itself failed to join: dispatch was
            // attempted, outcome unknown.
            Err(_) => {
                let outcome = ToolOutcome::unknown();
                record_fs_effect(&outcome);
                return outcome;
            }
        };
        if !response.status().is_success() {
            let outcome = ToolOutcome::failed(ErrorCode::ToolFailed);
            record_fs_effect(&outcome);
            return outcome;
        }
        let outcome = match axum::body::to_bytes(response.into_body(), usize::MAX).await {
            Ok(bytes) => {
                let value: serde_json::Value = serde_json::from_slice(&bytes).unwrap_or_default();
                let result = &value["result"];
                ToolOutcome::success(
                    result
                        .as_str()
                        .map(str::to_string)
                        .unwrap_or_else(|| result.to_string()),
                )
            }
            Err(_) => ToolOutcome::unknown(),
        };
        record_fs_effect(&outcome);
        outcome
    }

    /// Test seam: load task records from a JSONL file, so
    /// persistence tests can point at a temp path. Production
    /// state reads MOCK_TASKS_PATH in Default. A run that died
    /// with the process comes back interrupted, never running;
    /// its draft sidecar and approval survive, so resume can
    /// return it to the approval point.
    ///
    /// Fold first, then convert: the file holds history, one
    /// line per transition. Converting before folding would
    /// append an interrupted line for a stale running snapshot
    /// AFTER a later completed / rejected / cancelled line, and
    /// the next load would read that appended line as the latest
    /// state. Only the latest record per task may convert, and
    /// only converted records are appended.
    pub fn with_tasks_path(mut self, path: PathBuf) -> Self {
        let records = load_tasks(&path);
        let mut tasks = HashMap::new();
        for record in &records {
            tasks.insert(record.task_id.clone(), record.clone());
        }
        for record in tasks.values_mut() {
            if record.status == "running" {
                record.status = "interrupted".to_string();
                append_task(&path, record);
            }
        }
        self.next_task_id = Arc::new(Mutex::new(next_task_number(&records)));
        self.tasks = Arc::new(Mutex::new(tasks));
        self.tasks_path = Some(path);
        self
    }

    /// Test seam + production path for task drafts: load
    /// `<task_id>.md` sidecars so an interrupted task's draft
    /// survives a restart. Production reads MOCK_TASK_DRAFTS_PATH.
    pub fn with_task_drafts_dir(mut self, dir: PathBuf) -> Self {
        self.task_drafts =
            Arc::new(Mutex::new(crate::task_runner::load_draft_dir(&dir)));
        self.task_drafts_dir = Some(dir);
        self
    }

    /// Test seam + production path for execution records: load
    /// `executions.jsonl` so a restart keeps the phase-1 shell
    /// records and the counter resumes. Production reads
    /// MOCK_EXECUTIONS_PATH. Phase 1 performs no restart
    /// conversion: records keep the status they were created
    /// with (always "running" in phase 1); restart semantics
    /// are phase 4 work, not something this seam may invent.
    pub fn with_executions_path(mut self, path: PathBuf) -> Self {
        let records = load_executions(&path);
        let mut executions = HashMap::new();
        for record in &records {
            executions.insert(record.execution_id.clone(), record.clone());
        }
        self.next_execution_id = Arc::new(Mutex::new(next_execution_number(&records)));
        self.executions = Arc::new(Mutex::new(executions));
        self.executions_path = Some(path);
        self
    }

    /// Test seam + production path for effect records: load
    /// `effects.jsonl` so a restart keeps the phase-2 convergence
    /// records and the counter resumes. Production reads
    /// MOCK_EFFECTS_PATH. Phase 2 only appends: no read path
    /// switches to effects yet, and no status conversion happens
    /// on reload (state convergence is phase 4).
    pub fn with_effects_path(mut self, path: PathBuf) -> Self {
        let records = load_effects(&path);
        let mut effects = HashMap::new();
        for record in &records {
            effects.insert(record.effect_id.clone(), record.clone());
        }
        self.next_effect_id = Arc::new(Mutex::new(next_effect_number(&records)));
        self.effects = Arc::new(Mutex::new(effects));
        self.effects_path = Some(path);
        self
    }

    /// E2-C §4.5: the Evidence audit export path
    /// (evidence.jsonl). Unlike `with_effects_path` this loads
    /// nothing: Evidence lives only in SQLite and has no
    /// in-memory map to resume; the file is a derived audit
    /// copy, regenerated at every Evidence write point, and the
    /// export route reads SQLite directly. Production reads
    /// MOCK_EVIDENCE_PATH, and the packaged-app shell
    /// (`gateway_home.rs`) wires it (tails follow-up to
    /// E2-C) so the file is written in the packaged app
    /// too; no behaviour is lost either way, because the
    /// route never reads the file.
    pub fn with_evidence_path(mut self, path: PathBuf) -> Self {
        self.evidence_path = Some(path);
        self
    }

    /// P0-D D1/D2 seam: open the SQLite database at `path`
    /// (schema v1, WAL + FULL). The backend starts in shadow
    /// mode unless the database already has `import_done = 1`,
    /// in which case this is a restart: the maps are reloaded
    /// from SQLite (never from JSONL) and the counters take the
    /// max of the JSONL-loaded and SQLite values, and the
    /// backend is SQLite immediately. An open failure marks
    /// the state broken (fail-closed at the migrated-domain
    /// surface) instead of silently falling back to JSONL.
    /// Call `sqlite_import_and_switch` for the explicit D4 switch.
    pub fn with_sqlite_path(mut self, path: PathBuf) -> Self {
        match sqlite_store::open_db(&path) {
            Ok(mut conn) => {
                let done = sqlite_store::import_done(&conn).unwrap_or(false);
                let mut backend = StateBackend::Shadow;
                if done {
                    backend = StateBackend::Sqlite;
                    if let Ok(rows) = sqlite_store::list_executions(&conn) {
                        let mut map = HashMap::new();
                        for row in &rows {
                            map.insert(row.execution_id.clone(), row.clone());
                        }
                        self.executions = Arc::new(Mutex::new(map));
                    }
                    if let Ok(rows) = sqlite_store::list_effects(&conn) {
                        let mut map = HashMap::new();
                        for row in &rows {
                            map.insert(row.effect_id.clone(), row.clone());
                        }
                        self.effects = Arc::new(Mutex::new(map));
                    }
                    if let Ok(rows) = sqlite_store::list_approvals(&conn) {
                        let mut map = HashMap::new();
                        for row in &rows {
                            match parse_approval_status(&row.status) {
                                Some(status) => {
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
                                None => eprintln!(
                                    "warning: skipping SQLite approval record with unknown status {}",
                                    row.status
                                ),
                            }
                        }
                        self.approvals = Arc::new(Mutex::new(map));
                    }
                    if let Ok((next_exec, next_effect, next_appr)) =
                        sqlite_store::next_numbers(&conn)
                    {
                        let mut current = self.next_execution_id.lock().expect("execution id lock");
                        *current = (*current).max(next_exec);
                        drop(current);
                        let mut current = self.next_effect_id.lock().expect("effect id lock");
                        *current = (*current).max(next_effect);
                        drop(current);
                        let mut current = self.next_approval_id.lock().expect("approval id lock");
                        *current = (*current).max(next_appr);
                    }
                    if let Ok(next_goal) = sqlite_store::next_goal_number(&conn) {
                        let mut current = self.next_goal_id.lock().expect("goal id lock");
                        *current = (*current).max(next_goal);
                    }
                    if let Ok(next_mandate) = sqlite_store::next_mandate_number(&conn) {
                        let mut current = self.next_mandate_id.lock().expect("mandate id lock");
                        *current = (*current).max(next_mandate);
                    }
                    if let Ok(next_memory) = crate::memory_store::next_memory_number(&conn) {
                        let mut current = self.next_memory_id.lock().expect("memory id lock");
                        *current = (*current).max(next_memory);
                    }
                    // D1-2 (Q-D1-21): one-time Policy import
                    // (v1 from the JSONL-loaded document when
                    // the table is empty) + reload from the
                    // versions table — the table, not the
                    // JSONL file, is the fact source after v6.
                    // The document is built from the maps
                    // before any SQLite write (map locks
                    // first); `conn` is a plain local here,
                    // not a locked guard.
                    let document = current_policy_document(&self);
                    if let Err(detail) =
                        import_policy_version_once(&self, &mut conn, &document)
                    {
                        eprintln!("warning: D1-2 policy import failed: {detail}");
                    }
                    let policy_versions =
                        sqlite_store::list_policy_versions(&conn).unwrap_or_default();
                    apply_policy_versions(&self, &policy_versions);
                    // D1-4 (Q-D1-41): seed the Source
                    // Registry from existing state (the
                    // v8 one-time import) and rebuild the
                    // read cache. First-write-wins, so a
                    // restart is a no-op for existing rows.
                    let seed_inputs = snapshot_seed_inputs(&self);
                    seed_sources_from(&self, &mut conn, &seed_inputs);
                }
                self.sqlite = Some(Arc::new(Mutex::new(conn)));
                self.sqlite_path = Some(path);
                self.sqlite_backend = Arc::new(Mutex::new(backend));
                // P0-E: a restart straight into SQLite mode
                // (import_done already set) scans now; a fresh
                // database in shadow mode scans after the
                // import-and-switch below makes it SQLite.
                if backend == StateBackend::Sqlite {
                    self.run_recovery_scan();
                }
            }
            Err(detail) => {
                eprintln!("warning: P0-D SQLite open failed ({detail}); migrated-domain surface is fail-closed, no JSONL fallback");
                *self.sqlite_broken.lock().expect("sqlite broken lock") = true;
                self.sqlite_backend = Arc::new(Mutex::new(StateBackend::Sqlite));
            }
        }
        self
    }

}
