//! server::state_drive — split from server.rs in R0
//! (zero behavior change; pure file move).

use super::*;

impl AppState {
    /// Current SQLite backend name: "jsonl" | "shadow" | "sqlite".
    pub fn sqlite_backend_name(&self) -> &'static str {
        self.sqlite_backend.lock().expect("sqlite backend lock").name()
    }

    /// Shadow-mode SQLite write failures so far (D2 counter,
    /// visible to tests; production exposes no route for it).
    pub fn sqlite_shadow_failures(&self) -> u64 {
        *self.sqlite_shadow_failures.lock().expect("shadow failures lock")
    }

    /// Whether the SQLite state is known-broken (open failure or
    /// a SQLite-mode persist failure). Migrated-domain routes
    /// answer 5xx while this is set; chat and sessions are
    /// unaffected (they never migrated).
    pub fn sqlite_is_broken(&self) -> bool {
        *self.sqlite_broken.lock().expect("sqlite broken lock")
    }

    /// E2 slice: override the startup-resolved git binary
    /// (tests: force a fake git, or None for the
    /// `git_unavailable` path). Production never calls this.
    pub fn with_git_path(mut self, path: Option<PathBuf>) -> Self {
        self.git_path = path;
        self
    }

    /// P3-C: override the startup-resolved cargo binary
    /// (tests: force a fake cargo, or None for the
    /// `cargo_unavailable` path). Same seam as git.
    pub fn with_cargo_path(mut self, path: Option<PathBuf>) -> Self {
        self.cargo_path = path;
        self
    }

    /// E2 slice: claim a run for cancellation. The driver
    /// sees the claim before spawning and after the child
    /// exits, and finalizes the run as `cancelled`.
    pub(crate) fn mark_worker_cancelled(&self, run_id: &str) {
        self.worker_cancelled
            .lock()
            .expect("worker cancelled lock")
            .insert(run_id.to_string());
    }

    /// E2 slice: whether a cancel request has claimed this run.
    pub(crate) fn is_worker_cancelled(&self, run_id: &str) -> bool {
        self.worker_cancelled
            .lock()
            .expect("worker cancelled lock")
            .contains(run_id)
    }

    /// P0-E: this process's current WorkerSession id, if the
    /// recovery scan has run (SQLite mode only).
    pub fn current_worker_session(&self) -> Option<String> {
        self.current_worker_session.lock().expect("current worker lock").clone()
    }

    /// P0-E: whether the startup recovery scan failed. The
    /// binary checks this before binding (see main.rs) and
    /// refuses to start; in-process users fail closed through
    /// `sqlite_is_broken` as well.
    pub fn sqlite_recovery_failed(&self) -> bool {
        *self.recovery_failed.lock().expect("recovery failed lock")
    }

    /// P0-E recovery scan driver (plan §2.2): at most once per
    /// instance, SQLite mode only, never in pure JSONL mode
    /// (no sqlite connection) and never in shadow mode (the
    /// import-and-switch call site runs it once the backend
    /// becomes SQLite). A scan failure marks the state broken
    /// and records `recovery_failed`: a gateway that cannot
    /// establish its own worker identity must not open.
    pub(crate) fn run_recovery_scan(&self) {
        let Some(sqlite) = &self.sqlite else {
            return;
        };
        if *self.recovery_scanned.lock().expect("recovery scanned lock") {
            return;
        }
        *self.recovery_scanned.lock().expect("recovery scanned lock") = true;
        // E2-A §2.5: probe first (short lock, no transaction
        // held across the orphan kill), then the unknown
        // Effects go through `record_effect` (central key, map
        // insert, audit export — never the old inline key
        // computation), then the finalizing transaction.
        let stale = {
            let conn = sqlite.lock().expect("sqlite lock");
            match sqlite_store::recovery_probe(&conn) {
                Ok(stale) => stale,
                Err(detail) => {
                    eprintln!("P0-E ERROR: recovery scan failed ({detail}); migrated-domain surface is fail-closed, startup must not proceed");
                    *self.sqlite_broken.lock().expect("sqlite broken lock") = true;
                    *self.recovery_failed.lock().expect("recovery failed lock") = true;
                    return;
                }
            }
        };
        let mut finalized: Vec<(String, String, String)> = Vec::new();
        for stale_run in &stale {
            let effect_id = self.recovery_scan_effect(stale_run);
            // E2-A §2.3: an orphaned/lost run's Execution is not
            // terminal — it goes to `needs_review` (visible,
            // recoverable), never to a fabricated terminal word.
            if let Some(execution_id) = &stale_run.run.execution_id {
                close_execution(self, execution_id, "needs_review");
            }
            finalized.push((
                stale_run.run.run_id.clone(),
                stale_run.status.clone(),
                effect_id,
            ));
        }
        let mut conn = sqlite.lock().expect("sqlite lock");
        match sqlite_store::recovery_finalize(&mut conn, &self.origin_device_id, &finalized) {
            Ok(id) => {
                *self.current_worker_session.lock().expect("current worker lock") = Some(id);
            }
            Err(detail) => {
                eprintln!("P0-E ERROR: recovery scan failed ({detail}); migrated-domain surface is fail-closed, startup must not proceed");
                *self.sqlite_broken.lock().expect("sqlite broken lock") = true;
                *self.recovery_failed.lock().expect("recovery failed lock") = true;
            }
        }
        // E2-A §2.8: one-time reconciliation of historical
        // stranded "running" Executions (no new ones can be
        // produced after §2.3, so this is a no-op after the
        // first run that finds them). The finalize guard is
        // dropped first: reconcile re-locks the SQLite mutex
        // (std Mutex is not reentrant — holding it here would
        // deadlock the snapshot read).
        drop(conn);
        reconcile_stranded_executions(self);
    }

    /// E2-A §2.5: create (or reuse) the unknown Effect for one
    /// stale run, through `record_effect`. The key is
    /// deterministic (execution + `unknown_effect_identity` +
    /// `run_digest`, the P3-C vocabulary), so a scan that
    /// recorded the Effect but crashed before finalizing reuses
    /// the existing row instead of minting a duplicate (the
    /// effects table enforces `idempotency_key` UNIQUE). The
    /// probe outcome is stamped as the row's detail right
    /// after recording (the stamp re-persists the row, which
    /// the §2.6 Inbox guard makes safe).
    /// E2-B §3.3, Reader 2: the recovery scan reads
    /// `latest_plan_position` when finalizing a stale run and
    /// writes the position into the unknown Effect's
    /// reconciliation hint (its `detail`, alongside the probe
    /// outcome the scan already stamps there), for a human or
    /// Agent to reference when resuming. The hint is a
    /// reference, not a reconciliation: the Effect stays
    /// `unknown` and the Inbox row stays open. No checkpoint
    /// → the detail is unchanged.
    fn recovery_resume_hint(&self, execution_id: &str) -> Option<String> {
        let sqlite = self.sqlite.as_ref()?;
        if self.sqlite_is_broken() {
            return None;
        }
        let conn = sqlite.lock().expect("sqlite lock");
        let checkpoint = sqlite_store::latest_plan_position(&conn, execution_id).ok()??;
        let payload: serde_json::Value =
            serde_json::from_str(&checkpoint.payload_json).ok()?;
        let next = payload.get("next_effect_key").and_then(|v| v.as_str());
        let completed = payload
            .get("completed_keys")
            .and_then(|v| v.as_array())
            .map(|a| a.len())
            .unwrap_or(0);
        Some(match next {
            Some(key) => format!("resume at next_effect_key={key} ({completed} completed)"),
            None => format!("resume at end ({completed} completed, none pending)"),
        })
    }

    fn recovery_scan_effect(&self, stale: &sqlite_store::StaleWorkerRun) -> String {
        let (capability, operation, scope) =
            crate::worker::unknown_effect_identity(&stale.run, None);
        let digest = crate::worker::run_digest(&stale.run);
        // E2-B §3.3 Reader 2: the resume hint, appended to
        // the probe detail when the scan creates the Effect
        // row. A re-scanned run reuses its row (early return
        // below), which already carries the hint from its
        // first scan. Appended once: a detail that already
        // carries a hint is left alone.
        let hinted_detail = match &stale.run.execution_id {
            Some(execution_id) => match self.recovery_resume_hint(execution_id) {
                Some(hint) if !stale.detail.contains("resume at") => {
                    format!("{} | {hint}", stale.detail)
                }
                _ => stale.detail.clone(),
            },
            None => stale.detail.clone(),
        };
        if let Some(execution_id) = &stale.run.execution_id {
            let key = crate::effect_store::idempotency_key(
                execution_id,
                &capability,
                &operation,
                &scope,
                &digest,
            );
            if let Some(records) = effects_snapshot(self) {
                if let Some(existing) = records
                    .iter()
                    .find(|r| r.idempotency_key.as_deref() == Some(key.as_str()))
                {
                    return existing.effect_id.clone();
                }
            }
        }
        let record = record_effect(
            self,
            NewEffect {
                execution_id: stale.run.execution_id.clone(),
                capability,
                operation,
                scope,
                input_digest: Some(digest),
                approval_id: stale.run.approval_id.clone(),
                status: "unknown".to_string(),
            },
        );
        stamp_effect_detail(self, &record.effect_id, &hinted_detail);
        record.effect_id
    }

    /// P0-E clean-shutdown counterpart (plan §2.1), called by
    /// `serve` after the graceful shutdown completes.
    /// Best-effort: failures are logged and never block the
    /// exit, and a kill -9 simply never reaches this — the
    /// next startup's scan closes what this missed.
    pub fn sqlite_shutdown_cleanup(&self) {
        // Skipped when this process never established a current
        // worker (pure JSONL mode, or shadow mode before any
        // scan): a process with no worker identity of its own
        // must not end sessions it did not create.
        if self.current_worker_session().is_none() {
            return;
        }
        let Some(sqlite) = &self.sqlite else {
            return;
        };
        let mut conn = sqlite.lock().expect("sqlite lock");
        if let Err(detail) = sqlite_store::shutdown_cleanup(&mut conn) {
            eprintln!("warning: P0-E shutdown cleanup failed ({detail}); next startup scan will close the worker");
        }
    }

    /// E2-B §3.2 (sweeper): one pass over heartbeat-expired
    /// still-active assignments. Each expired assignment goes
    /// to the same lost terminal state as `shutdown_cleanup`
    /// (detail "heartbeat expired"), its Execution to
    /// `needs_review` with the recovery-scan Inbox shape
    /// (`review_required` + `unknown_requires_reconciliation`),
    /// in one transaction per assignment (see
    /// `sqlite_store::sweep_expired_assignment`). The sweeper
    /// never touches `worker_runs` rows — leftover runs are
    /// only collected by the next startup scan — and records
    /// no Effect (expiry is a liveness observation, not a
    /// side effect). Assignments with no lease (never
    /// heartbeated, e.g. takeover-held) are never expired.
    /// SQLite mode only; JSONL/shadow mode sweeps nothing.
    /// Returns how many assignments were lost. Failures are
    /// logged per assignment and never abort the pass.
    pub fn sweep_expired_assignments(&self) -> usize {
        if self.sqlite_mode() != StateBackend::Sqlite || self.sqlite_is_broken() {
            return 0;
        }
        let Some(sqlite) = &self.sqlite else {
            return 0;
        };
        let expired = {
            let conn = sqlite.lock().expect("sqlite lock");
            match sqlite_store::expired_active_assignments(&conn, sqlite_store::now_ms() as i64) {
                Ok(rows) => rows,
                Err(detail) => {
                    eprintln!("warning: E2-B assignment sweep list failed: {detail}");
                    return 0;
                }
            }
        };
        let mut swept = 0;
        for row in expired {
            let mut conn = sqlite.lock().expect("sqlite lock");
            match sqlite_store::sweep_expired_assignment(&mut conn, &row.assignment_id) {
                Ok(outcome) if outcome.assignment_lost => swept += 1,
                Ok(_) => {}
                Err(detail) => {
                    eprintln!(
                        "warning: E2-B assignment sweep failed for {}: {detail}",
                        row.assignment_id
                    );
                }
            }
        }
        swept
    }

    /// D1-3: the Outbox deliverer (`outbox-deliverer`), run
    /// from the assignment sweeper's 10 s tick — no second
    /// scheduler. Drains unseen `outbox.enqueued` /
    /// `outbox.requeued` events through
    /// `consume_outbox_events` (cursor advance + delivery in
    /// one transaction). Returns the number of rows
    /// delivered on this tick.
    /// AO-5: the Dispatcher gates ride this channel —
    /// see `consume_outbox_events_with_clock`. The
    /// `clock_override` is the test seam (`None` =
    /// real device-local clock).
    pub fn deliver_pending_outbox(&self) -> usize {
        self.deliver_pending_outbox_with_clock(None)
    }

    pub fn deliver_pending_outbox_with_clock(
        &self,
        clock: Option<sqlite_store::DispatcherClock>,
    ) -> usize {
        if self.sqlite_mode() != StateBackend::Sqlite || self.sqlite_is_broken() {
            return 0;
        }
        let Some(sqlite) = &self.sqlite else {
            return 0;
        };
        let mut conn = sqlite.lock().expect("sqlite lock");
        match sqlite_store::consume_outbox_events_with_clock(
            &mut conn,
            "outbox-deliverer",
            &self.origin_device_id,
            clock.as_ref(),
        ) {
            Ok(rows) => rows.len(),
            Err(detail) => {
                eprintln!("warning: D1-3 outbox deliver failed: {detail}");
                0
            }
        }
    }

    /// NS-1 (Q-NS-01 A, Q-NS-03): one background
    /// observation of the files root, riding the
    /// assignment sweeper's 10 s tick — no second
    /// scheduler. Runs after Outbox delivery in the
    /// same tick; the two steps are independent (this
    /// returns `()` and never propagates an error, so
    /// a failed observation cannot short-circuit the
    /// tick). Root path is always `""` (Q-NS-04); the
    /// first call only builds the baseline, exactly
    /// like a first subscribe. NS-2 (Q-NS-05, Q-NS-07,
    /// settled): the in-memory baseline `files_last_tree`
    /// is per-process and empties on restart, so the
    /// first tick after a restart rebuilds it and does
    /// NOT backfill changes made while down — downtime
    /// changes stay silent. The persisted `files-root`
    /// cursor stores only the tree hash, never the tree,
    /// so there is nothing to diff against. The first
    /// tick runs at the first 10 s boundary after
    /// startup (the sweeper sleeps first); there is no
    /// observe-on-startup step. NS-3 (Q-NS-11, Q-NS-12,
    /// settled): the tick also stops when the background
    /// switch is off (`MOCK_FILES_BACKGROUND_OBSERVE`
    /// "0"/"false", read once at construction) or when
    /// the `files-root` source row is disconnected —
    /// both stop the background observation only; a
    /// foreground subscribe never checks either. A guard
    /// read that fails skips the observation with a
    /// warning (Q-NS-18); the tick itself is never
    /// short-circuited. SQLite-only, under the same guard as
    /// `deliver_pending_outbox` (Q-NS-17):
    /// JSONL mode skips silently. Reuses `collect_tree` +
    /// `tree_cursor` + `note_tree_observation`, so the
    /// diff, the `file.changed` record path, and the
    /// `files-watcher` cursor are the D1-4 ones. NS-4
    /// (§5.3, settled): if the `collect_tree` walk
    /// itself takes longer than
    /// `files_collect_timeout_ms` (default 5000 ms,
    /// `MOCK_FILES_COLLECT_TIMEOUT_MS`), this tick
    /// skips the observation — one warning, no events,
    /// no baseline advance — and the next tick retries.
    /// The skip only ever delays recording by one tick;
    /// it never loses the change, because the baseline
    /// is untouched. The timeout is a tick rule only:
    /// a foreground subscribe never checks it.
    pub fn observe_files_root_once(&self) {
        if self.sqlite_mode() != StateBackend::Sqlite || self.sqlite_is_broken() {
            return;
        }
        if !self.background_observe {
            return;
        }
        if crate::routes_files::files_root_disconnected(self) {
            return;
        }
        let started = std::time::Instant::now();
        let Ok(entries) = crate::routes_files::collect_tree(&self.files_root, "", 32) else {
            eprintln!("warning: NS-1 file observation failed: collect tree");
            return;
        };
        let elapsed = started.elapsed();
        if elapsed > std::time::Duration::from_millis(self.files_collect_timeout_ms) {
            eprintln!(
                "warning: NS-4 file observation skipped: collect tree took {elapsed:?} (limit {} ms)",
                self.files_collect_timeout_ms
            );
            return;
        }
        let cursor = crate::routes_files::tree_cursor(&entries);
        crate::routes_files::note_tree_observation(self, "", &entries, &cursor);
    }

    /// D1-3 C-1: the timed-Outbox row scan, run from the
    /// assignment sweeper's 10 s tick — no second
    /// scheduler. Delivers due timed rows
    /// (`deliver_at_ms <= now`); the pending-only guard in
    /// `set_outbox_status` is the anti-double-delivery
    /// guard, so a row the event channel just delivered
    /// (or a manual deliver just sent) is a no-op here.
    /// A failed row scan (DB error) only warns and
    /// returns 0 — the next tick retries, and no row is
    /// marked failed. A single row's failure never aborts
    /// the pass. Returns the number of rows delivered.
    /// D1-3 C-2: the scan dispatches by
    /// `destination_kind` (the Q-C-11 dispatch table, as
    /// a match branch): `local_notification` → the log
    /// sink (unchanged); `imessage_send` → the internal
    /// scheduled-send execute (async — the AppleScript
    /// call can take up to 30 s, so this function is
    /// async and the sweeper awaits it); an unknown kind
    /// is warned + skipped, never fatal.
    /// D1-3 C-1: the timed-Outbox row scan, run from the
    /// assignment sweeper's 10 s tick — no second
    /// scheduler. Delivers due timed rows
    /// (`deliver_at_ms <= now`); the pending-only guard in
    /// `set_outbox_status` is the anti-double-delivery
    /// guard, so a row the event channel just delivered
    /// (or a manual deliver just sent) is a no-op here.
    /// A failed row scan (DB error) only warns and
    /// returns 0 — the next tick retries, and no row is
    /// marked failed. A single row's failure never aborts
    /// the pass. Returns the number of rows delivered.
    /// D1-3 C-2: the scan dispatches by
    /// `destination_kind` (the Q-C-11 dispatch table, as
    /// a match branch): `local_notification` → the log
    /// sink (unchanged); `imessage_send` → the internal
    /// scheduled-send execute (async — the AppleScript
    /// call can take up to 30 s, so this function is
    /// async and the sweeper awaits it); an unknown kind
    /// is warned + skipped, never fatal.
    /// AO-5: the Dispatcher gates ride this scan — the
    /// morning digest folds first, then the pass plan
    /// (merge / cap / quiet) is applied to the due rows
    /// before dispatch. A failed `imessage_send` attempt
    /// consumes backoff inside `mark_scheduled_row`
    /// (1/5/15 min, 4th failure marks failed). The
    /// `clock_override` is the test seam (`None` = real
    /// device-local clock).
    pub async fn deliver_due_outbox(&self) -> usize {
        self.deliver_due_outbox_with_clock(None).await
    }

    pub async fn deliver_due_outbox_with_clock(
        &self,
        clock: Option<sqlite_store::DispatcherClock>,
    ) -> usize {
        if self.sqlite_mode() != StateBackend::Sqlite || self.sqlite_is_broken() {
            return 0;
        }
        let Some(sqlite) = &self.sqlite else {
            return 0;
        };
        let clock = match clock {
            Some(clock) => clock,
            None => {
                let conn = sqlite.lock().expect("sqlite lock");
                match sqlite_store::dispatcher_clock(&conn, sqlite_store::now_ms() as i64) {
                    Ok(clock) => clock,
                    Err(detail) => {
                        eprintln!("warning: AO-5 dispatcher clock failed: {detail}");
                        return 0;
                    }
                }
            }
        };
        if !clock.is_quiet() {
            let mut conn = sqlite.lock().expect("sqlite lock");
            if let Err(detail) = sqlite_store::create_morning_digest(&mut conn, &clock) {
                eprintln!("warning: AO-5 morning digest failed: {detail}");
            }
        }
        let due = {
            let conn = sqlite.lock().expect("sqlite lock");
            match sqlite_store::due_outbox_rows(&conn, clock.now_ms) {
                Ok(rows) => rows,
                Err(detail) => {
                    eprintln!("warning: D1-3 C-1 due outbox list failed: {detail}");
                    return 0;
                }
            }
        };
        let sent_today = {
            let conn = sqlite.lock().expect("sqlite lock");
            match sqlite_store::dispatcher_sent_today(&conn, clock.day_start_ms) {
                Ok(count) => count,
                Err(detail) => {
                    eprintln!("warning: AO-5 dispatcher cap count failed: {detail}");
                    return 0;
                }
            }
        };
        let plan = sqlite_store::plan_outbox_delivery(&due, sent_today, &clock);
        for outbox_id in &plan.hold {
            let mut conn = sqlite.lock().expect("sqlite lock");
            if let Err(detail) =
                sqlite_store::defer_outbox(&mut conn, outbox_id, clock.next_0800_ms())
            {
                eprintln!("warning: AO-5 dispatcher hold failed for {outbox_id}: {detail}");
            }
        }
        for (folded_id, survivor_id) in &plan.fold {
            let mut conn = sqlite.lock().expect("sqlite lock");
            if let Err(detail) =
                sqlite_store::mark_outbox_merged(&mut conn, folded_id, survivor_id)
            {
                eprintln!("warning: AO-5 dispatcher fold failed for {folded_id}: {detail}");
            }
        }
        let deliver_ids: std::collections::HashSet<&str> =
            plan.deliver.iter().map(|s| s.as_str()).collect();
        let mut delivered = 0;
        for row in &due {
            if !deliver_ids.contains(row.outbox_id.as_str()) {
                continue;
            }
            match row.destination_kind.as_str() {
                "local_notification" => {
                    let mut conn = sqlite.lock().expect("sqlite lock");
                    match sqlite_store::deliver_outbox_via_log_sink(&mut conn, &row.outbox_id) {
                        Ok(Some(sent)) if sent.status == "sent" => delivered += 1,
                        Ok(_) => {}
                        Err(detail) => {
                            eprintln!(
                                "warning: D1-3 C-1 due outbox deliver failed for {}: {detail}",
                                row.outbox_id
                            );
                        }
                    }
                }
                "imessage_send" => {
                    if crate::routes_imessage::deliver_scheduled_imessage_send(self, row).await
                    {
                        delivered += 1;
                    }
                }
                other => {
                    eprintln!(
                        "warning: D1-3 C-2 due outbox row {} has unknown destination_kind {other}, skipped",
                        row.outbox_id
                    );
                }
            }
        }
        delivered
    }

    /// AO-2 (Q-AO-07): the due-timer drive, run from
    /// the assignment sweeper's 10 s tick — no second
    /// scheduler. Fires due `active` timers AFTER the
    /// Outbox due pass and BEFORE due worker runs
    /// (plan §4 order: Outbox first, timers second).
    /// A fire writes its event through AO-1's ingest
    /// path (`ingest_agent_event`, source `timers`) —
    /// never a direct table write — and the timer is
    /// finalized in the same lock hold (AO2-J4). A
    /// timer NEVER starts an Agent directly: the
    /// event only queues for the AO-3 driver. A
    /// failed fire (DB error) only warns: the row
    /// stays `active` and the next tick retries.
    /// Returns the number of timers fired on this
    /// tick. A method so tests can drive it directly
    /// (the `e2d_long_tasks` precedent for
    /// `start_due_worker_runs` — the harness serves
    /// with no sweeper).
    pub fn drive_due_timers(&self) -> usize {
        if self.sqlite_mode() != StateBackend::Sqlite || self.sqlite_is_broken() {
            return 0;
        }
        let Some(sqlite) = &self.sqlite else {
            return 0;
        };
        let due = {
            let conn = sqlite.lock().expect("sqlite lock");
            match sqlite_store::due_agent_timers(&conn, sqlite_store::now_ms() as i64) {
                Ok(rows) => rows,
                Err(detail) => {
                    eprintln!("warning: AO-2 due timer list failed: {detail}");
                    return 0;
                }
            }
        };
        let mut fired = 0;
        for timer in &due {
            let mut conn = sqlite.lock().expect("sqlite lock");
            // The fire's event identity (AO2-J3): one
            // source_event_id per (timer, fire_ms), so
            // a retried fire dedupes through AO-1
            // ingest instead of writing a second event.
            let source_event_id = format!("timer:{}:{}", timer.timer_id, timer.next_fire_ms);
            let mut summary: serde_json::Map<String, serde_json::Value> =
                serde_json::from_str(&timer.payload_summary_json)
                    .ok()
                    .and_then(|value: serde_json::Value| value.as_object().cloned())
                    .unwrap_or_default();
            summary.insert(
                "timer_id".to_string(),
                serde_json::Value::String(timer.timer_id.clone()),
            );
            summary.insert(
                "kind".to_string(),
                serde_json::Value::String(timer.kind.clone()),
            );
            let summary_json =
                sqlite_store::canonical_json(&serde_json::Value::Object(summary));
            if let Err(detail) = sqlite_store::ingest_agent_event(
                &mut conn,
                "timers",
                &source_event_id,
                &summary_json,
                timer.session_id.as_deref(),
                &self.origin_device_id,
            ) {
                eprintln!(
                    "warning: AO-2 timer fire ingest failed for {}: {detail}",
                    timer.timer_id
                );
                continue;
            }
            // Finalize under the same lock hold
            // (AO2-J4): follow-up → done, schedule →
            // next_fire_ms advances by the interval.
            let (new_status, new_next) = if timer.kind == "schedule" {
                match timer
                    .recurrence_json
                    .as_deref()
                    .and_then(sqlite_store::recurrence_interval_ms)
                {
                    Some(interval) => ("active", timer.next_fire_ms + interval),
                    None => {
                        eprintln!(
                            "warning: AO-2 schedule timer {} has no valid interval, skipped",
                            timer.timer_id
                        );
                        continue;
                    }
                }
            } else {
                ("done", timer.next_fire_ms)
            };
            match sqlite_store::finalize_timer_fire(
                &mut conn,
                &timer.timer_id,
                timer.next_fire_ms,
                new_status,
                new_next,
            ) {
                Ok(true) => fired += 1,
                Ok(false) => {
                    // Another drive already finalized
                    // this fire (the ingest above
                    // deduped); not a failure.
                }
                Err(detail) => {
                    eprintln!(
                        "warning: AO-2 timer finalize failed for {}: {detail}",
                        timer.timer_id
                    );
                }
            }
        }
        fired
    }

    /// AO-3: drive pending agent events into wake Runs.
    /// Called from the sweeper after `drive_due_timers`,
    /// so a just-fired timer event is claimed in the
    /// same pass. Never blocks the tick: claims are
    /// synchronous, Runs spawn as background tasks.
    pub fn drive_wake_events(&self) -> usize {
        crate::wake_driver::drive_wake_events(self)
    }

    /// E2-D batch 2: start due deferred runs, one pass.
    /// Rides the assignment sweeper's 10 s tick (plan
    /// §2.2) — no second scheduler. Fetches due runs in
    /// `(priority DESC, seq ASC)` order and spawns the
    /// existing driver for each one that passes the
    /// per-Execution gate (plan §2.5/§8.3): an Execution
    /// runs at most one run at a time, so a candidate
    /// waits when its Execution is already busy — a
    /// running run, a queued immediate run about to be
    /// claimed, or an execution this pass already started.
    /// The gate reads the due set, not just the candidate:
    /// two due deferred runs for one Execution must not
    /// block each other (the first starts, the second
    /// waits for a later tick). The conditional claim
    /// (`mark_worker_run_running`, `WHERE status='queued'`)
    /// is the atomic guard against a double start; the
    /// gate check only decides which runs this pass starts.
    /// Claims are awaited one at a time (bounded, below),
    /// so the start order is the fetch order and the gate
    /// check for the next run sees the previous run
    /// already claimed. A failure for one run is logged
    /// and never aborts the pass. Returns how many runs
    /// were started. SQLite mode only.
    ///
    /// ORC-5: the swarm drive rides the assignment
    /// sweeper's 10 s tick (see
    /// `spawn_assignment_sweeper`). A method so tests
    /// can drive it directly (the `e2d_long_tasks`
    /// precedent for `start_due_worker_runs` — the
    /// harness serves with no sweeper).
    pub async fn drive_ready_swarms(&self) {
        crate::task_runner::drive_ready_swarms(self.clone()).await;
    }

    pub async fn start_due_worker_runs(&self) -> usize {
        if self.sqlite_mode() != StateBackend::Sqlite || self.sqlite_is_broken() {
            return 0;
        }
        let Some(sqlite) = &self.sqlite else {
            return 0;
        };
        let due = {
            let conn = sqlite.lock().expect("sqlite lock");
            match sqlite_store::due_deferred_worker_runs(&conn, sqlite_store::now_ms() as i64) {
                Ok(rows) => rows,
                Err(detail) => {
                    eprintln!("warning: E2-D deferred start list failed: {detail}");
                    return 0;
                }
            }
        };
        let due_ids: std::collections::HashSet<&str> =
            due.iter().map(|row| row.run_id.as_str()).collect();
        let mut started_executions: std::collections::HashSet<String> =
            std::collections::HashSet::new();
        let mut started = 0;
        for row in &due {
            if let Some(execution_id) = &row.execution_id {
                // Already started one for this Execution
                // this pass — the next waits for a later
                // tick (the first run's claim lands before
                // this check runs, so the DB check below
                // would block it too; the set keeps the
                // reason explicit).
                if started_executions.contains(execution_id) {
                    continue;
                }
                let blocked = {
                    let conn = sqlite.lock().expect("sqlite lock");
                    sqlite_store::active_run_ids_for_execution(&conn, execution_id)
                };
                match blocked {
                    Ok(active) if active.iter().any(|id| !due_ids.contains(id.as_str())) => {
                        // Genuinely busy: a running run, or
                        // a queued immediate run about to
                        // be claimed. Wait for a later tick.
                        continue;
                    }
                    Ok(_) => {}
                    Err(detail) => {
                        eprintln!(
                            "warning: E2-D deferred start gate check failed for {}: {detail}",
                            row.run_id
                        );
                        continue;
                    }
                }
                started_executions.insert(execution_id.clone());
            }
            tokio::spawn(crate::worker::drive_worker_run(
                self.clone(),
                row.run_id.clone(),
            ));
            started += 1;
            self.await_run_claim(&row.run_id).await;
        }
        started
    }

    /// E2-D batch 2: wait (bounded) for a run's claim to
    /// land — the row leaving `queued` — so the next due
    /// run starts after this one and the start order is
    /// the fetch order. A timeout just moves on (the
    /// claim lands or the driver exits on its own);
    /// correctness never depends on this wait — the
    /// conditional claim is the guard, this only orders
    /// starts.
    async fn await_run_claim(&self, run_id: &str) {
        let Some(sqlite) = &self.sqlite else {
            return;
        };
        let deadline = tokio::time::Instant::now() + Duration::from_millis(2000);
        loop {
            let claimed = {
                let conn = sqlite.lock().expect("sqlite lock");
                sqlite_store::get_worker_run(&conn, run_id)
                    .ok()
                    .flatten()
                    .map(|row| row.status != "queued")
                    .unwrap_or(true)
            };
            if claimed || tokio::time::Instant::now() >= deadline {
                return;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    }
}
