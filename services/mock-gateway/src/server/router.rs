//! server::router — split from server.rs in R0
//! (zero behavior change; pure file move).

use super::*;

pub(crate) const DEVICE_ID: &str = "mac-reminders";
pub(crate) const DEVICE_ACTION: &str = "reminders.set_completed";
pub(crate) const DEVICE_TIMEOUT_SECS: u64 = 10;

/// E2-D §6 (`worker.wait`): default wait budget, in ms.
/// The loop tool timeout (10 s) caps it from outside;
/// normalize rejects a larger `timeout_ms`.
pub(crate) const WORKER_WAIT_DEFAULT_TIMEOUT_MS: u64 = 10_000;
/// E2-D §6 (`worker.wait`): row-state poll interval. The
/// read is a cheap SQLite query; polling more often buys
/// nothing, polling less often risks missing a terminal
/// state inside a 10 s budget.
pub(crate) const WORKER_WAIT_POLL_INTERVAL: Duration = Duration::from_millis(500);

/// Append one action record to the persistence file, when
/// configured. Best-effort, mirroring persist_task.
pub(crate) fn persist_action(state: &AppState, record: &DeviceActionRecord) {
    let Some(path) = &state.actions_path else { return };
    append_action(path, record);
}

pub fn app(state: AppState) -> Router {
    Router::new()
        .route("/health", get(crate::routes_misc::health))
        .route("/chat/history", get(crate::routes_chat::history))
        .route("/chat/stream/start", post(crate::routes_chat::stream_start))
        .route("/chat/stream/apply", post(crate::routes_chat::stream_apply))
        .route("/chat/stream/cancel", post(crate::routes_chat::stream_cancel))
        .route("/api/chat/themes", get(crate::routes_chat::chat_themes))
        .route("/api/chat/themes/set", post(crate::routes_chat::chat_themes_set))
        .route("/chat/unread-count", get(crate::routes_chat::chat_unread_count))
        .route("/chat/{thread_id}/seen", post(crate::routes_chat::chat_mark_seen))
        .route("/api/chat/delete-turn", post(crate::routes_chat::chat_delete_turn))
        .route("/chat/message", get(crate::routes_chat::chat_message))
        .route("/chat/history-window", get(crate::routes_chat::chat_history_window))
        .route("/chat/search", get(crate::routes_chat::chat_search))
        .route("/chat/subscribe", post(crate::routes_chat::chat_subscribe))
        .route("/chat/stream-events", post(crate::routes_chat::chat_stream_events))
        .route("/chat/cancel", post(crate::routes_chat::chat_cancel))
        .route("/chat/stream", post(crate::routes_chat::chat_stream_open))
        .route("/chat/poke", post(crate::routes_chat::chat_poke))
        .route("/api/chat/sxs/select", post(crate::routes_chat::chat_sxs_select))
        .route("/api/voice/catalog", get(crate::routes_voice::voice_catalog))
        .route("/api/voice/catalog/filters", get(crate::routes_voice::voice_catalog_filters))
        .route("/api/voice/available-voices", get(crate::routes_voice::voice_available_voices))
        .route("/api/voice/pipeline-profiles", get(crate::routes_voice::voice_pipeline_profiles))
        .route("/api/voice/pipeline-profile", post(crate::routes_voice::voice_pipeline_profile_select))
        .route("/api/voice/custom-voices", get(crate::routes_voice::voice_custom_voices_list))
        .route(
            "/api/voice/custom-voices/{saved_voice_id}",
            patch(crate::routes_voice::voice_custom_voice_rename),
        )
        .route(
            "/api/voice/custom-voices/{saved_voice_id}",
            delete(crate::routes_voice::voice_custom_voice_delete),
        )
        .route("/api/voice/active-voice", get(crate::routes_voice::voice_active_voice_get))
        .route("/api/voice/active-voice", post(crate::routes_voice::voice_active_voice_save))
        .route("/api/voice/onboarding/reset", post(crate::routes_voice::voice_onboarding_reset))
        .route("/api/email/mailbox", get(crate::routes_mail::email_mailbox))
        // B2-3: mailbox create + readers (Q-B2-17/20).
        .route("/api/email/mailbox", post(crate::routes_mail::email_mailbox_create))
        .route("/api/email/mailboxes", get(crate::routes_mail::email_mailboxes_list))
        .route(
            "/api/email/mailboxes/{mailbox_id}",
            get(crate::routes_mail::email_mailbox_get),
        )
        // B2-1: owner-candidates list read (Q-B2-01 (a)).
        .route("/api/email/owner-candidates", get(crate::routes_mail::email_owner_candidates))
        // B2-2: owner challenges (Q-B2-04/11/14/21/22/23).
        .route(
            "/api/email/owners/challenges",
            post(crate::routes_mail::email_owner_challenge_create),
        )
        .route(
            "/api/email/owners/challenges/{challenge_id}/verify",
            post(crate::routes_mail::email_owner_challenge_verify),
        )
        .route("/api/email/mailbox/setup", get(crate::routes_mail::email_mailbox_setup))
        .route("/api/email/threads", get(crate::routes_mail::email_threads_list))
        .route("/api/email/threads/{thread_id}", get(crate::routes_mail::email_thread_get))
        .route("/api/email/messages/{message_id}", get(crate::routes_mail::email_message_get))
        .route("/api/email/messages/{message_id}/attachments/{index}", get(crate::routes_mail::email_attachment_get))
        // D1-6a: manual mail sync (SQLite v10) + calendar
        // read-only (EventKit on macOS, 501 elsewhere).
        .route("/api/email/sync", post(crate::routes_mail::email_sync))
        // D1-6b-1: real mail send (SQLite v11) + sent readers.
        .route("/api/email/send", post(crate::routes_mail::email_send))
        .route("/api/email/sent", get(crate::routes_mail::email_sent_list))
        .route("/api/email/sent/{id}", get(crate::routes_mail::email_sent_get))
        // D1-6b-3: mail delete (Trash only, tombstone) +
        // synced readers. The DELETE shares the path with
        // the batch-1 live message read; the tool_call_id
        // travels as a query parameter (the desktop
        // delete_json sends no body).
        .route("/api/email/messages/{message_id}", delete(crate::routes_mail::email_message_delete))
        .route("/api/email/synced", get(crate::routes_mail::email_synced_list))
        .route("/api/email/synced/{id}", get(crate::routes_mail::email_synced_get))
        // D1-6b-2: real calendar create (SQLite v12). The
        // POST shares the path with the 6a live list; the
        // list itself is unchanged.
        .route("/api/calendar/events", post(crate::routes_data::calendar_events_create))
        .route("/api/calendar/events", get(crate::routes_data::calendar_events_list))
        .route("/api/calendar/events/{id}", get(crate::routes_data::calendar_event_get))
        // R1: calendar sync (Q-R1-01 (a)) — the mirror
        // the index reads; the live list above is
        // unchanged.
        .route("/api/calendar/sync", post(crate::routes_data::calendar_sync))
        // R1: unified search + the manual backfill
        // trigger (Q-R1-02 (a)兜底).
        .route("/api/search", get(crate::routes_search::search))
        .route("/api/search/backfill", post(crate::routes_search::search_backfill))
        // R3: the vector backfill trigger + its
        // pause/resume entry (Q-R3-07 (a)). The
        // pause route is the second route of this
        // batch beyond the brief's +1: the brief
        // counts only the trigger, and the pause
        // entry is Q-R3-07's required control.
        .route("/api/search/vector-backfill", post(crate::routes_search::search_vector_backfill))
        .route("/api/search/vector-backfill/pause", post(crate::routes_search::search_vector_backfill_pause))
        // R2: entity queries + the manual backfill
        // trigger (brief §4). The backfill POST is
        // the third route of this batch (the brief's
        // §7 counts only the two GETs) — the manual
        // trigger §4 asks for.
        .route("/api/entities", get(crate::routes_entities::entities_list))
        .route("/api/entities/backfill", post(crate::routes_entities::entities_backfill))
        .route("/api/entities/{entity_id}", get(crate::routes_entities::entity_get))
        // R4: the missed-commitment radar + the
        // per-item confirm flow + the MCP activity
        // summary (brief §3/§5). Three routes:
        // 290 -> 293.
        .route("/api/commitments", get(crate::routes_commitments::commitments_list))
        .route("/api/commitments/{edge_id}/confirm", post(crate::routes_commitments::commitment_confirm))
        .route("/api/mcp/summary", get(crate::routes_commitments::mcp_summary))
        // D1-6b-4: Notes read + write (SQLite v13).
        // Sync / list / get are the readers; create /
        // append / delete are the digest-bound writes.
        .route("/api/notes/sync", post(crate::routes_notes::notes_sync))
        .route("/api/notes", get(crate::routes_notes::notes_api_list))
        .route("/api/notes/{id}", get(crate::routes_notes::notes_api_get))
        .route("/api/notes/create", post(crate::routes_notes::notes_api_create))
        .route("/api/notes/{id}/append", post(crate::routes_notes::notes_api_append))
        .route("/api/notes/{id}/delete", post(crate::routes_notes::notes_api_delete))
        // MCL-1: iMessage threads (SQLite v14). Sync is
        // the manual trigger (fact recording only — no
        // Effect, no approval, no Outbox, like
        // POST /api/email/sync); list / get read the
        // synced rows, tombstones visible.
        .route("/api/imessage/sync", post(crate::routes_imessage::imessage_sync))
        .route("/api/imessage/threads", get(crate::routes_imessage::imessage_threads_list))
        .route("/api/imessage/threads/{id}", get(crate::routes_imessage::imessage_thread_get))
        // MCL-4: iMessage send (SQLite v17). Digest-bound
        // write, the 6b-1 send order; list / get read the
        // sent rows.
        .route("/api/imessage/send", post(crate::routes_imessage::imessage_send))
        .route("/api/imessage/sent", get(crate::routes_imessage::imessage_sent_list))
        .route("/api/imessage/sent/{id}", get(crate::routes_imessage::imessage_sent_get))
        .route("/api/contacts/sync", post(crate::routes_contacts::contacts_sync))
        .route("/api/contacts", get(crate::routes_contacts::contacts_list))
        .route("/api/contacts/search", get(crate::routes_contacts::contacts_search))
        .route("/api/contacts/{id}", get(crate::routes_contacts::contacts_get))
        // MCL-5: contacts write (create / update /
        // delete). Digest-bound writes, the 6b-1 send
        // order; the delete is a tombstone write (POST,
        // not HTTP DELETE — the memories-delete
        // precedent).
        .route("/api/contacts/create", post(crate::routes_contacts::contacts_create))
        .route(
            "/api/contacts/{id}/update",
            post(crate::routes_contacts::contacts_update),
        )
        .route(
            "/api/contacts/{id}/delete",
            post(crate::routes_contacts::contacts_delete),
        )
        // MCL-3 shell route (S-1): the shell acquires
        // the fix itself and POSTs it with the startup
        // token (fact recording only — no Effect, no
        // approval, no Outbox, like POST /api/email/sync);
        // list / get read the recorded rows, newest
        // first. The old sidecar-fetch route
        // (`POST /api/location/record`) was deleted with
        // the sidecar Core Location body (Q-S-03/Q-S-08).
        .route(
            "/api/location/record-from-shell",
            post(crate::routes_location::location_record_from_shell),
        )
        .route("/api/location/samples", get(crate::routes_location::location_samples_list))
        .route("/api/location/samples/{id}", get(crate::routes_location::location_sample_get))
        .route("/api/nodes/register", post(crate::routes_peers::nodes_register))
        .route("/api/nodes/list", post(crate::routes_peers::nodes_list))
        .route("/api/nodes/heartbeat", post(crate::routes_peers::nodes_heartbeat))
        .route("/api/nodes/disconnect", post(crate::routes_peers::nodes_disconnect))
        .route("/api/nodes/unpair", post(crate::routes_peers::nodes_unpair))
        // P3-A: engineering records (16 routes).
        .route("/bindings/create", post(crate::routes_engineering::bindings_create))
        .route("/bindings/list", get(crate::routes_engineering::bindings_list))
        .route("/bindings/{id}", get(crate::routes_engineering::bindings_get))
        .route("/bindings/{id}/archive", post(crate::routes_engineering::bindings_archive))
        .route("/projects/create", post(crate::routes_engineering::projects_create))
        .route("/projects/list", get(crate::routes_engineering::projects_list))
        .route("/projects/{id}", get(crate::routes_engineering::projects_get))
        .route("/projects/{id}/archive", post(crate::routes_engineering::projects_archive))
        // D1-1: goals (4 routes).
        .route("/goals/create", post(crate::routes_data::goals_create))
        .route("/goals/list", get(crate::routes_data::goals_list))
        .route("/goals/{id}", get(crate::routes_data::goals_get))
        .route("/goals/{id}/archive", post(crate::routes_data::goals_archive))
        .route("/memories/save", post(crate::routes_data::memories_save))
        .route("/memories/list", get(crate::routes_data::memories_list))
        .route("/memories/{id}", get(crate::routes_data::memories_get))
        .route("/memories/{id}/delete", post(crate::routes_data::memories_delete))
        // D1-2: policy versions + mandates (3 routes).
        .route("/policies/versions", get(crate::routes_approvals::policies_versions_list))
        .route("/mandates", get(crate::routes_approvals::mandates_list))
        .route("/mandates/{id}", get(crate::routes_approvals::mandates_get))
        // D1-4: sources (3 routes) + tails reconnect (1 route).
        .route("/sources/list", get(crate::routes_data::sources_list))
        .route("/sources/{id}", get(crate::routes_data::sources_get))
        .route("/sources/{id}/disconnect", post(crate::routes_data::sources_disconnect))
        .route("/sources/{id}/reconnect", post(crate::routes_data::sources_reconnect))
        .route("/locations/create", post(crate::routes_engineering::locations_create))
        .route("/locations/list", get(crate::routes_engineering::locations_list))
        .route("/locations/{id}", get(crate::routes_engineering::locations_get))
        .route("/locations/{id}/archive", post(crate::routes_engineering::locations_archive))
        .route("/worktrees/create", post(crate::routes_engineering::worktrees_create))
        .route("/worktrees/list", get(crate::routes_engineering::worktrees_list))
        .route("/worktrees/{id}", get(crate::routes_engineering::worktrees_get))
        .route("/worktrees/{id}/archive", post(crate::routes_engineering::worktrees_archive))
        .route("/patches/list", get(crate::routes_engineering::patches_list))
        .route("/patches/{id}", get(crate::routes_engineering::patches_get))
        .route(
            "/patches/{patch_id}/files/{patch_file_id}/apply",
            post(crate::routes_engineering::patches_apply),
        )
        .route("/patches/{id}/reject", post(crate::routes_engineering::patches_reject))
        .route("/approval/check", post(crate::routes_approvals::approval_check))
        .route("/files/list", get(crate::routes_files::files_list))
        .route("/files/read", get(crate::routes_files::files_read))
        .route("/files/stat", get(crate::routes_files::files_stat))
        .route("/files/write", post(crate::routes_files::files_write))
        .route("/files/delete", post(crate::routes_files::files_delete))
        .route("/files/rename", post(crate::routes_files::files_rename))
        .route("/files/mkdir", post(crate::routes_files::files_mkdir))
        .route("/files/reads", post(crate::routes_files::files_reads))
        .route("/files/stats", post(crate::routes_files::files_stats))
        .route("/files/search", post(crate::routes_files::files_search))
        .route("/files/raw", get(crate::routes_files::files_raw))
        .route("/files/subscribe", post(crate::routes_files::files_subscribe))
        .route("/files/thumbnail", get(crate::routes_files::files_thumbnail))
        .route("/files/export", post(crate::routes_files::files_export))
        .route("/files/library", post(crate::routes_files::files_library))
        .route("/approval/request", post(crate::routes_approvals::approval_request))
        .route("/approval/decide", post(crate::routes_approvals::approval_decide))
        .route("/approvals", get(crate::routes_approvals::approvals_list))
        .route("/approvals/history", get(crate::routes_approvals::approvals_history))
        .route("/approvals/{approval_id}", get(crate::routes_approvals::approvals_get))
        .route("/approvals/{approval_id}/editable-message", get(crate::routes_approvals::approval_editable_message))
        .route("/approvals/{approval_id}/edit-message", post(crate::routes_approvals::approval_edit_message))
        .route("/agent/tool/call", post(crate::routes_loop::agent_tool_call))
        .route("/agent/loop/start", post(crate::routes_loop::loop_start))
        .route("/agent/loop/get", get(crate::routes_loop::loop_get))
        .route("/agent/loop/resume", post(crate::routes_loop::loop_resume))
        .route("/agent/loop/cancel", post(crate::routes_loop::loop_cancel))
        .route("/agent/loop/list", get(crate::routes_loop::loops_list))
        .route("/agent/loop/research/start", post(crate::routes_loop::research_start))
        .route("/agent/loop/research/{id}", get(crate::routes_loop::research_get))
        .route("/connectors/notes/list", get(crate::routes_connectors::notes_list))
        .route("/connectors/notes/create", post(crate::routes_connectors::notes_create))
        .route("/connectors/mail/list", get(crate::routes_connectors::mail_list))
        .route("/connectors/mail/send", post(crate::routes_connectors::mail_send))
        .route("/connectors", get(crate::routes_connectors::connectors_list))
        .route("/connectors/{id}", get(crate::routes_connectors::connectors_get))
        .route("/connectors/{id}/accounts", get(crate::routes_connectors::connectors_accounts))
        .route("/connectors/{id}/accounts/link", post(crate::routes_connectors::connectors_accounts_link))
        .route("/connectors/{id}/accounts/{account_id}/unlink", post(crate::routes_connectors::connectors_accounts_unlink))
        .route("/connectors/{id}/connect/info", get(crate::routes_connectors::connectors_connect_info))
        .route("/connectors/{id}/connect", post(crate::routes_connectors::connectors_connect))
        .route("/connectors/{id}/disconnect", post(crate::routes_connectors::connectors_disconnect))
        .route("/v1/custom-connectors/register", post(crate::routes_connectors::vault_custom_register))
        .route("/v1/custom-connectors/list", post(crate::routes_connectors::vault_custom_list))
        .route("/v1/custom-connectors/delete", post(crate::routes_connectors::vault_custom_delete))
        .route("/v1/credentials/register", post(crate::routes_connectors::vault_credentials_register))
        .route("/v1/credentials/list", get(crate::routes_connectors::vault_credentials_list))
        .route("/v1/credentials/delete", post(crate::routes_connectors::vault_credentials_delete))
        .route("/v1/credentials/capture", post(crate::routes_connectors::vault_credentials_capture))
        .route("/v1/credentials/capture/external-provider/request", post(crate::routes_connectors::vault_capture_request))
        .route("/v1/credentials/capture/external-provider/fulfill", post(crate::routes_connectors::vault_capture_fulfill))
        .route("/v1/credentials/catalog", get(crate::routes_connectors::vault_catalog_list))
        .route("/v1/credentials/catalog/details", get(crate::routes_connectors::vault_catalog_details))
        .route("/v1/credentials/catalog/update", post(crate::routes_connectors::vault_catalog_update))
        .route("/v1/credentials/catalog/delete", post(crate::routes_connectors::vault_catalog_delete))
        .route("/permissions", get(crate::routes_permissions::policy_get))
        .route("/permissions/active", get(crate::routes_permissions::policy_active_get))
        .route("/permissions/active", patch(crate::routes_permissions::policy_active_update))
        .route("/permissions/connectors/{connector}", patch(crate::routes_permissions::policy_connector_update))
        .route("/permissions/connectors/{connector}", delete(crate::routes_permissions::policy_connector_reset))
        .route("/permissions/hitl", patch(crate::routes_permissions::policy_hitl_update))
        .route("/permissions/hitl/snooze", delete(crate::routes_permissions::policy_hitl_snooze_delete))
        .route("/permissions/mitm", patch(crate::routes_permissions::policy_mitm_update))
        .route("/permissions/network-rules", patch(crate::routes_permissions::policy_network_rules_update))
        .route("/permissions/reset", post(crate::routes_permissions::policy_reset))
        .route("/permissions/revoke", post(crate::routes_permissions::policy_revoke))
        .route("/permissions/scopes/{scope_type}/{scope_id}", get(crate::routes_permissions::policy_scope_get))
        .route("/permissions/scopes/{scope_type}/{scope_id}", patch(crate::routes_permissions::policy_scope_update))
        .route("/permissions/sni-rejection", patch(crate::routes_permissions::policy_sni_rejection_update))
        .route("/permissions/tproxy", patch(crate::routes_permissions::policy_tproxy_update))
        .route("/permissions/inventory", get(crate::routes_permissions::policy_inventory))
        .route("/permissions/settings", get(crate::routes_permissions::policy_settings_get))
        .route("/permissions/settings", patch(crate::routes_permissions::policy_settings_update))
        .route("/connectors/{id}/permissions", get(crate::routes_connectors::connectors_permissions))
        .route("/model", get(crate::routes_misc::model_get))
        .route("/model", post(crate::routes_misc::model_set))
        .route("/config", get(crate::routes_misc::config_get))
        .route("/peers", get(crate::routes_peers::peers_list))
        .route("/peers/{muse_id}", get(crate::routes_peers::peers_get))
        .route("/peers/{muse_id}", patch(crate::routes_peers::peers_update))
        .route("/peers/{muse_id}", delete(crate::routes_peers::peers_disconnect))
        .route("/peers/invites", get(crate::routes_peers::peers_invites_list))
        .route("/peers/invites", post(crate::routes_peers::peers_invites_create))
        .route("/peers/invites/accept", post(crate::routes_peers::peers_invites_accept))
        .route("/peers/invites/open", post(crate::routes_peers::peers_invites_open))
        .route("/peers/invites/{invite_id}", delete(crate::routes_peers::peers_invites_revoke))
        .route("/peers/inbox", get(crate::routes_peers::peers_inbox_list))
        .route("/peers/inbox/decline", post(crate::routes_peers::peers_inbox_decline))
        .route("/peers/inbox/deliver", post(crate::routes_peers::peers_inbox_deliver))
        .route("/peers/requests", get(crate::routes_peers::peers_requests_list))
        .route("/peers/status", get(crate::routes_peers::peers_status))
        .route("/spaces/v2", get(crate::routes_misc::spaces_list))
        .route("/spaces/v2/{slug}/save", post(crate::routes_misc::spaces_save))
        .route("/spaces/v2/{slug}", delete(crate::routes_misc::spaces_delete))
        .route("/api/feed", get(crate::routes_feed::feed_list))
        .route("/api/feed/infinite", get(crate::routes_feed::feed_infinite))
        .route("/api/feed/status", get(crate::routes_feed::feed_status))
        .route("/api/feed/units/{unit_id}", get(crate::routes_feed::feed_unit_get))
        .route("/api/feed/units/{unit_id}", delete(crate::routes_feed::feed_unit_delete))
        .route("/api/feed/units/{unit_id}/reaction", post(crate::routes_feed::feed_unit_reaction))
        .route("/api/feed/units/{unit_id}/tap", post(crate::routes_feed::feed_unit_tap))
        .route("/api/feed/units/seen", post(crate::routes_feed::feed_units_seen))
        .route("/tasks/create", post(crate::routes_tasks::tasks_create))
        .route("/tasks/list", get(crate::routes_tasks::tasks_list))
        .route("/tasks/get", get(crate::routes_tasks::tasks_get))
        .route("/tasks/update", post(crate::routes_tasks::tasks_update))
        .route("/tasks/run", post(crate::routes_tasks::tasks_run))
        .route("/tasks/draft", get(crate::routes_tasks::tasks_draft))
        .route("/tasks/execute", post(crate::routes_tasks::tasks_execute))
        .route("/tasks/reject", post(crate::routes_tasks::tasks_reject))
        .route("/tasks/resume", post(crate::routes_tasks::tasks_resume))
        .route("/tasks/cancel", post(crate::routes_tasks::tasks_cancel))
        .route("/tasks/plan/draft", post(crate::routes_tasks::tasks_plan_draft))
        .route("/tasks/plan/{id}/replan", post(crate::routes_tasks::tasks_plan_replan))
        .route("/tasks/plan", get(crate::routes_tasks::tasks_plan_list))
        .route("/tasks/plan/{id}", get(crate::routes_tasks::tasks_plan_get))
        .route("/swarm/create", post(crate::routes_swarm::swarm_create))
        .route("/swarm/{id}/fanout", post(crate::routes_swarm::swarm_fanout))
        .route("/swarm/{id}", get(crate::routes_swarm::swarm_get))
        .route("/agent/events/ingest", post(crate::routes_agent_events::agent_events_ingest))
        .route(
            "/agent/timers",
            post(crate::routes_timers::agent_timers_create)
                .get(crate::routes_timers::agent_timers_list),
        )
        .route(
            "/agent/timers/{id}",
            delete(crate::routes_timers::agent_timers_delete),
        )
        .route("/executions/list", get(crate::routes_ledger::executions_list))
        .route("/executions/get", get(crate::routes_ledger::executions_get))
        .route("/executions/transition", post(crate::routes_ledger::executions_transition))
        .route("/worker/runs", post(crate::routes_ledger::worker_runs_create))
        .route("/worker/runs/list", get(crate::routes_ledger::worker_runs_list))
        .route("/worker/runs/{id}", get(crate::routes_ledger::worker_run_get))
        .route("/worker/runs/{id}/cancel", post(crate::routes_ledger::worker_run_cancel))
        .route("/assignments/takeover", post(crate::routes_ledger::assignments_takeover))
        .route("/assignments/list", get(crate::routes_ledger::assignments_list))
        .route("/assignments/get", get(crate::routes_ledger::assignments_get))
        .route("/effects/list", get(crate::routes_ledger::effects_list))
        .route("/effects/get", get(crate::routes_ledger::effects_get))
        .route("/effects/transition", post(crate::routes_ledger::effects_transition))
        .route("/effects/reconcile", post(crate::routes_ledger::effects_reconcile))
        .route("/effects/verify", post(crate::routes_ledger::effects_verify))
        .route("/evidence/list", get(crate::routes_ledger::evidence_list))
        .route("/evidence/get", get(crate::routes_ledger::evidence_get))
        .route("/evidence/export", get(crate::routes_ledger::evidence_export))
        .route("/inbox/list", get(crate::routes_ledger::inbox_list))
        .route("/inbox/get", get(crate::routes_ledger::inbox_get))
        .route("/inbox/ack", post(crate::routes_ledger::inbox_ack))
        .route("/outbox/list", get(crate::routes_ledger::outbox_list))
        .route("/outbox/get", get(crate::routes_ledger::outbox_get))
        .route("/outbox/{id}/deliver", post(crate::routes_ledger::outbox_deliver))
        .route("/outbox/{id}/requeue", post(crate::routes_ledger::outbox_requeue))
        .route("/outbox/{id}/schedule", post(crate::routes_ledger::outbox_schedule))
        .route("/sessions/create", post(crate::routes_chat::sessions_create))
        .route("/sessions/list", get(crate::routes_chat::sessions_list))
        .route("/sessions/get", get(crate::routes_chat::sessions_get))
        .route("/sessions/send", post(crate::routes_chat::sessions_send))
        .route("/sessions/delete", post(crate::routes_chat::sessions_delete))
        .route("/session/pin", post(crate::routes_chat::session_pin))
        .route("/session/unpin", post(crate::routes_chat::session_unpin))
        .route("/session/archive", post(crate::routes_chat::session_archive))
        .route("/session/unarchive", post(crate::routes_chat::session_unarchive))
        .route("/session/rename", post(crate::routes_chat::session_rename))
        .route("/devices/reminders/list", get(crate::routes_devices::reminders_list))
        .route("/devices/actions/create", post(crate::routes_devices::actions_create))
        .route("/devices/reminders/set", post(crate::routes_devices::device_set))
        .route("/devices/actions/mark_rejected", post(crate::routes_devices::actions_mark_rejected))
        .route("/devices/actions/refresh", post(crate::routes_devices::actions_refresh))
        .route("/devices/actions/list", get(crate::routes_devices::actions_list))
        .route("/devices/actions/get", get(crate::routes_devices::actions_get))
        .route("/devices/authorization", get(crate::routes_devices::devices_authorization))
        .route("/devices/authorization/request", post(crate::routes_devices::devices_authorization_request))
        .layer(cors_layer())
        .with_state(state)
}

