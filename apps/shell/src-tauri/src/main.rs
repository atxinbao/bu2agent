// Tauri 2 shell for the bu2agent client.
//
// The frontend (apps/web, React) talks to the Mock Gateway
// through invoke commands backed by the Rust client
// (apps/desktop): gateway_commands.rs for the chat line,
// tool_commands.rs for the file, agent, connector, task, and device views.
// In a plain browser preview the frontend falls back to HTTP;
// inside this shell, invoke is the transport. The two commands
// below exist to prove the bridge works end to end: the
// frontend shows their result in its status line.
#![cfg_attr(not(debug_assertions), windows_subsystem = "windows")]

mod gateway_commands;
mod session_commands;
mod gateway_endpoint;
mod gateway_home;
mod gateway_lifecycle;
mod location_shell;
mod model_bundle;
mod settings_commands;
mod settings_store;
mod spotlight;
mod tool_commands;
mod loop_commands;

#[cfg(test)]
mod shell_tests;

use serde::Serialize;
use tauri::Manager;

#[derive(Serialize)]
struct AppInfo {
    name: &'static str,
    version: &'static str,
}

#[tauri::command]
fn ping() -> &'static str {
    "pong"
}

#[tauri::command]
fn app_info() -> AppInfo {
    AppInfo {
        name: "bu2agent",
        version: env!("CARGO_PKG_VERSION"),
    }
}

fn main() {
    // Plugin registration is skipped in test builds: mock_builder
    // builds several apps in one test process, and plugins do OS-level
    // registration. The lifecycle setup is skipped there for the same
    // reason; shell tests use the script-started gateway instead.
    #[cfg(not(test))]
    let builder = tauri::Builder::default()
        // 单实例插件必须先注册，避免第二实例初始化其它插件。
        .plugin(tauri_plugin_single_instance::init(|app, _argv, _cwd| {
            // A second launch hands off to this instance and exits
            // without reaching setup, so it can never spawn a second
            // gateway. Just bring the existing window forward.
            if let Some(window) = app.get_webview_window("main") {
                let _ = window.unminimize();
                let _ = window.set_focus();
            }
        }))
        .plugin(tauri_plugin_shell::init())
        .plugin(tauri_plugin_dialog::init())
        // R4 global shortcut (Option+Space, §12 Q-R-06):
        // `Alt` is the Option key on macOS. The string form
        // parses via global-hotkey 0.8 (`"ALT"` modifier,
        // `"SPACE"` key — verified against the crate source).
        // NOTE: `with_shortcut` registers at plugin setup and
        // a registration failure (another app already holds
        // Option+Space) propagates out of plugin setup, so it
        // can fail app startup — window validation must check
        // the real-machine behaviour (see report).
        .plugin(
            tauri_plugin_global_shortcut::Builder::new()
                .with_shortcut("Alt+Space")
                .unwrap()
                .with_handler(|app, _shortcut, event| {
                    if event.state == tauri_plugin_global_shortcut::ShortcutState::Pressed {
                        spotlight::toggle_spotlight(app);
                    }
                })
                .build(),
        );
    #[cfg(test)]
    let builder = tauri::Builder::default();
    let app = builder
        .manage(gateway_lifecycle::GatewayLifecycle::default())
        .invoke_handler(tauri::generate_handler![
            ping,
            app_info,
            spotlight::show_spotlight,
            spotlight::hide_spotlight,
            spotlight::spotlight_submit,
            gateway_commands::gateway_health,
            gateway_commands::gateway_history,
            gateway_commands::gateway_stream_start,
            gateway_commands::gateway_stream_apply,
            gateway_commands::gateway_stream_cancel,
            gateway_commands::gateway_approval_check,
            tool_commands::file_list,
            tool_commands::file_stat,
            tool_commands::file_read_text,
            tool_commands::file_write,
            tool_commands::file_delete,
            tool_commands::file_rename,
            tool_commands::file_mkdir,
            tool_commands::file_reads,
            tool_commands::file_stats,
            tool_commands::file_search,
            tool_commands::file_subscribe,
            tool_commands::file_thumbnail,
            tool_commands::file_export,
            tool_commands::file_library,
            tool_commands::agent_request_approval,
            tool_commands::agent_decide_approval,
            tool_commands::agent_call_tool,
            tool_commands::agent_run_tool,
            tool_commands::connector_notes_list,
            tool_commands::connector_mail_list,
            tool_commands::connector_notes_create,
            tool_commands::connector_mail_send,
            tool_commands::connector_list,
            tool_commands::connector_get,
            tool_commands::connector_accounts,
            tool_commands::connector_account_link,
            tool_commands::connector_account_unlink,
            tool_commands::connector_connect_info,
            tool_commands::connector_connect,
            tool_commands::connector_disconnect,
            tool_commands::vault_credentials_list,
            tool_commands::vault_credential_register,
            tool_commands::vault_credential_delete,
            tool_commands::vault_credential_capture,
            tool_commands::vault_capture_request,
            tool_commands::vault_capture_fulfill,
            tool_commands::vault_catalog_list,
            tool_commands::vault_catalog_details,
            tool_commands::vault_catalog_update,
            tool_commands::vault_catalog_delete,
            tool_commands::vault_custom_register,
            tool_commands::vault_custom_list,
            tool_commands::vault_custom_delete,
            tool_commands::policy_get,
            tool_commands::policy_active_get,
            tool_commands::policy_active_update,
            tool_commands::policy_connector_update,
            tool_commands::policy_connector_reset,
            tool_commands::policy_hitl_update,
            tool_commands::policy_hitl_snooze_delete,
            tool_commands::policy_mitm_update,
            tool_commands::policy_tproxy_update,
            tool_commands::policy_sni_rejection_update,
            tool_commands::policy_network_rules_update,
            tool_commands::policy_reset,
            tool_commands::policy_revoke,
            tool_commands::policy_scope_get,
            tool_commands::policy_scope_update,
            tool_commands::policy_inventory,
            tool_commands::policy_settings_get,
            tool_commands::policy_settings_update,
            tool_commands::policy_connector_permissions,
            tool_commands::model_get,
            tool_commands::model_set,
            tool_commands::config_get,
            tool_commands::peer_list,
            tool_commands::peer_get,
            tool_commands::peer_update,
            tool_commands::peer_disconnect,
            tool_commands::peer_invites_list,
            tool_commands::peer_invite_create,
            tool_commands::peer_invite_accept,
            tool_commands::peer_invite_open,
            tool_commands::peer_invite_revoke,
            tool_commands::peer_inbox_list,
            tool_commands::peer_inbox_deliver,
            tool_commands::peer_inbox_decline,
            tool_commands::peer_requests_list,
            tool_commands::peer_status,
            tool_commands::space_list,
            tool_commands::space_save,
            tool_commands::space_delete,
            tool_commands::goal_list,
            tool_commands::goal_get,
            tool_commands::goal_create,
            tool_commands::goal_archive,
            tool_commands::source_list,
            tool_commands::source_get,
            tool_commands::source_disconnect,
            tool_commands::source_reconnect,
            tool_commands::memory_save,
            tool_commands::memory_list,
            tool_commands::memory_get,
            tool_commands::memory_delete,
            tool_commands::feed_list,
            tool_commands::feed_get,
            tool_commands::feed_delete,
            tool_commands::feed_react,
            tool_commands::feed_tap,
            tool_commands::feed_seen,
            tool_commands::feed_status,
            tool_commands::chat_themes_get,
            tool_commands::chat_themes_set,
            tool_commands::chat_unread_count,
            tool_commands::chat_mark_seen,
            tool_commands::chat_delete_turn,
            tool_commands::chat_message_get,
            tool_commands::chat_history_window,
            tool_commands::chat_search,
            tool_commands::node_register,
            tool_commands::node_list,
            tool_commands::node_heartbeat,
            tool_commands::node_disconnect,
            tool_commands::node_unpair,
            tool_commands::engineering_binding_create,
            tool_commands::engineering_binding_list,
            tool_commands::engineering_binding_get,
            tool_commands::engineering_binding_archive,
            tool_commands::engineering_project_create,
            tool_commands::engineering_project_list,
            tool_commands::engineering_project_get,
            tool_commands::engineering_project_archive,
            tool_commands::engineering_location_create,
            tool_commands::engineering_location_list,
            tool_commands::engineering_location_get,
            tool_commands::engineering_location_archive,
            tool_commands::engineering_worktree_create,
            tool_commands::engineering_worktree_list,
            tool_commands::engineering_worktree_get,
            tool_commands::engineering_worktree_archive,
            tool_commands::engineering_patch_list,
            tool_commands::engineering_patch_get,
            tool_commands::engineering_patch_apply,
            tool_commands::engineering_patch_reject,
            tool_commands::engineering_worker_run_create,
            tool_commands::engineering_worker_run_list,
            tool_commands::engineering_worker_run_get,
            tool_commands::engineering_worker_run_cancel,
            tool_commands::pick_directory,
            tool_commands::chat_subscribe,
            tool_commands::chat_stream_events,
            tool_commands::chat_cancel,
            tool_commands::chat_stream_open,
            tool_commands::chat_poke,
            tool_commands::chat_sxs_select,
            tool_commands::voice_catalog,
            tool_commands::voice_catalog_filters,
            tool_commands::voice_available_voices,
            tool_commands::voice_pipeline_profiles,
            tool_commands::voice_pipeline_profile_select,
            tool_commands::voice_custom_voices_list,
            tool_commands::voice_custom_voice_rename,
            tool_commands::voice_custom_voice_delete,
            tool_commands::voice_active_voice_get,
            tool_commands::voice_active_voice_save,
            tool_commands::voice_onboarding_reset,
            tool_commands::email_mailbox,
            tool_commands::email_owner_candidates,
            tool_commands::mail_challenge_create,
            tool_commands::mail_challenge_verify,
            tool_commands::mailbox_create,
            tool_commands::mailbox_list,
            tool_commands::mailbox_get,
            tool_commands::email_mailbox_setup,
            tool_commands::email_threads_list,
            tool_commands::email_thread_get,
            tool_commands::email_message_get,
            tool_commands::email_message_attachment,
            tool_commands::calendar_list,
            tool_commands::calendar_get,
            tool_commands::calendar_create,
            tool_commands::search_query,
            tool_commands::commitments_list,
            tool_commands::commitments_confirm,
            tool_commands::mcp_summary,
            tool_commands::entities_list,
            tool_commands::mail_sync,
            tool_commands::mail_send,
            tool_commands::mail_sent_list,
            tool_commands::mail_sent_get,
            tool_commands::mail_delete,
            tool_commands::mail_synced_list,
            tool_commands::mail_synced_get,
            tool_commands::imessage_sync,
            tool_commands::imessage_list,
            tool_commands::imessage_get,
            tool_commands::imessage_send,
            tool_commands::imessage_sent_list,
            tool_commands::imessage_sent_get,
            tool_commands::contacts_sync,
            tool_commands::contacts_list,
            tool_commands::contacts_get,
            tool_commands::contacts_search,
            tool_commands::contacts_create,
            tool_commands::contacts_update,
            tool_commands::contacts_delete,
            tool_commands::location_record,
            tool_commands::location_list,
            tool_commands::location_get,
            tool_commands::notes_sync,
            tool_commands::notes_list,
            tool_commands::notes_get,
            tool_commands::notes_create,
            tool_commands::notes_append,
            tool_commands::notes_delete,
            tool_commands::task_create,
            tool_commands::task_list,
            tool_commands::task_get,
            tool_commands::task_update,
            tool_commands::task_run,
            tool_commands::task_run_force,
            tool_commands::task_draft,
            tool_commands::task_execute,
            tool_commands::task_reject,
            tool_commands::task_resume,
            tool_commands::task_cancel,
            tool_commands::plan_draft,
            tool_commands::plan_get,
            tool_commands::plan_current,
            tool_commands::plan_replan,
            tool_commands::swarm_create,
            tool_commands::swarm_fanout,
            tool_commands::swarm_get,
            tool_commands::timer_create,
            tool_commands::timer_list,
            tool_commands::timer_delete,
            tool_commands::device_reminders_list,
            tool_commands::device_actions_create,
            tool_commands::device_reminder_set,
            tool_commands::device_action_mark_rejected,
            tool_commands::device_action_refresh,
            tool_commands::device_actions_list,
            tool_commands::device_action_get,
            loop_commands::loop_start,
            loop_commands::loop_get,
            loop_commands::loop_resume,
            loop_commands::loop_cancel,
            loop_commands::loop_list,
            loop_commands::research_start,
            loop_commands::research_get,
            session_commands::session_create,
            session_commands::session_list,
            session_commands::session_get,
            session_commands::session_send,
            session_commands::session_send_stream,
            session_commands::session_delete,
            session_commands::session_list_including_archived,
            session_commands::session_pin,
            session_commands::session_unpin,
            session_commands::session_archive,
            session_commands::session_unarchive,
            session_commands::session_rename,
            gateway_lifecycle::gateway_status,
            gateway_lifecycle::gateway_restart,
            settings_commands::settings_get,
            settings_commands::settings_pick_directory,
            settings_commands::settings_save_working_dir,
            settings_commands::settings_clear_working_dir,
            settings_commands::settings_key_status,
            settings_commands::settings_key_save,
            settings_commands::settings_key_remove,
            settings_commands::device_authorization,
            settings_commands::device_authorization_request,
            tool_commands::effect_list,
            tool_commands::effect_get,
            tool_commands::effect_reconcile,
            tool_commands::effect_verify,
            tool_commands::execution_list,
            tool_commands::execution_get,
            tool_commands::execution_transition,
            tool_commands::inbox_list,
            tool_commands::inbox_get,
            tool_commands::inbox_ack,
            tool_commands::approvals_list,
            tool_commands::approvals_get,
            tool_commands::approvals_editable_message,
            tool_commands::approvals_edit_message,
            tool_commands::outbox_list,
            tool_commands::outbox_get,
            tool_commands::outbox_deliver,
            tool_commands::outbox_requeue,
            tool_commands::outbox_schedule,
            tool_commands::policies_versions_list,
            tool_commands::mandates_list,
            tool_commands::mandates_get,
            tool_commands::assignment_list,
            tool_commands::assignment_get,
            tool_commands::assignment_takeover,
            tool_commands::evidence_list,
            tool_commands::evidence_get,
            tool_commands::evidence_export
        ])
        .setup(|_app| {
            #[cfg(not(test))]
            {
                // R4 Q-R4-08(a): copy the bundled model into the
                // cache first, so the gateway started below finds
                // it on first run. Never blocks startup.
                model_bundle::ensure_model_bundle(_app.handle());
                spotlight::register_spotlight_window(_app.handle());
                gateway_lifecycle::setup(_app.handle());
            }
            Ok(())
        })
        .build(tauri::generate_context!())
        .expect("error while running tauri application");
    app.run(|handle, event| {
        if let tauri::RunEvent::Exit = event {
            if let Some(lifecycle) = handle.try_state::<gateway_lifecycle::GatewayLifecycle>() {
                lifecycle.stop_owned();
            }
        }
    });
}
