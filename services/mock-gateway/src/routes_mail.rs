//! Mail routes: /api/email (19).
//!
//! The handlers moved here from `server.rs` (FU-5 S-9h, the last
//! batch of the server.rs split). After this batch `server.rs`
//! contains ZERO route registrations: the 13 mail routes were the
//! last handlers left there (the other 234 routes already point
//! at `crate::routes_*` modules; the single `Router::new()` chain
//! stays in `server.rs`).
//!
//! No `//!` directory lines move with this batch: `server.rs` has
//! zero `//! - ` lines (27 prose `//!` lines stay there); the
//! directory-line total stays 32 (misc 1 + files 13 + chat 9 +
//! loop 1 + approvals 8). The "59" tracked in S-0..S-9e was a
//! mistake (it mixed server.rs's total `//!` count, prose
//! included, with the modules' moved directory lines).
//!
//! The "Email read surface" section comment stays in `server.rs`:
//! it also covers the staying loop helpers `email_rendered` and
//! `email_error_text` (called by staying loop code at ~1343/1387
//! and ~1348/1392).
//!
//! Staying in `server.rs` (frozen-pattern rule: called by staying
//! code or by already-moved modules): `effect_for_approval`,
//! `create_execution_with_binding`, `create_write_mandate`,
//! `ledger_entry`, `ledger_entry_finish`,
//! `consume_bound_approval_for_effect`, `start_bound_effect`,
//! `current_policy_version_id` + `LedgerOutcome` /
//! `LedgerEntryDecision` (all already `pub(crate)` -- no
//! visibility change was needed in this batch). The moved code
//! imports them BY NAME from `crate::server`, the
//! routes_notes.rs / routes_data.rs pattern for the identical
//! 6b write flow, so the moved handlers stay byte-identical
//! modulo `pub(crate)`. `create_write_mandate` /
//! `start_bound_effect` have no staying callers in `server.rs`
//! itself, but already-moved routes_notes / routes_data /
//! routes_tasks / routes_files / routes_engineering /
//! routes_loop call them via `crate::server::`.
//!
//! Every `AppState` field the moved code touches (`approvals`,
//! `mail_source`, `origin_device_id`, `sqlite`) was already
//! `pub(crate)`; `sqlite_is_broken` is `pub fn`, `sqlite_mode`
//! is `pub(crate) fn`.
//!
//! Import trims in `server.rs` (each provably unused after the
//! move): `extract::State`, `clamp_limit`, `DeleteQuery`,
//! `sqlite_error_response`, `sqlite_not_configured`.
//! `bad_request` / `now_ms` / `MailError` / `MailSource` /
//! `UnavailableMailSource` / `Json` / `StatusCode` /
//! `IntoResponse` stay (staying uses counted by hand).

use std::sync::Arc;

use agent_desktop::approval::ApprovalStatus;
use axum::{
    extract::State,
    http::StatusCode,
    response::IntoResponse,
    Json,
};
use serde::{Deserialize, Serialize};

use crate::mail_source::{clamp_limit, MailError};
use crate::routes_common::{
    bad_request, now_ms, sqlite_error_response, sqlite_not_configured, DeleteQuery,
};
use crate::server::{
    consume_bound_approval_for_effect, create_execution_with_binding, create_write_mandate,
    current_policy_version_id, effect_for_approval, ledger_entry, ledger_entry_finish,
    start_bound_effect, AppState, LedgerEntryDecision, LedgerOutcome,
};
use crate::sqlite_store::{self, StateBackend};


pub(crate) fn mail_error_response(err: MailError, not_found_what: &'static str) -> axum::response::Response {
    match err {
        MailError::NotFound(_) => (
            StatusCode::NOT_FOUND,
            Json(serde_json::json!({ "error": format!("unknown {not_found_what}") })),
        )
            .into_response(),
        MailError::Unavailable(reason) => (
            StatusCode::NOT_IMPLEMENTED,
            Json(serde_json::json!({ "error": reason })),
        )
            .into_response(),
        MailError::Denied => (
            StatusCode::FORBIDDEN,
            Json(serde_json::json!({ "error": "mail automation denied" })),
        )
            .into_response(),
        MailError::Upstream(_) => (
            StatusCode::BAD_GATEWAY,
            Json(serde_json::json!({ "error": "mail source error" })),
        )
            .into_response(),
        // D1-6b-1: same 502 as any other upstream
        // failure on the read paths; the send route
        // matches on the variant itself, not the status.
        MailError::NotRunning => (
            StatusCode::BAD_GATEWAY,
            Json(serde_json::json!({ "error": "mail source error" })),
        )
            .into_response(),
        // Q-W1-03: the API carries the same timeout
        // phase the gateway log reports.
        MailError::Timeout(phase) => (
            StatusCode::BAD_GATEWAY,
            Json(serde_json::json!({ "error": "mail source error", "phase": phase })),
        )
            .into_response(),
    }
}

pub(crate) async fn email_mailbox(State(state): State<AppState>) -> impl IntoResponse {
    match state.mail_source.mailbox() {
        Ok(info) => Json(serde_json::to_value(info).unwrap_or(serde_json::Value::Null)).into_response(),
        Err(err) => mail_error_response(err, "mailbox"),
    }
}

/// B2-1 (Q-B2-01 (a)): list owner candidates — one
/// per address of every configured Mail.app account.
/// Read-only, no approval, no Effect, no event (the
/// batch-1 read precedent). Sorted by address here so
/// every source benefits, whatever order its own
/// enumeration returns.
pub(crate) async fn email_owner_candidates(State(state): State<AppState>) -> impl IntoResponse {
    match state.mail_source.owner_candidates() {
        Ok(mut candidates) => {
            candidates.sort_by(|a, b| a.address.cmp(&b.address));
            Json(serde_json::to_value(candidates).unwrap_or(serde_json::Value::Null)).into_response()
        }
        Err(err) => mail_error_response(err, "owner candidates"),
    }
}

pub(crate) async fn email_mailbox_setup(State(state): State<AppState>) -> impl IntoResponse {
    match state.mail_source.setup() {
        Ok(info) => Json(serde_json::to_value(info).unwrap_or(serde_json::Value::Null)).into_response(),
        Err(err) => mail_error_response(err, "mailbox"),
    }
}

#[derive(Debug, Deserialize)]
pub(crate) struct EmailThreadsQuery {
    limit: Option<usize>,
    offset: Option<usize>,
}

pub(crate) async fn email_threads_list(
    State(state): State<AppState>,
    axum::extract::Query(query): axum::extract::Query<EmailThreadsQuery>,
) -> impl IntoResponse {
    let limit = clamp_limit(query.limit);
    let offset = query.offset.unwrap_or(0);
    match state.mail_source.threads(limit, offset) {
        Ok(threads) => Json(serde_json::to_value(threads).unwrap_or(serde_json::Value::Null)).into_response(),
        Err(err) => mail_error_response(err, "threads"),
    }
}

pub(crate) async fn email_thread_get(
    State(state): State<AppState>,
    axum::extract::Path(thread_id): axum::extract::Path<String>,
) -> impl IntoResponse {
    match state.mail_source.thread(&thread_id) {
        Ok(thread) => Json(serde_json::to_value(thread).unwrap_or(serde_json::Value::Null)).into_response(),
        Err(err) => mail_error_response(err, "thread"),
    }
}

pub(crate) async fn email_message_get(
    State(state): State<AppState>,
    axum::extract::Path(message_id): axum::extract::Path<String>,
) -> impl IntoResponse {
    match state.mail_source.message(&message_id) {
        Ok(message) => Json(serde_json::to_value(message).unwrap_or(serde_json::Value::Null)).into_response(),
        Err(err) => mail_error_response(err, "message"),
    }
}

pub(crate) async fn email_attachment_get(
    State(state): State<AppState>,
    axum::extract::Path((message_id, index)): axum::extract::Path<(String, usize)>,
) -> impl IntoResponse {
    match state.mail_source.attachment(&message_id, index) {
        Ok(data) => {
            let mut headers = axum::http::HeaderMap::new();
            headers.insert(
                axum::http::header::CONTENT_TYPE,
                axum::http::HeaderValue::from_str(&data.content_type)
                    .unwrap_or_else(|_| axum::http::HeaderValue::from_static("application/octet-stream")),
            );
            headers.insert(
                axum::http::header::CONTENT_DISPOSITION,
                axum::http::HeaderValue::from_str(&format!("attachment; filename=\"{}\"", data.filename))
                    .unwrap_or_else(|_| axum::http::HeaderValue::from_static("attachment")),
            );
            (headers, axum::body::Bytes::from(data.bytes)).into_response()
        }
        Err(err) => mail_error_response(err, "attachment"),
    }
}

// --- D1-6a: mail incremental sync + calendar read-only ---
//
// Mail sync is a manual trigger only: POST
// /api/email/sync reads the inbox window from the
// MailSource (AppleScript on macOS, Mock in tests,
// Unavailable → 501 on non-macOS) and records new
// messages into SQLite (v10 mail_messages). No Effect,
// no approval, no Outbox — fact recording (red line
// 3). The fetch runs outside the SQLite lock
// (osascript calls must not hold it); the write is one
// transaction (rows + events + cursor).
pub(crate) async fn email_sync(State(state): State<AppState>) -> impl IntoResponse {
    if state.sqlite_is_broken() {
        return sqlite_error_response();
    }
    let Some(sqlite) = &state.sqlite else {
        return sqlite_not_configured();
    };
    if state.sqlite_mode() != StateBackend::Sqlite {
        return sqlite_not_configured();
    }
    let messages = match crate::mail_sync::fetch_window(state.mail_source.as_ref()) {
        Ok(messages) => messages,
        Err(err) => return mail_error_response(err, "sync"),
    };
    // R2: the mailbox owner's address, best-effort,
    // for promise-edge parties (Deviation D-1). A
    // failed lookup only skips promise edges — the
    // sync itself still runs.
    let owner_email = state
        .mail_source
        .mailbox()
        .ok()
        .and_then(|info| info.address);
    let mut conn = sqlite.lock().expect("sqlite lock");
    match crate::mail_sync::record_sync(
        &mut conn,
        &messages,
        crate::mail_sync::MAIL_SOURCE_ID,
        &state.origin_device_id,
        owner_email.as_deref(),
    ) {
        Ok(result) => {
            // R3: new chunks may lack vectors — wake
            // the vector backfill (no-op while one is
            // running, no-op without a loaded model).
            crate::vector_backfill::spawn_vector_backfill(&state);
            Json(serde_json::to_value(result).unwrap_or(serde_json::Value::Null)).into_response()
        }
        Err(detail) => {
            eprintln!("warning: mail sync failed ({detail})");
            sqlite_error_response()
        }
    }
}

// --- D1-6b-1: real mail send + sent readers ---
//
// POST /api/email/send is the one real write in 6b:
// a digest-bound, Mandate-bound, Effect-recorded send
// through Mail.app. "Sent" means Mail.app accepted the
// message, never that it was delivered (Q-D1-6b-06).
// No loop write tools (Q-D1-6b-25); the Mock
// /connectors/mail/send route is untouched.
//
// Route order (the E2-A V1 lesson): source-connected
// check first, then the idempotency replay check
// BEFORE planning a new Effect, then plan (reusing a
// planned row with the same approval_id when one
// exists), consume the bound approval, execute, and
// finish. The digest is checked BEFORE planning, so a
// mismatch leaves no orphaned planned row.
//
// Evidence: there is no readback in 6b-1 — Sent
// mailbox re-check needs a native_id the script may
// not return (Q-D1-6b-08), so `write_time_observation`
// has no ("mail", "send") arm and no Evidence row is
// written; verify stays 409 `effect_no_readback`. The
// sent-N row + `mail.sent` event are the audit trail;
// a readback is a later batch's work, never faked here.

/// D1-6b-1 (Q-D1-6b-24): a disconnected mail-source
/// rejects new writes. Read paths are unaffected. A
/// missing Registry row (seed never ran) is not a
/// disconnect — the write proceeds.
pub(crate) fn mail_source_disconnected(state: &AppState) -> bool {
    let Some(sqlite) = &state.sqlite else {
        return false;
    };
    let Ok(conn) = sqlite.lock() else {
        return false;
    };
    matches!(
        sqlite_store::get_source(&conn, crate::mail_sync::MAIL_SOURCE_ID),
        Ok(Some(row)) if row.status == "disconnected"
    )
}

#[derive(Debug, Deserialize)]
pub(crate) struct EmailSendDto {
    // All four validated fields are Option so a missing
    // field is the route's own 400 (not the extractor's
    // 422): "no key → 400" must hold however the client
    // forgets the key. LOCAL DEFINITION (plan §2).
    to: Option<Vec<String>>,
    subject: Option<String>,
    body: Option<String>,
    idempotency_key: Option<String>,
    tool_call_id: Option<String>,
}

pub(crate) fn sent_row_response(
    row: &crate::mail_send::SentMessageRow,
    replayed: bool,
) -> axum::response::Response {
    let mut value = serde_json::to_value(row).unwrap_or(serde_json::Value::Null);
    if let Some(obj) = value.as_object_mut() {
        obj.insert("replayed".to_string(), serde_json::Value::Bool(replayed));
    }
    Json(value).into_response()
}

pub(crate) async fn email_send(
    State(state): State<AppState>,
    Json(req): Json<EmailSendDto>,
) -> impl IntoResponse {
    if state.sqlite_is_broken() {
        return sqlite_error_response();
    }
    let Some(sqlite) = &state.sqlite else {
        return sqlite_not_configured();
    };
    if state.sqlite_mode() != StateBackend::Sqlite {
        return sqlite_not_configured();
    }
    // 1. Validate the DTO: empty to / subject / body /
    // idempotency_key → 400. Plain-text send, no
    // attachments.
    let Some(to_raw) = req.to else {
        return bad_request("to is required");
    };
    let Some(subject) = req.subject.filter(|s| !s.is_empty()) else {
        return bad_request("subject must not be empty");
    };
    let Some(body) = req.body.filter(|s| !s.is_empty()) else {
        return bad_request("body must not be empty");
    };
    let Some(idempotency_key) = req.idempotency_key.filter(|k| !k.trim().is_empty()) else {
        return bad_request("idempotency_key is required");
    };
    let recipients = crate::mail_send::normalize_recipients(&to_raw);
    if recipients.is_empty() {
        return bad_request("to must contain at least one recipient");
    }
    let body_hash = crate::mail_send::mail_body_hash(&body);
    let digest = crate::operation_binding::mail_send_digest(&recipients, &subject, &body_hash);
    // 2. Disconnected source rejects new writes (409).
    if mail_source_disconnected(&state) {
        return (
            StatusCode::CONFLICT,
            Json(serde_json::json!({ "error": "source_disconnected" })),
        )
            .into_response();
    }
    // 3. Idempotency replay BEFORE planning a new Effect:
    // same key + same content → 200 original row, no
    // second send, no second Effect; same key +
    // different content → 409.
    {
        let conn = sqlite.lock().expect("sqlite lock");
        match crate::mail_send::find_by_idempotency_key(&conn, &idempotency_key) {
            Ok(Some(existing)) => {
                if existing.to_json == crate::mail_send::recipients_json(&recipients)
                    && existing.subject == subject
                    && existing.body_hash == body_hash
                {
                    return sent_row_response(&existing, true);
                }
                return (
                    StatusCode::CONFLICT,
                    Json(serde_json::json!({ "error": "idempotency_key_conflict" })),
                )
                    .into_response();
            }
            Ok(None) => {}
            Err(detail) => {
                eprintln!("warning: mail send idempotency lookup failed ({detail})");
                return sqlite_error_response();
            }
        }
    }
    // 4. Approval peek (read-only, nothing burned): the
    // digest is checked BEFORE planning, so a mismatch
    // leaves no orphaned planned row and the approval
    // stays unconsumed for a correct retry (SD3).
    let Some(approval_id) = req.tool_call_id.clone() else {
        return (
            StatusCode::FORBIDDEN,
            Json(serde_json::json!({ "error": "approval_required" })),
        )
            .into_response();
    };
    {
        let approvals = state.approvals.lock().expect("approval lock");
        let Some(record) = approvals.get(&approval_id) else {
            return (
                StatusCode::FORBIDDEN,
                Json(serde_json::json!({ "error": "approval_required" })),
            )
                .into_response();
        };
        if record.tool != "mail.send" {
            return (
                StatusCode::FORBIDDEN,
                Json(serde_json::json!({ "error": "approval_required" })),
            )
                .into_response();
        }
        if record.status == ApprovalStatus::Rejected {
            return (
                StatusCode::FORBIDDEN,
                Json(serde_json::json!({ "error": "approval_rejected" })),
            )
                .into_response();
        }
        if record.status != ApprovalStatus::Approved {
            return (
                StatusCode::FORBIDDEN,
                Json(serde_json::json!({ "error": "approval_required" })),
            )
                .into_response();
        }
        if record.consumed {
            return (
                StatusCode::CONFLICT,
                Json(serde_json::json!({ "error": "approval_already_consumed" })),
            )
                .into_response();
        }
        match record.operation_digest.as_deref() {
            // A tool-only approval can never authorize a
            // digest-bound write.
            None => {
                return (
                    StatusCode::FORBIDDEN,
                    Json(serde_json::json!({ "error": "approval_binding_mismatch" })),
                )
                    .into_response();
            }
            Some(bound) if bound != digest => {
                return (
                    StatusCode::CONFLICT,
                    Json(serde_json::json!({ "error": "approval_digest_mismatch" })),
                )
                    .into_response();
            }
            _ => {}
        }
    }
    // 5. Reuse-or-plan (E2-A V1): a planned row with the
    // same approval_id — a previous attempt that planned
    // then failed to consume — is reused, never
    // duplicated. Otherwise build the write Execution +
    // single-tool Mandate (Q-D1-6b-23) and plan through
    // the shared ledger entry. The adapter fallback is
    // NOT used for 6b writes.
    let (execution_id, effect) = match effect_for_approval(&state, &approval_id, Some(&digest)) {
        Some(effect) => match effect.status.as_str() {
            "planned" | "authorized" => {
                let Some(execution_id) = effect.execution_id.clone() else {
                    return (
                        StatusCode::CONFLICT,
                        Json(serde_json::json!({ "error": "effect_idempotency_unavailable" })),
                    )
                        .into_response();
                };
                (execution_id, effect)
            }
            "succeeded" => {
                // Terminal with an unconsumed approval
                // should not happen (consume precedes
                // terminal), but a succeeded replay is
                // still the original row, never a resend.
                let conn = sqlite.lock().expect("sqlite lock");
                match crate::mail_send::find_by_idempotency_key(&conn, &idempotency_key) {
                    Ok(Some(existing)) => return sent_row_response(&existing, true),
                    _ => {
                        return (
                            StatusCode::CONFLICT,
                            Json(serde_json::json!({ "error": "effect_terminal", "effect_id": effect.effect_id, "status": effect.status })),
                        )
                            .into_response();
                    }
                }
            }
            _ => {
                return (
                    StatusCode::CONFLICT,
                    Json(serde_json::json!({ "error": "effect_not_ready", "effect_id": effect.effect_id, "status": effect.status })),
                )
                    .into_response();
            }
        },
        None => {
            let execution = create_execution_with_binding(&state, None, None, None, None, None);
            create_write_mandate(&state, &execution.execution_id, "mail.send");
            match ledger_entry(
                &state,
                Some(execution.execution_id.clone()),
                "mail",
                "send",
                &idempotency_key,
                Some(digest.clone()),
                Some(approval_id.clone()),
            ) {
                LedgerEntryDecision::Entered(entry) => (entry.execution_id, entry.effect),
                LedgerEntryDecision::Replay(other) => {
                    let conn = sqlite.lock().expect("sqlite lock");
                    match crate::mail_send::find_by_idempotency_key(&conn, &idempotency_key) {
                        Ok(Some(existing)) => return sent_row_response(&existing, true),
                        _ => {
                            return (
                                StatusCode::CONFLICT,
                                Json(serde_json::json!({ "error": "effect_idempotency_replay", "effect_id": other.effect_id, "status": other.status })),
                            )
                                .into_response();
                        }
                    }
                }
                LedgerEntryDecision::Blocked(other) => {
                    return (
                        StatusCode::CONFLICT,
                        Json(serde_json::json!({ "error": "effect_idempotency_blocked", "effect_id": other.effect_id, "status": other.status })),
                    )
                        .into_response();
                }
            }
        }
    };
    // 6. Consume the bound approval (binding + push to
    // authorized), then drive the Effect to started.
    if let Err(response) = consume_bound_approval_for_effect(
        &state,
        "mail.send",
        &req.tool_call_id,
        &digest,
        Some(&effect.effect_id),
    ) {
        return *response;
    }
    if let Err(response) = start_bound_effect(&state, &effect) {
        return *response;
    }
    // 7. Execute outside the SQLite lock: the AppleScript
    // call can take up to 30 s. Same spawn_blocking shape
    // as device_set. The send inputs are cloned for the
    // blocking task; the originals are still needed below
    // for the fact row.
    let source = Arc::clone(&state.mail_source);
    let send_recipients = recipients.clone();
    let send_subject = subject.clone();
    let send_body = body.clone();
    let send_result = tokio::task::spawn_blocking(move || {
        source.send(&send_recipients, &send_subject, &send_body)
    })
    .await;
    let outcome = match send_result {
        Ok(result) => result,
        Err(_) => Err(MailError::Timeout("send")),
    };
    let policy_version = current_policy_version_id(&state).unwrap_or_default();
    match outcome {
        Ok(sent) => {
            // Record the fact row + mail.sent event in one
            // transaction FIRST, then finish the Effect:
            // a succeeded Effect must never exist without
            // its fact row.
            let sent_ms = now_ms() as i64;
            let mut conn = sqlite.lock().expect("sqlite lock");
            match crate::mail_send::record_sent(
                &mut conn,
                sent.native_id.as_deref(),
                &idempotency_key,
                &recipients,
                &subject,
                &body_hash,
                sent_ms,
                &effect.effect_id,
                &execution_id,
                &policy_version,
                &state.origin_device_id,
            ) {
                Ok(row) => {
                    drop(conn);
                    match ledger_entry_finish(&state, &effect.effect_id, LedgerOutcome::Succeeded) {
                        Ok(_) => sent_row_response(&row, false),
                        Err(_) => {
                            eprintln!(
                                "warning: mail send effect finish failed for {}",
                                effect.effect_id
                            );
                            (
                                StatusCode::INTERNAL_SERVER_ERROR,
                                Json(serde_json::json!({ "error": "effect_transition_failed" })),
                            )
                                .into_response()
                        }
                    }
                }
                Err(detail) => {
                    // A UNIQUE-key race (a concurrent send
                    // with the same key won the row): the
                    // mail content was sent, so the existing
                    // row is the replay, never a second row.
                    drop(conn);
                    let conn = sqlite.lock().expect("sqlite lock");
                    match crate::mail_send::find_by_idempotency_key(&conn, &idempotency_key) {
                        Ok(Some(existing))
                            if existing.to_json
                                == crate::mail_send::recipients_json(&recipients)
                                && existing.subject == subject
                                && existing.body_hash == body_hash =>
                        {
                            drop(conn);
                            let _ = ledger_entry_finish(
                                &state,
                                &effect.effect_id,
                                LedgerOutcome::Succeeded,
                            );
                            sent_row_response(&existing, true)
                        }
                        _ => {
                            eprintln!("warning: mail send record failed ({detail})");
                            let _ = ledger_entry_finish(
                                &state,
                                &effect.effect_id,
                                LedgerOutcome::Failed,
                            );
                            (
                                StatusCode::CONFLICT,
                                Json(serde_json::json!({ "error": "idempotency_key_conflict" })),
                            )
                                .into_response()
                        }
                    }
                }
            }
        }
        Err(err) => {
            // Only a killed/ambiguous script run is
            // Unknown (P0-R): Mail.app may or may not
            // have sent the message, so an
            // unknown_requires_reconciliation Inbox row
            // is opened by the transition itself. Every
            // other gateway-side failure is Failed.
            let (status, error, outcome) = match err {
                MailError::Timeout(_) => (
                    StatusCode::BAD_GATEWAY,
                    "mail source error",
                    LedgerOutcome::Unknown,
                ),
                MailError::NotRunning => (
                    StatusCode::BAD_GATEWAY,
                    "Mail is not running",
                    LedgerOutcome::Failed,
                ),
                MailError::Denied => (
                    StatusCode::FORBIDDEN,
                    "mail automation denied",
                    LedgerOutcome::Failed,
                ),
                MailError::Unavailable(reason) => {
                    let _ = ledger_entry_finish(&state, &effect.effect_id, LedgerOutcome::Failed);
                    return (
                        StatusCode::NOT_IMPLEMENTED,
                        Json(serde_json::json!({ "error": reason, "effect_id": effect.effect_id })),
                    )
                        .into_response();
                }
                _ => (
                    StatusCode::BAD_GATEWAY,
                    "mail source error",
                    LedgerOutcome::Failed,
                ),
            };
            let _ = ledger_entry_finish(&state, &effect.effect_id, outcome);
            (
                status,
                Json(serde_json::json!({ "error": error, "effect_id": effect.effect_id })),
            )
                .into_response()
        }
    }
}

pub(crate) async fn email_sent_list(State(state): State<AppState>) -> impl IntoResponse {
    if state.sqlite_is_broken() {
        return sqlite_error_response();
    }
    let Some(sqlite) = &state.sqlite else {
        return sqlite_not_configured();
    };
    if state.sqlite_mode() != StateBackend::Sqlite {
        return sqlite_not_configured();
    }
    let conn = sqlite.lock().expect("sqlite lock");
    match crate::mail_send::list_sent_messages(&conn) {
        Ok(rows) => {
            Json(serde_json::to_value(rows).unwrap_or(serde_json::Value::Null)).into_response()
        }
        Err(detail) => {
            eprintln!("warning: sent list failed ({detail})");
            sqlite_error_response()
        }
    }
}

pub(crate) async fn email_sent_get(
    State(state): State<AppState>,
    axum::extract::Path(sent_id): axum::extract::Path<String>,
) -> impl IntoResponse {
    if state.sqlite_is_broken() {
        return sqlite_error_response();
    }
    let Some(sqlite) = &state.sqlite else {
        return sqlite_not_configured();
    };
    if state.sqlite_mode() != StateBackend::Sqlite {
        return sqlite_not_configured();
    }
    let conn = sqlite.lock().expect("sqlite lock");
    match crate::mail_send::get_sent_message(&conn, &sent_id) {
        Ok(Some(row)) => {
            Json(serde_json::to_value(row).unwrap_or(serde_json::Value::Null)).into_response()
        }
        Ok(None) => (
            StatusCode::NOT_FOUND,
            Json(serde_json::json!({ "error": "unknown sent message" })),
        )
            .into_response(),
        Err(detail) => {
            eprintln!("warning: sent get failed ({detail})");
            sqlite_error_response()
        }
    }
}

/// D1-6b-3 (Q-D1-6b-12/13/15/22/23/24): delete one
/// message — Trash only, never purge. `{message_id}` is
/// a local `mail-N` or a native id; the digest binds
/// the resolved native id. Tombstone only: the row is
/// never hard-deleted (a hard delete would resurrect
/// the mail on next sync — the `(source_id, native_id)`
/// UNIQUE dedupe). A re-delete of a tombstoned row
/// returns 200 with the current row and no second event,
/// no second Effect. Deleting never-synced mail is
/// allowed (Q-D1-6b-15): the real-mailbox delete
/// executes, no empty fact row is created, and the
/// response is the minimal delete record below.
/// D1-6b-3: one delete outcome (LOCAL DEFINITION).
/// `message_id` is the local `mail-N` when the message
/// was synced, `None` when the deleted mail was never
/// synced (Q-D1-6b-15: no empty fact row). `effect_id`
/// is `None` only on a tombstone replay whose original
/// Effect could not be found (the row carries no
/// effect id).
#[derive(Debug, Serialize)]
pub(crate) struct MailDeleteResponse {
    message_id: Option<String>,
    source_id: String,
    native_id: String,
    deleted: bool,
    effect_id: Option<String>,
    replayed: bool,
}

pub(crate) fn delete_response(
    row: Option<&crate::mail_sync::MailMessageRow>,
    native_id: &str,
    effect_id: Option<String>,
    replayed: bool,
) -> axum::response::Response {
    Json(MailDeleteResponse {
        message_id: row.map(|r| r.message_id.clone()),
        source_id: crate::mail_sync::MAIL_SOURCE_ID.to_string(),
        native_id: native_id.to_string(),
        deleted: true,
        effect_id,
        replayed,
    })
    .into_response()
}

/// The succeeded delete Effect for one native id, when
/// one exists (the replay branch's effect id — the
/// tombstoned row itself carries no effect id).
pub(crate) fn delete_effect_id_for(conn: &rusqlite::Connection, native_id: &str) -> Option<String> {
    sqlite_store::list_effects(conn).ok().and_then(|effects| {
        effects
            .into_iter()
            .find(|e| {
                e.capability == "mail"
                    && e.operation == "delete"
                    && e.scope == native_id
                    && e.status == "succeeded"
            })
            .map(|e| e.effect_id)
    })
}

pub(crate) async fn email_message_delete(
    State(state): State<AppState>,
    axum::extract::Path(message_id): axum::extract::Path<String>,
    axum::extract::Query(query): axum::extract::Query<DeleteQuery>,
) -> impl IntoResponse {
    if state.sqlite_is_broken() {
        return sqlite_error_response();
    }
    let Some(sqlite) = &state.sqlite else {
        return sqlite_not_configured();
    };
    if state.sqlite_mode() != StateBackend::Sqlite {
        return sqlite_not_configured();
    }
    // 1. Resolve the id: local `mail-N` first, then a row
    // by native id, then a bare numeric native id (a
    // never-synced message). Anything else is unknown.
    let (row, native_id) = {
        let conn = sqlite.lock().expect("sqlite lock");
        match crate::mail_sync::resolve_delete_target(&conn, &message_id) {
            Ok(Some(resolved)) => resolved,
            Ok(None) => {
                return (
                    StatusCode::NOT_FOUND,
                    Json(serde_json::json!({ "error": "unknown message" })),
                )
                    .into_response();
            }
            Err(detail) => {
                eprintln!("warning: mail delete resolve failed ({detail})");
                return sqlite_error_response();
            }
        }
    };
    let digest = crate::operation_binding::mail_delete_digest(&native_id);
    // 2. Disconnected source rejects new writes (409).
    if mail_source_disconnected(&state) {
        return (
            StatusCode::CONFLICT,
            Json(serde_json::json!({ "error": "source_disconnected" })),
        )
            .into_response();
    }
    // 3. Tombstone check BEFORE planning a new Effect: an
    // already-tombstoned row is the replay — 200 current
    // row, no second event, no second Effect.
    if let Some(row) = &row {
        if row.deleted {
            let conn = sqlite.lock().expect("sqlite lock");
            let effect_id = delete_effect_id_for(&conn, &native_id);
            return delete_response(Some(row), &native_id, effect_id, true);
        }
    }
    // 4. Approval peek (read-only, nothing burned): the
    // digest is checked BEFORE planning, so a mismatch
    // leaves no orphaned planned row and the approval
    // stays unconsumed for a correct retry (the 6b-1
    // SD3 shape).
    let Some(approval_id) = query.tool_call_id.clone() else {
        return (
            StatusCode::FORBIDDEN,
            Json(serde_json::json!({ "error": "approval_required" })),
        )
            .into_response();
    };
    {
        let approvals = state.approvals.lock().expect("approval lock");
        let Some(record) = approvals.get(&approval_id) else {
            return (
                StatusCode::FORBIDDEN,
                Json(serde_json::json!({ "error": "approval_required" })),
            )
                .into_response();
        };
        if record.tool != "mail.delete" {
            return (
                StatusCode::FORBIDDEN,
                Json(serde_json::json!({ "error": "approval_required" })),
            )
                .into_response();
        }
        if record.status == ApprovalStatus::Rejected {
            return (
                StatusCode::FORBIDDEN,
                Json(serde_json::json!({ "error": "approval_rejected" })),
            )
                .into_response();
        }
        if record.status != ApprovalStatus::Approved {
            return (
                StatusCode::FORBIDDEN,
                Json(serde_json::json!({ "error": "approval_required" })),
            )
                .into_response();
        }
        if record.consumed {
            return (
                StatusCode::CONFLICT,
                Json(serde_json::json!({ "error": "approval_already_consumed" })),
            )
                .into_response();
        }
        match record.operation_digest.as_deref() {
            // A tool-only approval can never authorize a
            // digest-bound write.
            None => {
                return (
                    StatusCode::FORBIDDEN,
                    Json(serde_json::json!({ "error": "approval_binding_mismatch" })),
                )
                    .into_response();
            }
            Some(bound) if bound != digest => {
                return (
                    StatusCode::CONFLICT,
                    Json(serde_json::json!({ "error": "approval_digest_mismatch" })),
                )
                    .into_response();
            }
            _ => {}
        }
    }
    // 5. Reuse-or-plan (E2-A V1): a planned row with the
    // same approval_id — a previous attempt that planned
    // then failed to consume — is reused, never
    // duplicated. Otherwise build the write Execution +
    // single-tool Mandate (Q-D1-6b-23) and plan through
    // the shared ledger entry. The adapter fallback is
    // NOT used for 6b writes.
    let (execution_id, effect) = match effect_for_approval(&state, &approval_id, Some(&digest)) {
        Some(effect) => match effect.status.as_str() {
            "planned" | "authorized" => {
                let Some(execution_id) = effect.execution_id.clone() else {
                    return (
                        StatusCode::CONFLICT,
                        Json(serde_json::json!({ "error": "effect_idempotency_unavailable" })),
                    )
                        .into_response();
                };
                (execution_id, effect)
            }
            "succeeded" => {
                // Terminal with an unconsumed approval
                // should not happen (consume precedes
                // terminal), but a succeeded replay is
                // still the original row, never a re-delete.
                if let Some(row) = &row {
                    return delete_response(
                        Some(row),
                        &native_id,
                        Some(effect.effect_id.clone()),
                        true,
                    );
                }
                return (
                    StatusCode::CONFLICT,
                    Json(serde_json::json!({ "error": "effect_terminal", "effect_id": effect.effect_id, "status": effect.status })),
                )
                    .into_response();
            }
            _ => {
                return (
                    StatusCode::CONFLICT,
                    Json(serde_json::json!({ "error": "effect_not_ready", "effect_id": effect.effect_id, "status": effect.status })),
                )
                    .into_response();
            }
        },
        None => {
            let execution = create_execution_with_binding(&state, None, None, None, None, None);
            create_write_mandate(&state, &execution.execution_id, "mail.delete");
            match ledger_entry(
                &state,
                Some(execution.execution_id.clone()),
                "mail",
                "delete",
                &native_id,
                Some(digest.clone()),
                Some(approval_id.clone()),
            ) {
                LedgerEntryDecision::Entered(entry) => (entry.execution_id, entry.effect),
                LedgerEntryDecision::Replay(other) => {
                    if let Some(row) = &row {
                        return delete_response(
                            Some(row),
                            &native_id,
                            Some(other.effect_id.clone()),
                            true,
                        );
                    }
                    return (
                        StatusCode::CONFLICT,
                        Json(serde_json::json!({ "error": "effect_idempotency_replay", "effect_id": other.effect_id, "status": other.status })),
                    )
                        .into_response();
                }
                LedgerEntryDecision::Blocked(other) => {
                    return (
                        StatusCode::CONFLICT,
                        Json(serde_json::json!({ "error": "effect_idempotency_blocked", "effect_id": other.effect_id, "status": other.status })),
                    )
                        .into_response();
                }
            }
        }
    };
    // 6. Consume the bound approval (binding + push to
    // authorized), then drive the Effect to started.
    if let Err(response) = consume_bound_approval_for_effect(
        &state,
        "mail.delete",
        &query.tool_call_id,
        &digest,
        Some(&effect.effect_id),
    ) {
        return *response;
    }
    if let Err(response) = start_bound_effect(&state, &effect) {
        return *response;
    }
    // 7. Execute outside the SQLite lock: the AppleScript
    // call can take up to 30 s. Same spawn_blocking shape
    // as device_set and the 6b-1 send. The native id is
    // cloned for the blocking task; the resolved row is
    // still needed below for the tombstone.
    let source = Arc::clone(&state.mail_source);
    let delete_id = native_id.clone();
    let delete_result =
        tokio::task::spawn_blocking(move || source.delete(&delete_id)).await;
    let outcome = match delete_result {
        Ok(result) => result,
        Err(_) => Err(MailError::Timeout("delete")),
    };
    match outcome {
        Ok(()) => {
            // Record the tombstone + mail.deleted event in
            // one transaction FIRST, then finish the
            // Effect: a succeeded Effect must never exist
            // without its fact record. A never-synced
            // delete records the event alone (no empty
            // fact row, Q-D1-6b-15).
            let mut conn = sqlite.lock().expect("sqlite lock");
            let recorded = match &row {
                Some(row) => crate::mail_sync::tombstone_mail_message(
                    &mut conn,
                    &row.message_id,
                    &execution_id,
                    &state.origin_device_id,
                )
                .map(|_| ()),
                None => crate::mail_sync::record_deleted_no_row(
                    &mut conn,
                    &native_id,
                    &execution_id,
                    &state.origin_device_id,
                ),
            };
            match recorded {
                Ok(()) => {
                    drop(conn);
                    match ledger_entry_finish(&state, &effect.effect_id, LedgerOutcome::Succeeded) {
                        Ok(_) => delete_response(
                            row.as_ref(),
                            &native_id,
                            Some(effect.effect_id.clone()),
                            false,
                        ),
                        Err(_) => {
                            eprintln!(
                                "warning: mail delete effect finish failed for {}",
                                effect.effect_id
                            );
                            (
                                StatusCode::INTERNAL_SERVER_ERROR,
                                Json(serde_json::json!({ "error": "effect_transition_failed" })),
                            )
                                .into_response()
                        }
                    }
                }
                Err(detail) => {
                    eprintln!("warning: mail delete record failed ({detail})");
                    drop(conn);
                    let _ = ledger_entry_finish(&state, &effect.effect_id, LedgerOutcome::Failed);
                    sqlite_error_response()
                }
            }
        }
        Err(err) => {
            // Only a killed/ambiguous script run is
            // Unknown (P0-R): Mail.app may or may not
            // have moved the message, so an
            // unknown_requires_reconciliation Inbox row
            // is opened by the transition itself. A
            // lookup miss is Failed: the message is not
            // in any live mailbox, so there was nothing
            // to delete. Every other gateway-side failure
            // is Failed.
            let (status, error, outcome) = match err {
                MailError::Timeout(_) => (
                    StatusCode::BAD_GATEWAY,
                    "mail source error",
                    LedgerOutcome::Unknown,
                ),
                MailError::NotRunning => (
                    StatusCode::BAD_GATEWAY,
                    "Mail is not running",
                    LedgerOutcome::Failed,
                ),
                MailError::NotFound(_) => (
                    StatusCode::NOT_FOUND,
                    "unknown message",
                    LedgerOutcome::Failed,
                ),
                MailError::Denied => (
                    StatusCode::FORBIDDEN,
                    "mail automation denied",
                    LedgerOutcome::Failed,
                ),
                MailError::Unavailable(reason) => {
                    let _ = ledger_entry_finish(&state, &effect.effect_id, LedgerOutcome::Failed);
                    return (
                        StatusCode::NOT_IMPLEMENTED,
                        Json(serde_json::json!({ "error": reason, "effect_id": effect.effect_id })),
                    )
                        .into_response();
                }
                _ => (
                    StatusCode::BAD_GATEWAY,
                    "mail source error",
                    LedgerOutcome::Failed,
                ),
            };
            let _ = ledger_entry_finish(&state, &effect.effect_id, outcome);
            (
                status,
                Json(serde_json::json!({ "error": error, "effect_id": effect.effect_id })),
            )
                .into_response()
        }
    }
}

pub(crate) async fn email_synced_list(State(state): State<AppState>) -> impl IntoResponse {
    if state.sqlite_is_broken() {
        return sqlite_error_response();
    }
    let Some(sqlite) = &state.sqlite else {
        return sqlite_not_configured();
    };
    if state.sqlite_mode() != StateBackend::Sqlite {
        return sqlite_not_configured();
    }
    let conn = sqlite.lock().expect("sqlite lock");
    match crate::mail_sync::list_mail_messages(&conn, crate::mail_sync::MAIL_SOURCE_ID) {
        Ok(rows) => {
            Json(serde_json::to_value(rows).unwrap_or(serde_json::Value::Null)).into_response()
        }
        Err(detail) => {
            eprintln!("warning: synced list failed ({detail})");
            sqlite_error_response()
        }
    }
}

pub(crate) async fn email_synced_get(
    State(state): State<AppState>,
    axum::extract::Path(message_id): axum::extract::Path<String>,
) -> impl IntoResponse {
    if state.sqlite_is_broken() {
        return sqlite_error_response();
    }
    let Some(sqlite) = &state.sqlite else {
        return sqlite_not_configured();
    };
    if state.sqlite_mode() != StateBackend::Sqlite {
        return sqlite_not_configured();
    }
    let conn = sqlite.lock().expect("sqlite lock");
    match crate::mail_sync::get_mail_message(&conn, &message_id) {
        Ok(Some(row)) => {
            Json(serde_json::to_value(row).unwrap_or(serde_json::Value::Null)).into_response()
        }
        Ok(None) => (
            StatusCode::NOT_FOUND,
            Json(serde_json::json!({ "error": "unknown synced message" })),
        )
            .into_response(),
        Err(detail) => {
            eprintln!("warning: synced get failed ({detail})");
            sqlite_error_response()
        }
    }
}

// ============================================================================
// B2-2: owner challenges (Q-B2-04/11/12/13/14/21/22/23).
// A challenge is a one-time 6-digit code sent to a candidate address
// through the 6b-1 send, hash-compared on return. The code is
// generated server-side after the create approval is consumed and
// never stored, logged, or returned (red line 14): only its sha256
// lives in the `owner_challenges` fact table (v24). A verified
// challenge authorizes that candidate's mailbox writes for 10
// minutes (Q-B2-12) — the read side, `has_verified_challenge`, is
// a helper only; B2-3 is the first caller.
// ============================================================================

#[derive(Debug, Deserialize)]
pub(crate) struct OwnerChallengeCreateDto {
    candidate_id: Option<String>,
    idempotency_key: Option<String>,
    tool_call_id: Option<String>,
}

#[derive(Debug, Deserialize)]
pub(crate) struct OwnerChallengeVerifyDto {
    code: Option<String>,
    tool_call_id: Option<String>,
}

/// The create response: the approved shape
/// ({challenge_id, candidate_id, expires_ms, delivery:
/// "email"}) plus the send precedent's `replayed`
/// flag. No code_hash, no code, no address — the
/// response must not carry anything that lets a reader
/// verify guesses offline.
#[derive(Debug, Serialize)]
pub(crate) struct OwnerChallengeCreateResponse {
    challenge_id: String,
    candidate_id: String,
    expires_ms: i64,
    delivery: String,
    replayed: bool,
}

/// The verify response: the approved shape. The
/// `verified_ms` is stored on the row (B2-2-J1: the
/// brief's §4.4 list omits it, but the approved
/// response shape and the verify readback both need
/// it stored) and returned here.
#[derive(Debug, Serialize)]
pub(crate) struct OwnerChallengeVerifyResponse {
    challenge_id: String,
    candidate_id: String,
    status: String,
    verified_ms: i64,
}

/// The create response built from a fact row, replayed
/// or fresh. The response shape is identical in both
/// cases (the send precedent: a replay returns the
/// original row's shape).
pub(crate) fn challenge_create_response(
    row: &crate::mail_owner::OwnerChallengeRow,
    replayed: bool,
) -> axum::response::Response {
    Json(OwnerChallengeCreateResponse {
        challenge_id: row.challenge_id.clone(),
        candidate_id: row.candidate_id.clone(),
        expires_ms: row.expires_ms,
        delivery: "email".to_string(),
        replayed,
    })
    .into_response()
}

/// The 6b-1 SD3 approval peek, shared by the two
/// challenge routes: the approval must exist, name
/// the exact tool, be approved and unconsumed, and
/// carry the digest the route computed from the same
/// inputs the approval-request path used. Returns the
/// approval id on success, else the boxed error
/// response (the `consume_bound_approval_for_effect`
/// shape: same 403 `approval_required` /
/// `approval_rejected` / `approval_binding_mismatch`
/// and 409 `approval_already_consumed` /
/// `approval_digest_mismatch`). The peek is
/// read-only: nothing is burned, so a mismatch
/// leaves the approval unconsumed for a correct
/// retry.
fn peek_bound_approval(
    state: &AppState,
    tool: &str,
    tool_call_id: &Option<String>,
    digest: &str,
) -> Result<String, Box<axum::response::Response>> {
    let forbidden = |error: &str| {
        Box::new(
            (
                StatusCode::FORBIDDEN,
                Json(serde_json::json!({ "error": error })),
            )
                .into_response(),
        )
    };
    let conflict = |error: &str| {
        Box::new(
            (
                StatusCode::CONFLICT,
                Json(serde_json::json!({ "error": error })),
            )
                .into_response(),
        )
    };
    let Some(approval_id) = tool_call_id.clone() else {
        return Err(forbidden("approval_required"));
    };
    {
        let approvals = state.approvals.lock().expect("approval lock");
        let Some(record) = approvals.get(&approval_id) else {
            return Err(forbidden("approval_required"));
        };
        if record.tool != tool {
            return Err(forbidden("approval_required"));
        }
        if record.status == ApprovalStatus::Rejected {
            return Err(forbidden("approval_rejected"));
        }
        if record.status != ApprovalStatus::Approved {
            return Err(forbidden("approval_required"));
        }
        if record.consumed {
            return Err(conflict("approval_already_consumed"));
        }
        match record.operation_digest.as_deref() {
            // A tool-only approval can never authorize a
            // digest-bound write.
            None => {
                return Err(forbidden("approval_binding_mismatch"));
            }
            Some(bound) if bound != digest => {
                return Err(conflict("approval_digest_mismatch"));
            }
            _ => {}
        }
    }
    Ok(approval_id)
}

/// POST /api/email/owners/challenges (B2-2, Q-B2-04/11/13/14/21/22).
/// Issues a one-time 6-digit code to a candidate address
/// through the 6b-1 send and records the challenge row.
/// Order (the 6b-1 send shape): validate (400s) ->
/// disconnect gate (409 `source_disconnected`) -> replay
/// (same key + same digest -> 200 original row,
/// replayed: true; same key + different digest -> 409
/// `idempotency_key_conflict`) -> approval peek ->
/// resolve the candidate via the live enumeration
/// (unknown -> 404, before planning, so a bad
/// candidate leaves no orphaned planned row) ->
/// reuse-or-plan (E2-A V1) -> consume + start ->
/// generate the code -> `spawn_blocking` source.send
/// -> record_challenge -> record_sent (the delivery
/// row) -> re-read the sent row (the create readback)
/// -> finish Succeeded -> 200. The code is generated
/// server-side after the approval is consumed, so it
/// can never be part of the digest. A send failure
/// writes NO rows (the challenge row is only recorded
/// after the send succeeds): Timeout -> Unknown (502,
/// the code may or may not have been delivered, so an
/// unknown_requires_reconciliation Inbox row is opened
/// by the transition itself), NotRunning -> Failed
/// (502 "Mail is not running"), Denied -> Failed (403),
/// Unavailable -> Failed (501).
pub(crate) async fn email_owner_challenge_create(
    State(state): State<AppState>,
    Json(req): Json<OwnerChallengeCreateDto>,
) -> impl IntoResponse {
    if state.sqlite_is_broken() {
        return sqlite_error_response();
    }
    let Some(sqlite) = &state.sqlite else {
        return sqlite_not_configured();
    };
    if state.sqlite_mode() != StateBackend::Sqlite {
        return sqlite_not_configured();
    }
    // 1. Validate.
    let Some(candidate_id) = req.candidate_id.filter(|id| !id.is_empty()) else {
        return bad_request("candidate_id is required");
    };
    let Some(idempotency_key) = req
        .idempotency_key
        .filter(|key| !key.trim().is_empty())
    else {
        return bad_request("idempotency_key is required");
    };
    let digest = crate::operation_binding::owner_challenge_create_digest(
        &candidate_id,
        &idempotency_key,
    );
    // 2. Disconnect gate (Q-B2-23): a disconnected
    // source refuses new challenge creates (reads are
    // unaffected — the list route has no such gate).
    if mail_source_disconnected(&state) {
        return (
            StatusCode::CONFLICT,
            Json(serde_json::json!({"error": "source_disconnected"})),
        )
            .into_response();
    }
    // 3. Idempotency replay BEFORE planning: a
    // succeeded Effect with this scope is the replay
    // key (the challenge row carries no key of its
    // own). Non-succeeded effects fall through to the
    // normal flow (the send fact-row semantics).
    {
        let conn = sqlite.lock().expect("sqlite lock");
        if let Ok(effects) = sqlite_store::list_effects(&conn) {
            if let Some(effect) = effects.into_iter().find(|e| {
                e.capability == "mail-owner"
                    && e.operation == "challenge-create"
                    && e.scope == idempotency_key
            }) {
                if effect.status == "succeeded" {
                    if effect.input_digest.as_deref() == Some(digest.as_str()) {
                        match crate::mail_owner::get_challenge_by_effect(&conn, &effect.effect_id) {
                            Ok(Some(row)) => return challenge_create_response(&row, true),
                            _ => {
                                return (
                                    StatusCode::CONFLICT,
                                    Json(serde_json::json!({
                                        "error": "effect_idempotency_replay",
                                        "effect_id": effect.effect_id,
                                        "status": effect.status,
                                    })),
                                )
                                    .into_response();
                            }
                        }
                    }
                    return (
                        StatusCode::CONFLICT,
                        Json(serde_json::json!({"error": "idempotency_key_conflict"})),
                    )
                        .into_response();
                }
            }
        }
    }
    // 4. Approval peek.
    let approval_id = match peek_bound_approval(
        &state,
        "mail-owner.challenge-create",
        &req.tool_call_id,
        &digest,
    ) {
        Ok(id) => id,
        Err(response) => return *response,
    };
    // 5. Resolve the candidate: live enumeration; the
    // address comes from here, never from the request
    // (the digest binds the candidate id, not the
    // address). Unknown -> 404, before any planning,
    // so a bad candidate leaves no orphaned row and
    // the approval stays unconsumed.
    let candidate = {
        let candidates = match state.mail_source.owner_candidates() {
            Ok(candidates) => candidates,
            Err(err) => return mail_error_response(err, "owner candidates"),
        };
        match candidates
            .into_iter()
            .find(|c| c.candidate_id == candidate_id)
        {
            Some(candidate) => candidate,
            None => {
                return (
                    StatusCode::NOT_FOUND,
                    Json(serde_json::json!({"error": "unknown candidate"})),
                )
                    .into_response();
            }
        }
    };
    // 6. Reuse-or-plan (E2-A V1) — the same shape as
    // send's step 5, over the same scope.
    let (execution_id, effect) = match effect_for_approval(&state, &approval_id, Some(&digest)) {
        Some(effect) => match effect.status.as_str() {
            "planned" | "authorized" => {
                let Some(execution_id) = effect.execution_id.clone() else {
                    return (
                        StatusCode::CONFLICT,
                        Json(serde_json::json!({"error": "effect_idempotency_unavailable"})),
                    )
                        .into_response();
                };
                (execution_id, effect)
            }
            "succeeded" => {
                // Terminal with an unconsumed approval:
                // the replay check above should have
                // caught this; fall back to the row.
                let conn = sqlite.lock().expect("sqlite lock");
                match crate::mail_owner::get_challenge_by_effect(&conn, &effect.effect_id) {
                    Ok(Some(row)) => return challenge_create_response(&row, true),
                    _ => {
                        return (
                            StatusCode::CONFLICT,
                            Json(serde_json::json!({
                                "error": "effect_idempotency_replay",
                                "effect_id": effect.effect_id,
                                "status": effect.status,
                            })),
                        )
                            .into_response();
                    }
                }
            }
            _ => {
                return (
                    StatusCode::CONFLICT,
                    Json(serde_json::json!({
                        "error": "effect_not_ready",
                        "effect_id": effect.effect_id,
                        "status": effect.status,
                    })),
                )
                    .into_response();
            }
        },
        None => {
            let execution = create_execution_with_binding(&state, None, None, None, None, None);
            create_write_mandate(&state, &execution.execution_id, "mail-owner.challenge-create");
            match ledger_entry(
                &state,
                Some(execution.execution_id.clone()),
                "mail-owner",
                "challenge-create",
                &idempotency_key,
                Some(digest.clone()),
                Some(approval_id.clone()),
            ) {
                LedgerEntryDecision::Entered(entry) => (entry.execution_id, entry.effect),
                LedgerEntryDecision::Replay(other) => {
                    let conn = sqlite.lock().expect("sqlite lock");
                    match crate::mail_owner::get_challenge_by_effect(&conn, &other.effect_id) {
                        Ok(Some(row)) => return challenge_create_response(&row, true),
                        _ => {
                            return (
                                StatusCode::CONFLICT,
                                Json(serde_json::json!({
                                    "error": "effect_idempotency_replay",
                                    "effect_id": other.effect_id,
                                    "status": other.status,
                                })),
                            )
                                .into_response();
                        }
                    }
                }
                LedgerEntryDecision::Blocked(other) => {
                    return (
                        StatusCode::CONFLICT,
                        Json(serde_json::json!({
                            "error": "effect_idempotency_blocked",
                            "effect_id": other.effect_id,
                            "status": other.status,
                        })),
                    )
                        .into_response();
                }
            }
        }
    };
    // 7. Consume + start (the same shape as send's
    // steps 6-7). The code is generated only after
    // this point, so it can never be part of the
    // digest the approval bound to.
    if let Err(response) = consume_bound_approval_for_effect(
        &state,
        "mail-owner.challenge-create",
        &req.tool_call_id,
        &digest,
        Some(&effect.effect_id),
    ) {
        return *response;
    }
    if let Err(response) = start_bound_effect(&state, &effect) {
        return *response;
    }
    // 8. Generate the code and send it through the
    // 6b-1 send, outside the SQLite lock. The send
    // key is derived (`challenge-create:{key}`) so a
    // delivery can never collide with a direct send
    // reusing the same key string; the challenge
    // Effect still carries the bare key as scope.
    let code = crate::mail_owner::generate_challenge_code();
    let code_hash = crate::mail_owner::challenge_code_hash(&code);
    let send_address = candidate.address.clone();
    let send_subject = crate::mail_owner::challenge_subject().to_string();
    let send_body = crate::mail_owner::challenge_body(&code);
    let source = Arc::clone(&state.mail_source);
    let send_result = tokio::task::spawn_blocking(move || {
        source.send(&[send_address], &send_subject, &send_body)
    })
    .await;
    let outcome = match send_result {
        Ok(result) => result,
        Err(_) => Err(MailError::Timeout("send")),
    };
    let policy_version = current_policy_version_id(&state).unwrap_or_default();
    let address_hash = crate::mail_owner::challenge_address_hash(&candidate.address);
    match outcome {
        Ok(sent) => {
            // Record the challenge row + created event
            // FIRST, then the delivery row + mail.sent
            // event, then finish the Effect: a
            // succeeded Effect must never exist
            // without its fact rows.
            let expires_ms = now_ms() as i64 + crate::mail_owner::CHALLENGE_TTL_MS;
            let mut conn = sqlite.lock().expect("sqlite lock");
            let recorded = crate::mail_owner::record_challenge(
                &mut conn,
                &candidate_id,
                &address_hash,
                &code_hash,
                expires_ms,
                &effect.effect_id,
                &policy_version,
                &state.origin_device_id,
            );
            match recorded {
                Ok(row) => {
                    drop(conn);
                    let send_key = crate::mail_owner::challenge_send_key(&idempotency_key);
                    let sent_ms = now_ms() as i64;
                    let body_hash = crate::mail_send::mail_body_hash(
                        &crate::mail_owner::challenge_body(&code),
                    );
                    let mut conn = sqlite.lock().expect("sqlite lock");
                    match crate::mail_send::record_sent(
                        &mut conn,
                        sent.native_id.as_deref(),
                        &send_key,
                        std::slice::from_ref(&candidate.address),
                        crate::mail_owner::challenge_subject(),
                        &body_hash,
                        sent_ms,
                        &effect.effect_id,
                        &execution_id,
                        &policy_version,
                        &state.origin_device_id,
                    ) {
                        Ok(sent_row) => {
                            match crate::mail_send::get_sent_message(&conn, &sent_row.sent_id) {
                                Ok(Some(_)) => {
                                    drop(conn);
                                    match ledger_entry_finish(
                                        &state,
                                        &effect.effect_id,
                                        LedgerOutcome::Succeeded,
                                    ) {
                                        Ok(_) => challenge_create_response(&row, false),
                                        Err(_) => {
                                            eprintln!(
                                                "warning: challenge finish failed (effect {})",
                                                effect.effect_id
                                            );
                                            (
                                                StatusCode::INTERNAL_SERVER_ERROR,
                                                Json(serde_json::json!({
                                                    "error": "effect_transition_failed",
                                                    "effect_id": effect.effect_id
                                                })),
                                            )
                                                .into_response()
                                        }
                                    }
                                }
                                _ => {
                                    drop(conn);
                                    let _ = ledger_entry_finish(
                                        &state,
                                        &effect.effect_id,
                                        LedgerOutcome::Failed,
                                    );
                                    sqlite_error_response()
                                }
                            }
                        }
                        Err(detail) => {
                            eprintln!("warning: challenge delivery record failed ({detail})");
                            drop(conn);
                            let _ = ledger_entry_finish(
                                &state,
                                &effect.effect_id,
                                LedgerOutcome::Failed,
                            );
                            sqlite_error_response()
                        }
                    }
                }
                Err(detail) => {
                    eprintln!("warning: challenge record failed ({detail})");
                    drop(conn);
                    let _ = ledger_entry_finish(
                        &state,
                        &effect.effect_id,
                        LedgerOutcome::Failed,
                    );
                    sqlite_error_response()
                }
            }
        }
        Err(err) => {
            // Same mapping as send. Only a killed /
            // ambiguous script run is Unknown (the code
            // may or may not have been delivered, so an
            // unknown_requires_reconciliation Inbox row
            // is opened by the transition itself). Every
            // other gateway-side failure is Failed, and
            // no challenge row is written — a pending
            // challenge whose code never arrived is
            // useless, and the retry supersedes nothing.
            let (status, error, outcome) = match err {
                MailError::Timeout(_) => (
                    StatusCode::BAD_GATEWAY,
                    "mail source error",
                    LedgerOutcome::Unknown,
                ),
                MailError::NotRunning => (
                    StatusCode::BAD_GATEWAY,
                    "Mail is not running",
                    LedgerOutcome::Failed,
                ),
                MailError::Denied => (
                    StatusCode::FORBIDDEN,
                    "mail automation denied",
                    LedgerOutcome::Failed,
                ),
                MailError::Unavailable(reason) => {
                    let _ = ledger_entry_finish(
                        &state,
                        &effect.effect_id,
                        LedgerOutcome::Failed,
                    );
                    return (
                        StatusCode::NOT_IMPLEMENTED,
                        Json(serde_json::json!({"error": reason, "effect_id": effect.effect_id})),
                    )
                        .into_response();
                }
                _ => (
                    StatusCode::BAD_GATEWAY,
                    "mail source error",
                    LedgerOutcome::Failed,
                ),
            };
            let _ = ledger_entry_finish(&state, &effect.effect_id, outcome);
            (
                status,
                Json(serde_json::json!({"error": error, "effect_id": effect.effect_id})),
            )
                .into_response()
        }
    }
}

/// POST /api/email/owners/challenges/{challenge_id}/verify (B2-2,
/// Q-B2-04/11/12/13/14/21/22). Compares the typed code
/// against the stored hash and, on match, marks the
/// challenge verified. Order: validate (400) ->
/// disconnect gate (409 `source_disconnected`) ->
/// load the challenge (unknown id -> 409
/// `challenge_mismatch`, indistinguishable from a
/// wrong code) -> terminal states (verified/consumed
/// -> 409 `challenge_consumed`; expired or past
/// `expires_ms` -> 409 `challenge_expired`) ->
/// approval peek -> compare the code (wrong code ->
/// 409 `challenge_mismatch`, attempts+1 persisted,
/// 3rd wrong code -> 409 `challenge_locked`; a wrong
/// code creates NO Effect and burns NO approval — the
/// 6b-1 digest-mismatch precedent) -> reuse-or-plan
/// (E2-A V1) -> consume + start -> mark_verified
/// (row + event in one tx; the returned row IS the
/// readback) -> finish Succeeded -> 200.
pub(crate) async fn email_owner_challenge_verify(
    State(state): State<AppState>,
    axum::extract::Path(challenge_id): axum::extract::Path<String>,
    Json(req): Json<OwnerChallengeVerifyDto>,
) -> impl IntoResponse {
    if state.sqlite_is_broken() {
        return sqlite_error_response();
    }
    let Some(sqlite) = &state.sqlite else {
        return sqlite_not_configured();
    };
    if state.sqlite_mode() != StateBackend::Sqlite {
        return sqlite_not_configured();
    }
    // 1. Validate.
    let Some(code) = req.code.filter(|code| !code.is_empty()) else {
        return bad_request("code is required");
    };
    let code_hash = crate::mail_owner::challenge_code_hash(&code);
    let digest =
        crate::operation_binding::owner_challenge_verify_digest(&challenge_id, &code_hash);
    // 2. Disconnect gate (Q-B2-23): a disconnected
    // source refuses new verifies (reads are
    // unaffected).
    if mail_source_disconnected(&state) {
        return (
            StatusCode::CONFLICT,
            Json(serde_json::json!({"error": "source_disconnected"})),
        )
            .into_response();
    }
    // 3. Load the challenge. Unknown id is
    // indistinguishable from a wrong code (red line
    // 14: no enumeration oracle) — 409
    // `challenge_mismatch`, before any approval is
    // touched.
    let row = {
        let conn = sqlite.lock().expect("sqlite lock");
        match crate::mail_owner::get_challenge(&conn, &challenge_id) {
            Ok(Some(row)) => row,
            Ok(None) => {
                return (
                    StatusCode::CONFLICT,
                    Json(serde_json::json!({"error": "challenge_mismatch"})),
                )
                    .into_response();
            }
            Err(detail) => {
                eprintln!("warning: challenge load failed ({detail})");
                return sqlite_error_response();
            }
        }
    };
    // 4. Terminal states need no approval and no second
    // Effect: already verified/consumed -> 409
    // `challenge_consumed`; expired (stored or
    // read-time) -> 409 `challenge_expired`.
    if row.status == "verified" || row.status == "consumed" {
        return (
            StatusCode::CONFLICT,
            Json(serde_json::json!({"error": "challenge_consumed"})),
        )
            .into_response();
    }
    if row.status == "expired" || now_ms() as i64 > row.expires_ms {
        return (
            StatusCode::CONFLICT,
            Json(serde_json::json!({"error": "challenge_expired"})),
        )
            .into_response();
    }
    // 5. Approval peek.
    let approval_id = match peek_bound_approval(
        &state,
        "mail-owner.challenge-verify",
        &req.tool_call_id,
        &digest,
    ) {
        Ok(id) => id,
        Err(response) => return *response,
    };
    // 6. Compare the code BEFORE planning: a wrong code
    // is a content mismatch — no Effect, no consumed
    // approval (the 6b-1 digest-mismatch precedent).
    // Only the attempts counter moves.
    if code_hash != row.code_hash {
        let mut conn = sqlite.lock().expect("sqlite lock");
        match crate::mail_owner::record_failed_attempt(&mut conn, &challenge_id) {
            Ok(updated) => {
                if updated.attempts >= updated.max_attempts {
                    return (
                        StatusCode::CONFLICT,
                        Json(serde_json::json!({"error": "challenge_locked"})),
                    )
                        .into_response();
                }
                return (
                    StatusCode::CONFLICT,
                    Json(serde_json::json!({"error": "challenge_mismatch"})),
                )
                    .into_response();
            }
            Err(detail) => {
                eprintln!("warning: challenge attempt record failed ({detail})");
                return sqlite_error_response();
            }
        }
    }
    // 7. Reuse-or-plan (E2-A V1) — the same shape as
    // send's step 5, over the challenge id as scope.
    // (The verify Execution has no fact row to record,
    // so its id is unused here — the Effect is the
    // only audit trail besides the row + event.)
    let (_, effect) = match effect_for_approval(&state, &approval_id, Some(&digest)) {
        Some(effect) => match effect.status.as_str() {
            "planned" | "authorized" => {
                let Some(execution_id) = effect.execution_id.clone() else {
                    return (
                        StatusCode::CONFLICT,
                        Json(serde_json::json!({"error": "effect_idempotency_unavailable"})),
                    )
                        .into_response();
                };
                (execution_id, effect)
            }
            "succeeded" => {
                // Terminal with an unconsumed approval:
                // a succeeded verify Effect means this
                // challenge was already verified — the
                // readback is the fact, not the replay.
                return (
                    StatusCode::CONFLICT,
                    Json(serde_json::json!({"error": "challenge_consumed"})),
                )
                    .into_response();
            }
            _ => {
                return (
                    StatusCode::CONFLICT,
                    Json(serde_json::json!({
                        "error": "effect_not_ready",
                        "effect_id": effect.effect_id,
                        "status": effect.status,
                    })),
                )
                    .into_response();
            }
        },
        None => {
            let execution = create_execution_with_binding(&state, None, None, None, None, None);
            create_write_mandate(&state, &execution.execution_id, "mail-owner.challenge-verify");
            match ledger_entry(
                &state,
                Some(execution.execution_id.clone()),
                "mail-owner",
                "challenge-verify",
                &challenge_id,
                Some(digest.clone()),
                Some(approval_id.clone()),
            ) {
                LedgerEntryDecision::Entered(entry) => (entry.execution_id, entry.effect),
                LedgerEntryDecision::Replay(other) => {
                    return (
                        StatusCode::CONFLICT,
                        Json(serde_json::json!({
                            "error": "effect_idempotency_replay",
                            "effect_id": other.effect_id,
                            "status": other.status,
                        })),
                    )
                        .into_response();
                }
                LedgerEntryDecision::Blocked(other) => {
                    return (
                        StatusCode::CONFLICT,
                        Json(serde_json::json!({
                            "error": "effect_idempotency_blocked",
                            "effect_id": other.effect_id,
                            "status": other.status,
                        })),
                    )
                        .into_response();
                }
            }
        }
    };
    // 8. Consume + start (the same shape as send's
    // steps 6-7).
    if let Err(response) = consume_bound_approval_for_effect(
        &state,
        "mail-owner.challenge-verify",
        &req.tool_call_id,
        &digest,
        Some(&effect.effect_id),
    ) {
        return *response;
    }
    if let Err(response) = start_bound_effect(&state, &effect) {
        return *response;
    }
    // 9. Mark verified (row + event in one tx) — the
    // returned row IS the readback — then finish. A
    // challenge that is no longer pending (a
    // concurrent verify won the race) fails in
    // `mark_verified` and maps to 409
    // `challenge_consumed`, never a second verify.
    let verified_ms = now_ms() as i64;
    let mut conn = sqlite.lock().expect("sqlite lock");
    match crate::mail_owner::mark_verified(&mut conn, &challenge_id, verified_ms, &state.origin_device_id) {
        Ok(updated) => {
            if updated.status != "verified" || updated.verified_ms.is_none() {
                drop(conn);
                let _ = ledger_entry_finish(&state, &effect.effect_id, LedgerOutcome::Failed);
                return sqlite_error_response();
            }
            let verified_ms = updated.verified_ms.unwrap_or(verified_ms);
            drop(conn);
            match ledger_entry_finish(&state, &effect.effect_id, LedgerOutcome::Succeeded) {
                Ok(_) => Json(OwnerChallengeVerifyResponse {
                    challenge_id: updated.challenge_id,
                    candidate_id: updated.candidate_id,
                    status: updated.status,
                    verified_ms,
                })
                .into_response(),
                Err(_) => {
                    eprintln!(
                        "warning: challenge verify finish failed (effect {})",
                        effect.effect_id
                    );
                    (
                        StatusCode::INTERNAL_SERVER_ERROR,
                        Json(serde_json::json!({
                            "error": "effect_transition_failed",
                            "effect_id": effect.effect_id
                        })),
                    )
                        .into_response()
                }
            }
        }
        Err(detail) => {
            eprintln!("warning: challenge verify failed ({detail})");
            drop(conn);
            let _ = ledger_entry_finish(&state, &effect.effect_id, LedgerOutcome::Failed);
            if detail.contains("not pending") {
                return (
                    StatusCode::CONFLICT,
                    Json(serde_json::json!({"error": "challenge_consumed"})),
                )
                    .into_response();
            }
            sqlite_error_response()
        }
    }
}

#[derive(Debug, Deserialize)]
pub(crate) struct MailboxCreateDto {
    // All five fields are Option so a missing field is
    // the route's own 400 (not the extractor's 422):
    // "no key → 400" must hold however the client
    // forgets the key. `candidate_id` is optional
    // (Q-B2-15 (a)): absent, the route resolves the
    // default via `mailbox()` first address.
    candidate_id: Option<String>,
    name: Option<String>,
    parent_mailbox_id: Option<String>,
    idempotency_key: Option<String>,
    tool_call_id: Option<String>,
}

/// The create response: the approved shape
/// ({mailbox_id, candidate_id, parent_mailbox_id,
/// created_ms}) plus the send precedent's `replayed`
/// flag. No `name`, no address — B2-3-J1 (the task
/// red line: the folder name lives in the `mailboxes`
/// fact table only, never in a write response; the
/// caller already holds the name it presented, and
/// the list/detail readers return the row).
#[derive(Debug, Serialize)]
pub(crate) struct MailboxCreateResponse {
    mailbox_id: String,
    candidate_id: String,
    name: String,
    parent_mailbox_id: Option<String>,
    created_ms: i64,
    replayed: bool,
}

/// The create response built from a fact row, replayed
/// or fresh. The response shape is identical in both
/// cases (the send precedent: a replay returns the
/// original row's shape).
pub(crate) fn mailbox_create_response(
    row: &crate::mailbox_store::MailboxRow,
    replayed: bool,
) -> axum::response::Response {
    Json(MailboxCreateResponse {
        mailbox_id: row.mailbox_id.clone(),
        candidate_id: row.account_id.clone(),
        name: row.name.clone(),
        parent_mailbox_id: row.parent_mailbox_id.clone(),
        created_ms: row.created_ms,
        replayed,
    })
    .into_response()
}

/// B2-3: create one mail folder (Q-B2-03/04/15/16/17/
/// 21/22/23). The write flow, step by step (the
/// challenge-create / send shape, adapted for the
/// optional candidate id — B2-3-J2: candidate +
/// parent resolution run BEFORE the digest / replay /
/// peek, because the digest binds the RESOLVED
/// candidate id; with a presented candidate id the
/// observable order is the brief's: validate (400s)
/// -> disconnect gate (409 `source_disconnected`) ->
/// resolve candidate (live enumeration, unknown ->
/// 404; default -> `mailbox()` first address ->
/// `candidate_id_for`; no account -> 404 `unknown
/// candidate`; Mail not running -> 502) -> resolve
/// parent (unknown `mbox-N` -> 404 `unknown parent
/// mailbox`; different account than this candidate ->
/// 400 `parent_mailbox_mismatch`) -> digest -> fact-row
/// replay (same key + same content -> 200 original
/// row, replayed: true; same key + different content
/// -> 409 `idempotency_key_conflict`) -> approval peek
/// -> verified gate (`has_verified_challenge`, none or
/// expired -> 409 `owner_not_verified`) -> same-name
/// check (enumerate that account's folder names, same
/// -> 409 `mailbox_exists`) -> reuse-or-plan (E2-A V1)
/// -> consume + start -> source create
/// (`spawn_blocking`, the send shape) -> record row +
/// event -> readback (enumerate names, present counts;
/// absent or list error -> Effect Failed + 409
/// `effect_no_readback`, never fabricate) -> finish
/// -> 200. Source errors map the send way: Timeout ->
/// Unknown (502, an unknown_requires_reconciliation
/// Inbox row opens by the transition itself),
/// NotRunning -> Failed (502 "Mail is not running"),
/// Denied -> Failed (403), Unavailable -> Failed
/// (501), anything else -> Failed (502).
pub(crate) async fn email_mailbox_create(
    State(state): State<AppState>,
    Json(req): Json<MailboxCreateDto>,
) -> impl IntoResponse {
    if state.sqlite_is_broken() {
        return sqlite_error_response();
    }
    let Some(sqlite) = &state.sqlite else {
        return sqlite_not_configured();
    };
    if state.sqlite_mode() != StateBackend::Sqlite {
        return sqlite_not_configured();
    }
    // 1. Validate: name (trimmed, non-empty) +
    // idempotency key (non-empty after trim) are
    // required; an empty parent id counts as absent
    // (top-level).
    let Some(name) = req.name.as_deref().map(str::trim).filter(|n| !n.is_empty()) else {
        return bad_request("name is required");
    };
    let name = name.to_string();
    let Some(idempotency_key) = req
        .idempotency_key
        .filter(|key| !key.trim().is_empty())
    else {
        return bad_request("idempotency_key is required");
    };
    let parent_mailbox_id = req
        .parent_mailbox_id
        .as_deref()
        .map(str::trim)
        .filter(|id| !id.is_empty())
        .map(str::to_string);
    // 2. Disconnect gate (Q-B2-23): a disconnected
    // source refuses new creates (reads are
    // unaffected — the list/detail routes have no such
    // gate).
    if mail_source_disconnected(&state) {
        return (
            StatusCode::CONFLICT,
            Json(serde_json::json!({"error": "source_disconnected"})),
        )
            .into_response();
    }
    // 3. Resolve the candidate: live enumeration by id
    // (the challenge-create precedent — the address
    // comes from here, never from the request); the
    // default is `mailbox()` first address (Q-B2-15
    // (a)), resolved once here and shared with the
    // digest, the gate, and the source calls.
    let (candidate_id, address) = match req.candidate_id.filter(|id| !id.is_empty()) {
        Some(candidate_id) => {
            let candidates = match state.mail_source.owner_candidates() {
                Ok(candidates) => candidates,
                Err(err) => return mail_error_response(err, "owner candidates"),
            };
            match candidates
                .into_iter()
                .find(|c| c.candidate_id == candidate_id)
            {
                Some(candidate) => (candidate.candidate_id, candidate.address),
                None => {
                    return (
                        StatusCode::NOT_FOUND,
                        Json(serde_json::json!({"error": "unknown candidate"})),
                    )
                        .into_response();
                }
            }
        }
        None => match crate::mail_source::default_candidate(state.mail_source.as_ref()) {
            Ok(pair) => pair,
            Err(crate::mail_source::MailError::NotFound(_)) => {
                return (
                    StatusCode::NOT_FOUND,
                    Json(serde_json::json!({"error": "unknown candidate"})),
                )
                    .into_response();
            }
            Err(err) => return mail_error_response(err, "owner candidates"),
        },
    };
    // 4. Resolve the parent: the `mbox-N` row gives
    // (account_id, name). Unknown -> 404; a parent
    // owned by a different candidate -> 400.
    let parent_name: Option<String> = match &parent_mailbox_id {
        None => None,
        Some(parent_id) => {
            let conn = sqlite.lock().expect("sqlite lock");
            match crate::mailbox_store::get_mailbox(&conn, parent_id) {
                Ok(Some(row)) => {
                    if row.account_id != candidate_id {
                        return (
                            StatusCode::BAD_REQUEST,
                            Json(serde_json::json!({"error": "parent_mailbox_mismatch"})),
                        )
                            .into_response();
                    }
                    Some(row.name)
                }
                Ok(None) => {
                    return (
                        StatusCode::NOT_FOUND,
                        Json(serde_json::json!({"error": "unknown parent mailbox"})),
                    )
                        .into_response();
                }
                Err(detail) => {
                    eprintln!("warning: mailbox parent lookup failed ({detail})");
                    return sqlite_error_response();
                }
            }
        }
    };
    let digest = crate::operation_binding::mailbox_create_digest(
        &candidate_id,
        &name,
        parent_mailbox_id.as_deref().unwrap_or(""),
        &idempotency_key,
    );
    // 5. Fact-row replay BEFORE planning (the send
    // shape): same key + same content -> 200 original
    // row, no second create, no second Effect; same key
    // + different content -> 409.
    {
        let conn = sqlite.lock().expect("sqlite lock");
        match crate::mailbox_store::find_by_idempotency_key(&conn, &idempotency_key) {
            Ok(Some(existing)) => {
                if existing.account_id == candidate_id
                    && existing.name == name
                    && existing.parent_mailbox_id == parent_mailbox_id
                {
                    return mailbox_create_response(&existing, true);
                }
                return (
                    StatusCode::CONFLICT,
                    Json(serde_json::json!({"error": "idempotency_key_conflict"})),
                )
                    .into_response();
            }
            Ok(None) => {}
            Err(detail) => {
                eprintln!("warning: mailbox idempotency lookup failed ({detail})");
                return sqlite_error_response();
            }
        }
    }
    // 6. Approval peek (read-only, nothing burned):
    // the digest is checked BEFORE planning, so a
    // mismatch leaves no orphaned planned row and the
    // approval stays unconsumed for a correct retry
    // (the send SD3 shape).
    let approval_id = match peek_bound_approval(
        &state,
        "mailbox.create",
        &req.tool_call_id,
        &digest,
    ) {
        Ok(id) => id,
        Err(response) => return *response,
    };
    // 7. Verified gate (Q-B2-04 (a)): the candidate
    // must have a challenge verified within the
    // authorization window. Read-time judged; the row
    // stays `verified` past the window, only this
    // helper decides. Unverified or expired -> 409,
    // approval unconsumed.
    {
        let conn = sqlite.lock().expect("sqlite lock");
        match crate::mail_owner::has_verified_challenge(&conn, &candidate_id, now_ms() as i64) {
            Ok(true) => {}
            Ok(false) => {
                return (
                    StatusCode::CONFLICT,
                    Json(serde_json::json!({"error": "owner_not_verified"})),
                )
                    .into_response();
            }
            Err(detail) => {
                eprintln!("warning: verified-challenge check failed ({detail})");
                return sqlite_error_response();
            }
        }
    }
    // 8. Same-name check: enumerate that account's
    // folder names (top-level, or the parent's
    // children when nested). Same name -> 409, before
    // any planning, so a duplicate leaves no orphaned
    // row and the approval stays unconsumed.
    {
        match state
            .mail_source
            .list_mailbox_names(&address, parent_name.as_deref())
        {
            Ok(names) => {
                if names.iter().any(|n| n == &name) {
                    return (
                        StatusCode::CONFLICT,
                        Json(serde_json::json!({"error": "mailbox_exists"})),
                    )
                        .into_response();
                }
            }
            Err(err) => return mail_error_response(err, "mailbox names"),
        }
    }
    // 9. Reuse-or-plan (E2-A V1) — the same shape as
    // send's step 5, over the same scope. The write
    // Execution id is unused here: the
    // `mailbox.created` payload carries no
    // `execution_id` (the brief's whitelist), unlike
    // the send payload.
    let (_execution_id, effect) = match effect_for_approval(&state, &approval_id, Some(&digest)) {
        Some(effect) => match effect.status.as_str() {
            "planned" | "authorized" => {
                let Some(execution_id) = effect.execution_id.clone() else {
                    return (
                        StatusCode::CONFLICT,
                        Json(serde_json::json!({"error": "effect_idempotency_unavailable"})),
                    )
                        .into_response();
                };
                (execution_id, effect)
            }
            "succeeded" => {
                // Terminal with an unconsumed approval:
                // the fact-row replay above should have
                // caught this; fall back to the row.
                let conn = sqlite.lock().expect("sqlite lock");
                match crate::mailbox_store::get_mailbox_by_effect(&conn, &effect.effect_id) {
                    Ok(Some(row)) => return mailbox_create_response(&row, true),
                    _ => {
                        return (
                            StatusCode::CONFLICT,
                            Json(serde_json::json!({
                                "error": "effect_idempotency_replay",
                                "effect_id": effect.effect_id,
                                "status": effect.status,
                            })),
                        )
                            .into_response();
                    }
                }
            }
            _ => {
                return (
                    StatusCode::CONFLICT,
                    Json(serde_json::json!({
                        "error": "effect_not_ready",
                        "effect_id": effect.effect_id,
                        "status": effect.status,
                    })),
                )
                    .into_response();
            }
        },
        None => {
            let execution = create_execution_with_binding(&state, None, None, None, None, None);
            create_write_mandate(&state, &execution.execution_id, "mailbox.create");
            match ledger_entry(
                &state,
                Some(execution.execution_id.clone()),
                "mailbox",
                "create",
                &idempotency_key,
                Some(digest.clone()),
                Some(approval_id.clone()),
            ) {
                LedgerEntryDecision::Entered(entry) => (entry.execution_id, entry.effect),
                LedgerEntryDecision::Replay(other) => {
                    let conn = sqlite.lock().expect("sqlite lock");
                    match crate::mailbox_store::get_mailbox_by_effect(&conn, &other.effect_id) {
                        Ok(Some(row)) => return mailbox_create_response(&row, true),
                        _ => {
                            return (
                                StatusCode::CONFLICT,
                                Json(serde_json::json!({
                                    "error": "effect_idempotency_replay",
                                    "effect_id": other.effect_id,
                                    "status": other.status,
                                })),
                            )
                                .into_response();
                        }
                    }
                }
                LedgerEntryDecision::Blocked(other) => {
                    return (
                        StatusCode::CONFLICT,
                        Json(serde_json::json!({
                            "error": "effect_idempotency_blocked",
                            "effect_id": other.effect_id,
                            "status": other.status,
                        })),
                    )
                        .into_response();
                }
            }
        }
    };
    // 10. Consume the bound approval (binding + push to
    // authorized), then drive the Effect to started.
    if let Err(response) = consume_bound_approval_for_effect(
        &state,
        "mailbox.create",
        &req.tool_call_id,
        &digest,
        Some(&effect.effect_id),
    ) {
        return *response;
    }
    if let Err(response) = start_bound_effect(&state, &effect) {
        return *response;
    }
    // 11. Execute outside the SQLite lock: the
    // AppleScript call can take up to 30 s. Same
    // spawn_blocking shape as send's step 7.
    let source = Arc::clone(&state.mail_source);
    let create_address = address.clone();
    let create_name = name.clone();
    let create_parent = parent_name.clone();
    let create_result = tokio::task::spawn_blocking(move || {
        source.create_mailbox(&create_address, &create_name, create_parent.as_deref())
    })
    .await;
    let outcome = match create_result {
        Ok(result) => result,
        Err(_) => Err(MailError::Timeout("mailbox")),
    };
    let policy_version = current_policy_version_id(&state).unwrap_or_default();
    match outcome {
        Ok(()) => {
            // Record the fact row + `mailbox.created`
            // event in one transaction FIRST, then the
            // readback, then finish the Effect: a
            // succeeded Effect must never exist without
            // its fact row.
            let mut conn = sqlite.lock().expect("sqlite lock");
            let recorded = crate::mailbox_store::record_mailbox(
                &mut conn,
                &candidate_id,
                &name,
                parent_mailbox_id.as_deref(),
                &idempotency_key,
                &effect.effect_id,
                &policy_version,
                &state.origin_device_id,
            );
            match recorded {
                Ok(row) => {
                    drop(conn);
                    // 12. Readback: enumerate the names
                    // again — the created name must be
                    // present. Absent (or the list itself
                    // failing) -> Effect Failed + 409
                    // `effect_no_readback`, never
                    // fabricate a success; the row stays
                    // as the fact of the attempt.
                    let present = match state
                        .mail_source
                        .list_mailbox_names(&address, parent_name.as_deref())
                    {
                        Ok(names) => names.iter().any(|n| n == &name),
                        Err(err) => {
                            eprintln!("warning: mailbox readback list failed ({err:?})");
                            false
                        }
                    };
                    if !present {
                        let _ = ledger_entry_finish(
                            &state,
                            &effect.effect_id,
                            LedgerOutcome::Failed,
                        );
                        return (
                            StatusCode::CONFLICT,
                            Json(serde_json::json!({
                                "error": "effect_no_readback",
                                "effect_id": effect.effect_id,
                            })),
                        )
                            .into_response();
                    }
                    match ledger_entry_finish(&state, &effect.effect_id, LedgerOutcome::Succeeded)
                    {
                        Ok(_) => mailbox_create_response(&row, false),
                        Err(_) => {
                            eprintln!(
                                "warning: mailbox create effect finish failed for {}",
                                effect.effect_id
                            );
                            (
                                StatusCode::INTERNAL_SERVER_ERROR,
                                Json(serde_json::json!({ "error": "effect_transition_failed" })),
                            )
                                .into_response()
                        }
                    }
                }
                Err(detail) => {
                    // A UNIQUE-key race (a concurrent
                    // create with the same key won the
                    // row): the folder was created, so
                    // the existing row is the replay,
                    // never a second row.
                    drop(conn);
                    let conn = sqlite.lock().expect("sqlite lock");
                    match crate::mailbox_store::find_by_idempotency_key(&conn, &idempotency_key) {
                        Ok(Some(existing))
                            if existing.account_id == candidate_id
                                && existing.name == name
                                && existing.parent_mailbox_id == parent_mailbox_id =>
                        {
                            drop(conn);
                            let _ = ledger_entry_finish(
                                &state,
                                &effect.effect_id,
                                LedgerOutcome::Succeeded,
                            );
                            mailbox_create_response(&existing, true)
                        }
                        _ => {
                            eprintln!("warning: mailbox record failed ({detail})");
                            let _ = ledger_entry_finish(
                                &state,
                                &effect.effect_id,
                                LedgerOutcome::Failed,
                            );
                            (
                                StatusCode::CONFLICT,
                                Json(serde_json::json!({"error": "idempotency_key_conflict"})),
                            )
                                .into_response()
                        }
                    }
                }
            }
        }
        Err(err) => {
            // Only a killed/ambiguous script run is
            // Unknown (P0-R): Mail.app may or may not
            // have created the folder, so an
            // unknown_requires_reconciliation Inbox row
            // is opened by the transition itself. Every
            // other gateway-side failure is Failed.
            let (status, error, outcome) = match err {
                MailError::Timeout(_) => (
                    StatusCode::BAD_GATEWAY,
                    "mail source error",
                    LedgerOutcome::Unknown,
                ),
                MailError::NotRunning => (
                    StatusCode::BAD_GATEWAY,
                    "Mail is not running",
                    LedgerOutcome::Failed,
                ),
                MailError::Denied => (
                    StatusCode::FORBIDDEN,
                    "mail automation denied",
                    LedgerOutcome::Failed,
                ),
                MailError::Unavailable(reason) => {
                    let _ = ledger_entry_finish(&state, &effect.effect_id, LedgerOutcome::Failed);
                    return (
                        StatusCode::NOT_IMPLEMENTED,
                        Json(serde_json::json!({ "error": reason, "effect_id": effect.effect_id })),
                    )
                        .into_response();
                }
                _ => (
                    StatusCode::BAD_GATEWAY,
                    "mail source error",
                    LedgerOutcome::Failed,
                ),
            };
            let _ = ledger_entry_finish(&state, &effect.effect_id, outcome);
            (
                status,
                Json(serde_json::json!({ "error": error, "effect_id": effect.effect_id })),
            )
                .into_response()
        }
    }
}

/// B2-3 (Q-B2-20): list created folders, oldest
/// first. A plain read — no disconnect gate (the
/// B2-2 list precedent), no approval, no Effect.
pub(crate) async fn email_mailboxes_list(State(state): State<AppState>) -> impl IntoResponse {
    if state.sqlite_is_broken() {
        return sqlite_error_response();
    }
    let Some(sqlite) = &state.sqlite else {
        return sqlite_not_configured();
    };
    if state.sqlite_mode() != StateBackend::Sqlite {
        return sqlite_not_configured();
    }
    let conn = sqlite.lock().expect("sqlite lock");
    match crate::mailbox_store::list_mailboxes(&conn) {
        Ok(rows) => {
            Json(serde_json::to_value(rows).unwrap_or(serde_json::Value::Null)).into_response()
        }
        Err(detail) => {
            eprintln!("warning: mailbox list failed ({detail})");
            sqlite_error_response()
        }
    }
}

/// B2-3 (Q-B2-20): one created folder by `mbox-N`,
/// or 404 `unknown mailbox`.
pub(crate) async fn email_mailbox_get(
    State(state): State<AppState>,
    axum::extract::Path(mailbox_id): axum::extract::Path<String>,
) -> impl IntoResponse {
    if state.sqlite_is_broken() {
        return sqlite_error_response();
    }
    let Some(sqlite) = &state.sqlite else {
        return sqlite_not_configured();
    };
    if state.sqlite_mode() != StateBackend::Sqlite {
        return sqlite_not_configured();
    }
    let conn = sqlite.lock().expect("sqlite lock");
    match crate::mailbox_store::get_mailbox(&conn, &mailbox_id) {
        Ok(Some(row)) => {
            Json(serde_json::to_value(row).unwrap_or(serde_json::Value::Null)).into_response()
        }
        Ok(None) => (
            StatusCode::NOT_FOUND,
            Json(serde_json::json!({ "error": "unknown mailbox" })),
        )
            .into_response(),
        Err(detail) => {
            eprintln!("warning: mailbox get failed ({detail})");
            sqlite_error_response()
        }
    }
}
