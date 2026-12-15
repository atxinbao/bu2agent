//! server::approvals — split from server.rs in R0
//! (zero behavior change; pure file move).

use super::*;

/// Default device backend: a Fake seeded with one demo reminder, so the
/// wiring-phase window flow has something to operate on. This is Mock
/// demo data, never a real reminder; the EventKit backend replaces it
/// in the read-only verification phase.
pub(crate) fn default_device_backend() -> Arc<dyn ReminderBackend> {
    let backend = FakeReminderBackend::new();
    backend.add_reminder(Reminder {
        id: "reminder-demo".to_string(),
        title: "bu2agent 设备验证（演示）".to_string(),
        completed: false,
    });
    Arc::new(backend)
}

pub(crate) fn resolve_file(root: &Path, rel: &str) -> Result<PathBuf, StatusCode> {
    let rel_path = Path::new(rel);
    if rel_path.is_absolute() {
        return Err(StatusCode::BAD_REQUEST);
    }
    if rel_path.components().any(|c| matches!(c, Component::ParentDir)) {
        return Err(StatusCode::BAD_REQUEST);
    }
    Ok(root.join(rel_path))
}

pub(crate) fn ensure_root(root: &Path) -> Result<(), StatusCode> {
    std::fs::create_dir_all(root).map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)
}

pub(crate) fn parse_approval_status(s: &str) -> Option<ApprovalStatus> {
    match s {
        "not_required" => Some(ApprovalStatus::NotRequired),
        "pending" => Some(ApprovalStatus::Pending),
        "approved" => Some(ApprovalStatus::Approved),
        "rejected" => Some(ApprovalStatus::Rejected),
        "edited" => Some(ApprovalStatus::Edited),
        _ => None,
    }
}



#[derive(Debug, Deserialize)]
pub(crate) struct ToolCallDto {
    pub(crate) tool: String,
    pub(crate) args: HashMap<String, String>,
    pub(crate) tool_call_id: Option<String>,
}




/// Append one approval record to the persistence file, when
/// configured. Best-effort: a failure is logged to stderr and
/// the in-memory record (authoritative for this run) is kept.
/// P0-D: in shadow mode the SQLite upsert is best-effort too
/// (warn + count, never changes the Result); in SQLite mode
/// the SQLite upsert IS the persist (JSONL becomes the audit
/// export) and a failure returns Err, so the existing call
/// sites fail closed exactly as they did for a JSONL failure.
pub(crate) fn persist_approval(state: &AppState, tool_call_id: &str, approval: &ApprovalState) -> Result<(), String> {
    let record = ApprovalFileRecord {
        tool_call_id: tool_call_id.to_string(),
        tool: approval.tool.clone(),
        status: approval_status_name(approval.status).to_string(),
        binding: approval.binding.clone(),
        consumed: approval.consumed,
        operation_digest: approval.operation_digest.clone(),
        action_binding: approval.action_binding.clone(),
        effect_binding: approval.effect_binding.clone(),
        message: approval.message.clone(),
        command: approval.command.clone(),
        consumed_by_worker_session_id: approval.consumed_by_worker_session_id.clone(),
        // D1-2 (Q-D1-24): the version is computed inside
        // `upsert_approval_tx` (from the stored row), never
        // by the caller — the in-memory map carries no
        // version, so None here means "let the transaction
        // decide". In JSONL mode the record stays
        // unversioned (no version field is written).
        version: None,
        supersedes_version: None,
    };
    match state.sqlite_mode() {
        StateBackend::Sqlite => {
            let Some(sqlite) = &state.sqlite else {
                *state.sqlite_broken.lock().expect("sqlite broken lock") = true;
                return Err("sqlite unavailable".to_string());
            };
            let mut conn = sqlite.lock().expect("sqlite lock");
            match sqlite_store::upsert_approval(&mut conn, &record) {
                Ok(()) => {
                    if let Some(path) = &state.approvals_path {
                        if let Err(detail) = sqlite_store::export_approvals(&conn, path) {
                            eprintln!("warning: P0-D approvals audit export failed: {detail}");
                        }
                    }
                    Ok(())
                }
                Err(detail) => {
                    *state.sqlite_broken.lock().expect("sqlite broken lock") = true;
                    Err(detail)
                }
            }
        }
        StateBackend::Shadow => {
            if let Some(path) = &state.approvals_path {
                append_record(path, &record)?;
            }
            if let Some(sqlite) = &state.sqlite {
                let mut conn = sqlite.lock().expect("sqlite lock");
                if let Err(detail) = sqlite_store::upsert_approval(&mut conn, &record) {
                    *state.sqlite_shadow_failures.lock().expect("shadow failures lock") += 1;
                    eprintln!("warning: P0-D shadow approval write failed: {detail}");
                }
            }
            Ok(())
        }
        StateBackend::Jsonl => {
            let Some(path) = &state.approvals_path else { return Ok(()) };
            append_record(path, &record)
        }
    }
}

/// Task-runner read of an approval's status. ApprovalState fields
/// stay private to this module; the runner must not read them
/// directly (a cross-module field access does not compile).
pub(crate) fn approval_status(state: &AppState, approval_id: &str) -> Option<ApprovalStatus> {
    state.approvals.lock().expect("approval lock").get(approval_id).map(|r| r.status)
}

/// Decide an approval rejected, failing closed like
/// approval_decide: a persist failure restores Pending and the
/// caller sees the error, never a silent rejection.
pub(crate) fn decide_approval_rejected(state: &AppState, approval_id: &str) -> Result<(), String> {
    let mut approvals = state.approvals.lock().expect("approval lock");
    let Some(record) = approvals.get_mut(approval_id) else {
        return Err("unknown approval".to_string());
    };
    if record.status != ApprovalStatus::Pending {
        return Err("approval already decided".to_string());
    }
    record.status = ApprovalStatus::Rejected;
    if let Err(detail) = persist_approval(state, approval_id, record) {
        record.status = ApprovalStatus::Pending;
        return Err(format!("approval_audit_failed: {detail}"));
    }
    drop(approvals);
    // P3-B (§4.5): a rejected approval rejects its PatchFile
    // (task artifact approvals carry no PatchFile; the
    // linkage is a no-op for them).
    link_patch_file_rejected_on_approval(state, approval_id);
    Ok(())
}

/// Reverse of `parse_approval_status`: the string form stored in
/// the JSONL file. Every variant must round-trip through parse.
pub(crate) fn approval_status_name(status: ApprovalStatus) -> &'static str {
    match status {
        ApprovalStatus::NotRequired => "not_required",
        ApprovalStatus::Pending => "pending",
        ApprovalStatus::Approved => "approved",
        ApprovalStatus::Rejected => "rejected",
        ApprovalStatus::Edited => "edited",
    }
}

/// Shared approval gate for agent tools and connector writes:
/// the server trusts only its own record, never the client's
/// claim. Returns Err(403) for no record, pending, rejected,
/// or a record for a different tool.
/// The error is boxed: an axum Response is large, and a
/// bare Result<_, Response> trips clippy's large-error lint.
pub(crate) fn check_approval(
    state: &AppState,
    tool: &str,
    tool_call_id: &Option<String>,
) -> Result<(), Box<axum::response::Response>> {
    let Some(id) = tool_call_id else {
        return Err(Box::new((StatusCode::FORBIDDEN, Json(serde_json::json!({ "error": "approval_required" }))).into_response()));
    };
    let approvals = state.approvals.lock().expect("approval lock");
    let Some(record) = approvals.get(id) else {
        return Err(Box::new((StatusCode::FORBIDDEN, Json(serde_json::json!({ "error": "approval_required" }))).into_response()));
    };
    if record.binding.is_some() || record.tool != tool || !may_execute_tool(record.status, true) {
        let error = if record.status == ApprovalStatus::Rejected {
            "approval_rejected"
        } else {
            "approval_required"
        };
        return Err(Box::new((StatusCode::FORBIDDEN, Json(serde_json::json!({ "error": error }))).into_response()));
    }
    Ok(())
}

/// Unified execution gate for file writes and deletes: the caller
/// presents the server-computed digest of the exact operation it is
/// about to run. Lookup, tool match, status, digest match and
/// consumption happen under a single lock acquisition, so concurrent
/// executions of one approval serialize and only the first consumes
/// it. A persistence failure returns 500 without executing, and the
/// in-memory consumed flag stays set (fail closed, as in the loop
/// path). Loop-bound records and legacy unbound records can never
/// pass this gate.
pub(crate) fn consume_bound_approval(
    state: &AppState,
    tool: &str,
    tool_call_id: &Option<String>,
    digest: &str,
) -> Result<(), Box<axum::response::Response>> {
    consume_bound_approval_for_effect(state, tool, tool_call_id, digest, None)
}

/// P0-C digest gate bound to an Effect (contract §5). Lookup,
/// tool match, status, digest match, Effect match and
/// consumption happen under a single approvals-lock acquisition
/// (the Effect itself is read under the effects lock, in the
/// approvals-before-effects order), so concurrent executions of
/// one approval serialize and only the first consumes it. When
/// `effect_id` is given, the approval must either already be
/// bound to that Effect or be unbound (in which case it is bound
/// here, at first consume, for approvals planned elsewhere such
/// as task execute); a binding to a different Effect is a
/// mismatch, and the bound Effect must carry the same digest
/// and sit at `planned` (or already `authorized`). Consumption
/// moves the Effect to `authorized`. A persistence failure
/// returns 500 without executing, and the in-memory consumed
/// flag stays set (fail closed, as in the loop path). With
/// `effect_id` None this is the legacy gate, unchanged: it
/// binds by digest only and moves no Effect.
pub(crate) fn consume_bound_approval_for_effect(
    state: &AppState,
    tool: &str,
    tool_call_id: &Option<String>,
    digest: &str,
    effect_id: Option<&str>,
) -> Result<(), Box<axum::response::Response>> {
    let forbidden = |error: &str| {
        Box::new(
            (StatusCode::FORBIDDEN, Json(serde_json::json!({ "error": error }))).into_response(),
        )
    };
    let internal = |error: &str| {
        Box::new(
            (StatusCode::INTERNAL_SERVER_ERROR, Json(serde_json::json!({ "error": error }))).into_response(),
        )
    };
    let Some(id) = tool_call_id else {
        return Err(forbidden("approval_required"));
    };
    let mut approvals = state.approvals.lock().expect("approval lock");
    let Some(record) = approvals.get_mut(id) else {
        return Err(forbidden("approval_required"));
    };
    if record.binding.is_some() || record.operation_digest.is_none() {
        return Err(forbidden("approval_binding_mismatch"));
    }
    if record.tool != tool {
        return Err(forbidden("approval_required"));
    }
    if record.status == ApprovalStatus::Rejected {
        return Err(forbidden("approval_rejected"));
    }
    if record.status != ApprovalStatus::Approved {
        return Err(forbidden("approval_required"));
    }
    if record.consumed || record.operation_digest.as_deref() != Some(digest) {
        return Err(forbidden("approval_binding_mismatch"));
    }
    if let Some(effect_id) = effect_id {
        if let Some(bound) = &record.effect_binding {
            if bound != effect_id {
                return Err(forbidden("approval_binding_mismatch"));
            }
        }
        // Effect existence/digest/state, checked before the
        // approval is burned so a mismatched Effect never
        // consumes it.
        match effect_by_id(state, effect_id) {
            Some(effect)
                if effect.input_digest.as_deref() == Some(digest)
                    && (effect.status == "planned" || effect.status == "authorized") => {}
            _ => return Err(forbidden("approval_binding_mismatch")),
        }
        record.effect_binding = Some(effect_id.to_string());
    }
    record.consumed = true;
    if let Err(detail) = persist_approval(state, id, record) {
        eprintln!("warning: bound approval consumption persistence failed: {detail}");
        return Err(Box::new(
            (StatusCode::INTERNAL_SERVER_ERROR, Json(serde_json::json!({ "error": "approval_audit_failed" }))).into_response(),
        ));
    }
    if let Some(effect_id) = effect_id {
        if effect_by_id(state, effect_id).is_some_and(|e| e.status == "planned")
            && transition_effect(state, effect_id, "authorized", None, None).is_err()
        {
            return Err(internal("effect_transition_failed"));
        }
    }
    Ok(())
}

/// Phase 2 (Q4) device approval checks, shared by the peek and
/// the consume so both agree. Loop-bound records can never pass
/// (a loop binding authorizes one loop call, not a device action);
/// digest-bound records can never pass either (their binding is a
/// parameter digest, and the device gate binds by action id, not
/// by digest — a record carrying both would be ambiguous, and the
/// request path never creates one). An already-bound or already-
/// consumed record is a reuse, not a fresh authorization.
fn device_approval_error(record: &ApprovalState, action_id: &str) -> Option<&'static str> {
    if record.binding.is_some() || record.operation_digest.is_some() {
        return Some("approval_binding_mismatch");
    }
    if record.tool != DEVICE_ACTION {
        return Some("approval_required");
    }
    if record.status == ApprovalStatus::Rejected {
        return Some("approval_rejected");
    }
    // Edited stays executable, as in may_execute: the edit flow
    // leaves the record in a directly executable state, and the
    // old status-only device gate already accepted it. Requiring
    // exactly Approved here would newly reject Edited device
    // approvals, a behavior regression, not a convergence.
    if record.status != ApprovalStatus::Approved && record.status != ApprovalStatus::Edited {
        return Some("approval_required");
    }
    if record.action_binding.as_ref().is_some_and(|bound| bound != action_id) || record.consumed {
        return Some("approval_binding_mismatch");
    }
    None
}

/// Phase 2 (Q4) device peek: validates without burning, so a
/// device_set that fails on the action side (unknown action, not
/// requested) never consumes the approval, and approval errors
/// keep their old precedence over action errors.
pub(crate) fn check_device_approval(
    state: &AppState,
    tool_call_id: &Option<String>,
    action_id: &str,
) -> Result<(), Box<axum::response::Response>> {
    let forbidden = |error: &str| {
        Box::new(
            (StatusCode::FORBIDDEN, Json(serde_json::json!({ "error": error }))).into_response(),
        )
    };
    let Some(id) = tool_call_id else {
        return Err(forbidden("approval_required"));
    };
    let approvals = state.approvals.lock().expect("approval lock");
    let Some(record) = approvals.get(id) else {
        return Err(forbidden("approval_required"));
    };
    match device_approval_error(record, action_id) {
        Some(error) => Err(forbidden(error)),
        None => Ok(()),
    }
}

/// Phase 2 (Q4) device gate: bind-on-consume. The first device use
/// of an approval binds it to that action id and consumes it, in
/// one lock acquisition, so a second use — for the same action or
/// another — fails with a binding mismatch. A persistence failure
/// returns 500 without executing, and the in-memory consumed flag
/// stays set (fail closed, as in the loop and digest paths).
/// P0-C device gate: the approval authorizes an Effect
/// (`effect_id + input_digest`), not the action record. When
/// `effect_id` is given, the approval must either already be
/// bound to that Effect or be unbound (bound here, at first
/// consume); a binding to a different Effect, or an Effect
/// carrying a different digest, is a mismatch, checked before
/// the approval is burned. Consumption moves the Effect to
/// `authorized`. `Approved | Edited` both execute, as in
/// `may_execute`. The legacy `action_binding` is still recorded
/// alongside, so phase-2 readers keep working. With
/// `effect_id` None (a pre-P0-C action with no planned Effect)
/// this is the legacy gate, unchanged. A persistence failure
/// returns 500 without executing, and the in-memory consumed
/// flag stays set (fail closed, as in the loop and digest
/// paths).
pub(crate) fn consume_device_approval_for_effect(
    state: &AppState,
    tool_call_id: &Option<String>,
    action_id: &str,
    effect_id: Option<&str>,
    digest: Option<&str>,
) -> Result<(), Box<axum::response::Response>> {
    let forbidden = |error: &str| {
        Box::new(
            (StatusCode::FORBIDDEN, Json(serde_json::json!({ "error": error }))).into_response(),
        )
    };
    let Some(id) = tool_call_id else {
        return Err(forbidden("approval_required"));
    };
    let mut approvals = state.approvals.lock().expect("approval lock");
    let Some(record) = approvals.get_mut(id) else {
        return Err(forbidden("approval_required"));
    };
    if let Some(error) = device_approval_error(record, action_id) {
        return Err(forbidden(error));
    }
    if let Some(effect_id) = effect_id {
        if let Some(bound) = &record.effect_binding {
            if bound != effect_id {
                return Err(forbidden("approval_binding_mismatch"));
            }
        }
        match effect_by_id(state, effect_id) {
            Some(effect)
                if digest.is_none_or(|d| effect.input_digest.as_deref() == Some(d))
                    && (effect.status == "planned" || effect.status == "authorized") => {}
            _ => return Err(forbidden("approval_binding_mismatch")),
        }
        record.effect_binding = Some(effect_id.to_string());
    }
    record.action_binding = Some(action_id.to_string());
    record.consumed = true;
    if let Err(detail) = persist_approval(state, id, record) {
        eprintln!("warning: device approval consumption persistence failed: {detail}");
        return Err(Box::new(
            (StatusCode::INTERNAL_SERVER_ERROR, Json(serde_json::json!({ "error": "approval_audit_failed" }))).into_response(),
        ));
    }
    if let Some(effect_id) = effect_id {
        if effect_by_id(state, effect_id).is_some_and(|e| e.status == "planned")
            && transition_effect(state, effect_id, "authorized", None, None).is_err()
        {
            return Err(Box::new(
                (StatusCode::INTERNAL_SERVER_ERROR, Json(serde_json::json!({ "error": "effect_transition_failed" }))).into_response(),
            ));
        }
    }
    Ok(())
}

/// P0-C shared gate for approval-bound writes (files, agent
/// tool calls, task execute). Resolves the Effect the approval
/// authorizes and decides, before any consumption or write:
/// - `Proceed(Some(effect))`: the Effect is `planned` or
///   `authorized`; the caller consumes the approval bound to
///   it and drives it forward.
/// - `Proceed(None)`: no planned Effect exists (a legacy
///   approval); the caller uses the legacy gate and records a
///   terminal row directly.
/// - `Replay(effect)`: the write already reached a terminal
///   Effect (its own, or another Effect with the same
///   idempotency key): return the prior Effect, write nothing,
///   consume nothing.
///
/// An unsettled Effect (`unknown`, `reconciling`, in flight,
/// or a legacy row that cannot be driven) refuses with a 409
/// error response instead of a gate value: write nothing,
/// consume nothing.
/// A digest mismatch against a bound Effect is a 403, never a
/// fallback to the legacy gate: a bound approval can never
/// authorize different parameters.
pub(crate) enum WriteGate {
    Proceed(Option<EffectFileRecord>),
    Replay(EffectFileRecord),
}

pub(crate) fn bound_write_gate(
    state: &AppState,
    tool_call_id: &Option<String>,
    digest: &str,
) -> Result<WriteGate, Box<axum::response::Response>> {
    let forbidden = |error: &str| {
        Box::new(
            (StatusCode::FORBIDDEN, Json(serde_json::json!({ "error": error }))).into_response(),
        )
    };
    let conflict = |error: &'static str, effect: &EffectFileRecord| {
        Box::new(
            (StatusCode::CONFLICT, Json(serde_json::json!({ "error": error, "effect_id": effect.effect_id, "status": effect.status }))).into_response(),
        )
    };
    let Some(id) = tool_call_id else {
        return Ok(WriteGate::Proceed(None));
    };
    let bound_id = {
        let approvals = state.approvals.lock().expect("approval lock");
        approvals.get(id).and_then(|r| r.effect_binding.clone())
    };
    match effect_for_approval(state, id, Some(digest)) {
        Some(effect) => match effect.status.as_str() {
            "planned" | "authorized" => {
                // E2-A §2.4: a bound Effect without an execution
                // id or digest has no key to check — refuse with
                // 409, not the store-broken 500 below.
                if idempotency_key_missing(
                    effect.execution_id.as_deref(),
                    effect.input_digest.as_deref(),
                ) {
                    return Err(Box::new(
                        (
                            StatusCode::CONFLICT,
                            Json(serde_json::json!({ "error": "effect_idempotency_unavailable" })),
                        )
                            .into_response(),
                    ));
                }
                match check_idempotency(
                    state,
                    effect.execution_id.as_deref(),
                    &effect.capability,
                    &effect.operation,
                    &effect.scope,
                    effect.input_digest.as_deref(),
                    Some(&effect.effect_id),
                ) {
                    IdempotencyDecision::Proceed => Ok(WriteGate::Proceed(Some(effect))),
                    IdempotencyDecision::Replay(other) => Ok(WriteGate::Replay(other)),
                    IdempotencyDecision::Blocked(other) => {
                        Err(conflict("effect_idempotency_blocked", &other))
                    }
                    // P0-D: broken migrated-domain store fails
                    // the bound write closed (5xx, not a guess).
                    IdempotencyDecision::Unavailable => Err(Box::new(
                        (
                            StatusCode::INTERNAL_SERVER_ERROR,
                            Json(serde_json::json!({ "error": "sqlite_unavailable" })),
                        )
                            .into_response(),
                    )),
                }
            }
            "succeeded" | "failed" | "reconciled" => Ok(WriteGate::Replay(effect)),
            "unknown" => Err(conflict("effect_unknown", &effect)),
            "reconciling" => Err(conflict("effect_reconciling", &effect)),
            "started" => Err(conflict("effect_in_flight", &effect)),
            _ => Err(conflict("effect_legacy", &effect)),
        },
        None => {
            if let Some(bound_id) = bound_id {
                // Bound to an Effect that exists but carries a
                // different digest: tampering, fail closed, never
                // fall back to the digest-only gate.
                if effect_by_id(state, &bound_id).is_some() {
                    return Err(forbidden("approval_binding_mismatch"));
                }
                // Bound to an Effect that is missing entirely:
                // the Effects store was not persisted across a
                // restart (approvals persist independently), so
                // the planned row did not survive. Fall back to
                // the legacy digest gate, which still checks
                // tool, status, digest and single use: the
                // restart guarantee (an approved, unconsumed
                // approval executes exactly once after reload)
                // outranks attribution to a lost row, and the
                // caller records a fresh terminal row.
                return Ok(WriteGate::Proceed(None));
            }
            Ok(WriteGate::Proceed(None))
        }
    }
}

/// Drive a bound Effect from `authorized` to `started` after
/// consumption. Returns an error response on failure (the
/// approval is already consumed at this point: fail closed,
/// write nothing, and let the operator see the stuck Effect).
pub(crate) fn start_bound_effect(
    state: &AppState,
    effect: &EffectFileRecord,
) -> Result<(), Box<axum::response::Response>> {
    let current = effect_by_id(state, &effect.effect_id);
    match current.as_ref().map(|e| e.status.as_str()) {
        Some("authorized") => transition_effect(state, &effect.effect_id, "started", None, None)
            .map(|_| ())
            .map_err(|_| {
                Box::new(
                    (StatusCode::INTERNAL_SERVER_ERROR, Json(serde_json::json!({ "error": "effect_transition_failed" }))).into_response(),
                )
            }),
        Some("planned") => transition_effect_chain(state, &effect.effect_id, &["authorized", "started"])
            .map(|_| ())
            .map_err(|_| {
                Box::new(
                    (StatusCode::INTERNAL_SERVER_ERROR, Json(serde_json::json!({ "error": "effect_transition_failed" }))).into_response(),
                )
            }),
        _ => Err(Box::new(
            (StatusCode::INTERNAL_SERVER_ERROR, Json(serde_json::json!({ "error": "effect_transition_failed" }))).into_response(),
        )),
    }
}

pub(crate) fn dispatch_agent_tool(state: &AppState, req: ToolCallDto) -> axum::response::Response {
    let arg = |name: &str| req.args.get(name).cloned();
    let result: Result<serde_json::Value, axum::response::Response> = match req.tool.as_str() {
        "echo" => Ok(serde_json::json!(arg("text").unwrap_or_default())),
        "fs.list" => {
            let rel = arg("path").unwrap_or_default();
            match resolve_file(&state.files_root, &rel) {
                Err(_) => Err(bad_request("path escapes file root")),
                Ok(dir) => {
                    if ensure_root(&state.files_root).is_err() {
                        Err((StatusCode::INTERNAL_SERVER_ERROR, Json(serde_json::json!({ "error": "cannot create file root" }))).into_response())
                    } else {
                        match std::fs::read_dir(&dir) {
                            Err(_) => Err((StatusCode::NOT_FOUND, Json(serde_json::json!({ "error": "directory not found" }))).into_response()),
                            Ok(entries) => {
                                let mut out = Vec::new();
                                for entry in entries.flatten() {
                                    let Ok(metadata) = entry.metadata() else { continue };
                                    let name = entry.file_name().to_string_lossy().into_owned();
                                    let path = if rel.is_empty() { name.clone() } else { format!("{rel}/{name}") };
                                    out.push(serde_json::json!({
                                        "name": name,
                                        "path": path,
                                        "is_dir": metadata.is_dir(),
                                        "size_bytes": if metadata.is_dir() { 0 } else { metadata.len() },
                                    }));
                                }
                                out.sort_by(|a, b| a["path"].as_str().cmp(&b["path"].as_str()));
                                Ok(serde_json::Value::Array(out))
                            }
                        }
                    }
                }
            }
        }
        "fs.read" => {
            let Some(path) = arg("path") else { return bad_request("fs.read requires a path arg") };
            match resolve_file(&state.files_root, &path) {
                Err(_) => Err(bad_request("path escapes file root")),
                Ok(full) => match std::fs::read_to_string(&full) {
                    Ok(text) => Ok(serde_json::json!(text)),
                    Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
                        Err((StatusCode::NOT_FOUND, Json(serde_json::json!({ "error": "file not found" }))).into_response())
                    }
                    Err(_) => Err(bad_request("file is not valid UTF-8 text")),
                },
            }
        }
        "fs.write" => {
            let (Some(path), Some(text)) = (arg("path"), arg("text")) else {
                return bad_request("fs.write requires path and text args");
            };
            // AO-6 (Q-AO6-03c/Q-AO6-04): the dispatch-level
            // deny. This arm is the shared funnel — the loop's
            // execute_loop_tool fallthrough and the direct
            // /agent/tool/call route both land here — so a
            // runtime-library write is refused even if a valid
            // approval were presented (deny beats approval).
            if crate::operation_binding::is_runtime_library_path(&path) {
                return (
                    StatusCode::FORBIDDEN,
                    Json(serde_json::json!({ "error": "path_denied" })),
                )
                    .into_response();
            }
            match resolve_file(&state.files_root, &path) {
                Err(_) => Err(bad_request("path escapes file root")),
                Ok(full) => {
                    if let Some(parent) = full.parent() {
                        if std::fs::create_dir_all(parent).is_err() {
                            return (StatusCode::INTERNAL_SERVER_ERROR, Json(serde_json::json!({ "error": "cannot create parent directory" }))).into_response();
                        }
                    }
                    match std::fs::write(&full, text.as_bytes()) {
                        Ok(()) => Ok(serde_json::json!({ "path": path, "size_bytes": text.len() })),
                        Err(_) => Err((StatusCode::INTERNAL_SERVER_ERROR, Json(serde_json::json!({ "error": "cannot write file" }))).into_response()),
                    }
                }
            }
        }
        "fs.delete" => {
            let Some(path) = arg("path") else { return bad_request("fs.delete requires a path arg") };
            // AO-6 follow-up (J4): the dispatch-level deny
            // extends to delete — a runtime-library file is
            // refused even if a valid approval were presented
            // (deny beats approval), the same guard as the
            // fs.write arm above.
            if crate::operation_binding::is_runtime_library_path(&path) {
                return (
                    StatusCode::FORBIDDEN,
                    Json(serde_json::json!({ "error": "path_denied" })),
                )
                    .into_response();
            }
            match resolve_file(&state.files_root, &path) {
                Err(_) => Err(bad_request("path escapes file root")),
                Ok(full) => {
                    if full.is_dir() {
                        Err(bad_request("delete refuses directories"))
                    } else {
                        match std::fs::remove_file(&full) {
                            Ok(()) => Ok(serde_json::json!({ "deleted": true })),
                            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
                                Err((StatusCode::NOT_FOUND, Json(serde_json::json!({ "error": "file not found" }))).into_response())
                            }
                            Err(_) => Err((StatusCode::INTERNAL_SERVER_ERROR, Json(serde_json::json!({ "error": "cannot delete file" }))).into_response()),
                        }
                    }
                }
            }
        }
        _ => Err(bad_request("unknown tool")),
    };
    match result {
        Ok(value) => Json(serde_json::json!({ "tool": req.tool, "result": value, "executed": true })).into_response(),
        Err(response) => response,
    }
}

// --- Connector registry (Task 9) ---
//
// The registry is static on purpose: it lists exactly the two
// Mock connectors this gateway implements, nothing invented.
// Accounts and connection flags are local state (see
// connector_store.rs); there is no OAuth, no real account,
// and no external redirect anywhere in this surface. The
// notes/mail data routes above are untouched by it.

