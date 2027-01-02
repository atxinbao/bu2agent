//! The `reminders_set_completed` approval + Effect gate (R5
//! pilot, brief §2 step 4 / §4).
//!
//! Same digest / Effect semantics as the loop, no second gate:
//!
//! * digest — `operation_digest("reminders.set_completed",
//!   Some("set_completed"), {completed: "true", id})`, the exact
//!   digest the loop's `args_digest` and the direct route's
//!   `device_effect_digest` compute for this tool, so an approval
//!   for one reminder can never authorize another;
//! * approval — digest-bound (`binding: None`), created pending
//!   on the first call; a second call before any decision
//!   returns the same pending approval instead of creating
//!   another one; a rejection is terminal for this digest (a
//!   later call fails with `approval_rejected`, mirroring the
//!   loop: a rejected approval never dispatches);
//! * Effect — created at dispatch time only, never at approval
//!   time, so a pending call leaves the `effects` table empty
//!   (spike assertion). Triple `(device,
//!   reminders.set_completed, <reminder id>)`, idempotency key
//!   `exec:execution-mcp:device.reminders.set_completed:<id>:
//!   <digest>`; the `execution-mcp` scope is a stable channel
//!   id (this server has no loop/task execution), and the
//!   `effects.idempotency_key` UNIQUE constraint is the
//!   cross-process backstop: a racing second dispatch fails the
//!   insert and replays/blocks on the existing row instead of
//!   executing twice;
//! * ids — namespaced `approval-mcp-N` / `effect-mcp-N`,
//!   allocated from `next_numbers`, so MCP rows can never
//!   collide with (or overwrite) the gateway's `approval-N` /
//!   `effect-N` rows: the two writers allocate different PKs
//!   even when interleaved;
//! * dispatch — the whole pre-dispatch section (effect replay
//!   check, approval check, consume, effect create + bind,
//!   `planned -> authorized -> started`) runs under one lock
//!   hold with no await inside, so two concurrent retries in
//!   this process serialize: the second sees the started
//!   Effect and refuses instead of dispatching. The backend
//!   call runs outside the lock (spawn_blocking), then the
//!   terminal transition lands under a fresh lock hold.
//!
//! Crash windows mirror the gateway's digest-only approvals:
//! consume-then-effect-create can strand a consumed approval
//! with no Effect, and a crash after `started` strands the
//! Effect mid-dispatch. A retry in either case answers
//! `unknown` (outcome unsettled, never re-dispatched) instead
//! of guessing.

use std::collections::BTreeMap;
use std::sync::Arc;

use bu2_agent_runtime::approval_store::ApprovalFileRecord;
use bu2_agent_runtime::effect_store::{
    idempotency_key, is_terminal_effect_status, valid_effect_transition, EffectFileRecord,
};
use bu2_agent_runtime::operation_binding::{calendar_create_digest, operation_digest, sha256_hex};
use bu2_connectors::calendar_backend::CalendarError;
use bu2_connectors::calendar_store::{
    calendar_notes_hash, find_by_effect_id, record_calendar_event, CALENDAR_SOURCE_ID,
};
use bu2_connectors::device_backend::ExecuteOutcome;
use bu2_storage_graph::memory_store::{
    delete_memory_tx, get_memory, insert_memory_tx, next_memory_number, MemoryRow, MemoryScope,
    MemorySource,
};
use bu2_storage_graph::sqlite_store::{
    confirm_edge_tx, get_approval, get_edge_by_id, get_source, id_suffix, list_approvals,
    list_effects, next_numbers, now_ms, upsert_approval, upsert_approval_tx, upsert_effect,
    upsert_effect_tx,
};
use rusqlite::{Connection, Transaction};

use crate::{
    dispatch_create_reminder, dispatch_set_completed, reminders_digest, CalendarCreateParams,
    CommitmentsConfirmParams, McpState, MemoryDeactivateParams, MemorySaveParams,
    RemindersCreateParams, AUDIT_KIND_WRITE, ERR_APPROVAL_REJECTED,
    ERR_APPROVAL_REQUIRED, ERR_EFFECT_BLOCKED, ERR_EFFECT_UNKNOWN, ERR_INVALID_ARGUMENTS,
    ERR_NOT_FOUND, ERR_SQLITE_UNAVAILABLE, ERR_TOOL_FAILED, MAX_ID_LEN, MAX_QUERY_CHARS,
    TOOL_CALENDAR_CREATE, TOOL_COMMITMENTS_CONFIRM, TOOL_MEMORY_DEACTIVATE, TOOL_MEMORY_SAVE,
    TOOL_REMINDERS_CREATE, TOOL_REMINDERS_SET_COMPLETED,
};

pub const MAX_MEMORY_CONTENT_CHARS: usize = 16_384;

/// The gate's contract triple (same as the loop's
/// `record_loop_effect` / `plan_loop_effect` for this tool).
pub const CAPABILITY: &str = "device";
pub const OPERATION: &str = "reminders.set_completed";

/// Stable idempotency scope for MCP writes: this server has no
/// loop/task execution, so the key is scoped to the MCP write
/// channel itself. No `executions` row is created for it — the
/// `effects.execution_id` column carries no foreign key, and a
/// standing pseudo-execution row would be picked up by the
/// gateway's P0-E startup scan.
pub const MCP_EXECUTION_ID: &str = "execution-mcp";

/// One audit event for the write tool, collected while the DB
/// lock is held and written after it is released (the audit
/// helper takes the lock itself).
struct WriteAudit {
    event_type: &'static str,
    payload: serde_json::Value,
}

fn audit_payload(
    reminder_id: &str,
    approval_id: Option<&str>,
    effect_id: Option<&str>,
    status: &str,
    error: Option<&str>,
) -> serde_json::Value {
    let mut payload = serde_json::json!({
        "tool": TOOL_REMINDERS_SET_COMPLETED,
        "reminder_id": reminder_id,
        "status": status,
    });
    if let Some(approval_id) = approval_id {
        payload["approval_id"] = serde_json::Value::String(approval_id.to_string());
    }
    if let Some(effect_id) = effect_id {
        payload["effect_id"] = serde_json::Value::String(effect_id.to_string());
    }
    if let Some(error) = error {
        payload["error"] = serde_json::Value::String(error.to_string());
    }
    payload
}

/// The pre-dispatch decision, made under one lock hold.
enum GateDecision {
    /// Answer now (the audit event rides along).
    Immediate {
        result: Result<String, String>,
        audit: WriteAudit,
    },
    /// Dispatch now: the approval is consumed and the Effect
    /// sits at `started` under this effect id.
    Dispatch { effect_id: String, approval_id: String },
}

fn effect_by_key(
    conn: &Connection,
    key: &str,
) -> Result<Option<EffectFileRecord>, String> {
    Ok(list_effects(conn)?
        .into_iter()
        .find(|effect| effect.idempotency_key.as_deref() == Some(key)))
}

fn effect_by_id(
    conn: &Connection,
    effect_id: &str,
) -> Result<Option<EffectFileRecord>, String> {
    Ok(list_effects(conn)?
        .into_iter()
        .find(|effect| effect.effect_id == effect_id))
}

/// The latest digest-bound approval for this digest, if any.
/// Loop-bound records (binding Some) are a different gate and
/// are never touched here.
fn latest_approval_for_digest(
    conn: &Connection,
    digest: &str,
) -> Result<Option<ApprovalFileRecord>, String> {
    let mut candidates: Vec<ApprovalFileRecord> = list_approvals(conn)?
        .into_iter()
        .filter(|record| {
            // The contract tool name (dotted), not the MCP tool
            // name: the approval row must read like a gateway
            // row, so the app's Inbox/decide flows match it.
            record.tool == OPERATION
                && record.binding.is_none()
                && record.operation_digest.as_deref() == Some(digest)
        })
        .collect();
    candidates.sort_by_key(|record| id_suffix(&record.tool_call_id));
    Ok(candidates.pop())
}

fn transition_effect(
    conn: &mut Connection,
    effect: &mut EffectFileRecord,
    to: &str,
) -> Result<(), String> {
    if !valid_effect_transition(&effect.status, to) {
        return Err(format!(
            "invalid effect transition {} -> {}",
            effect.status, to
        ));
    }
    effect.status = to.to_string();
    upsert_effect(conn, effect)
}

/// The recorded outcome of a terminal Effect, replayed without
/// executing again (the loop's `execute_loop_tool` replay arm).
fn replay_terminal(
    reminder_id: &str,
    effect: &EffectFileRecord,
) -> Result<GateDecision, String> {
    let approval_id = effect.approval_id.clone();
    let effect_id = effect.effect_id.clone();
    match effect.status.as_str() {
        "succeeded" => Ok(GateDecision::Immediate {
            result: Ok(serde_json::json!({
                "status": "completed",
                "replayed": true,
                "approval_id": approval_id,
                "effect_id": effect_id,
                "reminder_id": reminder_id,
            })
            .to_string()),
            audit: WriteAudit {
                event_type: "mcp.write.completed",
                payload: audit_payload(
                    reminder_id,
                    approval_id.as_deref(),
                    Some(&effect_id),
                    "completed",
                    None,
                ),
            },
        }),
        "failed" => Ok(GateDecision::Immediate {
            result: Err("reminder set failed".to_string()),
            audit: WriteAudit {
                event_type: "mcp.write.failed",
                payload: audit_payload(
                    reminder_id,
                    approval_id.as_deref(),
                    Some(&effect_id),
                    "failed",
                    Some(ERR_TOOL_FAILED),
                ),
            },
        }),
        "reconciled" => {
            let completed = effect
                .reconciliation
                .as_ref()
                .is_some_and(|r| r.result == "completed");
            if completed {
                replay_terminal(
                    reminder_id,
                    &EffectFileRecord {
                        status: "succeeded".to_string(),
                        ..effect.clone()
                    },
                )
            } else {
                Ok(GateDecision::Immediate {
                    result: Err("reminder set result unknown".to_string()),
                    audit: WriteAudit {
                        event_type: "mcp.write.failed",
                        payload: audit_payload(
                            reminder_id,
                            approval_id.as_deref(),
                            Some(&effect_id),
                            "unknown",
                            Some(ERR_EFFECT_UNKNOWN),
                        ),
                    },
                })
            }
        }
        _ => Err(format!("not a terminal effect: {}", effect.status)),
    }
}

/// An unsettled Effect blocks the retry (the loop's `started` /
/// `unknown` / `reconciling` arms): the outcome is not settled,
/// so never dispatch twice.
fn blocked_on_effect(
    reminder_id: &str,
    effect: &EffectFileRecord,
) -> GateDecision {
    let (error, event_type) = match effect.status.as_str() {
        "unknown" | "reconciling" => (ERR_EFFECT_UNKNOWN, "mcp.write.failed"),
        _ => (ERR_EFFECT_BLOCKED, "mcp.write.failed"),
    };
    GateDecision::Immediate {
        result: Err("reminder set result unknown; query the reminder to observe its state"
            .to_string()),
        audit: WriteAudit {
            event_type,
            payload: audit_payload(
                reminder_id,
                effect.approval_id.as_deref(),
                Some(&effect.effect_id),
                &effect.status,
                Some(error),
            ),
        },
    }
}

impl McpState {
    /// `reminders_set_completed`: create-or-retry the gated
    /// write for one reminder id. See the module docs for the
    /// full state machine.
    pub async fn reminders_set_completed(&self, reminder_id: String) -> Result<String, String> {
        if reminder_id.trim().is_empty() || reminder_id.len() > MAX_ID_LEN {
            let audit = WriteAudit {
                event_type: "mcp.write.failed",
                payload: audit_payload(
                    &reminder_id,
                    None,
                    None,
                    "failed",
                    Some(ERR_INVALID_ARGUMENTS),
                ),
            };
            self.audit(AUDIT_KIND_WRITE, TOOL_REMINDERS_SET_COMPLETED, audit.event_type, audit.payload);
            return Err("invalid arguments: id is required".to_string());
        }
        let digest = reminders_digest(&reminder_id);
        let key = idempotency_key(
            MCP_EXECUTION_ID,
            CAPABILITY,
            OPERATION,
            &reminder_id,
            &digest,
        );

        // Phase 1 — one lock hold, no await: replay check,
        // approval check, consume, effect create + bind,
        // planned -> authorized -> started.
        let decision = (|| -> Result<GateDecision, String> {
            let mut conn = self
                .db
                .lock()
                .map_err(|_| ERR_SQLITE_UNAVAILABLE.to_string())?;
            if let Some(effect) = effect_by_key(&conn, &key)? {
                if is_terminal_effect_status(&effect.status) {
                    return replay_terminal(&reminder_id, &effect);
                }
                return Ok(blocked_on_effect(&reminder_id, &effect));
            }
            let approval = latest_approval_for_digest(&conn, &digest)?;
            match approval {
                None => {
                    let (_, _, next_appr) = next_numbers(&conn)?;
                    let approval_id = format!("approval-mcp-{next_appr}");
                    let record = ApprovalFileRecord {
                        tool_call_id: approval_id.clone(),
                        tool: OPERATION.to_string(),
                        status: "pending".to_string(),
                        binding: None,
                        consumed: false,
                        operation_digest: Some(digest.clone()),
                        action_binding: None,
                        effect_binding: None,
                        // Redacted summary, never raw args: the
                        // reminder id names the target; the title
                        // stays out of the approval record.
                        message: Some(format!("{OPERATION} {reminder_id}")),
                        command: None,
                        consumed_by_worker_session_id: None,
                        version: None,
                        supersedes_version: None,
                    };
                    upsert_approval(&mut conn, &record)?;
                    Ok(GateDecision::Immediate {
                        result: Ok(serde_json::json!({
                            "status": "pending",
                            "approval_id": approval_id,
                            "tool": TOOL_REMINDERS_SET_COMPLETED,
                            "reminder_id": reminder_id,
                        })
                        .to_string()),
                        audit: WriteAudit {
                            event_type: "mcp.write.pending",
                            payload: audit_payload(
                                &reminder_id,
                                Some(&approval_id),
                                None,
                                "pending",
                                None,
                            ),
                        },
                    })
                }
                Some(record) if record.status == "pending" || record.status == "edited" => {
                    let approval_id = record.tool_call_id.clone();
                    Ok(GateDecision::Immediate {
                        result: Ok(serde_json::json!({
                            "status": "pending",
                            "approval_id": approval_id,
                            "tool": TOOL_REMINDERS_SET_COMPLETED,
                            "reminder_id": reminder_id,
                        })
                        .to_string()),
                        audit: WriteAudit {
                            event_type: "mcp.write.pending",
                            payload: audit_payload(
                                &reminder_id,
                                Some(&approval_id),
                                None,
                                "pending",
                                None,
                            ),
                        },
                    })
                }
                Some(record) if record.status == "rejected" => {
                    let approval_id = record.tool_call_id.clone();
                    Ok(GateDecision::Immediate {
                        result: Err("approval_rejected".to_string()),
                        audit: WriteAudit {
                            event_type: "mcp.write.failed",
                            payload: audit_payload(
                                &reminder_id,
                                Some(&approval_id),
                                None,
                                "rejected",
                                Some(ERR_APPROVAL_REJECTED),
                            ),
                        },
                    })
                }
                Some(mut record) if record.status == "approved" && !record.consumed => {
                    let approval_id = record.tool_call_id.clone();
                    // Single-use consumption, persisted before
                    // any dispatch (the gateway's consume gate):
                    // a persistence failure returns without
                    // executing, and the approval stays
                    // unconsumed for a later retry.
                    record.consumed = true;
                    if let Err(detail) = upsert_approval(&mut conn, &record) {
                        return Err(format!("approval_audit_failed: {detail}"));
                    }
                    // The Effect is created at dispatch time
                    // only (never at approval time): a pending
                    // call leaves the effects table empty.
                    let (_, next_effect, _) = next_numbers(&conn)?;
                    let effect_id = format!("effect-mcp-{next_effect}");
                    let mut effect = EffectFileRecord {
                        effect_id: effect_id.clone(),
                        execution_id: Some(MCP_EXECUTION_ID.to_string()),
                        capability: CAPABILITY.to_string(),
                        operation: OPERATION.to_string(),
                        scope: reminder_id.clone(),
                        input_digest: Some(digest.clone()),
                        approval_id: Some(approval_id.clone()),
                        status: "planned".to_string(),
                        idempotency_key: Some(key.clone()),
                        origin_device_id: self.origin_device_id.clone(),
                        schema_version: 1,
                        reconciliation: None,
                        detail: None,
                    };
                    match upsert_effect(&mut conn, &effect) {
                        Ok(()) => {}
                        Err(detail) => {
                            // A racing retry in another process
                            // won the insert: the UNIQUE key
                            // backstop fires here, so replay or
                            // block on the existing row instead
                            // of executing twice.
                            if let Some(existing) = effect_by_key(&conn, &key)? {
                                if is_terminal_effect_status(&existing.status) {
                                    return replay_terminal(&reminder_id, &existing);
                                }
                                return Ok(blocked_on_effect(&reminder_id, &existing));
                            }
                            return Err(format!("effect record failed: {detail}"));
                        }
                    }
                    // Bind the approval to the Effect it
                    // authorizes (the gateway's consume gate
                    // binds at first consume); a failure here
                    // fails closed before any dispatch.
                    record.effect_binding = Some(effect_id.clone());
                    if let Err(detail) = upsert_approval(&mut conn, &record) {
                        return Err(format!("approval_audit_failed: {detail}"));
                    }
                    transition_effect(&mut conn, &mut effect, "authorized")?;
                    transition_effect(&mut conn, &mut effect, "started")?;
                    Ok(GateDecision::Dispatch {
                        effect_id,
                        approval_id,
                    })
                }
                Some(record) if record.status == "approved" && record.consumed => {
                    // Consumed approval, no Effect: the
                    // consume-then-create crash window (same
                    // hole as the gateway's digest-only
                    // approvals). Outcome unsettled — never
                    // re-dispatch on a guess.
                    let approval_id = record.tool_call_id.clone();
                    Ok(GateDecision::Immediate {
                        result: Err(
                            "reminder set result unknown; query the reminder to observe its state"
                                .to_string(),
                        ),
                        audit: WriteAudit {
                            event_type: "mcp.write.failed",
                            payload: audit_payload(
                                &reminder_id,
                                Some(&approval_id),
                                None,
                                "unknown",
                                Some(ERR_EFFECT_UNKNOWN),
                            ),
                        },
                    })
                }
                Some(record) => {
                    let approval_id = record.tool_call_id.clone();
                    Ok(GateDecision::Immediate {
                        result: Err("approval_required".to_string()),
                        audit: WriteAudit {
                            event_type: "mcp.write.failed",
                            payload: audit_payload(
                                &reminder_id,
                                Some(&approval_id),
                                None,
                                "failed",
                                Some(ERR_APPROVAL_REQUIRED),
                            ),
                        },
                    })
                }
            }
        })();
        let decision = match decision {
            Ok(decision) => decision,
            Err(detail) => {
                // sqlite errors (and the audit failures that wrap
                // them) keep their code; a logic failure (e.g. an
                // invalid Effect transition) is a tool failure.
                let code = if detail.starts_with("sqlite:")
                    || detail.starts_with("approval_audit_failed")
                    || detail.starts_with("effect record failed")
                {
                    ERR_SQLITE_UNAVAILABLE
                } else {
                    ERR_TOOL_FAILED
                };
                let audit = WriteAudit {
                    event_type: "mcp.write.failed",
                    payload: audit_payload(
                        &reminder_id,
                        None,
                        None,
                        "failed",
                        Some(code),
                    ),
                };
                self.audit(AUDIT_KIND_WRITE, TOOL_REMINDERS_SET_COMPLETED, audit.event_type, audit.payload);
                return Err(detail);
            }
        };
        let (effect_id, approval_id) = match decision {
            GateDecision::Immediate { result, audit } => {
                self.audit(AUDIT_KIND_WRITE, TOOL_REMINDERS_SET_COMPLETED, audit.event_type, audit.payload);
                return result;
            }
            GateDecision::Dispatch {
                effect_id,
                approval_id,
            } => (effect_id, approval_id),
        };

        // Phase 2 — dispatch outside the lock.
        let outcome = dispatch_set_completed(Arc::clone(&self.backend), reminder_id.clone()).await;

        // Phase 3 — terminal transition under a fresh lock hold.
        let (result, audit) = (|| -> (Result<String, String>, WriteAudit) {
            let terminal = match &outcome {
                ExecuteOutcome::Completed(_) => "succeeded",
                ExecuteOutcome::Failed(_) => "failed",
                ExecuteOutcome::Unknown => "unknown",
                // The loop maps AwaitingAuthorization to a
                // Failed outcome (the write was not attempted
                // and the user must authorize in Devices
                // first); the Effect records the same word.
                ExecuteOutcome::AwaitingAuthorization => "failed",
            };
            let locked = self.db.lock();
            let mut conn = match locked {
                Ok(conn) => conn,
                Err(_) => {
                    return (
                        Err("reminder set result unknown; query the reminder to observe its state"
                            .to_string()),
                        WriteAudit {
                            event_type: "mcp.write.failed",
                            payload: audit_payload(
                                &reminder_id,
                                Some(&approval_id),
                                Some(&effect_id),
                                "unknown",
                                Some(ERR_EFFECT_UNKNOWN),
                            ),
                        },
                    );
                }
            };
            let transition = (|| -> Result<(), String> {
                let Some(mut effect) = effect_by_id(&conn, &effect_id)? else {
                    return Err("effect row missing".to_string());
                };
                transition_effect(&mut conn, &mut effect, terminal)
            })();
            if let Err(detail) = transition {
                eprintln!("warning: MCP effect terminal transition failed ({detail}); dispatch already ran, outcome unsettled in the ledger");
                return (
                    Err("reminder set result unknown; query the reminder to observe its state"
                        .to_string()),
                    WriteAudit {
                        event_type: "mcp.write.failed",
                        payload: audit_payload(
                            &reminder_id,
                            Some(&approval_id),
                            Some(&effect_id),
                            "unknown",
                            Some(ERR_EFFECT_UNKNOWN),
                        ),
                    },
                );
            }
            match outcome {
                ExecuteOutcome::Completed(reminder) => (
                    Ok(serde_json::json!({
                        "status": "completed",
                        "approval_id": approval_id,
                        "effect_id": effect_id,
                        "reminder_id": reminder.id,
                        "title": reminder.title,
                        "completed": reminder.completed,
                    })
                    .to_string()),
                    WriteAudit {
                        event_type: "mcp.write.completed",
                        payload: audit_payload(
                            &reminder_id,
                            Some(&approval_id),
                            Some(&effect_id),
                            "completed",
                            None,
                        ),
                    },
                ),
                ExecuteOutcome::Failed(error) => (
                    Err(format!("reminder set failed: {}", error.kind.as_str())),
                    WriteAudit {
                        event_type: "mcp.write.failed",
                        payload: audit_payload(
                            &reminder_id,
                            Some(&approval_id),
                            Some(&effect_id),
                            "failed",
                            Some(ERR_TOOL_FAILED),
                        ),
                    },
                ),
                ExecuteOutcome::Unknown => (
                    Err("reminder set result unknown; query the reminder to observe its state"
                        .to_string()),
                    WriteAudit {
                        event_type: "mcp.write.failed",
                        payload: audit_payload(
                            &reminder_id,
                            Some(&approval_id),
                            Some(&effect_id),
                            "unknown",
                            Some(ERR_EFFECT_UNKNOWN),
                        ),
                    },
                ),
                ExecuteOutcome::AwaitingAuthorization => (
                    Err("reminders authorization is not granted; authorize it in Devices first"
                        .to_string()),
                    WriteAudit {
                        event_type: "mcp.write.failed",
                        payload: audit_payload(
                            &reminder_id,
                            Some(&approval_id),
                            Some(&effect_id),
                            "failed",
                            Some(ERR_TOOL_FAILED),
                        ),
                    },
                ),
            }
        })();
        self.audit(AUDIT_KIND_WRITE, TOOL_REMINDERS_SET_COMPLETED, audit.event_type, audit.payload);
        result
    }

    /// Store-level decide, mirroring the gateway's
    /// `/approval/decide` single-decision guard: a pending,
    /// unconsumed record moves to Approved/Rejected (persisted
    /// through `upsert_approval`, so the version + event chain
    /// match the gateway's); any other state is a 409-style
    /// error, and an already-approved unconsumed record is an
    /// idempotent no-op. Tests and the window script use this
    /// to simulate the in-app decision; production uses the
    /// app's own decide route over the same SQLite rows.
    pub fn decide_approval(&self, approval_id: &str, approve: bool) -> Result<(), String> {
        let mut conn = self
            .db
            .lock()
            .map_err(|_| ERR_SQLITE_UNAVAILABLE.to_string())?;
        let Some(mut record) = get_approval(&conn, approval_id)? else {
            return Err("unknown approval".to_string());
        };
        let status = if approve { "approved" } else { "rejected" };
        if status == "approved" && record.status == "approved" && !record.consumed {
            return Ok(());
        }
        if record.consumed || record.status != "pending" {
            return Err("approval already decided".to_string());
        }
        record.status = status.to_string();
        if let Err(detail) = upsert_approval(&mut conn, &record) {
            return Err(format!("approval_audit_failed: {detail}"));
        }
        Ok(())
    }
}

// ---------------------------------------------------------------------
// Phase 1 expansion: reminders_create, calendar_create, memory_save,
// memory_deactivate, commitments_confirm.
// All five reuse the exact same digest-bound approval + single-use
// consume + Effect ledger + audit pattern as reminders_set_completed.
// ---------------------------------------------------------------------

const CAP_CALENDAR: &str = "calendar";
const OP_CALENDAR_CREATE: &str = "create";
const TOOL_CONTRACT_CALENDAR_CREATE: &str = "calendar.create";

const OP_REMINDERS_CREATE: &str = "reminders.create";

const CAP_MEMORY: &str = "memory";
const OP_MEMORY_SAVE: &str = "memory.save";
const OP_MEMORY_DEACTIVATE: &str = "memory.deactivate";

const CAP_CONTEXT: &str = "context";
const OP_EDGES_CONFIRM: &str = "edges.confirm";

fn latest_approval_for_tool_and_digest(
    conn: &Connection,
    contract_tool: &str,
    digest: &str,
) -> Result<Option<ApprovalFileRecord>, String> {
    let mut candidates: Vec<ApprovalFileRecord> = list_approvals(conn)?
        .into_iter()
        .filter(|record| {
            record.tool == contract_tool
                && record.binding.is_none()
                && record.operation_digest.as_deref() == Some(digest)
        })
        .collect();
    candidates.sort_by_key(|record| id_suffix(&record.tool_call_id));
    Ok(candidates.pop())
}

fn new_pending_approval(
    conn: &Connection,
    contract_tool: &str,
    digest: &str,
    message: String,
) -> Result<ApprovalFileRecord, String> {
    let (_, _, next_appr) = next_numbers(conn)?;
    Ok(ApprovalFileRecord {
        tool_call_id: format!("approval-mcp-{next_appr}"),
        tool: contract_tool.to_string(),
        status: "pending".to_string(),
        binding: None,
        consumed: false,
        operation_digest: Some(digest.to_string()),
        action_binding: None,
        effect_binding: None,
        message: Some(message),
        command: None,
        consumed_by_worker_session_id: None,
        version: None,
        supersedes_version: None,
    })
}

fn walk_effect_succeeded_tx(
    tx: &Transaction<'_>,
    effect: &mut EffectFileRecord,
    detail: Option<String>,
) -> Result<(), String> {
    effect.status = "planned".to_string();
    upsert_effect_tx(tx, effect)?;
    effect.status = "authorized".to_string();
    upsert_effect_tx(tx, effect)?;
    effect.status = "started".to_string();
    upsert_effect_tx(tx, effect)?;
    effect.detail = detail;
    effect.status = "succeeded".to_string();
    upsert_effect_tx(tx, effect)?;
    Ok(())
}

fn write_audit(
    tool: &str,
    status: &str,
    approval_id: Option<&str>,
    effect_id: Option<&str>,
    error: Option<&str>,
    extra: &[(&str, &str)],
) -> serde_json::Value {
    let mut payload = serde_json::json!({
        "tool": tool,
        "status": status,
    });
    if let Some(id) = approval_id {
        payload["approval_id"] = serde_json::Value::String(id.to_string());
    }
    if let Some(id) = effect_id {
        payload["effect_id"] = serde_json::Value::String(id.to_string());
    }
    if let Some(err) = error {
        payload["error"] = serde_json::Value::String(err.to_string());
    }
    for (k, v) in extra {
        payload[*k] = serde_json::Value::String((*v).to_string());
    }
    payload
}

impl McpState {
    pub async fn reminders_create(&self, params: RemindersCreateParams) -> Result<String, String> {
        let title = params.title.trim().to_string();
        if title.is_empty() || title.chars().count() > MAX_QUERY_CHARS {
            self.audit(
                AUDIT_KIND_WRITE,
                TOOL_REMINDERS_CREATE,
                "mcp.write.failed",
                write_audit(TOOL_REMINDERS_CREATE, "failed", None, None, Some(ERR_INVALID_ARGUMENTS), &[]),
            );
            return Err("invalid arguments: title is required (1..=4096 chars)".to_string());
        }
        let notes = params.notes.filter(|s| !s.is_empty());
        let title_hash = sha256_hex(title.as_bytes());
        let notes_hash = sha256_hex(notes.as_deref().unwrap_or("").as_bytes());
        let digest = operation_digest(
            OP_REMINDERS_CREATE,
            None,
            &BTreeMap::from([
                ("notes_hash".to_string(), notes_hash),
                ("title_hash".to_string(), title_hash),
            ]),
        );
        let key = idempotency_key(MCP_EXECUTION_ID, CAPABILITY, OP_REMINDERS_CREATE, &digest, &digest);

        let decision = (|| -> Result<GateDecision, String> {
            let mut conn = self.db.lock().map_err(|_| ERR_SQLITE_UNAVAILABLE.to_string())?;
            if let Some(effect) = effect_by_key(&conn, &key)? {
                if is_terminal_effect_status(&effect.status) {
                    let reminder_id = effect.detail.clone();
                    let status = if effect.status == "succeeded" { "completed" } else { "failed" };
                    let (ev, err_code, res) = if effect.status == "succeeded" {
                        (
                            "mcp.write.completed",
                            None,
                            Ok(serde_json::json!({
                                "status": "completed",
                                "replayed": true,
                                "approval_id": effect.approval_id,
                                "effect_id": effect.effect_id,
                                "reminder_id": reminder_id,
                            }).to_string()),
                        )
                    } else {
                        ("mcp.write.failed", Some(ERR_TOOL_FAILED), Err("reminder create failed".to_string()))
                    };
                    let extra: Vec<(&str, &str)> = effect
                        .detail
                        .as_deref()
                        .map(|id| vec![("reminder_id", id)])
                        .unwrap_or_default();
                    return Ok(GateDecision::Immediate {
                        result: res,
                        audit: WriteAudit {
                            event_type: ev,
                            payload: write_audit(
                                TOOL_REMINDERS_CREATE,
                                status,
                                effect.approval_id.as_deref(),
                                Some(&effect.effect_id),
                                err_code,
                                &extra,
                            ),
                        },
                    });
                }
                return Ok(GateDecision::Immediate {
                    result: Err("reminder create result unknown; query reminders to observe state".to_string()),
                    audit: WriteAudit {
                        event_type: "mcp.write.failed",
                        payload: write_audit(
                            TOOL_REMINDERS_CREATE,
                            &effect.status,
                            effect.approval_id.as_deref(),
                            Some(&effect.effect_id),
                            Some(ERR_EFFECT_UNKNOWN),
                            &[],
                        ),
                    },
                });
            }
            match latest_approval_for_tool_and_digest(&conn, OP_REMINDERS_CREATE, &digest)? {
                None => {
                    let msg = format!("{OP_REMINDERS_CREATE} (title_len={})", title.chars().count());
                    let record = new_pending_approval(&conn, OP_REMINDERS_CREATE, &digest, msg)?;
                    let approval_id = record.tool_call_id.clone();
                    upsert_approval(&mut conn, &record)?;
                    Ok(GateDecision::Immediate {
                        result: Ok(serde_json::json!({
                            "status": "pending",
                            "approval_id": approval_id,
                            "tool": TOOL_REMINDERS_CREATE,
                        }).to_string()),
                        audit: WriteAudit {
                            event_type: "mcp.write.pending",
                            payload: write_audit(TOOL_REMINDERS_CREATE, "pending", Some(&approval_id), None, None, &[]),
                        },
                    })
                }
                Some(record) if record.status == "pending" || record.status == "edited" => {
                    let approval_id = record.tool_call_id;
                    Ok(GateDecision::Immediate {
                        result: Ok(serde_json::json!({
                            "status": "pending",
                            "approval_id": approval_id,
                            "tool": TOOL_REMINDERS_CREATE,
                        }).to_string()),
                        audit: WriteAudit {
                            event_type: "mcp.write.pending",
                            payload: write_audit(TOOL_REMINDERS_CREATE, "pending", Some(&approval_id), None, None, &[]),
                        },
                    })
                }
                Some(record) if record.status == "rejected" => Ok(GateDecision::Immediate {
                    result: Err("approval_rejected".to_string()),
                    audit: WriteAudit {
                        event_type: "mcp.write.failed",
                        payload: write_audit(
                            TOOL_REMINDERS_CREATE,
                            "rejected",
                            Some(&record.tool_call_id),
                            None,
                            Some(ERR_APPROVAL_REJECTED),
                            &[],
                        ),
                    },
                }),
                Some(mut record) if record.status == "approved" && !record.consumed => {
                    let approval_id = record.tool_call_id.clone();
                    record.consumed = true;
                    upsert_approval(&mut conn, &record)?;
                    let (_, next_effect, _) = next_numbers(&conn)?;
                    let effect_id = format!("effect-mcp-{next_effect}");
                    let mut effect = EffectFileRecord {
                        effect_id: effect_id.clone(),
                        execution_id: Some(MCP_EXECUTION_ID.to_string()),
                        capability: CAPABILITY.to_string(),
                        operation: OP_REMINDERS_CREATE.to_string(),
                        scope: digest.clone(),
                        input_digest: Some(digest.clone()),
                        approval_id: Some(approval_id.clone()),
                        status: "planned".to_string(),
                        idempotency_key: Some(key.clone()),
                        origin_device_id: self.origin_device_id.clone(),
                        schema_version: 1,
                        reconciliation: None,
                        detail: None,
                    };
                    upsert_effect(&mut conn, &effect)?;
                    record.effect_binding = Some(effect_id.clone());
                    upsert_approval(&mut conn, &record)?;
                    transition_effect(&mut conn, &mut effect, "authorized")?;
                    transition_effect(&mut conn, &mut effect, "started")?;
                    Ok(GateDecision::Dispatch { effect_id, approval_id })
                }
                Some(record) if record.status == "approved" && record.consumed => {
                    Ok(GateDecision::Immediate {
                        result: Err("reminder create result unknown; query reminders to observe state".to_string()),
                        audit: WriteAudit {
                            event_type: "mcp.write.failed",
                            payload: write_audit(
                                TOOL_REMINDERS_CREATE,
                                "unknown",
                                Some(&record.tool_call_id),
                                None,
                                Some(ERR_EFFECT_UNKNOWN),
                                &[],
                            ),
                        },
                    })
                }
                Some(record) => Ok(GateDecision::Immediate {
                    result: Err("approval_required".to_string()),
                    audit: WriteAudit {
                        event_type: "mcp.write.failed",
                        payload: write_audit(
                            TOOL_REMINDERS_CREATE,
                            "failed",
                            Some(&record.tool_call_id),
                            None,
                            Some(ERR_APPROVAL_REQUIRED),
                            &[],
                        ),
                    },
                }),
            }
        })()?;

        let (effect_id, approval_id) = match decision {
            GateDecision::Immediate { result, audit } => {
                self.audit(AUDIT_KIND_WRITE, TOOL_REMINDERS_CREATE, audit.event_type, audit.payload);
                return result;
            }
            GateDecision::Dispatch { effect_id, approval_id } => (effect_id, approval_id),
        };

        let outcome = dispatch_create_reminder(Arc::clone(&self.backend), title, notes).await;
        let (result, audit) = {
            let terminal = match &outcome {
                ExecuteOutcome::Completed(_) => "succeeded",
                ExecuteOutcome::Unknown => "unknown",
                ExecuteOutcome::Failed(_) | ExecuteOutcome::AwaitingAuthorization => "failed",
            };
            let detail = match &outcome {
                ExecuteOutcome::Completed(r) => Some(r.id.clone()),
                _ => None,
            };
            if let Ok(mut conn) = self.db.lock() {
                if let Ok(Some(mut effect)) = effect_by_id(&conn, &effect_id) {
                    if detail.is_some() {
                        effect.detail = detail;
                    }
                    let _ = transition_effect(&mut conn, &mut effect, terminal);
                }
            }
            match outcome {
                ExecuteOutcome::Completed(reminder) => (
                    Ok(serde_json::json!({
                        "status": "completed",
                        "replayed": false,
                        "approval_id": approval_id,
                        "effect_id": effect_id,
                        "reminder_id": reminder.id,
                        "title": reminder.title,
                        "completed": reminder.completed,
                    }).to_string()),
                    WriteAudit {
                        event_type: "mcp.write.completed",
                        payload: write_audit(
                            TOOL_REMINDERS_CREATE,
                            "completed",
                            Some(&approval_id),
                            Some(&effect_id),
                            None,
                            &[("reminder_id", &reminder.id)],
                        ),
                    },
                ),
                ExecuteOutcome::Failed(error) => (
                    Err(format!("reminder create failed: {}", error.kind.as_str())),
                    WriteAudit {
                        event_type: "mcp.write.failed",
                        payload: write_audit(
                            TOOL_REMINDERS_CREATE,
                            "failed",
                            Some(&approval_id),
                            Some(&effect_id),
                            Some(ERR_TOOL_FAILED),
                            &[],
                        ),
                    },
                ),
                ExecuteOutcome::Unknown => (
                    Err("reminder create result unknown; query reminders to observe state".to_string()),
                    WriteAudit {
                        event_type: "mcp.write.failed",
                        payload: write_audit(
                            TOOL_REMINDERS_CREATE,
                            "unknown",
                            Some(&approval_id),
                            Some(&effect_id),
                            Some(ERR_EFFECT_UNKNOWN),
                            &[],
                        ),
                    },
                ),
                ExecuteOutcome::AwaitingAuthorization => (
                    Err("reminders authorization is not granted; authorize it in Devices first".to_string()),
                    WriteAudit {
                        event_type: "mcp.write.failed",
                        payload: write_audit(
                            TOOL_REMINDERS_CREATE,
                            "failed",
                            Some(&approval_id),
                            Some(&effect_id),
                            Some(ERR_TOOL_FAILED),
                            &[],
                        ),
                    },
                ),
            }
        };
        self.audit(AUDIT_KIND_WRITE, TOOL_REMINDERS_CREATE, audit.event_type, audit.payload);
        result
    }

    pub async fn calendar_create(&self, params: CalendarCreateParams) -> Result<String, String> {
        let title = params.title.trim().to_string();
        if title.is_empty() || title.chars().count() > MAX_QUERY_CHARS || params.start_ms <= 0 || params.end_ms <= params.start_ms {
            self.audit(
                AUDIT_KIND_WRITE,
                TOOL_CALENDAR_CREATE,
                "mcp.write.failed",
                write_audit(TOOL_CALENDAR_CREATE, "failed", None, None, Some(ERR_INVALID_ARGUMENTS), &[]),
            );
            return Err("invalid arguments: non-empty title, start_ms > 0 and end_ms > start_ms required".to_string());
        }
        let all_day = params.all_day.unwrap_or(false);
        let requested_opt = params.calendar_id.map(|s| s.trim().to_string()).filter(|s| !s.is_empty());
        let requested_cal = requested_opt.clone().unwrap_or_else(|| "default".to_string());
        let location = params.location.filter(|s| !s.is_empty());
        let notes = params.notes.filter(|s| !s.is_empty());
        let title_hash = sha256_hex(title.as_bytes());
        let location_hash = sha256_hex(location.as_deref().unwrap_or("").as_bytes());
        let notes_hash = calendar_notes_hash(notes.as_deref());
        let digest = calendar_create_digest(
            &requested_cal,
            &title_hash,
            params.start_ms,
            params.end_ms,
            all_day,
            &location_hash,
            &notes_hash,
        );
        let key = idempotency_key(
            MCP_EXECUTION_ID,
            CAP_CALENDAR,
            OP_CALENDAR_CREATE,
            &requested_cal,
            &digest,
        );

        let decision = (|| -> Result<GateDecision, String> {
            let mut conn = self.db.lock().map_err(|_| ERR_SQLITE_UNAVAILABLE.to_string())?;
            if let Some(effect) = effect_by_key(&conn, &key)? {
                if is_terminal_effect_status(&effect.status) {
                    if effect.status == "succeeded" {
                        let fact = find_by_effect_id(&conn, &effect.effect_id)?;
                        let event_id = fact.as_ref().map(|r| r.event_id.as_str()).unwrap_or("");
                        let cal_id = fact.as_ref().map(|r| r.calendar_id.as_str()).unwrap_or(&requested_cal);
                        return Ok(GateDecision::Immediate {
                            result: Ok(serde_json::json!({
                                "status": "completed",
                                "replayed": true,
                                "approval_id": effect.approval_id,
                                "effect_id": effect.effect_id,
                                "event_id": event_id,
                                "calendar_id": cal_id,
                            }).to_string()),
                            audit: WriteAudit {
                                event_type: "mcp.write.completed",
                                payload: write_audit(
                                    TOOL_CALENDAR_CREATE,
                                    "completed",
                                    effect.approval_id.as_deref(),
                                    Some(&effect.effect_id),
                                    None,
                                    &[("calendar_id", cal_id), ("event_id", event_id)],
                                ),
                            },
                        });
                    }
                    return Ok(GateDecision::Immediate {
                        result: Err("calendar create failed".to_string()),
                        audit: WriteAudit {
                            event_type: "mcp.write.failed",
                            payload: write_audit(
                                TOOL_CALENDAR_CREATE,
                                &effect.status,
                                effect.approval_id.as_deref(),
                                Some(&effect.effect_id),
                                Some(ERR_TOOL_FAILED),
                                &[("calendar_id", &requested_cal)],
                            ),
                        },
                    });
                }
                return Ok(GateDecision::Immediate {
                    result: Err("calendar create result unknown; check Calendar to observe state".to_string()),
                    audit: WriteAudit {
                        event_type: "mcp.write.failed",
                        payload: write_audit(
                            TOOL_CALENDAR_CREATE,
                            &effect.status,
                            effect.approval_id.as_deref(),
                            Some(&effect.effect_id),
                            Some(ERR_EFFECT_UNKNOWN),
                            &[("calendar_id", &requested_cal)],
                        ),
                    },
                });
            }
            if matches!(get_source(&conn, CALENDAR_SOURCE_ID)?, Some(src) if src.status == "disconnected") {
                return Ok(GateDecision::Immediate {
                    result: Err("source_disconnected".to_string()),
                    audit: WriteAudit {
                        event_type: "mcp.write.failed",
                        payload: write_audit(
                            TOOL_CALENDAR_CREATE,
                            "failed",
                            None,
                            None,
                            Some(ERR_TOOL_FAILED),
                            &[("calendar_id", &requested_cal)],
                        ),
                    },
                });
            }
            match latest_approval_for_tool_and_digest(&conn, TOOL_CONTRACT_CALENDAR_CREATE, &digest)? {
                None => {
                    let msg = format!(
                        "{TOOL_CONTRACT_CALENDAR_CREATE} {requested_cal} {}..{} all_day={all_day} title_len={}",
                        params.start_ms,
                        params.end_ms,
                        title.chars().count()
                    );
                    let record = new_pending_approval(&conn, TOOL_CONTRACT_CALENDAR_CREATE, &digest, msg)?;
                    let approval_id = record.tool_call_id.clone();
                    upsert_approval(&mut conn, &record)?;
                    Ok(GateDecision::Immediate {
                        result: Ok(serde_json::json!({
                            "status": "pending",
                            "approval_id": approval_id,
                            "tool": TOOL_CALENDAR_CREATE,
                            "calendar_id": requested_cal,
                        }).to_string()),
                        audit: WriteAudit {
                            event_type: "mcp.write.pending",
                            payload: write_audit(
                                TOOL_CALENDAR_CREATE,
                                "pending",
                                Some(&approval_id),
                                None,
                                None,
                                &[("calendar_id", &requested_cal)],
                            ),
                        },
                    })
                }
                Some(record) if record.status == "pending" || record.status == "edited" => {
                    let approval_id = record.tool_call_id;
                    Ok(GateDecision::Immediate {
                        result: Ok(serde_json::json!({
                            "status": "pending",
                            "approval_id": approval_id,
                            "tool": TOOL_CALENDAR_CREATE,
                            "calendar_id": requested_cal,
                        }).to_string()),
                        audit: WriteAudit {
                            event_type: "mcp.write.pending",
                            payload: write_audit(
                                TOOL_CALENDAR_CREATE,
                                "pending",
                                Some(&approval_id),
                                None,
                                None,
                                &[("calendar_id", &requested_cal)],
                            ),
                        },
                    })
                }
                Some(record) if record.status == "rejected" => Ok(GateDecision::Immediate {
                    result: Err("approval_rejected".to_string()),
                    audit: WriteAudit {
                        event_type: "mcp.write.failed",
                        payload: write_audit(
                            TOOL_CALENDAR_CREATE,
                            "rejected",
                            Some(&record.tool_call_id),
                            None,
                            Some(ERR_APPROVAL_REJECTED),
                            &[("calendar_id", &requested_cal)],
                        ),
                    },
                }),
                Some(mut record) if record.status == "approved" && !record.consumed => {
                    let approval_id = record.tool_call_id.clone();
                    record.consumed = true;
                    upsert_approval(&mut conn, &record)?;
                    let (_, next_effect, _) = next_numbers(&conn)?;
                    let effect_id = format!("effect-mcp-{next_effect}");
                    let mut effect = EffectFileRecord {
                        effect_id: effect_id.clone(),
                        execution_id: Some(MCP_EXECUTION_ID.to_string()),
                        capability: CAP_CALENDAR.to_string(),
                        operation: OP_CALENDAR_CREATE.to_string(),
                        scope: requested_cal.clone(),
                        input_digest: Some(digest.clone()),
                        approval_id: Some(approval_id.clone()),
                        status: "planned".to_string(),
                        idempotency_key: Some(key.clone()),
                        origin_device_id: self.origin_device_id.clone(),
                        schema_version: 1,
                        reconciliation: None,
                        detail: None,
                    };
                    upsert_effect(&mut conn, &effect)?;
                    record.effect_binding = Some(effect_id.clone());
                    upsert_approval(&mut conn, &record)?;
                    transition_effect(&mut conn, &mut effect, "authorized")?;
                    transition_effect(&mut conn, &mut effect, "started")?;
                    Ok(GateDecision::Dispatch { effect_id, approval_id })
                }
                Some(record) if record.status == "approved" && record.consumed => {
                    Ok(GateDecision::Immediate {
                        result: Err("calendar create result unknown; check Calendar to observe state".to_string()),
                        audit: WriteAudit {
                            event_type: "mcp.write.failed",
                            payload: write_audit(
                                TOOL_CALENDAR_CREATE,
                                "unknown",
                                Some(&record.tool_call_id),
                                None,
                                Some(ERR_EFFECT_UNKNOWN),
                                &[("calendar_id", &requested_cal)],
                            ),
                        },
                    })
                }
                Some(record) => Ok(GateDecision::Immediate {
                    result: Err("approval_required".to_string()),
                    audit: WriteAudit {
                        event_type: "mcp.write.failed",
                        payload: write_audit(
                            TOOL_CALENDAR_CREATE,
                            "failed",
                            Some(&record.tool_call_id),
                            None,
                            Some(ERR_APPROVAL_REQUIRED),
                            &[("calendar_id", &requested_cal)],
                        ),
                    },
                }),
            }
        })()?;

        let (effect_id, approval_id) = match decision {
            GateDecision::Immediate { result, audit } => {
                self.audit(AUDIT_KIND_WRITE, TOOL_CALENDAR_CREATE, audit.event_type, audit.payload);
                return result;
            }
            GateDecision::Dispatch { effect_id, approval_id } => (effect_id, approval_id),
        };

        let backend = Arc::clone(&self.calendar_backend);
        let title_owned = title.clone();
        let location_owned = location.clone();
        let notes_owned = notes.clone();
        let req_cal_owned = requested_opt.clone();
        let outcome = tokio::task::spawn_blocking(move || {
            let cal_id = match req_cal_owned {
                Some(id) => id,
                None => backend.default_calendar_id()?,
            };
            let created = backend.create_event(
                &cal_id,
                &title_owned,
                params.start_ms,
                params.end_ms,
                all_day,
                location_owned.as_deref(),
                notes_owned.as_deref(),
            )?;
            Ok::<_, CalendarError>((cal_id, created))
        })
        .await;

        let (result, audit) = match outcome {
            Ok(Ok((actual_cal_id, created))) => {
                let recorded = {
                    let mut conn = self.db.lock().map_err(|_| ERR_SQLITE_UNAVAILABLE.to_string())?;
                    let row_res = record_calendar_event(
                        &mut conn,
                        &created,
                        &actual_cal_id,
                        &title,
                        location.as_deref(),
                        &notes_hash,
                        notes.as_deref(),
                        &key,
                        &effect_id,
                        MCP_EXECUTION_ID,
                        "",
                        &self.origin_device_id,
                    );
                    let row = row_res?;
                    if let Some(mut effect) = effect_by_id(&conn, &effect_id)? {
                        effect.detail = Some(row.event_id.clone());
                        transition_effect(&mut conn, &mut effect, "succeeded")?;
                    }
                    row
                };
                (
                    Ok(serde_json::json!({
                        "status": "completed",
                        "replayed": false,
                        "approval_id": approval_id,
                        "effect_id": effect_id,
                        "event_id": recorded.event_id,
                        "calendar_id": recorded.calendar_id,
                    }).to_string()),
                    WriteAudit {
                        event_type: "mcp.write.completed",
                        payload: write_audit(
                            TOOL_CALENDAR_CREATE,
                            "completed",
                            Some(&approval_id),
                            Some(&effect_id),
                            None,
                            &[("calendar_id", &recorded.calendar_id), ("event_id", &recorded.event_id)],
                        ),
                    },
                )
            }
            Ok(Err(CalendarError::Unverified)) | Err(_) => {
                if let Ok(mut conn) = self.db.lock() {
                    if let Ok(Some(mut effect)) = effect_by_id(&conn, &effect_id) {
                        let _ = transition_effect(&mut conn, &mut effect, "unknown");
                    }
                }
                (
                    Err("calendar create result unknown; check Calendar to observe state".to_string()),
                    WriteAudit {
                        event_type: "mcp.write.failed",
                        payload: write_audit(
                            TOOL_CALENDAR_CREATE,
                            "unknown",
                            Some(&approval_id),
                            Some(&effect_id),
                            Some(ERR_EFFECT_UNKNOWN),
                            &[("calendar_id", &requested_cal)],
                        ),
                    },
                )
            }
            Ok(Err(err)) => {
                let code = match err {
                    CalendarError::NotFound => ERR_NOT_FOUND,
                    _ => ERR_TOOL_FAILED,
                };
                if let Ok(mut conn) = self.db.lock() {
                    if let Ok(Some(mut effect)) = effect_by_id(&conn, &effect_id) {
                        let _ = transition_effect(&mut conn, &mut effect, "failed");
                    }
                }
                let msg = match err {
                    CalendarError::Denied => "calendar access denied",
                    CalendarError::NotFound => "calendar not found",
                    CalendarError::Unavailable(_) => "calendar unavailable on this platform",
                    _ => "calendar create failed",
                };
                (
                    Err(msg.to_string()),
                    WriteAudit {
                        event_type: "mcp.write.failed",
                        payload: write_audit(
                            TOOL_CALENDAR_CREATE,
                            "failed",
                            Some(&approval_id),
                            Some(&effect_id),
                            Some(code),
                            &[("calendar_id", &requested_cal)],
                        ),
                    },
                )
            }
        };
        self.audit(AUDIT_KIND_WRITE, TOOL_CALENDAR_CREATE, audit.event_type, audit.payload);
        result
    }

    pub fn memory_save(&self, params: MemorySaveParams) -> Result<String, String> {
        let layer = params.layer.as_deref().unwrap_or("user");
        let content = params.content.trim().to_string();
        if (layer != "user" && layer != "project")
            || content.is_empty()
            || content.chars().count() > MAX_MEMORY_CONTENT_CHARS
        {
            self.audit(
                AUDIT_KIND_WRITE,
                TOOL_MEMORY_SAVE,
                "mcp.write.failed",
                write_audit(TOOL_MEMORY_SAVE, "failed", None, None, Some(ERR_INVALID_ARGUMENTS), &[]),
            );
            return Err("invalid arguments: layer must be user|project and content must be 1..=16384 chars".to_string());
        }
        let content_hash = sha256_hex(content.as_bytes());
        let digest = operation_digest(
            OP_MEMORY_SAVE,
            None,
            &BTreeMap::from([
                ("content_hash".to_string(), content_hash),
                ("layer".to_string(), layer.to_string()),
            ]),
        );
        let key = idempotency_key(MCP_EXECUTION_ID, CAP_MEMORY, OP_MEMORY_SAVE, layer, &digest);

        let (result, audit) = (|| -> Result<(Result<String, String>, WriteAudit), String> {
            let mut conn = self.db.lock().map_err(|_| ERR_SQLITE_UNAVAILABLE.to_string())?;
            let tx = conn.transaction().map_err(|e| format!("sqlite: {e}"))?;
            if let Some(effect) = effect_by_key(&tx, &key)? {
                if is_terminal_effect_status(&effect.status) {
                    let mem_id = effect.detail.as_deref().unwrap_or("");
                    tx.commit().map_err(|e| format!("sqlite: {e}"))?;
                    return Ok((
                        Ok(serde_json::json!({
                            "status": "completed",
                            "replayed": true,
                            "approval_id": effect.approval_id,
                            "effect_id": effect.effect_id,
                            "memory_id": mem_id,
                            "layer": layer,
                        }).to_string()),
                        WriteAudit {
                            event_type: "mcp.write.completed",
                            payload: write_audit(
                                TOOL_MEMORY_SAVE,
                                "completed",
                                effect.approval_id.as_deref(),
                                Some(&effect.effect_id),
                                None,
                                &[("layer", layer), ("memory_id", mem_id)],
                            ),
                        },
                    ));
                }
                return Ok((
                    Err("effect_blocked".to_string()),
                    WriteAudit {
                        event_type: "mcp.write.failed",
                        payload: write_audit(
                            TOOL_MEMORY_SAVE,
                            &effect.status,
                            effect.approval_id.as_deref(),
                            Some(&effect.effect_id),
                            Some(ERR_EFFECT_BLOCKED),
                            &[("layer", layer)],
                        ),
                    },
                ));
            }
            match latest_approval_for_tool_and_digest(&tx, OP_MEMORY_SAVE, &digest)? {
                None => {
                    let msg = format!("{OP_MEMORY_SAVE} layer={layer} chars={}", content.chars().count());
                    let record = new_pending_approval(&tx, OP_MEMORY_SAVE, &digest, msg)?;
                    let approval_id = record.tool_call_id.clone();
                    upsert_approval_tx(&tx, &record)?;
                    tx.commit().map_err(|e| format!("sqlite: {e}"))?;
                    Ok((
                        Ok(serde_json::json!({
                            "status": "pending",
                            "approval_id": approval_id,
                            "tool": TOOL_MEMORY_SAVE,
                            "layer": layer,
                        }).to_string()),
                        WriteAudit {
                            event_type: "mcp.write.pending",
                            payload: write_audit(
                                TOOL_MEMORY_SAVE,
                                "pending",
                                Some(&approval_id),
                                None,
                                None,
                                &[("layer", layer)],
                            ),
                        },
                    ))
                }
                Some(record) if record.status == "pending" || record.status == "edited" => {
                    let approval_id = record.tool_call_id;
                    tx.commit().map_err(|e| format!("sqlite: {e}"))?;
                    Ok((
                        Ok(serde_json::json!({
                            "status": "pending",
                            "approval_id": approval_id,
                            "tool": TOOL_MEMORY_SAVE,
                            "layer": layer,
                        }).to_string()),
                        WriteAudit {
                            event_type: "mcp.write.pending",
                            payload: write_audit(
                                TOOL_MEMORY_SAVE,
                                "pending",
                                Some(&approval_id),
                                None,
                                None,
                                &[("layer", layer)],
                            ),
                        },
                    ))
                }
                Some(record) if record.status == "rejected" => Ok((
                    Err("approval_rejected".to_string()),
                    WriteAudit {
                        event_type: "mcp.write.failed",
                        payload: write_audit(
                            TOOL_MEMORY_SAVE,
                            "rejected",
                            Some(&record.tool_call_id),
                            None,
                            Some(ERR_APPROVAL_REJECTED),
                            &[("layer", layer)],
                        ),
                    },
                )),
                Some(mut record) if record.status == "approved" && !record.consumed => {
                    let approval_id = record.tool_call_id.clone();
                    let (_, next_effect, _) = next_numbers(&tx)?;
                    let effect_id = format!("effect-mcp-{next_effect}");
                    let memory_id = format!("memory-mcp-{}", next_memory_number(&tx)?);
                    record.consumed = true;
                    record.effect_binding = Some(effect_id.clone());
                    upsert_approval_tx(&tx, &record)?;
                    let mut effect = EffectFileRecord {
                        effect_id: effect_id.clone(),
                        execution_id: Some(MCP_EXECUTION_ID.to_string()),
                        capability: CAP_MEMORY.to_string(),
                        operation: OP_MEMORY_SAVE.to_string(),
                        scope: layer.to_string(),
                        input_digest: Some(digest),
                        approval_id: Some(approval_id.clone()),
                        status: "planned".to_string(),
                        idempotency_key: Some(key),
                        origin_device_id: self.origin_device_id.clone(),
                        schema_version: 1,
                        reconciliation: None,
                        detail: None,
                    };
                    walk_effect_succeeded_tx(&tx, &mut effect, Some(memory_id.clone()))?;
                    let now = now_ms();
                    let source = MemorySource {
                        session_id: None,
                        execution_id: Some(MCP_EXECUTION_ID.to_string()),
                        source_id: None,
                        author: "mcp".to_string(),
                        created_ms: now,
                    };
                    insert_memory_tx(
                        &tx,
                        &MemoryRow {
                            memory_id: memory_id.clone(),
                            layer: layer.to_string(),
                            scope_json: MemoryScope::default().canonical(),
                            content,
                            source_json: source.canonical(),
                            created_ms: now,
                            updated_ms: now,
                            deleted: false,
                            origin_device_id: self.origin_device_id.clone(),
                            schema_version: 1,
                        },
                    )?;
                    tx.commit().map_err(|e| format!("sqlite: {e}"))?;
                    Ok((
                        Ok(serde_json::json!({
                            "status": "completed",
                            "replayed": false,
                            "approval_id": approval_id,
                            "effect_id": effect_id,
                            "memory_id": memory_id,
                            "layer": layer,
                        }).to_string()),
                        WriteAudit {
                            event_type: "mcp.write.completed",
                            payload: write_audit(
                                TOOL_MEMORY_SAVE,
                                "completed",
                                Some(&approval_id),
                                Some(&effect_id),
                                None,
                                &[("layer", layer), ("memory_id", &memory_id)],
                            ),
                        },
                    ))
                }
                Some(record) if record.status == "approved" && record.consumed => Ok((
                    Err("effect_unknown".to_string()),
                    WriteAudit {
                        event_type: "mcp.write.failed",
                        payload: write_audit(
                            TOOL_MEMORY_SAVE,
                            "unknown",
                            Some(&record.tool_call_id),
                            None,
                            Some(ERR_EFFECT_UNKNOWN),
                            &[("layer", layer)],
                        ),
                    },
                )),
                Some(record) => Ok((
                    Err("approval_required".to_string()),
                    WriteAudit {
                        event_type: "mcp.write.failed",
                        payload: write_audit(
                            TOOL_MEMORY_SAVE,
                            "failed",
                            Some(&record.tool_call_id),
                            None,
                            Some(ERR_APPROVAL_REQUIRED),
                            &[("layer", layer)],
                        ),
                    },
                )),
            }
        })()?;
        self.audit(AUDIT_KIND_WRITE, TOOL_MEMORY_SAVE, audit.event_type, audit.payload);
        result
    }

    pub fn memory_deactivate(&self, params: MemoryDeactivateParams) -> Result<String, String> {
        let memory_id = params.memory_id.trim().to_string();
        if memory_id.is_empty() || memory_id.len() > MAX_ID_LEN {
            self.audit(
                AUDIT_KIND_WRITE,
                TOOL_MEMORY_DEACTIVATE,
                "mcp.write.failed",
                write_audit(TOOL_MEMORY_DEACTIVATE, "failed", None, None, Some(ERR_INVALID_ARGUMENTS), &[]),
            );
            return Err("invalid arguments: memory_id is required".to_string());
        }
        let digest = operation_digest(
            OP_MEMORY_DEACTIVATE,
            None,
            &BTreeMap::from([("memory_id".to_string(), memory_id.clone())]),
        );
        let key = idempotency_key(MCP_EXECUTION_ID, CAP_MEMORY, OP_MEMORY_DEACTIVATE, &memory_id, &digest);

        let (result, audit) = (|| -> Result<(Result<String, String>, WriteAudit), String> {
            let mut conn = self.db.lock().map_err(|_| ERR_SQLITE_UNAVAILABLE.to_string())?;
            let tx = conn.transaction().map_err(|e| format!("sqlite: {e}"))?;
            if let Some(effect) = effect_by_key(&tx, &key)? {
                if is_terminal_effect_status(&effect.status) {
                    tx.commit().map_err(|e| format!("sqlite: {e}"))?;
                    return Ok((
                        Ok(serde_json::json!({
                            "status": "completed",
                            "replayed": true,
                            "approval_id": effect.approval_id,
                            "effect_id": effect.effect_id,
                            "memory_id": memory_id,
                        }).to_string()),
                        WriteAudit {
                            event_type: "mcp.write.completed",
                            payload: write_audit(
                                TOOL_MEMORY_DEACTIVATE,
                                "completed",
                                effect.approval_id.as_deref(),
                                Some(&effect.effect_id),
                                None,
                                &[("memory_id", &memory_id)],
                            ),
                        },
                    ));
                }
                return Ok((
                    Err("effect_blocked".to_string()),
                    WriteAudit {
                        event_type: "mcp.write.failed",
                        payload: write_audit(
                            TOOL_MEMORY_DEACTIVATE,
                            &effect.status,
                            effect.approval_id.as_deref(),
                            Some(&effect.effect_id),
                            Some(ERR_EFFECT_BLOCKED),
                            &[("memory_id", &memory_id)],
                        ),
                    },
                ));
            }
            match get_memory(&tx, &memory_id)? {
                Some(row) if !row.deleted => {}
                _ => {
                    return Ok((
                        Err("memory not found".to_string()),
                        WriteAudit {
                            event_type: "mcp.write.failed",
                            payload: write_audit(
                                TOOL_MEMORY_DEACTIVATE,
                                "failed",
                                None,
                                None,
                                Some(ERR_NOT_FOUND),
                                &[("memory_id", &memory_id)],
                            ),
                        },
                    ));
                }
            }
            match latest_approval_for_tool_and_digest(&tx, OP_MEMORY_DEACTIVATE, &digest)? {
                None => {
                    let record = new_pending_approval(&tx, OP_MEMORY_DEACTIVATE, &digest, format!("{OP_MEMORY_DEACTIVATE} {memory_id}"))?;
                    let approval_id = record.tool_call_id.clone();
                    upsert_approval_tx(&tx, &record)?;
                    tx.commit().map_err(|e| format!("sqlite: {e}"))?;
                    Ok((
                        Ok(serde_json::json!({
                            "status": "pending",
                            "approval_id": approval_id,
                            "tool": TOOL_MEMORY_DEACTIVATE,
                            "memory_id": memory_id,
                        }).to_string()),
                        WriteAudit {
                            event_type: "mcp.write.pending",
                            payload: write_audit(
                                TOOL_MEMORY_DEACTIVATE,
                                "pending",
                                Some(&approval_id),
                                None,
                                None,
                                &[("memory_id", &memory_id)],
                            ),
                        },
                    ))
                }
                Some(record) if record.status == "pending" || record.status == "edited" => {
                    let approval_id = record.tool_call_id;
                    tx.commit().map_err(|e| format!("sqlite: {e}"))?;
                    Ok((
                        Ok(serde_json::json!({
                            "status": "pending",
                            "approval_id": approval_id,
                            "tool": TOOL_MEMORY_DEACTIVATE,
                            "memory_id": memory_id,
                        }).to_string()),
                        WriteAudit {
                            event_type: "mcp.write.pending",
                            payload: write_audit(
                                TOOL_MEMORY_DEACTIVATE,
                                "pending",
                                Some(&approval_id),
                                None,
                                None,
                                &[("memory_id", &memory_id)],
                            ),
                        },
                    ))
                }
                Some(record) if record.status == "rejected" => Ok((
                    Err("approval_rejected".to_string()),
                    WriteAudit {
                        event_type: "mcp.write.failed",
                        payload: write_audit(
                            TOOL_MEMORY_DEACTIVATE,
                            "rejected",
                            Some(&record.tool_call_id),
                            None,
                            Some(ERR_APPROVAL_REJECTED),
                            &[("memory_id", &memory_id)],
                        ),
                    },
                )),
                Some(mut record) if record.status == "approved" && !record.consumed => {
                    let approval_id = record.tool_call_id.clone();
                    let (_, next_effect, _) = next_numbers(&tx)?;
                    let effect_id = format!("effect-mcp-{next_effect}");
                    record.consumed = true;
                    record.effect_binding = Some(effect_id.clone());
                    upsert_approval_tx(&tx, &record)?;
                    let mut effect = EffectFileRecord {
                        effect_id: effect_id.clone(),
                        execution_id: Some(MCP_EXECUTION_ID.to_string()),
                        capability: CAP_MEMORY.to_string(),
                        operation: OP_MEMORY_DEACTIVATE.to_string(),
                        scope: memory_id.clone(),
                        input_digest: Some(digest),
                        approval_id: Some(approval_id.clone()),
                        status: "planned".to_string(),
                        idempotency_key: Some(key),
                        origin_device_id: self.origin_device_id.clone(),
                        schema_version: 1,
                        reconciliation: None,
                        detail: None,
                    };
                    walk_effect_succeeded_tx(&tx, &mut effect, Some(memory_id.clone()))?;
                    let Some(_) = delete_memory_tx(&tx, &memory_id, &self.origin_device_id)? else {
                        return Err("memory not found".to_string());
                    };
                    tx.commit().map_err(|e| format!("sqlite: {e}"))?;
                    Ok((
                        Ok(serde_json::json!({
                            "status": "completed",
                            "replayed": false,
                            "approval_id": approval_id,
                            "effect_id": effect_id,
                            "memory_id": memory_id,
                            "deleted": true,
                        }).to_string()),
                        WriteAudit {
                            event_type: "mcp.write.completed",
                            payload: write_audit(
                                TOOL_MEMORY_DEACTIVATE,
                                "completed",
                                Some(&approval_id),
                                Some(&effect_id),
                                None,
                                &[("memory_id", &memory_id)],
                            ),
                        },
                    ))
                }
                Some(record) if record.status == "approved" && record.consumed => Ok((
                    Err("effect_unknown".to_string()),
                    WriteAudit {
                        event_type: "mcp.write.failed",
                        payload: write_audit(
                            TOOL_MEMORY_DEACTIVATE,
                            "unknown",
                            Some(&record.tool_call_id),
                            None,
                            Some(ERR_EFFECT_UNKNOWN),
                            &[("memory_id", &memory_id)],
                        ),
                    },
                )),
                Some(record) => Ok((
                    Err("approval_required".to_string()),
                    WriteAudit {
                        event_type: "mcp.write.failed",
                        payload: write_audit(
                            TOOL_MEMORY_DEACTIVATE,
                            "failed",
                            Some(&record.tool_call_id),
                            None,
                            Some(ERR_APPROVAL_REQUIRED),
                            &[("memory_id", &memory_id)],
                        ),
                    },
                )),
            }
        })()?;
        self.audit(AUDIT_KIND_WRITE, TOOL_MEMORY_DEACTIVATE, audit.event_type, audit.payload);
        result
    }

    pub fn commitments_confirm(&self, params: CommitmentsConfirmParams) -> Result<String, String> {
        let edge_id = params.edge_id.trim().to_string();
        if edge_id.is_empty() || edge_id.len() > MAX_ID_LEN {
            self.audit(
                AUDIT_KIND_WRITE,
                TOOL_COMMITMENTS_CONFIRM,
                "mcp.write.failed",
                write_audit(TOOL_COMMITMENTS_CONFIRM, "failed", None, None, Some(ERR_INVALID_ARGUMENTS), &[]),
            );
            return Err("invalid arguments: edge_id is required".to_string());
        }
        let digest = operation_digest(
            OP_EDGES_CONFIRM,
            Some("confirm"),
            &BTreeMap::from([("edge_id".to_string(), edge_id.clone())]),
        );
        let key = idempotency_key(MCP_EXECUTION_ID, CAP_CONTEXT, OP_EDGES_CONFIRM, &edge_id, &digest);

        let (result, audit) = (|| -> Result<(Result<String, String>, WriteAudit), String> {
            let mut conn = self.db.lock().map_err(|_| ERR_SQLITE_UNAVAILABLE.to_string())?;
            let tx = conn.transaction().map_err(|e| format!("sqlite: {e}"))?;
            if let Some(effect) = effect_by_key(&tx, &key)? {
                if is_terminal_effect_status(&effect.status) {
                    tx.commit().map_err(|e| format!("sqlite: {e}"))?;
                    return Ok((
                        Ok(serde_json::json!({
                            "status": "completed",
                            "replayed": true,
                            "approval_id": effect.approval_id,
                            "effect_id": effect.effect_id,
                            "edge_id": edge_id,
                        }).to_string()),
                        WriteAudit {
                            event_type: "mcp.write.completed",
                            payload: write_audit(
                                TOOL_COMMITMENTS_CONFIRM,
                                "completed",
                                effect.approval_id.as_deref(),
                                Some(&effect.effect_id),
                                None,
                                &[("edge_id", &edge_id)],
                            ),
                        },
                    ));
                }
                return Ok((
                    Err("effect_blocked".to_string()),
                    WriteAudit {
                        event_type: "mcp.write.failed",
                        payload: write_audit(
                            TOOL_COMMITMENTS_CONFIRM,
                            &effect.status,
                            effect.approval_id.as_deref(),
                            Some(&effect.effect_id),
                            Some(ERR_EFFECT_BLOCKED),
                            &[("edge_id", &edge_id)],
                        ),
                    },
                ));
            }
            let edge = match get_edge_by_id(&tx, &edge_id)? {
                Some(edge) => edge,
                None => {
                    return Ok((
                        Err("edge_not_found".to_string()),
                        WriteAudit {
                            event_type: "mcp.write.failed",
                            payload: write_audit(
                                TOOL_COMMITMENTS_CONFIRM,
                                "failed",
                                None,
                                None,
                                Some(ERR_NOT_FOUND),
                                &[("edge_id", &edge_id)],
                            ),
                        },
                    ));
                }
            };
            if edge.status != "candidate" {
                return Ok((
                    Err("edge_not_candidate".to_string()),
                    WriteAudit {
                        event_type: "mcp.write.failed",
                        payload: write_audit(
                            TOOL_COMMITMENTS_CONFIRM,
                            "failed",
                            None,
                            None,
                            Some(ERR_TOOL_FAILED),
                            &[("edge_id", &edge_id)],
                        ),
                    },
                ));
            }
            match latest_approval_for_tool_and_digest(&tx, OP_EDGES_CONFIRM, &digest)? {
                None => {
                    let record = new_pending_approval(&tx, OP_EDGES_CONFIRM, &digest, format!("{OP_EDGES_CONFIRM} {edge_id}"))?;
                    let approval_id = record.tool_call_id.clone();
                    upsert_approval_tx(&tx, &record)?;
                    tx.commit().map_err(|e| format!("sqlite: {e}"))?;
                    Ok((
                        Ok(serde_json::json!({
                            "status": "pending",
                            "approval_id": approval_id,
                            "tool": TOOL_COMMITMENTS_CONFIRM,
                            "edge_id": edge_id,
                        }).to_string()),
                        WriteAudit {
                            event_type: "mcp.write.pending",
                            payload: write_audit(
                                TOOL_COMMITMENTS_CONFIRM,
                                "pending",
                                Some(&approval_id),
                                None,
                                None,
                                &[("edge_id", &edge_id)],
                            ),
                        },
                    ))
                }
                Some(record) if record.status == "pending" || record.status == "edited" => {
                    let approval_id = record.tool_call_id;
                    tx.commit().map_err(|e| format!("sqlite: {e}"))?;
                    Ok((
                        Ok(serde_json::json!({
                            "status": "pending",
                            "approval_id": approval_id,
                            "tool": TOOL_COMMITMENTS_CONFIRM,
                            "edge_id": edge_id,
                        }).to_string()),
                        WriteAudit {
                            event_type: "mcp.write.pending",
                            payload: write_audit(
                                TOOL_COMMITMENTS_CONFIRM,
                                "pending",
                                Some(&approval_id),
                                None,
                                None,
                                &[("edge_id", &edge_id)],
                            ),
                        },
                    ))
                }
                Some(record) if record.status == "rejected" => Ok((
                    Err("approval_rejected".to_string()),
                    WriteAudit {
                        event_type: "mcp.write.failed",
                        payload: write_audit(
                            TOOL_COMMITMENTS_CONFIRM,
                            "rejected",
                            Some(&record.tool_call_id),
                            None,
                            Some(ERR_APPROVAL_REJECTED),
                            &[("edge_id", &edge_id)],
                        ),
                    },
                )),
                Some(mut record) if record.status == "approved" && !record.consumed => {
                    let approval_id = record.tool_call_id.clone();
                    let (_, next_effect, _) = next_numbers(&tx)?;
                    let effect_id = format!("effect-mcp-{next_effect}");
                    record.consumed = true;
                    record.effect_binding = Some(effect_id.clone());
                    upsert_approval_tx(&tx, &record)?;
                    let mut effect = EffectFileRecord {
                        effect_id: effect_id.clone(),
                        execution_id: Some(MCP_EXECUTION_ID.to_string()),
                        capability: CAP_CONTEXT.to_string(),
                        operation: OP_EDGES_CONFIRM.to_string(),
                        scope: edge_id.clone(),
                        input_digest: Some(digest),
                        approval_id: Some(approval_id.clone()),
                        status: "planned".to_string(),
                        idempotency_key: Some(key),
                        origin_device_id: self.origin_device_id.clone(),
                        schema_version: 1,
                        reconciliation: None,
                        detail: None,
                    };
                    walk_effect_succeeded_tx(&tx, &mut effect, Some(edge_id.clone()))?;
                    let flipped = confirm_edge_tx(&tx, &edge_id, &effect_id, now_ms() as i64)?;
                    if !flipped {
                        return Err("edge_not_candidate".to_string());
                    }
                    tx.commit().map_err(|e| format!("sqlite: {e}"))?;
                    Ok((
                        Ok(serde_json::json!({
                            "status": "completed",
                            "replayed": false,
                            "approval_id": approval_id,
                            "effect_id": effect_id,
                            "edge_id": edge_id,
                        }).to_string()),
                        WriteAudit {
                            event_type: "mcp.write.completed",
                            payload: write_audit(
                                TOOL_COMMITMENTS_CONFIRM,
                                "completed",
                                Some(&approval_id),
                                Some(&effect_id),
                                None,
                                &[("edge_id", &edge_id)],
                            ),
                        },
                    ))
                }
                Some(record) if record.status == "approved" && record.consumed => Ok((
                    Err("effect_unknown".to_string()),
                    WriteAudit {
                        event_type: "mcp.write.failed",
                        payload: write_audit(
                            TOOL_COMMITMENTS_CONFIRM,
                            "unknown",
                            Some(&record.tool_call_id),
                            None,
                            Some(ERR_EFFECT_UNKNOWN),
                            &[("edge_id", &edge_id)],
                        ),
                    },
                )),
                Some(record) => Ok((
                    Err("approval_required".to_string()),
                    WriteAudit {
                        event_type: "mcp.write.failed",
                        payload: write_audit(
                            TOOL_COMMITMENTS_CONFIRM,
                            "failed",
                            Some(&record.tool_call_id),
                            None,
                            Some(ERR_APPROVAL_REQUIRED),
                            &[("edge_id", &edge_id)],
                        ),
                    },
                )),
            }
        })()?;
        self.audit(AUDIT_KIND_WRITE, TOOL_COMMITMENTS_CONFIRM, audit.event_type, audit.payload);
        result
    }
}
