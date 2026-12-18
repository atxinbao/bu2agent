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

use std::sync::Arc;

use bu2_agent_runtime::approval_store::ApprovalFileRecord;
use bu2_agent_runtime::effect_store::{
    idempotency_key, is_terminal_effect_status, valid_effect_transition, EffectFileRecord,
};
use bu2_connectors::device_backend::ExecuteOutcome;
use bu2_storage_graph::sqlite_store::{
    get_approval, id_suffix, list_approvals, list_effects, next_numbers, upsert_approval,
    upsert_effect,
};
use rusqlite::Connection;

use crate::{
    dispatch_set_completed, reminders_digest, McpState, AUDIT_KIND_WRITE, ERR_APPROVAL_REQUIRED,
    ERR_APPROVAL_REJECTED, ERR_EFFECT_BLOCKED, ERR_EFFECT_UNKNOWN, ERR_INVALID_ARGUMENTS,
    ERR_SQLITE_UNAVAILABLE, ERR_TOOL_FAILED, MAX_ID_LEN, TOOL_REMINDERS_SET_COMPLETED,
};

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
