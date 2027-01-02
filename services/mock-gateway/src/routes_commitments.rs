//! R4: the missed-commitment radar (`GET /api/commitments`),
//! the per-item confirm flow
//! (`POST /api/commitments/{edge_id}/confirm`), and the MCP
//! activity summary (`GET /api/mcp/summary`).
//!
//! The radar lists `promised_to_send` edges by status:
//! `status=confirmed&overdue=1` is the war-room radar
//! (Q-R4-04 (a): confirmed + `due_ms` already passed; a
//! confirmed edge without `due_ms` never enters it),
//! `status=candidate` is the queue the card confirms one
//! by one. A candidate never enters the radar list, and
//! a confirmed edge never re-enters the queue.
//!
//! The confirm flow (Q-R4-03 (a)) mirrors R5's
//! `reminders_set_completed` gate — same digest /
//! Effect semantics, no second gate — with one
//! deliberate tightening: the dispatch commits the
//! approval consume, the Effect's terminal transition
//! AND the edge flip in ONE transaction under the
//! SQLite lock (the dispatch is a local DB write, no
//! backend call, so there is no reason to split it).
//! That closes the consume-then-create crash window
//! R5 still has (approved + consumed with no Effect
//! answers `effect_unknown` and never re-dispatches).
//!
//! States, in order:
//!
//! * First call: no approval exists for this edge's
//!   digest, so a pending digest-bound approval is
//!   created and the call answers
//!   `{"status":"pending","approval_id":...}` — no
//!   Effect row, the edge stays `candidate`.
//! * The user decides the approval in the existing
//!   Approvals UI (`POST /approval/decide`).
//! * Second call, approved + unconsumed: the single
//!   transaction consumes the approval, walks the
//!   Effect `planned -> authorized -> started ->
//!   succeeded`, flips the edge `candidate ->
//!   confirmed` bound to that Effect, and answers
//!   `{"status":"completed","replayed":false,...}`.
//! * Third call: the Effect is terminal, so the call
//!   replays it (`"replayed":true`, same `effect_id`)
//!   without executing again.
//! * Rejected approval: 409 `approval_rejected`.
//! * Approved + consumed with no Effect by key:
//!   409 `effect_unknown`, never re-dispatched.
//! * Edge missing: 404 `edge_not_found`; edge not a
//!   candidate (and no Effect to replay): 409
//!   `edge_not_candidate`.
//!
//! The digest is the Q5 unified `operation_digest`
//! over `("edges.confirm", "confirm", {"edge_id"})`,
//! so the approval is bound to exactly this edge;
//! the idempotency key is the P0-A
//! `exec:execution-gateway:context.edges.confirm:<edge_id>:<digest>`
//! (the gateway's own pseudo-execution id — no
//! `executions` row is created for it, the same
//! convention R5 uses with `execution-mcp`).
//!
//! The approval record carries `binding: None` and a
//! redacted message (`edges.confirm <edge_id>`, never
//! the snippet); the user sees the promise text in
//! the radar card, not in the approval row.
//!
//! `GET /api/mcp/summary` (Q-R4-05 (b)) is read-only
//! over the `events` table: `mcp.read.*` /
//! `mcp.write.*` counts for the last 24 hours plus
//! the latest `mcp.write.*` event's suffix
//! (`pending` / `completed` / `failed`) and time.

use std::collections::BTreeMap;

use axum::{
    extract::{Path, Query, State},
    http::StatusCode,
    response::{IntoResponse, Response},
    Json,
};
use rusqlite::params;
use rusqlite::OptionalExtension;
use serde::Deserialize;

use crate::approval_store::ApprovalFileRecord;
use crate::effect_store::{idempotency_key, is_terminal_effect_status, EffectFileRecord};
use crate::operation_binding::operation_digest;
use crate::routes_common::{bad_request, now_ms, sqlite_error_response, sqlite_not_configured};
use crate::server::AppState;
use crate::sqlite_store::{
    confirm_edge_tx, get_edge_by_id, get_entity, list_approvals, list_commitment_edges,
    next_numbers, upsert_approval_tx, upsert_effect_tx, StateBackend,
};

/// The pseudo-execution id carried by confirm Effects
/// (see the module doc: no `executions` row is created
/// for it).
const CONFIRM_EXECUTION_ID: &str = "execution-gateway";
/// Capability of the confirm Effect (R5's `reminders`
/// triple is the precedent; the confirm writes a graph
/// edge, so it is `context`).
const CONFIRM_CAPABILITY: &str = "context";
/// Operation of the confirm Effect, and the `tool`
/// field of its approval.
const CONFIRM_OPERATION: &str = "edges.confirm";

/// Query for `GET /api/commitments`: `status` defaults
/// to `confirmed` (the radar), `limit` to 50 (clamped
/// 1..=200, the search route's paging), `offset` to 0.
/// `overdue` defaults by status — 1 for the radar
/// (confirmed + due passed, Q-R4-04 (a)), 0 for the
/// candidate queue (the card confirms every candidate,
/// not only the overdue ones); an explicit `overdue`
/// always wins.
#[derive(Debug, Deserialize)]
pub struct CommitmentsQuery {
    pub status: Option<String>,
    pub overdue: Option<i64>,
    pub limit: Option<i64>,
    pub offset: Option<i64>,
}

/// One radar / queue row. `subject_display` /
/// `object_display` are the entity display names
/// (the entity id when the entity row is missing —
/// that never happens for backfilled edges, but the
/// card must not break on it).
fn edge_to_json(
    edge: &crate::sqlite_store::EdgeRow,
    subject_display: &str,
    object_display: &str,
) -> serde_json::Value {
    serde_json::json!({
        "edge_id": edge.edge_id,
        "edge_type": edge.edge_type,
        "subject_kind": edge.subject_kind,
        "subject_id": edge.subject_id,
        "subject_display": subject_display,
        "object_kind": edge.object_kind,
        "object_id": edge.object_id,
        "object_display": object_display,
        "due_ms": edge.due_ms,
        "snippet": edge.snippet,
        "source_type": edge.source_type,
        "source_id": edge.source_id,
        "rule_id": edge.rule_id,
        "created_at": edge.created_at,
    })
}

/// `GET /api/commitments` — the radar list (and the
/// candidate queue). Read-only; no Effect, no
/// approval, no edge write.
pub(crate) async fn commitments_list(
    State(state): State<AppState>,
    Query(query): Query<CommitmentsQuery>,
) -> Response {
    if state.sqlite_is_broken() {
        return sqlite_error_response();
    }
    let Some(sqlite) = &state.sqlite else {
        return sqlite_not_configured();
    };
    if state.sqlite_mode() != StateBackend::Sqlite {
        return sqlite_not_configured();
    }
    let status = query.status.as_deref().unwrap_or("confirmed");
    if status != "confirmed" && status != "candidate" {
        return bad_request("unknown status");
    }
    let overdue_only = match query.overdue {
        Some(v) => v != 0,
        // No explicit flag: the radar is overdue-only,
        // the candidate queue is everything.
        None => status == "confirmed",
    };
    let limit = query.limit.unwrap_or(50).clamp(1, 200);
    let offset = query.offset.unwrap_or(0).max(0);
    let now = now_ms() as i64;
    let conn = sqlite.lock().expect("sqlite lock");
    let edges = match list_commitment_edges(&conn, status, overdue_only, limit, offset, now) {
        Ok(edges) => edges,
        Err(_) => return sqlite_error_response(),
    };
    let mut rows = Vec::with_capacity(edges.len());
    for edge in &edges {
        let subject_display = match get_entity(&conn, &edge.subject_id) {
            Ok(Some(entity)) => entity.display_name,
            _ => edge.subject_id.clone(),
        };
        let object_display = match get_entity(&conn, &edge.object_id) {
            Ok(Some(entity)) => entity.display_name,
            _ => edge.object_id.clone(),
        };
        rows.push(edge_to_json(edge, &subject_display, &object_display));
    }
    let count = rows.len();
    Json(serde_json::json!({
        "edges": rows,
        "count": count,
        "limit": limit,
        "offset": offset,
    }))
    .into_response()
}

/// The digest binding an approval to exactly one
/// edge's confirm.
fn confirm_digest(edge_id: &str) -> String {
    let mut params = BTreeMap::new();
    params.insert("edge_id".to_string(), edge_id.to_string());
    operation_digest(CONFIRM_OPERATION, Some("confirm"), &params)
}

/// The idempotency key of the confirm Effect.
fn confirm_key(edge_id: &str, digest: &str) -> String {
    idempotency_key(
        CONFIRM_EXECUTION_ID,
        CONFIRM_CAPABILITY,
        CONFIRM_OPERATION,
        edge_id,
        digest,
    )
}

fn conflict(error: &str, extra: serde_json::Value) -> Response {
    let mut body = serde_json::json!({ "error": error });
    if let serde_json::Value::Object(map) = &mut body {
        if let serde_json::Value::Object(extra_map) = extra {
            map.extend(extra_map);
        }
    }
    (StatusCode::CONFLICT, Json(body)).into_response()
}

/// `POST /api/commitments/{edge_id}/confirm` — the
/// per-item confirm flow (see the module doc). The
/// whole dispatch is one transaction under the
/// SQLite lock; the lock is held for the entire
/// handler, so no other gateway thread can interleave
/// between the reads and the commit.
pub(crate) async fn commitment_confirm(
    State(state): State<AppState>,
    Path(edge_id): Path<String>,
) -> Response {
    if state.sqlite_is_broken() {
        return sqlite_error_response();
    }
    let Some(sqlite) = &state.sqlite else {
        return sqlite_not_configured();
    };
    if state.sqlite_mode() != StateBackend::Sqlite {
        return sqlite_not_configured();
    }
    let now = now_ms() as i64;
    let mut conn = sqlite.lock().expect("sqlite lock");
    let edge = match get_edge_by_id(&conn, &edge_id) {
        Ok(Some(edge)) => edge,
        Ok(None) => {
            return (
                StatusCode::NOT_FOUND,
                Json(serde_json::json!({ "error": "edge_not_found", "edge_id": edge_id })),
            )
                .into_response();
        }
        Err(_) => return sqlite_error_response(),
    };
    let digest = confirm_digest(&edge_id);
    let key = confirm_key(&edge_id, &digest);
    let tx = match conn.transaction() {
        Ok(tx) => tx,
        Err(_) => return sqlite_error_response(),
    };
    // 1. An Effect by key already exists: replay the
    // terminal one, refuse a non-terminal one (the R5
    // blocked branch — a second call must not execute
    // while the first is still in flight).
    let existing: Option<(String, String, Option<String>)> = match tx
        .query_row(
            "SELECT effect_id, status, approval_id FROM effects WHERE idempotency_key = ?1",
            params![key],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
        )
        .optional()
    {
        Ok(row) => row,
        Err(_) => return sqlite_error_response(),
    };
    if let Some((effect_id, status, approval_id)) = existing {
        if is_terminal_effect_status(&status) {
            if tx.commit().is_err() {
                return sqlite_error_response();
            }
            return Json(serde_json::json!({
                "status": "completed",
                "replayed": true,
                "approval_id": approval_id,
                "effect_id": effect_id,
                "edge_id": edge_id,
            }))
            .into_response();
        }
        return conflict(
            "effect_blocked",
            serde_json::json!({ "effect_id": effect_id, "edge_id": edge_id }),
        );
    }
    // 2. No Effect: only a candidate edge can be
    // confirmed (a confirmed edge without an Effect
    // cannot happen — the flip and the Effect commit
    // together — so this is a hard error, not a replay).
    if edge.status != "candidate" {
        return conflict(
            "edge_not_candidate",
            serde_json::json!({ "edge_id": edge_id, "status": edge.status }),
        );
    }
    // 3. The digest-bound approval, if any.
    let approvals = match list_approvals(&tx) {
        Ok(approvals) => approvals,
        Err(_) => return sqlite_error_response(),
    };
    let approval = approvals
        .into_iter()
        .find(|a| a.operation_digest.as_deref() == Some(digest.as_str()));
    match approval {
        // 3a. None: create the pending approval. No
        // Effect row, the edge stays `candidate`.
        None => {
            let (_, _, approvals_next) = match next_numbers(&tx) {
                Ok(n) => n,
                Err(_) => return sqlite_error_response(),
            };
            let approval_id = format!("approval-{approvals_next}");
            let record = ApprovalFileRecord {
                tool_call_id: approval_id.clone(),
                tool: CONFIRM_OPERATION.to_string(),
                status: "pending".to_string(),
                binding: None,
                consumed: false,
                operation_digest: Some(digest),
                action_binding: None,
                effect_binding: None,
                message: Some(format!("{CONFIRM_OPERATION} {edge_id}")),
                command: None,
                consumed_by_worker_session_id: None,
                version: None,
                supersedes_version: None,
            };
            if upsert_approval_tx(&tx, &record).is_err() {
                return sqlite_error_response();
            }
            if tx.commit().is_err() {
                return sqlite_error_response();
            }
            Json(serde_json::json!({
                "status": "pending",
                "approval_id": approval_id,
                "edge_id": edge_id,
            }))
            .into_response()
        }
        // 3b. Still pending: answer the same approval
        // id (the call is idempotent — the user decides
        // in the Approvals UI, not here).
        Some(record) if record.status == "pending" => {
            if tx.commit().is_err() {
                return sqlite_error_response();
            }
            Json(serde_json::json!({
                "status": "pending",
                "approval_id": record.tool_call_id,
                "edge_id": edge_id,
            }))
            .into_response()
        }
        // 3c. Rejected: terminal for this digest (the
        // R5 shape — a rejected approval never flips
        // back). The edge stays `candidate` and the
        // card shows the rejection; the call answers
        // 409 again on every retry.
        Some(record) if record.status == "rejected" => conflict(
            "approval_rejected",
            serde_json::json!({ "approval_id": record.tool_call_id, "edge_id": edge_id }),
        ),
        // 3d. Approved + unconsumed: DISPATCH. One
        // transaction: consume the approval, walk the
        // Effect to `succeeded`, flip the edge. Any
        // failure drops the transaction, so the three
        // never part.
        Some(record) if record.status == "approved" && !record.consumed => {
            let (_, effects_next, _) = match next_numbers(&tx) {
                Ok(n) => n,
                Err(_) => return sqlite_error_response(),
            };
            let effect_id = format!("effect-{effects_next}");
            let mut consumed = record.clone();
            consumed.consumed = true;
            consumed.effect_binding = Some(effect_id.clone());
            if upsert_approval_tx(&tx, &consumed).is_err() {
                return sqlite_error_response();
            }
            let mut effect = EffectFileRecord {
                effect_id: effect_id.clone(),
                execution_id: Some(CONFIRM_EXECUTION_ID.to_string()),
                capability: CONFIRM_CAPABILITY.to_string(),
                operation: CONFIRM_OPERATION.to_string(),
                scope: edge_id.clone(),
                input_digest: Some(digest),
                approval_id: Some(record.tool_call_id.clone()),
                status: "planned".to_string(),
                idempotency_key: Some(key),
                origin_device_id: state.origin_device_id.clone(),
                schema_version: 1,
                reconciliation: None,
                detail: None,
            };
            // The lifecycle walk, in order: the `planned`
            // row first, then each legal transition
            // (`planned -> authorized -> started ->
            // succeeded`). Each upsert appends an
            // `effect.transitioned` event, so the walk is
            // readable from the event log.
            if upsert_effect_tx(&tx, &effect).is_err() {
                return sqlite_error_response();
            }
            for status in ["authorized", "started", "succeeded"] {
                effect.status = status.to_string();
                if upsert_effect_tx(&tx, &effect).is_err() {
                    return sqlite_error_response();
                }
            }
            let flipped = match confirm_edge_tx(&tx, &edge_id, &effect_id, now) {
                Ok(flipped) => flipped,
                Err(_) => return sqlite_error_response(),
            };
            if !flipped {
                // The edge stopped being a candidate
                // between the load and the flip (only
                // possible if another writer flipped it
                // — the lock rules that out — so this
                // is a defensive rollback, not a path
                // the tests exercise).
                return conflict(
                    "edge_not_candidate",
                    serde_json::json!({ "edge_id": edge_id }),
                );
            }
            if tx.commit().is_err() {
                return sqlite_error_response();
            }
            Json(serde_json::json!({
                "status": "completed",
                "replayed": false,
                "approval_id": record.tool_call_id,
                "effect_id": effect_id,
                "edge_id": edge_id,
            }))
            .into_response()
        }
        // 3e. Approved + consumed but no Effect by
        // key: the dispatch is lost (the R5 unknown
        // branch). Never re-dispatch: a second Effect
        // for the same digest would double-execute.
        Some(record) if record.status == "approved" && record.consumed => conflict(
            "effect_unknown",
            serde_json::json!({ "approval_id": record.tool_call_id, "edge_id": edge_id }),
        ),
        // 3f. Any other status: refuse rather than
        // guess.
        Some(record) => conflict(
            "approval_unexpected_status",
            serde_json::json!({
                "approval_id": record.tool_call_id,
                "status": record.status,
                "edge_id": edge_id,
            }),
        ),
    }
}

/// `GET /api/mcp/summary` (Q-R4-05 (b)): the MCP
/// activity card. Read-only over the `events` table:
/// `mcp.read.*` / `mcp.write.*` counts for the last
/// 24 hours, plus the latest `mcp.write.*` event's
/// suffix and time (`null` when the server never
/// wrote).
pub(crate) async fn mcp_summary(State(state): State<AppState>) -> Response {
    if state.sqlite_is_broken() {
        return sqlite_error_response();
    }
    let Some(sqlite) = &state.sqlite else {
        return sqlite_not_configured();
    };
    if state.sqlite_mode() != StateBackend::Sqlite {
        return sqlite_not_configured();
    }
    let since = now_ms() as i64 - 24 * 60 * 60 * 1000;
    let conn = sqlite.lock().expect("sqlite lock");
    let count = |pattern: &str| -> Result<i64, String> {
        conn.query_row(
            "SELECT COUNT(*) FROM events WHERE event_type LIKE ?1 AND created_ms >= ?2",
            params![pattern, since],
            |row| row.get(0),
        )
        .map_err(|e| e.to_string())
    };
    let reads_24h = match count("mcp.read.%") {
        Ok(n) => n,
        Err(_) => return sqlite_error_response(),
    };
    let writes_24h = match count("mcp.write.%") {
        Ok(n) => n,
        Err(_) => return sqlite_error_response(),
    };
    let last: Option<(String, String, i64)> = match conn
        .query_row(
            "SELECT event_type, payload_json, created_ms FROM events
             WHERE event_type LIKE 'mcp.write.%'
             ORDER BY created_ms DESC, id DESC LIMIT 1",
            [],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
        )
        .optional()
    {
        Ok(row) => row,
        Err(_) => return sqlite_error_response(),
    };
    let (last_write_status, last_write_at): (Option<String>, Option<i64>) = match last {
        Some((event_type, payload_json, created_ms)) => {
            let mut status = event_type
                .strip_prefix("mcp.write.")
                .map(str::to_string);
            let mut at = created_ms;
            let payload = serde_json::from_str::<serde_json::Value>(&payload_json).ok();
            if status.as_deref() == Some("failed")
                && payload
                    .as_ref()
                    .and_then(|v| v.get("status"))
                    .and_then(serde_json::Value::as_str)
                    == Some("rejected")
            {
                status = Some("rejected".to_string());
            } else if status.as_deref() == Some("pending") {
                if let Some(aid) = payload
                    .as_ref()
                    .and_then(|v| v.get("approval_id"))
                    .and_then(serde_json::Value::as_str)
                {
                    let app_row: Option<(String, Option<i64>)> = match conn
                        .query_row(
                            "SELECT status, updated_at_ms FROM approvals WHERE approval_id = ?1",
                            params![aid],
                            |row| Ok((row.get(0)?, row.get(1)?)),
                        )
                        .optional()
                    {
                        Ok(row) => row,
                        Err(_) => return sqlite_error_response(),
                    };
                    if let Some((app_status, updated_at_ms)) = app_row {
                        if app_status == "rejected" {
                            status = Some("rejected".to_string());
                            at = updated_at_ms.unwrap_or(created_ms).max(created_ms);
                        }
                    }
                }
            }
            (status, Some(at))
        }
        None => (None, None),
    };
    Json(serde_json::json!({
        "reads_24h": reads_24h,
        "writes_24h": writes_24h,
        "last_write_status": last_write_status,
        "last_write_at": last_write_at,
    }))
    .into_response()
}
