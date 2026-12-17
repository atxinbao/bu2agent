//! R2: entity query endpoints (`GET /api/entities`,
//! `GET /api/entities/{entity_id}`) + the manual
//! backfill trigger (`POST /api/entities/backfill`).
//!
//! The storage layer lives in
//! `sqlite_store::entities` (unification, edges, the
//! backfill itself); this module is the HTTP shape
//! (params, clamps, envelope). No Effect, no
//! approval — the GETs are read-only; the backfill's
//! writes are fact recording (red line 3), same as
//! the sync routes and `POST /api/search/backfill`.
//! The backfill runs synchronously in the handler
//! (one transaction, usually fast — it re-reads only
//! stored rows); a re-run creates nothing new.

use axum::{
    extract::{Path, Query, State},
    http::StatusCode,
    response::IntoResponse,
    Json,
};
use serde::Deserialize;

use crate::routes_common::{bad_request, sqlite_error_response, sqlite_not_configured};
use crate::server::AppState;
use crate::sqlite_store::StateBackend;

/// The contacts-search clamp (default 50, max 200).
fn clamp_limit(limit: Option<i64>) -> i64 {
    limit.unwrap_or(50).clamp(1, 200)
}

#[derive(Debug, Deserialize)]
pub struct EntitiesQueryParams {
    pub q: Option<String>,
    pub limit: Option<i64>,
    pub offset: Option<i64>,
}

fn entity_json(summary: &crate::sqlite_store::EntitySummary) -> serde_json::Value {
    serde_json::json!({
        "entity_id": summary.entity.entity_id,
        "display_name": summary.entity.display_name,
        "organization": summary.entity.organization,
        "job_title": summary.entity.job_title,
        "created_at": summary.entity.created_at,
        "updated_at": summary.entity.updated_at,
        "deleted": summary.entity.deleted,
        "identifiers": summary.identifiers.iter().map(|id| {
            serde_json::json!({
                "kind": id.kind,
                "value_normalized": id.value_normalized,
                "source_type": id.source_type,
                "source_id": id.source_id,
            })
        }).collect::<Vec<_>>(),
        "link_count": summary.link_count,
        "valid_edge_count": summary.valid_edge_count,
    })
}

fn edge_json(edge: &crate::sqlite_store::EdgeRow) -> serde_json::Value {
    serde_json::json!({
        "edge_id": edge.edge_id,
        "edge_type": edge.edge_type,
        "subject_kind": edge.subject_kind,
        "subject_id": edge.subject_id,
        "object_kind": edge.object_kind,
        "object_id": edge.object_id,
        "due_ms": edge.due_ms,
        "end_ms": edge.end_ms,
        "status": edge.status,
        "valid_at": edge.valid_at,
        "invalid_at": edge.invalid_at,
        "created_at": edge.created_at,
        "expired_at": edge.expired_at,
        "source_type": edge.source_type,
        "source_id": edge.source_id,
        "body_hash": edge.body_hash,
        "chunk_id": edge.chunk_id,
        "snippet": edge.snippet,
        "rule_id": edge.rule_id,
        "rule_version": edge.rule_version,
    })
}

/// GET /api/entities — list entities, optionally
/// filtered by display name or identifier value
/// (`q`). Params: `q` (optional; empty lists all),
/// `limit` / `offset` (paging, limit clamps 1..=200,
/// default 50). Deleted entities are excluded. The
/// envelope is `{entities, count, limit, offset}`.
pub(crate) async fn entities_list(
    State(state): State<AppState>,
    Query(params): Query<EntitiesQueryParams>,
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
    let offset = params.offset.unwrap_or(0);
    if offset < 0 {
        return bad_request("offset must not be negative");
    }
    let limit = clamp_limit(params.limit);
    let now = crate::sqlite_store::now_ms() as i64;
    let query = params.q.as_deref().unwrap_or("");
    let conn = sqlite.lock().expect("sqlite lock");
    match crate::sqlite_store::search_entities(&conn, query, limit, offset, now) {
        Ok(summaries) => {
            let entities: Vec<serde_json::Value> =
                summaries.iter().map(entity_json).collect();
            let count = entities.len();
            Json(serde_json::json!({
                "entities": entities,
                "count": count,
                "limit": limit,
                "offset": offset,
            }))
            .into_response()
        }
        Err(detail) => {
            eprintln!("warning: entities list failed ({detail})");
            sqlite_error_response()
        }
    }
}

/// GET /api/entities/{entity_id} — one entity with
/// its identifiers, source links, and currently
/// valid edges. Unknown id → 404
/// `{"error": "unknown entity_id"}`.
pub(crate) async fn entity_get(
    State(state): State<AppState>,
    Path(entity_id): Path<String>,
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
    let now = crate::sqlite_store::now_ms() as i64;
    let conn = sqlite.lock().expect("sqlite lock");
    match crate::sqlite_store::get_entity_detail(&conn, &entity_id, now) {
        Ok(Some(detail)) => {
            let summary = crate::sqlite_store::EntitySummary {
                entity: detail.entity.clone(),
                identifiers: detail.identifiers.clone(),
                link_count: detail.links.len() as i64,
                valid_edge_count: detail.edges.len() as i64,
            };
            Json(serde_json::json!({
                "entity": entity_json(&summary),
                "links": detail.links.iter().map(|link| {
                    serde_json::json!({
                        "entity_id": link.entity_id,
                        "source_type": link.source_type,
                        "source_id": link.source_id,
                        "native_id": link.native_id,
                        "conflict": link.conflict,
                    })
                }).collect::<Vec<_>>(),
                "edges": detail.edges.iter().map(edge_json).collect::<Vec<_>>(),
            }))
            .into_response()
        }
        Ok(None) => (
            StatusCode::NOT_FOUND,
            Json(serde_json::json!({ "error": "unknown entity_id" })),
        )
            .into_response(),
        Err(detail) => {
            eprintln!("warning: entity get failed ({detail})");
            sqlite_error_response()
        }
    }
}

/// POST /api/entities/backfill — the manual entity
/// backfill trigger (brief §4). Runs the storage
/// backfill synchronously: entity unification over
/// stored contacts / mail senders / sent recipients,
/// promise rules over mail payloads, schedule edges
/// from calendar rows — one transaction, every step
/// idempotent. The owner email comes best-effort
/// from the mail source's `mailbox()`; without it,
/// promise edges are skipped and counted (Deviation
/// D-1). Returns the report counts.
pub(crate) async fn entities_backfill(State(state): State<AppState>) -> impl IntoResponse {
    if state.sqlite_is_broken() {
        return sqlite_error_response();
    }
    let Some(sqlite) = &state.sqlite else {
        return sqlite_not_configured();
    };
    if state.sqlite_mode() != StateBackend::Sqlite {
        return sqlite_not_configured();
    }
    let owner_email = state
        .mail_source
        .mailbox()
        .ok()
        .and_then(|info| info.address);
    let mut conn = sqlite.lock().expect("sqlite lock");
    match crate::sqlite_store::backfill_entities(
        &mut conn,
        owner_email.as_deref(),
        &state.origin_device_id,
    ) {
        Ok(report) => Json(serde_json::json!({
            "entities_created": report.entities_created,
            "identifiers_added": report.identifiers_added,
            "links_added": report.links_added,
            "conflicts": report.conflicts,
            "promise_edges_created": report.promise_edges_created,
            "promise_edges_skipped_no_owner": report.promise_edges_skipped_no_owner,
            "promise_edges_skipped_no_sender": report.promise_edges_skipped_no_sender,
            "schedule_edges_created": report.schedule_edges_created,
        }))
        .into_response(),
        Err(detail) => {
            eprintln!("warning: entities backfill failed ({detail})");
            sqlite_error_response()
        }
    }
}
