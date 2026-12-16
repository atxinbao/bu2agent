//! R1: cross-source full-text search (`GET
//! /api/search`) + the manual backfill trigger (`POST
//! /api/search/backfill`).
//!
//! The search itself lives in `sqlite_store::search`
//! (FTS5 MATCH + bm25 x time decay); this module is
//! the HTTP shape (params, clamps, envelope) and the
//! backfill trigger. No Effect, no approval — the
//! search is read-only; the backfill's index writes
//! are fact recording (red line 3), same as the sync
//! routes.

use axum::{extract::{Query, State}, response::IntoResponse, Json};
use serde::Deserialize;

use crate::routes_common::{bad_request, sqlite_error_response, sqlite_not_configured};
use crate::server::AppState;
use crate::sqlite_store::StateBackend;

#[derive(Debug, Deserialize)]
pub struct SearchQueryParams {
    pub q: Option<String>,
    pub limit: Option<i64>,
    pub offset: Option<i64>,
    pub source: Option<String>,
    pub from_ms: Option<i64>,
    pub to_ms: Option<i64>,
}

/// The contacts-search clamp (default 50, max 200).
fn clamp_limit(limit: Option<i64>) -> i64 {
    limit.unwrap_or(50).clamp(1, 200)
}

fn backfill_states_json(
    states: &[crate::sqlite_store::BackfillState],
) -> serde_json::Value {
    serde_json::Value::Array(
        states
            .iter()
            .map(|state| {
                serde_json::json!({
                    "source_type": state.source_type,
                    "last_source_id": state.last_source_id,
                    "processed": state.processed,
                    "done": state.done,
                    "last_error": state.last_error,
                })
            })
            .collect(),
    )
}

/// GET /api/search — cross-source full-text search
/// (Q-R1-05). Params: `q` (required), `limit` /
/// `offset` (paging, limit clamps 1..=200, default
/// 50), `source` (one of mail / notes / contacts /
/// calendar), `from_ms` / `to_ms` (occurred_at
/// window). Results are chunks ordered by bm25 x
/// time decay (half-life 180 days), each traceable
/// to its source row (`source_id` / `native_id` /
/// `deep_link`) with an original-text snippet.
pub(crate) async fn search(
    State(state): State<AppState>,
    Query(params): Query<SearchQueryParams>,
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
    let Some(query) = params.q.filter(|q| !q.trim().is_empty()) else {
        return bad_request("q is required");
    };
    if let Some(source) = &params.source {
        if !crate::sqlite_store::SEARCH_SOURCES.contains(&source.as_str()) {
            return bad_request("unknown source");
        }
    }
    if let (Some(from_ms), Some(to_ms)) = (params.from_ms, params.to_ms) {
        if from_ms > to_ms {
            return bad_request("from_ms must not be after to_ms");
        }
    }
    let offset = params.offset.unwrap_or(0);
    if offset < 0 {
        return bad_request("offset must not be negative");
    }
    let limit = clamp_limit(params.limit);
    let now = crate::sqlite_store::now_ms() as i64;
    let conn = sqlite.lock().expect("sqlite lock");
    match crate::sqlite_store::search_chunks(
        &conn,
        &query,
        params.source.as_deref(),
        params.from_ms,
        params.to_ms,
        limit,
        offset,
        now,
    ) {
        Ok(hits) => {
            let results: Vec<serde_json::Value> = hits
                .iter()
                .map(|hit| {
                    serde_json::json!({
                        "source_type": hit.source_type,
                        "source_id": hit.source_id,
                        "native_id": hit.native_id,
                        "title": hit.title,
                        "snippet": hit.snippet,
                        "score": hit.score,
                        "deep_link": hit.deep_link,
                        "occurred_at": hit.occurred_at,
                    })
                })
                .collect();
            let count = results.len();
            Json(serde_json::json!({
                "query": query,
                "results": results,
                "count": count,
                "limit": limit,
                "offset": offset,
            }))
            .into_response()
        }
        Err(detail) => {
            eprintln!("warning: search failed ({detail})");
            sqlite_error_response()
        }
    }
}

/// POST /api/search/backfill — the manual full
/// re-read trigger (Q-R1-02 (a)兜底). Starts the
/// background backfill loop when one is not already
/// running and the index is incomplete; otherwise
/// reports the current progress. The loop itself
/// lives in `search_backfill` and shares its re-read
/// code with the startup-triggered run.
pub(crate) async fn search_backfill(State(state): State<AppState>) -> impl IntoResponse {
    if state.sqlite_is_broken() {
        return sqlite_error_response();
    }
    let Some(sqlite) = &state.sqlite else {
        return sqlite_not_configured();
    };
    if state.sqlite_mode() != StateBackend::Sqlite {
        return sqlite_not_configured();
    }
    let states = {
        let conn = sqlite.lock().expect("sqlite lock");
        match crate::sqlite_store::list_backfill_states(&conn) {
            Ok(states) => states,
            Err(detail) => {
                eprintln!("warning: backfill state read failed ({detail})");
                return sqlite_error_response();
            }
        }
    };
    if states.len() == crate::sqlite_store::SEARCH_SOURCES.len()
        && states.iter().all(|state| state.done)
    {
        return Json(serde_json::json!({
            "status": "done",
            "sources": backfill_states_json(&states),
        }))
        .into_response();
    }
    if *state
        .search_backfill_running
        .lock()
        .expect("backfill lock")
    {
        return Json(serde_json::json!({
            "status": "running",
            "sources": backfill_states_json(&states),
        }))
        .into_response();
    }
    crate::search_backfill::spawn_search_backfill(&state);
    Json(serde_json::json!({
        "status": "started",
        "sources": backfill_states_json(&states),
    }))
    .into_response()
}
