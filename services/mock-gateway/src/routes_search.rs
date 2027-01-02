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

/// GET /api/search — cross-source hybrid search
/// (R1 FTS + R3 vector, Q-R3-03 (a)). Params: `q`
/// (required), `limit` / `offset` (paging, limit
/// clamps 1..=200, default 50), `source` (one of
/// mail / notes / contacts / calendar), `from_ms`
/// / `to_ms` (occurred_at window). Results are
/// chunks ordered by the RRF fused score (FTS
/// Top-100 + vector Top-100, k=60, x 180-day
/// half-life decay, `chunk_id` tiebreaker), each
/// traceable to its source row (`source_id` /
/// `native_id` / `deep_link`) with an
/// original-text snippet. `score` is the fused
/// score (higher is better). Without a loaded
/// model the search degrades to FTS-only (same
/// envelope, bm25 x decay scores) — never an
/// error.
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
    // The query embedding is computed outside the
    // SQLite lock (candle, ~13ms warm — holding the
    // lock across it would stall writers). No
    // loaded model means no embedding, and the
    // hybrid call below degrades to FTS-only; a
    // failed embedding logs and degrades the same
    // way (the search never fails for a missing
    // model).
    let query_embedding = state
        .embedder
        .lock()
        .expect("embedder lock")
        .as_ref()
        .map(|embedder| embedder.embed_one(&query));
    let query_embedding = match query_embedding {
        Some(Ok(vector)) => Some(vector),
        Some(Err(detail)) => {
            eprintln!("warning: query embedding failed ({detail}); falling back to FTS-only");
            None
        }
        None => None,
    };
    let conn = sqlite.lock().expect("sqlite lock");
    match crate::sqlite_store::search_chunks_hybrid(
        &conn,
        &query,
        params.source.as_deref(),
        params.from_ms,
        params.to_ms,
        limit,
        offset,
        now,
        crate::sqlite_store::SearchMode::Hybrid,
        query_embedding.as_deref(),
    ) {
        Ok(hits) => {
            let results: Vec<serde_json::Value> = hits
                .iter()
                .map(|hit| {
                    serde_json::json!({
                        "chunk_id": hit.chunk_id,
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

/// POST /api/search/vector-backfill — the manual
/// vector backfill trigger (R3 §4). Starts the
/// background vector backfill loop when one is not
/// already running and unvectored chunks remain;
/// otherwise reports the current progress.
/// Without a loaded model reports
/// `model_unavailable` — never triggers a
/// download. The loop itself lives in
/// `vector_backfill` and shares its batch code
/// with the startup-triggered run.
pub(crate) async fn search_vector_backfill(State(state): State<AppState>) -> impl IntoResponse {
    if state.sqlite_is_broken() {
        return sqlite_error_response();
    }
    let Some(sqlite) = &state.sqlite else {
        return sqlite_not_configured();
    };
    if state.sqlite_mode() != StateBackend::Sqlite {
        return sqlite_not_configured();
    }
    let states = match crate::vector_backfill::read_vector_backfill_states(&state) {
        Ok(states) => states,
        Err(detail) => {
            eprintln!("warning: vector backfill state read failed ({detail})");
            return sqlite_error_response();
        }
    };
    // Done is computed from the actual missing
    // counts, not the stored flags (a sync after
    // the loop finished can add unvectored chunks
    // to a source whose state row still says done).
    let complete = {
        let conn = sqlite.lock().expect("sqlite lock");
        match crate::vector_backfill::vector_backfill_complete(&conn) {
            Ok(complete) => complete,
            Err(detail) => {
                eprintln!("warning: vector backfill completeness check failed ({detail})");
                return sqlite_error_response();
            }
        }
    };
    if complete {
        return Json(serde_json::json!({
            "status": "done",
            "sources": crate::vector_backfill::vector_backfill_states_json(&states),
        }))
        .into_response();
    }
    if state.embedder.lock().expect("embedder lock").is_none() {
        return Json(serde_json::json!({
            "status": "model_unavailable",
            "sources": crate::vector_backfill::vector_backfill_states_json(&states),
        }))
        .into_response();
    }
    if *state
        .vector_backfill_paused
        .lock()
        .expect("pause lock")
    {
        return Json(serde_json::json!({
            "status": "paused",
            "sources": crate::vector_backfill::vector_backfill_states_json(&states),
        }))
        .into_response();
    }
    if *state
        .vector_backfill_running
        .lock()
        .expect("backfill lock")
    {
        return Json(serde_json::json!({
            "status": "running",
            "sources": crate::vector_backfill::vector_backfill_states_json(&states),
        }))
        .into_response();
    }
    crate::vector_backfill::spawn_vector_backfill(&state);
    Json(serde_json::json!({
        "status": "started",
        "sources": crate::vector_backfill::vector_backfill_states_json(&states),
    }))
    .into_response()
}

#[derive(Debug, Deserialize)]
pub struct VectorBackfillPauseRequest {
    pub paused: bool,
}

/// POST /api/search/vector-backfill/pause — pause
/// or resume the background vector backfill
/// (Q-R3-07 (a): the manual equivalent of
/// battery-mode throttling). `{"paused": true}`
/// pauses the loop at the next batch boundary;
/// `{"paused": false}` resumes it (spawning the
/// loop when it is not running and work remains).
/// The pause is in-memory only; a restart resumes.
pub(crate) async fn search_vector_backfill_pause(
    State(state): State<AppState>,
    Json(body): Json<VectorBackfillPauseRequest>,
) -> impl IntoResponse {
    if state.sqlite_is_broken() {
        return sqlite_error_response();
    }
    if state.sqlite.is_none() {
        return sqlite_not_configured();
    }
    if state.sqlite_mode() != StateBackend::Sqlite {
        return sqlite_not_configured();
    }
    *state
        .vector_backfill_paused
        .lock()
        .expect("pause lock") = body.paused;
    if !body.paused {
        crate::vector_backfill::spawn_vector_backfill(&state);
    }
    let states = match crate::vector_backfill::read_vector_backfill_states(&state) {
        Ok(states) => states,
        Err(detail) => {
            eprintln!("warning: vector backfill state read failed ({detail})");
            return sqlite_error_response();
        }
    };
    Json(serde_json::json!({
        "status": if body.paused { "paused" } else { "resumed" },
        "sources": crate::vector_backfill::vector_backfill_states_json(&states),
    }))
    .into_response()
}
