//! R3 vector backfill (Q-R3-02 (a) / §4): chunks
//! indexed before R3 — or indexed while no model
//! was loaded — carry no vector; the background
//! loop embeds them in batches, records progress
//! in the `vector_backfill_state` table (resumable
//! after a crash or restart), and shares its batch
//! code with the manual trigger (`POST
//! /api/search/vector-backfill`).
//!
//! The loop needs the embedder (loaded once at
//! startup by `spawn_embedder_load`, below). With
//! no model cached it exits at once — no download,
//! no retry loop; search stays FTS-only and the
//! manual trigger reports `model_unavailable`.
//!
//! The batch is split so the SQLite lock is never
//! held across a model call: read the next missing
//! chunks (short lock) → embed (no lock) → write
//! the vectors + advance the cursor (one short
//! transaction). The search backfill's 5 s gap does
//! NOT apply here (its reason was the AppleScript
//! flood; the vector backfill only reads
//! `context_chunks`); batches run back-to-back
//! with a small gap overridable for tests via
//! `MOCK_VECTOR_BACKFILL_GAP_MS`.
//!
//! Pause (Q-R3-07 (a)): the loop checks
//! `vector_backfill_paused` before every batch and
//! sleeps while it is set — the background task can
//! be paused and resumed (`POST
//! /api/search/vector-backfill/pause`) without
//! losing its place (the cursor table is the
//! resume state). No battery detection is done in
//! R3; pausing is the manual equivalent.

use std::time::Duration;

use crate::gateway_lock::app_data_dir;
use crate::server::AppState;
use crate::sqlite_store::{
    get_vector_backfill_state, list_missing_vector_chunks, list_vector_backfill_states,
    missing_vector_count, now_ms, resolve_model_cache_dir, write_vectors_and_advance,
    Embedder, VectorBackfillState, SEARCH_SOURCES,
};

/// Chunks embedded per backfill batch. Measured
/// with the real model (see
/// `hidden_files/r3-verification.md`): batching
/// does not beat warm single texts (~13ms/text),
/// so the batch size is a progress-granularity
/// choice, not a throughput one — 32 chunks is
/// ~0.5 s of embedding per batch.
pub const VECTOR_BACKFILL_BATCH_SIZE: i64 = 32;

/// Gap between batches (default 100ms — just
/// enough to yield the lock to writers between
/// batches). Overridable for tests via
/// `MOCK_VECTOR_BACKFILL_GAP_MS` (the search
/// backfill's `MOCK_SEARCH_BACKFILL_GAP_MS`
/// precedent); an unparsable value falls back to
/// the default.
fn vector_backfill_batch_gap() -> Duration {
    std::env::var("MOCK_VECTOR_BACKFILL_GAP_MS")
        .ok()
        .and_then(|value| value.trim().parse::<u64>().ok())
        .map(Duration::from_millis)
        .unwrap_or(Duration::from_millis(100))
}

/// One processed batch. `None` from
/// `run_vector_backfill_batch` means every source
/// is done.
pub struct VectorBackfillBatch {
    pub source_type: &'static str,
    pub embedded: usize,
    pub done: bool,
}

/// Whether the vector backfill is complete: no
/// chunk of any source lacks a vector. Computed
/// from the actual missing counts, never trusted
/// from a stored `done` flag — a sync after the
/// loop finished can add unvectored chunks to a
/// source whose state row still says done.
pub fn vector_backfill_complete(
    conn: &rusqlite::Connection,
) -> Result<bool, String> {
    for source in SEARCH_SOURCES {
        if missing_vector_count(conn, source)? > 0 {
            return Ok(false);
        }
    }
    Ok(true)
}

/// The next source that still has unvectored
/// chunks, in `SEARCH_SOURCES` order. `None` when
/// every source is complete.
fn next_incomplete_source(
    conn: &rusqlite::Connection,
) -> Result<Option<&'static str>, String> {
    for source in SEARCH_SOURCES {
        if missing_vector_count(conn, source)? > 0 {
            return Ok(Some(source));
        }
    }
    Ok(None)
}

/// Record a failed batch against its source's
/// cursor row (the cursor does not move — the next
/// run retries from the same position). Reuses the
/// storage helper through an empty write (which
/// preserves the progress marker).
fn record_vector_backfill_error(
    conn: &mut rusqlite::Connection,
    source_type: &str,
    detail: &str,
) -> Result<(), String> {
    let tx = conn.transaction().map_err(|e| e.to_string())?;
    let (last_rowid, last_chunk_id) = get_vector_backfill_state(&tx, source_type)?
        .map(|state| (state.last_rowid, state.last_chunk_id))
        .unwrap_or((0, String::new()));
    crate::sqlite_store::advance_vector_backfill_cursor(
        &tx,
        source_type,
        last_rowid,
        &last_chunk_id,
        0,
        false,
        Some(detail),
        now_ms() as i64,
    )?;
    tx.commit().map_err(|e| e.to_string())?;
    Ok(())
}

/// Run one batch (≤`VECTOR_BACKFILL_BATCH_SIZE`
/// chunks) for the next incomplete source.
/// Returns `None` when every source is complete.
/// The embedder must be loaded — `None` (no model
/// cached) is an error, and the loop exits without
/// recording it (the condition is environmental,
/// not a per-source failure). A batch that fails
/// records the error against the source's cursor
/// and leaves the cursor unmoved, so the next run
/// retries from the same position.
pub fn run_vector_backfill_batch(
    state: &AppState,
) -> Result<Option<VectorBackfillBatch>, String> {
    let Some(sqlite) = &state.sqlite else {
        return Err("sqlite not configured".to_string());
    };
    let Some(embedder) = state
        .embedder
        .lock()
        .expect("embedder lock")
        .clone()
    else {
        return Err("embedding model not loaded".to_string());
    };
    let source_type = {
        let conn = sqlite.lock().expect("sqlite lock");
        match next_incomplete_source(&conn)? {
            Some(source) => source,
            None => return Ok(None),
        }
    };
    // Read (short lock) → embed (no lock) → write
    // (one short transaction). The SQLite lock is
    // never held across the model call.
    let missing = {
        let conn = sqlite.lock().expect("sqlite lock");
        list_missing_vector_chunks(&conn, source_type, VECTOR_BACKFILL_BATCH_SIZE)?
    };
    if missing.is_empty() {
        // Raced with a sync-time embed (or a manual
        // trigger): mark the source done.
        let mut conn = sqlite.lock().expect("sqlite lock");
        let done = write_vectors_and_advance(&mut conn, source_type, &[], 0, "", now_ms() as i64)?;
        return Ok(Some(VectorBackfillBatch {
            source_type,
            embedded: 0,
            done,
        }));
    }
    let texts: Vec<&str> = missing.iter().map(|(_, _, body)| body.as_str()).collect();
    let vectors = match embedder.embed(&texts) {
        Ok(vectors) => vectors,
        Err(detail) => {
            let mut conn = sqlite.lock().expect("sqlite lock");
            let _ = record_vector_backfill_error(&mut conn, source_type, &detail);
            return Err(detail);
        }
    };
    if vectors.len() != missing.len() {
        let detail = format!(
            "embedder returned {} vectors for {} chunks",
            vectors.len(),
            missing.len()
        );
        let mut conn = sqlite.lock().expect("sqlite lock");
        let _ = record_vector_backfill_error(&mut conn, source_type, &detail);
        return Err(detail);
    }
    let (last_rowid, last_chunk_id) = missing
        .last()
        .map(|(rowid, chunk_id, _)| (*rowid, chunk_id.clone()))
        .expect("missing is non-empty");
    let rows: Vec<(String, Vec<f32>)> = missing
        .into_iter()
        .zip(vectors)
        .map(|((_, chunk_id, _), vector)| (chunk_id, vector))
        .collect();
    let embedded = rows.len();
    let done = {
        let mut conn = sqlite.lock().expect("sqlite lock");
        write_vectors_and_advance(
            &mut conn,
            source_type,
            &rows,
            last_rowid,
            &last_chunk_id,
            now_ms() as i64,
        )?
    };
    Ok(Some(VectorBackfillBatch {
        source_type,
        embedded,
        done,
    }))
}

/// The background loop: batches until every source
/// is complete, sleeping briefly between batches.
/// A failed batch stops the loop (the error is
/// already recorded against the cursor; the next
/// startup or manual trigger retries). While
/// paused it sleeps and re-checks without losing
/// its place. Clears the running flag on every
/// exit path. A missing embedder stops the loop at
/// once (no model → nothing to embed).
async fn run_vector_backfill_loop(state: AppState) {
    loop {
        if *state
            .vector_backfill_paused
            .lock()
            .expect("vector backfill pause lock")
        {
            tokio::time::sleep(Duration::from_secs(1)).await;
            continue;
        }
        let step = {
            let owned = state.clone();
            tokio::task::spawn_blocking(move || run_vector_backfill_batch(&owned)).await
        };
        match step {
            Ok(Ok(None)) => break,
            Ok(Ok(Some(_))) => tokio::time::sleep(vector_backfill_batch_gap()).await,
            Ok(Err(detail)) => {
                eprintln!("warning: vector backfill batch failed ({detail})");
                break;
            }
            Err(_) => {
                eprintln!("warning: vector backfill task failed");
                break;
            }
        }
    }
    *state
        .vector_backfill_running
        .lock()
        .expect("backfill lock") = false;
}

/// Start the background vector backfill loop if
/// one is not already running and the embedder is
/// loaded. Idempotent: a second call while running
/// is a no-op, and a call without a loaded model
/// is a no-op (the startup load task spawns the
/// loop once the model is in). Called at gateway
/// startup (via `spawn_embedder_load`), after a
/// successful sync, and by `POST
/// /api/search/vector-backfill`.
pub fn spawn_vector_backfill(state: &AppState) {
    spawn_vector_backfill_on(&tokio::runtime::Handle::current(), state);
}

/// Same as `spawn_vector_backfill`, but spawns on
/// an explicit runtime handle so callers without a
/// runtime context can wake the backfill — the
/// first-boot hot sync runs on a detached OS
/// thread (p0e: the runtime drop must not wait
/// for it), so it passes the handle captured at
/// spawn time instead of `tokio::spawn`.
pub fn spawn_vector_backfill_on(
    handle: &tokio::runtime::Handle,
    state: &AppState,
) {
    if state.embedder.lock().expect("embedder lock").is_none() {
        return;
    }
    {
        let mut running = state
            .vector_backfill_running
            .lock()
            .expect("backfill lock");
        if *running {
            return;
        }
        *running = true;
    }
    let owned = state.clone();
    handle.spawn(async move {
        run_vector_backfill_loop(owned).await;
    });
}

/// Load the embedding model in the background and
/// start the vector backfill once it is in. The
/// load runs in `spawn_blocking` (model load is
/// ~140–355ms of mmap + init — it must not block
/// gateway startup). A missing model only logs a
/// warning: the gateway stays FTS-only, and the
/// manual trigger reports `model_unavailable`.
/// Called once at gateway startup (`main.rs`).
pub fn spawn_embedder_load(state: &AppState) {
    let owned = state.clone();
    tokio::spawn(async move {
        let cache_dir = resolve_model_cache_dir(&app_data_dir());
        let loaded = tokio::task::spawn_blocking(move || Embedder::load(&cache_dir)).await;
        match loaded {
            Ok(Ok(embedder)) => {
                *owned.embedder.lock().expect("embedder lock") =
                    Some(std::sync::Arc::new(embedder));
                spawn_vector_backfill(&owned);
            }
            Ok(Err(detail)) => {
                eprintln!("warning: embedding model unavailable ({detail}); search stays FTS-only");
            }
            Err(_) => {
                eprintln!("warning: embedding model load task failed; search stays FTS-only");
            }
        }
    });
}

/// The vector backfill states for the manual
/// trigger's response (one row per source; an
/// empty vec when the table has no rows yet).
pub fn vector_backfill_states_json(
    states: &[VectorBackfillState],
) -> serde_json::Value {
    serde_json::Value::Array(
        states
            .iter()
            .map(|state| {
                serde_json::json!({
                    "source_type": state.source_type,
                    "last_chunk_id": state.last_chunk_id,
                    "processed": state.processed,
                    "done": state.done,
                    "last_error": state.last_error,
                })
            })
            .collect(),
    )
}

/// Read the current vector backfill states (for
/// the manual trigger; an empty vec on error is
/// reported by the caller, never silently).
pub fn read_vector_backfill_states(
    state: &AppState,
) -> Result<Vec<VectorBackfillState>, String> {
    let Some(sqlite) = &state.sqlite else {
        return Err("sqlite not configured".to_string());
    };
    let conn = sqlite.lock().expect("sqlite lock");
    list_vector_backfill_states(&conn)
}
