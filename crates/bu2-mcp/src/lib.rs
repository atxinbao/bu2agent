//! bu2-mcp — R5 Local MCP Server (stdio).
//!
//! Exposes the unified index to Claude Desktop / Cursor as MCP
//! tools over stdio, plus one approval-gated write pilot:
//!
//! * read-only: `search`, `entity_search`, `entity_get`,
//!   `memory_list`, `memory_read` — direct store calls, no HTTP,
//!   no loop involvement;
//! * write pilot: `reminders_set_completed` — walks the same
//!   approval + Effect gate the loop uses (digest-bound approval,
//!   single-use consumption, idempotency-keyed Effect), but the
//!   Effect is only created at dispatch time, so a pending call
//!   leaves the `effects` table empty;
//! * every call writes one audit row to the `events` table
//!   (`mcp.read` / `mcp.write`), best-effort (Q-R5-08 (a)): an
//!   audit failure is logged to stderr and counted, never blocks
//!   the call's result.
//!
//! stdout purity is a red line: the stdio transport owns stdout,
//! so this crate only ever writes to stderr (`eprintln!`).

use std::collections::BTreeMap;
use std::path::PathBuf;
use std::sync::{
    Arc, Mutex,
    atomic::{AtomicU64, Ordering},
};
use std::time::Duration;

use bu2_agent_runtime::operation_binding::sha256_hex;
use bu2_connectors::calendar_backend::{default_calendar_backend, CalendarBackend};
use bu2_connectors::device_backend::{
    execute_create, execute_set, ExecuteOutcome, FakeReminderBackend, ReminderBackend,
};
use bu2_storage_graph::memory_store::{get_memory, list_memories, MemoryScope};
use bu2_storage_graph::sqlite_store::embedder::{resolve_model_cache_dir, Embedder};
use bu2_storage_graph::sqlite_store::{
    append_event, get_entity_detail, now_ms, search_chunks_hybrid, search_entities,
    DB_SCHEMA_VERSION, SearchMode,
};
use rmcp::{
    handler::server::router::tool::ToolRouter,
    model::{Implementation, ServerCapabilities, ServerConfig},
    tool, tool_handler, tool_router, ServerHandler, ServiceExt,
};
use rusqlite::Connection;
use schemars::JsonSchema;
use serde::Deserialize;

pub mod write_gate;

/// The MCP tool names (brief §5).
pub const TOOL_SEARCH: &str = "search";
pub const TOOL_ENTITY_SEARCH: &str = "entity_search";
pub const TOOL_ENTITY_GET: &str = "entity_get";
pub const TOOL_MEMORY_LIST: &str = "memory_list";
pub const TOOL_MEMORY_READ: &str = "memory_read";
pub const TOOL_REMINDERS_SET_COMPLETED: &str = "reminders_set_completed";
pub const TOOL_REMINDERS_CREATE: &str = "reminders_create";
pub const TOOL_CALENDAR_CREATE: &str = "calendar_create";
pub const TOOL_MEMORY_SAVE: &str = "memory_save";
pub const TOOL_MEMORY_DEACTIVATE: &str = "memory_deactivate";
pub const TOOL_COMMITMENTS_CONFIRM: &str = "commitments_confirm";

/// Loop-arm clamps (brief §5): search limit defaults to 10,
/// clamps 1..=50; entity search defaults to 50 (HTTP clamp
/// 1..=200); `q` is bounded to 4096 chars; ids to 4096 bytes.
pub const SEARCH_DEFAULT_LIMIT: i64 = 10;
pub const SEARCH_MAX_LIMIT: i64 = 50;
pub const ENTITY_SEARCH_DEFAULT_LIMIT: i64 = 50;
pub const ENTITY_SEARCH_MAX_LIMIT: i64 = 200;
pub const MAX_QUERY_CHARS: usize = 4096;
pub const MAX_ID_LEN: usize = 4096;

/// Loop-arm memory-read truncation (state_loop.rs): 4000 chars,
/// full length named up front.
pub const MEMORY_READ_CHARS: usize = 4000;

/// Memory-list index summary (memory_context.rs:
/// `INDEX_SUMMARY_CHARS`).
pub const INDEX_SUMMARY_CHARS: usize = 40;

/// Device dispatch budget — the gateway's `DEVICE_TIMEOUT_SECS`
/// (router.rs), shared by the loop arm and the direct route so
/// a slow backend reports the same outcome on either path.
pub const DEVICE_TIMEOUT_SECS: u64 = 10;

/// Audit event kinds (brief §3): one row per call, kind by
/// direction, aggregate by tool, event type by outcome.
pub const AUDIT_KIND_READ: &str = "mcp.read";
pub const AUDIT_KIND_WRITE: &str = "mcp.write";

/// Fixed error-code words for audit payloads. Only these codes
/// ever land in the `error` field — never free text, never
/// content (the field is allowlisted in `redact_event_payload`,
/// but the code keeps it to kinds by construction).
pub const ERR_INVALID_ARGUMENTS: &str = "invalid_arguments";
pub const ERR_NOT_FOUND: &str = "not_found";
pub const ERR_TOOL_FAILED: &str = "tool_failed";
pub const ERR_APPROVAL_REQUIRED: &str = "approval_required";
pub const ERR_APPROVAL_REJECTED: &str = "approval_rejected";
pub const ERR_APPROVAL_BINDING_MISMATCH: &str = "approval_binding_mismatch";
pub const ERR_EFFECT_UNKNOWN: &str = "effect_unknown";
pub const ERR_EFFECT_BLOCKED: &str = "effect_blocked";
pub const ERR_SQLITE_UNAVAILABLE: &str = "sqlite_unavailable";

/// Resolve the app-data directory with the gateway's own rule
/// (gateway_lock.rs): `BU2AGENT_APP_DATA_DIR` wins, else
/// `$HOME/Library/Application Support/bu2agent`.
pub fn resolve_app_data_dir() -> PathBuf {
    if let Ok(dir) = std::env::var("BU2AGENT_APP_DATA_DIR") {
        if !dir.is_empty() {
            return PathBuf::from(dir);
        }
    }
    let home = std::env::var("HOME").unwrap_or_else(|_| ".".to_string());
    PathBuf::from(home)
        .join("Library")
        .join("Application Support")
        .join("bu2agent")
}

/// Resolve the SQLite file with the gateway's own rule
/// (state.rs): `MOCK_SQLITE_PATH` wins, else
/// `<app_data_dir>/gateway.sqlite3`.
pub fn resolve_db_path() -> PathBuf {
    if let Ok(path) = std::env::var("MOCK_SQLITE_PATH") {
        if !path.is_empty() {
            return PathBuf::from(path);
        }
    }
    resolve_app_data_dir().join("gateway.sqlite3")
}

/// Origin label for rows this process writes. The gateway stamps
/// its own device id; the MCP server is a second process on the
/// same device, so it uses its own label (overridable with the
/// gateway's `MOCK_ORIGIN_DEVICE_ID`, same as the gateway).
pub fn resolve_origin_device_id() -> String {
    std::env::var("MOCK_ORIGIN_DEVICE_ID")
        .ok()
        .filter(|id| !id.is_empty())
        .unwrap_or_else(|| "mcp-local".to_string())
}

/// Device-backend selection, mirroring the gateway's `Default`
/// (state.rs): `MOCK_DEVICE_BACKEND=eventkit` on macOS takes the
/// EventKit backend; everywhere else (and without the var) the
/// Fake backend runs. The Fake here is empty — no seeded demo
/// reminder; tests seed their own.
pub fn select_device_backend() -> Arc<dyn ReminderBackend> {
    #[cfg(target_os = "macos")]
    if std::env::var("MOCK_DEVICE_BACKEND").as_deref() == Ok("eventkit") {
        return Arc::new(bu2_connectors::eventkit_backend::EventKitReminderBackend);
    }
    #[cfg(not(target_os = "macos"))]
    if std::env::var("MOCK_DEVICE_BACKEND").as_deref() == Ok("eventkit") {
        eprintln!("warning: eventkit backend is macOS-only; using the Fake backend");
    }
    Arc::new(FakeReminderBackend::new())
}

/// Best-effort embedder load for the search tool: the model
/// cache is resolved exactly like the gateway's
/// (`resolve_model_cache_dir`); a missing cache means the
/// server runs FTS-only, never fails startup, never downloads.
pub fn try_load_embedder(app_data_dir: &std::path::Path) -> Option<Embedder> {
    let cache_dir = resolve_model_cache_dir(app_data_dir);
    match Embedder::load(&cache_dir) {
        Ok(embedder) => Some(embedder),
        Err(detail) => {
            eprintln!("warning: embedding model unavailable ({detail}); search runs FTS-only");
            None
        }
    }
}

/// Shared server state: one SQLite connection behind a mutex
/// (all store access serializes here, like the gateway's
/// `sqlite.lock()`), an optional embedder, the reminder
/// backend, and the best-effort audit failure counter.
pub struct McpState {
    pub db: Mutex<Connection>,
    pub embedder: Mutex<Option<Embedder>>,
    pub backend: Arc<dyn ReminderBackend>,
    pub calendar_backend: Arc<dyn CalendarBackend>,
    pub audit_failures: AtomicU64,
    pub origin_device_id: String,
}

// Manual Debug: the connection, embedder and backend have no
// Debug impls; only the countable / printable state is shown.
impl std::fmt::Debug for McpState {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("McpState")
            .field("embedder_loaded", &self.embedder.lock().map(|e| e.is_some()).unwrap_or(false))
            .field("audit_failures", &self.audit_failure_count())
            .field("origin_device_id", &self.origin_device_id)
            .finish_non_exhaustive()
    }
}

impl McpState {
    pub fn new(
        db: Connection,
        embedder: Option<Embedder>,
        backend: Arc<dyn ReminderBackend>,
        origin_device_id: String,
    ) -> Self {
        Self {
            db: Mutex::new(db),
            embedder: Mutex::new(embedder),
            backend,
            calendar_backend: default_calendar_backend(),
            audit_failures: AtomicU64::new(0),
            origin_device_id,
        }
    }

    pub fn with_calendar_backend(mut self, calendar_backend: Arc<dyn CalendarBackend>) -> Self {
        self.calendar_backend = calendar_backend;
        self
    }

    pub fn audit_failure_count(&self) -> u64 {
        self.audit_failures.load(Ordering::Relaxed)
    }

    /// Best-effort audit write (Q-R5-08 (a)): one `events` row
    /// per call. A failure is logged to stderr and counted, and
    /// never changes the call's result. The payload passes the
    /// `redact_event_payload` choke point inside `append_event`,
    /// so only allowlisted fields survive.
    pub(crate) fn audit(
        &self,
        kind: &str,
        aggregate_id: &str,
        event_type: &str,
        payload: serde_json::Value,
    ) {
        let payload_json = serde_json::to_string(&payload).unwrap_or_else(|_| "{}".to_string());
        let result = (|| -> Result<(), String> {
            let mut conn = self
                .db
                .lock()
                .map_err(|_| "db lock poisoned".to_string())?;
            let tx = conn
                .transaction()
                .map_err(|e| format!("sqlite: {e}"))?;
            append_event(
                &tx,
                kind,
                aggregate_id,
                event_type,
                &payload_json,
                &self.origin_device_id,
                now_ms() as i64,
                DB_SCHEMA_VERSION,
            )?;
            tx.commit().map_err(|e| format!("sqlite: {e}"))?;
            Ok(())
        })();
        if let Err(detail) = result {
            eprintln!(
                "warning: MCP audit write failed ({detail}); audit row lost, call result unaffected"
            );
            self.audit_failures.fetch_add(1, Ordering::Relaxed);
        }
    }

    fn embed_query(&self, query: &str) -> Option<Vec<f32>> {
        let guard = self.embedder.lock().ok()?;
        let embedder = guard.as_ref()?;
        match embedder.embed_one(query) {
            Ok(vector) => Some(vector),
            Err(detail) => {
                eprintln!("warning: query embedding failed ({detail}); falling back to FTS-only");
                None
            }
        }
    }
}

// --- Tool parameters (schemars generates the input schemas) ---

#[derive(Debug, Deserialize, JsonSchema)]
pub struct SearchParams {
    /// Full-text / hybrid search query (required, non-empty, at most 4096 chars).
    pub q: String,
    /// Max results (optional, default 10, clamped 1..=50).
    #[serde(default)]
    pub limit: Option<i64>,
    /// Result offset (optional, default 0).
    #[serde(default)]
    pub offset: Option<i64>,
}

#[derive(Debug, Deserialize, JsonSchema)]
pub struct EntitySearchParams {
    /// Substring over display name / identifier value (required; empty lists all).
    pub q: String,
    /// Max results (optional, default 50, clamped 1..=200).
    #[serde(default)]
    pub limit: Option<i64>,
    /// Result offset (optional, default 0).
    #[serde(default)]
    pub offset: Option<i64>,
}

#[derive(Debug, Deserialize, JsonSchema)]
pub struct EntityGetParams {
    /// Entity id (required).
    pub entity_id: String,
}

#[derive(Debug, Deserialize, JsonSchema)]
pub struct MemoryListParams {
    /// Memory layer (optional: `project` / `user`; absent means all layers).
    #[serde(default)]
    pub layer: Option<String>,
}

#[derive(Debug, Deserialize, JsonSchema)]
pub struct MemoryReadParams {
    /// Memory id, from a `memory_list` index row (required).
    pub memory_id: String,
}

#[derive(Debug, Deserialize, JsonSchema)]
pub struct RemindersSetCompletedParams {
    /// Reminder id (required).
    pub id: String,
}

#[derive(Debug, Deserialize, JsonSchema)]
pub struct RemindersCreateParams {
    /// Reminder title (required, non-empty).
    pub title: String,
    /// Optional reminder notes.
    #[serde(default)]
    pub notes: Option<String>,
}

#[derive(Debug, Deserialize, JsonSchema)]
pub struct CalendarCreateParams {
    /// Event title (required, non-empty).
    pub title: String,
    /// Start timestamp in epoch milliseconds (required, > 0).
    pub start_ms: i64,
    /// End timestamp in epoch milliseconds (required, > start_ms).
    pub end_ms: i64,
    /// Whether the event is all-day (optional, default false).
    #[serde(default)]
    pub all_day: Option<bool>,
    /// Target calendar identifier (optional; defaults to system default calendar).
    #[serde(default)]
    pub calendar_id: Option<String>,
    /// Optional event location.
    #[serde(default)]
    pub location: Option<String>,
    /// Optional event notes.
    #[serde(default)]
    pub notes: Option<String>,
}

#[derive(Debug, Deserialize, JsonSchema)]
pub struct MemorySaveParams {
    /// Memory content to persist (required, non-empty, <= 16384 chars).
    pub content: String,
    /// Layer: `user` (default) or `project`.
    #[serde(default)]
    pub layer: Option<String>,
}

#[derive(Debug, Deserialize, JsonSchema)]
pub struct MemoryDeactivateParams {
    /// Memory id to tombstone (required).
    pub memory_id: String,
}

#[derive(Debug, Deserialize, JsonSchema)]
pub struct CommitmentsConfirmParams {
    /// Candidate commitment edge id to confirm (required).
    pub edge_id: String,
}

// --- Read tools (sync; the rmcp wrappers call these) ---

fn first_chars(text: &str, n: usize) -> String {
    text.chars().take(n).collect()
}

fn entity_json(summary: &bu2_storage_graph::sqlite_store::EntitySummary) -> serde_json::Value {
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

fn edge_json(edge: &bu2_storage_graph::sqlite_store::EdgeRow) -> serde_json::Value {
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
    })
}

impl McpState {
    /// `search`: hybrid search over the unified index. Same store
    /// call as `GET /api/search` and the loop `context.search`
    /// arm; the envelope keeps the HTTP shape
    /// (`{query, results, count, limit, offset}`), with one
    /// deliberate superset: each result also carries its
    /// `chunk_id`, so callers (and the §4 parity check) can name
    /// the chunk without re-deriving it from source ids.
    pub fn search(&self, params: SearchParams) -> Result<String, String> {
        let query = params.q.clone();
        if query.trim().is_empty() || query.chars().count() > MAX_QUERY_CHARS {
            self.audit(
                AUDIT_KIND_READ,
                TOOL_SEARCH,
                "mcp.read.failed",
                serde_json::json!({
                    "tool": TOOL_SEARCH,
                    "query_hash": sha256_hex(query.as_bytes()),
                    "error": ERR_INVALID_ARGUMENTS,
                }),
            );
            return Err("invalid arguments: q is required, non-empty, at most 4096 chars".to_string());
        }
        let limit = params.limit.unwrap_or(SEARCH_DEFAULT_LIMIT).clamp(1, SEARCH_MAX_LIMIT);
        let offset = params.offset.unwrap_or(0);
        if offset < 0 {
            self.audit(
                AUDIT_KIND_READ,
                TOOL_SEARCH,
                "mcp.read.failed",
                serde_json::json!({
                    "tool": TOOL_SEARCH,
                    "query_hash": sha256_hex(query.as_bytes()),
                    "error": ERR_INVALID_ARGUMENTS,
                }),
            );
            return Err("invalid arguments: offset must not be negative".to_string());
        }
        // The query embedding is computed outside the SQLite lock
        // (candle, ~13ms warm); a missing model degrades to
        // FTS-only, exactly like the gateway.
        let query_embedding = self.embed_query(&query);
        let query_hash = sha256_hex(query.as_bytes());
        let hits = {
            let conn = self.db.lock().map_err(|_| ERR_SQLITE_UNAVAILABLE.to_string())?;
            search_chunks_hybrid(
                &conn,
                &query,
                None,
                None,
                None,
                limit,
                offset,
                now_ms() as i64,
                SearchMode::Hybrid,
                query_embedding.as_deref(),
            )
        };
        match hits {
            Ok(hits) => {
                let result_ids: Vec<&str> = hits.iter().map(|hit| hit.chunk_id.as_str()).collect();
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
                self.audit(
                    AUDIT_KIND_READ,
                    TOOL_SEARCH,
                    "mcp.read.succeeded",
                    serde_json::json!({
                        "tool": TOOL_SEARCH,
                        "query_hash": query_hash,
                        "count": count,
                        "result_ids": result_ids,
                    }),
                );
                Ok(serde_json::json!({
                    "query": query,
                    "results": results,
                    "count": count,
                    "limit": limit,
                    "offset": offset,
                })
                .to_string())
            }
            Err(_) => {
                self.audit(
                    AUDIT_KIND_READ,
                    TOOL_SEARCH,
                    "mcp.read.failed",
                    serde_json::json!({
                        "tool": TOOL_SEARCH,
                        "query_hash": query_hash,
                        "error": ERR_TOOL_FAILED,
                    }),
                );
                Err("search failed".to_string())
            }
        }
    }

    /// `entity_search`: LIKE substring search over entities.
    /// Same store call and envelope as `GET /api/entities`.
    pub fn entity_search(&self, params: EntitySearchParams) -> Result<String, String> {
        if params.q.chars().count() > MAX_QUERY_CHARS {
            self.audit(
                AUDIT_KIND_READ,
                TOOL_ENTITY_SEARCH,
                "mcp.read.failed",
                serde_json::json!({
                    "tool": TOOL_ENTITY_SEARCH,
                    "query_hash": sha256_hex(params.q.as_bytes()),
                    "error": ERR_INVALID_ARGUMENTS,
                }),
            );
            return Err("invalid arguments: q is at most 4096 chars".to_string());
        }
        let limit = params
            .limit
            .unwrap_or(ENTITY_SEARCH_DEFAULT_LIMIT)
            .clamp(1, ENTITY_SEARCH_MAX_LIMIT);
        let offset = params.offset.unwrap_or(0);
        if offset < 0 {
            self.audit(
                AUDIT_KIND_READ,
                TOOL_ENTITY_SEARCH,
                "mcp.read.failed",
                serde_json::json!({
                    "tool": TOOL_ENTITY_SEARCH,
                    "query_hash": sha256_hex(params.q.as_bytes()),
                    "error": ERR_INVALID_ARGUMENTS,
                }),
            );
            return Err("invalid arguments: offset must not be negative".to_string());
        }
        let query_hash = sha256_hex(params.q.as_bytes());
        let found = {
            let conn = self.db.lock().map_err(|_| ERR_SQLITE_UNAVAILABLE.to_string())?;
            search_entities(&conn, &params.q, limit, offset, now_ms() as i64)
        };
        match found {
            Ok(summaries) => {
                let result_ids: Vec<&str> = summaries
                    .iter()
                    .map(|summary| summary.entity.entity_id.as_str())
                    .collect();
                let entities: Vec<serde_json::Value> =
                    summaries.iter().map(entity_json).collect();
                let count = entities.len();
                self.audit(
                    AUDIT_KIND_READ,
                    TOOL_ENTITY_SEARCH,
                    "mcp.read.succeeded",
                    serde_json::json!({
                        "tool": TOOL_ENTITY_SEARCH,
                        "query_hash": query_hash,
                        "count": count,
                        "result_ids": result_ids,
                    }),
                );
                Ok(serde_json::json!({
                    "entities": entities,
                    "count": count,
                    "limit": limit,
                    "offset": offset,
                })
                .to_string())
            }
            Err(_) => {
                self.audit(
                    AUDIT_KIND_READ,
                    TOOL_ENTITY_SEARCH,
                    "mcp.read.failed",
                    serde_json::json!({
                        "tool": TOOL_ENTITY_SEARCH,
                        "query_hash": query_hash,
                        "error": ERR_TOOL_FAILED,
                    }),
                );
                Err("entity search failed".to_string())
            }
        }
    }

    /// `entity_get`: one entity with identifiers, source links
    /// and currently valid edges. Same store call and shape as
    /// `GET /api/entities/{id}`; unknown id is an error.
    pub fn entity_get(&self, params: EntityGetParams) -> Result<String, String> {
        let entity_id = params.entity_id.clone();
        if entity_id.trim().is_empty() || entity_id.len() > MAX_ID_LEN {
            self.audit(
                AUDIT_KIND_READ,
                TOOL_ENTITY_GET,
                "mcp.read.failed",
                serde_json::json!({
                    "tool": TOOL_ENTITY_GET,
                    "entity_id": entity_id,
                    "error": ERR_INVALID_ARGUMENTS,
                }),
            );
            return Err("invalid arguments: entity_id is required".to_string());
        }
        let found = {
            let conn = self.db.lock().map_err(|_| ERR_SQLITE_UNAVAILABLE.to_string())?;
            get_entity_detail(&conn, &entity_id, now_ms() as i64)
        };
        match found {
            Ok(Some(detail)) => {
                let summary = bu2_storage_graph::sqlite_store::EntitySummary {
                    entity: detail.entity.clone(),
                    identifiers: detail.identifiers.clone(),
                    link_count: detail.links.len() as i64,
                    valid_edge_count: detail.edges.len() as i64,
                };
                self.audit(
                    AUDIT_KIND_READ,
                    TOOL_ENTITY_GET,
                    "mcp.read.succeeded",
                    serde_json::json!({
                        "tool": TOOL_ENTITY_GET,
                        "entity_id": entity_id,
                        "identifier_count": detail.identifiers.len(),
                        "link_count": detail.links.len(),
                        "edge_count": detail.edges.len(),
                    }),
                );
                Ok(serde_json::json!({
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
                })
                .to_string())
            }
            Ok(None) => {
                self.audit(
                    AUDIT_KIND_READ,
                    TOOL_ENTITY_GET,
                    "mcp.read.failed",
                    serde_json::json!({
                        "tool": TOOL_ENTITY_GET,
                        "entity_id": entity_id,
                        "error": ERR_NOT_FOUND,
                    }),
                );
                Err("unknown entity_id".to_string())
            }
            Err(_) => {
                self.audit(
                    AUDIT_KIND_READ,
                    TOOL_ENTITY_GET,
                    "mcp.read.failed",
                    serde_json::json!({
                        "tool": TOOL_ENTITY_GET,
                        "entity_id": entity_id,
                        "error": ERR_TOOL_FAILED,
                    }),
                );
                Err("entity read failed".to_string())
            }
        }
    }

    /// `memory_list`: index rows only (id + layer + 40-char
    /// summary), never full text. Same store call as the loop's
    /// memory prefix (`list_memories`); `layer` absent means all
    /// layers, scope is the global default (matches all).
    pub fn memory_list(&self, params: MemoryListParams) -> Result<String, String> {
        let layer = params.layer.clone();
        let layer_arg = match layer.as_deref() {
            None => None,
            Some("project") => Some("project"),
            Some("user") => Some("user"),
            Some(_) => {
                self.audit(
                    AUDIT_KIND_READ,
                    TOOL_MEMORY_LIST,
                    "mcp.read.failed",
                    serde_json::json!({
                        "tool": TOOL_MEMORY_LIST,
                        "error": ERR_INVALID_ARGUMENTS,
                    }),
                );
                return Err("invalid arguments: layer must be project or user".to_string());
            }
        };
        let found = {
            let conn = self.db.lock().map_err(|_| ERR_SQLITE_UNAVAILABLE.to_string())?;
            list_memories(&conn, layer_arg, &MemoryScope::default())
        };
        match found {
            Ok(rows) => {
                let result_ids: Vec<&str> =
                    rows.iter().map(|row| row.memory_id.as_str()).collect();
                let memories: Vec<serde_json::Value> = rows
                    .iter()
                    .map(|row| {
                        let summary = first_chars(&row.content, INDEX_SUMMARY_CHARS);
                        let ellipsis =
                            if row.content.chars().count() > INDEX_SUMMARY_CHARS { "…" } else { "" };
                        serde_json::json!({
                            "memory_id": row.memory_id,
                            "layer": row.layer,
                            "summary": format!("{summary}{ellipsis}"),
                        })
                    })
                    .collect();
                let count = memories.len();
                self.audit(
                    AUDIT_KIND_READ,
                    TOOL_MEMORY_LIST,
                    "mcp.read.succeeded",
                    serde_json::json!({
                        "tool": TOOL_MEMORY_LIST,
                        "layer": layer.as_deref().unwrap_or("all"),
                        "count": count,
                        "result_ids": result_ids,
                    }),
                );
                Ok(serde_json::json!({
                    "memories": memories,
                    "count": count,
                })
                .to_string())
            }
            Err(_) => {
                self.audit(
                    AUDIT_KIND_READ,
                    TOOL_MEMORY_LIST,
                    "mcp.read.failed",
                    serde_json::json!({
                        "tool": TOOL_MEMORY_LIST,
                        "layer": layer.as_deref().unwrap_or("all"),
                        "error": ERR_TOOL_FAILED,
                    }),
                );
                Err("memory list failed".to_string())
            }
        }
    }

    /// `memory_read`: one memory row, full text truncated to 4000
    /// chars with the full length named up front — the loop
    /// `memory.read` arm's exact rendering. A tombstoned row
    /// answers as unknown, like the loop arm.
    pub fn memory_read(&self, params: MemoryReadParams) -> Result<String, String> {
        let memory_id = params.memory_id.clone();
        if memory_id.trim().is_empty() || memory_id.len() > MAX_ID_LEN {
            self.audit(
                AUDIT_KIND_READ,
                TOOL_MEMORY_READ,
                "mcp.read.failed",
                serde_json::json!({
                    "tool": TOOL_MEMORY_READ,
                    "memory_id": memory_id,
                    "error": ERR_INVALID_ARGUMENTS,
                }),
            );
            return Err("invalid arguments: memory_id is required".to_string());
        }
        let found = {
            let conn = self.db.lock().map_err(|_| ERR_SQLITE_UNAVAILABLE.to_string())?;
            get_memory(&conn, &memory_id)
        };
        match found {
            Ok(Some(row)) if !row.deleted => {
                let total = row.content.chars().count();
                let truncated = total > MEMORY_READ_CHARS;
                let text = if truncated {
                    let head: String = row.content.chars().take(MEMORY_READ_CHARS).collect();
                    format!(
                        "[{} {}] （全文共 {} 字，已截断）\n{}",
                        row.memory_id, row.layer, total, head
                    )
                } else {
                    format!("[{} {}] {}", row.memory_id, row.layer, row.content)
                };
                self.audit(
                    AUDIT_KIND_READ,
                    TOOL_MEMORY_READ,
                    "mcp.read.succeeded",
                    serde_json::json!({
                        "tool": TOOL_MEMORY_READ,
                        "memory_id": memory_id,
                        "truncated": truncated,
                        "char_count": total,
                    }),
                );
                Ok(text)
            }
            Ok(_) => {
                self.audit(
                    AUDIT_KIND_READ,
                    TOOL_MEMORY_READ,
                    "mcp.read.failed",
                    serde_json::json!({
                        "tool": TOOL_MEMORY_READ,
                        "memory_id": memory_id,
                        "error": ERR_NOT_FOUND,
                    }),
                );
                Err("memory not found".to_string())
            }
            Err(_) => {
                self.audit(
                    AUDIT_KIND_READ,
                    TOOL_MEMORY_READ,
                    "mcp.read.failed",
                    serde_json::json!({
                        "tool": TOOL_MEMORY_READ,
                        "memory_id": memory_id,
                        "error": ERR_TOOL_FAILED,
                    }),
                );
                Err("memory read failed".to_string())
            }
        }
    }
}

// --- rmcp server ---

/// The stdio MCP server: one tool router over shared state.
/// stdout is owned by the rmcp transport; this server never
/// prints to it (all diagnostics go to stderr).
#[derive(Debug, Clone)]
pub struct Bu2McpServer {
    state: Arc<McpState>,
    tool_router: ToolRouter<Self>,
}

impl Bu2McpServer {
    pub fn new(state: Arc<McpState>) -> Self {
        Self {
            state,
            tool_router: Self::tool_router(),
        }
    }

    /// Serve stdio until stdin EOF. Used by the binary; tests
    /// drive the same server through `serve` + a scripted
    /// stdin.
    pub async fn serve_stdio(self) -> Result<(), String> {
        let server = self.serve(rmcp::transport::stdio()).await.map_err(|e| e.to_string())?;
        server.waiting().await.map_err(|e| e.to_string())?;
        Ok(())
    }
}

#[tool_router(router = tool_router)]
impl Bu2McpServer {
    /// Hybrid search over the unified personal index (mail, notes,
    /// contacts, calendar): FTS + vector fused, same call as
    /// `GET /api/search`. Read-only; no approval, no Effect.
    #[tool(name = "search", description = "Hybrid search over the unified personal index (mail, notes, contacts, calendar). Returns {query, results, count, limit, offset}; each result carries chunk_id, source, title, snippet, score and deep_link.")]
    pub async fn search_tool(
        &self,
        params: rmcp::handler::server::wrapper::Parameters<SearchParams>,
    ) -> Result<String, String> {
        self.state.search(params.0)
    }

    /// Search entities by display name or identifier value
    /// (empty q lists all). Read-only.
    #[tool(name = "entity_search", description = "Search entities by display name or identifier value; empty q lists all. Returns {entities, count, limit, offset}.")]
    pub async fn entity_search_tool(
        &self,
        params: rmcp::handler::server::wrapper::Parameters<EntitySearchParams>,
    ) -> Result<String, String> {
        self.state.entity_search(params.0)
    }

    /// One entity with identifiers, source links and currently
    /// valid edges. Read-only.
    #[tool(name = "entity_get", description = "One entity with its identifiers, source links and currently valid edges. Returns {entity, links, edges}; unknown id is an error.")]
    pub async fn entity_get_tool(
        &self,
        params: rmcp::handler::server::wrapper::Parameters<EntityGetParams>,
    ) -> Result<String, String> {
        self.state.entity_get(params.0)
    }

    /// Memory index rows only (id + layer + 40-char summary),
    /// never full text. Read-only.
    #[tool(name = "memory_list", description = "Memory index rows only (memory_id, layer, 40-char summary), never full text. Optional layer: project or user; absent means all layers.")]
    pub async fn memory_list_tool(
        &self,
        params: rmcp::handler::server::wrapper::Parameters<MemoryListParams>,
    ) -> Result<String, String> {
        self.state.memory_list(params.0)
    }

    /// One memory row, full text truncated to 4000 chars.
    /// The id comes from a `memory_list` index row. Read-only.
    #[tool(name = "memory_read", description = "One memory row by id (from memory_list), full text truncated to 4000 chars with the full length named up front. Tombstoned or unknown id is an error.")]
    pub async fn memory_read_tool(
        &self,
        params: rmcp::handler::server::wrapper::Parameters<MemoryReadParams>,
    ) -> Result<String, String> {
        self.state.memory_read(params.0)
    }

    /// Mark one reminder completed. Approval-gated pilot: the
    /// first call creates a pending approval and returns
    /// `{"status":"pending","approval_id":...}` without
    /// executing anything; after the user approves in the app,
    /// retrying the same call dispatches exactly once and
    /// records a terminal Effect; a further retry replays the
    /// recorded outcome instead of executing again.
    #[tool(name = "reminders_set_completed", description = "Mark one reminder completed (approval-gated pilot). First call returns pending with approval_id and executes nothing; approve in the app, then retry the same call to dispatch exactly once; further retries replay the recorded outcome.")]
    pub async fn reminders_set_completed_tool(
        &self,
        params: rmcp::handler::server::wrapper::Parameters<RemindersSetCompletedParams>,
    ) -> Result<String, String> {
        self.state.reminders_set_completed(params.0.id).await
    }

    #[tool(name = "reminders_create", description = "Create one reminder (approval-gated). First call returns pending with approval_id and creates nothing; approve in the app, then retry the same call to create once; further retries replay.")]
    pub async fn reminders_create_tool(
        &self,
        params: rmcp::handler::server::wrapper::Parameters<RemindersCreateParams>,
    ) -> Result<String, String> {
        self.state.reminders_create(params.0).await
    }

    #[tool(name = "calendar_create", description = "Create one calendar event (approval-gated). First call returns pending with approval_id and creates nothing; approve in the app, then retry the same call to create once; further retries replay.")]
    pub async fn calendar_create_tool(
        &self,
        params: rmcp::handler::server::wrapper::Parameters<CalendarCreateParams>,
    ) -> Result<String, String> {
        self.state.calendar_create(params.0).await
    }

    #[tool(name = "memory_save", description = "Save one long-term memory row (approval-gated). First call returns pending with approval_id; approve in the app, then retry the same call to persist atomically; further retries replay.")]
    pub async fn memory_save_tool(
        &self,
        params: rmcp::handler::server::wrapper::Parameters<MemorySaveParams>,
    ) -> Result<String, String> {
        self.state.memory_save(params.0)
    }

    #[tool(name = "memory_deactivate", description = "Tombstone/deactivate one memory row (approval-gated; text stays on disk). First call returns pending with approval_id; approve in the app, then retry the same call to deactivate; further retries replay.")]
    pub async fn memory_deactivate_tool(
        &self,
        params: rmcp::handler::server::wrapper::Parameters<MemoryDeactivateParams>,
    ) -> Result<String, String> {
        self.state.memory_deactivate(params.0)
    }

    #[tool(name = "commitments_confirm", description = "Confirm a candidate missed-commitment edge (approval-gated). First call returns pending with approval_id; approve in the app, then retry the same call to flip candidate -> confirmed atomically; further retries replay.")]
    pub async fn commitments_confirm_tool(
        &self,
        params: rmcp::handler::server::wrapper::Parameters<CommitmentsConfirmParams>,
    ) -> Result<String, String> {
        self.state.commitments_confirm(params.0)
    }
}

#[tool_handler(router = self.tool_router)]
impl ServerHandler for Bu2McpServer {
    fn get_info(&self) -> ServerConfig {
        ServerConfig::new(ServerCapabilities::builder().enable_tools().build())
            .with_server_info(Implementation::new("bu2agent-mcp", env!("CARGO_PKG_VERSION")))
            .with_instructions(
                "Personal context read tools (search, entity_search, entity_get, memory_list, memory_read) plus approval-gated write tools (reminders_set_completed, reminders_create, calendar_create, memory_save, memory_deactivate, commitments_confirm).",
            )
    }
}

/// Re-exported for the write gate (same digest the loop and the
/// direct route compute for this tool). The digest commits the
/// LOOP tool name (`reminders.set_completed`, dotted), not the
/// MCP tool name (`reminders_set_completed`): the approval and
/// the Effect must hash exactly what the loop's `args_digest`
/// and the direct route's `device_effect_digest` hash, or the
/// two gates would never agree on an approval.
pub(crate) fn reminders_digest(reminder_id: &str) -> String {
    bu2_agent_runtime::operation_binding::operation_digest(
        write_gate::OPERATION,
        Some("set_completed"),
        &BTreeMap::from([
            ("completed".to_string(), "true".to_string()),
            ("id".to_string(), reminder_id.to_string()),
        ]),
    )
}

/// The device dispatch itself, on a blocking thread: the backend
/// call can take up to the timeout, and must never hold the
/// SQLite lock or a tokio worker while it runs (same shape as
/// the gateway's loop arm, which uses `spawn_blocking`).
pub(crate) async fn dispatch_set_completed(
    backend: Arc<dyn ReminderBackend>,
    reminder_id: String,
) -> ExecuteOutcome {
    tokio::task::spawn_blocking(move || {
        execute_set(
            &backend,
            &reminder_id,
            true,
            Duration::from_secs(DEVICE_TIMEOUT_SECS),
        )
    })
    .await
    .unwrap_or(ExecuteOutcome::Unknown)
}

pub(crate) async fn dispatch_create_reminder(
    backend: Arc<dyn ReminderBackend>,
    title: String,
    notes: Option<String>,
) -> ExecuteOutcome {
    tokio::task::spawn_blocking(move || {
        execute_create(
            &backend,
            &title,
            notes.as_deref(),
            Duration::from_secs(DEVICE_TIMEOUT_SECS),
        )
    })
    .await
    .unwrap_or(ExecuteOutcome::Unknown)
}
