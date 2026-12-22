//! Mock Gateway, chat state machine first.
//!
//! This is deliberately pure logic, not an HTTP server yet:
//! history, stream records, dedup, cancel and the approval gate
//! can be tested without a network. The Axum transport that
//! serves this state machine is the next step, and it must not
//! change any rule defined here.
//!
//! Rules pinned here (see ARCHITECTURE.md):
//! - stream sequences are strictly increasing, starting at 1
//! - a record with sequence <= last applied is a duplicate
//! - cancel stops the stream: later records are not applied
//! - unapproved sensitive calls are refused, even if the UI is bypassed

pub use bu2_agent_runtime::approval_store;
pub use bu2_agent_runtime::operation_binding;
pub use bu2_storage_graph::patch_store;
pub mod loop_engine;
pub mod loop_fault;
pub mod loop_store;
pub use bu2_model_router::deepseek;
pub use bu2_model_router::sse;
pub mod deepseek_loop;
pub mod server;
pub mod routes_common;
pub mod routes_misc;
pub mod routes_notes;
pub mod routes_devices;
pub mod routes_voice;
pub mod routes_feed;
pub mod routes_data;
pub mod routes_tasks;
pub use bu2_storage_graph::plan_store;
pub use bu2_storage_graph::swarm_store;
pub mod routes_swarm;
pub mod routes_agent_events;
pub mod routes_timers;
pub mod routes_files;
pub mod routes_engineering;
pub mod routes_chat;
pub mod routes_peers;
pub mod routes_connectors;
pub mod routes_loop;
pub mod routes_permissions;
pub mod routes_approvals;
pub mod routes_ledger;
pub mod routes_mail;
pub use bu2_storage_graph::task_store;
pub mod task_runner;
pub use bu2_storage_graph::execution_store;
pub use bu2_agent_runtime::effect_store;
pub use bu2_storage_graph::sqlite_store;
pub mod evidence;
pub use bu2_storage_graph::session_store;
pub use bu2_connectors::connector_store;
pub use bu2_connectors::vault_store;
pub use bu2_storage_graph::policy_store;
pub use bu2_connectors::source_registry;
pub mod memory_context;
pub use bu2_storage_graph::memory_store;
pub use bu2_model_router::model_store;
pub use bu2_storage_graph::peer_store;
pub use bu2_storage_graph::space_store;
pub use bu2_storage_graph::feed_store;
pub use bu2_storage_graph::chat_store;
pub use bu2_storage_graph::node_store;
pub mod stream_store;
pub use bu2_storage_graph::voice_store;
pub use bu2_agent_runtime::binding_store;
pub use bu2_storage_graph::project_store;
pub use bu2_storage_graph::location_store;
pub use bu2_storage_graph::worktree_store;
pub mod worker;
pub mod gateway_lock;
pub mod wake_driver;
pub use bu2_storage_graph::code_search;
pub use bu2_connectors::mail_source;
pub use bu2_connectors::mail_sync;
pub use bu2_connectors::mail_send;
pub use bu2_storage_graph::mail_owner;
pub use bu2_connectors::mailbox_store;
pub use bu2_connectors::imessage_source;
pub use bu2_connectors::imessage_sync;
pub use bu2_connectors::imessage_send;
pub mod routes_imessage;
pub use bu2_connectors::contacts_source;
pub use bu2_connectors::contacts_sync;
pub mod routes_contacts;
pub use bu2_connectors::location_source;
pub use bu2_connectors::location_record;
pub mod routes_location;
pub use bu2_connectors::notes_source;
pub use bu2_connectors::notes_sync;
pub use bu2_connectors::calendar_backend;
pub use bu2_connectors::calendar_store;
pub use bu2_connectors::device_store;
pub use bu2_connectors::device_backend;
pub mod routes_search;
pub mod routes_entities;
pub mod routes_commitments;
pub mod search_backfill;
pub mod vector_backfill;
pub mod first_boot;

// EventKit backend: macOS only. Other platforms compile without
// it; the gateway keeps the Fake backend there.
#[cfg(target_os = "macos")]
pub use bu2_connectors::eventkit_backend;

use agent_desktop::approval::{self, ApprovalStatus};
use agent_desktop::gateway::SubscriptionRecord;
use agent_desktop::node::events;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ChatMessage {
    pub turn_id: String,
    pub role: String, // "user" | "assistant"
    pub text: String,
}

/// Seed history, mirroring services/mock-gateway/fixtures/chat-history.example.json.
pub fn seed_history() -> Vec<ChatMessage> {
    vec![
        ChatMessage {
            turn_id: "turn-seed-001".to_string(),
            role: "user".to_string(),
            text: "你好，我想先跑通聊天主线。".to_string(),
        },
        ChatMessage {
            turn_id: "turn-seed-001".to_string(),
            role: "assistant".to_string(),
            text: "好的，主线是：Rust 客户端壳 + TS 前端 + Mock Gateway。".to_string(),
        },
    ]
}

fn record(stream_id: &str, sequence: u64, event_type: &str, payload: &str, cursor: Option<&str>) -> SubscriptionRecord {
    SubscriptionRecord {
        stream_id: stream_id.to_string(),
        sequence,
        event_type: event_type.to_string(),
        payload: payload.to_string(),
        resume_cursor: cursor.map(|c| c.to_string()),
    }
}

/// Build one complete stream for a turn: turn_start, text_append,
/// agent_status(completed), message_done. Sequences 1..=4.
pub fn start_stream(stream_id: &str, turn_id: &str, text: &str) -> Vec<SubscriptionRecord> {
    vec![
        record(stream_id, 1, events::TURN_START, &serde_json::json!({"turnId": turn_id}).to_string(), Some("cursor-1")),
        record(stream_id, 2, events::TEXT_APPEND, &serde_json::json!({"turnId": turn_id, "text": text}).to_string(), Some("cursor-2")),
        record(stream_id, 3, events::AGENT_STATUS, &serde_json::json!({"turnId": turn_id, "status": "completed"}).to_string(), Some("cursor-3")),
        record(stream_id, 4, events::MESSAGE_DONE, &serde_json::json!({"turnId": turn_id}).to_string(), None),
    ]
}

/// Phase 3 tool approval flags, mirroring the desktop
/// `ToolRegistry::phase1` plus the Mock-only `echo` demo tool
/// (never a real tool). `None` means the tool is unknown.
pub fn tool_requires_approval(name: &str) -> Option<bool> {
    match name {
        "fs.list" | "fs.read" | "echo" | "notes.list" | "mail.list" | "email.threads" | "email.message" | "imessage.threads" | "contacts.search" | "location.current" | "code.search" | "git.read" | "worker.wait" | "context.search" | "memory.read" => Some(false),
        "fs.write" | "fs.delete" | "fs.rename" | "fs.mkdir" | "fs.export" | "notes.create" | "notes.append" | "notes.delete" | "mail.send" | "mail.delete" | "calendar.create" | "imessage.send" | "contacts.create" | "contacts.update" | "contacts.delete" | "reminders.set_completed" | "worker.run" | "mail-owner.challenge-create" | "mail-owner.challenge-verify" | "mailbox.create" => Some(true),
        _ => None,
    }
}

/// Dedup: keep only records newer than `last_applied_sequence`.
/// Returns the kept records and the new last-applied sequence.
pub fn apply_records(
    records: &[SubscriptionRecord],
    last_applied_sequence: u64,
) -> (Vec<SubscriptionRecord>, u64) {
    let mut kept = Vec::new();
    let mut last = last_applied_sequence;
    for r in records {
        if r.sequence > last {
            last = r.sequence;
            kept.push(r.clone());
        }
    }
    (kept, last)
}

/// A cancellable stream. Once cancelled, no later record may be applied.
pub struct CancellableStream {
    pub cancelled: bool,
}

impl CancellableStream {
    pub fn new() -> Self {
        Self { cancelled: false }
    }

    pub fn cancel(&mut self) {
        self.cancelled = true;
    }

    /// False when the stream was cancelled: the caller must not
    /// write this record into the Store.
    pub fn may_apply(&self, _record: &SubscriptionRecord) -> bool {
        !self.cancelled
    }
}

impl Default for CancellableStream {
    fn default() -> Self {
        Self::new()
    }
}

/// ST-2: terminal state of a session stream. Only
/// `Streaming` holds the single-flight guard (S-13): a
/// retained `Failed` entry (Q-ST2-02a, zero-text failure
/// with no turn written) never blocks a new send.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SessionStreamStatus {
    Streaming,
    Done,
    Failed,
    Cancelled,
}

/// ST-2: in-memory state of one session stream (S-09 /
/// S-13). Keyed by `session_id` in
/// `AppState::session_streams`. The buffer lives here
/// only — it is never persisted, and a restart drops it.
/// `deltas` holds one entry per `TextDelta` chunk, in
/// arrival order; the projection emits one
/// `delta.text_append` per entry (`stream:{id}:{seq}`).
/// `StreamHandle` is NOT stored here: the parent task
/// holds it, and cancel arrives through
/// `cancel_requested`, which the parent checks on a
/// 100 ms tick (ST2-J1).
#[derive(Debug, Clone)]
pub struct SessionStreamState {
    pub stream_id: String,
    pub session_id: String,
    pub deltas: Vec<String>,
    pub accumulated_reasoning: String,
    pub status: SessionStreamStatus,
    pub finish_reason: Option<String>,
    pub usage: Option<crate::sse::StreamUsage>,
    pub cancel_requested: bool,
    pub created_ms: u64,
    /// Set when a zero-text failed stream settles with no
    /// turn written (Q-ST2-02a). The entry is retained so
    /// the `stream_failed` signal stays projectable until
    /// it expires (see `SESSION_STREAM_RETAINED_MS`).
    pub settled_ms: Option<u64>,
}

/// ST-2: how long a retained zero-text failed entry
/// stays projectable. A polling client long-polls at
/// most 25 s, so 60 s gives it at least two chances to
/// observe the `stream_failed` signal; expiry is lazy
/// (pruned on the next access for that session), there
/// is no sweeper (ST2-J2).
pub const SESSION_STREAM_RETAINED_MS: u64 = 60_000;

impl SessionStreamState {
    pub fn new(stream_id: String, session_id: String, created_ms: u64) -> Self {
        Self {
            stream_id,
            session_id,
            deltas: Vec::new(),
            accumulated_reasoning: String::new(),
            status: SessionStreamStatus::Streaming,
            finish_reason: None,
            usage: None,
            cancel_requested: false,
            created_ms,
            settled_ms: None,
        }
    }

    /// Text accumulated so far: the deltas concatenated.
    /// Computed, never stored twice.
    pub fn accumulated_text(&self) -> String {
        self.deltas.concat()
    }
}

/// Approval gate for a tool call. This is the Mock Gateway side
/// of the check: it must agree with the Rust client gate, and
/// it runs even when the frontend is bypassed.
pub fn may_execute_tool(status: ApprovalStatus, sensitive: bool) -> bool {
    approval::may_execute(status, sensitive)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn stream_sequences_are_strictly_increasing_from_one() {
        let records = start_stream("stream-1", "turn-1", "hi");
        assert_eq!(records.len(), 4);
        let seqs: Vec<u64> = records.iter().map(|r| r.sequence).collect();
        assert_eq!(seqs, vec![1, 2, 3, 4]);
        assert_eq!(records[0].event_type, events::TURN_START);
        assert_eq!(records[1].event_type, events::TEXT_APPEND);
        assert_eq!(records[2].event_type, events::AGENT_STATUS);
        assert_eq!(records[3].event_type, events::MESSAGE_DONE);
        assert_eq!(records[3].resume_cursor, None);
    }

    #[test]
    fn dedup_drops_replayed_records() {
        let records = start_stream("stream-1", "turn-1", "hi");
        // Replay the whole stream after sequence 2 was applied.
        let (kept, last) = apply_records(&records, 2);
        assert_eq!(kept.len(), 2);
        assert_eq!(kept[0].sequence, 3);
        assert_eq!(last, 4);
        // Replaying again applies nothing.
        let (kept2, last2) = apply_records(&records, last);
        assert!(kept2.is_empty());
        assert_eq!(last2, 4);
    }

    #[test]
    fn cancel_blocks_later_records() {
        let records = start_stream("stream-1", "turn-1", "hi");
        let mut stream = CancellableStream::new();
        assert!(stream.may_apply(&records[0]));
        stream.cancel();
        assert!(!stream.may_apply(&records[1]));
        assert!(!stream.may_apply(&records[3]));
    }

    #[test]
    fn mock_approval_gate_refuses_pending_sensitive_calls() {
        assert!(!may_execute_tool(ApprovalStatus::Pending, true));
        assert!(may_execute_tool(ApprovalStatus::Approved, true));
        assert!(may_execute_tool(ApprovalStatus::Pending, false));
    }

    /// Phase 3 tool approval flags, mirroring the desktop
    /// `ToolRegistry::phase1` plus the Mock-only `echo` demo tool
    /// (never a real tool). The server is the source of truth for
    /// execution; the client gate is defense in depth only.
    #[test]
    fn tool_approval_flags_match_phase1_registry() {
        assert_eq!(tool_requires_approval("fs.list"), Some(false));
        assert_eq!(tool_requires_approval("fs.read"), Some(false));
        assert_eq!(tool_requires_approval("fs.write"), Some(true));
        assert_eq!(tool_requires_approval("fs.delete"), Some(true));
        assert_eq!(tool_requires_approval("fs.rename"), Some(true));
        assert_eq!(tool_requires_approval("fs.mkdir"), Some(true));
        assert_eq!(tool_requires_approval("echo"), Some(false));
        assert_eq!(tool_requires_approval("notes.list"), Some(false));
        assert_eq!(tool_requires_approval("mail.list"), Some(false));
        assert_eq!(tool_requires_approval("notes.create"), Some(true));
        // D1-6b-4: the real-notes write tools are
        // approval-gated (the Mock `notes.create` is
        // the only notes tool the loop may call; the
        // real append / delete go through the HTTP
        // routes + approval, Q-D1-6b-25).
        assert_eq!(tool_requires_approval("notes.append"), Some(true));
        assert_eq!(tool_requires_approval("notes.delete"), Some(true));
        assert_eq!(tool_requires_approval("mail.send"), Some(true));
        assert_eq!(tool_requires_approval("calendar.create"), Some(true));
        assert_eq!(tool_requires_approval("reminders.set_completed"), Some(true));
        assert_eq!(tool_requires_approval("email.threads"), Some(false));
        // R3 (§8 small gap): the two read-only loop
        // tools were missing (None = unknown) —
        // context.search and memory.read need no
        // approval (read-only, no Effect).
        assert_eq!(tool_requires_approval("context.search"), Some(false));
        assert_eq!(tool_requires_approval("memory.read"), Some(false));
        // MCL-1: the threads list is a read, no approval.
        assert_eq!(tool_requires_approval("imessage.threads"), Some(false));
        // MCL-2: the contacts search is a read, no approval.
        assert_eq!(tool_requires_approval("contacts.search"), Some(false));
        // MCL-5: the contacts writes are approval-gated
        // like mail.send / imessage.send (digest-bound
        // writes, Q-MCL-22/23). No loop registration:
        // write tools never enter the loop (Q-MCL-24/25).
        assert_eq!(tool_requires_approval("contacts.create"), Some(true));
        assert_eq!(tool_requires_approval("contacts.update"), Some(true));
        assert_eq!(tool_requires_approval("contacts.delete"), Some(true));
        // MCL-3: the current-location read is a read, no
        // approval (it reads the latest recorded row, never
        // a live fix — Q-MCL-18).
        assert_eq!(tool_requires_approval("location.current"), Some(false));
        assert_eq!(tool_requires_approval("email.message"), Some(false));
        // P3-A: code.search is a read-only loop tool, no approval.
        assert_eq!(tool_requires_approval("code.search"), Some(false));
        assert_eq!(tool_requires_approval("no.such.tool"), None);
    }

    #[test]
    fn seed_history_has_user_and_assistant_turn() {
        let history = seed_history();
        assert_eq!(history.len(), 2);
        assert_eq!(history[0].role, "user");
        assert_eq!(history[1].role, "assistant");
        assert_eq!(history[0].turn_id, history[1].turn_id);
    }
}
