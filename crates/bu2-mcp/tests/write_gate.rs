//! Write-gate tests (brief §4 + spike gate (c)): pending
//! executes nothing, approval + retry executes exactly once,
//! a second retry replays, rejection blocks without an Effect.

#[path = "common/mod.rs"]
mod common;

use std::sync::{
    atomic::{AtomicUsize, Ordering},
    Arc,
};

use bu2_connectors::device_backend::{
    AuthorizationStatus, DeviceError, FakeReminderBackend, Reminder, ReminderBackend,
};
use bu2_mcp::RemindersSetCompletedParams;

// operation_digest("reminders.set_completed",
// Some("set_completed"), {"completed": "true", "id":
// "reminder-1"}), computed independently with Python:
// sha256('["reminders.set_completed","set_completed",'
// '{"completed":"true","id":"reminder-1"}]').
const DIGEST_REMINDER_1: &str =
    "79883dc5fb15e90f8c912a52f9aa21d5d84397ac5364b7278da872634bf872b1";
const KEY_REMINDER_1: &str = "exec:execution-mcp:device.reminders.set_completed:reminder-1:79883dc5fb15e90f8c912a52f9aa21d5d84397ac5364b7278da872634bf872b1";

/// A Fake backend that counts `set_completed` calls, so the
/// tests prove "exactly once" instead of inferring it from
/// the Effect row alone.
struct CountingBackend {
    inner: FakeReminderBackend,
    sets: AtomicUsize,
}

impl CountingBackend {
    fn new() -> Self {
        Self {
            inner: FakeReminderBackend::new(),
            sets: AtomicUsize::new(0),
        }
    }

    fn with_reminder(id: &str) -> Arc<Self> {
        let backend = Arc::new(Self::new());
        backend.inner.add_reminder(Reminder {
            id: id.to_string(),
            title: format!("test reminder {id}"),
            completed: false,
        });
        backend
    }

    fn sets(&self) -> usize {
        self.sets.load(Ordering::SeqCst)
    }
}

impl ReminderBackend for CountingBackend {
    fn authorization_status(&self) -> AuthorizationStatus {
        self.inner.authorization_status()
    }

    fn list(&self) -> Result<Vec<Reminder>, DeviceError> {
        self.inner.list()
    }

    fn get(&self, id: &str) -> Result<Option<Reminder>, DeviceError> {
        self.inner.get(id)
    }

    fn set_completed(&self, id: &str, completed: bool) -> Result<Reminder, DeviceError> {
        self.sets.fetch_add(1, Ordering::SeqCst);
        self.inner.set_completed(id, completed)
    }
}

fn pending_json(text: &str) -> serde_json::Value {
    serde_json::from_str(text).expect("pending json")
}

#[tokio::test]
async fn pending_call_creates_approval_and_no_effect() {
    let conn = common::open_test_db();
    let backend = CountingBackend::with_reminder("reminder-1");
    let state = common::make_state(conn, backend);

    let text = state
        .reminders_set_completed("reminder-1".to_string())
        .await
        .expect("pending");
    let value = pending_json(&text);
    assert_eq!(value["status"], serde_json::json!("pending"));
    // Fresh DB: the first MCP approval is approval-mcp-1.
    assert_eq!(value["approval_id"], serde_json::json!("approval-mcp-1"));
    assert_eq!(value["reminder_id"], serde_json::json!("reminder-1"));

    // Pending means zero execution: no Effect row, backend
    // untouched, reminder still incomplete.
    let conn = state.db.lock().expect("db lock");
    assert!(common::list_effects(&conn).is_empty(), "no effects while pending");
    let approvals = common::list_approvals(&conn);
    assert_eq!(approvals.len(), 1);
    assert_eq!(approvals[0].tool_call_id, "approval-mcp-1");
    // The contract tool name (dotted, like a gateway row), not
    // the MCP tool name: the app's Inbox/decide flows match on it.
    assert_eq!(approvals[0].tool, "reminders.set_completed");
    assert_eq!(approvals[0].status, "pending");
    assert!(!approvals[0].consumed);
    // The stored digest is the loop's digest for this call
    // (independently computed, not copied from the code).
    assert_eq!(
        approvals[0].operation_digest.as_deref(),
        Some(DIGEST_REMINDER_1)
    );
    assert!(approvals[0].effect_binding.is_none());
    // One audit row for the pending call.
    let rows = common::audit_rows(&conn, "mcp.write");
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].0, "mcp.write.pending");
    let payload: serde_json::Value = serde_json::from_str(&rows[0].1).expect("json");
    assert_eq!(payload["approval_id"], serde_json::json!("approval-mcp-1"));
    assert_eq!(payload["status"], serde_json::json!("pending"));
}

#[tokio::test]
async fn second_call_before_decision_returns_the_same_pending_approval() {
    let conn = common::open_test_db();
    let backend = CountingBackend::with_reminder("reminder-1");
    let state = common::make_state(conn, backend);

    let first = state
        .reminders_set_completed("reminder-1".to_string())
        .await
        .expect("first pending");
    let second = state
        .reminders_set_completed("reminder-1".to_string())
        .await
        .expect("second pending");
    assert_eq!(
        pending_json(&second)["approval_id"],
        pending_json(&first)["approval_id"],
        "no second approval for the same digest"
    );
    let conn = state.db.lock().expect("db lock");
    assert_eq!(common::list_approvals(&conn).len(), 1);
    assert!(common::list_effects(&conn).is_empty());
}

#[tokio::test]
async fn approved_retry_executes_exactly_once_and_replays() {
    let conn = common::open_test_db();
    let backend = CountingBackend::with_reminder("reminder-1");
    let state = common::make_state(conn, backend.clone());

    let pending = state
        .reminders_set_completed("reminder-1".to_string())
        .await
        .expect("pending");
    let approval_id = pending_json(&pending)["approval_id"]
        .as_str()
        .expect("approval id")
        .to_string();
    state
        .decide_approval(&approval_id, true)
        .expect("decide approve");

    // First retry dispatches.
    let done = state
        .reminders_set_completed("reminder-1".to_string())
        .await
        .expect("dispatch");
    let done: serde_json::Value = serde_json::from_str(&done).expect("json");
    assert_eq!(done["status"], serde_json::json!("completed"));
    assert_eq!(done["effect_id"], serde_json::json!("effect-mcp-1"));
    assert_eq!(done["approval_id"], serde_json::json!("approval-mcp-1"));
    assert_eq!(done["completed"], serde_json::json!(true));
    assert_eq!(backend.sets(), 1, "backend executed exactly once");
    assert!(
        backend
            .inner
            .get("reminder-1")
            .expect("get")
            .expect("reminder")
            .completed
    );

    // Exactly one Effect row, terminal, with the loop's triple
    // and the independently computed idempotency key. The guard
    // lives in its own block so it is dropped before the next
    // await (clippy await_holding_lock).
    {
        let conn = state.db.lock().expect("db lock");
        let effects = common::list_effects(&conn);
        assert_eq!(effects.len(), 1);
        let effect = &effects[0];
        assert_eq!(effect.effect_id, "effect-mcp-1");
        assert_eq!(effect.capability, "device");
        assert_eq!(effect.operation, "reminders.set_completed");
        assert_eq!(effect.scope, "reminder-1");
        assert_eq!(effect.status, "succeeded");
        assert_eq!(effect.input_digest.as_deref(), Some(DIGEST_REMINDER_1));
        assert_eq!(effect.idempotency_key.as_deref(), Some(KEY_REMINDER_1));
        assert_eq!(effect.approval_id.as_deref(), Some("approval-mcp-1"));
        let approvals = common::list_approvals(&conn);
        assert_eq!(approvals.len(), 1);
        assert!(approvals[0].consumed, "approval single-use consumed");
        assert_eq!(
            approvals[0].effect_binding.as_deref(),
            Some("effect-mcp-1")
        );
    }

    // Second retry replays the recorded outcome: no second
    // dispatch, no second Effect row.
    let replay = state
        .reminders_set_completed("reminder-1".to_string())
        .await
        .expect("replay");
    let replay: serde_json::Value = serde_json::from_str(&replay).expect("json");
    assert_eq!(replay["status"], serde_json::json!("completed"));
    assert_eq!(replay["replayed"], serde_json::json!(true));
    assert_eq!(replay["effect_id"], serde_json::json!("effect-mcp-1"));
    assert_eq!(backend.sets(), 1, "replay must not dispatch again");
    let conn = state.db.lock().expect("db lock");
    assert_eq!(common::list_effects(&conn).len(), 1);
    let rows = common::audit_rows(&conn, "mcp.write");
    assert_eq!(rows.len(), 3, "pending + completed + replayed");
    assert_eq!(rows[1].0, "mcp.write.completed");
    assert_eq!(rows[2].0, "mcp.write.completed");
}

#[tokio::test]
async fn rejected_retry_fails_and_records_no_effect() {
    let conn = common::open_test_db();
    let backend = CountingBackend::with_reminder("reminder-1");
    let state = common::make_state(conn, backend.clone());

    let pending = state
        .reminders_set_completed("reminder-1".to_string())
        .await
        .expect("pending");
    let approval_id = pending_json(&pending)["approval_id"]
        .as_str()
        .expect("approval id")
        .to_string();
    state
        .decide_approval(&approval_id, false)
        .expect("decide reject");

    let err = state
        .reminders_set_completed("reminder-1".to_string())
        .await
        .expect_err("rejected retry must fail");
    assert!(err.contains("approval_rejected"), "{err}");
    assert_eq!(backend.sets(), 0, "rejection executes nothing");
    {
        let conn = state.db.lock().expect("db lock");
        assert!(
            common::list_effects(&conn).is_empty(),
            "no Effect row on the reject path"
        );
    }

    // A further call still fails: the rejection is terminal
    // for this digest.
    let err = state
        .reminders_set_completed("reminder-1".to_string())
        .await
        .expect_err("rejection is terminal");
    assert!(err.contains("approval_rejected"), "{err}");
    assert_eq!(backend.sets(), 0);
    let conn = state.db.lock().expect("db lock");
    assert!(common::list_effects(&conn).is_empty());
    let rows = common::audit_rows(&conn, "mcp.write");
    assert_eq!(rows.len(), 3, "pending + rejected + rejected");
    assert!(rows.iter().all(|row| row.0 == "mcp.write.pending" || row.0 == "mcp.write.failed"));
}

#[tokio::test]
async fn unknown_reminder_fails_terminally_and_replays_failure() {
    let conn = common::open_test_db();
    let backend = Arc::new(CountingBackend::new());
    let state = common::make_state(conn, backend.clone());

    let pending = state
        .reminders_set_completed("reminder-404".to_string())
        .await
        .expect("pending");
    let approval_id = pending_json(&pending)["approval_id"]
        .as_str()
        .expect("approval id")
        .to_string();
    state
        .decide_approval(&approval_id, true)
        .expect("decide approve");

    let err = state
        .reminders_set_completed("reminder-404".to_string())
        .await
        .expect_err("unknown reminder must fail dispatch");
    assert!(err.contains("reminder set failed: not_found"), "{err}");
    assert_eq!(backend.sets(), 1);

    {
        let conn = state.db.lock().expect("db lock");
        let effects = common::list_effects(&conn);
        assert_eq!(effects.len(), 1);
        assert_eq!(effects[0].status, "failed");
    }

    // Retry replays the failure: no second dispatch, no second row.
    let err = state
        .reminders_set_completed("reminder-404".to_string())
        .await
        .expect_err("failed replay must fail");
    assert!(err.contains("reminder set failed"), "{err}");
    assert_eq!(backend.sets(), 1);
    let conn = state.db.lock().expect("db lock");
    assert_eq!(common::list_effects(&conn).len(), 1);
}

#[tokio::test]
async fn digest_binds_approval_to_one_reminder() {
    let conn = common::open_test_db();
    let backend = CountingBackend::with_reminder("reminder-1");
    backend.inner.add_reminder(Reminder {
        id: "reminder-2".to_string(),
        title: "test reminder reminder-2".to_string(),
        completed: false,
    });
    let state = common::make_state(conn, backend.clone());

    // Approve reminder-1, then call for reminder-2: a
    // different digest means a different (pending) approval,
    // and the reminder-1 approval cannot authorize it.
    let first = state
        .reminders_set_completed("reminder-1".to_string())
        .await
        .expect("pending 1");
    let approval_1 = pending_json(&first)["approval_id"]
        .as_str()
        .expect("approval id")
        .to_string();
    state
        .decide_approval(&approval_1, true)
        .expect("decide approve 1");
    let second = state
        .reminders_set_completed("reminder-2".to_string())
        .await
        .expect("pending 2");
    let approval_2 = pending_json(&second)["approval_id"]
        .as_str()
        .expect("approval id")
        .to_string();
    assert_ne!(approval_1, approval_2);
    assert_eq!(backend.sets(), 0, "no dispatch without its own approval");

    let conn = state.db.lock().expect("db lock");
    let approvals = common::list_approvals(&conn);
    assert_eq!(approvals.len(), 2);
    assert_ne!(
        approvals[0].operation_digest, approvals[1].operation_digest,
        "different reminders hash differently"
    );
    assert!(common::list_effects(&conn).is_empty());
}

#[test]
fn tool_params_shape() {
    // The rmcp tool takes the same `id` the gate takes; the
    // params struct is the contract the input schema is built
    // from (a missing id must fail deserialization upstream).
    let params: RemindersSetCompletedParams =
        serde_json::from_str(r#"{"id":"reminder-1"}"#).expect("params");
    assert_eq!(params.id, "reminder-1");
}

struct CountingCalendarBackend {
    creates: AtomicUsize,
}

impl CountingCalendarBackend {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            creates: AtomicUsize::new(0),
        })
    }

    fn creates(&self) -> usize {
        self.creates.load(Ordering::SeqCst)
    }
}

impl bu2_connectors::calendar_backend::CalendarBackend for CountingCalendarBackend {
    fn list_events(
        &self,
    ) -> Result<
        Vec<bu2_connectors::calendar_backend::CalendarEvent>,
        bu2_connectors::calendar_backend::CalendarError,
    > {
        Ok(vec![])
    }

    fn get_event(
        &self,
        _event_id: &str,
    ) -> Result<
        Option<bu2_connectors::calendar_backend::CalendarEvent>,
        bu2_connectors::calendar_backend::CalendarError,
    > {
        Ok(None)
    }

    fn calendar_exists(
        &self,
        calendar_id: &str,
    ) -> Result<bool, bu2_connectors::calendar_backend::CalendarError> {
        Ok(calendar_id == "cal-work")
    }

    fn default_calendar_id(
        &self,
    ) -> Result<String, bu2_connectors::calendar_backend::CalendarError> {
        Ok("cal-work".to_string())
    }

    fn create_event(
        &self,
        calendar_id: &str,
        title: &str,
        start_ms: i64,
        end_ms: i64,
        all_day: bool,
        location: Option<&str>,
        notes: Option<&str>,
    ) -> Result<
        bu2_connectors::calendar_backend::CreatedCalendarEvent,
        bu2_connectors::calendar_backend::CalendarError,
    > {
        let n = self.creates.fetch_add(1, Ordering::SeqCst) + 1;
        Ok(bu2_connectors::calendar_backend::CreatedCalendarEvent {
            event_id: format!("evt-created-{n}"),
            title: title.to_string(),
            start_ms,
            end_ms,
            all_day,
            calendar_id: Some(calendar_id.to_string()),
            location: location.map(str::to_string),
            notes: notes.map(str::to_string),
        })
    }
}

#[tokio::test]
async fn reminders_create_approval_replay_and_audit_redaction() {
    let conn = common::open_test_db();
    let backend = Arc::new(FakeReminderBackend::new());
    let state = common::make_state(conn, backend.clone());

    let p = state
        .reminders_create(bu2_mcp::RemindersCreateParams {
            title: "secret-reminder-title-xyz".to_string(),
            notes: Some("secret-note-body".to_string()),
        })
        .await
        .expect("pending");
    let approval_id = pending_json(&p)["approval_id"].as_str().unwrap().to_string();
    assert!(backend.list().unwrap().is_empty(), "nothing created while pending");
    {
        let conn = state.db.lock().unwrap();
        assert!(common::list_effects(&conn).is_empty());
    }

    state.decide_approval(&approval_id, true).expect("approve");
    let done = state
        .reminders_create(bu2_mcp::RemindersCreateParams {
            title: "secret-reminder-title-xyz".to_string(),
            notes: Some("secret-note-body".to_string()),
        })
        .await
        .expect("create");
    let done = pending_json(&done);
    assert_eq!(done["status"], "completed");
    assert_eq!(done["replayed"], false);
    let rid = done["reminder_id"].as_str().unwrap().to_string();
    assert_eq!(backend.list().unwrap().len(), 1);

    let replay = state
        .reminders_create(bu2_mcp::RemindersCreateParams {
            title: "secret-reminder-title-xyz".to_string(),
            notes: Some("secret-note-body".to_string()),
        })
        .await
        .expect("replay");
    let replay = pending_json(&replay);
    assert_eq!(replay["replayed"], true);
    assert_eq!(replay["reminder_id"], rid);
    assert_eq!(backend.list().unwrap().len(), 1);

    let conn = state.db.lock().unwrap();
    for (_, payload) in common::audit_rows(&conn, "mcp.write") {
        assert!(!payload.contains("secret-reminder-title-xyz"));
        assert!(!payload.contains("secret-note-body"));
    }
    assert!(bu2_storage_graph::sqlite_store::fold_matches_tables(&conn).unwrap());
}

#[tokio::test]
async fn calendar_create_approval_replay_and_fact_row() {
    let conn = common::open_test_db();
    let cal_backend = CountingCalendarBackend::new();
    let state = Arc::new(
        bu2_mcp::McpState::new(conn, None, common::fake_backend(), "test-mcp".to_string())
            .with_calendar_backend(cal_backend.clone()),
    );
    let params = || bu2_mcp::CalendarCreateParams {
        title: "secret-meeting-title-99".to_string(),
        start_ms: 1_798_000_000_000,
        end_ms: 1_798_003_600_000,
        all_day: Some(false),
        calendar_id: None,
        location: Some("Room 42".to_string()),
        notes: Some("secret-agenda".to_string()),
    };

    let p = state.calendar_create(params()).await.expect("pending");
    let approval_id = pending_json(&p)["approval_id"].as_str().unwrap().to_string();
    assert_eq!(cal_backend.creates(), 0);
    state.decide_approval(&approval_id, true).expect("approve");

    let done = pending_json(&state.calendar_create(params()).await.expect("dispatch"));
    assert_eq!(done["status"], "completed");
    assert_eq!(done["replayed"], false);
    assert_eq!(done["event_id"], "evt-created-1");
    assert_eq!(done["calendar_id"], "cal-work");
    assert_eq!(cal_backend.creates(), 1);

    let replay = pending_json(&state.calendar_create(params()).await.expect("replay"));
    assert_eq!(replay["replayed"], true);
    assert_eq!(replay["event_id"], "evt-created-1");
    assert_eq!(cal_backend.creates(), 1);

    let conn = state.db.lock().unwrap();
    for (_, payload) in common::audit_rows(&conn, "mcp.write") {
        assert!(!payload.contains("secret-meeting-title-99"));
        assert!(!payload.contains("secret-agenda"));
    }
    assert!(bu2_storage_graph::sqlite_store::fold_matches_tables(&conn).unwrap());
}

#[test]
fn memory_save_and_deactivate_approval_replay_and_fold() {
    let conn = common::open_test_db();
    let state = common::make_state(conn, common::fake_backend());

    let p = state
        .memory_save(bu2_mcp::MemorySaveParams {
            content: "prefer concise replies 12345".to_string(),
            layer: Some("user".to_string()),
        })
        .expect("save pending");
    let appr = pending_json(&p)["approval_id"].as_str().unwrap().to_string();
    state.decide_approval(&appr, true).expect("approve save");
    let saved = pending_json(
        &state
            .memory_save(bu2_mcp::MemorySaveParams {
                content: "prefer concise replies 12345".to_string(),
                layer: Some("user".to_string()),
            })
            .expect("save dispatch"),
    );
    assert_eq!(saved["status"], "completed");
    assert_eq!(saved["replayed"], false);
    let mem_id = saved["memory_id"].as_str().unwrap().to_string();
    assert!(mem_id.starts_with("memory-mcp-"));

    let saved_replay = pending_json(
        &state
            .memory_save(bu2_mcp::MemorySaveParams {
                content: "prefer concise replies 12345".to_string(),
                layer: Some("user".to_string()),
            })
            .expect("save replay"),
    );
    assert_eq!(saved_replay["replayed"], true);
    assert_eq!(saved_replay["memory_id"], mem_id);

    // Deactivate (tombstone) the saved memory.
    let dp = state
        .memory_deactivate(bu2_mcp::MemoryDeactivateParams {
            memory_id: mem_id.clone(),
        })
        .expect("deactivate pending");
    let dappr = pending_json(&dp)["approval_id"].as_str().unwrap().to_string();
    state.decide_approval(&dappr, true).expect("approve deactivate");
    let done = pending_json(
        &state
            .memory_deactivate(bu2_mcp::MemoryDeactivateParams {
                memory_id: mem_id.clone(),
            })
            .expect("deactivate dispatch"),
    );
    assert_eq!(done["deleted"], true);
    assert_eq!(done["replayed"], false);

    let replay = pending_json(
        &state
            .memory_deactivate(bu2_mcp::MemoryDeactivateParams {
                memory_id: mem_id.clone(),
            })
            .expect("deactivate replay"),
    );
    assert_eq!(replay["replayed"], true);

    let conn = state.db.lock().unwrap();
    let row = bu2_storage_graph::memory_store::get_memory(&conn, &mem_id)
        .unwrap()
        .expect("tombstoned row kept");
    assert!(row.deleted);
    for (_, payload) in common::audit_rows(&conn, "mcp.write") {
        assert!(!payload.contains("prefer concise replies 12345"));
    }
    assert!(bu2_storage_graph::sqlite_store::fold_matches_tables(&conn).unwrap());
}

#[test]
fn commitments_confirm_approval_replay_reject_and_fold() {
    let conn = common::open_test_db();
    conn.execute(
        "INSERT INTO bitemporal_edges
         (edge_id, edge_type, subject_kind, subject_id, object_kind, object_id, due_ms, end_ms,
          status, valid_at, invalid_at, created_at, expired_at, source_type, source_id, body_hash,
          chunk_id, snippet, rule_id, rule_version, effect_id, updated_at, sync_seq, privacy_scope, origin_device_id)
         VALUES
         ('edge-1', 'promised_to_send', 'entity', 'ent-1', 'entity', 'ent-2', 1798000000000, NULL,
          'candidate', 1797000000000, NULL, 1797000000000, NULL, 'mail', 'm1', 'hash1',
          NULL, 'secret-promise-snippet', 'r1', '1', '', 1797000000000, 0, 'local', 'test-mcp'),
         ('edge-2', 'promised_to_send', 'entity', 'ent-1', 'entity', 'ent-2', 1798000000000, NULL,
          'candidate', 1797000000000, NULL, 1797000000000, NULL, 'mail', 'm2', 'hash2',
          NULL, 'secret-promise-2', 'r1', '1', '', 1797000000000, 0, 'local', 'test-mcp')",
        [],
    )
    .expect("seed edges");
    let state = common::make_state(conn, common::fake_backend());

    let p = state
        .commitments_confirm(bu2_mcp::CommitmentsConfirmParams {
            edge_id: "edge-1".to_string(),
        })
        .expect("pending");
    let appr = pending_json(&p)["approval_id"].as_str().unwrap().to_string();
    state.decide_approval(&appr, true).expect("approve");
    let done = pending_json(
        &state
            .commitments_confirm(bu2_mcp::CommitmentsConfirmParams {
                edge_id: "edge-1".to_string(),
            })
            .expect("confirm"),
    );
    assert_eq!(done["status"], "completed");
    assert_eq!(done["replayed"], false);
    assert_eq!(done["edge_id"], "edge-1");

    let replay = pending_json(
        &state
            .commitments_confirm(bu2_mcp::CommitmentsConfirmParams {
                edge_id: "edge-1".to_string(),
            })
            .expect("replay"),
    );
    assert_eq!(replay["replayed"], true);

    // Reject path keeps edge-2 as candidate.
    let p2 = state
        .commitments_confirm(bu2_mcp::CommitmentsConfirmParams {
            edge_id: "edge-2".to_string(),
        })
        .expect("pending 2");
    let appr2 = pending_json(&p2)["approval_id"].as_str().unwrap().to_string();
    state.decide_approval(&appr2, false).expect("reject");
    let err = state
        .commitments_confirm(bu2_mcp::CommitmentsConfirmParams {
            edge_id: "edge-2".to_string(),
        })
        .expect_err("rejected");
    assert!(err.contains("approval_rejected"));

    let conn = state.db.lock().unwrap();
    let e1 = bu2_storage_graph::sqlite_store::get_edge_by_id(&conn, "edge-1").unwrap().unwrap();
    let e2 = bu2_storage_graph::sqlite_store::get_edge_by_id(&conn, "edge-2").unwrap().unwrap();
    assert_eq!(e1.status, "confirmed");
    assert!(!e1.effect_id.is_empty());
    assert_eq!(e2.status, "candidate");
    for (_, payload) in common::audit_rows(&conn, "mcp.write") {
        assert!(!payload.contains("secret-promise"));
    }
    assert!(bu2_storage_graph::sqlite_store::fold_matches_tables(&conn).unwrap());
}
