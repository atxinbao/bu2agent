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
