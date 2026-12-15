//! sqlite_store::events — split from sqlite_store.rs in R0
//! (zero behavior change; pure file move).

use super::*;

/// Event row (audit shape, not a domain record).
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct EventRow {
    pub id: i64,
    pub aggregate_kind: String,
    pub aggregate_id: String,
    pub seq: i64,
    pub event_type: String,
    pub payload_json: String,
    pub created_ms: i64,
    pub origin_device_id: String,
    pub schema_version: i64,
}

pub fn list_events(conn: &Connection) -> Result<Vec<EventRow>, String> {
    let mut stmt = conn
        .prepare("SELECT id, aggregate_kind, aggregate_id, seq, event_type, payload_json, created_ms, origin_device_id, schema_version FROM events ORDER BY id ASC")
        .map_err(err)?;
    let rows = stmt
        .query_map([], |row| {
            Ok(EventRow {
                id: row.get(0)?,
                aggregate_kind: row.get(1)?,
                aggregate_id: row.get(2)?,
                seq: row.get(3)?,
                event_type: row.get(4)?,
                payload_json: row.get(5)?,
                created_ms: row.get(6)?,
                origin_device_id: row.get(7)?,
                schema_version: row.get(8)?,
            })
        })
        .map_err(err)?
        .collect::<Result<Vec<_>, _>>()
        .map_err(err)?;
    Ok(rows)
}

/// Events for one aggregate, oldest first (the
/// `Source::events` read path).
pub fn list_events_for(
    conn: &Connection,
    aggregate_kind: &str,
    aggregate_id: &str,
) -> Result<Vec<EventRow>, String> {
    let mut stmt = conn
        .prepare("SELECT id, aggregate_kind, aggregate_id, seq, event_type, payload_json, created_ms, origin_device_id, schema_version FROM events WHERE aggregate_kind = ?1 AND aggregate_id = ?2 ORDER BY id ASC")
        .map_err(err)?;
    let rows = stmt
        .query_map(params![aggregate_kind, aggregate_id], |row| {
            Ok(EventRow {
                id: row.get(0)?,
                aggregate_kind: row.get(1)?,
                aggregate_id: row.get(2)?,
                seq: row.get(3)?,
                event_type: row.get(4)?,
                payload_json: row.get(5)?,
                created_ms: row.get(6)?,
                origin_device_id: row.get(7)?,
                schema_version: row.get(8)?,
            })
        })
        .map_err(err)?
        .collect::<Result<Vec<_>, _>>()
        .map_err(err)?;
    Ok(rows)
}

/// Projection equivalence for the migrated domains: folding the
/// event log (last payload per aggregate, in `seq` order) must
/// reproduce the state tables exactly. Inbox / Outbox events
/// are not part of this check (Inbox creation has no event by
/// design; Outbox rows are delivery state, not domain state).
/// D1-3 extends the fold to `policy_versions` and `mandates`
/// (their writers emit `policy_version.created` /
/// `mandate.created` / `mandate.superseded` with the post-state
/// row as payload). D1-4 extends it to `sources` the same
/// way — except the `cursor` field, which is a consumption
/// high-water mark, not registration state: it advances with
/// `file.changed` events (which carry their own old/new
/// cursor and are not source events), so the fold compares
/// source rows with `cursor` excluded on both sides. The
/// durable record of the cursor is the `files-watcher`
/// event_cursors row plus the `file.changed` events
/// themselves. `file.changed_overflow` (NS-4, Q-NS-13)
/// is the same kind of audit-only event, not a source
/// event: it carries the overflow count and its own
/// old/new cursor, and the `files-watcher` advance
/// covers its id too. `event_cursors` cannot be folded
/// the same way — a cursor event per advance would be self-referential
/// (each advance creates a higher-id event, so the cursor
/// could never catch up) — so the check for cursors is a
/// reference invariant instead: every cursor's `last_event_id`
/// is 0 or the id of an event that exists. D1-5 extends the
/// fold to `memory` the same way (one map keyed by
/// `memory_id` across both memory tables — ids are a
/// global sequence, so the key stays unique).
pub fn fold_matches_tables(conn: &Connection) -> Result<bool, String> {
    let events = list_events(conn)?;
    let mut folded_executions: std::collections::HashMap<String, serde_json::Value> =
        std::collections::HashMap::new();
    let mut folded_effects: std::collections::HashMap<String, serde_json::Value> =
        std::collections::HashMap::new();
    let mut folded_approvals: std::collections::HashMap<String, serde_json::Value> =
        std::collections::HashMap::new();
    let mut folded_policy_versions: std::collections::HashMap<String, serde_json::Value> =
        std::collections::HashMap::new();
    let mut folded_mandates: std::collections::HashMap<String, serde_json::Value> =
        std::collections::HashMap::new();
    let mut folded_sources: std::collections::HashMap<String, serde_json::Value> =
        std::collections::HashMap::new();
    let mut folded_memories: std::collections::HashMap<String, serde_json::Value> =
        std::collections::HashMap::new();
    for event in &events {
        let payload: serde_json::Value =
            serde_json::from_str(&event.payload_json).map_err(|e| format!("sqlite: bad event payload: {e}"))?;
        match event.aggregate_kind.as_str() {
            "execution" => {
                folded_executions.insert(event.aggregate_id.clone(), payload);
            }
            "effect" => {
                folded_effects.insert(event.aggregate_id.clone(), payload);
            }
            "approval" => {
                folded_approvals.insert(event.aggregate_id.clone(), payload);
            }
            "policy_version" => {
                folded_policy_versions.insert(event.aggregate_id.clone(), payload);
            }
            "mandate" => {
                folded_mandates.insert(event.aggregate_id.clone(), payload);
            }
            "source" => {
                folded_sources.insert(event.aggregate_id.clone(), payload);
            }
            "memory" => {
                folded_memories.insert(event.aggregate_id.clone(), payload);
            }
            _ => {}
        }
    }
    let table_value = |json: &str| -> Result<serde_json::Value, String> {
        serde_json::from_str(json).map_err(|e| format!("sqlite: bad table encoding: {e}"))
    };
    for row in list_executions(conn)? {
        let key = row.execution_id.clone();
        let expected = table_value(&serde_json::to_string(&row).map_err(|e| e.to_string())?)?;
        if folded_executions.get(&key) != Some(&expected) {
            return Ok(false);
        }
    }
    if folded_executions.len() != list_executions(conn)?.len() {
        return Ok(false);
    }
    for row in list_effects(conn)? {
        let key = row.effect_id.clone();
        let expected = table_value(&serde_json::to_string(&row).map_err(|e| e.to_string())?)?;
        if folded_effects.get(&key) != Some(&expected) {
            return Ok(false);
        }
    }
    if folded_effects.len() != list_effects(conn)?.len() {
        return Ok(false);
    }
    for row in list_approvals(conn)? {
        let key = row.tool_call_id.clone();
        let expected = table_value(&serde_json::to_string(&row).map_err(|e| e.to_string())?)?;
        if folded_approvals.get(&key) != Some(&expected) {
            return Ok(false);
        }
    }
    if folded_approvals.len() != list_approvals(conn)?.len() {
        return Ok(false);
    }
    for row in list_policy_versions(conn)? {
        let key = row.version_id.clone();
        let expected = table_value(&serde_json::to_string(&row).map_err(|e| e.to_string())?)?;
        if folded_policy_versions.get(&key) != Some(&expected) {
            return Ok(false);
        }
    }
    if folded_policy_versions.len() != list_policy_versions(conn)?.len() {
        return Ok(false);
    }
    for row in list_mandates(conn, None, None)? {
        let key = row.mandate_id.clone();
        let expected = table_value(&serde_json::to_string(&row).map_err(|e| e.to_string())?)?;
        if folded_mandates.get(&key) != Some(&expected) {
            return Ok(false);
        }
    }
    if folded_mandates.len() != list_mandates(conn, None, None)?.len() {
        return Ok(false);
    }
    for row in list_sources(conn)? {
        let key = row.source_id.clone();
        let mut expected = table_value(&serde_json::to_string(&row).map_err(|e| e.to_string())?)?;
        // D1-4: the `cursor` is a consumption high-water
        // mark, not registration state — compare with it
        // excluded on both sides (see the fold doc comment).
        if let Some(obj) = expected.as_object_mut() {
            obj.remove("cursor");
        }
        let mut folded = folded_sources.get(&key).cloned().unwrap_or(serde_json::Value::Null);
        if let Some(obj) = folded.as_object_mut() {
            obj.remove("cursor");
        }
        if folded != expected {
            return Ok(false);
        }
    }
    if folded_sources.len() != list_sources(conn)?.len() {
        return Ok(false);
    }
    // D1-5: one map across both memory tables (ids are a
    // global sequence). Tombstoned rows are included —
    // their `memory.deleted` event carries the post-state
    // row, so the last event still equals the table row.
    let project_memories = crate::memory_store::list_project_memories_all(conn)?;
    let user_memories = crate::memory_store::list_user_memories_all(conn)?;
    for row in project_memories.iter().chain(user_memories.iter()) {
        let key = row.memory_id.clone();
        let expected = table_value(&serde_json::to_string(&row).map_err(|e| e.to_string())?)?;
        if folded_memories.get(&key) != Some(&expected) {
            return Ok(false);
        }
    }
    if folded_memories.len() != project_memories.len() + user_memories.len() {
        return Ok(false);
    }
    let event_ids: std::collections::HashSet<i64> = events.iter().map(|e| e.id).collect();
    for cursor in list_event_cursors(conn)? {
        if cursor.last_event_id != 0 && !event_ids.contains(&cursor.last_event_id) {
            return Ok(false);
        }
    }
    Ok(true)
}

// --- D3 import ---

/// Folded (last-line-wins) JSONL rows for one domain, in file
/// order of their last occurrence.
pub fn fold_executions(records: &[ExecutionFileRecord]) -> Vec<ExecutionFileRecord> {
    let mut map: std::collections::HashMap<String, ExecutionFileRecord> =
        std::collections::HashMap::new();
    for record in records {
        map.insert(record.execution_id.clone(), record.clone());
    }
    let mut rows: Vec<ExecutionFileRecord> = map.into_values().collect();
    rows.sort_by_key(|r| id_suffix(&r.execution_id));
    rows
}

pub fn fold_effects(records: &[EffectFileRecord]) -> Vec<EffectFileRecord> {
    let mut map: std::collections::HashMap<String, EffectFileRecord> =
        std::collections::HashMap::new();
    for record in records {
        map.insert(record.effect_id.clone(), record.clone());
    }
    let mut rows: Vec<EffectFileRecord> = map.into_values().collect();
    rows.sort_by_key(|r| id_suffix(&r.effect_id));
    rows
}

pub fn fold_approvals(records: &[ApprovalFileRecord]) -> Vec<ApprovalFileRecord> {
    let mut map: std::collections::HashMap<String, ApprovalFileRecord> =
        std::collections::HashMap::new();
    for record in records {
        map.insert(record.tool_call_id.clone(), record.clone());
    }
    let mut rows: Vec<ApprovalFileRecord> = map.into_values().collect();
    rows.sort_by_key(|r| id_suffix(&r.tool_call_id));
    rows
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ImportReport {
    pub executions: usize,
    pub effects: usize,
    pub approvals: usize,
    pub already_done: bool,
}

/// D3: import folded JSONL state in a single transaction.
/// Existing SQLite rows are never overwritten (shadow rows are
/// newer than the JSONL snapshot); only missing aggregates are
/// inserted, each with one synthetic `imported` event
/// (`origin = import`, payload = the imported row). Re-running
/// after `import_done = 1` is a no-op.
pub fn import_folded(
    conn: &mut Connection,
    executions: &[ExecutionFileRecord],
    effects: &[EffectFileRecord],
    approvals: &[ApprovalFileRecord],
    import_ms: u64,
) -> Result<ImportReport, String> {
    if import_done(conn)? {
        return Ok(ImportReport {
            executions: 0,
            effects: 0,
            approvals: 0,
            already_done: true,
        });
    }
    let import_ms = import_ms as i64;
    let tx = conn.transaction().map_err(err)?;
    let mut report = ImportReport {
        executions: 0,
        effects: 0,
        approvals: 0,
        already_done: false,
    };
    for record in executions {
        let seq = {
            let suffix = id_suffix(&record.execution_id);
            if suffix > 0 {
                suffix
            } else {
                next_seq_for(&tx, "executions", "execution_id")?
            }
        };
        let changed = tx
            .execute(
                "INSERT OR IGNORE INTO executions (seq, execution_id, task_id, loop_id, session_id, worker_session_id, workspace_snapshot_id, status, origin_device_id, schema_version, created_ms, updated_at_ms)
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, NULL, ?11)",
                params![
                    seq,
                    record.execution_id,
                    record.task_id,
                    record.loop_id,
                    record.session_id,
                    record.worker_session_id,
                    record.workspace_snapshot_id,
                    record.status,
                    record.origin_device_id,
                    record.schema_version as i64,
                    import_ms,
                ],
            )
            .map_err(err)?;
        if changed == 1 {
            let payload = serde_json::to_string(record).map_err(|e| e.to_string())?;
            append_event(
                &tx,
                "execution",
                &record.execution_id,
                "imported",
                &payload,
                "import",
                import_ms,
                record.schema_version as i64,
            )?;
            report.executions += 1;
        }
    }
    for record in effects {
        let seq = {
            let suffix = id_suffix(&record.effect_id);
            if suffix > 0 {
                suffix
            } else {
                next_seq_for(&tx, "effects", "effect_id")?
            }
        };
        let (recon_result, recon_detail, recon_checked) = match &record.reconciliation {
            Some(r) => (
                Some(r.result.clone()),
                r.detail.clone(),
                Some(r.checked_ms as i64),
            ),
            None => (None, None, None),
        };
        let changed = tx
            .execute(
                "INSERT OR IGNORE INTO effects (seq, effect_id, execution_id, capability, operation, scope, input_digest, approval_id, idempotency_key, status, reconciliation_result, reconciliation_detail, reconciliation_checked_ms, detail, origin_device_id, schema_version, created_ms, updated_at_ms)
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13, ?14, ?15, ?16, NULL, ?17)",
                params![
                    seq,
                    record.effect_id,
                    record.execution_id,
                    record.capability,
                    record.operation,
                    record.scope,
                    record.input_digest,
                    record.approval_id,
                    record.idempotency_key,
                    record.status,
                    recon_result,
                    recon_detail,
                    recon_checked,
                    record.detail,
                    record.origin_device_id,
                    record.schema_version as i64,
                    import_ms,
                ],
            )
            .map_err(err)?;
        if changed == 1 {
            let payload = serde_json::to_string(record).map_err(|e| e.to_string())?;
            append_event(
                &tx,
                "effect",
                &record.effect_id,
                "imported",
                &payload,
                "import",
                import_ms,
                record.schema_version as i64,
            )?;
            report.effects += 1;
        }
    }
    for record in approvals {
        let seq = {
            let suffix = id_suffix(&record.tool_call_id);
            if suffix > 0 {
                suffix
            } else {
                next_seq_for(&tx, "approvals", "approval_id")?
            }
        };
        let binding_json = match &record.binding {
            Some(b) => Some(serde_json::to_string(b).map_err(|e| e.to_string())?),
            None => None,
        };
        let changed = tx
            .execute(
                "INSERT OR IGNORE INTO approvals (seq, approval_id, tool, status, binding_json, consumed, operation_digest, action_binding, effect_binding, message, origin_device_id, schema_version, created_ms, updated_at_ms)
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, NULL, ?13)",
                params![
                    seq,
                    record.tool_call_id,
                    record.tool,
                    record.status,
                    binding_json,
                    if record.consumed { 1 } else { 0 },
                    record.operation_digest,
                    record.action_binding,
                    record.effect_binding,
                    record.message,
                    "unknown",
                    0i64,
                    import_ms,
                ],
            )
            .map_err(err)?;
        if changed == 1 {
            let payload = serde_json::to_string(record).map_err(|e| e.to_string())?;
            append_event(
                &tx,
                "approval",
                &record.tool_call_id,
                "imported",
                &payload,
                "import",
                import_ms,
                0,
            )?;
            report.approvals += 1;
        }
    }
    set_import_done(&tx)?;
    tx.commit().map_err(err)?;
    Ok(report)
}

// --- Audit export (D4: generated JSONL, best-effort) ---

fn export_lines(path: &Path, lines: &[String]) -> Result<(), String> {
    let parent = path.parent().unwrap_or(Path::new("."));
    if !parent.as_os_str().is_empty() {
        std::fs::create_dir_all(parent).map_err(|e| format!("sqlite: cannot create export dir: {e}"))?;
    }
    let tmp = path.with_extension("jsonl.tmp");
    let body = if lines.is_empty() {
        String::new()
    } else {
        format!("{}\n", lines.join("\n"))
    };
    std::fs::write(&tmp, body).map_err(|e| format!("sqlite: cannot write export temp: {e}"))?;
    std::fs::rename(&tmp, path).map_err(|e| format!("sqlite: cannot publish export: {e}"))?;
    Ok(())
}

pub fn export_executions(conn: &Connection, path: &Path) -> Result<(), String> {
    let lines: Vec<String> = list_executions(conn)?
        .iter()
        .map(|r| serde_json::to_string(r).map_err(|e| e.to_string()))
        .collect::<Result<Vec<_>, _>>()?;
    export_lines(path, &lines)
}

pub fn export_effects(conn: &Connection, path: &Path) -> Result<(), String> {
    let lines: Vec<String> = list_effects(conn)?
        .iter()
        .map(|r| serde_json::to_string(r).map_err(|e| e.to_string()))
        .collect::<Result<Vec<_>, _>>()?;
    export_lines(path, &lines)
}

/// E2-C §4.5: same shape as `export_effects` — one JSON line
/// per Evidence row, written by the Evidence write points.
/// The rows are serialized as stored; `observed_json` already
/// holds only hashes, lengths, kinds, and flags (never file
/// bytes, credential values, or session text).
pub fn export_evidence(conn: &Connection, path: &Path) -> Result<(), String> {
    let lines: Vec<String> = list_evidence(conn)?
        .iter()
        .map(|r| serde_json::to_string(r).map_err(|e| e.to_string()))
        .collect::<Result<Vec<_>, _>>()?;
    export_lines(path, &lines)
}

pub fn export_approvals(conn: &Connection, path: &Path) -> Result<(), String> {
    let lines: Vec<String> = list_approvals(conn)?
        .iter()
        .map(|r| serde_json::to_string(r).map_err(|e| e.to_string()))
        .collect::<Result<Vec<_>, _>>()?;
    export_lines(path, &lines)
}

