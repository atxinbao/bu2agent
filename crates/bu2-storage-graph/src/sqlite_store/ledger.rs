//! sqlite_store::ledger — split from sqlite_store.rs in R0
//! (zero behavior change; pure file move).

use super::*;

/// D1-6a (Q-D1-64, §11 red line 7): the privacy red
/// line, mechanized. `append_event` is the single choke
/// point for event-payload writes — every producer in
/// the crate funnels through it — and it calls this
/// helper before inserting.
///
/// Two shapes, by aggregate kind:
///
/// - Row-serialization kinds (`execution`, `effect`,
///   `approval`, `policy_version`, `mandate`, `source`,
///   `memory`, `outbox`, `inbox`, `assignment`): the
///   payload IS the post-state row, and
///   `fold_matches_tables` requires the last event
///   payload to equal the row serialization exactly.
///   These pass through byte-identical — redacting them
///   would break the fold. They are secret-free by
///   construction (no credential, body, or full-content
///   field lives in those rows; memory `content` is
///   user-saved text, not a secret).
///
/// - Every other kind (today `file` and `mail`): the
///   payload must be an object carrying only whitelisted
///   fields — ids, hashes, counts, kinds, flags,
///   timestamps, cursors. Anything else (body text,
///   subjects, senders, secrets, full content) is
///   dropped. A payload that is not a JSON object, or
///   that does not parse at all, fails closed to `"{}"`:
///   an unparseable string must never reach the log,
///   because it could carry anything.
///
/// The whitelist is deliberately narrow: a new event
/// type that needs a field not listed here must add it
/// here (and say why) instead of routing around the
/// helper. `file.changed` passes unchanged in practice
/// — its three fields are all on the list — and so does
/// `file.changed_overflow` (NS-4, same three-field
/// shape with `overflow_count` in place of
/// `path_hash`), and the tests lock both in, so the
/// choke point cannot silently mangle an existing
/// payload.
pub(crate) const ROW_SERIALIZATION_KINDS: &[&str] = &[
    "execution",
    "effect",
    "approval",
    "policy_version",
    "mandate",
    "source",
    "memory",
    "outbox",
    "inbox",
    "assignment",
];

/// Fields a non-row event payload may carry. Ids,
/// hashes, counts, kinds, flags, timestamps, cursors
/// only — never body text, subjects, senders, secrets,
/// or full content.
const REDACTED_PAYLOAD_FIELDS: &[&str] = &[
    "message_id",
    "source_id",
    "native_id",
    "thread_id",
    "contact_id",
    "display_name_hash",
    "organization_hash",
    "phone_count",
    "phone_hash",
    "email_count",
    "email_hash",
    "has_address",
    "has_birthday",
    "body_hash",
    "subject_len",
    "sender_hash",
    "date_ms",
    "created_ms",
    "updated_ms",
    "origin_device_id",
    "schema_version",
    "synced_count",
    "skipped_count",
    "total_count",
    "count",
    // NS-4 `file.changed_overflow` field (each added
    // with its reason, per this helper's own rule):
    // `overflow_count` — how many path events the
    // per-observation cap cut, a count only, like
    // `count`: the overflow is auditable for size
    // without naming any path.
    "overflow_count",
    "cursor",
    "old_cursor",
    "new_cursor",
    "path_hash",
    "execution_id",
    "status",
    "kind",
    "seq",
    // D1-6b-1 `mail.sent` fields (each added with its
    // reason, per this helper's own rule):
    // `sent_id` — the sent message's local id, like
    // `message_id` for synced mail.
    "sent_id",
    // `recipient_count` — how many recipients, a count
    // only, never the addresses themselves.
    "recipient_count",
    // `recipient_hash` — sha256 of the canonical
    // recipient list, like `sender_hash` for synced
    // mail: the set is auditable without naming anyone.
    "recipient_hash",
    // D1-6b-2 `calendar.created` fields (each added with
    // its reason, per this helper's own rule):
    // `event_id` — the created event's EventKit
    // identifier, like `message_id` for synced mail.
    "event_id",
    // `calendar_id` — which calendar the event landed
    // in, an id only, never a calendar name.
    "calendar_id",
    // `title_len` — the title's character count, like
    // `subject_len` for mail: the title is auditable
    // for size without naming the event.
    "title_len",
    // `start_ms` / `end_ms` — the event's epoch
    // milliseconds, timestamps only, like `date_ms`.
    "start_ms",
    "end_ms",
    // `all_day` — the all-day flag, like `status`: a
    // boolean about the event, never its content.
    "all_day",
    // D1-6b-4 `note.*` fields (each added with its
    // reason, per this helper's own rule):
    // `note_id` — the note's local id, like
    // `message_id` for synced mail.
    "note_id",
    // `folder_hash` — sha256 of the folder name, like
    // `sender_hash` for synced mail: the folder is
    // auditable without naming it.
    "folder_hash",
    // `name_len` — the title's character count, like
    // `subject_len` for mail: the title is auditable
    // for size without naming the note.
    "name_len",
    // MCL-1 `imessage.synced` fields (each added with
    // its reason, per this helper's own rule):
    // `service` — the chat account's service type
    // ("iMessage" / "SMS" / "RCS"), a kind only, never
    // a handle or a name.
    "service",
    // `is_group` — the group flag, a boolean about the
    // thread, like `all_day`: no content.
    "is_group",
    // `participant_count` — how many participants, a
    // count only, never the handles themselves.
    "participant_count",
    // `participant_hash` — sha256 of the canonical
    // JSON of the sorted per-handle sha256 hexes, like
    // `recipient_hash` for sent mail: the set is
    // auditable without naming anyone.
    "participant_hash",
    // MCL-3 `location.recorded` fields (each added with
    // its reason, per this helper's own rule):
    // `sample_id` — the recorded sample's local id, like
    // `message_id` for synced mail.
    "sample_id",
    // `grid_hash` — sha256 of the 1 km grid cell center,
    // like `participant_hash`: the blurred position is
    // auditable without naming the fix.
    "grid_hash",
    // `locality_hash` — sha256 of the 1 km grid cell
    // index, a place key, never a coordinate.
    "locality_hash",
    // `accuracy_meters` — the fix's horizontal accuracy
    // in meters, a measurement only, never a position.
    "accuracy_meters",
    // `recorded_ms` — the record time, a timestamp only,
    // like `date_ms`.
    "recorded_ms",
    // MCL-5 `contact.created` / `contact.updated` /
    // `contact.deleted` field (added with its reason,
    // per this helper's own rule):
    // `content_hash` — sha256 of the canonical JSON of
    // the written display name / organization / job
    // title / phones / emails, like `body_hash` for sent
    // mail: the written version is auditable without
    // naming anyone.
    "content_hash",
    // ORC-1 `plan.created` / `plan.superseded` fields
    // (each added with its reason, per this helper's
    // own rule):
    // `plan_id` — the plan's local id, like
    // `message_id` for synced mail.
    "plan_id",
    // `task_id` — which task the plan belongs to, an
    // id only, never the task's content.
    "task_id",
    // `version` — the plan version number, like
    // `schema_version`: a number about the record,
    // never its content.
    "version",
    // `step_count` — how many blueprint steps, a count
    // only, like `recipient_count`: the blueprint is
    // auditable for size without naming any step.
    "step_count",
    // `digest` — sha256 of the canonical plan JSON,
    // like `body_hash` for sent mail: the planned
    // version is auditable without naming any step.
    "digest",
    // AO-1 `agent_event.created` / `agent_event.failed`
    // fields (each added with its reason, per this
    // helper's own rule):
    // `source_kind` — which internal source produced
    // the event ("file.changed" / "timers" / ...), a
    // kind only, never content.
    "source_kind",
    // `source_event_id` — the source's own event id,
    // an id only, like `message_id` for synced mail.
    "source_event_id",
    // B2-2 `owner_challenge.created` /
    // `owner_challenge.verified` fields (each added with
    // its reason, per this helper's own rule):
    // `challenge_id` — the challenge's local id, like
    // `message_id` for synced mail.
    "challenge_id",
    // `candidate_id` — the candidate's product-side
    // alias (`owner-` + 12 hex), an id only, never the
    // address it aliases.
    "candidate_id",
    // `address_hash` — sha256 of the candidate address,
    // like `sender_hash` for synced mail: the address
    // is auditable without naming it.
    "address_hash",
    // B2-3 `mailbox.created` fields (each added with
    // its reason, per this helper's own rule):
    // `mailbox_id` — the folder's local id (`mbox-N`),
    // like `message_id` for synced mail.
    "mailbox_id",
    // `name_hash` — sha256 of the folder name, like
    // `subject_hash` for sent mail: the folder is
    // auditable without naming it.
    "name_hash",
    // `parent_mailbox_id` — the parent folder's local
    // id (`mbox-N`) when nested, an id only, never the
    // parent's name.
    "parent_mailbox_id",
    // R5 `mcp.read` / `mcp.write` fields (each added with
    // its reason, per this helper's own rule):
    // `tool` — the MCP tool name ("search" /
    // "entity_search" / ...), a kind only, never content.
    "tool",
    // `query_hash` — sha256 of the search/entity query
    // text, like `body_hash` for sent mail: the query is
    // auditable without naming what was asked.
    "query_hash",
    // `result_ids` — the returned chunk / entity / memory
    // ids, ids only, never titles, snippets or content.
    "result_ids",
    // `entity_id` — the entity's local id (`ent-N`), like
    // `message_id` for synced mail.
    "entity_id",
    // `identifier_count` — how many identifiers the entity
    // carries, a count only, never the identifier values.
    "identifier_count",
    // `link_count` — how many source links the entity
    // carries, a count only.
    "link_count",
    // `edge_count` — how many currently valid edges the
    // entity carries, a count only.
    "edge_count",
    // `layer` — the memory layer ("project" / "user" /
    // "all"), a kind only, never content.
    "layer",
    // `memory_id` — the memory row's local id
    // (`memory-N`), like `message_id` for synced mail.
    "memory_id",
    // `truncated` — whether the read was truncated, a
    // boolean flag like `all_day`: no content.
    "truncated",
    // `char_count` — the full text's character count, like
    // `subject_len` for mail: the text is auditable for
    // size without naming it.
    "char_count",
    // `reminder_id` — the reminder's id, like `message_id`
    // for synced mail.
    "reminder_id",
    // `edge_id` — bitemporal edge local id (`edge-N`), an id
    // only, never snippet text.
    "edge_id",
    // `approval_id` — the approval's local id
    // (`approval-N` / `approval-mcp-N`), like `message_id`.
    "approval_id",
    // `effect_id` — the Effect's local id (`effect-N` /
    // `effect-mcp-N`), like `message_id`.
    "effect_id",
    // `error` — a fixed error-code word
    // (`invalid_arguments` / `not_found` / `tool_failed` /
    // ...), a kind only: producers pass only the code
    // constants, never free text or content.
    "error",
];

pub(crate) fn redact_event_payload(kind: &str, payload_json: &str) -> String {
    if ROW_SERIALIZATION_KINDS.contains(&kind) {
        return payload_json.to_string();
    }
    let Ok(value) = serde_json::from_str::<serde_json::Value>(payload_json) else {
        return "{}".to_string();
    };
    let Some(obj) = value.as_object() else {
        return "{}".to_string();
    };
    let mut kept = serde_json::Map::new();
    for (key, val) in obj {
        if REDACTED_PAYLOAD_FIELDS.contains(&key.as_str()) {
            kept.insert(key.clone(), val.clone());
        }
    }
    canonical_json(&serde_json::Value::Object(kept))
}

// Eight arguments because an event row has eight meaningful
// fields; grouping them into a struct would only move the
// field list, not shrink it, and every producer site already
// passes them in this order.
#[allow(clippy::too_many_arguments)]
pub fn append_event(
    tx: &rusqlite::Transaction<'_>,
    kind: &str,
    aggregate_id: &str,
    event_type: &str,
    payload_json: &str,
    origin_device_id: &str,
    created_ms: i64,
    schema_version: i64,
) -> Result<i64, String> {
    // D1-6a red line 7: every payload passes the redact
    // choke point before it reaches the log. Row
    // serializations pass through byte-identical (the
    // fold depends on it); anything else is whitelisted
    // down to ids/hashes/counts.
    let payload_json = redact_event_payload(kind, payload_json);
    let seq: i64 = tx
        .query_row(
            "SELECT MAX(seq) FROM events WHERE aggregate_kind = ?1 AND aggregate_id = ?2",
            params![kind, aggregate_id],
            |row| row.get::<_, Option<i64>>(0),
        )
        .map_err(err)?
        .unwrap_or(0)
        + 1;
    tx.execute(
        "INSERT INTO events (aggregate_kind, aggregate_id, seq, event_type, payload_json, created_ms, origin_device_id, schema_version)
         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8)",
        params![kind, aggregate_id, seq, event_type, payload_json, created_ms, origin_device_id, schema_version],
    )
    .map_err(err)?;
    Ok(tx.last_insert_rowid())
}

pub(crate) fn insert_inbox(
    tx: &rusqlite::Transaction<'_>,
    kind: &str,
    execution_id: Option<&str>,
    effect_id: Option<&str>,
    approval_id: Option<&str>,
    source_event_id: &str,
    created_ms: i64,
) -> Result<(), String> {
    let seq = next_seq_for(tx, "inbox", "inbox_id")?;
    // Dedup: one row per triggering event, enforced by the
    // UNIQUE(source_event_id) constraint; INSERT OR IGNORE
    // keeps a re-delivered trigger from duplicating a row.
    tx.execute(
        "INSERT OR IGNORE INTO inbox (seq, inbox_id, kind, execution_id, effect_id, approval_id, source_event_id, created_ms, resolved_ms, resolved_reason)
         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, NULL, NULL)",
        params![seq, format!("inbox-{seq}"), kind, execution_id, effect_id, approval_id, source_event_id, created_ms],
    )
    .map_err(err)?;
    Ok(())
}

pub(crate) fn auto_close_inbox(
    tx: &rusqlite::Transaction<'_>,
    kind: &str,
    id_col: &str,
    id_value: &str,
    resolved_ms: i64,
) -> Result<(), String> {
    tx.execute(
        &format!(
            "UPDATE inbox SET resolved_ms = ?1, resolved_reason = 'auto'
             WHERE kind = ?2 AND {id_col} = ?3 AND resolved_ms IS NULL"
        ),
        params![resolved_ms, kind, id_value],
    )
    .map_err(err)?;
    Ok(())
}

pub(crate) fn upsert_execution_tx(
    tx: &rusqlite::Transaction<'_>,
    record: &ExecutionFileRecord,
    event_type: &str,
    suppress_inbox: bool,
    // ORC-3 (Q-R3-04): the failed step's Effect for the
    // review_required row the needs_review close opens.
    // None keeps the old behaviour (no effect named);
    // only the hand-back path passes one.
    inbox_effect_id: Option<&str>,
) -> Result<(), String> {
    let now = now_ms() as i64;
    let created_ms: Option<i64> = tx
        .query_row(
            "SELECT created_ms FROM executions WHERE execution_id = ?1",
            params![record.execution_id],
            |row| row.get(0),
        )
        .optional()
        .map_err(err)?
        .flatten();
    let created_ms = created_ms.unwrap_or(now);
    let seq = {
        let suffix = id_suffix(&record.execution_id);
        if suffix > 0 {
            suffix
        } else {
            next_seq_for(tx, "executions", "execution_id")?
        }
    };
    tx.execute(
        "INSERT INTO executions (seq, execution_id, task_id, loop_id, session_id, worker_session_id, workspace_snapshot_id, status, origin_device_id, schema_version, created_ms, updated_at_ms, goal_id)
         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13)
         ON CONFLICT(execution_id) DO UPDATE SET
           seq = excluded.seq, task_id = excluded.task_id, loop_id = excluded.loop_id,
           session_id = excluded.session_id, worker_session_id = excluded.worker_session_id,
           workspace_snapshot_id = excluded.workspace_snapshot_id, status = excluded.status,
           origin_device_id = excluded.origin_device_id, schema_version = excluded.schema_version,
           created_ms = excluded.created_ms, updated_at_ms = excluded.updated_at_ms,
           goal_id = excluded.goal_id",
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
            created_ms,
            now,
            record.goal_id,
        ],
    )
    .map_err(err)?;
    let payload = serde_json::to_string(record).map_err(|e| format!("sqlite: cannot encode execution: {e}"))?;
    let event_id = append_event(
        tx,
        "execution",
        &record.execution_id,
        event_type,
        &payload,
        &record.origin_device_id,
        now,
        record.schema_version as i64,
    )?;
    let source = format!("event-{event_id}");
    // E2-A §2.3 + P3-C §5.4: a close suppressed by the caller
    // opens no Inbox row. Only the Worker driver suppresses,
    // for a test run: a test result is a result, not something
    // to review (P3-C locks "no Inbox row" for (test,run)
    // failures), while the Execution still closes to `failed`.
    // A suppressed close also skips the review auto-close:
    // it does nothing to the Inbox at all. Every other
    // failed/needs_review close opens its row; a failed
    // close also auto-closes the review row (R3-J20).
    match record.status.as_str() {
        "needs_review" if !suppress_inbox => insert_inbox(
            tx,
            "review_required",
            Some(&record.execution_id),
            inbox_effect_id,
            None,
            &source,
            now,
        )?,
        "failed" if !suppress_inbox => {
            insert_inbox(
                tx,
                "failed",
                Some(&record.execution_id),
                None,
                None,
                &source,
                now,
            )?;
            // R3-J20 (user decision 2026-11-24): a failed
            // close auto-closes this execution's open
            // review_required row — the hand-back is over
            // once the Execution is terminally failed, so
            // the review prompt must not outlive it. This
            // is the same auto-close the running/completed/
            // cancelled arm already does; `failed` was the
            // only leaving-needs_review edge that skipped
            // it. The failed row itself is never
            // auto-closed (ack-only, see ack_inbox).
            auto_close_inbox(tx, "review_required", "execution_id", &record.execution_id, now)?;
        }
        "needs_review" | "failed" => {}
        _ => {
            // A non-review status closes open review rows for
            // this execution; failed rows are never auto-closed
            // (they close only by user ack, see ack_inbox).
            auto_close_inbox(tx, "review_required", "execution_id", &record.execution_id, now)?;
        }
    }
    Ok(())
}

/// Upsert one Effect row inside the caller's
/// transaction, appending the `effect.transitioned`
/// event (and the `failed` / `unknown` Inbox rows
/// when the status asks for them). Public — not
/// just `pub(crate)` — because the gateway's R4
/// confirm flow commits the approval consume, the
/// Effect walk and the edge flip in ONE transaction
/// (see `routes_commitments.rs`): the `pub`
/// single-row wrappers below each open their own
/// transaction, which would split that commit. The
/// `pub` `supersede_approval_tx` next to it is the
/// precedent for a transaction-level helper being
/// public.
pub fn upsert_effect_tx(
    tx: &rusqlite::Transaction<'_>,
    record: &EffectFileRecord,
) -> Result<(), String> {
    let now = now_ms() as i64;
    let created_ms: Option<i64> = tx
        .query_row(
            "SELECT created_ms FROM effects WHERE effect_id = ?1",
            params![record.effect_id],
            |row| row.get(0),
        )
        .optional()
        .map_err(err)?
        .flatten();
    let created_ms = created_ms.unwrap_or(now);
    let seq = {
        let suffix = id_suffix(&record.effect_id);
        if suffix > 0 {
            suffix
        } else {
            next_seq_for(tx, "effects", "effect_id")?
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
    tx.execute(
        "INSERT INTO effects (seq, effect_id, execution_id, capability, operation, scope, input_digest, approval_id, idempotency_key, status, reconciliation_result, reconciliation_detail, reconciliation_checked_ms, detail, origin_device_id, schema_version, created_ms, updated_at_ms)
         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13, ?14, ?15, ?16, ?17, ?18)
         ON CONFLICT(effect_id) DO UPDATE SET
           seq = excluded.seq, execution_id = excluded.execution_id, capability = excluded.capability,
           operation = excluded.operation, scope = excluded.scope, input_digest = excluded.input_digest,
           approval_id = excluded.approval_id, idempotency_key = excluded.idempotency_key,
           status = excluded.status, reconciliation_result = excluded.reconciliation_result,
           reconciliation_detail = excluded.reconciliation_detail,
           reconciliation_checked_ms = excluded.reconciliation_checked_ms, detail = excluded.detail,
           origin_device_id = excluded.origin_device_id, schema_version = excluded.schema_version,
           created_ms = excluded.created_ms, updated_at_ms = excluded.updated_at_ms",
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
            created_ms,
            now,
        ],
    )
    .map_err(err)?;
    let payload = serde_json::to_string(record).map_err(|e| format!("sqlite: cannot encode effect: {e}"))?;
    let event_id = append_event(
        tx,
        "effect",
        &record.effect_id,
        "effect.transitioned",
        &payload,
        &record.origin_device_id,
        now,
        record.schema_version as i64,
    )?;
    let source = format!("event-{event_id}");
    match record.status.as_str() {
        // 测试失败是已知结果，不进 Inbox；其他失败仍保留待处理行。
        // D1-3 (Q-D1-34附带项): the same open-row guard as
        // the unknown branch — a second upsert of the same
        // still-failed row (e.g. a re-persist through
        // `persist_effect`) must not open a second `failed`
        // row for the same effect_id. The P3-C §5.4
        // exception is unchanged: (`test`, `run`) Effects
        // never open a `failed` Inbox row.
        "failed" if !(record.capability == "test" && record.operation == "run") => {
            let open: i64 = tx
                .query_row(
                    "SELECT COUNT(*) FROM inbox WHERE kind = 'failed' AND effect_id = ?1 AND resolved_ms IS NULL",
                    params![record.effect_id],
                    |row| row.get(0),
                )
                .map_err(err)?;
            if open == 0 {
                insert_inbox(
                    tx,
                    "failed",
                    record.execution_id.as_deref(),
                    Some(&record.effect_id),
                    None,
                    &source,
                    now,
                )?;
            }
        }
        // E2-A §2.6: the unknown branch used to insert
        // unconditionally, so a second upsert of the same
        // still-unknown row (e.g. a re-persist through
        // `persist_effect`) opened a second
        // `unknown_requires_reconciliation` row for the same
        // effect_id — the dedupe hole behind inbox-59/60/61
        // and inbox-64/65/66. Same open-row guard as the
        // approval branch below: insert only when no open row
        // for this effect_id exists. (The `failed` branch
        // above had the same unconditional shape; D1-3 now
        // guards it too — see the comment there.)
        "unknown" => {
            let open: i64 = tx
                .query_row(
                    "SELECT COUNT(*) FROM inbox WHERE kind = 'unknown_requires_reconciliation' AND effect_id = ?1 AND resolved_ms IS NULL",
                    params![record.effect_id],
                    |row| row.get(0),
                )
                .map_err(err)?;
            if open == 0 {
                insert_inbox(
                    tx,
                    "unknown_requires_reconciliation",
                    record.execution_id.as_deref(),
                    Some(&record.effect_id),
                    None,
                    &source,
                    now,
                )?;
            }
        }
        "reconciled" => {
            auto_close_inbox(
                tx,
                "unknown_requires_reconciliation",
                "effect_id",
                &record.effect_id,
                now,
            )?;
        }
        _ => {}
    }
    Ok(())
}

/// The previous approval row's lifecycle head, for event
/// inference + versioning in `upsert_approval_tx` (a named
/// struct instead of a 6-tuple: clippy `type_complexity`).
struct OldApprovalHead {
    status: String,
    consumed: bool,
    message: Option<String>,
    effect_binding: Option<String>,
    version: Option<i64>,
    supersedes_version: Option<i64>,
}

/// Upsert one approval row inside the caller's
/// transaction (same reason as `upsert_effect_tx`
/// above: the R4 confirm flow needs both writes in
/// its own transaction).
pub fn upsert_approval_tx(
    tx: &rusqlite::Transaction<'_>,
    record: &ApprovalFileRecord,
) -> Result<(), String> {
    let now = now_ms() as i64;
    // The event type is inferred from the previous SQLite row,
    // so the server does not need to thread a reason through
    // every persist call site: new row -> requested, consumed
    // flip -> consumed, message change -> edited, status change
    // -> decided, binding-only change -> bound.
    let old: Option<OldApprovalHead> = tx
        .query_row(
            "SELECT status, consumed, message, effect_binding, version, supersedes_version FROM approvals WHERE approval_id = ?1",
            params![record.tool_call_id],
            |row| {
                Ok(OldApprovalHead {
                    status: row.get::<_, String>(0)?,
                    consumed: row.get::<_, i64>(1)? != 0,
                    message: row.get::<_, Option<String>>(2)?,
                    effect_binding: row.get::<_, Option<String>>(3)?,
                    version: row.get::<_, Option<i64>>(4)?,
                    supersedes_version: row.get::<_, Option<i64>>(5)?,
                })
            },
        )
        .optional()
        .map_err(err)?;
    let old_created: Option<i64> = tx
        .query_row(
            "SELECT created_ms FROM approvals WHERE approval_id = ?1",
            params![record.tool_call_id],
            |row| row.get(0),
        )
        .optional()
        .map_err(err)?
        .flatten();
    let created_ms = old_created.unwrap_or(now);
    let event_type = match &old {
        None => "approval.requested",
        Some(head) => {
            if !head.consumed && record.consumed {
                "approval.consumed"
            } else if head.message.as_deref() != record.message.as_deref() {
                "approval.edited"
            } else if head.status != record.status {
                "approval.decided"
            } else if head.effect_binding.as_deref() != record.effect_binding.as_deref() {
                "approval.bound"
            } else {
                "approval.decided"
            }
        }
    };
    // D1-2 (Q-D1-24): versioning. A new row starts at 1.
    // A decided/edited write bumps the version by one and
    // records the superseded version; every other write
    // keeps both (a pre-D1-2 / JSONL-imported row with a
    // NULL version reads as 1). The version rides in the
    // event payload, so the supersede chain is readable
    // from the event log without a second table.
    let old_version = old.as_ref().and_then(|head| head.version);
    let old_supersedes = old.as_ref().and_then(|head| head.supersedes_version);
    let is_versioned_write = event_type == "approval.decided" || event_type == "approval.edited";
    let new_version: i64 = match &old {
        None => 1,
        Some(_) if is_versioned_write => old_version.unwrap_or(1) + 1,
        Some(_) => old_version.unwrap_or(1),
    };
    let new_supersedes: Option<i64> = if is_versioned_write && old.is_some() {
        Some(old_version.unwrap_or(1))
    } else {
        old_supersedes
    };
    let seq = {
        let suffix = id_suffix(&record.tool_call_id);
        if suffix > 0 {
            suffix
        } else {
            next_seq_for(tx, "approvals", "approval_id")?
        }
    };
    let binding_json = match &record.binding {
        Some(b) => Some(serde_json::to_string(b).map_err(|e| format!("sqlite: cannot encode binding: {e}"))?),
        None => None,
    };
    let command_json = match &record.command {
        Some(c) => Some(serde_json::to_string(c).map_err(|e| format!("sqlite: cannot encode command: {e}"))?),
        None => None,
    };
    tx.execute(
        "INSERT INTO approvals (seq, approval_id, tool, status, binding_json, consumed, operation_digest, action_binding, effect_binding, message, command_json, consumed_by_worker_session_id, origin_device_id, schema_version, created_ms, updated_at_ms, version, supersedes_version)
         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13, ?14, ?15, ?16, ?17, ?18)
         ON CONFLICT(approval_id) DO UPDATE SET
           seq = excluded.seq, tool = excluded.tool, status = excluded.status,
           binding_json = excluded.binding_json, consumed = excluded.consumed,
           operation_digest = excluded.operation_digest, action_binding = excluded.action_binding,
           effect_binding = excluded.effect_binding, message = excluded.message,
           command_json = excluded.command_json,
           consumed_by_worker_session_id = excluded.consumed_by_worker_session_id,
           origin_device_id = excluded.origin_device_id, schema_version = excluded.schema_version,
           created_ms = excluded.created_ms, updated_at_ms = excluded.updated_at_ms,
           version = excluded.version, supersedes_version = excluded.supersedes_version",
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
            command_json,
            record.consumed_by_worker_session_id,
            // Approvals predate the P0-A origin field in the
            // file record; new server rows carry "unknown" here
            // only when the caller did not stamp one. The file
            // record has no origin column, so "unknown" is the
            // honest value for rows imported through this path.
            "unknown",
            1i64,
            created_ms,
            now,
            new_version,
            new_supersedes,
        ],
    )
    .map_err(err)?;
    // The payload is the stored row: the record with the
    // computed version fields set, so the folded event log
    // reproduces the table exactly (see fold_matches_tables).
    let mut payload_record = record.clone();
    payload_record.version = Some(new_version as u64);
    payload_record.supersedes_version = new_supersedes.map(|v| v as u64);
    let payload = serde_json::to_string(&payload_record).map_err(|e| format!("sqlite: cannot encode approval: {e}"))?;
    let event_id = append_event(
        tx,
        "approval",
        &record.tool_call_id,
        event_type,
        &payload,
        "unknown",
        now,
        1,
    )?;
    let source = format!("event-{event_id}");
    // A pending, Effect-bound approval needs an approval_required
    // row. The binding often lands after the request (the
    // request handler plans the Effect, then binds it), so the
    // trigger is "pending + bound + no open row", not "new row":
    // a second bind write must not duplicate the row.
    if record.status == "pending" && record.effect_binding.is_some() {
        let open: i64 = tx
            .query_row(
                "SELECT COUNT(*) FROM inbox WHERE kind = 'approval_required' AND approval_id = ?1 AND resolved_ms IS NULL",
                params![record.tool_call_id],
                |row| row.get(0),
            )
            .map_err(err)?;
        if open == 0 {
            insert_inbox(
                tx,
                "approval_required",
                None,
                None,
                Some(&record.tool_call_id),
                &source,
                now,
            )?;
        }
    }
    if record.status != "pending" || record.consumed {
        auto_close_inbox(
            tx,
            "approval_required",
            "approval_id",
            &record.tool_call_id,
            now,
        )?;
    }
    Ok(())
}

/// ORC-3 (Q-R3-07): supersede one unconsumed approval
/// in the re-plan transaction — a no-decision version
/// write (`version` +1, `supersedes_version` = the
/// superseded version, status word unchanged) plus
/// one `approval.superseded` event. The payload is
/// the FULL updated row serialization, exactly like
/// every other approval event: `fold_matches_tables`
/// requires the last approval event per id to equal
/// the row, so a three-key payload would break the
/// fold (R3-J14). The approval row carries no body
/// text, so the full-row payload keeps the Q-R3-12
/// substance (no blueprint / model / file content in
/// events). A missing or already-consumed approval is
/// a no-op (Ok(false)), never an error: the re-plan
/// must not fail on an approval that is already
/// spent. An open `approval_required` row for the
/// approval is auto-closed — a superseded approval
/// can no longer be acted on (R3-J15).
pub fn supersede_approval_tx(
    tx: &rusqlite::Transaction<'_>,
    approval_id: &str,
) -> Result<bool, String> {
    let old: Option<ApprovalFileRecord> = tx
        .query_row(
            "SELECT seq, approval_id, tool, status, binding_json, consumed, operation_digest, action_binding, effect_binding, message, command_json, consumed_by_worker_session_id, version, supersedes_version FROM approvals WHERE approval_id = ?1",
            params![approval_id],
            approval_from_row,
        )
        .optional()
        .map_err(err)?;
    let Some(old) = old else {
        return Ok(false);
    };
    if old.consumed {
        return Ok(false);
    }
    let old_version = old.version.unwrap_or(1) as i64;
    let new_version = old_version + 1;
    let now = now_ms() as i64;
    tx.execute(
        "UPDATE approvals SET version = ?1, supersedes_version = ?2, updated_at_ms = ?3 WHERE approval_id = ?4",
        params![new_version, old_version, now, approval_id],
    )
    .map_err(err)?;
    let mut payload_record = old.clone();
    payload_record.version = Some(new_version as u64);
    payload_record.supersedes_version = Some(old_version as u64);
    let payload = serde_json::to_string(&payload_record)
        .map_err(|e| format!("sqlite: cannot encode approval: {e}"))?;
    append_event(
        tx,
        "approval",
        approval_id,
        "approval.superseded",
        &payload,
        "unknown",
        now,
        1,
    )?;
    auto_close_inbox(tx, "approval_required", "approval_id", approval_id, now)?;
    Ok(true)
}

/// One transaction: upsert one execution row + its event (+
/// derived Inbox rows). Callers hold the `Mutex<Connection>`.
pub fn upsert_execution(conn: &mut Connection, record: &ExecutionFileRecord) -> Result<(), String> {
    let tx = conn.transaction().map_err(err)?;
    upsert_execution_tx(&tx, record, "execution.created", false, None)?;
    tx.commit().map_err(err)?;
    Ok(())
}

pub fn upsert_effect(conn: &mut Connection, record: &EffectFileRecord) -> Result<(), String> {
    let tx = conn.transaction().map_err(err)?;
    upsert_effect_tx(&tx, record)?;
    tx.commit().map_err(err)?;
    Ok(())
}

pub fn upsert_approval(conn: &mut Connection, record: &ApprovalFileRecord) -> Result<(), String> {
    let tx = conn.transaction().map_err(err)?;
    upsert_approval_tx(&tx, record)?;
    tx.commit().map_err(err)?;
    Ok(())
}

// --- Reads (migrated domains) ---

pub fn list_executions(conn: &Connection) -> Result<Vec<ExecutionFileRecord>, String> {
    let mut stmt = conn
        .prepare("SELECT execution_id, task_id, loop_id, session_id, worker_session_id, workspace_snapshot_id, status, origin_device_id, schema_version, goal_id FROM executions ORDER BY seq ASC, execution_id ASC")
        .map_err(err)?;
    let rows = stmt
        .query_map([], |row| {
            Ok(ExecutionFileRecord {
                execution_id: row.get(0)?,
                task_id: row.get(1)?,
                loop_id: row.get(2)?,
                session_id: row.get(3)?,
                worker_session_id: row.get(4)?,
                workspace_snapshot_id: row.get(5)?,
                status: row.get(6)?,
                origin_device_id: row.get(7)?,
                schema_version: row.get::<_, i64>(8)? as u64,
                goal_id: row.get(9)?,
            })
        })
        .map_err(err)?
        .collect::<Result<Vec<_>, _>>()
        .map_err(err)?;
    Ok(rows)
}

pub fn list_effects(conn: &Connection) -> Result<Vec<EffectFileRecord>, String> {
    let mut stmt = conn
        .prepare("SELECT effect_id, execution_id, capability, operation, scope, input_digest, approval_id, idempotency_key, status, reconciliation_result, reconciliation_detail, reconciliation_checked_ms, detail, origin_device_id, schema_version FROM effects ORDER BY seq ASC, effect_id ASC")
        .map_err(err)?;
    let rows = stmt
        .query_map([], |row| {
            let (recon_result, recon_detail, recon_checked): (Option<String>, Option<String>, Option<i64>) =
                (row.get(9)?, row.get(10)?, row.get(11)?);
            let reconciliation = match (recon_result, recon_checked) {
                (Some(result), Some(checked_ms)) => Some(bu2_agent_runtime::effect_store::Reconciliation {
                    result,
                    checked_ms: checked_ms as u64,
                    detail: recon_detail,
                }),
                (Some(result), None) => Some(bu2_agent_runtime::effect_store::Reconciliation {
                    result,
                    checked_ms: 0,
                    detail: recon_detail,
                }),
                _ => None,
            };
            Ok(EffectFileRecord {
                effect_id: row.get(0)?,
                execution_id: row.get(1)?,
                capability: row.get(2)?,
                operation: row.get(3)?,
                scope: row.get(4)?,
                input_digest: row.get(5)?,
                approval_id: row.get(6)?,
                idempotency_key: row.get(7)?,
                status: row.get(8)?,
                reconciliation,
                detail: row.get(12)?,
                origin_device_id: row.get(13)?,
                schema_version: row.get::<_, i64>(14)? as u64,
            })
        })
        .map_err(err)?
        .collect::<Result<Vec<_>, _>>()
        .map_err(err)?;
    Ok(rows)
}

fn approval_from_row(row: &rusqlite::Row<'_>) -> rusqlite::Result<ApprovalFileRecord> {
    let binding_json: Option<String> = row.get(4)?;
    let binding = match binding_json {
        Some(json) => Some(serde_json::from_str(&json).map_err(|_| rusqlite::Error::InvalidQuery)?),
        None => None,
    };
    let command_json: Option<String> = row.get(10)?;
    let command = match command_json {
        Some(json) => Some(serde_json::from_str(&json).map_err(|_| rusqlite::Error::InvalidQuery)?),
        None => None,
    };
    Ok(ApprovalFileRecord {
        tool_call_id: row.get(1)?,
        tool: row.get(2)?,
        status: row.get(3)?,
        binding,
        consumed: row.get::<_, i64>(5)? != 0,
        operation_digest: row.get(6)?,
        action_binding: row.get(7)?,
        effect_binding: row.get(8)?,
        message: row.get(9)?,
        command,
        consumed_by_worker_session_id: row.get(11)?,
        version: row.get::<_, Option<i64>>(12)?.map(|v| v as u64),
        supersedes_version: row.get::<_, Option<i64>>(13)?.map(|v| v as u64),
    })
}

pub fn list_approvals(conn: &Connection) -> Result<Vec<ApprovalFileRecord>, String> {
    let mut stmt = conn
        .prepare("SELECT seq, approval_id, tool, status, binding_json, consumed, operation_digest, action_binding, effect_binding, message, command_json, consumed_by_worker_session_id, version, supersedes_version FROM approvals ORDER BY seq ASC, approval_id ASC")
        .map_err(err)?;
    let rows = stmt
        .query_map([], approval_from_row)
        .map_err(err)?
        .collect::<Result<Vec<_>, _>>()
        .map_err(err)?;
    Ok(rows)
}

pub fn get_approval(conn: &Connection, approval_id: &str) -> Result<Option<ApprovalFileRecord>, String> {
    conn.query_row(
        "SELECT seq, approval_id, tool, status, binding_json, consumed, operation_digest, action_binding, effect_binding, message, command_json, consumed_by_worker_session_id, version, supersedes_version FROM approvals WHERE approval_id = ?1",
        params![approval_id],
        approval_from_row,
    )
    .optional()
    .map_err(err)
}

