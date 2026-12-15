//! B2-3 (Q-B2-15/16/17): the mailbox create fact
//! record.
//!
//! One `mailboxes` row per accepted create, one
//! `mailbox.created` event in the SAME transaction (the
//! `mail_send.rs` `record_sent` pattern: row + event in
//! one tx). The row is the fact source; the event is a
//! redacted audit summary, never the row serialization,
//! so mailboxes have NO fold arm (the D1-6a
//! `mail.synced` precedent).
//!
//! Privacy (red line 7): the table stores `name` in
//! plaintext (Q-B2-17 (a) — the name is the folder's
//! identity, readable by the list/detail readers, same
//! posture as `sent_messages.subject`) and
//! `account_id` holds the candidate id (Q-B2-15 —
//! never a Mail.app account id, which the B2-0 probe
//! proved unreadable). The `mailbox.created` event
//! payload carries ids, hashes, and lengths only:
//! `mailbox_id`, `candidate_id`, `name_hash`,
//! `name_len`, plus `parent_mailbox_id` when nested —
//! no folder-name plaintext, no address plaintext.
//! `native_id` is always NULL (the B2-0 probe proved
//! it unreadable; the column is kept for a later
//! batch).
//!
//! Idempotency (Q-B2-16): `idempotency_key` is UNIQUE
//! and client-supplied (no key → 400 at the route).
//! Same key + same content (candidate, name, parent
//! all equal) replays the original row; same key +
//! different content is a 409. Local ids are `mbox-N`,
//! assigned from max-suffix + 1 inside the write
//! transaction (the `sent-N` precedent in
//! `mail_send.rs`).

use rusqlite::{params, Connection, OptionalExtension, Transaction};
use serde::{Deserialize, Serialize};

use crate::mail_sync::MAIL_SOURCE_ID;
use bu2_agent_runtime::operation_binding::sha256_hex;
use bu2_storage_graph::sqlite_store::{append_event, canonical_json, id_suffix, now_ms};

fn err(detail: impl std::fmt::Display) -> String {
    format!("sqlite: {detail}")
}

/// One created folder (LOCAL DEFINITION, brief §4).
/// `mailbox_id` is `mbox-N` (a distinct shape from
/// `mail-N` / `sent-N`, so the id spaces can never
/// collide). `account_id` stores the candidate id
/// (Q-B2-15). `native_id` is always NULL in B2-3.
/// `policy_version` is the current Policy version at
/// write time, for the Mandate audit trail (Q-B2-22).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct MailboxRow {
    pub mailbox_id: String,
    pub source_id: String,
    pub native_id: Option<String>,
    pub account_id: String,
    pub name: String,
    pub parent_mailbox_id: Option<String>,
    pub idempotency_key: String,
    pub effect_id: String,
    pub policy_version: String,
    pub created_ms: i64,
    pub origin_device_id: String,
}

fn mailbox_from_row(row: &rusqlite::Row<'_>) -> rusqlite::Result<MailboxRow> {
    Ok(MailboxRow {
        mailbox_id: row.get(0)?,
        source_id: row.get(1)?,
        native_id: row.get(2)?,
        account_id: row.get(3)?,
        name: row.get(4)?,
        parent_mailbox_id: row.get(5)?,
        idempotency_key: row.get(6)?,
        effect_id: row.get(7)?,
        policy_version: row.get(8)?,
        created_ms: row.get(9)?,
        origin_device_id: row.get(10)?,
    })
}

const MAILBOX_COLS: &str = "mailbox_id, source_id, native_id, account_id, name, parent_mailbox_id, idempotency_key, effect_id, policy_version, created_ms, origin_device_id";

/// The `mailbox.created` event payload: ids, hashes,
/// and lengths only. `name_len` is a character count;
/// `name_hash` is the sha256 of the folder name (the
/// same hash the digest binds). No folder-name
/// plaintext, no address plaintext — the payload is
/// built redacted and `append_event` whitelists it
/// again (`mailbox_id` / `name_hash` /
/// `parent_mailbox_id` join `REDACTED_PAYLOAD_FIELDS`
/// in this batch; `candidate_id` and `name_len` are
/// already there).
fn created_payload(row: &MailboxRow) -> String {
    let mut payload = serde_json::json!({
        "mailbox_id": row.mailbox_id,
        "candidate_id": row.account_id,
        "name_hash": sha256_hex(row.name.as_bytes()),
        "name_len": row.name.chars().count(),
    });
    if let Some(parent) = &row.parent_mailbox_id {
        payload["parent_mailbox_id"] = serde_json::Value::String(parent.clone());
    }
    canonical_json(&payload)
}

fn next_mailbox_number_tx(tx: &Transaction) -> Result<u64, String> {
    let mut stmt = tx
        .prepare("SELECT mailbox_id FROM mailboxes")
        .map_err(err)?;
    let ids = stmt
        .query_map([], |row| row.get::<_, String>(0))
        .map_err(err)?
        .collect::<Result<Vec<_>, _>>()
        .map_err(err)?;
    let mut next: u64 = 1;
    for id in ids {
        let suffix = id_suffix(&id);
        if suffix >= 0 {
            next = next.max((suffix as u64) + 1);
        }
    }
    Ok(next)
}

/// One mailbox row by idempotency key (the replay
/// lookup). The key is UNIQUE, so at most one row ever
/// matches.
pub fn find_by_idempotency_key(
    conn: &Connection,
    idempotency_key: &str,
) -> Result<Option<MailboxRow>, String> {
    conn.query_row(
        &format!("SELECT {MAILBOX_COLS} FROM mailboxes WHERE idempotency_key = ?1"),
        params![idempotency_key],
        mailbox_from_row,
    )
    .optional()
    .map_err(err)
}

/// One mailbox row by local id.
pub fn get_mailbox(conn: &Connection, mailbox_id: &str) -> Result<Option<MailboxRow>, String> {
    conn.query_row(
        &format!("SELECT {MAILBOX_COLS} FROM mailboxes WHERE mailbox_id = ?1"),
        params![mailbox_id],
        mailbox_from_row,
    )
    .optional()
    .map_err(err)
}

/// One mailbox row by the Effect that created it (the
/// Effect-replay lookup: a succeeded Effect's row is
/// the replay, never a second create).
pub fn get_mailbox_by_effect(conn: &Connection, effect_id: &str) -> Result<Option<MailboxRow>, String> {
    conn.query_row(
        &format!("SELECT {MAILBOX_COLS} FROM mailboxes WHERE effect_id = ?1"),
        params![effect_id],
        mailbox_from_row,
    )
    .optional()
    .map_err(err)
}

/// Record one accepted create in a single transaction:
/// the `mbox-N` row + one `mailbox.created` event. The
/// caller passes the Effect id the row belongs to; the
/// Effect itself is finished by the caller after this
/// returns (row first, then terminal transition — a
/// succeeded Effect must never exist without its fact
/// row). The caller performs the name readback AFTER
/// this returns, and drives the Effect to Failed when
/// the readback misses — the row stays as the fact of
/// the attempt, never deleted.
#[allow(clippy::too_many_arguments)]
pub fn record_mailbox(
    conn: &mut Connection,
    candidate_id: &str,
    name: &str,
    parent_mailbox_id: Option<&str>,
    idempotency_key: &str,
    effect_id: &str,
    policy_version: &str,
    origin_device_id: &str,
) -> Result<MailboxRow, String> {
    let tx = conn.transaction().map_err(err)?;
    let next = next_mailbox_number_tx(&tx)?;
    let now = now_ms() as i64;
    let row = MailboxRow {
        mailbox_id: format!("mbox-{next}"),
        source_id: MAIL_SOURCE_ID.to_string(),
        native_id: None,
        account_id: candidate_id.to_string(),
        name: name.to_string(),
        parent_mailbox_id: parent_mailbox_id.map(str::to_string),
        idempotency_key: idempotency_key.to_string(),
        effect_id: effect_id.to_string(),
        policy_version: policy_version.to_string(),
        created_ms: now,
        origin_device_id: origin_device_id.to_string(),
    };
    tx.execute(
        &format!(
            "INSERT INTO mailboxes ({MAILBOX_COLS})
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11)"
        ),
        params![
            row.mailbox_id,
            row.source_id,
            row.native_id,
            row.account_id,
            row.name,
            row.parent_mailbox_id,
            row.idempotency_key,
            row.effect_id,
            row.policy_version,
            row.created_ms,
            row.origin_device_id,
        ],
    )
    .map_err(err)?;
    append_event(
        &tx,
        "mailbox",
        &row.mailbox_id,
        "mailbox.created",
        &created_payload(&row),
        origin_device_id,
        now,
        1,
    )?;
    tx.commit().map_err(err)?;
    Ok(row)
}

/// All mailbox rows for the mail source, oldest first
/// (created_ms ascending — the Q-B2-20 reader order).
pub fn list_mailboxes(conn: &Connection) -> Result<Vec<MailboxRow>, String> {
    let mut stmt = conn
        .prepare(&format!(
            "SELECT {MAILBOX_COLS} FROM mailboxes WHERE source_id = ?1 ORDER BY created_ms ASC, rowid ASC"
        ))
        .map_err(err)?;
    let rows = stmt
        .query_map(params![MAIL_SOURCE_ID], mailbox_from_row)
        .map_err(err)?
        .collect::<Result<Vec<_>, _>>()
        .map_err(err)?;
    Ok(rows)
}
