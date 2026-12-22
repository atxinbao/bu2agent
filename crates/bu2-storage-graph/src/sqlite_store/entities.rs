//! R2: entity unification + bitemporal fact edges
//! (`personal_entities` / `entity_identifiers` /
//! `entity_links` / `bitemporal_edges`, DB v27).
//!
//! Entities are unified by deterministic identity:
//! an email (lowercased) or a phone (de-formatted)
//! names exactly one entity — UNIQUE (`kind`,
//! `value_normalized`) is the hard merge constraint.
//! Names never identify anyone (no normalization,
//! never a key). A source row whose identifiers
//! resolve to more than one entity is linked to all
//! of them with `conflict = 1`; nothing is ever
//! auto-merged, and disambiguation is a later batch's
//! work.
//!
//! Edges are bitemporal and append-only. Only two
//! `edge_type` values exist in R2 (`promised_to_send`,
//! `scheduled`); `status` (`candidate` /
//! `confirmed`) is the confirmation axis, separate
//! from the time axis. The four timestamps are the
//! whole validity story (Q-R2-06 (a)): no `deleted`
//! column on this table — a superseded edge gets
//! `invalid_at` + `expired_at` filled, never a
//! DELETE (Q-R2-07 (a): the source-scan test at the
//! bottom of this file).
//!
//! Privacy: identifiers (normalized emails/phones)
//! and snippets live in the local SQLite file only —
//! they never enter events or logs. Evidence on an
//! edge is ids + hashes (+ an optional snippet);
//! the snippet is mail body text, local DB only.

use super::*;
use rusqlite::{params, Connection, OptionalExtension, Transaction};
use uuid::Uuid;

fn err_detail(detail: impl std::fmt::Display) -> String {
    format!("sqlite: {detail}")
}

/// Lowercase + trim: the email identity.
pub fn normalize_email(value: &str) -> String {
    value.trim().to_lowercase()
}

/// De-format a phone number to pure digits:
/// strip spaces, dashes, parentheses, dots, then a
/// leading `+86` / `0086` / `86` country code (the
/// last only when more than 11 digits remain — an
/// 11-digit number starting with 86 is a local
/// number, not a country code). Anything else is
/// kept as cleaned digits; a value with no digits
/// at all normalizes to "" and is skipped by the
/// caller.
pub fn normalize_phone(value: &str) -> String {
    let digits: String = value
        .chars()
        .filter(|c| c.is_ascii_digit() || *c == '+')
        .collect();
    let digits = digits.strip_prefix('+').unwrap_or(&digits);
    let digits = digits.strip_prefix("0086").unwrap_or(digits);
    if digits.len() > 11 {
        if let Some(rest) = digits.strip_prefix("86") {
            return rest.to_string();
        }
    }
    digits.to_string()
}

/// Extract an email address from a sender string:
/// the `<...>` part of "Name <addr>", else the whole
/// string when it has the shape of a bare address
/// (one `@`, non-empty local and dotted domain).
/// Anything else (a bare name, a phone, junk) is
/// None — names never identify an entity.
pub fn extract_email(text: &str) -> Option<String> {
    let text = text.trim();
    if let Some(start) = text.find('<') {
        if let Some(end) = text[start..].find('>') {
            let addr = text[start + 1..start + end].trim();
            if !addr.is_empty() {
                return Some(addr.to_string());
            }
        }
    }
    if text.contains('@') && !text.contains('<') && !text.contains('>') {
        let parts: Vec<&str> = text.split('@').collect();
        if parts.len() == 2 && !parts[0].is_empty() && parts[1].contains('.') {
            return Some(text.to_string());
        }
    }
    None
}

/// New TEXT UUID primary keys (uuid v4, random).
pub fn new_entity_id() -> String {
    Uuid::new_v4().to_string()
}

/// New TEXT UUID primary keys (uuid v4, random).
pub fn new_edge_id() -> String {
    Uuid::new_v4().to_string()
}

/// One unified person.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EntityRow {
    pub entity_id: String,
    pub display_name: String,
    pub organization: String,
    pub job_title: String,
    pub created_at: i64,
    pub updated_at: i64,
    pub deleted: bool,
}

/// One deterministic identity belonging to an
/// entity: `kind` is `email` or `phone` in R2.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct IdentifierRow {
    pub entity_id: String,
    pub kind: String,
    pub value_normalized: String,
    pub source_type: String,
    pub source_id: String,
}

/// One (entity, source row) traceability link.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LinkRow {
    pub entity_id: String,
    pub source_type: String,
    pub source_id: String,
    pub native_id: String,
    pub conflict: bool,
}

/// One bitemporal fact edge.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EdgeRow {
    pub edge_id: String,
    pub edge_type: String,
    pub subject_kind: String,
    pub subject_id: String,
    pub object_kind: String,
    pub object_id: String,
    pub due_ms: Option<i64>,
    pub end_ms: Option<i64>,
    pub status: String,
    pub valid_at: i64,
    pub invalid_at: Option<i64>,
    pub created_at: i64,
    pub expired_at: Option<i64>,
    pub source_type: String,
    pub source_id: String,
    pub body_hash: String,
    pub chunk_id: Option<String>,
    pub snippet: Option<String>,
    pub rule_id: String,
    pub rule_version: String,
    pub effect_id: String,
}

fn edge_from_row(row: &rusqlite::Row<'_>) -> rusqlite::Result<EdgeRow> {
    Ok(EdgeRow {
        edge_id: row.get(0)?,
        edge_type: row.get(1)?,
        subject_kind: row.get(2)?,
        subject_id: row.get(3)?,
        object_kind: row.get(4)?,
        object_id: row.get(5)?,
        due_ms: row.get(6)?,
        end_ms: row.get(7)?,
        status: row.get(8)?,
        valid_at: row.get(9)?,
        invalid_at: row.get(10)?,
        created_at: row.get(11)?,
        expired_at: row.get(12)?,
        source_type: row.get(13)?,
        source_id: row.get(14)?,
        body_hash: row.get(15)?,
        chunk_id: row.get(16)?,
        snippet: row.get(17)?,
        rule_id: row.get(18)?,
        rule_version: row.get(19)?,
        effect_id: row.get(20)?,
    })
}

const EDGE_COLS: &str = "edge_id, edge_type, subject_kind, subject_id, object_kind, object_id, due_ms, end_ms, status, valid_at, invalid_at, created_at, expired_at, source_type, source_id, body_hash, chunk_id, snippet, rule_id, rule_version, effect_id";

/// The "currently valid" predicate (Q-R2-06 (a)):
/// valid since `valid_at`, not yet invalidated, not
/// superseded. `now` is the query time in ms.
pub fn valid_edge_predicate() -> &'static str {
    "valid_at <= ? AND (invalid_at IS NULL OR invalid_at > ?) AND expired_at IS NULL"
}

/// Create an entity row. The caller fills display
/// fields from the most complete source available.
pub fn create_entity(
    tx: &Transaction<'_>,
    display_name: &str,
    organization: &str,
    job_title: &str,
    now: i64,
    origin_device_id: &str,
) -> Result<String, String> {
    let entity_id = new_entity_id();
    tx.execute(
        "INSERT INTO personal_entities
         (entity_id, display_name, organization, job_title, created_at, updated_at,
          deleted, sync_seq, privacy_scope, origin_device_id)
         VALUES (?1, ?2, ?3, ?4, ?5, ?5, 0, 0, 'local', ?6)",
        params![entity_id, display_name, organization, job_title, now, origin_device_id],
    )
    .map_err(err_detail)?;
    Ok(entity_id)
}

/// The entity owning one deterministic identifier,
/// if any.
pub fn find_entity_by_identifier(
    tx: &Transaction<'_>,
    kind: &str,
    value_normalized: &str,
) -> Result<Option<String>, String> {
    tx.query_row(
        "SELECT entity_id FROM entity_identifiers WHERE kind = ?1 AND value_normalized = ?2",
        params![kind, value_normalized],
        |row| row.get(0),
    )
    .optional()
    .map_err(err_detail)
}

/// Attach one identifier to an entity (no-op when
/// the identifier already belongs to this entity;
/// the UNIQUE key forbids attaching it to another —
/// the caller must resolve conflicts first).
/// Returns true when a row was inserted.
pub fn add_identifier(
    tx: &Transaction<'_>,
    entity_id: &str,
    kind: &str,
    value_normalized: &str,
    source_type: &str,
    source_id: &str,
    now: i64,
) -> Result<bool, String> {
    let inserted = tx
        .execute(
            "INSERT OR IGNORE INTO entity_identifiers
             (entity_id, kind, value_normalized, source_type, source_id, created_at)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6)",
            params![entity_id, kind, value_normalized, source_type, source_id, now],
        )
        .map_err(err_detail)?;
    Ok(inserted == 1)
}

/// Link an entity to a source row. Re-linking the
/// same pair is a no-op, except the conflict flag
/// only ever upgrades 0 -> 1 (a resolved conflict
/// stays visible until a human disambiguates it).
/// Returns true when a link row was inserted.
pub fn link_entity(
    tx: &Transaction<'_>,
    entity_id: &str,
    source_type: &str,
    source_id: &str,
    native_id: &str,
    conflict: bool,
    now: i64,
) -> Result<bool, String> {
    // True only when a link row is newly inserted.
    // A plain upsert would report "1 row changed"
    // for the conflict-path UPDATE too, so a
    // re-run would count the same link again —
    // the backfill's idempotency counts on this
    // distinction.
    let exists: bool = tx
        .query_row(
            "SELECT 1 FROM entity_links
             WHERE entity_id = ?1 AND source_type = ?2 AND source_id = ?3",
            params![entity_id, source_type, source_id],
            |_| Ok(true),
        )
        .optional()
        .map_err(err_detail)?
        .is_some();
    if !exists {
        tx.execute(
            "INSERT INTO entity_links
             (entity_id, source_type, source_id, native_id, conflict, created_at)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6)",
            params![entity_id, source_type, source_id, native_id, conflict as i64, now],
        )
        .map_err(err_detail)?;
        return Ok(true);
    }
    if conflict {
        tx.execute(
            "UPDATE entity_links SET conflict = 1
             WHERE entity_id = ?1 AND source_type = ?2 AND source_id = ?3 AND conflict = 0",
            params![entity_id, source_type, source_id],
        )
        .map_err(err_detail)?;
    }
    Ok(false)
}

fn non_empty_count(display_name: &str, organization: &str, job_title: &str) -> usize {
    [!display_name.trim().is_empty(), !organization.trim().is_empty(), !job_title.trim().is_empty()]
        .iter()
        .filter(|b| **b)
        .count()
}

/// The "most complete card" rule (brief §3): a new
/// source's display fields replace the stored ones
/// only when it has strictly more non-empty fields,
/// or the same count with a newer timestamp. The
/// entity's `updated_at` advances on replacement.
fn update_entity_display_if_better(
    tx: &Transaction<'_>,
    entity_id: &str,
    display_name: &str,
    organization: &str,
    job_title: &str,
    candidate_ms: i64,
    now: i64,
) -> Result<(), String> {
    let stored: Option<(String, String, String, i64)> = tx
        .query_row(
            "SELECT display_name, organization, job_title, updated_at
             FROM personal_entities WHERE entity_id = ?1",
            params![entity_id],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?)),
        )
        .optional()
        .map_err(err_detail)?;
    let Some((s_name, s_org, s_title, s_updated)) = stored else {
        return Ok(());
    };
    let candidate_count = non_empty_count(display_name, organization, job_title);
    let stored_count = non_empty_count(&s_name, &s_org, &s_title);
    if candidate_count > stored_count
        || (candidate_count == stored_count && candidate_ms > s_updated)
    {
        tx.execute(
            "UPDATE personal_entities
             SET display_name = ?1, organization = ?2, job_title = ?3, updated_at = ?4
             WHERE entity_id = ?5",
            params![display_name, organization, job_title, now, entity_id],
        )
        .map_err(err_detail)?;
    }
    Ok(())
}

/// What resolving one source row's identifiers
/// produced.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ResolveOutcome {
    /// Distinct entities the row now links to.
    pub entity_ids: Vec<String>,
    /// True when the row's identifiers span more
    /// than one entity (links flagged conflict).
    pub conflict: bool,
    /// The newly created entity, if any.
    pub created_entity: Option<String>,
    /// New identifier rows attached.
    pub identifiers_added: usize,
    /// New link rows inserted.
    pub links_added: usize,
}

#[allow(clippy::too_many_arguments)]
fn resolve_identifiers(
    tx: &Transaction<'_>,
    identifiers: &[(&str, String)],
    display_name: &str,
    organization: &str,
    job_title: &str,
    source_type: &str,
    source_id: &str,
    native_id: &str,
    card_ms: i64,
    now: i64,
    origin_device_id: &str,
) -> Result<ResolveOutcome, String> {
    // Distinct entities already owning any of the
    // row's identifiers, in first-seen order.
    let mut entity_ids: Vec<String> = Vec::new();
    for (kind, value) in identifiers {
        if let Some(entity_id) = find_entity_by_identifier(tx, kind, value)? {
            if !entity_ids.contains(&entity_id) {
                entity_ids.push(entity_id);
            }
        }
    }
    let mut identifiers_added = 0usize;
    let mut links_added = 0usize;
    if entity_ids.is_empty() {
        let entity_id = create_entity(
            tx,
            display_name,
            organization,
            job_title,
            now,
            origin_device_id,
        )?;
        for (kind, value) in identifiers {
            if add_identifier(tx, &entity_id, kind, value, source_type, source_id, now)? {
                identifiers_added += 1;
            }
        }
        if link_entity(tx, &entity_id, source_type, source_id, native_id, false, now)? {
            links_added += 1;
        }
        return Ok(ResolveOutcome {
            entity_ids: vec![entity_id.clone()],
            conflict: false,
            created_entity: Some(entity_id),
            identifiers_added,
            links_added,
        });
    }
    if entity_ids.len() == 1 {
        let entity_id = entity_ids[0].clone();
        update_entity_display_if_better(
            tx,
            &entity_id,
            display_name,
            organization,
            job_title,
            card_ms,
            now,
        )?;
        for (kind, value) in identifiers {
            if add_identifier(tx, &entity_id, kind, value, source_type, source_id, now)? {
                identifiers_added += 1;
            }
        }
        if link_entity(tx, &entity_id, source_type, source_id, native_id, false, now)? {
            links_added += 1;
        }
        return Ok(ResolveOutcome {
            entity_ids,
            conflict: false,
            created_entity: None,
            identifiers_added,
            links_added,
        });
    }
    // Conflict: the row's identifiers belong to
    // more than one entity. Link the row to all of
    // them with conflict = 1, add nothing new — the
    // identifiers stay with their owners, no merge,
    // no overwrite. A human disambiguates later.
    for entity_id in &entity_ids {
        if link_entity(tx, entity_id, source_type, source_id, native_id, true, now)? {
            links_added += 1;
        }
    }
    Ok(ResolveOutcome {
        entity_ids,
        conflict: true,
        created_entity: None,
        identifiers_added,
        links_added,
    })
}

/// Resolve one contacts card: its emails and phones
/// are the deterministic identifiers. `card_ms` is
/// the card's own updated time (the tie-break input
/// for the "most complete card" rule).
#[allow(clippy::too_many_arguments)]
pub fn resolve_contact_entity(
    tx: &Transaction<'_>,
    display_name: &str,
    organization: &str,
    job_title: &str,
    phones: &[String],
    emails: &[String],
    source_type: &str,
    source_id: &str,
    native_id: &str,
    card_ms: i64,
    now: i64,
    origin_device_id: &str,
) -> Result<ResolveOutcome, String> {
    let mut identifiers: Vec<(&str, String)> = Vec::new();
    for email in emails {
        let value = normalize_email(email);
        if !value.is_empty() {
            identifiers.push(("email", value));
        }
    }
    for phone in phones {
        let value = normalize_phone(phone);
        if !value.is_empty() {
            identifiers.push(("phone", value));
        }
    }
    if identifiers.is_empty() {
        // A card with no usable identifier cannot be
        // unified — it stays a contacts row only. This
        // is not an error: names never identify.
        return Ok(ResolveOutcome {
            entity_ids: vec![],
            conflict: false,
            created_entity: None,
            identifiers_added: 0,
            links_added: 0,
        });
    }
    resolve_identifiers(
        tx,
        &identifiers,
        display_name,
        organization,
        job_title,
        source_type,
        source_id,
        native_id,
        card_ms,
        now,
        origin_device_id,
    )
}

/// Resolve one mail sender: the email extracted
/// from the sender string is the identifier; the
/// display name is the "Name" part of
/// "Name <addr>", else the address itself. Returns
/// None when the sender has no extractable email.
pub fn resolve_mail_sender_entity(
    tx: &Transaction<'_>,
    sender: &str,
    source_type: &str,
    source_id: &str,
    native_id: &str,
    now: i64,
    origin_device_id: &str,
) -> Result<Option<String>, String> {
    let Some(email) = extract_email(sender) else {
        return Ok(None);
    };
    let value = normalize_email(&email);
    if value.is_empty() {
        return Ok(None);
    }
    let display_name = sender
        .split('<')
        .next()
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())
        .unwrap_or_else(|| value.clone());
    if let Some(entity_id) = find_entity_by_identifier(tx, "email", &value)? {
        update_entity_display_if_better(tx, &entity_id, &display_name, "", "", now, now)?;
        link_entity(tx, &entity_id, source_type, source_id, native_id, false, now)?;
        return Ok(Some(entity_id));
    }
    let entity_id = create_entity(tx, &display_name, "", "", now, origin_device_id)?;
    add_identifier(tx, &entity_id, "email", &value, source_type, source_id, now)?;
    link_entity(tx, &entity_id, source_type, source_id, native_id, false, now)?;
    Ok(Some(entity_id))
}

/// The mailbox owner entity: the entity owning the
/// account's own address (from the live mail
/// source's `mailbox()`, never from stored rows —
/// no stored row carries the owner's address). The
/// identifier's first-seen source is the mailbox
/// itself (`source_type = "owner"`); no link row —
/// there is no source row to link to.
pub fn ensure_owner_entity(
    tx: &Transaction<'_>,
    owner_email: &str,
    now: i64,
    origin_device_id: &str,
) -> Result<String, String> {
    let value = normalize_email(owner_email);
    if let Some(entity_id) = find_entity_by_identifier(tx, "email", &value)? {
        return Ok(entity_id);
    }
    let entity_id = create_entity(tx, &value, "", "", now, origin_device_id)?;
    add_identifier(tx, &entity_id, "email", &value, "owner", "mailbox", now)?;
    Ok(entity_id)
}

/// One edge to insert.
pub struct NewEdge<'a> {
    pub edge_type: &'a str,
    pub subject_kind: &'a str,
    pub subject_id: &'a str,
    pub object_kind: &'a str,
    pub object_id: &'a str,
    pub due_ms: Option<i64>,
    pub end_ms: Option<i64>,
    pub status: &'a str,
    pub valid_at: i64,
    pub source_type: &'a str,
    pub source_id: &'a str,
    pub body_hash: &'a str,
    pub chunk_id: Option<&'a str>,
    pub snippet: Option<&'a str>,
    pub rule_id: &'a str,
    pub rule_version: &'a str,
    pub effect_id: &'a str,
}

/// Insert one edge row. No idempotency here — the
/// typed inserters below check first.
pub fn insert_edge(
    tx: &Transaction<'_>,
    input: &NewEdge<'_>,
    now: i64,
    origin_device_id: &str,
) -> Result<String, String> {
    let edge_id = new_edge_id();
    tx.execute(
        &format!(
            "INSERT INTO bitemporal_edges ({EDGE_COLS}, updated_at, sync_seq, privacy_scope, origin_device_id)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13, ?14, ?15, ?16, ?17, ?18, ?19, ?20, ?21, ?22, 0, 'local', ?23)"
        ),
        params![
            edge_id,
            input.edge_type,
            input.subject_kind,
            input.subject_id,
            input.object_kind,
            input.object_id,
            input.due_ms,
            input.end_ms,
            input.status,
            input.valid_at,
            Option::<i64>::None,
            now,
            Option::<i64>::None,
            input.source_type,
            input.source_id,
            input.body_hash,
            input.chunk_id,
            input.snippet,
            input.rule_id,
            input.rule_version,
            input.effect_id,
            now,
            origin_device_id,
        ],
    )
    .map_err(err_detail)?;
    Ok(edge_id)
}

/// Insert one candidate promise edge, unless an
/// identical live edge already exists (same rule,
/// same source mail, same parties) — re-running the
/// rules over history must not duplicate edges.
/// Returns the new edge id, or None when skipped.
#[allow(clippy::too_many_arguments)]
pub fn insert_promise_edge(
    tx: &Transaction<'_>,
    subject_entity_id: &str,
    object_entity_id: &str,
    hit: &PromiseHit,
    valid_at: i64,
    source_type: &str,
    source_id: &str,
    body_hash: &str,
    chunk_id: Option<&str>,
    now: i64,
    origin_device_id: &str,
) -> Result<Option<String>, String> {
    let existing: Option<String> = tx
        .query_row(
            "SELECT edge_id FROM bitemporal_edges
             WHERE edge_type = 'promised_to_send' AND rule_id = ?1
               AND source_type = ?2 AND source_id = ?3
               AND subject_id = ?4 AND object_id = ?5
               AND expired_at IS NULL",
            params![hit.rule_id, source_type, source_id, subject_entity_id, object_entity_id],
            |row| row.get(0),
        )
        .optional()
        .map_err(err_detail)?;
    if existing.is_some() {
        return Ok(None);
    }
    let snippet: String = hit.snippet.chars().take(1000).collect();
    let id = insert_edge(
        tx,
        &NewEdge {
            edge_type: "promised_to_send",
            subject_kind: "entity",
            subject_id: subject_entity_id,
            object_kind: "entity",
            object_id: object_entity_id,
            due_ms: hit.due_ms,
            end_ms: None,
            status: "candidate",
            valid_at,
            source_type,
            source_id,
            body_hash,
            chunk_id,
            snippet: Some(&snippet),
            rule_id: hit.rule_id,
            rule_version: PROMISE_RULE_VERSION,
            effect_id: "",
        },
        now,
        origin_device_id,
    )?;
    Ok(Some(id))
}

/// Insert one `scheduled` edge for a calendar event,
/// unless a live one already exists for it. The
/// subject is the event row, the object is the time
/// window; the edge is a fact (`confirmed`), not a
/// candidate.
pub fn insert_scheduled_edge(
    tx: &Transaction<'_>,
    event_id: &str,
    start_ms: i64,
    end_ms: i64,
    body_hash: &str,
    now: i64,
    origin_device_id: &str,
) -> Result<Option<String>, String> {
    let existing: Option<String> = tx
        .query_row(
            "SELECT edge_id FROM bitemporal_edges
             WHERE edge_type = 'scheduled' AND subject_id = ?1
               AND expired_at IS NULL",
            params![event_id],
            |row| row.get(0),
        )
        .optional()
        .map_err(err_detail)?;
    if existing.is_some() {
        return Ok(None);
    }
    let id = insert_edge(
        tx,
        &NewEdge {
            edge_type: "scheduled",
            subject_kind: "source",
            subject_id: event_id,
            object_kind: "time",
            object_id: &start_ms.to_string(),
            due_ms: Some(start_ms),
            end_ms: Some(end_ms),
            status: "confirmed",
            valid_at: start_ms,
            source_type: "calendar",
            source_id: event_id,
            body_hash,
            chunk_id: None,
            snippet: None,
            rule_id: "",
            rule_version: "",
            effect_id: "",
        },
        now,
        origin_device_id,
    )?;
    Ok(Some(id))
}

/// Supersede every live `scheduled` edge of one
/// event: the old fact stops being true now, the
/// replacement edge (inserted by the caller) takes
/// over. Returns the superseded count.
pub fn supersede_scheduled_edges(
    tx: &Transaction<'_>,
    event_id: &str,
    now: i64,
) -> Result<usize, String> {
    let changed = tx
        .execute(
            "UPDATE bitemporal_edges
             SET invalid_at = ?1, expired_at = ?1, updated_at = ?1
             WHERE edge_type = 'scheduled' AND subject_id = ?2
               AND expired_at IS NULL",
            params![now, event_id],
        )
        .map_err(err_detail)?;
    Ok(changed)
}

/// Invalidate every live edge bound to one payload
/// row (Q-R2-06 (a)): when `upsert_source_payload`
/// rewrites the body, the hash anchor the edge was
/// bound to is gone, so the edge stops being valid
/// at the rewrite moment. Returns the count.
pub fn supersede_edges_for_source(
    tx: &Transaction<'_>,
    source_type: &str,
    source_id: &str,
    now: i64,
) -> Result<usize, String> {
    let changed = tx
        .execute(
            "UPDATE bitemporal_edges
             SET invalid_at = ?1, expired_at = ?1, updated_at = ?1
             WHERE source_type = ?2 AND source_id = ?3
               AND expired_at IS NULL",
            params![now, source_type, source_id],
        )
        .map_err(err_detail)?;
    Ok(changed)
}

/// One entity with its identifiers and counts,
/// for the list endpoint.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EntitySummary {
    pub entity: EntityRow,
    pub identifiers: Vec<IdentifierRow>,
    pub link_count: i64,
    pub valid_edge_count: i64,
}

fn entity_from_row(row: &rusqlite::Row<'_>) -> rusqlite::Result<EntityRow> {
    Ok(EntityRow {
        entity_id: row.get(0)?,
        display_name: row.get(1)?,
        organization: row.get(2)?,
        job_title: row.get(3)?,
        created_at: row.get(4)?,
        updated_at: row.get(5)?,
        deleted: row.get::<_, i64>(6)? != 0,
    })
}

fn escape_like(value: &str) -> String {
    value.replace('\\', "\\\\").replace('%', "\\%").replace('_', "\\_")
}

/// Search entities by identifier value or display
/// name (q is lowercased for the identifier match;
/// empty q lists all). Tombstoned entities are
/// excluded. Ordered by display name for stable
/// paging.
pub fn search_entities(
    conn: &Connection,
    q: &str,
    limit: i64,
    offset: i64,
    now: i64,
) -> Result<Vec<EntitySummary>, String> {
    let q = q.trim();
    let like = format!("%{}%", escape_like(&q.to_lowercase()));
    let like_name = format!("%{}%", escape_like(q));
    let mut stmt = conn
        .prepare(
            "SELECT e.entity_id, e.display_name, e.organization, e.job_title,
                    e.created_at, e.updated_at, e.deleted
             FROM personal_entities e
             WHERE e.deleted = 0
               AND (?1 = '' OR e.display_name LIKE ?2 ESCAPE '\\'
                    OR EXISTS (SELECT 1 FROM entity_identifiers i
                               WHERE i.entity_id = e.entity_id
                                 AND i.value_normalized LIKE ?3 ESCAPE '\\'))
             ORDER BY e.display_name ASC, e.entity_id ASC
             LIMIT ?4 OFFSET ?5",
        )
        .map_err(err_detail)?;
    let entities = stmt
        .query_map(params![q, like_name, like, limit, offset], entity_from_row)
        .map_err(err_detail)?
        .collect::<Result<Vec<_>, _>>()
        .map_err(err_detail)?;
    let mut out = Vec::with_capacity(entities.len());
    for entity in entities {
        let identifiers = list_identifiers(conn, &entity.entity_id)?;
        let link_count: i64 = conn
            .query_row(
                "SELECT COUNT(*) FROM entity_links WHERE entity_id = ?1",
                params![entity.entity_id],
                |row| row.get(0),
            )
            .map_err(err_detail)?;
        let valid_edge_count: i64 = conn
            .query_row(
                &format!(
                    "SELECT COUNT(*) FROM bitemporal_edges
                     WHERE (subject_id = ?1 OR object_id = ?1) AND {}",
                    valid_edge_predicate()
                ),
                params![entity.entity_id, now, now],
                |row| row.get(0),
            )
            .map_err(err_detail)?;
        out.push(EntitySummary {
            entity,
            identifiers,
            link_count,
            valid_edge_count,
        });
    }
    Ok(out)
}

/// All identifiers of one entity.
pub fn list_identifiers(
    conn: &Connection,
    entity_id: &str,
) -> Result<Vec<IdentifierRow>, String> {
    let mut stmt = conn
        .prepare(
            "SELECT entity_id, kind, value_normalized, source_type, source_id
             FROM entity_identifiers WHERE entity_id = ?1 ORDER BY kind, value_normalized",
        )
        .map_err(err_detail)?;
    let rows = stmt
        .query_map(params![entity_id], |row| {
            Ok(IdentifierRow {
                entity_id: row.get(0)?,
                kind: row.get(1)?,
                value_normalized: row.get(2)?,
                source_type: row.get(3)?,
                source_id: row.get(4)?,
            })
        })
        .map_err(err_detail)?
        .collect::<Result<Vec<_>, _>>()
        .map_err(err_detail)?;
    Ok(rows)
}

/// All links of one entity.
pub fn list_links(conn: &Connection, entity_id: &str) -> Result<Vec<LinkRow>, String> {
    let mut stmt = conn
        .prepare(
            "SELECT entity_id, source_type, source_id, native_id, conflict
             FROM entity_links WHERE entity_id = ?1 ORDER BY source_type, source_id",
        )
        .map_err(err_detail)?;
    let rows = stmt
        .query_map(params![entity_id], |row| {
            Ok(LinkRow {
                entity_id: row.get(0)?,
                source_type: row.get(1)?,
                source_id: row.get(2)?,
                native_id: row.get(3)?,
                conflict: row.get::<_, i64>(4)? != 0,
            })
        })
        .map_err(err_detail)?
        .collect::<Result<Vec<_>, _>>()
        .map_err(err_detail)?;
    Ok(rows)
}

/// Currently valid edges touching one entity
/// (as subject or object). Scheduled edges never
/// touch an entity, so this is the promise list.
pub fn list_valid_edges_for_entity(
    conn: &Connection,
    entity_id: &str,
    now: i64,
) -> Result<Vec<EdgeRow>, String> {
    let mut stmt = conn
        .prepare(&format!(
            "SELECT {EDGE_COLS} FROM bitemporal_edges
             WHERE (subject_id = ?1 OR object_id = ?1) AND {}
             ORDER BY valid_at ASC, edge_id ASC",
            valid_edge_predicate()
        ))
        .map_err(err_detail)?;
    let rows = stmt
        .query_map(params![entity_id, now, now], edge_from_row)
        .map_err(err_detail)?
        .collect::<Result<Vec<_>, _>>()
        .map_err(err_detail)?;
    Ok(rows)
}

/// R4 radar list (Q-R4-04 (a)): `promised_to_send`
/// edges by `status` (`candidate` = the queue the
/// card confirms one by one; `confirmed` = the
/// radar). `overdue_only` keeps only rows whose
/// `due_ms` is set and already passed — a confirmed
/// edge without `due_ms` never enters the radar.
/// Dated rows first (most overdue first), undated
/// rows last, `edge_id` as the tiebreaker. Only
/// currently-valid edges (same predicate as the
/// per-entity list). `limit` / `offset` page; the
/// caller clamps them.
pub fn list_commitment_edges(
    conn: &Connection,
    status: &str,
    overdue_only: bool,
    limit: i64,
    offset: i64,
    now: i64,
) -> Result<Vec<EdgeRow>, String> {
    // NOTE: the validity predicate is inlined (not
    // `valid_edge_predicate()`) because the shared
    // helper uses anonymous `?` placeholders and this
    // query needs explicit numbers (?1..?7) for the
    // overdue flag and the paging bounds.
    let mut stmt = conn
        .prepare(&format!(
            "SELECT {EDGE_COLS} FROM bitemporal_edges
             WHERE edge_type = 'promised_to_send' AND status = ?1
               AND valid_at <= ?4 AND (invalid_at IS NULL OR invalid_at > ?5)
               AND expired_at IS NULL
               AND (?2 = 0 OR (due_ms IS NOT NULL AND due_ms < ?3))
             ORDER BY (due_ms IS NULL), due_ms ASC, edge_id ASC
             LIMIT ?6 OFFSET ?7",
        ))
        .map_err(err_detail)?;
    let rows = stmt
        .query_map(
            params![status, overdue_only as i64, now, now, now, limit, offset],
            edge_from_row,
        )
        .map_err(err_detail)?
        .collect::<Result<Vec<_>, _>>()
        .map_err(err_detail)?;
    Ok(rows)
}

/// One edge by id (any status, any validity — the
/// confirm flow decides what to do with it).
pub fn get_edge_by_id(
    conn: &Connection,
    edge_id: &str,
) -> Result<Option<EdgeRow>, String> {
    conn.query_row(
        &format!("SELECT {EDGE_COLS} FROM bitemporal_edges WHERE edge_id = ?1"),
        params![edge_id],
        edge_from_row,
    )
    .optional()
    .map_err(err_detail)
}

/// One entity row by id (light: no identifiers,
/// links or edges — the radar list only needs the
/// display name).
pub fn get_entity(
    conn: &Connection,
    entity_id: &str,
) -> Result<Option<EntityRow>, String> {
    conn.query_row(
        "SELECT entity_id, display_name, organization, job_title,
                created_at, updated_at, deleted
         FROM personal_entities WHERE entity_id = ?1",
        params![entity_id],
        entity_from_row,
    )
    .optional()
    .map_err(err_detail)
}

/// R4 confirm dispatch (Q-R4-03 (a)): flip a
/// `candidate` edge to `confirmed` and bind the
/// Effect that authorized it. Only a `candidate`
/// row flips — `false` when the row is missing or
/// already decided, so the caller can treat a
/// closed failure as a hard error instead of a
/// silent no-op. Runs inside the caller's
/// transaction (the confirm flow commits the flip
/// together with the Effect's terminal transition,
/// so the two never part).
pub fn confirm_edge_tx(
    tx: &Transaction<'_>,
    edge_id: &str,
    effect_id: &str,
    now: i64,
) -> Result<bool, String> {
    let changed = tx
        .execute(
            "UPDATE bitemporal_edges
             SET status = 'confirmed', effect_id = ?2, updated_at = ?3
             WHERE edge_id = ?1 AND status = 'candidate'",
            params![edge_id, effect_id, now],
        )
        .map_err(err_detail)?;
    Ok(changed == 1)
}

/// One entity's full detail: identifiers, links,
/// and currently valid edges.
pub struct EntityDetail {
    pub entity: EntityRow,
    pub identifiers: Vec<IdentifierRow>,
    pub links: Vec<LinkRow>,
    pub edges: Vec<EdgeRow>,
}

pub fn get_entity_detail(
    conn: &Connection,
    entity_id: &str,
    now: i64,
) -> Result<Option<EntityDetail>, String> {
    let entity: Option<EntityRow> = conn
        .query_row(
            "SELECT entity_id, display_name, organization, job_title,
                    created_at, updated_at, deleted
             FROM personal_entities WHERE entity_id = ?1",
            params![entity_id],
            entity_from_row,
        )
        .optional()
        .map_err(err_detail)?;
    let Some(entity) = entity else {
        return Ok(None);
    };
    let identifiers = list_identifiers(conn, entity_id)?;
    let links = list_links(conn, entity_id)?;
    let edges = list_valid_edges_for_entity(conn, entity_id, now)?;
    Ok(Some(EntityDetail {
        entity,
        identifiers,
        links,
        edges,
    }))
}

/// The chunk holding a sentence, for evidence B:
/// the first chunk (of the same body text the
/// payload was built from) containing the
/// sentence's first 40 chars. None when the
/// sentence spans chunk boundaries.
pub fn chunk_id_for_sentence(body_text: &str, sentence: &str, source_type: &str, source_id: &str) -> Option<String> {
    let key: String = sentence.chars().take(40).collect();
    for (index, chunk) in chunk_text(body_text).iter().enumerate() {
        if chunk.contains(&key) {
            return Some(format!("chunk-{source_type}-{source_id}-{index}"));
        }
    }
    None
}

/// One backfill run's counts.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct EntityBackfillReport {
    pub entities_created: usize,
    pub identifiers_added: usize,
    pub links_added: usize,
    pub conflicts: usize,
    pub promise_edges_created: usize,
    pub promise_edges_skipped_no_owner: usize,
    pub promise_edges_skipped_no_sender: usize,
    pub schedule_edges_created: usize,
}

/// The R2 backfill, in order (brief §4): entity
/// unification over stored rows, promise rules over
/// mail payloads, schedule edges from calendar rows.
/// One transaction, every step idempotent — a
/// re-run creates nothing new. `owner_email` is the
/// mailbox owner's address (live source); without
/// it, promise edges are skipped and counted (the
/// object entity is unknowable).
pub fn backfill_entities(
    conn: &mut Connection,
    owner_email: Option<&str>,
    origin_device_id: &str,
) -> Result<EntityBackfillReport, String> {
    let tx = conn.transaction().map_err(err_detail)?;
    let now = now_ms() as i64;
    let mut report = EntityBackfillReport::default();
    // Owner entity first, so promise edges below
    // can point at it.
    let owner_entity = match owner_email {
        Some(email) if !normalize_email(email).is_empty() => {
            // Count the creation: `ensure_owner_entity`
            // only returns the id, so the pre-check
            // decides whether this run created it (and
            // attached its one identifier).
            let value = normalize_email(email);
            let existed =
                find_entity_by_identifier(&tx, "email", &value)?.is_some();
            let entity_id = ensure_owner_entity(&tx, email, now, origin_device_id)?;
            if !existed {
                report.entities_created += 1;
                report.identifiers_added += 1;
            }
            Some(entity_id)
        }
        _ => None,
    };
    // (a) Contacts cards.
    {
        let mut stmt = tx
            .prepare(
                "SELECT contact_id, native_id, display_name, organization, job_title,
                        phones_json, emails_json, updated_ms
                 FROM contacts WHERE deleted = 0 ORDER BY rowid ASC",
            )
            .map_err(err_detail)?;
        let cards = stmt
            .query_map([], |row| {
                Ok((
                    row.get::<_, String>(0)?,
                    row.get::<_, String>(1)?,
                    row.get::<_, String>(2)?,
                    row.get::<_, String>(3)?,
                    row.get::<_, String>(4)?,
                    row.get::<_, String>(5)?,
                    row.get::<_, String>(6)?,
                    row.get::<_, i64>(7)?,
                ))
            })
            .map_err(err_detail)?
            .collect::<Result<Vec<_>, _>>()
            .map_err(err_detail)?;
        drop(stmt);
        for (contact_id, native_id, name, org, title, phones_json, emails_json, card_ms) in cards
        {
            let phones: Vec<String> = serde_json::from_str(&phones_json).unwrap_or_default();
            let emails: Vec<String> = serde_json::from_str(&emails_json).unwrap_or_default();
            let outcome = resolve_contact_entity(
                &tx,
                &name,
                &org,
                &title,
                &phones,
                &emails,
                "contacts",
                &contact_id,
                &native_id,
                card_ms,
                now,
                origin_device_id,
            )?;
            if outcome.created_entity.is_some() {
                report.entities_created += 1;
            }
            if outcome.conflict {
                report.conflicts += 1;
            }
            report.identifiers_added += outcome.identifiers_added;
            report.links_added += outcome.links_added;
        }
    }
    // (a) Mail senders, one link per mail row.
    {
        let mut stmt = tx
            .prepare(
                "SELECT message_id, native_id, sender FROM mail_messages
                 WHERE deleted = 0 ORDER BY rowid ASC",
            )
            .map_err(err_detail)?;
        let mails = stmt
            .query_map([], |row| {
                Ok((
                    row.get::<_, String>(0)?,
                    row.get::<_, String>(1)?,
                    row.get::<_, String>(2)?,
                ))
            })
            .map_err(err_detail)?
            .collect::<Result<Vec<_>, _>>()
            .map_err(err_detail)?;
        drop(stmt);
        for (message_id, native_id, sender) in mails {
            // Count what this resolve adds: the
            // pre-checks decide whether the identifier
            // (and the entity behind it) and the link
            // are new — `resolve_mail_sender_entity`
            // only returns the id.
            let mut identifier_new = false;
            let mut link_new = false;
            if let Some(email) = extract_email(&sender) {
                let value = normalize_email(&email);
                if !value.is_empty() {
                    if find_entity_by_identifier(&tx, "email", &value)?.is_none() {
                        report.entities_created += 1;
                        identifier_new = true;
                    }
                    let linked: bool = tx
                        .query_row(
                            "SELECT 1 FROM entity_links
                             WHERE source_type = 'mail' AND source_id = ?1",
                            params![message_id],
                            |_| Ok(true),
                        )
                        .optional()
                        .map_err(err_detail)?
                        .is_some();
                    link_new = !linked;
                }
            }
            if resolve_mail_sender_entity(&tx, &sender, "mail", &message_id, &native_id, now, origin_device_id)?
                .is_some()
            {
                if identifier_new {
                    report.identifiers_added += 1;
                }
                if link_new {
                    report.links_added += 1;
                }
            }
        }
    }
    // (a) Sent-mail recipients.
    {
        let mut stmt = tx
            .prepare("SELECT sent_id, to_json FROM sent_messages ORDER BY rowid ASC")
            .map_err(err_detail)?;
        let sent = stmt
            .query_map([], |row| {
                Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?))
            })
            .map_err(err_detail)?
            .collect::<Result<Vec<_>, _>>()
            .map_err(err_detail)?;
        drop(stmt);
        for (sent_id, to_json) in sent {
            let recipients: Vec<String> = serde_json::from_str(&to_json).unwrap_or_default();
            for recipient in recipients {
                let Some(email) = extract_email(&recipient) else {
                    continue;
                };
                let value = normalize_email(&email);
                if value.is_empty() {
                    continue;
                }
                if let Some(entity_id) = find_entity_by_identifier(&tx, "email", &value)? {
                    if link_entity(&tx, &entity_id, "mail", &sent_id, &sent_id, false, now)? {
                        report.links_added += 1;
                    }
                } else {
                    let entity_id =
                        create_entity(&tx, &value, "", "", now, origin_device_id)?;
                    report.entities_created += 1;
                    if add_identifier(&tx, &entity_id, "email", &value, "mail", &sent_id, now)? {
                        report.identifiers_added += 1;
                    }
                    if link_entity(&tx, &entity_id, "mail", &sent_id, &sent_id, false, now)? {
                        report.links_added += 1;
                    }
                }
            }
        }
    }
    // (b) Promise rules over mail payloads.
    {
        let mut stmt = tx
            .prepare(
                "SELECT source_id, native_id, body_text, body_hash, occurred_at
                 FROM source_payloads WHERE source_type = 'mail' AND deleted = 0
                 ORDER BY rowid ASC",
            )
            .map_err(err_detail)?;
        let payloads = stmt
            .query_map([], |row| {
                Ok((
                    row.get::<_, String>(0)?,
                    row.get::<_, String>(1)?,
                    row.get::<_, String>(2)?,
                    row.get::<_, String>(3)?,
                    row.get::<_, i64>(4)?,
                ))
            })
            .map_err(err_detail)?
            .collect::<Result<Vec<_>, _>>()
            .map_err(err_detail)?;
        drop(stmt);
        for (source_id, native_id, body_text, body_hash, occurred_at) in payloads {
            let sender: Option<String> = tx
                .query_row(
                    "SELECT sender FROM mail_messages WHERE message_id = ?1",
                    params![source_id],
                    |row| row.get(0),
                )
                .optional()
                .map_err(err_detail)?;
            let Some(sender) = sender else {
                continue;
            };
            let Some(sender_entity) = resolve_mail_sender_entity(
                &tx, &sender, "mail", &source_id, &native_id, now, origin_device_id,
            )?
            else {
                report.promise_edges_skipped_no_sender += 1;
                continue;
            };
            let Some(owner_id) = &owner_entity else {
                report.promise_edges_skipped_no_owner += 1;
                continue;
            };
            for hit in extract_promises(&body_text, occurred_at) {
                let chunk_id =
                    chunk_id_for_sentence(&body_text, &hit.snippet, "mail", &source_id);
                if insert_promise_edge(
                    &tx,
                    &sender_entity,
                    owner_id,
                    &hit,
                    occurred_at,
                    "mail",
                    &source_id,
                    &body_hash,
                    chunk_id.as_deref(),
                    now,
                    origin_device_id,
                )?
                .is_some()
                {
                    report.promise_edges_created += 1;
                }
            }
        }
    }
    // (c) Schedule edges from existing events.
    {
        let mut stmt = tx
            .prepare(
                "SELECT event_id, start_ms, end_ms, notes_hash FROM calendar_events
                 ORDER BY rowid ASC",
            )
            .map_err(err_detail)?;
        let events = stmt
            .query_map([], |row| {
                Ok((
                    row.get::<_, String>(0)?,
                    row.get::<_, i64>(1)?,
                    row.get::<_, i64>(2)?,
                    row.get::<_, String>(3)?,
                ))
            })
            .map_err(err_detail)?
            .collect::<Result<Vec<_>, _>>()
            .map_err(err_detail)?;
        drop(stmt);
        for (event_id, start_ms, end_ms, notes_hash) in events {
            // The edge evidence hash is the event row's
            // notes hash (same anchor as the create and
            // sync paths — not the search payload hash,
            // which the R1 index freeze leaves stale on
            // reschedule).
            if insert_scheduled_edge(&tx, &event_id, start_ms, end_ms, &notes_hash, now, origin_device_id)?
                .is_some()
            {
                report.schedule_edges_created += 1;
            }
        }
    }
    tx.commit().map_err(err_detail)?;
    Ok(report)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn open_test_db() -> Connection {
        let mut conn = Connection::open_in_memory().expect("in-memory db");
        apply_migrations(&mut conn).expect("migrate");
        assert_eq!(schema_version(&conn).expect("version"), 28);
        conn
    }

    #[test]
    fn normalization_unifies_three_writings() {
        assert_eq!(normalize_email("  Ada@Example.COM "), "ada@example.com");
        // One number, three writings, one identity.
        assert_eq!(normalize_phone("+86 138 1234 5678"), "13812345678");
        assert_eq!(normalize_phone("138-1234-5678"), "13812345678");
        assert_eq!(normalize_phone("(138)12345678"), "13812345678");
        assert_eq!(normalize_phone("0086-138-1234-5678"), "13812345678");
        // A landline keeps its digits (no country code).
        assert_eq!(normalize_phone("010-12345678"), "01012345678");
        // 86 + 11 digits is the country code: stripped.
        assert_eq!(normalize_phone("8613812345678"), "13812345678");
        // An 11-digit number starting with 86 is local.
        assert_eq!(normalize_phone("86123456789"), "86123456789");
    }

    #[test]
    fn extract_email_handles_name_and_bare_forms() {
        assert_eq!(
            extract_email("张三 <zhangsan@example.com>"),
            Some("zhangsan@example.com".to_string())
        );
        assert_eq!(
            extract_email("zhangsan@example.com"),
            Some("zhangsan@example.com".to_string())
        );
        assert_eq!(extract_email("张三"), None);
        assert_eq!(extract_email("13812345678"), None);
        assert_eq!(extract_email("not-an-email@"), None);
    }

    #[test]
    fn uuid_ids_are_v4_shaped() {
        let id = new_entity_id();
        assert_eq!(id.len(), 36);
        assert_eq!(id.chars().filter(|c| *c == '-').count(), 4);
        assert_eq!(id.chars().nth(14), Some('4'));
        assert_ne!(id, new_entity_id());
        assert_ne!(new_edge_id(), new_edge_id());
    }

    #[test]
    fn same_email_two_cards_unify_and_display_prefers_fuller_card() {
        let mut conn = open_test_db();
        let tx = conn.transaction().expect("tx");
        let now = 1000i64;
        let first = resolve_contact_entity(
            &tx, "Ada", "", "", &[], &["ada@example.com".to_string()],
            "contacts", "contact-1", "n1", now, now, "mac-local",
        )
        .expect("first card");
        assert_eq!(first.entity_ids.len(), 1);
        assert!(first.created_entity.is_some());
        let second = resolve_contact_entity(
            &tx, "Ada Lovelace", "Analytical", "CTO",
            &["13812345678".to_string()], &["ADA@example.com".to_string()],
            "contacts", "contact-2", "n2", now + 10, now + 10, "mac-local",
        )
        .expect("second card");
        assert_eq!(second.entity_ids, first.entity_ids);
        assert!(!second.conflict);
        assert!(second.created_entity.is_none());
        assert_eq!(second.identifiers_added, 1);
        let detail = get_entity_detail(&tx, &first.entity_ids[0], now + 10)
            .expect("detail")
            .expect("entity");
        assert_eq!(detail.entity.display_name, "Ada Lovelace");
        assert_eq!(detail.entity.organization, "Analytical");
        assert_eq!(detail.identifiers.len(), 2);
        assert_eq!(detail.links.len(), 2);
        tx.commit().expect("commit");
    }

    #[test]
    fn same_phone_two_cards_unify() {
        let mut conn = open_test_db();
        let tx = conn.transaction().expect("tx");
        let first = resolve_contact_entity(
            &tx, "Bob", "", "", &["138-1234-5678".to_string()], &[],
            "contacts", "contact-1", "n1", 1000, 1000, "mac-local",
        )
        .expect("first");
        let second = resolve_contact_entity(
            &tx, "Robert", "", "", &["+86 138 1234 5678".to_string()], &[],
            "contacts", "contact-2", "n2", 1010, 1010, "mac-local",
        )
        .expect("second");
        assert_eq!(second.entity_ids, first.entity_ids);
        tx.commit().expect("commit");
    }

    #[test]
    fn conflicting_identifiers_link_both_without_merging() {
        let mut conn = open_test_db();
        let tx = conn.transaction().expect("tx");
        let a = resolve_contact_entity(
            &tx, "Ada", "", "", &[], &["ada@example.com".to_string()],
            "contacts", "contact-1", "n1", 1000, 1000, "mac-local",
        )
        .expect("a");
        let b = resolve_contact_entity(
            &tx, "Bo", "", "", &["13812345678".to_string()], &[],
            "contacts", "contact-2", "n2", 1000, 1000, "mac-local",
        )
        .expect("b");
        assert_ne!(a.entity_ids, b.entity_ids);
        // One card carrying both identifiers: conflict.
        let clash = resolve_contact_entity(
            &tx, "Ada Bo", "", "", &["13812345678".to_string()],
            &["ada@example.com".to_string()],
            "contacts", "contact-3", "n3", 1010, 1010, "mac-local",
        )
        .expect("clash");
        assert!(clash.conflict);
        assert_eq!(clash.entity_ids.len(), 2);
        assert!(clash.created_entity.is_none());
        // Both entities still exist, separately.
        let detail_a = get_entity_detail(&tx, &a.entity_ids[0], 1010)
            .expect("a")
            .expect("a row");
        let detail_b = get_entity_detail(&tx, &b.entity_ids[0], 1010)
            .expect("b")
            .expect("b row");
        assert_eq!(detail_a.links.len(), 2);
        assert_eq!(detail_b.links.len(), 2);
        assert!(detail_a.links.iter().any(|l| l.conflict));
        tx.commit().expect("commit");
    }

    #[test]
    fn similar_names_without_shared_identifier_do_not_unify() {
        let mut conn = open_test_db();
        let tx = conn.transaction().expect("tx");
        let a = resolve_contact_entity(
            &tx, "Ada Lovelace", "", "", &[], &["ada@example.com".to_string()],
            "contacts", "contact-1", "n1", 1000, 1000, "mac-local",
        )
        .expect("a");
        let b = resolve_contact_entity(
            &tx, "Ada Lovelace", "", "", &[], &["ada2@example.com".to_string()],
            "contacts", "contact-2", "n2", 1000, 1000, "mac-local",
        )
        .expect("b");
        assert_ne!(a.entity_ids, b.entity_ids);
        tx.commit().expect("commit");
    }

    #[test]
    fn scheduled_edge_supersede_and_valid_only_query() {
        let mut conn = open_test_db();
        let tx = conn.transaction().expect("tx");
        let first = insert_scheduled_edge(&tx, "ev-1", 1000, 2000, "hash", 500, "mac-local")
            .expect("first")
            .expect("inserted");
        // Idempotent: a live edge already exists.
        assert!(insert_scheduled_edge(&tx, "ev-1", 1000, 2000, "hash", 500, "mac-local")
            .expect("again")
            .is_none());
        // Reschedule: supersede, then insert the new edge.
        assert_eq!(supersede_scheduled_edges(&tx, "ev-1", 1500).expect("supersede"), 1);
        let second = insert_scheduled_edge(&tx, "ev-1", 3000, 4000, "hash", 1500, "mac-local")
            .expect("second")
            .expect("inserted");
        assert_ne!(first, second);
        // The new edge is valid from its start (3000),
        // so "currently valid" is queried at 3500: the old
        // edge is superseded, the new one is visible.
        let rows: Vec<EdgeRow> = {
            let mut stmt = tx
                .prepare(&format!(
                    "SELECT {EDGE_COLS} FROM bitemporal_edges
                     WHERE subject_id = 'ev-1' AND {}",
                    valid_edge_predicate()
                ))
                .expect("prepare");
            stmt.query_map(params![3500, 3500], edge_from_row)
                .expect("query")
                .collect::<Result<Vec<_>, _>>()
                .expect("rows")
        };
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].edge_id, second);
        assert_eq!(rows[0].valid_at, 3000);
        tx.commit().expect("commit");
    }

    #[test]
    fn source_rewrite_supersedes_bound_edges() {
        let mut conn = open_test_db();
        let tx = conn.transaction().expect("tx");
        let edge = insert_edge(
            &tx,
            &NewEdge {
                edge_type: "promised_to_send",
                subject_kind: "entity",
                subject_id: "ent-a",
                object_kind: "entity",
                object_id: "ent-b",
                due_ms: None,
                end_ms: None,
                status: "candidate",
                valid_at: 1000,
                source_type: "mail",
                source_id: "mail-1",
                body_hash: "hash",
                chunk_id: None,
                snippet: None,
                rule_id: "promise-will-send",
                rule_version: "1",
                effect_id: "",
            },
            1000,
            "mac-local",
        )
        .expect("insert");
        assert_eq!(
            supersede_edges_for_source(&tx, "mail", "mail-1", 2000).expect("supersede"),
            1
        );
        let row: EdgeRow = tx
            .query_row(
                &format!("SELECT {EDGE_COLS} FROM bitemporal_edges WHERE edge_id = ?1"),
                params![edge],
                edge_from_row,
            )
            .expect("row");
        assert_eq!(row.invalid_at, Some(2000));
        assert_eq!(row.expired_at, Some(2000));
        tx.commit().expect("commit");
    }

    /// Q-R2-07 (a): no physical DELETE of the R2
    /// tables anywhere in `crates/` or `services/`.
    /// The needle is built at runtime so the literal
    /// never appears in this file (a self-hit would
    /// fail the test); whole-line comments are
    /// skipped (the CI #198 lesson: comments match
    /// grep too).
    #[test]
    fn no_physical_delete_of_r2_tables() {
        let root = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("../..");
        let tables = [
            "personal_entities",
            "entity_identifiers",
            "entity_links",
            "bitemporal_edges",
        ];
        let mut hits: Vec<String> = Vec::new();
        fn walk(dir: &std::path::Path, hits: &mut Vec<String>, tables: &[&str]) {
            let Ok(entries) = std::fs::read_dir(dir) else {
                return;
            };
            for entry in entries.flatten() {
                let path = entry.path();
                if path.is_dir() {
                    if path.file_name().map(|n| n == "target").unwrap_or(false) {
                        continue;
                    }
                    walk(&path, hits, tables);
                } else if path.extension().map(|e| e == "rs").unwrap_or(false) {
                    let Ok(text) = std::fs::read_to_string(&path) else {
                        continue;
                    };
                    for (n, line) in text.lines().enumerate() {
                        if line.trim_start().starts_with("//") {
                            continue;
                        }
                        for table in tables {
                            let needle = format!("DELETE FROM {table}");
                            if line.contains(&needle) {
                                hits.push(format!("{}:{}: {}", path.display(), n + 1, line.trim()));
                            }
                        }
                    }
                }
            }
        }
        for sub in ["crates", "services"] {
            walk(&root.join(sub), &mut hits, &tables);
        }
        assert!(
            hits.is_empty(),
            "physical DELETE of R2 tables found: {hits:?}"
        );
    }
}
