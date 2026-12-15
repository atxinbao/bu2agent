//! B2-2 (Q-B2-02/10/11/12/13/14): owner challenges —
//! one-time 6-digit verification codes.
//!
//! One `owner_challenges` row per issued challenge, one
//! `owner_challenge.created` event in the SAME
//! transaction (the `mail_send.rs` `record_sent`
//! pattern: row + event in one tx). The row is the fact
//! source; the event is a redacted audit summary
//! (`challenge_id` / `candidate_id` / `address_hash`
//! only — never the code, never the address), so
//! challenges have NO fold arm (the D1-6a `mail.synced`
//! precedent: the fold only covers the seven
//! serialization kinds).
//!
//! Privacy (red line 7 + §11 red line 14): the table
//! stores `code_hash` (sha256 of the 6-digit code) and
//! `address_hash` (sha256 of the candidate address) —
//! the code itself lives only in the issuing request's
//! memory and in the recipient's mailbox, never in a
//! table, event, log, response, or digest input. The
//! `owner_challenge.verified` event carries the same
//! three whitelisted fields.
//!
//! Delivery reuses the 6b-1 send: the create route
//! calls `MailSource::send` and records the delivery
//! with `mail_send::record_sent` under a derived
//! idempotency key (`challenge-create:<key>`), so the
//! send is the same fact row + `mail.sent` event as a
//! direct send, never a second send path.
//!
//! Idempotency (Q-B2-16 shape, adapted): the challenge
//! row itself carries no idempotency key — the Effect
//! triple ("mail-owner", "challenge-create",
//! idempotency_key) is the replay key. The create route
//! looks a succeeded Effect with that scope up before
//! planning; same key + same content replays the
//! original row, same key + different content is a 409.
//!
//! Challenge ids are `challenge-N` (max-suffix + 1
//! inside the write transaction — the `sent-N`
//! precedent in `mail_send.rs`). Expiry is judged at
//! read time (`now > expires_ms` is expired); no
//! sweeper (timed consumption is A1, not this batch).
//! A new challenge supersedes the candidate's older
//! pending challenges in the same transaction
//! (Q-B2-13: one live challenge per candidate).

use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{SystemTime, UNIX_EPOCH};

use rusqlite::{params, Connection, OptionalExtension, Transaction};
use serde::{Deserialize, Serialize};

use bu2_agent_runtime::operation_binding::sha256_hex;
use crate::sqlite_store::{append_event, canonical_json, id_suffix, now_ms};

fn err(detail: impl std::fmt::Display) -> String {
    format!("sqlite: {detail}")
}

/// Challenge validity (Q-B2-02 (a) + Q-B2-12 (a)):
/// 10 minutes from issue. The same 10 minutes bounds
/// the verified authorization window below — one clock
/// for both, two constants so a later batch can move
/// either without touching the other.
pub const CHALLENGE_TTL_MS: i64 = 10 * 60 * 1000;
/// How long a verified challenge authorizes that
/// candidate's mailbox writes (Q-B2-12 (a)): 10
/// minutes from `verified_ms`, then re-verify. The
/// `verified` flag is not persistent.
pub const CHALLENGE_AUTH_WINDOW_MS: i64 = 10 * 60 * 1000;
/// Wrong-code attempts before the challenge locks
/// (Q-B2-02 (a)): 3.
pub const CHALLENGE_MAX_ATTEMPTS: i64 = 3;

/// One owner challenge (B2-2 LOCAL DEFINITION, plan
/// §4.4 + one column the brief's list omits:
/// `verified_ms` is nullable and set only by a
/// successful verify — the approved verify response
/// (`{challenge_id, candidate_id, status: "verified",
/// verified_ms}`) and the verify readback both need it
/// stored, not derived from the event log).
/// `challenge_id` is `challenge-N` (a distinct shape
/// from `mail-N` / `sent-N` / `mbox-N`, so the id
/// spaces can never collide). `code_hash` is
/// sha256(code); the code itself is never stored.
/// `address_hash` is sha256(address); the address
/// itself is never stored. `status` is one of
/// pending / verified / expired / consumed; only the
/// first three are written by B2-2 — `consumed` is
/// reserved for a later batch that spends a verified
/// challenge (B2-3's gate is a read-time check, not a
/// spend). `policy_version` is the current Policy
/// version at write time, for the Mandate audit trail
/// (Q-D1-6b-23).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct OwnerChallengeRow {
    pub challenge_id: String,
    pub candidate_id: String,
    pub address_hash: String,
    pub code_hash: String,
    pub status: String,
    pub attempts: i64,
    pub max_attempts: i64,
    pub expires_ms: i64,
    pub verified_ms: Option<i64>,
    pub effect_id: String,
    pub policy_version: String,
    pub created_ms: i64,
    pub origin_device_id: String,
}

fn challenge_from_row(row: &rusqlite::Row<'_>) -> rusqlite::Result<OwnerChallengeRow> {
    Ok(OwnerChallengeRow {
        challenge_id: row.get(0)?,
        candidate_id: row.get(1)?,
        address_hash: row.get(2)?,
        code_hash: row.get(3)?,
        status: row.get(4)?,
        attempts: row.get(5)?,
        max_attempts: row.get(6)?,
        expires_ms: row.get(7)?,
        verified_ms: row.get(8)?,
        effect_id: row.get(9)?,
        policy_version: row.get(10)?,
        created_ms: row.get(11)?,
        origin_device_id: row.get(12)?,
    })
}

const CHALLENGE_COLS: &str = "challenge_id, candidate_id, address_hash, code_hash, status, attempts, max_attempts, expires_ms, verified_ms, effect_id, policy_version, created_ms, origin_device_id";

/// sha256 of the 6-digit code. The code itself is never
/// hashed twice or stored — this hash is the only form
/// that ever leaves request memory.
pub fn challenge_code_hash(code: &str) -> String {
    sha256_hex(code.as_bytes())
}

/// sha256 of the candidate address. The address itself
/// is never stored.
pub fn challenge_address_hash(address: &str) -> String {
    sha256_hex(address.as_bytes())
}

/// The delivery email subject (LOCAL DEFINITION). No
/// secret in the subject: the code travels in the body
/// only.
pub fn challenge_subject() -> &'static str {
    "bu2agent 所有权验证码"
}

/// The delivery email body (LOCAL DEFINITION). The code
/// is the only secret in it; the body itself is never
/// stored — only its hash, in the `sent_messages` row.
pub fn challenge_body(code: &str) -> String {
    format!("您的 bu2agent 所有权验证码是 {code}，10 分钟内有效。请勿将验证码告诉他人。")
}

/// The `sent_messages` idempotency key for a challenge
/// delivery (LOCAL DEFINITION): the challenge's own key,
/// namespaced so a delivery can never collide with a
/// direct send that happens to reuse the same key
/// string. The challenge-create Effect still carries
/// the bare key as its scope.
pub fn challenge_send_key(idempotency_key: &str) -> String {
    format!("challenge-create:{idempotency_key}")
}

static CODE_COUNTER: AtomicU64 = AtomicU64::new(0);

/// One 6-digit code, `100000`–`999999` (no leading
/// zero, so the code is always six characters as typed).
///
/// No `rand` dependency: the entropy is wall-clock
/// nanoseconds + process id + a process counter + an
/// ASLR stack address, hashed with SHA-256. The code
/// space is 900,000 values, each challenge allows 3
/// attempts in 10 minutes, and the code is delivered
/// only to the candidate's own mailbox — guessing is
/// bounded by the attempt cap, not by the entropy
/// source.
pub fn generate_challenge_code() -> String {
    let counter = CODE_COUNTER.fetch_add(1, Ordering::SeqCst);
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_nanos())
        .unwrap_or(0);
    let stack_addr = &counter as *const u64 as usize;
    let seed = format!("{nanos}:{}:{counter}:{stack_addr}", std::process::id());
    let hash = sha256_hex(seed.as_bytes());
    let n = u32::from_str_radix(&hash[..8], 16).unwrap_or(0) % 900_000 + 100_000;
    format!("{n:06}")
}

/// The `owner_challenge.*` event payload: ids and the
/// address hash only. `verified_ms` is deliberately
/// absent (the brief's three-field whitelist); the row
/// carries the timestamp.
fn challenge_payload(row: &OwnerChallengeRow) -> String {
    canonical_json(&serde_json::json!({
        "challenge_id": row.challenge_id,
        "candidate_id": row.candidate_id,
        "address_hash": row.address_hash,
    }))
}

fn next_challenge_number_tx(tx: &Transaction) -> Result<u64, String> {
    let mut stmt = tx
        .prepare("SELECT challenge_id FROM owner_challenges")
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

/// Record one issued challenge in a single transaction:
/// the `challenge-N` row + one
/// `owner_challenge.created` event. The candidate's
/// older pending challenges are superseded to expired
/// in the same transaction (Q-B2-13) — silently: the
/// new row + its created event are the audit trail, and
/// the old rows' status change is visible in the table.
/// The caller passes the Effect id the row belongs to;
/// the Effect itself is finished by the caller after
/// this returns (row first, then terminal transition —
/// a succeeded Effect must never exist without its fact
/// row).
#[allow(clippy::too_many_arguments)]
pub fn record_challenge(
    conn: &mut Connection,
    candidate_id: &str,
    address_hash: &str,
    code_hash: &str,
    expires_ms: i64,
    effect_id: &str,
    policy_version: &str,
    origin_device_id: &str,
) -> Result<OwnerChallengeRow, String> {
    let tx = conn.transaction().map_err(err)?;
    // Q-B2-13: one live challenge per candidate — the
    // older pending ones expire now, in the same tx.
    tx.execute(
        "UPDATE owner_challenges SET status = 'expired' WHERE candidate_id = ?1 AND status = 'pending'",
        params![candidate_id],
    )
    .map_err(err)?;
    let next = next_challenge_number_tx(&tx)?;
    let now = now_ms() as i64;
    let row = OwnerChallengeRow {
        challenge_id: format!("challenge-{next}"),
        candidate_id: candidate_id.to_string(),
        address_hash: address_hash.to_string(),
        code_hash: code_hash.to_string(),
        status: "pending".to_string(),
        attempts: 0,
        max_attempts: CHALLENGE_MAX_ATTEMPTS,
        expires_ms,
        verified_ms: None,
        effect_id: effect_id.to_string(),
        policy_version: policy_version.to_string(),
        created_ms: now,
        origin_device_id: origin_device_id.to_string(),
    };
    tx.execute(
        &format!(
            "INSERT INTO owner_challenges ({CHALLENGE_COLS})
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13)"
        ),
        params![
            row.challenge_id,
            row.candidate_id,
            row.address_hash,
            row.code_hash,
            row.status,
            row.attempts,
            row.max_attempts,
            row.expires_ms,
            row.verified_ms,
            row.effect_id,
            row.policy_version,
            row.created_ms,
            row.origin_device_id,
        ],
    )
    .map_err(err)?;
    append_event(
        &tx,
        "mail-owner",
        &row.challenge_id,
        "owner_challenge.created",
        &challenge_payload(&row),
        origin_device_id,
        now,
        1,
    )?;
    tx.commit().map_err(err)?;
    Ok(row)
}

/// One challenge row by local id.
pub fn get_challenge(
    conn: &Connection,
    challenge_id: &str,
) -> Result<Option<OwnerChallengeRow>, String> {
    conn.query_row(
        &format!("SELECT {CHALLENGE_COLS} FROM owner_challenges WHERE challenge_id = ?1"),
        params![challenge_id],
        challenge_from_row,
    )
    .optional()
    .map_err(err)
}

/// One challenge row by the Effect that issued it (the
/// create replay lookup: the Effect triple carries the
/// idempotency key as its scope).
pub fn get_challenge_by_effect(
    conn: &Connection,
    effect_id: &str,
) -> Result<Option<OwnerChallengeRow>, String> {
    conn.query_row(
        &format!("SELECT {CHALLENGE_COLS} FROM owner_challenges WHERE effect_id = ?1"),
        params![effect_id],
        challenge_from_row,
    )
    .optional()
    .map_err(err)
}

/// Record one failed verify attempt: `attempts` + 1,
/// and the challenge locks (status expired) once
/// `attempts` reaches `max_attempts`. No event: the
/// row's counter is the audit, and the brief names only
/// the created + verified events. A failed attempt
/// burns no Effect and no approval (the 6b-1 digest
/// mismatch precedent: a content mismatch leaves no
/// orphaned planned row).
pub fn record_failed_attempt(
    conn: &mut Connection,
    challenge_id: &str,
) -> Result<OwnerChallengeRow, String> {
    let tx = conn.transaction().map_err(err)?;
    let Some(mut row) = tx
        .query_row(
            &format!("SELECT {CHALLENGE_COLS} FROM owner_challenges WHERE challenge_id = ?1"),
            params![challenge_id],
            challenge_from_row,
        )
        .optional()
        .map_err(err)?
    else {
        return Err(format!("sqlite: unknown challenge {challenge_id}"));
    };
    row.attempts += 1;
    if row.attempts >= row.max_attempts {
        row.status = "expired".to_string();
    }
    tx.execute(
        "UPDATE owner_challenges SET attempts = ?1, status = ?2 WHERE challenge_id = ?3",
        params![row.attempts, row.status, row.challenge_id],
    )
    .map_err(err)?;
    tx.commit().map_err(err)?;
    Ok(row)
}

/// Mark a challenge verified: status + `verified_ms`,
/// one `owner_challenge.verified` event, same
/// transaction. The caller re-reads the returned row
/// as the verify readback (status verified +
/// `verified_ms` present) before finishing the Effect.
/// A challenge that is no longer pending (a concurrent
/// verify won the race) fails here — the route maps it
/// to 409 `challenge_consumed`, never a second verify.
pub fn mark_verified(
    conn: &mut Connection,
    challenge_id: &str,
    verified_ms: i64,
    origin_device_id: &str,
) -> Result<OwnerChallengeRow, String> {
    let tx = conn.transaction().map_err(err)?;
    let Some(mut row) = tx
        .query_row(
            &format!("SELECT {CHALLENGE_COLS} FROM owner_challenges WHERE challenge_id = ?1"),
            params![challenge_id],
            challenge_from_row,
        )
        .optional()
        .map_err(err)?
    else {
        return Err(format!("sqlite: unknown challenge {challenge_id}"));
    };
    if row.status != "pending" {
        return Err(format!(
            "sqlite: challenge {challenge_id} is {} (not pending)",
            row.status
        ));
    }
    row.status = "verified".to_string();
    row.verified_ms = Some(verified_ms);
    tx.execute(
        "UPDATE owner_challenges SET status = ?1, verified_ms = ?2 WHERE challenge_id = ?3",
        params![row.status, row.verified_ms, row.challenge_id],
    )
    .map_err(err)?;
    append_event(
        &tx,
        "mail-owner",
        &row.challenge_id,
        "owner_challenge.verified",
        &challenge_payload(&row),
        origin_device_id,
        verified_ms,
        1,
    )?;
    tx.commit().map_err(err)?;
    Ok(row)
}

/// The B2-3/B2-4 gate helper (Q-B2-04 (a)): true when
/// the candidate has a challenge verified within the
/// authorization window (`verified_ms` no more than
/// `CHALLENGE_AUTH_WINDOW_MS` ago). Read-time judged —
/// the row stays `verified` past the window; only this
/// helper decides whether it still authorizes a write.
pub fn has_verified_challenge(
    conn: &Connection,
    candidate_id: &str,
    now_ms: i64,
) -> Result<bool, String> {
    let count: i64 = conn
        .query_row(
            "SELECT COUNT(*) FROM owner_challenges
             WHERE candidate_id = ?1 AND status = 'verified'
               AND verified_ms IS NOT NULL AND verified_ms <= ?2
               AND (?2 - verified_ms) <= ?3",
            params![candidate_id, now_ms, CHALLENGE_AUTH_WINDOW_MS],
            |row| row.get(0),
        )
        .map_err(err)?;
    Ok(count > 0)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn generated_codes_are_six_digits() {
        for _ in 0..100 {
            let code = generate_challenge_code();
            assert_eq!(code.len(), 6, "code: {code}");
            assert!(
                code.bytes().all(|b| b.is_ascii_digit()),
                "code: {code}"
            );
            assert!(
                !code.starts_with('0'),
                "no leading zero: {code}"
            );
        }
    }

    #[test]
    fn generated_codes_vary() {
        let codes: std::collections::HashSet<String> =
            (0..100).map(|_| generate_challenge_code()).collect();
        assert!(
            codes.len() > 90,
            "codes must vary: only {} distinct in 100 draws",
            codes.len()
        );
    }

    #[test]
    fn code_and_address_hashes_are_plain_sha256() {
        // Expected values computed with python hashlib
        // BEFORE writing this test, never copied from
        // code output.
        assert_eq!(
            challenge_code_hash("123456"),
            "8d969eef6ecad3c29a3a629280e686cf0c3f5d5a86aff3ca12020c923adc6c92"
        );
        assert_eq!(
            challenge_address_hash("apple@example.invalid"),
            "75a6e12b16afc42e6cb4028bdd1fda91d954ab632021530099d6054a00b94ce4"
        );
    }
}
