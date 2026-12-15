//! Server-computed operation binding for the unified file execution path.
//!
//! The public approval flow used to check only tool and status, so an
//! approved write could be replayed with different content, and the
//! same approval could execute any number of times. The unified path
//! closes both holes: the server computes a digest from the exact
//! execution parameters at approval time and again at execution time,
//! and the two digests must match before a single-use consumption.
//!
//! Both sides call the same digest functions below, so approval and
//! execution can never drift apart. A client-supplied hash is never
//! trusted: the server hashes the bytes it actually received.
//!
//! Path rules are the single normalization both approval families
//! share (rooted, parent, backslash and prefix paths are rejected;
//! normal components are rejoined with `/`). Phase 2 (Q5) merged
//! the loop engine's copy into this function: the loop module now
//! delegates here, keeping only its fs.list empty-path allowance.
//! Parity tests in both modules guard the shared rules.

use std::collections::BTreeMap;
use std::path::{Component, Path};

use sha2::{Digest, Sha256};

/// Normalize a client-supplied relative path with the loop engine's
/// rules. Returns `None` for anything that is not a plain relative
/// path inside the file root.
pub fn normalize_path(raw: &str) -> Option<String> {
    if raw.contains(['\0', '\\'])
        || Path::new(raw).has_root()
        || Path::new(raw)
            .components()
            .any(|c| matches!(c, Component::ParentDir | Component::Prefix(_)))
    {
        return None;
    }
    let path = Path::new(raw)
        .components()
        .filter_map(|c| match c {
            Component::Normal(s) => Some(s.to_string_lossy().into_owned()),
            _ => None,
        })
        .collect::<Vec<_>>()
        .join("/");
    if path.is_empty() || path.len() > 4096 {
        return None;
    }
    Some(path)
}

/// Lowercase hex SHA-256 of raw bytes.
pub fn sha256_hex(data: &[u8]) -> String {
    format!("{:x}", Sha256::digest(data))
}

/// AO-6 (Q-AO6-03c): the runtime-library deny set — file
/// paths the loop may never write, even with an approval.
/// The two entries are the approved set, named one by one;
/// do not widen it to the whole repository without a new
/// approval (Q-AO6-03's wide alternative was not taken).
/// Paths are compared against the normalized form
/// (`normalize_path` above: no `..`, no backslash, no
/// absolute path, components rejoined with `/`).
pub const RUNTIME_LIBRARY_PREFIXES: &[&str] =
    &["services/mock-gateway/src", "apps/shell/src-tauri/src"];

/// AO-6 (Q-AO6-03c): true when the (already normalized)
/// path names the runtime library itself or anything under
/// it. A path that fails normalization is not denied here —
/// `normalize_path` rejects it upstream, and the dispatch's
/// `resolve_file` rejects it downstream.
pub fn is_runtime_library_path(path: &str) -> bool {
    let normalized = normalize_path(path).unwrap_or_else(|| path.to_string());
    RUNTIME_LIBRARY_PREFIXES
        .iter()
        .any(|prefix| normalized == *prefix || normalized.starts_with(&format!("{prefix}/")))
}

/// D1-6a: ISO8601 / RFC3339 timestamps without a date
/// crate (the workspace has no chrono/time dependency,
/// and this batch must not add one for two small
/// conversions). The mail sync and the calendar backend
/// both need epoch milliseconds: Mail's display dates
/// and EventKit's ISO8601 strings.
///
/// `iso8601_to_ms` parses `YYYY-MM-DDTHH:MM:SS[.fff]`
/// with a `Z` or `±HH:MM` offset (a space may replace
/// the `T`; a missing offset means UTC). Anything else
/// returns 0 — callers treat 0 as "unknown date", never
/// as 1970-01-01 (AppleScript's locale display dates,
/// for example, do not parse and land at 0 by design).
///
/// `ms_to_iso8601_utc` formats epoch milliseconds as
/// UTC `YYYY-MM-DDTHH:MM:SS.mmmZ`. Both use Howard
/// Hinnant's civil-date algorithms (days-from-civil /
/// civil-from-days), which are exact for the proleptic
/// Gregorian calendar on either side of the epoch.
pub fn iso8601_to_ms(value: &str) -> i64 {
    let bytes = value.as_bytes();
    if bytes.len() < 19 {
        return 0;
    }
    let num = |from: usize, len: usize| -> Option<i64> {
        value.get(from..from + len)?.parse::<i64>().ok()
    };
    if bytes[4] != b'-' || bytes[7] != b'-' || (bytes[10] != b'T' && bytes[10] != b' ') || bytes[13] != b':' || bytes[16] != b':' {
        return 0;
    }
    let (year, month, day, hour, minute, second) = match (
        num(0, 4),
        num(5, 2),
        num(8, 2),
        num(11, 2),
        num(14, 2),
        num(17, 2),
    ) {
        (Some(y), Some(mo), Some(d), Some(h), Some(mi), Some(s)) => (y, mo, d, h, mi, s),
        _ => return 0,
    };
    if !(1..=12).contains(&month)
        || !(1..=31).contains(&day)
        || hour > 23
        || minute > 59
        || second > 60
    {
        return 0;
    }
    // Fractional seconds and the zone designator follow
    // the seconds; the zone is `Z` or `±HH:MM`.
    let mut idx = 19;
    let mut millis: i64 = 0;
    if idx < bytes.len() && bytes[idx] == b'.' {
        let start = idx + 1;
        let mut end = start;
        while end < bytes.len() && bytes[end].is_ascii_digit() {
            end += 1;
        }
        if end == start {
            return 0;
        }
        let digits = &value[start..end];
        let scale = 10i64.pow((3usize.saturating_sub(digits.len())) as u32);
        let frac: i64 = digits.parse().ok().unwrap_or(0);
        millis = if digits.len() >= 3 {
            frac / 10i64.pow((digits.len() - 3) as u32)
        } else {
            frac * scale
        };
        idx = end;
    }
    let mut offset_ms: i64 = 0;
    if idx < bytes.len() {
        match bytes[idx] {
            b'Z' | b'z' => idx += 1,
            b'+' | b'-' => {
                let sign = if bytes[idx] == b'-' { -1 } else { 1 };
                if bytes.len() < idx + 6 || bytes[idx + 3] != b':' {
                    return 0;
                }
                let (oh, om) = match (num(idx + 1, 2), num(idx + 4, 2)) {
                    (Some(h), Some(m)) => (h, m),
                    _ => return 0,
                };
                if oh > 23 || om > 59 {
                    return 0;
                }
                offset_ms = sign * (oh * 3_600_000 + om * 60_000);
                idx += 6;
            }
            _ => return 0,
        }
    }
    if idx != bytes.len() {
        return 0;
    }
    let days = days_from_civil(year, month as u32, day as u32);
    days * 86_400_000 + hour * 3_600_000 + minute * 60_000 + second * 1000 + millis - offset_ms
}

pub fn ms_to_iso8601_utc(ms: i64) -> String {
    let days = ms.div_euclid(86_400_000);
    let rem = ms.rem_euclid(86_400_000);
    let (year, month, day) = civil_from_days(days);
    let hour = rem / 3_600_000;
    let minute = (rem % 3_600_000) / 60_000;
    let second = (rem % 60_000) / 1000;
    let millis = rem % 1000;
    format!("{year:04}-{month:02}-{day:02}T{hour:02}:{minute:02}:{second:02}.{millis:03}Z")
}

/// Days since 1970-01-01 for a proleptic Gregorian date.
fn days_from_civil(y: i64, m: u32, d: u32) -> i64 {
    let y = if m <= 2 { y - 1 } else { y };
    let era = if y >= 0 { y } else { y - 399 } / 400;
    let yoe = y - era * 400;
    let mp = if m > 2 { m - 3 } else { m + 9 } as i64;
    let doy = (153 * mp + 2) / 5 + d as i64 - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    era * 146097 + doe - 719468
}

/// Proleptic Gregorian date for days since 1970-01-01.
fn civil_from_days(z: i64) -> (i64, u32, u32) {
    let z = z + 719468;
    let era = if z >= 0 { z } else { z - 146096 } / 146097;
    let doe = z - era * 146097;
    let yoe = (doe - doe / 1460 + doe / 36524 - doe / 146096) / 365;
    let y = yoe + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = (doy - (153 * mp + 2) / 5 + 1) as u32;
    let m = if mp < 10 { mp + 3 } else { mp - 9 } as u32;
    (if m <= 2 { y + 1 } else { y }, m, d)
}

/// Q5 unified digest: every approval-bound operation commits to a
/// (tool, mode, params) triple, serialized as one JSON tuple and
/// hashed. `mode` is `Some` for operations whose mode changes the
/// effect (file overwrite vs append, reminder set_completed) and
/// `None` for operations with a single mode (delete, mkdir, rename,
/// export), whose historical shape is the bare (tool, params) pair.
/// All digest functions below delegate here, and the loop engine's
/// `args_digest` is the same function over loop-normalized args, so
/// the two approval families can never drift apart again. A digest
/// is only meaningful next to the tool it was computed for: callers
/// always check tool + digest together.
pub fn operation_digest(
    tool: &str,
    mode: Option<&str>,
    params: &BTreeMap<String, String>,
) -> String {
    let payload = match mode {
        Some(mode) => serde_json::to_string(&(tool, mode, params)).expect("string map"),
        None => serde_json::to_string(&(tool, params)).expect("string map"),
    };
    sha256_hex(payload.as_bytes())
}

/// Digest for a Worker command (P3-C §7): the resolved argv,
/// the working directory and the effective timeout, serialized
/// as one JSON tuple and hashed. The loop planning branch and
/// the run route both compute this from the resolved command,
/// never from a client hash — so an approval for one command
/// can never authorize a different argv, cwd or timeout. The
/// commit message is committed by the argv hash (argv contains
/// `-m <message>`); it appears in plaintext nowhere in the
/// approval record, only as `message_sha256` in the commit
/// Effect's digest inputs (§4.4).
pub fn command_digest(argv: &[String], cwd: &str, timeout_ms: u64) -> String {
    let payload = serde_json::to_string(&(argv, cwd, timeout_ms)).expect("command digest");
    sha256_hex(payload.as_bytes())
}

/// Digest for a file write, computed from the normalized path, the
/// SHA-256 of the decoded content bytes, and the write mode. The
/// mode is part of the digest so an overwrite approval can never be
/// replayed as an append (or the reverse). Returns `None` when the
/// path fails normalization.
pub fn write_digest(path_raw: &str, content: &[u8], append: bool) -> Option<String> {
    let path = normalize_path(path_raw)?;
    let mode = if append { "append" } else { "overwrite" };
    let params = BTreeMap::from([
        ("content_sha256".to_string(), sha256_hex(content)),
        ("path".to_string(), path),
    ]);
    Some(operation_digest("fs.write", Some(mode), &params))
}

/// Digest for a file delete, computed from the normalized path.
/// Returns `None` when the path fails normalization.
pub fn delete_digest(path_raw: &str) -> Option<String> {
    let path = normalize_path(path_raw)?;
    let params = BTreeMap::from([("path".to_string(), path)]);
    Some(operation_digest("fs.delete", None, &params))
}

/// Digest for an idempotent directory creation bound to one path.
pub fn mkdir_digest(path_raw: &str) -> Option<String> {
    let path = normalize_path(path_raw)?;
    let params = BTreeMap::from([("path".to_string(), path)]);
    Some(operation_digest("fs.mkdir", None, &params))
}

/// Digest for moving an entry between two normalized paths.
pub fn rename_digest(from_raw: &str, to_raw: &str) -> Option<String> {
    let from = normalize_path(from_raw)?;
    let to = normalize_path(to_raw)?;
    let params = BTreeMap::from([("from".to_string(), from), ("to".to_string(), to)]);
    Some(operation_digest("fs.rename", None, &params))
}

/// Digest for exporting a root file to one explicit absolute destination.
pub fn export_digest(from_raw: &str, to_raw: &str) -> Option<String> {
    let from = normalize_path(from_raw)?;
    let to = Path::new(to_raw);
    if !to.is_absolute() || to.to_string_lossy().len() > 4096 {
        return None;
    }
    let params = BTreeMap::from([
        ("from".to_string(), from),
        ("to".to_string(), to.to_string_lossy().into_owned()),
    ]);
    Some(operation_digest("fs.export", None, &params))
}

/// Digest for a real mail send (D1-6b-1, Q-D1-6b-22).
/// LOCAL DEFINITION: the digest commits to the sorted,
/// deduplicated recipients (as one hash), the subject
/// hash, and the body hash — raw text lives only in
/// request memory, never in the digest inputs. Both the
/// approval-request path and the send route call this
/// same function over the same normalized inputs, so the
/// two digests can never drift apart. `body_hash` is the
/// caller's sha256 of the body (the body itself is never
/// hashed twice or stored).
pub fn mail_send_digest(to_sorted: &[String], subject: &str, body_hash: &str) -> String {
    let params = BTreeMap::from([
        ("body_hash".to_string(), body_hash.to_string()),
        (
            "recipients_hash".to_string(),
            sha256_hex(to_sorted.join(",").as_bytes()),
        ),
        ("subject_hash".to_string(), sha256_hex(subject.as_bytes())),
    ]);
    operation_digest("mail.send", None, &params)
}

/// Digest for a real iMessage send (MCL-4, plan §6).
/// The digest binding follows the 6b-1 Q-D1-6b-22
/// precedent (no MCL §12 question numbers it — the
/// plan's shared-changes section names this helper).
/// LOCAL DEFINITION:
/// the digest commits to the local thread id and the
/// body hash — raw text lives only in request memory,
/// never in the digest inputs. Both the
/// approval-request path and the send route call this
/// same function over the same inputs, so the two
/// digests can never drift apart. `body_hash` is the
/// caller's sha256 of the body (the body itself is never
/// hashed twice or stored). The thread's native id is
/// NOT in the digest: the local `thread-N` is the
/// stable identity the route resolves, and the native
/// id follows from it.
pub fn imessage_send_digest(thread_id: &str, body_hash: &str) -> String {
    let params = BTreeMap::from([
        ("body_hash".to_string(), body_hash.to_string()),
        ("thread_id".to_string(), thread_id.to_string()),
    ]);
    operation_digest("imessage.send", None, &params)
}

/// Digest for a plan draft (ORC-1, plan §3, Q-ORC-10).
/// LOCAL DEFINITION: the canonical form is the JSON
/// tuple `("plan.draft", {task_id, steps, replan_if})`
/// where `steps` / `replan_if` are the sha256 hexes of
/// the canonical JSON (`canonical_json`: object keys
/// sorted recursively) of the validated step /
/// condition arrays. The route computes it server-side
/// from the validated arrays — a client-supplied digest
/// is never accepted, and the DTO has no digest field.
/// A later batch binds a plan approval to this digest;
/// ORC-1 itself has no approval flow. Callers pass
/// canonical JSON (from `canonical_json`), never raw
/// client text, so two drafts of the same blueprint
/// always hash the same.
pub fn plan_digest(task_id: &str, steps_canonical_json: &str, replan_if_canonical_json: &str) -> String {
    let params = BTreeMap::from([
        (
            "replan_if".to_string(),
            sha256_hex(replan_if_canonical_json.as_bytes()),
        ),
        (
            "steps".to_string(),
            sha256_hex(steps_canonical_json.as_bytes()),
        ),
        ("task_id".to_string(), task_id.to_string()),
    ]);
    operation_digest("plan.draft", None, &params)
}

/// Digest for a real mail delete (D1-6b-3,
/// Q-D1-6b-22). LOCAL DEFINITION: the digest commits
/// to the resolved native id — the message's real
/// identity (the local `mail-N` is only an alias, so it
/// never enters the digest). Both the approval-request
/// path and the delete route call this same function
/// over the same native id, so the two digests can never
/// drift apart. The signature is the plan §6.2 shape.
pub fn mail_delete_digest(native_id: &str) -> String {
    let params = BTreeMap::from([("native_id".to_string(), native_id.to_string())]);
    operation_digest("mail.delete", None, &params)
}

/// Digest for issuing an owner challenge (B2-2,
/// Q-B2-14/21). LOCAL DEFINITION: the digest commits
/// to the candidate id and the client-supplied
/// idempotency key — the code does not exist yet at
/// approval time (it is generated server-side after
/// the approval is consumed), so it can never be part
/// of the digest. Both the approval-request path and
/// the create route call this same function over the
/// same inputs, so the two digests can never drift
/// apart. The signature is the plan §7 shape.
pub fn owner_challenge_create_digest(candidate_id: &str, idempotency_key: &str) -> String {
    let params = BTreeMap::from([
        ("candidate_id".to_string(), candidate_id.to_string()),
        ("idempotency_key".to_string(), idempotency_key.to_string()),
    ]);
    operation_digest("mail-owner.challenge-create", None, &params)
}

/// Digest for verifying an owner challenge (B2-2,
/// Q-B2-14/21). LOCAL DEFINITION: the digest commits
/// to the challenge id and the sha256 of the code the
/// user typed — the code itself never enters the digest
/// inputs (red line 14), only its hash, which the
/// approval-request path receives as `code_hash` (the
/// notes.append `base_body_hash` precedent: a
/// client-presented hash as a digest input). The verify
/// route recomputes the hash from the submitted code,
/// so the two digests match exactly when the typed code
/// is the approved one. Both sides call this same
/// function, so they can never drift apart.
pub fn owner_challenge_verify_digest(challenge_id: &str, code_hash: &str) -> String {
    let params = BTreeMap::from([
        ("challenge_id".to_string(), challenge_id.to_string()),
        ("code_hash".to_string(), code_hash.to_string()),
    ]);
    operation_digest("mail-owner.challenge-verify", None, &params)
}

/// Digest for creating a mail folder (B2-3,
/// Q-B2-14/21/22). LOCAL DEFINITION: the digest commits
/// to the candidate id, the folder-name hash, the
/// parent mailbox id ("" for a top-level folder), and
/// the client-supplied idempotency key. The signature
/// is the brief's shape — `name` arrives as plaintext
/// and is hashed INSIDE this helper (the
/// `mail_send_digest` precedent: it takes the plaintext
/// subject and binds `subject_hash`), so the folder
/// name never lands in the approval record or the
/// Effect row — only its sha256. Both the
/// approval-request path and the create route call this
/// same function over the same normalized inputs
/// (trimmed name, parent id or ""), so the two digests
/// can never drift apart.
pub fn mailbox_create_digest(
    candidate_id: &str,
    name: &str,
    parent_mailbox_id_or_empty: &str,
    idempotency_key: &str,
) -> String {
    let params = BTreeMap::from([
        ("candidate_id".to_string(), candidate_id.to_string()),
        ("idempotency_key".to_string(), idempotency_key.to_string()),
        (
            "name_hash".to_string(),
            sha256_hex(name.as_bytes()),
        ),
        (
            "parent_mailbox_id".to_string(),
            parent_mailbox_id_or_empty.to_string(),
        ),
    ]);
    operation_digest("mailbox.create", None, &params)
}

/// Digest for a real calendar create (D1-6b-2,
/// Q-D1-6b-22). LOCAL DEFINITION: the digest commits
/// to the calendar id, the title hash, the exact
/// start/end milliseconds, the all-day flag, and the
/// location/notes hashes — raw text lives only in
/// request memory, never in the digest inputs. Both the
/// approval-request path and the create route call this
/// same function over the same normalized inputs, so the
/// two digests can never drift apart. The signature is
/// the plan §6.2 shape: hashes in, never plaintext.
#[allow(clippy::too_many_arguments)]
pub fn calendar_create_digest(
    calendar_id: &str,
    title_hash: &str,
    start_ms: i64,
    end_ms: i64,
    all_day: bool,
    location_hash: &str,
    notes_hash: &str,
) -> String {
    let params = BTreeMap::from([
        ("all_day".to_string(), all_day.to_string()),
        ("calendar_id".to_string(), calendar_id.to_string()),
        ("end_ms".to_string(), end_ms.to_string()),
        ("location_hash".to_string(), location_hash.to_string()),
        ("notes_hash".to_string(), notes_hash.to_string()),
        ("start_ms".to_string(), start_ms.to_string()),
        ("title_hash".to_string(), title_hash.to_string()),
    ]);
    operation_digest("calendar.create", None, &params)
}

/// Digest for a real note create (D1-6b-4,
/// Q-D1-6b-22). LOCAL DEFINITION: the digest commits
/// to the folder hash, the name hash, and the body
/// hash — raw text lives only in request memory, never
/// in the digest inputs. Both the approval-request path
/// and the create route call this same function over
/// the same normalized inputs, so the two digests can
/// never drift apart. The signature is the plan §6.2
/// shape: hashes in, never plaintext. The body hash
/// here is sha256 of the REQUEST body; the fact row
/// records the hash of the re-read stored plaintext
/// (which Notes may normalize), so the two hashes can
/// differ — the digest binds the request, the row
/// records the stored truth.
pub fn note_create_digest(folder_hash: &str, name_hash: &str, body_hash: &str) -> String {
    let params = BTreeMap::from([
        ("body_hash".to_string(), body_hash.to_string()),
        ("folder_hash".to_string(), folder_hash.to_string()),
        ("name_hash".to_string(), name_hash.to_string()),
    ]);
    operation_digest("notes.create", None, &params)
}

/// Digest for a real note append (D1-6b-4,
/// Q-D1-6b-22). LOCAL DEFINITION: the digest commits
/// to the note id, the base body hash (the version the
/// approver saw), and the hash of the APPENDED text.
/// `new_body_hash` in the plan's §6.2 signature is the
/// appended-text hash, not the resulting full-body
/// hash: the approving client holds only the base hash
/// (never the plaintext), so the full resulting body is
/// unknowable at approval time. The route recomputes
/// the same digest from the same inputs, and the
/// Evidence readback compares the post-write re-read
/// hash against the fact row.
pub fn note_append_digest(note_id: &str, base_body_hash: &str, new_body_hash: &str) -> String {
    let params = BTreeMap::from([
        ("base_body_hash".to_string(), base_body_hash.to_string()),
        ("new_body_hash".to_string(), new_body_hash.to_string()),
        ("note_id".to_string(), note_id.to_string()),
    ]);
    operation_digest("notes.append", None, &params)
}

/// Digest for a real note delete (D1-6b-4,
/// Q-D1-6b-22). LOCAL DEFINITION: the digest commits
/// to the local note id — the note's stable identity
/// (the native id is only an alias, so it never enters
/// the digest; the mail delete precedent commits to
/// the native id because mail routes are addressed by
/// it, while notes routes are addressed by `note-N`).
/// Both the approval-request path and the delete route
/// call this same function over the same id, so the two
/// digests can never drift apart. The signature is the
/// plan §6.2 shape.
pub fn note_delete_digest(note_id: &str) -> String {
    let params = BTreeMap::from([("note_id".to_string(), note_id.to_string())]);
    operation_digest("notes.delete", None, &params)
}

/// Normalize one contacts text list (MCL-5): trim
/// each value, drop empties, sort, dedupe. The same
/// normalization runs before the digest, before the
/// AppleScript execution, and before storing, so a
/// digest computed from presented fields, from stored
/// fields, or from a live re-read can never drift apart
/// over whitespace or ordering. The phone / email
/// `string_list_hash` precedent is order-independent
/// already; this extends the rule to trimming.
pub fn normalize_contact_strings(values: &[String]) -> Vec<String> {
    let mut out: Vec<String> = values
        .iter()
        .map(|v| v.trim().to_string())
        .filter(|v| !v.is_empty())
        .collect();
    out.sort();
    out.dedup();
    out
}

/// The content hash for one contact's writable fields
/// (MCL-5, plan §6). LOCAL DEFINITION: sha256 of the
/// canonical JSON of the normalized
/// display_name / organization / job_title / phones /
/// emails — the same five fields the write routes and
/// the live re-read compare. Addresses and birthday are
/// NOT in the hash: address / birthday writes are
/// deferred, so their values never change through this
/// batch and must not trip the conflict check. The
/// normalization trims text (a live card whose last
/// name is empty derives its display name with a
/// trailing space — the hash must not see it) and
/// sorts / dedupes the lists. The hash is computed on
/// the fly from the stored row's fields, never stored
/// in its own column: the row is the record, the hash
/// is the comparison key.
pub fn contact_content_hash(
    display_name: &str,
    organization: &str,
    job_title: &str,
    phones: &[String],
    emails: &[String],
) -> String {
    let doc = serde_json::json!({
        "display_name": display_name.trim(),
        "organization": organization.trim(),
        "job_title": job_title.trim(),
        "phones": normalize_contact_strings(phones),
        "emails": normalize_contact_strings(emails),
    });
    sha256_hex(serde_json::to_string(&doc).unwrap_or_default().as_bytes())
}

/// Digest for a real contact create (MCL-5, plan §6).
/// LOCAL DEFINITION: the digest commits to the content
/// hash of the presented fields — the same hash the
/// route compares against a stored row for the
/// idempotency replay. Both the approval-request path
/// and the create route call this same function over
/// the same normalized inputs, so the two digests can
/// never drift apart.
pub fn contact_create_digest(
    display_name: &str,
    organization: &str,
    job_title: &str,
    phones: &[String],
    emails: &[String],
) -> String {
    let params = BTreeMap::from([(
        "content_hash".to_string(),
        contact_content_hash(display_name, organization, job_title, phones, emails),
    )]);
    operation_digest("contacts.create", None, &params)
}

/// Digest for a real contact update (MCL-5, plan §6).
/// LOCAL DEFINITION: the digest commits to the local
/// `contact-N` id and the content hash of the presented
/// fields — never to `base_content_hash`, so a retry
/// with a fresh base and the same unconsumed approval
/// still matches (the base is a concurrency guard, not
/// part of the approved content). Both the
/// approval-request path and the update route call this
/// same function over the same normalized inputs, so the
/// two digests can never drift apart.
pub fn contact_update_digest(
    contact_id: &str,
    display_name: &str,
    organization: &str,
    job_title: &str,
    phones: &[String],
    emails: &[String],
) -> String {
    let params = BTreeMap::from([
        ("contact_id".to_string(), contact_id.to_string()),
        (
            "content_hash".to_string(),
            contact_content_hash(display_name, organization, job_title, phones, emails),
        ),
    ]);
    operation_digest("contacts.update", None, &params)
}

/// Digest for a real contact delete (MCL-5, plan §6).
/// LOCAL DEFINITION: the digest commits to the local
/// `contact-N` id — the contact's stable identity (the
/// native id is only an alias, so it never enters the
/// digest; the notes.delete precedent, whose route is
/// likewise addressed by its local id — the mail.delete
/// precedent commits to the native id only because mail
/// routes accept a native id in the path). Both the
/// approval-request path and the delete route call this
/// same function over the same id, so the two digests
/// can never drift apart.
pub fn contact_delete_digest(contact_id: &str) -> String {
    let params = BTreeMap::from([("contact_id".to_string(), contact_id.to_string())]);
    operation_digest("contacts.delete", None, &params)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn normalize_rejects_unsafe_paths() {
        assert_eq!(normalize_path(""), None);
        assert_eq!(normalize_path("/absolute"), None);
        assert_eq!(normalize_path("../escape"), None);
        assert_eq!(normalize_path("a/../../b"), None);
        assert_eq!(normalize_path("a\\b"), None);
        assert_eq!(normalize_path("a\0b"), None);
        assert_eq!(normalize_path(&"a".repeat(4097)), None);
    }

    #[test]
    fn normalize_rejoins_normal_components() {
        assert_eq!(normalize_path("a/./b"), Some("a/b".to_string()));
        assert_eq!(normalize_path("a//b"), Some("a/b".to_string()));
        assert_eq!(normalize_path("a/b/"), Some("a/b".to_string()));
        assert_eq!(normalize_path("report.md"), Some("report.md".to_string()));
    }

    #[test]
    fn runtime_library_deny_set_is_exact() {
        // AO-6 (Q-AO6-03c): the approved set, named path by
        // path. Expected values are the approved prefixes
        // themselves — read from the plan, not from the code.
        assert!(is_runtime_library_path(
            "services/mock-gateway/src/server.rs"
        ));
        assert!(is_runtime_library_path("services/mock-gateway/src"));
        assert!(is_runtime_library_path("apps/shell/src-tauri/src/main.rs"));
        assert!(is_runtime_library_path("apps/shell/src-tauri/src"));
        assert!(!is_runtime_library_path(
            "services/mock-gateway/tests/always_on.rs"
        ));
        assert!(!is_runtime_library_path("services/mock-gateway/Cargo.toml"));
        assert!(!is_runtime_library_path("apps/shell/src-tauri/Cargo.toml"));
        assert!(!is_runtime_library_path("apps/web/src/views/TasksView.tsx"));
        assert!(!is_runtime_library_path("notes/hello.txt"));
        // A sibling prefix must not match by string prefix.
        assert!(!is_runtime_library_path("services/mock-gateway/src2/x.rs"));
        assert!(!is_runtime_library_path("apps/shell/src-tauri/src2/x.rs"));
        // Normalization collapses `.` before the check.
        assert!(is_runtime_library_path(
            "services/mock-gateway/./src/server.rs"
        ));
    }

    #[test]
    fn note_digests_are_stable_but_sensitive_to_every_parameter() {
        let create = note_create_digest("fh", "nh", "bh");
        assert_eq!(note_create_digest("fh", "nh", "bh"), create);
        assert_ne!(note_create_digest("FH", "nh", "bh"), create);
        assert_ne!(note_create_digest("fh", "NH", "bh"), create);
        assert_ne!(note_create_digest("fh", "nh", "BH"), create);
        let append = note_append_digest("note-1", "base", "new");
        assert_eq!(note_append_digest("note-1", "base", "new"), append);
        assert_ne!(note_append_digest("note-2", "base", "new"), append);
        assert_ne!(note_append_digest("note-1", "BASE", "new"), append);
        assert_ne!(note_append_digest("note-1", "base", "NEW"), append);
        assert_ne!(note_append_digest("note-1", "base", "new"), create);
        let delete = note_delete_digest("note-1");
        assert_eq!(note_delete_digest("note-1"), delete);
        assert_ne!(note_delete_digest("note-2"), delete);
        assert_ne!(delete, append);
    }

    #[test]
    fn digests_are_stable_but_sensitive_to_every_parameter() {
        let base = write_digest("a.txt", b"hello", false).expect("digest");
        assert_eq!(write_digest("a.txt", b"hello", false).expect("digest"), base);
        assert_ne!(write_digest("b.txt", b"hello", false).expect("digest"), base);
        assert_ne!(write_digest("a.txt", b"helloo", false).expect("digest"), base);
        assert_ne!(write_digest("a.txt", b"hello", true).expect("digest"), base);
        assert_ne!(delete_digest("a.txt").expect("digest"), base);
        assert_eq!(delete_digest("a/./b.txt").expect("digest"), delete_digest("a/b.txt").expect("digest"));
    }

    #[test]
    fn contact_digests_are_stable_but_sensitive_to_every_parameter() {
        let phones = vec!["+15550101001".to_string()];
        let emails = vec!["ada@mock.invalid".to_string()];
        let create = contact_create_digest("Ada", "Org", "Title", &phones, &emails);
        assert_eq!(
            contact_create_digest("Ada", "Org", "Title", &phones, &emails),
            create
        );
        assert_ne!(
            contact_create_digest("ADA", "Org", "Title", &phones, &emails),
            create
        );
        assert_ne!(
            contact_create_digest("Ada", "Org", "Title", &["+15550101002".to_string()], &emails),
            create
        );
        // Normalization: whitespace and ordering do not
        // move the digest — a live card whose last name
        // is empty derives its display name with a
        // trailing space, and phone order is not content.
        assert_eq!(
            contact_create_digest("Ada ", "Org", "Title", &phones, &emails),
            create,
            "trailing space must not move the digest"
        );
        let reordered = vec!["+15550101002".to_string(), "+15550101001".to_string()];
        let with_dup = vec![
            "+15550101001".to_string(),
            "+15550101002".to_string(),
            "+15550101001".to_string(),
        ];
        assert_eq!(
            contact_create_digest("Ada", "Org", "Title", &reordered, &emails),
            contact_create_digest(
                "Ada",
                "Org",
                "Title",
                &["+15550101002".to_string(), "+15550101001".to_string()],
                &emails
            ),
            "order must not move the digest"
        );
        assert_eq!(
            contact_create_digest("Ada", "Org", "Title", &with_dup, &emails),
            contact_create_digest(
                "Ada",
                "Org",
                "Title",
                &["+15550101001".to_string(), "+15550101002".to_string()],
                &emails
            ),
            "duplicates must not move the digest"
        );
        let update = contact_update_digest("contact-1", "Ada", "Org", "Title", &phones, &emails);
        assert_eq!(
            contact_update_digest("contact-1", "Ada", "Org", "Title", &phones, &emails),
            update
        );
        assert_ne!(
            contact_update_digest("contact-2", "Ada", "Org", "Title", &phones, &emails),
            update
        );
        assert_ne!(
            contact_update_digest("contact-1", "Ada", "Org", "Title", &[], &emails),
            update
        );
        assert_ne!(update, create, "update and create bind different tools");
        let delete = contact_delete_digest("contact-1");
        assert_eq!(contact_delete_digest("contact-1"), delete);
        assert_ne!(contact_delete_digest("contact-2"), delete);
        assert_ne!(delete, update);
        // The content hash itself is stable across the
        // same normalization.
        let two_phones = vec!["+15550101001".to_string(), "+15550101002".to_string()];
        let two_reordered = vec!["+15550101002".to_string(), "+15550101001".to_string()];
        assert_eq!(
            contact_content_hash("Ada", "Org", "Title", &two_phones, &emails),
            contact_content_hash("Ada ", " Org ", "Title", &two_reordered, &emails),
        );
        assert_ne!(
            contact_content_hash("Ada", "Org", "Title", &phones, &emails),
            contact_content_hash("Ada", "Org", "Other", &phones, &emails),
        );
    }

    #[test]
    fn digests_reject_bad_paths() {
        assert_eq!(write_digest("../x", b"hi", false), None);
        assert_eq!(delete_digest("/x"), None);
        assert_eq!(mkdir_digest("../x"), None);
        assert_eq!(rename_digest("a", "/x"), None);
    }

    #[test]
    fn mail_send_digest_is_stable_and_sensitive() {
        // D1-6b-1: inputs are hashes (recipients joined
        // then hashed, subject hashed, body pre-hashed);
        // raw text never enters the digest inputs.
        let body_hash = sha256_hex(b"hello body");
        let to = vec![
            "a@example.invalid".to_string(),
            "b@example.invalid".to_string(),
        ];
        let base = mail_send_digest(&to, "Hello", &body_hash);
        assert_eq!(mail_send_digest(&to, "Hello", &body_hash), base);
        // Recipient order does not matter: callers pass
        // the sorted list, so a permutation digests the
        // same — and the unsorted callers' job is to sort
        // first, not the digest's.
        assert_ne!(
            mail_send_digest(
                &[
                    "b@example.invalid".to_string(),
                    "a@example.invalid".to_string(),
                ],
                "Hello",
                &body_hash
            ),
            base
        );
        assert_ne!(
            mail_send_digest(&to, "Other", &body_hash),
            base,
            "subject changes the digest"
        );
        assert_ne!(
            mail_send_digest(&to, "Hello", &sha256_hex(b"other body")),
            base,
            "body hash changes the digest"
        );
        assert_ne!(
            mail_send_digest(&["c@example.invalid".to_string()], "Hello", &body_hash),
            base,
            "recipients change the digest"
        );
        assert_ne!(
            mail_send_digest(&to, "Hello", &body_hash),
            write_digest("a.txt", b"hello", false).expect("digest")
        );
    }

    #[test]
    fn mail_delete_digest_is_stable_and_sensitive() {
        // D1-6b-3: the digest commits to the native id
        // only — a different message digests differently,
        // and the delete digest never collides with the
        // send digest for the same id string.
        let base = mail_delete_digest("4242");
        assert_eq!(mail_delete_digest("4242"), base);
        assert_ne!(
            mail_delete_digest("4243"),
            base,
            "native id changes the digest"
        );
        assert_ne!(
            mail_delete_digest("4242"),
            mail_send_digest(&["a@example.invalid".to_string()], "Hello", &sha256_hex(b"x")),
            "delete and send digests differ"
        );
    }

    #[test]
    fn mailbox_create_digest_matches_independent_vector() {
        // B2-3: the expected digest was computed with
        // Python BEFORE this test was written (canonical
        // tuple JSON ["mailbox.create",{params}] +
        // sha256, the operation_digest shape) — never
        // copied from the code's own output. The name
        // binds as its hash, so two names with the same
        // length still digest differently, and the
        // parent id participates (a nested create can
        // never replay as a top-level one).
        assert_eq!(
            mailbox_create_digest("owner-75a6e12b16af", "TestFolder", "", "mb-key-1"),
            "61d2cfc0d10f7bf8543ab07a538f86bb539a48552078da8a0943130c76026c15",
        );
        let base = mailbox_create_digest("owner-75a6e12b16af", "TestFolder", "", "mb-key-1");
        assert_eq!(
            mailbox_create_digest("owner-75a6e12b16af", "TestFolder", "", "mb-key-1"),
            base,
        );
        assert_ne!(
            mailbox_create_digest("owner-75a6e12b16af", "TestFolder", "", "mb-key-2"),
            base,
            "key changes the digest"
        );
        assert_ne!(
            mailbox_create_digest("owner-75a6e12b16af", "TestFoldes", "", "mb-key-1"),
            base,
            "name changes the digest (same length, different hash)"
        );
        assert_ne!(
            mailbox_create_digest("owner-75a6e12b16af", "TestFolder", "mbox-1", "mb-key-1"),
            base,
            "parent changes the digest"
        );
        assert_ne!(
            mailbox_create_digest("owner-ac827694ad50", "TestFolder", "", "mb-key-1"),
            base,
            "candidate changes the digest"
        );
        assert_ne!(
            mailbox_create_digest("owner-75a6e12b16af", "TestFolder", "", "mb-key-1"),
            owner_challenge_create_digest("owner-75a6e12b16af", "mb-key-1"),
            "mailbox.create and challenge-create digests differ"
        );
    }

    #[test]
    fn owner_challenge_digests_are_stable_but_sensitive() {
        // B2-2: the create digest binds (candidate_id,
        // idempotency_key); the verify digest binds
        // (challenge_id, code_hash) — the code itself
        // never enters either. The code_hash here is
        // sha256("123456"), computed with python hashlib
        // before writing this test.
        let code_hash = "8d969eef6ecad3c29a3a629280e686cf0c3f5d5a86aff3ca12020c923adc6c92";
        let create = owner_challenge_create_digest("owner-75a6e12b16af", "key-1");
        assert_eq!(
            owner_challenge_create_digest("owner-75a6e12b16af", "key-1"),
            create
        );
        assert_ne!(
            owner_challenge_create_digest("owner-ac827694ad50", "key-1"),
            create,
            "candidate changes the digest"
        );
        assert_ne!(
            owner_challenge_create_digest("owner-75a6e12b16af", "key-2"),
            create,
            "key changes the digest"
        );
        let verify = owner_challenge_verify_digest("challenge-1", code_hash);
        assert_eq!(
            owner_challenge_verify_digest("challenge-1", code_hash),
            verify
        );
        assert_ne!(
            owner_challenge_verify_digest("challenge-2", code_hash),
            verify,
            "challenge changes the digest"
        );
        assert_ne!(
            owner_challenge_verify_digest(
                "challenge-1",
                "91b4d142823f7d20c5f08df69122de43f35f057a988d9619f6d3138485c9a203"
            ),
            verify,
            "code hash changes the digest"
        );
        assert_ne!(verify, create, "create and verify bind different tools");
    }

    #[test]
    fn iso8601_round_trips_and_offsets() {
        assert_eq!(ms_to_iso8601_utc(0), "1970-01-01T00:00:00.000Z");
        assert_eq!(iso8601_to_ms("1970-01-01T00:00:00.000Z"), 0);
        assert_eq!(iso8601_to_ms("1970-01-01T00:00:00Z"), 0);
        // 2026-11-01T10:00:00Z is the Mock mail seed date.
        let ms = iso8601_to_ms("2026-11-01T10:00:00Z");
        assert_eq!(ms_to_iso8601_utc(ms), "2026-11-01T10:00:00.000Z");
        assert_eq!(iso8601_to_ms("2026-11-01T10:00:00.500Z"), ms + 500);
        assert_eq!(iso8601_to_ms("2026-11-01T18:00:00+08:00"), ms);
        assert_eq!(iso8601_to_ms("2026-11-01T02:00:00-08:00"), ms);
        // Leap day round-trips; pre-epoch dates work too.
        assert_eq!(
            ms_to_iso8601_utc(iso8601_to_ms("2024-02-29T12:00:00Z")),
            "2024-02-29T12:00:00.000Z"
        );
        assert_eq!(
            ms_to_iso8601_utc(iso8601_to_ms("1969-12-31T23:59:59.999Z")),
            "1969-12-31T23:59:59.999Z"
        );
    }

    #[test]
    fn iso8601_unparseable_is_zero() {
        assert_eq!(iso8601_to_ms(""), 0);
        assert_eq!(iso8601_to_ms("not a date"), 0);
        // AppleScript locale display dates do not parse.
        assert_eq!(iso8601_to_ms("Saturday, November 1, 2026 at 10:00:00 AM"), 0);
        assert_eq!(iso8601_to_ms("2026-13-01T10:00:00Z"), 0);
        assert_eq!(iso8601_to_ms("2026-11-01"), 0);
        // A missing zone designator means UTC (local definition).
        assert_eq!(
            iso8601_to_ms("2026-11-01T10:00:00"),
            iso8601_to_ms("2026-11-01T10:00:00Z")
        );
    }

    #[test]
    fn rename_and_mkdir_digests_are_stable_and_sensitive() {
        let rename = rename_digest("a/./from.txt", "b/to.txt").expect("digest");
        assert_eq!(rename_digest("a/from.txt", "b/to.txt").expect("digest"), rename);
        assert_ne!(rename_digest("a/other.txt", "b/to.txt").expect("digest"), rename);
        assert_ne!(rename_digest("a/from.txt", "b/other.txt").expect("digest"), rename);
        let mkdir = mkdir_digest("a/./new").expect("digest");
        assert_eq!(mkdir_digest("a/new").expect("digest"), mkdir);
        assert_ne!(mkdir_digest("a/other").expect("digest"), mkdir);
        assert_ne!(mkdir, delete_digest("a/new").expect("digest"));
        let out = if cfg!(windows) { "C:\\tmp\\out.txt" } else { "/tmp/out.txt" };
        let other = if cfg!(windows) { "C:\\tmp\\other.txt" } else { "/tmp/other.txt" };
        let export = export_digest("a/file.txt", out).expect("digest");
        assert_eq!(export_digest("a/./file.txt", out), Some(export.clone()));
        assert_ne!(export_digest("b/file.txt", out).unwrap(), export);
        assert_ne!(export_digest("a/file.txt", other).unwrap(), export);
        assert_eq!(export_digest("a/file.txt", "relative.txt"), None);
    }
}
