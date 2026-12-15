//! sqlite_store::files — split from sqlite_store.rs in R0
//! (zero behavior change; pure file move).

use super::*;

/// Record one `file.changed` event per changed file path
/// (Q-D1-44): payload is canonical JSON
/// `{path_hash, old_cursor, new_cursor}` — a path hash
/// and the cursor transition only, never file content
/// (red line 7). In the same transaction, the file source
/// row's cursor advances to `new_cursor` and the
/// `files-watcher` event_cursors row advances to the
/// highest event id written, so a restart neither replays
/// consumed changes nor loses the cursor. No changes
/// means no writes at all. Returns the event ids written.
/// NS-4 (Q-NS-13, settled): one observation writes at
/// most `MAX_FILE_CHANGED_PER_TICK` path events; when
/// the change set is larger, the first 500 path events
/// are written plus one `file.changed_overflow`
/// aggregate event (payload `{overflow_count,
/// old_cursor, new_cursor}` — no paths listed), and
/// the cursor still advances to `new_cursor` in the
/// same transaction, so the excess changes are never
/// re-reported by a later observation. The overflow
/// event is filed under the source itself —
/// aggregate ("file", "files-root") — because it has
/// no single path, and its id counts toward the
/// `files-watcher` advance. The cap bounds one
/// observation's output; it is not a per-path dedup —
/// the same path changing in consecutive observations
/// still writes one event per observation (no
/// debounce, §5.2). `file.changed` and
/// `file.changed_overflow` events are kept permanently
/// — no trimming, no retention job (Q-NS-15).
/// 500 is a local definition, kept after measurement
/// (see the NS-4 commit message): a capped tick costs
/// ~100–170 ms even on a 5,000-file tree, while an
/// uncapped one grows linearly with the change set.
pub const MAX_FILE_CHANGED_PER_TICK: usize = 500;

pub fn record_file_changes(
    conn: &mut Connection,
    source_id: &str,
    path_hashes: &[String],
    old_cursor: &str,
    new_cursor: &str,
    origin_device_id: &str,
) -> Result<Vec<i64>, String> {
    if path_hashes.is_empty() {
        return Ok(Vec::new());
    }
    let tx = conn.transaction().map_err(err)?;
    let now = now_ms() as i64;
    let mut ids: Vec<i64> = Vec::new();
    let overflow = path_hashes.len().saturating_sub(MAX_FILE_CHANGED_PER_TICK);
    for path_hash in path_hashes.iter().take(MAX_FILE_CHANGED_PER_TICK) {
        let payload = canonical_json(&serde_json::json!({
            "path_hash": path_hash,
            "old_cursor": old_cursor,
            "new_cursor": new_cursor,
        }));
        let id = append_event(
            &tx,
            "file",
            path_hash,
            "file.changed",
            &payload,
            origin_device_id,
            now,
            1,
        )?;
        ids.push(id);
    }
    if overflow > 0 {
        let payload = canonical_json(&serde_json::json!({
            "overflow_count": overflow,
            "old_cursor": old_cursor,
            "new_cursor": new_cursor,
        }));
        let id = append_event(
            &tx,
            "file",
            "files-root",
            "file.changed_overflow",
            &payload,
            origin_device_id,
            now,
            1,
        )?;
        ids.push(id);
    }
    let max_id = *ids.iter().max().unwrap_or(&0);
    update_source_cursor_tx(&tx, source_id, new_cursor)?;
    tx.execute(
        "INSERT INTO event_cursors (consumer_name, last_event_id, updated_ms, origin_device_id)
         VALUES ('files-watcher', ?1, ?2, ?3)
         ON CONFLICT(consumer_name) DO UPDATE SET last_event_id = excluded.last_event_id, updated_ms = excluded.updated_ms, origin_device_id = excluded.origin_device_id",
        params![max_id, now, origin_device_id],
    )
    .map_err(err)?;
    tx.commit().map_err(err)?;
    Ok(ids)
}

// --- D1-2: Policy versions + Mandates ---
//
// A Policy version is one immutable document snapshot:
// the five-component policy document as canonical JSON,
// its sha256 digest, and the previous version it
// supersedes. Versions are insert-only (old versions are
// never deleted or rewritten); the current version is
// simply the highest `version`.

