//! server::patches — split from server.rs in R0
//! (zero behavior change; pure file move).

use super::*;

/// P0-C idempotency enforcement (contract §3): before executing
/// a write carrying an Effect, look for a *different* Effect
/// with the same key. A terminal one means the write already
/// happened: replay it, never re-execute. An `unknown`,
/// `reconciling` or in-flight (`planned`/`authorized`/`started`)
/// one means the outcome is not settled: refuse, never
/// re-execute. No key (legacy unattributed write) means the old
/// behaviour: proceed. Lock order is approvals-before-effects
/// wherever both are needed; this helper takes only the effects
/// lock and never touches approvals.
pub(crate) enum IdempotencyDecision {
    Proceed,
    Replay(EffectFileRecord),
    Blocked(EffectFileRecord),
    /// P0-D: the migrated-domain store is unavailable (SQLite
    /// broken in SQLite mode). E2-A §2.4 adds the second cause:
    /// the key inputs are null (no execution id or no digest),
    /// so no key exists to check. Callers must refuse the write,
    /// never proceed on a missing row and never replay a
    /// fabricated one.
    Unavailable,
}

/// E2-A §2.4: whether an idempotency check has no key to
/// check (null execution id or digest). Callers test this
/// BEFORE `check_idempotency` so the two Unavailable causes
/// stay distinct: missing inputs → 409
/// `effect_idempotency_unavailable`; a broken store →
/// 500 `sqlite_unavailable`.
pub(crate) fn idempotency_key_missing(execution_id: Option<&str>, digest: Option<&str>) -> bool {
    execution_id.is_none() || digest.is_none()
}

pub(crate) fn check_idempotency(
    state: &AppState,
    execution_id: Option<&str>,
    capability: &str,
    operation: &str,
    scope: &str,
    digest: Option<&str>,
    exclude_effect_id: Option<&str>,
) -> IdempotencyDecision {
    // E2-A §2.4: an idempotency key needs both inputs. A null
    // execution id or digest is not a key at all: the write
    // cannot be proven new or a replay, so the check refuses
    // (Unavailable) instead of silently Proceeding. Callers
    // distinguish this from a broken store with
    // `idempotency_key_missing` (checked before the call):
    // missing inputs → 409 `effect_idempotency_unavailable`;
    // store-broken Unavailable → 500 `sqlite_unavailable`.
    let (Some(execution_id), Some(digest)) = (execution_id, digest) else {
        return IdempotencyDecision::Unavailable;
    };
    let key = crate::effect_store::idempotency_key(
        execution_id,
        capability,
        operation,
        scope,
        digest,
    );
    // P0-D: in SQLite mode the idempotency check reads SQLite;
    // a broken database refuses the write (Unavailable), it
    // never degrades to Proceed on an empty map.
    let Some(records) = effects_snapshot(state) else {
        return IdempotencyDecision::Unavailable;
    };
    let mut records: Vec<EffectFileRecord> = records
        .into_iter()
        .filter(|r| {
            r.idempotency_key.as_deref() == Some(key.as_str())
                && exclude_effect_id.is_none_or(|id| r.effect_id != id)
        })
        .collect();
    records.sort_by_key(|r| effect_number(&r.effect_id));
    match records.into_iter().next() {
        None => IdempotencyDecision::Proceed,
        Some(record) if crate::effect_store::is_terminal_effect_status(&record.status) => {
            IdempotencyDecision::Replay(record)
        }
        Some(record) => IdempotencyDecision::Blocked(record),
    }
}

// ---------------------------------------------------------------------------
// P3-B patches (plan §4).
//
// One Patch is one loop execution's change set inside one
// Worktree (grouping key (execution_id, worktree_id)); each
// PatchFile is one proposed file write with its own planned
// fs.write Effect and its own approval. Patch status is
// STORED state maintained by the single recompute function
// (sqlite_store::recompute_patch_status); read paths never
// recompute. The apply command and the loop entry share the
// three-way stale check below (§10-8a): a drifted proposal
// never writes, whatever entry it arrives through.
// ---------------------------------------------------------------------------

/// The three-way apply/check outcome (plan §4.4). `Write`
/// and `AlreadyNew` are the only outcomes that may land the
/// proposed content; `Stale` and `Unavailable` never write.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum PatchCheck {
    /// Current bytes equal the proposal-time old bytes (or
    /// the file is still absent when old_sha256 is null).
    Write,
    /// Current bytes already equal the proposed new bytes:
    /// skip the file write, records only.
    AlreadyNew,
    /// Current bytes match neither old nor new: drifted.
    Stale,
    /// The target cannot be resolved or read (worktree gone,
    /// symlink escape, unreadable): refuse, fail closed.
    Unavailable,
}

/// Resolve (worktree, canonical target, worktree-relative
/// path) for a proposed fs.write path. The path is joined
/// onto the files root, canonicalized (R7 pattern:
/// canonicalize the target when it exists, else canonicalize
/// the parent + join the name), and required to stay inside
/// the canonical files root; then it is stripped against
/// each ACTIVE Worktree's canonical root. Unique hit wins,
/// zero hits -> no Patch (e.g. P2 drafts), multiple (nested)
/// -> deepest/longest prefix. The relative path is stored
/// with forward slashes (cross-platform stable).
fn resolve_worktree_for_path(
    state: &AppState,
    path: &str,
) -> Option<(crate::worktree_store::Worktree, PathBuf, String)> {
    let files_root = std::fs::canonicalize(&state.files_root).ok()?;
    let joined = state.files_root.join(path);
    let canonical = if joined.exists() {
        std::fs::canonicalize(&joined).unwrap_or(joined.clone())
    } else if let (Some(parent), Some(name)) = (joined.parent(), joined.file_name()) {
        std::fs::canonicalize(parent)
            .map(|p| p.join(name))
            .unwrap_or(joined.clone())
    } else {
        return None;
    };
    if !canonical.starts_with(&files_root) {
        return None;
    }
    let worktrees: Vec<crate::worktree_store::Worktree> = state
        .worktrees
        .lock()
        .expect("worktree lock")
        .values()
        .filter(|w| w.status == crate::worktree_store::WORKTREE_ACTIVE)
        .cloned()
        .collect();
    let mut best: Option<(PathBuf, crate::worktree_store::Worktree, PathBuf)> = None;
    for worktree in worktrees {
        let Some(root) = worktree_canonical_root(state, &worktree) else {
            continue;
        };
        let Ok(relative) = canonical.strip_prefix(&root) else {
            continue;
        };
        let longer = best
            .as_ref()
            .is_none_or(|(best_root, _, _)| root.as_os_str().len() > best_root.as_os_str().len());
        if longer {
            best = Some((root, worktree, relative.to_path_buf()));
        }
    }
    let (_root, worktree, relative) = best?;
    let path_relative = relative
        .to_string_lossy()
        .replace('\\', "/");
    Some((worktree, canonical, path_relative))
}

/// Resolve the on-disk target of a PatchFile: the worktree's
/// canonical root joined with the worktree-relative path,
/// canonicalized (R7 pattern) and containment-checked back
/// inside the root. A symlinked escape, a missing
/// worktree/location, a `..` in the stored relative path, or
/// an unreadable parent all return None (Unavailable — never
/// a write). A missing parent falls back to the lexical join
/// (the write creates the parent directories).
fn resolve_patch_target(
    state: &AppState,
    patch: &sqlite_store::PatchRecord,
    file: &sqlite_store::PatchFileRecord,
) -> Option<PathBuf> {
    let rel = Path::new(&file.path_relative);
    if rel.is_absolute()
        || rel
            .components()
            .any(|c| matches!(c, Component::ParentDir))
    {
        return None;
    }
    let worktree = {
        let worktrees = state.worktrees.lock().expect("worktree lock");
        worktrees.get(&patch.worktree_id)?.clone()
    };
    let root = worktree_canonical_root(state, &worktree)?;
    let target = root.join(rel);
    let canonical = if target.exists() {
        std::fs::canonicalize(&target).unwrap_or(target.clone())
    } else if let (Some(parent), Some(name)) = (target.parent(), target.file_name()) {
        std::fs::canonicalize(parent)
            .map(|p| p.join(name))
            .unwrap_or(target.clone())
    } else {
        target.clone()
    };
    if !canonical.starts_with(&root) {
        return None;
    }
    Some(canonical)
}

/// The shared three-way stale check (plan §4.4 + §10-8a):
/// the apply command and the loop entry call this SAME
/// function, so a drifted proposal can never write through
/// either entry. The returned target is the resolved path
/// the check read (Some whenever the check could read the
/// current state, None on Unavailable).
pub(crate) fn check_patch_write(
    state: &AppState,
    patch: &sqlite_store::PatchRecord,
    file: &sqlite_store::PatchFileRecord,
) -> (PatchCheck, Option<PathBuf>) {
    let Some(target) = resolve_patch_target(state, patch, file) else {
        return (PatchCheck::Unavailable, None);
    };
    let current: Option<String> = match std::fs::read(&target) {
        Ok(bytes) => Some(crate::operation_binding::sha256_hex(&bytes)),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => None,
        Err(_) => return (PatchCheck::Unavailable, None),
    };
    let check = match current.as_deref() {
        None if file.old_sha256.is_none() => PatchCheck::Write,
        None => PatchCheck::Stale,
        Some(hash) if Some(hash) == file.old_sha256.as_deref() => PatchCheck::Write,
        Some(hash) if hash == file.new_sha256 => PatchCheck::AlreadyNew,
        Some(_) => PatchCheck::Stale,
    };
    (check, Some(target))
}

/// Set one PatchFile's status (and recompute its Patch) in
/// its own transaction. Used by the loop entry's sync and by
/// the apply's stale marking; the apply success/failure
/// record updates use their own single-tx helpers instead.
pub(crate) fn sync_patch_file_status(
    state: &AppState,
    patch_file_id: &str,
    status: &str,
) -> Result<(sqlite_store::PatchFileRecord, sqlite_store::PatchRecord), String> {
    let Some(sqlite) = &state.sqlite else {
        return Err("sqlite_not_configured".to_string());
    };
    let mut conn = sqlite.lock().map_err(|_| "sqlite lock".to_string())?;
    let tx = conn.transaction().map_err(|e| format!("sqlite: {e}"))?;
    let out = sqlite_store::update_patch_file_status_tx(
        &tx,
        patch_file_id,
        status,
        now_ms() as i64,
    )?;
    tx.commit().map_err(|e| format!("sqlite: {e}"))?;
    Ok(out)
}

/// Stamp the Patch attribution into an Effect's `detail`
/// field (plan §4.2), mirroring `stamp_effect_approval`
/// above: the Effect row structure is unchanged, the
/// attribution is a detail string only, never a gate input.
pub(crate) fn stamp_effect_detail(state: &AppState, effect_id: &str, detail: &str) {
    if state.sqlite_mode() == StateBackend::Sqlite {
        let Some(records) = effects_snapshot(state) else {
            return;
        };
        let Some(mut record) = records.into_iter().find(|r| r.effect_id == effect_id) else {
            return;
        };
        record.detail = Some(detail.to_string());
        state
            .effects
            .lock()
            .expect("effect lock")
            .insert(record.effect_id.clone(), record.clone());
        persist_effect(state, &record);
        return;
    }
    let mut effects = state.effects.lock().expect("effect lock");
    let Some(mut record) = effects.get(effect_id).cloned() else {
        return;
    };
    record.detail = Some(detail.to_string());
    effects.insert(record.effect_id.clone(), record.clone());
    drop(effects);
    persist_effect(state, &record);
}

/// P3-B grouping (plan §4.2): called from `plan_loop_effect`
/// for a gated fs.write proposal. SQLite-only; in JSONL/
/// Shadow modes there is no Patch store and grouping is
/// skipped (loop behaviour unchanged). Finds or creates the
/// (execution, worktree) Patch, appends the PatchFile with
/// the gateway-computed diff, and stamps the attribution
/// into the Effect's detail field. Any failure warns on
/// stderr and leaves the loop unaffected (fail-open for
/// grouping; apply fails closed). The 1 MiB/file cap is
/// already enforced upstream by `normalize()`; a text over
/// the cap never reaches here, and grouping defensively
/// skips it anyway.
fn maybe_group_patch(
    state: &AppState,
    effect: &EffectFileRecord,
    approval_id: &str,
    path: &str,
    new_text: &str,
) {
    if state.sqlite_mode() != StateBackend::Sqlite || state.sqlite_is_broken() {
        return;
    }
    if new_text.len() > 1024 * 1024 {
        return;
    }
    let Some(execution_id) = effect.execution_id.as_deref() else {
        return;
    };
    let Some((worktree, canonical_target, path_relative)) =
        resolve_worktree_for_path(state, path)
    else {
        return;
    };
    // Proposal-time disk state: old bytes + hashes + diff.
    // The hash is over the exact bytes; the diff is over
    // lossy text (a non-UTF-8 old file shows replacement
    // characters in the review artifact, never in the check).
    let old_bytes = std::fs::read(&canonical_target).ok();
    let old_sha256 = old_bytes
        .as_ref()
        .map(|b| crate::operation_binding::sha256_hex(b));
    let old_text = old_bytes
        .as_ref()
        .map(|b| String::from_utf8_lossy(b).into_owned());
    let new_sha256 = crate::operation_binding::sha256_hex(new_text.as_bytes());
    let diff = crate::patch_store::unified_diff(old_text.as_deref(), new_text, &path_relative);
    let Some(sqlite) = &state.sqlite else {
        return;
    };
    let now = now_ms() as i64;
    let (patch, file) = {
        let mut conn = match sqlite.lock() {
            Ok(conn) => conn,
            Err(_) => {
                eprintln!("warning: patch grouping skipped (sqlite lock)");
                return;
            }
        };
        let tx = match conn.transaction() {
            Ok(tx) => tx,
            Err(detail) => {
                eprintln!("warning: patch grouping transaction failed: {detail}");
                return;
            }
        };
        let patch = match sqlite_store::find_latest_patch_tx(
            &tx,
            execution_id,
            &worktree.worktree_id,
        ) {
            Ok(Some(patch)) => patch,
            Ok(None) => {
                let snapshot_id = sqlite_store::get_execution(&tx, execution_id)
                    .ok()
                    .flatten()
                    .and_then(|e| e.workspace_snapshot_id);
                match sqlite_store::insert_patch_tx(
                    &tx,
                    execution_id,
                    snapshot_id.as_deref(),
                    &worktree.worktree_id,
                    worktree.project_id.as_deref(),
                    now,
                ) {
                    Ok(patch) => patch,
                    Err(detail) => {
                        eprintln!("warning: patch creation failed: {detail}");
                        return;
                    }
                }
            }
            Err(detail) => {
                eprintln!("warning: patch lookup failed: {detail}");
                return;
            }
        };
        let file = match sqlite_store::insert_patch_file_tx(
            &tx,
            &patch.patch_id,
            &path_relative,
            old_sha256.as_deref(),
            &new_sha256,
            &diff,
            new_text,
            &effect.effect_id,
            Some(approval_id),
            now,
        ) {
            Ok(file) => file,
            Err(detail) => {
                eprintln!("warning: patch file insert failed: {detail}");
                return;
            }
        };
        if let Err(detail) = tx.commit() {
            eprintln!("warning: patch grouping commit failed: {detail}");
            return;
        }
        (patch, file)
    };
    stamp_effect_detail(
        state,
        &effect.effect_id,
        &format!(
            "patch:{} patchfile:{} worktree:{} path:{}",
            patch.patch_id, file.patch_file_id, worktree.worktree_id, path_relative
        ),
    );
}

/// Sync a PatchFile after a loop write lands (plan §4.4/§4.5):
/// a succeeded loop write applies its PatchFile; a failed one
/// fails it (pending only); an unknown outcome changes nothing
/// (the write may or may not have landed — honest). No-op when
/// the approval has no PatchFile (a non-Patch write), and a
/// no-op when the file is already past the target state (the
/// loop-entry AlreadyNew/Stale paths sync first, then drive
/// the Effect through the same record path — the second sync
/// is idempotent). Best-effort: a sync failure warns; the
/// Effect transition already stands.
pub(crate) fn sync_patch_file_after_loop_write(state: &AppState, approval_id: &str, terminal: &str) {
    if state.sqlite_mode() != StateBackend::Sqlite || state.sqlite_is_broken() {
        return;
    }
    let Some(sqlite) = &state.sqlite else {
        return;
    };
    let file = {
        let conn = match sqlite.lock() {
            Ok(conn) => conn,
            Err(_) => return,
        };
        match sqlite_store::patch_file_by_approval(&conn, approval_id) {
            Ok(Some(file)) => file,
            _ => return,
        }
    };
    let target = match terminal {
        "succeeded" if file.status == "pending" || file.status == "failed" => "applied",
        "failed" if file.status == "pending" => "failed",
        _ => return,
    };
    if let Err(detail) = sync_patch_file_status(state, &file.patch_file_id, target) {
        eprintln!("warning: patch file sync after loop write failed: {detail}");
    }
}

/// P3-B loop entry (§10-8a): the SAME three-way stale
/// check as the apply command, run before an fs.write
/// dispatch. Returns Some(outcome) when the loop call is
/// settled here — the file was already new (records only,
/// no write), the proposal drifted (PatchFile -> stale, no
/// write), or the target is unresolvable (fail closed, no
/// write). None means dispatch proceeds. The bound Effect
/// is driven through the caller's `drive` function (the
/// same path the dispatch uses), so no Effect is stranded
/// in `started`.
pub(crate) fn check_loop_patch_write(
    state: &AppState,
    approval_id: &Option<String>,
    drive: &dyn Fn(&ToolOutcome),
) -> Option<ToolOutcome> {
    let approval_id = approval_id.as_ref()?;
    if state.sqlite_mode() != StateBackend::Sqlite || state.sqlite_is_broken() {
        return None;
    }
    let Some(sqlite) = &state.sqlite else {
        return None;
    };
    let (file, patch) = {
        let conn = sqlite.lock().expect("sqlite lock");
        let file =
            sqlite_store::patch_file_by_approval(&conn, approval_id).ok().flatten()?;
        let patch = sqlite_store::get_patch(&conn, &file.patch_id).ok().flatten()?;
        (file, patch)
    };
    match check_patch_write(state, &patch, &file) {
        (PatchCheck::Write, _) => {
            // A rejected file never writes, even when the
            // bytes still match the proposal: the explicit
            // reject (or the approval-reject linkage) is a
            // hard stop for this change set, and the loop
            // entry must refuse it just as the apply command
            // refuses it with patch_rejected. Without this,
            // approving the approval after rejecting the
            // Patch would let the loop land the rejected
            // write anyway. The file is already `rejected`,
            // so no sync is needed.
            if file.status == "rejected" {
                let outcome = ToolOutcome {
                    status: crate::loop_engine::CallStatus::Failed,
                    error: Some(ErrorCode::ToolFailed),
                    body: format!(
                        "patch_rejected: the patch was rejected; the write was refused and {} stays rejected",
                        file.patch_file_id
                    ),
                };
                drive(&outcome);
                Some(outcome)
            } else {
                None
            }
        }
        (PatchCheck::AlreadyNew, _) => {
            match sync_patch_file_status(state, &file.patch_file_id, "applied") {
                Ok(_) => {
                    let outcome = ToolOutcome::success(format!(
                        "file already contains the proposed content; no write performed ({} applied)",
                        file.patch_file_id
                    ));
                    drive(&outcome);
                    Some(outcome)
                }
                Err(detail) => {
                    eprintln!(
                        "warning: patch file sync failed after already-new loop check: {detail}"
                    );
                    let outcome = ToolOutcome::unknown();
                    drive(&outcome);
                    Some(outcome)
                }
            }
        }
        (PatchCheck::Stale, _) => {
            if let Err(detail) = sync_patch_file_status(state, &file.patch_file_id, "stale") {
                eprintln!("warning: patch file stale-marking failed: {detail}");
            }
            let outcome = ToolOutcome {
                status: crate::loop_engine::CallStatus::Failed,
                error: Some(ErrorCode::ToolFailed),
                body: format!(
                    "patch_stale: the file changed since the proposal; the write was refused and {} is marked stale",
                    file.patch_file_id
                ),
            };
            drive(&outcome);
            Some(outcome)
        }
        (PatchCheck::Unavailable, _) => {
            let outcome = ToolOutcome::unknown();
            drive(&outcome);
            Some(outcome)
        }
    }
}

/// Approval-reject linkage (plan §4.5): when an approval
/// bound to a PatchFile is rejected, the file becomes
/// `rejected` (pending/failed only; stale stays stale) and
/// its Patch recomputes. Best-effort: a SQLite failure
/// warns and leaves the file pending — the reject itself
/// already stands, and the file can never be applied on a
/// rejected approval anyway.
pub(crate) fn link_patch_file_rejected_on_approval(state: &AppState, approval_id: &str) {
    if state.sqlite_mode() != StateBackend::Sqlite || state.sqlite_is_broken() {
        return;
    }
    let Some(sqlite) = &state.sqlite else {
        return;
    };
    let (file, _patch) = {
        let conn = match sqlite.lock() {
            Ok(conn) => conn,
            Err(_) => return,
        };
        let Some(file) = sqlite_store::patch_file_by_approval(&conn, approval_id)
            .ok()
            .flatten()
        else {
            return;
        };
        if file.status != "pending" && file.status != "failed" {
            return;
        }
        (file, ())
    };
    if let Err(detail) =
        sync_patch_file_status(state, &file.patch_file_id, "rejected")
    {
        eprintln!("warning: patch file reject linkage failed: {detail}");
    }
}

/// P0-C loop planning: a proposed gated call gets its planned
/// Effect at proposal time (the engine calls this right after
/// `request_loop_approval`), and the approval is bound to it.
/// The `(loop_id, call_id, tool)` triple stays a source
/// reference on the approval record; the gate checks
/// `effect_id + input_digest`. Non-gated tools never reach here.
/// Best-effort on the binding persist: the in-memory binding is
/// authoritative for the run, and a loop that restarts becomes
/// `Interrupted` anyway, so a lost binding cannot authorize a
/// later call.
pub(crate) fn plan_loop_effect(
    state: &AppState,
    approval_id: &str,
    binding: &ApprovalBinding,
    args: &std::collections::BTreeMap<String, String>,
) -> Option<EffectFileRecord> {
    let (capability, operation, scope) = match binding.tool.as_str() {
        "fs.write" => (
            "fs",
            "write",
            args.get("path").cloned().unwrap_or_default(),
        ),
        // E2-C unification: loop device writes use the
        // contract triple (device, reminders.set_completed),
        // the same identity the direct route records.
        "reminders.set_completed" => (
            "device",
            "reminders.set_completed",
            args.get("id").cloned().unwrap_or_default(),
        ),
        _ => return None,
    };
    // E2-C §4.2: the proposal-time plan step goes through the
    // shared ledger entry. A Replay/Blocked answer means this
    // exact call was already proposed in this loop — the
    // existing row is the audit trail — so no second planned
    // row is recorded (a second row would collide on the
    // UNIQUE idempotency key) and the approval proceeds
    // unbound; the dispatch gate and the record_loop_effect
    // fallback still apply.
    let record = match ledger_entry(
        state,
        execution_for_loop(state, &binding.loop_id),
        capability,
        operation,
        &scope,
        Some(crate::loop_engine::args_digest(&binding.tool, args)),
        Some(approval_id.to_string()),
    ) {
        LedgerEntryDecision::Entered(entry) => entry.effect,
        LedgerEntryDecision::Replay(_) | LedgerEntryDecision::Blocked(_) => return None,
    };
    let mut approvals = state.approvals.lock().expect("approval lock");
    if let Some(approval) = approvals.get_mut(approval_id) {
        approval.effect_binding = Some(record.effect_id.clone());
        let bound = approval.clone();
        drop(approvals);
        if let Err(detail) = persist_approval(state, approval_id, &bound) {
            eprintln!("warning: loop effect binding persistence failed: {detail}");
        }
    }
    // P3-B grouping (§4.2): a gated fs.write proposal joins
    // the (execution, worktree) Patch. Grouping is fail-open
    // (see maybe_group_patch); it never changes the proposal.
    if binding.tool == "fs.write" {
        if let Some(text) = args.get("text") {
            maybe_group_patch(
                state,
                &record,
                approval_id,
                args.get("path").map(String::as_str).unwrap_or(""),
                text,
            );
        }
    }
    Some(record)
}

/// P0-C device planning digest: the unified Q5 digest of the
/// executed (reminder, completed) pair, shared by actions_create
/// (planned row) and device_set (gate check). Identical to the
/// phase-2 digest, so no gate or consumption moves.
pub(crate) fn device_effect_digest(reminder_id: &str, target_completed: bool) -> String {
    crate::operation_binding::operation_digest(
        DEVICE_ACTION,
        Some("set_completed"),
        &std::collections::BTreeMap::from([
            ("id".to_string(), reminder_id.to_string()),
            ("completed".to_string(), target_completed.to_string()),
        ]),
    )
}

/// P0-C reconciliation driver, shared by `/effects/reconcile`
/// and `actions_refresh`. The caller guarantees the Effect is
/// `unknown` and hands over its device action. Returns the new
/// Effect row, or an error string: `effect_action_mismatch`
/// when the backing action is no longer `unknown`.
/// Hard constraint, mirroring the device rule: a failed or
/// inconclusive re-check never writes `unknown` as `failed`.
/// Only a conclusive proof lands on `reconciled`: a state match
/// (`completed`) or a missing target (`failed`, because a write
/// cannot land on a reminder that no longer exists). Anything
/// else (query error, unchanged state) returns the Effect to
/// `unknown` via `reconciling -> unknown`.
/// P0-R: a conclusive device verdict also writes its reconcile
/// Evidence mirror (best-effort, derived data): `verified` for
/// a completed re-check, `mismatch` for a failed one.
/// Inconclusive re-checks write no mirror.
pub(crate) fn reconcile_device_effect(
    state: &AppState,
    effect: &EffectFileRecord,
    action: &crate::device_store::DeviceActionRecord,
) -> Result<EffectFileRecord, String> {
    if effect.status != "unknown" {
        return Err("effect_not_unknown".to_string());
    }
    if action.status != "unknown" {
        return Err("effect_action_mismatch".to_string());
    }
    transition_effect(state, &effect.effect_id, "reconciling", None, None)
        .map_err(|_| "effect_transition_failed".to_string())?;
    let outcome =
        resolve_unknown(&state.device_backend, &action.reminder_id, action.target_completed);
    reconcile_device_effect_with_outcome(state, effect, outcome)
}

/// Same reconciliation driver, but with a re-check outcome the
/// caller already computed (so `actions_refresh` resolves once
/// and drives both the action and its Effect from that single
/// observation, never from two queries that could disagree).
pub(crate) fn reconcile_device_effect_with_outcome(
    state: &AppState,
    effect: &EffectFileRecord,
    outcome: ResolveOutcome,
) -> Result<EffectFileRecord, String> {
    match outcome {
        ResolveOutcome::Completed(reminder) => {
            let reconciliation = Reconciliation {
                result: "completed".to_string(),
                checked_ms: crate::effect_store::now_ms(),
                detail: None,
            };
            let record = transition_effect(
                state,
                &effect.effect_id,
                "reconciled",
                Some(reconciliation),
                None,
            )
            .map_err(|_| "effect_transition_failed".to_string())?;
            // P0-R reconcile mirror: the completed re-check is
            // observed as a verified Evidence row (best-effort).
            let draft = crate::evidence::OwnedEvidence {
                effect_id: effect.effect_id.clone(),
                execution_id: effect.execution_id.clone(),
                source: "reconcile".to_string(),
                verdict: "verified".to_string(),
                reason: "record_match".to_string(),
                observed_json: serde_json::to_string(&serde_json::json!({
                    "kind": "reminder",
                    "completed": reminder.completed,
                }))
                .unwrap_or_else(|_| "{}".to_string()),
                checked_ms: crate::effect_store::now_ms() as i64,
                origin_device_id: state.origin_device_id.clone(),
                schema_version: 1,
            };
            record_evidence_best_effort(state, &draft);
            Ok(record)
        }
        ResolveOutcome::Failed(e) => {
            let reconciliation = Reconciliation {
                result: "failed".to_string(),
                checked_ms: crate::effect_store::now_ms(),
                detail: Some(e.to_string()),
            };
            let record = transition_effect(
                state,
                &effect.effect_id,
                "reconciled",
                Some(reconciliation),
                None,
            )
            .map_err(|_| "effect_transition_failed".to_string())?;
            // P0-R reconcile mirror: the missing target is
            // observed as a mismatch Evidence row (best-effort).
            let draft = crate::evidence::OwnedEvidence {
                effect_id: effect.effect_id.clone(),
                execution_id: effect.execution_id.clone(),
                source: "reconcile".to_string(),
                verdict: "mismatch".to_string(),
                reason: "target_missing".to_string(),
                observed_json: serde_json::to_string(&serde_json::json!({"kind": "absent"}))
                    .unwrap_or_else(|_| "{}".to_string()),
                checked_ms: crate::effect_store::now_ms() as i64,
                origin_device_id: state.origin_device_id.clone(),
                schema_version: 1,
            };
            record_evidence_best_effort(state, &draft);
            Ok(record)
        }
        ResolveOutcome::StillUnknown(maybe_err) => {
            // Inconclusive: back to unknown, no reconciliation
            // conclusion attached (a stale conclusion must never
            // masquerade as a verdict). The detail, if any, is
            // carried on the action record by the caller.
            let _ = maybe_err;
            transition_effect(state, &effect.effect_id, "unknown", None, None)
                .map_err(|_| "effect_transition_failed".to_string())
        }
    }
}

/// P0-R generalized reconciliation driver, used by
/// P3-C: the Evidence a verify/reconcile needs for one
/// Effect. fs classes use the write-time baseline (source
/// `write`); a test run's only Evidence is source `test`
/// (the driver inserts it at completion). A failed lookup
/// degrades to None (the legacy path, which can only verify,
/// never falsely mismatch).
pub(crate) fn latest_evidence_for_effect(
    state: &AppState,
    effect: &EffectFileRecord,
) -> Option<crate::sqlite_store::EvidenceRow> {
    let source = if effect.capability == "test" && effect.operation == "run" {
        "test"
    } else {
        "write"
    };
    let sqlite = state.sqlite.as_ref()?;
    let conn = sqlite.lock().expect("sqlite lock");
    match crate::sqlite_store::latest_evidence_for_effect_by_source(
        &conn,
        &effect.effect_id,
        source,
    ) {
        Ok(row) => row,
        Err(detail) => {
            eprintln!("warning: evidence lookup failed: {detail}");
            None
        }
    }
}

/// `/effects/reconcile`. First half is the device path,
/// unchanged: status checks, move to `reconciling`, conclusion
/// write-back, failure constraints. Every other class goes
/// through the observation dispatch in `evidence.rs`:
/// - `unknown` and `started` are accepted; a `started` row
///   first crosses the legal edge `started -> unknown`.
/// - a landed observation reconciles with `completed` and a
///   verified mirror; a device-reminder-missing observation
///   reconciles with `failed` and a mismatch mirror; an
///   inconclusive observation returns the row to `unknown`
///   with no mirror and no conclusion.
/// - rows with no observation method answer
///   `effect_no_readback`; rows without the information an
///   observation needs answer `evidence_missing`.
///
/// The driver never rewrites a terminal state and never
/// invents a method for a class that has none.
pub(crate) fn reconcile_effect(
    state: &AppState,
    effect: &EffectFileRecord,
) -> Result<EffectFileRecord, String> {
    if effect.status != "unknown" && effect.status != "started" {
        return Err("effect_not_unknown".to_string());
    }
    // Validate before any mutation, so a 409 leaves the row
    // exactly as it was (a started row that fails validation
    // stays started, not silently crossed to unknown).
    let device_action = if matches!(effect.capability.as_str(), "device" | "devices") {
        let action = {
            let actions = state.actions.lock().expect("action lock");
            actions
                .values()
                .find(|a| {
                    a.effect_id.as_deref() == Some(&effect.effect_id)
                        || (effect.execution_id.is_some()
                            && a.execution_id == effect.execution_id)
                })
                .cloned()
        };
        match action {
            Some(action) => {
                if action.status != "unknown" {
                    return Err("effect_action_mismatch".to_string());
                }
                Some(action)
            }
            // E2-C unification: a device row without a backing
            // action (loop writes have none) falls through to
            // the generic reconcile path instead of 409ing —
            // the generic path recovers the target from the
            // row's own digest (see device_target_from_digest).
            None => None,
        }
    } else {
        None
    };
    let outcome = if device_action.is_none() {
        // Write-time baseline for classes that need it (export,
        // rename); test runs load their Test Evidence instead.
        // Absent in JSONL mode and for legacy rows; a failed
        // lookup degrades to the legacy path (which stays
        // honest: it can only verify, never falsely mismatch).
        let write_evidence = latest_evidence_for_effect(state, effect);
        match crate::evidence::reconcile_outcome(state, effect, write_evidence.as_ref()) {
            Ok(outcome) => Some(outcome),
            Err(crate::evidence::ObserveError::NoMethod) => {
                return Err("effect_no_readback".to_string());
            }
            Err(crate::evidence::ObserveError::MissingEvidence) => {
                return Err("evidence_missing".to_string());
            }
        }
    } else {
        None
    };
    // A `started` row first crosses the legal edge
    // `started -> unknown`, then follows the normal driver.
    let mut effect = effect.clone();
    if effect.status == "started" {
        effect = transition_effect(state, &effect.effect_id, "unknown", None, None)
            .map_err(|_| "effect_transition_failed".to_string())?;
    }
    if let Some(action) = device_action {
        return reconcile_device_effect(state, &effect, &action);
    }
    let outcome = outcome.expect("non-device reconcile has an outcome");
    match outcome {
        crate::evidence::ReconcileOutcome::Landed { observed, reason } => {
            transition_effect(state, &effect.effect_id, "reconciling", None, None)
                .map_err(|_| "effect_transition_failed".to_string())?;
            let reconciliation = Reconciliation {
                result: "completed".to_string(),
                checked_ms: crate::effect_store::now_ms(),
                detail: None,
            };
            let record = transition_effect(
                state,
                &effect.effect_id,
                "reconciled",
                Some(reconciliation),
                None,
            )
            .map_err(|_| "effect_transition_failed".to_string())?;
            let draft = crate::evidence::OwnedEvidence {
                effect_id: effect.effect_id.clone(),
                execution_id: effect.execution_id.clone(),
                source: "reconcile".to_string(),
                verdict: "verified".to_string(),
                reason: reason.to_string(),
                observed_json: serde_json::to_string(&observed).unwrap_or_else(|_| "{}".to_string()),
                checked_ms: crate::effect_store::now_ms() as i64,
                origin_device_id: state.origin_device_id.clone(),
                schema_version: 1,
            };
            record_evidence_best_effort(state, &draft);
            Ok(record)
        }
        crate::evidence::ReconcileOutcome::NotLanded { observed, reason } => {
            transition_effect(state, &effect.effect_id, "reconciling", None, None)
                .map_err(|_| "effect_transition_failed".to_string())?;
            let reconciliation = Reconciliation {
                result: "failed".to_string(),
                checked_ms: crate::effect_store::now_ms(),
                detail: None,
            };
            let record = transition_effect(
                state,
                &effect.effect_id,
                "reconciled",
                Some(reconciliation),
                None,
            )
            .map_err(|_| "effect_transition_failed".to_string())?;
            let draft = crate::evidence::OwnedEvidence {
                effect_id: effect.effect_id.clone(),
                execution_id: effect.execution_id.clone(),
                source: "reconcile".to_string(),
                verdict: "mismatch".to_string(),
                reason: reason.to_string(),
                observed_json: serde_json::to_string(&observed).unwrap_or_else(|_| "{}".to_string()),
                checked_ms: crate::effect_store::now_ms() as i64,
                origin_device_id: state.origin_device_id.clone(),
                schema_version: 1,
            };
            record_evidence_best_effort(state, &draft);
            Ok(record)
        }
        crate::evidence::ReconcileOutcome::Inconclusive { .. } => {
            transition_effect(state, &effect.effect_id, "reconciling", None, None)
                .map_err(|_| "effect_transition_failed".to_string())?;
            transition_effect(state, &effect.effect_id, "unknown", None, None)
                .map_err(|_| "effect_transition_failed".to_string())
        }
    }
}

/// E2-A §2.4: idempotency gate for the payload-free connector
/// writes (connect / disconnect / unlink). The recorded key
/// cannot identify a replay on its own: `record_connector_effect`
/// mints a fresh adapter Execution per write, so the full key is
/// unique per call, and the digest commits only to
/// (capability, operation, scope) — never to a payload. The
/// gate therefore matches on the latest Effect for the same
/// (capability, scope): only a repeat of the latest write,
/// with no intervening write to the same scope, is a replay.
/// That keeps the tested cycles honest — connect →
/// disconnect → connect is a new write (the disconnect
/// intervened), while connect → connect is a replay — and it
/// is why the payload-bearing writes (register / delete /
/// capture / fulfill / update) are NOT gated here: a
/// content-blind digest would swallow a distinct second
/// update, mask a consumed ticket, or turn a 404/409 into a
/// replay. Those routes either refuse the repeat (404/409,
/// no second row) or mint a genuinely new entity (link,
/// capture) or version (update), so no duplicate row exists
/// to close there.
pub(crate) fn check_connector_write(
    state: &AppState,
    capability: &str,
    operation: &str,
    scope: &str,
) -> IdempotencyDecision {
    let digest = crate::operation_binding::operation_digest(
        &format!("{capability}.{operation}"),
        None,
        &std::collections::BTreeMap::from([("id".to_string(), scope.to_string())]),
    );
    let Some(records) = effects_snapshot(state) else {
        return IdempotencyDecision::Unavailable;
    };
    let Some(prior) = records
        .iter()
        .filter(|r| r.capability == capability && r.scope == scope)
        .max_by_key(|r| effect_number(&r.effect_id))
    else {
        return IdempotencyDecision::Proceed;
    };
    if prior.operation != operation || prior.input_digest.as_deref() != Some(digest.as_str()) {
        return IdempotencyDecision::Proceed;
    }
    match prior.execution_id.as_deref() {
        Some(execution_id) => check_idempotency(
            state,
            Some(execution_id),
            capability,
            operation,
            scope,
            Some(&digest),
            None,
        ),
        // Legacy row without attribution: the identity match
        // itself proves the replay; judge by terminality.
        None => {
            if crate::effect_store::is_terminal_effect_status(&prior.status) {
                IdempotencyDecision::Replay(prior.clone())
            } else {
                IdempotencyDecision::Blocked(prior.clone())
            }
        }
    }
}

/// Phase 2 management-plane Effect helper: connector and vault
/// writes carry no approval, so the digest commits to the
/// operation and the affected id in the unified Q5 shape, and the
/// status is always `completed` (these handlers only return
/// success after the mutation persisted).
///
/// E2-C §4.3: the helper goes through the shared ledger entry.
/// A caller-provided Execution (a task/loop that triggered the
/// write) is reused, so the Effect is attributed to the attempt
/// that caused it; with no caller Execution — every direct route
/// today — the adapter Execution fallback is kept. The lifecycle
/// chain is unchanged: it still runs through the single
/// transition enforcement point (`transition_effect_chain`,
/// inside `ledger_entry_finish`), compressed planned →
/// authorized → started → succeeded as before. The idempotency
/// gate inside `ledger_entry` can only fire with a reused
/// Execution (a fresh adapter Execution makes the key unique);
/// the direct routes keep their route-level
/// `check_connector_write` replay guard (E2-A §2.4). A
/// Replay/Blocked answer records no second row.
///
/// `pub` (not `pub(crate)`) so the E2-C integration test can
/// drive the reuse path directly: no task/loop path performs a
/// connector write yet, so no HTTP route can supply a caller
/// Execution today.
pub fn record_connector_effect(
    state: &AppState,
    execution_id: Option<String>,
    capability: &str,
    operation: &str,
    scope: &str,
) {
    let digest = crate::operation_binding::operation_digest(
        &format!("{capability}.{operation}"),
        None,
        &std::collections::BTreeMap::from([("id".to_string(), scope.to_string())]),
    );
    // P0-C: management-plane writes have no separate plan or
    // approval step, so the lifecycle chain is compressed in
    // this helper (contract §4: process states may be
    // compressed, order never changes): planned at the write
    // request, authorized by the request itself, started, then
    // succeeded. The single in-memory row ends at `succeeded`;
    // the JSONL history holds the chain, last line wins.
    if let LedgerEntryDecision::Entered(entry) = ledger_entry(
        state,
        execution_id,
        capability,
        operation,
        scope,
        Some(digest),
        None,
    ) {
        let _ = ledger_entry_finish(state, &entry.effect.effect_id, LedgerOutcome::Succeeded);
    }
}

