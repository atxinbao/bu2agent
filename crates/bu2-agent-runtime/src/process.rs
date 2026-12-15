//! Worker process primitives: the `worker_runs` row type
//! and the process-group helpers (alive probe, group kill).
//!
//! Moved verbatim from services/mock-gateway/src/worker.rs
//! (R0 crate split, zero behavior change). `worker.rs` keeps
//! `pub use` re-exports so `mock_gateway::worker::{...}`
//! paths keep working.

use serde::{Deserialize, Serialize};
use std::process::Stdio;

/// Row of the `worker_runs` table (SQLite v4, plan §3.5).
/// `truncated` and the three `binding_*` columns are slice
/// additions the plan's field list implies elsewhere: the
/// truncated flag is §3.3/§4.1's output contract, and the
/// frozen binding is §2.3's run-row snapshot.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct WorkerRunRow {
    pub run_id: String,
    pub execution_id: Option<String>,
    pub assignment_id: Option<String>,
    pub worker_session_id: Option<String>,
    pub command: String,
    pub argv_json: String,
    pub cwd: String,
    pub timeout_ms: i64,
    pub status: String,
    pub exit_code: Option<i64>,
    pub pid: Option<i64>,
    pub started_ms: Option<i64>,
    pub finished_ms: Option<i64>,
    pub tail: String,
    pub truncated: bool,
    pub effect_id: Option<String>,
    /// P3-C: the approval this run was authorized by, when
    /// one was presented at creation (digest-bound approvals
    /// are consumed at creation; loop-bound approvals were
    /// already consumed by the loop). The driver copies it
    /// onto the completion Effect for attribution.
    pub approval_id: Option<String>,
    pub binding_location_id: Option<String>,
    pub binding_worktree_id: Option<String>,
    pub binding_root_digest: Option<String>,
    pub schema_version: i64,
    /// E2-D §5: latest in-flight progress, as JSON text
    /// `{"elapsed_ms": <n>, "output_bytes": <n>,
    /// "tail_lines": <n>}` — all three fields numeric counts,
    /// never text. Written at most every 5 s by the driver
    /// while the run is queued/running; NULL before the first
    /// write (and for runs that finish faster). Old rows read
    /// NULL (column backfill, SQLite stays v4).
    #[serde(default)]
    pub progress_json: Option<String>,
    /// E2-D batch 2: run-at time (epoch ms). Some only for
    /// deferred runs (a future `start_at_ms` at creation);
    /// None means immediate (no delay). Old rows read NULL
    /// (column backfill, SQLite stays v13).
    #[serde(default)]
    pub start_at_ms: Option<i64>,
    /// E2-D batch 2: plain integer priority, default 0,
    /// larger first. Effective only at the sweeper's
    /// due-fetch ordering (`(priority DESC, seq ASC)`).
    /// Old rows read NULL (column backfill); the fetch
    /// orders NULL as 0 (COALESCE).
    #[serde(default)]
    pub priority: Option<i64>,
    /// ORC-5 (Q-R5-09): the swarm this run belongs to,
    /// when the run is part of a fan-out. None for every
    /// pre-ORC-5 run and for all serial runs. A run with
    /// a swarm_id bypasses the one-run-per-Execution
    /// guard (see `create_worker_run` in sqlite_store):
    /// fan-out runs N steps on the same Execution in
    /// parallel by design, and the swarm drive — not
    /// the run finisher — owns their terminal close.
    #[serde(default)]
    pub swarm_id: Option<String>,
}

// --- process-group primitives ---
//
// No `libc` dependency is added for these: the Unix side
// drives the `kill` binary (argv, no shell) and the
// Windows side drives `taskkill`. Both are best-effort
// booleans; a failed kill never fabricates a status.

/// Unix `kill(pid, 0)` equivalent: is the pid alive?
/// Windows: `tasklist` filtered by pid. A probe failure
/// reads as "not alive" (fail-closed for the scan: a
/// process we cannot prove alive is `lost`, never silently
/// kept). A zombie counts as dead: `kill(pid, 0)` succeeds
/// for an unreaped zombie, and a scan that reads a zombie
/// as alive would "orphan" a process that is already gone
/// (Linux reads `/proc/<pid>/stat` for the Z state).
pub fn process_alive(pid: i64) -> bool {
    #[cfg(target_os = "macos")]
    {
        // macOS 没有 /proc；kill -0 会把尚未回收的僵尸误判为存活。
        // 只读取状态列，避免将已经退出的进程送入恢复/终止流程。
        std::process::Command::new("/bin/ps")
            .args(["-p", &pid.to_string(), "-o", "stat="])
            .output()
            .ok()
            .filter(|out| out.status.success())
            .is_some_and(|out| {
                let state = String::from_utf8_lossy(&out.stdout);
                let state = state.trim();
                !state.is_empty() && !state.starts_with('Z') && !state.starts_with('X')
            })
    }
    #[cfg(target_os = "linux")]
    {
        if let Ok(stat) = std::fs::read_to_string(format!("/proc/{pid}/stat")) {
            // comm is parenthesized and may contain spaces:
            // the state is the field after the last ')'.
            if let Some(after) = stat.rsplit_once(") ") {
                if let Some(state) = after.1.split_whitespace().next() {
                    return state != "Z" && state != "X";
                }
            }
        }
        // No /proc entry (or unreadable): fall through to
        // kill -0 below.
    }
    #[cfg(all(unix, not(target_os = "macos")))]
    {
        std::process::Command::new("kill")
            .arg("-0")
            .arg(pid.to_string())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .status()
            .map(|status| status.success())
            .unwrap_or(false)
    }
    #[cfg(windows)]
    {
        let output = std::process::Command::new("tasklist")
            .args(["/FI", &format!("PID eq {pid}"), "/NH"])
            .output();
        match output {
            Ok(out) => String::from_utf8_lossy(&out.stdout).contains(&pid.to_string()),
            Err(_) => false,
        }
    }
    #[cfg(not(any(unix, windows)))]
    {
        let _ = pid;
        false
    }
}

/// Kill a whole process group: Unix `kill -<signal>
/// -<pgid>` (the child is its own group leader via
/// `setsid`, so pgid == child pid); Windows
/// `taskkill /PID <pid> /T /F` (signal ignored).
pub fn kill_process_group(pid: i64, signal: &str) -> bool {
    #[cfg(unix)]
    {
        // NOTE: `/usr/bin/kill` parses a bare `-<pgid>` as
        // an option (and silently kills nothing), so the
        // group id must follow `--`. Verified against a
        // real process tree: without `--`, exit 0 and both
        // processes survive; with `--`, the group dies.
        std::process::Command::new("kill")
            .args(["-s", signal, "--", &format!("-{pid}")])
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .status()
            .map(|status| status.success())
            .unwrap_or(false)
    }
    #[cfg(windows)]
    {
        let _ = signal;
        std::process::Command::new("taskkill")
            .args(["/PID", &pid.to_string(), "/T", "/F"])
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .status()
            .map(|status| status.success())
            .unwrap_or(false)
    }
    #[cfg(not(any(unix, windows)))]
    {
        let _ = (pid, signal);
        false
    }
}
