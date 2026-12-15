//! server::serve — split from server.rs in R0
//! (zero behavior change; pure file move).

use super::*;

/// E2-B §3.2: the background assignment sweeper. One task,
/// one pass every 10 s, forever; it spawns no commands and
/// records no Effect (see `AppState::sweep_expired_assignments`).
/// Started by `serve` at gateway startup, at the same level as
/// the recovery scan. The caller aborts the handle on shutdown;
/// a pass already in flight finishes under the SQLite lock.
pub fn spawn_assignment_sweeper(state: AppState) -> tokio::task::JoinHandle<()> {
    tokio::spawn(async move {
        loop {
            tokio::time::sleep(Duration::from_secs(10)).await;
            state.sweep_expired_assignments();
            // D1-3: the Outbox deliverer rides the same
            // 10 s tick — no second scheduler.
            state.deliver_pending_outbox();
            // NS-1: one background observation of the
            // files root rides the same 10 s tick — no
            // second scheduler. Runs after Outbox
            // delivery (Q-NS-03); the step is
            // independent (returns `()`, never errors),
            // so it cannot short-circuit the tick.
            state.observe_files_root_once();
            // D1-3 C-1: due timed Outbox rows ride the
            // same tick, after the event channel and
            // before due worker runs — no second scheduler.
            // D1-3 C-2: the due pass is async (a scheduled
            // send can take up to 30 s in AppleScript).
            state.deliver_due_outbox().await;
            // AO-2: due timers ride the same tick,
            // after the Outbox due pass and before due
            // worker runs (plan §4 order) — no second
            // scheduler.
            state.drive_due_timers();
            // AO-3: pending agent events wake loop Runs
            // from the same tick, after due timers fire
            // (a just-fired timer event is claimed in
            // this same pass) — no second scheduler.
            state.drive_wake_events();
            // E2-D batch 2: due deferred runs start from
            // the same tick — no second scheduler.
            state.start_due_worker_runs().await;
            // ORC-5: the swarm drive rides the same
            // 10 s tick, AFTER due worker runs (the
            // drive creates step runs; the due pass
            // must see them first) — no second
            // scheduler.
            crate::task_runner::drive_ready_swarms(state.clone()).await;
        }
    })
}

pub async fn serve(
    listener: tokio::net::TcpListener,
    state: AppState,
) -> std::io::Result<()> {
    // Phase 5: Ctrl-C stops the server gracefully instead of
    // leaving in-flight requests cut off mid-response.
    let shutdown = async {
        let _ = tokio::signal::ctrl_c().await;
        println!("mock-gateway shutting down");
    };
    // E2-B §3.2: the assignment sweeper runs for the life of
    // the server; abort it once the listener stops.
    let sweeper = spawn_assignment_sweeper(state.clone());
    let result = axum::serve(listener, app(state.clone()))
        .with_graceful_shutdown(shutdown)
        .await;
    sweeper.abort();
    // P0-E clean-shutdown hook: this is the ONE normal-exit
    // path (Ctrl-C graceful shutdown). The cleanup runs after
    // the listener stops, best-effort, and never changes the
    // serve result: a failed cleanup is logged, and the next
    // startup's recovery scan closes whatever it missed.
    // SIGTERM has no handler here (pre-existing: only Ctrl-C
    // is graceful), and kill -9 never reaches this by design.
    state.sqlite_shutdown_cleanup();
    result
}
