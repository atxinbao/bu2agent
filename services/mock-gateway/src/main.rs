//! Mock Gateway binary: serves the pure-logic state machine in
//! `mock_gateway` over HTTP via `server.rs`.
//!
//! Localhost only by default. Override with MOCK_GATEWAY_ADDR,
//! e.g. `MOCK_GATEWAY_ADDR=127.0.0.1:3001 cargo run -p mock-gateway`.
//! Approval records persist to MOCK_APPROVALS_PATH (JSONL) when
//! set; when unset, records stay memory-only (see server.rs).
//! Chat uses DeepSeek (model `deepseek-flash`) when a key is
//! configured: env DEEPSEEK_API_KEY, else the OS keychain
//! handle `deepseek`; without a key, chat keeps the Mock echo.
//! Ctrl-C stops the server gracefully (see server::serve).

#[tokio::main]
async fn main() {
    // 壳回归专用参数跳过凭据读取，正常启动仍按 env、Keychain 顺序取 key。
    // AO-6 (Q-AO6-01/Q-AO6-02): the config is keyless; the broker holds
    // the key. Both are resolved once here and passed in
    // together — nothing downstream re-resolves credentials.
    let (config, broker) = if std::env::args().any(|arg| arg == "--mock-chat") {
        (
            mock_gateway::deepseek::DeepSeekConfig::disabled(),
            mock_gateway::deepseek::DeepSeekCredentialBroker::disabled(),
        )
    } else {
        (
            mock_gateway::deepseek::DeepSeekConfig::from_env(),
            mock_gateway::deepseek::DeepSeekCredentialBroker::from_env_and_keychain(),
        )
    };
    println!(
        "chat backend: {}",
        if broker.has_key() {
            "deepseek"
        } else {
            "mock echo (no key configured or test mode)"
        }
    );
    let state = mock_gateway::server::AppState::from_deepseek_config(config, broker);
    // P0-E fail-closed startup: if the recovery scan could not
    // establish this process's worker identity, the gateway
    // must not open with a half-scanned assignment table.
    if state.sqlite_recovery_failed() {
        eprintln!("mock-gateway refusing to start: P0-E recovery scan failed (see above); fix the database and restart");
        std::process::exit(1);
    }
    let addr =
        std::env::var("MOCK_GATEWAY_ADDR").unwrap_or_else(|_| "127.0.0.1:3001".to_string());
    let listener = tokio::net::TcpListener::bind(&addr)
        .await
        .expect("bind mock gateway listener");
    println!("mock-gateway listening on http://{addr}");
    // AO-3 (AO3-J1): the gateway writes its own lockfile
    // on startup, whoever started it, so the shell can
    // attach to a launchd/terminal gateway. Only when no
    // live lock exists — never clobber a live gateway's
    // lock. Best-effort: a failed write must not stop
    // the gateway.
    let lock_pid = std::process::id();
    let lock_port = listener.local_addr().map(|a| a.port()).unwrap_or(3001);
    if mock_gateway::gateway_lock::live_lock().is_none() {
        let lock = mock_gateway::gateway_lock::GatewayLock {
            pid: lock_pid,
            port: lock_port,
            started_at_ms: mock_gateway::gateway_lock::now_ms(),
        };
        if let Err(detail) = mock_gateway::gateway_lock::write_lock(&lock) {
            eprintln!("warning: gateway lockfile write failed: {detail}");
        }
    }
    let served = {
        // R1: start the search backfill loop when the
        // index is incomplete (it resumes from the
        // cursor table and no-ops when every source is
        // done). The manual POST /api/search/backfill
        // trigger remains available either way.
        mock_gateway::search_backfill::spawn_search_backfill(&state);
        // R3: load the embedding model in the
        // background (never blocks startup) and start
        // the vector backfill once it is in. A
        // missing model only logs a warning — the
        // gateway stays FTS-only.
        mock_gateway::vector_backfill::spawn_embedder_load(&state);
        // R4 Q-R4-06 (a): first-boot hot sync — mail +
        // calendar + contacts once, in the background,
        // so the first launch warms the index. Never
        // blocks startup; a failed run only logs and
        // retries on the next start.
        mock_gateway::first_boot::spawn_first_boot_hot_sync(&state);
        mock_gateway::server::serve(listener, state).await
    };
    // Graceful stop (Ctrl-C): remove the lock, but only
    // if it still names this process.
    mock_gateway::gateway_lock::remove_lock_if_ours(lock_pid);
    served.expect("serve mock gateway");
}
