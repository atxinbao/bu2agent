//! `bu2-mcp-server`: the R5 Local MCP Server stdio binary.
//!
//! One process per client session (Claude Desktop / Cursor spawn
//! it); stdin EOF ends the process. Startup only reads the model
//! cache — it never triggers a backfill and never writes the
//! database except for read-audit rows and pilot-write Effect
//! rows. All diagnostics go to stderr; stdout belongs to the
//! MCP protocol frames.
//!
//! Database location, in order:
//!   1. `MOCK_SQLITE_PATH` (explicit file),
//!   2. `BU2AGENT_APP_DATA_DIR/gateway.sqlite3`,
//!   3. `$HOME/Library/Application Support/bu2agent/gateway.sqlite3`
//!      (the gateway's own rule — both processes open the same file).

use std::sync::Arc;

use bu2_mcp::{resolve_app_data_dir, resolve_db_path, resolve_origin_device_id, select_device_backend, try_load_embedder, Bu2McpServer, McpState};
use bu2_storage_graph::sqlite_store::open_db;

#[tokio::main]
async fn main() {
    let db_path = resolve_db_path();
    let app_data_dir = resolve_app_data_dir();
    let conn = match open_db(&db_path) {
        Ok(conn) => conn,
        Err(detail) => {
            eprintln!("bu2-mcp-server: cannot open database {}: {detail}", db_path.display());
            std::process::exit(1);
        }
    };
    let embedder = try_load_embedder(&app_data_dir);
    let backend = select_device_backend();
    let state = Arc::new(McpState::new(
        conn,
        embedder,
        backend,
        resolve_origin_device_id(),
    ));
    let server = Bu2McpServer::new(state);
    if let Err(detail) = server.serve_stdio().await {
        eprintln!("bu2-mcp-server: {detail}");
        std::process::exit(1);
    }
}
