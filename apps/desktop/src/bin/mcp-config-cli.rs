//! MCP config one-click writer CLI: merge the `bu2agent` stdio
//! server entry into a Claude Desktop or Cursor config file
//! (merge + backup + validate; never overwrites other entries).
//!
//! Usage:
//! ```sh
//! cargo run -p agent-desktop --bin mcp-config-cli -- --client claude --bin /Applications/bu2agent.app/Contents/MacOS/bu2-mcp-server --db ~/Library/Application\ Support/bu2agent/gateway.sqlite3
//! cargo run -p agent-desktop --bin mcp-config-cli -- --client cursor --bin /path/to/bu2-mcp-server --db /path/to/gateway.sqlite3
//! ```
//! `--config` overrides the client-default config path;
//! `--home` overrides `$HOME` for path resolution. The client
//! must be restarted for the new server to load.

use std::path::PathBuf;

use agent_desktop::mcp_config::{
    antigravity_config_path, claude_desktop_config_path, cursor_config_path,
    merge_mcp_server_config, McpServerEntry,
};

fn arg_value(args: &[String], name: &str) -> Option<String> {
    args.windows(2)
        .find(|w| w[0] == name)
        .map(|w| w[1].clone())
}

fn home_dir(args: &[String]) -> PathBuf {
    if let Some(home) = arg_value(args, "--home") {
        return PathBuf::from(home);
    }
    PathBuf::from(std::env::var("HOME").unwrap_or_else(|_| ".".to_string()))
}

fn main() {
    let args: Vec<String> = std::env::args().collect();
    let client = arg_value(&args, "--client").unwrap_or_else(|| "claude".to_string());
    let bin = match arg_value(&args, "--bin") {
        Some(bin) if !bin.is_empty() => bin,
        _ => {
            eprintln!("usage: mcp-config-cli --client antigravity|claude|cursor --bin /abs/path/to/bu2-mcp-server --db /abs/path/to/gateway.sqlite3 [--device-backend eventkit|fake] [--config /path/to/config.json] [--home /path]");
            std::process::exit(2);
        }
    };
    let db = match arg_value(&args, "--db") {
        Some(db) if !db.is_empty() => db,
        _ => {
            eprintln!("usage: mcp-config-cli --client antigravity|claude|cursor --bin /abs/path/to/bu2-mcp-server --db /abs/path/to/gateway.sqlite3 [--device-backend eventkit|fake] [--config /path/to/config.json] [--home /path]");
            std::process::exit(2);
        }
    };
    let home = home_dir(&args);
    let path = match arg_value(&args, "--config") {
        Some(config) => PathBuf::from(config),
        None => match client.as_str() {
            "antigravity" => antigravity_config_path(&home),
            "claude" => claude_desktop_config_path(&home),
            "cursor" => cursor_config_path(&home),
            _ => {
                eprintln!("unknown --client {client} (want antigravity, claude or cursor)");
                std::process::exit(2);
            }
        },
    };
    if !std::path::Path::new(&bin).is_absolute() {
        eprintln!("--bin must be an absolute path (stdio servers are spawned directly, no shell)");
        std::process::exit(2);
    }
    if !std::path::Path::new(&db).is_absolute() {
        eprintln!("--db must be an absolute path");
        std::process::exit(2);
    }
    let mut entry = McpServerEntry::new(bin, db);
    let backend_choice = arg_value(&args, "--device-backend").or_else(|| {
        if cfg!(target_os = "macos") {
            Some("eventkit".to_string())
        } else {
            None
        }
    });
    if let Some(backend) = backend_choice {
        entry = entry.with_env("MOCK_DEVICE_BACKEND", backend);
    }
    match merge_mcp_server_config(&path, "bu2agent", &entry) {
        Ok(report) => {
            println!("wrote {}", report.path.display());
            match &report.backup {
                Some(backup) => println!("backup {}", backup.display()),
                None => println!("no previous config file (created new)"),
            }
            println!("restart {client} for the bu2agent server to load");
        }
        Err(detail) => {
            eprintln!("mcp-config-cli: {detail}");
            std::process::exit(1);
        }
    }
}
