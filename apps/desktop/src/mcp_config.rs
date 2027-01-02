//! R5 (Q-R5-05 (a)): one-click MCP client configuration
//! writer.
//!
//! Writes the `bu2agent` stdio server entry into a Claude
//! Desktop or Cursor `mcpServers` config file. Merge, never
//! overwrite: the existing file is read, every other server
//! entry is kept as-is (deep-equal after the write), only the
//! `bu2agent` entry is added or replaced, the original file is
//! backed up before the write, and the written file is
//! re-read and validated as JSON afterwards (a validation
//! failure restores the backup).
//!
//! The writer never goes through the loop's `fs.write` tool:
//! writing another application's config must not be gated by
//! the approval it is meant to enable (the self-reference the
//! brief calls out), and it is the desktop's own file-write
//! path, like `file_client.rs`.
//!
//! The `command` is the MCP server binary's absolute path
//! (stdio servers are spawned directly, no shell); `env`
//! carries the database location (`MOCK_SQLITE_PATH`, the
//! gateway's own variable, so both processes open the same
//! file).

use std::collections::BTreeMap;
use std::fs;
use std::path::{Path, PathBuf};

/// One stdio server entry under `mcpServers.<name>`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct McpServerEntry {
    /// Absolute path of the `bu2-mcp-server` binary.
    pub command: String,
    /// Extra argv (empty: the server is configured by env only).
    pub args: Vec<String>,
    /// Environment for the spawned server (database location).
    pub env: BTreeMap<String, String>,
}

impl McpServerEntry {
    pub fn new(command: impl Into<String>, db_path: impl Into<String>) -> Self {
        Self {
            command: command.into(),
            args: Vec::new(),
            env: BTreeMap::from([(
                "MOCK_SQLITE_PATH".to_string(),
                db_path.into(),
            )]),
        }
    }

    pub fn with_env(mut self, key: impl Into<String>, value: impl Into<String>) -> Self {
        self.env.insert(key.into(), value.into());
        self
    }

    fn to_json(&self) -> serde_json::Value {
        serde_json::json!({
            "command": self.command,
            "args": self.args,
            "env": self.env,
        })
    }
}

/// What a merge did, for the caller to report.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WriteReport {
    /// Config file written.
    pub path: PathBuf,
    /// Backup of the pre-write file, when one existed. The
    /// backup bytes are identical to the original file.
    pub backup: Option<PathBuf>,
    /// True when no config file existed before this write.
    pub created_new: bool,
}

/// Claude Desktop's config path under `home` (macOS:
/// `~/Library/Application Support/Claude/claude_desktop_config.json`).
pub fn claude_desktop_config_path(home: &Path) -> PathBuf {
    home.join("Library")
        .join("Application Support")
        .join("Claude")
        .join("claude_desktop_config.json")
}

/// Cursor's global config path under `home`
/// (`~/.cursor/mcp.json`).
pub fn cursor_config_path(home: &Path) -> PathBuf {
    home.join(".cursor").join("mcp.json")
}

/// Antigravity's global MCP config path under `home`
/// (`~/.gemini/config/mcp_config.json`).
pub fn antigravity_config_path(home: &Path) -> PathBuf {
    home.join(".gemini").join("config").join("mcp_config.json")
}

fn backup_path(path: &Path) -> PathBuf {
    let mut name = path
        .file_name()
        .map(|name| name.to_os_string())
        .unwrap_or_default();
    name.push(".bak");
    path.with_file_name(name)
}

/// Merge one server entry into the config file at `path`:
/// read existing (missing file counts as empty), keep every
/// other entry untouched, set `mcpServers[name]`, back the
/// original file up first, write temp-file + rename, then
/// re-read and validate the written JSON (restoring the backup
/// on failure).
pub fn merge_mcp_server_config(
    path: &Path,
    name: &str,
    entry: &McpServerEntry,
) -> Result<WriteReport, String> {
    let original = match fs::read(path) {
        Ok(bytes) => Some(bytes),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => None,
        Err(e) => return Err(format!("cannot read config {}: {e}", path.display())),
    };
    let mut doc: serde_json::Value = match &original {
        Some(bytes) => {
            let text = String::from_utf8(bytes.clone())
                .map_err(|_| format!("config {} is not valid UTF-8 text", path.display()))?;
            serde_json::from_str(&text)
                .map_err(|e| format!("config {} is not valid JSON: {e}", path.display()))?
        }
        None => serde_json::json!({}),
    };
    if !doc.is_object() {
        return Err(format!(
            "config {} is not a JSON object",
            path.display()
        ));
    }
    let servers = doc
        .as_object_mut()
        .expect("object")
        .entry("mcpServers".to_string())
        .or_insert_with(|| serde_json::json!({}));
    if !servers.is_object() {
        return Err(format!(
            "config {} has a non-object mcpServers",
            path.display()
        ));
    }
    servers
        .as_object_mut()
        .expect("object")
        .insert(name.to_string(), entry.to_json());

    // Back up the original file before touching it.
    let backup = match &original {
        Some(bytes) => {
            let backup = backup_path(path);
            fs::write(&backup, bytes)
                .map_err(|e| format!("cannot back up config to {}: {e}", backup.display()))?;
            Some(backup)
        }
        None => None,
    };

    if let Some(parent) = path.parent() {
        if !parent.as_os_str().is_empty() {
            fs::create_dir_all(parent)
                .map_err(|e| format!("cannot create config dir {}: {e}", parent.display()))?;
        }
    }
    // Temp file + rename, like the gateway lockfile: a failed
    // write never leaves a half-written config behind.
    let text = serde_json::to_string_pretty(&doc)
        .map_err(|e| format!("cannot encode config: {e}"))?;
    let tmp = path.with_extension("tmp");
    if let Err(e) = fs::write(&tmp, format!("{text}\n")) {
        restore_backup(path, &backup);
        return Err(format!("cannot write config {}: {e}", path.display()));
    }
    if let Err(e) = fs::rename(&tmp, path) {
        restore_backup(path, &backup);
        return Err(format!("cannot install config {}: {e}", path.display()));
    }

    // Validate the written file by re-reading it.
    let written = match fs::read_to_string(path) {
        Ok(text) => text,
        Err(e) => {
            restore_backup(path, &backup);
            return Err(format!("cannot re-read written config {}: {e}", path.display()));
        }
    };
    let parsed: serde_json::Value = match serde_json::from_str(&written) {
        Ok(parsed) => parsed,
        Err(e) => {
            restore_backup(path, &backup);
            return Err(format!("written config {} is not valid JSON: {e}", path.display()));
        }
    };
    let entry_ok = parsed
        .get("mcpServers")
        .and_then(|servers| servers.get(name))
        .is_some_and(|written_entry| *written_entry == entry.to_json());
    if !entry_ok {
        restore_backup(path, &backup);
        return Err(format!(
            "written config {} does not contain the {name} entry",
            path.display()
        ));
    }
    Ok(WriteReport {
        path: path.to_path_buf(),
        backup,
        created_new: original.is_none(),
    })
}

fn restore_backup(path: &Path, backup: &Option<PathBuf>) {
    match backup {
        Some(backup) => {
            if let Ok(bytes) = fs::read(backup) {
                let _ = fs::write(path, bytes);
            }
        }
        None => {
            let _ = fs::remove_file(path);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn existing_config() -> serde_json::Value {
        serde_json::json!({
            "mcpServers": {
                "other-one": {
                    "command": "/usr/bin/other-one",
                    "args": ["--serve"],
                    "env": {"OTHER_TOKEN": "keep-me"}
                },
                "other-two": {
                    "command": "/opt/other-two/bin/server",
                    "args": [],
                    "env": {}
                }
            },
            "unrelatedTopLevel": true
        })
    }

    fn write_existing(dir: &Path) -> PathBuf {
        let path = dir.join("claude_desktop_config.json");
        fs::create_dir_all(dir).expect("mkdir");
        fs::write(
            &path,
            serde_json::to_string_pretty(&existing_config()).expect("encode"),
        )
        .expect("write fixture");
        path
    }

    fn temp_dir(name: &str) -> PathBuf {
        let dir = std::env::temp_dir().join(format!("bu2-mcp-config-test-{name}"));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).expect("mkdir");
        dir
    }

    #[test]
    fn merge_keeps_existing_servers_byte_backup_and_valid_json() {
        let dir = temp_dir("merge");
        let path = write_existing(&dir);
        let original = fs::read(&path).expect("read fixture");
        let entry = McpServerEntry::new(
            "/Applications/bu2agent.app/Contents/MacOS/bu2-mcp-server",
            "/Users/test/Library/Application Support/bu2agent/gateway.sqlite3",
        );
        let report = merge_mcp_server_config(&path, "bu2agent", &entry).expect("merge");
        // Backup exists and is byte-identical to the original.
        let backup = report.backup.expect("backup");
        assert_eq!(fs::read(&backup).expect("read backup"), original);
        assert!(!report.created_new);
        // Written file is valid JSON.
        let written: serde_json::Value =
            serde_json::from_str(&fs::read_to_string(&path).expect("read written"))
                .expect("written JSON");
        // Existing servers are untouched (deep-equal).
        let servers = written.get("mcpServers").expect("mcpServers");
        assert_eq!(
            servers.get("other-one").expect("other-one"),
            &existing_config()["mcpServers"]["other-one"]
        );
        assert_eq!(
            servers.get("other-two").expect("other-two"),
            &existing_config()["mcpServers"]["other-two"]
        );
        // Unrelated top-level keys survive.
        assert_eq!(written.get("unrelatedTopLevel"), Some(&serde_json::json!(true)));
        // The bu2agent entry is exactly what was asked for.
        assert_eq!(
            servers.get("bu2agent").expect("bu2agent"),
            &serde_json::json!({
                "command": "/Applications/bu2agent.app/Contents/MacOS/bu2-mcp-server",
                "args": [],
                "env": {"MOCK_SQLITE_PATH": "/Users/test/Library/Application Support/bu2agent/gateway.sqlite3"},
            })
        );
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn merge_into_missing_file_creates_it_without_backup() {
        let dir = temp_dir("missing");
        let path = dir.join("mcp.json");
        let entry = McpServerEntry::new("/bin/bu2-mcp-server", "/tmp/gateway.sqlite3");
        let report = merge_mcp_server_config(&path, "bu2agent", &entry).expect("merge");
        assert!(report.backup.is_none());
        assert!(report.created_new);
        let written: serde_json::Value =
            serde_json::from_str(&fs::read_to_string(&path).expect("read written"))
                .expect("written JSON");
        assert_eq!(
            written["mcpServers"]["bu2agent"]["command"],
            serde_json::json!("/bin/bu2-mcp-server")
        );
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn merge_replaces_only_the_bu2agent_entry_on_second_run() {
        let dir = temp_dir("second");
        let path = write_existing(&dir);
        let first = McpServerEntry::new("/bin/old-server", "/tmp/old.sqlite3");
        merge_mcp_server_config(&path, "bu2agent", &first).expect("first merge");
        let second = McpServerEntry::new("/bin/new-server", "/tmp/new.sqlite3");
        merge_mcp_server_config(&path, "bu2agent", &second).expect("second merge");
        let written: serde_json::Value =
            serde_json::from_str(&fs::read_to_string(&path).expect("read written"))
                .expect("written JSON");
        assert_eq!(
            written["mcpServers"]["bu2agent"]["command"],
            serde_json::json!("/bin/new-server")
        );
        assert_eq!(
            written["mcpServers"]["other-one"],
            existing_config()["mcpServers"]["other-one"]
        );
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn invalid_existing_json_is_refused_and_untouched() {
        let dir = temp_dir("invalid");
        let path = dir.join("mcp.json");
        fs::create_dir_all(&dir).expect("mkdir");
        fs::write(&path, "{not json").expect("write fixture");
        let entry = McpServerEntry::new("/bin/bu2-mcp-server", "/tmp/gateway.sqlite3");
        let err = merge_mcp_server_config(&path, "bu2agent", &entry).expect_err("must refuse");
        assert!(err.contains("not valid JSON"), "{err}");
        assert_eq!(fs::read_to_string(&path).expect("read"), "{not json");
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn non_object_mcp_servers_is_refused_and_untouched() {
        let dir = temp_dir("nonobject");
        let path = dir.join("mcp.json");
        fs::create_dir_all(&dir).expect("mkdir");
        fs::write(&path, r#"{"mcpServers": []}"#).expect("write fixture");
        let entry = McpServerEntry::new("/bin/bu2-mcp-server", "/tmp/gateway.sqlite3");
        let err = merge_mcp_server_config(&path, "bu2agent", &entry).expect_err("must refuse");
        assert!(err.contains("non-object"), "{err}");
        assert_eq!(fs::read_to_string(&path).expect("read"), r#"{"mcpServers": []}"#);
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn config_paths_follow_the_documented_layout() {
        let home = Path::new("/Users/test");
        assert_eq!(
            claude_desktop_config_path(home),
            PathBuf::from("/Users/test/Library/Application Support/Claude/claude_desktop_config.json")
        );
        assert_eq!(
            cursor_config_path(home),
            PathBuf::from("/Users/test/.cursor/mcp.json")
        );
        assert_eq!(
            antigravity_config_path(home),
            PathBuf::from("/Users/test/.gemini/config/mcp_config.json")
        );
        let entry = McpServerEntry::new("/bin/bu2-mcp-server", "/tmp/gateway.sqlite3")
            .with_env("MOCK_DEVICE_BACKEND", "eventkit");
        assert_eq!(
            entry.env.get("MOCK_DEVICE_BACKEND").map(String::as_str),
            Some("eventkit")
        );
    }
}
