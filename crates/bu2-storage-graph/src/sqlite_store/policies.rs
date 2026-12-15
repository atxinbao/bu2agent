//! sqlite_store::policies — split from sqlite_store.rs in R0
//! (zero behavior change; pure file move).

use super::*;

/// One row of `policy_versions`.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct PolicyVersionRow {
    pub version_id: String,
    pub version: i64,
    pub document_json: String,
    pub digest: String,
    pub supersedes: Option<String>,
    pub created_ms: i64,
    pub origin_device_id: String,
}

const POLICY_VERSION_COLS: &str =
    "version_id, version, document_json, digest, supersedes, created_ms, origin_device_id";

fn policy_version_from_row(row: &rusqlite::Row<'_>) -> rusqlite::Result<PolicyVersionRow> {
    Ok(PolicyVersionRow {
        version_id: row.get(0)?,
        version: row.get(1)?,
        document_json: row.get(2)?,
        digest: row.get(3)?,
        supersedes: row.get(4)?,
        created_ms: row.get(5)?,
        origin_device_id: row.get(6)?,
    })
}

/// Insert the next Policy version: `version = MAX+1`,
/// `version_id = "policy-v{version}"`, `supersedes` = the
/// previous version's id (None for v1). The caller owns
/// the document (canonical JSON) and its digest.
///
/// D1-3 (Q-D1-34): the insert and its `policy_version.created`
/// event commit in one transaction, so the fold (last event
/// per aggregate == table row) can cover this domain. The
/// payload is the post-state row serialization, same shape
/// as the execution/effect/approval events.
pub fn insert_policy_version(
    conn: &mut Connection,
    document_json: &str,
    digest: &str,
    created_ms: u64,
    origin_device_id: &str,
) -> Result<PolicyVersionRow, String> {
    let tx = conn.transaction().map_err(err)?;
    let prev: Option<(String, i64)> = tx
        .query_row(
            "SELECT version_id, version FROM policy_versions ORDER BY version DESC LIMIT 1",
            [],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .optional()
        .map_err(err)?;
    let version = prev.as_ref().map(|(_, v)| v + 1).unwrap_or(1);
    let row = PolicyVersionRow {
        version_id: format!("policy-v{version}"),
        version,
        document_json: document_json.to_string(),
        digest: digest.to_string(),
        supersedes: prev.map(|(id, _)| id),
        created_ms: created_ms as i64,
        origin_device_id: origin_device_id.to_string(),
    };
    tx.execute(
        "INSERT INTO policy_versions (version_id, version, document_json, digest, supersedes, created_ms, origin_device_id)
         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)",
        params![
            row.version_id,
            row.version,
            row.document_json,
            row.digest,
            row.supersedes,
            row.created_ms,
            row.origin_device_id,
        ],
    )
    .map_err(err)?;
    let payload = serde_json::to_string(&row).map_err(|e| e.to_string())?;
    append_event(
        &tx,
        "policy_version",
        &row.version_id,
        "policy_version.created",
        &payload,
        &row.origin_device_id,
        row.created_ms,
        1,
    )?;
    tx.commit().map_err(err)?;
    Ok(row)
}

/// All versions, oldest first.
pub fn list_policy_versions(conn: &Connection) -> Result<Vec<PolicyVersionRow>, String> {
    let mut stmt = conn
        .prepare(&format!(
            "SELECT {POLICY_VERSION_COLS} FROM policy_versions ORDER BY version ASC"
        ))
        .map_err(err)?;
    let rows = stmt
        .query_map([], policy_version_from_row)
        .map_err(err)?
        .collect::<Result<Vec<_>, _>>()
        .map_err(err)?;
    Ok(rows)
}

/// The current version (highest `version`), if any.
pub fn latest_policy_version(conn: &Connection) -> Result<Option<PolicyVersionRow>, String> {
    conn.query_row(
        &format!(
            "SELECT {POLICY_VERSION_COLS} FROM policy_versions ORDER BY version DESC LIMIT 1"
        ),
        [],
        policy_version_from_row,
    )
    .optional()
    .map_err(err)
}

