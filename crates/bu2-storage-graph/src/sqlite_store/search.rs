//! sqlite_store::search — R1 unified search index.
//!
//! The index has three layers, all local SQLite:
//! `source_payloads` (the single fact source for item
//! text), `context_chunks` (derived, discardable
//! slices of the payload text), and the FTS5
//! external-content table `context_chunks_fts` (the
//! inverted index only — no content stored there).
//! Chunk text is jieba pre-tokenized (space-joined
//! tokens in `tokens_text`, unicode61 on top); the
//! query side tokenizes with the same Jieba so a
//! two-character Chinese word matches as one token
//! (bare trigram returns 0 rows for two-character
//! words — the R1 spike re-proved it, and this module
//! is the spike's production form).
//!
//! Privacy: text lives only in this local database.
//! Event payloads and logs carry ids and hashes only
//! (the `redact_event_payload` choke point is
//! untouched — indexing writes no events at all).

use std::sync::OnceLock;

use jieba_rs::Jieba;
use rusqlite::{params, Connection, OptionalExtension, Transaction};

use super::*;

/// The four R1 sources, in backfill order. iMessage
/// is R1b (chat.db direct read needs a separate user
/// decision), not an R1 source.
pub const SEARCH_SOURCES: [&str; 4] = ["mail", "notes", "contacts", "calendar"];

/// Source type strings (the `source_type` column
/// values, kept in one place so the sync write paths
/// and the search readers cannot drift apart).
pub const SOURCE_MAIL: &str = "mail";
pub const SOURCE_NOTES: &str = "notes";
pub const SOURCE_CONTACTS: &str = "contacts";
pub const SOURCE_CALENDAR: &str = "calendar";

/// Half-life of the search time decay, in days
/// (Q-R1-05): the decay factor is
/// `1 / (1 + age_days / 180)` — 1.0 for a fresh hit,
/// exactly 0.5 at 180 days, decreasing after. The
/// hyperbolic form (not an exponential) is deliberate:
/// the bundled SQLite has no `power()` math function,
/// so the SQL ordering and the Rust score must share
/// a formula written in plain arithmetic. `score =
/// -bm25 * decay`, higher is better.
pub const SEARCH_HALF_LIFE_DAYS: f64 = 180.0;

/// A paragraph longer than this many characters is
/// hard-cut into pieces of this size, no overlap
/// (Q-R1-04).
pub const CHUNK_MAX_CHARS: usize = 2000;

/// Snippet window: this many characters of the
/// original chunk text on each side of the first hit.
pub const SNIPPET_CONTEXT_CHARS: usize = 60;

/// One shared Jieba for the process: dictionary load
/// is the expensive part, and cut results must be
/// identical between indexing and querying (same
/// instance, same dictionary version).
fn jieba() -> &'static Jieba {
    static JIEBA: OnceLock<Jieba> = OnceLock::new();
    JIEBA.get_or_init(Jieba::new)
}

/// Tokenize text into (word, char-start, char-end)
/// triples. Whitespace-only tokens are dropped (jieba
/// keeps spaces as tokens; the FTS column is
/// space-joined tokens). Offsets are exact char spans
/// into the original text — the highlight-mapping
/// primitive (Q-R1-08).
pub fn tokenize_text(text: &str) -> Vec<(String, usize, usize)> {
    jieba()
        .cut(text, false)
        .into_iter()
        .filter(|token| !token.word.trim().is_empty())
        .map(|token| (token.word.to_string(), token.start, token.end))
        .collect()
}

/// The FTS column value for a text: its jieba tokens
/// space-joined (unicode61 then splits on the spaces,
/// so multi-character Chinese words stay whole).
pub fn tokenized_text(text: &str) -> String {
    tokenize_text(text)
        .into_iter()
        .map(|(word, _, _)| word)
        .collect::<Vec<_>>()
        .join(" ")
}

/// Cut text into chunks (Q-R1-04): split on blank
/// lines into paragraphs, hard-cut a paragraph longer
/// than `CHUNK_MAX_CHARS` into pieces of that size,
/// no overlap. Empty paragraphs are dropped, so an
/// empty text yields no chunks.
pub fn chunk_text(text: &str) -> Vec<String> {
    let mut chunks = Vec::new();
    let mut paragraph = String::new();
    let flush = |paragraph: &mut String, chunks: &mut Vec<String>| {
        if paragraph.trim().is_empty() {
            paragraph.clear();
            return;
        }
        let chars: Vec<char> = paragraph.chars().collect();
        for piece in chars.chunks(CHUNK_MAX_CHARS) {
            chunks.push(piece.iter().collect());
        }
        paragraph.clear();
    };
    for line in text.split('\n') {
        if line.trim().is_empty() {
            flush(&mut paragraph, &mut chunks);
        } else {
            if !paragraph.is_empty() {
                paragraph.push('\n');
            }
            paragraph.push_str(line);
        }
    }
    flush(&mut paragraph, &mut chunks);
    chunks
}

/// Join a title line and a body into one indexable
/// text (title paragraph first, blank line between).
/// Empty parts are skipped, so a title-only item
/// indexes its title and a body-only item its body.
/// The sync write paths build every payload's
/// `body_text` through this helper, so titles are
/// searchable and a rebuild needs no other table.
pub fn join_title_body(title: &str, body: &str) -> String {
    let title = title.trim();
    let body = body.trim();
    match (title.is_empty(), body.is_empty()) {
        (true, true) => String::new(),
        (true, false) => body.to_string(),
        (false, true) => title.to_string(),
        (false, false) => format!("{title}\n\n{body}"),
    }
}

/// The deep link for a search hit: a stable,
/// source-scoped URI back to the indexed item
/// (`mail://mail-1`, `notes://note-3`,
/// `contacts://contact-2`, `calendar://<event-id>`).
/// There is no HTTP route behind it in R1 — it is
/// the evidence reference the loop and the API return
/// so a hit is traceable to its source row.
pub fn deep_link(source_type: &str, source_id: &str) -> String {
    format!("{source_type}://{source_id}")
}

/// The deterministic chunk id for the n-th chunk of
/// one source item. Deterministic so a rebuild
/// re-inserts identical rows (idempotent by
/// construction, no counter lookup).
fn chunk_id(source_type: &str, source_id: &str, index: usize) -> String {
    format!("chunk-{source_type}-{source_id}-{index}")
}

/// One item's indexable text, as the sync write paths
/// build it: the title line + the body. `body_text`
/// is the item's full cleaned searchable text (the
/// `source_payloads` fact); `occurred_at` is the
/// item's own time (mail date / note update / contact
/// update / event start), used for time decay.
pub struct IndexInput {
    pub source_type: &'static str,
    pub source_id: String,
    pub native_id: String,
    pub title: String,
    pub heading_path: String,
    pub body_text: String,
    pub occurred_at: i64,
    pub origin_device_id: String,
}

fn insert_chunks_for(
    tx: &Transaction<'_>,
    input: &IndexInput,
    now: i64,
) -> Result<usize, String> {
    let chunks = chunk_text(&input.body_text);
    for (index, body) in chunks.iter().enumerate() {
        tx.execute(
            "INSERT OR IGNORE INTO context_chunks
             (chunk_id, source_type, source_id, native_id, source_uri, title,
              heading_path, body_text, tokens_text, chunk_index, occurred_at,
              privacy_scope, updated_at, sync_seq, deleted, origin_device_id)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11,
                     'local', ?12, 0, 0, ?13)",
            params![
                chunk_id(input.source_type, &input.source_id, index),
                input.source_type,
                input.source_id,
                input.native_id,
                deep_link(input.source_type, &input.source_id),
                input.title,
                input.heading_path,
                body,
                tokenized_text(body),
                index as i64,
                input.occurred_at,
                now,
                input.origin_device_id,
            ],
        )
        .map_err(err)?;
    }
    Ok(chunks.len())
}

/// Index one item in the caller's transaction: insert
/// its payload row and project its chunks. Returns
/// `true` when the payload was new, `false` when the
/// item was already indexed (sync only adds — the
/// exists-check precedent: a re-sync never rewrites
/// an indexed row; body changes go through
/// `upsert_source_payload`).
pub fn index_source_payload(
    tx: &Transaction<'_>,
    input: &IndexInput,
    now: i64,
) -> Result<bool, String> {
    let inserted = tx
        .execute(
            "INSERT OR IGNORE INTO source_payloads
             (source_type, source_id, native_id, title, heading_path,
              body_text, body_hash, occurred_at, privacy_scope,
              updated_at, sync_seq, deleted, origin_device_id)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, 'local', ?9, 0, 0, ?10)",
            params![
                input.source_type,
                input.source_id,
                input.native_id,
                input.title,
                input.heading_path,
                input.body_text,
                sha256_hex(input.body_text.as_bytes()),
                input.occurred_at,
                now,
                input.origin_device_id,
            ],
        )
        .map_err(err)?;
    if inserted == 0 {
        return Ok(false);
    }
    insert_chunks_for(tx, input, now)?;
    Ok(true)
}

/// Index one item, replacing its payload and chunks
/// when the text changed (the notes append / create
/// write paths: the row already exists, but its body
/// is new). A payload whose body hash is unchanged
/// is left alone, so a no-op rewrite costs nothing.
pub fn upsert_source_payload(
    tx: &Transaction<'_>,
    input: &IndexInput,
    now: i64,
) -> Result<bool, String> {
    let body_hash = sha256_hex(input.body_text.as_bytes());
    let existing: Option<String> = tx
        .query_row(
            "SELECT body_hash FROM source_payloads WHERE source_type = ?1 AND source_id = ?2",
            params![input.source_type, input.source_id],
            |row| row.get(0),
        )
        .optional()
        .map_err(err)?;
    if existing.as_deref() == Some(body_hash.as_str()) {
        return Ok(false);
    }
    tx.execute(
        "INSERT INTO source_payloads
         (source_type, source_id, native_id, title, heading_path,
          body_text, body_hash, occurred_at, privacy_scope,
          updated_at, sync_seq, deleted, origin_device_id)
         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, 'local', ?9, 0, 0, ?10)
         ON CONFLICT(source_type, source_id) DO UPDATE SET
          native_id = excluded.native_id,
          title = excluded.title,
          heading_path = excluded.heading_path,
          body_text = excluded.body_text,
          body_hash = excluded.body_hash,
          occurred_at = excluded.occurred_at,
          updated_at = excluded.updated_at,
          deleted = 0",
        params![
            input.source_type,
            input.source_id,
            input.native_id,
            input.title,
            input.heading_path,
            input.body_text,
            body_hash,
            input.occurred_at,
            now,
            input.origin_device_id,
        ],
    )
    .map_err(err)?;
    tx.execute(
        "DELETE FROM context_chunks WHERE source_type = ?1 AND source_id = ?2",
        params![input.source_type, input.source_id],
    )
    .map_err(err)?;
    insert_chunks_for(tx, input, now)?;
    // R2 (Q-R2-06): the body changed, so promise
    // edges bound to the old text are superseded —
    // the next backfill (or re-run) re-derives them
    // from the new text. A no-op rewrite returns
    // early above, so unchanged bodies keep their
    // edges.
    supersede_edges_for_source(tx, input.source_type, &input.source_id, now)?;
    Ok(true)
}

/// Rebuild the whole chunk layer from the payloads:
/// delete every chunk (the triggers clear the FTS
/// index), then re-project each non-deleted payload.
/// Returns (payloads read, chunks written). The
/// rebuild is idempotent — chunk ids are
/// deterministic, so a second rebuild lands the same
/// rows — and needs no source re-read (the payloads
/// are the fact source).
pub fn rebuild_index(conn: &mut Connection) -> Result<(usize, usize), String> {
    let tx = conn.transaction().map_err(err)?;
    tx.execute("DELETE FROM context_chunks", [])
        .map_err(err)?;
    let payloads: Vec<IndexInput> = {
        let mut stmt = tx
            .prepare(
                "SELECT source_type, source_id, native_id, title, heading_path,
                        body_text, occurred_at, origin_device_id
                 FROM source_payloads WHERE deleted = 0 ORDER BY source_type, source_id",
            )
            .map_err(err)?;
        let rows = stmt
            .query_map([], |row| {
                Ok(IndexInput {
                    source_type: match row.get::<_, String>(0)?.as_str() {
                        "mail" => SOURCE_MAIL,
                        "notes" => SOURCE_NOTES,
                        "contacts" => SOURCE_CONTACTS,
                        "calendar" => SOURCE_CALENDAR,
                        // The column is only ever
                        // written by index_source_payload
                        // with one of the four constants
                        // above; anything else is a corrupt
                        // database, not a fifth source.
                        _ => unreachable!("unknown source_type in source_payloads"),
                    },
                    source_id: row.get(1)?,
                    native_id: row.get(2)?,
                    title: row.get(3)?,
                    heading_path: row.get(4)?,
                    body_text: row.get(5)?,
                    occurred_at: row.get(6)?,
                    origin_device_id: row.get(7)?,
                })
            })
            .map_err(err)?
            .collect::<Result<Vec<_>, _>>()
            .map_err(err)?;
        rows
    };
    let now = now_ms() as i64;
    let mut chunks = 0usize;
    for input in &payloads {
        chunks += insert_chunks_for(&tx, input, now)?;
    }
    let payload_count = payloads.len();
    tx.commit().map_err(err)?;
    Ok((payload_count, chunks))
}

/// One search hit: a chunk whose token stream matched
/// the query, with the snippet mapped back to the
/// chunk's original text (Q-R1-08) and the
/// time-decayed score (Q-R1-05).
#[derive(Debug, Clone, PartialEq)]
pub struct SearchHit {
    pub chunk_id: String,
    pub source_type: String,
    pub source_id: String,
    pub native_id: String,
    pub title: String,
    pub snippet: String,
    pub score: f64,
    pub deep_link: String,
    pub occurred_at: i64,
}

/// The decay factor for an item time: 1.0 for now or
/// the future, exactly 0.5 at `SEARCH_HALF_LIFE_DAYS`,
/// decreasing after. The SQL ordering uses the same
/// formula (see `search_chunks`), so the returned
/// score and the result order can never disagree
/// about it.
fn decay_factor(now_ms: i64, occurred_at: i64) -> f64 {
    let age_days = ((now_ms - occurred_at).max(0) as f64) / 86_400_000.0;
    1.0 / (1.0 + age_days / SEARCH_HALF_LIFE_DAYS)
}

/// Build the FTS5 MATCH expression for a raw query:
/// tokenize with the same Jieba as indexing, drop
/// tokens that would break the query syntax (a `"`
/// inside a quoted phrase), quote each token, OR the
/// terms. An empty token list matches nothing
/// (`None`). OR (not phrase) so a two-word query
/// still finds documents where the words are not
/// adjacent; bm25 ranks the exact phrase hits first.
fn match_expression(query: &str) -> Option<String> {
    let terms: Vec<String> = tokenize_text(query)
        .into_iter()
        .map(|(word, _, _)| word)
        .filter(|word| !word.contains('"'))
        .map(|word| format!("\"{word}\""))
        .collect();
    if terms.is_empty() {
        return None;
    }
    Some(terms.join(" OR "))
}

/// Map a `highlight()` result (marked tokenized text)
/// back to a snippet of the chunk's original text:
/// find the first marked token, take its exact char
/// span from a fresh tokenization of the original,
/// and cut a window around it, marking the hit with
/// `【】`. Falls back to the chunk head when the
/// marked text cannot be mapped (never expected —
/// indexing and querying tokenize identically).
fn snippet_from_marked(body_text: &str, marked: &str) -> String {
    let tokens = tokenize_text(body_text);
    let marked_tokens: Vec<&str> = marked.split(' ').collect();
    let hit = marked_tokens.iter().position(|token| {
        token.starts_with('\u{1}') && token.ends_with('\u{2}')
    });
    let Some(hit_idx) = hit else {
        let head: String = body_text.chars().take(160).collect();
        return head;
    };
    let Some((_, start, end)) = tokens.get(hit_idx) else {
        let head: String = body_text.chars().take(160).collect();
        return head;
    };
    let (start, end) = (*start, *end);
    // The marked token must be the token at this
    // index (same tokenization both sides); a mismatch
    // means the index and the query disagree, so fall
    // back to the head rather than a wrong span.
    let marked_word = marked_tokens[hit_idx]
        .trim_start_matches('\u{1}')
        .trim_end_matches('\u{2}');
    if tokens[hit_idx].0 != marked_word {
        let head: String = body_text.chars().take(160).collect();
        return head;
    }
    let chars: Vec<char> = body_text.chars().collect();
    let from = start.saturating_sub(SNIPPET_CONTEXT_CHARS);
    let to = (end + SNIPPET_CONTEXT_CHARS).min(chars.len());
    let mut snippet = String::new();
    if from > 0 {
        snippet.push('…');
    }
    for (i, ch) in chars.iter().enumerate().take(to).skip(from) {
        if i == start {
            snippet.push('【');
        }
        snippet.push(*ch);
        if i + 1 == end {
            snippet.push('】');
        }
    }
    if to < chars.len() {
        snippet.push('…');
    }
    snippet
}

/// Search the chunk index. `source` filters one
/// source type, `from_ms` / `to_ms` bound
/// `occurred_at`, `limit` / `offset` page. Results
/// are ordered by `bm25 * decay` ascending (bm25 is
/// negative, so the most negative product — the best
/// match, least decayed — comes first); `score` is
/// the same product negated, so higher is better.
/// An empty or un-tokenizable query returns no rows
/// (never an error: a query with no tokens cannot
/// match).
#[allow(clippy::too_many_arguments)]
pub fn search_chunks(
    conn: &Connection,
    query: &str,
    source: Option<&str>,
    from_ms: Option<i64>,
    to_ms: Option<i64>,
    limit: i64,
    offset: i64,
    now: i64,
) -> Result<Vec<SearchHit>, String> {
    let Some(match_expr) = match_expression(query) else {
        return Ok(Vec::new());
    };
    let mut stmt = conn
        .prepare(
            "SELECT c.chunk_id, c.source_type, c.source_id, c.native_id,
                    c.title, c.body_text, c.occurred_at,
                    highlight(context_chunks_fts, 0, char(1), char(2)) AS marked,
                    bm25(context_chunks_fts) AS rank
             FROM context_chunks_fts
             JOIN context_chunks AS c ON c.rowid = context_chunks_fts.rowid
             WHERE context_chunks_fts MATCH ?1
               AND (?2 IS NULL OR c.source_type = ?2)
               AND (?3 IS NULL OR c.occurred_at >= ?3)
               AND (?4 IS NULL OR c.occurred_at <= ?4)
               AND c.deleted = 0
             ORDER BY rank / (1.0 + max(0, ?5 - c.occurred_at) / 86400000.0 / 180.0) ASC
             LIMIT ?6 OFFSET ?7",
        )
        .map_err(err)?;
    let rows = stmt
        .query_map(
            params![match_expr, source, from_ms, to_ms, now, limit, offset],
            |row| {
                Ok((
                    row.get::<_, String>(0)?,
                    row.get::<_, String>(1)?,
                    row.get::<_, String>(2)?,
                    row.get::<_, String>(3)?,
                    row.get::<_, String>(4)?,
                    row.get::<_, String>(5)?,
                    row.get::<_, i64>(6)?,
                    row.get::<_, String>(7)?,
                    row.get::<_, f64>(8)?,
                ))
            },
        )
        .map_err(err)?
        .collect::<Result<Vec<_>, _>>()
        .map_err(err)?;
    Ok(rows
        .into_iter()
        .map(
            |(chunk_id, source_type, source_id, native_id, title, body_text, occurred_at, marked, rank)| {
                let score = -rank * decay_factor(now, occurred_at);
                SearchHit {
                    deep_link: deep_link(&source_type, &source_id),
                    snippet: snippet_from_marked(&body_text, &marked),
                    chunk_id,
                    source_type,
                    source_id,
                    native_id,
                    title,
                    score,
                    occurred_at,
                }
            },
        )
        .collect())
}

/// One backfill cursor row (`search_backfill_state`):
/// the resume position for one source's background
/// backfill (Q-R1-02 (a)).
#[derive(Debug, Clone, PartialEq)]
pub struct BackfillState {
    pub source_type: String,
    pub last_rowid: i64,
    pub last_source_id: String,
    pub processed: i64,
    pub done: bool,
    pub last_error: Option<String>,
    pub updated_ms: i64,
}

fn backfill_state_from_row(row: &rusqlite::Row<'_>) -> rusqlite::Result<BackfillState> {
    Ok(BackfillState {
        source_type: row.get(0)?,
        last_rowid: row.get(1)?,
        last_source_id: row.get(2)?,
        processed: row.get(3)?,
        done: row.get::<_, i64>(4)? != 0,
        last_error: row.get(5)?,
        updated_ms: row.get(6)?,
    })
}

pub fn get_backfill_state(
    conn: &Connection,
    source_type: &str,
) -> Result<Option<BackfillState>, String> {
    conn.query_row(
        "SELECT source_type, last_rowid, last_source_id, processed, done, last_error, updated_ms
         FROM search_backfill_state WHERE source_type = ?1",
        params![source_type],
        backfill_state_from_row,
    )
    .optional()
    .map_err(err)
}

pub fn list_backfill_states(conn: &Connection) -> Result<Vec<BackfillState>, String> {
    let mut stmt = conn
        .prepare(
            "SELECT source_type, last_rowid, last_source_id, processed, done, last_error, updated_ms
             FROM search_backfill_state ORDER BY source_type ASC",
        )
        .map_err(err)?;
    let rows = stmt
        .query_map([], backfill_state_from_row)
        .map_err(err)?
        .collect::<Result<Vec<_>, _>>()
        .map_err(err)?;
    Ok(rows)
}

/// Advance one source's backfill cursor in the
/// caller's transaction (the cursor moves with the
/// rows it covers — one transaction per indexed row,
/// so a crash resumes at the next unindexed row).
/// `processed_delta` counts rows newly given a
/// payload in this step; `done` flips when the
/// caller found no missing row left.
#[allow(clippy::too_many_arguments)]
pub fn advance_backfill_cursor(
    tx: &Transaction<'_>,
    source_type: &str,
    last_rowid: i64,
    last_source_id: &str,
    processed_delta: i64,
    done: bool,
    last_error: Option<&str>,
    now: i64,
) -> Result<(), String> {
    tx.execute(
        "INSERT INTO search_backfill_state
         (source_type, last_rowid, last_source_id, processed, done, last_error, updated_ms)
         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)
         ON CONFLICT(source_type) DO UPDATE SET
          last_rowid = excluded.last_rowid,
          last_source_id = excluded.last_source_id,
          processed = search_backfill_state.processed + excluded.processed,
          done = excluded.done,
          last_error = excluded.last_error,
          updated_ms = excluded.updated_ms",
        params![
            source_type,
            last_rowid,
            last_source_id,
            processed_delta,
            done as i64,
            last_error,
            now,
        ],
    )
    .map_err(err)?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn open_test_db() -> Connection {
        let mut conn = Connection::open_in_memory().expect("in-memory db");
        apply_migrations(&mut conn).expect("migrate");
        assert_eq!(schema_version(&conn).expect("version"), 27);
        conn
    }

    fn mail_input(id: &str, body: &str) -> IndexInput {
        let title = format!("subject {id}");
        IndexInput {
            source_type: SOURCE_MAIL,
            source_id: id.to_string(),
            native_id: format!("native-{id}"),
            title: title.clone(),
            heading_path: title,
            body_text: join_title_body(&format!("subject {id}"), body),
            occurred_at: 1_794_600_000_000,
            origin_device_id: "mac-local".to_string(),
        }
    }

    #[test]
    fn chunk_text_splits_paragraphs_and_hard_cuts_long_ones() {
        // Two paragraphs, one blank line apart.
        let chunks = chunk_text("第一段。\n\n第二段。");
        assert_eq!(chunks, vec!["第一段。", "第二段。"]);
        // Single newlines stay inside a paragraph.
        assert_eq!(chunk_text("第一行\n第二行"), vec!["第一行\n第二行"]);
        // Empty text yields no chunks; whitespace only
        // yields no chunks.
        assert!(chunk_text("").is_empty());
        assert!(chunk_text("\n\n  \n").is_empty());
        // A 2000-char paragraph is one chunk; 2001
        // chars split 2000 + 1 (no overlap). Char
        // counts, not bytes: 2000 'a' + 1 'b'.
        let long = "a".repeat(2000);
        assert_eq!(chunk_text(&long).len(), 1);
        let longer = format!("{}b", "a".repeat(2000));
        let cut = chunk_text(&longer);
        assert_eq!(cut.len(), 2);
        assert_eq!(cut[0].chars().count(), 2000);
        assert_eq!(cut[1], "b");
        // A 4000-char paragraph splits exactly 2 x 2000.
        assert_eq!(chunk_text(&"c".repeat(4000)).len(), 2);
    }

    #[test]
    fn tokenize_text_keeps_exact_char_spans() {
        let tokens = tokenize_text("老张昨天说合同要改期");
        let words: Vec<&str> = tokens.iter().map(|(w, _, _)| w.as_str()).collect();
        assert_eq!(words, vec!["老张", "昨天", "说", "合同", "要", "改期"]);
        // "合同" starts after 老张昨天说 = 5 chars.
        assert_eq!(tokens[3], ("合同".to_string(), 5, 7));
        // Mixed content keeps Latin tokens whole.
        let mixed = tokenize_text("开会讨论 Q3 报价");
        let mixed_words: Vec<&str> = mixed.iter().map(|(w, _, _)| w.as_str()).collect();
        assert!(mixed_words.contains(&"Q3"));
        assert!(mixed_words.contains(&"报价"));
    }

    #[test]
    fn index_and_search_roundtrip_with_highlight_snippet() {
        let mut conn = open_test_db();
        let tx = conn.transaction().expect("tx");
        let inserted = index_source_payload(
            &tx,
            &mail_input("mail-1", "老张昨天说合同要改期"),
            1_794_600_000_100,
        )
        .expect("index mail-1");
        assert!(inserted);
        // Re-indexing the same item is a no-op.
        let again = index_source_payload(
            &tx,
            &mail_input("mail-1", "老张昨天说合同要改期"),
            1_794_600_000_200,
        )
        .expect("re-index");
        assert!(!again);
        tx.commit().expect("commit");
        // Two chunks: the title paragraph + the body.
        let count: i64 = conn
            .query_row("SELECT COUNT(*) FROM context_chunks", [], |row| row.get(0))
            .expect("count chunks");
        assert_eq!(count, 2);
        let hits = search_chunks(&conn, "合同", None, None, None, 10, 0, 1_794_600_000_000)
            .expect("search");
        assert_eq!(hits.len(), 1);
        assert_eq!(hits[0].source_type, "mail");
        assert_eq!(hits[0].source_id, "mail-1");
        assert_eq!(hits[0].native_id, "native-mail-1");
        assert_eq!(hits[0].deep_link, "mail://mail-1");
        assert_eq!(hits[0].title, "subject mail-1");
        assert_eq!(hits[0].occurred_at, 1_794_600_000_000);
        assert!(hits[0].score > 0.0, "score is positive, higher is better");
        // The snippet is original text around the hit,
        // with the hit marked — no tokenized spaces.
        assert_eq!(hits[0].snippet, "老张昨天说【合同】要改期");
        // A term in no document matches nothing.
        let none = search_chunks(&conn, "不存在", None, None, None, 10, 0, 1_794_600_000_000)
            .expect("search none");
        assert!(none.is_empty());
        // An empty query matches nothing, never errors.
        let empty = search_chunks(&conn, "   ", None, None, None, 10, 0, 1_794_600_000_000)
            .expect("search empty");
        assert!(empty.is_empty());
    }

    #[test]
    fn search_ranks_bm25_with_180_day_time_decay() {
        let mut conn = open_test_db();
        // Two documents whose body chunk is the same
        // single token "合同" (the title paragraphs
        // differ, so they cannot match "合同"): the
        // matching chunks have identical bm25, so the
        // newer one must rank first. now =
        // 1_794_600_000_000; the recent doc occurred 1
        // day before now, the old doc 181 days before,
        // so its decay is just under 0.5.
        let now = 1_794_600_000_000i64;
        let day_ms = 86_400_000i64;
        {
            let tx = conn.transaction().expect("tx");
            let mut recent = mail_input("mail-1", "合同");
            recent.title = "甲".to_string();
            recent.heading_path = "甲".to_string();
            recent.body_text = join_title_body("甲", "合同");
            recent.occurred_at = now - day_ms;
            index_source_payload(&tx, &recent, now).expect("index recent");
            let mut old = mail_input("mail-2", "合同");
            old.title = "乙".to_string();
            old.heading_path = "乙".to_string();
            old.body_text = join_title_body("乙", "合同");
            old.occurred_at = now - 181 * day_ms;
            index_source_payload(&tx, &old, now).expect("index old");
            tx.commit().expect("commit");
        }
        let hits = search_chunks(&conn, "合同", None, None, None, 10, 0, now).expect("search");
        assert_eq!(hits.len(), 2);
        assert_eq!(hits[0].source_id, "mail-1", "newer ranks first");
        assert_eq!(hits[1].source_id, "mail-2");
        assert!(hits[0].score > hits[1].score);
        // Decay check, computed independently in
        // Python: decay(181d) = 1 / (1 + 181/180) =
        // 0.4986..., decay(1d) = 1 / (1 + 1/180) =
        // 0.9944...; their ratio is exactly 181/361 =
        // 0.5013850415512465. Both docs have the same
        // bm25 (same token, same chunk length), so
        // score_old / score_recent must equal
        // decay_old / decay_recent.
        let ratio = hits[1].score / hits[0].score;
        let expected = 181.0 / 361.0;
        assert!((ratio - expected).abs() < 1e-9, "ratio {ratio} vs {expected}");
    }

    #[test]
    fn search_filters_source_and_time_window() {
        let mut conn = open_test_db();
        let now = 1_794_600_000_000i64;
        let day_ms = 86_400_000i64;
        {
            let tx = conn.transaction().expect("tx");
            let mut mail = mail_input("mail-1", "合同细节");
            mail.occurred_at = now - 10 * day_ms;
            index_source_payload(&tx, &mail, now).expect("index mail");
            let mut note = mail_input("note-1", "合同细节");
            note.source_type = SOURCE_NOTES;
            note.occurred_at = now - 100 * day_ms;
            index_source_payload(&tx, &note, now).expect("index note");
            tx.commit().expect("commit");
        }
        // Source filter keeps only notes.
        let notes = search_chunks(&conn, "合同", Some("notes"), None, None, 10, 0, now)
            .expect("search notes");
        assert_eq!(notes.len(), 1);
        assert_eq!(notes[0].source_id, "note-1");
        // Time window keeps only the recent mail.
        let recent = search_chunks(
            &conn,
            "合同",
            None,
            Some(now - 30 * day_ms),
            None,
            10,
            0,
            now,
        )
        .expect("search recent");
        assert_eq!(recent.len(), 1);
        assert_eq!(recent[0].source_id, "mail-1");
        // Limit / offset page.
        let page = search_chunks(&conn, "合同", None, None, None, 1, 1, now).expect("page");
        assert_eq!(page.len(), 1);
        assert_eq!(page[0].source_id, "note-1");
    }

    #[test]
    fn upsert_replaces_chunks_when_body_changes() {
        let mut conn = open_test_db();
        {
            let tx = conn.transaction().expect("tx");
            index_source_payload(&tx, &mail_input("mail-1", "合同要改期"), 100).expect("index");
            tx.commit().expect("commit");
        }
        let hits_before =
            search_chunks(&conn, "改期", None, None, None, 10, 0, 1_794_600_000_000)
                .expect("search before");
        assert_eq!(hits_before.len(), 1);
        {
            let tx = conn.transaction().expect("tx");
            let changed = upsert_source_payload(
                &tx,
                &mail_input("mail-1", "报价已发出"),
                200,
            )
            .expect("upsert");
            assert!(changed);
            // A second upsert with the same body is a no-op.
            let noop = upsert_source_payload(
                &tx,
                &mail_input("mail-1", "报价已发出"),
                300,
            )
            .expect("upsert noop");
            assert!(!noop);
            tx.commit().expect("commit");
        }
        let gone = search_chunks(&conn, "改期", None, None, None, 10, 0, 1_794_600_000_000)
            .expect("search gone");
        assert!(gone.is_empty());
        let found = search_chunks(&conn, "报价", None, None, None, 10, 0, 1_794_600_000_000)
            .expect("search found");
        assert_eq!(found.len(), 1);
        assert_eq!(found[0].source_id, "mail-1");
        // Still exactly two chunks for the item (title + body).
        let count: i64 = conn
            .query_row("SELECT COUNT(*) FROM context_chunks", [], |row| row.get(0))
            .expect("count");
        assert_eq!(count, 2);
    }

    #[test]
    fn rebuild_index_is_idempotent_and_needs_no_reread() {
        let mut conn = open_test_db();
        {
            let tx = conn.transaction().expect("tx");
            index_source_payload(&tx, &mail_input("mail-1", "合同要改期"), 100).expect("index 1");
            index_source_payload(&tx, &mail_input("mail-2", "报价已发出"), 100).expect("index 2");
            tx.commit().expect("commit");
        }
        let before = search_chunks(&conn, "合同", None, None, None, 10, 0, 1_794_600_000_000)
            .expect("search before");
        assert_eq!(before.len(), 1);
        let (payloads, chunks) = rebuild_index(&mut conn).expect("rebuild");
        assert_eq!((payloads, chunks), (2, 4));
        let after = search_chunks(&conn, "合同", None, None, None, 10, 0, 1_794_600_000_000)
            .expect("search after");
        assert_eq!(after, before, "rebuild lands identical hits");
        let (payloads2, chunks2) = rebuild_index(&mut conn).expect("rebuild 2");
        assert_eq!((payloads2, chunks2), (2, 4));
        let chunk_ids: String = conn
            .query_row(
                "SELECT group_concat(chunk_id, ',') FROM (SELECT chunk_id FROM context_chunks ORDER BY chunk_id)",
                [],
                |row| row.get(0),
            )
            .expect("chunk ids");
        assert_eq!(
            chunk_ids,
            "chunk-mail-mail-1-0,chunk-mail-mail-1-1,chunk-mail-mail-2-0,chunk-mail-mail-2-1"
        );
    }

    #[test]
    fn backfill_cursor_advances_and_persists() {
        let mut conn = open_test_db();
        assert!(get_backfill_state(&conn, "mail").expect("get").is_none());
        {
            let tx = conn.transaction().expect("tx");
            advance_backfill_cursor(&tx, "mail", 7, "mail-7", 5, false, None, 1000)
                .expect("advance");
            tx.commit().expect("commit");
        }
        let state = get_backfill_state(&conn, "mail").expect("get 2").expect("row");
        assert_eq!(state.last_rowid, 7);
        assert_eq!(state.last_source_id, "mail-7");
        assert_eq!(state.processed, 5);
        assert!(!state.done);
        assert_eq!(state.last_error, None);
        {
            let tx = conn.transaction().expect("tx");
            advance_backfill_cursor(&tx, "mail", 9, "mail-9", 2, true, None, 2000)
                .expect("advance 2");
            tx.commit().expect("commit");
        }
        let state = get_backfill_state(&conn, "mail").expect("get 3").expect("row");
        // processed accumulates across advances.
        assert_eq!(state.processed, 7);
        assert!(state.done);
        assert_eq!(list_backfill_states(&conn).expect("list").len(), 1);
    }

    #[test]
    fn migration_v25_to_v26_upgrades_and_keeps_old_rows() {
        // A v25 database: db_meta says 25, one v10
        // mail row exists. The v26 step must create the
        // new tables and leave the old row untouched.
        let dir = std::env::temp_dir()
            .join(format!("mock-sqlite-r1-v25-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).expect("create temp dir");
        let path = dir.join("gateway.sqlite3");
        {
            let conn = Connection::open(&path).expect("open raw");
            conn.execute_batch(
                "CREATE TABLE db_meta (key TEXT PRIMARY KEY, value TEXT NOT NULL);
                 INSERT INTO db_meta VALUES ('db_schema_version', '25'), ('import_done', '0');
                 CREATE TABLE mail_messages (
                    message_id TEXT PRIMARY KEY, source_id TEXT NOT NULL,
                    native_id TEXT NOT NULL, thread_id TEXT NOT NULL,
                    subject TEXT NOT NULL, sender TEXT NOT NULL,
                    date_ms INTEGER NOT NULL, body_hash TEXT NOT NULL,
                    created_ms INTEGER NOT NULL, origin_device_id TEXT NOT NULL,
                    deleted INTEGER NOT NULL DEFAULT 0, updated_ms INTEGER NOT NULL DEFAULT 0,
                    UNIQUE (source_id, native_id));
                 INSERT INTO mail_messages VALUES
                    ('mail-1', 'mail-source', '42', 't1', 'subj', 'a@b', 1, 'hash', 2, 'mac-local', 0, 0);",
            )
            .expect("v25 fixture");
        }
        let mut conn = open_db(&path).expect("reopen");
        assert_eq!(schema_version(&conn).expect("version"), 27);
        for table in ["source_payloads", "context_chunks", "context_chunks_fts", "search_backfill_state"] {
            let count = count_table(&conn, table).expect("count");
            assert_eq!(count, 0, "{table} starts empty");
        }
        let subject: String = conn
            .query_row(
                "SELECT subject FROM mail_messages WHERE message_id = 'mail-1'",
                [],
                |row| row.get(0),
            )
            .expect("old row");
        assert_eq!(subject, "subj");
        // Re-applying migrations changes nothing.
        apply_migrations(&mut conn).expect("reapply");
        assert_eq!(schema_version(&conn).expect("version again"), 27);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn migration_v26_to_v27_upgrades_and_keeps_old_rows() {
        // A v26 database: db_meta says 26, one v10
        // mail row, one v26 payload row, and one v12
        // calendar row (whose DDL has no updated_ms
        // column yet) exist. The v27 step must create
        // the entity/edge tables, add updated_ms to
        // calendar_events, and leave the old rows
        // untouched.
        let dir = std::env::temp_dir()
            .join(format!("mock-sqlite-r2-v26-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).expect("create temp dir");
        let path = dir.join("gateway.sqlite3");
        {
            let conn = Connection::open(&path).expect("open raw");
            conn.execute_batch(
                "CREATE TABLE db_meta (key TEXT PRIMARY KEY, value TEXT NOT NULL);
                 INSERT INTO db_meta VALUES ('db_schema_version', '26'), ('import_done', '0');
                 CREATE TABLE mail_messages (
                    message_id TEXT PRIMARY KEY, source_id TEXT NOT NULL,
                    native_id TEXT NOT NULL, thread_id TEXT NOT NULL,
                    subject TEXT NOT NULL, sender TEXT NOT NULL,
                    date_ms INTEGER NOT NULL, body_hash TEXT NOT NULL,
                    created_ms INTEGER NOT NULL, origin_device_id TEXT NOT NULL,
                    deleted INTEGER NOT NULL DEFAULT 0, updated_ms INTEGER NOT NULL DEFAULT 0,
                    UNIQUE (source_id, native_id));
                 INSERT INTO mail_messages VALUES
                    ('mail-1', 'mail-source', '42', 't1', 'subj', 'a@b', 1, 'hash', 2, 'mac-local', 0, 0);
                 CREATE TABLE source_payloads (
                    source_type TEXT NOT NULL, source_id TEXT NOT NULL,
                    native_id TEXT NOT NULL, title TEXT NOT NULL,
                    heading_path TEXT NOT NULL, body_text TEXT NOT NULL,
                    body_hash TEXT NOT NULL, occurred_at INTEGER NOT NULL,
                    privacy_scope TEXT NOT NULL DEFAULT 'local',
                    updated_at INTEGER NOT NULL, sync_seq INTEGER NOT NULL DEFAULT 0,
                    deleted INTEGER NOT NULL DEFAULT 0,
                    origin_device_id TEXT NOT NULL,
                    PRIMARY KEY (source_type, source_id));
                 INSERT INTO source_payloads VALUES
                    ('mail', 'mail-1', '42', 'subj', 'subj', 'subj body', 'hash', 1,
                     'local', 2, 0, 0, 'mac-local');
                 CREATE TABLE calendar_events (
                    event_id TEXT PRIMARY KEY, source_id TEXT NOT NULL,
                    calendar_id TEXT NOT NULL, title TEXT NOT NULL,
                    start_ms INTEGER NOT NULL, end_ms INTEGER NOT NULL,
                    all_day INTEGER NOT NULL, location TEXT,
                    notes_hash TEXT NOT NULL,
                    idempotency_key TEXT NOT NULL UNIQUE,
                    effect_id TEXT NOT NULL, policy_version TEXT NOT NULL,
                    created_ms INTEGER NOT NULL, origin_device_id TEXT NOT NULL);
                 INSERT INTO calendar_events VALUES
                    ('ev-1', 'calendar-source', 'cal-1', 'standup', 1000, 2000, 0,
                     NULL, 'nhash', 'calendar-sync:ev-1', '', '', 3, 'mac-local');",
            )
            .expect("v26 fixture");
        }
        let mut conn = open_db(&path).expect("reopen");
        assert_eq!(schema_version(&conn).expect("version"), 27);
        for table in [
            "personal_entities",
            "entity_identifiers",
            "entity_links",
            "bitemporal_edges",
        ] {
            let count = count_table(&conn, table).expect("count");
            assert_eq!(count, 0, "{table} starts empty");
        }
        let subject: String = conn
            .query_row(
                "SELECT subject FROM mail_messages WHERE message_id = 'mail-1'",
                [],
                |row| row.get(0),
            )
            .expect("old mail row");
        assert_eq!(subject, "subj");
        let payload: String = conn
            .query_row(
                "SELECT body_text FROM source_payloads WHERE source_type = 'mail' AND source_id = 'mail-1'",
                [],
                |row| row.get(0),
            )
            .expect("old payload row");
        assert_eq!(payload, "subj body");
        // The pre-R2 calendar row gains the updated_ms
        // column (NULL = never rescheduled).
        let updated: Option<i64> = conn
            .query_row(
                "SELECT updated_ms FROM calendar_events WHERE event_id = 'ev-1'",
                [],
                |row| row.get(0),
            )
            .expect("old calendar row");
        assert_eq!(updated, None);
        // Re-applying migrations changes nothing.
        apply_migrations(&mut conn).expect("reapply");
        assert_eq!(schema_version(&conn).expect("version again"), 27);
        let _ = std::fs::remove_dir_all(&dir);
    }
}
