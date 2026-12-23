//! Email read surface, batch 1 (Task 22, option A).
//!
//! Batch 1 is read-only: mailbox, mailbox/setup, threads
//! list/get, message get, attachment get. No incremental
//! sync cache: every call queries the source live (plan
//! S6). No approval loop: these are reads.
//!
//! D1-6b-1 adds the one write: `MailSource::send`
//! (plain-text, no attachments), gated by the same
//! `mail_running` pgrep check and the same 120 s
//! `run_script` cap. "Sent" means Mail.app accepted the
//! message, never that it was delivered (Q-D1-6b-06);
//! the send script form is best-effort and window
//! validation on a real Mac is the proof, as with the
//! batch-1 read scripts.
//!
//! B2-1 (Task 22 batch 2) adds the read
//! `MailSource::owner_candidates`: one candidate per
//! address of every configured account, with a
//! product-side stable id (`owner-` + 12 hex of
//! sha256(address) — B2-0 proved AppleScript exposes no
//! stable account id). No table, no event, no approval,
//! no Effect: a pure read, same as batch 1.
//!
//! The source is a trait so the mechanism can change
//! without touching routes, clients, or UI:
//!
//! - `MockMailSource`: seeded [Mock] threads/messages for
//!   VM tests and smoke tests. Never used by the packaged
//!   app: production on non-macOS is `UnavailableMailSource`
//!   (501, never fake data — plan S8).
//! - `AppleScriptMailSource` (macOS only): asks Mail.app
//!   via `osascript`. This is the batch-1 realization of
//!   option A, NOT the direct Envelope Index read the
//!   plan originally described: the Envelope Index schema
//!   is unverified, and a guessed schema must not be
//!   shipped. AppleScript is the product's own Automation
//!   approach (MailSender's mechanism), and window
//!   validation on a real Mac is the moment of truth for
//!   the script forms below — message addressing, the
//!   attachment `save` form, and the date string format
//!   are all best-effort and will be corrected from real
//!   Mac errors. A future direct-DB reader needs the
//!   Envelope Index schema captured from a real Mac first
//!   (see the Task 22 plan §7).
//! - `UnavailableMailSource`: every call fails with
//!   `MailError::Unavailable` (plan S8).
//!
//! Threading is a local definition: Mail.app's AppleScript
//! dictionary exposes no thread id, so messages are
//! grouped by normalized subject (leading Re:/Fwd:
//! prefixes stripped, case-insensitive) and the thread id
//! is a stable hash of that normalized subject. The
//! message date is emitted as UTC ISO8601
//! (`YYYY-MM-DDTHH:MM:SSZ`, via the `isoDate` handler,
//! D1-6a fix F-2) so `iso8601_to_ms` parses it;
//! unparseable dates still fall back to `date_ms` 0
//! ("unknown date").
//!
//! Batch-1 window (option A, approved 2026-11-03): every
//! AppleScript loop scans at most the first 50 messages
//! of the inbox, in Mail's inbox order, and the metadata
//! dump carries message metadata only, so threads/thread
//! need exactly one cheap script call. Whether Mail's inbox
//! order is newest-first or oldest-first is unverified;
//! window re-validation checks the returned dates and
//! flips the range if it is wrong. Messages outside the
//! window read as 404. Each `osascript` invocation is
//! capped at 120 seconds by the gateway (the AppleScript
//! `with timeout` values bound single Apple events, not
//! a whole loop, so they cannot bound a call — every
//! script's own `with timeout` is 120 seconds, matching
//! the cap, so a slow call surfaces as the gateway's
//! clean `Timeout`, never as an AppleScript -1712);
//! expiry is `Timeout` (502), never a hang.

use std::collections::HashMap;

use serde::{Deserialize, Serialize};

/// Mailbox metadata (plan S1: unconfigured is a normal
/// state, reported as `configured: false`, not a 404).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct MailboxInfo {
    pub configured: bool,
    pub address: Option<String>,
    pub name: Option<String>,
    pub source: String,
}

/// Setup status and guidance (plan S2: descriptive only,
/// it performs no configuration).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SetupInfo {
    pub configured: bool,
    pub source: String,
    pub steps: Vec<String>,
}

/// One owner candidate (B2-1, Q-B2-01 (a)): one address
/// of one configured Mail.app account. The id is a
/// product-side alias (see `candidate_id_for`) —
/// AppleScript exposes no stable account id (B2-0), so
/// the id is derived from the address itself. `verified`
/// is false until B2-2 verification. There is no
/// `account_id`: the probe proved it unreadable.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct OwnerCandidate {
    pub candidate_id: String,
    pub address: String,
    pub name: Option<String>,
    pub verified: bool,
}

/// Stable product-side candidate id (B2-1 LOCAL
/// DEFINITION, approved 2026-12-04): "owner-" + the
/// first 12 hex chars of sha256(address). An address
/// hash does not renumber when accounts are added or
/// removed (the draft's owner-N, numbering by sorted
/// address, would); B2-2 takes this id as the candidate
/// reference, so stability is required.
pub fn candidate_id_for(address: &str) -> String {
    let hash = bu2_agent_runtime::operation_binding::sha256_hex(address.as_bytes());
    format!("owner-{}", &hash[..12])
}

/// B2-3: the default candidate for a mailbox create
/// whose request omits `candidate_id` (Q-B2-15 (a)):
/// the first account's address via `mailbox()`,
/// aliased the same way `candidate_id_for` aliases
/// every enumerated address. The approval-request path
/// and the create route both call this, so the two
/// digests can never disagree about the default; the
/// route also needs the address for the source calls,
/// so the pair is returned together (one live read, no
/// second `mailbox()` call to race with). Unconfigured
/// (no address) → `NotFound("candidate")` (the route
/// maps it to 404 `unknown candidate`; the approval
/// arm maps it to a 400); Mail not running / denied /
/// timeout propagate as-is so both callers map them
/// the same way as the live enumeration.
pub fn default_candidate(source: &dyn MailSource) -> Result<(String, String), MailError> {
    let info = source.mailbox()?;
    match info.address.filter(|a| !a.is_empty()) {
        Some(address) => Ok((candidate_id_for(&address), address)),
        None => Err(MailError::NotFound("candidate")),
    }
}

/// One thread: a subject-group of messages (local
/// definition, see the module docs).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ThreadView {
    pub thread_id: String,
    pub subject: String,
    pub message_ids: Vec<String>,
    pub message_count: usize,
    pub snippet: String,
}

/// One message. `date` is a UTC ISO8601 string (see the
/// module docs). `body_text` is plain text only (plan
/// S4); HTML is not expanded in batch 1.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct MessageView {
    pub message_id: String,
    pub from: String,
    pub to: Vec<String>,
    pub date: String,
    pub subject: String,
    pub body_text: String,
    pub attachments: Vec<AttachmentMeta>,
}

/// Attachment metadata. `index` is the position used by
/// the attachment route (plan S5).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AttachmentMeta {
    pub index: usize,
    pub name: String,
    pub content_type: String,
    pub size: usize,
}

/// Downloaded attachment bytes.
#[derive(Debug, Clone)]
pub struct AttachmentData {
    pub bytes: Vec<u8>,
    pub content_type: String,
    pub filename: String,
}

/// Source failures. Handlers map these to statuses:
/// `NotFound` -> 404, `Unavailable` -> 501, `Denied` ->
/// 403, `Upstream` -> 502. Error strings are generic on
/// purpose: automation stderr can contain local paths.
/// `NotRunning` (Mail.app is not running) and `Timeout`
/// (the script was killed at the gateway's 120 s cap) are
/// separate variants because the D1-6b-1 send route must
/// tell them apart: a timeout leaves the send ambiguous
/// (Effect unknown), while "not running" is a definite
/// gateway-side failure (Effect failed). Both still map
/// to 502 on the read paths.
///
/// `Timeout` carries the phase of the call that timed
/// out (R4 W1 fix, Q-W1-03): one of `dump`,
/// `find_meta`, `body`, `attachments`, `mailbox`,
/// `send`, `delete` — the same string in the gateway
/// log (`{e:?}`) and in the API error body (`phase`),
/// so a timeout never needs guessing again.
#[derive(Debug, Clone)]
pub enum MailError {
    NotFound(&'static str),
    Unavailable(String),
    Denied,
    Upstream(String),
    NotRunning,
    Timeout(&'static str),
}

/// The outcome of a real send: Mail.app accepted the
/// message ("sent" = accepted, never "delivered" —
/// Q-D1-6b-06). `native_id` is the Mail id of the sent
/// message when the script could read it back, `None`
/// when it could not (Q-D1-6b-08: the `sent-N` row +
/// Effect + event are the credential chain, not the
/// native id).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SentMessage {
    pub native_id: Option<String>,
}

/// Live-query email source (no sync cache in batch 1).
pub trait MailSource: Send + Sync {
    fn mailbox(&self) -> Result<MailboxInfo, MailError>;
    fn setup(&self) -> Result<SetupInfo, MailError>;
    fn threads(&self, limit: usize, offset: usize) -> Result<Vec<ThreadView>, MailError>;
    fn thread(&self, thread_id: &str) -> Result<ThreadView, MailError>;
    fn message(&self, message_id: &str) -> Result<MessageView, MailError>;
    fn attachment(&self, message_id: &str, index: usize) -> Result<AttachmentData, MailError>;
    /// D1-6b-1: send one plain-text message (no
    /// attachments) via Mail.app. `to` is the
    /// deduplicated, sorted recipient list. The send is
    /// synchronous: success means Mail.app accepted it.
    fn send(&self, to: &[String], subject: &str, body: &str) -> Result<SentMessage, MailError>;
    /// D1-6b-3: delete one message by native id — move
    /// to Trash only, never purge (Q-D1-6b-12). Success
    /// means Mail.app accepted the move to Trash.
    /// `NotFound` when no message with that id is in the
    /// inbox (the inbox-only addressing the batch-1 reads
    /// already use; other folders are unverified, plan
    /// §4.5 — window validation is the proof).
    ///
    /// Default is Unavailable: the pre-6b-3 test fakes
    /// (6a sync, 6b-1 send) never exercise delete, and a
    /// source that does not implement it must say so
    /// rather than claim a delete. The three production
    /// sources (AppleScript / Mock / Unavailable) all
    /// implement this explicitly, so the default can
    /// never silently mask a production gap.
    fn delete(&self, _message_id: &str) -> Result<(), MailError> {
        Err(MailError::Unavailable(
            "mail delete unavailable for this source".to_string(),
        ))
    }

    /// B2-1: list every address of every configured
    /// Mail.app account, one candidate per address,
    /// sorted by address. `verified` is false until
    /// B2-2. Empty when no account is configured (a
    /// normal state, not a 404).
    ///
    /// Default is Unavailable (the `delete()` precedent):
    /// a source that does not implement it must say so
    /// rather than claim a candidate list. The three
    /// production sources (AppleScript / Mock /
    /// Unavailable) all implement this explicitly, so
    /// the default can never silently mask a production
    /// gap.
    fn owner_candidates(&self) -> Result<Vec<OwnerCandidate>, MailError> {
        Err(MailError::Unavailable(
            "owner candidates unavailable for this source".to_string(),
        ))
    }

    /// B2-3: create one folder in the account that owns
    /// `address`, top-level when `parent_name` is None,
    /// nested under that folder otherwise. `address` and
    /// `parent_name` are resolved by the caller (the
    /// route maps candidate id → address and parent
    /// mbox-N → folder name); the source only knows
    /// names, never product ids. Success means Mail.app
    /// accepted the create. A same-name folder already
    /// existing is NOT an error here (the B2-0 probe:
    /// re-create adds no second folder) — the route's
    /// same-name check is the enforcement point, before
    /// any approval is consumed.
    ///
    /// Default is Unavailable (the `delete()` /
    /// `owner_candidates()` precedent). The three
    /// production sources all implement this explicitly.
    fn create_mailbox(
        &self,
        _address: &str,
        _name: &str,
        _parent_name: Option<&str>,
    ) -> Result<(), MailError> {
        Err(MailError::Unavailable(
            "mailbox create unavailable for this source".to_string(),
        ))
    }

    /// B2-3: list the folder names of the account that
    /// owns `address` — top-level when `parent_name` is
    /// None, the children of that folder otherwise. The
    /// same-name check and the create readback share
    /// this call (one enumeration, no native ids — the
    /// B2-0 probe proved them unreadable). The list
    /// carries every folder name including Mail.app's
    /// own (INBOX, Drafts, …); the caller compares
    /// against all of them.
    ///
    /// Default is Unavailable (the `create_mailbox`
    /// precedent). The three production sources all
    /// implement this explicitly.
    fn list_mailbox_names(
        &self,
        _address: &str,
        _parent_name: Option<&str>,
    ) -> Result<Vec<String>, MailError> {
        Err(MailError::Unavailable(
            "mailbox list unavailable for this source".to_string(),
        ))
    }
}

/// One message's metadata, as dumped by the AppleScript
/// list call (single-line fields; see `parse_dump`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RawMessageMeta {
    pub id: String,
    pub subject: String,
    pub sender: String,
    pub recipients: Vec<String>,
    pub date: String,
}

/// Strip leading Re:/Fwd:/Fw: prefixes (case-insensitive)
/// and surrounding whitespace, repeatedly.
pub fn normalize_subject(subject: &str) -> String {
    let mut current = subject.trim();
    loop {
        let lower = current.to_lowercase();
        let mut stripped = None;
        for prefix in ["re:", "fwd:", "fw:"] {
            if let Some(rest) = lower.strip_prefix(prefix) {
                stripped = Some(&current[prefix.len()..]);
                let _ = rest;
                break;
            }
        }
        match stripped {
            Some(rest) => current = rest.trim(),
            None => return current.to_string(),
        }
    }
}

/// Stable thread id for a normalized subject (FNV-1a).
pub fn thread_id_for(normalized_subject: &str) -> String {
    let mut hash: u64 = 0xcbf29ce484222325;
    for byte in normalized_subject.to_lowercase().bytes() {
        hash ^= u64::from(byte);
        hash = hash.wrapping_mul(0x100000001b3);
    }
    format!("thread-{hash:016x}")
}

/// Group metadata into threads, preserving first-seen
/// order. The thread subject is the first message's
/// original subject; the snippet is the first message's
/// body, truncated to 80 chars. Grouping takes a lookup
/// for snippets: the mock passes full bodies, the
/// AppleScript source passes the snippets carried by its
/// metadata dump.
pub fn group_threads(
    metas: &[RawMessageMeta],
    bodies: &HashMap<String, String>,
) -> Vec<ThreadView> {
    let mut order: Vec<String> = Vec::new();
    let mut groups: HashMap<String, Vec<&RawMessageMeta>> = HashMap::new();
    for meta in metas {
        let thread_id = thread_id_for(&normalize_subject(&meta.subject));
        if !groups.contains_key(&thread_id) {
            order.push(thread_id.clone());
        }
        groups.entry(thread_id).or_default().push(meta);
    }
    order
        .into_iter()
        .filter_map(|thread_id| {
            let messages = groups.get(&thread_id)?;
            let first = messages.first()?;
            let body = bodies.get(&first.id).cloned().unwrap_or_default();
            let snippet: String = body.chars().take(80).collect();
            Some(ThreadView {
                thread_id,
                subject: first.subject.clone(),
                message_ids: messages.iter().map(|m| m.id.clone()).collect(),
                message_count: messages.len(),
                snippet,
            })
        })
        .collect()
}

/// Parse the AppleScript metadata dump: one message per
/// line, fields separated by ASCII 31, in the order id,
/// subject, sender, recipients (comma-joined), date, and
/// optionally a snippet (first 80 chars of the body).
/// Subjects, senders and snippets are sanitized by the
/// script (no tabs, newlines, or ASCII 31); malformed
/// lines are skipped. Returns the metadata plus a
/// snippet lookup by message id (5-field lines carry no
/// snippet and are absent from the map).
pub fn parse_dump(text: &str) -> (Vec<RawMessageMeta>, HashMap<String, String>) {
    let mut metas = Vec::new();
    let mut snippets = HashMap::new();
    // AppleScript writes `return` as a bare CR on macOS;
    // split both CR and LF so the dump format is stable
    // across the gateway and test platforms.
    for line in text.split(['\r', '\n']) {
        if line.trim().is_empty() {
            continue;
        }
        let fields: Vec<&str> = line.split('\u{1f}').collect();
        if fields.len() != 5 && fields.len() != 6 {
            continue;
        }
        let recipients = fields[3]
            .split(',')
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_string)
            .collect();
        if fields.len() == 6 {
            snippets.insert(fields[0].to_string(), fields[5].to_string());
        }
        metas.push(RawMessageMeta {
            id: fields[0].to_string(),
            subject: fields[1].to_string(),
            sender: fields[2].to_string(),
            recipients,
            date: fields[4].to_string(),
        });
    }
    (metas, snippets)
}

/// Parse the owner-candidates dump: one address per
/// line, fields separated by ASCII 31: address, account
/// user name (possibly empty). Malformed lines are
/// skipped. Returns (address, name) pairs; the caller
/// builds `OwnerCandidate` rows (candidate id via
/// `candidate_id_for`, verified false) and sorts by
/// address.
pub fn parse_owner_candidates(text: &str) -> Vec<(String, Option<String>)> {
    let mut out = Vec::new();
    // AppleScript writes `return` as a bare CR on macOS;
    // split both CR and LF so the dump format is stable
    // across the gateway and test platforms (the
    // `parse_dump` precedent).
    for line in text.split(['\r', '\n']) {
        if line.trim().is_empty() {
            continue;
        }
        let fields: Vec<&str> = line.split('\u{1f}').collect();
        if fields.len() != 2 {
            continue;
        }
        let address = fields[0].trim().to_string();
        if address.is_empty() {
            continue;
        }
        let name = fields[1].trim().to_string();
        out.push((address, if name.is_empty() { None } else { Some(name) }));
    }
    out
}

/// Clamp a threads-list limit (plan S3): default 50,
/// maximum 200.
pub fn clamp_limit(limit: Option<usize>) -> usize {
    limit.unwrap_or(50).min(200)
}

/// Seeded [Mock] data for tests. Thread 1 has two
/// messages (the second carries one attachment); thread
/// 2 has one message.
pub fn mock_messages() -> Vec<MessageView> {
    vec![
        MessageView {
            message_id: "msg-seed-1".to_string(),
            from: "alice@mock.invalid".to_string(),
            to: vec!["me@mock.invalid".to_string()],
            date: "2026-11-01T10:00:00Z".to_string(),
            subject: "Mock Thread Alpha".to_string(),
            body_text: "Hello Alpha, this is the first mock message.".to_string(),
            attachments: vec![],
        },
        MessageView {
            message_id: "msg-seed-2".to_string(),
            from: "bob@mock.invalid".to_string(),
            to: vec!["me@mock.invalid".to_string()],
            date: "2026-11-01T11:00:00Z".to_string(),
            subject: "Re: Mock Thread Alpha".to_string(),
            body_text: "Replying to Alpha with one attachment.".to_string(),
            attachments: vec![AttachmentMeta {
                index: 0,
                name: "notes.txt".to_string(),
                content_type: "text/plain".to_string(),
                size: 17,
            }],
        },
        MessageView {
            message_id: "msg-seed-3".to_string(),
            from: "carol@mock.invalid".to_string(),
            to: vec!["me@mock.invalid".to_string()],
            date: "2026-11-02T09:00:00Z".to_string(),
            subject: "Mock Thread Beta".to_string(),
            body_text: "Hello Beta, a second mock thread.".to_string(),
            attachments: vec![],
        },
    ]
}

/// Mock source: seeds only, used by VM tests and smoke
/// tests. Never used by the packaged app.
pub struct MockMailSource;

impl MockMailSource {
    fn all_threads(&self) -> Vec<ThreadView> {
        let messages = mock_messages();
        let metas: Vec<RawMessageMeta> = messages
            .iter()
            .map(|m| RawMessageMeta {
                id: m.message_id.clone(),
                subject: m.subject.clone(),
                sender: m.from.clone(),
                recipients: m.to.clone(),
                date: m.date.clone(),
            })
            .collect();
        let bodies: HashMap<String, String> = messages
            .iter()
            .map(|m| (m.message_id.clone(), m.body_text.clone()))
            .collect();
        group_threads(&metas, &bodies)
    }
}

impl MailSource for MockMailSource {
    fn mailbox(&self) -> Result<MailboxInfo, MailError> {
        Ok(MailboxInfo {
            configured: true,
            address: Some("mock@example.invalid".to_string()),
            name: Some("Mock Mailbox".to_string()),
            source: "mock".to_string(),
        })
    }

    fn setup(&self) -> Result<SetupInfo, MailError> {
        Ok(SetupInfo {
            configured: true,
            source: "mock".to_string(),
            steps: vec!["This is the mock source used by tests; no setup applies.".to_string()],
        })
    }

    fn threads(&self, limit: usize, offset: usize) -> Result<Vec<ThreadView>, MailError> {
        let all = self.all_threads();
        Ok(all.into_iter().skip(offset).take(limit).collect())
    }

    fn thread(&self, thread_id: &str) -> Result<ThreadView, MailError> {
        self.all_threads()
            .into_iter()
            .find(|t| t.thread_id == thread_id)
            .ok_or(MailError::NotFound("thread"))
    }

    fn message(&self, message_id: &str) -> Result<MessageView, MailError> {
        mock_messages()
            .into_iter()
            .find(|m| m.message_id == message_id)
            .ok_or(MailError::NotFound("message"))
    }

    fn attachment(&self, message_id: &str, index: usize) -> Result<AttachmentData, MailError> {
        if message_id == "msg-seed-2" && index == 0 {
            return Ok(AttachmentData {
                bytes: b"hello attachment\n".to_vec(),
                content_type: "text/plain".to_string(),
                filename: "notes.txt".to_string(),
            });
        }
        Err(MailError::NotFound("attachment"))
    }

    fn send(&self, _to: &[String], _subject: &str, _body: &str) -> Result<SentMessage, MailError> {
        // The Mock source never sends: the packaged app
        // uses AppleScript, tests inject their own fake.
        // Accepting here would fabricate a send.
        Ok(SentMessage { native_id: None })
    }

    fn delete(&self, _message_id: &str) -> Result<(), MailError> {
        // The Mock source never deletes (the send
        // precedent): the packaged app uses AppleScript,
        // tests inject their own fake.
        Ok(())
    }

    fn owner_candidates(&self) -> Result<Vec<OwnerCandidate>, MailError> {
        // B2-1: the Mock source has one fixed account
        // (see `mailbox` above): its single address is
        // the only candidate. Never fabricate a second
        // account.
        Ok(vec![OwnerCandidate {
            candidate_id: candidate_id_for("mock@example.invalid"),
            address: "mock@example.invalid".to_string(),
            name: Some("Mock Mailbox".to_string()),
            verified: false,
        }])
    }

    fn create_mailbox(
        &self,
        _address: &str,
        _name: &str,
        _parent_name: Option<&str>,
    ) -> Result<(), MailError> {
        // B2-3: the Mock has no Mail.app to create a
        // folder in — a create through it must say
        // Unavailable (501), never pretend a folder
        // exists (the route's readback would fail
        // anyway). The trait default is the same error;
        // this explicit impl keeps the B2-1 rule that
        // all three production sources implement the
        // method, so the default can never silently mask
        // a production gap.
        Err(MailError::Unavailable(
            "mailbox create unavailable for this source".to_string(),
        ))
    }

    fn list_mailbox_names(
        &self,
        _address: &str,
        _parent_name: Option<&str>,
    ) -> Result<Vec<String>, MailError> {
        // B2-3: same as `create_mailbox` — no Mail.app,
        // no folder list to report.
        Err(MailError::Unavailable(
            "mailbox list unavailable for this source".to_string(),
        ))
    }
}

/// Every call fails: the production source on platforms
/// without a real Mail source (plan S8). Never fake data.
pub struct UnavailableMailSource;

impl MailSource for UnavailableMailSource {
    fn mailbox(&self) -> Result<MailboxInfo, MailError> {
        Err(MailError::Unavailable("mail source unavailable on this platform".to_string()))
    }

    fn setup(&self) -> Result<SetupInfo, MailError> {
        Err(MailError::Unavailable("mail source unavailable on this platform".to_string()))
    }

    fn threads(&self, _limit: usize, _offset: usize) -> Result<Vec<ThreadView>, MailError> {
        Err(MailError::Unavailable("mail source unavailable on this platform".to_string()))
    }

    fn thread(&self, _thread_id: &str) -> Result<ThreadView, MailError> {
        Err(MailError::Unavailable("mail source unavailable on this platform".to_string()))
    }

    fn message(&self, _message_id: &str) -> Result<MessageView, MailError> {
        Err(MailError::Unavailable("mail source unavailable on this platform".to_string()))
    }

    fn attachment(&self, _message_id: &str, _index: usize) -> Result<AttachmentData, MailError> {
        Err(MailError::Unavailable("mail source unavailable on this platform".to_string()))
    }

    fn send(&self, _to: &[String], _subject: &str, _body: &str) -> Result<SentMessage, MailError> {
        Err(MailError::Unavailable(
            "mail source unavailable on this platform".to_string(),
        ))
    }

    fn delete(&self, _message_id: &str) -> Result<(), MailError> {
        Err(MailError::Unavailable(
            "mail source unavailable on this platform".to_string(),
        ))
    }

    fn owner_candidates(&self) -> Result<Vec<OwnerCandidate>, MailError> {
        Err(MailError::Unavailable(
            "mail source unavailable on this platform".to_string(),
        ))
    }

    fn create_mailbox(
        &self,
        _address: &str,
        _name: &str,
        _parent_name: Option<&str>,
    ) -> Result<(), MailError> {
        Err(MailError::Unavailable(
            "mail source unavailable on this platform".to_string(),
        ))
    }

    fn list_mailbox_names(
        &self,
        _address: &str,
        _parent_name: Option<&str>,
    ) -> Result<Vec<String>, MailError> {
        Err(MailError::Unavailable(
            "mail source unavailable on this platform".to_string(),
        ))
    }
}

#[cfg(target_os = "macos")]
fn content_type_for(filename: &str) -> String {
    let lower = filename.to_lowercase();
    let ext = lower.rsplit('.').next().unwrap_or("");
    match ext {
        "txt" | "md" => "text/plain".to_string(),
        "html" | "htm" => "text/html".to_string(),
        "pdf" => "application/pdf".to_string(),
        "png" => "image/png".to_string(),
        "jpg" | "jpeg" => "image/jpeg".to_string(),
        "gif" => "image/gif".to_string(),
        "json" => "application/json".to_string(),
        _ => "application/octet-stream".to_string(),
    }
}

/// macOS-only real source: asks Mail.app via `osascript`.
/// See the module docs for the best-effort caveat: every
/// script form below is validated by window validation
/// on a real Mac, not by this VM.
#[cfg(target_os = "macos")]
pub struct AppleScriptMailSource;

#[cfg(target_os = "macos")]
use std::{
    fs,
    process::{Command, Stdio},
    sync::atomic::{AtomicU64, Ordering},
    time::{Duration, Instant},
};

/// Batch-1 read window (see the module docs): every
/// AppleScript loop scans at most this many messages of
/// the inbox, in Mail's inbox order.
///
/// Gated on macOS-or-test (D1-6a fix F-2): the script
/// builders below are plain string construction, so the
/// guard test can run on every platform; only
/// `run_script` itself is macOS-only. Without the `test`
/// arm the builders would be dead code on Linux/Windows
/// lib builds (their only callers are macOS methods).
#[cfg(any(target_os = "macos", test))]
const INBOX_WINDOW: usize = 50;

/// Hard cap on one `osascript` invocation (see the
/// module docs). Expiry maps to `Timeout` (502).
/// 120 s (R4 W1 fix, Q-W1-01 (b)): a 50-message window
/// is up to 151 sequential calls and a single dump or
/// lazy body fetch can exceed the old 30 s cap on a
/// real Mac. Every script's own `with timeout` is 120 s
/// too, so the gateway watchdog — measured from process
/// start, ahead of any single event's clock — always
/// wins and a slow call surfaces as the clean
/// `Timeout`, never as an AppleScript -1712.
#[cfg(target_os = "macos")]
const SCRIPT_TIMEOUT_SECS: u64 = 120;

/// Uniqueness for the temp files `run_script` captures
/// output in (gateway requests run concurrently).
#[cfg(target_os = "macos")]
static SCRIPT_COUNTER: AtomicU64 = AtomicU64::new(0);

/// Shared date handlers (D1-6a fix F-2): `isoDate`
/// emits UTC ISO8601 with a `Z` suffix so
/// `iso8601_to_ms` parses it. The old `(date received of
/// m as string)` produced a locale display string that
/// parsed to `date_ms` 0 on every real row. Both handlers
/// live at top level like `cleanText` and are called with
/// `my`, because `time to GMT` is a script global that
/// must not be resolved inside `tell application "Mail"`.
#[cfg(any(target_os = "macos", test))]
const DATE_HANDLERS: &str = r#"on pad2(n)
  if n < 10 then
    return "0" & (n as string)
  else
    return n as string
  end if
end pad2

on isoDate(d)
  -- `time to GMT` is seconds east of GMT; `iso8601_to_ms`
  -- accepts the `Z` suffix. Unparseable dates still fall
  -- back to date_ms 0 ("unknown date") in the gateway.
  set g to d - (time to GMT)
  return (year of g as string) & "-" & my pad2(month of g as integer) & "-" & my pad2(day of g) & "T" & my pad2(hours of g) & ":" & my pad2(minutes of g) & ":" & my pad2(seconds of g) & "Z"
end isoDate
"#;

/// AppleScript for the inbox dump. Plain string
/// construction (no macOS calls) so the F-2 guard test
/// can run on every platform.
#[cfg(any(target_os = "macos", test))]
fn inbox_dump_script() -> String {
    let raw_script = format!(
        r#"on cleanText(t)
  set AppleScript's text item delimiters to {{tab, return, linefeed}}
  set parts to text items of t
  set AppleScript's text item delimiters to " "
  return parts as string
end cleanText
{DATE_HANDLERS}with timeout of 120 seconds
  tell application "Mail"
    set totalCount to count messages of inbox
    if totalCount is 0 then
      return ""
    end if
    set endIdx to totalCount
    if endIdx > __WINDOW__ then
      set endIdx to __WINDOW__
    end if
    set windowMessages to messages 1 thru endIdx of inbox
    set out to ""
    repeat with m in windowMessages
      set addrs to ""
      repeat with r in to recipients of m
        set addrs to addrs & address of r & ","
      end repeat
      set out to out & (id of m as string) & (character id 31) & my cleanText(subject of m) & (character id 31) & my cleanText(sender of m) & (character id 31) & addrs & (character id 31) & my isoDate(date received of m) & return
    end repeat
    return out
  end tell
end timeout"#,
        DATE_HANDLERS = DATE_HANDLERS
    );
    raw_script.replace("__WINDOW__", &INBOX_WINDOW.to_string())
}

/// AppleScript for one message's metadata, by id. Plain
/// string construction (no macOS calls) so the F-2 guard
/// test can run on every platform.
#[cfg(any(target_os = "macos", test))]
fn find_meta_script(message_id: &str) -> String {
    format!(
        r#"on cleanText(t)
  set AppleScript's text item delimiters to {{tab, return, linefeed}}
  set parts to text items of t
  set AppleScript's text item delimiters to " "
  return parts as string
end cleanText
{DATE_HANDLERS}with timeout of 120 seconds
  tell application "Mail"
    try
      set m to first message of inbox whose id is {message_id}
      set addrs to ""
      repeat with r in to recipients of m
        set addrs to addrs & address of r & ","
      end repeat
      return (id of m as string) & (character id 31) & my cleanText(subject of m) & (character id 31) & my cleanText(sender of m) & (character id 31) & addrs & (character id 31) & my isoDate(date received of m) & return
    on error
      return "«BU2AGENT_MESSAGE_NOT_FOUND»"
    end try
  end tell
end timeout"#,
        DATE_HANDLERS = DATE_HANDLERS,
        message_id = message_id
    )
}

/// Escape one value for an AppleScript double-quoted
/// string literal: backslash and quote are escaped, and
/// newlines / carriage returns / tabs become their
/// escape sequences (AppleScript interprets `\n`, `\r`,
/// `\t` inside literals). Any other control character
/// becomes a space — it must never reach the script
/// verbatim, where it could break the literal or the
/// `osascript -e` argument.
#[cfg(any(target_os = "macos", test))]
fn applescript_escape(value: &str) -> String {
    let mut out = String::with_capacity(value.len());
    for c in value.chars() {
        match c {
            '\\' => out.push_str("\\\\"),
            '"' => out.push_str("\\\""),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            '\t' => out.push_str("\\t"),
            c if c.is_control() => out.push(' '),
            c => out.push(c),
        }
    }
    out
}

/// AppleScript for sending one plain-text message
/// (D1-6b-1, best-effort — the exact send form is
/// UNVERIFIED: window validation on a real Mac is the
/// proof, same as the batch-1 read scripts). Plain
/// string construction (no macOS calls) so the guard
/// test runs on every platform. `visible:false` keeps
/// Mail.app from opening a compose window; the message
/// id is returned when Mail can still read it after
/// `send`, and the empty string otherwise (native_id
/// stays nullable — Q-D1-6b-08). `to` is the caller's
/// deduplicated, sorted recipient list.
#[cfg(any(target_os = "macos", test))]
fn send_script(to: &[String], subject: &str, body: &str) -> String {
    let recipients = to
        .iter()
        .map(|addr| format!("\"{}\"", applescript_escape(addr)))
        .collect::<Vec<_>>()
        .join(", ");
    format!(
        r#"with timeout of 120 seconds
  tell application "Mail"
    set msg to make new outgoing message with properties {{subject:"{subject}", content:"{body}", visible:false}}
    tell msg
      repeat with addr in {{{recipients}}}
        make new to recipient at end of to recipients with properties {{address:addr}}
      end repeat
    end tell
    send msg
    try
      return (id of msg as string)
    on error
      return ""
    end try
  end tell
end timeout"#,
        subject = applescript_escape(subject),
        body = applescript_escape(body),
        recipients = recipients,
    )
}

/// AppleScript for deleting one message by id (D1-6b-3,
/// best-effort — the exact delete form is UNVERIFIED:
/// whether `delete` means Trash vs purge, and the
/// non-inbox addressing form, are both open (plan §8);
/// window validation on a real Mac is the proof, same
/// as the 6b-1 send script). Inbox-only addressing, the
/// batch-1 `find_meta` form: the message is looked up
/// in the inbox, `delete`d, and "deleted" is returned.
/// A lookup miss returns the «BU2AGENT_MESSAGE_NOT_FOUND»
/// sentinel (the find_meta precedent) so the caller can
/// map it to `NotFound` instead of guessing. Plain
/// string construction (no macOS calls) so the guard
/// test runs on every platform. `message_id` must be a
/// plain integer (the caller validates, like
/// `find_meta`); it is interpolated, never quoted.
#[cfg(any(target_os = "macos", test))]
fn delete_script(message_id: &str) -> String {
    format!(
        r#"with timeout of 120 seconds
  tell application "Mail"
    try
      set m to first message of inbox whose id is {message_id}
      delete m
      return "deleted"
    on error
      return "«BU2AGENT_MESSAGE_NOT_FOUND»"
    end try
  end tell
end timeout"#,
        message_id = message_id
    )
}

/// AppleScript for the owner-candidates list (B2-1).
/// One line per address: address, then the account's
/// user name, separated by character id 31 (the
/// `mailbox()` / `parse_dump` separator precedent);
/// names go through `cleanText` so no tab, return, or
/// linefeed can break a line. W1 -1700 v2 (2026-12-10,
/// probe v2 P1–P3): fetching one `email address` ITEM
/// at a time (`item j of email addresses`, `repeat
/// with addr in ...`, `address of addr`) fails with
/// -1700 on the real Mac — but the WHOLE list coerces
/// to text fine. So the script coerces the whole list
/// to one string and splits it on spaces (addresses
/// never contain a space). The space join depends on
/// the text item delimiters, so the script sets them
/// to " " explicitly right before the coercion — the
/// probe's space join was only a side effect of
/// `cleanText` leaving them at " ". Plain string
/// construction (no macOS calls) so the guard test
/// runs on every platform.
#[cfg(any(target_os = "macos", test))]
fn owner_candidates_script() -> String {
    r#"on cleanText(t)
  set AppleScript's text item delimiters to {tab, return, linefeed}
  set parts to text items of t
  set AppleScript's text item delimiters to " "
  return parts as string
end cleanText
with timeout of 120 seconds
  tell application "Mail"
    set out to ""
    repeat with a in accounts
      set nm to my cleanText(user name of a)
      set AppleScript's text item delimiters to " "
      set addrsText to (email addresses of a) as string
      repeat with ad in text items of addrsText
        if ad is not "" then
          set out to out & ad & (character id 31) & nm & return
        end if
      end repeat
    end repeat
    return out
  end tell
end timeout"#
        .to_string()
}

/// AppleScript for creating one folder (B2-3,
/// best-effort — the top-level form is the B2-0
/// probe's verified syntax (`make new mailbox at end
/// of mailboxes of account "X" with properties
/// {name:"..."}`); the NESTED form (`mailboxes of
/// mailbox "Parent" of account`) is UNVERIFIED — the
/// probe only ever created top-level folders, and
/// window validation on a real Mac is the proof.
/// The account is resolved INSIDE the script by
/// matching `address` against the accounts' email
/// addresses (the route knows the address, never the
/// account name — B2-0 proved the name unreadable);
/// no account matching is an error, never a silent
/// fallthrough to another account. A same-name folder
/// already existing is not an error (the B2-0 probe:
/// re-create adds no second folder). Plain string
/// construction (no macOS calls) so the guard test
/// runs on every platform.
#[cfg(any(target_os = "macos", test))]
fn create_mailbox_script(address: &str, name: &str, parent_name: Option<&str>) -> String {
    let target = match parent_name {
        Some(parent) => format!(
            "mailboxes of mailbox \"{}\" of targetAccount",
            applescript_escape(parent)
        ),
        None => "mailboxes of targetAccount".to_string(),
    };
    format!(
        r#"with timeout of 120 seconds
  tell application "Mail"
    set targetAccount to missing value
    repeat with a in accounts
      set AppleScript's text item delimiters to " "
      set addrsText to (email addresses of a) as string
      repeat with ad in text items of addrsText
        if (contents of ad) is equal to "{address}" then
          set targetAccount to a
          exit repeat
        end if
      end repeat
      if targetAccount is not missing value then exit repeat
    end repeat
    if targetAccount is missing value then error "no account for address"
    make new mailbox at end of {target} with properties {{name:"{name}"}}
    return "created"
  end tell
end timeout"#,
        address = applescript_escape(address),
        target = target,
        name = applescript_escape(name),
    )
}

/// AppleScript for listing folder names (B2-3,
/// best-effort — the same UNVERIFIED caveat as the
/// create script: the top-level enumeration is the
/// `mailboxes of account` form the B2-0 probe used
/// for reading names, the nested form is by analogy.
/// Names are joined by character id 31 (the
/// `owner_candidates` separator precedent — a folder
/// name can contain spaces and quotes, never the
/// separator). The account is resolved inside the
/// script by address, like the create script.
/// Plain string construction (no macOS calls) so the
/// guard test runs on every platform.
#[cfg(any(target_os = "macos", test))]
fn list_mailbox_names_script(address: &str, parent_name: Option<&str>) -> String {
    let target = match parent_name {
        Some(parent) => format!(
            "mailbox \"{}\" of targetAccount",
            applescript_escape(parent)
        ),
        None => "targetAccount".to_string(),
    };
    format!(
        r#"with timeout of 120 seconds
  tell application "Mail"
    set targetAccount to missing value
    repeat with a in accounts
      set AppleScript's text item delimiters to " "
      set addrsText to (email addresses of a) as string
      repeat with ad in text items of addrsText
        if (contents of ad) is equal to "{address}" then
          set targetAccount to a
          exit repeat
        end if
      end repeat
      if targetAccount is not missing value then exit repeat
    end repeat
    if targetAccount is missing value then error "no account for address"
    set out to ""
    repeat with nm in (name of every mailbox of {target})
      set out to out & (nm as string) & (character id 31)
    end repeat
    return out
  end tell
end timeout"#,
        address = applescript_escape(address),
        target = target,
    )
}

/// Parse the `list_mailbox_names` dump: names joined
/// by character id 31, empty segments dropped (the
/// trailing separator leaves one).
pub fn parse_mailbox_names(text: &str) -> Vec<String> {
    text.split('\u{1f}')
        .filter(|s| !s.is_empty())
        .map(str::to_string)
        .collect()
}

#[cfg(target_os = "macos")]
impl AppleScriptMailSource {
    pub fn new() -> Self {
        Self
    }

    /// Is Mail.app running? Uses `pgrep` (no permission
    /// needed) so a read never launches Mail as a side
    /// effect. If `pgrep` itself is missing, proceed and
    /// let the script report the real error.
    fn mail_running() -> bool {
        match Command::new("pgrep").args(["-x", "Mail"]).output() {
            Ok(output) => output.status.success(),
            Err(_) => true,
        }
    }

    /// Run one AppleScript program, capped at
    /// `SCRIPT_TIMEOUT_SECS`. Maps automation denial to
    /// `Denied` (the spec's MailSender detects exactly
    /// this), a missing Mail to `NotRunning` (Q-D1-6b-07:
    /// never launch Mail.app for a send — or a read), a
    /// timeout to `Timeout(phase)` (the caller must treat the
    /// outcome as unknown, never guessed), and everything
    /// else to a generic `Upstream`. `phase` names the
    /// call that timed out (Q-W1-03) and is the same
    /// string the gateway log and the API error body
    /// report. Output goes to temp files, not pipes:
    /// a large dump could fill a pipe buffer while the
    /// parent polls, deadlocking the wait; temp files
    /// also make the timeout kill clean (no leaked
    /// process, temp files removed either way). Error
    /// strings stay generic on purpose: automation
    /// stderr can contain local paths.
    fn run_script(script: &str, phase: &'static str) -> Result<String, MailError> {
        if !Self::mail_running() {
            return Err(MailError::NotRunning);
        }
        let n = SCRIPT_COUNTER.fetch_add(1, Ordering::Relaxed);
        let stem = format!("bu2agent-mail-script-{}-{n}", std::process::id());
        let out_path = std::env::temp_dir().join(format!("{stem}.out"));
        let err_path = std::env::temp_dir().join(format!("{stem}.err"));
        let out_file = fs::File::create(&out_path)
            .map_err(|_| MailError::Upstream("could not capture Mail script output".to_string()))?;
        let err_file = fs::File::create(&err_path)
            .map_err(|_| MailError::Upstream("could not capture Mail script output".to_string()))?;
        let mut child = Command::new("osascript")
            .arg("-e")
            .arg(script)
            .stdout(Stdio::from(out_file))
            .stderr(Stdio::from(err_file))
            .spawn()
            .map_err(|_| MailError::Upstream("osascript unavailable".to_string()))?;
        let deadline = Instant::now() + Duration::from_secs(SCRIPT_TIMEOUT_SECS);
        loop {
            match child.try_wait() {
                Ok(Some(status)) => {
                    let stdout = fs::read(&out_path)
                        .map(|b| String::from_utf8_lossy(&b).to_string())
                        .unwrap_or_default();
                    let stderr = fs::read(&err_path)
                        .map(|b| String::from_utf8_lossy(&b).to_string())
                        .unwrap_or_default();
                    let _ = fs::remove_file(&out_path);
                    let _ = fs::remove_file(&err_path);
                    if status.success() {
                        return Ok(stdout);
                    }
                    let lower = stderr.to_lowercase();
                    if lower.contains("not allowed")
                        || lower.contains("denied")
                        || lower.contains("not authorized")
                    {
                        return Err(MailError::Denied);
                    }
                    return Err(MailError::Upstream("Mail automation failed".to_string()));
                }
                Ok(None) => {
                    if Instant::now() >= deadline {
                        let _ = child.kill();
                        let _ = child.wait();
                        let _ = fs::remove_file(&out_path);
                        let _ = fs::remove_file(&err_path);
                        return Err(MailError::Timeout(phase));
                    }
                    std::thread::sleep(Duration::from_millis(100));
                }
                Err(_) => {
                    let _ = child.kill();
                    let _ = child.wait();
                    let _ = fs::remove_file(&out_path);
                    let _ = fs::remove_file(&err_path);
                    return Err(MailError::Upstream("Mail automation failed".to_string()));
                }
            }
        }
    }

    fn inbox_metadata(&self) -> Result<(Vec<RawMessageMeta>, HashMap<String, String>), MailError> {
        // One line per message; fields separated by
        // character id 31: id, subject, sender, recipients
        // (comma-joined), and date. Do not read message
        // content in this pass: Mail.app materializes the
        // body lazily, and doing that for the whole window makes
        // the thread list exceed the gateway deadline. Full
        // body reads stay in `message`, after the user picks
        // a concrete message.
        // The loop scans at most INBOX_WINDOW messages:
        // it enumerates `messages of inbox` (the form
        // the pre-window script already proved) and
        // exits once the counter passes the window, so
        // a huge inbox never pays a full scan and no
        // range form is needed at all. Thread cards use an
        // empty snippet for the AppleScript source; this is
        // preferable to an unbounded body scan and does not
        // affect grouping or the full message view.
        // `with timeout` bounds single Apple events only;
        // the process cap in run_script bounds the call.
        // AppleScript if grammar note: a single-line
        // `if cond then statement` is self-contained
        // and must NOT be followed by `end if`; every
        // if below is therefore written multi-line
        // (see the U2 502 fix: the v1 window prelude
        // used the single-line form plus `end if`,
        // which fails osascript compilation outright).
        let script = inbox_dump_script();
        let dump = Self::run_script(&script, "dump")?;
        Ok(parse_dump(&dump))
    }

    fn find_meta(&self, message_id: &str) -> Result<RawMessageMeta, MailError> {
        // Mail ids are integers; a non-numeric id can
        // never match, and must not reach the script.
        if message_id.parse::<i64>().is_err() {
            return Err(MailError::NotFound("message"));
        }
        // A message id is globally unique in Mail. Query it
        // directly instead of rescanning the first page of
        // the inbox; older messages and attachments must
        // remain readable after the list window is applied.
        let script = find_meta_script(message_id);
        let dump = Self::run_script(&script, "find_meta")?;
        let (metas, _) = parse_dump(&dump);
        metas
            .into_iter()
            .next()
            .ok_or(MailError::NotFound("message"))
    }

    /// Attachment names for one message, via a windowed
    /// match-by-id loop (shared by `message` and
    /// `attachment` so neither re-reads the full inbox).
    fn attachment_names(&self, message_id: &str) -> Result<Vec<String>, MailError> {
        let script = format!(
            r#"with timeout of 120 seconds
  tell application "Mail"
    try
      set m to first message of inbox whose id is {message_id}
      set out to ""
      repeat with a in mail attachments of m
        set out to out & (name of a as string) & return
      end repeat
      return out
    on error
      return ""
    end try
  end tell
end timeout"#,
            message_id = message_id
        );
        let script = script.replace("__WINDOW__", &INBOX_WINDOW.to_string());
        let names = Self::run_script(&script, "attachments")?;
        Ok(names
            .split(['\r', '\n'])
            .filter(|line| !line.trim().is_empty())
            .map(str::to_string)
            .collect())
    }
}

#[cfg(target_os = "macos")]
impl Default for AppleScriptMailSource {
    fn default() -> Self {
        Self::new()
    }
}

/// AppleScript for `mailbox()`: the first account's
/// user name + first address, separated by character
/// id 31. W1 -1700 v2 (2026-12-10, probe v2 P1–P3):
/// fetching one `email address` ITEM at a time fails
/// with -1700 on the real Mac, but the WHOLE list
/// coerces to text fine — so the first address is the
/// first space-separated item of the coerced list
/// string, never `(address of first item of addrs)`.
/// The delimiters are set to " " explicitly right
/// before the coercion (the space join depends on
/// them). An account with no addresses yields "" as
/// the first item, which `mailbox()` already reads as
/// unconfigured. Extracted into a builder (like the
/// other mail scripts) so the guard test can lock the
/// form on every platform.
#[cfg(any(target_os = "macos", test))]
fn mailbox_script() -> String {
    r#"with timeout of 120 seconds
  tell application "Mail"
    set AppleScript's text item delimiters to " "
    set addrsText to (email addresses of first account) as string
    set nm to user name of first account
    return (nm & (character id 31) & (first text item of addrsText))
  end tell
end timeout"#
        .to_string()
}

#[cfg(target_os = "macos")]
impl MailSource for AppleScriptMailSource {
    fn mailbox(&self) -> Result<MailboxInfo, MailError> {
        if !Self::mail_running() {
            return Err(MailError::NotRunning);
        }
        let script = mailbox_script();
        match Self::run_script(&script, "mailbox") {
            Ok(out) => {
                let mut parts = out.trim().split('\u{1f}');
                let name = parts.next().unwrap_or("").to_string();
                let address = parts.next().unwrap_or("").to_string();
                if address.is_empty() {
                    return Ok(MailboxInfo {
                        configured: false,
                        address: None,
                        name: None,
                        source: "applescript".to_string(),
                    });
                }
                Ok(MailboxInfo {
                    configured: true,
                    address: Some(address),
                    name: if name.is_empty() { None } else { Some(name) },
                    source: "applescript".to_string(),
                })
            }
            Err(MailError::Upstream(_)) => Ok(MailboxInfo {
                configured: false,
                address: None,
                name: None,
                source: "applescript".to_string(),
            }),
            Err(other) => Err(other),
        }
    }

    fn owner_candidates(&self) -> Result<Vec<OwnerCandidate>, MailError> {
        // B2-1: the mail_running() gate is REQUIRED —
        // without it AppleScript would launch Mail.app
        // as a side effect (B2-0) and "not running"
        // could never be reported as 502. run_script
        // gates again, but the explicit check keeps the
        // intent visible here. 120 s timeout via
        // run_script. The script form is best-effort:
        // window validation on a real Mac is the proof.
        // No accounts configured → Ok(vec![]) (a normal
        // state, not a 404).
        if !Self::mail_running() {
            return Err(MailError::NotRunning);
        }
        let dump = Self::run_script(&owner_candidates_script(), "mailbox")?;
        let mut candidates: Vec<OwnerCandidate> = parse_owner_candidates(&dump)
            .into_iter()
            .map(|(address, name)| OwnerCandidate {
                candidate_id: candidate_id_for(&address),
                address,
                name,
                verified: false,
            })
            .collect();
        candidates.sort_by(|a, b| a.address.cmp(&b.address));
        Ok(candidates)
    }

    fn create_mailbox(
        &self,
        address: &str,
        name: &str,
        parent_name: Option<&str>,
    ) -> Result<(), MailError> {
        // B2-3: the mail_running() gate is REQUIRED
        // (the `owner_candidates` precedent) — without
        // it AppleScript would launch Mail.app as a side
        // effect (B2-0). 120 s timeout via run_script.
        // The script form is best-effort; the nested
        // form is UNVERIFIED — window validation on a
        // real Mac is the proof. The script's own output
        // ("created") carries no id (B2-0 proved the
        // native id unreadable); the route readbacks by
        // name enumeration instead.
        if !Self::mail_running() {
            return Err(MailError::NotRunning);
        }
        let _ = Self::run_script(&create_mailbox_script(address, name, parent_name), "mailbox")?;
        Ok(())
    }

    fn list_mailbox_names(
        &self,
        address: &str,
        parent_name: Option<&str>,
    ) -> Result<Vec<String>, MailError> {
        // B2-3: same mail_running() gate and 120 s
        // timeout as `create_mailbox`; same UNVERIFIED
        // caveat on the nested form. The parse drops
        // the trailing empty segment.
        if !Self::mail_running() {
            return Err(MailError::NotRunning);
        }
        let dump = Self::run_script(&list_mailbox_names_script(address, parent_name), "mailbox")?;
        Ok(parse_mailbox_names(&dump))
    }

    fn setup(&self) -> Result<SetupInfo, MailError> {
        let configured = self.mailbox()?.configured;
        Ok(SetupInfo {
            configured,
            source: "applescript".to_string(),
            steps: vec![
                "Open Mail.app and add an account in Mail settings.".to_string(),
                "Allow automation when macOS prompts for Mail access.".to_string(),
            ],
        })
    }

    fn threads(&self, limit: usize, offset: usize) -> Result<Vec<ThreadView>, MailError> {
        // One script total: the metadata dump already
        // carries each message's snippet, so grouping
        // needs no per-thread content fetch (the old N+1
        // is gone). Limit/offset still apply in Rust,
        // now over the windowed list.
        let (metas, snippets) = self.inbox_metadata()?;
        let grouped = group_threads(&metas, &snippets);
        Ok(grouped.into_iter().skip(offset).take(limit).collect())
    }

    fn thread(&self, thread_id: &str) -> Result<ThreadView, MailError> {
        let (metas, snippets) = self.inbox_metadata()?;
        group_threads(&metas, &snippets)
            .into_iter()
            .find(|t| t.thread_id == thread_id)
            .ok_or(MailError::NotFound("thread"))
    }

    fn message(&self, message_id: &str) -> Result<MessageView, MailError> {
        let meta = self.find_meta(message_id)?;
        // Loop-and-match avoids depending on Mail's
        // `message id` addressing form; a sentinel marks
        // "not found" (content is returned whole, so
        // multiline bodies survive intact). The loop is
        // windowed like every other loop here.
        let script = format!(
            r#"with timeout of 120 seconds
  tell application "Mail"
    try
      set m to first message of inbox whose id is {message_id}
      return content of m
    on error
      return "«BU2AGENT_MESSAGE_NOT_FOUND»"
    end try
  end tell
end timeout"#,
            message_id = message_id
        );
        let script = script.replace("__WINDOW__", &INBOX_WINDOW.to_string());
        let body = Self::run_script(&script, "body")?;
        let body = body.replace("\r\n", "\n").replace('\r', "\n");
        let body = body.trim_end_matches('\n').to_string();
        if body.trim() == "«BU2AGENT_MESSAGE_NOT_FOUND»" {
            return Err(MailError::NotFound("message"));
        }
        // Attachment metadata for this message.
        let names = self.attachment_names(message_id)?;
        let attachments = names
            .into_iter()
            .enumerate()
            .map(|(index, name)| AttachmentMeta {
                index,
                name: name.clone(),
                content_type: content_type_for(&name),
                size: 0,
            })
            .collect();
        Ok(MessageView {
            message_id: meta.id,
            from: meta.sender,
            to: meta.recipients,
            date: meta.date,
            subject: meta.subject,
            body_text: body,
            attachments,
        })
    }

    fn attachment(&self, message_id: &str, index: usize) -> Result<AttachmentData, MailError> {
        let meta = self.find_meta(message_id)?;
        let _ = meta;
        // Save the attachment to a temp file, read it
        // back, and delete it. The temp name carries only
        // the process id and numeric ids (no user input).
        let path = std::env::temp_dir().join(format!(
            "bu2agent-mail-attachment-{}-{message_id}-{index}",
            std::process::id()
        ));
        let path_str = path.to_string_lossy().to_string();
        let script = format!(
            r#"with timeout of 120 seconds
  tell application "Mail"
    try
      set m to first message of inbox whose id is {message_id}
      set atts to mail attachments of m
      if (count of atts) < {item} then
        return "«BU2AGENT_ATTACHMENT_NOT_FOUND»"
      end if
      set att to item {item} of atts
      save att in POSIX file "{path_str}"
      return "ok"
    on error
      return "«BU2AGENT_MESSAGE_NOT_FOUND»"
    end try
  end tell
end timeout"#,
            message_id = message_id,
            item = index + 1,
            path_str = path_str
        );
        let script = script.replace("__WINDOW__", &INBOX_WINDOW.to_string());
        match Self::run_script(&script, "attachments") {
            Ok(out) if out.trim() == "ok" => {
                let bytes = std::fs::read(&path).map_err(|_| {
                    MailError::Upstream("could not read saved attachment".to_string())
                })?;
                let _ = std::fs::remove_file(&path);
                // Names only (not a full message read):
                // a names-script failure still falls back
                // to a synthetic filename, as before.
                let filename = self
                    .attachment_names(message_id)
                    .ok()
                    .and_then(|names| names.into_iter().nth(index))
                    .unwrap_or_else(|| format!("attachment-{index}"));
                Ok(AttachmentData {
                    content_type: content_type_for(&filename),
                    filename,
                    bytes,
                })
            }
            Ok(_) => Err(MailError::NotFound("attachment")),
            Err(other) => Err(other),
        }
    }

    fn send(&self, to: &[String], subject: &str, body: &str) -> Result<SentMessage, MailError> {
        // D1-6b-1: the send form is best-effort (see
        // `send_script`); window validation on a real Mac
        // is the proof. `run_script` already gates on
        // Mail.app running (Q-D1-6b-07) and maps the
        // 120 s kill to `Timeout`. An empty script result
        // means Mail accepted the send but the id could
        // not be read back — native_id stays None
        // (Q-D1-6b-08), never fabricated.
        let script = send_script(to, subject, body);
        let out = Self::run_script(&script, "send")?;
        let native_id = out.trim().to_string();
        Ok(SentMessage {
            native_id: if native_id.is_empty() {
                None
            } else {
                Some(native_id)
            },
        })
    }

    fn delete(&self, message_id: &str) -> Result<(), MailError> {
        // D1-6b-3: inbox-only addressing, the find_meta
        // form. Mail ids are integers; a non-numeric id
        // can never match, and must not reach the script.
        // `run_script` already gates on Mail.app running
        // (Q-D1-6b-07) and maps the 120 s kill to
        // `Timeout`. The script's own sentinel maps a
        // lookup miss to `NotFound`; any other unexpected
        // output is an upstream failure, never a success.
        if message_id.parse::<i64>().is_err() {
            return Err(MailError::NotFound("message"));
        }
        let script = delete_script(message_id);
        let out = Self::run_script(&script, "delete")?;
        match out.trim() {
            "deleted" => Ok(()),
            "«BU2AGENT_MESSAGE_NOT_FOUND»" => Err(MailError::NotFound("message")),
            _ => Err(MailError::Upstream(
                "Mail delete returned an unexpected result".to_string(),
            )),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn applescript_dates_are_iso8601_utc() {
        // D1-6a fix F-2: both AppleScript dumps must emit
        // dates via `isoDate` (UTC, `Z` suffix) so
        // `iso8601_to_ms` parses them. The old locale
        // display string parsed to `date_ms` 0 on every
        // real row. The builders are plain string
        // construction, so this guard runs on every
        // platform even though `run_script` is macOS-only.
        for script in [inbox_dump_script(), find_meta_script("123")] {
            assert!(script.contains("on isoDate(d)"), "isoDate handler missing");
            assert!(script.contains("time to GMT"), "UTC conversion missing");
            assert!(
                script.contains("my isoDate(date received of m)"),
                "date must go through isoDate"
            );
            assert!(
                !script.contains("date received of m as string"),
                "locale display date must not come back"
            );
        }
    }

    #[test]
    fn send_script_builds_a_plain_text_send() {
        // D1-6b-1: the send form is best-effort (the
        // exact AppleScript is UNVERIFIED — window
        // validation on a real Mac is the proof). This
        // guard only locks the construction: a hidden
        // compose window, one `to recipient` per
        // address, the escaped subject/body, and an id
        // readback that tolerates an empty result. It
        // runs on every platform because the builder is
        // plain string construction.
        let script = send_script(
            &[
                "b@example.invalid".to_string(),
                "a@example.invalid".to_string(),
            ],
            "Hello \"quoted\"",
            "Line one\nLine two \\ backslash",
        );
        assert!(
            script.contains("make new outgoing message"),
            "must create an outgoing message"
        );
        assert!(
            script.contains("visible:false"),
            "must not open a compose window"
        );
        assert!(
            script.contains("make new to recipient"),
            "must add recipients"
        );
        assert!(
            script.contains("\"b@example.invalid\""),
            "recipients must be listed"
        );
        assert!(
            script.contains("\"a@example.invalid\""),
            "recipients must be listed"
        );
        assert!(script.contains("send msg"), "must send the message");
        assert!(
            script.contains("id of msg"),
            "must try to read the sent id back"
        );
        // Values are escaped into the literals, never
        // pasted raw: a quote or backslash in the input
        // must not break the AppleScript literal.
        assert!(
            script.contains("Hello \\\"quoted\\\""),
            "subject quote must be escaped"
        );
        assert!(
            script.contains("Line one\\nLine two \\\\ backslash"),
            "body newline/backslash must be escaped"
        );
        assert!(
            !script.contains("Hello \"quoted\""),
            "raw subject must not appear"
        );
    }

    #[test]
    fn applescript_escape_neutralizes_control_characters() {
        assert_eq!(applescript_escape("a\"b\\c"), "a\\\"b\\\\c");
        assert_eq!(applescript_escape("a\nb\rc\td"), "a\\nb\\rc\\td");
        assert_eq!(applescript_escape("a\u{1}b"), "a b");
    }

    #[test]
    fn subject_normalization_strips_reply_prefixes() {
        assert_eq!(normalize_subject("Re: Fwd: Hello"), "Hello");
        assert_eq!(normalize_subject("  RE:  Hello  "), "Hello");
        assert_eq!(normalize_subject("Hello"), "Hello");
        assert_eq!(normalize_subject("Re:Re: Hello"), "Hello");
    }

    #[test]
    fn thread_ids_are_stable_for_replies() {
        let a = thread_id_for(&normalize_subject("Mock Thread Alpha"));
        let b = thread_id_for(&normalize_subject("Re: Mock Thread Alpha"));
        assert_eq!(a, b);
        assert!(a.starts_with("thread-"));
    }

    #[test]
    fn dump_parsing_skips_malformed_lines() {
        let dump = "1\u{1f}Hello\u{1f}alice@x\u{1f}me@x\u{1f}2026-01-01\nbad line\n2\u{1f}Hi\u{1f}bob@x\u{1f}me@x,other@x\u{1f}2026-01-02";
        let (metas, snippets) = parse_dump(dump);
        assert_eq!(metas.len(), 2);
        assert_eq!(metas[1].recipients, vec!["me@x", "other@x"]);
        // 5-field lines carry no snippet.
        assert!(snippets.is_empty());
    }

    #[test]
    fn dump_parsing_reads_snippets() {
        let dump = "1\u{1f}Hello\u{1f}alice@x\u{1f}me@x\u{1f}2026-01-01\u{1f}Hello body\nbad line\n2\u{1f}Hi\u{1f}bob@x\u{1f}me@x\u{1f}2026-01-02\u{1f}Hi body";
        let (metas, snippets) = parse_dump(dump);
        assert_eq!(metas.len(), 2);
        assert_eq!(snippets.get("1").map(String::as_str), Some("Hello body"));
        assert_eq!(snippets.get("2").map(String::as_str), Some("Hi body"));
    }

    #[test]
    fn dump_parsing_accepts_macos_carriage_returns() {
        let dump = "1\u{1f}Hello\u{1f}alice@x\u{1f}me@x\u{1f}2026-01-01\r2\u{1f}Re: Hello\u{1f}bob@x\u{1f}me@x\u{1f}2026-01-02\r";
        let (metas, snippets) = parse_dump(dump);
        assert_eq!(metas.len(), 2);
        assert!(snippets.is_empty());
        assert_eq!(metas[1].subject, "Re: Hello");
    }

    #[test]
    fn group_threads_uses_snippet_map() {
        let metas = vec![
            RawMessageMeta {
                id: "1".to_string(),
                subject: "Hello".to_string(),
                sender: "alice@x".to_string(),
                recipients: vec!["me@x".to_string()],
                date: "2026-01-01".to_string(),
            },
            RawMessageMeta {
                id: "2".to_string(),
                subject: "Re: Hello".to_string(),
                sender: "bob@x".to_string(),
                recipients: vec!["me@x".to_string()],
                date: "2026-01-02".to_string(),
            },
        ];
        let snippets: HashMap<String, String> =
            [("1".to_string(), "x".repeat(100))].into_iter().collect();
        let threads = group_threads(&metas, &snippets);
        assert_eq!(threads.len(), 1);
        assert_eq!(threads[0].message_count, 2);
        // Snippet is the first message's snippet, cut to 80 chars.
        assert_eq!(threads[0].snippet.len(), 80);
        assert!(threads[0].snippet.chars().all(|c| c == 'x'));
    }

    #[test]
    fn mock_groups_replies_into_one_thread() {
        let source = MockMailSource;
        let threads = source.threads(50, 0).expect("threads");
        assert_eq!(threads.len(), 2);
        assert_eq!(threads[0].message_count, 2);
        assert_eq!(threads[0].message_ids, vec!["msg-seed-1", "msg-seed-2"]);
        assert_eq!(threads[1].message_ids, vec!["msg-seed-3"]);
        assert!(threads[0].snippet.starts_with("Hello Alpha"));
    }

    #[test]
    fn mock_pagination_and_404s() {
        let source = MockMailSource;
        assert_eq!(source.threads(1, 1).expect("page").len(), 1);
        assert!(source.threads(50, 10).expect("empty page").is_empty());
        assert!(matches!(source.thread("nope"), Err(MailError::NotFound("thread"))));
        assert!(matches!(source.message("nope"), Err(MailError::NotFound("message"))));
        assert!(matches!(source.attachment("msg-seed-1", 0), Err(MailError::NotFound("attachment"))));
        assert_eq!(clamp_limit(None), 50);
        assert_eq!(clamp_limit(Some(500)), 200);
    }

    #[test]
    fn unavailable_source_fails_everywhere() {
        let source = UnavailableMailSource;
        assert!(matches!(source.mailbox(), Err(MailError::Unavailable(_))));
        assert!(matches!(source.threads(50, 0), Err(MailError::Unavailable(_))));
    }

    #[test]
    fn candidate_ids_are_stable_address_hashes() {
        // B2-1: expected values computed independently
        // with python hashlib BEFORE writing this test
        // (sha256("apple@example.invalid")[:12] =
        // 75a6e12b16af; sha256("zebra@example.invalid")[:12]
        // = ac827694ad50) — never copied from code output.
        assert_eq!(candidate_id_for("apple@example.invalid"), "owner-75a6e12b16af");
        assert_eq!(candidate_id_for("zebra@example.invalid"), "owner-ac827694ad50");
        assert_eq!(
            candidate_id_for("apple@example.invalid"),
            candidate_id_for("apple@example.invalid"),
            "same address must give the same id"
        );
        assert!(
            candidate_id_for("apple@example.invalid").starts_with("owner-"),
            "id must carry the owner- prefix"
        );
    }

    #[test]
    fn owner_candidates_script_enumerates_accounts() {
        // B2-1: the enumeration form is best-effort.
        // W1 -1700 v2 (2026-12-10, probe v2 P1–P3):
        // fetching one `email address` ITEM at a time
        // (`item j of ...`, `repeat with addr in ...`,
        // `address of addr`) fails with -1700 on a real
        // Mac, but the WHOLE list coerces to text fine
        // — so the script coerces the whole list and
        // splits it on spaces (addresses never contain
        // a space), with the delimiters set to " "
        // explicitly right before the coercion. The
        // fixed form still needs window proof on a real
        // Mac. This guard only locks the construction:
        // iterate accounts, read each account's user
        // name + email addresses, one line per address
        // with the character-id-31 separator, 120 s
        // timeout, and no write verb anywhere.
        let script = owner_candidates_script();
        assert!(
            script.contains("repeat with a in accounts"),
            "must iterate accounts: {script}"
        );
        assert!(
            script.contains("email addresses of a"),
            "must read each account's addresses: {script}"
        );
        assert!(
            script.contains("user name of a"),
            "must read each account's user name: {script}"
        );
        assert!(
            script.contains("(email addresses of a) as string"),
            "must coerce the whole list, never fetch items one by one: {script}"
        );
        assert!(
            script.contains("text items of addrsText"),
            "must split the coerced list on spaces: {script}"
        );
        assert!(
            script.contains("set AppleScript's text item delimiters to \" \""),
            "must set the space delimiter explicitly before the coercion: {script}"
        );
        assert!(
            !script.contains("repeat with addr in email addresses"),
            "must never iterate address items: {script}"
        );
        assert!(
            !script.contains("(address of addr)"),
            "must never read the address property per item: {script}"
        );
        assert!(
            script.contains("character id 31"),
            "field separator missing: {script}"
        );
        assert!(
            script.contains("with timeout of 120 seconds"),
            "120 s timeout missing: {script}"
        );
        assert!(
            !script.to_lowercase().contains("delete"),
            "a read must never delete: {script}"
        );
        assert!(
            !script.to_lowercase().contains("make new"),
            "a read must never create: {script}"
        );
    }

    #[test]
    fn mailbox_scripts_resolve_the_account_by_address() {
        // B2-3: both scripts resolve the account inside
        // AppleScript by matching the address (the route
        // knows the address, never the account name);
        // the create uses the B2-0 probe's verified
        // top-level form, the list enumerates names with
        // the character-id-31 separator. W4-4 502
        // (2026-12-10, probe 2): a bare loop-variable
        // comparison `ad is equal to "..."` NEVER
        // matches — `repeat with ad in ...` binds a
        // reference, and only `(contents of ad)` compares
        // by value (P3 false, P4 true). The nested
        // forms are by analogy — UNVERIFIED, window
        // validation is the proof. Guards only lock the
        // construction; they run on every platform
        // because the builders are plain string
        // construction.
        let create = create_mailbox_script("a@example.invalid", "Test \"Folder\"", None);
        assert!(
            create.contains("make new mailbox at end of mailboxes of targetAccount"),
            "top-level create form missing: {create}"
        );
        assert!(
            create.contains("(email addresses of a) as string"),
            "must coerce the whole list, never fetch items one by one: {create}"
        );
        assert!(
            create.contains("if (contents of ad) is equal to \"a@example.invalid\""),
            "account must resolve by comparing the dereferenced split list text: {create}"
        );
        assert!(
            !create.contains("(address of addr)"),
            "must never read the address property per item: {create}"
        );
        assert!(
            !create.contains("repeat with addr in email addresses"),
            "must never iterate address items: {create}"
        );
        assert!(
            !create.contains("if ad is equal to"),
            "a bare loop-variable comparison never matches (probe 2: P3 false, P4 true): {create}"
        );
        assert!(
            create.contains("Test \\\"Folder\\\""),
            "name quote must be escaped: {create}"
        );
        assert!(
            !create.contains("Test \"Folder\""),
            "raw name must not appear: {create}"
        );
        let nested = create_mailbox_script("a@example.invalid", "Kid", Some("Parent"));
        assert!(
            nested.contains("mailboxes of mailbox \"Parent\" of targetAccount"),
            "nested create form missing: {nested}"
        );
        let list = list_mailbox_names_script("a@example.invalid", None);
        assert!(
            list.contains("name of every mailbox of targetAccount"),
            "top-level list form missing: {list}"
        );
        assert!(
            list.contains("(email addresses of a) as string"),
            "must coerce the whole list, never fetch items one by one: {list}"
        );
        assert!(
            list.contains("if (contents of ad) is equal to \"a@example.invalid\""),
            "account must resolve by comparing the dereferenced split list text: {list}"
        );
        assert!(
            !list.contains("(address of addr)"),
            "must never read the address property per item: {list}"
        );
        assert!(
            !list.contains("repeat with addr in email addresses"),
            "must never iterate address items: {list}"
        );
        assert!(
            !list.contains("if ad is equal to"),
            "a bare loop-variable comparison never matches (probe 2: P3 false, P4 true): {list}"
        );
        assert!(
            list.contains("character id 31"),
            "field separator missing: {list}"
        );
        assert!(
            !list.to_lowercase().contains("make new"),
            "a read must never create: {list}"
        );
        let nested_list = list_mailbox_names_script("a@example.invalid", Some("Parent"));
        assert!(
            nested_list.contains("name of every mailbox of mailbox \"Parent\" of targetAccount"),
            "nested list form missing: {nested_list}"
        );
    }

    #[test]
    fn mailbox_script_reads_first_address_from_list_text() {
        // W1 -1700 v2 (2026-12-10, probe v2 P1–P3):
        // fetching one `email address` ITEM at a time
        // fails with -1700 on a real Mac, but the WHOLE
        // list coerces to text fine — so the first
        // address is the first space-separated item of
        // the coerced list string, never
        // `(address of first item of addrs)`.
        let script = mailbox_script();
        assert!(
            script.contains("(email addresses of first account) as string"),
            "must coerce the whole list: {script}"
        );
        assert!(
            script.contains("first text item of addrsText"),
            "must take the first address from the split list text: {script}"
        );
        assert!(
            script.contains("set AppleScript's text item delimiters to \" \""),
            "must set the space delimiter explicitly before the coercion: {script}"
        );
        assert!(
            !script.contains("first item of addrs"),
            "must never fetch an address item: {script}"
        );
        assert!(
            !script.contains("address of"),
            "must never read the address property per item: {script}"
        );
        assert!(
            script.contains("character id 31"),
            "field separator missing: {script}"
        );
    }

    #[test]
    fn parse_mailbox_names_splits_on_separator() {
        assert_eq!(
            parse_mailbox_names("INBOX\u{1f}Drafts\u{1f}Test Folder\u{1f}"),
            vec!["INBOX", "Drafts", "Test Folder"]
        );
        assert_eq!(parse_mailbox_names(""), Vec::<String>::new());
        assert_eq!(parse_mailbox_names("Only\u{1f}"), vec!["Only"]);
    }

    #[test]
    fn owner_candidates_dump_parsing() {
        let dump = "zebra@example.invalid\u{1f}Multi\r\napple@example.invalid\u{1f}Multi\nbad line\n\u{1f}NoAddr\nempty@example.invalid\u{1f}\n";
        let parsed = parse_owner_candidates(dump);
        assert_eq!(parsed.len(), 3);
        assert_eq!(
            parsed[0],
            ("zebra@example.invalid".to_string(), Some("Multi".to_string()))
        );
        assert_eq!(
            parsed[1],
            ("apple@example.invalid".to_string(), Some("Multi".to_string()))
        );
        // Empty name parses to None, not an empty string.
        assert_eq!(
            parsed[2],
            ("empty@example.invalid".to_string(), None)
        );
    }

    #[test]
    fn mock_owner_candidates_returns_its_fixed_account() {
        // B2-1: the Mock source has one fixed account
        // (see `mailbox`): exactly one candidate, never
        // a fabricated second account.
        let source = MockMailSource;
        let candidates = source.owner_candidates().expect("candidates");
        assert_eq!(candidates.len(), 1);
        assert_eq!(candidates[0].address, "mock@example.invalid");
        assert_eq!(candidates[0].name.as_deref(), Some("Mock Mailbox"));
        assert!(!candidates[0].verified);
        assert_eq!(
            candidates[0].candidate_id,
            candidate_id_for("mock@example.invalid")
        );
    }

    #[test]
    fn unavailable_source_fails_owner_candidates() {
        let source = UnavailableMailSource;
        assert!(matches!(
            source.owner_candidates(),
            Err(MailError::Unavailable(_))
        ));
    }

    #[test]
    fn delete_script_builds_a_trash_only_delete() {
        // D1-6b-3: the delete form is best-effort (the
        // exact AppleScript is UNVERIFIED — window
        // validation on a real Mac is the proof, same as
        // the 6b-1 send script). The guard pins what the
        // form must and must not do: inbox lookup by id,
        // a plain `delete` (Trash semantics per Mail.app;
        // no purge wording anywhere), and the not-found
        // sentinel so a lookup miss maps to NotFound.
        let script = delete_script("12345");
        assert!(
            script.contains("first message of inbox whose id is 12345"),
            "inbox lookup by id missing: {script}"
        );
        assert!(script.contains("delete m"), "delete missing: {script}");
        assert!(
            script.contains("«BU2AGENT_MESSAGE_NOT_FOUND»"),
            "not-found sentinel missing: {script}"
        );
        assert!(
            !script.to_lowercase().contains("purge"),
            "purge must never appear: {script}"
        );
        assert!(
            !script.contains("empty trash"),
            "trash emptying must never appear: {script}"
        );
    }

    #[test]
    fn scripts_timeout_covers_gateway_cap() {
        // R4 W1 fix, Q-W1-01 (b): the gateway kills
        // osascript at SCRIPT_TIMEOUT_SECS (120 s); every
        // script's own `with timeout` must be at least
        // that long, or a slow call fails inside
        // AppleScript (-1712) instead of surfacing the
        // gateway's clean `Timeout(phase)` — and the
        // per-message skip (fetch_window) only applies to
        // `Timeout`, so a short inner timeout would let
        // one slow message kill the whole window again.
        // Same rule as the contacts module's
        // `dump_script_timeout_covers_gateway_cap`
        // (MCL-2 W3-1). The literal 120 here is
        // SCRIPT_TIMEOUT_SECS — the const itself is
        // macOS-only, so this platform-independent test
        // pins the number; change both together.
        // (The attachment-names / body / attachment-save
        // scripts are inline in the macOS-only methods,
        // not builders, so this test cannot reach them;
        // their 120 s literals are grep-verified.)
        let to = vec!["a@example.invalid".to_string()];
        for script in [
            inbox_dump_script(),
            find_meta_script("12345"),
            send_script(&to, "s", "b"),
            delete_script("12345"),
            owner_candidates_script(),
            create_mailbox_script("a@example.invalid", "n", None),
            list_mailbox_names_script("a@example.invalid", None),
            mailbox_script(),
        ] {
            assert!(
                script.contains("with timeout of 120 seconds"),
                "script timeout must cover the 120 s gateway cap: {script}"
            );
        }
    }
}
