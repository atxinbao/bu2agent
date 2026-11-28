//! SSE decoder + OpenAI chunk parser for gateway streaming (ST-1).
//!
//! Byte-level WHATWG-style SSE decoding: CRLF/LF/CR line
//! splitting, field accumulation, blank-line dispatch, comment
//! lines ignored. A multi-byte UTF-8 character split across
//! `chunk()` boundaries is held as bytes until complete —
//! never decoded lossily, so no U+FFFD can appear from a
//! split character (an input that is itself invalid UTF-8
//! surfaces as `Decoded::MalformedUtf8`, counted malformed
//! by the parser, never silently replaced).
//!
//! The parser consumes decoded `data:` payloads and emits
//! `StreamEvent`s. Tool-call deltas are ignored in this
//! batch (ST-4 extends the parser); `stream_options`
//! is never sent (S-06, corrected by ST-0: usage arrives
//! on the final chunk without `include_usage`).
//!
//! Settlement (cancel / mid-stream failure) is ST-2's job
//! (S-03/S-04). This module only delivers events faithfully:
//! a `Finished` means the provider ended the stream, a
//! `StreamFailed` means it did not.

/// One event the streaming consumer sees.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum StreamEvent {
    TextDelta(String),
    ReasoningDelta(String),
    Finished {
        finish_reason: String,
        usage: Option<StreamUsage>,
    },
    StreamFailed {
        reason: String,
    },
}

/// Usage as reported on the final chunk (ST-0: prompt /
/// completion / reasoning token counts; the other usage
/// fields the provider sends are ignored).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StreamUsage {
    pub prompt_tokens: u64,
    pub completion_tokens: u64,
    /// None when the chunk carries no reasoning count
    /// (e.g. `thinking: disabled` — ST-0 P4).
    pub reasoning_tokens: Option<u64>,
}

/// What the decoder hands the parser: one complete `data:`
/// payload, or a line that could not be decoded as UTF-8.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Decoded {
    Data(String),
    MalformedUtf8,
}

/// Byte-level SSE decoder. Feed raw `chunk()` bytes; each
/// blank-line-terminated event yields its `data:` payloads.
#[derive(Default)]
pub struct SseDecoder {
    /// Bytes of the current, not-yet-terminated line.
    pending: Vec<u8>,
    /// `data:` payload lines accumulated for the current event.
    data_lines: Vec<String>,
    /// `data:` payload lines that were malformed UTF-8.
    malformed_lines: Vec<()>,
}

impl SseDecoder {
    pub fn new() -> Self {
        Self::default()
    }

    /// Feed bytes; returns the complete events decoded so far.
    /// A `data:` line that is not valid UTF-8 yields a
    /// `Decoded::MalformedUtf8` in place of its payload.
    pub fn feed(&mut self, bytes: &[u8]) -> Vec<Decoded> {
        self.pending.extend_from_slice(bytes);
        let mut out = Vec::new();
        for line in self.take_complete_lines() {
            self.handle_line(line, &mut out);
        }
        out
    }

    /// The body ended: flush the trailing unterminated line
    /// (if any) as a final line, then dispatch any pending
    /// event. Returns the remaining decoded events.
    pub fn finish(&mut self) -> Vec<Decoded> {
        let mut out = Vec::new();
        if !self.pending.is_empty() {
            let raw = std::mem::take(&mut self.pending);
            let line = strip_one_terminator(&raw);
            self.handle_line(decode_line(line), &mut out);
        }
        if !self.data_lines.is_empty() || !self.malformed_lines.is_empty() {
            out.push(self.dispatch());
        }
        out
    }

    fn dispatch(&mut self) -> Decoded {
        let lines = std::mem::take(&mut self.data_lines);
        let malformed = !self.malformed_lines.is_empty();
        self.malformed_lines.clear();
        if malformed {
            // A malformed `data:` line inside this event: the
            // payload is unusable, report it as malformed
            // rather than delivering a partial event.
            return Decoded::MalformedUtf8;
        }
        Decoded::Data(lines.join("\n"))
    }

    fn handle_line(&mut self, line: Result<String, ()>, out: &mut Vec<Decoded>) {
        let Ok(line) = line else {
            // A line that is not valid UTF-8: it cannot be a
            // field line, so it belongs to the current event's
            // data and poisons it (see `dispatch`).
            self.malformed_lines.push(());
            return;
        };
        if line.is_empty() {
            // Blank line dispatches the event.
            if !self.data_lines.is_empty() || !self.malformed_lines.is_empty() {
                out.push(self.dispatch());
            }
            // No `return`: an empty line can neither start
            // with ':' nor with "data:", so falling through
            // is a no-op (clippy: needless_return).
        }
        if line.starts_with(':') {
            // Comment line: ignored. No `return`: a ':'
            // line can never start with "data:", so falling
            // through is a no-op (clippy: needless_return).
        }
        if let Some(rest) = line.strip_prefix("data:") {
            // One leading space after `data:` is stripped.
            let payload = rest.strip_prefix(' ').unwrap_or(rest);
            self.data_lines.push(payload.to_string());
        }
        // `event:` / `id:` / `retry:` / unknown fields: ignored.
    }

    /// Split complete lines off the pending buffer. A CR at
    /// the very end of the buffer may be the first half of a
    /// CRLF split across feeds, so it stays pending until
    /// more bytes (or `finish()`) arrive.
    fn take_complete_lines(&mut self) -> Vec<Result<String, ()>> {
        let mut lines = Vec::new();
        while let Some(end) = find_line_end(&self.pending) {
            let (line_bytes, consumed) = match end {
                LineEnd::Lf(at) => (&self.pending[..at], at + 1),
                LineEnd::CrLf(at) => (&self.pending[..at], at + 2),
                LineEnd::Cr(at) => (&self.pending[..at], at + 1),
            };
            lines.push(decode_line(line_bytes));
            self.pending.drain(..consumed);
        }
        lines
    }
}

/// Strip a single trailing line terminator (LF, CRLF or CR)
/// from a trailing unterminated line at EOF.
fn strip_one_terminator(raw: &[u8]) -> &[u8] {
    if raw.ends_with(b"\r\n") {
        &raw[..raw.len() - 2]
    } else if raw.ends_with(b"\n") || raw.ends_with(b"\r") {
        &raw[..raw.len() - 1]
    } else {
        raw
    }
}

enum LineEnd {
    Lf(usize),
    CrLf(usize),
    Cr(usize),
}

/// First line terminator in `buf`, if it is complete. A CR
/// as the last byte is incomplete (it may be half a CRLF).
fn find_line_end(buf: &[u8]) -> Option<LineEnd> {
    let mut i = 0;
    while i < buf.len() {
        match buf[i] {
            b'\n' => return Some(LineEnd::Lf(i)),
            b'\r' => {
                if i + 1 < buf.len() {
                    if buf[i + 1] == b'\n' {
                        return Some(LineEnd::CrLf(i));
                    }
                    return Some(LineEnd::Cr(i));
                }
                // Trailing CR: wait for the next feed.
                return None;
            }
            _ => i += 1,
        }
    }
    None
}

fn decode_line(bytes: &[u8]) -> Result<String, ()> {
    String::from_utf8(bytes.to_vec()).map_err(|_| ())
}

/// Consecutive malformed `data:` lines before the whole
/// stream fails (S-11 rule (c), plan's suggested value).
/// The count is consecutive only: one good line resets it.
const MAX_CONSECUTIVE_MALFORMED: usize = 10;

/// Stateful OpenAI chunk parser. Feed decoded `data:`
/// payloads; the parser emits `StreamEvent`s and settles
/// the stream on `[DONE]`, on a non-empty `finish_reason`,
/// or on EOF via `finish()`.
#[derive(Default)]
pub struct StreamParser {
    malformed_consecutive: usize,
    malformed_total: usize,
    valid_chunks: usize,
    finish_reason: Option<String>,
    usage: Option<StreamUsage>,
    done: bool,
}

impl StreamParser {
    pub fn new() -> Self {
        Self::default()
    }

    /// Malformed lines seen so far (for logging / tests).
    pub fn malformed_total(&self) -> usize {
        self.malformed_total
    }

    /// Feed one decoded payload. Returns the events to
    /// forward (usually 0 or 1; a final chunk can yield a
    /// delta plus `Finished`). After a terminal event the
    /// parser ignores further input.
    pub fn feed(&mut self, decoded: Decoded) -> Vec<StreamEvent> {
        if self.done {
            return Vec::new();
        }
        match decoded {
            Decoded::MalformedUtf8 => self.note_malformed(),
            Decoded::Data(payload) => self.feed_data(payload),
        }
    }

    /// The HTTP body ended. Returns the terminal event, or
    /// `None` if the stream already finished.
    pub fn finish(&mut self) -> Option<StreamEvent> {
        if self.done {
            return None;
        }
        self.done = true;
        if let Some(reason) = self.finish_reason.take() {
            // finish_reason seen, then EOF without [DONE]:
            // still a normal finish (S-11 rule (b) inverse).
            return Some(StreamEvent::Finished {
                finish_reason: reason,
                usage: self.usage.take(),
            });
        }
        if self.valid_chunks == 0 {
            // S-11 rule (a): the connection dropped before
            // the first valid chunk.
            return Some(StreamEvent::StreamFailed {
                reason: "stream ended before the first chunk".to_string(),
            });
        }
        // S-11 rule (b): dropped with no finish_reason and
        // no [DONE].
        Some(StreamEvent::StreamFailed {
            reason: "stream ended without [DONE]".to_string(),
        })
    }

    fn note_malformed(&mut self) -> Vec<StreamEvent> {
        self.malformed_consecutive += 1;
        self.malformed_total += 1;
        if self.malformed_consecutive > MAX_CONSECUTIVE_MALFORMED {
            self.done = true;
            return vec![StreamEvent::StreamFailed {
                reason: "too many malformed lines".to_string(),
            }];
        }
        Vec::new()
    }

    fn feed_data(&mut self, payload: String) -> Vec<StreamEvent> {
        if payload == "[DONE]" {
            self.done = true;
            // [DONE] without any prior finish_reason is still
            // a normal end; "stop" is the fallback reason
            // (ST-0 always observed finish_reason on the final
            // chunk before [DONE]).
            return vec![StreamEvent::Finished {
                finish_reason: self
                    .finish_reason
                    .take()
                    .unwrap_or_else(|| "stop".to_string()),
                usage: self.usage.take(),
            }];
        }
        let parsed: serde_json::Value = match serde_json::from_str(&payload) {
            Ok(value) => value,
            Err(_) => return self.note_malformed(),
        };
        self.malformed_consecutive = 0;
        self.valid_chunks += 1;
        if parsed.get("error").is_some() {
            // A stream error object. The provider message is
            // never surfaced (no response bodies in reasons).
            self.done = true;
            return vec![StreamEvent::StreamFailed {
                reason: "provider error in stream".to_string(),
            }];
        }
        if let Some(usage) = parse_usage(&parsed) {
            self.usage = Some(usage);
        }
        let Some(choice) = parsed
            .get("choices")
            .and_then(|c| c.as_array())
            .and_then(|c| c.first())
        else {
            // No choices (e.g. a usage-only final chunk, not
            // observed in ST-0 but tolerated): nothing to emit.
            return Vec::new();
        };
        let delta = choice
            .get("delta")
            .cloned()
            .unwrap_or(serde_json::Value::Null);
        let mut events = Vec::new();
        if let Some(text) = delta_text(&delta, "reasoning_content") {
            events.push(StreamEvent::ReasoningDelta(text));
        }
        if let Some(text) = delta_text(&delta, "content") {
            events.push(StreamEvent::TextDelta(text));
        }
        // `tool_calls` deltas are ignored in this batch (ST-4).
        if let Some(reason) = choice
            .get("finish_reason")
            .and_then(|r| r.as_str())
            .filter(|r| !r.is_empty())
        {
            self.done = true;
            events.push(StreamEvent::Finished {
                finish_reason: reason.to_string(),
                usage: self.usage.take(),
            });
        }
        events
    }
}

/// A delta text field: a non-empty string only. `null` and
/// missing count as empty (ST-0: the first chunk carries
/// `content: null`); an empty string emits no event.
fn delta_text(delta: &serde_json::Value, field: &str) -> Option<String> {
    delta
        .get(field)
        .and_then(|v| v.as_str())
        .filter(|s| !s.is_empty())
        .map(|s| s.to_string())
}

/// Lenient usage parse: missing fields default to 0, a
/// missing reasoning count is None. A malformed usage
/// object is ignored, never a stream failure.
fn parse_usage(chunk: &serde_json::Value) -> Option<StreamUsage> {
    let usage = chunk.get("usage")?;
    if !usage.is_object() {
        return None;
    }
    Some(StreamUsage {
        prompt_tokens: usage
            .get("prompt_tokens")
            .and_then(|v| v.as_u64())
            .unwrap_or(0),
        completion_tokens: usage
            .get("completion_tokens")
            .and_then(|v| v.as_u64())
            .unwrap_or(0),
        reasoning_tokens: usage
            .get("completion_tokens_details")
            .and_then(|d| d.get("reasoning_tokens"))
            .and_then(|v| v.as_u64()),
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn data_events(decoder: &mut SseDecoder, bytes: &[u8]) -> Vec<String> {
        decoder
            .feed(bytes)
            .into_iter()
            .filter_map(|d| match d {
                Decoded::Data(payload) => Some(payload),
                Decoded::MalformedUtf8 => None,
            })
            .collect()
    }

    #[test]
    fn decoder_splits_lines_on_lf_crlf_and_cr() {
        let mut decoder = SseDecoder::new();
        let events = data_events(&mut decoder, b"data: a\n\ndata: b\r\n\r\ndata: c\r\r");
        assert_eq!(events, vec!["a".to_string(), "b".to_string()]);
        // The trailing CR is held (it may be half a CRLF);
        // finish() dispatches the pending event.
        assert_eq!(decoder.finish(), vec![Decoded::Data("c".to_string())]);
    }

    #[test]
    fn decoder_splits_a_line_across_feeds() {
        let mut decoder = SseDecoder::new();
        assert!(data_events(&mut decoder, b"data: hel").is_empty());
        assert_eq!(
            data_events(&mut decoder, b"lo\n\n"),
            vec!["hello".to_string()]
        );
    }

    #[test]
    fn decoder_holds_a_trailing_cr_for_the_next_feed() {
        // A CR as the last byte may be half a CRLF: the line
        // must not dispatch until the next feed decides.
        let mut decoder = SseDecoder::new();
        assert!(data_events(&mut decoder, b"data: x\r").is_empty());
        assert_eq!(
            data_events(&mut decoder, b"\n\ndata: y\r\n\r\n"),
            vec!["x".to_string(), "y".to_string()]
        );
        // And a lone CR (next byte is not LF) still ends the
        // line: two data: lines in one event join with "\n".
        let mut decoder = SseDecoder::new();
        assert!(data_events(&mut decoder, b"data: x\rdata: y\r").is_empty());
        assert_eq!(decoder.finish(), vec![Decoded::Data("x\ny".to_string())]);
    }

    #[test]
    fn decoder_splits_multibyte_utf8_at_every_byte() {
        // "aé€😀b": bytes 61 C3 A9 E2 82 AC F0 9F 98 80 62
        // (11 bytes; computed in Python, not from this code).
        // é is 2 bytes, € is 3, 😀 is 4. Splitting the payload
        // at every offset must reproduce the text exactly.
        let text = "aé€😀b";
        let payload = format!("data: {text}\n\n");
        let bytes = payload.as_bytes();
        assert_eq!(
            bytes.len(),
            6 + 11 + 2,
            "data: (6) + 11 text bytes + 2 newlines"
        );
        for split in 0..=bytes.len() {
            let mut decoder = SseDecoder::new();
            let mut events = data_events(&mut decoder, &bytes[..split]);
            events.extend(data_events(&mut decoder, &bytes[split..]));
            assert_eq!(events, vec![text.to_string()], "split at {split}");
            assert!(
                !events[0].contains('\u{FFFD}'),
                "split at {split} must not produce U+FFFD"
            );
        }
    }

    #[test]
    fn decoder_ignores_comments_and_other_fields() {
        let mut decoder = SseDecoder::new();
        let events = data_events(
            &mut decoder,
            b": a comment\nevent: message\nid: 7\nretry: 1000\ndata: x\n\n",
        );
        assert_eq!(events, vec!["x".to_string()]);
    }

    #[test]
    fn decoder_strips_one_leading_space_after_data() {
        let mut decoder = SseDecoder::new();
        assert_eq!(
            data_events(&mut decoder, b"data:  x\n\n"),
            vec![" x".to_string()]
        );
        assert_eq!(
            data_events(&mut decoder, b"data:x\n\n"),
            vec!["x".to_string()]
        );
    }

    #[test]
    fn decoder_flushes_trailing_line_without_newline() {
        let mut decoder = SseDecoder::new();
        assert!(data_events(&mut decoder, b"data: tail").is_empty());
        assert_eq!(decoder.finish(), vec![Decoded::Data("tail".to_string())]);
        // A terminated event is not flushed twice.
        let mut decoder = SseDecoder::new();
        assert_eq!(
            data_events(&mut decoder, b"data: tail\n\n"),
            vec!["tail".to_string()]
        );
        assert!(decoder.finish().is_empty());
    }

    #[test]
    fn decoder_joins_multiple_data_lines_with_newline() {
        let mut decoder = SseDecoder::new();
        assert_eq!(
            data_events(&mut decoder, b"data: a\ndata: b\n\n"),
            vec!["a\nb".to_string()]
        );
    }

    #[test]
    fn decoder_marks_invalid_utf8_as_malformed() {
        // Bytes that are invalid UTF-8 in themselves (not a
        // split character): never lossy-decoded, reported.
        let mut decoder = SseDecoder::new();
        assert_eq!(
            decoder.feed(b"data: \xff\xfe\n\n"),
            vec![Decoded::MalformedUtf8]
        );
    }

    fn chunk_json(body: &str) -> String {
        format!("data: {body}\n\n")
    }

    fn feed_json(parser: &mut StreamParser, body: &str) -> Vec<StreamEvent> {
        parser.feed(Decoded::Data(body.to_string()))
    }

    #[test]
    fn parser_emits_text_and_reasoning_deltas() {
        let mut parser = StreamParser::new();
        let events = feed_json(
            &mut parser,
            r#"{"choices":[{"delta":{"reasoning_content":"思","content":"你"},"finish_reason":null}]}"#,
        );
        assert_eq!(
            events,
            vec![
                StreamEvent::ReasoningDelta("思".to_string()),
                StreamEvent::TextDelta("你".to_string()),
            ]
        );
    }

    #[test]
    fn parser_treats_null_content_as_empty() {
        // ST-0 first chunk: content null, reasoning empty.
        let mut parser = StreamParser::new();
        let events = feed_json(
            &mut parser,
            r#"{"choices":[{"delta":{"role":"assistant","content":null,"reasoning_content":""},"finish_reason":null}]}"#,
        );
        assert!(events.is_empty());
        let events = feed_json(
            &mut parser,
            r#"{"choices":[{"delta":{"content":"hi"},"finish_reason":null}]}"#,
        );
        assert_eq!(events, vec![StreamEvent::TextDelta("hi".to_string())]);
    }

    #[test]
    fn parser_finishes_on_finish_reason_with_usage() {
        // Numbers are ST-0 P1's real usage (prompt 35 /
        // completion 87 / reasoning 62), written here as the
        // expectation, not copied from this code's output.
        let mut parser = StreamParser::new();
        let events = feed_json(
            &mut parser,
            r#"{"choices":[{"delta":{"content":""},"finish_reason":"stop"}],"usage":{"prompt_tokens":35,"completion_tokens":87,"completion_tokens_details":{"reasoning_tokens":62}}}"#,
        );
        assert_eq!(
            events,
            vec![StreamEvent::Finished {
                finish_reason: "stop".to_string(),
                usage: Some(StreamUsage {
                    prompt_tokens: 35,
                    completion_tokens: 87,
                    reasoning_tokens: Some(62),
                }),
            }]
        );
        assert!(parser.finish().is_none(), "already finished");
    }

    #[test]
    fn parser_finishes_on_done_without_finish_reason() {
        let mut parser = StreamParser::new();
        let events = parser.feed(Decoded::Data("[DONE]".to_string()));
        assert_eq!(
            events,
            vec![StreamEvent::Finished {
                finish_reason: "stop".to_string(),
                usage: None,
            }]
        );
    }

    #[test]
    fn parser_tolerates_usage_only_final_chunk() {
        let mut parser = StreamParser::new();
        let events = feed_json(
            &mut parser,
            r#"{"choices":[],"usage":{"prompt_tokens":10,"completion_tokens":8}}"#,
        );
        assert!(events.is_empty(), "usage-only chunk emits nothing");
        let events = parser.feed(Decoded::Data("[DONE]".to_string()));
        assert_eq!(
            events,
            vec![StreamEvent::Finished {
                finish_reason: "stop".to_string(),
                usage: Some(StreamUsage {
                    prompt_tokens: 10,
                    completion_tokens: 8,
                    reasoning_tokens: None,
                }),
            }]
        );
    }

    #[test]
    fn parser_ignores_tool_calls_delta() {
        let mut parser = StreamParser::new();
        let events = feed_json(
            &mut parser,
            r#"{"choices":[{"delta":{"tool_calls":[{"index":0,"id":"call_1","function":{"name":"get_weather","arguments":""}}]},"finish_reason":null}]}"#,
        );
        assert!(events.is_empty(), "tool_calls are ST-4, not this batch");
    }

    #[test]
    fn parser_skips_single_malformed_line_and_counts() {
        let mut parser = StreamParser::new();
        assert!(parser
            .feed(Decoded::Data("{not json".to_string()))
            .is_empty());
        assert_eq!(parser.malformed_total(), 1);
        let events = feed_json(
            &mut parser,
            r#"{"choices":[{"delta":{"content":"ok"},"finish_reason":null}]}"#,
        );
        assert_eq!(events, vec![StreamEvent::TextDelta("ok".to_string())]);
        assert_eq!(parser.malformed_total(), 1, "one good line keeps the total");
    }

    #[test]
    fn parser_fails_after_eleven_consecutive_malformed_lines() {
        let mut parser = StreamParser::new();
        for _ in 0..10 {
            assert!(parser.feed(Decoded::Data("{bad".to_string())).is_empty());
        }
        assert_eq!(parser.malformed_total(), 10);
        let events = parser.feed(Decoded::Data("{bad".to_string()));
        assert_eq!(
            events,
            vec![StreamEvent::StreamFailed {
                reason: "too many malformed lines".to_string(),
            }]
        );
        assert!(parser.finish().is_none(), "already finished");
    }

    #[test]
    fn parser_resets_malformed_count_on_a_good_line() {
        // Ten bad, one good, ten bad: no failure — the count
        // is consecutive only.
        let mut parser = StreamParser::new();
        for _ in 0..10 {
            assert!(parser.feed(Decoded::Data("{bad".to_string())).is_empty());
        }
        let events = feed_json(
            &mut parser,
            r#"{"choices":[{"delta":{"content":"ok"},"finish_reason":null}]}"#,
        );
        assert_eq!(events, vec![StreamEvent::TextDelta("ok".to_string())]);
        for _ in 0..10 {
            assert!(parser.feed(Decoded::Data("{bad".to_string())).is_empty());
        }
        assert_eq!(parser.malformed_total(), 20);
    }

    #[test]
    fn parser_fails_on_eof_before_first_chunk() {
        let mut parser = StreamParser::new();
        assert_eq!(
            parser.finish(),
            Some(StreamEvent::StreamFailed {
                reason: "stream ended before the first chunk".to_string(),
            })
        );
    }

    #[test]
    fn parser_fails_on_eof_without_done_or_finish_reason() {
        let mut parser = StreamParser::new();
        let events = feed_json(
            &mut parser,
            r#"{"choices":[{"delta":{"content":"half"},"finish_reason":null}]}"#,
        );
        assert_eq!(events, vec![StreamEvent::TextDelta("half".to_string())]);
        assert_eq!(
            parser.finish(),
            Some(StreamEvent::StreamFailed {
                reason: "stream ended without [DONE]".to_string(),
            })
        );
    }

    #[test]
    fn parser_errors_on_error_object() {
        let mut parser = StreamParser::new();
        let events = feed_json(
            &mut parser,
            r#"{"error":{"message":"boom","type":"server_error"}}"#,
        );
        assert_eq!(
            events,
            vec![StreamEvent::StreamFailed {
                reason: "provider error in stream".to_string(),
            }]
        );
    }

    #[test]
    fn decoder_and_parser_round_trip_st0_shape() {
        // A whole ST-0-shaped stream through decoder + parser:
        // role-only first chunk, reasoning, content, final
        // chunk with usage, [DONE].
        let mut decoder = SseDecoder::new();
        let mut parser = StreamParser::new();
        let mut events = Vec::new();
        let body = concat!(
            "data: {\"choices\":[{\"delta\":{\"role\":\"assistant\",\"content\":null,\"reasoning_content\":\"\"},\"finish_reason\":null}]}\n\n",
            "data: {\"choices\":[{\"delta\":{\"reasoning_content\":\"想\"},\"finish_reason\":null}]}\n\n",
            "data: {\"choices\":[{\"delta\":{\"content\":\"你\"},\"finish_reason\":null}]}\n\n",
            "data: {\"choices\":[{\"delta\":{\"content\":\"\"},\"finish_reason\":\"stop\"}],\"usage\":{\"prompt_tokens\":35,\"completion_tokens\":87,\"completion_tokens_details\":{\"reasoning_tokens\":62}}}\n\n",
            "data: [DONE]\n\n",
        );
        for decoded in decoder.feed(body.as_bytes()) {
            events.extend(parser.feed(decoded));
        }
        for decoded in decoder.finish() {
            events.extend(parser.feed(decoded));
        }
        assert_eq!(
            events,
            vec![
                StreamEvent::ReasoningDelta("想".to_string()),
                StreamEvent::TextDelta("你".to_string()),
                StreamEvent::Finished {
                    finish_reason: "stop".to_string(),
                    usage: Some(StreamUsage {
                        prompt_tokens: 35,
                        completion_tokens: 87,
                        reasoning_tokens: Some(62),
                    }),
                },
            ]
        );
        assert!(parser.finish().is_none());
    }

    #[test]
    fn chunk_json_helper_is_used() {
        // Keeps the helper above from being dead code in
        // case the round-trip test is refactored.
        assert_eq!(chunk_json("{}"), "data: {}\n\n");
    }
}
