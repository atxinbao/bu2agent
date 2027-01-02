//! R2: deterministic promise rules over mail body text.
//!
//! No regex, no model, no new dependency: the rules are
//! plain substring checks over one sentence at a time
//! (sentences split on 。！？； and newlines). A rule
//! hit is a *candidate* promise — `status=candidate`
//! on the edge, confirmation lives in R4 (Q-R2-02
//! (a)). The rule set is versioned (`rule_version`):
//! a rule upgrade re-runs history through the
//! backfill, so old edges never stay on stale rules.
//!
//! Rule set v1 (5 rules; the ids are stable — a rule
//! text change bumps `rule_version`, never renames
//! the id):
//! - `promise-will-send`: "我会" + delivery verb +
//!   recipient/deliverable marker.
//! - `promise-dated-send`: "我" + time expression +
//!   delivery verb + marker ("我明天把文件传给你").
//! - `promise-deadline-send`: time expression + "前" +
//!   delivery verb + marker.
//! - `promise-guarantee`: "保证"/"我承诺"/"我保证" +
//!   delivery verb + marker.
//! - `promise-soon-send`: "我来"/"稍后"/"随后"/"马上"/
//!   "待会儿" + delivery verb + marker.
//!
//! Vetoes (any marker in the sentence kills the hit):
//! reported speech (他说/她说/据说/上次说…),
//! conditionals (如果/假如/要是/万一…), and
//! non-delivery actions (打电话/告诉你/联系你…).
//! "我会给你打电话" is not a promise to send
//! anything; "他说他会发" is someone else's promise
//! quoted, not the sender's.
//!
//! Due dates resolve on the UTC calendar (midnight
//! UTC boundaries) from the mail's own time
//! (`base_ms`, the payload `occurred_at`): "明天" is
//! base day + 1, "下周五" is next week's Friday,
//! "月底" is the last day of the base month. UTC —
//! not Asia/Shanghai — is the locked-down choice:
//! it is deterministic and testable without a
//! timezone database; a candidate edge being off by
//! a timezone day boundary is acceptable (R4
//! confirmation is the backstop, and the snippet
//! carries the original sentence).

/// Rule-set version stamped on every edge these
/// rules produce. Bump on any rule-text change.
pub const PROMISE_RULE_VERSION: &str = "2";

/// Stable rule ids, in first-match order.
pub const PROMISE_RULE_WILL_SEND: &str = "promise-will-send";
pub const PROMISE_RULE_DATED_SEND: &str = "promise-dated-send";
pub const PROMISE_RULE_DEADLINE_SEND: &str = "promise-deadline-send";
pub const PROMISE_RULE_GUARANTEE: &str = "promise-guarantee";
pub const PROMISE_RULE_SOON_SEND: &str = "promise-soon-send";

/// One rule hit: the rule that matched, the
/// extracted deadline (None when the sentence names
/// no time), and the matched sentence (the edge
/// `snippet` — original text, local DB only).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PromiseHit {
    pub rule_id: &'static str,
    pub due_ms: Option<i64>,
    pub snippet: String,
}

/// Delivery verbs: the action must be sending /
/// handing over something, not looking, thinking,
/// or calling.
const DELIVERY_VERBS: [&str; 10] = [
    "发", "给", "提供", "提交", "寄", "交", "传", "同步", "分享", "补",
];

/// Recipient / deliverable markers: someone to send
/// to, or a thing to send. "我会发你" has 你;
/// "我会提供数据" has 数据; "我会看一下" has
/// neither a delivery verb nor a marker.
const RECIPIENT_MARKERS: [&str; 34] = [
    "你", "您", "合同", "报价", "发票", "文件", "资料", "数据", "报告", "链接", "截图", "代码",
    "版本", "方案", "初稿", "清单", "材料", "文档", "邮件", "附件", "结果", "纪要", "排期", "计划",
    "结论", "答复", "反馈", "账单", "明细", "凭证", "PPT", "终稿", "大家", "群里",
];

/// Sentence vetoes: reported speech, conditionals,
/// requests, negations, already-done states, and non-delivery actions.
/// Avoid bare "请" so "请放心，我明天把合同发你" still matches.
const VETO_MARKERS: [&str; 52] = [
    "他说", "她说", "他们说", "她们说", "据说", "上次说", "上次讲", "之前说", "他说过", "她说过",
    "转述", "如果", "假如", "要是", "万一", "倘若", "假设", "打电话", "打个电话", "告诉你",
    "联系你", "已经", "请于", "请在", "请你", "请您", "请把", "请将", "请发", "请提供", "请提交",
    "麻烦你", "麻烦您", "麻烦把", "能否", "能不能", "可否", "请问", "不会", "没法", "无法", "不能",
    "暂不", "不用", "无需", "不需要", "已发", "已提交", "已提供", "已寄", "已传", "已同步",
];

/// Split text into `(sentence, is_question)` pairs.
fn split_sentences_tagged(body_text: &str) -> Vec<(String, bool)> {
    let mut out = Vec::new();
    let mut buf = String::new();
    for ch in body_text.chars() {
        if matches!(ch, '。' | '！' | '？' | '!' | '?' | '\n' | '；' | ';') {
            let trimmed = buf.trim();
            if !trimmed.is_empty() {
                out.push((trimmed.to_string(), ch == '？' || ch == '?'));
            }
            buf.clear();
        } else {
            buf.push(ch);
        }
    }
    let trimmed = buf.trim();
    if !trimmed.is_empty() {
        out.push((trimmed.to_string(), false));
    }
    out
}

/// Character-index helper: the haystack as chars,
/// so "within N chars" means N Chinese characters,
/// not N bytes.
fn chars_of(text: &str) -> Vec<char> {
    text.chars().collect()
}

/// True when `needle` occurs in `chars` at or after
/// `from_char` and starting within `window` chars.
fn contains_within(chars: &[char], needle: &str, from_char: usize, window: usize) -> Option<usize> {
    let needle: Vec<char> = needle.chars().collect();
    if needle.is_empty() || chars.len() < needle.len() {
        return None;
    }
    let last_start = chars.len() - needle.len();
    let mut i = from_char;
    while i <= last_start && i <= from_char + window {
        if chars[i..i + needle.len()] == needle[..] {
            return Some(i);
        }
        i += 1;
    }
    None
}

fn contains_any(chars: &[char], needles: &[&str]) -> bool {
    needles
        .iter()
        .any(|n| contains_within(chars, n, 0, chars.len()).is_some())
}

/// A delivery verb within `window` chars after
/// `from_char`, and a recipient/deliverable marker
/// anywhere in the sentence.
fn verb_and_marker(chars: &[char], from_char: usize, window: usize) -> bool {
    if !DELIVERY_VERBS
        .iter()
        .any(|v| contains_within(chars, v, from_char, window).is_some())
    {
        return false;
    }
    contains_any(chars, &RECIPIENT_MARKERS)
}

/// Weekday characters: 0 = Sunday.
fn weekday_of(c: char) -> Option<u32> {
    match c {
        '日' | '天' => Some(0),
        '一' => Some(1),
        '二' => Some(2),
        '三' => Some(3),
        '四' => Some(4),
        '五' => Some(5),
        '六' => Some(6),
        _ => None,
    }
}

/// What a time expression in a sentence means, as a
/// day offset / day picker relative to the base day.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum DueSpec {
    /// Base day + n.
    PlusDays(i64),
    /// This week's weekday (0 = Sunday); delta 0..6.
    ThisWeek(u32),
    /// Next week's weekday.
    NextWeek(u32),
    /// Next occurrence strictly after the base day.
    NextOccurrence(u32),
    /// Last day of the base month.
    MonthEnd,
    /// Day n of the base month if still ahead, else
    /// of the next month.
    MonthDay(u32),
    /// Day n of the next month (1st when n is 0).
    NextMonthDay(u32),
    /// Explicit (month, day): this year if >= base date, else next year.
    MonthAndDay(u32, u32),
}

fn chinese_day_count(c: char) -> Option<i64> {
    match c {
        '一' => Some(1),
        '两' | '二' => Some(2),
        '三' => Some(3),
        '四' => Some(4),
        '五' => Some(5),
        '六' => Some(6),
        '七' => Some(7),
        '八' => Some(8),
        '九' => Some(9),
        '十' => Some(10),
        _ => None,
    }
}

/// Match a time expression starting exactly at
/// `chars[i]`; returns (chars consumed, spec).
/// Longest match wins at each position ("下周五"
/// beats "下周").
fn time_expr_at(chars: &[char], i: usize) -> Option<(usize, DueSpec)> {
    let rest: String = chars[i..].iter().collect();
    if rest.starts_with("下月初") {
        return Some((3, DueSpec::NextMonthDay(1)));
    }
    if rest.starts_with("下个月") {
        let after: Vec<char> = chars[i + 3..].to_vec();
        let mut digits = String::new();
        for c in &after {
            if c.is_ascii_digit() {
                digits.push(*c);
            } else {
                break;
            }
        }
        if !digits.is_empty() && matches!(after.get(digits.len()), Some('号' | '日')) {
            let day: u32 = digits.parse().unwrap_or(0);
            return Some((3 + digits.len() + 1, DueSpec::NextMonthDay(day)));
        }
        return Some((3, DueSpec::NextMonthDay(0)));
    }
    if rest.starts_with("下周末") {
        return Some((3, DueSpec::NextWeek(0)));
    }
    if rest.starts_with("本周末") || rest.starts_with("这周末") {
        return Some((3, DueSpec::ThisWeek(0)));
    }
    if rest.starts_with("周末") {
        return Some((2, DueSpec::ThisWeek(0)));
    }
    if rest.starts_with("下星期") {
        if let Some(w) = chars.get(i + 3).and_then(|c| weekday_of(*c)) {
            return Some((4, DueSpec::NextWeek(w)));
        }
    }
    if rest.starts_with("本星期") || rest.starts_with("这星期") {
        if let Some(w) = chars.get(i + 3).and_then(|c| weekday_of(*c)) {
            return Some((4, DueSpec::ThisWeek(w)));
        }
    }
    if rest.starts_with("下周") {
        if let Some(w) = chars.get(i + 2).and_then(|c| weekday_of(*c)) {
            return Some((3, DueSpec::NextWeek(w)));
        }
        return Some((2, DueSpec::NextWeek(1)));
    }
    if rest.starts_with("本周") || rest.starts_with("这周") {
        if let Some(w) = chars.get(i + 2).and_then(|c| weekday_of(*c)) {
            return Some((3, DueSpec::ThisWeek(w)));
        }
        if chars.get(i + 2) == Some(&'内') {
            return Some((2, DueSpec::ThisWeek(0)));
        }
    }
    if rest.starts_with("大后天") {
        return Some((3, DueSpec::PlusDays(3)));
    }
    if rest.starts_with("今天下班") {
        return Some((4, DueSpec::PlusDays(0)));
    }
    if rest.starts_with("今晚") || rest.starts_with("下班") || rest.starts_with("今日") || rest.starts_with("今天") {
        return Some((2, DueSpec::PlusDays(0)));
    }
    if rest.starts_with("明早") || rest.starts_with("明晚") || rest.starts_with("明日") || rest.starts_with("明天") {
        return Some((2, DueSpec::PlusDays(1)));
    }
    if rest.starts_with("后天") {
        return Some((2, DueSpec::PlusDays(2)));
    }
    if rest.starts_with("月底") {
        return Some((2, DueSpec::MonthEnd));
    }
    if rest.starts_with("年底") {
        return Some((2, DueSpec::MonthAndDay(12, 31)));
    }
    if rest.starts_with("星期") || rest.starts_with("礼拜") {
        if let Some(w) = chars.get(i + 2).and_then(|c| weekday_of(*c)) {
            return Some((3, DueSpec::NextOccurrence(w)));
        }
    }
    if chars.get(i) == Some(&'周') {
        if let Some(w) = chars.get(i + 1).and_then(|c| weekday_of(*c)) {
            return Some((2, DueSpec::NextOccurrence(w)));
        }
    }
    // Explicit Chinese relative day count: only when followed by 内/之/后 (never 前).
    if let Some(n) = chars.get(i).and_then(|c| chinese_day_count(*c)) {
        if matches!(chars.get(i + 1), Some('天' | '日'))
            && matches!(chars.get(i + 2), Some('内' | '之' | '后'))
        {
            return Some((2, DueSpec::PlusDays(n)));
        }
    }
    if chars.get(i).map(|c| c.is_ascii_digit()).unwrap_or(false) {
        let mut digits = String::new();
        let mut j = i;
        while j < chars.len() && chars[j].is_ascii_digit() {
            digits.push(chars[j]);
            j += 1;
        }
        // Explicit `M月D号` / `M月D日`.
        if chars.get(j) == Some(&'月') {
            let month: u32 = digits.parse().unwrap_or(0);
            if (1..=12).contains(&month) {
                let mut d_digits = String::new();
                let mut k = j + 1;
                while k < chars.len() && chars[k].is_ascii_digit() {
                    d_digits.push(chars[k]);
                    k += 1;
                }
                if !d_digits.is_empty() && matches!(chars.get(k), Some('号' | '日')) {
                    let day: u32 = d_digits.parse().unwrap_or(0);
                    if (1..=31).contains(&day) {
                        return Some((k - i + 1, DueSpec::MonthAndDay(month, day)));
                    }
                }
            }
        }
        // Numeric relative day count `N天内` / `N天后` (never `N天前`).
        if matches!(chars.get(j), Some('天' | '日'))
            && matches!(chars.get(j + 1), Some('内' | '之' | '后'))
        {
            let days: i64 = digits.parse().unwrap_or(0);
            if (1..=90).contains(&days) {
                return Some((j - i + 1, DueSpec::PlusDays(days)));
            }
        }
        // `D号` or `D日前`/`D日内`/`D日之前`.
        let unit = chars.get(j);
        let is_day_unit = unit == Some(&'号')
            || (unit == Some(&'日') && matches!(chars.get(j + 1), Some('前' | '内' | '之')));
        if is_day_unit {
            let day: u32 = digits.parse().unwrap_or(0);
            if (1..=31).contains(&day) {
                return Some((j - i + 1, DueSpec::MonthDay(day)));
            }
        }
    }
    None
}

/// Leftmost time expression in the sentence.
fn first_time_expr(chars: &[char]) -> Option<DueSpec> {
    let mut i = 0;
    while i < chars.len() {
        if let Some((len, spec)) = time_expr_at(chars, i) {
            let _ = len;
            return Some(spec);
        }
        i += 1;
    }
    None
}

const MS_PER_DAY: i64 = 86_400_000;

/// Days-from-civil (Howard Hinnant's algorithm):
/// days since 1970-01-01 for a UTC calendar date.
fn days_from_civil(y: i64, m: u32, d: u32) -> i64 {
    let y = if m <= 2 { y - 1 } else { y };
    let era = if y >= 0 { y } else { y - 399 } / 400;
    let yoe = y - era * 400;
    let mp = (m + 9) % 12;
    let doy = (153 * mp + 2) / 5 + d - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy as i64;
    era * 146_097 + doe - 719_468
}

/// Civil-from-days: the UTC calendar date for days
/// since 1970-01-01. Returns (year, month, day).
fn civil_from_days(z: i64) -> (i64, u32, u32) {
    let z = z + 719_468;
    let era = if z >= 0 { z } else { z - 146_096 } / 146_097;
    let doe = z - era * 146_097;
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let y = yoe + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = (doy - (153 * mp + 2) / 5 + 1) as u32;
    let m = if mp < 10 { mp + 3 } else { mp - 9 } as u32;
    (if m <= 2 { y + 1 } else { y }, m, d)
}

fn days_in_month(y: i64, m: u32) -> u32 {
    match m {
        1 | 3 | 5 | 7 | 8 | 10 | 12 => 31,
        4 | 6 | 9 | 11 => 30,
        2 => {
            if (y % 4 == 0 && y % 100 != 0) || y % 400 == 0 {
                29
            } else {
                28
            }
        }
        _ => 30,
    }
}

/// Resolve a due spec to a UTC-midnight ms value.
/// 1970-01-01 was a Thursday (weekday 4).
fn due_ms_for(spec: DueSpec, base_ms: i64) -> i64 {
    let base_day = base_ms.div_euclid(MS_PER_DAY);
    let (year, month, day) = civil_from_days(base_day);
    let weekday = (base_day + 4).rem_euclid(7) as u32;
    let target_day = match spec {
        DueSpec::PlusDays(n) => base_day + n,
        DueSpec::ThisWeek(w) => base_day + (w as i64 - weekday as i64).rem_euclid(7),
        DueSpec::NextWeek(w) => {
            base_day + 7 + (w as i64 - weekday as i64).rem_euclid(7)
        }
        DueSpec::NextOccurrence(w) => {
            let delta = (w as i64 - weekday as i64).rem_euclid(7);
            base_day + if delta == 0 { 7 } else { delta }
        }
        DueSpec::MonthEnd => days_from_civil(year, month, days_in_month(year, month)),
        DueSpec::MonthDay(d) => {
            if d > day {
                days_from_civil(year, month, d)
            } else {
                let (ny, nm) = if month == 12 { (year + 1, 1) } else { (year, month + 1) };
                days_from_civil(ny, nm, d.min(days_in_month(ny, nm)))
            }
        }
        DueSpec::NextMonthDay(d) => {
            let (ny, nm) = if month == 12 { (year + 1, 1) } else { (year, month + 1) };
            let day = if d == 0 { 1 } else { d.min(days_in_month(ny, nm)) };
            days_from_civil(ny, nm, day)
        }
        DueSpec::MonthAndDay(m, d) => {
            let ty = if (m, d) >= (month, day) { year } else { year + 1 };
            days_from_civil(ty, m, d.min(days_in_month(ty, m)))
        }
    };
    target_day * MS_PER_DAY
}

/// The deadline named in a sentence, if any: the
/// leftmost time expression, resolved against
/// `base_ms` (the mail's own time).
pub fn resolve_due(sentence: &str, base_ms: i64) -> Option<i64> {
    let chars = chars_of(sentence);
    first_time_expr(&chars).map(|spec| due_ms_for(spec, base_ms))
}

/// Extract candidate promises from mail body text.
/// One hit per sentence at most (first matching
/// rule wins); `base_ms` is the mail's own time for
/// due-date resolution.
pub fn extract_promises(body_text: &str, base_ms: i64) -> Vec<PromiseHit> {
    let mut hits = Vec::new();
    for (sentence, is_question) in split_sentences_tagged(body_text) {
        if is_question
            || sentence.starts_with("麻烦")
            || sentence.starts_with("烦请")
            || sentence.starts_with("劳烦")
        {
            continue;
        }
        let chars = chars_of(&sentence);
        if contains_any(&chars, &VETO_MARKERS) {
            continue;
        }
        let due_ms = resolve_due(&sentence, base_ms);
        let rule = ["我会", "我们会", "我这边会"]
            .iter()
            .find_map(|m| {
                contains_within(&chars, m, 0, chars.len()).and_then(|at| {
                    if verb_and_marker(&chars, at + m.chars().count(), 16) {
                        Some(PROMISE_RULE_WILL_SEND)
                    } else {
                        None
                    }
                })
            });
        let rule = rule.or_else(|| {
            // Dated first-person form: 我[们/这边] + time
            // expression + delivery verb ("我们明天把方案发您").
            for (i, c) in chars.iter().enumerate() {
                if *c != '我' {
                    continue;
                }
                for j in (i + 1)..((i + 6).min(chars.len())) {
                    if let Some((len, _)) = time_expr_at(&chars, j) {
                        if verb_and_marker(&chars, j + len, 16) {
                            return Some(PROMISE_RULE_DATED_SEND);
                        }
                        break;
                    }
                }
            }
            None
        });
        let rule = rule.or_else(|| {
            // Deadline form: time expression, then
            // "前" or "内", then a delivery verb.
            let mut i = 0;
            while i < chars.len() {
                if let Some((len, _)) = time_expr_at(&chars, i) {
                    let end = i + len;
                    let bound = contains_within(&chars, "前", end, 12)
                        .or_else(|| contains_within(&chars, "内", end, 12));
                    if let Some(at) = bound {
                        if verb_and_marker(&chars, at + 1, 12) {
                            return Some(PROMISE_RULE_DEADLINE_SEND);
                        }
                    }
                    i = end;
                } else {
                    i += 1;
                }
            }
            None
        });
        let rule = rule.or_else(|| {
            ["我们承诺", "我们保证", "我承诺", "我保证", "保证"]
                .iter()
                .find_map(|m| {
                    contains_within(&chars, m, 0, chars.len()).and_then(|at| {
                        if verb_and_marker(&chars, at + m.chars().count(), 16) {
                            Some(PROMISE_RULE_GUARANTEE)
                        } else {
                            None
                        }
                    })
                })
        });
        let rule = rule.or_else(|| {
            ["我来", "我们来", "我先", "稍后", "随后", "马上", "待会儿", "晚点", "回头", "尽快"]
                .iter()
                .find_map(|m| {
                    contains_within(&chars, m, 0, chars.len()).and_then(|at| {
                        if verb_and_marker(&chars, at + m.chars().count(), 16) {
                            Some(PROMISE_RULE_SOON_SEND)
                        } else {
                            None
                        }
                    })
                })
        });
        if let Some(rule_id) = rule {
            hits.push(PromiseHit {
                rule_id,
                due_ms,
                snippet: sentence,
            });
        }
    }
    hits
}

#[cfg(test)]
mod tests {
    use super::*;

    /// 2026-12-14 10:00 UTC, a Monday. Expected due
    /// values below were computed independently with
    /// Python `datetime` (UTC) — never copied from
    /// this module's output.
    const BASE_MON: i64 = 1_797_242_400_000;

    #[test]
    fn will_send_hits_and_soon_send_hits() {
        let hits = extract_promises("我会把合同发给你", BASE_MON);
        assert_eq!(hits.len(), 1);
        assert_eq!(hits[0].rule_id, PROMISE_RULE_WILL_SEND);
        assert_eq!(hits[0].due_ms, None);
        let hits = extract_promises("马上把链接发你", BASE_MON);
        assert_eq!(hits.len(), 1);
        assert_eq!(hits[0].rule_id, PROMISE_RULE_SOON_SEND);
        let hits = extract_promises("我会提供数据", BASE_MON);
        assert_eq!(hits.len(), 1);
        assert_eq!(hits[0].rule_id, PROMISE_RULE_WILL_SEND);
    }

    #[test]
    fn deadline_and_guarantee_hit_with_due_dates() {
        // Monday 2026-12-14 -> Friday 2026-12-18.
        let hits = extract_promises("我会周五前把报价发你", BASE_MON);
        assert_eq!(hits.len(), 1);
        assert_eq!(hits[0].due_ms, Some(1_797_552_000_000));
        // Next Wednesday 2026-12-23.
        let hits = extract_promises("下周三前提交报告", BASE_MON);
        assert_eq!(hits.len(), 1);
        assert_eq!(hits[0].rule_id, PROMISE_RULE_DEADLINE_SEND);
        assert_eq!(hits[0].due_ms, Some(1_797_984_000_000));
        // Month end 2026-12-31. The sentence matches
        // both the deadline form and the guarantee form;
        // first-match order (deadline before guarantee)
        // claims it — the due date and snippet are the
        // same either way.
        let hits = extract_promises("保证月底前寄出发票", BASE_MON);
        assert_eq!(hits.len(), 1);
        assert_eq!(hits[0].rule_id, PROMISE_RULE_DEADLINE_SEND);
        assert_eq!(hits[0].due_ms, Some(1_798_675_200_000));
        // Guarantee without a deadline form.
        let hits = extract_promises("保证把发票寄给你", BASE_MON);
        assert_eq!(hits.len(), 1);
        assert_eq!(hits[0].rule_id, PROMISE_RULE_GUARANTEE);
        assert_eq!(hits[0].due_ms, None);
        // Tomorrow 2026-12-15, dated first-person form.
        let hits = extract_promises("我明天把文件传给你", BASE_MON);
        assert_eq!(hits.len(), 1);
        assert_eq!(hits[0].rule_id, PROMISE_RULE_DATED_SEND);
        assert_eq!(hits[0].due_ms, Some(1_797_292_800_000));
    }

    #[test]
    fn politeness_reported_speech_and_conditionals_miss() {
        // No deliverable: looking, not sending.
        assert!(extract_promises("我会看一下", BASE_MON).is_empty());
        // Reported speech: someone else's promise.
        assert!(extract_promises("他说他会发你合同", BASE_MON).is_empty());
        assert!(extract_promises("据说他会周五前发你", BASE_MON).is_empty());
        // Conditional: no commitment yet.
        assert!(extract_promises("如果周五前发你，我就放心了", BASE_MON).is_empty());
        assert!(extract_promises("要是能发你就好了", BASE_MON).is_empty());
        // A call is not a delivery.
        assert!(extract_promises("我会给你打电话", BASE_MON).is_empty());
        // Quoting an old promise, not making one.
        assert!(extract_promises("上次说好周五发你", BASE_MON).is_empty());
        // A task assignment, not a promise to send.
        assert!(extract_promises("请在周五前完成", BASE_MON).is_empty());
        // Already done is not a promise.
        assert!(extract_promises("我今天已经把文件传给你了", BASE_MON).is_empty());
        // Yesterday is past: no time expression matches.
        assert!(extract_promises("我昨天把文件传给你了", BASE_MON).is_empty());
    }

    #[test]
    fn due_date_math() {
        // Base Monday 2026-12-14.
        assert_eq!(resolve_due("下周一", BASE_MON), Some(1_797_811_200_000));
        assert_eq!(resolve_due("本周五", BASE_MON), Some(1_797_552_000_000));
        assert_eq!(resolve_due("周五", BASE_MON), Some(1_797_552_000_000));
        assert_eq!(resolve_due("后天", BASE_MON), Some(1_797_379_200_000));
        assert_eq!(resolve_due("15号", BASE_MON), Some(1_797_292_800_000));
        // 14th is today (not ahead) -> next month.
        assert_eq!(resolve_due("14号", BASE_MON), Some(1_799_884_800_000));
        // Bare 下周 = next Monday.
        assert_eq!(resolve_due("下周发你", BASE_MON), Some(1_797_811_200_000));
        assert_eq!(resolve_due("下个月3号", BASE_MON), Some(1_798_934_400_000));
        assert_eq!(resolve_due("没有时间的句子", BASE_MON), None);
    }

    #[test]
    fn civil_round_trip_matches_known_dates() {
        // 1970-01-01, 2026-12-14, 2024-02-29 (leap).
        assert_eq!(civil_from_days(0), (1970, 1, 1));
        assert_eq!(civil_from_days(20_801), (2026, 12, 14));
        assert_eq!(civil_from_days(19_782), (2024, 2, 29));
        assert_eq!(days_from_civil(2026, 12, 14), 20_801);
        assert_eq!(days_from_civil(2024, 2, 29), 19_782);
        assert_eq!(days_in_month(2024, 2), 29);
        assert_eq!(days_in_month(2026, 2), 28);
    }

    #[test]
    fn v2_colloquial_positives_and_vetoes() {
        // Positives: plural/colloquial subjects, new deliverables, new time forms.
        let hits = extract_promises("我们明天把会议纪要同步给大家", BASE_MON);
        assert_eq!(hits.len(), 1);
        assert_eq!(hits[0].rule_id, PROMISE_RULE_DATED_SEND);
        assert_eq!(hits[0].due_ms, Some(1_797_292_800_000)); // 2026-12-15

        let hits = extract_promises("下班前把排期发群里", BASE_MON);
        assert_eq!(hits.len(), 1);
        assert_eq!(hits[0].rule_id, PROMISE_RULE_DEADLINE_SEND);
        assert_eq!(hits[0].due_ms, Some(1_797_206_400_000)); // 2026-12-14

        let hits = extract_promises("三天内提供账单明细", BASE_MON);
        assert_eq!(hits.len(), 1);
        assert_eq!(hits[0].rule_id, PROMISE_RULE_DEADLINE_SEND);
        assert_eq!(hits[0].due_ms, Some(1_797_465_600_000)); // 2026-12-17

        let hits = extract_promises("本周内把终稿发你", BASE_MON);
        assert_eq!(hits.len(), 1);
        assert_eq!(hits[0].rule_id, PROMISE_RULE_DEADLINE_SEND);
        assert_eq!(hits[0].due_ms, Some(1_797_724_800_000)); // 2026-12-20 (Sunday)

        let hits = extract_promises("12月20日前提交方案", BASE_MON);
        assert_eq!(hits.len(), 1);
        assert_eq!(hits[0].rule_id, PROMISE_RULE_DEADLINE_SEND);
        assert_eq!(hits[0].due_ms, Some(1_797_724_800_000)); // 2026-12-20

        let hits = extract_promises("请放心，晚点把链接分享给你", BASE_MON);
        assert_eq!(hits.len(), 1);
        assert_eq!(hits[0].rule_id, PROMISE_RULE_SOON_SEND);

        // Negatives: requests, questions, past relative days, negations.
        assert!(extract_promises("请于周五前提交报告", BASE_MON).is_empty());
        assert!(extract_promises("麻烦明天前把合同发我", BASE_MON).is_empty());
        assert!(extract_promises("周五前能把报价发我吗？", BASE_MON).is_empty());
        assert!(extract_promises("我三天前把文件发给你了", BASE_MON).is_empty());
        assert!(extract_promises("暂时无法在周五前提供数据", BASE_MON).is_empty());
    }
}
