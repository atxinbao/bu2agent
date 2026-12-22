// Next-meeting card (R4, Q-R4-02(a)): title /
// time / location / notes / owning calendar +
// related chunks by title keywords. There is no
// attendee data on CalendarEvent (R2 excluded it),
// so the card never pretends to show an attendee
// briefing. No upcoming event is an explicit
// empty state, not a fabricated meeting.

import { useEffect, useState} from "react";
import type { CalendarEvent, CalendarGateway} from "../domain/calendar_client";
import type { SearchGateway, SearchResult} from "../domain/search_client";

function formatTime(ms: number): string {
return new Date(ms).toLocaleString();
}

function titleKeywords(title: string): string {
// Related-chunk query: the title's own words. Drop
// one-character tokens (they match almost nothing
// useful in FTS) and cap the query length.
const words = title
.split(/[\s,，。；：、()（）\[\]"“”'‘’]+/)
.map((word) => word.trim())
.filter((word) => word.length >= 2);
return words.slice(0, 5).join(" ");
}

export interface MeetingCardProps {
calendar: CalendarGateway;
search: SearchGateway;
onNavigate: (target: "calendar") => void;
}

export function MeetingCard({ calendar, search, onNavigate}: MeetingCardProps) {
const [event, setEvent] = useState<CalendarEvent | null>(null);
const [related, setRelated] = useState<SearchResult[]>([]);
const [loading, setLoading] = useState(true);
const [error, setError] = useState<string | null>(null);

useEffect(() => {
let cancelled = false;
(async () => {
try {
const events = await calendar.listEvents();
const now = Date.now();
const upcoming = events
.filter((candidate) => candidate.startMs >= now)
.sort((a, b) => a.startMs - b.startMs)[0]?? null;
if (cancelled) {
return;
}
setEvent(upcoming);
if (upcoming!== null) {
const keywords = titleKeywords(upcoming.title);
if (keywords!== "") {
try {
const envelope = await search.search({ q: keywords, limit: 5});
if (!cancelled) {
setRelated(envelope.results);
}
} catch {
// Related chunks are a bonus; a failed
// lookup must not fail the card.
if (!cancelled) {
setRelated([]);
}
}
}
}
} catch (err) {
if (!cancelled) {
setError(err instanceof Error? err.message: String(err));
}
} finally {
if (!cancelled) {
setLoading(false);
}
}
})();
return () => {
cancelled = true;
};
}, [calendar, search]);

return (
<section className="home-card">
<h2>下一场会议</h2>
{loading && <p className="empty">加载中…</p>}
{error!== null &&!loading && <p className="error">{error}</p>}
{!loading && error === null && event === null && (
<p className="empty">未来 90 天内没有日程。</p>
)}
{!loading && error === null && event!== null && (
<div>
<div className="card-title">{event.title}</div>
<div>
{formatTime(event.startMs)} – {formatTime(event.endMs)}
{event.allDay? "（全天）": ""}
</div>
{event.location!== null && event.location!== "" && <div>地点：{event.location}</div>}
{event.calendarTitle!== null && <div>日历：{event.calendarTitle}</div>}
{event.notes!== null && event.notes!== "" && <div>备注：{event.notes}</div>}
{related.length > 0 && (
<div>
<h3>相关内容</h3>
<ul>
{related.map((hit) => (
<li key={`${hit.sourceType}-${hit.sourceId}`}>
{hit.title}（{hit.sourceType}）
</li>
))}
</ul>
</div>
)}
<button type="button" onClick={() => onNavigate("calendar")}>
打开日程
</button>
</div>
)}
</section>
);
}
