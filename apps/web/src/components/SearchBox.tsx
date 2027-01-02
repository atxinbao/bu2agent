// Global search box (R4): debounced search over
// GET /api/search, with cancel + explicit empty
// state. A query with no hits shows "没有找到相关
// 结果" — it never invents results. The deep link
// (`mail://…`, `notes://…`, …) is a source-scoped
// evidence reference with no HTTP route behind it
// (R1), so results are shown, not navigated to.

import { useEffect, useRef, useState } from "react";
import type { SearchGateway, SearchResult } from "../domain/search_client";

function formatTime(ms: number): string {
  const date = new Date(ms);
  return date.toLocaleString();
}

export interface SearchBoxProps {
  search: SearchGateway;
  // An externally supplied query (e.g. from the
  // spotlight window). Each new nonce re-runs the
  // search with this query.
  initialQuery?: string;
  searchNonce?: number;
  autoFocus?: boolean;
  compact?: boolean;
}

export function SearchBox({ search, initialQuery, searchNonce, autoFocus, compact }: SearchBoxProps) {
  const [query, setQuery] = useState(initialQuery ?? "");
  const [results, setResults] = useState<SearchResult[]>([]);
  const [loading, setLoading] = useState(false);
  const [searched, setSearched] = useState(false);
  const [error, setError] = useState<string | null>(null);
  const abortRef = useRef<AbortController | null>(null);
  const timerRef = useRef<ReturnType<typeof setTimeout> | null>(null);

  // Run one search, cancelling whatever is in flight.
  async function runSearch(text: string, signal: AbortSignal) {
    setLoading(true);
    setError(null);
    try {
      const envelope = await search.search({ q: text, limit: 20 }, signal);
      setResults(envelope.results);
      setSearched(true);
    } catch (err) {
      if (err instanceof DOMException && err.name === "AbortError") {
        return;
      }
      setResults([]);
      setSearched(true);
      setError(err instanceof Error ? err.message : String(err));
    } finally {
      setLoading(false);
    }
  }

  // Debounced typing: 300 ms after the last keystroke.
  // A new keystroke cancels the pending timer and the
  // in-flight request.
  function onChange(text: string) {
    setQuery(text);
    abortRef.current?.abort();
    if (timerRef.current !== null) {
      clearTimeout(timerRef.current);
      timerRef.current = null;
    }
    if (text.trim() === "") {
      setResults([]);
      setSearched(false);
      setError(null);
      setLoading(false);
      return;
    }
    const controller = new AbortController();
    abortRef.current = controller;
    timerRef.current = setTimeout(() => {
      void runSearch(text.trim(), controller.signal);
    }, 300);
  }

  // Spotlight handoff: a new nonce means "run this
  // query now", with no debounce wait.
  useEffect(() => {
    if (searchNonce === undefined || initialQuery === undefined) {
      return;
    }
    const text = initialQuery.trim();
    setQuery(initialQuery);
    abortRef.current?.abort();
    if (timerRef.current !== null) {
      clearTimeout(timerRef.current);
      timerRef.current = null;
    }
    if (text === "") {
      setResults([]);
      setSearched(false);
      setError(null);
      setLoading(false);
      return;
    }
    const controller = new AbortController();
    abortRef.current = controller;
    void runSearch(text, controller.signal);
    // Only the nonce re-triggers this; the query text
    // itself is carried by the nonce.
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [searchNonce]);

  useEffect(() => {
    return () => {
      abortRef.current?.abort();
      if (timerRef.current !== null) {
        clearTimeout(timerRef.current);
      }
    };
  }, []);

  return (
    <div className="search-box">
      <input
        type="search"
        value={query}
        autoFocus={autoFocus}
        placeholder="全局搜索：邮件、笔记、联系人、日程…"
        aria-label="全局搜索"
        onChange={(event) => onChange(event.target.value)}
        onKeyDown={(event) => {
          if (event.key === "Enter") {
            event.preventDefault();
            abortRef.current?.abort();
            if (timerRef.current !== null) {
              clearTimeout(timerRef.current);
              timerRef.current = null;
            }
            const text = query.trim();
            if (text === "") {
              return;
            }
            const controller = new AbortController();
            abortRef.current = controller;
            void runSearch(text, controller.signal);
          }
        }}
      />
      {loading && <p className="empty">搜索中…</p>}
      {error !== null && !loading && <p className="error">{error}</p>}
      {!loading && error === null && searched && results.length === 0 && (
        <p className="empty">没有找到相关结果。</p>
      )}
      {!loading && error === null && results.length > 0 && (
        <ul className="search-results">
          {results.map((result, index) => (
            <li key={result.chunkId || `${result.sourceType}-${result.sourceId}-${index}`} className="search-result">
              <div className="search-result-title">{result.title}</div>
              {result.snippet !== "" && <div className="search-result-snippet">{result.snippet}</div>}
              <div className="search-result-meta">
                <span>{result.sourceType}</span>
                <span>{formatTime(result.occurredAt)}</span>
                <span>分数 {result.score.toFixed(3)}</span>
                {!compact && <span>{result.deepLink}</span>}
              </div>
            </li>
          ))}
        </ul>
      )}
    </div>
  );
}
