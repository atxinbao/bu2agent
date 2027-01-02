// Search client: browser/dev -> Mock Gateway search surface
// (R4; GET /api/search, routes_search.rs).
//
// Same shape as the other domain clients: the gateway
// returns snake_case; the domain shape is camelCase, so
// the mapping lives here, not in the view. Read-only,
// no new HTTP route.
//
// NOTE (R4 W1 fix, transport): the shell now has a
// Tauri `search_query` invoke command
// (InvokeSearchClient, backed by the Rust
// SearchClient), so the packaged app uses the invoke
// transport and this HTTP client is only the
// browser-preview fallback (the shell's CSP is null,
// so the packaged webview could fetch the localhost
// gateway directly — that is what window round r1
// did, against a hardcoded 3001, while the attached
// gateway was on 3106).

export interface SearchResult {
  chunkId: string;
  sourceType: string;
  sourceId: string;
  nativeId: string;
  title: string;
  snippet: string;
  score: number;
  deepLink: string;
  occurredAt: number;
}

export interface SearchEnvelope {
  query: string;
  results: SearchResult[];
  count: number;
  limit: number;
  offset: number;
}

export interface SearchParams {
  q: string;
  limit?: number;
  offset?: number;
  source?: string;
  fromMs?: number;
  toMs?: number;
}

// Transport-neutral surface used by the views. The
// HTTP client below implements it; an invoke client
// can be added later without touching the views.
export interface SearchGateway {
  search(params: SearchParams, signal?: AbortSignal): Promise<SearchEnvelope>;
}

interface ServerSearchResult {
  chunk_id?: string;
  source_type: string;
  source_id: string;
  native_id: string;
  title: string;
  snippet: string;
  score: number;
  deep_link: string;
  occurred_at: number;
}

interface ServerSearchEnvelope {
  query: string;
  results: ServerSearchResult[];
  count: number;
  limit: number;
  offset: number;
}

function toSearchResult(server: ServerSearchResult): SearchResult {
  return {
    chunkId: server.chunk_id ?? "",
    sourceType: server.source_type,
    sourceId: server.source_id,
    nativeId: server.native_id,
    title: server.title,
    snippet: server.snippet,
    score: server.score,
    deepLink: server.deep_link,
    occurredAt: server.occurred_at,
  };
}

const ALLOWED_HOSTS = ["127.0.0.1", "localhost"];

function checkUrl(baseUrl: string): void {
  const stripped = baseUrl.replace(/^http:\/\//, "").replace(/\/$/, "");
  const host = stripped.split(":")[0];
  if (!baseUrl.startsWith("http://") || !ALLOWED_HOSTS.includes(host)) {
    throw new Error("search gateway URL must be a localhost Mock");
  }
}

export class SearchClient implements SearchGateway {
  private readonly baseUrl: string;

  constructor(baseUrl: string) {
    checkUrl(baseUrl);
    this.baseUrl = baseUrl.replace(/\/$/, "");
  }

  async search(params: SearchParams, signal?: AbortSignal): Promise<SearchEnvelope> {
    const query = new URLSearchParams({ q: params.q });
    if (params.limit !== undefined) query.set("limit", String(params.limit));
    if (params.offset !== undefined) query.set("offset", String(params.offset));
    if (params.source !== undefined) query.set("source", params.source);
    if (params.fromMs !== undefined) query.set("from_ms", String(params.fromMs));
    if (params.toMs !== undefined) query.set("to_ms", String(params.toMs));
    const response = await fetch(`${this.baseUrl}/api/search?${query.toString()}`, {
      signal,
    });
    if (!response.ok) {
      const text = await response.text();
      throw new Error(`search gateway GET /api/search failed: ${response.status} ${text}`);
    }
    const envelope = (await response.json()) as ServerSearchEnvelope;
    return {
      query: envelope.query,
      results: envelope.results.map(toSearchResult),
      count: envelope.count,
      limit: envelope.limit,
      offset: envelope.offset,
    };
  }
}
