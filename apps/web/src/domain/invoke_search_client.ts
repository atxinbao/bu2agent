// Invoke search client: packaged app -> Tauri shell
// `search_query` command (R4 W1 fix, Q-W1-04 (a)).
// Param names are snake_case to match the shell's
// rename_all; the invoke transport returns the Rust
// structs' snake_case fields, so the mapping lives
// here, not in the view.

import { invoke } from "@tauri-apps/api/core";
import type {
  SearchEnvelope,
  SearchGateway,
  SearchParams,
  SearchResult,
} from "./search_client";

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

export class InvokeSearchClient implements SearchGateway {
  async search(params: SearchParams, _signal?: AbortSignal): Promise<SearchEnvelope> {
    const envelope = await invoke<ServerSearchEnvelope>("search_query", {
      q: params.q,
      limit: params.limit ?? null,
      offset: params.offset ?? null,
      source: params.source ?? null,
      from_ms: params.fromMs ?? null,
      to_ms: params.toMs ?? null,
    });
    return {
      query: envelope.query,
      results: envelope.results.map(toSearchResult),
      count: envelope.count,
      limit: envelope.limit,
      offset: envelope.offset,
    };
  }
}
