// Entities client: browser/dev -> Mock Gateway
// entity surface (R4; GET /api/entities,
// routes_entities.rs). Thin client for the
// war-room stream — the entities list had no
// frontend client before R4.
//
// Same shape as the other domain clients: the
// gateway returns snake_case; the domain shape is
// camelCase, so the mapping lives here, not in
// the view. Read-only.
//
// NOTE (R4 W1 fix, transport): the shell now has a
// Tauri `entities_list` invoke command
// (InvokeEntitiesClient, backed by the Rust
// EntitiesClient), so the packaged app uses the invoke
// transport and this HTTP client is only the
// browser-preview fallback.

export interface EntityIdentifier {
  kind: string;
  valueNormalized: string;
  sourceType: string;
  sourceId: string;
}

export interface EntitySummary {
  entityId: string;
  displayName: string;
  organization: string | null;
  jobTitle: string | null;
  createdAt: number;
  updatedAt: number;
  deleted: boolean;
  identifiers: EntityIdentifier[];
  linkCount: number;
  validEdgeCount: number;
}

export interface EntitiesEnvelope {
  entities: EntitySummary[];
  count: number;
  limit: number;
  offset: number;
}

export interface ListEntitiesParams {
  q?: string;
  limit?: number;
  offset?: number;
}

// Transport-neutral surface used by the views.
export interface EntitiesGateway {
  list(params?: ListEntitiesParams): Promise<EntitiesEnvelope>;
}

interface ServerEntityIdentifier {
  kind: string;
  value_normalized: string;
  source_type: string;
  source_id: string;
}

interface ServerEntitySummary {
  entity_id: string;
  display_name: string;
  organization: string | null;
  job_title: string | null;
  created_at: number;
  updated_at: number;
  deleted: boolean;
  identifiers: ServerEntityIdentifier[];
  link_count: number;
  valid_edge_count: number;
}

interface ServerEntitiesEnvelope {
  entities: ServerEntitySummary[];
  count: number;
  limit: number;
  offset: number;
}

function toEntitySummary(server: ServerEntitySummary): EntitySummary {
  return {
    entityId: server.entity_id,
    displayName: server.display_name,
    organization: server.organization,
    jobTitle: server.job_title,
    createdAt: server.created_at,
    updatedAt: server.updated_at,
    deleted: server.deleted,
    identifiers: server.identifiers.map((id) => ({
      kind: id.kind,
      valueNormalized: id.value_normalized,
      sourceType: id.source_type,
      sourceId: id.source_id,
    })),
    linkCount: server.link_count,
    validEdgeCount: server.valid_edge_count,
  };
}

const ALLOWED_HOSTS = ["127.0.0.1", "localhost"];

function checkUrl(baseUrl: string): void {
  const stripped = baseUrl.replace(/^http:\/\//, "").replace(/\/$/, "");
  const host = stripped.split(":")[0];
  if (!baseUrl.startsWith("http://") || !ALLOWED_HOSTS.includes(host)) {
    throw new Error("entities gateway URL must be a localhost Mock");
  }
}

export class EntitiesClient implements EntitiesGateway {
  private readonly baseUrl: string;

  constructor(baseUrl: string) {
    checkUrl(baseUrl);
    this.baseUrl = baseUrl.replace(/\/$/, "");
  }

  async list(params?: ListEntitiesParams): Promise<EntitiesEnvelope> {
    const query = new URLSearchParams();
    if (params?.q !== undefined) query.set("q", params.q);
    if (params?.limit !== undefined) query.set("limit", String(params.limit));
    if (params?.offset !== undefined) query.set("offset", String(params.offset));
    const suffix = query.toString();
    const response = await fetch(
      `${this.baseUrl}/api/entities${suffix ? `?${suffix}` : ""}`,
    );
    if (!response.ok) {
      const text = await response.text();
      throw new Error(`entities gateway GET /api/entities failed: ${response.status} ${text}`);
    }
    const envelope = (await response.json()) as ServerEntitiesEnvelope;
    return {
      entities: envelope.entities.map(toEntitySummary),
      count: envelope.count,
      limit: envelope.limit,
      offset: envelope.offset,
    };
  }
}
