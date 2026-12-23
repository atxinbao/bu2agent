// Invoke entities client: packaged app -> Tauri shell
// `entities_list` command (R4 W1 fix, Q-W1-04 (a)).
// Param names are snake_case to match the shell's
// rename_all; the invoke transport returns the Rust
// structs' snake_case fields, so the mapping lives
// here, not in the view.

import { invoke } from "@tauri-apps/api/core";
import type {
  EntitiesEnvelope,
  EntitiesGateway,
  EntitySummary,
  ListEntitiesParams,
} from "./entities_client";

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

export class InvokeEntitiesClient implements EntitiesGateway {
  async list(params?: ListEntitiesParams): Promise<EntitiesEnvelope> {
    const envelope = await invoke<ServerEntitiesEnvelope>("entities_list", {
      q: params?.q ?? null,
      limit: params?.limit ?? null,
      offset: params?.offset ?? null,
    });
    return {
      entities: envelope.entities.map(toEntitySummary),
      count: envelope.count,
      limit: envelope.limit,
      offset: envelope.offset,
    };
  }
}
