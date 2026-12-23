// Invoke commitments client: packaged app -> Tauri
// shell `commitments_list` / `commitments_confirm`
// commands (R4 W1 fix, Q-W1-04 (a)). Param names are
// snake_case to match the shell's rename_all; the
// invoke transport returns the Rust structs'
// snake_case fields, so the mapping lives here, not
// in the view.
//
// The Rust side reports a refused confirm as the marker
// string `commitments_error:<status>:<error_code>:<approval_id>`;
// the HTTP client throws CommitmentsError for the same
// case, so this mapping keeps both transports
// indistinguishable to views.

import { invoke } from "@tauri-apps/api/core";
import {
  CommitmentsError,
  type CommitmentEdge,
  type CommitmentsEnvelope,
  type CommitmentsGateway,
  type ConfirmResult,
  type ListCommitmentsParams,
} from "./commitments_client";

interface ServerCommitmentEdge {
  edge_id: string;
  edge_type: string;
  subject_kind: string;
  subject_id: string;
  subject_display: string;
  object_kind: string;
  object_id: string;
  object_display: string;
  due_ms: number | null;
  snippet: string | null;
  source_type: string;
  source_id: string;
  rule_id: string | null;
  created_at: number;
}

interface ServerCommitmentsEnvelope {
  edges: ServerCommitmentEdge[];
  count: number;
  limit: number;
  offset: number;
}

interface ServerConfirmResult {
  status: "pending" | "completed";
  approval_id: string | null;
  effect_id: string | null;
  edge_id: string;
  replayed: boolean;
}

function toCommitmentEdge(server: ServerCommitmentEdge): CommitmentEdge {
  return {
    edgeId: server.edge_id,
    edgeType: server.edge_type,
    subjectKind: server.subject_kind,
    subjectId: server.subject_id,
    subjectDisplay: server.subject_display,
    objectKind: server.object_kind,
    objectId: server.object_id,
    objectDisplay: server.object_display,
    dueMs: server.due_ms,
    snippet: server.snippet,
    sourceType: server.source_type,
    sourceId: server.source_id,
    ruleId: server.rule_id,
    createdAt: server.created_at,
  };
}

function commitmentsError(err: unknown): CommitmentsError | null {
  const message = typeof err === "string" ? err : err instanceof Error ? err.message : "";
  const prefix = "commitments_error:";
  if (!message.startsWith(prefix)) return null;
  const parts = message.slice(prefix.length).split(":");
  const status = Number(parts[0] ?? 0);
  const errorCode = parts[1] ? parts[1] : null;
  const approvalId = parts[2] ? parts[2] : null;
  return new CommitmentsError(status, errorCode, approvalId, message);
}

export class InvokeCommitmentsClient implements CommitmentsGateway {
  async list(params?: ListCommitmentsParams): Promise<CommitmentsEnvelope> {
    const envelope = await invoke<ServerCommitmentsEnvelope>("commitments_list", {
      status: params?.status ?? null,
      overdue: params?.overdue ?? null,
      limit: params?.limit ?? null,
      offset: params?.offset ?? null,
    });
    return {
      edges: envelope.edges.map(toCommitmentEdge),
      count: envelope.count,
      limit: envelope.limit,
      offset: envelope.offset,
    };
  }

  async confirm(edgeId: string): Promise<ConfirmResult> {
    try {
      const result = await invoke<ServerConfirmResult>("commitments_confirm", {
        edge_id: edgeId,
      });
      return {
        status: result.status,
        approvalId: result.approval_id ?? null,
        effectId: result.effect_id ?? null,
        edgeId: result.edge_id ?? edgeId,
        replayed: result.replayed ?? false,
      };
    } catch (err) {
      const parsed = commitmentsError(err);
      if (parsed !== null) {
        throw parsed;
      }
      throw err;
    }
  }
}
