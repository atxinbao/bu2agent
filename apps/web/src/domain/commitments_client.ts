// Commitments client: browser/dev -> Mock Gateway
// commitments surface (R4; GET /api/commitments +
// POST /api/commitments/{edge_id}/confirm).
//
// Same shape as the other domain clients: the gateway
// returns snake_case; the domain shape is camelCase,
// so the mapping lives here, not in the view.
//
// The confirm flow is the R5 write-gate shape: the
// first confirm creates a pending approval (no Effect
// yet); after the user decides it in the Approvals
// view, a second confirm completes it and returns
// the Effect; a third confirm replays the same
// Effect. A rejected approval surfaces as a typed
// 409 (`approval_rejected`), a non-candidate edge
// as 409 (`edge_not_candidate`), an unknown edge
// as 404.
//
// NOTE (R4 W1 fix, transport): the shell now has
// Tauri `commitments_list` / `commitments_confirm`
// invoke commands (InvokeCommitmentsClient, backed by
// the Rust CommitmentsClient), so the packaged app
// uses the invoke transport and this HTTP client is
// only the browser-preview fallback.

export interface CommitmentEdge {
  edgeId: string;
  edgeType: string;
  subjectKind: string;
  subjectId: string;
  subjectDisplay: string;
  objectKind: string;
  objectId: string;
  objectDisplay: string;
  dueMs: number | null;
  snippet: string | null;
  sourceType: string;
  sourceId: string;
  ruleId: string | null;
  createdAt: number;
}

export interface CommitmentsEnvelope {
  edges: CommitmentEdge[];
  count: number;
  limit: number;
  offset: number;
}

export interface ListCommitmentsParams {
  status?: string;
  overdue?: number;
  limit?: number;
  offset?: number;
}

export type ConfirmStatus = "pending" | "completed";

export interface ConfirmResult {
  status: ConfirmStatus;
  approvalId: string | null;
  effectId: string | null;
  edgeId: string;
  replayed: boolean;
}

// Transport-neutral surface used by the views.
export interface CommitmentsGateway {
  list(params?: ListCommitmentsParams): Promise<CommitmentsEnvelope>;
  confirm(edgeId: string): Promise<ConfirmResult>;
}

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
  status: ConfirmStatus;
  approval_id: string | null;
  effect_id: string | null;
  edge_id: string;
  replayed: boolean;
}

// A gateway error that keeps the HTTP status and the
// backend's `error` code, so the view can tell
// "approval rejected" from "edge not candidate"
// from "edge gone" instead of showing one generic
// failure for all three.
export class CommitmentsError extends Error {
  readonly httpStatus: number;
  readonly errorCode: string | null;
  readonly approvalId: string | null;

  constructor(httpStatus: number, errorCode: string | null, approvalId: string | null, message: string) {
    super(message);
    this.name = "CommitmentsError";
    this.httpStatus = httpStatus;
    this.errorCode = errorCode;
    this.approvalId = approvalId;
  }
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

const ALLOWED_HOSTS = ["127.0.0.1", "localhost"];

function checkUrl(baseUrl: string): void {
  const stripped = baseUrl.replace(/^http:\/\//, "").replace(/\/$/, "");
  const host = stripped.split(":")[0];
  if (!baseUrl.startsWith("http://") || !ALLOWED_HOSTS.includes(host)) {
    throw new Error("commitments gateway URL must be a localhost Mock");
  }
}

export class CommitmentsClient implements CommitmentsGateway {
  private readonly baseUrl: string;

  constructor(baseUrl: string) {
    checkUrl(baseUrl);
    this.baseUrl = baseUrl.replace(/\/$/, "");
  }

  async list(params?: ListCommitmentsParams): Promise<CommitmentsEnvelope> {
    const query = new URLSearchParams();
    if (params?.status !== undefined) query.set("status", params.status);
    if (params?.overdue !== undefined) query.set("overdue", String(params.overdue));
    if (params?.limit !== undefined) query.set("limit", String(params.limit));
    if (params?.offset !== undefined) query.set("offset", String(params.offset));
    const suffix = query.toString();
    const response = await fetch(
      `${this.baseUrl}/api/commitments${suffix ? `?${suffix}` : ""}`,
    );
    if (!response.ok) {
      const text = await response.text();
      throw new Error(`commitments gateway GET /api/commitments failed: ${response.status} ${text}`);
    }
    const envelope = (await response.json()) as ServerCommitmentsEnvelope;
    return {
      edges: envelope.edges.map(toCommitmentEdge),
      count: envelope.count,
      limit: envelope.limit,
      offset: envelope.offset,
    };
  }

  async confirm(edgeId: string): Promise<ConfirmResult> {
    const response = await fetch(
      `${this.baseUrl}/api/commitments/${encodeURIComponent(edgeId)}/confirm`,
      { method: "POST" },
    );
    const body = (await response.json().catch(() => null)) as {
      status?: ConfirmStatus;
      approval_id?: string | null;
      effect_id?: string | null;
      edge_id?: string;
      replayed?: boolean;
      error?: string;
    } | null;
    if (!response.ok) {
      throw new CommitmentsError(
        response.status,
        body?.error ?? null,
        body?.approval_id ?? null,
        `commitments confirm failed: ${response.status} ${body?.error ?? "unknown error"}`,
      );
    }
    return {
      status: body?.status ?? "pending",
      approvalId: body?.approval_id ?? null,
      effectId: body?.effect_id ?? null,
      edgeId: body?.edge_id ?? edgeId,
      replayed: body?.replayed ?? false,
    };
  }
}
