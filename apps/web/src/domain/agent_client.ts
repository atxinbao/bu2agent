// Agent invocation client for the TS Domain Store (Phase 3).
//
// Same loop as the Rust agent client, in the same order:
// 1. Client-side registry gate: unknown tools are rejected
//    before any request; approval tools are not executed
//    without a decided approval record.
// 2. POST /approval/request opens a pending record for
//    approval tools (non-approval tools need no record).
//    Round 2: file tools present the exact operation in the
//    request, so the server binds the record to it.
// 3. POST /approval/decide records the user's decision.
// 4. POST /agent/tool/call executes, and the server re-checks
//    its own record: no record, pending, or rejected records
//    are refused server-side, even if the client claimed
//    approval. The client gate is defense in depth; the
//    server gate is the enforcement point.
//
// `echo` is a Mock-only demo tool (no approval), not a real
// tool; the registry tools are fs.list / fs.read / code.search
// (no approval) and fs.write / fs.delete / reminders.set_completed
// (approval). The reminders entry was missing until the P1
// window validation caught it (U2: `unknown tool` before any
// request); the gateway and desktop registries already had it.

export type ToolDecision = "ask" | "approve" | "reject";

export interface ToolResult {
  tool: string;
  result: unknown;
}

export class ApprovalPendingError extends Error {
  readonly toolCallId: string;

  constructor(toolCallId: string) {
    super(`approval required: tool_call_id=${toolCallId}`);
    this.toolCallId = toolCallId;
  }
}

export interface ApprovalRequestResponse {
  tool_call_id: string | null;
  requires_approval: boolean;
  status: string;
}

// A 403 from the server approval gate. Deliberately neutral:
// a direct call carries no decision context, so it must not
// claim a user rejection. `runTool` rewords it by the
// decision it made (approved -> mismatch, rejected -> rejected).
export class ApprovalGateError extends Error {
  constructor() {
    super("tool call refused by the server approval gate");
  }
}

interface ToolCallResponse {
  tool: string;
  result: unknown;
}

function encodeBase64(text: string): string {
  const data = new TextEncoder().encode(text);
  let binary = "";
  for (const byte of data) {
    binary += String.fromCharCode(byte);
  }
  return btoa(binary);
}

function requiresApproval(tool: string): boolean | undefined {
  switch (tool) {
    case "fs.list":
    case "fs.read":
    case "echo":
    case "code.search":
    case "git.read":
    case "worker.wait":
    // MCL-1: the iMessage threads list is a read, no
    // approval (mirrors the gateway's Some(false)).
    // (email.threads / email.message are missing here
    // too — a pre-existing gap, out of scope.)
    case "imessage.threads":
    // MCL-2: the contacts search is a read, no
    // approval (mirrors the gateway's Some(false)).
    case "contacts.search":
    // MCL-3: the location current read is a read, no
    // approval (mirrors the gateway's Some(false)).
    case "location.current":
      return false;
    case "fs.write":
    case "fs.delete":
    case "mail.send":
    case "imessage.send":
    case "mail.delete":
    case "mail-owner.challenge-create":
    case "mail-owner.challenge-verify":
    // B2-3: the mailbox create tool is approval-gated
    // like mail.send (digest-bound write, Q-B2-14/21;
    // mirrors the gateway's Some(true)).
    case "mailbox.create":
    case "calendar.create":
    case "notes.create":
    case "notes.append":
    case "notes.delete":
    // MCL-5: the contacts write tools are
    // approval-gated like mail.send (digest-bound
    // writes, Q-MCL-22; mirrors the gateway's
    // Some(true)).
    case "contacts.create":
    case "contacts.update":
    case "contacts.delete":
    case "reminders.set_completed":
    case "worker.run":
      return true;
    default:
      return undefined;
  }
}

// Transport-neutral surface used by the Agent view. The HTTP
// client below and the invoke client both implement it, so the
// view never knows which transport it runs on.
export interface AgentGateway {
  requestApproval(tool: string, args?: Record<string, string>): Promise<ApprovalRequestResponse>;
  decideApproval(toolCallId: string, decision: ToolDecision): Promise<void>;
  callTool(tool: string, args: Record<string, string>, toolCallId?: string): Promise<ToolResult>;
  runTool(tool: string, args: Record<string, string>, decision: ToolDecision): Promise<ToolResult>;
}

// The Agent view needs to know whether a tool needs approval
// before it runs, so it can show the confirm step first. This
// mirrors the client registry gate, without exposing it.
export function toolRequiresApproval(tool: string): boolean | undefined {
  return requiresApproval(tool);
}

export class AgentClient implements AgentGateway {
  private readonly baseUrl: string;

  constructor(baseUrl: string) {
    this.baseUrl = baseUrl.replace(/\/$/, "");
  }

  private async post<T>(path: string, body: unknown): Promise<T> {
    const response = await fetch(`${this.baseUrl}${path}`, {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify(body),
    });
    if (response.status === 403) {
      throw new ApprovalGateError();
    }
    if (!response.ok) {
      throw new Error(`mock gateway returned HTTP ${response.status}`);
    }
    return (await response.json()) as T;
  }

  async requestApproval(
    tool: string,
    args?: Record<string, string>,
  ): Promise<ApprovalRequestResponse> {
    const requires = requiresApproval(tool);
    if (requires === undefined) {
      throw new Error("unknown tool");
    }
    // Round 2: file tools present the exact operation, so the
    // server binds the record to it. Agent writes are always
    // overwrite (the tool call has no append mode).
    const body: Record<string, unknown> = { tool };
    if (tool === "fs.write") {
      if (args?.path === undefined || args?.text === undefined) {
        throw new Error("fs.write approval requires path and text");
      }
      body.path = args.path;
      body.content_base64 = encodeBase64(args.text);
      body.append = false;
    } else if (tool === "fs.delete") {
      if (args?.path === undefined) {
        throw new Error("fs.delete approval requires path");
      }
      body.path = args.path;
    } else if (tool === "mail.send") {
      // D1-6b-1: a mail send approval binds the exact
      // message (Q-D1-6b-22). `to` arrives as a JSON
      // array string (the invoke transport only carries
      // string args); the server recomputes the digest
      // from the decoded list, never from a client hash.
      if (args?.to === undefined || args?.subject === undefined || args?.body === undefined) {
        throw new Error("mail.send approval requires to, subject and body");
      }
      body.to = JSON.parse(args.to) as string[];
      body.subject = args.subject;
      body.body = args.body;
    } else if (tool === "imessage.send") {
      // MCL-4 revisit: an iMessage send approval binds
      // the thread id + body (Q-MCL-22). The server
      // recomputes the digest from them, never from a
      // client hash. Both fields must be present and
      // non-empty (the gateway's two 400s).
      if (args?.thread_id === undefined || args?.body === undefined) {
        throw new Error("imessage.send approval requires thread_id and body");
      }
      if (args.thread_id === "" || args.body === "") {
        throw new Error("imessage.send approval requires non-empty thread_id and body");
      }
      body.thread_id = args.thread_id;
      body.body = args.body;
    } else if (tool === "calendar.create") {
      // D1-6b-2: a calendar create approval binds the
      // exact event (Q-D1-6b-22). start/end/all-day
      // arrive as strings (the invoke transport only
      // carries string args); the server recomputes the
      // digest from the decoded values, never from a
      // client hash.
      if (
        args?.calendar_id === undefined ||
        args?.title === undefined ||
        args?.start_ms === undefined ||
        args?.end_ms === undefined ||
        args?.all_day === undefined
      ) {
        throw new Error(
          "calendar.create approval requires calendar_id, title, start_ms, end_ms and all_day",
        );
      }
      body.calendar_id = args.calendar_id;
      body.title = args.title;
      body.start_ms = Number(args.start_ms);
      body.end_ms = Number(args.end_ms);
      body.all_day = args.all_day === "true";
      if (args.location !== undefined) body.location = args.location;
      if (args.notes !== undefined) body.notes = args.notes;
    } else if (tool === "mail.delete") {
      // D1-6b-3: a mail delete approval binds the native
      // id (Q-D1-6b-22). The server recomputes the digest
      // from it, never from a client hash.
      if (args?.native_id === undefined) {
        throw new Error("mail.delete approval requires native_id");
      }
      body.native_id = args.native_id;
    } else if (tool === "notes.create") {
      // D1-6b-4: a note create approval binds the exact
      // note (Q-D1-6b-22): folder, name and body. The
      // server recomputes the digest from these fields,
      // never from a client hash.
      if (args?.folder === undefined || args?.name === undefined || args?.body === undefined) {
        throw new Error("notes.create approval requires folder, name and body");
      }
      body.folder = args.folder;
      body.name = args.name;
      body.body = args.body;
    } else if (tool === "notes.append") {
      // D1-6b-4: a note append approval binds the note
      // id, the base body hash (the version the approver
      // saw), and the appended text (Q-D1-6b-22). The
      // server recomputes the digest from these fields,
      // never from a client hash.
      if (
        args?.note_id === undefined ||
        args?.base_body_hash === undefined ||
        args?.body === undefined
      ) {
        throw new Error("notes.append approval requires note_id, base_body_hash and body");
      }
      body.note_id = args.note_id;
      body.base_body_hash = args.base_body_hash;
      body.body = args.body;
    } else if (tool === "notes.delete") {
      // D1-6b-4: a note delete approval binds the note
      // id (Q-D1-6b-22). The server recomputes the digest
      // from it, never from a client hash.
      if (args?.note_id === undefined) {
        throw new Error("notes.delete approval requires note_id");
      }
      body.note_id = args.note_id;
    } else if (tool === "contacts.create") {
      // MCL-5: a contacts create approval binds the
      // exact content (Q-MCL-22). `phones` / `emails`
      // arrive as JSON array strings (the mail.send `to`
      // shape); the server recomputes the digest from
      // the decoded lists, never from a client hash.
      if (
        args?.display_name === undefined ||
        args?.phones === undefined ||
        args?.emails === undefined
      ) {
        throw new Error("contacts.create approval requires display_name, phones and emails");
      }
      body.display_name = args.display_name;
      body.organization = args.organization ?? "";
      body.job_title = args.job_title ?? "";
      body.phones = JSON.parse(args.phones) as string[];
      body.emails = JSON.parse(args.emails) as string[];
    } else if (tool === "contacts.update") {
      // MCL-5: a contacts update approval binds the
      // contact id and the exact new content (Q-MCL-22).
      // The base hash is NOT part of the digest (a retry
      // with a fresh base and the same content still
      // matches); the server recomputes the digest from
      // these fields, never from a client hash.
      if (
        args?.contact_id === undefined ||
        args?.display_name === undefined ||
        args?.phones === undefined ||
        args?.emails === undefined
      ) {
        throw new Error(
          "contacts.update approval requires contact_id, display_name, phones and emails",
        );
      }
      body.contact_id = args.contact_id;
      body.display_name = args.display_name;
      body.organization = args.organization ?? "";
      body.job_title = args.job_title ?? "";
      body.phones = JSON.parse(args.phones) as string[];
      body.emails = JSON.parse(args.emails) as string[];
    } else if (tool === "contacts.delete") {
      // MCL-5: a contacts delete approval binds the
      // contact id (Q-MCL-22, the notes.delete shape —
      // the local id, not the native id). The server
      // recomputes the digest from it, never from a
      // client hash.
      if (args?.contact_id === undefined) {
        throw new Error("contacts.delete approval requires contact_id");
      }
      body.contact_id = args.contact_id;
    } else if (tool === "mail-owner.challenge-create") {
      // B2-2: a challenge-create approval binds the
      // candidate id + the client-supplied idempotency
      // key (Q-B2-14/21). The server recomputes the
      // digest from them, never from a client hash.
      if (args?.candidate_id === undefined || args?.idempotency_key === undefined) {
        throw new Error(
          "mail-owner.challenge-create approval requires candidate_id and idempotency_key",
        );
      }
      body.candidate_id = args.candidate_id;
      body.idempotency_key = args.idempotency_key;
    } else if (tool === "mail-owner.challenge-verify") {
      // B2-2: a challenge-verify approval binds the
      // challenge id + the sha256 of the typed code
      // (Q-B2-14/21). The server recomputes the digest
      // from them, never from the code itself.
      // `code_hash` arrives as a string arg (the
      // notes.append `base_body_hash` precedent: a
      // client-presented hash) — the view computes it
      // with `crypto.subtle`; this client only forwards
      // it.
      if (args?.challenge_id === undefined || args?.code_hash === undefined) {
        throw new Error(
          "mail-owner.challenge-verify approval requires challenge_id and code_hash",
        );
      }
      body.challenge_id = args.challenge_id;
      body.code_hash = args.code_hash;
    } else if (tool === "mailbox.create") {
      // B2-3: a mailbox-create approval binds the
      // candidate id (when presented), the folder name,
      // the parent mailbox id (when nested), and the
      // client-supplied idempotency key (Q-B2-14/21/22).
      // The server recomputes the digest from them,
      // never from a client hash. `candidate_id` is
      // optional: absent, the server resolves the
      // default via `mailbox()` first address — this
      // client cannot compute a candidate id (no
      // sha256 helper on this path either; the server
      // owns the alias). `mailbox_name` and
      // `idempotency_key` must be present (the
      // gateway's 400s).
      if (args?.mailbox_name === undefined || args?.idempotency_key === undefined) {
        throw new Error(
          "mailbox.create approval requires mailbox_name and idempotency_key",
        );
      }
      if (args.candidate_id !== undefined) {
        body.candidate_id = args.candidate_id;
      }
      body.mailbox_name = args.mailbox_name;
      if (args.parent_mailbox_id !== undefined) {
        body.parent_mailbox_id = args.parent_mailbox_id;
      }
      body.idempotency_key = args.idempotency_key;
    }
    const response = await this.post<ApprovalRequestResponse>("/approval/request", body);
    if (response.requires_approval !== requires) {
      throw new Error("mock gateway disagrees on tool approval flag");
    }
    return response;
  }

  async decideApproval(toolCallId: string, decision: ToolDecision): Promise<void> {
    if (decision === "ask") {
      throw new Error("ask is not a decision");
    }
    const status = decision === "approve" ? "approved" : "rejected";
    await this.post("/approval/decide", { tool_call_id: toolCallId, status });
  }

  async callTool(
    tool: string,
    args: Record<string, string>,
    toolCallId?: string,
  ): Promise<ToolResult> {
    if (requiresApproval(tool) === undefined) {
      throw new Error("unknown tool");
    }
    const response = await this.post<ToolCallResponse>("/agent/tool/call", {
      tool,
      args,
      tool_call_id: toolCallId ?? null,
    });
    return { tool: response.tool, result: response.result };
  }

  async runTool(
    tool: string,
    args: Record<string, string>,
    decision: ToolDecision,
  ): Promise<ToolResult> {
    const requires = requiresApproval(tool);
    if (requires === undefined) {
      throw new Error("unknown tool");
    }
    if (!requires) {
      return this.callTool(tool, args);
    }
    const request = await this.requestApproval(tool, args);
    if (!request.tool_call_id) {
      throw new Error("approval tool returned no tool_call_id");
    }
    if (decision === "ask") {
      throw new ApprovalPendingError(request.tool_call_id);
    }
    await this.decideApproval(request.tool_call_id, decision);
    try {
      return await this.callTool(tool, args, request.tool_call_id);
    } catch (err) {
      // The decision is known here, so the 403 wording can be
      // exact: an approved call refused after approval is a
      // mismatch (changed, already used, or expired), never a
      // user rejection.
      if (err instanceof ApprovalGateError) {
        if (decision === "approve") {
          throw new Error(
            "approved operation does not match this execution (changed, already used, or expired); nothing was executed",
          );
        }
        throw new Error("tool call refused: approval was rejected");
      }
      throw err;
    }
  }
}
