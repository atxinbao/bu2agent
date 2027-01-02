// Approvals client for the TS Domain Store.
//
// Approvals only: list, get, editable-message, edit-message.
// FU-3A (Q-R0-01): the `/approvals` family had no production
// client; this wires it for the WorkbenchView approvals section.
//
// Edit semantics (verified in SQLite mode, Q-FU-02): only a
// pending, unconsumed, unbound approval is editable; a
// successful edit moves it to `edited` and bumps `version`.
// The edit response itself carries null versions (the map-built
// view has no version chain), so callers must re-read with
// `get()` after an edit instead of trusting the response.

export interface ApprovalBinding {
  loopId: string;
  callId: number;
  tool: string;
  argsSha256: string;
}

export interface ApprovalView {
  approvalId: string;
  toolCallId: string;
  tool: string;
  status: string;
  consumed: boolean;
  bound: boolean;
  binding: ApprovalBinding | null;
  operationDigest: string | null;
  effectBinding: string | null;
  message: string | null;
  consumedByWorkerSessionId: string | null;
  // D1-2 version chain; null in JSONL/shadow views, where the
  // in-memory map carries no version.
  version: number | null;
  supersedesVersion: number | null;
}

export interface EditableMessage {
  approvalId: string;
  message: string | null;
  editable: boolean;
}

interface ServerApprovalBinding {
  loop_id: string;
  call_id: number;
  tool: string;
  args_sha256: string;
}

interface ServerApprovalView {
  approval_id: string;
  tool_call_id: string;
  tool: string;
  status: string;
  consumed: boolean;
  bound: boolean;
  binding: ServerApprovalBinding | null;
  operation_digest: string | null;
  effect_binding: string | null;
  message: string | null;
  consumed_by_worker_session_id: string | null;
  version: number | null;
  supersedes_version: number | null;
}

interface ServerEditableMessage {
  approval_id: string;
  message: string | null;
  editable: boolean;
}

function toBinding(server: ServerApprovalBinding | null): ApprovalBinding | null {
  if (!server) return null;
  return {
    loopId: server.loop_id,
    callId: server.call_id,
    tool: server.tool,
    argsSha256: server.args_sha256,
  };
}

function toRow(server: ServerApprovalView): ApprovalView {
  return {
    approvalId: server.approval_id,
    toolCallId: server.tool_call_id,
    tool: server.tool,
    status: server.status,
    consumed: server.consumed,
    bound: server.bound,
    binding: toBinding(server.binding),
    operationDigest: server.operation_digest,
    effectBinding: server.effect_binding,
    message: server.message,
    consumedByWorkerSessionId: server.consumed_by_worker_session_id,
    version: server.version,
    supersedesVersion: server.supersedes_version,
  };
}

export function toEditable(server: ServerEditableMessage): EditableMessage {
  return {
    approvalId: server.approval_id,
    message: server.message,
    editable: server.editable,
  };
}

const TOOL_LABELS: Record<string, string> = {
  "reminders.create": "创建提醒",
  "reminders.set_completed": "完成提醒",
  "calendar.create": "创建日程",
  "memory.save": "保存记忆",
  "memory.deactivate": "停用记忆",
  "edges.confirm": "确认遗漏承诺",
  "mail.send": "发送邮件",
  "mail.delete": "删除邮件",
  "imessage.send": "发送信息",
  "notes.create": "创建备忘录",
  "notes.append": "追加备忘录",
  "notes.delete": "删除备忘录",
  "contacts.create": "新建联系人",
  "contacts.update": "更新联系人",
  "contacts.delete": "删除联系人",
  "fs.write": "写入文件",
  "fs.delete": "删除文件",
  "fs.rename": "重命名文件",
  "fs.mkdir": "新建目录",
  "worker.run": "执行工程命令",
};

const STATUS_LABELS: Record<string, string> = {
  pending: "待审批",
  approved: "已批准",
  rejected: "已拒绝",
  edited: "已编辑",
};

function fmtMs(ms: number): string {
  return new Date(ms).toLocaleString("zh-CN", {
    year: "numeric",
    month: "numeric",
    day: "numeric",
    hour: "2-digit",
    minute: "2-digit",
    hour12: false,
  });
}

function summarizeMessage(row: ApprovalView): string {
  const msg = row.message?.trim() ?? "";
  if (!msg) {
    return row.binding ? `${row.binding.loopId}#${row.binding.callId}` : "";
  }
  const cal = /^calendar\.create\s+(\S+)\s+(\d+)\.\.(\d+)(?:\s+all_day=(true|false))?(?:\s+title_len=(\d+))?$/.exec(msg);
  if (cal) {
    const calLabel = cal[1] === "default" ? "默认日历" : cal[1];
    const start = Number(cal[2]);
    const end = Number(cal[3]);
    const parts = [`日历：${calLabel}`, `${fmtMs(start)} – ${fmtMs(end)}`];
    if (cal[4] === "true") parts.push("全天");
    if (cal[5]) parts.push(`标题 ${cal[5]} 字`);
    return parts.join(" · ");
  }
  const remCreate = /^reminders\.create\s+\(title_len=(\d+)\)$/.exec(msg);
  if (remCreate) return `新建提醒（标题 ${remCreate[1]} 字）`;
  const remSet = /^reminders\.set_completed\s+(\S+)$/.exec(msg);
  if (remSet) return `目标提醒：${remSet[1]}`;
  const memSave = /^memory\.save\s+layer=(user|project)\s+chars=(\d+)$/.exec(msg);
  if (memSave) return `层级：${memSave[1] === "user" ? "用户记忆" : "项目记忆"} · 共 ${memSave[2]} 字`;
  const memDel = /^memory\.deactivate\s+(\S+)$/.exec(msg);
  if (memDel) return `目标记忆：${memDel[1]}（墓碑停用）`;
  const edgeConfirm = /^edges\.confirm\s+(\S+)$/.exec(msg);
  if (edgeConfirm) return `候选承诺：${edgeConfirm[1]}`;
  return msg;
}

export function formatApprovalSummary(row: ApprovalView): {
  toolLabel: string;
  statusLabel: string;
  sourceLabel: string;
  summary: string;
} {
  const sourceLabel = row.approvalId.startsWith("approval-mcp-")
    ? "MCP"
    : row.binding !== null
      ? "Agent 循环"
      : "应用内";
  return {
    toolLabel: TOOL_LABELS[row.tool] ?? row.tool,
    statusLabel: STATUS_LABELS[row.status] ?? row.status,
    sourceLabel,
    summary: summarizeMessage(row),
  };
}

// Transport-neutral surface used by the views. The HTTP client
// below and the invoke client both implement it, so the view
// never knows which transport it runs on.
export interface ApprovalsGateway {
  list(): Promise<ApprovalView[]>;
  get(approvalId: string): Promise<ApprovalView>;
  editableMessage(approvalId: string): Promise<EditableMessage>;
  editMessage(approvalId: string, message: string): Promise<ApprovalView>;
}

export class ApprovalsClient implements ApprovalsGateway {
  private readonly baseUrl: string;

  constructor(baseUrl: string) {
    this.baseUrl = baseUrl.replace(/\/$/, "");
  }

  private async request<T>(path: string, init?: RequestInit): Promise<T> {
    const response = await fetch(`${this.baseUrl}${path}`, init);
    if (!response.ok) {
      throw new Error(`mock gateway returned HTTP ${response.status}`);
    }
    return (await response.json()) as T;
  }

  async list(): Promise<ApprovalView[]> {
    const rows = await this.request<ServerApprovalView[]>("/approvals");
    return rows.map(toRow);
  }

  async get(approvalId: string): Promise<ApprovalView> {
    const row = await this.request<ServerApprovalView>(`/approvals/${approvalId}`);
    return toRow(row);
  }

  async editableMessage(approvalId: string): Promise<EditableMessage> {
    const row = await this.request<ServerEditableMessage>(
      `/approvals/${approvalId}/editable-message`,
    );
    return toEditable(row);
  }

  async editMessage(approvalId: string, message: string): Promise<ApprovalView> {
    const row = await this.request<ServerApprovalView>(
      `/approvals/${approvalId}/edit-message`,
      {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({ message }),
      },
    );
    return toRow(row);
  }
}
