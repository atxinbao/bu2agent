// MCP summary client: browser/dev -> Mock Gateway
// MCP audit surface (R4, Q-R4-05(b); GET
// /api/mcp/summary, read-only over the `events`
// table: near-24h mcp.read / mcp.write counts and
// the last write tool's terminal state).
//
// Same shape as the other domain clients: the
// gateway returns snake_case; the domain shape is
// camelCase, so the mapping lives here, not in the
// view.
//
// NOTE (R4 W1 fix, transport): the shell now has a
// Tauri `mcp_summary` invoke command
// (InvokeMcpClient, backed by the Rust McpClient), so
// the packaged app uses the invoke transport and this
// HTTP client is only the browser-preview fallback.

export interface McpSummary {
  reads24h: number;
  writes24h: number;
  lastWriteStatus: "completed" | "failed" | "rejected" | "pending" | null;
  lastWriteAt: number | null;
}

// Transport-neutral surface used by the views.
export interface McpGateway {
  summary(): Promise<McpSummary>;
}

interface ServerMcpSummary {
  reads_24h: number;
  writes_24h: number;
  last_write_status: "completed" | "failed" | "rejected" | "pending" | null;
  last_write_at: number | null;
}

const ALLOWED_HOSTS = ["127.0.0.1", "localhost"];

function checkUrl(baseUrl: string): void {
  const stripped = baseUrl.replace(/^http:\/\//, "").replace(/\/$/, "");
  const host = stripped.split(":")[0];
  if (!baseUrl.startsWith("http://") || !ALLOWED_HOSTS.includes(host)) {
    throw new Error("mcp gateway URL must be a localhost Mock");
  }
}

export class McpClient implements McpGateway {
  private readonly baseUrl: string;

  constructor(baseUrl: string) {
    checkUrl(baseUrl);
    this.baseUrl = baseUrl.replace(/\/$/, "");
  }

  async summary(): Promise<McpSummary> {
    const response = await fetch(`${this.baseUrl}/api/mcp/summary`);
    if (!response.ok) {
      const text = await response.text();
      throw new Error(`mcp gateway GET /api/mcp/summary failed: ${response.status} ${text}`);
    }
    const server = (await response.json()) as ServerMcpSummary;
    return {
      reads24h: server.reads_24h,
      writes24h: server.writes_24h,
      lastWriteStatus: server.last_write_status,
      lastWriteAt: server.last_write_at,
    };
  }
}
