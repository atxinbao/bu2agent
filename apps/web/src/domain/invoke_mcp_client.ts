// Invoke MCP client: packaged app -> Tauri shell
// `mcp_summary` command (R4 W1 fix, Q-W1-04 (a)).
// The invoke transport returns the Rust struct's
// snake_case fields, so the mapping lives here, not
// in the view.

import { invoke } from "@tauri-apps/api/core";
import type { McpGateway, McpSummary } from "./mcp_client";

interface ServerMcpSummary {
  reads_24h: number;
  writes_24h: number;
  last_write_status: "completed" | "failed" | "rejected" | "pending" | null;
  last_write_at: number | null;
}

export class InvokeMcpClient implements McpGateway {
  async summary(): Promise<McpSummary> {
    const server = await invoke<ServerMcpSummary>("mcp_summary");
    return {
      reads24h: server.reads_24h,
      writes24h: server.writes_24h,
      lastWriteStatus: server.last_write_status,
      lastWriteAt: server.last_write_at,
    };
  }
}
