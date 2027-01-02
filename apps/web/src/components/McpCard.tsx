// MCP empowerment card (R4, Q-R4-05(b)): a
// live audit card over GET /api/mcp/summary —
// near-24h mcp.read / mcp.write counts and the
// last write tool's terminal state. No usage yet
// is an explicit empty state, not a fabricated
// count.

import { useEffect, useState } from "react";
import type { McpGateway, McpSummary } from "../domain/mcp_client";

function formatTime(ms: number | null): string {
  if (ms === null) {
    return "—";
  }
  return new Date(ms).toLocaleString();
}

function lastWriteLabel(status: McpSummary["lastWriteStatus"]): string {
  switch (status) {
    case "completed":
      return "已完成";
    case "failed":
      return "失败";
    case "rejected":
      return "已拒绝";
    case "pending":
      return "进行中";
    default:
      return "无写操作";
  }
}

export interface McpCardProps {
  mcp: McpGateway;
}

export function McpCard({ mcp }: McpCardProps) {
  const [summary, setSummary] = useState<McpSummary | null>(null);
  const [loading, setLoading] = useState(true);
  const [error, setError] = useState<string | null>(null);

  useEffect(() => {
    let cancelled = false;
    (async () => {
      try {
        const result = await mcp.summary();
        if (!cancelled) {
          setSummary(result);
        }
      } catch (err) {
        if (!cancelled) {
          setError(err instanceof Error ? err.message : String(err));
        }
      } finally {
        if (!cancelled) {
          setLoading(false);
        }
      }
    })();
    return () => {
      cancelled = true;
    };
  }, [mcp]);

  return (
    <section className="home-card">
      <h2>MCP 赋能</h2>
      {loading && <p className="empty">加载中…</p>}
      {error !== null && !loading && <p className="error">{error}</p>}
      {!loading && error === null && summary !== null && (
        <div>
          <div>近 24 小时读取：{summary.reads24h} 次</div>
          <div>近 24 小时写入：{summary.writes24h} 次</div>
          <div>
            最近一次写工具：{lastWriteLabel(summary.lastWriteStatus)}
            {summary.lastWriteAt !== null ? `（${formatTime(summary.lastWriteAt)}）` : ""}
          </div>
          {summary.reads24h === 0 && summary.writes24h === 0 && (
            <p className="empty">近 24 小时没有 MCP 调用记录。</p>
          )}
        </div>
      )}
    </section>
  );
}
