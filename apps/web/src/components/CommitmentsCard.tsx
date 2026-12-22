// Missed-commitments card (R4, Q-R4-03(a) /
// Q-R4-04(a)): the radar shows only
// `status=confirmed` + overdue edges; the candidate
// queue next to it confirms one edge at a time
// through the approval + Effect gate.
//
// Confirm flow per edge:
//   confirm -> pending (approval created, no
//   Effect yet; "等待审批", link to the Approvals
//   view) -> poll the approval -> approved ->
//   confirm again -> completed (one Effect) ->
//   radar refreshes. Rejected -> "已拒绝".
//   A repeated confirm replays the same Effect
//   (replayed: true), never a second one.
// Candidate edges never appear in the radar.

import { useCallback, useEffect, useRef, useState } from "react";
import {
  CommitmentsError,
  type CommitmentEdge,
  type CommitmentsGateway,
} from "../domain/commitments_client";
import type { ApprovalsGateway } from "../domain/approvals_client";

type EdgeState =
  | { kind: "idle" }
  | { kind: "confirming" }
  | { kind: "pending"; approvalId: string }
  | { kind: "completed"; effectId: string | null; replayed: boolean }
  | { kind: "rejected" }
  | { kind: "error"; message: string };

function formatDue(ms: number | null): string {
  if (ms === null) {
    return "未注明时间";
  }
  return new Date(ms).toLocaleString();
}

export interface CommitmentsCardProps {
  commitments: CommitmentsGateway;
  approvals: ApprovalsGateway;
  onNavigate: (target: "workbench") => void;
}

export function CommitmentsCard({ commitments, approvals, onNavigate }: CommitmentsCardProps) {
  const [radar, setRadar] = useState<CommitmentEdge[]>([]);
  const [candidates, setCandidates] = useState<CommitmentEdge[]>([]);
  const [loading, setLoading] = useState(true);
  const [error, setError] = useState<string | null>(null);
  const [states, setStates] = useState<Record<string, EdgeState>>({});
  const pollTimers = useRef<Record<string, ReturnType<typeof setTimeout>>>({});

  const refresh = useCallback(async () => {
    try {
      const [radarEnvelope, candidateEnvelope] = await Promise.all([
        commitments.list({ status: "confirmed", overdue: 1, limit: 50 }),
        commitments.list({ status: "candidate", limit: 50 }),
      ]);
      setRadar(radarEnvelope.edges);
      setCandidates(candidateEnvelope.edges);
      setError(null);
    } catch (err) {
      setError(err instanceof Error ? err.message : String(err));
    } finally {
      setLoading(false);
    }
  }, [commitments]);

  useEffect(() => {
    void refresh();
  }, [refresh]);

  useEffect(() => {
    const timers = pollTimers.current;
    return () => {
      for (const timer of Object.values(timers)) {
        clearTimeout(timer);
      }
    };
  }, []);

  function setEdgeState(edgeId: string, state: EdgeState) {
    setStates((prev) => ({ ...prev, [edgeId]: state }));
  }

  // After the user decides the approval in the
  // Approvals view, re-confirm to complete (or
  // surface the rejection). Polls the approval
  // every 5 s while it is still pending.
  function pollApproval(edgeId: string, approvalId: string) {
    const timer = setTimeout(async () => {
      try {
        const approval = await approvals.get(approvalId);
        if (approval.status === "approved") {
          try {
            const result = await commitments.confirm(edgeId);
            setEdgeState(edgeId, {
              kind: "completed",
              effectId: result.effectId,
              replayed: result.replayed,
            });
            void refresh();
          } catch (err) {
            if (err instanceof CommitmentsError && err.errorCode === "approval_rejected") {
              setEdgeState(edgeId, { kind: "rejected" });
            } else {
              setEdgeState(edgeId, {
                kind: "error",
                message: err instanceof Error ? err.message : String(err),
              });
            }
          }
          return;
        }
        if (approval.status === "rejected") {
          setEdgeState(edgeId, { kind: "rejected" });
          return;
        }
        // Still pending (or edited): keep waiting.
        pollApproval(edgeId, approvalId);
      } catch (err) {
        // The approval is not readable yet (e.g. the
        // pre-restart decide 404 residual): keep
        // polling instead of failing the card.
        if (err instanceof Error && /404/.test(err.message)) {
          pollApproval(edgeId, approvalId);
          return;
        }
        setEdgeState(edgeId, {
          kind: "error",
          message: err instanceof Error ? err.message : String(err),
        });
      }
    }, 5000);
    pollTimers.current[edgeId] = timer;
  }

  async function confirmEdge(edgeId: string) {
    setEdgeState(edgeId, { kind: "confirming" });
    try {
      const result = await commitments.confirm(edgeId);
      if (result.status === "completed") {
        setEdgeState(edgeId, {
          kind: "completed",
          effectId: result.effectId,
          replayed: result.replayed,
        });
        void refresh();
        return;
      }
      if (result.approvalId !== null) {
        setEdgeState(edgeId, { kind: "pending", approvalId: result.approvalId });
        pollApproval(edgeId, result.approvalId);
        return;
      }
      setEdgeState(edgeId, { kind: "error", message: "确认未返回审批编号" });
    } catch (err) {
      if (err instanceof CommitmentsError && err.errorCode === "approval_rejected") {
        setEdgeState(edgeId, { kind: "rejected" });
        return;
      }
      if (err instanceof CommitmentsError && err.errorCode === "edge_not_candidate") {
        setEdgeState(edgeId, { kind: "error", message: "这条边已不是候选状态" });
        void refresh();
        return;
      }
      setEdgeState(edgeId, {
        kind: "error",
        message: err instanceof Error ? err.message : String(err),
      });
    }
  }

  function renderEdge(edge: CommitmentEdge, confirmable: boolean) {
    const state = states[edge.edgeId] ?? { kind: "idle" as const };
    return (
      <li key={edge.edgeId} className="commitment-row">
        <div>
          <strong>{edge.subjectDisplay}</strong> 答应 <strong>{edge.objectDisplay}</strong>
        </div>
        {edge.snippet !== null && edge.snippet !== "" && <div>{edge.snippet}</div>}
        <div>
          约定时间：{formatDue(edge.dueMs)} · 来源：{edge.sourceType}
        </div>
        {confirmable && (
          <div>
            {state.kind === "idle" && (
              <button type="button" onClick={() => void confirmEdge(edge.edgeId)}>
                确认
              </button>
            )}
            {state.kind === "confirming" && <span>确认中…</span>}
            {state.kind === "pending" && (
              <span>
                等待审批（{state.approvalId}）{" "}
                <button type="button" onClick={() => onNavigate("workbench")}>
                  去工作台查看审批
                </button>
              </span>
            )}
            {state.kind === "completed" && (
              <span>
                已确认{state.replayed ? "（重放）" : ""}
                {state.effectId !== null ? `，Effect ${state.effectId}` : ""}
              </span>
            )}
            {state.kind === "rejected" && <span>已拒绝</span>}
            {state.kind === "error" && <span className="error">{state.message}</span>}
          </div>
        )}
      </li>
    );
  }

  return (
    <section className="home-card">
      <h2>遗漏承诺</h2>
      {loading && <p className="empty">加载中…</p>}
      {error !== null && !loading && <p className="error">{error}</p>}
      {!loading && error === null && (
        <div>
          {radar.length === 0 ? (
            <p className="empty">没有已确认的逾期承诺。</p>
          ) : (
            <ul>{radar.map((edge) => renderEdge(edge, false))}</ul>
          )}
          <h3>待确认候选</h3>
          {candidates.length === 0 ? (
            <p className="empty">没有待确认的候选承诺。</p>
          ) : (
            <ul>{candidates.map((edge) => renderEdge(edge, true))}</ul>
          )}
        </div>
      )}
    </section>
  );
}
