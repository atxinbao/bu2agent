// Home view (R4): the default landing page —
// a global search box + three cards (next
// meeting, missed commitments, MCP audit) + the
// today war-room stream.
//
// The stream is Q-R4-09(a): client-side
// multi-call over existing list routes, zero new
// routes. Each section loads independently and
// owns its loading / error / empty state, so one
// failing source never blanks the whole page.
// Nothing here invents data: an empty source
// renders its own empty state.

import { useEffect, useState } from "react";
import type { SearchGateway } from "../domain/search_client";
import type { CalendarGateway } from "../domain/calendar_client";
import type { CommitmentsGateway } from "../domain/commitments_client";
import type { McpGateway } from "../domain/mcp_client";
import {
  formatApprovalSummary,
  type ApprovalsGateway,
  type ApprovalView,
} from "../domain/approvals_client";
import type { InboxGateway, InboxRow } from "../domain/inbox_client";
import type { TaskGateway, TaskRecord } from "../domain/task_client";
import type { DeviceGateway, DeviceReminder } from "../domain/device_client";
import type { EntitiesGateway, EntitySummary } from "../domain/entities_client";
import { SearchBox } from "../components/SearchBox";
import { MeetingCard } from "../components/MeetingCard";
import { CommitmentsCard } from "../components/CommitmentsCard";
import { McpCard } from "../components/McpCard";

export type HomeNavigateTarget =
  | "workbench"
  | "calendar"
  | "tasks"
  | "reminders"
  | "contacts";

export interface SpotlightQuery {
  query: string;
  nonce: number;
}

export interface HomeViewProps {
  search: SearchGateway;
  calendar: CalendarGateway;
  commitments: CommitmentsGateway;
  mcp: McpGateway;
  approvals: ApprovalsGateway;
  inbox: InboxGateway;
  tasks: TaskGateway;
  devices: DeviceGateway;
  entities: EntitiesGateway;
  spotlightQuery: SpotlightQuery | null;
  onNavigate: (target: HomeNavigateTarget) => void;
  onOpenConsole: () => void;
}

function formatTime(ms: number): string {
  return new Date(ms).toLocaleString();
}

export function HomeView(props: HomeViewProps) {
  const {
    search,
    calendar,
    commitments,
    mcp,
    approvals,
    inbox,
    tasks,
    devices,
    entities,
    spotlightQuery,
    onNavigate,
    onOpenConsole,
  } = props;

  const [pendingApprovals, setPendingApprovals] = useState<ApprovalView[] | null>(null);
  const [approvalsError, setApprovalsError] = useState<string | null>(null);
  const [inboxRows, setInboxRows] = useState<InboxRow[] | null>(null);
  const [inboxError, setInboxError] = useState<string | null>(null);
  const [taskRows, setTaskRows] = useState<TaskRecord[] | null>(null);
  const [tasksError, setTasksError] = useState<string | null>(null);
  const [reminderRows, setReminderRows] = useState<DeviceReminder[] | null>(null);
  const [remindersError, setRemindersError] = useState<string | null>(null);
  const [entityRows, setEntityRows] = useState<EntitySummary[] | null>(null);
  const [entitiesError, setEntitiesError] = useState<string | null>(null);

  useEffect(() => {
    let cancelled = false;
    void approvals
      .list()
      .then((rows) => {
        if (!cancelled) {
          setPendingApprovals(rows.filter((row) => row.status === "pending"));
        }
      })
      .catch((err: unknown) => {
        if (!cancelled) {
          setApprovalsError(err instanceof Error ? err.message : String(err));
        }
      });
    void inbox
      .list(null, true)
      .then((rows) => {
        if (!cancelled) {
          setInboxRows(rows);
        }
      })
      .catch((err: unknown) => {
        if (!cancelled) {
          setInboxError(err instanceof Error ? err.message : String(err));
        }
      });
    void tasks
      .list()
      .then((rows) => {
        if (!cancelled) {
          setTaskRows(rows);
        }
      })
      .catch((err: unknown) => {
        if (!cancelled) {
          setTasksError(err instanceof Error ? err.message : String(err));
        }
      });
    void devices
      .listReminders()
      .then((rows) => {
        if (!cancelled) {
          setReminderRows(rows.filter((row) => !row.completed));
        }
      })
      .catch((err: unknown) => {
        if (!cancelled) {
          setRemindersError(err instanceof Error ? err.message : String(err));
        }
      });
    void entities
      .list({ limit: 10 })
      .then((envelope) => {
        if (!cancelled) {
          setEntityRows(envelope.entities);
        }
      })
      .catch((err: unknown) => {
        if (!cancelled) {
          setEntitiesError(err instanceof Error ? err.message : String(err));
        }
      });
    return () => {
      cancelled = true;
    };
  }, [approvals, inbox, tasks, devices, entities]);

  return (
    <div className="home">
      <SearchBox
        search={search}
        initialQuery={spotlightQuery?.query}
        searchNonce={spotlightQuery?.nonce}
        autoFocus
      />
      <div className="home-cards">
        <MeetingCard calendar={calendar} search={search} onNavigate={onNavigate} />
        <CommitmentsCard commitments={commitments} approvals={approvals} onNavigate={onNavigate} />
        <McpCard mcp={mcp} />
      </div>
      <section className="home-stream">
        <h2>今日战情流</h2>
        <div className="stream-section">
          <h3>待审批</h3>
          {approvalsError !== null && <p className="error">{approvalsError}</p>}
          {approvalsError === null && pendingApprovals === null && <p className="empty">加载中…</p>}
          {approvalsError === null && pendingApprovals !== null && pendingApprovals.length === 0 && (
            <p className="empty">没有待审批事项。</p>
          )}
          {pendingApprovals !== null && pendingApprovals.length > 0 && (
            <ul>
              {pendingApprovals.slice(0, 5).map((row) => {
                const info = formatApprovalSummary(row);
                return (
                  <li key={row.approvalId}>
                    [{info.sourceLabel}] {info.toolLabel}
                    {info.summary ? ` — ${info.summary}` : ""}
                    {`（${row.approvalId}）`}
                  </li>
                );
              })}
            </ul>
          )}
          <button type="button" onClick={() => onNavigate("workbench")}>
            打开工作台
          </button>
        </div>
        <div className="stream-section">
          <h3>收件箱</h3>
          {inboxError !== null && <p className="error">{inboxError}</p>}
          {inboxError === null && inboxRows === null && <p className="empty">加载中…</p>}
          {inboxError === null && inboxRows !== null && inboxRows.length === 0 && (
            <p className="empty">收件箱为空。</p>
          )}
          {inboxRows !== null && inboxRows.length > 0 && (
            <ul>
              {inboxRows.slice(0, 5).map((row) => (
                <li key={row.inboxId}>
                  {row.kind} · {formatTime(row.createdMs)}
                </li>
              ))}
            </ul>
          )}
        </div>
        <div className="stream-section">
          <h3>任务</h3>
          {tasksError !== null && <p className="error">{tasksError}</p>}
          {tasksError === null && taskRows === null && <p className="empty">加载中…</p>}
          {tasksError === null && taskRows !== null && taskRows.length === 0 && (
            <p className="empty">没有任务。</p>
          )}
          {taskRows !== null && taskRows.length > 0 && (
            <ul>
              {taskRows.slice(0, 5).map((row) => (
                <li key={row.taskId}>
                  {row.taskId} · {row.status}
                </li>
              ))}
            </ul>
          )}
          <button type="button" onClick={() => onNavigate("tasks")}>
            打开任务
          </button>
        </div>
        <div className="stream-section">
          <h3>未完成提醒</h3>
          {remindersError !== null && <p className="error">{remindersError}</p>}
          {remindersError === null && reminderRows === null && <p className="empty">加载中…</p>}
          {remindersError === null && reminderRows !== null && reminderRows.length === 0 && (
            <p className="empty">没有未完成提醒。</p>
          )}
          {reminderRows !== null && reminderRows.length > 0 && (
            <ul>
              {reminderRows.slice(0, 5).map((row) => (
                <li key={row.id}>{row.title}</li>
              ))}
            </ul>
          )}
          <button type="button" onClick={() => onNavigate("reminders")}>
            打开提醒
          </button>
        </div>
        <div className="stream-section">
          <h3>最近实体</h3>
          {entitiesError !== null && <p className="error">{entitiesError}</p>}
          {entitiesError === null && entityRows === null && <p className="empty">加载中…</p>}
          {entitiesError === null && entityRows !== null && entityRows.length === 0 && (
            <p className="empty">没有实体。</p>
          )}
          {entityRows !== null && entityRows.length > 0 && (
            <ul>
              {entityRows.slice(0, 5).map((row) => (
                <li key={row.entityId}>
                  {row.displayName}
                  {row.organization !== null ? `（${row.organization}）` : ""}
                </li>
              ))}
            </ul>
          )}
          <button type="button" onClick={() => onNavigate("contacts")}>
            打开通讯录
          </button>
        </div>
      </section>
      <button type="button" onClick={onOpenConsole}>
        引擎控制台
      </button>
    </div>
  );
}
