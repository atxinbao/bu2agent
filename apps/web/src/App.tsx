import { invoke } from "@tauri-apps/api/core";
import { listen } from "@tauri-apps/api/event";
import { getCurrentWindow } from "@tauri-apps/api/window";
import { useEffect, useRef, useState } from "react";
import {
  GatewayChatClient,
  type ChatGateway,
} from "./domain/gateway_client";
import { InvokeGatewayClient } from "./domain/invoke_gateway_client";
import {
  FileGatewayClient,
  type FileGateway,
} from "./domain/file_client";
import { InvokeFileClient } from "./domain/invoke_file_client";
import {
  AgentClient,
  type AgentGateway,
} from "./domain/agent_client";
import { InvokeAgentClient } from "./domain/invoke_agent_client";
import {
  ConnectorClient,
  type ConnectorGateway,
} from "./domain/connector_client";
import { InvokeConnectorClient } from "./domain/invoke_connector_client";
import { InvokeCredentialVaultClient } from "./domain/invoke_credential_vault_client";
import { InvokePermissionPolicyClient } from "./domain/invoke_permission_policy_client";
import { InvokeModelClient } from "./domain/invoke_model_client";
import { ModelClient } from "./domain/model_client";
import type { ModelGateway } from "./domain/model_client";
import { InvokeConfigClient } from "./domain/invoke_config_client";
import { PeerClient, type PeerGateway } from "./domain/peer_client";
import { InvokePeerClient } from "./domain/invoke_peer_client";
import { PeersView } from "./views/PeersView";
import { SpaceClient, type SpaceGateway } from "./domain/space_client";
import { InvokeSpaceClient } from "./domain/invoke_space_client";
import { SpacesView } from "./views/SpacesView";
import { GoalClient, type GoalGateway } from "./domain/goals_client";
import { InvokeGoalClient } from "./domain/invoke_goals_client";
import { GoalsView } from "./views/GoalsView";
import { SourceClient, type SourceGateway } from "./domain/sources_client";
import { InvokeSourceClient } from "./domain/invoke_sources_client";
import { SourcesView } from "./views/SourcesView";
import { MemoryClient, type MemoryGateway } from "./domain/memories_client";
import { InvokeMemoryClient } from "./domain/invoke_memories_client";
import { MemoriesView } from "./views/MemoriesView";
import { FeedClient, type FeedGateway } from "./domain/feed_client";
import { InvokeFeedClient } from "./domain/invoke_feed_client";
import { ChatRecordsClient, type ChatRecordsGateway } from "./domain/chat_records_client";
import { InvokeChatRecordsClient } from "./domain/invoke_chat_records_client";
import { InvokeVoiceClient } from "./domain/invoke_voice_client";
import { EmailClient } from "./domain/email_client";
import type { EmailGateway } from "./domain/email_client";
import { InvokeEmailClient } from "./domain/invoke_email_client";
import { MailView } from "./views/MailView";
import { IMessageClient } from "./domain/imessage_client";
import type { IMessageGateway } from "./domain/imessage_client";
import { InvokeIMessageClient } from "./domain/invoke_imessage_client";
import { ContactsClient } from "./domain/contacts_client";
import type { ContactsGateway } from "./domain/contacts_client";
import { InvokeContactsClient } from "./domain/invoke_contacts_client";
import { LocationClient } from "./domain/location_client";
import type { LocationGateway } from "./domain/location_client";
import { InvokeLocationClient } from "./domain/invoke_location_client";
import MessagesView from "./views/MessagesView";
import ContactsView from "./views/ContactsView";
import LocationView from "./views/LocationView";
import { CalendarClient } from "./domain/calendar_client";
import type { CalendarGateway } from "./domain/calendar_client";
import { InvokeCalendarClient } from "./domain/invoke_calendar_client";
import { CalendarView } from "./views/CalendarView";
import { NotesClient } from "./domain/notes_client";
import type { NotesGateway } from "./domain/notes_client";
import { InvokeNotesClient } from "./domain/invoke_notes_client";
import { NotesView } from "./views/NotesView";
import { NodeClient, type NodeGateway } from "./domain/node_client";
import { InvokeNodeClient } from "./domain/invoke_node_client";
import { StreamClient, type StreamGateway } from "./domain/stream_client";
import { InvokeStreamClient } from "./domain/invoke_stream_client";
import { FeedView } from "./views/FeedView";
import {
  TaskClient,
  type TaskGateway,
} from "./domain/task_client";
import { InvokeTaskClient } from "./domain/invoke_task_client";
import {
  PlanClient,
  type PlanGateway,
} from "./domain/plan_client";
import { InvokePlanClient } from "./domain/invoke_plan_client";
import {
  SwarmClient,
  type SwarmGateway,
} from "./domain/swarm_client";
import { InvokeSwarmClient } from "./domain/invoke_swarm_client";
import {
  TimersClient,
  type TimersGateway,
} from "./domain/timers_client";
import { InvokeTimersClient } from "./domain/invoke_timers_client";
import {
  DeviceClient,
  type DeviceGateway,
} from "./domain/device_client";
import { InvokeDeviceClient } from "./domain/invoke_device_client";
import {
  EffectsClient,
  type EffectsGateway,
} from "./domain/effects_client";
import { InvokeEffectsClient } from "./domain/invoke_effects_client";
import {
  ExecutionsClient,
  type ExecutionsGateway,
} from "./domain/executions_client";
import { InvokeExecutionsClient } from "./domain/invoke_executions_client";
import {
  InboxClient,
  type InboxGateway,
} from "./domain/inbox_client";
import { InvokeInboxClient } from "./domain/invoke_inbox_client";
import {
  ApprovalsClient,
  type ApprovalsGateway,
} from "./domain/approvals_client";
import { InvokeApprovalsClient } from "./domain/invoke_approvals_client";
import {
  OutboxClient,
  type OutboxGateway,
} from "./domain/outbox_client";
import { InvokeOutboxClient } from "./domain/invoke_outbox_client";
import {
  PoliciesClient,
  type PoliciesGateway,
} from "./domain/policies_client";
import { InvokePoliciesClient } from "./domain/invoke_policies_client";
import {
  MandatesClient,
  type MandatesGateway,
} from "./domain/mandates_client";
import { InvokeMandatesClient } from "./domain/invoke_mandates_client";
import {
  AssignmentsClient,
  type AssignmentsGateway,
} from "./domain/assignments_client";
import { InvokeAssignmentsClient } from "./domain/invoke_assignments_client";
import {
  EvidenceClient,
  type EvidenceGateway,
} from "./domain/evidence_client";
import { InvokeEvidenceClient } from "./domain/invoke_evidence_client";
import {
  EngineeringClient,
  type EngineeringGateway,
} from "./domain/engineering_client";
import { InvokeEngineeringClient } from "./domain/invoke_engineering_client";
import { EngineeringView } from "./views/EngineeringView";
import { PatchesView } from "./views/PatchesView";
import { FilesView } from "./views/FilesView";
import { AgentView } from "./views/AgentView";
import { ConnectorsView } from "./views/ConnectorsView";
import { TasksView } from "./views/TasksView";
import { DevicesView } from "./views/DevicesView";
import { RemindersView } from "./views/RemindersView";
import { LoopClient, type LoopGateway } from "./domain/loop_client";
import { InvokeLoopClient } from "./domain/invoke_loop_client";
import { LoopsView } from "./views/LoopsView";
import { TimersView } from "./views/TimersView";
import { SessionClient, type SessionGateway } from "./domain/session_client";
import { InvokeSessionClient } from "./domain/invoke_session_client";
import { WorkbenchView } from "./views/WorkbenchView";
import {
  InvokeSettingsClient,
  type SettingsData,
} from "./domain/settings_client";
import { SettingsView } from "./views/SettingsView";
import { SearchClient, type SearchGateway } from "./domain/search_client";
import { InvokeSearchClient } from "./domain/invoke_search_client";
import { CommitmentsClient, type CommitmentsGateway } from "./domain/commitments_client";
import { InvokeCommitmentsClient } from "./domain/invoke_commitments_client";
import { McpClient, type McpGateway } from "./domain/mcp_client";
import { InvokeMcpClient } from "./domain/invoke_mcp_client";
import { EntitiesClient, type EntitiesGateway } from "./domain/entities_client";
import { InvokeEntitiesClient } from "./domain/invoke_entities_client";
import { HomeView, type SpotlightQuery } from "./views/HomeView";
import { SpotlightView } from "./views/SpotlightView";

// Browser-preview fallback: plain HTTP to the Mock Gateway.
// In a Tauri window the invoke clients below replace them, so
// the Rust client owns the transport and the page never sees
// the gateway URL.
const MOCK_BASE_URL = "http://127.0.0.1:3001";

const httpClient = new GatewayChatClient(MOCK_BASE_URL);

interface ShellInfo {
  name: string;
  version: string;
}

// 壳内网关状态（gateway_status 命令的返回形状）。HTTP 预览没有
// 这个命令，状态只在 invoke 传输下存在。
interface GatewayStatus {
  endpoint: string;
  port: number;
  ownership: "owned" | "attached";
  state: "ready" | "down";
  foreign_port: boolean;
  error: string | null;
}

// One client per mainline, chosen together with the transport:
// either all invoke (Tauri window) or all HTTP (browser
// preview). Views take these interfaces, never a concrete
// client, so they work identically on both transports.
interface Clients {
  chat: ChatGateway;
  files: FileGateway;
  agent: AgentGateway;
  connectors: ConnectorGateway;
  tasks: TaskGateway;
  plans: PlanGateway;
  swarms: SwarmGateway;
  timers: TimersGateway;
  models: ModelGateway;
  devices: DeviceGateway;
  loops: LoopGateway;
  sessions: SessionGateway;
  peers: PeerGateway;
  spaces: SpaceGateway;
  goals: GoalGateway;
  sources: SourceGateway;
  memories: MemoryGateway;
  calendar: CalendarGateway;
  notes: NotesGateway;
  feed: FeedGateway;
  chatRecords: ChatRecordsGateway;
  nodes: NodeGateway;
  streams: StreamGateway;
  email: EmailGateway;
  imessage: IMessageGateway;
  contacts: ContactsGateway;
  location: LocationGateway;
  effects: EffectsGateway;
  executions: ExecutionsGateway;
  inbox: InboxGateway;
  approvals: ApprovalsGateway;
  outbox: OutboxGateway;
  policies: PoliciesGateway;
  mandates: MandatesGateway;
  assignments: AssignmentsGateway;
  evidence: EvidenceGateway;
  engineering: EngineeringGateway;
  // R4: HTTP-only clients (no Tauri invoke commands
  // exist for these routes yet — see the notes in
  // search_client.ts etc.). Used in both transports.
  search: SearchGateway;
  commitments: CommitmentsGateway;
  mcp: McpGateway;
  entities: EntitiesGateway;
}

type Tab = "workbench" | "files" | "agent" | "connectors" | "tasks" | "goals" | "sources" | "memories" | "devices" | "reminders" | "loops" | "timers" | "peers" | "spaces" | "feed" | "mail" | "messages" | "contacts" | "location" | "calendar" | "notes" | "engineering" | "patches" | "settings";

// Visible navigation (R4, Q-R4-07(a)): the home page
// (war-room stream + global search) is the default
// landing page and carries no tab bar. The 24 tabs
// below, in this exact order, live one level down in
// the Engine Console — folded, not deleted. The
// workbench (sessions) is the console's default tab
// and the only chat entry (R1, 2026-10-28). The
// legacy Chat tab was removed 2026-12-02; its code
// is gone. The /chat/* gateway interface stays:
// /chat/subscribe and /chat/stream-events back the
// sessions UI, and /chat/stream/* backs TasksView
// draft generation through the same ChatGateway.
const TABS: { id: Tab; label: string }[] = [
  { id: "workbench", label: "工作台" },
  { id: "files", label: "Files" },
  { id: "agent", label: "Agent" },
  { id: "connectors", label: "Connectors" },
  { id: "tasks", label: "Tasks" },
  { id: "goals", label: "Goals" },
  { id: "sources", label: "Sources" },
  { id: "memories", label: "Memories" },
  { id: "devices", label: "Devices" },
  { id: "reminders", label: "Reminders" },
  { id: "loops", label: "Loops" },
  { id: "timers", label: "定时器" },
  { id: "peers", label: "Peers" },
  { id: "spaces", label: "Spaces" },
  { id: "feed", label: "Feed" },
  { id: "mail", label: "Mail" },
  { id: "messages", label: "信息" },
  { id: "contacts", label: "通讯录" },
  { id: "location", label: "定位" },
  { id: "calendar", label: "Calendar" },
  { id: "notes", label: "Notes" },
  { id: "engineering", label: "工程" },
  { id: "patches", label: "补丁" },
  { id: "settings", label: "设置" },
];

export function App() {
  const [tab, setTab] = useState<Tab>("workbench");
  // R4: home is the default landing page; the 24
  // tabs live in the console one level down.
  const [screen, setScreen] = useState<"home" | "console">("home");
  // R4: a query handed over from the spotlight
  // window (via the `spotlight-query` event). Each
  // new nonce re-runs the HomeView search.
  const [spotlightQuery, setSpotlightQuery] = useState<SpotlightQuery | null>(null);
  // R4: true only inside the shell's `spotlight`
  // window, which renders the slim search box
  // instead of the main app.
  const [isSpotlight, setIsSpotlight] = useState(false);
  const [gatewayOk, setGatewayOk] = useState<boolean | null>(null);
  const [gatewayStatus, setGatewayStatus] = useState<GatewayStatus | null>(null);
  const [isInvoke, setIsInvoke] = useState(false);
  const [restarting, setRestarting] = useState(false);
  const [restartError, setRestartError] = useState<string | null>(null);
  const [shell, setShell] = useState<string>("checking shell bridge…");
  const [transport, setTransport] = useState<string | null>(null);
  // Default working directory (root-relative, "" = file root) from
  // the settings page. Files/Tasks tabs mount fresh on every
  // switch, so they pick up the latest value as their initial
  // directory; existing tasks and artifacts are untouched.
  // When the stored default is invalid, the views get valid=false
  // and must NOT fall back to the root for writes: an invalid
  // default is never a usable default, it only asks for a
  // re-selection (or an explicitly typed path).
  const [defaultDir, setDefaultDir] = useState<string | null>(null);
  const [defaultDirValid, setDefaultDirValid] = useState(true);
  const [clients, setClients] = useState<Clients | null>(null);
  const clientsRef = useRef<Clients | null>(null);

  useEffect(() => {
    let cancelled = false;
    (async () => {
      // Transport selection: a working ping means this page
      // runs inside the Tauri shell, so every line goes
      // through the Rust client via invoke. Otherwise (plain
      // browser preview) it falls back to HTTP. The choice is
      // shown in the status line, never silent.
      let selected: Clients;
      let transportName: string;
      let invokeTransport = false;
      try {
        const pong = await invoke<string>("ping");
        const info = await invoke<ShellInfo>("app_info");
        invokeTransport = true;
        if (!cancelled) {
          setShell(`shell bridge ok: ping=${pong}, ${info.name} ${info.version}`);
          setIsInvoke(true);
        }
        selected = {
          chat: new InvokeGatewayClient(),
          files: new InvokeFileClient(),
          agent: new InvokeAgentClient(),
          connectors: new InvokeConnectorClient(),
          tasks: new InvokeTaskClient(),
          plans: new InvokePlanClient(),
          swarms: new InvokeSwarmClient(),
          timers: new InvokeTimersClient(),
          models: new InvokeModelClient(),
          devices: new InvokeDeviceClient(),
          loops: new InvokeLoopClient(),
          sessions: new InvokeSessionClient(),
          peers: new InvokePeerClient(),
          spaces: new InvokeSpaceClient(),
          goals: new InvokeGoalClient(),
          sources: new InvokeSourceClient(),
          memories: new InvokeMemoryClient(),
          calendar: new InvokeCalendarClient(),
          notes: new InvokeNotesClient(),
          feed: new InvokeFeedClient(),
          chatRecords: new InvokeChatRecordsClient(),
          nodes: new InvokeNodeClient(),
          streams: new InvokeStreamClient(),
          email: new InvokeEmailClient(),
          imessage: new InvokeIMessageClient(),
          contacts: new InvokeContactsClient(),
          location: new InvokeLocationClient(),
          effects: new InvokeEffectsClient(),
          executions: new InvokeExecutionsClient(),
          inbox: new InvokeInboxClient(),
          approvals: new InvokeApprovalsClient(),
          outbox: new InvokeOutboxClient(),
          policies: new InvokePoliciesClient(),
          mandates: new InvokeMandatesClient(),
          assignments: new InvokeAssignmentsClient(),
          evidence: new InvokeEvidenceClient(),
          engineering: new InvokeEngineeringClient(),
          search: new InvokeSearchClient(),
          commitments: new InvokeCommitmentsClient(),
          mcp: new InvokeMcpClient(),
          entities: new InvokeEntitiesClient(),
        };
        transportName = "invoke (Rust client)";
      } catch {
        if (!cancelled) {
          setShell("shell bridge unavailable (browser preview, not a Tauri window)");
          setIsInvoke(false);
        }
        selected = {
          chat: httpClient,
          files: new FileGatewayClient(MOCK_BASE_URL),
          agent: new AgentClient(MOCK_BASE_URL),
          connectors: new ConnectorClient(MOCK_BASE_URL),
          tasks: new TaskClient(MOCK_BASE_URL),
          plans: new PlanClient(MOCK_BASE_URL),
          swarms: new SwarmClient(MOCK_BASE_URL),
          timers: new TimersClient(MOCK_BASE_URL),
          models: new ModelClient(MOCK_BASE_URL),
          devices: new DeviceClient(MOCK_BASE_URL),
          loops: new LoopClient(MOCK_BASE_URL),
          sessions: new SessionClient(MOCK_BASE_URL),
          peers: new PeerClient(MOCK_BASE_URL),
          spaces: new SpaceClient(MOCK_BASE_URL),
          goals: new GoalClient(MOCK_BASE_URL),
          sources: new SourceClient(MOCK_BASE_URL),
          memories: new MemoryClient(MOCK_BASE_URL),
          calendar: new CalendarClient(MOCK_BASE_URL),
          notes: new NotesClient(MOCK_BASE_URL),
          feed: new FeedClient(MOCK_BASE_URL),
          chatRecords: new ChatRecordsClient(MOCK_BASE_URL),
          nodes: new NodeClient(MOCK_BASE_URL),
          streams: new StreamClient(MOCK_BASE_URL),
          email: new EmailClient(MOCK_BASE_URL),
          imessage: new IMessageClient(MOCK_BASE_URL),
          contacts: new ContactsClient(MOCK_BASE_URL),
          location: new LocationClient(MOCK_BASE_URL),
          effects: new EffectsClient(MOCK_BASE_URL),
          executions: new ExecutionsClient(MOCK_BASE_URL),
          inbox: new InboxClient(MOCK_BASE_URL),
          approvals: new ApprovalsClient(MOCK_BASE_URL),
          outbox: new OutboxClient(MOCK_BASE_URL),
          policies: new PoliciesClient(MOCK_BASE_URL),
          mandates: new MandatesClient(MOCK_BASE_URL),
          assignments: new AssignmentsClient(MOCK_BASE_URL),
          evidence: new EvidenceClient(MOCK_BASE_URL),
          engineering: new EngineeringClient(MOCK_BASE_URL),
          search: new SearchClient(MOCK_BASE_URL),
          commitments: new CommitmentsClient(MOCK_BASE_URL),
          mcp: new McpClient(MOCK_BASE_URL),
          entities: new EntitiesClient(MOCK_BASE_URL),
        };
        transportName = "http (browser preview)";
      }
      if (cancelled) {
        return;
      }
      clientsRef.current = selected;
      setClients(selected);
      setTransport(transportName);
      if (invokeTransport) {
        try {
          const s = await invoke<SettingsData>("settings_get");
          if (!cancelled) {
            setDefaultDir(s.default_working_dir);
            setDefaultDirValid(s.working_dir_valid);
          }
        } catch {
          // Settings stay at the root default; the settings
          // page itself reports the failure when opened.
        }
      }
      const ok = await selected.chat.health();
      if (!cancelled) {
        setGatewayOk(ok);
      }
    })();
    return () => {
      cancelled = true;
    };
  }, []);

  // R4: spotlight window detection. The shell's
  // `spotlight` window renders the slim search box
  // instead of the main app. In browser preview
  // (or an old shell) getCurrentWindow throws and
  // this stays the main window.
  useEffect(() => {
    try {
      if (getCurrentWindow().label === "spotlight") {
        setIsSpotlight(true);
      }
    } catch {
      // Not a Tauri window: main window.
    }
  }, []);

  // R4: in the main window, listen for the query
  // the spotlight window submits. The shell shows
  // the main window and emits `spotlight-query`
  // with {"query": "..."}; here we land on Home
  // and run that query in the search box.
  useEffect(() => {
    if (!isInvoke || isSpotlight) {
      return;
    }
    let unlisten: (() => void) | undefined;
    let cancelled = false;
    listen<{ query: string }>("spotlight-query", (event) => {
      setSpotlightQuery({ query: event.payload.query, nonce: Date.now() });
      setScreen("home");
    })
      .then((fn) => {
        if (!cancelled) {
          unlisten = fn;
        }
      })
      .catch(() => {
        // No event bridge (browser preview): the
        // spotlight handoff simply does not apply.
      });
    return () => {
      cancelled = true;
      unlisten?.();
    };
  }, [isInvoke, isSpotlight]);

  // HTTP 预览没有 status 命令，沿用 health 复查：启动检查失败
  // 可能只是网关尚未就绪，不能让 unreachable 一直保留。仅失败
  // 时每两秒复查；成功或卸载后停止，网关未启动时仍显示不可达。
  // invoke 传输走下面那条 status 轮询，不并存两套定时器。
  useEffect(() => {
    if (gatewayOk !== false || isInvoke) {
      return;
    }
    let cancelled = false;
    let inFlight = false;
    const timer = setInterval(() => {
      if (inFlight) {
        return;
      }
      inFlight = true;
      (async () => {
        try {
          const ok = await clientsRef.current?.chat.health();
          if (!cancelled && ok) {
            setGatewayOk(true);
          }
        } catch {
          // 两种传输失败时均返回 false；这里兜底处理意外抛错。
        } finally {
          inFlight = false;
        }
      })();
    }, 2000);
    return () => {
      cancelled = true;
      clearInterval(timer);
    };
  }, [gatewayOk, isInvoke]);

  // invoke 传输下持续轮询壳内网关状态：启动未就绪与运行中崩溃
  // 都要翻转显示。状态来自壳命令的新鲜 health 检查，不是缓存。
  useEffect(() => {
    if (!isInvoke) {
      return;
    }
    let cancelled = false;
    let inFlight = false;
    const poll = async () => {
      if (inFlight) {
        return;
      }
      inFlight = true;
      try {
        const status = await invoke<GatewayStatus>("gateway_status");
        if (!cancelled) {
          setGatewayStatus(status);
          setGatewayOk(status.state === "ready");
        }
      } catch {
        // 壳命令失败时不改写状态，下一轮再试。
      } finally {
        inFlight = false;
      }
    };
    void poll();
    const timer = setInterval(() => void poll(), 5000);
    return () => {
      cancelled = true;
      clearInterval(timer);
    };
  }, [isInvoke]);

  // 仅自有网关可重启：附着网关会被后端拒绝，故不给按钮。
  async function restartGateway() {
    setRestarting(true);
    setRestartError(null);
    try {
      const status = await invoke<GatewayStatus>("gateway_restart");
      setGatewayStatus(status);
      setGatewayOk(status.state === "ready");
    } catch (err) {
      setRestartError(err instanceof Error ? err.message : typeof err === "string" ? err : "restart failed");
    } finally {
      setRestarting(false);
    }
  }

  // 保存设置或进入文件/任务页前重新校验，捕获 Finder 改名等外部变化。
  async function refreshSettings() {
    if (!isInvoke) {
      return;
    }
    try {
      const s = await invoke<SettingsData>("settings_get");
      setDefaultDir(s.default_working_dir);
      setDefaultDirValid(s.working_dir_valid);
    } catch {
      // 无法校验时不把缓存目录当作有效默认值，显式路径仍可使用。
      setDefaultDirValid(false);
    }
  }

  // R4: the spotlight window is only the slim
  // search box — no header, no tabs, no home.
  if (isSpotlight) {
    return (
      <div className="app">
        <SpotlightView />
      </div>
    );
  }

  async function openQuickSearch() {
    if (isInvoke) {
      try {
        const shown = await invoke<boolean>("show_spotlight");
        if (shown) return;
      } catch {
        // Fallback to Home search when spotlight window is unavailable.
      }
    }
    setScreen("home");
    setSpotlightQuery({ query: "", nonce: Date.now() });
  }

  return (
    <div className="app">
      <header className="app-header">
        <h1>bu2agent</h1>
        <div className="status-line">
          <button type="button" onClick={() => void openQuickSearch()}>
            快速搜索
          </button>
          <span>
            gateway:{" "}
            {isInvoke && gatewayStatus !== null
              ? gatewayStatus.state === "ready"
                ? `ok (端口 ${gatewayStatus.port}${gatewayStatus.foreign_port ? "，外来占用" : ""})`
                : `down${gatewayStatus.error ? `（${gatewayStatus.error}）` : ""}`
              : gatewayOk === null
                ? "…"
                : gatewayOk
                  ? "ok"
                  : "unreachable (is mock-gateway running?)"}
          </span>
          {isInvoke && gatewayStatus !== null && gatewayStatus.state === "down" && gatewayStatus.ownership === "owned" && (
            <button type="button" onClick={() => void restartGateway()} disabled={restarting}>
              {restarting ? "重启中…" : "重启网关"}
            </button>
          )}
          {isInvoke && gatewayStatus !== null && gatewayStatus.state === "down" && gatewayStatus.ownership === "attached" && (
            <span>附着的网关未响应（本应用不管理它）</span>
          )}
          {restartError !== null && <span className="error">{restartError}</span>}
          <span>{shell}</span>
          <span>transport: {transport ?? "…"}</span>
        </div>
      </header>
      {screen === "home" &&
        (clients === null ? (
          <p className="empty">Choosing transport…</p>
        ) : (
          <HomeView
            search={clients.search}
            calendar={clients.calendar}
            commitments={clients.commitments}
            mcp={clients.mcp}
            approvals={clients.approvals}
            inbox={clients.inbox}
            tasks={clients.tasks}
            devices={clients.devices}
            entities={clients.entities}
            spotlightQuery={spotlightQuery}
            onNavigate={(target) => {
              setTab(target);
              setScreen("console");
            }}
            onOpenConsole={() => setScreen("console")}
          />
        ))}
      {screen === "console" && (
        <>
          <div className="console-bar">
            <button type="button" onClick={() => setScreen("home")}>
              ← 首页
            </button>
            <span>引擎控制台</span>
          </div>
      <nav className="tabs">
        {TABS.map((entry) => (
          <button
            key={entry.id}
            type="button"
            className={tab === entry.id ? "active" : ""}
            onClick={async () => {
              if (entry.id === "files" || entry.id === "tasks") {
                await refreshSettings();
              }
              setTab(entry.id);
            }}
          >
            {entry.label}
          </button>
        ))}
      </nav>
      {tab === "workbench" &&
        (clients === null ? (
          <p className="empty">Choosing transport…</p>
        ) : (
          <WorkbenchView
            sessions={clients.sessions}
            tasks={clients.tasks}
            loops={clients.loops}
            agent={clients.agent}
            files={clients.files}
            chatRecords={clients.chatRecords}
            streams={clients.streams}
            inbox={clients.inbox}
            approvals={clients.approvals}
            outbox={clients.outbox}
            mandates={clients.mandates}
            executions={clients.executions}
            effects={clients.effects}
            evidence={clients.evidence}
            assignments={clients.assignments}
            plans={clients.plans}
            swarms={clients.swarms}
            onNavigate={(target) => setTab(target)}
          />
        ))}
      {tab === "files" &&
        (clients === null ? (
          <p className="empty">Choosing transport…</p>
        ) : (
          <FilesView
            client={clients.files}
            effects={clients.effects}
            evidence={clients.evidence}
            defaultDir={defaultDir ?? ""}
            defaultDirValid={defaultDirValid}
          />
        ))}
      {tab === "agent" &&
        (clients === null ? (
          <p className="empty">Choosing transport…</p>
        ) : (
          <AgentView client={clients.agent} />
        ))}
      {tab === "connectors" &&
        (clients === null ? (
          <p className="empty">Choosing transport…</p>
        ) : (
          <ConnectorsView client={clients.connectors} />
        ))}
      {tab === "peers" &&
        (clients === null ? (
          <p className="empty">Choosing transport…</p>
        ) : (
          <PeersView client={clients.peers} />
        ))}
      {tab === "spaces" &&
        (clients === null ? (
          <p className="empty">Choosing transport…</p>
        ) : (
          <SpacesView client={clients.spaces} />
        ))}
      {tab === "goals" &&
        (clients === null ? (
          <p className="empty">Choosing transport…</p>
        ) : (
          <GoalsView client={clients.goals} />
        ))}
      {tab === "sources" &&
        (clients === null ? (
          <p className="empty">Choosing transport…</p>
        ) : (
          <SourcesView client={clients.sources} />
        ))}
      {tab === "memories" &&
        (clients === null ? (
          <p className="empty">Choosing transport…</p>
        ) : (
          <MemoriesView client={clients.memories} />
        ))}
      {tab === "feed" &&
        (clients === null ? (
          <p className="empty">Choosing transport…</p>
        ) : (
          <FeedView client={clients.feed} />
        ))}
      {tab === "mail" &&
        (clients === null ? (
          <p className="empty">Choosing transport…</p>
        ) : (
          <MailView email={clients.email} loops={clients.loops} agent={clients.agent} onNavigate={(target) => setTab(target)} />
        ))}
      {tab === "messages" &&
        (clients === null ? (
          <p className="empty">Choosing transport…</p>
        ) : (
          <MessagesView imessage={clients.imessage} agent={clients.agent} />
        ))}
      {tab === "contacts" &&
        (clients === null ? (
          <p className="empty">Choosing transport…</p>
        ) : (
          <ContactsView contacts={clients.contacts} agent={clients.agent} />
        ))}
      {tab === "location" &&
        (clients === null ? (
          <p className="empty">Choosing transport…</p>
        ) : (
          <LocationView location={clients.location} />
        ))}
      {tab === "calendar" &&
        (clients === null ? (
          <p className="empty">Choosing transport…</p>
        ) : (
          <CalendarView client={clients.calendar} agent={clients.agent} />
        ))}
      {tab === "notes" &&
        (clients === null ? (
          <p className="empty">Choosing transport…</p>
        ) : (
          <NotesView files={clients.files} effects={clients.effects} evidence={clients.evidence} notes={clients.notes} agent={clients.agent} />
        ))}
      {tab === "engineering" &&
        (clients === null ? (
          <p className="empty">Choosing transport…</p>
        ) : (
          <EngineeringView engineering={clients.engineering} loops={clients.loops} isInvoke={isInvoke} onNavigate={(target) => setTab(target)} effects={clients.effects} evidence={clients.evidence} />
        ))}
      {tab === "patches" &&
        (clients === null ? (
          <p className="empty">Choosing transport…</p>
        ) : (
          <PatchesView engineering={clients.engineering} agent={clients.agent} effects={clients.effects} evidence={clients.evidence} inbox={clients.inbox} />
        ))}
      {tab === "tasks" &&
        (clients === null ? (
          <p className="empty">Choosing transport…</p>
        ) : (
          <TasksView
            chat={clients.chat}
            files={clients.files}
            agent={clients.agent}
            tasks={clients.tasks}
            plans={clients.plans}
            models={clients.models}
            engineering={clients.engineering}
            executions={clients.executions}
            effects={clients.effects}
            evidence={clients.evidence}
            assignments={clients.assignments}
            mandates={clients.mandates}
            defaultDir={defaultDir ?? ""}
            defaultDirValid={defaultDirValid}
          />
        ))}
      {tab === "devices" &&
        (clients === null ? (
          <p className="empty">Choosing transport…</p>
        ) : (
          <DevicesView agent={clients.agent} devices={clients.devices} nodes={clients.nodes} effects={clients.effects} evidence={clients.evidence} />
        ))}
      {tab === "reminders" &&
        (clients === null ? (
          <p className="empty">Choosing transport…</p>
        ) : (
          <RemindersView agent={clients.agent} devices={clients.devices} effects={clients.effects} evidence={clients.evidence} />
        ))}
      {tab === "loops" && clients && <LoopsView loops={clients.loops} agent={clients.agent} executions={clients.executions} effects={clients.effects} evidence={clients.evidence} />}
      {tab === "timers" && clients && <TimersView timers={clients.timers} />}
      {tab === "settings" && (
        <SettingsView
          settings={new InvokeSettingsClient()}
          vault={new InvokeCredentialVaultClient()}
          policy={new InvokePermissionPolicyClient()}
          policies={new InvokePoliciesClient()}
          model={new InvokeModelClient()}
          config={new InvokeConfigClient()}
          chatRecords={new InvokeChatRecordsClient()}
          voices={new InvokeVoiceClient()}
          isInvoke={isInvoke}
          gatewayStatus={gatewayStatus}
          onSettingsChanged={() => void refreshSettings()}
        />
      )}
        </>
      )}
    </div>
  );
}
