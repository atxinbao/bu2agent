// Invoke email client: packaged app -> Tauri shell email_*
// commands (Task 22, batch 1, option A). Param names are
// snake_case to match the shell's rename_all; the invoke
// transport returns the Rust structs' snake_case fields, so
// the mapping lives here, not in the view.

import { invoke } from "@tauri-apps/api/core";
import type {
  EmailGateway,
  MailDeleteResult,
  MailSyncResult,
  MailboxInfo,
  MailboxSetup,
  MessageView,
  MailboxCreate,
  MailboxCreateInput,
  MailboxRow,
  OwnerCandidate,
  OwnerChallengeCreate,
  OwnerChallengeCreateInput,
  OwnerChallengeVerify,
  OwnerChallengeVerifyInput,
  SendMailInput,
  SentMessage,
  SyncedMessage,
  ThreadView,
} from "./email_client";

interface ServerOwnerCandidate {
  candidate_id: string;
  address: string;
  name: string | null;
  verified: boolean;
}

function toOwnerCandidate(server: ServerOwnerCandidate): OwnerCandidate {
  return {
    candidateId: server.candidate_id,
    address: server.address,
    name: server.name,
    verified: server.verified,
  };
}

interface ServerOwnerChallengeCreate {
  challenge_id: string;
  candidate_id: string;
  expires_ms: number;
  delivery: string;
  replayed: boolean;
}

function toOwnerChallengeCreate(
  server: ServerOwnerChallengeCreate,
): OwnerChallengeCreate {
  return {
    challengeId: server.challenge_id,
    candidateId: server.candidate_id,
    expiresMs: server.expires_ms,
    delivery: server.delivery,
    replayed: server.replayed,
  };
}

interface ServerOwnerChallengeVerify {
  challenge_id: string;
  candidate_id: string;
  status: string;
  verified_ms: number;
}

function toOwnerChallengeVerify(
  server: ServerOwnerChallengeVerify,
): OwnerChallengeVerify {
  return {
    challengeId: server.challenge_id,
    candidateId: server.candidate_id,
    status: server.status,
    verifiedMs: server.verified_ms,
  };
}

interface ServerMailboxCreate {
  mailbox_id: string;
  candidate_id: string;
  name: string;
  parent_mailbox_id: string | null;
  created_ms: number;
  replayed: boolean;
}

function toMailboxCreate(server: ServerMailboxCreate): MailboxCreate {
  return {
    mailboxId: server.mailbox_id,
    candidateId: server.candidate_id,
    name: server.name,
    parentMailboxId: server.parent_mailbox_id,
    createdMs: server.created_ms,
    replayed: server.replayed,
  };
}

interface ServerMailboxRow {
  mailbox_id: string;
  source_id: string;
  native_id: string | null;
  account_id: string;
  name: string;
  parent_mailbox_id: string | null;
  idempotency_key: string;
  effect_id: string;
  policy_version: string;
  created_ms: number;
  origin_device_id: string;
}

function toMailboxRow(server: ServerMailboxRow): MailboxRow {
  return {
    mailboxId: server.mailbox_id,
    sourceId: server.source_id,
    nativeId: server.native_id,
    accountId: server.account_id,
    name: server.name,
    parentMailboxId: server.parent_mailbox_id,
    idempotencyKey: server.idempotency_key,
    effectId: server.effect_id,
    policyVersion: server.policy_version,
    createdMs: server.created_ms,
    originDeviceId: server.origin_device_id,
  };
}

interface ServerMailSyncResult {
  synced_count: number;
  skipped_count: number;
  total_count: number;
  cursor: string;
}

interface ServerThreadView {
  thread_id: string;
  subject: string;
  message_ids: string[];
  message_count: number;
  snippet: string;
}

interface ServerAttachmentMeta {
  index: number;
  name: string;
  content_type: string;
  size: number;
}

interface ServerMessageView {
  message_id: string;
  from: string;
  to: string[];
  date: string;
  subject: string;
  body_text: string;
  attachments: ServerAttachmentMeta[];
}

function toThreadView(server: ServerThreadView): ThreadView {
  return {
    threadId: server.thread_id,
    subject: server.subject,
    messageIds: server.message_ids,
    messageCount: server.message_count,
    snippet: server.snippet,
  };
}

function toMessageView(server: ServerMessageView): MessageView {
  return {
    messageId: server.message_id,
    from: server.from,
    to: server.to,
    date: server.date,
    subject: server.subject,
    bodyText: server.body_text,
    attachments: server.attachments.map((a) => ({
      index: a.index,
      name: a.name,
      contentType: a.content_type,
      size: a.size,
    })),
  };
}

interface ServerSentMessage {
  sent_id: string;
  source_id: string;
  native_id: string | null;
  idempotency_key: string;
  to_json: string;
  subject: string;
  body_hash: string;
  sent_ms: number;
  effect_id: string;
  policy_version: string;
  created_ms: number;
  origin_device_id: string;
}

function toSentMessage(server: ServerSentMessage): SentMessage {
  return {
    sentId: server.sent_id,
    sourceId: server.source_id,
    nativeId: server.native_id,
    idempotencyKey: server.idempotency_key,
    toJson: server.to_json,
    subject: server.subject,
    bodyHash: server.body_hash,
    sentMs: server.sent_ms,
    effectId: server.effect_id,
    policyVersion: server.policy_version,
    createdMs: server.created_ms,
    originDeviceId: server.origin_device_id,
  };
}

interface ServerSyncedMessage {
  message_id: string;
  source_id: string;
  native_id: string;
  thread_id: string;
  subject: string;
  sender: string;
  date_ms: number;
  body_hash: string;
  created_ms: number;
  origin_device_id: string;
  deleted: boolean;
  updated_ms: number;
}

function toSyncedMessage(server: ServerSyncedMessage): SyncedMessage {
  return {
    messageId: server.message_id,
    sourceId: server.source_id,
    nativeId: server.native_id,
    threadId: server.thread_id,
    subject: server.subject,
    sender: server.sender,
    dateMs: server.date_ms,
    bodyHash: server.body_hash,
    createdMs: server.created_ms,
    originDeviceId: server.origin_device_id,
    deleted: server.deleted,
    updatedMs: server.updated_ms,
  };
}

interface ServerMailDeleteResponse {
  message_id: string | null;
  source_id: string;
  native_id: string;
  deleted: boolean;
  effect_id: string | null;
  replayed: boolean;
}

function toMailDeleteResult(server: ServerMailDeleteResponse): MailDeleteResult {
  return {
    messageId: server.message_id,
    sourceId: server.source_id,
    nativeId: server.native_id,
    deleted: server.deleted,
    effectId: server.effect_id,
    replayed: server.replayed,
  };
}

export class InvokeEmailClient implements EmailGateway {
  mailbox(): Promise<MailboxInfo> {
    return invoke("email_mailbox");
  }

  async listOwnerCandidates(): Promise<OwnerCandidate[]> {
    const candidates = await invoke<ServerOwnerCandidate[]>("email_owner_candidates");
    return candidates.map(toOwnerCandidate);
  }

  async createChallenge(
    input: OwnerChallengeCreateInput,
  ): Promise<OwnerChallengeCreate> {
    const created = await invoke<ServerOwnerChallengeCreate>("mail_challenge_create", {
      candidate_id: input.candidateId,
      idempotency_key: input.idempotencyKey,
      tool_call_id: input.toolCallId ?? null,
    });
    return toOwnerChallengeCreate(created);
  }

  async verifyChallenge(
    challengeId: string,
    input: OwnerChallengeVerifyInput,
  ): Promise<OwnerChallengeVerify> {
    const verified = await invoke<ServerOwnerChallengeVerify>("mail_challenge_verify", {
      challenge_id: challengeId,
      code: input.code,
      tool_call_id: input.toolCallId ?? null,
    });
    return toOwnerChallengeVerify(verified);
  }

  async createMailbox(input: MailboxCreateInput): Promise<MailboxCreate> {
    const created = await invoke<ServerMailboxCreate>("mailbox_create", {
      candidate_id: input.candidateId ?? null,
      name: input.name,
      parent_mailbox_id: input.parentMailboxId ?? null,
      idempotency_key: input.idempotencyKey,
      tool_call_id: input.toolCallId ?? null,
    });
    return toMailboxCreate(created);
  }

  async listMailboxes(): Promise<MailboxRow[]> {
    const rows = await invoke<ServerMailboxRow[]>("mailbox_list");
    return rows.map(toMailboxRow);
  }

  async getMailbox(mailboxId: string): Promise<MailboxRow> {
    const row = await invoke<ServerMailboxRow>("mailbox_get", {
      mailbox_id: mailboxId,
    });
    return toMailboxRow(row);
  }

  async syncMail(): Promise<MailSyncResult> {
    const result = await invoke<ServerMailSyncResult>("mail_sync");
    return {
      syncedCount: result.synced_count,
      skippedCount: result.skipped_count,
      totalCount: result.total_count,
      cursor: result.cursor,
    };
  }

  mailboxSetup(): Promise<MailboxSetup> {
    return invoke("email_mailbox_setup");
  }

  async threads(limit: number | null, offset: number | null): Promise<ThreadView[]> {
    const threads = await invoke<ServerThreadView[]>("email_threads_list", {
      limit,
      offset,
    });
    return threads.map(toThreadView);
  }

  async thread(threadId: string): Promise<ThreadView> {
    const thread = await invoke<ServerThreadView>("email_thread_get", {
      thread_id: threadId,
    });
    return toThreadView(thread);
  }

  async message(messageId: string): Promise<MessageView> {
    const message = await invoke<ServerMessageView>("email_message_get", {
      message_id: messageId,
    });
    return toMessageView(message);
  }

  attachment(messageId: string, index: number): Promise<number[]> {
    return invoke("email_message_attachment", { message_id: messageId, index });
  }

  async sendMail(input: SendMailInput): Promise<SentMessage> {
    const sent = await invoke<ServerSentMessage>("mail_send", {
      to: input.to,
      subject: input.subject,
      body: input.body,
      idempotency_key: input.idempotencyKey,
      tool_call_id: input.toolCallId ?? null,
    });
    return toSentMessage(sent);
  }

  async listSent(): Promise<SentMessage[]> {
    const rows = await invoke<ServerSentMessage[]>("mail_sent_list");
    return rows.map(toSentMessage);
  }

  async sent(sentId: string): Promise<SentMessage> {
    const row = await invoke<ServerSentMessage>("mail_sent_get", { sent_id: sentId });
    return toSentMessage(row);
  }

  async deleteMessage(messageId: string, toolCallId: string): Promise<MailDeleteResult> {
    // D1-6b-3: Trash only, never purge (Q-D1-6b-12).
    const result = await invoke<ServerMailDeleteResponse>("mail_delete", {
      message_id: messageId,
      tool_call_id: toolCallId,
    });
    return toMailDeleteResult(result);
  }

  async listSynced(): Promise<SyncedMessage[]> {
    const rows = await invoke<ServerSyncedMessage[]>("mail_synced_list");
    return rows.map(toSyncedMessage);
  }

  async synced(messageId: string): Promise<SyncedMessage> {
    const row = await invoke<ServerSyncedMessage>("mail_synced_get", {
      message_id: messageId,
    });
    return toSyncedMessage(row);
  }
}
