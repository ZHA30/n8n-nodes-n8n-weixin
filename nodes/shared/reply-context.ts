import type { IExecuteFunctions, ITriggerFunctions } from 'n8n-workflow';
import { replyOrigin } from './host';
import type { WeixinClient } from './protocol';
import type { AccountStore, DispatchRecord, ReplyScope } from './store';

interface ReplyConnection {
  workflowId: string;
  triggerNodeId: string;
  credentialId: string;
  botId: string;
  ownerUserId: string;
  expiresAt: number;
  store: AccountStore;
  client: WeixinClient;
}

// Trigger delegates only a message-scoped connection, never its credential values.
// References remain private to this process and must also occur in the current run data.
const connections = new Map<string, ReplyConnection>();
const MAX_CONNECTIONS = 10000;
function key(instanceId: string, reference: string): string {
  return JSON.stringify([instanceId, reference]);
}
function prune(): void {
  const now = Date.now();
  for (const [id, connection] of connections) {
    if (connection.expiresAt <= now) connections.delete(id);
  }
}

export function registerReplyContext(
  context: ITriggerFunctions,
  record: DispatchRecord,
  store: AccountStore,
  client: WeixinClient,
): () => void {
  prune();
  const id = key(context.getInstanceId(), record.replyReference);
  if (!connections.has(id) && connections.size >= MAX_CONNECTIONS) {
    throw new Error('Weixin reply connection capacity reached. Review unfinished executions before receiving more messages.');
  }
  const connection: ReplyConnection = {
    workflowId: record.workflowId, triggerNodeId: record.triggerNodeId,
    credentialId: record.credentialId, botId: record.botId, ownerUserId: record.userId,
    expiresAt: record.expiresAt, store, client,
  };
  connections.set(id, connection);
  return () => { if (connections.get(id) === connection) connections.delete(id); };
}

export function resolveReplyContext(context: IExecuteFunctions, itemIndex: number, reference: string): {
  store: AccountStore;
  client: WeixinClient;
  account: { botId: string; ownerUserId: string };
  scope: ReplyScope;
} {
  const parents = replyOrigin(context, itemIndex, reference);
  prune();
  const connection = connections.get(key(context.getInstanceId(), reference));
  if (!connection || connection.workflowId !== context.getWorkflow().id || !parents.includes(connection.triggerNodeId)) {
    throw new Error('The originating Weixin Trigger reply connection is unavailable. Receive a new message through that Trigger; replies cannot be recovered across a process restart.');
  }
  return {
    store: connection.store, client: connection.client,
    account: { botId: connection.botId, ownerUserId: connection.ownerUserId },
    scope: {
      workflowId: connection.workflowId, credentialId: connection.credentialId,
      botId: connection.botId, ownerUserId: connection.ownerUserId,
      triggerNodeIds: [connection.triggerNodeId], executionId: context.getExecutionId(),
    },
  };
}
