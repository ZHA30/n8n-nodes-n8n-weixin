import { createHash } from 'node:crypto';
import { homedir } from 'node:os';
import { join } from 'node:path';
import type { IExecuteFunctions, ITriggerFunctions } from 'n8n-workflow';
import type { Account } from './protocol';
import { AccountStore } from './store';

export const CREDENTIAL = 'n8nWeixinApi';
export const TRIGGER_TYPE = 'n8n-nodes-n8n-weixin.weixinTrigger';

export function assertHost(context: IExecuteFunctions | ITriggerFunctions): void {
  if (process.env.EXECUTIONS_MODE === 'queue' || process.env.N8N_MULTI_MAIN_SETUP_ENABLED === 'true') {
    throw new Error('Weixin requires a single n8n main in regular execution mode. Queue and multi-main are not supported.');
  }
  if (context.getWorkflowSettings().engineType === 'v2') {
    throw new Error('Weixin requires the n8n v1 execution engine to track execution completion.');
  }
}

export function identity(context: IExecuteFunctions | ITriggerFunctions) {
  const workflowId = context.getWorkflow().id;
  const credentialId = context.getNode().credentials?.[CREDENTIAL]?.id;
  if (!workflowId || !credentialId) throw new Error('Save the workflow and select a saved Weixin API credential first.');
  return { workflowId, credentialId };
}

export function openStore(context: IExecuteFunctions | ITriggerFunctions, account: Account) {
  const instance = createHash('sha256').update(context.getInstanceId()).digest('hex').slice(0, 24);
  const root = join(process.env.N8N_USER_FOLDER || homedir(), '.n8n', 'n8n-weixin', instance);
  return AccountStore.open({
    root: context.getMode() === 'manual' ? join(root, 'manual') : root,
    botId: account.botId, ownerUserId: account.ownerUserId,
  });
}

/** A reference must actually occur in this execution's upstream Trigger run data. */
export function replyOrigin(context: IExecuteFunctions, itemIndex: number, reference: string): string[] {
  // n8n's supported custom-directory loader names local development nodes CUSTOM.*.
  const triggerType = context.getNode().type === 'CUSTOM.respondToWeixin' ? 'CUSTOM.weixinTrigger' : TRIGGER_TYPE;
  const parents = context.getParentNodes(context.getNode().name).filter((node) => node.type === triggerType && !node.disabled);
  const matches: string[] = [];
  for (const parent of parents) {
    try {
      const items = context.getWorkflowDataProxy(itemIndex).$items(parent.name, 0, 0);
      if (items.some((item) => item.json.replyReference === reference) && parent.id) matches.push(parent.id);
    } catch { /* This upstream Trigger did not run in the current execution. */ }
  }
  if (!matches.length) throw new Error('The originating Weixin message must come from a Trigger that ran in this execution. Return sub-workflow results to the parent workflow before replying.');
  return matches;
}

/** Resolve only current-execution data; ambiguous sources are rejected. */
export function resolveReplyReference(context: IExecuteFunctions, itemIndex: number): string {
  const input = context.getInputData()[itemIndex]?.json.replyReference;
  if (typeof input === 'string' && input) return input;
  const triggerType = context.getNode().type === 'CUSTOM.respondToWeixin' ? 'CUSTOM.weixinTrigger' : TRIGGER_TYPE;
  const references = new Set<string>();
  for (const parent of context.getParentNodes(context.getNode().name).filter((node) => node.type === triggerType && !node.disabled)) {
    try {
      for (const item of context.getWorkflowDataProxy(itemIndex).$items(parent.name, 0, 0)) {
        if (typeof item.json.replyReference === 'string') references.add(item.json.replyReference);
      }
    } catch { /* Only executed upstream nodes may supply a reference. */ }
  }
  if (references.size !== 1) throw new Error('Cannot determine a unique originating Weixin message. Keep each reply branch associated with its original Trigger message.');
  return [...references][0];
}
