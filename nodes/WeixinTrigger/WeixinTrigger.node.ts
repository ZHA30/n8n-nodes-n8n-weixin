import { NodeConnectionTypes, NodeOperationError } from 'n8n-workflow';
import type { INodeType, INodeTypeDescription, ITriggerFunctions, ITriggerResponse } from 'n8n-workflow';
import { assertHost, CREDENTIAL } from '../shared/host';
import type { Account } from '../shared/protocol';
import { startReceiver } from '../shared/runtime';

export class WeixinTrigger implements INodeType {
  description: INodeTypeDescription = {
    displayName: 'Weixin Trigger', name: 'weixinTrigger', icon: 'file:../../assets/weixin.svg',
    group: ['trigger'], version: [1, 2], defaultVersion: 2, description: 'Select a workflow by command and receive messages in its current conversation',
    defaults: { name: 'Weixin Trigger' }, inputs: [],
    outputs: [NodeConnectionTypes.Main], outputNames: ['Messages'],
    credentials: [{ name: CREDENTIAL, required: true }],
    properties: [
      { displayName: 'Trigger Command', name: 'triggerCommand', type: 'string', noDataExpression: true, default: '', required: true, description: 'Unique command for this bot. Sending it selects this workflow; subsequent messages start executions until another workflow is selected.' },
      { displayName: 'Respond', name: 'replyMode', type: 'options', noDataExpression: true, default: 'respond', options: [
        { name: 'Immediately', value: 'immediately', description: 'Send a fixed workflow-started acknowledgement without returning workflow results' },
        { name: 'Using Respond to Weixin Node', value: 'respond', description: 'Control business replies with Respond to Weixin in this workflow' },
      ] },
      { displayName: 'Options', name: 'options', type: 'collection', default: {}, placeholder: 'Add Option', options: [
        { displayName: 'Download Attachments', name: 'downloadAttachments', type: 'boolean', default: true, description: 'Whether to include attachment binary data; metadata is always included' },
        { displayName: 'Include Raw Message', name: 'includeRaw', type: 'boolean', default: false, description: 'Whether to include the original protocol message, which may contain sensitive media references' },
      ] },
    ],
  };
  async trigger(this: ITriggerFunctions): Promise<ITriggerResponse> {
    try {
      assertHost(this);
      if (this.getNode().typeVersion < 2) throw new Error('This Trigger uses the previous design. Replace it with Weixin Trigger v2, set a unique Trigger Command and remove the old Conversation Events branch before publishing.');
      const credentials = await this.getCredentials<Account>(CREDENTIAL);
      const account = { ...credentials, botId: credentials.botId.trim(), ownerUserId: credentials.ownerUserId.trim() };
      const options = this.getNodeParameter('options', {}) as { downloadAttachments?: boolean; includeRaw?: boolean };
      const closeFunction = await startReceiver(this, account, {
        triggerCommand: this.getNodeParameter('triggerCommand', '') as string,
        replyMode: this.getNodeParameter('replyMode', 'respond') as 'immediately' | 'respond',
        downloadAttachments: options.downloadAttachments ?? true, includeRaw: options.includeRaw ?? false,
      });
      return { closeFunction };
    } catch (error) { throw new NodeOperationError(this.getNode(), error instanceof Error ? error : String(error)); }
  }
}
