import { NodeConnectionTypes, NodeOperationError } from 'n8n-workflow';
import type { IDataObject, IExecuteFunctions, INodeExecutionData, INodeType, INodeTypeDescription } from 'n8n-workflow';
import { assertHost, resolveReplyReference } from '../shared/host';
import { resolveReplyContext } from '../shared/reply-context';
import { downloadMedia, extractAttachments, uploadMedia, type Attachment } from '../shared/media';
import { WeixinApiError, type WeixinMessage } from '../shared/protocol';
import type { ReplyPartResult, SendPartOutcome } from '../shared/store';

export class RespondToWeixin implements INodeType {
  description: INodeTypeDescription = {
    displayName: 'Respond to Weixin', name: 'respondToWeixin', icon: 'file:../../assets/weixin.svg',
    group: ['output'], version: 1, description: 'Reply to a Weixin message from this workflow, or download an attachment',
    defaults: { name: 'Respond to Weixin' }, inputs: [NodeConnectionTypes.Main], outputs: [NodeConnectionTypes.Main],
    properties: [
      { displayName: 'Respond With', name: 'operation', type: 'options', noDataExpression: true, default: 'text', options: [
        { name: 'Reply with Text', value: 'text', action: 'Reply with text' },
        { name: 'Reply with Image', value: 'image', action: 'Reply with an image' },
        { name: 'Reply with File', value: 'file', action: 'Reply with a file' },
        { name: 'Reply with Video', value: 'video', action: 'Reply with a video' },
        { name: 'Download Attachment', value: 'download', action: 'Download an attachment' },
      ] },
      { displayName: 'Message', name: 'text', type: 'string', typeOptions: { rows: 4 }, default: '={{ $json.output }}', required: true, description: 'Text to send; defaults to the AI Agent output field', displayOptions: { show: { operation: ['text'] } } },
      { displayName: 'Binary Data Source', name: 'binaryDataSource', type: 'options', noDataExpression: true, default: 'automatic', displayOptions: { show: { operation: ['image', 'file', 'video'] } }, options: [
        { name: 'Automatically', value: 'automatic', description: 'Use the only binary field in the current input item' },
        { name: 'Specify Input Field', value: 'field', description: 'Choose a binary field by name' },
      ] },
      { displayName: 'Input Field Name', name: 'binaryProperty', type: 'string', default: 'data', required: true, displayOptions: { show: { operation: ['image', 'file', 'video'], binaryDataSource: ['field'] } }, description: 'Name of the binary field containing the attachment' },
      { displayName: 'Attachment', name: 'attachment', type: 'json', default: '={{ $json.attachments[0] }}', required: true, displayOptions: { show: { operation: ['download'] } } },
      { displayName: 'Output Binary Field', name: 'outputBinaryProperty', type: 'string', default: 'data', required: true, displayOptions: { show: { operation: ['download'] } } },
      { displayName: 'Options', name: 'options', type: 'collection', default: {}, placeholder: 'Add Option', displayOptions: { show: { operation: ['image', 'file', 'video'] } }, options: [
        { displayName: 'Caption', name: 'caption', type: 'string', default: '', description: 'Optional text sent before the attachment, as separate message requests' },
      ] },
    ],
  };

  async execute(this: IExecuteFunctions): Promise<INodeExecutionData[][]> {
    assertHost(this);
    const input = this.getInputData();
    const output: INodeExecutionData[] = [];
    for (let index = 0; index < input.length; index++) {
      try {
        const reference = resolveReplyReference(this, index);
        if (typeof reference !== 'string' || reference.length < 20 || reference.length > 256) throw new Error('The originating Weixin message reference is missing or invalid. Keep the reply branch connected to its Weixin Trigger.');
        const { account, client, store, scope } = resolveReplyContext(this, index, reference);
        const operation = this.getNodeParameter('operation', index) as string;
        const authorization = operation === 'download'
          ? await store.authorizeDownload(reference, scope)
          : await store.authorizeReply(reference, scope);
        if (!authorization.allowed || !authorization.record) {
          if (authorization.reason === 'inactive_conversation') {
            output.push({ json: { status: 'skipped', reason: authorization.reason }, pairedItem: { item: index } });
            continue;
          }
          throw new Error(`Cannot reply: ${authorization.reason ?? 'invalid_reference'}. Keep Respond connected to the originating Weixin Trigger in this execution.`);
        }
        const record = authorization.record;
        const signal = this.getExecutionCancelSignal();
        if (operation === 'download') {
          const value: unknown = this.getNodeParameter('attachment', index);
          const attachment = (typeof value === 'string' ? JSON.parse(value) : value) as Attachment;
          if (!attachment || typeof attachment !== 'object' || Array.isArray(attachment)) throw new Error('Attachment must be an attachment object from the Trigger.');
          const original = store.getInboxEntry(record.inboxId);
          const fields: Array<keyof Attachment> = ['type', 'fileName', 'size', 'query', 'url', 'key', 'mimeType'];
          const belongsToMessage = original && extractAttachments(original.raw as unknown as WeixinMessage)
            .some((candidate) => fields.every((field) => candidate[field] === attachment[field]));
          if (!belongsToMessage) throw new Error('Attachment must match one of the original Weixin message attachments.');
          const property = (this.getNodeParameter('outputBinaryProperty', index) as string).trim();
          if (!property || ['__proto__', 'prototype', 'constructor'].includes(property)) throw new Error('Choose a valid output binary field.');
          const media = await downloadMedia(attachment, signal);
          const binary = await this.helpers.prepareBinaryData(media.data, media.fileName, media.mimeType);
          output.push({ json: { ...input[index].json }, binary: { ...input[index].binary, [property]: binary }, pairedItem: { item: index } });
          continue;
        }
        if (!['text', 'image', 'file', 'video'].includes(operation)) throw new Error('Unsupported Weixin reply operation.');
        const options = this.getNodeParameter('options', index, {}) as { caption?: string };
        const text = operation === 'text' ? this.getNodeParameter('text', index) as string : options.caption ?? '';
        if (typeof text !== 'string' || (operation === 'text' && !text.trim())) throw new Error('Message must contain text.');
        // Upload and validate the attachment before sending any caption; upload has no chat side effect.
        let mediaItem;
        if (operation !== 'text') {
          const source = this.getNodeParameter('binaryDataSource', index, 'automatic') as string;
          const fields = Object.keys(input[index].binary ?? {});
          if (source === 'automatic' && fields.length !== 1) throw new Error('Automatic binary selection requires exactly one input binary field. Choose Specify Input Field to select one.');
          const property = source === 'automatic' ? fields[0] : this.getNodeParameter('binaryProperty', index) as string;
          const binary = this.helpers.assertBinaryData(index, property);
          if (operation === 'image' && !binary.mimeType.startsWith('image/')) throw new Error('Reply with Image requires an image binary field.');
          if (operation === 'video' && !binary.mimeType.startsWith('video/')) throw new Error('Reply with Video requires a video binary field.');
          const bytes = await this.helpers.getBinaryDataBuffer(index, property);
          mediaItem = await uploadMedia(client, operation as 'image' | 'file' | 'video', account.ownerUserId, bytes, binary.fileName || `attachment.${operation === 'video' ? 'mp4' : 'bin'}`, signal);
        }
        const attemptBase = JSON.stringify([scope.executionId, this.getNode().id, this.getExecuteData().runIndex ?? 0, index]);
        const parts: ReplyPartResult[] = [];
        const safeSend = async (send: () => Promise<{ message_id?: string }>): Promise<SendPartOutcome> => {
          try { const accepted = await send(); return { status: 'accepted', messageId: accepted.message_id }; }
          catch (error) { return { status: error instanceof WeixinApiError ? error.outcome : 'unknown', reason: error instanceof WeixinApiError ? error.message : 'Weixin send outcome could not be confirmed.' }; }
        };
        const chunks = Array.from(text);
        for (let offset = 0; offset < chunks.length; offset += 4000) {
          const chunk = chunks.slice(offset, offset + 4000).join('');
          const part = await store.sendPart(reference, scope, `${attemptBase}:text:${offset / 4000}`, (current, clientId) => safeSend(() => client.sendText(account.ownerUserId, chunk, current.contextToken!, clientId, signal)));
          parts.push(part);
          if (part.status !== 'accepted') break;
        }
        if (mediaItem && parts.every((part) => part.status === 'accepted')) {
          parts.push(await store.sendPart(reference, scope, `${attemptBase}:media`, (current, clientId) => safeSend(() => client.sendItem(account.ownerUserId, mediaItem!, current.contextToken!, clientId, signal))));
        }
        const status = parts.every((part) => part.status === 'accepted') ? 'accepted' : parts.some((part) => part.status === 'accepted') ? 'partial' : parts[0]?.status ?? 'skipped';
        const result: IDataObject = { status, dispatchId: record.dispatchId, parts: parts.map((part) => ({ ...part })) };
        if (status !== 'accepted' && status !== 'skipped') throw new NodeOperationError(this.getNode(), 'Weixin reply was not fully accepted.', { itemIndex: index, description: JSON.stringify(result) });
        output.push({ json: result, pairedItem: { item: index } });
      } catch (error) {
        const failure = error instanceof NodeOperationError ? error : new NodeOperationError(this.getNode(), error instanceof Error ? error : String(error), { itemIndex: index });
        if (!this.continueOnFail()) throw failure;
        output.push({ json: { error: failure.message }, error: failure, pairedItem: { item: index } });
      }
    }
    return [output];
  }
}
