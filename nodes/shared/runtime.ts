import { createHash } from 'node:crypto';
import { setTimeout as delay } from 'node:timers/promises';
import type { IBinaryData, IDataObject, IRun, ITriggerFunctions } from 'n8n-workflow';
import { downloadMedia, extractAttachments } from './media';
import { WeixinApiError, WeixinClient, type Account, type WeixinMessage } from './protocol';
import type { AccountStore, DispatchRecord, InboxEntry, RoutedEntrypoint, SendPartOutcome } from './store';
import { identity, openStore } from './host';
import { isValidEntryCommand } from './conversations';
import { registerReplyContext } from './reply-context';

export interface ReceiverOptions {
  triggerCommand: string;
  replyMode: 'immediately' | 'respond';
  downloadAttachments: boolean;
  includeRaw: boolean;
}
interface Subscription extends RoutedEntrypoint {
  context: ITriggerFunctions;
  options: ReceiverOptions;
  controller: AbortController;
  tasks: Set<Promise<void>>;
}
const receivers = new Map<string, Promise<AccountReceiver>>();
const AUTH_RETRY_MS = 60 * 60 * 1000;
const POLL_WARNING_INTERVAL_MS = 5 * 60 * 1000;

export function validateCommand(command: string): void {
  if (!isValidEntryCommand(command)) {
    throw new Error('Trigger Command must be / followed by 1–32 lowercase letters, digits or underscores, starting with a letter. Reserved conversation commands cannot be used.');
  }
}
export function textOf(message: WeixinMessage): string {
  return (message.item_list ?? []).map((item) => item.text_item?.text ?? item.voice_item?.text ?? '').filter(Boolean).join('\n');
}

class AccountReceiver {
  readonly entries = new Map<string, Subscription>();
  readonly controller = new AbortController();
  private readonly client: WeixinClient;
  private readonly scheduled = new Set<string>();
  private readonly slots = new Map<string, Promise<void>>();
  private readonly tasks = new Set<Promise<void>>();
  private running?: Promise<void>;
  private scheduling: Promise<void> = Promise.resolve();
  constructor(readonly account: Account, readonly credentialId: string, readonly store: AccountStore) {
    this.client = new WeixinClient(account);
  }
  start(): void { this.running ??= this.run(); }
  private fail(error: unknown): void {
    if (this.controller.signal.aborted) return;
    this.controller.abort();
    for (const entry of this.entries.values()) {
      entry.controller.abort();
      try { entry.context.emitError(error instanceof Error ? error : new Error('Weixin receiver failed.')); }
      catch { /* Continue cancelling all subscribers even if the host rejects one error event. */ }
    }
  }
  async remove(entry: Subscription): Promise<void> {
    if (this.entries.get(entry.entrypointId) !== entry) return;
    this.entries.delete(entry.entrypointId);
    entry.controller.abort();
    // Manual Trigger listening closes before downstream execution; keep its isolated
    // reference usable by Respond in that execution after the listener is removed.
    if (entry.context.getMode() !== 'manual') await this.store.deactivateEntrypoint(entry.entrypointId);
    // Only this subscription's execution waits are interrupted; other entries keep polling.
    await Promise.allSettled([...entry.tasks]);
    if (!this.entries.size) {
      this.controller.abort();
      await this.running;
    }
  }
  private track(work: Promise<void>, subscription?: Subscription): void {
    const task = work.catch((error) => this.fail(error)).finally(() => {
      this.tasks.delete(task);
      subscription?.tasks.delete(task);
    });
    this.tasks.add(task);
    subscription?.tasks.add(task);
  }
  private async system(record: DispatchRecord, text: string): Promise<void> {
    const result = await this.store.sendSystemPart(record.dispatchId, 'system', async (current, clientId): Promise<SendPartOutcome> => {
      try {
        const response = await this.client.sendText(this.account.ownerUserId, text, current.contextToken!, clientId, this.controller.signal);
        return { status: 'accepted', messageId: response.message_id };
      } catch (error) {
        return { status: error instanceof WeixinApiError ? error.outcome : 'unknown', reason: error instanceof WeixinApiError ? error.message : 'System message outcome could not be confirmed.' };
      }
    });
    if (result.status !== 'accepted') {
      for (const entry of this.entries.values()) entry.context.logger.warn(`Weixin system reply ${result.status}; its saved outcome will not be retried automatically.`);
    }
  }
  private async emit(entry: InboxEntry, record: DispatchRecord, subscription: Subscription): Promise<void> {
    const { context, options } = subscription;
    const signal = subscription.controller.signal;
    if (signal.aborted) return;
    if (!this.store.isCurrentDispatch(record.dispatchId)) {
      await this.store.markDispatch(record.dispatchId, 'skipped', undefined, 'inactive_conversation');
      return;
    }
    if (record.sessionId && this.store.blockedSessionIds().includes(record.sessionId)) {
      context.logger.warn('Weixin conversation has an interrupted execution. Use /new to start an isolated context; pending messages remain saved for review.');
      return;
    }
    const raw = entry.raw as unknown as WeixinMessage;
    const attachments = extractAttachments(raw);
    const binary: Record<string, IBinaryData> = {};
    const descriptions: IDataObject[] = [];
    const errors: IDataObject[] = [];
    for (let index = 0; index < attachments.length; index++) {
      const description: IDataObject = { ...attachments[index] };
      if (options.downloadAttachments) {
        try {
          const media = await downloadMedia(attachments[index], signal);
          const property = `attachment_${index + 1}`;
          binary[property] = await context.helpers.prepareBinaryData(media.data, media.fileName, media.mimeType);
          description.binaryProperty = property;
        } catch {
          if (signal.aborted) return;
          description.error = 'Attachment download failed. Use its description to retry explicitly.';
          errors.push({ index, error: description.error });
        }
      }
      descriptions.push(description);
    }
    if (signal.aborted) return;
    if (!this.store.isCurrentDispatch(record.dispatchId)) {
      await this.store.markDispatch(record.dispatchId, 'skipped', undefined, 'inactive_conversation');
      return;
    }
    const text = textOf(raw);
    const quote = raw.item_list?.find((item) => item.ref_msg)?.ref_msg;
    const json: IDataObject = {
      event: 'message', action: 'sendMessage', messageId: entry.messageId ?? '', botId: this.account.botId,
      fromUserId: this.account.ownerUserId, receivedAt: entry.receivedAt,
      text, chatInput: text || (attachments.length ? `The user sent ${attachments.map((item) => item.type).join(', ')}.` : 'The user sent an unsupported message.'),
      replyReference: record.replyReference, attachments: descriptions,
      entrypoint: { id: record.entrypointId, command: record.entrypointCommand },
      conversation: record.conversation ? { id: record.conversation.id } : {}, sessionId: record.sessionId, dispatchId: record.dispatchId,
      ...(quote ? { quote: JSON.parse(JSON.stringify(quote)) as IDataObject } : {}),
      ...(errors.length ? { attachmentErrors: errors } : {}),
      ...(options.includeRaw ? { raw: entry.raw as IDataObject } : {}),
    };
    const done = context.helpers.createDeferredPromise<IRun>();
    void done.promise.catch(() => undefined);
    const releaseReply = registerReplyContext(context, record, this.store, this.client);
    let emitted = false;
    try {
      await this.store.markDispatch(record.dispatchId, 'dispatching');
      context.emit([[{ json, ...(Object.keys(binary).length ? { binary } : {}) }]], undefined, done);
      emitted = true;
      if (record.replyMode === 'immediately' && record.replyText) await this.system(record, record.replyText);
      if (context.getMode() === 'manual') return;
      let stop: () => void = () => undefined;
      const closed = new Promise<undefined>((resolve) => {
        stop = () => resolve(undefined);
        if (signal.aborted) stop(); else signal.addEventListener('abort', stop, { once: true });
      });
      let run: IRun | undefined;
      try { run = await Promise.race([done.promise, closed]); }
      finally { signal.removeEventListener('abort', stop); }
      if (!run || signal.aborted) {
        await this.store.markDispatch(record.dispatchId, 'interrupted');
        if (!signal.aborted) throw new Error('The host did not confirm the Weixin execution result. Review its saved dispatch before retrying.');
        return;
      }
      await this.store.markDispatch(record.dispatchId, run.data.resultData.error ? 'failed' : 'completed');
    } catch (error) {
      await this.store.markDispatch(record.dispatchId, 'interrupted');
      throw error;
    } finally {
      // Manual listening ends before downstream nodes execute; its bounded connection
      // remains available until expiry. Production connections end with their execution.
      if (!emitted || context.getMode() !== 'manual') releaseReply();
    }
  }
  async schedulePending(): Promise<void> {
    for (const entry of this.store.pending()) await this.schedule(entry);
  }
  private schedule(entry: InboxEntry): Promise<void> {
    const next = this.scheduling.then(() => this.scheduleOne(entry));
    this.scheduling = next.catch(() => undefined);
    return next;
  }
  private async scheduleOne(entry: InboxEntry): Promise<void> {
    if (this.scheduled.has(entry.id) || !this.entries.size) return;
    const raw = entry.raw as unknown as WeixinMessage;
    const record = await this.store.prepareRouted(entry.id, [...this.entries.values()].map(({ workflowId, triggerNodeId, credentialId, entrypointId, command, replyMode }) => ({ workflowId, triggerNodeId, credentialId, entrypointId, command, replyMode })), textOf(raw), raw.context_token);
    if (record.legacy) return;
    if (record.kind === 'control') {
      this.scheduled.add(entry.id);
      this.track((async () => {
        await this.store.markDispatch(record.dispatchId, 'dispatching');
        if (record.replyText) await this.system(record, record.replyText);
        await this.store.markDispatch(record.dispatchId, 'completed');
      })().finally(() => this.scheduled.delete(entry.id)));
      return;
    }
    const subscription = this.entries.get(record.entrypointId);
    // Saved work is never reassigned to another entrypoint or credential during recovery.
    if (!subscription || subscription.credentialId !== record.credentialId || subscription.workflowId !== record.workflowId || subscription.triggerNodeId !== record.triggerNodeId) return;
    this.scheduled.add(entry.id);
    const key = record.sessionId ?? entry.id;
    const previous = this.slots.get(key) ?? Promise.resolve();
    const task = previous.then(() => this.emit(entry, record, subscription)).catch((error) => this.fail(error)).finally(() => {
      this.scheduled.delete(entry.id);
      if (this.slots.get(key) === task) this.slots.delete(key);
    });
    // The slot itself also handles rejection so a failed execution never leaks a promise.
    this.slots.set(key, task);
    this.track(task, subscription);
  }
  private async run(): Promise<void> {
    const signal = this.controller.signal;
    try {
      await this.client.notifyStart(signal).catch(() => undefined);
      await this.schedulePending();
      let failures = 0;
      let unavailable = false;
      let nextWarningAt = 0;
      while (!signal.aborted) {
        let response;
        try {
          response = await this.client.getUpdates(this.store.cursor, signal);
          if (unavailable) this.entries.values().next().value?.context.logger.info('Weixin polling recovered. Shared Trigger listeners are receiving again.');
          failures = 0;
          unavailable = false;
          nextWarningAt = 0;
        }
        catch (error) {
          if (signal.aborted) break;
          // Keep the shared receiver registered: emitError would fan out to every
          // workflow and can cause the host to repeatedly reactivate invalid tokens.
          if (error instanceof WeixinApiError && error.authenticationFailed) {
            // Manual listening is exclusive and should surface invalid credentials
            // immediately in the editor instead of appearing to wait for messages.
            if (this.entries.values().next().value?.context.getMode() === 'manual') throw error;
            unavailable = true;
            failures = 0;
            this.entries.values().next().value?.context.logger.warn('Weixin authentication failed. Polling for all Triggers sharing this bot is paused for one hour before retrying. Run the login script, update the credential, then deactivate all Triggers for this bot and reactivate them to resume immediately.');
            await delay(AUTH_RETRY_MS, undefined, { signal });
            continue;
          }
          if (!(error instanceof WeixinApiError && error.timeout)) {
            failures++;
            unavailable = true;
            if (failures >= 3 && Date.now() >= nextWarningAt) {
              this.entries.values().next().value?.context.logger.warn('Weixin polling is retrying after repeated connection failures. This warning is shared across this bot\'s Triggers and limited to once every five minutes.');
              nextWarningAt = Date.now() + POLL_WARNING_INTERVAL_MS;
            }
            await delay(Math.min(30_000, 1000 * 2 ** Math.min(failures, 5)), undefined, { signal });
          }
          continue;
        }
        const incoming = (response.msgs ?? []).filter((message) => message.message_type === 1 && !message.group_id && message.from_user_id === this.account.ownerUserId);
        const entries = await this.store.ingest(response.get_updates_buf ?? '', incoming.map((message) => ({
          messageId: message.message_id ?? message.item_list?.find((item) => item.msg_id)?.msg_id,
          raw: message as unknown as Record<string, unknown>,
        })));
        for (const entry of entries) await this.schedule(entry);
      }
    } catch (error) { this.fail(error); }
    finally {
      this.controller.abort();
      for (const entry of this.entries.values()) entry.controller.abort();
      await Promise.allSettled([...this.tasks]);
      await this.client.notifyStop().catch(() => undefined);
    }
  }
}

export async function startReceiver(context: ITriggerFunctions, account: Account, options: ReceiverOptions): Promise<() => Promise<void>> {
  validateCommand(options.triggerCommand);
  if (!['immediately', 'respond'].includes(options.replyMode)) throw new Error('Choose Immediately or Using Respond to Weixin Node.');
  const owner = identity(context);
  const key = JSON.stringify([context.getInstanceId(), account.botId]);
  let pending = receivers.get(key);
  if (!pending) {
    pending = openStore(context, account).then((store) => new AccountReceiver(account, owner.credentialId, store));
    receivers.set(key, pending);
    pending.catch(() => { if (receivers.get(key) === pending) receivers.delete(key); });
  }
  const receiver = await pending;
  if (receiver.controller.signal.aborted) throw new Error('The Weixin receiver is stopping or failed. Deactivate its workflows before restarting.');
  if (receiver.account.ownerUserId !== account.ownerUserId || receiver.credentialId !== owner.credentialId || receiver.account.botToken !== account.botToken || receiver.account.baseUrl !== account.baseUrl) {
    throw new Error('Triggers sharing a bot must select the same saved Weixin credential and bound user.');
  }
  if ([...receiver.entries.values()].some((entry) => entry.context.getMode() === 'manual') || (context.getMode() === 'manual' && receiver.entries.size)) {
    throw new Error('Manual listening is exclusive with other listeners for this bot. Stop production workflows or use a separate test account.');
  }
  if ([...receiver.entries.values()].some((entry) => entry.command === options.triggerCommand)) throw new Error('This Trigger Command is already registered for the bot. Choose a unique command.');
  const entrypointId = createHash('sha256').update(JSON.stringify([context.getInstanceId(), owner.workflowId, context.getNode().id])).digest('hex');
  if (receiver.entries.has(entrypointId)) throw new Error('This Weixin entrypoint already has an active listener.');
  const subscription: Subscription = { ...owner, triggerNodeId: context.getNode().id, entrypointId, command: options.triggerCommand, replyMode: options.replyMode, context, options, controller: new AbortController(), tasks: new Set() };
  receiver.entries.set(entrypointId, subscription);
  receiver.start();
  // A later registered workflow may own saved pending records; do not wait for the next long poll.
  void receiver.schedulePending().catch((error) => context.emitError(error));
  return async () => {
    try { await receiver.remove(subscription); }
    finally { if (!receiver.entries.size && receivers.get(key) === pending) receivers.delete(key); }
  };
}
