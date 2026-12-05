import { createHash, randomBytes, randomUUID } from 'node:crypto';
import { chmod, mkdir, open, readFile, rename, unlink } from 'node:fs/promises';
import { join, resolve } from 'node:path';
import { createConversation, isValidEntryCommand, memoryKey, scopeKey } from './conversations';
import type { ControlResult, RoutingState, Conversation } from './conversations';

export type DispatchStatus = 'pending' | 'dispatching' | 'completed' | 'failed' | 'interrupted' | 'skipped';
export type ReplyMode = 'immediately' | 'respond';
export interface StoreOptions {
	root: string;
	botId: string;
	ownerUserId: string;
	retentionMs?: number;
	maxInbox?: number;
}
export interface InboxEntry {
	id: string;
	messageId?: string;
	raw: Record<string, unknown>;
	receivedAt: number;
	prepared?: PreparedEvent;
}
export interface RoutedEntrypoint {
	workflowId: string;
	triggerNodeId: string;
	credentialId: string;
	entrypointId: string;
	command: string;
	replyMode: ReplyMode;
}
export interface PreparedEvent {
	kind: 'message' | 'control';
	dispatchId: string;
	replyReference: string;
	conversation?: Conversation;
	sessionId?: string;
	control?: ControlResult;
	replyText?: string;
}
export interface DispatchRecord extends PreparedEvent {
	entrypointCommand: string;
	selectionRevision: number;
	legacy?: boolean;
	inboxId: string;
	messageId?: string;
	botId: string;
	userId: string;
	workflowId: string;
	triggerNodeId: string;
	credentialId: string;
	entrypointId: string;
	contextToken?: string;
	replyMode: ReplyMode;
	status: DispatchStatus;
	sequence: number;
	createdAt: number;
	expiresAt: number;
	executionId?: string;
	reason?: string;
}
export interface ReplyScope {
	workflowId: string;
	credentialId: string;
	botId: string;
	ownerUserId: string;
	triggerNodeIds: string[];
	executionId: string;
}
export interface ReplyAuthorization {
	allowed: boolean;
	reason?: string;
	record?: DispatchRecord;
}
export interface SendPartOutcome {
	status: 'accepted' | 'failed' | 'unknown';
	messageId?: string;
	reason?: string;
}
export interface ReplyPartResult {
	attemptKey: string;
	clientMessageId: string;
	status: SendPartOutcome['status'] | 'skipped';
	messageId?: string;
	reason?: string;
	reused?: boolean;
}
export interface OutboundRecord extends ReplyPartResult {
	dispatchId: string;
	createdAt: number;
}
export interface AccountState {
	schemaVersion: 2;
	revision: number;
	botId: string;
	ownerUserId: string;
	cursor: string;
	sequence: number;
	inbox: InboxEntry[];
	recent: Array<{ id: string; at: number }>;
	dispatches: DispatchRecord[];
	outbound: OutboundRecord[];
	routing: RoutingState;
}

interface LegacyConversation {
	id: string;
	createdAt: number;
	routeId: string;
	epoch: number;
}
interface LegacyAccountState extends Omit<AccountState, 'schemaVersion' | 'routing' | 'dispatches'> {
	schemaVersion: 1;
	directories: Record<string, { activeId?: string; conversations: LegacyConversation[] }>;
	dispatches: Array<Omit<DispatchRecord, 'selectionRevision' | 'entrypointCommand'>>;
}

const stores = new Map<string, Promise<AccountStore>>();
const DEFAULT_RETENTION = 24 * 60 * 60 * 1000;

/** One immutable commit at a time. This is intentionally a single-process store. */
export class AccountStore {
	readonly path: string;
	private queue: Promise<unknown> = Promise.resolve();
	private state!: AccountState;
	private readonly retentionMs: number;
	private readonly maxInbox: number;
	private closed = false;
	private poisoned = false;
	private constructor(private readonly options: StoreOptions, private readonly registryKey: string) {
		this.path = join(resolve(options.root), `${createHash('sha256').update(options.botId).digest('hex')}.json`);
		this.retentionMs = options.retentionMs ?? DEFAULT_RETENTION;
		this.maxInbox = options.maxInbox ?? 1000;
		if (!options.botId.trim() || !options.ownerUserId.trim()) throw new Error('Bot ID and bound user ID are required.');
		if (!Number.isFinite(this.retentionMs) || this.retentionMs < 60_000 || !Number.isInteger(this.maxInbox) || this.maxInbox < 1) throw new Error('Invalid Weixin store limits.');
	}

	static async open(options: StoreOptions): Promise<AccountStore> {
		const key = join(resolve(options.root), createHash('sha256').update(options.botId).digest('hex'));
		let pending = stores.get(key);
		if (!pending) {
			pending = (async () => { const store = new AccountStore(options, key); await store.load(); return store; })();
			stores.set(key, pending);
			pending.catch(() => { if (stores.get(key) === pending) stores.delete(key); });
		}
		const store = await pending;
		if (store.options.ownerUserId !== options.ownerUserId) throw new Error('The saved Weixin account belongs to a different bound user.');
		return store;
	}

	private async load(): Promise<void> {
		await mkdir(resolve(this.options.root), { recursive: true, mode: 0o700 });
		await chmod(resolve(this.options.root), 0o700);
		try {
			const raw = await readFile(this.path, 'utf8');
			if (Buffer.byteLength(raw) > 32 * 1024 * 1024) throw new Error('Saved Weixin state exceeds the supported size.');
			const parsed = JSON.parse(raw);
			const migrated = parsed.schemaVersion === 1;
			const state = (migrated ? this.migrate(parsed) : parsed) as AccountState;
			if (state.schemaVersion !== 2 || state.botId !== this.options.botId || state.ownerUserId !== this.options.ownerUserId ||
				!Array.isArray(state.inbox) || !Array.isArray(state.dispatches) || !Array.isArray(state.outbound) || !Array.isArray(state.recent) || !state.routing || !state.routing.conversations || !Number.isSafeInteger(state.routing.selectionRevision) ||
				typeof state.cursor !== 'string' || !Number.isSafeInteger(state.revision) || !Number.isSafeInteger(state.sequence)) {
				throw new Error('Invalid saved Weixin state.');
			}
			this.state = state;
			let changed = migrated;
			for (const dispatch of state.dispatches) {
				if (dispatch.status === 'dispatching') { dispatch.status = 'interrupted'; changed = true; }
			}
			await chmod(this.path, 0o600);
			if (migrated) await this.backupLegacy(raw);
			if (changed) await this.persist(state);
		} catch (error) {
			if ((error as NodeJS.ErrnoException).code !== 'ENOENT') throw new Error('Unable to read saved Weixin account state. Inspect or restore the state file before restarting.');
			this.state = {
				schemaVersion: 2, revision: 0, botId: this.options.botId, ownerUserId: this.options.ownerUserId,
				cursor: '', sequence: 0, inbox: [], recent: [], dispatches: [], outbound: [], routing: { selectionRevision: 0, conversations: {} },
			};
			await this.persist(this.state);
		}
	}

	private migrate(legacy: LegacyAccountState): AccountState {
		if (!legacy.directories || typeof legacy.directories !== 'object' || Array.isArray(legacy.directories) ||
			!Array.isArray(legacy.dispatches) || !Array.isArray(legacy.inbox) || !Array.isArray(legacy.outbound) || !Array.isArray(legacy.recent)) throw new Error('Invalid legacy Weixin state.');
		for (const directory of Object.values(legacy.directories)) {
			if (!directory || !Array.isArray(directory.conversations) || directory.conversations.some((item) =>
				!item || typeof item.id !== 'string' || typeof item.routeId !== 'string' || !Number.isFinite(item.createdAt) || !Number.isSafeInteger(item.epoch))) throw new Error('Invalid legacy Weixin conversation directory.');
		}
		for (const record of legacy.dispatches) {
			if (!record || typeof record.dispatchId !== 'string' || typeof record.inboxId !== 'string' || typeof record.replyReference !== 'string' ||
				typeof record.entrypointId !== 'string' || typeof record.workflowId !== 'string' || typeof record.triggerNodeId !== 'string' || typeof record.credentialId !== 'string' ||
				!['pending', 'dispatching', 'completed', 'failed', 'interrupted'].includes(record.status)) throw new Error('Invalid legacy Weixin dispatch.');
		}
		const routing: RoutingState = { selectionRevision: 0, conversations: {} };
		for (const record of legacy.dispatches) {
			if (typeof record.entrypointId !== 'string' || !record.entrypointId) continue;
			const scope = scopeKey([legacy.botId, legacy.ownerUserId, record.entrypointId]);
			const directory = legacy.directories[scope];
			const current = directory?.conversations?.find((item) => item.id === directory.activeId);
			if (current) routing.conversations[record.entrypointId] = {
				id: current.id, createdAt: current.createdAt,
				sessionId: `wx:v1:${scopeKey([scope, current.routeId, current.id, String(current.epoch)])}`,
			};
		}
		// Preserve ownership and references of all previous inbox assignments. They cannot
		// acquire new routing authority merely because a workflow registers after restart.
		const dispatches = legacy.dispatches.map((record) => ({ ...record, legacy: true, selectionRevision: -1, entrypointCommand: '' }));
		return {
			schemaVersion: 2, revision: legacy.revision, botId: legacy.botId, ownerUserId: legacy.ownerUserId,
			cursor: legacy.cursor, sequence: legacy.sequence, inbox: legacy.inbox, recent: legacy.recent,
			outbound: legacy.outbound, routing, dispatches,
		};
	}

	/** Keep the exact v1 bytes before replacing the live snapshot. Never overwrite a backup. */
	private async backupLegacy(raw: string): Promise<void> {
		const backup = `${this.path}.v1.bak`;
		let handle;
		try { handle = await open(backup, 'wx', 0o600); }
		catch (error) {
			if ((error as NodeJS.ErrnoException).code !== 'EEXIST' || await readFile(backup, 'utf8') !== raw) throw new Error('Unable to preserve the original Weixin v1 state backup.');
			await chmod(backup, 0o600);
			const existing = await open(backup, 'r');
			try { await existing.sync(); } finally { await existing.close(); }
		}
		if (handle) {
			try { await handle.writeFile(raw); await handle.sync(); } finally { await handle.close(); }
		}
		const directory = await open(resolve(this.options.root), 'r');
		try { await directory.sync(); } finally { await directory.close(); }
	}

	private async persist(next: AccountState): Promise<void> {
		const payload = JSON.stringify(next);
		if (Buffer.byteLength(payload) > 32 * 1024 * 1024) throw new Error('Weixin account state is full. Review saved state before continuing.');
		const temporary = `${this.path}.${randomBytes(8).toString('hex')}.tmp`;
		let renamed = false;
		try {
			const handle = await open(temporary, 'wx', 0o600);
			try { await handle.writeFile(payload); await handle.sync(); } finally { await handle.close(); }
			await rename(temporary, this.path);
			renamed = true;
			const directory = await open(resolve(this.options.root), 'r');
			try { await directory.sync(); } finally { await directory.close(); }
		} catch {
			// A failed directory sync after rename leaves commit durability unknown. Never keep writing
			// from the old in-memory revision; require an operator restart/review instead.
			if (renamed) this.poisoned = true;
			throw new Error('Unable to persist Weixin account state. Receiving has stopped to preserve the inbox.');
		} finally { await unlink(temporary).catch(() => undefined); }
	}

	/** Do not call a store mutation from this callback; it already owns the writer lane. */
	serialize<T>(callback: () => Promise<T> | T): Promise<T> {
		const operation = this.queue.then(() => {
			if (this.closed || this.poisoned) throw new Error('Weixin account store is unavailable. Restart after reviewing saved state.');
			return callback();
		});
		this.queue = operation.catch(() => undefined);
		return operation;
	}

	private transaction<T>(change: (next: AccountState) => T): Promise<T> {
		return this.serialize(async () => {
			const next = structuredClone(this.state);
			this.clean(next);
			const result = change(next);
			next.revision++;
			await this.persist(next);
			this.state = next;
			return structuredClone(result);
		});
	}

	private clean(state: AccountState): void {
		const now = Date.now();
		const expired = new Set(state.dispatches.filter((record) => record.expiresAt < now && ['completed', 'failed', 'skipped'].includes(record.status)).map((record) => record.dispatchId));
		state.inbox = state.inbox.filter((item) => !item.prepared || !expired.has(item.prepared.dispatchId));
		state.dispatches = state.dispatches.filter((record) => !expired.has(record.dispatchId));
		state.outbound = state.outbound.filter((record) => !expired.has(record.dispatchId));
		state.recent = state.recent.filter((item) => item.at > now - this.retentionMs).slice(-10000);
	}

	get cursor(): string { return this.state.cursor; }
	getInboxEntry(id: string): InboxEntry | undefined {
		const entry = this.state.inbox.find((item) => item.id === id);
		return entry ? structuredClone(entry) : undefined;
	}
	snapshot(): AccountState { return structuredClone(this.state); }
	async close(): Promise<void> { await this.queue; this.closed = true; stores.delete(this.registryKey); }

	ingest(cursor: string, messages: Array<{ messageId?: string; raw: Record<string, unknown> }>): Promise<InboxEntry[]> {
		return this.transaction((next) => {
			const known = new Set([...next.recent.map((item) => item.id), ...next.inbox.flatMap((item) => item.messageId ? [item.messageId] : [])]);
			const added: InboxEntry[] = [];
			for (const message of messages) {
				if (message.messageId && known.has(message.messageId)) continue;
				const unsettled = next.inbox.filter((item) => {
					const status = next.dispatches.find((record) => record.dispatchId === item.prepared?.dispatchId)?.status;
					return status !== 'completed' && status !== 'failed' && status !== 'skipped';
				}).length;
				if (unsettled >= this.maxInbox || next.inbox.length >= 10000) throw new Error('Weixin inbox capacity reached. Review pending or interrupted executions before receiving more messages.');
				const entry: InboxEntry = { id: randomUUID(), ...message, receivedAt: Date.now() };
				next.inbox.push(entry);
				added.push(entry);
				if (message.messageId) { known.add(message.messageId); next.recent.push({ id: message.messageId, at: Date.now() }); }
			}
			if (cursor) next.cursor = cursor;
			return added;
		});
	}

	pending(): InboxEntry[] {
		return structuredClone(this.state.inbox.filter((item) => !item.prepared || this.state.dispatches.find((record) => record.dispatchId === item.prepared?.dispatchId)?.status === 'pending'));
	}

	/** A restart cannot establish that the old n8n writer stopped. New turns using the
	 * same Memory key must remain blocked until explicit review or a reset/new key.
	 */
	blockedSessionIds(): string[] {
		return [...new Set(this.state.dispatches.filter((record) => record.kind === 'message' && record.status === 'interrupted' && record.sessionId).map((record) => record.sessionId!))];
	}

	/** Routing and its system response are committed with the original inbox assignment. */
	prepareRouted(inboxId: string, entries: RoutedEntrypoint[], text: string, contextToken?: string): Promise<DispatchRecord> {
		return this.transaction((next) => {
			const inbox = next.inbox.find((item) => item.id === inboxId);
			if (!inbox) throw new Error('Weixin inbox entry does not exist.');
			if (inbox.prepared) {
				const existing = next.dispatches.find((item) => item.dispatchId === inbox.prepared!.dispatchId);
				if (!existing) throw new Error('Weixin inbox assignment is missing.');
				return existing;
			}
			const commands = new Set<string>();
			const ids = new Set<string>();
			for (const entry of entries) {
				if (!entry.workflowId || !entry.triggerNodeId || !entry.credentialId || !entry.entrypointId || !isValidEntryCommand(entry.command) ||
					!['immediately', 'respond'].includes(entry.replyMode) || commands.has(entry.command) || ids.has(entry.entrypointId)) throw new Error('Invalid or duplicate Weixin entrypoint registration.');
				commands.add(entry.command); ids.add(entry.entrypointId);
			}
			const routing = next.routing;
			let selected = entries.find((item) => item.entrypointId === routing.activeEntrypointId);
			if (routing.activeEntrypointId && !selected) { delete routing.activeEntrypointId; routing.selectionRevision++; }
			const input = text.trim();
			const command = input.startsWith('/') ? input.split(/\s/, 1)[0] : undefined;
			const target = command ? entries.find((item) => item.command === command) : undefined;
			let control: ControlResult | undefined;
			if (target) {
				const changed = routing.activeEntrypointId !== target.entrypointId;
				if (changed) { routing.activeEntrypointId = target.entrypointId; routing.selectionRevision++; }
				selected = target;
				routing.conversations[target.entrypointId] ??= createConversation();
				control = { action: 'select', changed, message: `🔀 Switched to ${target.command}.` };
			} else if (command === '/new' && input !== '/new') {
				control = { action: 'error', changed: false, message: 'Use /new without arguments.' };
			} else if (command && command !== '/new') {
				control = { action: 'error', changed: false, message: 'Unknown command. Use a workflow trigger command or /new.' };
			} else if (!selected) {
				control = { action: 'error', changed: false, message: 'Select a workflow by sending its trigger command.' };
			} else if (command === '/new') {
				routing.conversations[selected.entrypointId] = createConversation();
				routing.selectionRevision++;
				control = { action: 'new', changed: true, message: '🔄 Started a new session.' };
			}
			const conversation = selected ? (routing.conversations[selected.entrypointId] ??= createConversation()) : undefined;
			const now = Date.now();
			const record: DispatchRecord = {
				kind: control ? 'control' : 'message', dispatchId: randomUUID(), replyReference: randomBytes(32).toString('base64url'),
				inboxId, messageId: inbox.messageId, botId: next.botId, userId: next.ownerUserId,
				workflowId: selected?.workflowId ?? '', triggerNodeId: selected?.triggerNodeId ?? '', credentialId: selected?.credentialId ?? '',
				entrypointId: selected?.entrypointId ?? '', entrypointCommand: selected?.command ?? '',
				selectionRevision: routing.selectionRevision, contextToken, replyMode: selected?.replyMode ?? 'respond',
				status: 'pending', sequence: ++next.sequence, createdAt: now, expiresAt: now + this.retentionMs,
				...(conversation ? { conversation, sessionId: memoryKey(scopeKey([next.botId, next.ownerUserId, selected!.entrypointId]), conversation) } : {}),
				...(control ? { control, replyText: control.message } : selected?.replyMode === 'immediately' ? { replyText: '▶️ Workflow was started.' } : {}),
			};
			inbox.prepared = structuredClone(record);
			next.dispatches.push(record);
			return record;
		});
	}

	deactivateEntrypoint(entrypointId: string): Promise<void> {
		return this.transaction((next) => {
			if (next.routing.activeEntrypointId === entrypointId) {
				delete next.routing.activeEntrypointId;
				next.routing.selectionRevision++;
			}
		});
	}

	private currentDispatch(state: AccountState, record: DispatchRecord): boolean {
		return !record.legacy && record.selectionRevision === state.routing.selectionRevision &&
			record.entrypointId === state.routing.activeEntrypointId &&
			!!record.conversation && state.routing.conversations[record.entrypointId]?.id === record.conversation.id;
	}

	isCurrentDispatch(dispatchId: string): boolean {
		const record = this.state.dispatches.find((item) => item.dispatchId === dispatchId);
		return !!record && this.currentDispatch(this.state, record);
	}

	markDispatch(dispatchId: string, status: DispatchStatus, executionId?: string, reason?: string): Promise<void> {
		return this.transaction((next) => {
			const record = next.dispatches.find((item) => item.dispatchId === dispatchId);
			if (!record) throw new Error('Weixin dispatch record does not exist.');
			if (executionId && record.executionId && record.executionId !== executionId) throw new Error('Weixin dispatch belongs to a different execution.');
			if (executionId) record.executionId = executionId;
			record.status = status;
			if (reason) record.reason = reason;
		});
	}

	private checkReference(state: AccountState, reference: string, scope: ReplyScope): ReplyAuthorization {
		const record = state.dispatches.find((item) => item.replyReference === reference);
		if (!record || record.expiresAt < Date.now()) return { allowed: false, reason: 'unknown_or_expired_reference' };
		if (record.botId !== scope.botId || record.userId !== scope.ownerUserId || record.workflowId !== scope.workflowId ||
			record.credentialId !== scope.credentialId || !scope.triggerNodeIds.includes(record.triggerNodeId)) return { allowed: false, reason: 'reply_scope_mismatch' };
		if (!scope.executionId || (record.executionId && record.executionId !== scope.executionId)) return { allowed: false, reason: 'execution_mismatch' };
		return { allowed: true, record };
	}

	private checkReply(state: AccountState, reference: string, scope: ReplyScope): ReplyAuthorization {
		const authority = this.checkReference(state, reference, scope);
		if (!authority.allowed || !authority.record) return authority;
		const record = authority.record;
		if (record.kind === 'control') return { allowed: false, reason: 'control_reply_managed_by_trigger' };
		if (record.kind === 'message' && record.replyMode !== 'respond') return { allowed: false, reason: 'reply_mode_mismatch' };
		if (['failed', 'interrupted', 'completed', 'skipped'].includes(record.status)) return { allowed: false, reason: 'execution_finished' };
		if (!record.contextToken) return { allowed: false, reason: 'missing_context_token' };
		if (!this.currentDispatch(state, record)) return { allowed: false, reason: 'inactive_conversation' };
		return { allowed: true, record };
	}

	/** First authorized Respond binds the dispatch to its n8n execution atomically. */
	authorizeReply(reference: string, scope: ReplyScope): Promise<ReplyAuthorization> {
		return this.transaction((next) => {
			const result = this.checkReply(next, reference, scope);
			if (result.allowed && result.record) result.record.executionId ??= scope.executionId;
			return result;
		});
	}

	/** Downloads are access to the original message's media, not a new reply. They
	 * retain origin/credential/execution checks but do not require an active chat,
	 * reply mode or context token. The consumer must match the requested attachment
	 * to the raw inbox entry identified by the returned record.
	 */
	authorizeDownload(reference: string, scope: ReplyScope): Promise<ReplyAuthorization> {
		return this.transaction((next) => {
			const result = this.checkReference(next, reference, scope);
			if (result.allowed && result.record) result.record.executionId ??= scope.executionId;
			return result;
		});
	}

	/** Persist the send intent, then start HTTP in the same admission lane as control commands.
	 * The network promise is deliberately wrapped in an object so it does not hold the lane.
	 * A retry of the same logical part returns the persisted result, including unknown outcomes.
	 */
	async sendPart(
		reference: string,
		scope: ReplyScope,
		attemptKey: string,
		send: (record: DispatchRecord, clientMessageId: string) => Promise<SendPartOutcome>,
	): Promise<ReplyPartResult> {
		return this.sendAuthorizedPart(attemptKey, (state) => {
			const referenceAuthority = this.checkReference(state, reference, scope);
			const result = referenceAuthority.allowed && referenceAuthority.record && state.outbound.some((item) => item.dispatchId === referenceAuthority.record!.dispatchId && item.attemptKey === attemptKey)
				? referenceAuthority : this.checkReply(state, reference, scope);
			if (result.allowed && result.record) result.record.executionId ??= scope.executionId;
			return result;
		}, send);
	}

	/** System responses have their own durable outbox and never grant business reply authority. */
	sendSystemPart(dispatchId: string, attemptKey: string, send: (record: DispatchRecord, clientMessageId: string) => Promise<SendPartOutcome>): Promise<ReplyPartResult> {
		return this.sendAuthorizedPart(attemptKey, (state) => {
			const record = state.dispatches.find((item) => item.dispatchId === dispatchId);
			if (!record || record.legacy || record.expiresAt < Date.now()) return { allowed: false, reason: 'unknown_or_expired_reference' };
			if (record.kind !== 'control' && record.replyMode !== 'immediately') return { allowed: false, reason: 'reply_mode_mismatch' };
			if (state.outbound.some((item) => item.dispatchId === dispatchId && item.attemptKey === attemptKey)) return { allowed: true, record };
			if (record.kind !== 'control' && !this.currentDispatch(state, record)) return { allowed: false, reason: 'inactive_conversation' };
			if (!record.contextToken) return { allowed: false, reason: 'missing_context_token' };
			if (record.status !== 'pending' && record.status !== 'dispatching') return { allowed: false, reason: 'execution_finished' };
			return { allowed: true, record };
		}, send);
	}

	private async sendAuthorizedPart(
		attemptKey: string,
		authorize: (state: AccountState) => ReplyAuthorization,
		send: (record: DispatchRecord, clientMessageId: string) => Promise<SendPartOutcome>,
	): Promise<ReplyPartResult> {
		if (!attemptKey || attemptKey.length > 2048) throw new Error('A bounded reply attempt key is required.');
		const admitted = await this.serialize(async (): Promise<{ result?: ReplyPartResult; pending?: Promise<SendPartOutcome>; created?: OutboundRecord }> => {
			const next = structuredClone(this.state);
			this.clean(next);
			const authorization = authorize(next);
			if (!authorization.allowed || !authorization.record) return {
				result: { attemptKey, clientMessageId: '', status: 'skipped', reason: authorization.reason },
			};
			const dispatch = authorization.record;
			const existing = next.outbound.find((item) => item.attemptKey === attemptKey && item.dispatchId === dispatch.dispatchId);
			if (existing) return { result: { ...existing, reused: true } };
			if (next.outbound.length >= 20000) throw new Error('Weixin reply history capacity reached. Review saved state before sending more replies.');
			const created: OutboundRecord = {
				attemptKey, clientMessageId: randomUUID(), status: 'unknown', dispatchId: dispatch.dispatchId, createdAt: Date.now(),
			};
			next.outbound.push(created);
			next.revision++;
			await this.persist(next);
			this.state = next;
			let pending: Promise<SendPartOutcome>;
			try { pending = Promise.resolve(send(structuredClone(dispatch), created.clientMessageId)); }
			catch { pending = Promise.resolve({ status: 'unknown', reason: 'request_outcome_unknown' }); }
			// Attach rejection handling before giving up the lane to avoid unhandled rejections.
			pending = pending.catch(() => ({ status: 'unknown' as const, reason: 'request_outcome_unknown' }));
			return { pending, created };
		});
		if (admitted.result) return admitted.result;
		const outcome = await admitted.pending!;
		return this.transaction((next) => {
			const record = next.outbound.find((item) => item.clientMessageId === admitted.created!.clientMessageId);
			if (!record) throw new Error('Weixin reply intent was removed before its result could be recorded.');
			record.status = outcome.status;
			if (outcome.messageId) record.messageId = outcome.messageId;
			if (outcome.reason) record.reason = outcome.reason;
			return record;
		});
	}
}
