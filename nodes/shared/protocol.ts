import { randomBytes } from 'node:crypto';
import { isLosslessNumber, parse } from 'lossless-json';

/** Protocol identity is independent of this package's release number. */
export const PROTOCOL_VERSION = '3.0.0-beta-1/n8n-0.1.0';
export const DEFAULT_API_URL = 'https://ilinkai.weixin.qq.com';
export type FetchLike = typeof fetch;

export interface Account {
	botToken: string;
	botId: string;
	baseUrl?: string;
	ownerUserId: string;
}

export interface CdnMedia {
	encrypt_query_param?: string;
	aes_key?: string;
	full_url?: string;
	encrypt_type?: number;
}

export interface MessageItem {
	type?: number;
	msg_id?: string;
	create_time_ms?: number;
	is_completed?: boolean;
	text_item?: { text?: string };
	image_item?: { media?: CdnMedia; aeskey?: string; mid_size?: number };
	voice_item?: { media?: CdnMedia; text?: string; encode_type?: number; sample_rate?: number; playtime?: number };
	file_item?: { media?: CdnMedia; file_name?: string; len?: string };
	video_item?: { media?: CdnMedia; video_size?: number };
	ref_msg?: { svr_id?: string; title?: string; message_item?: MessageItem; partial_text?: unknown };
}

export interface WeixinMessage {
	message_id?: string;
	from_user_id?: string;
	to_user_id?: string;
	group_id?: string;
	message_type?: number;
	message_state?: number;
	create_time_ms?: number;
	context_token?: string;
	item_list?: MessageItem[];
}

export interface UpdatesResponse {
	msgs?: WeixinMessage[];
	get_updates_buf?: string;
	longpolling_timeout_ms?: number;
}

export interface SendResponse {
	message_id?: string;
}

/** Safe to surface in execution data; upstream bodies, URLs and tokens are excluded. */
export class WeixinApiError extends Error {
	readonly expired: boolean;
	readonly authenticationFailed: boolean;
	constructor(
		message: string,
		readonly code?: number,
		readonly outcome: 'failed' | 'unknown' = 'failed',
		readonly timeout = false,
	) {
		super(message);
		this.name = 'WeixinApiError';
		this.expired = code === -14;
		this.authenticationFailed = this.expired || code === 401 || code === 403;
	}
}

const ID_FIELDS = new Set(['message_id', 'msg_id', 'svr_id']);

export function parseProtocolJson<T>(text: string): T {
	try {
		return parse(text, (key, value: unknown) => {
			if (!isLosslessNumber(value)) return value;
			return ID_FIELDS.has(key) ? value.toString() : Number(value.toString());
		}) as T;
	} catch {
		throw new WeixinApiError('Weixin returned an invalid JSON response.');
	}
}

export function apiOrigin(value = DEFAULT_API_URL): string {
	let url: URL;
	try {
		url = new URL(value);
	} catch {
		throw new WeixinApiError('API Base URL must be a valid HTTPS Weixin address.');
	}
	if (
		url.protocol !== 'https:' || !url.hostname.endsWith('.weixin.qq.com') ||
		url.port || url.username || url.password || url.search || url.hash ||
		(url.pathname !== '/' && url.pathname !== '')
	) throw new WeixinApiError('API Base URL must be an HTTPS origin under weixin.qq.com.');
	return url.origin;
}

/** Read a bounded body, including responses which do not advertise Content-Length. */
export async function readBoundedBody(response: Response, limit: number): Promise<Buffer> {
	if (Number(response.headers.get('content-length')) > limit) {
		await response.body?.cancel().catch(() => undefined);
		throw new WeixinApiError('Weixin response exceeds the configured size limit.');
	}
	if (!response.body) return Buffer.alloc(0);
	const reader = response.body.getReader();
	const chunks: Buffer[] = [];
	let length = 0;
	try {
		for (;;) {
			const next = await reader.read();
			if (next.done) break;
			length += next.value.byteLength;
			if (length > limit) throw new WeixinApiError('Weixin response exceeds the configured size limit.');
			chunks.push(Buffer.from(next.value));
		}
		return Buffer.concat(chunks, length);
	} finally {
		await reader.cancel().catch(() => undefined);
		reader.releaseLock();
	}
}

const OPERATIONS = new Set([
	'getupdates', 'sendmessage', 'getuploadurl',
	'msg/notifystart', 'msg/notifystop',
]);

function object(value: unknown): value is Record<string, unknown> {
	return typeof value === 'object' && value !== null && !Array.isArray(value);
}

function validItem(value: unknown, depth = 0): boolean {
	if (!object(value) || depth > 8) return false;
	if (value.type !== undefined && typeof value.type !== 'number') return false;
	for (const key of ['text_item', 'image_item', 'voice_item', 'file_item', 'video_item']) {
		const content = value[key];
		if (content === undefined) continue;
		if (!object(content)) return false;
		for (const field of ['text', 'aeskey', 'file_name', 'len']) {
			if (content[field] !== undefined && typeof content[field] !== 'string') return false;
		}
		if (content.media !== undefined) {
			if (!object(content.media)) return false;
			for (const field of ['encrypt_query_param', 'aes_key', 'full_url']) {
				if (content.media[field] !== undefined && typeof content.media[field] !== 'string') return false;
			}
		}
	}
	if (value.ref_msg !== undefined) {
		if (!object(value.ref_msg)) return false;
		if (value.ref_msg.message_item !== undefined && !validItem(value.ref_msg.message_item, depth + 1)) return false;
	}
	return true;
}

function validMessage(value: unknown): boolean {
	if (!object(value)) return false;
	for (const field of ['message_id', 'from_user_id', 'to_user_id', 'group_id', 'context_token']) {
		if (value[field] !== undefined && typeof value[field] !== 'string') return false;
	}
	return value.item_list === undefined || (Array.isArray(value.item_list) && value.item_list.every((item) => validItem(item)));
}

export class WeixinClient {
	private readonly origin: string;
	private pollTimeout = 35_000;

	constructor(readonly account: Account, readonly fetchImpl: FetchLike = fetch) {
		this.origin = apiOrigin(account.baseUrl?.trim() || undefined);
		if (!account.botToken?.trim() || !account.botId?.trim() || !account.ownerUserId?.trim()) {
			throw new WeixinApiError('Configure Bot Token, Bot ID and Bound User ID using the login script.');
		}
	}

	assertRecipient(to: string): void {
		if (to !== this.account.ownerUserId.trim()) {
			throw new WeixinApiError('The reply recipient must match the credential-bound user.');
		}
	}

	async request<T>(operation: string, body: object, signal?: AbortSignal, timeout = 15_000): Promise<T> {
		if (!OPERATIONS.has(operation)) throw new WeixinApiError('Unsupported Weixin API operation.');
		signal?.throwIfAborted();
		const write = operation === 'sendmessage';
		const deadline = AbortSignal.timeout(Math.max(1_000, Math.min(timeout, 120_000)));
		let response: Response;
		let text: string;
		try {
			response = await this.fetchImpl(new URL(`/ilink/bot/${operation}`, this.origin), {
				method: 'POST',
				headers: {
					'Content-Type': 'application/json',
					AuthorizationType: 'ilink_bot_token',
					Authorization: `Bearer ${this.account.botToken}`,
					'X-WECHAT-UIN': Buffer.from(String(randomBytes(4).readUInt32BE())).toString('base64'),
					'iLink-App-Id': 'bot',
					'iLink-App-ClientVersion': '196608',
				},
				body: JSON.stringify({ ...body, base_info: { channel_version: PROTOCOL_VERSION, bot_agent: 'n8n-weixin/0.1.0' } }),
				redirect: 'error',
				signal: signal ? AbortSignal.any([signal, deadline]) : deadline,
			});
			if (!response.ok) {
				await response.body?.cancel().catch(() => undefined);
				throw new WeixinApiError(
					`Weixin ${operation} returned HTTP ${response.status}.`, response.status,
					write && response.status >= 500 ? 'unknown' : 'failed',
				);
			}
			text = (await readBoundedBody(response, 16 * 1024 * 1024)).toString('utf8');
		} catch (error) {
			if (error instanceof WeixinApiError) {
				if (write && error.code === undefined) throw new WeixinApiError(error.message, undefined, 'unknown');
				throw error;
			}
			if (signal?.aborted && !write) signal.throwIfAborted();
			throw new WeixinApiError(
				deadline.aborted ? `Weixin ${operation} timed out.` : `Weixin ${operation} request did not complete.`,
				undefined, write ? 'unknown' : 'failed', deadline.aborted,
			);
		}
		let result: T & { ret?: number; errcode?: number };
		try {
			result = parseProtocolJson(text);
			if (!result || typeof result !== 'object' || Array.isArray(result)) throw new Error();
		} catch {
			throw new WeixinApiError(`Weixin ${operation} returned an invalid response.`, undefined, write ? 'unknown' : 'failed');
		}
		const errors = [result.ret, result.errcode].filter((code): code is number => typeof code === 'number' && code !== 0);
		const code = errors.includes(-14) ? -14 : errors[0];
		if (code !== undefined) {
			throw new WeixinApiError(
				code === -14 ? 'Weixin account session expired. Run the login script and update the credential.' : `Weixin ${operation} was rejected (${code}).`,
				code,
			);
		}
		return result;
	}

	async getUpdates(cursor: string, signal?: AbortSignal): Promise<UpdatesResponse> {
		const response = await this.request<UpdatesResponse>('getupdates', { get_updates_buf: cursor }, signal, this.pollTimeout);
		if (typeof response.longpolling_timeout_ms === 'number' && Number.isFinite(response.longpolling_timeout_ms)) {
			this.pollTimeout = Math.max(1_000, Math.min(response.longpolling_timeout_ms, 60_000));
		}
		if (response.msgs !== undefined && (!Array.isArray(response.msgs) || !response.msgs.every(validMessage))) throw new WeixinApiError('Weixin returned an invalid message list.');
		if (response.get_updates_buf !== undefined && typeof response.get_updates_buf !== 'string') throw new WeixinApiError('Weixin returned an invalid updates cursor.');
		return response;
	}

	async sendText(to: string, text: string, contextToken: string, clientId: string, signal?: AbortSignal): Promise<SendResponse> {
		if (!text.trim()) throw new WeixinApiError('Reply text must not be empty.');
		return this.sendItem(to, { type: 1, text_item: { text } }, contextToken, clientId, signal);
	}

	async sendItem(to: string, item: MessageItem, contextToken: string, clientId: string, signal?: AbortSignal): Promise<SendResponse> {
		this.assertRecipient(to);
		if (!contextToken?.trim()) throw new WeixinApiError('The received message has no reply context token.');
		if (!clientId?.trim()) throw new WeixinApiError('A client message ID is required.');
		return this.request<SendResponse>('sendmessage', {
			msg: { from_user_id: '', to_user_id: to, client_id: clientId, message_type: 2, message_state: 2, context_token: contextToken, item_list: [item] },
		}, signal);
	}

	notifyStart(signal?: AbortSignal): Promise<object> {
		return this.request('msg/notifystart', {}, signal);
	}

	notifyStop(signal?: AbortSignal): Promise<object> {
		return this.request('msg/notifystop', {}, signal);
	}
}
