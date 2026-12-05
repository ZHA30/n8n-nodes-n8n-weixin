import { createCipheriv, createDecipheriv, createHash, randomBytes } from 'node:crypto';
import { basename } from 'node:path';
import { readBoundedBody, WeixinApiError, type FetchLike, type MessageItem, type WeixinClient, type WeixinMessage } from './protocol';

export type MediaType = 'image' | 'voice' | 'file' | 'video';
export interface Attachment {
	type: MediaType;
	fileName?: string;
	size?: string;
	query?: string;
	url?: string;
	key?: string;
	mimeType?: string;
}

export const MEDIA_MAX_BYTES = 100 * 1024 * 1024;
const CDN_ORIGIN = 'https://novac2c.cdn.weixin.qq.com/c2c';

export function extractAttachments(message: WeixinMessage): Attachment[] {
	const result: Attachment[] = [];
	for (const item of message.item_list ?? []) {
		const type = ({ 2: 'image', 3: 'voice', 4: 'file', 5: 'video' } as const)[item.type as 2 | 3 | 4 | 5];
		if (!type) continue;
		const media = item.image_item?.media ?? item.voice_item?.media ?? item.file_item?.media ?? item.video_item?.media;
		const imageKey = type === 'image' ? item.image_item?.aeskey : undefined;
		result.push({
			type,
			...(item.file_item?.file_name ? { fileName: basename(item.file_item.file_name) } : {}),
			...(item.file_item?.len ? { size: item.file_item.len } : {}),
			...(media?.encrypt_query_param ? { query: media.encrypt_query_param } : {}),
			...(media?.full_url ? { url: media.full_url } : {}),
			...(imageKey ? { key: /^[a-f\d]{32}$/i.test(imageKey) ? Buffer.from(imageKey, 'hex').toString('base64') : 'invalid' } : media?.aes_key ? { key: media.aes_key } : {}),
			...(type === 'voice' ? { mimeType: ({ 1: 'audio/L16', 5: 'audio/amr', 6: 'audio/silk', 7: 'audio/mpeg', 8: 'audio/ogg' } as Record<number, string>)[item.voice_item?.encode_type ?? 6] ?? 'application/octet-stream' } : {}),
		});
	}
	return result;
}

export function cdnUrl(fullUrl: string | undefined, operation: 'download' | 'upload', query?: string, filekey?: string): URL {
	if (!fullUrl && !query) throw new WeixinApiError('Attachment download or upload reference is missing.');
	let url: URL;
	try {
		url = new URL(fullUrl || `${CDN_ORIGIN}/${operation}`);
	} catch {
		throw new WeixinApiError('The Weixin CDN address is invalid.');
	}
	if (
		url.protocol !== 'https:' || url.username || url.password || url.port || url.hash ||
		!(url.hostname.endsWith('.weixin.qq.com') || url.hostname.endsWith('.wechat.com'))
	) throw new WeixinApiError('The media address must be a trusted HTTPS Weixin CDN address.');
	if (!fullUrl) {
		url.searchParams.set('encrypted_query_param', query!);
		if (filekey) url.searchParams.set('filekey', filekey);
	}
	return url;
}

export function decodeMediaKey(encoded: string): Buffer {
	const decoded = Buffer.from(encoded, 'base64');
	if (decoded.length === 16) return decoded;
	if (decoded.length === 32 && /^[a-f\d]{32}$/i.test(decoded.toString('ascii'))) return Buffer.from(decoded.toString('ascii'), 'hex');
	throw new WeixinApiError('Attachment encryption key is invalid.');
}

function mediaSignal(signal?: AbortSignal): AbortSignal {
	const deadline = AbortSignal.timeout(120_000);
	return signal ? AbortSignal.any([signal, deadline]) : deadline;
}

function fileMetadata(attachment: Attachment, data: Buffer): { fileName: string; mimeType: string } {
	if (attachment.type === 'voice') {
		const mimeType = attachment.mimeType || 'audio/silk';
		const extension = ({ 'audio/L16': 'pcm', 'audio/amr': 'amr', 'audio/silk': 'silk', 'audio/mpeg': 'mp3', 'audio/ogg': 'ogg' } as Record<string, string>)[mimeType] || 'bin';
		return { fileName: `voice.${extension}`, mimeType };
	}
	if (attachment.type === 'video') return { fileName: 'video.mp4', mimeType: 'video/mp4' };
	if (attachment.type === 'file') {
		const fileName = attachment.fileName ? basename(attachment.fileName) : 'attachment.bin';
		const mimeType = fileName.toLowerCase().endsWith('.pdf') ? 'application/pdf' : 'application/octet-stream';
		return { fileName, mimeType };
	}
	if (data.subarray(0, 8).equals(Buffer.from([137, 80, 78, 71, 13, 10, 26, 10]))) return { fileName: 'image.png', mimeType: 'image/png' };
	if (data.subarray(0, 3).equals(Buffer.from([255, 216, 255]))) return { fileName: 'image.jpg', mimeType: 'image/jpeg' };
	if (/^GIF8[79]a$/.test(data.subarray(0, 6).toString('ascii'))) return { fileName: 'image.gif', mimeType: 'image/gif' };
	if (data.subarray(0, 4).toString('ascii') === 'RIFF' && data.subarray(8, 12).toString('ascii') === 'WEBP') return { fileName: 'image.webp', mimeType: 'image/webp' };
	return { fileName: 'image.bin', mimeType: 'application/octet-stream' };
}

export async function downloadMedia(attachment: Attachment, signal?: AbortSignal, fetchImpl: FetchLike = fetch): Promise<{ data: Buffer; fileName: string; mimeType: string }> {
	if (!attachment || !['image', 'voice', 'file', 'video'].includes(attachment.type)) throw new WeixinApiError('A supported Weixin attachment is required.');
	const key = attachment.key ? decodeMediaKey(attachment.key) : undefined;
	if (!key && attachment.type !== 'image') throw new WeixinApiError('Attachment encryption key is missing.');
	const url = cdnUrl(attachment.url, 'download', attachment.query);
	signal?.throwIfAborted();
	let data: Buffer;
	try {
		const response = await fetchImpl(url, { method: 'GET', redirect: 'error', signal: mediaSignal(signal) });
		if (!response.ok) {
			await response.body?.cancel().catch(() => undefined);
			throw new WeixinApiError(`Weixin media download returned HTTP ${response.status}.`, response.status);
		}
		const bytes = await readBoundedBody(response, MEDIA_MAX_BYTES + (key ? 16 : 0));
		if (key) {
			try {
				const decoder = createDecipheriv('aes-128-ecb', key, null);
				data = Buffer.concat([decoder.update(bytes), decoder.final()]);
			} catch {
				throw new WeixinApiError('Weixin attachment decryption failed.');
			}
		} else data = bytes;
		if (data.length > MEDIA_MAX_BYTES) throw new WeixinApiError('Attachment exceeds the 100 MiB limit.');
	} catch (error) {
		if (error instanceof WeixinApiError) throw error;
		if (signal?.aborted) signal.throwIfAborted();
		throw new WeixinApiError('Weixin attachment download did not complete.');
	}
	return { data, ...fileMetadata(attachment, data) };
}

export async function uploadMedia(client: WeixinClient, type: 'image' | 'file' | 'video', to: string, data: Buffer, fileName: string, signal?: AbortSignal): Promise<MessageItem> {
	client.assertRecipient(to);
	if (!['image', 'file', 'video'].includes(type)) throw new WeixinApiError('Unsupported media upload type.');
	if (data.length > MEDIA_MAX_BYTES) throw new WeixinApiError('Attachment exceeds the 100 MiB limit.');
	signal?.throwIfAborted();
	const key = randomBytes(16);
	const filekey = randomBytes(16).toString('hex');
	const encoder = createCipheriv('aes-128-ecb', key, null);
	const bytes = Buffer.concat([encoder.update(data), encoder.final()]);
	const upload = await client.request<{ upload_full_url?: string; upload_param?: string }>('getuploadurl', {
		filekey, media_type: { image: 1, video: 2, file: 3 }[type], to_user_id: to,
		rawsize: data.length, rawfilemd5: createHash('md5').update(data).digest('hex'), filesize: bytes.length,
		no_need_thumb: true, aeskey: key.toString('hex'),
	}, signal);
	const url = cdnUrl(upload.upload_full_url, 'upload', upload.upload_param, filekey);
	let encryptedQuery: string | null;
	try {
		const response = await client.fetchImpl(url, {
			method: 'POST', headers: { 'Content-Type': 'application/octet-stream' }, body: new Uint8Array(bytes),
			redirect: 'error', signal: mediaSignal(signal),
		});
		encryptedQuery = response.headers.get('x-encrypted-param');
		await response.body?.cancel().catch(() => undefined);
		if (response.status !== 200 || !encryptedQuery) throw new WeixinApiError(`Weixin media upload was not accepted (HTTP ${response.status}).`, response.status);
	} catch (error) {
		if (error instanceof WeixinApiError) throw error;
		if (signal?.aborted) signal.throwIfAborted();
		throw new WeixinApiError('Weixin attachment upload did not complete.');
	}
	const media = { encrypt_query_param: encryptedQuery, aes_key: Buffer.from(key.toString('hex')).toString('base64'), encrypt_type: 1 };
	if (type === 'image') return { type: 2, image_item: { media, mid_size: bytes.length } };
	if (type === 'video') return { type: 5, video_item: { media, video_size: bytes.length } };
	return { type: 4, file_item: { media, file_name: basename(fileName) || 'attachment.bin', len: String(data.length) } };
}
