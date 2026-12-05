const test = require('node:test');
const assert = require('node:assert/strict');
const { createCipheriv, createDecipheriv } = require('node:crypto');
const { WeixinClient, WeixinApiError, parseProtocolJson, apiOrigin, readBoundedBody } = require('../dist/nodes/shared/protocol');
const { uploadMedia, downloadMedia, extractAttachments, cdnUrl, MEDIA_MAX_BYTES } = require('../dist/nodes/shared/media');

const account = { botToken: 'test-bot-secret', botId: 'bot', ownerUserId: 'peer@im.wechat' };
const json = (value, init) => new Response(JSON.stringify(value), init);

test('lossless IDs include nested quote svr_id while timestamps remain numbers', () => {
	const result = parseProtocolJson('{"message_id":18446744073709551600,"create_time_ms":123,"item_list":[{"msg_id":18446744073709551601,"ref_msg":{"svr_id":18446744073709551602}}]}');
	assert.equal(result.message_id, '18446744073709551600');
	assert.equal(result.item_list[0].msg_id, '18446744073709551601');
	assert.equal(result.item_list[0].ref_msg.svr_id, '18446744073709551602');
	assert.equal(result.create_time_ms, 123);
});

test('only trusted HTTPS API origins and CDN destinations can receive requests', () => {
	for (const url of ['http://ilinkai.weixin.qq.com', 'https://weixin.qq.com.evil.example', 'https://user:pass@ilinkai.weixin.qq.com', 'https://ilinkai.weixin.qq.com:8443', 'https://ilinkai.weixin.qq.com/other']) {
		assert.throws(() => apiOrigin(url), WeixinApiError);
	}
	for (const url of ['http://cdn.weixin.qq.com/file', 'https://cdn.example/file', 'https://cdn.weixin.qq.com@evil.example/file']) assert.throws(() => cdnUrl(url, 'download'));
	assert.equal(cdnUrl(undefined, 'download', 'a+b&c').searchParams.get('encrypted_query_param'), 'a+b&c');
});

test('poll requests carry cursor, own protocol identity and bounded dynamic deadlines', async () => {
	const calls = [];
	const client = new WeixinClient(account, async (url, options) => {
		calls.push({ url, options });
		return json({ ret: 0, get_updates_buf: 'next', msgs: [], longpolling_timeout_ms: 9999999 });
	});
	const result = await client.getUpdates('cursor');
	assert.equal(result.get_updates_buf, 'next');
	const body = JSON.parse(calls[0].options.body);
	assert.equal(body.get_updates_buf, 'cursor');
	assert.equal(body.base_info.channel_version, '3.0.0-beta-1/n8n-0.1.0');
	assert.equal(calls[0].options.headers.Authorization, 'Bearer test-bot-secret');
	assert.equal(calls[0].options.redirect, 'error');
	assert.equal(Buffer.from(calls[0].options.headers['X-WECHAT-UIN'], 'base64').toString().match(/^\d+$/) !== null, true);
	assert.equal(client.pollTimeout, 60000);
});

test('external cancellation exits polling and send failures do not retry', async () => {
	const controller = new AbortController();
	controller.abort();
	let calls = 0;
	const client = new WeixinClient(account, async () => { calls++; throw new Error('URL has a secret'); });
	await assert.rejects(client.getUpdates('', controller.signal), { name: 'AbortError' });
	assert.equal(calls, 0);
	await assert.rejects(client.sendText(account.ownerUserId, 'hi', 'ctx', 'client-id'), (error) => {
		assert.equal(error.outcome, 'unknown');
		assert.equal(error.message.includes('secret'), false);
		return true;
	});
	assert.equal(calls, 1);
});

test('malformed message payloads are rejected before callers can advance their cursor', async () => {
	for (const msgs of [[null], [{ from_user_id: 42 }], [{ item_list: ['bad'] }], [{ item_list: [{ type: 1, text_item: { text: {} } }] }]]) {
		const client = new WeixinClient(account, async () => json({ ret: 0, get_updates_buf: 'next', msgs }));
		await assert.rejects(client.getUpdates('previous'), /invalid message list/);
	}
});

test('send validates recipient and context, constructs a final bot message', async () => {
	let body;
	const client = new WeixinClient(account, async (url, options) => { body = JSON.parse(options.body); return json({ ret: 0, message_id: 'server-id' }); });
	await assert.rejects(client.sendText('different-user', 'hello', 'ctx', 'client-id'));
	await assert.rejects(client.sendText(account.ownerUserId, 'hello', '', 'client-id'));
	assert.equal(body, undefined);
	const result = await client.sendText(account.ownerUserId, 'hello', 'ctx', 'client-id');
	assert.equal(result.message_id, 'server-id');
	assert.deepEqual(body.msg, { from_user_id: '', to_user_id: account.ownerUserId, client_id: 'client-id', message_type: 2, message_state: 2, context_token: 'ctx', item_list: [{ type: 1, text_item: { text: 'hello' } }] });
});

test('expired codes win across both fields and safe errors exclude upstream details', async () => {
	const client = new WeixinClient(account, async () => json({ ret: 9, errcode: -14, errmsg: 'test-bot-secret' }));
	await assert.rejects(client.getUpdates(''), (error) => error.expired && error.code === -14 && !error.message.includes(account.botToken));
	for (const status of [400, 503]) {
		const failing = new WeixinClient(account, async () => new Response('secret', { status }));
		await assert.rejects(failing.sendText(account.ownerUserId, 'hi', 'ctx', 'cid'), (error) => error.outcome === (status >= 500 ? 'unknown' : 'failed'));
	}
	const empty = new WeixinClient(account, async () => new Response(''));
	await assert.rejects(empty.sendText(account.ownerUserId, 'hi', 'ctx', 'cid'), (error) => error.outcome === 'unknown');
});

test('bounded body checks streaming responses and cancels oversized bodies', async () => {
	let cancelled = false;
	const response = new Response(new ReadableStream({ start(controller) { controller.enqueue(new Uint8Array(12)); }, cancel() { cancelled = true; } }));
	await assert.rejects(readBoundedBody(response, 10), /size limit/);
	assert.equal(cancelled, true);
	const declared = new Response('x', { headers: { 'content-length': String(MEDIA_MAX_BYTES + 100) } });
	await assert.rejects(downloadMedia({ type: 'image', url: 'https://cdn.weixin.qq.com/image' }, undefined, async () => declared), /size limit/);
});

test('download decrypts both key encodings and image plaintext with truthful MIME', async () => {
	const key = Buffer.from('0123456789abcdef');
	const plaintext = Buffer.concat([Buffer.from([137, 80, 78, 71, 13, 10, 26, 10]), Buffer.from('image content')]);
	const encrypt = createCipheriv('aes-128-ecb', key, null);
	const encrypted = Buffer.concat([encrypt.update(plaintext), encrypt.final()]);
	for (const encoded of [key.toString('base64'), Buffer.from(key.toString('hex')).toString('base64')]) {
		const result = await downloadMedia({ type: 'image', query: 'q', key: encoded }, undefined, async () => new Response(encrypted));
		assert.deepEqual(result.data, plaintext);
		assert.equal(result.mimeType, 'image/png');
	}
	const plain = await downloadMedia({ type: 'image', query: 'q' }, undefined, async () => new Response(plaintext));
	assert.deepEqual(plain.data, plaintext);
	await assert.rejects(downloadMedia({ type: 'file', query: 'q' }), /key is missing/);
	await assert.rejects(downloadMedia({ type: 'image', query: 'q', key: 'bad' }), /key is invalid/);
});

test('attachment extraction retains incomplete references and prefers image hex key', () => {
	const attachments = extractAttachments({ item_list: [
		{ type: 2, image_item: { aeskey: '00000000000000000000000000000000', media: { aes_key: 'wrong', full_url: 'https://cdn.weixin.qq.com/i' } } },
		{ type: 4, file_item: { file_name: '../report.pdf', len: '123' } },
		{ type: 3, voice_item: { encode_type: 7, media: { encrypt_query_param: 'q' } } },
	] });
	assert.equal(attachments[0].key, Buffer.alloc(16).toString('base64'));
	assert.equal(attachments[1].fileName, 'report.pdf');
	assert.equal(attachments[1].query, undefined);
	assert.equal(attachments[2].mimeType, 'audio/mpeg');
});

test('media upload validates metadata and ciphertext, returns reference without sending', async () => {
	const bytes = Buffer.from('file contents');
	let metadata;
	let calls = 0;
	const client = new WeixinClient(account, async (url, options) => {
		calls++;
		if (String(url).includes('/getuploadurl')) {
			metadata = JSON.parse(options.body);
			return json({ upload_param: 'upload-query' });
		}
		assert.equal(options.headers.Authorization, undefined);
		assert.equal(options.redirect, 'error');
		const decoder = createDecipheriv('aes-128-ecb', Buffer.from(metadata.aeskey, 'hex'), null);
		assert.deepEqual(Buffer.concat([decoder.update(options.body), decoder.final()]), bytes);
		return new Response('', { headers: { 'x-encrypted-param': 'download-query' } });
	});
	const item = await uploadMedia(client, 'file', account.ownerUserId, bytes, '../report.txt');
	assert.equal(calls, 2);
	assert.equal(metadata.media_type, 3);
	assert.equal(metadata.rawsize, bytes.length);
	assert.equal(metadata.no_need_thumb, true);
	assert.equal(item.file_item.file_name, 'report.txt');
	assert.equal(item.file_item.len, String(bytes.length));
	assert.equal(item.file_item.media.encrypt_query_param, 'download-query');
	assert.equal(Buffer.from(item.file_item.media.aes_key, 'base64').toString(), metadata.aeskey);
});

test('CDN redirects, bad upload response, and network diagnostics cannot leak references', async () => {
	let calls = 0;
	const client = new WeixinClient(account, async (url) => {
		calls++;
		return String(url).includes('/getuploadurl') ? json({ upload_full_url: 'https://evil.example/?secret=token' }) : new Response('');
	});
	await assert.rejects(uploadMedia(client, 'image', account.ownerUserId, Buffer.from('x'), 'x.png'), (error) => !error.message.includes('secret'));
	assert.equal(calls, 1);
	await assert.rejects(downloadMedia({ type: 'image', query: 'private' }, undefined, async () => { throw new Error('private'); }), (error) => !error.message.includes('private'));
});
