import test from 'node:test';
import assert from 'node:assert/strict';
import { bindAccount, createLoginApi, credentialsFromStatus, trustedApiOrigin, LoginError } from '../scripts/login.mjs';
const confirmed = { status: 'confirmed', bot_token: 'fixture-bot-secret', ilink_bot_id: 'fixture-bot', ilink_user_id: 'fixture-user' };
const qr = { qrcode: 'poll-code', qrcode_img_content: 'scan-content' };
const sleep = async () => {};
const signal = () => new AbortController().signal;

test('PIN follows redirect and is sent on the next status call only', async () => {
  const calls = [], states = [];
  const answers = [{ status: 'scaned_but_redirect', redirect_host: 'regional.weixin.qq.com' }, { status: 'confirmed_but_need_verifycode' }, { status: 'scaned' }, confirmed];
  const result = await bindAccount({ api: { getQr: async () => qr, pollQr: async (...args) => { calls.push(args.slice(0, 3)); return answers.shift(); } }, signal: signal(), sleep, onState: async s => states.push(s), waitForPin: async () => '123456' });
  assert.equal(result.botToken, confirmed.bot_token);
  assert.deepEqual(calls.map(r => r[2]), [undefined, undefined, '123456', undefined]);
  assert.equal(calls[1][0], 'https://regional.weixin.qq.com');
  assert.equal(states.at(-1).status, 'confirmed');
  assert.ok(!JSON.stringify(states).includes(confirmed.bot_token));
});

test('expired QR refresh is bounded', async () => {
  let count = 0;
  await assert.rejects(bindAccount({ api: { getQr: async () => { count++; return qr; }, pollQr: async () => ({ status: 'expired' }) }, signal: signal(), sleep }), /expired too many times/);
  assert.equal(count, 3);
});

test('other-owner binding requires real-name approval before QR', async () => {
  const order = []; let polls = 0;
  const result = await bindAccount({ api: {
    getAuthorization: async () => { order.push('auth'); return { data: { bot_spam_ticket: 'a'.repeat(32), auth_url: 'liteapp://realname', expire_time: Date.now() / 1000 + 500 } }; },
    pollAuthorization: async () => { order.push('auth-poll'); return { data: { auth_status: String(polls++ ? 1 : 0) } }; },
    getQr: async ticket => { assert.equal(ticket, 'a'.repeat(32)); order.push('qr'); return qr; }, pollQr: async () => confirmed,
  }, otherOwner: true, signal: signal(), sleep });
  assert.equal(result.ownerUserId, 'fixture-user');
  assert.deepEqual(order, ['auth', 'auth-poll', 'auth-poll', 'qr']);
});

test('real-name denial does not start QR binding and invalid ticket renews only once', async () => {
  let count = 0, qrRequested = false;
  const api = { getAuthorization: async () => { count++; return { bot_spam_ticket: 'b'.repeat(32), auth_url: 'liteapp://auth', expire_time: Date.now() / 1000 + 500 }; }, pollAuthorization: async () => ({ auth_status: 2 }), getQr: async () => { qrRequested = true; } };
  await assert.rejects(bindAccount({ api, otherOwner: true, signal: signal(), sleep }), /denied/);
  assert.equal(qrRequested, false); count = 0;
  api.pollAuthorization = async () => ({ auth_status: 3 });
  await assert.rejects(bindAccount({ api, otherOwner: true, signal: signal(), sleep }), /ticket is invalid/);
  assert.equal(count, 2);
});

test('already-bound and incomplete statuses never produce credentials', async () => {
  await assert.rejects(bindAccount({ api: { getQr: async () => qr, pollQr: async () => ({ status: 'binded_redirect' }) }, signal: signal(), sleep }), /already bound/);
  assert.throws(() => credentialsFromStatus({ ...confirmed, ilink_user_id: '' }), /complete credentials/);
  for (const url of ['http://ilinkai.weixin.qq.com', 'https://attacker.example', 'https://ilinkai.weixin.qq.com:9443', 'https://ilinkai.weixin.qq.com/path']) assert.throws(() => trustedApiOrigin(url), /untrusted/);
});

test('API isolates real-name headers from QR headers and uses poll code', async () => {
  const calls = [];
  const api = createLoginApi({ fetchImpl: async (url, options) => { calls.push({ url: String(url), ...options }); return new Response('{}'); } });
  await api.getAuthorization(); await api.getQr(); await api.pollQr('https://regional.weixin.qq.com', 'a&b', '1234');
  assert.deepEqual(calls[0].headers, { Accept: 'application/json' });
  assert.deepEqual(JSON.parse(calls[1].body), { local_token_list: [] });
  assert.equal(calls[1].headers.Authorization, undefined);
  assert.equal(new URL(calls[2].url).searchParams.get('qrcode'), 'a&b');
  assert.equal(calls[2].headers.AuthorizationType, undefined);
  assert.equal(calls.every(r => r.redirect === 'error'), true);
});

test('untrusted QR redirect stops before a request is made to it', async () => {
  let polls = 0;
  await assert.rejects(bindAccount({ api: { getQr: async () => qr, pollQr: async () => { polls++; return { status: 'scaned_but_redirect', redirect_host: 'weixin.qq.com.attacker.example' }; } }, signal: signal(), sleep }), /untrusted redirect/);
  assert.equal(polls, 1);
});
