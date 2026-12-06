const test = require('node:test');
const assert = require('node:assert/strict');
const { setImmediate: immediate } = require('node:timers/promises');
const host = require('../dist/nodes/shared/host');
const { startReceiver } = require('../dist/nodes/shared/runtime');

const HOUR = 60 * 60 * 1000;
const account = { botToken: 'secret', botId: 'bot', ownerUserId: 'owner' };
const options = { triggerCommand: '/one', replyMode: 'respond', downloadAttachments: false, includeRaw: false };
const flush = async () => { for (let i = 0; i < 4; i++) await immediate(); };

async function setup(t, responses, ingestError, mode = 'trigger') {
  t.mock.timers.enable({ apis: ['setTimeout', 'Date'], now: 1000000 });
  const warnings = [], infos = [], errors = [], polls = [], ingested = [];
  const store = {
    cursor: 'saved-cursor', pending: () => [], deactivateEntrypoint: async () => {},
    ingest: async (cursor, messages) => {
      if (ingestError) throw ingestError;
      ingested.push({ cursor, messages }); store.cursor = cursor; return [];
    },
  };
  t.mock.method(host, 'openStore', async () => store);
  t.mock.method(globalThis, 'fetch', async (url, request) => {
    if (!String(url).endsWith('/getupdates')) return Response.json({ ret: 0 });
    polls.push(JSON.parse(request.body));
    const response = responses.shift();
    if (response instanceof Error) throw response;
    if (response) return response;
    return new Promise((_, reject) => {
      if (request.signal.aborted) reject(request.signal.reason);
      else request.signal.addEventListener('abort', () => reject(request.signal.reason), { once: true });
    });
  });
  const context = (id) => ({
    getInstanceId: () => t.name,
    getWorkflow: () => ({ id }),
    getNode: () => ({ id, credentials: { n8nWeixinApi: { id: 'credential' } } }),
    getMode: () => mode,
    logger: { warn: (message) => warnings.push(message), info: (message) => infos.push(message) },
    emitError: (error) => errors.push(error),
  });
  const closes = [];
  t.after(async () => { for (const close of closes) await close(); });
  const add = async (id) => {
    const close = await startReceiver(context(id), account, { ...options, triggerCommand: `/${id}` });
    closes.push(close);
    return close;
  };
  await add('one');
  if (mode !== 'manual') await add('two');
  await flush();
  return { warnings, infos, errors, polls, ingested, add, closes };
}

for (const failure of ['expired', 401, 403]) {
  test(`shared receiver pauses authentication failure ${failure} without workflow error fan-out`, async (t) => {
    const rejected = () => failure === 'expired' ? Response.json({ ret: -14 }) : new Response('', { status: failure });
    const state = await setup(t, [rejected(), rejected(), Response.json({ ret: 0, msgs: [], get_updates_buf: 'next' })]);
    assert.equal(state.polls.length, 1);
    assert.equal(state.warnings.length, 1);
    assert.deepEqual(state.errors, []);
    assert.deepEqual(state.ingested, []);
    await state.add('three');
    await state.closes.shift()(); // Removing one listener must not cancel the shared cooldown.
    t.mock.timers.tick(HOUR - 1);
    await flush();
    assert.equal(state.polls.length, 1);
    assert.equal(state.warnings.length, 1);
    t.mock.timers.tick(1);
    await flush();
    assert.equal(state.polls.length, 2);
    assert.equal(state.warnings.length, 2);
    assert.equal(state.polls[1].get_updates_buf, 'saved-cursor');
    t.mock.timers.tick(HOUR);
    await flush();
    assert.equal(state.polls.length, 4); // Recovery, then the next pending long poll.
    assert.equal(state.polls[3].get_updates_buf, 'next');
    assert.equal(state.infos.length, 1);
    assert.deepEqual(state.errors, []);
  });
}

test('network retries share rate-limited warnings and recover without workflow errors', async (t) => {
  const failures = Array.from({ length: 30 }, () => new Error('private network diagnostics'));
  const state = await setup(t, [...failures, Response.json({ ret: 0, msgs: [], get_updates_buf: 'next' })]);
  for (let i = 0; i < 30; i++) {
    t.mock.timers.tick(30000);
    await flush();
  }
  assert.equal(state.polls.length, 32);
  assert.equal(state.warnings.length, 3);
  assert.equal(state.infos.length, 1);
  assert.deepEqual(state.errors, []);
  assert.equal(state.warnings.some((message) => message.includes('private')), false);
});

test('store failures still stop the receiver and notify every active workflow', async (t) => {
  const failure = new Error('Unable to persist Weixin account state.');
  const state = await setup(t, [Response.json({ ret: 0, msgs: [], get_updates_buf: 'next' })], failure);
  assert.equal(state.polls.length, 1);
  assert.deepEqual(state.errors, [failure, failure]);
  t.mock.timers.tick(HOUR);
  await flush();
  assert.equal(state.polls.length, 1);
});

test('manual listening surfaces invalid credentials immediately in the editor', async (t) => {
  const state = await setup(t, [Response.json({ ret: -14 })], undefined, 'manual');
  assert.equal(state.errors.length, 1);
  assert.equal(state.errors[0].expired, true);
  assert.equal(state.warnings.length, 0);
  t.mock.timers.tick(HOUR);
  await flush();
  assert.equal(state.polls.length, 1);
});

test('deactivating all subscribers cancels cooldown and permits immediate credential replacement', async (t) => {
  const state = await setup(t, [Response.json({ ret: -14 })]);
  for (const close of state.closes.splice(0)) await close();
  const context = {
    getInstanceId: () => t.name, getWorkflow: () => ({ id: 'one' }),
    getNode: () => ({ id: 'one', credentials: { n8nWeixinApi: { id: 'credential' } } }),
    getMode: () => 'trigger', logger: { warn() {}, info() {} }, emitError: (error) => state.errors.push(error),
  };
  state.closes.push(await startReceiver(context, { ...account, botToken: 'replacement' }, options));
  await flush();
  assert.equal(state.polls.length, 2);
  assert.deepEqual(state.errors, []);
});
