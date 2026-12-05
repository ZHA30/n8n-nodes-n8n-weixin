#!/usr/bin/env node
import { randomBytes } from 'node:crypto';
import { createInterface } from 'node:readline/promises';
import { setTimeout as delay } from 'node:timers/promises';
import { pathToFileURL } from 'node:url';

// Login protocol
export const API_ORIGIN = 'https://ilinkai.weixin.qq.com';
export const PROTOCOL_VERSION = '3.0.0-beta-1/n8n-weixin-0.1.0';

export class LoginError extends Error {}

export function trustedApiOrigin(value) {
  let url;
  try { url = new URL(value); } catch { throw new LoginError('Weixin returned an invalid API address.'); }
  if (url.protocol !== 'https:' || url.port || url.username || url.password ||
      !url.hostname.endsWith('.weixin.qq.com') || url.pathname !== '/' || url.search || url.hash) {
    throw new LoginError('Weixin returned an untrusted API address.');
  }
  return url.origin;
}

export function credentialsFromStatus(status) {
  for (const key of ['bot_token', 'ilink_bot_id', 'ilink_user_id']) {
    if (typeof status[key] !== 'string' || !status[key].trim()) {
      throw new LoginError('Binding was confirmed without complete credentials. Please start again.');
    }
  }
  return {
    botToken: status.bot_token,
    botId: status.ilink_bot_id,
    baseUrl: trustedApiOrigin(status.baseurl || API_ORIGIN),
    ownerUserId: status.ilink_user_id,
  };
}

/** The only network boundary. Never includes remote bodies/URLs in errors. */
export function createLoginApi({ fetchImpl = globalThis.fetch } = {}) {
  async function json(url, { method = 'GET', body, signal, timeout = 10_000, realname = false } = {}) {
    const headers = realname ? { Accept: 'application/json' } : {
      'iLink-App-Id': 'bot', 'iLink-App-ClientVersion': String(3 * 65536),
    };
    if (body) Object.assign(headers, {
      'Content-Type': 'application/json', AuthorizationType: 'ilink_bot_token',
      'X-WECHAT-UIN': Buffer.from(String(randomBytes(4).readUInt32BE())).toString('base64'),
    });
    try {
      const response = await fetchImpl(url, {
        method, headers, body: body ? JSON.stringify(body) : undefined,
        signal: signal ? AbortSignal.any([signal, AbortSignal.timeout(timeout)]) : AbortSignal.timeout(timeout),
        redirect: 'error',
      });
      if (!response.ok || !response.body) {
        await response.body?.cancel();
        throw new LoginError('Weixin login request failed. Please retry.');
      }
      const chunks = []; let bytes = 0;
      for await (const chunk of response.body) {
        bytes += chunk.byteLength;
        if (bytes > 1024 * 1024) throw new LoginError('Weixin login response was too large.');
        chunks.push(Buffer.from(chunk));
      }
      const result = JSON.parse(Buffer.concat(chunks).toString('utf8'));
      if (!result || typeof result !== 'object' || Array.isArray(result)) throw new LoginError('Weixin login response was invalid.');
      if (!realname && (result.ret || result.errcode)) throw new LoginError('Weixin rejected the login request. Please retry.');
      return result;
    } catch (error) {
      signal?.throwIfAborted();
      if (error instanceof LoginError) throw error;
      throw new LoginError('Weixin login request failed. Check your connection and retry.');
    }
  }
  function realname(step, ticket, signal) {
    const url = new URL('/security/acct/botrealnameverifycgi', 'https://weixin110.qq.com');
    url.searchParams.set('step', step);
    if (ticket) url.searchParams.set('bot_spam_ticket', ticket);
    else url.searchParams.set('plugin_version', PROTOCOL_VERSION);
    return json(url, { realname: true, signal });
  }
  return {
    getAuthorization: (signal) => realname('get_auth_url', undefined, signal),
    pollAuthorization: (ticket, signal) => realname('query_auth_result', ticket, signal),
    getQr(ticket, signal) {
      const url = new URL('/ilink/bot/get_bot_qrcode?bot_type=3', API_ORIGIN);
      return json(url, { method: 'POST', body: { local_token_list: [], ...(ticket ? { bot_spam_ticket: ticket } : {}) }, signal });
    },
    pollQr(origin, qrcode, pin, signal) {
      const url = new URL('/ilink/bot/get_qrcode_status', trustedApiOrigin(origin));
      url.searchParams.set('qrcode', qrcode);
      if (pin) url.searchParams.set('verify_code', pin);
      return json(url, { signal, timeout: 35_000 });
    },
  };
}

const unwrap = (value) => value?.data && typeof value.data === 'object' ? value.data : value;

/** Binding state machine shared with the terminal UI. */
export async function bindAccount({
  api = createLoginApi(), otherOwner = false, signal, onState = () => {}, waitForPin,
  sleep = (ms) => delay(ms, undefined, { signal }), now = Date.now,
}) {
  let ticket; let ticketExpires = Infinity;
  if (otherOwner) {
    let invalidTickets = 0;
    while (true) {
      signal?.throwIfAborted();
      const auth = unwrap(await api.getAuthorization(signal));
      if (!/^[a-f0-9]{32}$/i.test(auth?.bot_spam_ticket || '') ||
          typeof auth?.auth_url !== 'string' || !auth.auth_url.trim() ||
          !Number.isFinite(Number(auth.expire_time)) || Number(auth.expire_time) * 1000 <= now()) {
        throw new LoginError('Unable to obtain real-name authorization. Please start again.');
      }
      ticket = auth.bot_spam_ticket;
      ticketExpires = Number(auth.expire_time) * 1000;
      const deadline = Math.min(now() + 480_000, ticketExpires);
      await onState({ status: 'authorization', qrContent: auth.auth_url,
        message: 'Scan with the authorizing owner’s Weixin account to complete real-name authorization.' });
      let renewed = false;
      while (now() < deadline) {
        signal?.throwIfAborted();
        let result;
        try { result = unwrap(await api.pollAuthorization(ticket, signal)); }
        catch { signal?.throwIfAborted(); await sleep(1000); continue; }
        const state = Number(result?.auth_status);
        if (state === 1) break;
        if (state === 2) throw new LoginError('Real-name authorization was denied.');
        if (state === 3) {
          if (invalidTickets++ >= 1) throw new LoginError('Authorization ticket is invalid. Please start again.');
          renewed = true; break;
        }
        if (state !== 0) throw new LoginError('Real-name authorization returned an unsupported state.');
        await sleep(1000);
      }
      if (now() >= deadline) throw new LoginError('Real-name authorization timed out. Please start again.');
      if (!renewed) break;
    }
  }

  for (let qrAttempt = 0; qrAttempt < 3; qrAttempt++) {
    signal?.throwIfAborted();
    if (otherOwner && ticketExpires - now() < 60_000) throw new LoginError('Authorization ticket is expiring. Please start again.');
    const qr = await api.getQr(ticket, signal);
    if (typeof qr?.qrcode !== 'string' || !qr.qrcode ||
        typeof qr?.qrcode_img_content !== 'string' || !qr.qrcode_img_content) {
      throw new LoginError('Weixin did not return a valid binding QR code.');
    }
    let origin = API_ORIGIN; let pin;
    await onState({ status: 'wait', qrContent: qr.qrcode_img_content, message: 'Scan this binding QR code with Weixin.' });
    while (true) {
      signal?.throwIfAborted();
      let result;
      try { result = await api.pollQr(origin, qr.qrcode, pin, signal); pin = undefined; }
      catch { signal?.throwIfAborted(); await sleep(1000); continue; }
      const state = result.status;
      if (state === 'confirmed') {
        const credentials = credentialsFromStatus(result);
        await onState({ status: 'confirmed', message: 'Connected. Your credentials are ready to copy.' });
        return credentials;
      }
      if (state === 'binded_redirect') throw new LoginError('This bot is already bound; no new credentials were issued. Start a new binding if needed.');
      if (state === 'expired' || state === 'verify_code_blocked') {
        await onState({ status: 'refreshing', message: 'The binding QR code expired or was blocked. Refreshing…' });
        break;
      }
      if (typeof state === 'string' && state.includes('need_verifycode')) {
        await onState({ status: 'need_verifycode', message: 'Enter the verification digits shown on your phone.' });
        if (!waitForPin) throw new LoginError('PIN input is unavailable.');
        pin = await waitForPin(signal);
        if (!/^\d{4,8}$/.test(pin)) throw new LoginError('Verification code must contain 4 to 8 digits.');
        await onState({ status: 'verifying', message: 'Checking verification code…' });
        continue;
      }
      if (state === 'scaned_but_redirect') {
        if (typeof result.redirect_host !== 'string' || !/^[a-z0-9.-]+\.weixin\.qq\.com$/i.test(result.redirect_host)) {
          throw new LoginError('Weixin returned an untrusted redirect address.');
        }
        origin = trustedApiOrigin(`https://${result.redirect_host}`);
      } else if (state !== 'wait' && state !== 'scaned') {
        throw new LoginError('Weixin returned an unsupported binding state. Please start again.');
      }
      await onState({ status: state === 'scaned' ? 'scaned' : 'wait',
        message: state === 'scaned' ? 'Scanned. Confirm the connection on your phone.' : 'Waiting for Weixin confirmation…' });
      await sleep(250);
    }
  }
  throw new LoginError('The binding QR code expired too many times. Please try again later.');
}

// Terminal interface
async function terminalQrRenderer() {
  let QRCode;
  try { ({ default: QRCode } = await import('qrcode')); }
  catch {
    throw new LoginError('Unable to load QR dependencies. Run npm ci in this package directory, then retry node scripts/login.mjs.');
  }
  return async (content) => {
    try { return await QRCode.toString(content, { type: 'terminal', small: true, errorCorrectionLevel: 'L' }); }
    catch { throw new LoginError('Unable to render the login QR code in the terminal. Please retry.'); }
  };
}

/** Terminal-only UI. QR codes, PINs and credentials stay in process memory. */
export function createLoginSession({
  api, otherOwner = false, timeoutMs = 600_000,
  input = process.stdin, output = process.stderr,
  renderQr,
  flow = bindAccount,
} = {}) {
  const controller = new AbortController();
  let image = ''; let lastFrame; let reader; let screenOpen = Boolean(output.isTTY);
  if (screenOpen) output.write('\x1b[?1049h');
  const restore = () => {
    if (screenOpen) { output.write('\x1b[?1049l'); screenOpen = false; }
  };
  const deadline = setTimeout(() => {
    controller.abort(new LoginError('Connection timed out. Please start again.'));
  }, timeoutMs);
  const done = Promise.resolve().then(async () => {
    try {
      const drawQr = renderQr ?? await terminalQrRenderer();
      controller.signal.throwIfAborted();
      const credentials = await flow({
        api, otherOwner, signal: controller.signal,
        async onState(state) {
          controller.signal.throwIfAborted();
          if (state.qrContent) image = await drawQr(state.qrContent);
          controller.signal.throwIfAborted();
          if (['confirmed', 'refreshing'].includes(state.status)) image = '';
          const frame = `Connect Weixin\n\n${image ? image + '\n' : ''}${state.message}\n\nCtrl+C to cancel\n`;
          if (frame === lastFrame) return;
          lastFrame = frame;
          if (screenOpen) output.write('\x1b[2J\x1b[H' + frame);
          else output.write(frame);
        },
        async waitForPin(signal) {
          reader = createInterface({ input, output, terminal: Boolean(input.isTTY && output.isTTY), historySize: 0 });
          const cancel = () => controller.abort(new LoginError('Connection cancelled.'));
          reader.once('SIGINT', cancel);
          reader.once('close', cancel);
          try {
            while (true) {
              const pin = (await reader.question('Verification code: ', { signal })).trim();
              if (/^\d{4,8}$/.test(pin)) return pin;
              output.write('Enter 4 to 8 digits.\n');
            }
          } finally {
            reader.removeListener('SIGINT', cancel);
            reader.removeListener('close', cancel);
            reader.close(); reader = undefined;
          }
        },
      });
      controller.signal.throwIfAborted();
      return { credentials };
    } catch (error) {
      return { error: controller.signal.aborted ? controller.signal.reason :
        error instanceof LoginError ? error : new LoginError('Unable to complete login. Check your connection and retry.') };
    } finally {
      clearTimeout(deadline);
      reader?.close();
      restore();
    }
  });
  return {
    done,
    async close() {
      controller.abort(new LoginError('Connection cancelled.'));
      await done;
    },
  };
}

// Command entrypoint
export async function main(args = process.argv.slice(2), {
  start = createLoginSession, stdin = process.stdin, stdout = process.stdout, stderr = process.stderr,
} = {}) {
  if (args.includes('--help')) {
    stderr.write('Usage: node scripts/login.mjs [--other-owner]\nScan the QR code in your terminal and enter verification digits here if requested.\nCopy the credentials printed to stdout into n8n. Nothing is saved locally.\n');
    return 0;
  }
  if (args.some((arg) => arg !== '--other-owner')) {
    stderr.write('Unknown option. Use --help for usage.\n'); return 1;
  }
  if (!stdin.isTTY || !stderr.isTTY) {
    stderr.write('Run this command in an interactive terminal to display the QR code and enter verification digits.\n');
    return 1;
  }
  let session;
  const cancel = () => { void session?.close(); };
  try {
    process.once('SIGINT', cancel); process.once('SIGTERM', cancel);
    session = await start({ otherOwner: args.includes('--other-owner'), input: stdin, output: stderr });
    const result = await session.done;
    if (result.error) { stderr.write(`${result.error.message}\n`); return 1; }
    stderr.write('Connected. Copy these four values into a Weixin API credential in n8n. Nothing was saved locally.\n');
    stdout.write(JSON.stringify(result.credentials, null, 2) + '\n');
    return 0;
  } catch {
    stderr.write('Unable to start the connection helper. Check that dependencies are installed and retry.\n');
    return 1;
  } finally {
    process.removeListener('SIGINT', cancel); process.removeListener('SIGTERM', cancel);
    await session?.close();
  }
}

if (process.argv[1] && import.meta.url === pathToFileURL(process.argv[1]).href) process.exitCode = await main();
