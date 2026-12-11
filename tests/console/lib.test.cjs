// Unit tests for the console's DOM-free helper library (static/lib.js), run with `node --test`.
// They exercise the protocol-level behaviour the console depends on: PKCE, SSE framing,
// reconnect and resync, idempotency keys, role gating and error normalisation.
'use strict';

const test = require('node:test');
const assert = require('node:assert/strict');
const path = require('node:path');

const L = require(path.join(__dirname, '..', '..', 'src', 'relay', 'console', 'static', 'lib.js'));

// A response body that, like a real fetch body, fails its pending read when the request's
// AbortSignal fires. Without that a held-open stream could never be stopped.
function streamOf(chunks, { hold = false } = {}) {
  const enc = new TextEncoder();
  let i = 0;
  let signal = null;
  return {
    bind(s) {
      signal = s;
    },
    getReader() {
      return {
        async read() {
          if (i < chunks.length) return { value: enc.encode(chunks[i++]), done: false };
          if (!hold) return { value: undefined, done: true };
          return new Promise((_, reject) => {
            if (signal && signal.aborted) reject(new Error('aborted'));
            else if (signal) signal.addEventListener('abort', () => reject(new Error('aborted')), { once: true });
          });
        },
      };
    },
  };
}

const okResponse = (chunks, opts) => ({ status: 200, ok: true, headers: new Headers(), body: streamOf(chunks, opts) });

test('roles: gating follows the documented table', () => {
  assert.equal(L.canAct('approval', ['approver']), true);
  assert.equal(L.canAct('approval', ['operator']), false);
  assert.equal(L.canAct('emergency-ack', ['on_call']), true);
  assert.equal(L.canAct('cancel', ['on_call']), false);
  assert.equal(L.canAct('assign-vendor', ['operator']), true);
  assert.equal(L.canAct('unknown', ['admin']), false);
  assert.equal(L.isAdmin(['admin']), true);
  assert.equal(L.isAdmin(undefined), false);
});

test('roles: read from a dotted claim path, a literal dotted name, or a string', () => {
  assert.deepEqual(L.rolesFromClaims({ realm_access: { roles: ['Operator', 'admin'] } }, 'realm_access.roles'), ['operator', 'admin']);
  assert.deepEqual(L.rolesFromClaims({ 'https://example.test/roles': ['approver'] }, 'https://example.test/roles'), ['approver']);
  assert.deepEqual(L.rolesFromClaims({ roles: 'operator, on_call' }), ['operator', 'on_call']);
  assert.deepEqual(L.rolesFromClaims({}, 'roles'), []);
  assert.deepEqual(L.rolesFromClaims(null, 'roles'), []);
});

test('pkce: S256 challenge matches the RFC 7636 appendix B vector', async () => {
  const verifier = 'dBjftJeZ4CVP-mB92K27uhbUJU1p1r_wW1gFWFOEjXk';
  assert.equal(await L.pkceChallenge(verifier), 'E9Melhoa2OwvFrEMTJguCHaoeK1t8URWbuGJSstw-cM');
});

test('pkce: random strings are url-safe and long enough', () => {
  const v = L.randomBase64url(32);
  assert.match(v, /^[A-Za-z0-9_-]{43}$/);
  assert.notEqual(v, L.randomBase64url(32));
});

test('authorize url carries PKCE parameters and the optional audience', () => {
  const url = new URL(L.buildAuthorizeUrl({
    endpoint: 'https://idp.example.test/authorize', clientId: 'c', redirectUri: 'https://app.example.test/console/',
    scope: 'openid profile', state: 's', nonce: 'n', challenge: 'ch', audience: 'relay-api',
  }));
  assert.equal(url.searchParams.get('response_type'), 'code');
  assert.equal(url.searchParams.get('code_challenge_method'), 'S256');
  assert.equal(url.searchParams.get('code_challenge'), 'ch');
  assert.equal(url.searchParams.get('audience'), 'relay-api');
  assert.equal(url.searchParams.has('prompt'), false);
});

test('discovery: issuer must match, endpoints must exist, S256 must be supported', () => {
  const doc = { issuer: 'https://idp.example.test/', authorization_endpoint: 'https://idp.example.test/a', token_endpoint: 'https://idp.example.test/t' };
  assert.deepEqual(L.validateDiscovery(doc, 'https://idp.example.test'), []);
  assert.equal(L.validateDiscovery({ ...doc, issuer: 'https://evil.example.test' }, 'https://idp.example.test').length, 1);
  assert.ok(L.validateDiscovery({ ...doc, code_challenge_methods_supported: ['plain'] }, 'https://idp.example.test').length >= 1);
  assert.ok(L.validateDiscovery({ issuer: doc.issuer }, 'https://idp.example.test').length >= 2);
  assert.equal(L.discoveryUrl('https://idp.example.test//'), 'https://idp.example.test/.well-known/openid-configuration');
});

test('scope: offline_access only when the provider advertises it', () => {
  assert.equal(L.chooseScope(undefined, { scopes_supported: ['openid', 'offline_access'] }), 'openid profile offline_access');
  assert.equal(L.chooseScope('profile', { scopes_supported: ['openid'] }), 'profile openid');
});

test('errors: {code, message} is shown as returned; wrapped and FastAPI forms are understood', () => {
  const h = new Headers({ 'x-request-id': 'req-1' });
  assert.deepEqual(L.normalizeError(409, { code: 'stage_conflict', message: 'Request is not awaiting approval.' }, h), {
    status: 409, code: 'stage_conflict', message: 'Request is not awaiting approval.', details: [], requestId: 'req-1',
  });
  assert.equal(L.normalizeError(403, { error: { code: 'forbidden', message: 'No.' } }, null).code, 'forbidden');
  assert.match(L.normalizeError(422, { detail: [{ loc: ['body', 'reason'], msg: 'field required' }] }, null).message, /reason: field required/);
  const v = L.normalizeError(422, { code: 'policy_invalid', message: 'bad', violations: [{ path: 'safety', message: 'missing' }, 'plain'] }, null);
  assert.deepEqual(v.details, ['safety: missing', 'plain']);
  assert.equal(L.normalizeError(502, '<html>bad gateway</html>', null).message, '<html>bad gateway</html>');
  assert.equal(L.normalizeError(500, null, null).message, 'Request failed with status 500.');
});

test('queue order: waiting on a person first, then severity, then recency', () => {
  const items = [
    { request_id: 'a', stage: 'scheduled', severity: 'emergency', updated_at: '2026-01-01T10:00:00Z' },
    { request_id: 'b', stage: 'awaiting_approval', severity: 'routine', updated_at: '2026-01-01T08:00:00Z' },
    { request_id: 'c', stage: 'scheduled', severity: 'urgent', updated_at: '2026-01-01T09:00:00Z' },
    { request_id: 'd', stage: 'scheduled', severity: 'urgent', updated_at: '2026-01-01T11:00:00Z' },
    { request_id: 'e', stage: 'awaiting_emergency_ack', severity: 'emergency', updated_at: '2026-01-01T07:00:00Z' },
  ];
  assert.deepEqual(L.orderRequests(items).map((r) => r.request_id), ['e', 'b', 'a', 'd', 'c']);
  assert.deepEqual(items.map((r) => r.request_id), ['a', 'b', 'c', 'd', 'e'], 'input is not mutated');
  assert.equal(L.needsHuman({ stage: 'x', pending: [{ kind: 'approval' }] }), true);
});

test('lists and merging', () => {
  assert.deepEqual(L.listItems({ items: [1, 2], next_cursor: null }), [1, 2]);
  assert.deepEqual(L.listItems([3]), [3]);
  assert.deepEqual(L.listItems({}), []);
  assert.deepEqual(L.mergeById([{ id: 1, v: 'a' }, { id: 2, v: 'b' }], [{ id: 2, v: 'c' }, { id: 3, v: 'd' }], (x) => x.id).map((x) => x.v), ['a', 'c', 'd']);
});

test('heard versus generated text', () => {
  assert.deepEqual(L.splitHeard('Hello there, how are you', 'Hello there,', true), { heard: 'Hello there,', unheard: ' how are you', consistent: true });
  assert.deepEqual(L.splitHeard('Hi', 'Hi', false), { heard: 'Hi', unheard: '', consistent: true });
  assert.equal(L.splitHeard('Hello', 'Help', true).consistent, false);
  assert.equal(L.maxSeq([{ seq: 3 }, { seq: 9 }, {}], 4), 9);
});

test('amounts are parsed without floating point', () => {
  assert.deepEqual(L.parseMinorUnits('250'), { ok: true, value: 25000 });
  assert.deepEqual(L.parseMinorUnits('0.29'), { ok: true, value: 29 });
  assert.deepEqual(L.parseMinorUnits('19.9'), { ok: true, value: 1990 });
  assert.deepEqual(L.parseMinorUnits(' '), { ok: true, value: null });
  for (const bad of ['12x', '-5', '1.234', '1,50', '1e3']) assert.equal(L.parseMinorUnits(bad).ok, false, bad);
});

test('idempotency keys: same body reuses the key, a changed body gets a new one', () => {
  let n = 0;
  const t = new L.KeyTracker(() => `k${++n}`);
  const first = t.keyFor('r1:approval', { approved: true });
  assert.equal(t.keyFor('r1:approval', { approved: true }), first);
  assert.notEqual(t.keyFor('r1:approval', { approved: false }), first);
  assert.notEqual(t.keyFor('r2:approval', { approved: true }), first);
  t.settle('r2:approval');
  assert.equal(t.keyFor('r2:approval', { approved: true }), 'k4');
  assert.match(L.uuid(), /^[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$/);
});

test('sse parser: framing across arbitrary chunk boundaries', () => {
  const wire = ': hello\r\nevent: request\r\ndata: {"id":"r1"}\r\n\r\nid: 7\ndata: a\ndata: b\n\nevent: resync\ndata:\ndata: x\r\r';
  const whole = new L.SseParser().feed(wire);
  assert.deepEqual(whole, [
    { event: 'request', data: '{"id":"r1"}', id: '' },
    { event: 'message', data: 'a\nb', id: '7' },
    { event: 'resync', data: '\nx', id: '7' },
  ]);
  for (let size = 1; size <= 7; size += 1) {
    const p = new L.SseParser();
    const got = [];
    for (let i = 0; i < wire.length; i += size) got.push(...p.feed(wire.slice(i, i + size)));
    assert.deepEqual(got, whole, `chunk size ${size}`);
  }
});

test('sse parser: BOM, comments, retry and events without data', () => {
  const p = new L.SseParser();
  const got = p.feed('﻿retry: 2500\nevent: ping\n\n: keep-alive\n\ndata: ok\n\n');
  assert.deepEqual(got, [{ event: 'message', data: 'ok', id: '' }]);
  assert.equal(p.retryMs, 2500);
});

test('backoff stays within the equal-jitter envelope and is capped', () => {
  assert.equal(L.backoffDelay(0, { baseMs: 500, maxMs: 15000 }, () => 0), 250);
  assert.equal(L.backoffDelay(0, { baseMs: 500, maxMs: 15000 }, () => 1), 500);
  assert.equal(L.backoffDelay(50, { baseMs: 500, maxMs: 15000 }, () => 1), 15000);
});

function harness(script, overrides = {}) {
  const calls = { fetch: [], states: [], resync: [], events: [], unauthorized: 0, tokens: 0 };
  let i = 0;
  const client = L.createStreamClient({
    url: '/v1/stream',
    getToken: async () => `token-${++calls.tokens}`,
    onUnauthorized: async () => { calls.unauthorized += 1; },
    onState: (s) => calls.states.push(s),
    onResync: (why) => calls.resync.push(why),
    onEvent: (e) => calls.events.push(e),
    idleMs: 40,
    backoff: { baseMs: 1, maxMs: 2 },
    fetchFn: async (url, init) => {
      calls.fetch.push({ url, auth: init.headers.Authorization, accept: init.headers.Accept });
      const step = script[Math.min(i++, script.length - 1)];
      if (step instanceof Error) throw step;
      if (typeof step === 'function') return step(init);
      if (step.body && step.body.bind) step.body.bind(init.signal);
      return step;
    },
    ...overrides,
  });
  return { client, calls };
}

const until = async (cond, ms = 2000) => {
  const end = Date.now() + ms;
  while (!cond()) {
    if (Date.now() > end) throw new Error('timed out waiting for condition');
    await new Promise((r) => setTimeout(r, 2));
  }
};

test('stream: sends the bearer token, delivers events, and resyncs on every reconnect', async () => {
  const { client, calls } = harness([
    okResponse(['event: request\ndata: {"id":"r1"}\n\n']),
    okResponse(['event: call\ndata: {"id":"c1"}\n\n'], { hold: true }),
  ]);
  const running = client.start();
  await until(() => calls.events.length === 2);
  client.stop();
  await running;
  assert.equal(calls.fetch[0].auth, 'Bearer token-1');
  assert.equal(calls.fetch[0].accept, 'text/event-stream');
  assert.deepEqual(calls.events.map((e) => e.event), ['request', 'call']);
  assert.deepEqual(calls.resync, ['reconnected'], 'no resync for the first connection, one for the second');
  assert.ok(calls.tokens >= 2, 'a token is requested for every attempt');
});

test('stream: a server resync event is surfaced and not passed on as data', async () => {
  const { client, calls } = harness([okResponse(['event: resync\ndata: {}\n\nevent: outbox\ndata: {}\n\n'], { hold: true })]);
  const running = client.start();
  await until(() => calls.events.length === 1);
  client.stop();
  await running;
  assert.deepEqual(calls.resync, ['server']);
  assert.equal(calls.events[0].event, 'outbox');
});

test('stream: a 401 refreshes credentials once and reconnects', async () => {
  const { client, calls } = harness([
    { status: 401, ok: false, headers: new Headers(), body: null },
    okResponse(['event: request\ndata: {}\n\n'], { hold: true }),
  ]);
  const running = client.start();
  await until(() => calls.events.length === 1);
  client.stop();
  await running;
  assert.equal(calls.unauthorized, 1);
  assert.equal(calls.fetch.length, 2);
  assert.ok(calls.states.includes('live'));
});

test('stream: repeated 401s do not loop on refresh; the client backs off and reports offline', async () => {
  const unauthorized = { status: 401, ok: false, headers: new Headers(), body: null };
  const { client, calls } = harness([unauthorized]);
  const running = client.start();
  await until(() => calls.fetch.length >= 4);
  client.stop();
  await running;
  assert.equal(calls.unauthorized, 1, 'refresh is attempted once until a connection succeeds');
  assert.ok(calls.states.includes('offline'));
});

test('stream: a network error backs off and reconnects', async () => {
  const { client, calls } = harness([new TypeError('network down'), okResponse(['event: request\ndata: {}\n\n'], { hold: true })]);
  const running = client.start();
  await until(() => calls.events.length === 1);
  client.stop();
  await running;
  assert.ok(calls.states.includes('offline'));
  assert.equal(calls.resync.length, 0, 'the first successful connection is not a resync');
});

test('stream: a silent connection is torn down by the idle watchdog and re-established', async () => {
  const hang = (init) => new Promise((_, reject) => init.signal.addEventListener('abort', () => reject(new Error('aborted'))));
  const { client, calls } = harness([hang, okResponse(['event: request\ndata: {}\n\n'], { hold: true })]);
  const running = client.start();
  await until(() => calls.events.length === 1);
  client.stop();
  await running;
  assert.equal(calls.fetch.length, 2);
});

test('formatting helpers', () => {
  assert.equal(L.formatDuration(65), '1:05');
  assert.equal(L.formatDuration(3725), '1:02:05');
  assert.equal(L.relativeTime(0, 90_000), '2m ago');
  assert.equal(L.relativeTime('nonsense', 0), '');
  assert.equal(L.relativeTime(10_000, 0), 'in 10s');
});

test('request detail envelope is flattened with live state taking precedence', () => {
  const body = {
    request: { id: 'r1', stage: 'triage', severity: 'routine', category: 'plumbing', title: 'Leak', unit_ref: '4B', flags: ['x'] },
    description: 'Drip',
    source: 'workflow',
    live: { stage: 'awaiting_approval', severity: 'urgent', category: 'plumbing', pending: [{ kind: 'approval' }], vendor_ref: 'v:1', schedule: null, flags: [] },
  };
  const flat = L.flattenRequestDetail(body);
  assert.equal(flat.request_id, 'r1');
  assert.equal(flat.stage, 'awaiting_approval');
  assert.equal(flat.severity, 'urgent');
  assert.deepEqual(L.pendingKinds(flat), ['approval']);
  assert.equal(flat.description, 'Drip');
  const projection = L.flattenRequestDetail({ request: body.request, description: 'Drip', source: 'projection', live: null, live_unavailable_reason: 'timeout' });
  assert.equal(projection.stage, 'triage');
  assert.equal(projection.live_unavailable_reason, 'timeout');
  assert.deepEqual(L.flattenRequestDetail({ id: 'flat' }), { id: 'flat' });
});

test('errors: structured details objects become readable lines', () => {
  const e = L.normalizeError(422, { code: 'invalid_input', message: 'bad', details: { fields: { 'Idempotency-Key': 'required', reason: 'too long' } } }, null);
  assert.deepEqual(e.details, ['Idempotency-Key: required', 'reason: too long']);
  const c = L.normalizeError(409, { code: 'command_rejected', message: 'No.', details: { command_id: 'c1', accepted: false, stage: 'scheduled' } }, null);
  assert.deepEqual(c.details, ['command_id: c1', 'accepted: false', 'stage: scheduled']);
});

test('handoff reasons are worded for the person picking them up', () => {
  assert.equal(L.handoffLabel('callback_requested'), 'Callback requested');
  assert.equal(L.handoffLabel('safety_report_pending'), 'Emergency paged; maintenance request not created yet');
  assert.equal(L.handoffLabel('text responder: capability_unavailable'), 'Assistant unavailable; holding reply sent');
  assert.equal(L.handoffLabel('dialogue_unavailable:provider_error'), 'Assistant could not answer; holding reply sent');
  assert.equal(L.handoffLabel('tool_failed:lookup_open_requests'), 'Assistant could not answer; holding reply sent');
  assert.equal(L.handoffLabel('something_new'), 'something new');
  assert.equal(L.handoffLabel(undefined), 'Handoff');
});
