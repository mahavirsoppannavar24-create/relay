/*
 * Protocol and policy helpers for the operator console. Everything here is free of DOM
 * access so that it can be exercised under Node (tests/console). The UI in app.js is a thin
 * layer over these functions.
 */
(function (root, factory) {
  'use strict';
  if (typeof module === 'object' && module.exports) {
    module.exports = factory();
  } else {
    root.RelayLib = factory();
  }
})(typeof globalThis !== 'undefined' ? globalThis : this, function () {
  'use strict';

  /* ------------------------------------------------------------------ roles and actions */

  // Mirrors the operator API contract: which roles may issue which command. The server is
  // authoritative; this only decides which buttons are worth showing.
  const ACTION_ROLES = Object.freeze({
    approval: ['approver', 'admin'],
    'emergency-ack': ['on_call', 'operator'],
    cancel: ['operator'],
    reschedule: ['operator'],
    'assign-vendor': ['operator'],
  });

  function canAct(action, roles) {
    const allowed = ACTION_ROLES[action];
    if (!allowed) return false;
    return (roles || []).some((r) => allowed.includes(r));
  }

  function isAdmin(roles) {
    return (roles || []).includes('admin');
  }

  function claimAt(claims, path) {
    let cur = claims;
    // A claim name may itself contain dots (URL-style namespaces); try the whole path first.
    if (claims && Object.prototype.hasOwnProperty.call(claims, path)) return claims[path];
    for (const part of String(path).split('.')) {
      if (cur === null || typeof cur !== 'object' || !(part in cur)) return undefined;
      cur = cur[part];
    }
    return cur;
  }

  function rolesFromClaims(claims, path) {
    if (!claims) return [];
    const value = claimAt(claims, path || 'roles');
    let list = [];
    if (Array.isArray(value)) list = value;
    else if (typeof value === 'string') list = value.split(/[\s,]+/);
    return Array.from(new Set(list.map((r) => String(r).trim().toLowerCase()).filter(Boolean)));
  }

  /* ----------------------------------------------------------------------- encoding/JWT */

  function base64urlEncode(bytes) {
    let bin = '';
    for (let i = 0; i < bytes.length; i += 1) bin += String.fromCharCode(bytes[i]);
    return btoa(bin).replace(/\+/g, '-').replace(/\//g, '_').replace(/=+$/, '');
  }

  function base64urlDecodeToBytes(text) {
    const padded = text.replace(/-/g, '+').replace(/_/g, '/') + '==='.slice((text.length + 3) % 4);
    const bin = atob(padded);
    const out = new Uint8Array(bin.length);
    for (let i = 0; i < bin.length; i += 1) out[i] = bin.charCodeAt(i);
    return out;
  }

  // Claims are decoded for display and UI gating only. The API validates the signature,
  // issuer, audience and expiry of every bearer token; the browser never trusts these.
  function decodeJwtClaims(token) {
    if (typeof token !== 'string') return null;
    const parts = token.split('.');
    if (parts.length !== 3) return null;
    try {
      const json = new TextDecoder().decode(base64urlDecodeToBytes(parts[1]));
      const claims = JSON.parse(json);
      return claims && typeof claims === 'object' ? claims : null;
    } catch (_) {
      return null;
    }
  }

  function randomBase64url(byteLength, cryptoImpl) {
    const c = cryptoImpl || globalThis.crypto;
    const bytes = new Uint8Array(byteLength);
    c.getRandomValues(bytes);
    return base64urlEncode(bytes);
  }

  async function pkceChallenge(verifier, cryptoImpl) {
    const c = cryptoImpl || globalThis.crypto;
    const digest = await c.subtle.digest('SHA-256', new TextEncoder().encode(verifier));
    return base64urlEncode(new Uint8Array(digest));
  }

  function buildAuthorizeUrl(p) {
    const url = new URL(p.endpoint);
    const q = url.searchParams;
    q.set('response_type', 'code');
    q.set('client_id', p.clientId);
    q.set('redirect_uri', p.redirectUri);
    q.set('scope', p.scope);
    q.set('state', p.state);
    q.set('nonce', p.nonce);
    q.set('code_challenge', p.challenge);
    q.set('code_challenge_method', 'S256');
    if (p.audience) q.set('audience', p.audience);
    if (p.prompt) q.set('prompt', p.prompt);
    return url.toString();
  }

  function trimSlash(s) {
    return String(s).replace(/\/+$/, '');
  }

  function discoveryUrl(issuer) {
    return `${trimSlash(issuer)}/.well-known/openid-configuration`;
  }

  // OIDC Discovery 4.3: the issuer in the document must equal the one used to fetch it.
  function validateDiscovery(doc, issuer) {
    const problems = [];
    if (!doc || typeof doc !== 'object') return ['discovery document is not a JSON object'];
    if (trimSlash(doc.issuer || '') !== trimSlash(issuer)) {
      problems.push(`discovery issuer ${JSON.stringify(doc.issuer)} does not match ${JSON.stringify(issuer)}`);
    }
    for (const key of ['authorization_endpoint', 'token_endpoint']) {
      if (typeof doc[key] !== 'string' || !doc[key]) problems.push(`missing ${key}`);
    }
    const methods = doc.code_challenge_methods_supported;
    if (Array.isArray(methods) && !methods.includes('S256')) {
      problems.push('identity provider does not advertise PKCE method S256');
    }
    return problems;
  }

  function chooseScope(configScope, discovery) {
    const wanted = new Set(String(configScope || 'openid profile').split(/\s+/).filter(Boolean));
    wanted.add('openid');
    const supported = discovery && discovery.scopes_supported;
    // offline_access yields a refresh token for silent renewal; ask only if advertised.
    if (Array.isArray(supported) && supported.includes('offline_access')) wanted.add('offline_access');
    return Array.from(wanted).join(' ');
  }

  /* ------------------------------------------------------------------------- API errors */

  function validationSummary(detail) {
    return detail
      .map((d) => {
        const where = Array.isArray(d.loc) ? d.loc.filter((x) => x !== 'body').join('.') : '';
        return where ? `${where}: ${d.msg}` : String(d.msg || JSON.stringify(d));
      })
      .join('; ');
  }

  // The API's `details` is an object: {fields: {name: reason}} for validation problems, and
  // other structured context otherwise. Show it as plain "name: value" lines.
  function detailLines(details, prefix) {
    const lines = [];
    for (const [key, value] of Object.entries(details || {})) {
      const label = prefix ? `${prefix}.${key}` : key;
      if (key === 'fields' && !prefix && value && typeof value === 'object') {
        lines.push(...detailLines(value, ''));
      } else if (Array.isArray(value) && value.every((v) => typeof v === 'string')) {
        lines.push(`${label}: ${value.join(', ')}`);
      } else if (value && typeof value === 'object') {
        lines.push(...detailLines(value, label));
      } else if (value !== null && value !== undefined && value !== '') {
        lines.push(`${label}: ${value}`);
      }
    }
    return lines;
  }

  // The API answers errors as {code, message, details}. Wrapped forms ({error: {...}}, {detail: {...}})
  // are accepted too, and anything else is reported verbatim rather than reworded.
  function normalizeError(status, body, headers) {
    const requestId = headers && typeof headers.get === 'function'
      ? headers.get('x-request-id') || headers.get('x-correlation-id') || null
      : null;
    let src = body;
    if (src && typeof src === 'object') {
      if (src.error && typeof src.error === 'object') src = src.error;
      else if (src.detail && typeof src.detail === 'object' && !Array.isArray(src.detail)) src = src.detail;
    }
    const out = { status, code: `http_${status}`, message: '', details: [], requestId };
    if (src && typeof src === 'object') {
      if (typeof src.code === 'string') out.code = src.code;
      if (typeof src.message === 'string') out.message = src.message;
      else if (Array.isArray(body && body.detail)) out.message = validationSummary(body.detail);
      else if (typeof (body && body.detail) === 'string') out.message = body.detail;
      const list = src.violations || src.details || src.problems;
      if (Array.isArray(list)) {
        out.details = list.map((v) => (typeof v === 'string' ? v : [v.path, v.message].filter(Boolean).join(': ')));
      } else if (list && typeof list === 'object') {
        out.details = detailLines(list);
      }
    } else if (typeof body === 'string' && body) {
      out.message = body.slice(0, 500);
    }
    if (!out.message) out.message = `Request failed with status ${status}.`;
    return out;
  }

  class ApiError extends Error {
    constructor(info) {
      super(info.message);
      this.name = 'ApiError';
      this.info = info;
    }
  }

  /* ----------------------------------------------------------------------- queue/order */

  const SEVERITY_RANK = { emergency: 2, urgent: 1, routine: 0 };
  // Stages in which the workflow is waiting for a person to decide something.
  const HUMAN_STAGES = ['awaiting_emergency_ack', 'awaiting_approval', 'awaiting_manual_assignment'];
  const TERMINAL_STAGES = ['closed', 'cancelled', 'rejected', 'merged'];

  function pendingKinds(item) {
    if (Array.isArray(item.pending) && item.pending.length) {
      return item.pending.map((p) => (typeof p === 'string' ? p : p.kind)).filter(Boolean);
    }
    if (Array.isArray(item.pending_actions) && item.pending_actions.length) {
      return item.pending_actions.map((p) => (typeof p === 'string' ? p : p.kind)).filter(Boolean);
    }
    if (item.stage === 'awaiting_emergency_ack') return ['emergency_ack'];
    if (item.stage === 'awaiting_approval') return ['approval'];
    if (item.stage === 'awaiting_manual_assignment') return ['manual_assignment'];
    return [];
  }

  function needsHuman(item) {
    const kinds = pendingKinds(item);
    return kinds.some((k) => ['approval', 'emergency_ack', 'manual_assignment'].includes(k))
      || HUMAN_STAGES.includes(item.stage);
  }

  function isTerminal(stage) {
    return TERMINAL_STAGES.includes(stage);
  }

  // GET /v1/requests/{id} answers {request, description, source, live, live_unavailable_reason}.
  // The workflow's live state, when it could be read, is authoritative for stage and pending
  // actions; otherwise the stored projection is used and the reason is kept for display.
  function flattenRequestDetail(body) {
    if (!body || typeof body !== 'object' || !body.request) return body;
    const live = body.live || null;
    const flat = Object.assign({}, body.request, {
      request_id: body.request.id,
      description: body.description,
      source: body.source,
      live_unavailable_reason: body.live_unavailable_reason || null,
    });
    if (live) {
      Object.assign(flat, {
        stage: live.stage,
        severity: live.severity,
        category: live.category,
        pending: live.pending || [],
        vendor_ref: live.vendor_ref,
        schedule: live.schedule,
        flags: live.flags || flat.flags,
      });
    }
    return flat;
  }

  function requestId(item) {
    return item.request_id || item.id;
  }

  function timeOf(value) {
    const t = Date.parse(value || '');
    return Number.isNaN(t) ? 0 : t;
  }

  // Requests waiting on a human first, then by severity, then most recently updated.
  function orderRequests(items) {
    return items.slice().sort((a, b) => {
      const human = Number(needsHuman(b)) - Number(needsHuman(a));
      if (human) return human;
      const sev = (SEVERITY_RANK[b.severity] || 0) - (SEVERITY_RANK[a.severity] || 0);
      if (sev) return sev;
      return timeOf(b.updated_at || b.created_at) - timeOf(a.updated_at || a.created_at);
    });
  }

  // What a handoff.requested reason means for the person picking it up.
  function handoffLabel(reason) {
    const r = String(reason || '');
    if (r === 'callback_requested') return 'Callback requested';
    if (r === 'safety_report_pending') return 'Emergency paged; maintenance request not created yet';
    if (r.startsWith('text responder:')) return 'Assistant unavailable; holding reply sent';
    if (/^(dialogue_|tool_)/.test(r)) return 'Assistant could not answer; holding reply sent';
    return r ? r.replace(/_/g, ' ') : 'Handoff';
  }

  function listItems(body) {
    if (Array.isArray(body)) return body;
    if (body && Array.isArray(body.items)) return body.items;
    return [];
  }

  function mergeById(existing, incoming, idOf) {
    const map = new Map(existing.map((x) => [idOf(x), x]));
    for (const x of incoming) map.set(idOf(x), x);
    return Array.from(map.values());
  }

  /* ----------------------------------------------------------------- conversation text */

  // For an interrupted assistant turn the caller heard only a prefix of what the model
  // generated. The log keeps both; the view shows where the audio stopped.
  function splitHeard(generated, heard, interrupted) {
    const g = generated || '';
    const h = heard || '';
    if (!interrupted && h === g) return { heard: g, unheard: '', consistent: true };
    if (g.startsWith(h)) return { heard: h, unheard: g.slice(h.length), consistent: true };
    return { heard: h, unheard: g, consistent: false };
  }

  function eventKind(ev) {
    return (ev.payload && ev.payload.kind) || ev.kind || 'unknown';
  }

  function eventBody(ev) {
    return ev.payload && typeof ev.payload === 'object' ? ev.payload : ev;
  }

  function maxSeq(events, current) {
    return events.reduce((m, e) => (typeof e.seq === 'number' && e.seq > m ? e.seq : m), current || 0);
  }

  /* ------------------------------------------------------------------------- amounts */

  // Currency amounts are exchanged as integer minor units. Parse text without going through
  // floating point so that 0.29 never becomes 28 cents.
  function parseMinorUnits(text) {
    const t = String(text).trim();
    if (!t) return { ok: true, value: null };
    const m = /^(\d{1,9})(?:\.(\d{1,2}))?$/.exec(t);
    if (!m) return { ok: false, error: 'Enter a positive amount with at most two decimals, for example 250.00.' };
    const cents = Number(m[1]) * 100 + Number((m[2] || '').padEnd(2, '0') || '0');
    return { ok: true, value: cents };
  }

  /* --------------------------------------------------------------- idempotency tracking */

  function uuid(cryptoImpl) {
    const c = cryptoImpl || globalThis.crypto;
    if (typeof c.randomUUID === 'function') return c.randomUUID();
    const b = new Uint8Array(16);
    c.getRandomValues(b);
    b[6] = (b[6] & 0x0f) | 0x40;
    b[8] = (b[8] & 0x3f) | 0x80;
    const hex = Array.from(b, (x) => x.toString(16).padStart(2, '0')).join('');
    return `${hex.slice(0, 8)}-${hex.slice(8, 12)}-${hex.slice(12, 16)}-${hex.slice(16, 20)}-${hex.slice(20)}`;
  }

  /*
   * One Idempotency-Key per logical command attempt. A retry of the same body (for example
   * after a dropped connection, where the outcome is unknown) reuses the key so the server
   * deduplicates it; a different body gets a new key, because reusing a key with a changed
   * body is a server-side conflict by design.
   */
  class KeyTracker {
    constructor(generate) {
      this._generate = generate || (() => uuid());
      this._keys = new Map();
    }

    keyFor(scope, body) {
      const fingerprint = typeof body === 'string' ? body : JSON.stringify(body);
      const cur = this._keys.get(scope);
      if (cur && cur.fingerprint === fingerprint) return cur.key;
      const key = this._generate();
      this._keys.set(scope, { fingerprint, key });
      return key;
    }

    settle(scope) {
      this._keys.delete(scope);
    }
  }

  /* ----------------------------------------------------------------------------- SSE */

  /*
   * Incremental parser for the text/event-stream format (WHATWG HTML, "Server-sent
   * events"). Chunks may split anywhere, including between the CR and LF of a line end.
   */
  class SseParser {
    constructor() {
      this._buf = '';
      this._pendingCr = false;
      this._started = false;
      this._reset();
      this.lastEventId = '';
      this.retryMs = null;
    }

    _reset() {
      this._event = '';
      this._data = [];
      this._id = undefined;
    }

    feed(chunk) {
      let text = chunk;
      if (!this._started && text.length) {
        this._started = true;
        if (text.charCodeAt(0) === 0xfeff) text = text.slice(1);
      }
      if (this._pendingCr) {
        this._pendingCr = false;
        if (text.startsWith('\n')) text = text.slice(1);
      }
      this._buf += text;
      const events = [];
      let start = 0;
      for (let i = 0; i < this._buf.length; i += 1) {
        const ch = this._buf[i];
        if (ch !== '\n' && ch !== '\r') continue;
        const line = this._buf.slice(start, i);
        if (ch === '\r') {
          if (this._buf[i + 1] === '\n') i += 1;
          else if (i + 1 === this._buf.length) this._pendingCr = true;
        }
        start = i + 1;
        const ev = this._line(line);
        if (ev) events.push(ev);
      }
      this._buf = this._buf.slice(start);
      return events;
    }

    _line(line) {
      if (line === '') {
        const hadData = this._data.length > 0;
        const ev = hadData
          ? { event: this._event || 'message', data: this._data.join('\n'), id: this.lastEventId }
          : null;
        this._reset();
        return ev;
      }
      if (line.startsWith(':')) return null;
      const colon = line.indexOf(':');
      const field = colon === -1 ? line : line.slice(0, colon);
      let value = colon === -1 ? '' : line.slice(colon + 1);
      if (value.startsWith(' ')) value = value.slice(1);
      if (field === 'event') this._event = value;
      else if (field === 'data') this._data.push(value);
      else if (field === 'id') {
        if (!value.includes('\0')) this.lastEventId = value;
      } else if (field === 'retry' && /^\d+$/.test(value)) this.retryMs = Number(value);
      return null;
    }
  }

  function backoffDelay(attempt, opts, rng) {
    const o = Object.assign({ baseMs: 500, maxMs: 15000 }, opts);
    const ceiling = Math.min(o.maxMs, o.baseMs * 2 ** Math.min(attempt, 16));
    const r = (rng || Math.random)();
    return Math.round(ceiling / 2 + (ceiling / 2) * r); // "equal jitter"
  }

  function sleep(ms, signal) {
    return new Promise((resolve) => {
      if (signal && signal.aborted) {
        resolve();
        return;
      }
      const t = setTimeout(done, ms);
      function done() {
        if (signal) signal.removeEventListener('abort', done);
        clearTimeout(t);
        resolve();
      }
      if (signal) signal.addEventListener('abort', done, { once: true });
    });
  }

  /*
   * Fetch-based event stream with an Authorization header (EventSource cannot set one).
   *
   * Notifications are hints, not a log: a disconnected client can miss any number of them,
   * so every (re)connection after the first, and every explicit 'resync' event from the
   * server, calls onResync and the caller re-reads whatever it is showing. A silent
   * connection (no bytes, not even a heartbeat comment, for idleMs) is torn down and
   * re-established. A 401 asks the caller for a fresh token once before backing off.
   */
  function createStreamClient(opts) {
    const o = Object.assign({ idleMs: 45000, backoff: {}, fetchFn: null, rng: Math.random }, opts);
    const fetchFn = o.fetchFn || ((...a) => globalThis.fetch(...a));
    const outer = new AbortController();
    let connections = 0;
    let stopped = false;

    function setState(s, detail) {
      if (o.onState) o.onState(s, detail);
    }

    async function readOnce(token) {
      const inner = new AbortController();
      const onOuterAbort = () => inner.abort();
      outer.signal.addEventListener('abort', onOuterAbort, { once: true });
      let idle = null;
      let idled = false;
      const arm = () => {
        clearTimeout(idle);
        idle = setTimeout(() => {
          idled = true;
          inner.abort();
        }, o.idleMs);
      };
      try {
        arm();
        const headers = { Accept: 'text/event-stream', Authorization: `Bearer ${token}` };
        const res = await fetchFn(o.url, { headers, signal: inner.signal, cache: 'no-store' });
        if (res.status === 401) return { unauthorized: true };
        if (!res.ok) {
          let body = null;
          try {
            body = await res.json();
          } catch (_) { /* not JSON */ }
          return { error: normalizeError(res.status, body, res.headers) };
        }
        if (!res.body) return { error: normalizeError(502, 'response has no body', res.headers) };
        connections += 1;
        setState('live');
        if (connections > 1 && o.onResync) o.onResync('reconnected');
        const parser = new SseParser();
        const decoder = new TextDecoder();
        const reader = res.body.getReader();
        for (;;) {
          const { value, done } = await reader.read();
          if (done) break;
          arm();
          for (const ev of parser.feed(decoder.decode(value, { stream: true }))) {
            if (ev.event === 'resync') {
              if (o.onResync) o.onResync('server');
            } else if (o.onEvent) {
              o.onEvent(ev);
            }
          }
        }
        return { ended: true };
      } catch (err) {
        if (outer.signal.aborted) return { stopped: true };
        return { error: normalizeError(0, idled ? 'no data received from the event stream' : String(err && err.message || err), null), idled };
      } finally {
        clearTimeout(idle);
        outer.signal.removeEventListener('abort', onOuterAbort);
      }
    }

    async function loop() {
      let attempt = 0;
      let refreshedFor401 = false;
      while (!stopped) {
        let token;
        try {
          token = await o.getToken();
        } catch (err) {
          setState('offline', String(err && err.message || err));
          await sleep(backoffDelay(attempt, o.backoff, o.rng), outer.signal);
          attempt += 1;
          continue;
        }
        const before = connections;
        const result = await readOnce(token);
        if (stopped || result.stopped) return;
        if (connections > before) {
          attempt = 0;
          refreshedFor401 = false;
        }
        if (result.unauthorized) {
          if (!refreshedFor401 && o.onUnauthorized) {
            refreshedFor401 = true;
            setState('reconnecting', 'refreshing credentials');
            try {
              await o.onUnauthorized();
              continue;
            } catch (_) { /* fall through to backoff */ }
          }
          setState('offline', 'not authorised for the event stream');
        } else {
          refreshedFor401 = false;
          setState(connections > 0 ? 'reconnecting' : 'offline', result.error ? result.error.message : 'stream ended');
        }
        await sleep(backoffDelay(attempt, o.backoff, o.rng), outer.signal);
        attempt += 1;
      }
    }

    return {
      start() {
        setState('connecting');
        return loop();
      },
      stop() {
        stopped = true;
        outer.abort();
      },
    };
  }

  /* ---------------------------------------------------------------------- formatting */

  function relativeTime(then, now) {
    const t = typeof then === 'number' ? then : Date.parse(then || '');
    if (Number.isNaN(t)) return '';
    const s = Math.round(((now === undefined ? Date.now() : now) - t) / 1000);
    const abs = Math.abs(s);
    const unit = abs < 90 ? [abs, 's'] : abs < 5400 ? [Math.round(abs / 60), 'm'] : abs < 129600 ? [Math.round(abs / 3600), 'h'] : [Math.round(abs / 86400), 'd'];
    return s >= 0 ? `${unit[0]}${unit[1]} ago` : `in ${unit[0]}${unit[1]}`;
  }

  function formatDuration(seconds) {
    const s = Math.max(0, Math.floor(seconds));
    const h = Math.floor(s / 3600);
    const m = Math.floor((s % 3600) / 60);
    const sec = s % 60;
    const two = (n) => String(n).padStart(2, '0');
    return h ? `${h}:${two(m)}:${two(sec)}` : `${m}:${two(sec)}`;
  }

  return {
    ACTION_ROLES,
    ApiError,
    HUMAN_STAGES,
    KeyTracker,
    SseParser,
    backoffDelay,
    base64urlDecodeToBytes,
    base64urlEncode,
    buildAuthorizeUrl,
    canAct,
    chooseScope,
    createStreamClient,
    decodeJwtClaims,
    discoveryUrl,
    eventBody,
    eventKind,
    flattenRequestDetail,
    detailLines,
    formatDuration,
    handoffLabel,
    isAdmin,
    isTerminal,
    listItems,
    maxSeq,
    mergeById,
    needsHuman,
    normalizeError,
    orderRequests,
    parseMinorUnits,
    pendingKinds,
    pkceChallenge,
    randomBase64url,
    relativeTime,
    requestId,
    rolesFromClaims,
    sleep,
    splitHeard,
    trimSlash,
    uuid,
    validateDiscovery,
  };
});
