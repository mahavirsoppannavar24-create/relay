/*
 * Relay operator console. Vanilla JavaScript, no build step, no third-party code.
 *
 *   - Sign-in: OpenID Connect authorization code flow with PKCE (public client) against the
 *     issuer announced by GET /console/config.json. Tokens live in memory only.
 *   - API: JSON over fetch with a bearer token; a 401 triggers one silent re-authentication.
 *   - Live updates: GET /v1/stream read with fetch (so the Authorization header can be sent);
 *     notifications are hints and every reconnect or 'resync' re-reads the visible data.
 *   - Commands: every mutating call carries an Idempotency-Key and is confirmed first.
 *
 * All text from the API is inserted with textContent; markup is never built from data.
 */
(function () {
  'use strict';

  const L = window.RelayLib;
  const SESSION_KEY = 'relay.console.oidc';
  const SILENT_TIMEOUT_MS = 8000;
  const EXPIRY_SKEW_MS = 30000;

  /* ------------------------------------------------------------------------------ DOM */

  function h(tag, attrs, ...children) {
    const el = document.createElement(tag);
    for (const [key, value] of Object.entries(attrs || {})) {
      if (value === undefined || value === null || value === false) continue;
      if (key === 'class') el.className = value;
      else if (key === 'text') el.textContent = value;
      else if (key.startsWith('on') && typeof value === 'function') el.addEventListener(key.slice(2), value);
      else if (value === true) el.setAttribute(key, '');
      else el.setAttribute(key, String(value));
    }
    for (const child of children.flat()) {
      if (child === null || child === undefined || child === false) continue;
      el.append(child instanceof Node ? child : document.createTextNode(String(child)));
    }
    return el;
  }

  const $ = (sel, root) => (root || document).querySelector(sel);

  // replaceChildren() would render null/false as the text "null"/"false".
  function fill(el, ...children) {
    el.replaceChildren(...children.flat().filter((c) => c !== null && c !== undefined && c !== false));
  }

  function announce(message) {
    const el = $('#announcer');
    el.textContent = '';
    window.setTimeout(() => { el.textContent = message; }, 30);
  }

  const dateFmt = new Intl.DateTimeFormat(undefined, { dateStyle: 'medium', timeStyle: 'medium' });

  function absTime(value) {
    const t = Date.parse(value || '');
    return Number.isNaN(t) ? '' : dateFmt.format(new Date(t));
  }

  function timeEl(value) {
    if (!value) return h('span', { class: 'muted', text: 'none' });
    return h('time', { datetime: value, title: absTime(value), 'data-rel': value, text: L.relativeTime(value) });
  }

  window.setInterval(() => {
    for (const el of document.querySelectorAll('time[data-rel]')) el.textContent = L.relativeTime(el.dataset.rel);
    for (const el of document.querySelectorAll('[data-elapsed-since]')) {
      const start = Date.parse(el.dataset.elapsedSince);
      if (!Number.isNaN(start)) el.textContent = L.formatDuration((Date.now() - start) / 1000);
    }
  }, 1000);

  function badge(kind, value) {
    return h('span', { class: `badge ${kind}-${String(value).replace(/[^a-z_]/gi, '')}`, text: String(value).replace(/_/g, ' ') });
  }

  function mono(text) {
    return h('code', { class: 'mono', text });
  }

  function errorPanel(err, retry) {
    const info = err instanceof L.ApiError ? err.info : { code: 'client_error', message: String(err && err.message || err), details: [], status: 0 };
    return h('div', { class: 'error-panel', role: 'alert' },
      h('p', { class: 'error-line' }, mono(info.code), ' ', info.message),
      info.details && info.details.length ? h('ul', { class: 'error-list' }, info.details.map((d) => h('li', { text: d }))) : null,
      h('p', { class: 'error-meta' },
        info.status ? `HTTP ${info.status}` : 'No response',
        info.requestId ? ` - request ${info.requestId}` : ''),
      retry ? h('button', { type: 'button', class: 'btn', onclick: retry }, 'Retry') : null);
  }

  function empty(message) {
    return h('p', { class: 'empty', text: message });
  }

  /* ------------------------------------------------------------------------------ auth */

  class AuthRequired extends Error {}

  const auth = {
    config: null,
    discovery: null,
    tokens: null,
    claims: null,
    roles: [],
    _refreshing: null,
    _timer: null,

    consoleBase() {
      const p = window.location.pathname;
      if (p.endsWith('/')) return p;
      const last = p.slice(p.lastIndexOf('/') + 1);
      return last.includes('.') ? p.slice(0, p.lastIndexOf('/') + 1) : `${p}/`;
    },

    redirectUri() {
      return `${window.location.origin}${this.consoleBase()}`;
    },

    async loadConfig() {
      if (this.config) return this.config;
      const res = await fetch(`${this.consoleBase()}config.json`, { cache: 'no-store' });
      let body = null;
      try { body = await res.json(); } catch (_) { /* reported below */ }
      if (!res.ok) throw new L.ApiError(L.normalizeError(res.status, body, res.headers));
      const missing = ['issuer', 'client_id', 'audience'].filter((k) => !body || !body[k]);
      if (missing.length) {
        throw new L.ApiError({
          status: 200, code: 'console_not_configured', details: [],
          message: `Sign-in is not configured on the server: ${missing.join(', ')} not set (RELAY_OIDC__ISSUER, RELAY_OIDC__CONSOLE_CLIENT_ID, RELAY_OIDC__AUDIENCE).`,
        });
      }
      this.config = body;
      return body;
    },

    async loadDiscovery() {
      if (this.discovery) return this.discovery;
      const cfg = await this.loadConfig();
      let res;
      try {
        res = await fetch(L.discoveryUrl(cfg.issuer), { cache: 'no-store' });
      } catch (err) {
        throw new L.ApiError({ status: 0, code: 'issuer_unreachable', details: [], message: `Could not reach the identity provider at ${cfg.issuer}: ${err.message}` });
      }
      if (!res.ok) throw new L.ApiError(L.normalizeError(res.status, null, res.headers));
      const doc = await res.json();
      const problems = L.validateDiscovery(doc, cfg.issuer);
      if (problems.length) throw new L.ApiError({ status: 200, code: 'issuer_invalid', message: 'The identity provider discovery document is not usable.', details: problems });
      this.discovery = doc;
      return doc;
    },

    async authorizeUrl(prompt) {
      const cfg = await this.loadConfig();
      const disco = await this.loadDiscovery();
      const verifier = L.randomBase64url(48);
      const flow = {
        verifier,
        state: L.randomBase64url(24),
        nonce: L.randomBase64url(24),
      };
      const url = L.buildAuthorizeUrl({
        endpoint: disco.authorization_endpoint,
        clientId: cfg.client_id,
        redirectUri: this.redirectUri(),
        scope: L.chooseScope(cfg.scope, disco),
        state: flow.state,
        nonce: flow.nonce,
        challenge: await L.pkceChallenge(verifier),
        audience: cfg.audience,
        prompt,
      });
      return { url, flow };
    },

    async signIn(returnTo) {
      const { url, flow } = await this.authorizeUrl();
      flow.returnTo = returnTo || '#/requests';
      sessionStorage.setItem(SESSION_KEY, JSON.stringify(flow));
      window.location.assign(url);
    },

    async exchange(params) {
      const cfg = await this.loadConfig();
      const disco = await this.loadDiscovery();
      const body = new URLSearchParams(Object.assign({ client_id: cfg.client_id }, params));
      let res;
      try {
        res = await fetch(disco.token_endpoint, {
          method: 'POST',
          headers: { 'Content-Type': 'application/x-www-form-urlencoded', Accept: 'application/json' },
          body,
          cache: 'no-store',
        });
      } catch (err) {
        throw new L.ApiError({ status: 0, code: 'token_endpoint_unreachable', details: [], message: `Could not reach the token endpoint: ${err.message}` });
      }
      let json = null;
      try { json = await res.json(); } catch (_) { /* below */ }
      if (!res.ok || !json || !json.access_token) {
        throw new L.ApiError({
          status: res.status,
          code: (json && json.error) || `http_${res.status}`,
          message: (json && json.error_description) || 'The identity provider did not issue a token.',
          details: [],
        });
      }
      return json;
    },

    adopt(tokenResponse, nonce) {
      const idClaims = L.decodeJwtClaims(tokenResponse.id_token);
      if (nonce && idClaims && idClaims.nonce !== nonce) {
        throw new L.ApiError({ status: 200, code: 'nonce_mismatch', details: [], message: 'The sign-in response did not match this browser session. Sign in again.' });
      }
      const previousRefresh = this.tokens && this.tokens.refresh;
      this.tokens = {
        access: tokenResponse.access_token,
        id: tokenResponse.id_token || null,
        refresh: tokenResponse.refresh_token || previousRefresh || null,
        expiresAt: Date.now() + (Number(tokenResponse.expires_in) || 300) * 1000,
      };
      const accessClaims = L.decodeJwtClaims(tokenResponse.access_token);
      // Opaque access tokens carry no claims; fall back to the ID token for display and gating.
      this.claims = accessClaims || idClaims || {};
      const merged = Object.assign({}, idClaims || {}, accessClaims || {});
      this.roles = L.rolesFromClaims(merged, (this.config && this.config.roles_claim) || 'roles');
      this.scheduleRenewal();
      renderIdentity();
    },

    scheduleRenewal() {
      window.clearTimeout(this._timer);
      const wait = Math.max(5000, this.tokens.expiresAt - Date.now() - 60000);
      this._timer = window.setTimeout(() => { this.reauth().catch(() => { /* surfaced on next request */ }); }, wait);
    },

    async handleRedirect(search) {
      const params = new URLSearchParams(search);
      const stored = sessionStorage.getItem(SESSION_KEY);
      sessionStorage.removeItem(SESSION_KEY);
      const flow = stored ? JSON.parse(stored) : null;
      if (params.get('error')) {
        throw new L.ApiError({ status: 200, code: params.get('error'), message: params.get('error_description') || 'The identity provider refused the sign-in.', details: [] });
      }
      if (!flow || params.get('state') !== flow.state) {
        throw new L.ApiError({ status: 200, code: 'state_mismatch', details: [], message: 'The sign-in response does not belong to this browser session. Sign in again.' });
      }
      const tokenResponse = await this.exchange({
        grant_type: 'authorization_code',
        code: params.get('code'),
        redirect_uri: this.redirectUri(),
        code_verifier: flow.verifier,
      });
      this.adopt(tokenResponse, flow.nonce);
      return flow.returnTo || '#/requests';
    },

    // Single-flight: concurrent 401s and the renewal timer share one attempt.
    reauth() {
      if (!this._refreshing) {
        this._refreshing = this._renew().finally(() => { this._refreshing = null; });
      }
      return this._refreshing;
    },

    async _renew() {
      if (this.tokens && this.tokens.refresh) {
        try {
          this.adopt(await this.exchange({ grant_type: 'refresh_token', refresh_token: this.tokens.refresh }));
          return;
        } catch (err) {
          if (this.tokens) this.tokens.refresh = null; // revoked or expired; fall through
        }
      }
      try {
        await this._silent();
      } catch (err) {
        throw new AuthRequired('The session has ended. Sign in again.');
      }
    },

    // Hidden-iframe authorization request with prompt=none; the framed copy of this page
    // posts its redirect query back (see boot).
    _silent() {
      return new Promise((resolve, reject) => {
        this.authorizeUrl('none').then(({ url, flow }) => {
          const frame = h('iframe', { src: url, title: 'Silent sign-in', hidden: true, tabindex: '-1', 'aria-hidden': 'true' });
          const finish = (fn, arg) => {
            window.removeEventListener('message', onMessage);
            window.clearTimeout(timer);
            frame.remove();
            fn(arg);
          };
          const onMessage = (ev) => {
            if (ev.origin !== window.location.origin || !ev.data || typeof ev.data.relayOidc !== 'string') return;
            const params = new URLSearchParams(ev.data.relayOidc);
            if (params.get('error') || params.get('state') !== flow.state) {
              finish(reject, new Error(params.get('error') || 'state mismatch'));
              return;
            }
            this.exchange({
              grant_type: 'authorization_code',
              code: params.get('code'),
              redirect_uri: this.redirectUri(),
              code_verifier: flow.verifier,
            }).then((tokens) => { this.adopt(tokens, flow.nonce); finish(resolve); }, (err) => finish(reject, err));
          };
          const timer = window.setTimeout(() => finish(reject, new Error('silent sign-in timed out')), SILENT_TIMEOUT_MS);
          window.addEventListener('message', onMessage);
          document.body.append(frame);
        }, reject);
      });
    },

    async getToken() {
      if (!this.tokens) throw new AuthRequired('Not signed in.');
      if (this.tokens.expiresAt - Date.now() < EXPIRY_SKEW_MS) await this.reauth();
      return this.tokens.access;
    },

    clear() {
      window.clearTimeout(this._timer);
      this.tokens = null;
      this.claims = null;
      this.roles = [];
    },
  };

  /* ------------------------------------------------------------------------------- API */

  async function api(path, opts) {
    const o = Object.assign({ method: 'GET', retry: true }, opts);
    const url = new URL(path, window.location.origin);
    for (const [k, v] of Object.entries(o.query || {})) {
      if (v !== undefined && v !== null && v !== '') url.searchParams.set(k, v);
    }
    const headers = { Accept: 'application/json' };
    if (o.json !== undefined) headers['Content-Type'] = 'application/json';
    if (o.contentType) headers['Content-Type'] = o.contentType;
    if (o.idempotencyKey) headers['Idempotency-Key'] = o.idempotencyKey;
    const token = await auth.getToken();
    headers.Authorization = `Bearer ${token}`;
    let res;
    try {
      res = await fetch(url, {
        method: o.method,
        headers,
        body: o.json !== undefined ? JSON.stringify(o.json) : o.body,
        cache: 'no-store',
        signal: o.signal,
      });
    } catch (err) {
      if (err && err.name === 'AbortError') throw err;
      throw new L.ApiError({
        status: 0, code: 'network_error', details: [],
        message: `Could not reach the Relay API (${err.message}). The request may or may not have been received.`,
      });
    }
    if (res.status === 401 && o.retry) {
      await auth.reauth(); // throws AuthRequired when silent renewal is impossible
      return api(path, Object.assign({}, o, { retry: false }));
    }
    const text = await res.text();
    let body = null;
    if (text) {
      try { body = JSON.parse(text); } catch (_) { body = text; }
    }
    if (!res.ok) throw new L.ApiError(L.normalizeError(res.status, body, res.headers));
    return body;
  }

  // Wraps a loader so a stale response never overwrites a newer one.
  function latestOnly(loader) {
    let generation = 0;
    return async (...args) => {
      const mine = (generation += 1);
      const result = await loader(...args);
      return { result, stale: mine !== generation };
    };
  }

  function debounce(fn, ms) {
    let t = null;
    const wrapped = (...a) => {
      window.clearTimeout(t);
      t = window.setTimeout(() => fn(...a), ms);
    };
    wrapped.cancel = () => window.clearTimeout(t);
    return wrapped;
  }

  /* ------------------------------------------------------------------- confirm dialog */

  const keys = new L.KeyTracker();

  /*
   * One dialog for every command. The Idempotency-Key is chosen when the body is first
   * submitted and reused for retries of the same body: after a dropped connection the
   * outcome is unknown, and resending with the same key lets the server apply it once.
   */
  function openCommandDialog(spec) {
    const dlg = $('#dialog');
    const form = $('#dialog-form');
    const errEl = $('#dialog-error');
    const noteEl = $('#dialog-note');
    const confirm = $('#dialog-confirm');
    const opener = document.activeElement;
    $('#dialog-title').textContent = spec.title;
    $('#dialog-summary').textContent = spec.summary || '';
    const fields = $('#dialog-fields');
    fill(fields, ...spec.fields);
    errEl.hidden = true;
    noteEl.hidden = true;
    confirm.textContent = spec.confirmLabel;
    confirm.className = `btn ${spec.danger ? 'btn-danger' : 'btn-primary'}`;
    confirm.disabled = false;

    form.onsubmit = async (ev) => {
      ev.preventDefault();
      errEl.hidden = true;
      noteEl.hidden = true;
      const collected = spec.collect();
      if (collected.error) {
        errEl.textContent = collected.error;
        errEl.hidden = false;
        if (collected.focus) collected.focus.focus();
        return;
      }
      const key = keys.keyFor(spec.scope, [collected.body, collected.raw || null]);
      const label = confirm.textContent;
      confirm.disabled = true;
      confirm.textContent = 'Working';
      try {
        const result = await spec.submit(collected.body, key);
        if (result && result.accepted === false) {
          noteEl.textContent = result.message || 'The command was not accepted.';
          noteEl.hidden = false;
          keys.settle(spec.scope);
          return;
        }
        keys.settle(spec.scope);
        dlg.close();
        announce(spec.doneMessage ? spec.doneMessage(result) : 'Done.');
        if (spec.onDone) spec.onDone(result);
      } catch (err) {
        if (err instanceof AuthRequired) { dlg.close(); showSignIn(err.message); return; }
        const info = err instanceof L.ApiError ? err.info : { code: 'client_error', message: String(err.message || err), details: [] };
        const unknown = info.code === 'network_error';
        fill(errEl, 
          mono(info.code), ` ${info.message}`,
          info.details && info.details.length ? h('ul', { class: 'error-list' }, info.details.map((d) => h('li', { text: d }))) : null,
          unknown ? h('span', { class: 'error-meta', text: ' Confirm again to retry: the same Idempotency-Key is reused, so the command is applied at most once.' }) : null);
        errEl.hidden = false;
        if (!unknown && info.status >= 400 && info.status < 500) keys.settle(spec.scope);
      } finally {
        confirm.disabled = false;
        confirm.textContent = label;
      }
    };
    $('#dialog-cancel').onclick = () => dlg.close();
    dlg.addEventListener('close', () => { if (opener && opener.isConnected) opener.focus(); }, { once: true });
    dlg.showModal();
    const first = fields.querySelector('input, textarea, select');
    (first || confirm).focus();
  }

  function field(id, label, control, hint) {
    return h('div', { class: 'field' },
      h('label', { for: id, text: label }),
      control,
      hint ? h('p', { class: 'hint', id: `${id}-hint`, text: hint }) : null);
  }

  /* ------------------------------------------------------------------------- shell */

  const root = () => $('#main');
  const S = { view: null, stream: null, streamState: 'idle' };

  function renderIdentity() {
    const claims = auth.claims || {};
    $('#whoami').hidden = !auth.tokens;
    $('#nav').hidden = !auth.tokens;
    $('#nav-policies').hidden = !L.isAdmin(auth.roles);
    $('#whoami-name').textContent = claims.name || claims.preferred_username || claims.email || claims.sub || '';
    fill($('#whoami-roles'), ...(auth.roles.length
      ? auth.roles.map((r) => h('span', { class: 'chip', text: r }))
      : [h('span', { class: 'chip chip-none', text: 'no roles' })]));
  }

  function setStreamState(state, detail) {
    S.streamState = state;
    const labels = { idle: 'Not connected', connecting: 'Connecting', live: 'Live updates on', reconnecting: 'Live updates interrupted, reconnecting', offline: 'Live updates off' };
    $('#stream-state').dataset.state = state;
    $('#stream-label').textContent = labels[state] || state;
    $('#stream-state').title = detail || '';
  }

  function startStream() {
    if (S.stream) return;
    S.stream = L.createStreamClient({
      url: new URL('/v1/stream', window.location.origin).toString(),
      getToken: () => auth.getToken(),
      onUnauthorized: () => auth.reauth(),
      onState: setStreamState,
      onResync: () => { if (S.view && S.view.refresh) S.view.refresh(); },
      onEvent: (ev) => {
        let data = null;
        try { data = JSON.parse(ev.data); } catch (_) { return; }
        if (S.view && S.view.onChange) S.view.onChange(ev.event, data || {});
      },
    });
    S.stream.start().catch((err) => setStreamState('offline', String(err.message || err)));
  }

  function stopStream() {
    if (S.stream) S.stream.stop();
    S.stream = null;
    setStreamState('idle');
  }

  function showSignIn(reason) {
    stopStream();
    auth.clear();
    renderIdentity();
    disposeView();
    const main = root();
    const note = h('p', { class: 'signin-note', role: 'status' }, reason || '');
    const btn = h('button', { type: 'button', class: 'btn btn-primary', onclick: async () => {
      btn.disabled = true;
      try {
        await auth.signIn(window.location.hash || '#/requests');
      } catch (err) {
        btn.disabled = false;
        fill(note, errorPanel(err));
      }
    } }, 'Sign in');
    fill(main, h('section', { class: 'signin' },
      h('h1', { text: 'Sign in to Relay' }),
      h('p', { text: 'Operators sign in with the organisation identity provider. Your roles decide which commands are offered.' }),
      note, btn));
    btn.focus();
  }

  function disposeView() {
    if (S.view && S.view.dispose) S.view.dispose();
    S.view = null;
  }

  /* ---------------------------------------------------------------------------- router */

  function parseHash() {
    const raw = window.location.hash.replace(/^#\/?/, '');
    const [pathPart, queryPart] = raw.split('?');
    const segments = pathPart.split('/').filter(Boolean).map(decodeURIComponent);
    return { name: segments[0] || 'requests', id: segments[1] || null, query: new URLSearchParams(queryPart || '') };
  }

  const VIEWS = {
    requests: (r) => (r.id ? requestDetailView(r.id) : requestsView(r.query)),
    calls: () => callsView(),
    attention: () => attentionView(),
    conversations: (r) => conversationView(r.id),
    policies: () => policiesView(),
    capabilities: () => capabilitiesView(),
  };

  function route() {
    if (!auth.tokens) return;
    const r = parseHash();
    for (const a of document.querySelectorAll('#nav a')) {
      if (a.dataset.route === r.name) a.setAttribute('aria-current', 'page');
      else a.removeAttribute('aria-current');
    }
    disposeView();
    const make = VIEWS[r.name] || VIEWS.requests;
    const main = root();
    fill(main);
    S.view = make(r);
    S.view.mount(main);
    document.title = `${S.view.title || 'Console'} - Relay operator console`;
    main.focus({ preventScroll: true });
  }

  /* ------------------------------------------------------------------ view helpers */

  // Common scaffolding: a view declares load(), render(data) and which stream events it cares about.
  function loadingBox() { return h('p', { class: 'loading', text: 'Loading.' }); }

  function relationLink(href, text) {
    return h('a', { href, text });
  }

  /* ------------------------------------------------------------------- request queue */

  const STAGES = ['intake', 'triage', 'awaiting_emergency_ack', 'awaiting_approval', 'sourcing', 'awaiting_manual_assignment', 'scheduling', 'scheduled', 'awaiting_verification', 'closed', 'cancelled', 'rejected', 'merged'];
  const SEVERITIES = ['emergency', 'urgent', 'routine'];
  const PENDING_LABEL = {
    approval: 'Approval decision',
    emergency_ack: 'Emergency acknowledgement',
    manual_assignment: 'Vendor assignment',
    vendor_response: 'Vendor response',
    tenant_slot: 'Tenant slot choice',
    completion: 'Completion report',
    verification: 'Tenant verification',
  };
  const pendingLabel = (k) => PENDING_LABEL[k] || k.replace(/_/g, ' ');

  function select(id, label, options, value) {
    const sel = h('select', { id },
      h('option', { value: '', text: 'Any' }),
      options.map((o) => h('option', { value: o, text: o.replace(/_/g, ' '), selected: o === value })));
    return h('div', { class: 'field field-inline' }, h('label', { for: id, text: label }), sel);
  }

  function requestsView(query) {
    const filters = { stage: query.get('stage') || '', severity: query.get('severity') || '', unit: query.get('unit') || '' };
    let items = [];
    let cursor = null;
    const results = h('div', { class: 'results' });
    const count = h('p', { class: 'count', role: 'status' });
    const load = latestOnly((cur) => api('/v1/requests', { query: { stage: filters.stage, severity: filters.severity, unit: filters.unit, cursor: cur } }));

    function syncUrl() {
      const q = new URLSearchParams();
      for (const [k, v] of Object.entries(filters)) if (v) q.set(k, v);
      const qs = q.toString();
      window.history.replaceState(null, '', `#/requests${qs ? `?${qs}` : ''}`);
    }

    function paint() {
      const ordered = L.orderRequests(items);
      const waiting = ordered.filter(L.needsHuman).length;
      count.textContent = items.length
        ? `${items.length} request${items.length === 1 ? '' : 's'} shown, ${waiting} waiting on a person`
        : '';
      if (!items.length) {
        fill(results, empty('No requests match these filters.'));
        return;
      }
      const table = h('table', { class: 'grid' },
        h('caption', { class: 'sr-only', text: 'Maintenance requests; those waiting on a person are listed first' }),
        h('thead', {}, h('tr', {}, ['Severity', 'Waiting on', 'Request', 'Unit', 'Stage', 'Updated'].map((t) => h('th', { scope: 'col', text: t })))),
        h('tbody', {}, ordered.map((item) => {
          const id = L.requestId(item);
          const kinds = L.pendingKinds(item).filter((k) => ['approval', 'emergency_ack', 'manual_assignment'].includes(k) || L.needsHuman(item));
          return h('tr', { class: L.needsHuman(item) ? 'needs-action' : null },
            h('td', {}, badge('sev', item.severity || 'unknown')),
            h('td', {}, kinds.length ? kinds.map((k) => h('span', { class: 'waiting', text: pendingLabel(k) })) : h('span', { class: 'muted', text: 'Nothing' })),
            h('td', {}, h('a', { href: `#/requests/${encodeURIComponent(id)}`, text: item.title || id }),
              item.category ? h('span', { class: 'sub', text: item.category.replace(/_/g, ' ') }) : null),
            h('td', { text: [item.unit_label || item.unit_ref, item.property_label || item.property_ref].filter(Boolean).join(', ') }),
            h('td', {}, badge('stage', item.stage || 'unknown')),
            h('td', {}, timeEl(item.updated_at)));
        })));
      const more = cursor ? h('button', { type: 'button', class: 'btn', onclick: () => fetchPage(cursor, true) }, 'Load more') : null;
      fill(results, table, more);
    }

    async function fetchPage(cur, append) {
      try {
        const { result, stale } = await load(cur);
        if (stale) return;
        const page = L.listItems(result);
        items = append ? L.mergeById(items, page, L.requestId) : page;
        cursor = (result && result.next_cursor) || null;
        paint();
      } catch (err) {
        if (err instanceof AuthRequired) { showSignIn(err.message); return; }
        fill(results, errorPanel(err, () => fetchPage(null, false)));
      }
    }

    const refresh = () => fetchPage(null, false);
    const refreshSoon = debounce(refresh, 300);

    return {
      title: 'Requests',
      mount(main) {
        const onFilter = () => {
          filters.stage = $('#flt-stage').value;
          filters.severity = $('#flt-severity').value;
          filters.unit = $('#flt-unit').value.trim();
          syncUrl();
          refresh();
        };
        const unitInput = h('input', { id: 'flt-unit', type: 'search', value: filters.unit, autocomplete: 'off', onchange: onFilter });
        main.append(
          h('h1', { text: 'Requests' }),
          h('form', { class: 'filters', role: 'search', 'aria-label': 'Filter requests', onsubmit: (e) => { e.preventDefault(); onFilter(); } },
            select('flt-stage', 'Stage', STAGES, filters.stage),
            select('flt-severity', 'Severity', SEVERITIES, filters.severity),
            h('div', { class: 'field field-inline' }, h('label', { for: 'flt-unit', text: 'Unit' }), unitInput)),
          count, results);
        for (const id of ['flt-stage', 'flt-severity']) $(`#${id}`).addEventListener('change', onFilter);
        results.append(loadingBox());
        refresh();
      },
      refresh,
      onChange(kind) { if (kind === 'request') refreshSoon(); },
      dispose() { refreshSoon.cancel(); },
    };
  }

  /* ------------------------------------------------------------------ request detail */

  function kv(label, value) {
    return h('div', { class: 'kv' }, h('dt', { text: label }), h('dd', {}, value === undefined || value === null || value === '' ? h('span', { class: 'muted', text: 'none' }) : value));
  }

  function actorName(a) {
    if (!a) return '';
    if (typeof a === 'string') return a;
    return a.display_name || a.name || a.id || a.kind || '';
  }

  function availableActions(detail) {
    const kinds = L.pendingKinds(detail);
    const stage = detail.stage;
    const out = [];
    if (kinds.includes('approval') && L.canAct('approval', auth.roles)) out.push('approval');
    if (kinds.includes('emergency_ack') && L.canAct('emergency-ack', auth.roles)) out.push('emergency-ack');
    if (['sourcing', 'awaiting_manual_assignment'].includes(stage) || kinds.includes('manual_assignment')) {
      if (L.canAct('assign-vendor', auth.roles)) out.push('assign-vendor');
    }
    if (['scheduling', 'scheduled'].includes(stage) && L.canAct('reschedule', auth.roles)) out.push('reschedule');
    if (!L.isTerminal(stage) && L.canAct('cancel', auth.roles)) out.push('cancel');
    return out;
  }

  const ACTION_BUTTON = {
    approval: ['Decide approval', 'btn-primary'],
    'emergency-ack': ['Acknowledge emergency', 'btn-primary'],
    'assign-vendor': ['Assign vendor', 'btn'],
    reschedule: ['Reschedule', 'btn'],
    cancel: ['Cancel request', 'btn-danger-quiet'],
  };

  function requestDetailView(id) {
    const head = h('div', { class: 'detail-head' });
    const pendingBox = h('section', { class: 'panel', 'aria-labelledby': 'h-pending' });
    const actionsBox = h('div', { class: 'actions', role: 'group', 'aria-label': 'Commands' });
    const factsBox = h('section', { class: 'panel', 'aria-labelledby': 'h-facts' });
    const timelineBox = h('section', { class: 'panel', 'aria-labelledby': 'h-timeline' });
    const decisionsBox = h('section', { class: 'panel', 'aria-labelledby': 'h-decisions' });
    let current = null;
    const loadAll = latestOnly(() => Promise.allSettled([
      api(`/v1/requests/${encodeURIComponent(id)}`),
      api(`/v1/requests/${encodeURIComponent(id)}/timeline`),
      api(`/v1/requests/${encodeURIComponent(id)}/decisions`),
    ]));

    function paintDetail(d) {
      current = d;
      const sched = d.schedule || (d.scheduled_start ? { start: d.scheduled_start, end: d.scheduled_end } : null);
      fill(head, 
        h('p', { class: 'crumb' }, h('a', { href: '#/requests', text: 'Requests' }), ' / ', mono(id)),
        h('h1', { text: d.title || id }),
        h('p', { class: 'badges' }, badge('sev', d.severity || 'unknown'), badge('stage', d.stage || 'unknown'),
          d.category ? h('span', { class: 'sub', text: d.category.replace(/_/g, ' ') }) : null,
          (d.flags || []).map((f) => h('span', { class: 'chip', text: f.replace(/_/g, ' ') }))));
      document.title = `${d.title || id} - Relay operator console`;

      const pending = Array.isArray(d.pending) ? d.pending : [];
      fill(pendingBox, h('h2', { id: 'h-pending', text: 'Waiting on' }),
        pending.length
          ? h('ul', { class: 'pending-list' }, pending.map((p) => h('li', {},
            h('strong', { text: pendingLabel(p.kind) }),
            p.detail ? h('span', { text: ` ${p.detail}` }) : null,
            h('span', { class: 'sub' }, 'since ', timeEl(p.since), p.deadline ? [' - due ', timeEl(p.deadline)] : null))))
          : empty(L.isTerminal(d.stage) ? 'This request is finished.' : d.live_unavailable_reason ? `The live workflow state could not be read (${d.live_unavailable_reason}). The stage shown is the last saved one.` : 'No person is being waited on right now.'));

      const actions = availableActions(d);
      fill(actionsBox, ...actions.map((a) => h('button', {
        type: 'button', class: `btn ${ACTION_BUTTON[a][1]}`, onclick: () => openAction(a, d),
      }, ACTION_BUTTON[a][0])));
      if (!actions.length) {
        fill(actionsBox, h('p', { class: 'muted', text: L.isTerminal(d.stage) ? 'No commands are available for a finished request.' : 'Your roles do not allow a command on this request right now.' }));
      }

      fill(factsBox, h('h2', { id: 'h-facts', text: 'Details' }),
        d.description ? h('p', { class: 'description', text: d.description }) : null,
        h('dl', { class: 'facts' },
          kv('Unit', [d.unit_label || d.unit_ref, d.property_label || d.property_ref].filter(Boolean).join(', ')),
          kv('Vendor', d.vendor_ref || d.assigned_vendor_ref),
          kv('Scheduled', sched && sched.start ? `${absTime(sched.start)} to ${absTime(sched.end)}` : null),
          kv('Duplicate of', d.duplicate_of ? h('a', { href: `#/requests/${encodeURIComponent(d.duplicate_of)}`, text: d.duplicate_of }) : null),
          kv('Policy version', d.policy_version),
          kv('Conversation', d.conversation_id ? h('a', { href: `#/conversations/${encodeURIComponent(d.conversation_id)}`, text: 'Open the conversation' }) : null),
          kv('Workflow', d.workflow_id ? mono(d.workflow_id) : null)));
    }

    function paintTimeline(entries) {
      const sorted = entries.slice().sort((a, b) => Date.parse(b.at) - Date.parse(a.at));
      fill(timelineBox, h('h2', { id: 'h-timeline', text: 'Timeline, newest first' }),
        sorted.length ? h('ol', { class: 'timeline' }, sorted.map((e) => h('li', {},
          h('span', { class: 'tl-time' }, timeEl(e.at)),
          h('span', { class: 'tl-kind', text: String(e.kind || '').replace(/[._]/g, ' ') }),
          h('span', { class: 'tl-actor', text: actorName(e.actor) }),
          h('span', { class: 'tl-summary', text: e.summary || '' })))) : empty('Nothing has happened yet.'));
    }

    function paintDecisions(rows) {
      fill(decisionsBox, h('h2', { id: 'h-decisions', text: 'Decisions' }),
        rows.length ? h('table', { class: 'grid' },
          h('thead', {}, h('tr', {}, ['Decision', 'Outcome', 'By', 'Reason', 'Amount', 'When'].map((t) => h('th', { scope: 'col', text: t })))),
          h('tbody', {}, rows.map((r) => h('tr', {},
            h('td', { text: String(r.kind || '').replace(/_/g, ' ') }),
            h('td', { text: r.outcome || '' }),
            h('td', { text: actorName(r.actor) || r.actor_name || r.actor_id || '' }),
            h('td', { text: r.reason || '' }),
            h('td', { text: r.amount_cents === null || r.amount_cents === undefined ? '' : (r.amount_cents / 100).toFixed(2) }),
            h('td', {}, timeEl(r.decided_at)))))) : empty('No human decisions recorded.'));
    }

    async function refresh() {
      let settled;
      try {
        const out = await loadAll();
        if (out.stale) return;
        settled = out.result;
      } catch (err) {
        if (err instanceof AuthRequired) showSignIn(err.message);
        return;
      }
      const [detail, timeline, decisions] = settled;
      for (const r of settled) {
        if (r.status === 'rejected' && r.reason instanceof AuthRequired) { showSignIn(r.reason.message); return; }
      }
      if (detail.status === 'rejected') {
        fill(head, h('p', { class: 'crumb' }, h('a', { href: '#/requests', text: 'Requests' })), errorPanel(detail.reason, refresh));
        for (const box of [pendingBox, actionsBox, factsBox, timelineBox, decisionsBox]) fill(box);
        return;
      }
      paintDetail(L.flattenRequestDetail(detail.value));
      if (timeline.status === 'fulfilled') paintTimeline(L.listItems(timeline.value));
      else fill(timelineBox, h('h2', { id: 'h-timeline', text: 'Timeline' }), errorPanel(timeline.reason, refresh));
      if (decisions.status === 'fulfilled') paintDecisions(L.listItems(decisions.value));
      else fill(decisionsBox, h('h2', { id: 'h-decisions', text: 'Decisions' }), errorPanel(decisions.reason, refresh));
    }

    function openAction(action, d) {
      const spec = ACTION_SPECS[action](d);
      spec.scope = `${action}:${id}`;
      spec.submit = (body, key) => api(`/v1/requests/${encodeURIComponent(id)}/${action}`, { method: 'POST', json: body, idempotencyKey: key });
      spec.onDone = () => refresh();
      openCommandDialog(spec);
    }

    const refreshSoon = debounce(refresh, 300);
    return {
      title: 'Request',
      mount(main) {
        main.append(head, actionsBox, h('div', { class: 'columns' }, h('div', {}, pendingBox, factsBox), h('div', {}, timelineBox, decisionsBox)));
        head.append(loadingBox());
        refresh();
      },
      refresh,
      onChange(kind, data) { if (kind === 'request' && (!data.id || data.id === id)) refreshSoon(); },
      dispose() { refreshSoon.cancel(); current = null; },
    };
  }

  function textarea(id, rows) { return h('textarea', { id, rows: rows || 3, maxlength: 2000 }); }

  const ACTION_SPECS = {
    approval(d) {
      const approve = h('input', { type: 'radio', name: 'decision', id: 'f-approve', value: 'approve', checked: true });
      const reject = h('input', { type: 'radio', name: 'decision', id: 'f-reject', value: 'reject' });
      const amount = h('input', { id: 'f-amount', type: 'text', inputmode: 'decimal', autocomplete: 'off', 'aria-describedby': 'f-amount-hint' });
      const reason = textarea('f-reason');
      const confirmBtn = () => $('#dialog-confirm');
      const sync = () => { confirmBtn().textContent = approve.checked ? 'Approve' : 'Reject'; amount.disabled = !approve.checked; };
      const group = h('fieldset', { class: 'choice' }, h('legend', { text: 'Decision' }),
        h('label', { class: 'choice-item' }, approve, ' Approve'), h('label', { class: 'choice-item' }, reject, ' Reject'));
      group.addEventListener('change', sync);
      window.setTimeout(sync, 0);
      return {
        title: 'Decide approval',
        summary: `${d.title || d.request_id}. Your name and roles are recorded with the decision.`,
        confirmLabel: 'Approve',
        fields: [group,
          field('f-amount', 'Approved spending limit (optional)', amount, 'Amount in major currency units (not cents), at most two decimals, for example 250.00. It cannot exceed your policy limit.'),
          field('f-reason', 'Reason (required when rejecting)', reason)],
        collect() {
          const approved = approve.checked;
          const reasonText = reason.value.trim();
          if (!approved && !reasonText) return { error: 'Enter a reason for rejecting.', focus: reason };
          const cents = approved ? L.parseMinorUnits(amount.value) : { ok: true, value: null };
          if (!cents.ok) return { error: cents.error, focus: amount };
          const body = { approved };
          if (reasonText) body.reason = reasonText;
          if (cents.value !== null) body.approved_amount_cents = cents.value;
          return { body };
        },
        doneMessage: () => 'Decision recorded.',
      };
    },
    'emergency-ack'(d) {
      const note = textarea('f-note');
      return {
        title: 'Acknowledge emergency',
        summary: `${d.title || d.request_id}. Acknowledging tells the system a person has taken responsibility for this emergency.`,
        confirmLabel: 'Acknowledge',
        fields: [field('f-note', 'Note (optional)', note)],
        collect() { const body = {}; if (note.value.trim()) body.note = note.value.trim(); return { body }; },
        doneMessage: () => 'Emergency acknowledged.',
      };
    },
    cancel(d) {
      const reason = textarea('f-reason');
      const notify = h('input', { type: 'checkbox', id: 'f-notify', checked: true });
      return {
        title: 'Cancel request',
        summary: `${d.title || d.request_id}. Cancelling releases any vendor booking. This cannot be undone.`,
        confirmLabel: 'Cancel request',
        danger: true,
        fields: [field('f-reason', 'Reason (required)', reason), h('div', { class: 'field' }, h('label', { class: 'choice-item' }, notify, ' Tell the tenant'))],
        collect() {
          const text = reason.value.trim();
          if (!text) return { error: 'Enter a reason for cancelling.', focus: reason };
          return { body: { reason: text, notify_tenant: notify.checked } };
        },
        doneMessage: () => 'Request cancelled.',
      };
    },
    reschedule(d) {
      const reason = textarea('f-reason');
      return {
        title: 'Reschedule visit',
        summary: `${d.title || d.request_id}. The current appointment is released and the tenant is offered new times.`,
        confirmLabel: 'Reschedule',
        fields: [field('f-reason', 'Reason (required)', reason)],
        collect() {
          const text = reason.value.trim();
          if (!text) return { error: 'Enter a reason for rescheduling.', focus: reason };
          return { body: { reason: text } };
        },
        doneMessage: () => 'Reschedule started.',
      };
    },
    'assign-vendor'(d) {
      const vendor = h('input', { id: 'f-vendor', type: 'text', autocomplete: 'off', 'aria-describedby': 'f-vendor-hint' });
      const start = h('input', { id: 'f-start', type: 'datetime-local' });
      const end = h('input', { id: 'f-end', type: 'datetime-local' });
      const quote = h('input', { id: 'f-quote', type: 'text', inputmode: 'decimal', autocomplete: 'off' });
      return {
        title: 'Assign vendor',
        summary: `${d.title || d.request_id}. The vendor is booked directly, skipping the preference list.`,
        confirmLabel: 'Assign vendor',
        fields: [
          field('f-vendor', 'Vendor reference', vendor, 'The property system reference, for example buildium:vendor:2001.'),
          field('f-start', 'Window start (optional, your time zone)', start),
          field('f-end', 'Window end', end),
          field('f-quote', 'Quote (optional)', quote, 'Currency units, for example 180.00.')],
        collect() {
          const ref = vendor.value.trim();
          if (!ref) return { error: 'Enter the vendor reference.', focus: vendor };
          const body = { vendor_ref: ref };
          if (start.value || end.value) {
            const s = Date.parse(start.value);
            const e = Date.parse(end.value);
            if (Number.isNaN(s) || Number.isNaN(e)) return { error: 'Enter both the start and the end of the window.', focus: start };
            if (e <= s) return { error: 'The window must end after it starts.', focus: end };
            body.window = { start: new Date(s).toISOString(), end: new Date(e).toISOString() };
          }
          const cents = L.parseMinorUnits(quote.value);
          if (!cents.ok) return { error: cents.error, focus: quote };
          if (cents.value !== null) body.quote_cents = cents.value;
          return { body };
        },
        doneMessage: () => 'Vendor assigned.',
      };
    },
  };

  /* ---------------------------------------------------------------------- active calls */

  function callsView() {
    let calls = [];
    const box = h('div', { class: 'results' });
    const load = latestOnly(() => api('/v1/calls/active'));

    function paint() {
      if (!calls.length) { fill(box, empty('No calls are in progress.')); return; }
      fill(box, h('table', { class: 'grid' },
        h('caption', { class: 'sr-only', text: 'Calls in progress' }),
        h('thead', {}, h('tr', {}, ['Caller', 'Line', 'Carrier', 'Elapsed', 'Conversation'].map((t) => h('th', { scope: 'col', text: t })))),
        h('tbody', {}, calls.map((c) => {
          const started = c.connected_at || c.started_at;
          const cid = c.conversation_id;
          return h('tr', {},
            h('td', { text: c.from_address || c.from_number || c.from || 'unknown' }),
            h('td', { text: c.to_address || c.to_number || c.to || '' }),
            h('td', { text: c.carrier || '' }),
            h('td', {}, started ? h('span', { class: 'mono', 'data-elapsed-since': started, text: L.formatDuration((Date.now() - Date.parse(started)) / 1000) }) : ''),
            h('td', {}, cid ? h('a', { href: `#/conversations/${encodeURIComponent(cid)}`, text: 'Open transcript' }) : h('span', { class: 'muted', text: 'not linked yet' })));
        }))));
    }

    async function refresh() {
      try {
        const { result, stale } = await load();
        if (stale) return;
        const before = calls.length;
        calls = L.listItems(result);
        paint();
        if (calls.length !== before) announce(`${calls.length} active call${calls.length === 1 ? '' : 's'}`);
      } catch (err) {
        if (err instanceof AuthRequired) { showSignIn(err.message); return; }
        fill(box, errorPanel(err, refresh));
      }
    }
    const refreshSoon = debounce(refresh, 250);
    return {
      title: 'Active calls',
      mount(main) { main.append(h('h1', { text: 'Active calls' }), box); box.append(loadingBox()); refresh(); },
      refresh,
      onChange(kind) { if (kind === 'call') refreshSoon(); },
      dispose() { refreshSoon.cancel(); },
    };
  }

  /* -------------------------------------------------------------------------- attention */

  // Work no automated path will finish: messages no provider can send, and conversations
  // the assistant handed to staff (each also notified the policy's escalation contact).
  function attentionView() {
    const stuckBox = h('div', { class: 'results' });
    const handoffBox = h('div', { class: 'results' });
    const load = latestOnly(() => Promise.all([api('/v1/delivery/undeliverable'), api('/v1/handoffs')]));

    function paintStuck(rows) {
      if (!rows.length) { fill(stuckBox, empty('Every waiting message has a configured provider.')); return; }
      fill(stuckBox, h('table', { class: 'grid' },
        h('caption', { class: 'sr-only', text: 'Outbound messages with no configured provider' }),
        h('thead', {}, h('tr', {}, ['Portfolio', 'Channel', 'Waiting', 'Oldest', 'Settings needed'].map((t) => h('th', { scope: 'col', text: t })))),
        h('tbody', {}, rows.map((r) => h('tr', { class: r.channel === 'page' ? 'needs-action' : '' },
          h('td', { text: r.portfolio }),
          h('td', {}, badge('channel', r.channel)),
          h('td', { class: 'mono', text: String(r.pending) }),
          h('td', {}, timeEl(r.oldest)),
          h('td', {}, (r.missing || []).length ? (r.missing || []).map((m) => h('div', {}, mono(m))) : h('span', { class: 'muted', text: 'see Capabilities' })))))));
    }

    function paintHandoffs(rows) {
      if (!rows.length) { fill(handoffBox, empty('No handoffs in the last 72 hours.')); return; }
      fill(handoffBox, h('table', { class: 'grid' },
        h('caption', { class: 'sr-only', text: 'Conversations handed to staff, newest first' }),
        h('thead', {}, h('tr', {}, ['When', 'Who', 'Why', 'Since then', 'Conversation'].map((t) => h('th', { scope: 'col', text: t })))),
        h('tbody', {}, rows.map((r) => h('tr', {},
          h('td', {}, timeEl(r.occurred_at)),
          h('td', {}, r.party_name || h('span', { class: 'muted', text: 'unidentified' }), h('div', { class: 'mono', text: r.origin_address })),
          h('td', { text: L.handoffLabel(r.reason) }),
          h('td', {}, Date.parse(r.last_event_at) > Date.parse(r.occurred_at) ? timeEl(r.last_event_at) : h('span', { class: 'muted', text: 'no activity' })),
          h('td', {}, h('a', { href: `#/conversations/${encodeURIComponent(r.conversation_id)}`, text: 'Open transcript' })))))));
    }

    async function refresh() {
      try {
        const { result, stale } = await load();
        if (stale) return;
        const [stuck, handoffs] = result;
        paintStuck(L.listItems(stuck));
        paintHandoffs(L.listItems(handoffs));
      } catch (err) {
        if (err instanceof AuthRequired) { showSignIn(err.message); return; }
        fill(handoffBox, errorPanel(err, refresh));
      }
    }
    const refreshSoon = debounce(refresh, 500);
    return {
      title: 'Attention',
      mount(main) {
        main.append(h('h1', { text: 'Attention' }),
          h('h2', { text: 'Messages no provider can send' }), stuckBox,
          h('h2', { text: 'Handed to staff' }), handoffBox);
        stuckBox.append(loadingBox());
        refresh();
      },
      refresh,
      onChange(kind) { if (kind === 'conversation' || kind === 'outbox') refreshSoon(); },
      dispose() { refreshSoon.cancel(); },
    };
  }

  /* ----------------------------------------------------------------------- conversation */

  function eventRow(ev) {
    const kind = L.eventKind(ev);
    const p = L.eventBody(ev);
    const meta = h('span', { class: 'ev-meta' }, h('span', { class: 'mono', text: `#${ev.seq}` }), ' ', timeEl(ev.occurred_at || ev.at), ev.channel ? h('span', { class: 'chip', text: ev.channel }) : null);
    const row = (cls, who, ...content) => h('li', { class: `ev ${cls}` }, h('div', { class: 'ev-who', text: who }), h('div', { class: 'ev-body' }, ...content), meta);
    switch (kind) {
      case 'user.utterance':
        return row('ev-user', 'Caller', h('p', { text: p.text }),
          p.endpoint_reason ? h('p', { class: 'sub', text: `Turn ended by ${String(p.endpoint_reason).replace(/_/g, ' ')}` }) : null);
      case 'assistant.utterance': {
        const parts = L.splitHeard(p.generated_text, p.heard_text, p.interrupted);
        if (!p.interrupted && parts.consistent) return row('ev-assistant', 'Assistant', h('p', { text: p.heard_text || p.generated_text }));
        return row('ev-assistant ev-interrupted', 'Assistant',
          h('p', {}, h('span', { class: 'heard', text: parts.heard || '(nothing was heard)' }), parts.unheard ? [' ', h('span', { class: 'unheard', text: parts.unheard })] : null),
          h('p', { class: 'sub' }, p.interrupted ? 'Interrupted. Plain text was heard by the caller; struck-through text was generated but not heard.' : 'Heard text differs from generated text.'),
          h('details', {}, h('summary', { text: 'Heard and generated text' }),
            h('dl', { class: 'facts' }, kv('Heard', p.heard_text), kv('Generated', p.generated_text))));
      }
      case 'tool.called':
        return row('ev-tool', 'Tool', h('p', {}, mono(p.name), ' ', h('span', { class: 'sub', text: String(p.effect || '').replace(/_/g, ' ') })),
          h('details', {}, h('summary', { text: 'Arguments' }), h('pre', { text: JSON.stringify(p.arguments, null, 2) })));
      case 'tool.completed':
        return row('ev-tool', 'Tool result', h('p', {}, mono(p.name), ' ', p.cancelled ? badge('stage', 'cancelled') : null, p.is_error ? badge('sev', 'error') : null), h('p', { text: p.content }));
      case 'safety.detected':
        return row('ev-safety', 'Safety', h('p', {}, badge('sev', p.severity || 'unknown'), ' ', String(p.category || '').replace(/_/g, ' '),
          p.guidance_delivered ? ' - guidance delivered' : ' - guidance not delivered'),
          p.rule_ids && p.rule_ids.length ? h('p', { class: 'sub', text: `Rules: ${p.rule_ids.join(', ')}` }) : null);
      case 'message.received':
        return row('ev-user', `Message from ${p.from_address || 'sender'}`, p.subject ? h('p', { class: 'sub', text: p.subject }) : null, h('p', { text: p.body }));
      case 'message.queued':
        return row('ev-assistant', `Message to ${p.recipient || 'recipient'}`, h('p', { text: p.body }), h('p', { class: 'sub', text: String(p.purpose || '').replace(/_/g, ' ') }));
      case 'message.status':
        return row('ev-system', 'Delivery', h('p', { text: `Message ${p.outbox_id} is ${p.status}` }));
      case 'request.linked':
        return row('ev-system', 'Request', h('p', {}, `${String(p.relation || '').replace(/_/g, ' ')}: `, h('a', { href: `#/requests/${encodeURIComponent(p.request_id)}`, text: p.request_id })));
      case 'call.started':
        return row('ev-system', 'Call', h('p', { text: `Call started on ${p.carrier || 'carrier'} from ${p.from_number || 'unknown'}` }));
      case 'call.ended':
        return row('ev-system', 'Call', h('p', { text: `Call ended (${String(p.reason || '').replace(/_/g, ' ')}) after ${L.formatDuration((p.duration_ms || 0) / 1000)}, ${p.turns || 0} turns` }));
      case 'handoff.requested':
        return row('ev-safety', 'Handoff', h('p', { text: p.reason }));
      default:
        return row('ev-system', kind.replace(/[._]/g, ' '),
          h('details', {}, h('summary', { text: 'Details' }), h('pre', { text: JSON.stringify(p, null, 2) })));
    }
  }

  function conversationView(id) {
    if (!id) {
      return {
        title: 'Conversations',
        mount(main) {
          const input = h('input', { id: 'conv-id', type: 'text', autocomplete: 'off', required: true, 'aria-describedby': 'conv-id-hint' });
          main.append(h('h1', { text: 'Conversations' }),
            h('p', { text: 'Open the event log of one conversation. Calls and requests link here directly.' }),
            h('form', { class: 'filters', onsubmit: (e) => { e.preventDefault(); if (input.value.trim()) window.location.hash = `#/conversations/${encodeURIComponent(input.value.trim())}`; } },
              field('conv-id', 'Conversation id', input, 'The identifier shown on a request or an active call.'),
              h('button', { type: 'submit', class: 'btn btn-primary', text: 'Open' })));
        },
        dispose() {},
      };
    }
    let events = [];
    let lastSeq = 0;
    let busy = false;
    let again = false;
    const list = h('ol', { class: 'events', 'aria-label': 'Conversation events' });
    const status = h('p', { class: 'count', role: 'status' });
    const errBox = h('div');

    async function pull(reset) {
      if (busy) { again = true; return; }
      busy = true;
      try {
        if (reset) { events = []; lastSeq = 0; fill(list); }
        for (let guard = 0; guard < 100; guard += 1) {
          const body = await api(`/v1/conversations/${encodeURIComponent(id)}/events`, { query: { after_seq: lastSeq } });
          const page = L.listItems(body).filter((e) => typeof e.seq !== 'number' || e.seq > lastSeq);
          if (!page.length) break;
          events = events.concat(page);
          lastSeq = L.maxSeq(page, lastSeq);
          list.append(...page.map(eventRow));
          if (page.every((e) => typeof e.seq !== 'number')) break; // cannot page without seq
        }
        fill(errBox);
        status.textContent = events.length ? `${events.length} events, up to #${lastSeq}` : '';
        if (!events.length) fill(list, h('li', { class: 'empty', text: 'This conversation has no events yet.' }));
      } catch (err) {
        if (err instanceof AuthRequired) { showSignIn(err.message); return; }
        fill(errBox, errorPanel(err, () => pull(false)));
      } finally {
        busy = false;
        if (again) { again = false; pull(false); }
      }
    }
    const pullSoon = debounce(() => pull(false), 250);
    return {
      title: 'Conversation',
      mount(main) {
        main.append(h('p', { class: 'crumb' }, h('a', { href: '#/conversations', text: 'Conversations' }), ' / ', mono(id)),
          h('h1', { text: 'Conversation' }), status, errBox, list);
        pull(true);
      },
      refresh: () => pull(false),
      onChange(kind, data) { if (kind === 'conversation' && (!data.id || data.id === id)) pullSoon(); },
      dispose() { pullSoon.cancel(); },
    };
  }

  /* ----------------------------------------------------------------------------- policy */

  function normalizeCapabilities(body) {
    const src = body && body.capabilities ? body.capabilities : body;
    if (Array.isArray(src)) return src.map((c) => ({ name: c.name, available: !!c.available, missing: c.missing || [] }));
    if (Array.isArray(src && src.items)) return src.items.map((c) => ({ name: c.name, available: !!c.available, missing: c.missing || [] }));
    return Object.entries(src || {}).map(([name, c]) => ({ name, available: !!(c && c.available), missing: (c && c.missing) || [] }));
  }

  function capabilitiesView() {
    const box = h('div', { class: 'results' });
    const load = latestOnly(() => api('/v1/capabilities'));
    async function refresh() {
      try {
        const { result, stale } = await load();
        if (stale) return;
        const rows = normalizeCapabilities(result).sort((a, b) => Number(a.available) - Number(b.available) || a.name.localeCompare(b.name));
        fill(box, rows.length ? h('table', { class: 'grid' },
          h('caption', { class: 'sr-only', text: 'Capability availability derived from server configuration; unavailable first' }),
          h('thead', {}, h('tr', {}, ['Capability', 'Status', 'Missing configuration'].map((t) => h('th', { scope: 'col', text: t })))),
          h('tbody', {}, rows.map((c) => h('tr', { class: c.available ? null : 'needs-action' },
            h('td', {}, mono(c.name)),
            h('td', {}, badge('cap', c.available ? 'available' : 'unavailable')),
            h('td', {}, c.missing.length ? c.missing.map((m) => h('div', {}, mono(m))) : h('span', { class: 'muted', text: 'none' })))))) : empty('The server reported no capabilities.'));
      } catch (err) {
        if (err instanceof AuthRequired) { showSignIn(err.message); return; }
        fill(box, errorPanel(err, refresh));
      }
    }
    return {
      title: 'Capabilities',
      mount(main) {
        main.append(h('h1', { text: 'Capabilities' }),
          h('p', { text: 'What this deployment can do, from its configuration. An unavailable capability refuses work and names the settings it needs.' }), box);
        box.append(loadingBox());
        refresh();
      },
      refresh,
      dispose() {},
    };
  }

  const PORTFOLIO_KEY = 'relay.console.portfolio';

  async function sha256Hex(text) {
    const digest = await crypto.subtle.digest('SHA-256', new TextEncoder().encode(text));
    return Array.from(new Uint8Array(digest), (b) => b.toString(16).padStart(2, '0')).join('');
  }

  function policiesView() {
    if (!L.isAdmin(auth.roles)) {
      return {
        title: 'Policies',
        mount(main) { main.append(h('h1', { text: 'Policies' }), h('div', { class: 'error-panel', role: 'alert' }, h('p', { class: 'error-line' }, mono('forbidden'), ' Policy versions are managed by administrators. Your roles do not include admin.'))); },
        dispose() {},
      };
    }
    let slug = sessionStorage.getItem(PORTFOLIO_KEY) || (auth.config && auth.config.portfolio) || '';
    const box = h('div', { class: 'results' });
    const slugInput = h('input', { id: 'pol-slug', type: 'text', autocomplete: 'off', list: 'pol-portfolios', value: slug, 'aria-describedby': 'pol-slug-hint' });
    const portfolioList = h('datalist', { id: 'pol-portfolios' });
    const load = latestOnly((s) => api(`/v1/portfolios/${encodeURIComponent(s)}/policies`));
    const yaml = h('textarea', { id: 'pol-yaml', rows: 12, spellcheck: 'false', class: 'code-input', 'aria-describedby': 'pol-yaml-hint' });
    const fileInput = h('input', { id: 'pol-file', type: 'file', accept: '.yaml,.yml,text/yaml,application/yaml' });
    fileInput.addEventListener('change', async () => {
      const f = fileInput.files && fileInput.files[0];
      if (f) yaml.value = await f.text();
    });

    function paint(rows) {
      const sorted = rows.slice().sort((a, b) => (b.version || 0) - (a.version || 0));
      fill(box, sorted.length ? h('table', { class: 'grid' },
        h('caption', { class: 'sr-only', text: `Policy versions for ${slug}` }),
        h('thead', {}, h('tr', {}, ['Version', 'State', 'Content hash', 'Published', 'Activated', ''].map((t) => h('th', { scope: 'col', text: t })))),
        h('tbody', {}, sorted.map((p) => h('tr', { class: p.is_active ? 'active-row' : null },
          h('td', { text: String(p.version) }),
          h('td', {}, p.is_active ? badge('cap', 'active') : h('span', { class: 'muted', text: 'inactive' })),
          h('td', {}, mono(String(p.sha256 || '').slice(0, 12))),
          h('td', {}, [p.published_by ? `${p.published_by} ` : '', timeEl(p.published_at)]),
          h('td', {}, p.activated_at ? [p.activated_by ? `${p.activated_by} ` : '', timeEl(p.activated_at)] : h('span', { class: 'muted', text: 'never' })),
          h('td', {}, p.is_active ? null : h('button', { type: 'button', class: 'btn', onclick: () => activate(p) }, `Activate version ${p.version}`)))))) : empty('This portfolio has no policy versions yet.'));
    }

    async function refresh() {
      if (!slug) { fill(box, empty('Enter a portfolio slug to list its policy versions.')); return; }
      try {
        const { result, stale } = await load(slug);
        if (stale) return;
        paint(L.listItems(result));
      } catch (err) {
        if (err instanceof AuthRequired) { showSignIn(err.message); return; }
        fill(box, errorPanel(err, refresh));
      }
    }

    function activate(p) {
      openCommandDialog({
        title: `Activate policy version ${p.version}`,
        summary: `New requests in ${slug} will use this version. Requests already in progress keep the version they started with.`,
        confirmLabel: `Activate version ${p.version}`,
        fields: [],
        scope: `activate:${slug}:${p.version}`,
        collect: () => ({ body: { version: p.version } }),
        submit: (_body, key) => api(`/v1/portfolios/${encodeURIComponent(slug)}/policies/${encodeURIComponent(p.version)}/activate`, { method: 'POST', idempotencyKey: key }),
        doneMessage: () => `Version ${p.version} is active.`,
        onDone: refresh,
      });
    }

    async function upload() {
      const text = yaml.value;
      if (!slug) { slugInput.focus(); announce('Enter a portfolio slug first.'); return; }
      if (!text.trim()) { yaml.focus(); announce('Paste or choose a policy YAML file first.'); return; }
      const digest = await sha256Hex(text);
      openCommandDialog({
        title: 'Upload policy version',
        summary: `Upload ${new TextEncoder().encode(text).length} bytes (SHA-256 ${digest.slice(0, 12)}) to ${slug} as a new version. The server validates it and refuses an invalid document; uploading does not activate it.`,
        confirmLabel: 'Upload version',
        fields: [],
        scope: `upload:${slug}`,
        collect: () => ({ body: digest, raw: null }),
        submit: (_digest, key) => api(`/v1/portfolios/${encodeURIComponent(slug)}/policies`, { method: 'POST', body: text, contentType: 'application/yaml', idempotencyKey: key }),
        doneMessage: (r) => `Policy uploaded${r && r.version ? ` as version ${r.version}` : ''}.`,
        onDone: refresh,
      });
    }

    return {
      title: 'Policies',
      mount(main) {
        const setSlug = () => {
          slug = slugInput.value.trim();
          sessionStorage.setItem(PORTFOLIO_KEY, slug);
          refresh();
        };
        main.append(h('h1', { text: 'Policy versions' }),
          h('form', { class: 'filters', onsubmit: (e) => { e.preventDefault(); setSlug(); } },
            field('pol-slug', 'Portfolio', slugInput, 'The portfolio slug. Portfolios you can access are suggested as you type.'),
            h('button', { type: 'submit', class: 'btn', text: 'Show versions' })),
          box,
          h('section', { class: 'panel', 'aria-labelledby': 'h-upload' },
            h('h2', { id: 'h-upload', text: 'Upload a new version' }),
            field('pol-file', 'Choose a YAML file', fileInput),
            field('pol-yaml', 'Policy YAML', yaml, 'The document is validated by the server; nothing changes until you activate the new version.'),
            h('button', { type: 'button', class: 'btn btn-primary', onclick: upload }, 'Review and upload')));
        main.append(portfolioList);
        box.append(loadingBox());
        // Offer the portfolios this account can see; with exactly one there is nothing to choose.
        api('/v1/portfolios').then((rows) => {
          const list = L.listItems(rows);
          fill(portfolioList, list.map((p) => h('option', { value: p.slug, label: p.display_name || p.slug })));
          if (!slug && list.length === 1) {
            slug = list[0].slug;
            slugInput.value = slug;
            sessionStorage.setItem(PORTFOLIO_KEY, slug);
            refresh();
          }
        }, () => { /* the slug can still be typed */ });
        refresh();
      },
      refresh,
      onChange(kind) { if (kind === 'policy') refresh(); },
      dispose() {},
    };
  }

  /* ------------------------------------------------------------------------------ boot */

  async function enter(returnTo) {
    renderIdentity();
    startStream();
    if (returnTo && window.location.hash !== returnTo) window.location.hash = returnTo;
    else route();
  }

  async function boot() {
    // A silent-renewal iframe lands here with the authorization response; hand it to the
    // parent window and stop. The parent holds the PKCE verifier.
    const search = window.location.search;
    const isCallback = /[?&](code|error)=/.test(search);
    if (isCallback && window.parent !== window) {
      window.parent.postMessage({ relayOidc: search }, window.location.origin);
      return;
    }
    $('#signout').addEventListener('click', () => {
      stopStream();
      disposeView();
      auth.clear();
      renderIdentity();
      showSignIn('You have signed out of the console. Your identity provider session may still be active.');
    });
    window.addEventListener('hashchange', route);
    try {
      await auth.loadConfig();
      if (isCallback) {
        const returnTo = await auth.handleRedirect(search);
        window.history.replaceState(null, '', auth.consoleBase());
        await enter(returnTo);
        return;
      }
      showSignIn('');
    } catch (err) {
      window.history.replaceState(null, '', auth.consoleBase());
      showSignIn('');
      root().prepend(errorPanel(err));
    }
  }

  boot();
})();
