'use strict';
/**
 * roles.js — manual ROLES (separate from the paid plan).
 *
 * RTDB  roles/{uid} = { type, features?, expiresAt, assignedAt, note }     (server / admin panel write, the app only reads its own)
 *   type 'admin'   all Pro features, no expiry, cannot buy a subscription
 *   type 'insider' all Pro features, no expiry (tester program), cannot buy a subscription
 *   type 'trial'   all Pro features until expiresAt (REQUIRED), cannot buy while it runs. Cannot be changed or removed by hand while running; the server removes it at expiry
 *   type 'custom'  only the listed features, expiresAt optional (null = never)
 * features (custom): indicator, setup, combo, voice, daily (no daily creation limit), maxalerts (no max-active / repeating limit), extension (Chrome extension)
 *
 * A live SSE stream keeps every role in memory (no per-user reads). Roles never touch plans/{uid}, so the billing safety net cannot reset them.
 *
 * Admin API (header x-admin-key = env ROLES_ADMIN_KEY):
 *   POST /roles/set    { uid, type, features?, durationMs? | expiresAt?, note? }
 *   POST /roles/remove { uid }
 *   POST /roles/get    { uid }
 *   POST /roles/list   {}
 * App / extension (Firebase ID token):
 *   POST /roles/me     -> { ok, role, features:{...}, pro, expiresAt }
 */
const crypto = require('crypto');

const FEATURES = ['indicator', 'setup', 'combo', 'voice', 'daily', 'maxalerts', 'extension'];
const TYPES = ['admin', 'insider', 'trial', 'custom'];
const FULL = new Set(['admin', 'insider', 'trial']);
const SAFE_ID = /^[A-Za-z0-9_-]{1,128}$/;
const MIN_TRIAL_MS = 60 * 1000, MAX_MS = 3650 * 86400000;

module.exports = function createRoles(d) {
  const log = d.log || (() => {}), warn = d.warn || (() => {});
  const now = () => Date.now();
  const live = { ready: false, map: new Map() };
  const json = (res, code, obj) => { res.writeHead(code, { 'Content-Type': 'application/json', 'Cache-Control': 'no-store' }); res.end(JSON.stringify(obj)); };

  // ── reading ──────────────────────────────────────────────────────────────
  function clean(v) {
    if (!v || typeof v !== 'object' || !TYPES.includes(v.type)) return null;
    const out = { type: v.type, expiresAt: Number(v.expiresAt) > 0 ? Number(v.expiresAt) : null, assignedAt: Number(v.assignedAt) || 0, note: typeof v.note === 'string' ? v.note.slice(0, 200) : '' };
    if (v.type === 'custom') out.features = (Array.isArray(v.features) ? v.features : Object.values(v.features || {})).filter(f => FEATURES.includes(f));
    return out;
  }
  const active = r => !!r && (!r.expiresAt || r.expiresAt > now());
  function roleOf(uid) { const r = live.map.get(uid); return active(r) ? r : null; }     // null = no (active) role
  /** true / false, or null while the roles are not loaded yet */
  function roleFull(uid) { if (!live.ready) return null; const r = roleOf(uid); return !!r && FULL.has(r.type); }
  function roleHas(uid, feat) {
    if (!live.ready) return null;
    const r = roleOf(uid); if (!r) return false;
    if (FULL.has(r.type)) return true;
    return r.type === 'custom' && (r.features || []).includes(feat);
  }
  const typeOf = uid => { const r = roleOf(uid); return r ? r.type : null; };

  function apply(uid, v) {
    const before = JSON.stringify(live.map.get(uid) || null);
    const c = clean(v);
    if (c) live.map.set(uid, c); else live.map.delete(uid);
    if (live.ready && before !== JSON.stringify(c)) changed(uid);
  }
  function replaceAll(obj) {
    const next = new Map();
    if (obj && typeof obj === 'object') for (const [k, v] of Object.entries(obj)) { const c = clean(v); if (c && SAFE_ID.test(k)) next.set(k, c); }
    const diff = [];
    for (const [k, v] of next) if (JSON.stringify(live.map.get(k) || null) !== JSON.stringify(v)) diff.push(k);
    for (const k of live.map.keys()) if (!next.has(k)) diff.push(k);
    live.map = next;
    if (live.ready && diff.length) diff.forEach(changed);
  }
  function changed(uid) { try { if (d.onChange) d.onChange(uid); } catch (e) {} }

  async function refetch(uid) {
    try { const v = await d.rtdbGet(`roles/${uid}`); if (v && v.error) return; apply(uid, v); } catch (e) {}
  }

  function handleEvent(event, dataStr) {
    if (event === 'keep-alive') return;
    if (event === 'cancel' || event === 'auth_revoked') throw new Error(`roles stream ${event}`);
    let msg; try { msg = JSON.parse(dataStr); } catch (e) { return; }
    if (!msg) return;
    const path = msg.path || '/', data = msg.data;
    const parts = path.split('/').filter(Boolean);
    if (event === 'put') {
      if (!parts.length) { replaceAll(data); live.ready = true; }
      else if (parts.length === 1) apply(parts[0], data);
      else refetch(parts[0]);
    } else if (event === 'patch') {
      if (!parts.length && data && typeof data === 'object') for (const [k, v] of Object.entries(data)) apply(k, v);
      else if (parts.length >= 1) refetch(parts[0]);
    }
  }

  function start() {
    const https = d.https;
    let connecting = false, timer = null, fails = 0;
    const later = ms => { if (timer) return; timer = setTimeout(() => { timer = null; connect(); }, ms); };
    function connect() {
      if (connecting) return;
      connecting = true;
      let done = false, idle = null, req = null;
      const fail = (why, ms) => {
        if (done) return; done = true; connecting = false; clearTimeout(idle);
        fails++; warn(`Roles stream: ${why} — reconnecting in ${Math.round(ms / 1000)}s`);
        try { req.destroy(); } catch (e) {}
        later(ms);
      };
      const bump = () => { clearTimeout(idle); idle = setTimeout(() => fail('no data for 120s', 5000), 120000); };
      const u = new URL(`${d.FIREBASE_URL}/roles.json?auth=${d.FIREBASE_SECRET}&stream=true`);
      req = https.request({ hostname: u.hostname, port: 443, path: u.pathname + u.search, method: 'GET',
        headers: { 'Accept': 'text/event-stream', 'Cache-Control': 'no-cache' } }, res => {
        if (res.statusCode !== 200) { res.destroy(); return fail(`status ${res.statusCode}`, Math.min(10000 * (fails + 1), 60000)); }
        log('Roles stream connected'); fails = 0; bump();
        let buf = '', ev = null, dat = null;
        res.on('data', chunk => {
          bump();
          buf += chunk.toString();
          const lines = buf.split('\n'); buf = lines.pop();
          for (const line of lines) {
            if (line.startsWith('event:')) ev = line.slice(6).trim();
            else if (line.startsWith('data:')) dat = line.slice(5).trim();
            else if (line === '' && ev) {
              try { handleEvent(ev, dat); } catch (e) { return fail(e.message, 5000); }
              ev = null; dat = null;
            }
          }
        });
        res.on('end', () => fail('stream ended', 5000));
        res.on('error', e => fail(e.message, 5000));
      });
      req.on('error', e => fail(e.message, Math.min(10000 * (fails + 1), 60000)));
      req.end();
    }
    connect();
    // repair any missed event now and then
    setInterval(async () => {
      if (!live.ready) return;
      try { const all = await d.rtdbGet('roles'); if (all === null || (all && typeof all === 'object' && !all.error)) replaceAll(all); } catch (e) {}
    }, 10 * 60 * 1000);
    // expiry: the server removes a finished role (trial, or custom with an end date)
    const removing = new Set();
    setInterval(() => {
      if (!live.ready) return;
      for (const [uid, r] of live.map) {
        if (!r.expiresAt || r.expiresAt > now() || removing.has(uid)) continue;
        removing.add(uid);
        d.rtdbDelete(`roles/${uid}`)
          .then(() => log(`🎭 role ${r.type} expired and removed: ${uid}`))
          .catch(e => warn(`role expiry delete ${uid}: ${e.message}`))
          .finally(() => { removing.delete(uid); });
      }
    }, 30000);
  }

  // ── HTTP ─────────────────────────────────────────────────────────────────
  function readBody(req, max = 4096) {
    return new Promise((resolve, reject) => {
      let n = 0; const chunks = [];
      req.on('data', c => { n += c.length; if (n > max) { reject(new Error('too large')); req.destroy(); } else chunks.push(c); });
      req.on('end', () => resolve(Buffer.concat(chunks).toString('utf8')));
      req.on('error', reject);
    });
  }
  function adminOk(req) {
    const key = process.env.ROLES_ADMIN_KEY;
    if (!key) return 'off';
    const a = Buffer.from(String(req.headers['x-admin-key'] || '')), b = Buffer.from(key);
    return a.length === b.length && crypto.timingSafeEqual(a, b);
  }
  const view = (uid, r) => ({ uid, type: r.type, features: r.features || undefined, expiresAt: r.expiresAt, assignedAt: r.assignedAt, note: r.note,
    active: active(r), remainingMs: r.expiresAt ? Math.max(0, r.expiresAt - now()) : null,
    locked: r.type === 'trial' && active(r) });

  async function current(uid) {
    if (live.ready) return live.map.get(uid) || null;
    const v = await d.rtdbGet(`roles/${uid}`);
    if (v && v.error) throw new Error('roles read failed');
    return clean(v);
  }

  async function adminCall(path, body, res) {
    const uid = String(body.uid || '');
    if (path === '/roles/list') {
      let map = live.map;
      if (!live.ready) { const all = await d.rtdbGet('roles'); map = new Map(); for (const [k, v] of Object.entries(all || {})) { const c = clean(v); if (c) map.set(k, c); } }
      const list = [...map].map(([k, r]) => view(k, r)).sort((a, b) => b.assignedAt - a.assignedAt);
      return json(res, 200, { ok: true, roles: list });
    }
    if (!SAFE_ID.test(uid)) return json(res, 400, { error: 'bad_uid' });
    if (path === '/roles/get') { const r = await current(uid); return json(res, 200, { ok: true, role: r ? view(uid, r) : null }); }

    const cur = await current(uid);
    if (cur && cur.type === 'trial' && active(cur)) return json(res, 409, { error: 'trial_locked', expiresAt: cur.expiresAt });

    if (path === '/roles/remove') {
      if (!cur) return json(res, 200, { ok: true, removed: false });
      const r = await d.rtdbDelete(`roles/${uid}`);
      if (r && r.error) return json(res, 502, { error: 'write_failed' });
      live.map.delete(uid); changed(uid);
      log(`🎭 role removed: ${uid} (was ${cur.type})`);
      return json(res, 200, { ok: true, removed: true });
    }

    // /roles/set
    const type = String(body.type || '');
    if (!TYPES.includes(type)) return json(res, 400, { error: 'bad_type' });
    let expiresAt = null;
    const dur = Number(body.durationMs), exp = Number(body.expiresAt);
    if (type === 'trial' || type === 'custom') {
      if (dur > 0) expiresAt = now() + dur; else if (exp > 0) expiresAt = exp;
      if (expiresAt !== null && (expiresAt - now() > MAX_MS)) return json(res, 400, { error: 'expiry_too_far' });
      if (type === 'trial' && (expiresAt === null || expiresAt - now() < MIN_TRIAL_MS)) return json(res, 400, { error: 'trial_needs_expiry' });
      if (type === 'custom' && expiresAt !== null && expiresAt <= now()) return json(res, 400, { error: 'expiry_in_past' });
    }
    const role = { type, expiresAt, assignedAt: now(), note: typeof body.note === 'string' ? body.note.slice(0, 200) : '' };
    if (type === 'custom') {
      const f = [...new Set((Array.isArray(body.features) ? body.features : []).map(String))];
      if (!f.length || f.some(x => !FEATURES.includes(x))) return json(res, 400, { error: 'bad_features', allowed: FEATURES });
      role.features = f;
    }
    const w = await d.rtdbSet(`roles/${uid}`, role);
    if (w && w.error) return json(res, 502, { error: 'write_failed' });
    live.map.set(uid, clean(role)); changed(uid);
    log(`🎭 role set: ${uid} -> ${type}${role.features ? ' [' + role.features.join(',') + ']' : ''}${expiresAt ? ' until ' + new Date(expiresAt).toISOString() : ''}`);
    return json(res, 200, { ok: true, role: view(uid, role) });
  }

  async function meCall(req, res) {
    const uid = await d.verifyToken((String(req.headers.authorization || '').match(/^Bearer (.+)$/) || [])[1]);
    if (!uid) return json(res, 401, { error: 'unauthorized' });
    const r = await current(uid);
    const full = !!r && active(r) && FULL.has(r.type);
    const features = {};
    for (const f of FEATURES) features[f] = full || (!!r && active(r) && r.type === 'custom' && (r.features || []).includes(f));
    const plan = await d.rtdbGet(`plans/${uid}`);
    const planPro = plan === 'pro';
    json(res, 200, { ok: true, role: r && active(r) ? r.type : null, features, pro: planPro || full, planPro, expiresAt: r && active(r) ? r.expiresAt : null });
  }

  function handleRequest(req, res) {
    const path = String(req.url || '').split('?')[0];
    if (req.method !== 'POST' || !path.startsWith('/roles/')) return false;
    const fail = e => { warn(`roles ${path}: ${e.message}`); try { json(res, 500, { error: 'server' }); } catch (_) {} };
    if (path === '/roles/me') { meCall(req, res).catch(fail); return true; }
    if (!['/roles/set', '/roles/remove', '/roles/get', '/roles/list'].includes(path)) return false;
    const ok = adminOk(req);
    if (ok === 'off') { json(res, 503, { error: 'not_configured' }); return true; }
    if (!ok) { json(res, 401, { error: 'unauthorized' }); return true; }
    readBody(req).then(t => { let b; try { b = JSON.parse(t || '{}'); } catch (e) { return json(res, 400, { error: 'bad json' }); } return adminCall(path, b, res); }).catch(fail);
    return true;
  }

  return { start, handleRequest, roleOf, roleFull, roleHas, typeOf, isAdmin: uid => typeOf(uid) === 'admin',
    /** admin / insider / trial (running): no subscription is sold; a trial can subscribe after it ends */
    blocksPurchase: uid => { const r = roleOf(uid); return !!r && FULL.has(r.type); }, ready: () => live.ready, FEATURES };
};
