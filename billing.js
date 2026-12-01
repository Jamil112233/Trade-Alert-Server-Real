'use strict';
/**
 * billing.js — Trade Alert Pro subscriptions (Google Play Billing, server side).
 *
 * The server is the only thing that may turn a Pro plan on or off after this:
 *   POST /billing/verify          app -> server after a purchase (Firebase ID token). Server asks Google, sets plans/{uid}.
 *   GET  /billing/founder         app -> server: is the Founder offer (50 %, first N accounts) available to this account?
 *   GET  /billing/status          app -> server: this account's subscription (plan, state, expiry) for the Upgrade screen timer.
 *   POST /billing/rtdn?key=SECRET Google (Pub/Sub push): renew / cancel / hold / expire / refund. Server re-asks Google, sets plans/{uid}.
 *   sweep()                       safety net every 10 min: re-checks subscriptions whose paid period ran out without a notification.
 *
 * Storage (RTDB, server only — no client rules, so clients cannot read or write):
 *   billing/{uid}            { token, tokenHash, productId, basePlanId, state, expiryMs, pro, founder, ackDone, updatedAt }
 *   billingTokens/{sha256}   uid          (one purchase token belongs to ONE account; a second account is refused)
 *   billing_founders/{uid}   { at, basePlanId }   (accounts that ever took the Founder plan; never offered again)
 *   plans/{uid}              "pro" | "free"       (same node the app and the limit code already use)
 *
 * Everything outside is injected so it can be tested without Google / Firebase.
 */
const crypto = require('crypto');

module.exports = function createBilling(d) {
  const PACKAGE       = d.packageName || 'com.dreamlabs.tradealert';
  const PRODUCT_ID    = d.productId   || 'pro';
  const FOUNDER_LIMIT = d.founderLimit > 0 ? d.founderLimit : 10;
  const FOUNDER_PREFIX = 'founder';
  const SAFE_ID = /^[A-Za-z0-9_-]{1,128}$/;
  const now = d.now || (() => Date.now());
  const log = d.log || (() => {}), warn = d.warn || (() => {});

  const sha = s => crypto.createHash('sha256').update(String(s)).digest('hex');
  const bad = r => r && typeof r === 'object' && r.error;

  // ── Google subscription state -> does the account get Pro? ──────────────
  //  ACTIVE, IN_GRACE_PERIOD            -> Pro
  //  CANCELED (user stopped renewal)    -> Pro until the paid period ends
  //  ON_HOLD, PAUSED, EXPIRED, PENDING  -> free
  function interpret(sub) {
    const line = (sub.lineItems && sub.lineItems[0]) || {};
    const state = String(sub.subscriptionState || '');
    const expiryMs = line.expiryTime ? Date.parse(line.expiryTime) : 0;
    let pro = false;
    if (state === 'SUBSCRIPTION_STATE_ACTIVE' || state === 'SUBSCRIPTION_STATE_IN_GRACE_PERIOD') pro = true;
    else if (state === 'SUBSCRIPTION_STATE_CANCELED') pro = expiryMs > now();
    const offer = line.offerDetails || {};
    return {
      state, expiryMs, pro,
      productId: line.productId || '',
      basePlanId: offer.basePlanId || '',
      ackPending: sub.acknowledgementState === 'ACKNOWLEDGEMENT_STATE_PENDING',
      obfuscatedUid: (sub.externalAccountIdentifiers && sub.externalAccountIdentifiers.obfuscatedExternalAccountId) || '',
      linked: sub.linkedPurchaseToken || '',
      completed: state !== '' && state !== 'SUBSCRIPTION_STATE_PENDING' && state !== 'SUBSCRIPTION_STATE_UNSPECIFIED',
    };
  }

  async function fetchSub(token) {
    const r = await d.playRequest('GET',
      `/androidpublisher/v3/applications/${PACKAGE}/purchases/subscriptionsv2/tokens/${encodeURIComponent(token)}`);
    if (r.status === 200 && r.json) return { ok: true, sub: r.json };
    if (r.status === 404 || r.status === 410 || r.status === 400) return { ok: false, invalid: true, status: r.status };
    return { ok: false, transient: true, status: r.status };
  }

  async function acknowledge(token, productId) {
    try {
      const r = await d.playRequest('POST',
        `/androidpublisher/v3/applications/${PACKAGE}/purchases/subscriptions/${encodeURIComponent(productId || PRODUCT_ID)}/tokens/${encodeURIComponent(token)}:acknowledge`, {});
      if (r.status === 200 || r.status === 204) return true;
      warn(`Billing: acknowledge failed (${r.status})`);
    } catch (e) { warn(`Billing: acknowledge error: ${e.message}`); }
    return false;
  }

  // ── Founder slots ───────────────────────────────────────────────────────
  let founderCache = { at: 0, map: {} };
  async function founderMap(force) {
    if (!force && now() - founderCache.at < 10000) return founderCache.map;
    const v = await d.rtdbGet('billing_founders');
    if (bad(v)) throw new Error('founder read failed');
    founderCache = { at: now(), map: (v && typeof v === 'object') ? v : {} };
    return founderCache.map;
  }
  async function founderStatus(uid) {
    const map = await founderMap(true);
    const taken = Object.keys(map).length;
    const has = !!map[uid];
    return { limit: FOUNDER_LIMIT, taken, left: Math.max(0, FOUNDER_LIMIT - taken), isFounder: has,
             eligible: !has && taken < FOUNDER_LIMIT };
  }

  // ── Apply a Google subscription state to an account ─────────────────────
  async function apply(uid, token, sub, source) {
    const s = interpret(sub);
    const tokenHash = sha(token);
    const prevRec = await d.rtdbGet(`billing/${uid}`);
    if (bad(prevRec)) throw new Error('billing read failed');
    const founder = s.basePlanId.startsWith(FOUNDER_PREFIX);

    // a plan change creates a new token that points at the old one: the old mapping goes away
    if (s.linked) {
      try { await d.rtdbDelete(`billingTokens/${sha(s.linked)}`); } catch (e) {}
    }
    let ackDone = !s.ackPending;
    if (s.ackPending && s.pro) ackDone = await acknowledge(token, s.productId);

    const rec = { token, tokenHash, productId: s.productId, basePlanId: s.basePlanId, state: s.state,
                  expiryMs: s.expiryMs, pro: s.pro, founder, ackDone, updatedAt: now() };
    const w1 = await d.rtdbSet(`billingTokens/${tokenHash}`, uid);
    const w2 = await d.rtdbSet(`billing/${uid}`, rec);
    if (bad(w1) || bad(w2)) throw new Error('billing write failed');

    if (founder && s.completed) {
      const map = await founderMap(true);
      if (!map[uid]) {
        const w = await d.rtdbSet(`billing_founders/${uid}`, { at: now(), basePlanId: s.basePlanId });
        if (bad(w)) throw new Error('founder write failed');
        founderCache.at = 0;
        log(`Billing: Founder slot taken by ${uid} (${Object.keys(map).length + 1}/${FOUNDER_LIMIT})`);
      }
    }

    const cur = await d.rtdbGet(`plans/${uid}`);
    const want = s.pro ? 'pro' : 'free';
    if (cur !== want) {
      const w = await d.rtdbSet(`plans/${uid}`, want);
      if (bad(w)) throw new Error('plan write failed');
      log(`Billing: plan ${uid} -> ${want} (${source}, ${s.state}, ${s.basePlanId || '-'})`);
    }
    return { pro: s.pro, state: s.state, expiryMs: s.expiryMs, basePlanId: s.basePlanId, founder };
  }

  // ── Who owns this purchase token? ───────────────────────────────────────
  async function ownerOf(token, sub) {
    const m = await d.rtdbGet(`billingTokens/${sha(token)}`);
    if (bad(m)) throw new Error('token map read failed');
    if (typeof m === 'string' && SAFE_ID.test(m)) return m;
    const s = interpret(sub);
    if (s.linked) {
      const lm = await d.rtdbGet(`billingTokens/${sha(s.linked)}`);
      if (typeof lm === 'string' && SAFE_ID.test(lm)) return lm;
    }
    if (SAFE_ID.test(s.obfuscatedUid)) return s.obfuscatedUid;
    return null;
  }

  // What the Upgrade screen shows for a subscriber (never returns the purchase token).
  async function statusOf(uid) {
    const r = await d.rtdbGet(`billing/${uid}`);
    if (bad(r)) throw new Error('billing read failed');
    if (!r || typeof r !== 'object') return { hasSubscription: false };
    return { hasSubscription: true, pro: !!r.pro, state: r.state || '', basePlanId: r.basePlanId || '',
             expiryMs: r.expiryMs || 0, founder: !!r.founder, serverNow: now() };
  }

  // ── HTTP ────────────────────────────────────────────────────────────────
  function readBody(req, max = 65536) {
    return new Promise((resolve, reject) => {
      let n = 0; const chunks = [];
      req.on('data', c => { n += c.length; if (n > max) { reject(new Error('too large')); req.destroy(); } else chunks.push(c); });
      req.on('end', () => resolve(Buffer.concat(chunks).toString('utf8')));
      req.on('error', reject);
    });
  }
  const rate = new Map();
  function rateOk(uid) {
    const t = now(), arr = (rate.get(uid) || []).filter(x => t - x < 60000);
    if (arr.length >= 20) { rate.set(uid, arr); return false; }
    arr.push(t); rate.set(uid, arr); return true;
  }
  function safeEq(a, b) {
    const x = Buffer.from(String(a)), y = Buffer.from(String(b));
    return x.length === y.length && crypto.timingSafeEqual(x, y);
  }

  async function handleVerify(uid, bodyText) {
    let body; try { body = JSON.parse(bodyText || '{}'); } catch (e) { return [400, { error: 'bad json' }]; }
    const token = String(body.purchaseToken || '');
    if (token.length < 10 || token.length > 2000) return [400, { error: 'bad token' }];
    const got = await fetchSub(token);
    if (got.transient) return [503, { error: 'google unavailable, try again' }];
    if (!got.ok) return [404, { error: 'purchase not found' }];
    const s = interpret(got.sub);
    if (s.productId !== PRODUCT_ID) return [400, { error: 'wrong product' }];
    if (s.obfuscatedUid && s.obfuscatedUid !== uid) return [409, { error: 'purchase belongs to another account' }];
    const owner = await ownerOf(token, got.sub);
    if (owner && owner !== uid) return [409, { error: 'purchase belongs to another account' }];
    const r = await apply(uid, token, got.sub, 'verify');
    return [200, { ok: true, ...r }];
  }

  async function handleRtdn(bodyText) {
    let env; try { env = JSON.parse(bodyText || '{}'); } catch (e) { return [400, { error: 'bad json' }]; }
    const data = env && env.message && env.message.data;
    if (!data) return [200, { ok: true, ignored: 'no data' }];
    let n; try { n = JSON.parse(Buffer.from(data, 'base64').toString('utf8')); } catch (e) { return [200, { ok: true, ignored: 'bad data' }]; }
    if (n.packageName && n.packageName !== PACKAGE) return [200, { ok: true, ignored: 'other package' }];
    if (n.testNotification) { log('Billing: Google test notification received (RTDN is connected)'); return [200, { ok: true, test: true }]; }
    const sn = n.subscriptionNotification || n.voidedPurchaseNotification;
    if (!sn || !sn.purchaseToken) return [200, { ok: true, ignored: 'not a subscription event' }];
    if (sn.subscriptionId && sn.subscriptionId !== PRODUCT_ID) return [200, { ok: true, ignored: 'other product' }];
    const token = String(sn.purchaseToken);
    const got = await fetchSub(token);
    if (got.transient) return [503, { error: 'google unavailable' }];       // Pub/Sub retries
    if (!got.ok) { warn('Billing: notification for an unknown purchase token'); return [200, { ok: true, ignored: 'unknown token' }]; }
    const uid = await ownerOf(token, got.sub);
    if (!uid) { warn('Billing: notification for a purchase with no known account yet (the app will verify it)'); return [200, { ok: true, ignored: 'no owner yet' }]; }
    await apply(uid, token, got.sub, `rtdn ${sn.notificationType || 'void'}`);
    return [200, { ok: true }];
  }

  function handleRequest(req, res) {
    const url = req.url || '';
    if (!url.startsWith('/billing/')) return false;
    const send = (code, obj) => { res.writeHead(code, { 'Content-Type': 'application/json' }); res.end(JSON.stringify(obj)); };
    (async () => {
      if (!d.enabled()) return send(503, { error: 'billing_off' });
      const path = url.split('?')[0];
      if (path === '/billing/rtdn' && req.method === 'POST') {
        const key = (url.split('?')[1] || '').match(/(?:^|&)key=([^&]+)/);
        const secret = d.rtdnSecret();
        if (!secret || !key || !safeEq(decodeURIComponent(key[1]), secret)) return send(401, { error: 'unauthorized' });
        const [c, o] = await handleRtdn(await readBody(req));
        return send(c, o);
      }
      const m = (req.headers['authorization'] || '').match(/^Bearer\s+(.+)$/i);
      const uid = m ? await d.verifyToken(m[1]) : null;
      if (!uid) return send(401, { error: 'unauthorized' });
      if (!rateOk(uid)) return send(429, { error: 'slow down' });
      if (path === '/billing/verify' && req.method === 'POST') {
        const [c, o] = await handleVerify(uid, await readBody(req));
        return send(c, o);
      }
      if (path === '/billing/founder' && req.method === 'GET') return send(200, await founderStatus(uid));
      if (path === '/billing/status'  && req.method === 'GET') return send(200, await statusOf(uid));
      return send(404, { error: 'not found' });
    })().catch(e => { warn(`Billing request error: ${e.message}`); try { send(500, { error: 'server error' }); } catch (_) {} });
    return true;
  }

  // ── Safety net: a paid period that ran out with no notification, or an acknowledgement that failed ──
  async function sweep() {
    if (!d.enabled()) return;
    const all = await d.rtdbGet('billing');
    if (bad(all) || !all || typeof all !== 'object') return;
    let n = 0, reads = 0;
    for (const [uid, r] of Object.entries(all)) {
      if (!r || !r.token || !SAFE_ID.test(uid)) continue;
      const stale = r.pro && r.expiryMs && r.expiryMs < now();
      const unacked = r.pro && r.ackDone === false;
      let mismatch = false;                                   // plans/{uid} disagrees with what Google last told us (a failed write)
      if (!stale && !unacked && reads++ < 300) {
        const pv = await d.rtdbGet(`plans/${uid}`);
        if (!bad(pv)) mismatch = (pv === 'pro') !== !!r.pro;
      }
      if (!stale && !unacked && !mismatch) continue;
      if (n++ >= 20) break;
      try {
        const got = await fetchSub(r.token);
        if (got.ok) await apply(uid, r.token, got.sub, 'sweep');
        else if (got.invalid && (got.status === 410 || got.status === 404)) { await d.rtdbSet(`plans/${uid}`, 'free'); await d.rtdbSet(`billing/${uid}`, { ...r, pro: false, state: 'GONE', updatedAt: now() }); }
      } catch (e) { warn(`Billing sweep ${uid}: ${e.message}`); }
    }
  }

  return { handleRequest, sweep, interpret, apply, founderStatus, statusOf, handleVerify, handleRtdn, _sha: sha };
};'use strict';
/**
 * billing.js — Trade Alert Pro subscriptions (Google Play Billing, server side).
 *
 * The server is the only thing that may turn a Pro plan on or off after this:
 *   POST /billing/verify          app -> server after a purchase (Firebase ID token). Server asks Google, sets plans/{uid}.
 *   GET  /billing/founder         app -> server: is the Founder offer (50 %, first N accounts) available to this account?
 *   GET  /billing/status          app -> server: this account's subscription (plan, state, expiry) for the Upgrade screen timer.
 *   POST /billing/rtdn?key=SECRET Google (Pub/Sub push): renew / cancel / hold / expire / refund. Server re-asks Google, sets plans/{uid}.
 *   sweep()                       safety net every 10 min: re-checks subscriptions whose paid period ran out without a notification.
 *
 * Storage (RTDB, server only — no client rules, so clients cannot read or write):
 *   billing/{uid}            { token, tokenHash, productId, basePlanId, state, expiryMs, pro, founder, ackDone, updatedAt }
 *   billingTokens/{sha256}   uid          (one purchase token belongs to ONE account; a second account is refused)
 *   billing_founders/{uid}   { at, basePlanId }   (accounts that ever took the Founder plan; never offered again)
 *   plans/{uid}              "pro" | "free"       (same node the app and the limit code already use)
 *
 * Everything outside is injected so it can be tested without Google / Firebase.
 */
const crypto = require('crypto');

module.exports = function createBilling(d) {
  const PACKAGE       = d.packageName || 'com.dreamlabs.tradealert';
  const PRODUCT_ID    = d.productId   || 'pro';
  const FOUNDER_LIMIT = d.founderLimit > 0 ? d.founderLimit : 10;
  const FOUNDER_PREFIX = 'founder';
  const SAFE_ID = /^[A-Za-z0-9_-]{1,128}$/;
  const now = d.now || (() => Date.now());
  const log = d.log || (() => {}), warn = d.warn || (() => {});

  const sha = s => crypto.createHash('sha256').update(String(s)).digest('hex');
  const bad = r => r && typeof r === 'object' && r.error;

  // ── Google subscription state -> does the account get Pro? ──────────────
  //  ACTIVE, IN_GRACE_PERIOD            -> Pro
  //  CANCELED (user stopped renewal)    -> Pro until the paid period ends
  //  ON_HOLD, PAUSED, EXPIRED, PENDING  -> free
  function interpret(sub) {
    const line = (sub.lineItems && sub.lineItems[0]) || {};
    const state = String(sub.subscriptionState || '');
    const expiryMs = line.expiryTime ? Date.parse(line.expiryTime) : 0;
    let pro = false;
    if (state === 'SUBSCRIPTION_STATE_ACTIVE' || state === 'SUBSCRIPTION_STATE_IN_GRACE_PERIOD') pro = true;
    else if (state === 'SUBSCRIPTION_STATE_CANCELED') pro = expiryMs > now();
    const offer = line.offerDetails || {};
    return {
      state, expiryMs, pro,
      productId: line.productId || '',
      basePlanId: offer.basePlanId || '',
      ackPending: sub.acknowledgementState === 'ACKNOWLEDGEMENT_STATE_PENDING',
      obfuscatedUid: (sub.externalAccountIdentifiers && sub.externalAccountIdentifiers.obfuscatedExternalAccountId) || '',
      linked: sub.linkedPurchaseToken || '',
      completed: state !== '' && state !== 'SUBSCRIPTION_STATE_PENDING' && state !== 'SUBSCRIPTION_STATE_UNSPECIFIED',
    };
  }

  async function fetchSub(token) {
    const r = await d.playRequest('GET',
      `/androidpublisher/v3/applications/${PACKAGE}/purchases/subscriptionsv2/tokens/${encodeURIComponent(token)}`);
    if (r.status === 200 && r.json) return { ok: true, sub: r.json };
    if (r.status === 404 || r.status === 410 || r.status === 400) return { ok: false, invalid: true, status: r.status };
    return { ok: false, transient: true, status: r.status };
  }

  async function acknowledge(token, productId) {
    try {
      const r = await d.playRequest('POST',
        `/androidpublisher/v3/applications/${PACKAGE}/purchases/subscriptions/${encodeURIComponent(productId || PRODUCT_ID)}/tokens/${encodeURIComponent(token)}:acknowledge`, {});
      if (r.status === 200 || r.status === 204) return true;
      warn(`Billing: acknowledge failed (${r.status})`);
    } catch (e) { warn(`Billing: acknowledge error: ${e.message}`); }
    return false;
  }

  // ── Founder slots ───────────────────────────────────────────────────────
  let founderCache = { at: 0, map: {} };
  async function founderMap(force) {
    if (!force && now() - founderCache.at < 10000) return founderCache.map;
    const v = await d.rtdbGet('billing_founders');
    if (bad(v)) throw new Error('founder read failed');
    founderCache = { at: now(), map: (v && typeof v === 'object') ? v : {} };
    return founderCache.map;
  }
  async function founderStatus(uid) {
    const map = await founderMap(true);
    const taken = Object.keys(map).length;
    const has = !!map[uid];
    return { limit: FOUNDER_LIMIT, taken, left: Math.max(0, FOUNDER_LIMIT - taken), isFounder: has,
             eligible: !has && taken < FOUNDER_LIMIT };
  }

  // ── Apply a Google subscription state to an account ─────────────────────
  async function apply(uid, token, sub, source) {
    const s = interpret(sub);
    const tokenHash = sha(token);
    const prevRec = await d.rtdbGet(`billing/${uid}`);
    if (bad(prevRec)) throw new Error('billing read failed');
    const founder = s.basePlanId.startsWith(FOUNDER_PREFIX);

    // a plan change creates a new token that points at the old one: the old mapping goes away
    if (s.linked) {
      try { await d.rtdbDelete(`billingTokens/${sha(s.linked)}`); } catch (e) {}
    }
    let ackDone = !s.ackPending;
    if (s.ackPending && s.pro) ackDone = await acknowledge(token, s.productId);

    const rec = { token, tokenHash, productId: s.productId, basePlanId: s.basePlanId, state: s.state,
                  expiryMs: s.expiryMs, pro: s.pro, founder, ackDone, updatedAt: now() };
    const w1 = await d.rtdbSet(`billingTokens/${tokenHash}`, uid);
    const w2 = await d.rtdbSet(`billing/${uid}`, rec);
    if (bad(w1) || bad(w2)) throw new Error('billing write failed');

    if (founder && s.completed) {
      const map = await founderMap(true);
      if (!map[uid]) {
        const w = await d.rtdbSet(`billing_founders/${uid}`, { at: now(), basePlanId: s.basePlanId });
        if (bad(w)) throw new Error('founder write failed');
        founderCache.at = 0;
        log(`Billing: Founder slot taken by ${uid} (${Object.keys(map).length + 1}/${FOUNDER_LIMIT})`);
      }
    }

    const cur = await d.rtdbGet(`plans/${uid}`);
    const want = s.pro ? 'pro' : 'free';
    if (cur !== want) {
      const w = await d.rtdbSet(`plans/${uid}`, want);
      if (bad(w)) throw new Error('plan write failed');
      log(`Billing: plan ${uid} -> ${want} (${source}, ${s.state}, ${s.basePlanId || '-'})`);
    }
    return { pro: s.pro, state: s.state, expiryMs: s.expiryMs, basePlanId: s.basePlanId, founder };
  }

  // ── Who owns this purchase token? ───────────────────────────────────────
  async function ownerOf(token, sub) {
    const m = await d.rtdbGet(`billingTokens/${sha(token)}`);
    if (bad(m)) throw new Error('token map read failed');
    if (typeof m === 'string' && SAFE_ID.test(m)) return m;
    const s = interpret(sub);
    if (s.linked) {
      const lm = await d.rtdbGet(`billingTokens/${sha(s.linked)}`);
      if (typeof lm === 'string' && SAFE_ID.test(lm)) return lm;
    }
    if (SAFE_ID.test(s.obfuscatedUid)) return s.obfuscatedUid;
    return null;
  }

  // What the Upgrade screen shows for a subscriber (never returns the purchase token).
  async function statusOf(uid) {
    const r = await d.rtdbGet(`billing/${uid}`);
    if (bad(r)) throw new Error('billing read failed');
    if (!r || typeof r !== 'object') return { hasSubscription: false };
    return { hasSubscription: true, pro: !!r.pro, state: r.state || '', basePlanId: r.basePlanId || '',
             expiryMs: r.expiryMs || 0, founder: !!r.founder, serverNow: now() };
  }

  // ── HTTP ────────────────────────────────────────────────────────────────
  function readBody(req, max = 65536) {
    return new Promise((resolve, reject) => {
      let n = 0; const chunks = [];
      req.on('data', c => { n += c.length; if (n > max) { reject(new Error('too large')); req.destroy(); } else chunks.push(c); });
      req.on('end', () => resolve(Buffer.concat(chunks).toString('utf8')));
      req.on('error', reject);
    });
  }
  const rate = new Map();
  function rateOk(uid) {
    const t = now(), arr = (rate.get(uid) || []).filter(x => t - x < 60000);
    if (arr.length >= 20) { rate.set(uid, arr); return false; }
    arr.push(t); rate.set(uid, arr); return true;
  }
  function safeEq(a, b) {
    const x = Buffer.from(String(a)), y = Buffer.from(String(b));
    return x.length === y.length && crypto.timingSafeEqual(x, y);
  }

  async function handleVerify(uid, bodyText) {
    let body; try { body = JSON.parse(bodyText || '{}'); } catch (e) { return [400, { error: 'bad json' }]; }
    const token = String(body.purchaseToken || '');
    if (token.length < 10 || token.length > 2000) return [400, { error: 'bad token' }];
    const got = await fetchSub(token);
    if (got.transient) return [503, { error: 'google unavailable, try again' }];
    if (!got.ok) return [404, { error: 'purchase not found' }];
    const s = interpret(got.sub);
    if (s.productId !== PRODUCT_ID) return [400, { error: 'wrong product' }];
    if (s.obfuscatedUid && s.obfuscatedUid !== uid) return [409, { error: 'purchase belongs to another account' }];
    const owner = await ownerOf(token, got.sub);
    if (owner && owner !== uid) return [409, { error: 'purchase belongs to another account' }];
    const r = await apply(uid, token, got.sub, 'verify');
    return [200, { ok: true, ...r }];
  }

  async function handleRtdn(bodyText) {
    let env; try { env = JSON.parse(bodyText || '{}'); } catch (e) { return [400, { error: 'bad json' }]; }
    const data = env && env.message && env.message.data;
    if (!data) return [200, { ok: true, ignored: 'no data' }];
    let n; try { n = JSON.parse(Buffer.from(data, 'base64').toString('utf8')); } catch (e) { return [200, { ok: true, ignored: 'bad data' }]; }
    if (n.packageName && n.packageName !== PACKAGE) return [200, { ok: true, ignored: 'other package' }];
    if (n.testNotification) { log('Billing: Google test notification received (RTDN is connected)'); return [200, { ok: true, test: true }]; }
    const sn = n.subscriptionNotification || n.voidedPurchaseNotification;
    if (!sn || !sn.purchaseToken) return [200, { ok: true, ignored: 'not a subscription event' }];
    if (sn.subscriptionId && sn.subscriptionId !== PRODUCT_ID) return [200, { ok: true, ignored: 'other product' }];
    const token = String(sn.purchaseToken);
    const got = await fetchSub(token);
    if (got.transient) return [503, { error: 'google unavailable' }];       // Pub/Sub retries
    if (!got.ok) { warn('Billing: notification for an unknown purchase token'); return [200, { ok: true, ignored: 'unknown token' }]; }
    const uid = await ownerOf(token, got.sub);
    if (!uid) { warn('Billing: notification for a purchase with no known account yet (the app will verify it)'); return [200, { ok: true, ignored: 'no owner yet' }]; }
    await apply(uid, token, got.sub, `rtdn ${sn.notificationType || 'void'}`);
    return [200, { ok: true }];
  }

  function handleRequest(req, res) {
    const url = req.url || '';
    if (!url.startsWith('/billing/')) return false;
    const send = (code, obj) => { res.writeHead(code, { 'Content-Type': 'application/json' }); res.end(JSON.stringify(obj)); };
    (async () => {
      if (!d.enabled()) return send(503, { error: 'billing_off' });
      const path = url.split('?')[0];
      if (path === '/billing/rtdn' && req.method === 'POST') {
        const key = (url.split('?')[1] || '').match(/(?:^|&)key=([^&]+)/);
        const secret = d.rtdnSecret();
        if (!secret || !key || !safeEq(decodeURIComponent(key[1]), secret)) return send(401, { error: 'unauthorized' });
        const [c, o] = await handleRtdn(await readBody(req));
        return send(c, o);
      }
      const m = (req.headers['authorization'] || '').match(/^Bearer\s+(.+)$/i);
      const uid = m ? await d.verifyToken(m[1]) : null;
      if (!uid) return send(401, { error: 'unauthorized' });
      if (!rateOk(uid)) return send(429, { error: 'slow down' });
      if (path === '/billing/verify' && req.method === 'POST') {
        const [c, o] = await handleVerify(uid, await readBody(req));
        return send(c, o);
      }
      if (path === '/billing/founder' && req.method === 'GET') return send(200, await founderStatus(uid));
      if (path === '/billing/status'  && req.method === 'GET') return send(200, await statusOf(uid));
      return send(404, { error: 'not found' });
    })().catch(e => { warn(`Billing request error: ${e.message}`); try { send(500, { error: 'server error' }); } catch (_) {} });
    return true;
  }

  // ── Safety net: a paid period that ran out with no notification, or an acknowledgement that failed ──
  async function sweep() {
    if (!d.enabled()) return;
    const all = await d.rtdbGet('billing');
    if (bad(all) || !all || typeof all !== 'object') return;
    let n = 0;
    for (const [uid, r] of Object.entries(all)) {
      if (!r || !r.token || !SAFE_ID.test(uid)) continue;
      const stale = r.pro && r.expiryMs && r.expiryMs < now();
      const unacked = r.pro && r.ackDone === false;
      if (!stale && !unacked) continue;
      if (n++ >= 20) break;
      try {
        const got = await fetchSub(r.token);
        if (got.ok) await apply(uid, r.token, got.sub, 'sweep');
        else if (got.invalid && (got.status === 410 || got.status === 404)) { await d.rtdbSet(`plans/${uid}`, 'free'); await d.rtdbSet(`billing/${uid}`, { ...r, pro: false, state: 'GONE', updatedAt: now() }); }
      } catch (e) { warn(`Billing sweep ${uid}: ${e.message}`); }
    }
  }

  return { handleRequest, sweep, interpret, apply, founderStatus, statusOf, handleVerify, handleRtdn, _sha: sha };
};
