'use strict';
/**
 * emailotp.js — e-mail verification for NEW e-mail/password accounts.
 *
 * The app no longer creates the account itself. Flow:
 *   POST /auth/otp/send    { email, name }                    -> server e-mails a 6-digit code (valid 10 min)
 *   POST /auth/otp/verify  { email, code, password, name }    -> code correct -> the SERVER creates the Firebase account
 *                                                                 (e-mail marked verified); the app then signs in normally.
 * Until the code is right no account exists. The password is only used for that one create call and is never stored or logged.
 *
 * Storage (RTDB, server only):  emailOtp/{sha256(email)} = { h, salt, exp, tries, sentAt, n, winStart }
 *   - the code itself is never stored, only sha256(salt + email + code)
 * Limits: 45 s between sends, 5 sends / hour / address, 5 wrong tries then the code is dead, 20 sends / hour / IP,
 *         250 mails / day overall (protects the Brevo quota).
 */
const crypto = require('crypto');

module.exports = function createEmailOtp(d) {
  const log = d.log || (() => {}), warn = d.warn || (() => {});
  const now = d.now || (() => Date.now());
  const CODE_TTL_MS = 10 * 60 * 1000, RESEND_MS = 45 * 1000, MAX_TRIES = 5, MAX_PER_HOUR = 5;
  const IP_PER_HOUR = 20, DAY_CAP = 250;
  const EMAIL_RE = /^[^\s@]{1,64}@[^\s@]{1,190}\.[^\s@]{2,}$/;

  const sha = s => crypto.createHash('sha256').update(String(s)).digest('hex');
  const keyOf = email => sha('otp:' + email);
  const hashCode = (salt, email, code) => sha(`${salt}|${email}|${code}`);
  const safeEq = (a, b) => { const x = Buffer.from(String(a)), y = Buffer.from(String(b)); return x.length === y.length && crypto.timingSafeEqual(x, y); };
  const json = (res, code, obj) => { res.writeHead(code, { 'Content-Type': 'application/json', 'Cache-Control': 'no-store' }); res.end(JSON.stringify(obj)); };

  function readBody(req, max = 4096) {
    return new Promise((resolve, reject) => {
      let n = 0; const chunks = [];
      req.on('data', c => { n += c.length; if (n > max) { reject(new Error('too large')); req.destroy(); } else chunks.push(c); });
      req.on('end', () => resolve(Buffer.concat(chunks).toString('utf8')));
      req.on('error', reject);
    });
  }

  // in-memory throttles (reset on restart; the per-address ones live in RTDB)
  const ipHits = new Map();
  let dayStart = 0, dayCount = 0;
  function ipOk(ip) {
    const t = now(), arr = (ipHits.get(ip) || []).filter(x => t - x < 3600000);
    if (arr.length >= IP_PER_HOUR) { ipHits.set(ip, arr); return false; }
    arr.push(t); ipHits.set(ip, arr);
    if (ipHits.size > 5000) for (const [k, v] of ipHits) if (!v.length || t - v[v.length - 1] > 3600000) ipHits.delete(k);
    return true;
  }
  function dayOk() {
    const t = now();
    if (t - dayStart > 24 * 3600000) { dayStart = t; dayCount = 0; }
    if (dayCount >= DAY_CAP) return false;
    dayCount++; return true;
  }
  const clientIp = req => String((req.headers['x-forwarded-for'] || '').split(',')[0] || req.socket.remoteAddress || '').trim();

  function cleanEmail(v) { return String(v || '').trim().toLowerCase(); }
  function cleanName(v) { return String(v || '').replace(/[\u0000-\u001f<>]/g, '').trim().slice(0, 60); }

  // ── Firebase Auth (Identity Toolkit admin REST, server service account) ──
  async function authCall(path, body) {
    const token = await d.getAccessToken();
    const r = await d.fetchJson(`https://identitytoolkit.googleapis.com/v1/projects/${d.projectId}/${path}`, {
      method: 'POST', headers: { Authorization: `Bearer ${token}` }, body: JSON.stringify(body) });
    return r;
  }
  async function emailExists(email) {
    const r = await authCall('accounts:lookup', { email: [email] });
    if (r && r.error) throw new Error('lookup failed: ' + (r.error.message || 'unknown'));
    return !!(r && Array.isArray(r.users) && r.users.length);
  }

  function mailFor(code) {
    const spaced = code.split('').join(' ');
    const html = `<!doctype html><html><body style="margin:0;background:#0c0914;font-family:Arial,Helvetica,sans-serif;">
<table role="presentation" width="100%" cellspacing="0" cellpadding="0" style="background:#0c0914;padding:32px 12px;"><tr><td align="center">
<table role="presentation" width="440" cellspacing="0" cellpadding="0" style="max-width:440px;width:100%;background:#17122a;border-radius:20px;border:1px solid #2c2347;">
<tr><td align="center" style="padding:32px 28px 8px;"><div style="font-size:22px;font-weight:800;letter-spacing:-0.5px;color:#ffffff;">TRADE <span style="color:#ffc83d;">ALERT</span></div></td></tr>
<tr><td align="center" style="padding:8px 28px 4px;color:#d9d4ea;font-size:15px;line-height:22px;">Use this code to verify your email and finish creating your account.</td></tr>
<tr><td align="center" style="padding:20px 28px;"><div style="display:inline-block;background:#0c0914;border:1px solid #ffc83d;border-radius:14px;padding:16px 26px;font-size:34px;font-weight:800;letter-spacing:6px;color:#ffc83d;font-family:'Courier New',monospace;">${code}</div></td></tr>
<tr><td align="center" style="padding:0 28px 8px;color:#9b94b5;font-size:13px;line-height:20px;">This code expires in 10 minutes.<br>Never share it with anyone. Trade Alert will never ask for it.</td></tr>
<tr><td align="center" style="padding:16px 28px 28px;color:#6f6890;font-size:12px;line-height:18px;">If you did not try to create an account, you can safely ignore this email.</td></tr>
</table></td></tr></table></body></html>`;
    const text = `Your Trade Alert verification code is ${spaced.replace(/ /g, '')}.\nIt expires in 10 minutes. Never share it with anyone.\nIf you did not try to create an account, ignore this email.`;
    return { subject: `${code} is your Trade Alert code`, html, text };
  }

  // ── handlers ────────────────────────────────────────────────────────────
  async function handleSend(req) {
    let b; try { b = JSON.parse(await readBody(req) || '{}'); } catch (e) { return [400, { error: 'bad_request' }]; }
    const email = cleanEmail(b.email);
    if (!EMAIL_RE.test(email) || email.length > 254) return [400, { error: 'bad_email' }];
    if (!ipOk(clientIp(req))) return [429, { error: 'too_many', retryAfter: 3600 }];

    const key = 'emailOtp/' + keyOf(email);
    const t = now();
    let rec = await d.rtdbGet(key);
    if (!rec || typeof rec !== 'object' || rec.error) rec = null;
    if (rec && t - (rec.sentAt || 0) < RESEND_MS) {
      return [429, { error: 'wait', retryAfter: Math.ceil((RESEND_MS - (t - rec.sentAt)) / 1000) }];
    }
    let n = rec ? (rec.n || 0) : 0, winStart = rec ? (rec.winStart || t) : t;
    if (t - winStart > 3600000) { n = 0; winStart = t; }
    if (n >= MAX_PER_HOUR) return [429, { error: 'too_many', retryAfter: Math.ceil((3600000 - (t - winStart)) / 1000) }];

    if (await emailExists(email)) return [409, { error: 'exists' }];
    if (!dayOk()) { warn('email OTP: daily mail cap reached'); return [503, { error: 'busy' }]; }

    const code = String(crypto.randomInt(0, 1000000)).padStart(6, '0');
    const salt = crypto.randomBytes(12).toString('hex');
    // store first, then mail: a code that was mailed always exists on the server
    await d.rtdbSet(key, { h: hashCode(salt, email, code), salt, exp: t + CODE_TTL_MS, tries: 0, sentAt: t, n: n + 1, winStart });
    const ok = await d.sendMail({ to: email, ...mailFor(code) });
    if (!ok) { await d.rtdbDelete(key); warn('email OTP: mail was not accepted by Brevo'); return [503, { error: 'mail_failed' }]; }
    log('email OTP sent');
    return [200, { ok: true, resendIn: RESEND_MS / 1000, expiresIn: CODE_TTL_MS / 1000 }];
  }

  async function handleVerify(req) {
    let b; try { b = JSON.parse(await readBody(req) || '{}'); } catch (e) { return [400, { error: 'bad_request' }]; }
    const email = cleanEmail(b.email), code = String(b.code || '').trim(), password = String(b.password || '');
    if (!EMAIL_RE.test(email) || !/^\d{6}$/.test(code)) return [400, { error: 'bad_request' }];
    if (password.length < 6 || password.length > 128) return [400, { error: 'weak_password' }];
    if (!ipOk('v:' + clientIp(req))) return [429, { error: 'too_many', retryAfter: 3600 }];

    const key = 'emailOtp/' + keyOf(email);
    const rec = await d.rtdbGet(key);
    if (!rec || typeof rec !== 'object' || rec.error || !rec.h) return [410, { error: 'expired' }];
    if (now() > rec.exp) { await d.rtdbDelete(key); return [410, { error: 'expired' }]; }
    if ((rec.tries || 0) >= MAX_TRIES) { await d.rtdbDelete(key); return [429, { error: 'locked' }]; }

    if (!safeEq(hashCode(rec.salt, email, code), rec.h)) {
      const tries = (rec.tries || 0) + 1;
      if (tries >= MAX_TRIES) { await d.rtdbDelete(key); return [429, { error: 'locked' }]; }
      await d.rtdbSet(key + '/tries', tries);
      return [400, { error: 'wrong', attemptsLeft: MAX_TRIES - tries }];
    }

    // code is right -> the server creates the account
    const r = await authCall('accounts', { email, password, displayName: cleanName(b.name) || undefined, emailVerified: true });
    if (r && r.error) {
      const m = String(r.error.message || '');
      if (m.includes('EMAIL_EXISTS')) { await d.rtdbDelete(key); return [409, { error: 'exists' }]; }
      if (m.includes('WEAK_PASSWORD')) return [400, { error: 'weak_password' }];      // code stays valid, user can retry
      warn('email OTP: account create failed: ' + m.slice(0, 120));
      return [502, { error: 'create_failed' }];
    }
    await d.rtdbDelete(key);
    log('email OTP: account created');
    return [200, { ok: true }];
  }

  function handleRequest(req, res) {
    const url = String(req.url || '').split('?')[0];
    if (req.method !== 'POST' || (url !== '/auth/otp/send' && url !== '/auth/otp/verify')) return false;
    const fn = url === '/auth/otp/send' ? handleSend : handleVerify;
    fn(req).then(([c, o]) => json(res, c, o))
      .catch(e => { warn('email OTP error: ' + e.message); try { json(res, 500, { error: 'server' }); } catch (_) {} });
    return true;
  }

  return { handleRequest, _handleSend: handleSend, _handleVerify: handleVerify };
};
