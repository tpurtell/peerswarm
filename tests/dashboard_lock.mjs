// Tests for "Lock and sign out all devices" in the dashboard page (src/dashboard.html), item #116.
//
//   node tests/dashboard_lock.mjs                    the page in this checkout
//   node tests/dashboard_lock.mjs --file other.html  another copy of the page
//
// The page's own sign-in and lock functions are cut out of the page and run here against a small model of the server
// (one number that a lock raises, sessions, a token, FAKE passkeys) and a model of one or more browsers (storage,
// one cookie, tabs). Requests and answers can be held or lost, so every order of events is played exactly.
// Each rule also has a "without" case: the rule is taken out of a copy of the page's code, and the same play must then
// end with the browser signed in after the lock, or with the page saying something untrue. That shows each test fails
// for the reason it exists. Layout, keyboard and screen-reader checks need a real browser and are not here.
import { readFileSync } from 'node:fs';
import { fileURLToPath } from 'node:url';
import { dirname, join } from 'node:path';

const HERE = dirname(fileURLToPath(import.meta.url));
const arg = (name) => { const i = process.argv.indexOf(name); return i >= 0 ? process.argv[i + 1] : null; };
const FILE = arg('--file') || join(HERE, '..', 'src', 'dashboard.html');
const PAGE = readFileSync(FILE, 'utf8');
const TOKEN = 'example-token-not-real';

// ---------- the page's code ----------
function cut(a, b) { const i = PAGE.indexOf(a); if (i < 0) throw new Error('not found in the page: ' + a); const j = PAGE.indexOf(b, i + a.length); if (j < 0) throw new Error('not found in the page: ' + b); return PAGE.slice(i, j); }
function fn(name) { // one top-level function, to the first line that is just "}"
  for (const head of ['async function ' + name + '(', 'function ' + name + '(']) { const i = PAGE.indexOf('\n' + head); if (i >= 0) { const j = PAGE.indexOf('\n}\n', i); if (j < 0) break; return PAGE.slice(i + 1, j + 3); } }
  throw new Error('function not found in the page: ' + name);
}
const FUNCS = ['applySessionInfo', 'loadAuthStatus', 'recheckAuthAfterReconnect', 'ensureSession', 'pressAgainText', 'signInPress', 'signInPressOnce', 'updateAuthBar', 'tokenRejected', 'authRequired', 'api', 'signedOutWhy',
  'authCall', 'prefetchLogin', 'prefetchRegister', 'passkeyLogin', 'registerRefused', 'passkeyRegister', 'passkeyRemove', 'operatorPost', 'saveOperatorToken', 'serverLock', 'readStatusFresh', 'lockNotConfirmedText', 'lockAll',
  'urlBase64ToUint8Array', 'pushRegistered', 'refreshPushButton', 'togglePushNotifications'];
const STUBS = `
const $ = (id) => ui.el(id);
let storedDrafts; try { storedDrafts = JSON.parse(localStorage.getItem('ps_drafts') || '{}'); } catch {}
const DRAFTS = storedDrafts && typeof storedDrafts === 'object' && !Array.isArray(storedDrafts) ? storedDrafts : {};
const esc = (s) => String(s);
let SNAP = ui.snap, PANES = {}; const HTML_CACHE = {}; const FULL_TRIED = new Set();
const toast = (m) => { ui.said.push(m); }; const hideToast = () => {};
const setInboxNotice = (m) => { if (m) ui.said.push(m); };
const renderLock = () => { ui.card = AUTH.locked || (typeof LOCK_NOTE !== 'undefined' && LOCK_NOTE && !AUTH.session) ? signedOutWhy() : null; };
const renderPasskeys = () => {}; const loadPasskeys = () => {}; const closeAllSheets = () => {}; const renderAll = () => {};
const openSettings = (m) => { if (m) ui.said.push(m); };
const unlocked = async () => { AUTH.locked = false; AUTH.lockAll = false; ui.unlocked++; if (ui.afterUnlock) await ui.afterUnlock(); };
const purgeLocalData = async () => { ui.purged++; };
const qaClearAll = () => { ui.qaCleared = (ui.qaCleared || 0) + 1; };   // the question box's part of locking and signing out (#165)
const noteForbidden = async (r) => { let d = {}; try { d = await r.json(); } catch {} ui.forbidden = d.code || true; };
const sessStop = () => {}; const disconnectSse = () => { ui.streamStopped = (ui.streamStopped || 0) + 1; };
const passkeyWhyNot = () => null; const passkeyUsable = () => true; const passkeyVerb = () => 'Sign in with your passkey';
const requestOptions = (x) => x; const creationOptions = (x) => x; const credentialJSON = (c) => c; const passkeyError = (e) => 'passkey error: ' + (e && e.message);
const fmtSecs = (s) => s + ' s';
`;
const EXPORT = `
return { AUTH, PK, DRAFTS, authResultCurrent, authRequired, applySessionInfo, passkeyRemove, ensureSession, signInPress, saveOperatorToken, lockAll, loadAuthStatus, recheckAuthAfterReconnect, api, operatorPost, passkeyLogin, passkeyRegister, prefetchLogin, prefetchRegister,
  signedOutWhy, tokenForRequests, isUnlocked, updateAuthBar, savedEpoch, tokenState, PUSH, refreshPushButton, togglePushNotifications, lockNote: () => LOCK_NOTE, card: () => signedOutWhy(), setSnap: (v) => { SNAP = v; } };`;
function pageSource() {
  return [STUBS, cut('let SW_REG = null;', 'function applySessionInfo('), "const PK = { login: null, loginAt: 0, reg: null, regAt: 0, list: null, busy: false, armed: null };", cut('const PUSH = {', 'async function pushRegistered('), ...FUNCS.map(fn), EXPORT].join('\n');
}
const SOURCE = pageSource();
// A copy of the page's code with one rule taken out. The text to replace must be there exactly once.
function without(from, to) { const n = SOURCE.split(from).length - 1; if (n !== 1) throw new Error(`cannot take the rule out: found ${n} times: ${from}`); return SOURCE.replace(from, to); }
const WITHOUT = {
  pressUsesItsNumber: () => without("  const n = AUTH.epoch;                          // rule 1: the number the page has at this moment", "  await loadAuthStatus(); const n = AUTH.epoch;"),
  noRetry: () => without("if (e.code === 'signin_stale' || e.code === 'signin_unavailable') { AUTH.stale = e.code; AUTH.needPress = true; return false; }", "if (e.code === 'signin_stale') { await loadAuthStatus(); return ensureSession(true, { n: AUTH.epoch, tok }); }"),
  savesOnlyItsNumber: () => without("if (press) saveEpoch(n);                   // rule 2", "saveEpoch(AUTH.epoch);"),
  autoOnlyWhenSavedMatches: () => without("if (AUTH.epoch == null || s === null || s !== AUTH.epoch) { AUTH.needPress = true; return false; }   // rule 3", ""),
  autoNeedsASavedNumber: () => without("if (AUTH.epoch == null || s === null || s !== AUTH.epoch) { AUTH.needPress = true; return false; }   // rule 3", "if (AUTH.epoch == null || (s !== null && s !== AUTH.epoch)) { AUTH.needPress = true; return false; }"),
  lockedOnlyOnTheServersWord: () => without("const confirmed = out.locked && !!st && !st.session.active;", "const confirmed = !!st && !st.session.active;"),
  lockedOnlyAfterTheStatus: () => without("const confirmed = out.locked && !!st && !st.session.active;", "const confirmed = out.locked;"),
  tokenOnlyForSignInAndLock: () => without("function tokenForRequests() { return AUTH.legacy === true ? getOperatorToken() : ''; }\nfunction isUnlocked() { return AUTH.legacy === true ? !!getOperatorToken() : AUTH.session; }", "function tokenForRequests() { return getOperatorToken(); }\nfunction isUnlocked() { return !!getOperatorToken() || AUTH.session; }"),
  oldStatusAnswerIgnored: () => without("applySessionInfo(d, g !== AUTH.gen);", "applySessionInfo(d);"),
  numberNeverGoesDown: () => without("(AUTH.epoch == null ? d.auth_epoch : Math.max(AUTH.epoch, d.auth_epoch))", "d.auth_epoch"),
  typedTokenStoredAfterSuccess: () => without("  const pressed = await signInPress({ tok: val });", "  localStorage.setItem('peerswarm_op_token', val);\n  const pressed = await signInPress({ tok: val });"),
  oneSignInPerPress: () => without("  if (AUTH.signingIn) return 'busy';\n", ""),
  readFailureIsNotAServerFault: () => without("(AUTH.epochApi === true && AUTH.epoch == null) ?", "AUTH.epoch == null ?"),
  settingsOffersSignIn: () => without("  $('operatorAuthBar').hidden = open; ", "  $('operatorAuthBar').hidden = !!getOperatorToken() || AUTH.session; $('btnSignInSaved').hidden = true; return; "),
  onlyTheRefusedTokenIsRemoved: () => without("if (localStorage.getItem('peerswarm_op_token') === sent) localStorage.removeItem('peerswarm_op_token');", "localStorage.removeItem('peerswarm_op_token');"),
  refusedRegistrationLocksThePage: () => without("  AUTH.gen++; AUTH.needPress = true;\n  authRequired(true);\n  return false;", "  AUTH.gen++; AUTH.needPress = true; AUTH.session = false;\n  return false;"),
  registrationRefusalChecksTheStatus: () => without("  if (why !== 401) st = await readStatusFresh();", ""),
  revokedBrowserWaitsForAPress: () => without("          if (AUTH.revoked) { AUTH.needPress = true; return false; }", ""),
  ownSignOutForgetsTheNumber: () => without("  if (r.data.logged_out) { try { localStorage.removeItem(EPOCH_KEY); } catch {} AUTH.needPress = true; }", ""),
  refusedWriteLocksThePage: () => without("else { AUTH.gen++; authRequired(false); updateAuthBar();", "else { AUTH.session = false; AUTH.gen++; updateAuthBar();"),
  lockPressForgetsTheSavedNumber: () => without("  try { localStorage.removeItem(EPOCH_KEY); } catch {}   // from this press on", "  // from this press on"),
  oneLockPerPress: () => without("  if (AUTH.locking) return;\n", ""),
  passkeyPressUsesItsNumber: () => without("  const n = AUTH.epoch;                          // rule 1: the number the page has at the press", "  await loadAuthStatus(); const n = AUTH.epoch;"),
  earlyChallengeNeedsThisNumber: () => without(" && PK.login.n === n ? PK.login : null;", " ? PK.login : null;"),
};

// ---------- a model of the server ----------
class Server {
  constructor() { this.epoch = 0; this.readable = true; this.hasNumber = true; this.legacy = false; this.sessions = new Map(); this.seq = 0; this.challenges = new Map(); this.passkeys = 0; this.sent = 0; this.lockSaveFails = false; this.alerts = new Set(); this.statusFails = false; this.refuseSubscribe = null; this.log = []; this.token = TOKEN; }
  active(sid) { return !!sid && this.sessions.get(sid) === true; }
  activeCount() { return [...this.sessions.values()].filter(Boolean).length; }
  number(req) { const h = req.headers['X-PeerSwarm-Auth-Epoch']; return h !== undefined && /^[0-9]+$/.test(h) ? Number(h) : null; }
  refuse(req) { // the answer to a sign-in or a passkey start, or null when its number is the current one
    if (!this.readable) return { status: 503, json: { code: 'signin_unavailable', error: 'unreadable' } };
    const n = this.number(req);
    if (n === null) return { status: 403, json: { code: 'session_header_required', error: 'Reload the page' } };
    if (n !== this.epoch) return { status: 409, json: { code: 'signin_stale', error: 'stale' } };
    return null;
  }
  newSession() { const sid = 's' + (++this.seq); this.sessions.set(sid, true); return sid; }
  handle(req) {
    const { method, path, headers, cookie } = req; const tokenOk = headers['X-Operator-Token'] === this.token, authed = tokenOk || this.active(cookie);
    this.log.push(`${method} ${path}${this.number(req) !== null ? ' number=' + this.number(req) : ''}${headers['X-Operator-Token'] ? ' +token' : ''}`);
    if (path === '/api/operator/session' && method === 'GET') { const j = { session: { active: this.active(cookie), via: this.active(cookie) ? 'token' : null, revoked: !!cookie && this.sessions.get(cookie) === false }, passkeys: { enabled: true, origin: null, rp_id: 'dash.example.test', any_registered: this.passkeys > 0 }, token_valid: null }; if (this.hasNumber) j.auth_epoch = this.readable ? this.epoch : null; return { status: 200, json: j }; }
    if (path === '/api/operator/session' && method === 'POST') {
      if (this.legacy) return { status: 404, json: {} };
      if (!tokenOk) return { status: 401, json: { code: 'auth_required' } };
      const no = this.refuse(req); if (no) return no;
      return { status: 200, json: { ok: true, session: { active: true, via: 'token' } }, setCookie: this.newSession() };
    }
    if (path === '/api/operator/logout' && method === 'POST') {
      if (this.legacy) return { status: 404, json: {} };
      if (!authed) return { status: 200, json: { ok: true, locked: false, sessions_revoked: 0 }, setCookie: null };
      if (this.lockSaveFails || !this.readable) return { status: 500, json: { code: 'lock_failed', error: 'not saved' } };
      this.epoch++; let n = 0; for (const [k, v] of this.sessions) if (v) { this.sessions.set(k, false); n++; } this.alerts.clear();
      return { status: 200, json: { ok: true, locked: true, auth_epoch: this.epoch, sessions_revoked: n }, setCookie: null };
    }
    if (path === '/api/auth/passkey/login/options' || path === '/api/auth/passkey/register/options') {
      if (path.includes('register') && !authed) return { status: 401, json: { code: 'auth_required', error: 'operator authentication required' } };
      const no = this.refuse(req); if (no) return no;
      const id = 'ch' + (++this.seq); this.challenges.set(id, this.number(req)); return { status: 200, json: { challenge_id: id, public_key: { challenge: id } } };
    }
    if (path === '/api/auth/passkey/login/verify' || path === '/api/auth/passkey/register/verify') {
      const reg = path.includes('register'); if (reg && !authed) return { status: 401, json: { code: 'auth_required', error: 'operator authentication required' } };
      const id = req.body.challenge_id; if (!this.challenges.has(id)) return { status: 410, json: { code: 'challenge_expired' } };
      const n = this.challenges.get(id); this.challenges.delete(id);
      if (!this.readable) return { status: 503, json: { code: 'signin_unavailable' } };
      if (n !== this.epoch) return { status: 409, json: { code: 'signin_stale' } };
      if (reg) this.passkeys++;
      return { status: reg ? 201 : 200, json: { ok: true, session: { active: true, via: 'passkey' } }, setCookie: this.newSession() };
    }
    if (!authed) return { status: 401, json: { code: 'auth_required' } };
    if (path.startsWith('/api/auth/passkeys/') && method === 'DELETE') { this.passkeys--; if (cookie) this.sessions.set(cookie, false); return { status: 200, json: { ok: true, sessions_revoked: 1, logged_out: true }, setCookie: null }; }
    if (path === '/api/push/status') return this.statusFails ? { status: 500, json: { error: 'unreadable' } } : { status: 200, json: { subscribed: this.alerts.has(req.body.endpoint) } };
    if (path === '/api/push/subscribe') { if (this.refuseSubscribe) return this.refuseSubscribe; this.alerts.add(req.body.endpoint); return { status: 200, json: {} }; }
    if (path === '/api/push/unsubscribe') return { status: 200, json: { removed: this.alerts.delete(req.body.endpoint) ? 1 : 0 } };
    if (path === '/api/operator/send') { this.sent++; return { status: 200, json: { messages: [] } }; }
    return { status: 200, json: {} };
  }
  lockFromElsewhere() { return this.handle({ method: 'POST', path: '/api/operator/logout', headers: { 'X-Operator-Token': this.token }, cookie: null }); }
}

// ---------- a model of a browser, and of one tab of it ----------
class Browser {
  constructor(server) { this.server = server; this.cookie = null; this.store = new Map(); this.block = null; this.tabs = []; this.sub = null; this.made = 0; this.id = ++Browser.count; }
  // the browser's own side of push: it keeps its subscription until the page unsubscribes
  push() { const b = this; const make = () => ({ endpoint: `https://push.example.test/${b.id}-${b.made}`, toJSON() { return { endpoint: this.endpoint, keys: { p256dh: 'k', auth: 'a' } }; }, unsubscribe: async () => { b.sub = null; return true; } });
    return { pushManager: { getSubscription: async () => b.sub, subscribe: async () => { b.made++; return (b.sub = make()); } } }; }
  storage() { const b = this; const guard = (k) => { if (b.block === 'all' || (b.block === 'number' && k === 'peerswarm_auth_epoch')) throw new Error('storage blocked'); };
    return { getItem: (k) => { guard(k); return b.store.has(k) ? b.store.get(k) : null; }, setItem: (k, v) => { guard(k); b.store.set(k, String(v)); }, removeItem: (k) => { guard(k); b.store.delete(k); } }; }
  tab(source = SOURCE, session) { const t = new Tab(this, source, session); this.tabs.push(t); return t; }
}
Browser.count = 0;
class Tab {
  constructor(browser, source, session) {
    this.b = browser; this.rules = []; this.requests = []; this.reloads = 0; const tab = this;
    const ss = session || new Map(); this.session = ss;   // a reload keeps the tab's session storage
    const els = new Map(); const el = (id) => { if (!els.has(id)) els.set(id, { id, value: '', hidden: false, disabled: false, textContent: '', className: '', attrs: {}, setAttribute(k, v) { this.attrs[k] = v; }, classList: { contains: () => false } }); return els.get(id); };
    this.ui = { said: [], unlocked: 0, purged: 0, card: null, snap: null, input: el('operatorTokenInput'), el };
    const fetch = (url, o = {}) => tab.fetch(String(url), o);
    const sessionStorage = { getItem: (k) => (ss.has(k) ? ss.get(k) : null), setItem: (k, v) => ss.set(k, String(v)), removeItem: (k) => ss.delete(k) };
    const location = { reload: () => { tab.reloads++; }, origin: 'https://dash.example.test' };
    const reg = browser.push(), window = { isSecureContext: true, PushManager: {}, matchMedia: () => ({ matches: false }), navigator: {} }, Notification = { requestPermission: async () => { tab.asked = (tab.asked || 0) + 1; return tab.permission || 'granted'; } };
    const navigator = { serviceWorker: { ready: Promise.resolve(reg), register: async () => reg }, userAgent: 'test', credentials: { get: async ({ publicKey }) => ({ challenge: publicKey.challenge }), create: async ({ publicKey }) => ({ challenge: publicKey.challenge }) } };
    class BroadcastChannel { constructor() { tab.bc = this; } postMessage(d) { for (const t of tab.b.tabs) if (t !== tab && t.bc && t.bc.onmessage) t.bc.onmessage({ data: d }); } }
    this.page = new Function('fetch', 'localStorage', 'sessionStorage', 'location', 'navigator', 'BroadcastChannel', 'ui', 'window', 'Notification', source)(fetch, browser.storage(), sessionStorage, location, navigator, BroadcastChannel, this.ui, window, Notification);
  }
  // hold(stage, method, path): a matching request, answer or response-body read waits until release(). lose(...): it is lost.
  rule(stage, method, path, what, times = 1) { const r = { stage, method, path, what, times }; r.seen = new Promise((res) => { r._seen = res; }); r.gate = new Promise((res) => { r.release = res; }); this.rules.push(r); return r; }
  hold(stage, method, path) { return this.rule(stage, method, path, 'hold'); }
  lose(stage, method, path, times = 1) { return this.rule(stage, method, path, 'lose', times); }
  async at(stage, method, path) { const r = this.rules.find((x) => x.times > 0 && x.stage === stage && x.method === method && x.path === path); if (!r) return; r.times--; r._seen(); if (r.what === 'hold') await r.gate; else throw new TypeError('Failed to fetch'); }
  async fetch(url, o) {
    const method = o.method || 'GET', path = url.split('?')[0], headers = o.headers || {};
    this.requests.push(`${method} ${path}${headers['X-PeerSwarm-Auth-Epoch'] !== undefined ? ' number=' + headers['X-PeerSwarm-Auth-Epoch'] : ''}${headers['X-Operator-Token'] ? ' +token' : ''}`);
    await Promise.resolve();
    await this.at('request', method, path);
    let body = {}; try { body = o.body ? JSON.parse(o.body) : {}; } catch {}
    const ans = this.b.server.handle({ method, path, headers, cookie: this.b.cookie, body });
    await this.at('answer', method, path);
    if ('setCookie' in ans) this.b.cookie = ans.setCookie;      // the cookie arrives with the answer
    const res = { status: ans.status, ok: ans.status >= 200 && ans.status < 300, json: async () => { await this.at('body', method, path); return ans.json; }, text: async () => JSON.stringify(ans.json), clone: () => res };
    return res;
  }
  count(prefix) { return this.requests.filter((r) => r.startsWith(prefix)).length; }
  signedIn() { return this.b.server.active(this.b.cookie); }                     // asked of the server, with this browser's cookie
  said(re) { return this.ui.said.some((m) => re.test(m)); }
  async typeTokenAndPress() { this.ui.input.value = TOKEN; await this.page.saveOperatorToken(); }
}
const tick = (n = 20) => new Promise((r) => { let i = 0; const step = () => (++i >= n ? r() : Promise.resolve().then(step)); step(); });
const settle = async (ms = 0) => { await tick(60); if (ms) await new Promise((r) => setTimeout(r, ms)); await tick(60); };
async function signedInTab(server, source = SOURCE) { const b = new Browser(server); const t = b.tab(source); await t.page.loadAuthStatus(); await t.typeTokenAndPress(); if (!t.signedIn()) throw new Error('setup: the press did not sign in'); return t; }
// the same tab after a reload (or, with fresh = true, a tab opened later): the page starts by itself, as bootstrap does
async function reopened(t, source = SOURCE, fresh = false) { const n = t.b.tab(source, fresh ? undefined : t.session); if (n.page.tokenState() === 'saved') await n.page.ensureSession(); else await n.page.loadAuthStatus(); return n; }

// ---------- the tests ----------
let failures = 0, ran = 0;
const results = [];
async function test(name, body) { ran++; try { await body(); results.push('ok   ' + name); } catch (e) { failures++; results.push('FAIL ' + name + '\n     ' + String(e && e.message || e).split('\n')[0]); } }
function eq(got, want, what) { const a = JSON.stringify(got), b = JSON.stringify(want); if (a !== b) throw new Error(`${what}: got ${a}, wanted ${b}`); }
function yes(v, what) { if (!v) throw new Error(what); }
const LOCKED_TEXT = 'Locked. All devices are signed out, and their phone alerts are off. After you sign in on a device, turn its alerts back on in Settings.';
const OTHER_TEXT = 'You were signed out because all devices were locked. That also turned off phone alerts. Press Sign in to continue, then turn alerts back on in Settings.';
const ALWAYS = "Anyone who has the operator token can still use it until it's changed. Locking doesn't change the token. Requests already running may still finish. An alert that's already being sent may still arrive, and alerts already on a phone stay there.";
const BEFORE = "This signs out every device, including this one, and turns off phone alerts on all of them. On each device, you'll need to press Sign in, then turn its alerts back on.";

await test('the exact wording is in the page, and the old button names are gone', async () => {
  for (const s of [BEFORE, LOCKED_TEXT, OTHER_TEXT, ALWAYS, "You\\'ve been signed out.", "The lock isn\\'t confirmed."]) yes(PAGE.includes(s) || PAGE.includes(s.replace(/\\'/g, "'")), 'missing: ' + s);
  yes(/<button class="btn danger" id="btnLockAll" data-act="lock" aria-describedby="lockAllWarn lockAllAlways">Lock and sign out all devices<\/button>/.test(PAGE), 'the one button, named and described for a screen reader');
  yes(PAGE.includes(`<div class="t2" id="lockAllWarn">${BEFORE}</div>`) && PAGE.includes(`<div class="t3" id="lockAllAlways">${ALWAYS}</div>`), 'the warning and the always-said line are what the button is described by');
  for (const old of ['Lock this device', 'Sign out everywhere', 'Lock dashboard', 'logout-all', 'Signed out and locked on this device']) yes(!PAGE.includes(old), 'an old name is still in the page: ' + old);
  for (const gone of ['only this device', 'Only that device', 'session-revoke', '/api/auth/sessions/']) yes(!PAGE.includes(gone), 'a way to sign out just one device is still in the page: ' + gone);
  yes((PAGE.match(/Lock and sign out all devices/g) || []).length >= 3, 'the name is used for the button, its busy state and the retry');
});

await test('a press signs in, saves the number it used, and stores the typed token only after it succeeded', async () => {
  const s = new Server(), b = new Browser(s), t = b.tab(); await t.page.loadAuthStatus();
  const h = t.hold('request', 'POST', '/api/operator/session'); t.ui.input.value = TOKEN; const p = t.page.saveOperatorToken(); await h.seen;
  eq(t.page.tokenState(), 'none', 'while the sign-in is under way the token is not in storage');
  eq(t.ui.input.value, TOKEN, 'and what was typed is still in the field');
  h.release(); await p;
  eq([t.signedIn(), t.page.savedEpoch(), t.page.tokenState(), t.ui.input.value, t.count('POST /api/operator/session')], [true, 0, 'saved', '', 1], 'after the press');
  yes(t.requests.includes('POST /api/operator/session number=0 +token'), 'the sign-in carried the number');
});
await test('without it: a typed token stored before its sign-in is used by the page acting by itself', async () => {
  const s = new Server(), b = new Browser(s), t = b.tab(WITHOUT.typedTokenStoredAfterSuccess()); await t.page.loadAuthStatus(); b.store.set('peerswarm_auth_epoch', '0');
  const h = t.hold('request', 'POST', '/api/operator/session'); t.ui.input.value = TOKEN; const p = t.page.saveOperatorToken(); await h.seen;
  await t.page.api('/api/snapshot'); h.release(); await p;
  eq(s.sessions.size, 2, 'two sessions were made from one press');
});
await test('a press before the page has the number reads it and asks for another press; the typed token stays', async () => {
  const s = new Server(), b = new Browser(s), t = b.tab();
  await t.typeTokenAndPress();
  eq([t.signedIn(), t.count('POST /api/operator/session'), t.ui.input.value], [false, 0, TOKEN], 'first press');
  yes(t.said(/The sign-in state has been read\. Press Sign in again\./), 'the page asks for another press');
  await t.page.saveOperatorToken(); eq([t.signedIn(), t.count('POST /api/operator/session')], [true, 1], 'second press');
});

// --- another device or tab when the lock happens (rule 3) ---
// (The number rules are played on a browser whose cookie is gone, expired or cleared: while it still holds the cookie of
// a revoked session, the server's "revoked" answer stops the page too, and that has its own tests further down.)
async function otherDevice(source, keepCookie = false) { const s = new Server(); const b = await signedInTab(s, source); s.lockFromElsewhere(); if (!keepCookie) b.b.cookie = null; const n = b.count('POST /api/operator/session'); await b.page.api('/api/snapshot'); await settle(); return { signedIn: b.signedIn(), sentByItself: b.count('POST /api/operator/session') - n, card: b.page.card().t, b, s }; }
await test('another device signs in by itself after the lock? no: it sends nothing and says why', async () => { const k = await otherDevice(SOURCE, true); eq([k.signedIn, k.sentByItself, k.card], [false, 0, OTHER_TEXT], 'other device, still holding its old cookie'); const r = await otherDevice(SOURCE); eq([r.signedIn, r.sentByItself, r.card], [false, 0, OTHER_TEXT], 'other device'); await r.b.page.api('/api/snapshot'); await r.b.page.api('/api/snapshot'); eq(r.b.count('GET /api/operator/session'), 2, 'and later refused reads do not even ask the status again'); });
await test('without rule 3 it signs in by itself after the lock', async () => { const r = await otherDevice(WITHOUT.autoOnlyWhenSavedMatches()); eq([r.signedIn, r.sentByItself], [true, 1], 'other device'); });
await test('another tab of the locking browser, while the token is still stored, does not sign in by itself', async () => {
  for (const [src, want] of [[SOURCE, false], [WITHOUT.autoOnlyWhenSavedMatches(), true]]) {
    const s = new Server(); const a = await signedInTab(s, src); const b = a.b.tab(src); await b.page.loadAuthStatus(); b.bc.onmessage = null;   // this tab misses the message
    const h = a.hold('answer', 'POST', '/api/operator/logout'); const p = a.page.lockAll(); await h.seen;                                       // the server has locked; the token is still in storage
    a.b.cookie = null;                                                                                                                   // the answer's cookie-clear is already in the browser; its text is not
    await b.page.api('/api/snapshot'); await settle(); eq(b.signedIn(), want, 'tab B signed in after the lock');
    h.release(); await p; await settle();
    if (!want) eq([a.session.get('peerswarm_lock_note'), a.page.tokenState()], ['locked', 'none'], 'tab A confirmed the lock');
  }
});
await test('a tab that hears of the lock drops what it shows', async () => {
  const s = new Server(); const a = await signedInTab(s); const b = a.b.tab(); await b.page.loadAuthStatus(); await a.page.lockAll(); await settle();
  eq([b.reloads, b.ui.purged, b.page.AUTH.session], [1, 1, false], 'the other tab');
});
await test('with the saved number unreadable (blocked storage) the page never signs in by itself; a press still works', async () => {
  for (const [src, want] of [[SOURCE, false], [WITHOUT.autoNeedsASavedNumber(), true]]) {
    const s = new Server(); const b = new Browser(s); b.block = 'number'; const t = b.tab(src); await t.page.loadAuthStatus(); await t.typeTokenAndPress(); yes(t.signedIn(), 'the press signs in');
    eq(t.page.savedEpoch(), null, 'the number could not be saved');
    s.lockFromElsewhere(); t.b.cookie = null; await t.page.api('/api/snapshot'); await settle(); eq(t.signedIn(), want, 'signed in by itself after the lock');
    if (!want) { eq(t.page.card().t, "You've been signed out.", 'the page cannot tell why, and does not claim to'); await t.page.signInPress(); yes(t.signedIn(), 'a press signs in'); }
  }
});
await test('with all storage blocked a typed token still signs in, and the page says it could not save it', async () => {
  const s = new Server(); const b = new Browser(s); b.block = 'all'; const t = b.tab(); await t.page.loadAuthStatus(); await t.typeTokenAndPress();
  eq([t.signedIn(), t.page.tokenState()], [true, 'unknown'], 'signed in'); yes(t.said(/could not save the token/), 'said so');
  s.lockFromElsewhere(); await t.page.api('/api/snapshot'); await settle(); eq([t.signedIn(), t.count('POST /api/operator/session')], [false, 1], 'after the lock nothing is sent');
});

// --- a press that is waiting when the lock is handled (rule 1, and no retry) ---
async function pressWaiting(source, holdWhat) {
  const s = new Server(), b = new Browser(s); b.store.set('peerswarm_op_token', TOKEN); const t = b.tab(source); await t.page.ensureSession();   // signed out, token stored, no saved number
  const h = holdWhat === 'status' ? t.hold('request', 'GET', '/api/operator/session') : t.hold('request', 'POST', '/api/operator/session');
  const p = t.page.signInPress(); await h.seen; s.lockFromElsewhere(); h.release(); const said = await p; await settle();
  return { said, signedIn: t.signedIn(), posts: t.requests.filter((r) => r.startsWith('POST /api/operator/session')), t, s };
}
await test('a press waiting over the lock is refused, asks for another press, and is not retried', async () => {
  const r = await pressWaiting(SOURCE); eq([r.said, r.signedIn, r.posts], ['press-again', false, ['POST /api/operator/session number=0 +token']], 'the press');
  yes(r.t.said(/The sign-in state changed since this page last read it\. Press Sign in again\./), 'the page says so');
  eq([await r.t.page.signInPress(), r.t.signedIn(), r.t.page.savedEpoch()], ['signed-in', true, 1], 'a new press, made after the lock, signs in');
});
await test('without rule 1 (the press reads the number first) the old press signs in after the lock', async () => { const r = await pressWaiting(WITHOUT.pressUsesItsNumber(), 'status'); eq([r.signedIn, r.posts], [true, ['POST /api/operator/session number=1 +token']], 'the press'); });
await test('without "no retry" the old press signs in after the lock', async () => { const r = await pressWaiting(WITHOUT.noRetry()); eq([r.signedIn, r.posts.length], [true, 2], 'the press'); });
await test('an automatic sign-in sent before the lock and handled after it is refused and not retried', async () => {
  for (const [src, want, posts] of [[SOURCE, false, 1], [WITHOUT.noRetry(), true, 2]]) {
    const s = new Server(), b = new Browser(s); b.store.set('peerswarm_op_token', TOKEN); b.store.set('peerswarm_auth_epoch', '0'); const t = b.tab(src);
    const h = t.hold('request', 'POST', '/api/operator/session'); const p = t.page.ensureSession(); await h.seen; s.lockFromElsewhere(); h.release(); await p; await settle();
    eq([t.signedIn(), t.count('POST /api/operator/session')], [want, posts], 'the automatic sign-in');
    if (!want) { await t.page.ensureSession(true); await t.page.api('/api/snapshot'); eq(t.count('POST /api/operator/session'), 1, 'and nothing more is sent by itself'); }
  }
});

// --- an answer that arrives after the lock (rule 2) ---
async function lateAnswer(source) {
  const s = new Server(), b = new Browser(s); b.store.set('peerswarm_op_token', TOKEN); const t = b.tab(source); await t.page.ensureSession();
  const h = t.hold('answer', 'POST', '/api/operator/session'); const p = t.page.signInPress(); await h.seen;    // the server made the session
  s.lockFromElsewhere(); await t.page.loadAuthStatus(); eq(t.page.AUTH.epoch, 1, 'the page has read the new number meanwhile');
  h.release(); await p; await settle();
  t.b.cookie = null;                                             // later the late session's cookie is gone too
  const later = await reopened(t, source); await settle();
  return { saved: t.page.savedEpoch(), signedInLater: later.signedIn(), sentLater: later.count('POST /api/operator/session') };
}
await test('a late answer saves the number its sign-in used, so the page does not sign in by itself afterwards', async () => { eq(await lateAnswer(SOURCE), { saved: 0, signedInLater: false, sentLater: 0 }, 'late answer'); });
await test('without rule 2 (it saves the newest number) the page signs in by itself after the lock', async () => { eq(await lateAnswer(WITHOUT.savesOnlyItsNumber()), { saved: 1, signedInLater: true, sentLater: 1 }, 'late answer'); });
await test('a status answer that was asked before a sign-in finished does not undo it', async () => {
  for (const [src, want] of [[SOURCE, true], [WITHOUT.oldStatusAnswerIgnored(), false]]) {
    const s = new Server(), b = new Browser(s), t = b.tab(src); await t.page.loadAuthStatus();
    const h = t.hold('answer', 'GET', '/api/operator/session'); const st = t.page.loadAuthStatus(); await h.seen;   // answered "no session", not delivered yet
    await t.typeTokenAndPress(); h.release(); await st;
    eq(t.page.AUTH.session, want, 'the page still knows it is signed in');
  }
});
await test('the page number never goes down', async () => {
  for (const [src, want] of [[SOURCE, 1], [WITHOUT.numberNeverGoesDown(), 0]]) {
    const b = new Browser(new Server()), t = b.tab(src);
    t.page.applySessionInfo({ auth_epoch: 1 }, true);
    t.page.applySessionInfo({ auth_epoch: 0 }, true);
    eq(t.page.AUTH.epoch, want, 'when older metadata is observed');
  }
});

// --- Lock (rule 4) ---
await test('Lock: confirmed only by the server; then the token is removed, other tabs are told, and the page says so after its reload', async () => {
  const s = new Server(); const c = await signedInTab(s); const a = await signedInTab(s);
  await a.page.lockAll(); await settle();
  eq([a.count('POST /api/operator/logout'), a.requests.includes('POST /api/operator/logout +token'), a.page.tokenState(), a.session.get('peerswarm_lock_note'), a.reloads, a.ui.purged, c.signedIn(), s.epoch], [1, true, 'none', 'locked', 1, 1, false, 1], 'the lock');
  const after = await reopened(a); eq([after.page.card().t, after.page.card().always, after.signedIn()], [LOCKED_TEXT, true, false], 'after the reload');
  const later = await reopened(after); eq(later.page.card().h, 'This device is locked', 'the result is said once, not on every later load');
  await c.page.api('/api/snapshot'); await settle(); eq(c.page.card().t, OTHER_TEXT, 'the other device');
});
async function lockPlay(source, prep) {
  const s = new Server(); const c = await signedInTab(s); const a = await signedInTab(s, source); const x = (await prep(a, s)) || {};
  const p = a.page.lockAll(); if (x.mid) await x.mid(p); await p; await settle();
  const saysLocked = a.session.get('peerswarm_lock_note') === 'locked';
  return { saysLocked, otherDeviceStillSignedIn: c.signedIn(), untrue: saysLocked && c.signedIn(), lockRequests: a.count('POST /api/operator/logout'), token: a.page.tokenState(), a, s, c };
}
const NOT_CONFIRMED = /^The lock isn't confirmed\. This browser still has a saved token\. Try again\.$/;
await test('Lock: the answer is lost. Not confirmed, one request, token kept; pressing again confirms', async () => {
  const r = await lockPlay(SOURCE, (a) => { a.lose('answer', 'POST', '/api/operator/logout'); });
  eq([r.saysLocked, r.lockRequests, r.token, r.s.epoch], [false, 1, 'saved', 1], 'first press');
  // the status then says this browser has no session any more: the page stops showing data, and still does not say "Locked"
  eq([r.a.session.get('peerswarm_lock_note'), r.a.reloads], ['unconfirmed', 1], 'the page signs itself out without claiming a lock');
  const after = await reopened(r.a); yes(NOT_CONFIRMED.test(after.page.card().t) && after.page.card().retry, 'the card says the lock is not confirmed and offers it again');
  yes(!/signed out/i.test(after.page.card().t), 'and says nothing about devices being signed out');
  await after.page.lockAll(); await settle(); eq([after.session.get('peerswarm_lock_note'), r.s.epoch, after.page.tokenState()], ['locked', 2, 'none'], 'second press');
});
await test('Lock: the request never reaches the server. Not confirmed; nothing is said about other devices', async () => {
  const r = await lockPlay(SOURCE, (a) => { a.lose('request', 'POST', '/api/operator/logout'); });
  eq([r.saysLocked, r.otherDeviceStillSignedIn, r.lockRequests, r.a.signedIn(), r.a.reloads], [false, true, 1, true, 0], 'the press'); yes(r.a.ui.said.some((m) => NOT_CONFIRMED.test(m)), 'the page says so');
});
const sessionGoneThenRequestLost = (a, s) => { s.sessions.set(a.b.cookie, false); a.lose('request', 'POST', '/api/operator/logout'); };   // this browser's session was ended earlier, from elsewhere
await test('Lock: this browser has no session and the request is lost. The status alone is not a confirmation', async () => { const r = await lockPlay(SOURCE, sessionGoneThenRequestLost); eq([r.saysLocked, r.untrue, r.otherDeviceStillSignedIn], [false, false, true], 'the press'); });
await test('after a Lock press that is not confirmed, the browser still does not sign in by itself', async () => {
  for (const [src, want] of [[SOURCE, false], [WITHOUT.lockPressForgetsTheSavedNumber(), true]]) {
    const r = await lockPlay(src, (a) => { a.b.cookie = null; a.lose('request', 'POST', '/api/operator/logout'); });   // its cookie had expired; nothing was locked, so the server's number is still the saved one
    eq([r.saysLocked, r.a.reloads], [false, 1], 'the page stops showing data: its session is gone');
    const after = await reopened(r.a, src); await settle();
    eq(after.signedIn(), want, 'signed in by itself after the reload');
    if (!want) yes(NOT_CONFIRMED.test(after.page.card().t), 'and the card still says the lock is not confirmed');
  }
});
await test('without rule 4 the page says "Locked" while another device is signed in', async () => { const r = await lockPlay(WITHOUT.lockedOnlyOnTheServersWord(), sessionGoneThenRequestLost); eq([r.saysLocked, r.untrue], [true, true], 'the press'); });
await test('Lock: a caller the server does not let lock (no session, no token) is told it is not confirmed', async () => {
  const noCredential = (a, s) => { s.sessions.set(a.b.cookie, false); a.b.store.delete('peerswarm_op_token'); };
  const r = await lockPlay(SOURCE, noCredential); eq([r.saysLocked, r.otherDeviceStillSignedIn, r.s.epoch], [false, true, 0], 'the press');
  const m = await lockPlay(WITHOUT.lockedOnlyOnTheServersWord(), noCredential); eq(m.untrue, true, 'and without rule 4 the page would say Locked');
});
await test('Lock: the status cannot be read after the lock. Not confirmed; pressing again confirms', async () => {
  const play = (src) => lockPlay(src, (a) => { const h = a.hold('answer', 'POST', '/api/operator/logout'); return { mid: async () => { await h.seen; a.lose('request', 'GET', '/api/operator/session'); h.release(); } }; });
  const r = await play(SOURCE); eq([r.saysLocked, r.lockRequests, r.token], [false, 1, 'saved'], 'first press');
  await r.a.page.lockAll(); await settle(); eq(r.a.session.get('peerswarm_lock_note'), 'locked', 'second press');
  const m = await play(WITHOUT.lockedOnlyAfterTheStatus()); eq(m.saysLocked, true, 'without the status read the page would say Locked unchecked');
});
await test('Lock: the server could not save it. Not confirmed, and the page says existing sessions still work', async () => {
  const r = await lockPlay(SOURCE, (a, s) => { s.lockSaveFails = true; });
  eq([r.saysLocked, r.otherDeviceStillSignedIn, r.a.signedIn(), r.token], [false, true, true, 'saved'], 'the press');
  yes(r.a.said(/^The lock isn't confirmed\. The server could not save it, so sessions that worked before still work\. This browser still has a saved token\. Try again\.$/), 'the page says so: ' + r.a.ui.said.slice(-1));
  const u = await lockPlay(SOURCE, (a, s) => { s.readable = false; }); eq([u.saysLocked, u.otherDeviceStillSignedIn], [false, true], 'the same when the server cannot read its number');
});
await test('Lock: a slow answer. Nothing is said early, and more presses send nothing more', async () => {
  for (const [src, want] of [[SOURCE, 1], [WITHOUT.oneLockPerPress(), 3]]) {
    const r = await lockPlay(src, (a) => { const h = a.hold('answer', 'POST', '/api/operator/logout'); return { mid: async () => { await h.seen; eq([a.page.AUTH.locking, a.session.get('peerswarm_lock_note')], [true, undefined], 'while waiting'); a.page.lockAll(); a.page.lockAll(); await tick(); h.release(); } }; });
    eq(r.lockRequests, want, 'lock requests'); if (want === 1) eq(r.saysLocked, true, 'then confirmed');
  }
});
await test('Lock: whether the token is still saved is said, or that the page cannot tell', async () => {
  const none = await lockPlay(SOURCE, (a, s) => { a.b.store.delete('peerswarm_op_token'); a.lose('request', 'POST', '/api/operator/logout'); }); yes(none.a.said(/^The lock isn't confirmed\. This browser has no saved token\. Try again\.$/), 'no saved token');
  const unk = await lockPlay(SOURCE, (a, s) => { a.b.block = 'all'; a.lose('request', 'POST', '/api/operator/logout'); }); yes(unk.a.said(/^The lock isn't confirmed\. This page can't tell whether this browser still has a saved token\. Try again\.$/), 'cannot tell');
});

// --- review #464 ---
await test('two presses of Sign in while the first is under way send one sign-in (lock card button and typed token alike)', async () => {
  for (const [src, want] of [[SOURCE, 1], [WITHOUT.oneSignInPerPress(), 2]]) {
    const s = new Server(), b = new Browser(s); b.store.set('peerswarm_op_token', TOKEN); const t = b.tab(src); await t.page.ensureSession();
    const h = t.hold('request', 'POST', '/api/operator/session'); const p1 = t.page.signInPress(); await h.seen; const p2 = t.page.signInPress(); t.ui.input.value = TOKEN; const p3 = t.page.saveOperatorToken(); await tick();
    h.release(); await Promise.all([p1, p2, p3]); await settle();
    eq([t.count('POST /api/operator/session'), s.sessions.size], [want, want], 'sign-in requests and sessions made');
  }
});
await test('a press when the sign-in state could not be read says so, and does not blame the server', async () => {
  for (const [src, wantHost] of [[SOURCE, false], [WITHOUT.readFailureIsNotAServerFault(), true]]) {
    const s = new Server(), b = new Browser(s); b.store.set('peerswarm_op_token', TOKEN); const t = b.tab(src); t.lose('request', 'GET', '/api/operator/session', 2);
    eq(await t.page.signInPress(), 'press-again', 'the press'); eq(t.count('POST /api/operator/session'), 0, 'nothing sent');
    eq(t.said(/The server cannot read its sign-in state/), wantHost, 'blames the server'); if (!wantHost) yes(t.said(/^Could not read the sign-in state from the server\. Check the connection and press Sign in again\.$/), 'says the read failed: ' + t.ui.said.slice(-1));
  }
});
await test('Settings offers Sign in to a signed-out browser that holds the token', async () => {
  for (const [src, want] of [[SOURCE, false], [WITHOUT.settingsOffersSignIn(), true]]) {
    const r = await otherDevice(src); r.b.page.updateAuthBar(); const el = r.b.ui.el;
    eq([el('btnSignInSaved').hidden, el('operatorAuthBar').hidden], [want, want], 'the saved-token button and the token field are hidden');
    if (!want) { eq([el('lockAllBox').hidden, el('authStatusLabel').textContent], [false, 'Locked'], 'and Lock is still offered'); await r.b.page.signInPress(); r.b.page.updateAuthBar(); eq([r.b.signedIn(), el('btnSignInSaved').hidden, el('operatorAuthBar').hidden], [true, true, true], 'after the press'); }
  }
});
await test('a write refused for lack of a session shows the lock card, as a refused read does', async () => {
  for (const [src, want] of [[SOURCE, true], [WITHOUT.refusedWriteLocksThePage(), false]]) {
    const s = new Server(); const b = await signedInTab(s, src); s.lockFromElsewhere();
    let err = null; try { await b.page.operatorPost('/api/operator/send', { to: 'agy', body: 'example' }); } catch (e) { err = e.status; }
    eq([err, s.sent, b.page.AUTH.locked === true], [401, 0, want], 'the write, and whether the page is locked');
    if (want) eq([b.ui.card && b.ui.card.t, b.count('POST /api/operator/session')], [OTHER_TEXT, 1], 'the card says why, and nothing was sent by itself');
  }
});
await test('a signed-out browser is not shown the cached snapshot just because it holds the token', async () => {
  yes(PAGE.includes("const mayShowCache = AUTH.session || (AUTH.legacy === true && !!getOperatorToken()) ||"), 'the cache rule in bootstrap');
  yes(!/mayShowCache = AUTH\.session \|\| !!getOperatorToken\(\)/.test(PAGE), 'the old rule is gone');
});

// --- review #472 ---
await test('a refused token removes only that exact token from storage', async () => {
  for (const [src, removes] of [[SOURCE, false], [WITHOUT.onlyTheRefusedTokenIsRemoved(), true]]) {
    // a mistyped token: the saved one was never sent, so it stays
    const r = await otherDevice(src); const b = r.b; b.ui.input.value = 'mistyped-token'; await b.page.saveOperatorToken();
    eq([b.page.tokenState(), b.signedIn()], [removes ? 'none' : 'saved', false], 'the saved token after a mistyped one was refused');
    if (!removes) { yes(b.said(/That token was rejected/), 'the page says the typed token was rejected'); eq(b.ui.input.value, '', 'the refused text is cleared from the field'); await b.page.signInPress(); yes(b.signedIn(), 'and the saved token still signs in'); }
    // an old answer: the refusal of an older saved token arrives after a newer one was saved
    const s = new Server(), br = new Browser(s); br.store.set('peerswarm_op_token', 'older-token'); br.store.set('peerswarm_auth_epoch', '0'); const t = br.tab(src);
    const h = t.hold('answer', 'POST', '/api/operator/session'); const p = t.page.ensureSession(); await h.seen; br.store.set('peerswarm_op_token', TOKEN); h.release(); await p;
    eq(t.page.tokenState(), removes ? 'none' : 'saved', 'the newer saved token after the older one was refused');
  }
  // the typed token is the saved one, and the server refuses it: that one goes
  const s = new Server(); const t = await signedInTab(s); s.lockFromElsewhere(); s.token = 'the-token-was-changed'; await t.page.api('/api/snapshot'); t.ui.input.value = TOKEN; await t.page.saveOperatorToken();
  eq(t.page.tokenState(), 'none', 'a typed token that matches the saved one and is refused');
});
async function registerOvertaken(source, step) { // adding a passkey: the lock is handled before the named step reaches the server
  const s = new Server(); const t = await signedInTab(s, source); t.page.setSnap({ project: 'example' });
  const h = t.hold('request', 'POST', '/api/auth/passkey/register/' + step); const p = t.page.passkeyRegister(); await h.seen; s.lockFromElsewhere(); h.release(); await p; await settle();
  return { passkeys: s.passkeys, signedIn: t.signedIn(), dataDropped: t.ui.purged > 0 && t.reloads > 0, streamStopped: (t.ui.streamStopped || 0) > 0, pageThinksSignedIn: t.page.AUTH.session, signIns: t.count('POST /api/operator/session'), t };
}
await test('a passkey registration refused because the browser is signed out locks the page and drops its data (both steps)', async () => {
  for (const step of ['options', 'verify']) {
    const r = await registerOvertaken(SOURCE, step);
    eq([r.passkeys, r.signedIn, r.dataDropped, r.streamStopped, r.pageThinksSignedIn, r.signIns], [0, false, true, true, false, 1], 'after the refused ' + step + ' step');
    yes(r.t.said(/This device is signed out, so no passkey was added\./), 'the page says so');
    await r.t.page.api('/api/snapshot'); eq(r.t.count('POST /api/operator/session'), 1, 'and it does not sign in again by itself');
    const m = await registerOvertaken(WITHOUT.refusedRegistrationLocksThePage(), step); eq([m.signedIn, m.dataDropped], [false, false], 'without it the signed-out page keeps its data (' + step + ')');
  }
});
await test('a registration refused only because the number changed, with the browser still signed in, hides nothing and claims no lock', async () => {
  for (const [src, wantDropped] of [[SOURCE, false], [WITHOUT.registrationRefusalChecksTheStatus(), true]]) {
    const s = new Server(); const x = await signedInTab(s, src); x.page.setSnap({ project: 'example' }); x.page.PK.reg = null;
    s.lockFromElsewhere(); const y = x.b.tab(src); await y.page.loadAuthStatus(); await y.typeTokenAndPress(); yes(x.signedIn(), 'the browser signed in again in another tab; tab X still has the old number');
    eq(x.page.AUTH.epoch, 0, 'tab X has not read the new number'); await x.page.passkeyRegister(); await settle();
    eq([x.ui.purged > 0 || x.reloads > 0, s.passkeys], [wantDropped, 0], 'data dropped, passkeys added');
    if (!wantDropped) { yes(x.said(/No passkey was added\. Press Add a passkey again\./) && !x.said(/locked|signed out/i), 'it asks for another press and says nothing of a lock: ' + x.ui.said.slice(-1)); eq([x.page.AUTH.epoch, x.page.AUTH.session], [1, true], 'it has the new number and is still signed in'); x.page.PK.reg = null; await x.page.passkeyRegister(); eq(s.passkeys, 1, 'the next press adds the passkey'); }
  }
});
await test('a registration refused about the number when the status cannot be read keeps private data hidden', async () => {
  const s = new Server(); const x = await signedInTab(s); x.page.setSnap({ project: 'example' }); x.page.PK.reg = null; s.lockFromElsewhere();
  const y = x.b.tab(); await y.page.loadAuthStatus(); await y.typeTokenAndPress(); x.lose('request', 'GET', '/api/operator/session', 3); await x.page.passkeyRegister(); await settle();
  eq([x.ui.purged > 0, x.reloads, s.passkeys, x.count('POST /api/operator/session')], [true, 1, 0, 1], 'the page cannot tell, so it shows nothing; it signs nothing in');
});
await test('a registration on a server that cannot read its number adds nothing, hides nothing while signed in, and says why', async () => {
  const s = new Server(); const x = await signedInTab(s); x.page.setSnap({ project: 'example' }); x.page.PK.reg = null; s.readable = false; await x.page.passkeyRegister(); await settle();
  eq([s.passkeys, x.ui.purged, x.reloads, x.signedIn()], [0, 0, 0, true], 'still signed in, nothing dropped'); yes(x.said(/No passkey was added\. The server cannot read its sign-in state/), 'says why: ' + x.ui.said.slice(-1));
});

// --- signed out by someone, as against a session that merely ended ---
async function revokedDevice(source) { // this device's session is revoked without a lock (as when its passkey is removed on another device), so the number is unchanged
  const s = new Server(); const t = await signedInTab(s, source); s.sessions.set(t.b.cookie, false);
  await t.page.api('/api/snapshot'); await settle(); const now = t.signedIn();
  const other = t.b.tab(source); await other.page.ensureSession(); await other.page.api('/api/snapshot'); await settle(); const otherTab = other.signedIn();
  const after = await reopened(t, source); await after.page.api('/api/snapshot'); await settle();
  return { now, otherTab, afterReload: after.signedIn(), signIns: s.log.filter((x) => x.startsWith('POST /api/operator/session')).length, t: after, s };
}
await test('a device whose session was revoked does not sign itself back in: not at once, not in another tab, not after a reload', async () => {
  const r = await revokedDevice(SOURCE); eq([r.now, r.otherTab, r.afterReload, r.signIns], [false, false, false, 1], 'signed in again by itself');
  eq(r.t.page.card().t, "You've been signed out.", 'the card says so, and claims no lock'); eq([await r.t.page.signInPress(), r.t.signedIn()], ['signed-in', true], 'a press signs in');
});
await test('without it the revoked device signs itself back in at its next read', async () => { const r = await revokedDevice(WITHOUT.revokedBrowserWaitsForAPress()); eq([r.now, r.signIns > 1], [true, true], 'signed in again by itself'); });
await test('a session that merely ended (its cookie expired or was cleared) still signs in again by itself, as before', async () => {
  const s = new Server(); const t = await signedInTab(s); t.b.cookie = null; await t.page.api('/api/snapshot'); await settle();
  eq([t.signedIn(), t.count('POST /api/operator/session')], [true, 2], 'signed in again without a press');
});
await test('when the status cannot be read just now, the page sends no sign-in on old news', async () => {
  const s = new Server(); const t = await signedInTab(s); s.sessions.set(t.b.cookie, false); t.lose('request', 'GET', '/api/operator/session', 2);
  await t.page.api('/api/snapshot'); await settle(); eq([t.signedIn(), t.count('POST /api/operator/session')], [false, 1], 'nothing sent');
});
async function ownPasskeyRemoved(source) { // a device signed in with a passkey that also holds a pasted token removes its own passkey: that signs it out
  const s = new Server(); const t = await signedInTab(s, source); t.page.PK.reg = null; await t.page.passkeyRegister(); if (s.passkeys !== 1) throw new Error('setup: no passkey');
  t.b.store.set('peerswarm_op_token', TOKEN); await t.page.passkeyRemove('pk_example'); await t.page.passkeyRemove('pk_example'); await settle();   // the second press confirms
  await t.page.api('/api/snapshot'); await settle(); const now = t.signedIn(); const after = await reopened(t, source); await settle();
  return { passkeys: s.passkeys, now, afterReload: after.signedIn() };
}
await test('a device that signs itself out by removing its own passkey does not sign itself back in with a saved token', async () => {
  eq(await ownPasskeyRemoved(SOURCE), { passkeys: 0, now: false, afterReload: false }, 'after removing its own passkey');
  const m = await ownPasskeyRemoved(WITHOUT.ownSignOutForgetsTheNumber()); eq(m.now || m.afterReload, true, 'without it the device signs itself back in');
});

await test('a device that removes its own passkey drops its data and reloads, with or without a saved token, and does not sign in by itself', async () => {
  for (const [saved, older, reloads] of [[true, false, 1], [false, false, 1], [true, true, 0], [false, true, 1]]) { // on an older server the saved token itself is the sign-in
    const s = new Server(), t = await signedInTab(s); t.page.PK.reg = null; await t.page.passkeyRegister(); t.page.setSnap({});
    if (saved) t.b.store.set('peerswarm_op_token', TOKEN); else t.b.store.delete('peerswarm_op_token');
    t.page.AUTH.legacy = older; const before = t.count('POST /api/operator/session');
    await t.page.passkeyRemove('pk_example'); await t.page.passkeyRemove('pk_example'); await settle();
    eq([s.passkeys, t.reloads, t.ui.purged], [0, reloads, reloads], `saved token ${saved}, older server ${older}`);
    eq([t.count('POST /api/operator/session') - before, t.b.store.has('peerswarm_auth_epoch')], [0, false], 'no sign-in by itself');
  }
});

// --- the saved token after sign-out ---
async function sendAfterLock(source) { const s = new Server(); const b = await signedInTab(s, source); s.lockFromElsewhere(); await b.page.api('/api/snapshot'); await settle(); let st = 200; try { await b.page.operatorPost('/api/operator/send', { to: 'agy', body: 'example' }, { quiet: true }); } catch (e) { st = e.message; } return { st, saved: s.sent, signIns: b.count('POST /api/operator/session'), token: b.page.tokenState() }; }
await test('after the lock a browser that still holds the token sends nothing until Sign in is pressed', async () => { eq(await sendAfterLock(SOURCE), { st: 'missing token', saved: 0, signIns: 1, token: 'saved' }, 'send'); });
await test('without it (the token on every request) the signed-out browser still sends', async () => { const r = await sendAfterLock(WITHOUT.tokenOnlyForSignInAndLock()); eq([r.st, r.saved], [200, 1], 'send'); });
await test('the saved token goes only with a pressed sign-in and with Lock', async () => {
  const s = new Server(); const t = await signedInTab(s); await t.page.api('/api/snapshot'); await t.page.operatorPost('/api/operator/send', {}, { quiet: true }); await t.page.loadAuthStatus(); await t.page.prefetchRegister(); await t.page.lockAll();
  eq(t.requests.filter((r) => r.includes('+token')), ['POST /api/operator/session number=0 +token', 'POST /api/operator/logout +token'], 'requests that carried the token');
});

// --- passkeys (FAKE ones) ---
async function passkeyDevice(server, source = SOURCE) { const t = await signedInTab(server, source); t.b.store.delete('peerswarm_op_token'); await t.page.passkeyRegister(); if (server.passkeys < 1) throw new Error('setup: no passkey'); server.sessions.set(t.b.cookie, false); t.b.cookie = null; const n = t.b.tab(source); await n.page.loadAuthStatus(); n.page.AUTH.locked = true; return n; }
await test('a passkey sign-in carries the number of the press and saves it', async () => {
  const s = new Server(); const t = await passkeyDevice(s); await t.page.passkeyLogin();
  eq([t.signedIn(), t.page.savedEpoch(), t.requests.filter((r) => r.includes('passkey'))], [true, 0, ['POST /api/auth/passkey/login/options number=0', 'POST /api/auth/passkey/login/verify']], 'passkey sign-in');
});
async function passkeyFinishHeld(source) { const s = new Server(); const t = await passkeyDevice(s, source); const h = t.hold('request', 'POST', '/api/auth/passkey/login/verify'); const p = t.page.passkeyLogin(); await h.seen; s.lockFromElsewhere(); h.release(); await p; await settle(); return { signedIn: t.signedIn(), finishes: t.count('POST /api/auth/passkey/login/verify'), t, s }; }
await test('a passkey sign-in whose finish is handled after the lock is refused and not retried; a new press works', async () => {
  const r = await passkeyFinishHeld(SOURCE); eq([r.signedIn, r.finishes], [false, 1], 'the press'); yes(r.t.said(/The sign-in state changed since this page last read it\. Press the passkey button again\./), 'the page says so');
  r.t.page.PK.login = null; await r.t.page.passkeyLogin(); eq([r.t.signedIn(), r.t.page.savedEpoch()], [true, 1], 'a new press');
});
async function passkeyStartHeld(source, holdWhat) { const s = new Server(); const t = await passkeyDevice(s, source); const h = holdWhat === 'status' ? t.hold('request', 'GET', '/api/operator/session') : t.hold('request', 'POST', '/api/auth/passkey/login/options'); const p = t.page.passkeyLogin(); await h.seen; s.lockFromElsewhere(); h.release(); await p; await settle(); return { signedIn: t.signedIn(), firstStart: t.requests.filter((r) => r.includes('login/options'))[0], finishes: t.count('POST /api/auth/passkey/login/verify') }; }
await test('a passkey press whose start is handled after the lock is refused', async () => { eq(await passkeyStartHeld(SOURCE), { signedIn: false, firstStart: 'POST /api/auth/passkey/login/options number=0', finishes: 0 }, 'the press'); });
await test('without rule 1 for passkeys the old press signs in after the lock', async () => { eq((await passkeyStartHeld(WITHOUT.passkeyPressUsesItsNumber(), 'status')).signedIn, true, 'the press'); });
await test('a challenge fetched ahead is used only by a press with the same number', async () => {
  for (const [src, want] of [[SOURCE, true], [WITHOUT.earlyChallengeNeedsThisNumber(), false]]) {   // with the old challenge the press is refused: the user would have to press twice
    const s = new Server(); const t = await passkeyDevice(s, src); await t.page.prefetchLogin(); s.lockFromElsewhere(); await t.page.loadAuthStatus();   // the page now has number 1 and a challenge that carries 0
    const n0 = t.requests.length; await t.page.passkeyLogin(); eq([t.requests[n0], t.signedIn()], [want ? 'POST /api/auth/passkey/login/options number=1' : 'POST /api/auth/passkey/login/verify', want], 'press after the lock');
  }
});
await test('adding a passkey that the lock overtook adds nothing, and the page says so', async () => {
  const s = new Server(); const t = await signedInTab(s); const h = t.hold('request', 'POST', '/api/auth/passkey/register/verify'); const p = t.page.passkeyRegister(); await h.seen; s.lockFromElsewhere(); h.release(); await p;
  eq([s.passkeys, t.signedIn(), t.page.tokenState()], [0, false, 'saved'], 'after the lock'); yes(t.said(/no passkey was added/i), 'the page says so: ' + t.ui.said.slice(-1));
});

// --- servers of other versions ---
await test('a server that cannot read its number: nobody is signed in, nothing is retried, and the page says why', async () => {
  const s = new Server(); s.readable = false; const b = new Browser(s); b.store.set('peerswarm_op_token', TOKEN); b.store.set('peerswarm_auth_epoch', '0'); const t = b.tab(); await t.page.ensureSession();
  eq([t.signedIn(), t.count('POST /api/operator/session')], [false, 0], 'by itself'); await t.page.signInPress(); eq(t.count('POST /api/operator/session'), 0, 'a press sends nothing either');
  yes(t.said(/The server cannot read its sign-in state, so nobody can sign in until that is repaired on the host\./), 'the page says so');
});
await test('a server from before the number (a rollback): the page asks for a reload and does not claim a lock', async () => {
  const s = new Server(); s.hasNumber = false; const b = new Browser(s); b.store.set('peerswarm_op_token', TOKEN); const t = b.tab(); await t.page.ensureSession(); await t.page.signInPress();
  yes(t.said(/This page is newer than the server it is talking to\. Reload the page, then sign in again\./), 'reload asked: ' + t.ui.said.slice(-1)); eq(t.count('POST /api/operator/session'), 0, 'nothing sent');
});
await test('a server from before sessions keeps working with the token on every request, as before', async () => {
  const s = new Server(); s.legacy = true; const b = new Browser(s), t = b.tab(); await t.page.loadAuthStatus(); await t.typeTokenAndPress();
  eq([t.page.AUTH.legacy, t.page.isUnlocked(), t.page.tokenState()], [true, true, 'saved'], 'legacy'); await t.page.operatorPost('/api/operator/send', {}, { quiet: true }); eq(s.sent, 1, 'writes carry the token');
});

// --- phone alerts: on only if the server has this browser's registration, and never turned on without a press ---
const SUBSCRIBES = 'POST /api/push/subscribe';
const shown = (t) => [t.page.PUSH.shown, t.ui.el('pushStatePill').textContent, t.ui.el('btnPushToggle').textContent, t.ui.el('btnPushTest').hidden];
const ON = ['on', 'On', 'Turn push off', false], OFF = ['off', 'Off', 'Enable push', true], UNKNOWN = ['unknown', 'Unknown', 'Check again', true];
async function alertsOn(s) { const t = await signedInTab(s); t.page.setSnap({ vapid_public_key: 'AAAA' }); await t.page.refreshPushButton(); eq(shown(t), OFF, 'before'); await t.page.togglePushNotifications(); eq(shown(t), ON, 'after one press'); return t; }
async function signInAgain(t) { const n = await reopened(t); n.page.setSnap({ vapid_public_key: 'AAAA' }); await n.typeTokenAndPress(); if (!n.signedIn()) throw new Error('setup: not signed in again'); return n; }
await test('after a lock, this device and another one show alerts as off although each browser kept its subscription; one press turns them on again', async () => {
  const s = new Server(), a = await alertsOn(s), b = await alertsOn(s); eq(s.alerts.size, 2, 'both are registered');
  await a.page.lockAll(); eq(s.alerts.size, 0, 'the lock deleted both');
  for (const old of [a, b]) {
    const kept = old.b.sub; yes(kept, 'the browser kept its subscription');
    const before = await reopened(old); await before.page.refreshPushButton(); eq(shown(before), UNKNOWN, 'signed out: not known'); eq(before.count('POST /api/push/'), 0, 'and not asked'); yes(/^Sign in to see/.test(before.ui.el('pushHelp').textContent), 'says why');
    const t = await signInAgain(old); await t.page.refreshPushButton(); eq(shown(t), OFF, 'signed in again: off');
    await settle(20); await t.page.refreshPushButton(); eq([t.count(SUBSCRIBES), shown(t)], [0, OFF], 'never turned on by itself');
    await t.page.togglePushNotifications(); eq([t.count(SUBSCRIBES), shown(t), t.b.sub === kept, t.b.made], [1, ON, true, 1], 'one press, with the subscription the browser already had');
    yes(s.alerts.has(kept.endpoint), 'registered again');
  }
  eq(s.alerts.size, 2, 'each device turned on its own only');
});
await test('when the server cannot say, alerts are shown as unknown, and a press only checks again', async () => {
  const s = new Server(), t = await alertsOn(s); s.statusFails = true; await t.page.refreshPushButton(); eq(shown(t), UNKNOWN, 'a failed check'); yes(/^Could not check/.test(t.ui.el('pushHelp').textContent), 'says so');
  const sub = t.b.sub; await t.page.togglePushNotifications(); eq([t.count(SUBSCRIBES), t.count('POST /api/push/unsubscribe'), t.b.sub === sub, shown(t)], [1, 0, true, UNKNOWN], 'nothing was changed');
  s.statusFails = false; await t.page.togglePushNotifications(); eq([t.count(SUBSCRIBES), t.count('POST /api/push/unsubscribe'), shown(t)], [1, 0, ON], 'a press on "Check again" changes nothing either');
  t.lose('answer', 'POST', '/api/push/status'); await t.page.refreshPushButton(); eq(shown(t), UNKNOWN, 'a lost answer');
});
await test('a press does only what the button said, and an older answer does not replace a newer one', async () => {
  const s = new Server(), t = await alertsOn(s);
  s.alerts.clear(); await t.page.togglePushNotifications(); eq([t.count(SUBSCRIBES), t.b.sub, shown(t)], [1, null, OFF], '"Turn push off" never turns it on');
  await t.page.togglePushNotifications(); eq(shown(t), ON, 'on again');
  const h = t.hold('answer', 'POST', '/api/push/status'); const older = t.page.refreshPushButton(); await h.seen; s.alerts.clear(); await t.page.refreshPushButton(); eq(shown(t), OFF, 'the newer answer'); h.release(); await older; eq(shown(t), OFF, 'the older "on" came last and is not shown');
  const first = t.page.togglePushNotifications(), second = t.page.togglePushNotifications(); await Promise.all([first, second]); eq(t.count(SUBSCRIBES), 3, 'two quick presses send one request');
});
await test('a refused subscribe is sent once, says that alerts are not on, and leaves them shown as off', async () => {
  for (const [status, code] of [[409, 'subscribe_refused'], [503, 'signin_unavailable']]) {
    const s = new Server(), t = await signedInTab(s); t.page.setSnap({ vapid_public_key: 'AAAA' }); await t.page.refreshPushButton();
    s.refuseSubscribe = { status, json: { code, error: 'Phone alerts were not turned on. Example reason.' } };
    await t.page.togglePushNotifications(); await settle(20);
    eq([t.count(SUBSCRIBES), shown(t)], [1, OFF], code); yes(t.ui.said.includes('Phone alerts were not turned on. Example reason.'), 'says why: ' + t.ui.said.slice(-1));
  }
  // its cookie is gone and the page could sign in again by itself: still no second subscribe
  const s = new Server(), t = await signedInTab(s); t.page.setSnap({ vapid_public_key: 'AAAA' }); await t.page.refreshPushButton(); const h = t.hold('request', 'POST', '/api/push/subscribe');
  const press = t.page.togglePushNotifications(); await h.seen; t.b.cookie = null; h.release(); await press; await settle(20);
  eq([t.count(SUBSCRIBES), s.alerts.size], [1, 0], 'a 401 is not sent again');
});
await test('a denied permission or a signed-out page turns nothing on', async () => {
  const s = new Server(), t = await signedInTab(s); t.page.setSnap({ vapid_public_key: 'AAAA' }); await t.page.refreshPushButton(); t.permission = 'denied';
  await t.page.togglePushNotifications(); eq([t.count(SUBSCRIBES), t.b.sub, shown(t)], [0, null, OFF], 'denied');
  const b = new Browser(s).tab(); await b.page.loadAuthStatus(); await b.page.refreshPushButton(); eq(shown(b), OFF, 'no subscription in this browser: off without asking');
  await b.page.togglePushNotifications(); eq([b.requests.filter((r) => r.includes('/api/push/')).length, b.asked || 0], [0, 0], 'signed out: nothing sent, no permission asked'); yes(b.said(/^Unlock this device first/), 'says so');
});

await test('confirmed Lock clears unsent drafts; ordinary expiry keeps them', async () => {
  const s = new Server(), t = await signedInTab(s);
  const seed = (tab) => {
    tab.page.DRAFTS['chat:all'] = 'unsent draft';
    tab.b.store.set('ps_drafts', JSON.stringify(tab.page.DRAFTS));
  };
  const drafts = (tab) => [tab.page.DRAFTS['chat:all'] || null, tab.b.store.get('ps_drafts') || null];
  seed(t);
  t.page.applySessionInfo({ session: { active: false, revoked: false } });
  eq(drafts(t), ['unsent draft', '{"chat:all":"unsent draft"}'], 'ordinary expiry retains its draft');
  t.page.applySessionInfo({ session: { active: false, revoked: true } });
  eq(drafts(t), [null, null], 'confirmed remote sign-out clears its draft');
  const u = await signedInTab(new Server());
  seed(u);
  const other = u.b.tab();
  eq(drafts(other), ['unsent draft', '{"chat:all":"unsent draft"}'], 'another tab has the draft');
  await u.page.lockAll();
  eq(drafts(u), [null, null], 'confirmed explicit Lock clears its draft');
  eq(drafts(other), [null, null], 'confirmed cross-tab Lock clears its in-memory draft');
});

await test('auth lifecycle generation identifies the current page state', async () => {
  const t = await signedInTab(new Server());
  const g = t.page.AUTH.gen;
  yes(t.page.authResultCurrent(g), 'the current generation is valid');
  eq(t.page.authResultCurrent(g - 1), false, 'an older generation is not current');
  await t.page.lockAll();
  eq(t.page.authResultCurrent(g), false, 'a completed lock ends the prior generation');
});

await test('draft loading accepts only an object and tolerates unavailable storage', async () => {
  for (const value of ['null', '42', '[]', 'not-json']) {
    const b = new Browser(new Server()); b.store.set('ps_drafts', value);
    eq(b.tab().page.DRAFTS, {}, 'invalid stored drafts recover to an empty object');
  }
  const b = new Browser(new Server()); b.block = 'all';
  eq(b.tab().page.DRAFTS, {}, 'unavailable storage recovers to an empty object');
});

await test('a confirmed newer sign-out number disposes drafts, even without a current cookie', async () => {
  const t = await signedInTab(new Server());
  t.page.DRAFTS['chat:all'] = 'unsent draft';
  t.b.store.set('ps_drafts', JSON.stringify(t.page.DRAFTS));
  const n = t.page.savedEpoch();
  t.page.applySessionInfo({ auth_epoch: n + 1, session: { active: false, revoked: false } });
  eq(t.page.DRAFTS, {}, 'confirmed sign-out clears in-memory drafts');
  eq(t.b.store.has('ps_drafts'), false, 'confirmed sign-out clears saved drafts');
});

await test('own passkey sign-out clears drafts and a subsequent ordinary token sign-in starts empty', async () => {
  const s = new Server(), t = await signedInTab(s);
  t.page.PK.reg = null; await t.page.passkeyRegister();
  t.page.DRAFTS['ask:4'] = 'unsent reply';
  t.b.store.set('ps_drafts', JSON.stringify(t.page.DRAFTS));
  await t.page.passkeyRemove('pk_example');
  await t.page.passkeyRemove('pk_example'); await settle();
  eq([s.passkeys, t.page.DRAFTS, t.b.store.has('ps_drafts')], [0, {}, false], 'confirmed own sign-out');
  const next = await reopened(t); await next.typeTokenAndPress();
  yes(next.signedIn(), 'the normal next token sign-in works');
  eq(next.page.DRAFTS, {}, 'no draft from the previous sign-in');
});

await test('the ordinary token sign-in completes when a background read is refused while signed out', async () => {
  const t = new Browser(new Server()).tab(); await t.page.loadAuthStatus();
  const g = t.page.AUTH.gen;
  const h = t.hold('answer', 'POST', '/api/operator/session');
  const signIn = t.typeTokenAndPress(); await h.seen;
  try {
    const background = await t.page.api('/api/snapshot');
    eq(background.status, 401, 'the background read has no session yet');
    yes(t.page.authResultCurrent(g), 'the signed-out state still owns the pending sign-in');
  } finally { h.release(); }
  await signIn;
  eq([t.signedIn(), t.page.isUnlocked(), t.page.savedEpoch(), t.ui.unlocked], [true, true, 0, 1], 'ordinary token sign-in completes');
});

await test('the ordinary passkey sign-in completes when a background read is refused while signed out', async () => {
  const s = new Server(), t = await passkeyDevice(s, SOURCE);
  const g = t.page.AUTH.gen;
  const h = t.hold('answer', 'POST', '/api/auth/passkey/login/verify');
  const signIn = t.page.passkeyLogin(); await h.seen;
  try {
    const background = await t.page.api('/api/snapshot');
    eq(background.status, 401, 'the background read has no session yet');
    yes(t.page.authResultCurrent(g), 'the signed-out state still owns the pending sign-in');
  } finally { h.release(); }
  await signIn;
  eq([t.signedIn(), t.page.isUnlocked(), t.page.savedEpoch(), t.ui.unlocked], [true, true, 0, 1], 'ordinary passkey sign-in completes');
});

// Ordinary successful completion: the cookie is delivered with response headers while
// the response body is still being read, and a background status read observes it.
await test('a successful token sign-in completes when a background status sees its active session', async () => {
  const t = new Browser(new Server()).tab(); await t.page.loadAuthStatus();
  const g = t.page.AUTH.gen;
  const h = t.hold('body', 'POST', '/api/operator/session');
  const signIn = t.typeTokenAndPress(); await h.seen;
  try {
    yes(t.signedIn(), 'normal response delivered the cookie');
    await t.page.loadAuthStatus();
    yes(t.page.authResultCurrent(g), 'the explicit completion still owns its transition');
  } finally { h.release(); }
  await signIn;
  eq([t.page.isUnlocked(), t.page.savedEpoch(), t.page.AUTH.gen, t.ui.unlocked, t.page.AUTH.needPress],
    [true, 0, g + 1, 1, false], 'one completed transition and UI refresh');
  eq(t.page.tokenState(), 'saved', 'typed token recorded on successful completion');
  eq(t.page.AUTH.pendingSignIn, null, 'completion owner cleared');
});

await test('a successful passkey sign-in completes when a background status sees its active session', async () => {
  const t = await passkeyDevice(new Server(), SOURCE);
  const g = t.page.AUTH.gen;
  const h = t.hold('body', 'POST', '/api/auth/passkey/login/verify');
  const signIn = t.page.passkeyLogin(); await h.seen;
  try {
    yes(t.signedIn(), 'normal response delivered the cookie');
    await t.page.loadAuthStatus();
    yes(t.page.authResultCurrent(g), 'the explicit completion still owns its transition');
  } finally { h.release(); }
  await signIn;
  eq([t.page.isUnlocked(), t.page.savedEpoch(), t.page.AUTH.gen, t.ui.unlocked, t.page.AUTH.needPress],
    [true, 0, g + 1, 1, false], 'one completed transition and UI refresh');
  eq(t.page.AUTH.pendingSignIn, null, 'completion owner cleared');
});

await test('only an actual client session invalidation ends its current auth generation', async () => {
  const t = new Browser(new Server()).tab();
  const initial = t.page.AUTH.gen;
  t.page.authRequired(false);
  eq(t.page.AUTH.gen, initial, 'a passive signed-out refusal is not a lifecycle boundary');
  await t.page.loadAuthStatus(); await t.typeTokenAndPress();
  const signedIn = t.page.AUTH.gen;
  yes(t.page.isUnlocked(), 'normal signed-in client state');
  t.page.authRequired(false);
  eq([t.page.AUTH.gen, t.page.isUnlocked(), t.page.authResultCurrent(signedIn)], [signedIn + 1, false, false], 'actual invalidation ends this session generation');
});

await test('the latest ordinary auth-status metadata read stays current when an earlier read finishes later', async () => {
  const s = new Server(), t = new Browser(s).tab();
  const h = t.hold('answer', 'GET', '/api/operator/session');
  const oldRead = t.page.loadAuthStatus(); await h.seen;
  try {
    // The availability shown in Settings changed while the page was open.
    s.passkeys = 1;
    await t.page.loadAuthStatus();
    eq(t.page.AUTH.passkeys.any, true, 'the fresh metadata is shown');
  } finally { h.release(); }
  await oldRead;
  eq(t.page.AUTH.passkeys.any, true, 'the current Settings metadata remains shown');
});

await test('an ordinary status read may observe the end of a session before its client cleanup', async () => {
  const t = await signedInTab(new Server()), g = t.page.AUTH.gen;
  t.page.applySessionInfo({ session: { active: false, revoked: false } });
  eq([t.page.AUTH.session, t.page.AUTH.everSession], [false, true], 'the former session is still remembered for cleanup');
  t.page.authRequired(false);
  eq([t.page.AUTH.gen, t.page.AUTH.everSession, t.page.authResultCurrent(g)], [g + 1, false, false], 'cleanup consumes the former session generation');
  t.page.authRequired(false);
  eq(t.page.AUTH.gen, g + 1, 'subsequent signed-out service checks have no new boundary');
});

await test('normal asynchronous work can recognize that its client generation has finished', async () => {
  const t = new Browser(new Server()).tab(); await t.page.loadAuthStatus();
  const g = t.page.AUTH.gen;
  let complete;
  const finished = new Promise(resolve => { complete = () => resolve(t.page.authResultCurrent(g)); });
  await t.typeTokenAndPress();
  complete();
  eq([await finished, t.page.authResultCurrent(t.page.AUTH.gen), t.page.isUnlocked()], [false, true, true], 'only the current lifecycle identity remains current');
});

await test('offline network failure shows Offline instead of Signed out and recovers on reconnect', async () => {
  const s = new Server();
  const prev = await signedInTab(s);
  const t = prev.b.tab();
  t.lose('request', 'GET', '/api/operator/session');
  await t.page.loadAuthStatus();
  t.page.updateAuthBar();
  eq([t.page.AUTH.unreachable, t.page.isUnlocked()], [true, false], 'network failure marks unreachable without claiming a session');
  eq([t.ui.el('authStatusLabel').textContent, t.ui.el('btnLock').hidden], ['Offline', true], 'shows Offline and hides Lock pill while unreachable');
  eq(t.page.signedOutWhy().h, 'Offline', 'does not claim the user was signed out while unreachable');
  // Network returns (e.g. Tailscale turned back on): recheck recovers the active cookie session.
  t.page.recheckAuthAfterReconnect();
  await settle();
  eq([t.page.AUTH.unreachable, t.page.isUnlocked(), t.ui.el('authStatusLabel').textContent], [false, true, 'Unlocked'], 'recovers active session cleanly on reconnect');
  // A genuine 401 from a reachable server still clears unreachable and locks the UI.
  t.page.AUTH.unreachable = true;
  t.page.authRequired(false);
  t.page.updateAuthBar();
  eq([t.page.AUTH.unreachable, t.ui.el('authStatusLabel').textContent], [false, 'Locked'], 'reachable 401 clears unreachable and shows Locked');
});

console.log(results.join('\n'));
console.log(failures ? `\n${failures} of ${ran} FAILED` : `\nall ${ran} passed`);
process.exit(failures ? 1 : 0);
