// Item #244 (TJ #8772): a pressed notification lands on what it is about, and a chat thread opens where the reader
// left off. The page's own code and the service worker's own code are run here; only the browser around them is faked.
//   node tests/dashboard_pwa_nav.mjs
import assert from 'node:assert/strict';
import { readFileSync } from 'node:fs';
import vm from 'node:vm';

const read = (name) => readFileSync(new URL(`../src/${name}`, import.meta.url), 'utf8');
const page = read('dashboard.html');
const cut = (start, end) => {
  const a = page.indexOf(start), b = page.indexOf(end, a + start.length);
  assert.ok(a >= 0 && b > a, `page part not found: ${start}`);
  return page.slice(a, b);
};
const tick = () => new Promise((r) => setImmediate(r));

// ---- 1. The service worker: the link goes to an open window, or opens one; never a second window ----
async function press(url, tabs, focusFails = false) {
  const handlers = {}, opened = [], sent = [];
  let waiting, focused = 0;
  const tab = { focus: async () => { focused++; if (focusFails) throw new Error('not allowed'); return tab; }, postMessage: (m) => sent.push(m) };
  const self = {
    location: { origin: 'https://ps.example' },
    addEventListener: (type, fn) => { handlers[type] = fn; },
    clients: { matchAll: async () => Array.from({ length: tabs }, () => tab), openWindow: async (u) => { opened.push(u); } },
  };
  vm.runInNewContext(read('sw.js'), { self, URL, caches: {}, fetch() { throw new Error('no network'); }, setTimeout, Promise, Headers, Response });
  handlers.notificationclick({ notification: { close() {}, data: { url, ask_id: null } }, waitUntil: (p) => { waiting = p; } });
  await waiting;
  return { opened, sent, focused };
}
const LINKS = ['/#chat/claude/4711', '/#ask/12', '/#item/244', '/#job/3864', '/#budget/claude', '/#settings/passkeys', '/?inbox=1#terminal/claude', '/?inbox=1#alert/claude'];
for (const link of LINKS) {
  let r = await press(link, 0);
  assert.deepEqual([r.opened, r.sent.length], [[link], 0], `no window open: one is opened at ${link}`);
  r = await press(link, 2);
  assert.deepEqual([r.opened.length, r.sent.length, r.focused, r.sent[0].url], [0, 1, 1, link], `a window is open: it is told ${link} and brought forward, and no second one opens`);
}
{
  const r = await press('/#chat/claude/4711', 1, true);
  assert.deepEqual(r.opened, ['/#chat/claude/4711'], 'a window that cannot be brought forward: the link is opened instead');
  for (const bad of ['https://evil.example/#chat/claude/1', '//evil.example/#ask/1', '/\\evil.example/', 'https://evil.example/?inbox=1#alert/claude', '//evil.example/?inbox=1#alert/claude']) {
    assert.deepEqual((await press(bad, 0)).opened, ['/?inbox=1'], `only this origin: ${bad}`);
  }
}

// ---- 2. The page: each link opens its own target ----
const routeCode = cut('function applyRoute() {', '// An alert\'s link, #terminal/<peer>.');
const listener = cut("navigator.serviceWorker.addEventListener('message', (ev) => {", '\n    });') + '\n    });';
function routePage(over = {}) {
  const calls = [];
  const log = (name) => (...a) => { calls.push([name, ...a]); };
  const c = {
    calls, location: { hash: '' }, TABS: ['now', 'work', 'budget'], UI: { tab: 'now' }, SNAP: {}, AUTH: { locked: false, gen: 1 }, signedIn: true,
    isUnlocked: () => c.signedIn,
    setTab: log('setTab'), focusBudget: log('budget'), openPeer: log('peer'), openChat: log('chat'), openChatAt: log('chatAt'), focusAsk: log('ask'),
    openSettingsAt: log('settings'), openStatusEvidence: log('status'), openTerminalLink: log('terminal'), openPromptAlert: log('alert'), openGhInbound: log('github'), openItem: log('item'), openJobLog: log('job'),
    cap: () => true, closeAllSheets: log('closeAllSheets'), refreshSnapshot: async () => { calls.push(['refresh']); },
    history: { replaceState: (_s, _t, hash) => { c.location.hash = hash; } },
    navigator: { serviceWorker: { addEventListener: (_t, fn) => { c.message = fn; } } },
    decodeURIComponent, ...over,
  };
  vm.runInNewContext(`let ROUTE_WAITS = false;\n${routeCode}\n${listener}\nthis.applyRoute = applyRoute; this.waits = () => ROUTE_WAITS; this.setWaits = (v) => { ROUTE_WAITS = v; };`, c);
  return c;
}
const went = (c) => c.calls.filter((x) => !['setTab', 'closeAllSheets', 'refresh'].includes(x[0])).map((x) => [...x]);
const TARGETS = [
  ['/#chat/claude/4711', ['chatAt', 'claude', '4711'], 'a chat message: its thread, at that message'],
  ['/#chat/claude', ['chat', 'claude'], 'a thread with no message named: the thread'],
  ['/#ask/12', ['ask', '12'], 'an ask or decision: that ask'],
  ['/#item/244', ['item', '244'], 'an item: that item'],
  ['/#job/3864', ['job', '3864'], 'a job: that job'],
  ['/#budget/claude', ['budget', 'claude'], 'usage and quota: the usage view, at that coordinator'],
  ['/#settings/passkeys', ['settings', 'passkeys'], 'a sign-in or passkey notice: the passkeys in Settings'],
  ['/?inbox=1#terminal/claude', ['terminal', 'claude'], 'an alert\'s terminal link: that coordinator\'s terminal'],
  ['/?inbox=1#alert/claude', ['alert', 'claude', undefined], 'a prompt alert\'s push (ask #111): that coordinator\'s alert page, by its name only'],
];
for (const [link, want, what] of TARGETS) {
  // a cold open: the browser loads the link, and the first snapshot applies the route
  const cold = routePage(); cold.location.hash = link.slice(link.indexOf('#')); cold.applyRoute();
  assert.deepEqual(went(cold), [want], `cold open, ${what}`);
  // an open window: the service worker's message
  const warm = routePage(); warm.message({ data: { type: 'open-inbox', url: link, ask_id: null } });
  assert.deepEqual(went(warm), [want], `open window, ${what}`);
  assert.equal(warm.calls[0][0], 'closeAllSheets', 'whatever was open is closed first');
}
{
  const c = routePage(); c.message({ data: { type: 'open-inbox', url: '/?inbox=1', ask_id: 6 } });
  assert.deepEqual(went(c), [['ask', '6']], 'an older notification with only an ask number still opens that ask');
  const other = routePage(); other.message({ data: { type: 'something-else', url: '/#item/1' } });
  assert.deepEqual(other.calls, [], 'other messages are not links');
}

{ // review #696: a link to a decision already made opens the decisions box, opens its row and scrolls to it
  const code = cut('function focusAsk(id) {', '\n}\n') + '\n}';
  const run = (id, asks) => {
    const log = [], X = new Set(), HTML_CACHE = { decisionsBox: 'old' };
    const node = (name) => ({ scrollIntoView: () => log.push(['scroll', name]) });
    const c = { SNAP: { operator_asks: asks }, X, HTML_CACHE, CSS: { escape: (v) => String(v).replace(/[^a-zA-Z0-9_-]/g, (ch) => '\\' + ch) }, String,
      setTab: (t) => log.push(['tab', t]), renderNeeds: () => log.push(['renderNeeds', [...X].sort().join(',')]),
      $: (i) => (i === 'needsCard' ? node('needsCard') : i === 'ask-6' ? node('ask-6') : null),
      document: { querySelector: (sel) => (sel === '[data-xk="ask\\:12"]' && X.has('ask:12') ? node('row 12') : null) },
      requestAnimationFrame: (fn) => fn() };
    vm.runInNewContext(`${code}\nfocusAsk(${JSON.stringify(id)});`, c);
    return { log: log.map((x) => [...x]), HTML_CACHE };
  };
  const asks = [{ id: 6, status: 'open' }, { id: 12, status: 'answered' }];
  let r = run('12', asks);
  assert.deepEqual(r.log, [['tab', 'now'], ['renderNeeds', 'ask:12,decisions'], ['scroll', 'row 12']], 'drawn open, then scrolled to its own row');
  assert.equal(r.HTML_CACHE.decisionsBox, null);
  r = run('6', asks);
  assert.deepEqual(r.log, [['tab', 'now'], ['scroll', 'ask-6']], 'an open ask: its card, as before');
  r = run('99', asks);
  assert.deepEqual(r.log, [['tab', 'now'], ['scroll', 'needsCard']], 'an ask the page does not have: the Needs-you card');
  assert.match(page, /return `<div class="xp \$\{cls\}\$\{open \? ' open' : ''\}" data-xk="\$\{esc\(key\)\}"/, 'a decision row carries its key');
  assert.ok(page.includes("const key = 'ask:' + a.id;"));
}
{ // review #696 nits: after sign-in the link is followed with other sheets closed, but a link to Settings keeps Settings; a job link waits for data
  const u = cut('async function unlocked() {', '\n}\n');
  assert.ok(u.includes("if (SNAP && ROUTE_WAITS) { ROUTE_WAITS = false; if (!location.hash.startsWith('#settings')) closeAllSheets(); applyRoute(); }"));
  assert.ok(cut('async function openJobLog(jobId) {', '\n}\n').startsWith('async function openJobLog(jobId) {\n  if (!SNAP) return;\n'));
}

// ---- 3. Pressed while signed out or locked: the link is followed after sign-in ----
{
  const unlockedCode = cut('async function unlocked() {', '\n}\n') + '\n}';
  const make = (over) => {
    const c = routePage({ FULL_TRIED: new Set(), DONE: { asked: new Set(), off: new Set() }, HTML_CACHE: {}, renderLock() {}, updateAuthBar() {}, authResultCurrent: () => true,
      refreshPanes() {}, connectSse() {}, renderAll() {}, ...over });
    vm.runInNewContext(`${unlockedCode}\nthis.unlocked = unlocked;`, c);
    return c;
  };
  for (const state of ['locked', 'signed out']) {
    const c = make(); c.AUTH.locked = state === 'locked'; c.signedIn = state !== 'signed out';
    c.message({ data: { type: 'open-inbox', url: '/#chat/claude/4711' } });
    assert.deepEqual(went(c), [], `${state}: nothing is opened yet`);
    assert.equal(c.location.hash, '#chat/claude/4711', 'the link is kept in the address');
    assert.equal(c.waits(), true);
    c.signedIn = true;
    await c.unlocked();
    assert.deepEqual(went(c), [['chatAt', 'claude', '4711']], `${state}, then signed in: lands on the message`);
    assert.equal(c.waits(), false);
    await c.unlocked();
    assert.equal(went(c).length, 1, 'only once');
  }
  // signed in the whole time: unlocking again follows no stale link
  const c = make(); c.location.hash = '#now'; await c.unlocked();
  assert.deepEqual(went(c), []);
  // a cold open while signed out: the first snapshot after sign-in applies the hash the page was opened with
  assert.match(page, /if \(firstLoad\) \{ updateAuthBar\(\); ROUTE_WAITS = false; applyRoute\(\); mapVisibilityChanged\(\); \}/);
}

// ---- 4. What the server sends: every notification's link is a path on this origin, with no token ----
{
  const rs = (name) => readFileSync(new URL(`../src/${name}`, import.meta.url), 'utf8');
  assert.ok(rs('push.rs').includes('"url": format!("/#chat/{from_peer}/{message_id}"),'), 'chat: the thread and the message');
  assert.ok(rs('push.rs').includes('"url": format!("/#ask/{ask_id}"),'), 'ask: the ask');
  assert.ok(rs('usage.rs').includes('let url = format!("/#budget/{peer_id}");'), 'usage and quota: the usage view');
  assert.ok(rs('auth.rs').includes('"/#settings/passkeys".to_string(),') && !rs('auth.rs').includes('/?settings=1'), 'sign-in notices: a link the page knows (the old /?settings=1 opened nothing)');
  assert.ok(rs('prompt_alerts.rs').includes('pub fn push_link(peer_id: &str) -> String {\n    format!("/?inbox=1#alert/{peer_id}")\n}'), 'prompt alerts: the alert page, by name only (ask #111)');
  assert.ok(rs('prompt_alerts.rs').includes('pub fn terminal_link(peer_id: &str) -> String {\n    format!("/?inbox=1#terminal/{peer_id}")\n}'), 'an alert\'s terminal link: the terminal');
  assert.ok(/push::notify_async_then\([^;]*\n\s*push_link\(peer_id\),/.test(rs('prompt_alerts.rs')), 'the push uses the alert page link');
  assert.ok(rs('mail.rs').includes('build_chat_push_payload(input.from_peer, preview, id);'), 'the message id is the one just stored');
}

// ---- 5. A thread opens where the reader left off ----
// A small thread box: every message is 100 px tall, a line or a notice 30 px, and the box shows 400 px.
const chatCode = [
  cut('function streamState(key) {', 'function keepPlace('),
  cut('function chatThread(peer) {', 'let CHAT_BODY_CACHE ='),
  cut('function renderChat(toEnd) {', '// ---------- Context:'),
  cut('function openChatAt(peer, mid) {', '\n}\n') + '\n}',
  'this.app = { openChat, openChatAt, loadChat, renderChat, markChatRead, chatPlace, chatSeenId, chatNewId, CHAT_NEW, resume: () => CHAT_RESUME, state: () => streamState(chatKey()) };',
].join('\n');
function chatPage(serverThread, { caps = ['chat', 'read_marks'] } = {}) {
  const posts = [], timers = [], toasts = [];
  let rows = [];                                           // what is drawn: [{ kind, mid, top, h }]
  const HTML_CACHE = {};
  const layout = (html) => {
    rows = []; let top = 0;
    for (const m of html.matchAll(/<div class="(bub [^"]*|ev-notice[^"]*|card|banner|empty)"([^>]*)>/g)) {
      const bub = m[1].startsWith('bub'), mid = /data-mid="(\d+)"/.exec(m[2]), isNew = /id="chatNew"/.test(m[2]);
      const h = bub ? 100 : 30;
      rows.push({ bub, them: /^bub them/.test(m[1]), mid: mid ? mid[1] : '', isNew, top, h, classList: { add() {}, remove() {} } });
      top += h;
    }
    cb.scrollHeight = Math.max(top, cb.clientHeight);
    cb.scrollTop = Math.min(cb.scrollTop, cb.scrollHeight - cb.clientHeight);
  };
  const el = (r) => ({ dataset: r.bub ? { mid: r.mid } : {}, classList: r.classList, getBoundingClientRect: () => ({ top: BOX_TOP + r.top - cb.scrollTop, bottom: BOX_TOP + r.top + r.h - cb.scrollTop }),
    scrollIntoView() { cb.scrollTop = Math.max(0, Math.min(cb.scrollHeight - cb.clientHeight, r.top + r.h / 2 - cb.clientHeight / 2)); } });
  const BOX_TOP = 60;
  const cb = {
    id: 'chatBody', dataset: {}, clientHeight: 400, scrollHeight: 400, _top: 0,
    get scrollTop() { return this._top; },
    set scrollTop(v) { this._top = Math.max(0, Math.min(this.scrollHeight - this.clientHeight, v)); },
    getBoundingClientRect() { return { top: BOX_TOP, bottom: BOX_TOP + this.clientHeight }; },
    querySelectorAll: (sel) => { assert.ok(['.bub', '.bub.them[data-mid]'].includes(sel), sel); return rows.filter(r => r.bub && (sel === '.bub' || (r.them && r.mid))).map(el); },
  };
  const c = {
    SNAP: { peers: [{ id: 'claude', role: 'master' }], master: 'claude', operator_chat: { threads: { all: { last_message_id: serverThread.messages.at(-1)?.id ?? null, unread: 0 }, claude: { last_message_id: serverThread.messages.at(-1)?.id ?? null, unread: 0 } } } },
    CHAT_PEER: null, CHAT: {}, DRAFTS: {}, HTML_CACHE, C1: {}, STREAMS: {}, SHEETS: [], hidden: false, signedIn: true, serverThread,
    window: {}, performance: { now: () => 1e6 }, console: { warn() {} }, Date, Array, String, Number, Math, Map, Set,
    document: { get hidden() { return c.hidden; }, activeElement: null, addEventListener: (type, fn) => { c.onDoc = { ...(c.onDoc || {}), [type]: fn }; },
      querySelectorAll: (sel) => (sel === '#chatInner .bub' ? rows.filter(r => r.bub).map(el) : []) },
    $: (id) => (id === 'chatBody' ? cb : id === 'chatNew' ? (rows.some(r => r.isNew) ? el(rows.find(r => r.isNew)) : null) : id === 'chatBar' ? {} : null),
    put: (id, html) => { if (HTML_CACHE[id] === html) return false; HTML_CACHE[id] = html; return true; },
    putKeep: (id, html) => { if (HTML_CACHE[id] === html) return false; HTML_CACHE[id] = html; if (id === 'chatInner') layout(html); return true; },
    cap: (name) => caps.includes(name), isUnlocked: () => c.signedIn, peerOf: (id) => (id === 'claude' ? { id, status: 'busy' } : null), pvar: () => 'c', esc: (s) => String(s ?? ''),
    openSheet: () => { if (!c.SHEETS.includes('chatSheet')) c.SHEETS.push('chatSheet'); }, closeAllSheets() {}, holdsFocus: () => false, paintFollow() {},
    api: async (url) => { c.asked = (c.asked || 0) + 1; await tick(); return { ok: true, json: async () => JSON.parse(JSON.stringify(c.serverThread)) }; },
    operatorPost: async (path, body) => { posts.push([path, body]); },
    ms2: (s) => Date.parse(s), fmtDay: () => 'Thu, Dec 3', clock: () => '10:00', chatBodyRenderer: () => (b) => `<p>${b}</p>`, ctxBody: (_m, b) => b, attBody: (m) => m.body, attStrip: () => '',
    ctxRow: () => '', chip: () => '', fmtRefs: (s) => s, askAnswer: () => '', mdLine: (s) => s, aiTag: () => '', typingIn: () => true, renderTray() {}, artAttached: () => '',
    setTimeout: (fn, ms) => { timers.push({ fn, ms }); return timers.length; }, toast: (t) => toasts.push(t),
  };
  vm.runInNewContext(chatCode, c);
  const lineAbove = () => { const i = rows.findIndex(r => r.isNew); return i < 0 ? null : { before: rows.slice(0, i).filter(r => r.bub).at(-1)?.mid ?? null, after: rows[i + 1]?.mid, at: rows[i].top - cb.scrollTop }; };
  const inView = () => rows.filter(r => r.bub && r.top - cb.scrollTop < cb.clientHeight && r.top + r.h - cb.scrollTop > 0).map(r => Number(r.mid));
  const scrollBy = (dy) => { cb.scrollTop = cb.scrollTop + dy; };   // the reader's own scroll: the page hears of it through chatSeenSoon's timer
  return { c, app: c.app, cb, posts, timers, toasts, lineAbove, inView, scrollBy, atEnd: () => cb.scrollHeight - cb.scrollTop - cb.clientHeight <= 2 };
}
const thread = (n, readUpTo, mine = []) => ({
  peer: 'claude', read_up_to: readUpTo, has_more: false, asks: [], summary: null,
  messages: Array.from({ length: n }, (_, i) => ({ id: 101 + i, from: mine.includes(101 + i) ? 'operator' : 'claude', to: mine.includes(101 + i) ? 'claude' : 'operator', kind: 'chat', subject: '', body: `message ${101 + i}`, created_at: `2026-12-03T10:${String(i).padStart(2, '0')}:00Z` })),
});
const lastPost = (p) => (p.posts.length ? { ...p.posts.at(-1)[1] } : undefined);

{ // twelve messages, the reader had seen up to #105: the thread opens just below #105, at the line, not at the end
  const p = chatPage(thread(12, 105));
  p.app.openChat('claude');
  assert.equal(p.posts.length, 0, 'nothing is marked seen before the thread has arrived');
  await tick(); await tick(); await tick();
  const line = p.lineAbove();
  assert.deepEqual([line.before, line.after], ['105', '106'], 'the "new since" line sits between the last message seen and the first new one');
  assert.equal(line.at, 56, 'placed just below the last message seen: a little of it shows above the line');
  assert.equal(p.atEnd(), false, 'not at the newest message: the reader scrolls down to catch up');
  assert.equal(p.app.state().follow, false, 'and the view is not pulled to the end');
  assert.match(p.c.HTML_CACHE.chatInner, /<div class="ev-notice newsince" id="chatNew" role="separator">New since you last looked<\/div>/);
  assert.equal(p.c.HTML_CACHE.chatInner.split('id="chatNew"').length - 1, 1, 'one line');
  // seen = what has come into view, at message granularity
  assert.deepEqual(p.inView(), [105, 106, 107, 108, 109]);
  assert.deepEqual(lastPost(p), { scope: 'chat', peer: 'claude', up_to_message_id: 109 }, 'the mark moves to the newest message in view, not to the end of the thread');
  // scrolling down moves the mark, one request per pause, and never backwards
  const before = p.posts.length;
  p.scrollBy(150); p.app.markChatRead('claude');
  assert.equal(lastPost(p).up_to_message_id, 110);
  p.scrollBy(-400); p.app.markChatRead('claude');
  assert.equal(p.posts.length, before + 1, 'scrolling back up sends nothing');
  p.scrollBy(5000); p.app.markChatRead('claude');
  assert.equal(lastPost(p).up_to_message_id, 112, 'at the end everything is seen');
  p.app.markChatRead('claude');
  assert.equal(p.posts.length, before + 2, 'and nothing is sent twice');
  // the line stays where it was while the thread is open, whatever has been seen since
  p.app.renderChat();
  assert.deepEqual(p.lineAbove().before, '105');
  // opened again later (the server now has 112): no line, at the end
  p.c.serverThread = thread(12, 112);
  p.app.openChat('claude'); await tick(); await tick(); await tick();
  assert.equal(p.lineAbove(), null, 'nothing new: no line');
  assert.equal(p.atEnd(), true, 'and the thread is at its newest message');
  assert.equal(p.app.state().follow, true);
}
{ // the page's scroll handler asks for the mark, at most once per 300 ms
  assert.match(page, /if \(sc\.id === 'chatBody'\) \{ st\.held = st\.follow \? null : chatHold\(sc\); chatSeenSoon\(\); \}/);
  const p = chatPage(thread(12, 105));
  p.app.openChat('claude'); await tick(); await tick(); await tick();
  const n = p.posts.length;
  p.scrollBy(300);
  vm.runInNewContext('chatSeenSoon(); chatSeenSoon(); chatSeenSoon();', p.c);
  assert.deepEqual(p.timers.filter(t => t.ms === 300).length, 1, 'one timer for a burst of scroll events');
  p.timers.find(t => t.ms === 300).fn();
  assert.equal(p.posts.length, n + 1); assert.equal(lastPost(p).up_to_message_id, 112);
}
{ // nothing seen yet in a long thread: the line is above the first message, and the view starts at the top
  const p = chatPage(thread(8, 0));
  p.app.openChat('claude'); await tick(); await tick(); await tick();
  assert.deepEqual([p.lineAbove().before, p.lineAbove().after], [null, '101']);
  assert.equal(p.cb.scrollTop, 0);
  assert.equal(lastPost(p).up_to_message_id, 104, 'only the four on screen are seen');
}
{ // everything seen: opens at the end with no line, as before
  const p = chatPage(thread(12, 112));
  p.app.openChat('claude'); await tick(); await tick(); await tick();
  assert.equal(p.lineAbove(), null); assert.equal(p.atEnd(), true); assert.equal(p.posts.length, 0);
}
{ // the operator's own newer messages are not "new"; the line goes above the first one from the coordinator
  const p = chatPage(thread(12, 105, [106, 107]));
  p.app.openChat('claude'); await tick(); await tick(); await tick();
  assert.deepEqual([p.lineAbove().before, p.lineAbove().after], ['107', '108']);
  const own = chatPage(thread(12, 110, [111, 112]));
  own.app.openChat('claude'); await tick(); await tick(); await tick();
  assert.equal(own.lineAbove(), null, 'only my own messages since: nothing new'); assert.equal(own.atEnd(), true);
}
{ // one or two new messages that fit on screen: the line shows, and the thread is at its end
  const p = chatPage(thread(4, 103));
  p.app.openChat('claude'); await tick(); await tick(); await tick();
  assert.deepEqual([p.lineAbove().before, p.lineAbove().after], ['103', '104']);
  assert.equal(p.atEnd(), true); assert.equal(p.app.state().follow, true, 'so a reply that arrives now is followed');
  assert.equal(lastPost(p).up_to_message_id, 104);
}
{ // a second open uses the copy the page has at once, then the server's: another device read further meanwhile
  const p = chatPage(thread(12, 105));
  p.app.openChat('claude'); await tick(); await tick(); await tick();
  p.c.serverThread = thread(20, 112);                       // eight more arrived; the other device had seen up to #112
  p.c.SNAP.operator_chat.threads.claude.last_message_id = 120;
  p.app.openChat('claude');
  assert.deepEqual(p.lineAbove().before, '109', 'at once: from what this page had seen');
  await tick(); await tick(); await tick();
  assert.deepEqual([p.lineAbove().before, p.lineAbove().after], ['112', '113'], 'then from the server: the mark is shared by every device');
  assert.equal(p.lineAbove().at, 56);
}
{ // a notification's link to one message: the thread opens at that message, not at the line
  const p = chatPage(thread(20, 103));
  p.app.openChatAt('claude', '110');
  await tick(); await tick(); await tick();
  for (let i = 0; i < 5 && p.timers.length; i++) { const t = p.timers.shift(); t.fn(); await tick(); }
  assert.ok(p.inView().includes(110), 'the message is in view');
  const row110 = p.inView().indexOf(110);
  assert.ok(row110 > 0 && row110 < p.inView().length - 1, 'in the middle of the view');
  assert.equal(p.app.state().follow, false);
  assert.deepEqual(p.lineAbove().before, '103', 'the line still marks where the reader had left off');
  assert.equal(p.toasts.length, 0);
  // review #696: the thread first sits at its end (#120) while it loads; that must not mark the messages below the target as seen
  assert.deepEqual(p.posts.map(x => x[1].up_to_message_id), [Math.max(...p.inView())], 'one mark, sent after the view reached the message');
  assert.ok(lastPost(p).up_to_message_id >= 110 && lastPost(p).up_to_message_id <= 112, 'the newer messages further down (#113 to #120) stay unread');
  // a message that is no longer in the thread shown: the reader is told, and what is on screen then counts
  const gone = chatPage(thread(12, 103));
  gone.app.openChatAt('claude', '7');
  await tick(); await tick(); await tick();
  assert.equal(gone.posts.length, 0, 'nothing is marked while the message is being looked for');
  for (let i = 0; i < 40 && gone.timers.length; i++) { const t = gone.timers.shift(); t.fn(); await tick(); }
  assert.equal(gone.toasts.length, 1); assert.equal(gone.posts.length, 1);
}
{ // review #696: the operator's own messages never move the mark
  const mineLast = chatPage(thread(4, 101, [103, 104]));     // #101 seen, #102 new, then two of my own; all four fit on screen
  mineLast.app.openChat('claude'); await tick(); await tick(); await tick();
  assert.equal(lastPost(mineLast).up_to_message_id, 102, 'the newest message from the coordinator in view, not my own #104');
  const onlyMine = chatPage(thread(3, 0, [101, 102, 103]));
  onlyMine.app.openChat('claude'); await tick(); await tick(); await tick();
  assert.equal(onlyMine.posts.length, 0, 'a thread with only my own messages sends no mark');
  // the ALL tab: my broadcasts to everyone (plus coordinator replies on op-all). A mark for "all" would move every
  // thread's mark on the server, so none is sent — and ALL never draws a resume line or jumps back to an old reply.
  const all = chatPage({ ...thread(3, 0, [101, 102, 103]), peer: 'all' });
  all.app.openChat('all'); await tick(); await tick(); await tick();
  all.app.markChatRead('all');
  assert.equal(all.posts.length, 0, 'opening ALL marks nothing');
  const block = cut('function markChatRead(peer) {', '\n}\n');
  assert.ok(block.includes("if (peer === 'all') return;"), 'even if ALL ever showed a coordinator\'s message');

  // regression: ALL tab with coordinator replies on op-all and a stale server read_up_to must still open at the end
  const allWithReplies = chatPage({ ...thread(12, 103, [101, 104, 112]), peer: 'all' });
  allWithReplies.app.openChat('all'); await tick(); await tick(); await tick();
  assert.equal(allWithReplies.lineAbove(), null, 'ALL never draws a stale "new since" resume line');
  assert.equal(allWithReplies.atEnd(), true, 'ALL opens at its newest message even with stale read_up_to');
  assert.equal(allWithReplies.app.state().follow, true, 'ALL stays pinned to the end');
  assert.equal(allWithReplies.posts.length, 0, 'ALL never posts a cascading read mark');
  // scrolling up, leaving ALL, and coming back still lands at the end (never stuck on an old reply)
  allWithReplies.scrollBy(-600);
  allWithReplies.app.openChat('claude'); await tick(); await tick(); await tick();
  allWithReplies.app.openChat('all'); await tick(); await tick(); await tick();
  assert.equal(allWithReplies.lineAbove(), null);
  assert.equal(allWithReplies.atEnd(), true, 're-entering ALL lands at the newest message');
  assert.equal(allWithReplies.app.state().follow, true);
  // jumping directly to a specific message in ALL (e.g. from Discussion) still lands on that message
  const allJump = chatPage({ ...thread(20, 103, [101, 120]), peer: 'all' });
  allJump.app.openChatAt('all', '108'); await tick(); await tick(); await tick();
  for (let i = 0; i < 5 && allJump.timers.length; i++) { const t = allJump.timers.shift(); t.fn(); await tick(); }
  assert.ok(allJump.inView().includes(108), 'openChatAt still jumps to the requested message in ALL');
  assert.equal(allJump.app.state().follow, false);
  assert.equal(allJump.posts.length, 0, 'jumping in ALL still posts no cascading read mark');
}
{ // review #696: read to the end on another device, then reopened here from this page's older copy: at the end, following
  const p = chatPage(thread(20, 105));
  p.app.openChat('claude'); await tick(); await tick(); await tick();
  assert.equal(p.atEnd(), false);
  p.c.serverThread = thread(20, 120);
  p.app.openChat('claude');
  assert.equal(p.atEnd(), false, 'at once, from the older copy: still at the line');
  await tick(); await tick(); await tick();
  assert.equal(p.lineAbove(), null); assert.equal(p.atEnd(), true, 'the fresh copy has nothing new: the view goes to the end');
  assert.equal(p.app.state().follow, true, 'and follows new messages again');
  // a fetch that fails leaves the placement from the older copy alone
  const f = chatPage(thread(20, 105));
  f.app.openChat('claude'); await tick(); await tick(); await tick();
  f.c.api = async () => { await tick(); return { ok: false, status: 502 }; };
  f.app.openChat('claude');
  const top = f.cb.scrollTop;
  assert.deepEqual(f.lineAbove().before, '109', 'placed from what this page had seen');
  await tick(); await tick(); await tick();
  assert.equal(f.cb.scrollTop, top); assert.equal(f.app.state().follow, false); assert.deepEqual(f.lineAbove().before, '109');
}
{ // hidden page or locked device: nothing is marked seen
  for (const how of ['hidden', 'locked']) {
    const p = chatPage(thread(12, 105));
    if (how === 'hidden') p.c.hidden = true; else p.c.signedIn = false;
    p.app.openChat('claude'); await tick(); await tick(); await tick();
    assert.equal(p.posts.length, 0, how);
    assert.deepEqual(p.lineAbove().before, '105', 'the thread is still placed');
    if (how === 'hidden') { // back in front: what is on screen counts as seen, with no scroll needed
      p.c.hidden = false; p.c.onDoc.visibilitychange(); p.timers.find(t => t.ms === 300).fn();
      assert.equal(lastPost(p).up_to_message_id, 109);
    }
  }
}
{ // a server without read marks: the thread opens at its end, as it always did
  const p = chatPage(thread(12, 105), { caps: ['chat'] });
  p.app.openChat('claude'); await tick(); await tick(); await tick();
  assert.equal(p.lineAbove(), null); assert.equal(p.atEnd(), true); assert.equal(p.posts.length, 0);
}
{ // where it is stored: the server's existing per-thread read mark; nothing about it is kept in this browser
  const block = cut('// ---------- Chat: where the reader left off (#244) ----------', 'function openChat(peer, at) {');
  assert.ok(!/localStorage|sessionStorage|indexedDB/.test(block), 'no browser storage');
  assert.ok(block.includes("operatorPost('/api/operator/read', { scope: 'chat', peer, up_to_message_id: last }"), 'the existing read-mark request');
}

console.log('dashboard_pwa_nav: ok');
