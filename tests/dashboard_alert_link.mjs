// An alert's link (item #153): the service worker opens or passes on only this page's own links. #terminal/<peer> opens
// that coordinator's terminal (item #161). The push's #alert/<peer> (ask #111) opens that coordinator's alert page, by
// its name only. Neither ever presses or picks anything.
import assert from 'node:assert/strict';
import { readFileSync } from 'node:fs';
import vm from 'node:vm';

const read = (name) => readFileSync(new URL(`../src/${name}`, import.meta.url), 'utf8');
const LINK = '/?inbox=1#terminal/claude';
const PUSH = '/?inbox=1#alert/claude';

// ---------- Service worker ----------
async function click(url, openTabs) {
  const handlers = {}, opened = [], sent = [];
  let closed = 0, waiting;
  const tab = { focus: async () => tab, postMessage: (m) => sent.push(m) };
  const self = {
    location: { origin: 'https://example.test' },
    addEventListener: (type, fn) => { handlers[type] = fn; },
    clients: { matchAll: async () => Array.from({ length: openTabs }, () => tab), openWindow: async (u) => { opened.push(u); } },
  };
  vm.runInNewContext(read('sw.js'), { self, URL, caches: {}, fetch() { throw new Error('no network'); }, setTimeout, Promise, Headers, Response });
  handlers.notificationclick({ notification: { close() { closed++; }, data: { url, ask_id: null } }, waitUntil: (p) => { waiting = p; } });
  await waiting;
  assert.equal(closed, 1);
  return { opened, sent };
}
let r;
for (const link of [LINK, PUSH]) {
  r = await click(link, 0);
  assert.deepEqual([r.opened, r.sent.length], [[link], 0], `a new window gets the exact link: ${link}`);
  r = await click(link, 1);
  assert.deepEqual([r.opened.length, r.sent.length, r.sent[0].type, r.sent[0].url, r.sent[0].ask_id], [0, 1, 'open-inbox', link, null], `an open dashboard gets the exact link: ${link}`);
}
for (const bad of ['https://evil.example/#terminal/claude', 'https://evil.example/?inbox=1#alert/claude', '//evil.example/?inbox=1#alert/claude', '//evil.example/', '/\\evil.example/', '/\t/evil.example/', 'javascript:alert(1)', '', null, 5, {}]) {
  for (const tabs of [0, 1]) {
    r = await click(bad, tabs);
    assert.equal(tabs ? r.sent[0].url : r.opened[0], '/?inbox=1', `refused: ${JSON.stringify(bad)}`);
  }
}

// ---------- Page ----------
const page = read('dashboard.html');
const part = (start, end) => {
  const a = page.indexOf(start), b = page.indexOf(end, a);
  assert.ok(a >= 0 && b > a && page.indexOf(start, a + 1) < 0, start);
  return page.slice(a, b + end.length);
};
const route = part('function applyRoute() {', '\n}\n') + part('function openTerminalLink(peer) {', '\n}\n');
const listener = part("navigator.serviceWorker.addEventListener('message', (ev) => {", '\n    });');
function pageWith(extra, snap = true) {
  const calls = [];
  const log = (name) => (...args) => { calls.push([name, ...args]); };
  const context = {
    calls, location: { hash: '' }, TABS: ['now', 'swarm'], UI: { tab: 'now' }, SNAP: snap ? {} : null,
    peerOf: (id) => (id === 'claude' ? { id } : null),
    setTab: log('setTab'), toast: log('toast'), closeAllSheets: log('closeAllSheets'), refreshSnapshot: log('refreshSnapshot'),
    ACT: { 'peer-console': (d) => calls.push(['console', d.id]) },
    history: { replaceState: (_s, _t, hash) => { context.location.hash = hash; } },
    navigator: { serviceWorker: { addEventListener: (_type, fn) => { context.message = fn; } } },
    isUnlocked: () => true, AUTH: { locked: false },
    decodeURIComponent, ...extra,
  };
  vm.runInNewContext(`${route}\n${listener}\nthis.route = applyRoute;`, context);
  return context;
}
const did = (c, name) => c.calls.filter((x) => x[0] === name).map((x) => x[1]);

// A new window: the link's hash is in its address. An open dashboard: the service worker sends the link.
for (const open of [(c) => { c.location.hash = '#terminal/claude'; c.route(); }, (c) => c.message({ data: { type: 'open-inbox', url: LINK, ask_id: null } })]) {
  const opened = [];
  const after = pageWith({ openTerminal: (...args) => opened.push(args) });
  open(after);
  assert.deepEqual([opened, did(after, 'console')], [[['claude']], []], 'the terminal, with only the name');
}
for (const name of ['nobody', '%3Cimg%20src%3Dx%3E', '%', '__proto__']) {
  const c = pageWith({ openTerminal: () => assert.fail('opened') });
  c.location.hash = `#terminal/${name}`;
  c.route();
  assert.deepEqual([did(c, 'console').length, did(c, 'toast').length], [0, 1], name);
}
// The push's link: the alert page, with only the name. The page finds the alert itself (tests/dashboard_prompt_alerts.mjs).
for (const open of [(c) => { c.location.hash = '#alert/claude'; c.route(); }, (c) => c.message({ data: { type: 'open-inbox', url: PUSH, ask_id: null } })]) {
  const alerts = [];
  const after = pageWith({ openPromptAlert: (...args) => alerts.push(args), openTerminal: () => assert.fail('opened the terminal') });
  open(after);
  assert.deepEqual([alerts, did(after, 'console'), after.location.hash], [[['claude', undefined]], [], '#alert/claude'], 'the alert page, with only the name');
}
for (const like of ['#alertx/claude', '#alerts/claude', '#alert', '#alert/']) {
  const c = pageWith({ openPromptAlert: () => assert.fail(`opened: ${like}`), openTerminal: () => assert.fail(`opened: ${like}`) });
  c.location.hash = like;
  c.route();
  assert.deepEqual(did(c, 'console'), [], like);
}
// Opened before its data arrives: it waits, and the page routes again when it has the data.
const early = pageWith({ openTerminal: () => assert.fail('opened') }, false);
early.message({ data: { type: 'open-inbox', url: LINK } });
assert.deepEqual([early.location.hash, did(early, 'console')], ['#terminal/claude', []]);

// Startup in a new window: the page's own code for ?inbox=1, then its route and its last step. An alert's link must
// reach its coordinator. Every other ?inbox=1 link still opens Needs-you, and the address keeps no "inbox" or token.
const startup = part("const params = new URLSearchParams(window.location.search);", "\n  updateAuthBar();").replace(/updateAuthBar\(\);$/, '');
const last = part('if (wantInbox && SNAP) focusAsk(null);', '\n');
function start(link) {
  const url = new URL(link, 'https://example.test');
  const location = { search: url.search, pathname: url.pathname, hash: url.hash };
  const did = [];
  vm.runInNewContext(`${startup}\n${route}\napplyRoute();\n${last}`, {
    URLSearchParams, decodeURIComponent, TABS: ['now', 'swarm'], UI: { tab: 'now' }, SNAP: {},
    peerOf: (id) => (id === 'claude' ? { id } : null), location,
    window: { location, history: { replaceState: (_s, _t, to) => { const u = new URL(to, 'https://example.test'); Object.assign(location, { search: u.search, hash: u.hash }); } } },
    localStorage: { setItem: () => did.push('saved a token') }, toast: () => did.push('toast'), setTab: (t) => did.push(`tab ${t}`),
    focusAsk: () => did.push('needs-you'), openTerminal: (id) => did.push(`terminal ${id}`), openPromptAlert: (id, alertId) => did.push(`alert ${id} ${alertId}`), ACT: { 'peer-console': (d) => did.push(`console ${d.id}`) },
  });
  return { did, search: location.search, hash: location.hash };
}
let began = start(LINK);
assert.deepEqual([began.did, began.search, began.hash], [['tab now', 'terminal claude'], '', '#terminal/claude'], 'a new window opens the coordinator');
began = start(PUSH);
assert.deepEqual([began.did, began.search, began.hash], [['tab now', 'alert claude undefined'], '', '#alert/claude'], "a new window opens the coordinator's alert page");
for (const other of ['/?inbox=1', '/?inbox=1#now', '/?inbox=1#ask/6', '/?inbox=1#terminalx/claude', '/?inbox=1#alertx/claude', '/?inbox=1#alerts/claude', '/?inbox=1#alert']) {
  began = start(other);
  assert.deepEqual([began.did.at(-1), began.search, began.hash], ['needs-you', '', '#now'], other);
}

// ---------- Raw job files (item #123) ----------
// A legacy alert's raw log chip, or a job file path in a message, opens a short note. The page never asks the
// artifact endpoint or the summary for it; the alert's job #<id> link opens the redacted log.
const artifactCode = part('function relArtifact(p) {', '\n}\n') + part('function isRawJobFilePath(rel) {', '\n}\n') + part('async function openArtifact(path) {', '\n}\n');
async function openPath(path) {
  const did = [];
  const c = {
    did, DOC: null, SNAP: { artifacts: [] },
    artifactByPath: () => null, isLinkPath: () => false, isLinkArtifact: () => false,
    openDoc: (d) => { c.DOC = d; did.push(['doc', d.text || '']); },
    api: async (url) => { did.push(['api', url]); return { status: 200, ok: true, json: async () => ({ content: 'normal report' }) }; },
    loadSummary: async (kind, id) => { did.push(['summary', kind, id]); return { state: 'none' }; },
    docDiscussion: (_d, kind, id) => did.push(['discussion', kind, id]),
    esc: String, tag: String, pn: String, chip: String, fmtTok: String, agoWords: String, renderDoc: () => {},
    docKind: () => 'md', ctxArtifact: (id) => ({ id }),
    isMediaKind: () => false, docNoText: () => false, mediaFacts: () => '', cap: () => true,   // #1643: none of these files is media
  };
  vm.runInNewContext(`${artifactCode}\nthis.open = openArtifact;`, c);
  await c.open(path);
  await new Promise((res) => setImmediate(res));
  return did;
}
const RAW_NOTE = 'Job logs and scripts are not served as raw artifacts. Open this job from the Jobs page (or click its job # chip) to view the redacted log.';
for (const raw of ['data/2026/12/02/job-gate-20261202-101010.log', 'data/2026/12/02/job-x.sh', 'data/2026/12/02/JOB-X.EXIT', 'data/2026/12/02/job-x.exit.tmp',
  'data/remote-units/peerswarm-x.service', '/home/u/peerswarm.state/work/data/2026/12/02/job-x.log', 'data/2026/12/02/job-x.log/']) {
  assert.deepEqual(await openPath(raw), [['doc', RAW_NOTE]], raw);
}
for (const normal of ['data/2026/12/02/job-audit.md', 'data/2026/12/02/my-job-report.md', 'data/2026/12/02/job-summary.json', 'data/2026/12/02/job-notes.txt']) {
  const did = await openPath(normal);
  assert.ok(did.some((x) => x[0] === 'api' && x[1] === '/api/artifact?path=' + encodeURIComponent(normal)), normal);
  assert.ok(did.some((x) => x[0] === 'summary' && x[2] === normal), normal);
}

console.log('Alert link checks passed');
