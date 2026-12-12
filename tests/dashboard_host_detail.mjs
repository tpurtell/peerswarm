// Host Detail (#214): the Hardware > Hosts tile grid and the host sheet it opens, in src/dashboard.html.
// Runs the page's own host code in node:vm with a stub snapshot and a stub server.
// Covers: the tiles, the sheet's name and tabs, Now and Jobs from the snapshot (running, queue, locks, containers),
// Storage (measure, running, ready, another host), and Clean up (one press, what is sent, the job and its kept result,
// the optional preview, the removals log), plus the #host link.
// #676: the "telemetry degraded" and "telemetry missing" badge on a tile and in the sheet, only when the server sends it.
import assert from 'node:assert/strict';
import { readFileSync } from 'node:fs';
import vm from 'node:vm';

const page = readFileSync(new URL('../src/dashboard.html', import.meta.url), 'utf8');
function cut(from, to) {
  const i = page.indexOf(from);
  assert.ok(i >= 0, `marker not found: ${from}`);
  const j = page.indexOf(to, i);
  assert.ok(j > i, `end marker not found: ${to}`);
  return page.slice(i, j);
}
const code = [
  cut('// ---------- HOST DETAIL (#214) ----------', '// ---------- /HOST DETAIL ----------'),
  cut('function applyRoute() {', '// An alert\'s link, #terminal/<peer>.'),
  'this.app = { openHost, setHostTab, renderHost, hostLoad, hostTile, hostCadence, hostQueue, hostSize, hostPlanView, hostState, applyRoute, ACT: HOST_ACT, HOSTD, open: () => HOST_OPEN, tab: () => HOST_TAB, timer: () => HOST_TIMER };',
].join('\n');

const GIB = 1073741824;
const esc = (s) => String(s ?? '').replace(/[&<>"']/g, c => ({ '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;' }[c]));
function snapshot(caps = ['host.detail']) {
  return {
    hostname: 'raptor', capabilities: caps,
    host_telemetry: [
      { host: 'raptor', cpu_pct: 31, ram_available_gib: 104, ram_total_gib: 252, disks: [{ path: '/home/tj/Developer', available_gib: 1740.8, total_gib: 7475.2 }] },
      { host: 'maxq', cpu_pct: 64, ram_available_gib: 87, ram_total_gib: 128, disks: [{ path: '/home', available_gib: 215, total_gib: 1843 }] },
      { host: 'kiwi', cpu_pct: 3, ram_available_gib: 93, ram_total_gib: 115.6, disks: [] },
    ],
    budget: { cluster: { gpus: [{ host: 'raptor', gpu_index: 0, name: 'NVIDIA RTX PRO 6000', util_pct: 87, mem_used_mb: 72704, mem_total_mb: 98304, temp_c: 74, power_w: 512 }, { host: 'maxq', gpu_index: 0, name: 'RTX', util_pct: 0 }] } },
    jobs: [
      { id: 11, name: 'gate', status: 'running', host: 'local' }, { id: 12, name: 'bench', status: 'running', host: 'raptor' },
      { id: 13, name: 'micros', status: 'queued', host: 'local' }, { id: 14, name: 'old', status: 'succeeded', host: 'local' },
      { id: 15, name: 'maxq-gate', status: 'running', host: 'maxq' },
    ],
    resources: { resources: [
      { name: 'gpu0', host: 'local', capacity: 1, held_slots: 1, holders: [{ owner: 'codex', seq: 5 }], queued: [{ owner: 'agy', seq: 7, resources: ['gpu0', 'build'] }] },
      { name: 'build', host: 'local', capacity: 5, held_slots: 0, holders: [], queued: [{ owner: 'agy', seq: 7, resources: ['gpu0', 'build'] }, { owner: 'claude', seq: 8 }] },
      { name: 'maxq-build', host: 'local', ssh_host: 'maxq', capacity: 3, held_slots: 1, holders: [{ owner: 'claude', seq: 6 }], queued: [] },
    ] },
  };
}
// A stub server: answers GET /api/host/<h>/<what> from `server.get`, records every request.
function makeApp({ caps, hash = '' } = {}) {
  const html = {}, log = [], els = {}, sent = [], timers = [];
  const server = { get: {}, post: () => ({ status: 200, body: { job_id: 900 } }) };
  const reply = (status, body) => ({ ok: status >= 200 && status < 300, status, json: async () => body });
  const answer = (url) => { const m = /^\/api\/host\/([^/]+)\/(.+)$/.exec(url); const v = server.get[`${decodeURIComponent(m[1])}/${m[2]}`]; return v ? reply(v.status || 200, v.body || v) : reply(404, { error: 'No such host page.', code: 'not_found' }); };
  const ctx = {
    html, log, sent, server, timers,
    SNAP: snapshot(caps), UI: { tab: 'hw' }, TABS: ['now', 'swarm', 'work', 'hw', 'budget'], CHEV: '<chev/>',
    location: { hash }, history: { state: null, replaceState: (st, _t, h) => log.push(['replace', h]) },
    $: (id) => (els[id] ||= { id, scrollTop: 55, textContent: '' }),
    put: (id, h) => { html[id] = h; return true; },
    cap: (n) => ctx.SNAP.capabilities.includes(n),
    openSheet: (id, h) => log.push(['sheet', id, h]),
    api: async (url, opts) => { sent.push({ method: 'GET', url, opts }); return answer(url); },
    fetch: async (url, opts) => { sent.push({ method: opts.method, url, opts, body: JSON.parse(opts.body) }); const r = server.post(url, JSON.parse(opts.body)); return reply(r.status, r.body); },
    tokenForRequests: () => '', crypto: { getRandomValues: (a) => { for (let i = 0; i < a.length; i++) a[i] = i * 7 + 3; return a; } },
    setTimeout: (fn, ms) => { timers.push({ fn, ms }); return timers.length; }, clearTimeout: () => {},
    esc, pct: (v) => (v == null ? '–' : Math.round(v) + '%'), meter: (v) => `<meter v="${Math.round(v)}"/>`, pill: (c, t) => `<pill ${c}>${esc(t)}</pill>`, tag: (t) => `<tag>${esc(t)}</tag>`,
    chip: (type, id) => `<chip ${type} ${id}/>`, agoWords: (iso) => `${iso} ago`, clock: (iso) => `at ${iso}`, fmtSecs: (s) => `${s}s`, ms: (iso) => Date.parse(iso),
    jobRow: (j) => `<job ${j.id}/>`, leaseLine: (t, waiting) => `<ticket ${t.seq} ${t.names.join('+')} ${waiting ? 'waiting' : 'held'}/>`, holderHtml: (h) => `<holder ${h.owner}/>`,
    sparkline: () => '<spark/>', gpuSeriesBy: () => ({}), gpuKey: (g) => `${g.host}:${g.gpu_index}`, shortGpu: (n) => String(n || '').replace(/^NVIDIA\s+/, ''), isLocalGpu: (g) => g.host === 'raptor',
    setTab: (...a) => log.push(['tab', ...a]), focusBudget: () => {}, openPeer: () => {}, openChat: () => {}, openChatAt: () => {}, focusAsk: () => {}, openSettingsAt: () => {}, openStatusEvidence: () => {},
    openTerminalLink: () => {}, openGhInbound: () => {}, openItem: () => {}, openJobLog: () => {},
    encodeURIComponent, decodeURIComponent, String, Object, Array, Math, Number, Date, Promise, JSON, Uint8Array,
  };
  vm.createContext(ctx);
  vm.runInContext(code, ctx);
  return ctx;
}
const settle = async () => { for (let i = 0; i < 12; i++) await Promise.resolve(); await new Promise(r => setImmediate(r)); };
const tabs = (c) => [...c.html.hostSegbar.matchAll(/<button class="segbtn" role="tab" aria-selected="(true|false)" data-act="host-tab" data-tab="(\w+)">([^<]*)(?:<span class="ct">(\d+)<\/span>)?<\/button>/g)].map(m => ({ tab: m[2], label: m[3], on: m[1] === 'true', n: m[4] ? Number(m[4]) : 0 }));
const buttons = (h, act) => [...h.matchAll(new RegExp(`<button[^>]*data-act="${act}"[^>]*>`, 'g'))].map(m => m[0]);
const posts = (c) => c.sent.filter(x => x.method === 'POST');
const T1 = new Date(Date.now() - 60e3).toISOString();   // a preview made a minute ago
const PLAN = (over = {}) => ({ state: 'ready', job_id: 40, kinds: ['worktrees', 'task-caches', 'builds', 'tmp', 'kache'], plan: { host: 'raptor', generated_at: T1, older_than_hours: 3, categories: {
  worktrees: [
    { path: '/home/tj/Developer/cuteafd/peerswarm.state/peers/agy/tasks/ergo', bytes: 22 * GIB, age: 6 * 86400 + 5, owner: 'agy/ergo', live: false, live_reasons: [] },
    { path: '/home/tj/Developer/cuteafd/peerswarm.state/peers/claude/tasks/<img src=x onerror=1>', bytes: GIB, age: 86400, owner: 'claude/host', live: true, live_reasons: ['changed in the last 24 h', 'active item #214'] },
  ],
  kache: [{ path: '/s/peerswarm.state/caches/kache/x86_64', bytes: 138 * GIB, age: 3 * 86400, owner: null, live: false, live_reasons: [] }],
} }, ...over });

// ---- 1. The Hosts page: one tile per host, a few numbers each, and it opens the host ----
{
  const c = makeApp();
  const tiles = c.SNAP.host_telemetry.map(c.app.hostTile);
  assert.match(tiles[0], /^<button class="htile" data-act="host" data-host="raptor" aria-label="Open raptor">/);
  assert.match(tiles[0], /<b>raptor<\/b>.*CPU 31%/s);
  assert.match(tiles[0], /1\.7 TiB free · 2 jobs</, 'free space as a number, and running jobs: local and by name, not queued or finished');
  assert.match(tiles[1], /215 GiB free · 1 job</);
  assert.match(tiles[2], /disk not reported · no jobs/);
  assert.equal((tiles[2].match(/<meter/g) || []).length, 1, 'no disk meter without a disk');
  for (const t of tiles) assert.ok(t.replace(/<[^>]+>/g, ' ').trim().split(/\s+/).length <= 14, `a tile stays short: ${t.replace(/<[^>]+>/g, ' ')}`);
  assert.match(page, /put\('hostsList', \(SNAP\.host_telemetry \|\| \[\]\)\.map\(hostTile\)/, 'the Hosts page draws these tiles');
  assert.match(page, /<div class="hgrid" id="hostsList"><\/div>/);
  assert.equal(c.app.hostSize(0), '0 B'); assert.equal(c.app.hostSize(640 * GIB), '640 GiB'); assert.equal(c.app.hostSize(1.5 * 1024 * GIB), '1.5 TiB'); assert.equal(c.app.hostSize(2048), '2.0 KiB');
}

// ---- 2. Tapping a tile: the machine's name, four tabs, no host picker; Now needs no server ----
{
  const c = makeApp();
  c.app.ACT.host({ host: 'raptor' });
  await settle();
  assert.deepEqual(c.log.find(l => l[0] === 'sheet'), ['sheet', 'hostSheet', '#host/raptor']);
  assert.equal(c.$('hostTitle').textContent, 'raptor');
  assert.equal(c.$('hostBody').scrollTop, 0);
  assert.deepEqual(tabs(c).map(t => [t.tab, t.label, t.on, t.n]), [['now', 'Now', true, 0], ['storage', 'Storage', false, 0], ['clean', 'Clean up', false, 0], ['jobs', 'Jobs', false, 5]]);
  assert.equal(buttons(c.html.hostSegbar + c.html.hostBody + c.html.hostHead, 'host').length, 0, 'no host picker inside the sheet');
  assert.match(page, /<button class="btn ghost sm" data-act="close-sheet" aria-label="Back to Hosts">&lsaquo; Hosts<\/button><h2 id="hostTitle">/, 'the header is the back link and the name');
  assert.match(c.html.hostBody, /CPU.*31%.*RAM.*148\/252 GiB.*Disk.*1\.7 TiB free.*\/home\/tj\/Developer · 7\.3 TiB in all/s);
  assert.match(c.html.hostBody, /RTX PRO 6000.*87%.*71\/96 GB · 74° · 512 W/s);
  assert.equal(c.sent.length, 0, 'the Now tab reads nothing from the server');
  // A host that reports nothing says so.
  c.app.openHost('ghost'); await settle();
  assert.match(c.html.hostHead, /no telemetry/); assert.match(c.html.hostBody, /No telemetry from this host/);
  // An older server: only the tabs the snapshot can fill, and no request.
  const old = makeApp({ caps: [] });
  old.app.openHost('raptor', 'clean'); await settle();
  assert.deepEqual(tabs(old).map(t => t.tab), ['now', 'jobs']); assert.equal(old.app.tab(), 'now'); assert.equal(old.sent.length, 0);
}

// ---- 3. Jobs: running, the queue (jobs and lock tickets), locks and containers ----
{
  const c = makeApp();
  c.server.get['raptor/storage'] = { host: 'raptor', supported: true, state: 'ready', measured_at: 'T0', containers: [{ name: 'wip-<b>codex', image: 'cuteafd-dev:cpu', status: 'Up 3 hours' }], categories: [] };
  c.app.openHost('raptor', 'jobs'); await settle();
  assert.equal(c.log.find(l => l[0] === 'sheet')[2], '#host/raptor/jobs');
  const body = c.html.hostBody, part = (title) => body.slice(body.indexOf(`<div class="subh">${title}`)).split('<div class="card">')[0];
  assert.match(part('Running'), /^<div class="subh">Running<span class="ct">2<\/span>.*<job 11\/><job 12\/>/s);
  assert.doesNotMatch(part('Running'), /<job 1[345]\/>/, 'not queued, finished or another host\'s jobs');
  assert.match(part('Queue'), /^<div class="subh">Queue<span class="ct">3<\/span>.*<job 13\/><ticket 7 gpu0\+build waiting\/><ticket 8 build waiting\/>/s, 'one row per waiting ticket, however many locks it wants');
  assert.match(part('Locks'), /Locks<span class="ct">2<\/span>.*data-act="lease" data-name="gpu0".*1\/1 held.*1 waiting.*<holder codex\/>.*data-name="build".*free.*2 waiting/s);
  assert.doesNotMatch(part('Locks'), /maxq-build/);
  assert.match(part('Containers'), /Containers<span class="ct">1<\/span>.*as of T0 ago.*wip-&lt;b&gt;codex.*Up 3 hours.*cuteafd-dev:cpu/s);
  assert.deepEqual(c.sent.map(x => x.url), ['/api/host/raptor/storage']);
  c.app.hostState('raptor').storage = { ...c.server.get['raptor/storage'], containers: Array.from({ length: 30 }, (_, i) => ({ name: 'c' + i, image: 'img', status: 'Up' })) }; c.app.renderHost();
  assert.match(c.html.hostBody, /Containers<span class="ct">30<\/span>.*>c11<.*and 18 more/s); assert.doesNotMatch(c.html.hostBody, />c12</, 'a long container list is cut');
  // Another host: its own jobs and locks; nothing is waiting.
  c.server.get['maxq/storage'] = { host: 'maxq', supported: false, state: 'unsupported' };
  c.app.openHost('maxq', 'jobs'); await settle();
  assert.match(c.html.hostBody, /<job 15\/>.*Nothing is waiting for this host\..*data-name="maxq-build".*own host only for now/s);
  assert.deepEqual(JSON.parse(JSON.stringify(c.app.hostQueue('maxq'))), { jobs: [], tickets: [] });
  // Containers not known yet: say how to get them.
  const n = makeApp(); n.server.get['raptor/storage'] = { host: 'raptor', supported: true, state: 'never' };
  n.app.openHost('raptor', 'jobs'); await settle();
  assert.match(n.html.hostBody, /Containers<span class="ct">0<\/span>.*press Measure/s);
}

// ---- 4. Storage: measured by a job, kept, and refreshed on request ----
{
  const c = makeApp();
  c.server.get['raptor/storage'] = { host: 'raptor', supported: true, state: 'never', job_id: null };
  c.app.openHost('raptor', 'storage'); await settle();
  assert.match(c.html.hostBody, /not measured yet.*<button class="btn sm" data-act="host-scan" >Measure<\/button>.*Free 1\.7 TiB of 7\.3 TiB/s, 'free space is live before anything is measured');
  assert.equal(c.app.timer(), null, 'nothing is polled while nothing runs');
  // Measure: one POST, sign-in in headers only; then the page follows the job.
  c.server.get['raptor/storage'] = { host: 'raptor', supported: true, state: 'running', job_id: 900 };
  c.app.ACT['host-scan'](); await settle();
  const p = posts(c);
  assert.equal(p.length, 1); assert.equal(p[0].url, '/api/host/raptor/storage/refresh'); assert.deepEqual(p[0].body, {});
  assert.equal(p[0].opts.headers['X-PeerSwarm-Session'], '1'); assert.equal(p[0].opts.credentials, 'same-origin');
  assert.ok(!/[?&=]/.test(p[0].url) && !('X-Operator-Token' in p[0].opts.headers), 'no token in the address, and none sent when there is a session');
  assert.match(c.html.hostBody, /Measuring… <chip job 900\/>.*data-act="host-scan" disabled>Refresh/s);
  assert.equal(c.timers.at(-1).ms, 3000, 'reads again in 3 seconds while the job runs');
  c.server.get['raptor/storage'] = { host: 'raptor', supported: true, state: 'ready', job_id: 900, measured_at: new Date(Date.now() - 60e3).toISOString(), duration_secs: 191,
    disk: { path: '/state', total_bytes: 8000 * GIB, free_bytes: 2000 * GIB },
    categories: [
      { key: 'task-caches', label: 'Task cache folders', path: '/x/peerswarm.state/caches', bytes: 734 * GIB, entries: 91, group: true, newest_mtime: 'M1', gc_kind: 'task-caches', largest: [{ name: 'codex-<i>', bytes: 88 * GIB }, { name: 'targets', bytes: 71 * GIB }] },
      { key: 'sccache', label: 'sccache', path: '/x/peerswarm.state/caches/sccache', bytes: 96 * GIB, entries: 3, group: false, newest_mtime: null, gc_kind: null, largest: [] },
    ] };
  const before = c.timers.length; c.timers.at(-1).fn(); await settle();
  const b = c.html.hostBody;
  assert.match(b, /measured .* ago · took 191s.*data-act="host-scan" >Refresh/s);
  assert.match(b, /PeerSwarm 830 GiB.*Everything else 5\.0 TiB.*Free 2\.0 TiB of 7\.8 TiB/s, 'the job\'s own disk numbers once measured');
  assert.match(b, /Task cache folders <span[^>]*>\(91\)<\/span>.*734 GiB.*<meter v="100"\/>.*caches.*changed M1 ago.*data-act="host-tab" data-tab="clean">can be cleaned up ›.*Largest: codex-&lt;i&gt; 88 GiB, targets 71 GiB/s);
  assert.match(b, /sccache<\/b>.*96 GiB.*<meter v="13"\/>/s);
  assert.match(b, /counted once, in the first that has it/); assert.doesNotMatch(b, /add up to more than/);
  { const st = c.app.hostState('raptor'), was = st.storage;   // folders that add up to more than is used: said plainly, and "everything else" is never negative
    st.storage = { ...was, disk: { path: '/state', total_bytes: 1000 * GIB, free_bytes: 400 * GIB } }; c.app.renderHost();
    assert.match(c.html.hostBody, /PeerSwarm 830 GiB<\/span><span><i class="f">.*add up to more than the 600 GiB the disk reports as used/s);
    assert.doesNotMatch(c.html.hostBody, /Everything else/);
    st.storage = was; c.app.renderHost(); }
  assert.equal(buttons(b, 'host-tab').length, 1, 'only folders a cleanup covers link to Clean up');
  assert.equal(c.timers.length, before, 'polling stops when the job is done');
  // A failed measurement keeps the older numbers; an old one is marked.
  c.app.hostState('raptor').storage = { ...c.server.get['raptor/storage'], state: 'failed', job_id: 901 }; c.app.renderHost();
  assert.match(c.html.hostBody, /last measurement failed.*<chip job 901\/>.*734 GiB/s);
  c.app.hostState('raptor').storage = { ...c.server.get['raptor/storage'], measured_at: new Date(Date.now() - 30 * 3600e3).toISOString() }; c.app.renderHost();
  assert.match(c.html.hostBody, /<pill warn>measured /);
  // Another host: free space only, and no button.
  c.server.get['maxq/storage'] = { host: 'maxq', supported: false, state: 'unsupported' };
  c.app.openHost('maxq', 'storage'); await settle();
  assert.match(c.html.hostBody, /own host only for now.*Used 1\.6 TiB.*Free 215 GiB of 1\.8 TiB/s);
  assert.equal(buttons(c.html.hostBody, 'host-scan').length, 0);
  // A refused refresh says so and starts nothing more.
  const r = makeApp(); r.server.get['raptor/storage'] = { host: 'raptor', supported: true, state: 'never' };
  r.server.post = () => ({ status: 500, body: { error: 'The job could not be started: no systemd', code: 'launch_failed' } });
  r.app.openHost('raptor', 'storage'); await settle(); r.app.ACT['host-scan'](); await settle();
  assert.match(r.html.hostBody, /The job could not be started: no systemd/); assert.equal(posts(r).length, 1);
}

// ---- 5. Clean up: one press starts one job, the tab follows it, and its result stays (#466) ----
{
  const c = makeApp();
  c.server.get['raptor/gc/plan'] = { host: 'raptor', state: 'never', job_id: null, plan: null };
  c.server.get['raptor/gc/apply'] = { host: 'raptor', state: 'never' };
  c.server.get['raptor/gc/audit'] = { host: 'raptor', rows: [] };
  c.app.openHost('raptor', 'clean'); await settle();
  assert.deepEqual(c.sent.map(x => x.url).sort(), ['/api/host/raptor/gc/apply', '/api/host/raptor/gc/audit', '/api/host/raptor/gc/plan']);
  let b = c.html.hostBody;
  assert.equal(buttons(b, 'host-kind').length, 5); assert.equal(buttons(b, 'host-hours').length, 3);
  assert.match(b, /<div class="acts"><button class="btn primary" data-act="host-run" >Clean up<\/button><button class="btn" data-act="host-plan" >Preview<\/button><\/div>/, 'Clean up is the main button, Preview the second');
  assert.match(b, /removes only what is not in use \(anything changed within the chosen time counts as in use\), in the background, and keeps the result here\. Preview shows what would go and removes nothing\./);
  assert.doesNotMatch(b, /data-act="host-(ask|apply|unask)"/, 'no second press anywhere');
  assert.match(b, /Recent removals.*Nothing has been removed on this host yet\./s);
  // Choose two kinds and 3 hours (#466: 3 hours, 12 hours or 1 day; 12 hours unless chosen).
  assert.deepEqual(buttons(b, 'host-hours').map(x => Number(x.match(/data-hours="(\d+)"/)[1])), [3, 12, 24]);
  assert.match(b, /data-hours="3"[^>]*>3 hours<\/button>.*data-hours="12"[^>]*>12 hours<\/button>.*data-hours="24"[^>]*>1 day<\/button>/s);
  assert.match(b, /aria-pressed="true" data-act="host-hours" data-hours="12"/);
  assert.match(b, /anything changed within the chosen time counts as in use/);
  assert.equal(c.app.hostState('raptor').hours, 12, 'default is 12 hours');
  for (const bad of ['1', '2', '7', '168', 'x']) c.app.ACT['host-hours']({ hours: bad });
  assert.equal(c.app.hostState('raptor').hours, 12, 'only the offered ages can be chosen');
  c.app.ACT['host-hours']({ hours: '3' });
  for (const k of ['task-caches', 'builds', 'tmp']) c.app.ACT['host-kind']({ kind: k });
  assert.match(c.html.hostBody, /aria-pressed="true" data-act="host-kind" data-kind="worktrees".*aria-pressed="false" data-act="host-kind" data-kind="builds".*aria-pressed="true" data-act="host-kind" data-kind="kache"/s);
  // One press, pressed twice: one request, with the choices and a request id, and nothing else.
  c.server.get['raptor/gc/apply'] = { host: 'raptor', state: 'running', job_id: 41, request_id: 'r', started_at: 'T1', result: null };
  c.server.post = () => ({ status: 200, body: { job_id: 41 } });
  const run = c.app.ACT['host-run'](); c.app.ACT['host-run'](); await run; await settle();
  assert.equal(posts(c).length, 1, 'a double press sends one request');
  const ap = posts(c)[0];
  assert.equal(ap.url, '/api/host/raptor/gc/run'); assert.deepEqual(Object.keys(ap.body).sort(), ['kinds', 'older_than_hours', 'request_id']);
  assert.deepEqual([ap.body.kinds, ap.body.older_than_hours], [['worktrees', 'kache'], 3]); assert.match(ap.body.request_id, /^[a-z0-9]{12}$/);
  assert.ok(!('force' in ap.body) && !/force/.test(c.html.hostBody), 'the page never forces a removal');
  assert.equal(c.app.hostState('raptor').rid, null, 'taken by the server: the next press is a new cleanup');
  b = c.html.hostBody;
  assert.match(b, /Cleanup running.*<pill info>running<\/pill><chip job 41\/>.*Each path is checked again just before it goes.*You can leave this page; the job keeps running and its result will be here\..*Started T1 ago/s);
  assert.match(b, /data-act="host-run" disabled.*data-act="host-plan" disabled/s); assert.match(b, /data-act="host-kind" data-kind="worktrees" disabled/);
  assert.equal(c.timers.at(-1).ms, 3000, 'reads again while the cleanup runs');
  c.app.ACT['host-run'](); await settle();
  assert.equal(posts(c).length, 1, 'no second cleanup while one runs');
  // Done: the result, kept paths with their reasons, the removals log, and storage marked out of date.
  c.server.get['raptor/gc/apply'] = { host: 'raptor', state: 'ready', job_id: 41, request_id: 'r', started_at: 'T1', kinds: ['worktrees', 'kache'], older_than_hours: 3, result: {
    removed: [{ kind: 'worktrees', path: '/x/peerswarm.state/peers/agy/tasks/ergo', bytes: 22 * GIB, archive: ['/arch/a.bundle'] }, { kind: 'kache', path: '/k', bytes: 100 * GIB, archive: [] }],
    skipped: [{ kind: 'worktrees', path: '/x/peerswarm.state/peers/claude/tasks/<b>host', live: true, live_reasons: ['active item #214', 'changed in the last 24 h'] }, { kind: 'kache', path: '/k2', live: false, live_reasons: [], notes: ['kache reclaimed 0 bytes'] }, { kind: 'tmp', path: '/t', live: false, live_reasons: [] }],
    failed: [{ kind: 'builds', path: '/x/peerswarm.state/caches/builds/b1', error: 'permission <denied>' }] } };
  c.server.get['raptor/gc/audit'] = { host: 'raptor', rows: [{ event_id: 9, kind: 'worktrees', path: '/x/peerswarm.state/peers/agy/tasks/ergo', bytes: 22 * GIB, actor: 'operator-ui', time: 'T2', forced: false, result: 'removed' }, { event_id: 8, kind: 'worktrees', path: '/p', bytes: GIB, actor: 'codex', time: 'T0', forced: true, result: 'failed: busy' }] };
  c.timers.at(-1).fn(); await settle();
  b = c.html.hostBody;
  assert.match(b, /Last cleanup.*<pill good>finished<\/pill>.*2 removed · 122 GiB freed.*3 kept.*1 failed.*caches\/builds\/b1<\/span>: permission &lt;denied&gt;.*archived under work\/data\/gc-archive.*Started T1 ago · Stale worktrees, Old kache entries, untouched for 3 hours or more/s);
  assert.match(b, /Removed<span class="ct">2<\/span>.*122 GiB.*peers\/agy\/tasks\/ergo.*22 GiB.*Stale worktrees/s);
  assert.match(b, /Kept<span class="ct">3<\/span>.*peers\/claude\/tasks\/&lt;b&gt;host.*In use: active item #214; changed in the last 24 h.*\/k2.*kache reclaimed 0 bytes.*\/t<\/span><div class="t3">changed since the preview/s);
  assert.ok(!b.includes('<b>host'), 'paths are shown as text');
  assert.match(b, /Recent removals.*<tag>worktrees<\/tag>.*22 GiB.*operator-ui.*T2 ago.*peers\/agy\/tasks\/ergo.*codex.*<pill warn>forced<\/pill><pill crit>failed<\/pill>/s);
  assert.match(b, /data-act="host-run" >Clean up/, 'ready for another cleanup');
  assert.equal(c.app.hostState('raptor').stale, true);
  c.server.get['raptor/storage'] = { host: 'raptor', supported: true, state: 'ready', measured_at: new Date().toISOString(), categories: [] };
  c.app.setHostTab('storage'); await settle();
  assert.match(c.html.hostBody, /out of date after cleanup/);
  // Coming back later (a reload): the saved result is read and shown again, with no request that starts anything.
  const later = makeApp();
  for (const w of ['plan', 'apply', 'audit']) later.server.get[`raptor/gc/${w}`] = c.server.get[`raptor/gc/${w}`];
  later.app.openHost('raptor', 'clean'); await settle();
  assert.match(later.html.hostBody, /Last cleanup.*2 removed · 122 GiB freed.*Kept<span class="ct">3/s); assert.equal(posts(later).length, 0);
  // The next press is a new request id.
  c.app.setHostTab('clean'); await settle();
  c.server.post = () => ({ status: 200, body: { job_id: 42 } });
  c.crypto.getRandomValues = (a) => { for (let i = 0; i < a.length; i++) a[i] = i * 11 + 5; return a; };   // the stub's next random bytes
  await c.app.ACT['host-run'](); await settle();
  assert.equal(posts(c).length, 2); assert.notEqual(posts(c)[1].body.request_id, ap.body.request_id);
}

// ---- 5b. Clean up: a request that may not have arrived is sent again with the same id ----
{
  const c = makeApp();
  for (const w of ['plan', 'apply']) c.server.get[`raptor/gc/${w}`] = { host: 'raptor', state: 'never' };
  c.server.get['raptor/gc/audit'] = { host: 'raptor', rows: [] };
  c.app.openHost('raptor', 'clean'); await settle();
  const realFetch = c.fetch; c.fetch = async () => { throw new Error('offline'); };
  await c.app.ACT['host-run'](); await settle();
  assert.match(c.html.hostBody, /The server did not answer\. If the job did start, it will show here\./);
  const rid = c.app.hostState('raptor').rid; assert.match(rid, /^[a-z0-9]{12}$/, 'the id is kept for the next press');
  c.server.post = () => ({ status: 409, body: { error: 'A cleanup is already running on this host.', code: 'busy' } });
  c.fetch = realFetch; await c.app.ACT['host-run'](); await settle();
  assert.equal(posts(c).at(-1).body.request_id, rid); assert.match(c.html.hostBody, /A cleanup is already running on this host\./);
  assert.equal(c.app.hostState('raptor').rid, rid, 'a refused press keeps its id');
  c.server.post = () => ({ status: 200, body: { job_id: 50, already_received: true } });
  await c.app.ACT['host-run'](); await settle();
  assert.equal(posts(c).at(-1).body.request_id, rid); assert.equal(c.app.hostState('raptor').rid, null);
  // No kinds chosen: Clean up is off and sends nothing.
  for (const k of ['worktrees', 'task-caches', 'builds', 'tmp', 'kache']) c.app.ACT['host-kind']({ kind: k });
  assert.match(c.html.hostBody, /data-act="host-run" disabled/);
  const n = posts(c).length; await c.app.ACT['host-run'](); assert.equal(posts(c).length, n);
}

// ---- 6. Preview: optional, removes nothing, and says when it is out of date ----
{
  const c = makeApp();
  c.server.get['raptor/gc/plan'] = PLAN({ plan: { ...PLAN().plan, older_than_hours: 24 } });
  c.server.get['raptor/gc/apply'] = { host: 'raptor', state: 'never' }; c.server.get['raptor/gc/audit'] = { host: 'raptor', rows: [] };
  c.app.openHost('raptor', 'clean'); await settle();
  assert.deepEqual([Array.from(c.app.hostState('raptor').kinds), c.app.hostState('raptor').hours], [['worktrees', 'kache'], 24], 'a preview made earlier opens with its own choices');
  let b = c.html.hostBody;
  assert.match(b, /data-act="host-plan" >Preview again.*2 paths · 160 GiB would be removed.*<pill >1 kept, in use<\/pill>.*untouched for 1 day or more\. Clean up checks everything again when it runs\./s);
  assert.match(b, /Stale worktrees<span class="ct">1<\/span>.*22 GiB.*peers\/agy\/tasks\/ergo.*6 d old.*agy\/ergo.*Old kache entries.*caches\/kache\/x86_64.*138 GiB/s);
  assert.match(b, /Kept because in use<span class="ct">1<\/span>.*In use: changed in the last 24 h; active item #214/s);
  assert.ok(!b.includes('<img src=x') && b.includes('&lt;img src=x onerror=1&gt;'), 'paths are shown as text');
  assert.ok(!b.includes('/home/tj/Developer/cuteafd/peerswarm.state/'), 'paths are shown from the state folder down');
  assert.match(b, /data-act="host-run" >Clean up/, 'Clean up does not need the preview');
  // Preview sends the choices and nothing that removes.
  c.server.get['raptor/gc/plan'] = { host: 'raptor', state: 'running', job_id: 40, plan: null };
  c.server.post = () => ({ status: 200, body: { job_id: 40 } });
  c.app.ACT['host-plan'](); await settle();
  assert.equal(posts(c).at(-1).url, '/api/host/raptor/gc/plan'); assert.deepEqual(posts(c).at(-1).body, { kinds: ['worktrees', 'kache'], older_than_hours: 24 });
  assert.match(c.html.hostBody, /Checking what is in use on raptor… <chip job 40\/>/);
  assert.match(c.html.hostBody, /data-act="host-kind" data-kind="worktrees" disabled.*data-act="host-run" disabled.*data-act="host-plan" disabled/s, 'the choices wait while the preview is worked out');
  c.app.ACT['host-run'](); await settle(); assert.equal(posts(c).length, 1, 'and Clean up waits too');
  // Nothing removable.
  c.app.hostState('raptor').plan = PLAN({ plan: { ...PLAN().plan, older_than_hours: 24, categories: { worktrees: [PLAN().plan.categories.worktrees[1]], kache: [] } } }); c.app.renderHost();
  assert.match(c.html.hostBody, /Nothing to remove/);
  // Other choices, or a preview more than 15 minutes old (or with no readable time): preview again.
  c.app.hostState('raptor').plan = PLAN(); c.app.renderHost();
  assert.match(c.html.hostBody, /The choices changed, or a cleanup ran, since the last preview\. Preview again/);
  for (const when of [new Date(Date.now() - 16 * 60e3).toISOString(), 'not a time', undefined]) {
    c.app.hostState('raptor').plan = PLAN({ plan: { ...PLAN().plan, older_than_hours: 24, generated_at: when } }); c.app.renderHost();
    assert.match(c.html.hostBody, /The last preview is more than 15 minutes old\. Preview again/, String(when));
  }
  // A cleanup after the preview makes it history.
  c.app.hostState('raptor').plan = PLAN({ plan: { ...PLAN().plan, older_than_hours: 24 } }); c.app.hostState('raptor').apply = { state: 'ready', job_id: 41, result: { removed: [], skipped: [], failed: [] } }; c.app.renderHost();
  assert.match(c.html.hostBody, /The choices changed, or a cleanup ran, since the last preview/);
  assert.match(c.html.hostBody, /0 removed · 0 B freed.*0 kept/s); assert.doesNotMatch(c.html.hostBody, /Removed<span|Kept<span/);
  // A failed preview, a refused request, and a cleanup that ended with no result.
  c.app.hostState('raptor').plan = { state: 'failed', job_id: 44, plan: null }; c.app.renderHost();
  assert.match(c.html.hostBody, /The last preview failed\. <chip job 44\/>/);
  c.server.post = () => ({ status: 409, body: { error: 'A preview is already being worked out for this host.', code: 'busy' } });
  c.app.ACT['host-plan'](); await settle();
  assert.match(c.html.hostBody, /A preview is already being worked out for this host\./);
  c.app.hostState('raptor').apply = { state: 'failed', job_id: 45, result: null }; c.app.renderHost();
  assert.match(c.html.hostBody, /Last cleanup.*<pill crit>failed<\/pill><chip job 45\/>.*ended without a result/s);
  // A preview saved before #466 (an age in days) opens with the default age and is only history.
  const r = makeApp();
  r.server.get['raptor/gc/plan'] = PLAN({ plan: { ...PLAN().plan, older_than_hours: undefined, older_than_days: 3 } });
  r.server.get['raptor/gc/apply'] = { host: 'raptor', state: 'never' }; r.server.get['raptor/gc/audit'] = { host: 'raptor', rows: [] };
  r.app.openHost('raptor', 'clean'); await settle();
  assert.equal(r.app.hostState('raptor').hours, 12); assert.match(r.html.hostBody, /Preview again to see what would be removed now/);
  // Another host: not yet.
  const m = makeApp();
  for (const w of ['plan', 'apply', 'audit']) m.server.get[`maxq/gc/${w}`] = { status: 409, body: { error: 'own host only', code: 'host_not_local' } };
  m.app.openHost('maxq', 'clean'); await settle();
  assert.match(m.html.hostBody, /Cleanup works on the dashboard's own host only for now\./);
  assert.equal(buttons(m.html.hostBody, 'host-plan').length + buttons(m.html.hostBody, 'host-run').length + buttons(m.html.hostBody, 'host-kind').length, 0);
}

// ---- 7. Tabs and links: the tab is in the address, a link opens it, closing stops the polling ----
{
  const c = makeApp();
  c.server.get['raptor/storage'] = { host: 'raptor', supported: true, state: 'running', job_id: 1 };
  c.app.openHost('raptor'); await settle();
  c.app.ACT['host-tab']({ tab: 'storage' }); await settle();
  assert.deepEqual(c.log.filter(l => l[0] === 'replace').at(-1), ['replace', '#host/raptor/storage']);
  assert.equal(tabs(c).find(t => t.on).tab, 'storage');
  const n = c.sent.length; c.app.ACT['host-tab']({ tab: 'storage' }); c.app.ACT['host-tab']({ tab: 'nope' }); await settle();
  assert.equal(c.sent.length, n, 'the tab already showing, or an unknown one, does nothing');
  assert.match(page, /if \(id === 'hostSheet'\) hostClosed\(\);/); assert.match(page, /if \(HOST_OPEN\) renderHost\(\);/, 'the open host follows each snapshot');
  assert.match(page, /Object\.assign\(ACT, TERM_ACT, HOST_ACT\);/, 'the host actions are wired into the page');
  const l = makeApp({ hash: '#host/raptor/clean' });
  for (const w of ['plan', 'apply', 'audit']) l.server.get[`raptor/gc/${w}`] = { host: 'raptor', state: 'never', rows: [] };
  l.app.applyRoute(); await settle();
  assert.deepEqual(l.log.filter(x => x[0] === 'tab')[0].slice(0, 3), ['tab', 'hw', 'hosts']);
  assert.equal(l.app.open(), 'raptor'); assert.equal(l.app.tab(), 'clean');
}

// ---- #676. A host whose GPU samples slow down or stop: a badge on its tile and in its sheet, only when the server says so ----
{
  const LAST = Date.UTC(2026, 11, 12, 10, 3, 11), LAST_ISO = new Date(LAST).toISOString(), SINCE_IN = '2026-12-12T05:10:00Z', SINCE = new Date(SINCE_IN).toISOString();
  const badge = (h) => (/<span class="pill hbadge (\w+)" title="([^"]*)">([^<]*)<\/span>/.exec(h) || []).slice(1);
  // A server that does not send the field (an older one, or one with no telemetry DB): nothing new anywhere.
  const old = makeApp();
  for (const t of old.SNAP.host_telemetry.map(old.app.hostTile)) assert.doesNotMatch(t, /hbadge|telemetry/);
  old.app.ACT.host({ host: 'maxq' }); await settle();
  assert.equal(old.html.hostHead, '<pill good>reporting</pill>');
  assert.doesNotMatch(old.html.hostBody, /hnote|GPU samples/);
  assert.deepEqual({ ...old.app.hostCadence(old.SNAP.host_telemetry[0]) }, { status: null, label: '', cls: 'warn', text: '', known: false, last: null });

  const c = makeApp({ caps: ['host.detail', 'host.telemetry_status'] });
  const [raptor, maxq, kiwi] = c.SNAP.host_telemetry;
  Object.assign(raptor, { telemetry_status: 'ok', telemetry_cadence: { rate_per_hour: 181.9, baseline_per_hour: 180, window_mins: 30, last_sample_ts_ms: LAST } });
  Object.assign(maxq, { telemetry_status: 'degraded', telemetry_cadence: { rate_per_hour: 48, baseline_per_hour: 144.4, window_mins: 30, last_sample_ts_ms: LAST, since: SINCE_IN } });
  Object.assign(kiwi, { telemetry_status: 'ok', telemetry_cadence: { rate_per_hour: 60, window_mins: 30, last_sample_ts_ms: LAST } });   // too new for a usual rate
  // A missing host has no numbers: the server sends its name and when it was last heard from.
  c.SNAP.host_telemetry.push({ host: 'emu', cpu_pct: null, ram_available_gib: null, ram_total_gib: null, disks: [], updated_ts_ms: LAST, telemetry_status: 'missing', telemetry_cadence: { rate_per_hour: 0, baseline_per_hour: 180, window_mins: 30, last_sample_ts_ms: LAST, since: SINCE_IN } });
  const tiles = c.SNAP.host_telemetry.map(c.app.hostTile);
  // ok: the tile is as before.
  assert.doesNotMatch(tiles[0], /hbadge|telemetry/); assert.match(tiles[0], /^<button class="htile" data-act="host" data-host="raptor" aria-label="Open raptor">/);
  assert.doesNotMatch(tiles[2], /hbadge|telemetry/);
  // degraded: an amber badge under the name, said in the tile's label too; the numbers stay.
  assert.deepEqual(badge(tiles[1]), ['warn', `48 GPU samples an hour over the last 30 minutes, usually 144. Slow since at ${SINCE} (${SINCE} ago).`, 'telemetry degraded']);
  assert.match(tiles[1], /^<button class="htile" data-act="host" data-host="maxq" aria-label="Open maxq\. telemetry degraded">/);
  assert.match(tiles[1], /CPU 64%.*hbadge.*RAM.*215 GiB free · 1 job</s);
  // missing: a red badge, when it was last heard from, and no meters or CPU made up from nothing.
  assert.deepEqual(badge(tiles[3]), ['crit', `No GPU sample from this host since at ${LAST_ISO} (${LAST_ISO} ago).`, 'telemetry missing']);
  assert.match(tiles[3], /aria-label="Open emu\. telemetry missing"/);
  assert.match(tiles[3], new RegExp(`last sample ${LAST_ISO} ago`));
  assert.doesNotMatch(tiles[3], /<meter|CPU|NaN|undefined|disk not reported/);
  assert.match(tiles[3], />no jobs</);
  for (const t of tiles) assert.ok(t.replace(/<[^>]+>/g, ' ').trim().split(/\s+/).length <= 16, `a tile stays short: ${t.replace(/<[^>]+>/g, ' ')}`);

  // The sheet: the head says it instead of "reporting", and Now explains it with the measured and usual rates.
  c.app.ACT.host({ host: 'maxq' }); await settle();
  assert.equal(c.html.hostHead, '<pill warn>telemetry degraded</pill>');
  assert.match(c.html.hostBody, new RegExp(`^<div class="card"><div class="card-b hpad"><div class="hnote warn" role="status"><b>Telemetry degraded\\.</b> 48 GPU samples an hour over the last 30 minutes, usually 144\\. Slow since at ${SINCE} \\(${SINCE} ago\\)\\.</div><div class="hkv wide"><span>CPU</span>`));
  c.app.ACT.host({ host: 'emu' }); await settle();
  assert.equal(c.html.hostHead, '<pill crit>telemetry missing</pill>');
  assert.match(c.html.hostBody, /<div class="hnote crit" role="status"><b>Telemetry missing\.<\/b> No GPU sample from this host since at /);
  assert.doesNotMatch(c.html.hostBody, /NaN|undefined|<span>CPU<\/span>|<span>RAM<\/span>/, 'no CPU or memory rows without numbers');
  c.app.ACT.host({ host: 'raptor' }); await settle();
  assert.equal(c.html.hostHead, '<pill good>reporting</pill>');
  assert.doesNotMatch(c.html.hostBody, /hnote/);
  assert.match(c.html.hostBody, /<div class="t3 num">182 GPU samples an hour over the last 30 minutes, usually 180\.<\/div>/, 'an ok host: one quiet line');
  c.app.ACT.host({ host: 'kiwi' }); await settle();
  assert.match(c.html.hostBody, /<div class="t3 num">60 GPU samples an hour over the last 30 minutes\.<\/div>/, 'no usual rate yet: only the measured one');

  // A host that sends GPU samples but no CPU or memory row (the server gives it an entry with no numbers): no badge while ok.
  const gpuOnly = { host: 'gpuonly', cpu_pct: null, ram_available_gib: null, ram_total_gib: null, disks: [], updated_ts_ms: LAST, telemetry_status: 'ok', telemetry_cadence: { rate_per_hour: 180, baseline_per_hour: 180, window_mins: 30, last_sample_ts_ms: LAST } };
  assert.doesNotMatch(c.app.hostTile(gpuOnly), /hbadge|<meter|CPU|NaN|undefined/);
  assert.match(c.app.hostTile(gpuOnly), new RegExp(`last sample ${LAST_ISO} ago`));
  c.SNAP.host_telemetry.push(gpuOnly); c.app.ACT.host({ host: 'gpuonly' }); await settle();
  assert.equal(c.html.hostHead, '<pill good>reporting</pill>');
  assert.match(c.html.hostBody, /180 GPU samples an hour over the last 30 minutes, usually 180\./);
  assert.doesNotMatch(c.html.hostBody, /NaN|undefined|<span>CPU<\/span>/);

  // Only the two states the page knows get a badge; anything else from a server is drawn as text nowhere.
  const odd = { host: 'x', cpu_pct: 1, ram_available_gib: 1, ram_total_gib: 2, disks: [], telemetry_status: '<img src=x onerror=1>', telemetry_cadence: { rate_per_hour: '<b>', baseline_per_hour: 'x', window_mins: '<i>', last_sample_ts_ms: 0, since: null } };
  assert.equal(c.app.hostCadence({ telemetry_status: 'degraded', telemetry_cadence: { rate_per_hour: '48', baseline_per_hour: 1e7, window_mins: 1e9 } }).text, 'GPU samples from this host are arriving slowly.', 'a rate is a number in a sane range, or it is not shown');
  assert.doesNotMatch(c.app.hostTile(odd), /hbadge|<img|<b>\W*</);
  assert.equal(c.app.hostCadence(odd).text, '');

  // Times and numbers that cannot be used (review 2230): the badge and the note are still drawn, with no date and no
  // rate, and nothing throws. 9e18 is a truthy number no Date can hold; new Date(9e18).toISOString() throws.
  assert.throws(() => new Date(9e18).toISOString(), RangeError);
  const BAD_TIMES = [9e18, -9e18, 8.64e15 + 1, -5, 0, NaN, Infinity, '9e18', 'soon', '', true, {}, [], null, undefined];
  for (const bad of BAD_TIMES) for (const status of ['missing', 'degraded', 'ok']) {
    const h = { host: 'emu', cpu_pct: null, ram_available_gib: null, ram_total_gib: null, disks: [], updated_ts_ms: bad, telemetry_status: status,
      telemetry_cadence: { rate_per_hour: bad, baseline_per_hour: bad, window_mins: bad, last_sample_ts_ms: bad, since: bad } };
    const why = `${status} with ${String(JSON.stringify(bad))}`;
    let tile; assert.doesNotThrow(() => { tile = c.app.hostTile(h); }, why);
    assert.doesNotMatch(tile, /NaN|undefined|Invalid|Infinity|\[object|1970|275760/, why);
    const tc = c.app.hostCadence(h);
    assert.equal(tc.last, null, why);
    if (status === 'missing') { assert.deepEqual(badge(tile), ['crit', 'No GPU sample from this host.', 'telemetry missing'], why); assert.match(tile, />nothing reported</, why); }
    const slow = bad === 0 ? '0 GPU samples an hour over the last 30 minutes, usually 0.' : 'GPU samples from this host are arriving slowly.';   // 0 is a rate; nothing else here is
    if (status === 'degraded') assert.deepEqual(badge(tile), ['warn', slow, 'telemetry degraded'], why);
    if (status === 'ok') assert.doesNotMatch(tile, /hbadge/, why);
    c.SNAP.host_telemetry = [h]; c.app.ACT.host({ host: 'emu' }); await settle();
    assert.equal(c.html.hostHead, status === 'ok' ? '<pill good>reporting</pill>' : `<pill ${status === 'missing' ? 'crit' : 'warn'}>telemetry ${status}</pill>`, why);
    assert.doesNotMatch(c.html.hostBody, /NaN|undefined|Invalid|Infinity|\[object|1970|275760/, why);
    if (status === 'missing') assert.match(c.html.hostBody, /<div class="hnote crit" role="status"><b>Telemetry missing\.<\/b> No GPU sample from this host\.<\/div>/, why);
    if (status === 'degraded') assert.ok(c.html.hostBody.includes(`<div class="hnote warn" role="status"><b>Telemetry degraded.</b> ${slow}</div>`), why);
  }
  // A good time beside a bad rate, and the other way round: each part is used or left out on its own.
  const mixed = c.app.hostCadence({ telemetry_status: 'degraded', telemetry_cadence: { rate_per_hour: 48, baseline_per_hour: -1, window_mins: 0, last_sample_ts_ms: 9e18, since: SINCE_IN } });
  assert.equal(mixed.text, `48 GPU samples an hour over the last 30 minutes. Slow since at ${SINCE} (${SINCE} ago).`);
  for (const cad of [null, undefined, 'x', 7, [], true]) assert.doesNotThrow(() => c.app.hostTile({ host: 'y', cpu_pct: 1, ram_available_gib: 1, ram_total_gib: 2, disks: [], telemetry_status: 'missing', telemetry_cadence: cad }));
  assert.match(page, /\.pill\.hbadge \{[^}]*max-width: 100%;[^}]*text-overflow: ellipsis;/, 'the badge cannot widen a tile');
}

console.log('dashboard_host_detail: ok');
