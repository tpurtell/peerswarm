// Cleanup on every host (#585) in src/dashboard.html: the "Clean up all hosts" card at the bottom of Hardware > Hosts, the
// sweep icon on a host tile, and each host's Clean up tab drawn from the kinds that host lists.
// Runs the page's own host code in node:vm with a stub snapshot and a stub server whose replies follow the #585 contract.
// Covers: a server without the capabilities (nothing changes), the icon and its words, the card's choices and its
// in-place question, what is sent (and that `confirm` goes only with the asked press), every batch row state, every
// state of a host's cleanup, the kinds lists (remote, raptor, not looked at yet, none), in-use hosts, Storage, and a
// server that cleans hosts in use (`host.cleanup.allow_busy`): no button off for that, and the card's "Skip busy hosts".
import assert from 'node:assert/strict';
import { readFileSync } from 'node:fs';
import vm from 'node:vm';

const page = readFileSync(new URL('../src/dashboard.html', import.meta.url), 'utf8');
function cut(from, to) {
  const i = page.indexOf(from); assert.ok(i >= 0, `marker not found: ${from}`);
  const j = page.indexOf(to, i); assert.ok(j > i, `end marker not found: ${to}`);
  return page.slice(i, j);
}
const code = [
  cut('// ---------- HOST DETAIL (#214) ----------', '// ---------- /HOST DETAIL ----------'),
  'this.app = { openHost, setHostTab, renderHost, hostLoad, hostTile, hostState, hostPlanView, fleetCard, fleetDraw, fleetSync, fleetLoad, fleetVisit, fleetChosen, FLEET, ACT: HOST_ACT, HOSTD, HOST_ASK_MS, timer: () => HOST_TIMER };',
].join('\n');

const GIB = 1073741824, BATCH = 'k3f9x0aa12bc';
const esc = (s) => String(s ?? '').replace(/[&<>"']/g, c => ({ '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;' }[c]));
const ALL = ['raptor', 'maxq', 'kakapo', 'cassowary', 'ostrich', 'dodo', 'emu', 'kiwi', 'rhea', 'moa'], SPARKS = ALL.slice(4);
const BOTH = ['scraps', 'build_caches'];
const idle = (scopes = BOTH) => ({ supported: true, scopes, state: 'idle', in_use: false });
const cleanup = (over = {}, scopes = BOTH) => ({ ...Object.fromEntries(ALL.map(h => [h, idle(scopes)])), ...over });
const NEW = ['host.detail', 'host.cleanup.remote', 'host.cleanup.fleet'];
function snapshot(caps, host_cleanup) {
  const s = { hostname: 'raptor', capabilities: caps, jobs: [], resources: { resources: [] }, budget: { cluster: { gpus: [] } },
    host_telemetry: ALL.slice(0, 4).map(h => ({ host: h, cpu_pct: 12, ram_available_gib: 96, ram_total_gib: 115.6, disks: [{ path: '/home', available_gib: 212, total_gib: 916 }] })) };
  if (host_cleanup) s.host_cleanup = host_cleanup;
  return s;
}
function makeApp({ caps = NEW, host_cleanup = cleanup() } = {}) {
  const html = {}, els = {}, sent = [], timers = [];
  const server = { get: {}, post: () => ({ status: 200, body: { job_id: 900 } }) };
  const reply = (status, body) => ({ ok: status >= 200 && status < 300, status, json: async () => { if (body === null) throw new Error('not JSON'); return body; } });
  const answer = (url) => { const v = server.get[url.replace(/^\/api\/host\//, '').replace(/^\/api\//, '')]; return v ? reply(v.status || 200, v.body || v) : reply(404, { error: 'No such page.', code: 'not_found' }); };
  const ctx = {
    html, sent, server, timers, now: 0,
    SNAP: snapshot(caps, host_cleanup), UI: { tab: 'hw', seg: { hw: 'hosts' } }, CHEV: '',
    location: { hash: '' }, history: { state: null, replaceState: () => {} },
    $: (id) => (els[id] ||= { id, scrollTop: 0, textContent: '' }),
    put: (id, h) => { const same = html[id] === h; html[id] = h; return !same; },
    cap: (n) => ctx.SNAP.capabilities.includes(n), openSheet: () => {},
    api: async (url, opts) => { sent.push({ method: 'GET', url, opts }); return answer(url); },
    fetch: async (url, opts) => { sent.push({ method: opts.method, url, opts, body: JSON.parse(opts.body) }); const r = server.post(url, JSON.parse(opts.body)); if (r === 'offline') throw new Error('offline'); return reply(r.status, r.body); },
    tokenForRequests: () => '', crypto: { getRandomValues: (a) => { for (let i = 0; i < a.length; i++) a[i] = (i * 7 + 3 + ctx.now) % 251; return a; } },
    setTimeout: (fn, ms) => { timers.push({ fn, ms }); return timers.length; }, clearTimeout: () => {},
    esc, pct: (v) => Math.round(v) + '%', meter: (v) => `<meter v="${Math.round(v)}"/>`, pill: (c, t) => `<pill ${c}>${esc(t)}</pill>`, tag: (t) => `<tag>${esc(t)}</tag>`,
    chip: (type, id) => `<chip ${type} ${id}/>`, agoWords: (iso) => `${iso} ago`, fmtSecs: (s) => `${s}s`, ms: (iso) => (iso ? 1 : null),
    jobRow: (j) => `<job ${j.id}/>`, leaseLine: () => '', holderHtml: () => '', sparkline: () => '', gpuSeriesBy: () => ({}), gpuKey: () => '', shortGpu: (n) => n, isLocalGpu: () => false,
    encodeURIComponent, decodeURIComponent, String, Object, Array, Math, Number, Promise, JSON, Uint8Array,
    Date: { now: () => 1_800_000_000_000 + ctx.now },   // a clock the test moves; a preview "generated_at" is read through ms() above
  };
  vm.createContext(ctx); vm.runInContext(code, ctx);
  return ctx;
}
const settle = async () => { for (let i = 0; i < 12; i++) await Promise.resolve(); await new Promise(r => setImmediate(r)); };
const buttons = (h, act) => [...h.matchAll(new RegExp(`<button[^>]*data-act="${act}"[^>]*>([^<]*)`, 'g'))].map(m => m[0]);
const posts = (c) => c.sent.filter(x => x.method === 'POST'), gets = (c, re) => c.sent.filter(x => x.method === 'GET' && re.test(x.url));
const text = (h) => h.replace(/<[^>]+>/g, ' ').replace(/\s+/g, ' ').trim();
const later = (c, ms) => { c.now += ms; };
const row = (host, state, x = {}) => ({ host, group: SPARKS.includes(host) ? 'sparks' : null, state, reason: null, job_id: null, started_at: null, finished_at: null, freed_bytes: 0, removed_total: 0, kept_total: 0, failed_total: 0, ...x });
const REMOTE = (stores = ['kache/aarch64', 'sccache', 'jit', 'cargo-home', 'export-cache']) => [{ key: 'scraps', label: 'Scraps', scope: 'scraps', confirm: false }, { key: 'build_caches', label: 'Build Caches', scope: 'build_caches', confirm: true, stores }];
const RAPTOR = [{ key: 'scraps', label: 'Containers and build leftovers', scope: 'scraps', confirm: false }, { key: 'builds', label: 'Stale builds', scope: 'scraps', confirm: false }, { key: 'worktrees', label: 'Stale worktrees', scope: 'scraps', confirm: false },
  { key: 'task-caches', label: 'Task cache folders', scope: 'scraps', confirm: false }, { key: 'tmp', label: 'Old scratch', scope: 'scraps', confirm: false },
  { key: 'kache', label: 'Old kache entries', scope: 'build_caches', confirm: true }, { key: 'build_caches', label: 'Other build caches', scope: 'build_caches', confirm: true, stores: ['sccache', 'jit', 'cargo-home', 'cargo-home-x86_64', 'export-cache'] }];
const tab = (c, h, kinds, over = {}) => { c.server.get[`${h}/gc/plan`] = { host: h, state: 'never', job_id: null, kinds, kinds_probed: true, in_use: false, ...over }; c.server.get[`${h}/gc/apply`] ||= { host: h, state: 'never' }; c.server.get[`${h}/gc/audit`] ||= { host: h, rows: [] }; };
const open = async (c, h) => { c.app.openHost(h, 'clean'); await settle(); return c.html.hostBody; };

// ---- 1. A server without #585: no card, no icon, no request, and the host tab as it was ----
{
  const c = makeApp({ caps: ['host.detail'], host_cleanup: null });
  assert.equal(c.app.fleetCard(), '');
  c.app.fleetDraw(); c.app.fleetSync(); await settle();
  assert.equal(c.html.hostsFleet, '', 'the card\'s place stays empty'); assert.equal(c.sent.length, 0, 'and nothing is asked of the server');
  const t = c.app.hostTile(c.SNAP.host_telemetry[2]);
  assert.match(t, /^<button class="htile" data-act="host" data-host="kakapo" aria-label="Open kakapo">/); assert.doesNotMatch(t, /hsweep|htip|i-sweep/);
  for (const w of ['plan', 'apply', 'audit']) c.server.get[`kakapo/gc/${w}`] = { status: 409, body: { error: 'own host only', code: 'host_not_local' } };
  assert.match(await open(c, 'kakapo'), /Cleanup works on the dashboard's own host only for now\./);
  // Its own host keeps the five built-in kinds, all on, and kache is one press: that server knows no `confirm`.
  for (const w of ['plan', 'apply']) c.server.get[`raptor/gc/${w}`] = { host: 'raptor', state: 'never' }; c.server.get['raptor/gc/audit'] = { host: 'raptor', rows: [] };
  const b = await open(c, 'raptor');
  assert.equal(buttons(b, 'host-kind').length, 5); assert.equal(buttons(b, 'host-pick').length + buttons(b, 'host-go').length, 0);
  assert.match(b, /aria-pressed="true" data-act="host-kind" data-kind="kache"/);
  await c.app.ACT['host-run'](); await settle();
  assert.deepEqual(Object.keys(posts(c)[0].body).sort(), ['kinds', 'older_than_hours', 'request_id']); assert.ok(posts(c)[0].body.kinds.includes('kache'));
  // The section alone (no capability) draws the icon and nothing else; one capability alone draws only its own part.
  const f = makeApp({ caps: ['host.detail', 'host.cleanup.remote'] });
  assert.equal(f.app.fleetCard(), '', 'no card without host.cleanup.fleet');
  const r = makeApp({ caps: ['host.detail', 'host.cleanup.fleet'] });
  assert.match(r.app.fleetCard(), /Clean up all hosts/);
  for (const w of ['plan', 'apply', 'audit']) r.server.get[`kakapo/gc/${w}`] = { status: 409, body: { error: 'own host only', code: 'host_not_local' } };
  assert.match(await open(r, 'kakapo'), /own host only for now/, 'no host.cleanup.remote: today\'s text');
  assert.match(page, /put\('hostsList', \(SNAP\.host_telemetry \|\| \[\]\)\.map\(hostTile\)[^\n]*\n\s*fleetDraw\(\); fleetSync\(\);/, 'Hosts draws its tiles, then the card');
  // TJ #209: the card is under the tiles, outside their grid, so it is the full width at every size and its rows never move a tile.
  assert.match(page, /<div class="seg" data-seg="hosts"><div class="hgrid" id="hostsList"><\/div><div id="hostsFleet"><\/div><\/div>/, 'the card comes after the tiles, outside their grid');
  assert.match(page, /#hostsFleet:empty \{ display: none; \}/);
  assert.doesNotMatch(page, /\.hfl\b|\bhfx\b|fleetFit|#hostsFleet[^{\n]*\{[^}]*grid-(column|row)/, 'nothing fits the card among the tiles any more');
}

// ---- 2. The tile's sweep icon: only while queued or running, no text, with a tooltip and a label ----
{
  const run = (x) => ({ supported: true, scopes: BOTH, state: 'running', running_scopes: ['scraps'], job_id: 10311, started_at: 'T1', older_than_hours: 3, batch_id: BATCH, in_use: false, ...x });
  const c = makeApp({ host_cleanup: cleanup({ raptor: run({ running_scopes: BOTH }), maxq: run({ running_scopes: ['build_caches'] }), kakapo: run(), cassowary: run({ state: 'queued' }) }) });
  const [raptor, maxq, kakapo, cass] = c.SNAP.host_telemetry.map(c.app.hostTile);
  const words = 'Scraps cleanup running on kakapo, started T1 ago';
  assert.match(kakapo, new RegExp(`<b>kakapo</b><span class="hsweep" role="img" aria-label="${words}" title="${words}"><svg class="ic" aria-hidden="true"><use href="#i-sweep"/></svg></span><span class="spacer">`), 'right after the name, inside the name row');
  assert.match(kakapo, new RegExp(`^<button class="htile cl" data-act="host" data-host="kakapo" aria-label="Open kakapo\\. ${words}">`), 'the tile\'s own label says it too: a button hides its children\'s labels');
  assert.match(kakapo, new RegExp(`<span class="htip" aria-hidden="true">${words}</span></button>$`), 'the same words for a keyboard, shown on focus');
  assert.equal(text(kakapo.replace(/<span class="htip"[^>]*>[^<]*<\/span>/, '')), 'kakapo CPU 12% RAM Disk 212 GiB free · no jobs', 'no text is added to the tile');
  assert.match(raptor, /aria-label="Scraps and build caches cleanup running on raptor, started T1 ago"/); assert.match(maxq, /aria-label="Build caches cleanup running on maxq, started T1 ago"/);
  assert.match(cass, /<span class="hsweep q" role="img" aria-label="Cleanup queued on cassowary" title="Cleanup queued on cassowary">/, 'queued: the same icon, dimmed');
  for (const st of [idle(), { ...idle(), in_use: true, in_use_reason: 'exclusive_held' }, { supported: true, scopes: BOTH, state: 'failed' }, { supported: true, scopes: BOTH, state: 'skipped' }, null, 'x']) {
    c.SNAP.host_cleanup.kakapo = st; assert.doesNotMatch(c.app.hostTile(c.SNAP.host_telemetry[2]), /hsweep|htip/, `no icon for ${JSON.stringify(st)}`);
  }
  c.SNAP.host_cleanup = { 'a<b>': run() }; assert.ok(!c.app.hostTile({ host: 'a<b>', cpu_pct: 1, ram_total_gib: 1, ram_available_gib: 1, disks: [] }).includes('a<b>'), 'names are shown as text');
  assert.match(page, /<symbol id="i-sweep" viewBox="0 0 24 24">/);
  assert.match(page, /@media \(prefers-reduced-motion: no-preference\) \{ \.hsweep:not\(\.q\) \{ animation: hsweep/, 'it pulses only when motion is welcome');
  assert.match(page, /\.htile:focus-visible > \.htip \{ display: block; \}/);
}

// ---- 3. The card: 3 hours, Scraps on, Build Caches off on every visit, one Clean up button ----
{
  const c = makeApp({ host_cleanup: cleanup({ dodo: { ...idle(), in_use: true, in_use_reason: 'serving_lock_held', in_use_holder: 'codex job #10290' }, rhea: { ...idle(), in_use: true, in_use_reason: 'exclusive_held', in_use_holder: 'claude job #10290' } }) });
  c.server.get['hosts/cleanup'] = { state: 'never' };
  c.app.fleetDraw(); c.app.fleetSync(); await settle();
  assert.deepEqual(gets(c, /hosts\/cleanup/).map(x => x.url), ['/api/hosts/cleanup'], 'the newest batch is read once when Hosts opens');
  assert.equal(c.timers.length, 0, 'and not again while nothing runs');
  let h = c.html.hostsFleet;
  assert.match(h, /^<div class="card hfc" role="group" aria-label="Clean up all hosts">/);
  assert.match(h, /Removes what has been untouched for 3 hours or more and is not in use\./);
  assert.deepEqual(buttons(h, 'fleet-scope').map(b => [/data-scope="(\w+)"/.exec(b)[1], /aria-pressed="(\w+)"/.exec(b)[1], />([^<]*)$/.exec(b)[1]]), [['scraps', 'true', 'Scraps'], ['build_caches', 'false', 'Build Caches']]);
  assert.equal(buttons(h, 'fleet-run').length, 1); assert.match(h, /data-act="fleet-run" data-fk="run" >Clean up</); assert.match(h, /Hosts in use are skipped\./);
  assert.doesNotMatch(h, /12 hours|1 day|data-hours/, 'the card has one age');
  assert.match(text(h), /Scraps : stale containers, build leftovers, old worktrees and scratch Build Caches : compiler and build caches/);
  // Nothing chosen: the button is off. A visit to another page and back: the choices start over, and it reads again.
  c.app.ACT['fleet-scope']({ scope: 'build_caches' }); c.app.ACT['fleet-scope']({ scope: 'scraps' });
  assert.deepEqual(Array.from(c.app.fleetChosen()), ['build_caches']);
  c.app.ACT['fleet-scope']({ scope: 'build_caches' });
  assert.match(c.html.hostsFleet, /data-act="fleet-run" data-fk="run" disabled>/); c.app.ACT['fleet-run'](); assert.doesNotMatch(c.html.hostsFleet, /alertdialog/);
  c.app.ACT['fleet-scope']({ scope: 'build_caches' }); c.app.fleetVisit();
  assert.deepEqual(Array.from(c.app.fleetChosen()), ['scraps'], 'Build Caches is never remembered');
  assert.match(page, /if \(was !== tab \+ '\/' \+ \(UI\.seg\[tab\] \|\| ''\)\) fleetVisit\(\);/, 'going to another page is what ends a visit');
  c.server.get['hosts/cleanup'] = { state: 'never', last: { scraps: { finished_at: 'T2', freed_bytes: 1288490188800 }, build_caches: { finished_at: 'T6', freed_bytes: 310 * GIB } } };
  c.app.fleetSync(); await settle();
  assert.equal(gets(c, /hosts\/cleanup/).length, 2);
  assert.match(text(c.html.hostsFleet), /old worktrees and scratch · last T2 ago, 1\.2 TiB .* compiler and build caches · last T6 ago, 310 GiB/);
  // A scope no host lists is not drawn: Scraps alone is said in words, with nothing to toggle.
  const s = makeApp({ host_cleanup: cleanup({}, ['scraps']) });
  assert.equal(buttons(s.app.fleetCard(), 'fleet-scope').length, 0); assert.doesNotMatch(s.app.fleetCard(), /Build Caches/); assert.match(text(s.app.fleetCard()), /Scraps : stale containers/);
  assert.deepEqual(Array.from(s.app.fleetChosen()), ['scraps']);
  const n = makeApp({ host_cleanup: null });
  assert.match(n.app.fleetCard(), /No host lists anything to clean up yet\./); assert.equal(buttons(n.app.fleetCard(), 'fleet-run').length, 0);
}

// ---- 4. The question, in place: what each choice says, what is sent, and that a double tap cannot answer it ----
{
  const c = makeApp({ host_cleanup: cleanup({ dodo: { ...idle(), in_use: true, in_use_reason: 'serving_lock_held' }, rhea: { ...idle(), in_use: true, in_use_reason: 'exclusive_held' } }) });
  c.server.get['hosts/cleanup'] = { state: 'never' };
  c.app.fleetDraw(); c.app.fleetSync(); await settle();
  c.app.ACT['fleet-run']();
  let h = c.html.hostsFleet;
  assert.match(h, /<div class="hq" role="alertdialog" aria-labelledby="fleetAskT" aria-describedby="fleetAskD">/);
  assert.equal(text(h.slice(h.indexOf('class="hq"'), h.indexOf('Hosts in use are skipped'))).replace(/^[^>]*> ?/, ''),
    'Clean up scraps on 10 hosts? Stale containers, build leftovers, old worktrees and scratch untouched for 3 hours. dodo and rhea will be skipped (in use). Cancel Clean up');
  assert.equal(buttons(h, 'fleet-run').length, 0, 'the question takes the button\'s place');
  assert.ok(h.indexOf('data-act="fleet-cancel"') < h.indexOf('data-act="fleet-go"'), 'Cancel first; the go-ahead is at the far side'); assert.match(page, /\.hq \.acts \{ justify-content: flex-end; \}/);
  assert.equal(posts(c).length, 0, 'the first press sends nothing');
  await c.app.ACT['fleet-go'](); assert.equal(posts(c).length, 0, 'a second tap right away is the same double tap: ignored');
  c.app.ACT['fleet-cancel'](); assert.match(c.html.hostsFleet, /data-act="fleet-run"/); later(c, 5000); await c.app.ACT['fleet-go'](); assert.equal(posts(c).length, 0, 'nothing to confirm after Cancel');
  // Scraps only: no `confirm` is sent.
  c.app.ACT['fleet-run'](); later(c, c.app.HOST_ASK_MS);
  c.server.post = (url, body) => ({ status: 200, body: { batch_id: BATCH, scopes: body.scopes, older_than_hours: 3, started_at: 'T0', already_received: false, hosts: [{ host: 'raptor', state: 'queued', job_id: 10310 }, { host: 'kakapo', state: 'skipped', reason: 'exclusive_held', detail: 'claude job #10290' }, { host: 'cassowary', state: 'launch_failed', error: 'no systemd' }] } });
  c.server.get['hosts/cleanup'] = { batch_id: BATCH, scopes: ['scraps'], older_than_hours: 3, started_at: 'T0', state: 'running', hosts: [row('raptor', 'running', { job_id: 10310 }), row('kakapo', 'skipped', { reason: 'exclusive_held' }), row('cassowary', 'launch_failed')] };
  const go = c.app.ACT['fleet-go'](); c.app.ACT['fleet-go'](); await go; await settle();
  assert.equal(posts(c).length, 1, 'one request however often it is pressed');
  const p = posts(c)[0];
  assert.equal(p.url, '/api/hosts/cleanup/run'); assert.deepEqual(Object.keys(p.body).sort(), ['older_than_hours', 'request_id', 'scopes']);
  assert.deepEqual([Array.from(p.body.scopes), p.body.older_than_hours], [['scraps'], 3]); assert.match(p.body.request_id, /^[a-z0-9]{8,40}$/);
  assert.equal(p.opts.headers['X-PeerSwarm-Session'], '1'); assert.equal(p.opts.credentials, 'same-origin'); assert.ok(!('X-Operator-Token' in p.opts.headers) && !/[?&=]/.test(p.url));
  h = c.html.hostsFleet;
  assert.match(h, /<pill info>running<\/pill>/); assert.match(h, /data-act="fleet-scope" data-scope="scraps" data-fk="s-scraps" disabled/); assert.match(h, /data-act="fleet-run" data-fk="run" disabled/);
  assert.match(h, /data-host="kakapo"[^>]*>.*?<pill >skipped<\/pill><span class="t3 clamp1">in exclusive use by claude job #10290</s, 'who holds a host, said only in the answer to the press, is kept');
  assert.match(h, /data-host="cassowary"[^>]*>.*?<pill crit>launch failed<\/pill><span class="t3 clamp1">no systemd</s);
  assert.equal(c.timers.at(-1).ms, 3000, 'read again every 3 seconds while it runs');
  c.app.ACT['fleet-run'](); c.app.ACT['fleet-scope']({ scope: 'build_caches' }); assert.doesNotMatch(c.html.hostsFleet, /alertdialog/, 'nothing can be chosen or started while a batch runs');
  // Finished: the rows stay, the controls come back, Build Caches is off.
  c.server.get['hosts/cleanup'] = { ...c.server.get['hosts/cleanup'], state: 'finished', hosts: [row('raptor', 'ok', { job_id: 10310, removed_total: 526, freed_bytes: 130 * GIB }), row('kakapo', 'skipped', { reason: 'exclusive_held' })] };
  const before = c.timers.length; c.timers.at(-1).fn(); await settle();
  h = c.html.hostsFleet;
  assert.match(h, /<pill good>finished<\/pill>/); assert.match(h, /data-host="raptor"[^>]*>.*?<pill good>done<\/pill><span class="t3 clamp1">526 removed · 130 GiB</s);
  assert.match(h, /aria-pressed="true" data-act="fleet-scope" data-scope="scraps" data-fk="s-scraps" >.*aria-pressed="false" data-act="fleet-scope" data-scope="build_caches" data-fk="s-build_caches" >/s);
  assert.equal(c.timers.length, before, 'polling stops when it is finished');
  // Build Caches: the question names the cost, and only this press carries `confirm`.
  c.app.ACT['fleet-scope']({ scope: 'build_caches' }); c.app.ACT['fleet-run']();
  h = c.html.hostsFleet; const q = text(h.slice(h.indexOf('class="hq"'), h.indexOf('Hosts in use are skipped'))).replace(/^[^>]*> ?/, '');
  assert.equal(q, 'Clear build caches on 10 hosts? Scraps run first on each host, then build caches. kache: entries unused for 3 hours are removed. sccache, jit, cargo-home and export-cache: each is emptied completely if nothing in it was used in the last 3 hours, and left alone otherwise. '
    + 'The next builds on these hosts will be slower (cold rebuilds). Anything in use is kept. dodo and rhea will be skipped (in use). Cancel Clear build caches');
  assert.doesNotMatch(q, /aot/i);
  later(c, c.app.HOST_ASK_MS); await c.app.ACT['fleet-go'](); await settle();
  assert.deepEqual(posts(c).at(-1).body, { scopes: BOTH, older_than_hours: 3, request_id: posts(c).at(-1).body.request_id, confirm: 'build_caches' });
  assert.notEqual(posts(c).at(-1).body.request_id, p.body.request_id, 'a new press is a new request');
  assert.deepEqual(Array.from(c.app.fleetChosen()), ['scraps'], 'Build Caches goes back to off once it has started');
  // Build Caches alone: no scraps line.
  const o = makeApp(); o.server.get['hosts/cleanup'] = { state: 'never' }; o.app.fleetDraw();
  o.app.ACT['fleet-scope']({ scope: 'build_caches' }); o.app.ACT['fleet-scope']({ scope: 'scraps' }); o.app.ACT['fleet-run']();
  assert.match(o.html.hostsFleet, /Clear build caches on 10 hosts\?/); assert.doesNotMatch(o.html.hostsFleet, /Scraps run first|will be skipped/);
  assert.equal([...page.matchAll(/confirm = 'build_caches'/g)].length, 2, 'only the two asked presses ever set confirm'); assert.doesNotMatch(page, /\bconfirm\(|window\.confirm/, 'never a browser dialog');
}

// ---- 5. A press the server refuses, one that gets no answer, and a server with no fleet command ----
{
  const c = makeApp(); c.server.get['hosts/cleanup'] = { state: 'never' }; c.app.fleetDraw(); c.app.fleetSync(); await settle();
  const press = async () => { c.app.ACT['fleet-run'](); later(c, c.app.HOST_ASK_MS); await c.app.ACT['fleet-go'](); await settle(); };
  c.server.post = () => 'offline'; await press();
  assert.match(c.html.hostsFleet, /<div class="t2" style="color:var\(--crit\)" role="alert">The server did not answer\. Nothing was started\.<\/div>/);
  assert.match(c.html.hostsFleet, /data-act="fleet-run" data-fk="run" >Clean up</, 'the controls come back');
  const rid = posts(c)[0].body.request_id;
  c.server.post = () => ({ status: 409, body: { error: 'A cleanup of all hosts is already running.', code: 'busy' } }); await press();
  assert.equal(posts(c)[1].body.request_id, rid, 'sent again with the same id, so it cannot start twice');
  assert.match(c.html.hostsFleet, /role="alert">A cleanup of all hosts is already running\.</);
  c.server.post = () => ({ status: 400, body: { error: 'This page is out of date. Reload it, then try again.', code: 'confirm_required' } }); await press();
  assert.notEqual(posts(c)[2].body.request_id, rid); assert.match(c.html.hostsFleet, /This page is out of date\. Reload it, then try again\./);
  c.server.post = () => ({ status: 503, body: { error: 'fleet_command is empty', code: 'fleet_unavailable' } }); await press();
  assert.match(c.html.hostsFleet, /Fleet cleanup is not configured on this server\./); assert.equal(buttons(c.html.hostsFleet, 'fleet-run').length + buttons(c.html.hostsFleet, 'fleet-scope').length, 0, 'and no controls');
  const g = makeApp(); g.server.get['hosts/cleanup'] = { status: 503, body: { error: 'x', code: 'fleet_unavailable' } }; g.app.fleetDraw(); g.app.fleetSync(); await settle();
  assert.match(g.html.hostsFleet, /Fleet cleanup is not configured on this server\./);
}

// ---- 5b. A press with no confirmed answer keeps its request id, whatever happens before the next press ----
{
  // The card: no answer, another page and back, press again: the same id. Another choice: still the same id; the
  // server's refusal of it (the first copy did arrive) frees it. A gateway's error page is no answer either.
  const c = makeApp(); c.server.get['hosts/cleanup'] = { state: 'never' }; c.app.fleetDraw(); c.app.fleetSync(); await settle();
  const press = async () => { c.app.ACT['fleet-run'](); later(c, c.app.HOST_ASK_MS); await c.app.ACT['fleet-go'](); await settle(); };
  c.server.post = () => 'offline'; await press();
  const rid = posts(c)[0].body.request_id; assert.equal(c.app.FLEET.rid, rid);
  c.app.fleetVisit(); c.app.fleetDraw(); c.app.fleetSync(); await settle();
  assert.equal(c.app.FLEET.rid, rid, 'a visit to another page and back does not forget it');
  c.server.post = () => ({ status: 502, body: null }); await press();
  assert.equal(posts(c)[1].body.request_id, rid, 'pressed again after the visit: the same id'); assert.equal(c.app.FLEET.rid, rid, 'a reply that is not the server\'s own is no answer');
  c.app.ACT['fleet-scope']({ scope: 'build_caches' });
  c.server.post = () => ({ status: 409, body: { error: 'That request was already sent with other choices.', code: 'request_id_conflict' } }); await press();
  assert.deepEqual([posts(c)[2].body.request_id, Array.from(posts(c)[2].body.scopes)], [rid, BOTH], 'another choice does not free it either');
  assert.equal(c.app.FLEET.rid, null, 'the server\'s own refusal does'); assert.match(c.html.hostsFleet, /already sent with other choices/);
  c.server.post = (url, body) => ({ status: 200, body: { batch_id: BATCH, scopes: body.scopes, older_than_hours: 3, hosts: [] } }); c.app.ACT['fleet-scope']({ scope: 'build_caches' }); await press();
  assert.notEqual(posts(c)[3].body.request_id, rid); assert.equal(c.app.FLEET.rid, null, 'and a batch id ends it');
  // In flight when the person leaves and comes back: the id is still the one that was sent.
  const f = makeApp(); f.server.get['hosts/cleanup'] = { state: 'never' }; f.app.fleetDraw(); f.app.fleetSync(); await settle();
  let answer; f.fetch = (url, opts) => { f.sent.push({ method: 'POST', url, body: JSON.parse(opts.body) }); return new Promise((_, no) => { answer = no; }); };
  f.app.ACT['fleet-run'](); later(f, f.app.HOST_ASK_MS); const going = f.app.ACT['fleet-go'](); await settle();
  const sentId = posts(f)[0].body.request_id; f.app.fleetVisit(); assert.equal(f.app.FLEET.rid, sentId, 'kept while in flight');
  answer(new Error('lost')); await going; await settle(); assert.equal(f.app.FLEET.rid, sentId, 'and when its answer never comes');
  assert.doesNotMatch(page.slice(page.indexOf('function fleetVisit()'), page.indexOf('function fleetPrev(')), /FLEET\.rid = null/, 'a visit never clears the id');
  // A host's tab, the same rule: no answer, the sheet closed and opened, another kind and age chosen: the same id.
  const h = makeApp(); tab(h, 'kakapo', REMOTE()); await open(h, 'kakapo');
  h.server.post = () => 'offline'; await h.app.ACT['host-go'](); await settle();
  const hid = posts(h)[0].body.request_id; assert.match(h.html.hostBody, /The server did not answer\. If the job did start, it will show here\./); assert.equal(h.app.hostState('kakapo').rid, hid);
  h.app.openHost('raptor'); await settle(); await open(h, 'kakapo'); h.app.setHostTab('storage'); h.app.setHostTab('clean'); await settle();
  await h.app.ACT['host-go'](); await settle();
  assert.equal(posts(h)[1].body.request_id, hid, 'pressed again after leaving and coming back: the same id');
  h.app.ACT['host-hours']({ hours: '3' }); h.app.ACT['host-pick']({ kind: 'build_caches' }); assert.equal(h.app.hostState('kakapo').rid, hid, 'other choices keep it');
  h.server.post = () => ({ status: 502, body: null }); await h.app.ACT['host-go'](); later(h, h.app.HOST_ASK_MS); await h.app.ACT['host-yes'](); await settle();
  assert.deepEqual([posts(h)[2].body.request_id, posts(h)[2].body.older_than_hours, posts(h)[2].body.confirm], [hid, 3, 'build_caches']); assert.equal(h.app.hostState('kakapo').rid, hid);
  h.server.post = () => ({ status: 409, body: { error: 'That request was already sent with other choices.', code: 'request_id_conflict' } });
  await h.app.ACT['host-go'](); later(h, h.app.HOST_ASK_MS); await h.app.ACT['host-yes'](); await settle();
  assert.equal(posts(h)[3].body.request_id, hid); assert.equal(h.app.hostState('kakapo').rid, null, 'the server\'s own refusal frees it');
  h.server.post = () => ({ status: 200, body: { job_id: 7, already_received: true } }); h.app.ACT['host-pick']({ kind: 'build_caches' }); await h.app.ACT['host-go'](); await settle();
  assert.notEqual(posts(h)[4].body.request_id, hid); assert.equal(h.app.hostState('kakapo').rid, null);
}

// ---- 6. Every row state of a batch, and when the card reads ----
{
  const c = makeApp({ host_cleanup: cleanup({ cassowary: { ...idle(), in_use: true, in_use_reason: 'exclusive_held', in_use_holder: 'claude job #10290' } }) });
  c.server.get['hosts/cleanup'] = { batch_id: BATCH, scopes: BOTH, older_than_hours: 3, started_at: 'T0', state: 'running', totals: { hosts: 12, done: 2, running: 2, queued: 3, skipped: 3, failed: 5, freed_bytes: 134 * GIB }, hosts: [
    row('raptor', 'running', { job_id: 10310 }), row('maxq', 'ok', { job_id: 10312, removed_total: 526, freed_bytes: 130 * GIB }), row('kakapo', 'partial_error', { removed_total: 9, failed_total: 3, freed_bytes: GIB }),
    row('cassowary', 'skipped', { reason: 'exclusive_held' }), row('ostrich', 'skipped', { reason: 'serving_lock_held' }), row('dodo', 'running', { job_id: 10314 }), row('emu', 'queued', { job_id: 10314 }), row('kiwi', 'queued', { job_id: 10314 }),
    row('rhea', 'skipped', { reason: 'exclusive_queued' }), row('moa', 'queued', { job_id: 10314 }),
    row('h1', 'busy', { job_id: 10302 }), row('h2', 'not_run'), row('h3', 'unreachable'), row('h4', 'error'), row('h5', 'launch_failed'), row('h6', 'unknown', { job_id: 7 }), row('h7', 'not_applicable'), row('h8', 'brand_new_state'), row('h9', 'queued', { job_id: 12 })] };
  c.app.fleetDraw(); c.app.fleetSync(); await settle();
  const h = c.html.hostsFleet, rows = Object.fromEntries([...h.matchAll(/<button class="hfr" data-act="host" data-host="([^"]+)" data-tab="clean" data-fk="h-[^"]+" aria-label="([^"]*)"><b>[^<]*<\/b><pill (\w*)>([^<]*)<\/pill><span class="t3 clamp1">([^<]*)<\/span><\/button>/g)].map(m => [m[1], [m[3], m[4], m[5], m[2]]]));
  const want = { raptor: ['info', 'running', 'job #10310'], maxq: ['good', 'done', '526 removed · 130 GiB'], kakapo: ['warn', 'partly failed', '3 failed · 9 removed · 1.0 GiB'],
    cassowary: ['', 'skipped', 'in exclusive use by claude job #10290'], ostrich: ['', 'skipped', 'in use by a serving run'], dodo: ['info', 'running', 'job #10314'], emu: ['', 'queued', 'after dodo'], kiwi: ['', 'queued', 'after emu'],
    rhea: ['', 'skipped', 'a run is waiting for this host'], moa: ['', 'queued', 'after kiwi'], h1: ['info', 'already cleaning', 'job #10302'], h2: ['', 'not run', 'the job was stopped first'], h3: ['crit', 'unreachable', 'could not be reached, nothing removed'],
    h4: ['crit', 'error', 'failed'], h5: ['crit', 'launch failed', 'the job could not be started'], h6: ['crit', 'unknown', 'stopped early: check the job (job #7)'], h8: ['crit', 'unknown', 'the server said &quot;brand_new_state&quot;'], h9: ['', 'queued', 'job #12'] };
  assert.deepEqual(Object.fromEntries(Object.entries(rows).map(([k, v]) => [k, v.slice(0, 3)])), want, 'one row per host: its name, a state and one detail; a host with nothing to clean has no row; an unheard-of state is never shown as clean');
  assert.equal(rows.cassowary[3], 'cassowary: skipped, in exclusive use by claude job #10290. Open its Clean up tab', 'a row says where it leads');
  assert.match(h, /Scraps, then Build Caches · untouched 3 hours · started T0 ago/); assert.match(h, /2 of 18 hosts done · 3 skipped · 134 GiB freed/); assert.match(h, /<meter v="67"\/>/);
  assert.match(h, /The Sparks are cleaned one after another\./);
  // A row opens that host's Clean up tab, telemetry or not.
  tab(c, 'moa', REMOTE()); c.app.ACT.host({ host: 'moa', tab: 'clean' }); await settle();
  assert.match(c.html.hostHead, /no telemetry/); assert.match(c.html.hostBody, /data-act="host-pick" data-kind="scraps"/);
  // Finished with problems; and a batch whose state is not known is not called finished.
  for (const [hosts, cls, word] of [[[row('a', 'ok'), row('b', 'unknown')], 'crit', 'finished with problems'], [[row('a', 'ok'), row('b', 'partial_error')], 'warn', 'finished with problems'], [[row('a', 'ok'), row('b', 'skipped'), row('c', 'busy')], 'good', 'finished']]) {
    c.app.FLEET.batch = { batch_id: 'b2', state: 'finished', scopes: ['scraps'], hosts }; assert.match(c.app.fleetCard(), new RegExp(`<pill ${cls}>${word}</pill>`));
  }
  c.app.FLEET.batch = { batch_id: 'b2', state: 'launching', scopes: ['scraps'], hosts: [row('a', 'queued')] }; assert.match(c.app.fleetCard(), /<pill info>starting<\/pill>/);
  c.app.FLEET.batch = { batch_id: 'b2', state: 'odd', scopes: ['scraps'], hosts: [row('a', 'ok')] }; assert.match(c.app.fleetCard(), /<pill crit>unknown<\/pill>/);
  c.app.FLEET.batch = { batch_id: 'b3', state: 'finished', scopes: ['build_caches'], hosts: [row('a', 'ok', { freed_bytes: 41 * GIB, kept_total: 3 })] };
  assert.match(c.app.fleetCard(), /41 GiB freed · 3 kept, in use or used recently/); assert.doesNotMatch(c.app.fleetCard(), /cleaned one after another/);
  for (const sc of ['build_caches', ['build_caches', 'scraps'], null, [['build_caches']]]) { c.app.FLEET.batch = { ...c.app.FLEET.batch, scopes: sc }; assert.match(c.app.fleetCard(), /<span class="t3 clamp1">0 removed · 41 GiB</, `only a list of exactly that one scope reads as a Build Caches batch: ${JSON.stringify(sc)}`); }
  // Polling: only while it runs AND Hosts is the page being looked at.
  const p = makeApp(); p.server.get['hosts/cleanup'] = { batch_id: BATCH, state: 'running', scopes: ['scraps'], hosts: [row('raptor', 'running')] };
  p.UI.seg.hw = 'gpus'; p.app.fleetLoad(); await settle();
  assert.equal(p.timers.length, 0, 'not polled from another page');
  p.UI.seg.hw = 'hosts'; p.app.fleetSync(); assert.equal(p.timers.at(-1).ms, 3000); const n = gets(p, /hosts\/cleanup/).length; p.app.fleetSync(); assert.equal(gets(p, /hosts\/cleanup/).length, n);
  // A cleanup started somewhere else shows in the snapshot: the card reads it, but not more than every 3 seconds.
  const e = makeApp(); e.server.get['hosts/cleanup'] = { state: 'never' }; e.app.fleetDraw(); e.app.fleetSync(); await settle();
  e.SNAP.host_cleanup.maxq = { supported: true, scopes: BOTH, state: 'running', running_scopes: ['scraps'], batch_id: 'other', in_use: false };
  e.app.fleetSync(); await settle(); assert.equal(gets(e, /hosts\/cleanup/).length, 1); later(e, 3001); e.app.fleetSync(); await settle(); assert.equal(gets(e, /hosts\/cleanup/).length, 2);
  assert.match(page, /document\.addEventListener\('visibilitychange', \(\) => \{ if \(!document\.hidden && UI\.tab === 'hw' && UI\.seg\.hw === 'hosts'\) fleetSync\(\); \}\);/);
}

// ---- 7. A host's Clean up tab is drawn from the kinds that host lists ----
{
  const c = makeApp();
  tab(c, 'kakapo', REMOTE());
  let b = await open(c, 'kakapo');
  assert.deepEqual(buttons(b, 'host-pick').map(x => [/data-kind="([\w-]+)"/.exec(x)[1], /aria-pressed="(\w+)"/.exec(x)[1], />([^<]*)$/.exec(x)[1]]), [['scraps', 'true', 'Scraps'], ['build_caches', 'false', 'Build Caches']], 'Build Caches starts off');
  assert.match(b, /<span class="t2">What to clean up<\/span>/); assert.equal(buttons(b, 'host-kind').length, 0, 'not the dashboard host\'s five kinds');
  assert.deepEqual(buttons(b, 'host-hours').map(x => Number(/data-hours="(\d+)"/.exec(x)[1])), [3, 12, 24], 'host tabs keep the three ages');
  assert.match(b, /data-act="host-go" data-fk="go" >Clean up<\/button><button class="btn" data-act="host-look" data-fk="look" >Preview</);
  assert.match(b, /Scraps: idle build containers and build leftovers that nothing is using on kakapo\./); assert.doesNotMatch(b, /own host only/);
  // Scraps is one press, with no `confirm`.
  c.server.get['kakapo/gc/apply'] = { host: 'kakapo', state: 'running', job_id: 10311, kinds: ['scraps'], scopes: ['scraps'], older_than_hours: 12, started_at: 'T1', result: null };
  c.server.post = () => ({ status: 200, body: { job_id: 10311 } });
  await c.app.ACT['host-go'](); await settle();
  assert.equal(posts(c)[0].url, '/api/host/kakapo/gc/run'); assert.deepEqual(posts(c)[0].body, { kinds: ['scraps'], older_than_hours: 12, request_id: posts(c)[0].body.request_id });
  assert.match(c.html.hostBody, /Cleanup running.*<pill info>running<\/pill><chip job 10311\/>.*You can leave this page/s); assert.equal(c.timers.at(-1).ms, 3000);
  assert.match(c.html.hostBody, /data-act="host-go" data-fk="go" disabled.*data-act="host-look" data-fk="look" disabled/s);
  // Build Caches asks first, in place; Preview never asks and never sends `confirm`.
  const k = makeApp(); tab(k, 'kakapo', REMOTE()); await open(k, 'kakapo');
  k.app.ACT['host-pick']({ kind: 'build_caches' }); k.app.ACT['host-hours']({ hours: '12' });
  assert.match(k.html.hostBody, /Scraps run first, then build caches\.</);
  k.app.ACT['host-look'](); await settle();
  assert.deepEqual(posts(k)[0].body, { kinds: ['scraps', 'build_caches'], older_than_hours: 12 }); assert.equal(posts(k)[0].url, '/api/host/kakapo/gc/plan'); assert.doesNotMatch(k.html.hostBody, /alertdialog/);
  await k.app.ACT['host-go']();
  b = k.html.hostBody; assert.equal(posts(k).length, 1, 'the first press only asks');
  assert.equal(text(b.slice(b.indexOf('class="hq"'), b.indexOf('Scraps run first, then'))).replace(/^[^>]*> ?/, ''),
    'Remove kache entries unused for 12 hours on kakapo? Later builds that needed them will be slower. Clear build caches on kakapo? sccache, jit, cargo-home and export-cache are each emptied completely if nothing in them was used in the last 12 hours, and left alone otherwise. '
    + 'The next builds will be slower (cold rebuilds). Anything in use is kept. Cancel Clear build caches');
  assert.equal(buttons(b, 'host-go').length + buttons(b, 'host-look').length, 0);
  await k.app.ACT['host-yes'](); assert.equal(posts(k).length, 1, 'a double tap does not answer');
  k.app.ACT['host-no'](); assert.match(k.html.hostBody, /data-act="host-go"/); later(k, 5000); await k.app.ACT['host-yes'](); assert.equal(posts(k).length, 1);
  await k.app.ACT['host-go'](); later(k, k.app.HOST_ASK_MS);
  k.server.post = () => ({ status: 200, body: { job_id: 10311 } });
  await k.app.ACT['host-yes'](); await settle();
  assert.deepEqual(posts(k)[1].body, { kinds: ['scraps', 'build_caches'], older_than_hours: 12, request_id: posts(k)[1].body.request_id, confirm: 'build_caches' });
  assert.match(k.html.hostBody, /aria-pressed="false" data-act="host-pick" data-kind="build_caches"/, 'and the chip is off again afterwards');
  // Changing a choice takes the question away; a refused press says why (an out-of-date page is told to reload).
  await k.app.ACT['host-go'](); k.app.ACT['host-pick']({ kind: 'build_caches' }); await k.app.ACT['host-go'](); assert.match(k.html.hostBody, /alertdialog/); k.app.ACT['host-hours']({ hours: '3' }); assert.doesNotMatch(k.html.hostBody, /alertdialog/);
  k.server.post = () => ({ status: 400, body: { error: 'This page is out of date. Reload it, then try again.', code: 'confirm_required' } });
  k.app.ACT['host-pick']({ kind: 'build_caches' }); await k.app.ACT['host-go'](); await settle();
  assert.match(k.html.hostBody, /role="alert">This page is out of date\. Reload it, then try again\./);

  // raptor: seven chips in two groups; both build-cache chips off, "Old kache entries" too, and each asks first.
  const r = makeApp(); tab(r, 'raptor', RAPTOR); b = await open(r, 'raptor');
  assert.deepEqual(buttons(b, 'host-pick').map(x => `${/data-kind="([\w-]+)"/.exec(x)[1]}=${/aria-pressed="(\w+)"/.exec(x)[1]}`), ['scraps=true', 'builds=true', 'worktrees=true', 'task-caches=true', 'tmp=true', 'kache=false', 'build_caches=false']);
  assert.match(b, /<span class="t2">Scraps<\/span><div class="chips" role="group" aria-label="Scraps">.*<span class="t2">Build Caches<\/span><div class="chips" role="group" aria-label="Build Caches">.*Old kache entries.*Other build caches/s);
  r.app.ACT['host-pick']({ kind: 'kache' }); await r.app.ACT['host-go']();
  b = r.html.hostBody; assert.equal(posts(r).length, 0, 'kache is no longer one press');
  assert.match(text(b), /Remove kache entries unused for 12 hours on raptor\? Later builds that needed them will be slower\. Anything in use is kept\. Cancel Clear build caches/); assert.doesNotMatch(b, /emptied completely/);
  assert.match(b, /Scraps run first, then build caches; kache goes last\./);
  later(r, r.app.HOST_ASK_MS); r.server.post = () => ({ status: 200, body: { job_id: 5 } }); await r.app.ACT['host-yes'](); await settle();
  assert.deepEqual([Array.from(posts(r)[0].body.kinds), posts(r)[0].body.confirm], [['scraps', 'builds', 'worktrees', 'task-caches', 'tmp', 'kache'], 'build_caches']);
  r.app.ACT['host-pick']({ kind: 'build_caches' }); r.app.ACT['host-hours']({ hours: '24' }); await r.app.ACT['host-go']();
  assert.match(text(r.html.hostBody), /Clear build caches on raptor\? sccache, jit, cargo-home, cargo-home-x86_64 and export-cache are each emptied completely if nothing in them was used in the last day, and left alone otherwise\./); assert.doesNotMatch(r.html.hostBody, /Remove kache entries/);
  // A new visit: every build-cache chip is off again, whatever was chosen before; a Storage row's link does not choose one.
  r.app.ACT['host-no'](); r.app.setHostTab('now'); r.app.setHostTab('clean'); await settle();
  assert.match(r.html.hostBody, /aria-pressed="false" data-act="host-pick" data-kind="kache".*aria-pressed="false" data-act="host-pick" data-kind="build_caches"/s); assert.doesNotMatch(r.html.hostBody, /alertdialog/);
  r.app.ACT['host-pick']({ kind: 'kache' }); r.app.openHost('raptor', 'clean'); await settle();
  assert.match(r.html.hostBody, /aria-pressed="false" data-act="host-pick" data-kind="kache"/);

  // Not looked at yet: both kinds, and no store is named. One store. No kinds. A list that cannot be read.
  const u = makeApp(); tab(u, 'maxq', REMOTE(null), { kinds_probed: false }); await open(u, 'maxq');
  u.app.ACT['host-pick']({ kind: 'build_caches' }); u.app.ACT['host-pick']({ kind: 'scraps' }); await u.app.ACT['host-go']();
  assert.match(text(u.html.hostBody), /Clear build caches on maxq\? kache loses its entries unused for 12 hours\. Every other build cache is emptied completely if nothing in it was used in the last 12 hours, and left alone otherwise\. The next builds will be slower \(cold rebuilds\)\. Anything in use is kept\./);
  assert.doesNotMatch(u.html.hostBody, /Scraps run first|sccache/);
  const one = makeApp(); tab(one, 'maxq', REMOTE(['sccache'])); await open(one, 'maxq'); one.app.ACT['host-pick']({ kind: 'build_caches' }); await one.app.ACT['host-go']();
  assert.match(text(one.html.hostBody), /sccache is emptied completely if nothing in it was used/);
  const none = makeApp(); tab(none, 'cassowary', []);
  b = await open(none, 'cassowary'); assert.match(b, /Nothing to clean up on this host\./); assert.equal(buttons(b, 'host-pick').length + buttons(b, 'host-go').length, 0); assert.match(b, /Recent removals/);
  const sc = makeApp(); tab(sc, 'kiwi', REMOTE().slice(0, 1)); b = await open(sc, 'kiwi'); assert.equal(buttons(b, 'host-pick').length, 1); assert.doesNotMatch(b, /Build Caches/);
  const bad = makeApp(); bad.server.get['kiwi/gc/plan'] = { status: 500, body: { error: 'The cleanup list could not be read.' } };
  b = await open(bad, 'kiwi'); assert.match(b, /The cleanup list could not be read\./); assert.equal(buttons(b, 'host-kind').length + buttons(b, 'host-pick').length, 0, 'never another host\'s chips');

  // In use now: both buttons off, with the reason; pressing sends nothing. The snapshot is the live word on it.
  const i = makeApp({ host_cleanup: cleanup({ kakapo: { ...idle(), in_use: true, in_use_reason: 'exclusive_held', in_use_holder: 'claude job #10290' } }) }); tab(i, 'kakapo', REMOTE());
  b = await open(i, 'kakapo');
  assert.match(b, /data-act="host-go" data-fk="go" disabled.*data-act="host-look" data-fk="look" disabled/s); assert.doesNotMatch(b, /data-act="host-pick"[^>]*disabled/);
  assert.match(b, /<div class="t2" role="status">kakapo is in use by claude job #10290\. Nothing is contacted or removed while it is in use\. Try again when it is free\.<\/div>/);
  await i.app.ACT['host-go'](); i.app.ACT['host-look'](); await settle(); assert.equal(posts(i).length, 0);
  for (const [reason, holder, say] of [['serving_lock_held', 'codex job #1', 'kakapo is in use by a serving run (codex job #1)'], ['exclusive_queued', '', 'A run is waiting for kakapo'], ['serving_lock_queued', '', 'A run is waiting for kakapo'], ['unmapped_exclusive', '', 'An exclusive run that names no host is active, so kakapo counts as in use'], ['new_reason', 'x', 'kakapo is in use by x']]) {
    i.SNAP.host_cleanup.kakapo = { ...idle(), in_use: true, in_use_reason: reason, in_use_holder: holder }; i.app.renderHost(); assert.ok(i.html.hostBody.includes(`role="status">${say}. Nothing is contacted`), reason);
  }
  i.SNAP.host_cleanup.kakapo = idle(); i.app.renderHost(); assert.match(i.html.hostBody, /data-act="host-go" data-fk="go" >/, 'free again: the buttons come back with the next snapshot');
  const j = makeApp({ host_cleanup: null }); tab(j, 'kakapo', REMOTE(), { in_use: true }); assert.match(await open(j, 'kakapo'), /role="status">kakapo is in use\. Nothing is contacted/, 'without the section, the host\'s own reply says it');
}

// ---- 8. Every way a host's cleanup can stand ----
{
  const c = makeApp({ host_cleanup: cleanup({ kakapo: { ...idle(), in_use: true, in_use_reason: 'exclusive_held', in_use_holder: 'claude job #10290' } }) });
  tab(c, 'kakapo', REMOTE()); await open(c, 'kakapo');
  const head = { host: 'kakapo', job_id: 10311, request_id: 'r', batch_id: BATCH, group: null, kinds: BOTH, scopes: BOTH, older_than_hours: 3, started_at: 'T1', finished_at: null };
  const step = (key, scope, status, x = {}) => ({ key, scope, status, removed_total: 0, freed_bytes: 0, kept_total: 0, failed_total: 0, ...x });
  const result = (status, x = {}) => ({ status, steps: [step('engine_scraps', 'scraps', 'ok', { removed_total: 243, freed_bytes: 384 * GIB, kept_total: 54 }), step('engine_build_caches', 'build_caches', 'ok', { removed_total: 2, freed_bytes: 41 * GIB, kept_total: 3 })],
    removed_containers: 31, removed_paths: 212, freed_bytes: 425 * GIB, kache_freed_bytes: 12 * GIB, kept_total: 57, kept_by_reason: [{ reason: 'within_grace_window', count: 41 }, { reason: 'active_peerswarm_job', count: 12 }, { reason: 'docker_mount', count: 4 }, { reason: 'x', count: 1 }],
    removed: Array.from({ length: 10 }, (_, i) => ({ path: `builds/wip-<i>${i}`, bytes: GIB, kind: 'scraps' })), removed_total: 245, failed: [], failed_total: 0, warnings: [], ...x });
  const show = (a, audit) => { const s = c.app.hostState('kakapo'); s.apply = a; if (audit) s.audit = audit; c.app.renderHost(); const b = c.html.hostBody; return b.slice(b.lastIndexOf('<div class="card">', b.indexOf('Recent removals'))).length ? b.slice(b.indexOf('</div></div>', b.indexOf('data-act="host-hours"')), b.indexOf('Recent removals')) : ''; };
  const card = (a) => { const b = show(a); const i = b.search(/<div class="card-t">(Last cleanup|Cleanup \w+)</); return i < 0 ? '' : b.slice(i); };
  assert.equal(card({ host: 'kakapo', state: 'never' }), '', 'never: no card');
  assert.match(card({ ...head, state: 'launching', job_id: null }), /Cleanup starting.*<pill info>starting<\/pill>.*The cleanup job is being started\./s);
  assert.match(card({ ...head, state: 'queued', group: null }), /Cleanup queued.*<pill >queued<\/pill><chip job 10311\/>.*Waiting to start\. You can leave this page/s);
  c.app.FLEET.batch = { batch_id: BATCH, state: 'running', hosts: [row('emu', 'running'), row('kiwi', 'queued'), { ...row('kakapo', 'queued'), group: 'sparks' }] };
  assert.match(card({ ...head, state: 'queued', group: 'sparks' }), /Waiting for its turn: the Sparks are cleaned one after another \(after kiwi\)\./);
  c.app.FLEET.batch = null; assert.match(card({ ...head, state: 'queued', group: 'sparks' }), /cleaned one after another\. You can leave/);
  assert.match(card({ ...head, state: 'running', result: null }), /Cleanup running.*<pill info>running<\/pill>.*Scraps first, then build caches\. Each thing is checked again just before it goes, and anything in use is kept\. You can leave this page/s);
  assert.match(card({ ...head, state: 'running', steps: [step('engine_scraps', 'scraps', 'ok'), step('native_scraps', 'scraps', 'running'), step('engine_build_caches', 'build_caches', 'not_run'), step('native_kache', 'build_caches', 'not_run')] }), /Scraps, worktrees, builds, task caches and scratch… step 2 of 4\./);
  for (const st of ['launching', 'queued', 'running']) { show({ ...head, state: st }); assert.match(c.html.hostBody, /data-act="host-pick" data-kind="scraps" data-fk="k-scraps" disabled/, `${st}: the choices wait`); }
  c.server.get['kakapo/gc/apply'] = { ...head, state: 'queued' }; c.app.hostLoad(); await settle(); assert.equal(c.timers.at(-1).ms, 3000, 'a waiting cleanup is followed too');
  let b = card({ ...head, state: 'ready', result: result('ok') });
  assert.match(b, /Last cleanup.*<pill good>finished<\/pill><chip job 10311\/>.*31 containers · 212 paths removed · 425 GiB freed<\/b><span>57 kept<\/span>/s);
  assert.match(b, /kache: 12 GiB of that\..*Kept: 41 used within the chosen time, 12 in use by a running job, 4 docker mount\./s);
  assert.match(text(b), /Scraps, containers and build leftovers : 243 removed · 384 GiB freed · 54 kept Build caches : 2 removed · 41 GiB freed · 3 kept/, 'one line per step');
  assert.match(b, /Removed<span class="ct">245<\/span>.*wip-&lt;i&gt;7.*and 237 more/s); assert.ok(!b.includes('wip-<i>') && !b.includes('wip-&lt;i&gt;8'), 'the first eight, as text');
  assert.match(b, /Started T1 ago · Scraps, Build Caches, untouched for 3 hours or more/);
  b = card({ ...head, state: 'ready', result: result('partial_error', { failed: [{ path: 'builds/x', error: 'Permission <denied>' }], failed_total: 7, warnings: ['1 container was kept.'] }) });
  assert.match(b, /<pill warn>partly failed<\/pill>.*<pill crit>7 failed<\/pill>.*color:var\(--crit\)"><span class="mono">builds\/x<\/span>: Permission &lt;denied&gt;.*color:var\(--warn\)">1 container was kept\./s);
  b = card({ ...head, state: 'ready', result: { status: 'unreachable', steps: [step('engine_scraps', 'scraps', 'unreachable'), step('engine_build_caches', 'build_caches', 'not_run')] } });
  assert.match(b, /<pill crit>unreachable<\/pill>.*kakapo could not be reached\. Nothing was removed\./s); assert.match(text(b), /Scraps, containers and build leftovers : the host could not be reached Build caches : not run, because scraps did not finish/);
  assert.match(card({ ...head, state: 'skipped', result: { status: 'skipped', skip_reason: 'exclusive_held', steps: [] } }), /<pill >skipped<\/pill>.*Skipped: kakapo is in use by claude job #10290\. Nothing was contacted or removed\. Try again when it is free\./s);
  assert.match(card({ ...head, state: 'skipped', result: { status: 'skipped', skip_reason: 'serving_lock_held', steps: [] } }), /Skipped: kakapo is in use by a serving run\. Nothing was contacted/, 'who holds it now is named only for the same reason');
  assert.match(card({ ...head, state: 'busy', job_id: 10302, result: { status: 'lock_busy', steps: [] } }), /<pill info>busy<\/pill><chip job 10302\/>.*Another cleanup is already running on kakapo\./s);
  b = card({ ...head, state: 'busy', result: { status: 'lock_busy', steps: [step('engine_scraps', 'scraps', 'ok', { removed_total: 180, freed_bytes: 300 * GIB }), step('native_scraps', 'scraps', 'lock_busy'), step('engine_build_caches', 'build_caches', 'not_run'), step('native_kache', 'build_caches', 'not_run')] } });
  assert.match(text(b), /Scraps, containers and build leftovers : 180 removed · 300 GiB freed Scraps, worktrees, builds, task caches and scratch : not run, another cleanup held the host Build caches : not run, because scraps did not finish kache : not run, because scraps did not finish/, 'stopped part-way: the step that stopped it, then what did not run');
  assert.match(card({ ...head, state: 'not_run' }), /<pill >not run<\/pill>.*The cleanup job was stopped before it reached kakapo\. Nothing was removed here\./s);
  assert.match(card({ ...head, state: 'unknown', result: null }), /<pill crit>unknown<\/pill><chip job 10311\/>.*The cleanup stopped before it reported\. Some things may have been removed\. Open the job; the full list is in the audit file on kakapo\./s);
  assert.match(card({ ...head, state: 'failed', result: { status: 'error', steps: [], warnings: ['The engine exited 2.'] } }), /<pill crit>failed<\/pill>.*The cleanup failed\. Nothing was removed\..*The engine exited 2\./s);
  assert.match(card({ ...head, state: 'failed', result: null }), /<pill crit>failed<\/pill>.*The cleanup job ended without a result\. Open the job to see why\./s);
  b = card({ ...head, state: 'failed', job_id: null, result: null });   // a record left at "launching" with no job after a restart
  assert.match(b, /<pill crit>failed<\/pill><\/div>.*The cleanup was not started\. Nothing was removed\./s); assert.doesNotMatch(b, /<chip job/);
  for (const a of [{ ...head, state: 'ready', result: null }, { ...head, state: 'ready', result: { status: 'lock_busy' } }, { ...head, state: 'tidied' }, { ...head, state: 'ready', result: { status: 'unknown' } }]) {
    b = card(a); assert.match(b, /<pill crit>unknown<\/pill>.*does not know.*Some things may have been removed/s, `never shown as clean: ${a.state}`); assert.doesNotMatch(b, /finished|0 removed/);
  }
  // After an unknown run the removals list says it may be incomplete.
  show({ ...head, state: 'unknown' }, { host: 'kakapo', rows: [{ time: 'T2', host: 'kakapo', path: 'builds/a', bytes: GIB, kind: 'scraps', actor: 'operator-ui', result: 'removed', forced: false }], incomplete_after_job: 10311 });
  assert.match(c.html.hostBody, /Recent removals.*This list may be incomplete after <chip job 10311\/>.*<tag>scraps<\/tag>.*1\.0 GiB.*operator-ui.*builds\/a/s);

  // A preview that ran the engine: a bounded summary. One of only the dashboard host's own kinds: every path, as before.
  const p = makeApp(); tab(p, 'kakapo', REMOTE(), { state: 'ready', job_id: 40, summary: { kinds: ['scraps'], older_than_hours: 3, generated_at: 'G', reclaimable_containers: 105, reclaimable_paths: 296, reclaimable_bytes: 412316860416, kache_reclaimable_bytes: 0, kept_total: 54,
    kept_by_reason: [{ reason: 'active_peerswarm_job', count: 12 }], candidates: Array.from({ length: 9 }, (_, i) => ({ path: `builds/wip-${i}`, bytes: GIB, kind: 'scraps', age_secs: 90000 * (i + 1) })), candidates_total: 401, warnings: ['w1'] } });
  p.ms = () => p.Date.now() - 60e3;
  b = await open(p, 'kakapo');
  assert.equal(p.app.hostState('kakapo').hours, 3, 'opens with the preview\'s age');
  assert.match(b, /Preview again.*105 containers · 296 paths · 384 GiB would be removed<\/b><pill >54 kept<\/pill>.*for what has been untouched for 3 hours or more.*Kept: 12 in use by a running job\..*w1.*Largest<span class="ct">401<\/span>.*builds\/wip-0.*1\.0 GiB.*Scraps.*25 h old.*builds\/wip-7.*8 d old.*and 393 more/s);
  assert.doesNotMatch(b, /wip-8/);
  p.app.ACT['host-pick']({ kind: 'build_caches' }); assert.match(p.html.hostBody, /The choices changed, or a cleanup ran, since the last preview/);
  const n = makeApp(); tab(n, 'raptor', RAPTOR, { state: 'ready', job_id: 40, plan: { host: 'raptor', generated_at: 'G', older_than_hours: 12, categories: { worktrees: [{ path: '/s/peerswarm.state/peers/agy/tasks/ergo', bytes: 22 * GIB, age: 6 * 86400, owner: 'agy/ergo', live: false, live_reasons: [] }], tmp: [] } } });
  n.ms = () => n.Date.now() - 60e3; b = await open(n, 'raptor');
  assert.match(b, /aria-pressed="true" data-act="host-pick" data-kind="worktrees".*aria-pressed="false" data-act="host-pick" data-kind="task-caches"/s, 'opens with the preview\'s scraps choices');
  assert.match(b, /1 path · 22 GiB would be removed.*Stale worktrees<span class="ct">1<\/span>.*peers\/agy\/tasks\/ergo/s);
}

// ---- 9. Storage on such a server: says when it is out of date, and does not measure a host in use ----
{
  const ready = { host: 'kakapo', supported: true, state: 'ready', job_id: 9, measured_at: 'M', duration_secs: 44, disk: { path: '~/caches', total_bytes: 916 * GIB, free_bytes: 212 * GIB },
    categories: [{ key: 'builds', label: 'Build folders', path: 'builds', bytes: 388 * GIB, entries: 2, group: true, newest_mtime: 'N', gc_kind: 'scraps', largest: [] }], stale: false };
  const c = makeApp(); c.ms = () => c.Date.now() - 60e3;
  const show = async (v) => { c.server.get['kakapo/storage'] = v; c.app.openHost('kakapo', 'storage'); await settle(); return c.html.hostBody; };
  let b = await show(ready);
  assert.match(b, /measured M ago · took 44s.*data-act="host-scan" >Refresh.*Build folders.*388 GiB.*data-act="host-tab" data-tab="clean">can be cleaned up ›/s); assert.doesNotMatch(b, /hdim|own host only/);
  b = await show({ ...ready, stale: true, stale_reason: 'cleanup_since' }); assert.match(b, /<pill warn>out of date after cleanup<\/pill>/); assert.match(b, /<div class="list hlist hdim">/);
  b = await show({ ...ready, stale: true, stale_reason: 'older_than_24h' }); assert.match(b, /<div class="list hlist hdim">/); assert.doesNotMatch(b, /after cleanup/);
  b = await show({ ...ready, state: 'skipped', skip_reason: 'exclusive_held' });
  assert.match(b, /<pill >not measured: in use<\/pill><span class="t3">measured M ago<\/span>.*Not measured while kakapo is in use\. The sizes below are from the last time it was\..*388 GiB/s);
  b = await show({ ...ready, state: 'unreachable' }); assert.match(b, /<pill crit>last measurement failed<\/pill><chip job 9\/>.*388 GiB/s);
  c.SNAP.host_cleanup.kakapo = { ...idle(), in_use: true, in_use_reason: 'exclusive_held', in_use_holder: 'claude job #10290' };
  b = await show(ready); assert.match(b, /data-act="host-scan" disabled>Refresh.*Not measured while kakapo is in use by claude job #10290\./s);
  b = await show({ host: 'kakapo', supported: true, state: 'never', job_id: null }); assert.match(b, /not measured yet.*data-act="host-scan" disabled>Measure.*Not measured while kakapo is in use by claude job #10290\.<\/div>/s);
  // Going from a Storage row to Clean up never chooses a build-cache chip.
  c.SNAP.host_cleanup.kakapo = idle(); tab(c, 'kakapo', REMOTE()); c.app.ACT['host-tab']({ tab: 'clean' }); await settle();
  assert.match(c.html.hostBody, /aria-pressed="false" data-act="host-pick" data-kind="build_caches"/);
}

// ---- 10. `host.cleanup.allow_busy` (TJ #18543): a host in use never turns a button off, and the card can skip busy hosts ----
{
  const BUSY = NEW.concat('host.cleanup.allow_busy');
  const held = { ...idle(), in_use: true, in_use_reason: 'exclusive_held', in_use_holder: 'claude job #10290' };
  const OKW = 'Live files, running containers and anything used recently stay protected. Disk activity may briefly affect running benchmarks.';
  // A host's Clean up tab: both buttons work, and one calm line says who is on the host and what stays protected.
  const i = makeApp({ caps: BUSY, host_cleanup: cleanup({ kakapo: held }) }); tab(i, 'kakapo', REMOTE());
  let b = await open(i, 'kakapo');
  assert.match(b, /data-act="host-go" data-fk="go" >Clean up<\/button><button class="btn" data-act="host-look" data-fk="look" >Preview</);
  assert.ok(b.includes(`<div class="t2" role="status">kakapo is in use by claude job #10290. Clean up and Preview still work. ${OKW}</div>`)); assert.doesNotMatch(b, /Try again when it is free|Nothing is contacted/);
  i.app.ACT['host-look'](); await settle(); assert.deepEqual(posts(i).map(x => x.url), ['/api/host/kakapo/gc/plan'], 'Preview is sent while the host is in use');
  await i.app.ACT['host-go'](); await settle();
  assert.equal(posts(i)[1].url, '/api/host/kakapo/gc/run'); assert.deepEqual(Object.keys(posts(i)[1].body).sort(), ['kinds', 'older_than_hours', 'request_id'], 'nothing new is sent for one host: the server always runs it');
  // Build caches still ask first, on a second press.
  const k = makeApp({ caps: BUSY, host_cleanup: cleanup({ kakapo: held }) }); tab(k, 'kakapo', REMOTE()); await open(k, 'kakapo');
  k.app.ACT['host-pick']({ kind: 'build_caches' }); await k.app.ACT['host-go']();
  assert.match(k.html.hostBody, /alertdialog/); assert.equal(posts(k).length, 0, 'the first press only asks');
  later(k, k.app.HOST_ASK_MS); await k.app.ACT['host-yes'](); await settle(); assert.equal(posts(k)[0].body.confirm, 'build_caches');
  // A cleanup already running on the host still turns both buttons off.
  const r = makeApp({ caps: BUSY, host_cleanup: cleanup({ kakapo: held }) }); tab(r, 'kakapo', REMOTE());
  r.server.get['kakapo/gc/apply'] = { host: 'kakapo', state: 'running', job_id: 10311, kinds: ['scraps'], scopes: ['scraps'], older_than_hours: 12, started_at: 'T1', result: null };
  b = await open(r, 'kakapo'); assert.match(b, /data-act="host-go" data-fk="go" disabled.*data-act="host-look" data-fk="look" disabled/s);
  await r.app.ACT['host-go'](); await settle(); assert.equal(posts(r).length, 0);
  r.server.get['kakapo/gc/apply'] = { host: 'kakapo', state: 'skipped', job_id: 10311, kinds: ['scraps'], scopes: ['scraps'], older_than_hours: 3, started_at: 'T1', finished_at: 'T2', result: { status: 'skipped', skip_reason: 'exclusive_held', steps: [] } };
  b = await open(r, 'kakapo'); assert.match(b, /Skipped: kakapo is in use by claude job #10290\. Nothing was contacted or removed\. Clean up on this page works while it is in use\./);
  // Storage: Measure and Refresh work, with the same kind of line.
  const ready = { host: 'kakapo', supported: true, state: 'ready', job_id: 9, measured_at: 'M', duration_secs: 44, disk: { path: '~/caches', total_bytes: 916 * GIB, free_bytes: 212 * GIB },
    categories: [{ key: 'builds', label: 'Build folders', path: 'builds', bytes: 388 * GIB, entries: 2, group: true, newest_mtime: 'N', gc_kind: 'scraps', largest: [] }], stale: false };
  const s = makeApp({ caps: BUSY, host_cleanup: cleanup({ kakapo: held }) }); s.ms = () => s.Date.now() - 60e3;
  const show = async (v) => { s.server.get['kakapo/storage'] = v; s.app.openHost('kakapo', 'storage'); await settle(); return s.html.hostBody; };
  b = await show(ready);
  assert.match(b, /data-act="host-scan" >Refresh.*role="status">kakapo is in use by claude job #10290\. Measuring still works: it only reads folder sizes and changes nothing\. Disk activity may briefly affect running benchmarks\.<\/div>/s); assert.doesNotMatch(b, /Not measured while/);
  b = await show({ host: 'kakapo', supported: true, state: 'never', job_id: null }); assert.match(b, /data-act="host-scan" >Measure/);
  s.app.ACT['host-scan'](); await settle(); assert.equal(posts(s)[0].url, '/api/host/kakapo/storage/refresh');
  s.SNAP.host_cleanup.kakapo = idle(); b = await show({ ...ready, state: 'skipped', skip_reason: 'exclusive_held' });
  assert.match(b, /<pill >not measured: in use<\/pill>.*kakapo was in use at the last try, so it was not measured\. The sizes below are from before that\./s); assert.match(b, /data-act="host-scan" >Refresh/);

  // The card: a switch, off on every visit; the copy counts the hosts; `skip_busy` is sent either way.
  const c = makeApp({ caps: BUSY, host_cleanup: cleanup({ dodo: { ...idle(), in_use: true, in_use_reason: 'serving_lock_held' }, rhea: held }) });
  c.server.get['hosts/cleanup'] = { state: 'never' };
  c.app.fleetDraw(); c.app.fleetSync(); await settle();
  let h = c.html.hostsFleet;
  assert.match(h, /<button class="sw hfsw" role="switch" aria-checked="false" data-act="fleet-skip" data-fk="skip" aria-describedby="fleetSkipD" ><span>Skip busy hosts<\/span>/);
  assert.ok(text(h).includes(`All 10 hosts will be cleaned, including 2 in use now (dodo and rhea). On a host in use, live files, running containers and anything used recently stay protected. Disk activity may briefly affect running benchmarks. Clean up`)); assert.doesNotMatch(h, /Hosts in use are skipped/);
  assert.ok(h.indexOf('data-act="fleet-skip"') < h.indexOf('data-act="fleet-run"'), 'the switch comes before the button');
  c.app.ACT['fleet-run'](); h = c.html.hostsFleet; assert.doesNotMatch(h, /fleetSkipD|All 10 hosts will be cleaned/, 'the question takes the line\'s place: it says the same');
  assert.ok(text(h).includes(`Clean up scraps on 10 hosts? Stale containers, build leftovers, old worktrees and scratch untouched for 3 hours. dodo and rhea are in use and will be cleaned too. ${OKW} Cancel Clean up`));
  c.app.ACT['fleet-skip'](); h = c.html.hostsFleet;
  assert.doesNotMatch(h, /alertdialog/, 'changing the switch takes the question away'); assert.match(h, /role="switch" aria-checked="true"/);
  assert.ok(text(h).includes('8 of 10 hosts will be cleaned. 2 in use now will be skipped: dodo and rhea. Clean up'));
  c.app.ACT['fleet-run'](); assert.ok(text(c.html.hostsFleet).includes('Clean up scraps on 8 of 10 hosts? Stale containers, build leftovers, old worktrees and scratch untouched for 3 hours. dodo and rhea will be skipped (in use). Cancel Clean up'));
  later(c, c.app.HOST_ASK_MS);
  c.server.post = (url, body) => ({ status: 200, body: { batch_id: BATCH, scopes: body.scopes, older_than_hours: 3, started_at: 'T0', already_received: false, hosts: [{ host: 'raptor', state: 'queued', job_id: 10310 }, { host: 'rhea', state: 'skipped', reason: 'exclusive_held' }] } });
  c.server.get['hosts/cleanup'] = { batch_id: BATCH, scopes: ['scraps'], older_than_hours: 3, started_at: 'T0', state: 'running', skip_busy: true, hosts: [row('raptor', 'running', { job_id: 10310 }), row('rhea', 'skipped', { reason: 'exclusive_held' })] };
  await c.app.ACT['fleet-go'](); await settle();
  assert.deepEqual(Object.keys(posts(c)[0].body).sort(), ['older_than_hours', 'request_id', 'scopes', 'skip_busy']); assert.equal(posts(c)[0].body.skip_busy, true);
  h = c.html.hostsFleet;
  assert.match(h, /role="switch" aria-checked="true" data-act="fleet-skip" data-fk="skip" disabled/, 'while it runs the switch shows what the batch was started with, and is off');
  assert.match(text(h), /Scraps · untouched 3 hours · started T0 ago · busy hosts skipped 0 of 2 hosts done · 1 skipped/);
  c.app.ACT['fleet-skip'](); assert.match(c.html.hostsFleet, /aria-checked="true"/, 'and cannot be changed');
  // A batch someone else started without skipping: the running card says so whatever this page had chosen.
  c.server.get['hosts/cleanup'] = { ...c.server.get['hosts/cleanup'], skip_busy: false }; c.timers.at(-1).fn(); await settle();
  assert.match(c.html.hostsFleet, /role="switch" aria-checked="false"[^>]*disabled/); assert.match(text(c.html.hostsFleet), /· busy hosts included/);
  // Finished: the words stay with the rows, and the switch is this visit's own again. A new visit starts with it off.
  c.server.get['hosts/cleanup'] = { ...c.server.get['hosts/cleanup'], state: 'finished', skip_busy: true, hosts: [row('raptor', 'ok', { job_id: 10310 }), row('rhea', 'skipped', { reason: 'exclusive_held' })] }; c.timers.at(-1).fn(); await settle();
  h = c.html.hostsFleet; assert.match(text(h), /· busy hosts skipped 1 of 2 hosts done · 1 skipped/); assert.match(h, /role="switch" aria-checked="true" data-act="fleet-skip" data-fk="skip" aria-describedby="fleetSkipD" >/);
  c.app.fleetVisit(); assert.equal(c.app.FLEET.skipBusy, false); assert.match(c.app.fleetCard(), /role="switch" aria-checked="false"/);
  // Off is sent as false, never left out.
  const d = makeApp({ caps: BUSY }); d.server.get['hosts/cleanup'] = { state: 'never' }; d.app.fleetDraw(); d.app.fleetSync(); await settle();
  assert.ok(text(d.html.hostsFleet).includes('All 10 hosts will be cleaned. On a host in use, live files'));
  d.app.ACT['fleet-skip'](); assert.ok(text(d.html.hostsFleet).includes('All 10 hosts are free now. A host that is in use when the cleanup starts is skipped.')); d.app.ACT['fleet-skip']();
  d.server.post = (url, body) => ({ status: 200, body: { batch_id: BATCH, scopes: body.scopes, older_than_hours: 3, started_at: 'T0', already_received: false, hosts: [{ host: 'raptor', state: 'queued', job_id: 10310 }] } });
  d.server.get['hosts/cleanup'] = { status: 502, body: null };   // the read after the press fails: what the press said stays
  d.app.ACT['fleet-run'](); later(d, d.app.HOST_ASK_MS); await d.app.ACT['fleet-go'](); await settle();
  assert.equal(posts(d)[0].body.skip_busy, false); assert.match(text(d.app.fleetCard()), /· busy hosts included/, 'said from the press until the server\'s own word arrives');
  // A batch from before the server knew the word says nothing about it.
  d.app.FLEET.batch = { batch_id: BATCH, scopes: ['scraps'], older_than_hours: 3, started_at: 'T0', state: 'finished', hosts: [row('raptor', 'ok')] }; assert.doesNotMatch(d.app.fleetCard(), /busy hosts (skipped|included)/);
  // Without the capability: no switch, the old words, and `skip_busy` is never sent.
  const o = makeApp({ host_cleanup: cleanup({ rhea: held }) }); o.server.get['hosts/cleanup'] = { state: 'never' }; o.app.fleetDraw(); o.app.fleetSync(); await settle();
  assert.doesNotMatch(o.html.hostsFleet, /fleet-skip|role="switch"|will be cleaned/); assert.match(o.html.hostsFleet, /<div class="t3">Hosts in use are skipped\.<\/div>/);
  o.app.ACT['fleet-skip'](); assert.equal(o.app.FLEET.skipBusy, false);
  o.server.post = d.server.post; o.app.ACT['fleet-run'](); later(o, o.app.HOST_ASK_MS); await o.app.ACT['fleet-go'](); await settle();
  assert.ok(!('skip_busy' in posts(o)[0].body));
}

console.log('dashboard_host_cleanup: ok');
