// Dashboard traffic (item #528): reading only what changed, older closed work, chart series, and the service
// worker's cached-first shell. Runs the real functions from src/dashboard.html and src/sw.js in node:vm, with
// made-up data. Every case runs even if another one fails.
import assert from 'node:assert/strict';
import { readFileSync } from 'node:fs';
import vm from 'node:vm';

const page = readFileSync(new URL('../src/dashboard.html', import.meta.url), 'utf8');
const swSrc = readFileSync(new URL('../src/sw.js', import.meta.url), 'utf8');
function cut(a, b) {
  const s = page.indexOf(a), e = page.indexOf(b, s);
  assert.ok(s >= 0 && e > s, `anchor not found: ${a} .. ${b}`);
  return page.slice(s, e);
}
const code = [
  cut('const SNAPSHOT_URL =', 'let SSE_SEQ = 0;'),
  cut('let SSE_SEQ = 0;', '// ---------- Answering asks:'),
  cut('function applySnapshot(snap, opts = {}) {', 'function disconnectSse()'),
  cut('let SNAP_SAVED = null,', '// A backgrounded phone should not hold'),
].join('\n');

const RUN = 'aaaaaaaaaaaa', H1 = '1111111111111111', H2 = '2222222222222222', H3 = '3333333333333333';
const NEW = ['stream.notice', 'snapshot.etag', 'snapshot.since', 'snapshot.bounded', 'series'];
const settle = () => new Promise((r) => setImmediate(() => setImmediate(r)));
const snap = (hash, n, more = {}) => ({ snapshot_hash: hash, snapshot_id: `${RUN}:${n}`, server_time: '2026-12-09T03:00:00Z', capabilities: NEW, mail: [], events: [], milestones: [], peers: [{ id: 'claude' }], items: [], merges: [], ...more });

function app(shown = null, { cached = false, caps } = {}) {
  if (shown && caps) shown.capabilities = caps;
  const gets = [], streams = [], count = { draw: 0, conn: 0, work: 0, tab: 0, recheck: 0 }, toasts = [], nop = () => {};
  const ctx = vm.createContext({
    EventSource: class { constructor(url) { this.url = url; this.on = {}; streams.push(this); } addEventListener(ev, fn) { this.on[ev] = fn; } close() {} },
    document: { hidden: false, body: { dataset: {} } }, navigator: { onLine: true }, console: { warn: nop },
    setTimeout: nop, clearTimeout: nop, encodeURIComponent,
    AUTH: { lockAll: false, locked: false, locking: false, legacy: true, lastMint: 0, session: false, gen: 1 }, isUnlocked: () => ctx.UNLOCKED !== false, window: { caches: true }, Response,
    recheckAuthAfterReconnect: () => { count.recheck++; },
    CONN: 'connecting', SNAP: shown, SNAP_AT: shown ? 1 : 0, SNAP_FROM_CACHE: cached,
    SHOW_CLOSED_MILESTONES: false, MODE: 'live', SEEN_MAIL_IDS: new Set(), SEEN_EVENT_IDS: new Set(),
    UI: { tab: 'now', seg: { swarm: 'peers' } }, SSE_PANE_SEQ: 0, CHAT: {}, CHAT_PEER: null, BOARD_SHOWN: {}, MERGES_SHOWN: 30,
    isMilestoneClosed: () => false, getSummary: () => null, setTicker: nop, spawnPacket: nop, spawnRipple: nop,
    renderAll: () => { count.draw++; }, renderConn: () => { count.conn++; }, renderWork: () => { count.work++; }, renderTab: () => { count.tab++; },
    updateAuthBar: nop, applyRoute: nop, mapVisibilityChanged: nop, updateLeaseCountdowns: nop, updateConsoleFreshness: nop, applyPanesPayload: nop,
    toast: (t, o) => toasts.push([t, o]), esc: (x) => String(x), fromSwCache: (r) => r.sw === true,
    cap: (name) => !!ctx.SNAP && Array.isArray(ctx.SNAP.capabilities) && ctx.SNAP.capabilities.includes(name),
    // api(url, opts): the test answers each read by hand. reply(status, body, headers)
    api: (url, opts) => new Promise((r) => gets.push({ url, opts, reply: (status, body, headers = {}) => { r({ ok: status >= 200 && status < 300, status, json: async () => body, headers: { get: (k) => headers[k] ?? null } }); return settle(); } })),
  });
  vm.runInContext(code, ctx);
  const run = (s) => vm.runInContext(s, ctx);
  return {
    ctx, gets, streams, count, toasts, run,
    read: () => { run('refreshSnapshot()'); return gets[gets.length - 1]; },
    open: () => { run('connectSse()'); return streams[streams.length - 1]; },
    tick: (es, hash, n, more = {}) => es.on.tick({ data: JSON.stringify({ server_time: '2026-12-09T03:00:09Z', snapshot_hash: hash, snapshot_id: `${RUN}:${n}`, ...more }) }),
    get snap() { return run('SNAP'); }, get state() { return run('({ CONN, SNAP_FROM_CACHE, SNAP_AT })'); },
  };
}

let failed = 0, ran = 0;
async function test(name, fn) {
  ran++;
  try { await fn(); console.log('ok   ' + name); } catch (e) { failed++; console.log('FAIL ' + name + '\n     ' + String(e && e.stack || e).split('\n').slice(0, 4).join('\n     ')); }
}

// ---------- what is asked ----------
await test('nothing on screen: the plain bounded read', async () => {
  const a = app(); const g = a.read();
  assert.equal(g.url, '/api/snapshot?slim=1&bounded=1'); assert.equal(g.opts, undefined);
  await g.reply(200, snap(H1, 1)); assert.equal(a.snap.snapshot_hash, H1); assert.equal(a.count.draw, 1);
});
await test('a server with since: the read names the hash on screen', async () => {
  const a = app(snap(H1, 1)); const g = a.read();
  assert.equal(g.url, `/api/snapshot?slim=1&bounded=1&since=${H1}`); assert.equal(g.opts, undefined);
});
await test('a server with only ETags: the same read, with If-None-Match', async () => {
  const a = app(snap(H1, 1), { caps: ['snapshot.etag'] }); const g = a.read();
  assert.equal(g.url, '/api/snapshot?slim=1&bounded=1'); assert.deepEqual(JSON.parse(JSON.stringify(g.opts)), { headers: { 'If-None-Match': `W/"${H1}"` } });
});
await test('an older server, or a hash that is not 16 hex: today\'s read, nothing added', async () => {
  for (const s of [snap(H1, 1, { capabilities: ['stream.tick'] }), snap('h-old', 1), snap(undefined, 1)]) {
    const g = app(s).read(); assert.equal(g.url, '/api/snapshot?slim=1&bounded=1'); assert.equal(g.opts, undefined);
  }
});

// ---------- what comes back ----------
await test('304: nothing is replaced or redrawn; the connection is live', async () => {
  const a = app(snap(H1, 1)); const before = a.snap;
  await a.read().reply(304, null);
  assert.equal(a.snap, before); assert.equal(a.count.draw, 0); assert.equal(a.count.conn, 1); assert.equal(a.state.CONN, 'live'); assert.ok(a.state.SNAP_AT > 1);
});
await test('304 for a saved copy: it becomes live data (one redraw), with no body read', async () => {
  const a = app(snap(H1, 1), { cached: true });
  await a.read().reply(304, null);
  assert.equal(a.state.SNAP_FROM_CACHE, false); assert.equal(a.count.draw, 1); assert.equal(a.snap.snapshot_hash, H1);
});
await test('304 for a hash that is no longer on screen changes nothing', async () => {
  const a = app(snap(H1, 1)); const g = a.read();
  a.run(`SNAP = ${JSON.stringify(snap(H2, 2))}; SNAP_AT = 5`);
  await g.reply(304, null);
  assert.equal(a.snap.snapshot_hash, H2); assert.equal(a.state.SNAP_AT, 5); assert.equal(a.count.conn, 0);
});
await test('changed sections are merged: named keys replaced, removed keys gone, the rest kept as they were', async () => {
  const a = app(snap(H1, 1, { peers: [{ id: 'claude', status: 'idle' }], operator_asks: [], ocr: { enabled: true }, colab: { on: 1 } })); const keptMail = a.snap.mail;
  await a.read().reply(200, { partial: true, base_hash: H1, snapshot_hash: H2, snapshot_id: `${RUN}:4`, server_time: '2026-12-09T03:00:04Z', rev: 2, changed: ['peers', 'operator_asks'], removed: ['colab'],
    data: { peers: [{ id: 'claude', status: 'busy' }], operator_asks: [{ id: 7 }] } });
  const s = a.snap;
  assert.equal(s.snapshot_hash, H2); assert.equal(s.snapshot_id, `${RUN}:4`); assert.equal(s.server_time, '2026-12-09T03:00:04Z');
  assert.equal(s.peers[0].status, 'busy'); assert.equal(s.operator_asks[0].id, 7); assert.equal('colab' in s, false);
  assert.equal(s.mail, keptMail); assert.equal(s.ocr.enabled, true); assert.equal('partial' in s, false); assert.equal('data' in s, false);
  assert.equal(a.count.draw, 1);
  assert.equal(a.read().url, `/api/snapshot?slim=1&bounded=1&since=${H2}`);   // the next read starts from the merged one
});
await test('patch: entries of a map section are set, replaced and (null) deleted; a missing type is made; everything else is kept', async () => {
  const sums = { item: { 1: { s: 'a' }, 2: { s: 'b' } }, peer: { agy: { s: 'busy' } }, job: { 9: { s: 'j' } } };
  const a = app(snap(H1, 1, { summaries: sums })); const before = a.snap, keptJob = before.summaries.job, keptOne = before.summaries.item[1];
  await a.read().reply(200, { partial: true, base_hash: H1, snapshot_hash: H2, snapshot_id: `${RUN}:2`, server_time: 't2', rev: 2, changed: ['summaries'], removed: [], data: {},
    patch: { summaries: { item: { 3: { s: 'c' }, 2: null, 404: null }, peer: { agy: { s: 'idle' } }, thread: { 7: { s: 'new type' } } } } });
  const s = a.snap.summaries;
  assert.deepEqual(JSON.parse(JSON.stringify(s)), { item: { 1: { s: 'a' }, 3: { s: 'c' } }, peer: { agy: { s: 'idle' } }, job: { 9: { s: 'j' } }, thread: { 7: { s: 'new type' } } });
  assert.equal(s.job, keptJob, 'an untouched type is the same object'); assert.equal(s.item[1], keptOne, 'an untouched entry is the same object');
  assert.equal(a.snap.snapshot_hash, H2); assert.equal(a.count.draw, 1);
  assert.deepEqual(JSON.parse(JSON.stringify(before.summaries.item)), { 1: { s: 'a' }, 2: { s: 'b' } }, 'the snapshot that was on screen is not changed in place');
  assert.equal(before.summaries.peer.agy.s, 'busy');
});
await test('patch: an empty patch changes nothing; a section also sent whole wins; a patch for a section the page lacks makes it', async () => {
  const a = app(snap(H1, 1, { summaries: { item: { 1: { s: 'a' } } } })); const same = a.snap.summaries;
  await a.read().reply(200, { partial: true, base_hash: H1, snapshot_hash: H2, snapshot_id: `${RUN}:2`, server_time: 't', changed: ['peers'], removed: [], data: { peers: [] }, patch: {} });
  assert.equal(a.snap.summaries, same); assert.equal(a.snap.snapshot_hash, H2);
  await a.read().reply(200, { partial: true, base_hash: H2, snapshot_hash: H3, snapshot_id: `${RUN}:3`, server_time: 't', changed: ['summaries'], removed: [], data: { summaries: { item: { 5: { s: 'whole' } } } }, patch: { summaries: { item: { 6: { s: 'ignored' } } } } });
  assert.deepEqual(JSON.parse(JSON.stringify(a.snap.summaries)), { item: { 5: { s: 'whole' } } });
  const b = app(snap(H1, 1));
  await b.read().reply(200, { partial: true, base_hash: H1, snapshot_hash: H2, snapshot_id: `${RUN}:2`, server_time: 't', changed: ['summaries'], removed: [], data: {}, patch: { summaries: { item: { 1: { s: 'a' }, 2: null } } } });
  assert.deepEqual(JSON.parse(JSON.stringify(b.snap.summaries)), { item: { 1: { s: 'a' } } });
});
await test('patch: malformed parts and "__proto__" keys are skipped without touching the rest', async () => {
  const a = app(snap(H1, 1, { summaries: { item: { 1: { s: 'a' } } } }));
  await a.read().reply(200, JSON.parse(`{"partial":true,"base_hash":"${H1}","snapshot_hash":"${H2}","snapshot_id":"${RUN}:2","server_time":"t","removed":[],"data":{},
    "patch":{"__proto__":{"x":{"y":1}},"mail":[1,2],"events":"no","summaries":{"__proto__":{"polluted":1},"peer":"no","job":[1],"item":{"__proto__":{"polluted":1},"2":{"s":"b"}}}}}`));
  assert.deepEqual(JSON.parse(JSON.stringify(a.snap.summaries)), { item: { 1: { s: 'a' }, 2: { s: 'b' } } });
  assert.equal(a.run('({}).polluted === undefined && ({}).x === undefined && Object.getPrototypeOf(SNAP.summaries) === Object.prototype && Object.getPrototypeOf(SNAP.summaries.item) === Object.prototype'), true);
  assert.deepEqual(JSON.parse(JSON.stringify(a.snap.mail)), []); assert.equal(a.snap.snapshot_hash, H2);
});
await test('patch: a partial for another base applies none of its patch', async () => {
  const a = app(snap(H1, 1, { summaries: { item: { 1: { s: 'a' } } } })); const g = a.read();
  a.run(`SNAP = ${JSON.stringify(snap(H2, 2, { summaries: { item: { 1: { s: 'a' } } } }))}`);
  await g.reply(200, { partial: true, base_hash: H1, snapshot_hash: H3, snapshot_id: `${RUN}:3`, server_time: 't', changed: ['summaries'], removed: [], data: {}, patch: { summaries: { item: { 1: null } } } });
  assert.equal(a.snap.snapshot_hash, H2); assert.equal(a.snap.summaries.item[1].s, 'a'); assert.equal(a.gets.length, 2);
});
await test('a partial made from another snapshot is not applied: the page asks again, from what it shows', async () => {
  const a = app(snap(H1, 1)); const g = a.read();
  a.run(`SNAP = ${JSON.stringify(snap(H2, 2))}`);
  await g.reply(200, { partial: true, base_hash: H1, snapshot_hash: H3, snapshot_id: `${RUN}:3`, server_time: 'x', changed: ['peers'], removed: [], data: { peers: [] } });
  assert.equal(a.snap.snapshot_hash, H2); assert.equal(a.gets.length, 2); assert.equal(a.gets[1].url, `/api/snapshot?slim=1&bounded=1&since=${H2}`);
  await a.gets[1].reply(200, { partial: true, base_hash: H2, snapshot_hash: H3, snapshot_id: `${RUN}:3`, server_time: 'x', changed: ['peers'], removed: [], data: { peers: [{ id: 'agy' }] } });
  assert.equal(a.snap.snapshot_hash, H3); assert.equal(a.snap.peers[0].id, 'agy');
  const b = app(snap(H1, 1)); const g1 = b.read(); b.run(`SNAP = ${JSON.stringify(snap(H2, 2))}`);
  await g1.reply(200, { partial: true, base_hash: H1, snapshot_hash: H3, snapshot_id: `${RUN}:3`, data: {} });
  await b.gets[1].reply(200, { partial: true, base_hash: H1, snapshot_hash: H3, snapshot_id: `${RUN}:3`, data: {} });
  assert.equal(b.gets.length, 2, 'at most two reads for one refresh'); assert.equal(b.snap.snapshot_hash, H2);
});
await test('a partial from before the build on screen is dropped (same order rule as a whole snapshot)', async () => {
  const a = app(snap(H1, 9)); const g = a.read();
  await g.reply(200, { partial: true, base_hash: H1, snapshot_hash: H2, snapshot_id: `${RUN}:8`, server_time: 'x', changed: ['peers'], removed: [], data: { peers: [] } });
  assert.equal(a.snap.snapshot_hash, H1); assert.equal(a.count.draw, 0);
});
await test('since unknown to the server: the whole snapshot it sends is applied as usual', async () => {
  const a = app(snap(H1, 1));
  await a.read().reply(200, snap(H2, 2, { items: [{ id: 1, status: 'open' }] }));
  assert.equal(a.snap.snapshot_hash, H2); assert.equal(a.snap.items.length, 1);
});
await test('a "__proto__" key in a partial cannot change the snapshot object', async () => {
  const a = app(snap(H1, 1));
  await a.read().reply(200, JSON.parse(`{"partial":true,"base_hash":"${H1}","snapshot_hash":"${H2}","snapshot_id":"${RUN}:2","server_time":"x","removed":[],"data":{"__proto__":{"polluted":1},"peers":[]}}`));
  assert.equal(a.snap.snapshot_hash, H2); assert.equal(a.snap.polluted, undefined); assert.equal(a.run('Object.getPrototypeOf(SNAP) === Object.prototype && ({}).polluted === undefined'), true);
});

// ---------- the notice stream ----------
await test('the stream is opened for the same shape as the reads', async () => {
  const a = app(snap(H1, 1)); assert.equal(a.open().url, '/api/stream?slim=1&hb=1&bounded=1');
});
await test('a notice with the hash on screen never reads; one with another hash reads what changed since', async () => {
  const a = app(snap(H1, 1)); const es = a.open();
  for (let i = 2; i < 12; i++) a.tick(es, H1, i, { rev: 1, base_hash: H1, changed: [] });
  assert.equal(a.gets.length, 0); assert.equal(a.count.draw, 0); assert.equal(a.state.CONN, 'live');
  a.tick(es, H2, 12, { rev: 2, base_hash: H1, changed: ['peers'] });
  assert.equal(a.gets.length, 1); assert.equal(a.gets[0].url, `/api/snapshot?slim=1&bounded=1&since=${H1}`);
  a.tick(es, H2, 13, { rev: 2, base_hash: H2, changed: [] });
  assert.equal(a.gets.length, 1, 'one read at a time');
});
await test('a notice whose hash is the saved copy\'s: the copy is live at once, and nothing is read', async () => {
  const a = app(snap(H1, 1), { cached: true }); const es = a.open();
  a.tick(es, H1, 5, { rev: 1, base_hash: null, changed: null });
  assert.equal(a.gets.length, 0); assert.equal(a.state.SNAP_FROM_CACHE, false); assert.equal(a.state.CONN, 'live'); assert.equal(a.count.draw, 1);
});
await test('a notice-only stream with nothing on screen reads the whole snapshot once', async () => {
  const a = app(); const es = a.open();
  a.tick(es, H1, 1, { rev: 1, base_hash: null, changed: null }); a.tick(es, H1, 2, { rev: 1, base_hash: H1, changed: [] });
  assert.equal(a.gets.length, 1); assert.equal(a.gets[0].url, '/api/snapshot?slim=1&bounded=1');
});

// ---------- older closed work ----------
const item = (id, status, at) => ({ id, status, title: 't' + id, updated_at: at });
const bounded = (hash, n, items, next) => snap(hash, n, { items, history: { items: { closed_total: 9, closed_included: items.filter((i) => i.status === 'done').length, next_before: next }, merges: { closed_total: 0, closed_included: 0, next_before: null } } });
await test('nothing loaded: a snapshot is used exactly as it came', async () => {
  const a = app(bounded(H1, 1, [item(9, 'open', 'c'), item(8, 'done', 'b')], 'b~8'));
  const s2 = bounded(H2, 2, [item(9, 'open', 'c'), item(10, 'done', 'd')], 'd~10');
  await a.read().reply(200, s2);
  assert.deepEqual(a.snap.items.map((i) => i.id), [9, 10]); assert.equal(a.run('histNext("items")'), 'd~10');
});
await test('"Load older" pages from the snapshot\'s cursor, then from each reply\'s; rows and their summaries are kept', async () => {
  const a = app(bounded(H1, 1, [item(9, 'open', 'c'), item(8, 'done', 'b')], 'b~8'));
  assert.match(a.run('olderBtn("items", "k")'), /data-act="load-older" data-kind="items" data-k="k" >Load older closed items \(8 more\)</);
  a.run('loadHistory("items", "k")'); await settle();
  assert.equal(a.gets[0].url, '/api/history?kind=items&before=b~8&limit=50'); assert.match(a.run('olderBtn("items", "k")'), /disabled>Loading…</);
  a.run('loadHistory("items", "k")'); assert.equal(a.gets.length, 1, 'one page at a time');
  await a.gets[0].reply(200, { kind: 'items', rows: [item(7, 'done', 'a7'), item(6, 'cancelled', 'a6')], summaries: { item: { 7: { summary: 's7' } } }, next_before: 'a6~6' });
  assert.deepEqual(a.snap.items.map((i) => [i.id, !!i.older]), [[9, false], [8, false], [7, true], [6, true]]);
  assert.equal(a.run('HIST.sums.item[7].summary'), 's7'); assert.equal(a.run('BOARD_SHOWN.k'), 42); assert.equal(a.run('histNext("items")'), 'a6~6');
  assert.match(a.run('olderBtn("items", "k")'), /\(6 more\)/);
  a.run('loadHistory("items", "k")'); await settle(); assert.equal(a.gets[1].url, '/api/history?kind=items&before=a6~6&limit=50');
  await a.gets[1].reply(200, { kind: 'items', rows: [item(5, 'done', 'a5')], summaries: {}, next_before: null });
  assert.equal(a.run('histNext("items")'), null); assert.equal(a.run('olderBtn("items", "k")'), '', 'at the end the button is gone');
});
await test('loaded rows stay through whole snapshots and partials; the snapshot\'s own copy of a row wins; a row that leaves it is kept', async () => {
  const a = app(bounded(H1, 1, [item(9, 'open', 'c'), item(8, 'done', 'b')], 'b~8'));
  a.run('loadHistory("items", "")'); await settle();
  await a.gets[0].reply(200, { kind: 'items', rows: [item(7, 'done', 'a7'), item(6, 'done', 'a6')], next_before: 'a6~6' });
  // a partial without items: the list is untouched
  await a.read().reply(200, { partial: true, base_hash: H1, snapshot_hash: H2, snapshot_id: `${RUN}:2`, server_time: 'x', changed: ['peers'], removed: [], data: { peers: [] } });
  assert.deepEqual(a.snap.items.map((i) => i.id), [9, 8, 7, 6]);
  // a partial with items: 7 was reopened (now the snapshot's own row), 9 closed and pushed 8 out of the newest ones
  await a.read().reply(200, { partial: true, base_hash: H2, snapshot_hash: H3, snapshot_id: `${RUN}:3`, server_time: 'x', changed: ['items'], removed: [], data: { items: [item(9, 'done', 'e'), item(7, 'open', 'f')] } });
  assert.deepEqual(a.snap.items.map((i) => [i.id, i.status, !!i.older]), [[9, 'done', false], [7, 'open', false], [6, 'done', true], [8, 'done', true]]);
  // what is saved for the next open is the server's own list
  assert.deepEqual(a.run('withoutHistory(SNAP)').items.map((i) => i.id), [9, 7]); assert.equal(a.snap.items.length, 4);
});
await test('a closed row that leaves the snapshot while the FIRST older page is still on its way is kept (it is newer than the cursor)', async () => {
  const a = app(bounded(H1, 1, [item(9, 'open', 'c'), item(8, 'done', 'b')], 'b~8'));
  a.run('loadHistory("items", "")'); await settle(); assert.equal(a.gets[0].url, '/api/history?kind=items&before=b~8&limit=50');
  // before the page arrives: 9 closes and pushes 8 out of the snapshot's newest closed rows
  await a.read().reply(200, { partial: true, base_hash: H1, snapshot_hash: H2, snapshot_id: `${RUN}:2`, server_time: 'x', changed: ['items'], removed: [], data: { items: [item(9, 'done', 'e')] }, patch: {} });
  assert.deepEqual(a.snap.items.map((i) => [i.id, !!i.older]), [[9, false], [8, true]]);
  await a.gets[0].reply(200, { kind: 'items', rows: [item(7, 'done', 'a7')], next_before: null });
  assert.deepEqual(a.snap.items.map((i) => i.id).sort(), [7, 8, 9]); assert.equal(a.run('histNext("items")'), null);
});
await test('a failed page says so, offers Retry, and loses nothing', async () => {
  const a = app(bounded(H1, 1, [item(8, 'done', 'b')], 'b~8'));
  a.run('loadHistory("items", "k")'); await settle(); await a.gets[0].reply(500, {});
  assert.equal(a.toasts.length, 1); assert.match(a.toasts[0][0], /Older items could not be loaded/); assert.equal(a.toasts[0][1].action, 'Retry');
  assert.equal(a.run('histNext("items")'), 'b~8'); assert.match(a.run('olderBtn("items", "k")'), /Load older closed items/);
});
await test('an older server (no bounded capability, no history): no button, and nothing is asked', async () => {
  const a = app(snap(H1, 1, { capabilities: ['stream.tick'], items: [item(8, 'done', 'b')] }));
  assert.equal(a.run('olderBtn("items", "k")'), ''); a.run('loadHistory("items", "k")'); await settle(); assert.equal(a.gets.length, 0);
});

// ---------- chart series ----------
await test('charts read /api/series, keep its ETag, and an unchanged read is a 304 that keeps the data', async () => {
  const a = app(snap(H1, 1)); a.run('loadSeries()'); await settle();
  assert.equal(a.gets[0].url, '/api/series'); assert.equal(a.gets[0].opts, undefined);
  await a.gets[0].reply(200, { server_time: 't', token_series: [1, 2], gpu_series: [3], gpu_history_series: [4] }, { ETag: 'W/"abc"' });
  assert.deepEqual(JSON.parse(JSON.stringify(a.run('[SERIES.token_series, SERIES.gpu_series, SERIES.gpu_history_series, SERIES.etag]'))), [[1, 2], [3], [4], 'W/"abc"']); assert.equal(a.count.tab, 1);
  a.run('SERIES.at = 0; loadSeries()'); await settle();
  assert.deepEqual(JSON.parse(JSON.stringify(a.gets[1].opts)), { headers: { 'If-None-Match': 'W/"abc"' } });
  await a.gets[1].reply(304, null);
  assert.deepEqual(JSON.parse(JSON.stringify(a.run('SERIES.token_series'))), [1, 2]); assert.ok(a.run('SERIES.at') > 0); assert.equal(a.run('SERIES.busy'), false); assert.equal(a.count.tab, 1);
});
await test('no series capability, or a 404: the snapshot with series, as before', async () => {
  const a = app(snap(H1, 1, { capabilities: ['stream.tick'] })); a.run('loadSeries()'); await settle();
  assert.equal(a.gets[0].url, '/api/snapshot?slim=1&series=1');
  const b = app(snap(H1, 1)); b.run('loadSeries()'); await settle(); await b.gets[0].reply(404, {});
  assert.equal(b.gets[1].url, '/api/snapshot?slim=1&series=1'); await b.gets[1].reply(200, { token_series: [9], gpu_series: [] });
  assert.deepEqual(JSON.parse(JSON.stringify(b.run('SERIES.token_series'))), [9]);
  b.run('SERIES.at = 0; loadSeries()'); await settle(); assert.equal(b.gets[2].url, '/api/snapshot?slim=1&series=1', 'the missing endpoint is not asked again');
});

await test('a series reply whose body cannot be read leaves the old data AND its ETag: the retry is not answered 304 for data the page lacks', async () => {
  const a = app(snap(H1, 1)); a.run('loadSeries()'); await settle();
  await a.gets[0].reply(200, { token_series: [1], gpu_series: [] }, { ETag: 'W/"one"' });
  a.run('SERIES.at = 0; loadSeries()'); await settle();
  a.gets[1].reply = undefined; // answer by hand: 200 with a newer ETag whose JSON read rejects
  const bad = { ok: true, status: 200, headers: { get: () => 'W/"two"' }, json: async () => { throw new Error('cut off'); } };
  a.run('SERIES.at = 0; SERIES.busy = false'); a.ctx.api = () => Promise.resolve(bad); a.run('loadSeries()'); await settle(); await settle();
  assert.equal(a.run('SERIES.etag'), 'W/"one"'); assert.deepEqual(JSON.parse(JSON.stringify(a.run('SERIES.token_series'))), [1]); assert.equal(a.run('SERIES.busy'), false);
  const sent = []; a.ctx.api = (url, opts) => { sent.push(opts); return new Promise(() => {}); }; a.run('SERIES.at = 0; loadSeries()'); await settle();
  assert.deepEqual(JSON.parse(JSON.stringify(sent[0])), { headers: { 'If-None-Match': 'W/"one"' } });
});
await test('a 304 on a refresh rechecks the session, as a 200 does', async () => {
  const a = app(snap(H1, 1)); await a.read().reply(304, null); assert.equal(a.count.recheck, 1);
  await a.read().reply(200, snap(H2, 2)); assert.equal(a.count.recheck, 2);
});

// ---------- the saved copy and sign-out ----------
function saver(shown) {
  const a = app(shown), store = new Map(), log = [], gates = [];
  const hold = () => new Promise((r) => gates.push(r));   // each cache call waits until the test lets it go
  const cache = { put: async (k, res) => { await hold(); store.set(k, res); log.push('put ' + res.headers.get('X-PeerSwarm-Save')); }, match: async (k) => store.get(k), delete: async (k) => { log.push('delete-entry'); return store.delete(k); } };
  a.ctx.caches = { open: async () => { await hold(); return cache; }, delete: async () => { log.push('DELETE-CACHE'); store.clear(); } };
  const go = async () => { const g = gates.shift(); if (g) g(); await settle(); await settle(); };
  return { a, store, log, go, gates, cache };
}
await test('saved copy: stored once per hash with the loaded older rows left out; one save at a time', async () => {
  const s = saver(snap(H1, 1, { items: [{ id: 1, status: 'open' }, { id: 2, status: 'done', older: true }] })); s.a.run('HIST.items.rows.set(2, SNAP.items[1])');
  s.a.run('saveSnapshotCopy(); saveSnapshotCopy()'); await settle(); assert.equal(s.gates.length, 1, 'the second call does nothing while one is under way');
  await s.go(); await s.go();
  assert.deepEqual(JSON.parse(await s.store.get('/api/snapshot').text()).items.map((i) => i.id), [1]); assert.equal(s.a.run('SNAP_SAVED'), H1);
  s.a.run('saveSnapshotCopy()'); await settle(); assert.equal(s.gates.length, 0, 'the same hash is not stored again');
});
await test('saved copy: stored as soon as a read changes what is shown (closing a tab gives no time), not again for a 304', async () => {
  const s = saver(snap(H1, 1)); s.a.run('SNAP_SAVED = SNAP.snapshot_hash');   // H1 is what is stored
  await s.a.read().reply(304, null); assert.equal(s.gates.length, 0, 'a 304 stores nothing');
  await s.a.read().reply(200, { partial: true, base_hash: H1, snapshot_hash: H2, snapshot_id: `${RUN}:2`, server_time: 't', changed: ['peers'], removed: [], data: { peers: [{ id: 'agy' }] }, patch: {} });
  assert.equal(s.gates.length, 1, 'the merged snapshot is being stored'); await s.go(); await s.go();
  const kept = JSON.parse(await s.store.get('/api/snapshot').text()); assert.equal(kept.snapshot_hash, H2); assert.equal(kept.peers[0].id, 'agy'); assert.equal('partial' in kept, false);
});
await test('saved copy: a sign-out while the cache is being opened: nothing is written', async () => {
  const s = saver(snap(H1, 1)); s.a.run('saveSnapshotCopy()'); await settle();
  s.a.run('AUTH.gen++; AUTH.locked = true'); await s.go(); await s.go();
  assert.deepEqual(s.log, []); assert.equal(s.store.size, 0); assert.equal(s.a.run('SNAP_SAVED'), null);
});
await test('saved copy: a sign-out while it is being written: its own copy is removed, never the whole cache', async () => {
  const s = saver(snap(H1, 1)); s.a.run('saveSnapshotCopy()'); await settle(); await s.go();
  s.a.run('AUTH.gen++; AUTH.locked = true'); await s.go();
  assert.equal(s.log.length, 2); assert.match(s.log[0], /^put [a-z0-9]+:1:1:/); assert.equal(s.log[1], 'delete-entry'); assert.equal(s.store.size, 0); assert.equal(s.a.run('SNAP_SAVED'), null);
});
await test('saved copy: a late save from before a sign-out never deletes what the next sign-in stored', async () => {
  const s = saver(snap(H1, 1)); s.a.run('saveSnapshotCopy()'); await settle(); await s.go();   // the old save is now inside put()
  s.a.run('AUTH.gen++');                                                                      // signed out and in again: a new generation
  const fresh = new Response('{"new":1}', { headers: { 'X-PeerSwarm-Save': '2:9:new' } });
  const realPut = s.store.set.bind(s.store); let n = 0;
  s.store.set = (k, v) => { realPut(k, v); if (++n === 1) realPut(k, fresh); return s.store; };   // the new sign-in's copy lands right after the old one
  await s.go();
  assert.ok(!s.log.includes('DELETE-CACHE')); assert.ok(!s.log.includes('delete-entry'), 'the stored copy is not this save\'s: it is left alone');
  assert.equal(s.store.get('/api/snapshot'), fresh); assert.equal(s.a.run('SNAP_SAVED'), null, 'and the page saves again for the new sign-in');
});

// One lock manager shared by "tabs", as navigator.locks is: requests of one name run one after another.
function lockManager() { let tail = Promise.resolve(); const asked = []; return { asked, request: (name, fn) => { asked.push(name); const run = tail.then(() => fn()); tail = run.catch(() => {}); return run; } }; }
await test('saved copy: another tab\'s write cannot land between "is the stored copy mine?" and its removal (one lock for every writer)', async () => {
  const s = saver(snap(H1, 1)); const locks = lockManager(); s.a.run('navigator').locks = locks;
  let letMatch; const realMatch = s.cache.match; s.cache.match = async (k) => { await new Promise((r) => { letMatch = r; }); return realMatch(k); };
  s.a.run('saveSnapshotCopy()'); await settle(); await s.go();              // inside put()
  s.a.run('AUTH.gen++; AUTH.locked = true'); await s.go();                   // overtaken by a sign-out: it now asks "is the stored copy mine?" and waits in match()
  assert.equal(typeof letMatch, 'function', 'the stale save is between its write and its check');
  const fresh = new Response('{"other":"tab"}', { headers: { 'X-PeerSwarm-Save': 'othertab:1:1:x' } });
  const other = locks.request('peerswarm-snapshot-copy', async () => { s.store.set('/api/snapshot', fresh); s.log.push('other tab put'); });   // another tab saves now
  await settle(); assert.ok(!s.log.includes('other tab put'), 'the other tab waits for the lock');
  letMatch(); await settle(); await settle(); await other; await settle();
  assert.deepEqual(s.log.map((l) => l.replace(/^put .*/, 'put')), ['put', 'delete-entry', 'other tab put']);
  assert.equal(s.store.get('/api/snapshot'), fresh, 'the other tab\'s copy is there'); assert.deepEqual(locks.asked, ['peerswarm-snapshot-copy', 'peerswarm-snapshot-copy']);
});
await test('saved copy: a sign-out while the save waits for the lock: nothing is written', async () => {
  const s = saver(snap(H1, 1)); const locks = lockManager(); s.a.run('navigator').locks = locks;
  let free; locks.request('peerswarm-snapshot-copy', () => new Promise((r) => { free = r; }));   // another tab holds the lock
  s.a.run('saveSnapshotCopy()'); await settle(); await s.go();   // the cache is open; now waiting for the lock
  s.a.run('AUTH.gen++; AUTH.locked = true'); free(); await settle(); await settle();
  assert.deepEqual(s.log, []); assert.equal(s.store.size, 0);
});
await test('saved copy: two tabs with the same sign-in, save count and hash never make the same mark', async () => {
  const marks = [];
  for (let i = 0; i < 2; i++) { const s = saver(snap(H1, 1)); s.a.run('saveSnapshotCopy()'); await settle(); await s.go(); await s.go(); marks.push(s.store.get('/api/snapshot').headers.get('X-PeerSwarm-Save')); }
  assert.notEqual(marks[0], marks[1]); assert.equal(marks[0].split(':').slice(1).join(':'), marks[1].split(':').slice(1).join(':'), 'only the tab part differs');
});

// ---------- the service worker ----------
function worker({ net, navigator }) {
  const handlers = {}, posted = [], stores = new Map(); let slow = null;
  const store = (name) => { if (!stores.has(name)) stores.set(name, new Map()); const m = stores.get(name); const key = (r) => new URL(typeof r === 'string' ? r : r.url, 'https://ps.test').href;
    return { match: async (r) => { const v = m.get(key(r)); return v ? v.clone() : undefined; }, put: (r, res) => (slow && name.includes('shell') ? new Promise((done) => slow(key(r), res, () => { m.set(key(r), res); done(); })) : Promise.resolve().then(() => { m.set(key(r), res); })), delete: async (r) => m.delete(key(r)), keys: async () => [...m.keys()].map((url) => ({ url })), add: async () => {}, _m: m }; };
  const self = { addEventListener: (t, fn) => { handlers[t] = fn; }, skipWaiting: () => {}, location: { origin: 'https://ps.test' },
    clients: { claim: async () => {}, matchAll: async () => [{ postMessage: (m) => posted.push(m) }] }, registration: {} };
  const sbox = { self, URL, Headers, Response, Promise, setTimeout, ...(navigator ? { navigator } : {}), caches: { open: async (n) => store(n), keys: async () => [...stores.keys()], delete: async (n) => stores.delete(n) }, fetch: (req) => net(req) };
  vm.runInNewContext(swSrc, sbox);
  // As in a browser, waitUntil can only be called while the event is still alive: its reply not yet settled, or a
  // promise it already waits for still pending. done() waits for every promise the event was kept alive for.
  const get = (path, headers = {}) => { let answer = null, replied = false, pending = 0; const waits = []; const req = { method: 'GET', url: 'https://ps.test' + path, headers };
    const waitUntil = (p) => {
      if (replied && pending === 0) throw new Error('InvalidStateError: waitUntil after the event finished');
      pending++; waits.push(Promise.resolve(p).catch(() => {}).finally(() => { pending--; }));
    };
    handlers.fetch({ request: req, respondWith: (p) => { answer = Promise.resolve(p); answer.then(() => { replied = true; }, () => { replied = true; }); }, waitUntil });
    const done = async () => { for (let n = 0; n !== waits.length;) { n = waits.length; await Promise.all(waits); } };
    return { answer, done, waits }; };
  return { get, posted, store, stores, slowPut: (fn) => { slow = fn; } };
}
const html = (text, etag) => new Response(text, { status: 200, headers: { 'content-type': 'text/html; charset=utf-8', ...(etag ? { etag } : {}) } });
await test('worker: the cached page is the answer at once, even if the network never answers', async () => {
  const w = worker({ net: () => new Promise(() => {}) });
  await w.store('peerswarm-shell-v5').put('/', html('<p>saved</p>', '"a"'));
  const r = await Promise.race([w.get('/').answer, new Promise((res) => setTimeout(() => res('waited'), 200))]);
  assert.notEqual(r, 'waited'); assert.equal(await r.text(), '<p>saved</p>');
});
await test('worker: with nothing cached the network page is the answer, and it is stored', async () => {
  const w = worker({ net: async () => html('<p>net</p>', '"a"') }); const g = w.get('/');
  assert.equal(await (await g.answer).text(), '<p>net</p>'); await settle();
  assert.equal(await (await w.store('peerswarm-shell-v5').match('/')).text(), '<p>net</p>'); assert.deepEqual(w.posted, []);
});
await test('worker: an unchanged page (same ETag, or the same text without one) is not stored again and nobody is told', async () => {
  for (const [a, b] of [['"a"', '"a"'], [undefined, undefined]]) {
    const w = worker({ net: async () => html('<p>saved</p>', b) }); const saved = html('<p>saved</p>', a);
    await w.store('peerswarm-shell-v5').put('/', saved); const g = w.get('/'); await g.answer; await g.done();
    assert.deepEqual(w.posted, []); assert.equal(w.stores.get('peerswarm-shell-v5').get('https://ps.test/'), saved);
  }
});
await test('worker: a changed page is stored for the next open and the open pages are told; this open keeps the saved one', async () => {
  for (const [a, b] of [['"a"', '"b"'], [undefined, undefined]]) {
    const w = worker({ net: async () => html('<p>new</p>', b) });
    await w.store('peerswarm-shell-v5').put('/', html('<p>saved</p>', a)); const g = w.get('/');
    assert.equal(await (await g.answer).text(), '<p>saved</p>'); await g.done();
    assert.deepEqual(JSON.parse(JSON.stringify(w.posted)), [{ type: 'shell-updated' }]); assert.equal(await (await w.store('peerswarm-shell-v5').match('/')).text(), '<p>new</p>');
  }
});
await test('worker: an error page or a non-HTML answer never replaces the saved page; offline is not an error', async () => {
  for (const net of [async () => new Response('down', { status: 502, headers: { 'content-type': 'text/html' } }), async () => new Response('{}', { status: 200, headers: { 'content-type': 'application/json' } }), async () => { throw new Error('offline'); }]) {
    const w = worker({ net }); await w.store('peerswarm-shell-v5').put('/', html('<p>saved</p>', '"a"')); const g = w.get('/');
    assert.equal(await (await g.answer).text(), '<p>saved</p>'); await g.done();
    assert.deepEqual(w.posted, []); assert.equal(await (await w.store('peerswarm-shell-v5').match('/')).text(), '<p>saved</p>');
  }
});
await test('worker: overlapping navigations across a deploy: the slower, older answer cannot replace the newer page', async () => {
  const answers = []; const w = worker({ net: () => new Promise((r) => answers.push(r)) });
  await w.store('peerswarm-shell-v5').put('/', html('<p>v1</p>', '"1"'));
  const first = w.get('/'), second = w.get('/'); await first.answer; await second.answer; await settle();
  answers[1](html('<p>v3</p>', '"3"')); await second.done(); await settle();   // the later navigation answers first, with the newest build
  answers[0](html('<p>v2</p>', '"2"')); await first.done(); await settle();    // the earlier one answers late, with an older build
  assert.equal(await (await w.store('peerswarm-shell-v5').match('/')).text(), '<p>v3</p>'); assert.equal(w.posted.length, 1);
});
await test('worker: the newer page is compared with what is stored now, so two navigations that find the same new build announce it once', async () => {
  const answers = []; const w = worker({ net: () => new Promise((r) => answers.push(r)) });
  await w.store('peerswarm-shell-v5').put('/', html('<p>v1</p>', '"1"'));
  const first = w.get('/'), second = w.get('/'); await first.answer; await second.answer; await settle();
  answers[0](html('<p>v2</p>', '"2"')); await first.done(); await settle(); answers[1](html('<p>v2</p>', '"2"')); await second.done(); await settle();
  assert.equal(w.posted.length, 1); assert.equal(await (await w.store('peerswarm-shell-v5').match('/')).text(), '<p>v2</p>');
});
await test('worker: shell writes finish one after another, so an older navigation\'s slow write cannot complete after a newer one\'s', async () => {
  const answers = []; const w = worker({ net: () => new Promise((r) => answers.push(r)) }); const st = w.store('peerswarm-shell-v5');
  await st.put('/', html('<p>v1</p>', '"1"'));
  const m = w.stores.get('peerswarm-shell-v5'), realSet = m.set.bind(m), writes = [], order = [];
  w.slowPut((key, res, land) => { writes.push(async () => { order.push(await res.clone().text()); land(); }); });
  const first = w.get('/'), second = w.get('/'); await first.answer; await second.answer; await settle();
  answers[0](html('<p>v2</p>', '"2"')); await settle(); await settle();   // the older navigation starts its write (still pending)
  answers[1](html('<p>v3</p>', '"3"')); await settle(); await settle();   // the newer one arrives while that write is pending
  assert.equal(writes.length, 1, 'the newer write has not begun: it waits for the older one');
  await writes[0](); await settle(); await settle(); assert.equal(writes.length, 2); await writes[1](); await first.done(); await second.done(); await settle();
  assert.deepEqual(order, ['<p>v2</p>', '<p>v3</p>']); assert.equal(await (await st.match('/')).text(), '<p>v3</p>');
});
await test('worker: its snapshot writes hold the same lock as the pages\' saved-copy writes', async () => {
  const locks = lockManager(); const w = worker({ net: async (req) => new Response('{"snapshot_hash":"x"}', { status: req.url.includes('refused') ? 401 : 200 }), navigator: { locks } });
  const g = w.get('/api/snapshot?slim=1&bounded=1'); await g.answer; await settle(); await settle();
  assert.deepEqual(locks.asked, ['peerswarm-snapshot-copy']); assert.equal(await (await w.store('peerswarm-data-v1').match('/api/snapshot')).text(), '{"snapshot_hash":"x"}');
});
await test('worker: the snapshot copy outlives the reply: the event waits for the lock and the write (waitUntil)', async () => {
  const locks = lockManager(); let free; locks.request('peerswarm-snapshot-copy', () => new Promise((r) => { free = r; }));   // a page holds the lock
  const w = worker({ net: async () => new Response('{"snapshot_hash":"y"}', { status: 200 }), navigator: { locks } });
  const g = w.get('/api/snapshot?slim=1&bounded=1'); assert.equal((await g.answer).status, 200); await settle();
  let finished = false; const done = g.done().then(() => { finished = true; }); await settle(); await settle();
  assert.equal(g.waits.length, 1, 'the write is registered with waitUntil'); assert.equal(finished, false, 'the event stays alive while the write waits for the lock');
  assert.equal(await w.store('peerswarm-data-v1').match('/api/snapshot'), undefined);
  free(); await done;
  assert.equal(await (await w.store('peerswarm-data-v1').match('/api/snapshot')).text(), '{"snapshot_hash":"y"}');
});
await test('worker: a static asset fetched with nothing cached is stored within the event\'s lifetime', async () => {
  const w = worker({ net: async () => new Response('png', { status: 200 }) }); const st = w.store('peerswarm-shell-v5');
  const g = w.get('/icon-192.png'); assert.equal(await (await g.answer).text(), 'png');
  assert.equal(g.waits.length, 1, 'the store is registered with waitUntil'); await g.done();
  assert.equal(await (await st.match('/icon-192.png')).text(), 'png');
});
await test('worker: a later navigation that finds the page already stored keeps an older, slower answer out', async () => {
  const answers = []; const w = worker({ net: () => new Promise((r) => answers.push(r)) });
  await w.store('peerswarm-shell-v5').put('/', html('<p>v3</p>', '"3"'));
  const first = w.get('/'), second = w.get('/'); await first.answer; await second.answer; await settle();
  answers[1](html('<p>v3</p>', '"3"')); await second.done(); await settle();   // the later navigation confirms the stored page
  answers[0](html('<p>v2</p>', '"2"')); await first.done(); await settle();    // the earlier one answers late, with an older build
  assert.equal(await (await w.store('peerswarm-shell-v5').match('/')).text(), '<p>v3</p>'); assert.deepEqual(w.posted, []);
});
await test('worker: a newer navigation whose write fails does not shut out an older answer that is still newer than the stored page', async () => {
  const answers = []; const w = worker({ net: () => new Promise((r) => answers.push(r)) });
  await w.store('peerswarm-shell-v5').put('/', html('<p>v1</p>', '"1"'));
  const m = w.stores.get('peerswarm-shell-v5'), realSet = m.set.bind(m);
  const first = w.get('/'), second = w.get('/'); await first.answer; await second.answer; await settle();
  m.set = () => { throw new Error('QuotaExceededError'); };
  answers[1](html('<p>v3</p>', '"3"')); await second.done(); await settle();   // the newer write fails
  m.set = realSet;
  answers[0](html('<p>v2</p>', '"2"')); await first.done(); await settle();    // the older answer can still refresh the page
  assert.equal(await (await w.store('peerswarm-shell-v5').match('/')).text(), '<p>v2</p>'); assert.equal(w.posted.length, 1);
});
await test('worker: the manifest is never final: refreshed behind its cached copy, kept under its plain path, older ?v= copies dropped', async () => {
  let n = 0; const w = worker({ net: async () => { n++; return new Response(`{"name":"PeerSwarm · p${n}"}`, { status: 200 }); } }); const st = w.store('peerswarm-shell-v5');
  await st.put('/manifest.webmanifest?v=aaaaaaaaaaaa', new Response('{"name":"old"}', { status: 200 }));   // stored as final by the previous worker
  let g = w.get('/manifest.webmanifest'); assert.equal(await (await g.answer).text(), '{"name":"old"}', 'the older worker\'s copy answers at once'); await g.done();
  assert.deepEqual([...w.stores.get('peerswarm-shell-v5').keys()], ['https://ps.test/manifest.webmanifest'], 'replaced by the plain copy, then dropped');
  g = w.get('/manifest.webmanifest'); assert.equal(await (await g.answer).text(), '{"name":"PeerSwarm · p1"}', 'the cached copy at once'); await g.done();
  g = w.get('/manifest.webmanifest?v=aaaaaaaaaaaa'); assert.equal(await (await g.answer).text(), '{"name":"PeerSwarm · p2"}', 'an older page\'s ?v= address is not final either'); await g.done();
  assert.equal(n, 3, 'fetched again on every open'); assert.equal(await (await st.match('/manifest.webmanifest')).text(), '{"name":"PeerSwarm · p3"}');
});
await test('worker: after an upgrade, offline, the manifest kept under an old ?v= still answers; it is dropped only once the plain copy is written', async () => {
  let online = false; const w = worker({ net: async () => { if (!online) throw new Error('offline'); return new Response('{"name":"new"}', { status: 200 }); } }); const st = w.store('peerswarm-shell-v5');
  await st.put('/manifest.webmanifest?v=aaaaaaaaaaaa', new Response('{"name":"old"}', { status: 200 }));
  let g = w.get('/manifest.webmanifest'); assert.equal(await (await g.answer).text(), '{"name":"old"}', 'offline: the old copy, not an error'); await g.done();
  online = true; const m = w.stores.get('peerswarm-shell-v5'), realSet = m.set.bind(m); m.set = () => { throw new Error('QuotaExceededError'); };
  g = w.get('/manifest.webmanifest'); await g.answer; await g.done(); m.set = realSet;
  assert.deepEqual([...m.keys()], ['https://ps.test/manifest.webmanifest?v=aaaaaaaaaaaa'], 'a failed write keeps the old copy');
  online = false; g = w.get('/manifest.webmanifest'); assert.equal(await (await g.answer).text(), '{"name":"old"}'); await g.done();
});
await test('worker: a newer manifest that was written counts even if dropping the old ?v= copy fails', async () => {
  const answers = []; const w = worker({ net: () => new Promise((r) => answers.push(r)) }); const st = w.store('peerswarm-shell-v5');
  await st.put('/manifest.webmanifest?v=aaaaaaaaaaaa', new Response('{"name":"v1"}', { status: 200 }));
  const m = w.stores.get('peerswarm-shell-v5'); m.delete = () => { throw new Error('delete failed'); };
  const first = w.get('/manifest.webmanifest'), second = w.get('/manifest.webmanifest'); await first.answer; await second.answer; await settle();
  answers[1](new Response('{"name":"v3"}', { status: 200 })); await second.done(); await settle();   // written; the cleanup fails
  answers[0](new Response('{"name":"v2"}', { status: 200 })); await first.done(); await settle();    // the earlier one answers late
  assert.equal(await (await st.match('/manifest.webmanifest')).text(), '{"name":"v3"}');
});
await test('worker: offline, a manifest written by another refresh while this one looked for the old ?v= copy still answers', async () => {
  const w = worker({ net: async () => { throw new Error('offline'); } }); const st = w.store('peerswarm-shell-v5');
  await st.put('/manifest.webmanifest?v=aaaaaaaaaaaa', new Response('{"name":"old"}', { status: 200 }));
  const m = w.stores.get('peerswarm-shell-v5'), realKeys = m.keys.bind(m);
  // Between this request's miss on the plain path and its look for the old copy, another refresh writes the plain
  // copy and drops the old one.
  m.keys = () => { m.keys = realKeys; m.set('https://ps.test/manifest.webmanifest', new Response('{"name":"new"}', { status: 200 })); m.delete('https://ps.test/manifest.webmanifest?v=aaaaaaaaaaaa'); return realKeys(); };
  const g = w.get('/manifest.webmanifest'); assert.equal(await (await g.answer).text(), '{"name":"new"}'); await g.done();
});
await test('worker: overlapping manifest refreshes: a slow, older answer never replaces a newer name', async () => {
  const answers = []; const w = worker({ net: () => new Promise((r) => answers.push(r)) }); const st = w.store('peerswarm-shell-v5');
  await st.put('/manifest.webmanifest', new Response('{"name":"v1"}', { status: 200 }));
  const first = w.get('/manifest.webmanifest'), second = w.get('/manifest.webmanifest'); await first.answer; await second.answer; await settle();
  answers[1](new Response('{"name":"v3"}', { status: 200 })); await second.done(); await settle();   // the later refresh answers first, after a rename
  answers[0](new Response('{"name":"v2"}', { status: 200 })); await first.done(); await settle();    // the earlier one answers late
  assert.equal(await (await st.match('/manifest.webmanifest')).text(), '{"name":"v3"}');
});
await test('worker: a cache that cannot be written (quota) never turns a good network page into an error', async () => {
  for (const seeded of [false, true]) {
    const w = worker({ net: async () => html('<p>net</p>', '"n"') }); const st = w.store('peerswarm-shell-v5');
    if (seeded) await st.put('/', html('<p>saved</p>', '"a"'));
    w.stores.get('peerswarm-shell-v5').set = () => { throw new Error('QuotaExceededError'); };
    const g = w.get('/'); const r = await g.answer; assert.equal(r.status, 200); assert.equal(await r.text(), seeded ? '<p>saved</p>' : '<p>net</p>'); await g.done(); await settle();
    assert.deepEqual(w.posted, []);
  }
});
await test('worker: whole-snapshot reads are kept for the next open; a since= read and a 304 are passed through untouched', async () => {
  let n = 0; const w = worker({ net: async (req) => { n++; return req.url.includes('since=') ? new Response('{"partial":true}', { status: 200 }) : req.headers['If-None-Match'] ? new Response(null, { status: 304 }) : new Response('{"snapshot_hash":"x"}', { status: 200 }); } });
  for (const p of ['/api/snapshot?slim=1', '/api/snapshot?slim=1&bounded=1']) { const g = w.get(p); assert.equal((await g.answer).status, 200); await settle(); assert.equal(await (await w.store('peerswarm-data-v1').match('/api/snapshot')).text(), '{"snapshot_hash":"x"}'); }
  const saved = w.stores.get('peerswarm-data-v1').get('https://ps.test/api/snapshot');
  assert.equal(w.get('/api/snapshot?slim=1&bounded=1&since=1111111111111111').answer, null, 'not intercepted');
  assert.equal(w.get('/api/snapshot?slim=1&series=1').answer, null); assert.equal(w.get('/api/series').answer, null); assert.equal(w.get('/api/history?kind=items').answer, null);
  const g = w.get('/api/snapshot?slim=1&bounded=1', { 'If-None-Match': 'W/"x"' }); assert.equal((await g.answer).status, 304); await settle();
  assert.equal(w.stores.get('peerswarm-data-v1').get('https://ps.test/api/snapshot'), saved, 'a 304 does not touch the saved copy');
});
await test('worker: an asset with ?v=<version> is fetched once and never again; an older version of it is dropped', async () => {
  let n = 0; const w = worker({ net: async () => { n++; return new Response('png' + n, { status: 200 }); } });
  let g = w.get('/icon-192.png?v=aaaaaaaaaaaa'); assert.equal(await (await g.answer).text(), 'png1'); await g.done();
  g = w.get('/icon-192.png?v=aaaaaaaaaaaa'); assert.equal(await (await g.answer).text(), 'png1'); await g.done(); assert.equal(n, 1);
  g = w.get('/icon-192.png?v=bbbbbbbbbbbb'); assert.equal(await (await g.answer).text(), 'png2'); await g.done();
  assert.deepEqual([...w.stores.get('peerswarm-shell-v5').keys()], ['https://ps.test/icon-192.png?v=bbbbbbbbbbbb']);
  g = w.get('/icon-192.png?v=__PEERSWARM_ASSET_V__'); await g.answer; await g.done(); g = w.get('/icon-192.png?v=__PEERSWARM_ASSET_V__'); await g.answer; await g.done();
  assert.equal(n, 4, 'an older server leaves the placeholder: that address is refreshed behind the cached copy, as an unversioned one is');
});
await test('worker: offline, a versioned asset never fetched falls back to the copy stored at install, without storing it under the version', async () => {
  const w = worker({ net: async () => { throw new Error('offline'); } }); const st = w.store('peerswarm-shell-v5');
  await st.put('/icon-192.png', new Response('plain-icon', { status: 200 }));
  const g = w.get('/icon-192.png?v=aaaaaaaaaaaa'); assert.equal(await (await g.answer).text(), 'plain-icon'); await g.done();
  assert.deepEqual([...w.stores.get('peerswarm-shell-v5').keys()], ['https://ps.test/icon-192.png']);
  await assert.rejects(w.get('/manifest.webmanifest?v=aaaaaaaaaaaa').answer, /offline/, 'with no stored copy the failure is passed on');
});
await test('the page asks for its icons and manifest with the version placeholder, and the worker cache is the new one', async () => {
  assert.ok(page.includes('href="/manifest.webmanifest"'), 'the manifest is never versioned (#543)'); assert.ok(page.includes('href="/icon-180.png?v=__PEERSWARM_ASSET_V__"'));
  assert.ok(swSrc.includes("const SHELL_CACHE = 'peerswarm-shell-v5';")); assert.ok(swSrc.includes("const DATA_CACHE = 'peerswarm-data-v1';")); assert.ok(page.includes("caches.delete('peerswarm-data-v1')"));
  assert.ok(!/timeout\(\s*3500\s*\)/.test(swSrc), 'no network wait before the saved page');
});

console.log(failed ? `Dashboard traffic: ${failed} of ${ran} checks FAILED` : `Dashboard traffic: all ${ran} checks passed`);
process.exit(failed ? 1 : 0);
