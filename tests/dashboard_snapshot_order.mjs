// Which snapshot is newer (item #105). Runs the real functions from src/dashboard.html in node:vm, with made-up data.
// Every case runs even if another one fails, so one failure can't hide another.
// What's promised, within one server run: what was saved before the shown build started stays on screen, and a build
// that started later is never dropped. The "limit" cases show what isn't promised.
import assert from 'node:assert/strict';
import { readFileSync } from 'node:fs';
import vm from 'node:vm';

const page = readFileSync(process.argv[2] || new URL('../src/dashboard.html', import.meta.url), 'utf8');
function cut(a, b) {
  const s = page.indexOf(a), e = page.indexOf(b, s);
  assert.ok(s >= 0 && e > s, `anchor not found: ${a} .. ${b}`);
  return page.slice(s, e);
}
const code = [
  cut('let SSE_SEQ = 0;', '// ---------- Answering asks:'),
  cut('function applySnapshot(snap, opts = {}) {', 'function disconnectSse()'),
  cut('async function toggleOcr() {', 'function afterDismissChange('),
  cut('async function ghClear() {', '\n}\n') + '\n}\n',
  cut("window.addEventListener('online', () => {", '\n'),
  cut('async function bootstrap() {', '\nbootstrap();\n</script>'),
].join('\n');

const A = 'aaaaaaaaaaaa', B = 'bbbbbbbbbbbb', C = 'cccccccccccc';
const settle = () => new Promise((r) => setImmediate(() => setImmediate(r)));
// `at` is "run:n", any other value for a bad ID, or undefined for a server without IDs.
const snap = (tag, at, more = {}) => ({ tag, snapshot_hash: 'h-' + tag, server_time: '2026-12-02T10:00:00Z', mail: [], events: [], milestones: [], ...(at === undefined ? {} : { snapshot_id: at }), ...more });

function app(shown = null, { cached = false } = {}) {
  const gets = [], posts = [], timers = [], streams = [], heard = {}, count = { draw: 0, conn: 0 }, nop = () => {};
  const ctx = vm.createContext({
    EventSource: class { constructor() { this.on = {}; this.closed = false; streams.push(this); } addEventListener(ev, fn) { this.on[ev] = fn; } close() { this.closed = true; } },
    document: { hidden: false, body: { dataset: {} } }, navigator: { onLine: true },
    window: { addEventListener: (type, fn) => { heard[type] = fn; }, location: { search: '', hash: '', pathname: '/' }, history: { replaceState: nop }, isSecureContext: false },
    localStorage: { setItem: nop }, URLSearchParams, console: { warn: nop },
    setTimeout: (fn, ms) => { timers.push({ fn, ms }); return timers.length; }, setInterval: () => { throw new Error('a new interval'); }, clearTimeout: nop,
    AUTH: { lockAll: false, locked: false, legacy: true, lastMint: 0, session: false },
    SNAPSHOT_URL: '/api/snapshot?slim=1', CONN: 'connecting', SNAP: shown, SNAP_AT: shown ? 1 : 0, SNAP_FROM_CACHE: cached,
    SHOW_CLOSED_MILESTONES: false, MODE: 'live', SEEN_MAIL_IDS: new Set(), SEEN_EVENT_IDS: new Set(),
    UI: { tab: 'now', seg: { swarm: 'peers' } }, SSE_PANE_SEQ: 0, OCR_BUSY: false, CHAT: {}, CHAT_PEER: null,
    isMilestoneClosed: () => false, getSummary: () => null, setTicker: nop, spawnPacket: nop, spawnRipple: nop,
    renderAll: () => { count.draw++; }, renderConn: () => { count.conn++; }, updateAuthBar: nop, applyRoute: nop, mapVisibilityChanged: nop,
    updateLeaseCountdowns: nop, updateConsoleFreshness: nop, applyTheme: nop, renderWork: nop, renderStatus: nop, renderGhInbound: nop,
    toast: nop, applyPanesPayload: nop, getOperatorToken: () => '', isUnlocked: () => true, openSettings: nop, $: () => null,
    fromSwCache: (r) => r.sw === true,
    api: (url) => (url === '/api/panes' ? Promise.resolve({ ok: false }) : new Promise((r) => gets.push((body, sw) => { r({ ok: body !== null, sw, json: async () => body }); return settle(); }))),
    operatorPost: () => new Promise((ok, no) => posts.push({ ok: (v) => { ok(v); return settle(); }, fail: () => { no(new Error('refused')); return settle(); } })),
  });
  vm.runInContext(code, ctx);
  const run = (s) => vm.runInContext(s, ctx);
  return {
    ctx, gets, posts, timers, streams, count, run,
    online: () => { heard.online(); return gets[gets.length - 1]; },
    open: () => { run('connectSse()'); return streams[streams.length - 1]; },
    read: () => { run('refreshSnapshot()'); return gets[gets.length - 1]; },
    send: (es, s) => es.on.snapshot({ data: JSON.stringify(s) }),
    tick: (es, hash, at) => es.on.tick({ data: JSON.stringify({ server_time: '2026-12-02T10:00:09Z', snapshot_hash: hash, ...(at === undefined ? {} : { snapshot_id: at }) }) }),
    get tag() { return ctx.SNAP && ctx.SNAP.tag; },
    get id() { return ctx.SNAP && ctx.SNAP.snapshot_id; },
    old: () => [...run('typeof OLD_RUNS === "undefined" ? [] : [...OLD_RUNS]')],
    state: () => JSON.stringify([ctx.SNAP, ctx.SNAP_AT, ctx.SNAP_FROM_CACHE, ctx.CONN, run('SSE_SEQ'), run('typeof OLD_RUNS === "undefined" ? [] : [...OLD_RUNS]'), [...ctx.SEEN_MAIL_IDS], [...ctx.SEEN_EVENT_IDS], gets.length, timers.length, count]),
  };
}

const cases = [];
const test = (name, fn) => cases.push([name, fn]);
const eq = assert.equal;

// ----- one run -----
test('a slow older read after newer stream data (the order #158 handles)', async () => {
  const a = app(snap('s', `${A}:1`)), es = a.open(), r = a.read();
  a.send(es, snap('newer', `${A}:3`)); await r(snap('older', `${A}:2`)); eq(a.tag, 'newer');
});
test('an older stream message after a newer read', async () => {
  const a = app(snap('s', `${A}:1`)), es = a.open(); await a.read()(snap('newer', `${A}:3`));
  a.send(es, snap('older', `${A}:2`)); eq(a.tag, 'newer');
});
test('an older stream message does not block a newer read', async () => {
  const a = app(snap('s', `${A}:1`)), es = a.open(), r = a.read();
  a.send(es, snap('older', `${A}:2`)); await r(snap('newer', `${A}:3`)); eq(a.tag, 'newer');
});
test('a slow first read at startup after newer stream data', async () => {
  const a = app(); a.run('bootstrap()'); await settle();
  const es = a.open(); a.send(es, snap('newer', `${A}:3`)); await a.gets[0](snap('older', `${A}:2`)); eq(a.tag, 'newer');
});
test('startup applies its first read', async () => {
  const a = app(); a.run('bootstrap()'); await settle(); await a.gets[0](snap('first', `${A}:2`));
  eq(a.tag, 'first'); eq(a.streams.length, 1);
});
test('a slow read from before a matching tick', async () => {
  const a = app(snap('idle', `${A}:1`)), es = a.open(), r = a.read();
  a.tick(es, 'h-idle', `${A}:3`); await r(snap('busy', `${A}:2`)); eq(a.tag, 'idle'); eq(a.id, `${A}:3`);
});
test('n is compared as a number: 10 is newer than 9, and the same build is applied', async () => {
  const a = app(snap('nine', `${A}:9`)), es = a.open();
  a.send(es, snap('ten', `${A}:10`)); eq(a.tag, 'ten');
  a.send(es, snap('nine again', `${A}:9`)); eq(a.tag, 'ten');
  await a.read()(snap('same build', `${A}:10`)); eq(a.tag, 'same build');
  await a.read()(snap('hundred', `${A}:100`)); eq(a.tag, 'hundred');
  a.send(es, snap('99', `${A}:99`)); eq(a.tag, 'hundred');
});
test('a dropped snapshot changes nothing, from the stream, a read or startup', async () => {
  const news = { mail: [{ id: 7, from_peer: 'x', to_peer: 'y', kind: 'alert', subject: 's' }], events: [{ id: 8, kind: 'k', actor: 'x', summary: 's' }] };
  const a = app(snap('shown', `${A}:5`)), es = a.open(); a.send(es, snap('shown', `${A}:6`));
  let was = a.state(); a.send(es, snap('older', `${A}:4`, news)); eq(a.state(), was);
  const r = a.read(); was = a.state(); await r(snap('older', `${A}:5`, news)); eq(a.state(), was);
  const b = app(); b.run('bootstrap()'); await settle(); const eb = b.open(); b.send(eb, snap('shown', `${A}:6`));
  was = b.state(); await b.gets[0](snap('older', `${A}:5`, news)); eq(b.state(), was);
});
test('limit: a change saved while two builds overlap can come late, or come and go, until another build', () => {
  const late = app(snap('s', `${A}:1`)), e1 = late.open();
  late.send(e1, snap('without', `${A}:6`)); late.send(e1, snap('with', `${A}:5`)); eq(late.tag, 'without');
  late.send(e1, snap('with, next', `${A}:7`)); eq(late.tag, 'with, next');
  const gone = app(snap('s', `${A}:1`)), e2 = gone.open();
  gone.send(e2, snap('with', `${A}:5`)); gone.send(e2, snap('without', `${A}:6`)); eq(gone.tag, 'without');
  gone.send(e2, snap('with, next', `${A}:7`)); eq(gone.tag, 'with, next');
});

// ----- ticks -----
test('an older tick is ignored, matching or not', () => {
  const a = app(snap('s', `${A}:5`)), es = a.open(), was = a.state();
  a.tick(es, 'other', `${A}:4`); a.tick(es, 'h-s', `${A}:4`); eq(a.state(), was); eq(a.gets.length, 0);
});
test('a newer tick that does not match starts one refresh and does not raise n', () => {
  const a = app(snap('s', `${A}:5`)), es = a.open();
  a.tick(es, 'other', `${A}:8`); a.tick(es, 'other', `${A}:9`); eq(a.gets.length, 1); eq(a.id, `${A}:5`);
});
test('screen 5, tick 8, read 6: applied; a later mismatch starts exactly one more refresh', async () => {
  const a = app(snap('five', `${A}:5`)), es = a.open(), r = a.read();
  a.tick(es, 'eight', `${A}:8`); eq(a.gets.length, 1); await r(snap('six', `${A}:6`)); eq(a.tag, 'six'); eq(a.gets.length, 1);
  a.tick(es, 'eight', `${A}:9`); a.tick(es, 'eight', `${A}:10`); eq(a.gets.length, 2);
  await a.gets[1](snap('eleven', `${A}:11`)); eq(a.tag, 'eleven'); eq(a.gets.length, 2); eq(a.timers.length, 0);
});
test('screen 5, tick 8, read 4: dropped; then a mismatch or a full snapshot catches up', async () => {
  const a = app(snap('five', `${A}:5`)), es = a.open(), r = a.read();
  a.tick(es, 'eight', `${A}:8`); await r(snap('four', `${A}:4`)); eq(a.tag, 'five'); eq(a.gets.length, 1);
  a.tick(es, 'eight', `${A}:9`); eq(a.gets.length, 2);
  a.send(es, snap('ten', `${A}:10`)); eq(a.tag, 'ten'); await a.gets[1](snap('eleven', `${A}:11`)); eq(a.tag, 'eleven');
});
test('a tick from another run never changes the ID: it works as before', () => {
  const a = app(snap('s', `${A}:5`)), es = a.open();
  a.tick(es, 'h-s', `${B}:9`); eq(a.id, `${A}:5`); eq(a.ctx.SNAP.server_time, '2026-12-02T10:00:09Z'); eq(a.gets.length, 0);
  a.tick(es, 'other', `${B}:1`); eq(a.gets.length, 1); eq(a.id, `${A}:5`); eq(a.old().length, 0);
});
test('a tick without an ID works as before', () => {
  const a = app(snap('s', `${A}:5`)), es = a.open();
  a.tick(es, 'h-s'); eq(a.id, `${A}:5`); ok(a.ctx.SNAP_AT > 1); eq(a.gets.length, 0); a.tick(es, 'other'); eq(a.gets.length, 1);
});

for (const [what, hash] of [['matching', 'h-new'], ['mismatched', 'other']]) {
  test(`a late ${what} tick from a run that has ended changes nothing, and the new run still updates the page`, async () => {
    const a = app(snap('old', `${A}:900`)), es = a.open(); await a.read()(snap('new', `${B}:1`)); assert.deepEqual(a.old(), [A]);
    a.ctx.CONN = 'reconnecting'; a.ctx.SNAP_AT = 5; const was = a.state();
    for (const n of [1, 900, 901]) a.tick(es, hash, `${A}:${n}`);
    eq(a.state(), was);                                                      // no read, and the same time, connection, ID and old runs
    // The new stream is late. An online event reads at once, and the old stream's error opens the new one after 3 s.
    await a.online()(snap('by read', `${B}:2`)); eq(a.tag, 'by read'); eq(a.gets.length, 2);
    es.onerror(); eq(es.closed, true); eq(a.timers.length, 1); eq(a.timers[0].ms, 3000);
    a.ctx.AUTH.lastMint = Date.now(); await a.timers[0].fn(); eq(a.streams.length, 2);
    const next = a.streams[1]; a.send(next, snap('by stream', `${B}:3`)); eq(a.tag, 'by stream');
    a.ctx.SNAP_AT = 5; a.tick(next, 'h-by stream', `${B}:4`); eq(a.id, `${B}:4`); ok(a.ctx.SNAP_AT > 5); eq(a.gets.length, 2);
    a.tick(next, 'changed', `${B}:5`); eq(a.gets.length, 3); await a.gets[2](snap('refreshed', `${B}:6`)); eq(a.tag, 'refreshed');
    assert.deepEqual(a.old(), [A]);
  });
}
test('only a run known to have ended is ignored: ticks with an unknown run, or no valid ID, work as before', async () => {
  for (const at of [`${C}:1`, ...bad]) {
    const a = app(snap('old', `${A}:9`)), es = a.open(); await a.read()(snap('new', `${B}:1`)); a.ctx.SNAP_AT = 5;
    a.tick(es, 'h-new', at); ok(a.ctx.SNAP_AT > 5); eq(a.ctx.SNAP.server_time, '2026-12-02T10:00:09Z'); eq(a.id, `${B}:1`); eq(a.gets.length, 1);
    a.tick(es, 'other', at); eq(a.gets.length, 2); assert.deepEqual(a.old(), [A]);
  }
});

// ----- IDs missing or wrong -----
const bad = [undefined, null, 5, {}, [`${A}:1`], '', A, `${A}:`, `${A}:0`, `${A}:01`, `${A}:-1`, `${A}:1.5`, `${A}:1e3`, ` ${A}:1`, `${A}:1 `, `${A}:1\n`, `${A.toUpperCase()}:1`, `aaa:1`, `${A}:1:2`, `${A}:1234567890123456`];
test('a missing or invalid ID means no ID: a refresh read gets #158\'s check, and nothing else', async () => {
  for (const id of bad) {
    const a = app(snap('shown', `${A}:5`)), es = a.open(), r = a.read();
    a.send(es, snap('stream', id)); eq(a.tag, 'stream', `stream ${JSON.stringify(id)}`);
    await r(snap('read', id)); eq(a.tag, 'stream', `read after a stream message ${JSON.stringify(id)}`);
    await a.read()(snap('read', id)); eq(a.tag, 'read', `read alone ${JSON.stringify(id)}`); eq(a.old().length, 0);
  }
});
test('going from no ID to an ID, or to an older server, never blocks new data', async () => {
  for (const id of bad) {
    const a = app(snap('no ID', id)), es = a.open(), r = a.read();
    a.send(es, snap('no ID 2', id)); await r(snap('has ID', `${A}:1`)); eq(a.tag, 'has ID', `after ${JSON.stringify(id)}`); eq(a.old().length, 0);
  }
});

// ----- restarts -----
test('restart, reconnect: the old run is known, its late read is dropped, and the new run goes on', async () => {
  const a = app(snap('old', `${A}:900`)), es = a.open(), late = a.read();
  es.onerror(); eq(es.closed, true); eq(a.timers.length, 1); eq(a.timers[0].ms, 3000);
  a.ctx.AUTH.lastMint = Date.now(); await a.timers[0].fn(); eq(a.streams.length, 2);
  a.send(a.streams[1], snap('new', `${B}:1`)); eq(a.tag, 'new'); assert.deepEqual(a.old(), [A]);
  await late(snap('late', `${A}:901`)); eq(a.tag, 'new');
  a.send(a.streams[1], snap('new 2', `${B}:2`)); eq(a.tag, 'new 2');
});
test('restart, read first: a buffered message from the old stream is dropped', async () => {
  const a = app(snap('old', `${A}:900`)), es = a.open(); await a.read()(snap('new', `${B}:1`)); eq(a.tag, 'new');
  a.send(es, snap('buffered', `${A}:901`)); eq(a.tag, 'new');
});
test('asked is the run on screen when the request was opened, not when the reply arrives', async () => {
  const a = app(), es = a.open(), r = a.read();                  // nothing on screen: no proof
  a.send(es, snap('old', `${A}:5`)); await r(snap('new', `${B}:1`)); eq(a.tag, 'new'); eq(a.old().length, 0);
});
test('limit: without proof a late old reply can win for now, but the new run is never blocked', async () => {
  const a = app(), es = a.open(), r = a.read();
  a.send(es, snap('new', `${B}:1`)); await r(snap('late', `${A}:900`)); eq(a.tag, 'late');
  a.send(es, snap('new 2', `${B}:2`)); eq(a.tag, 'new 2');
  const b = app(), eb = b.open(), rb = b.read();
  b.send(eb, snap('new', `${B}:1`)); await rb(snap('late', `${A}:900`));
  b.tick(eb, 'h-new', `${B}:2`); eq(b.gets.length, 2); await b.gets[1](snap('new 3', `${B}:3`)); eq(b.tag, 'new 3');
  assert.deepEqual(b.old(), [A]); b.send(eb, snap('late 2', `${A}:901`)); eq(b.tag, 'new 3');
});
test('a drop from a run known to be old teaches nothing, so two runs can\'t both become old', async () => {
  const a = app(snap('old', `${A}:5`)), es = a.open(); await a.read()(snap('new', `${B}:1`));
  const r = a.read(); await r(snap('late', `${A}:6`)); eq(a.tag, 'new'); assert.deepEqual(a.old(), [A]);
  await a.read()(snap('new 2', `${B}:2`)); eq(a.tag, 'new 2');
});
test('limit: a dropped reply in the same run teaches nothing, which delays the proof', async () => {
  const a = app(), es = a.open(); await a.read()(snap('old', `${A}:1`));
  const r = a.read(); a.send(es, snap('new', `${B}:10`)); eq(a.old().length, 0);
  await r(snap('older build', `${B}:5`)); eq(a.tag, 'new'); eq(a.old().length, 0);
  a.send(es, snap('late', `${A}:2`)); eq(a.tag, 'late'); a.send(es, snap('new 2', `${B}:11`)); eq(a.tag, 'new 2');
});
test('every order of opens, builds, restarts and arrivals: the run on screen is never old, and new data is never dropped', () => {
  // A channel is a read, or a stream that stays on its server. One server at a time, as in real use. Arrivals are in any order.
  const a = app(), runs = [A, B, C]; let seen = 0, drops = 0, restarts = 0;
  assert.equal(a.run('typeof isOlder'), 'function', 'this page has no order check');
  const load = (s) => { a.ctx.SNAP = s.shown && { ...s.shown }; a.ctx.SNAP_FROM_CACHE = false; a.run('OLD_RUNS.clear()'); for (const r of s.old) a.run(`OLD_RUNS.add('${r}')`); };
  const walk = (s, left) => {
    if (!left) return;
    const go = (change) => { const t = structuredClone(s); change(t); walk(t, left - 1); };
    if (s.ch.length < 3) go((t) => t.ch.push({ asked: s.shown ? s.shown.snapshot_id.slice(0, 12) : undefined, run: null }));
    if (s.live < 2) { restarts++; go((t) => { t.live++; t.n = 0; }); }
    s.ch.forEach((c, i) => { if (c.run === null || c.run === s.live) go((t) => { t.ch[i].run = t.live; t.n++; t.mail.push({ asked: c.asked, run: t.live, n: t.n }); }); });
    s.mail.forEach((m, i) => {
      load(s); seen++;
      const msg = { snapshot_id: `${runs[m.run]}:${m.n}` };
      a.ctx.msg = msg; a.ctx.asked = m.asked;
      const drop = a.run('isOlder(msg, asked)'), old = a.old();
      const shown = drop ? s.shown : msg, shownRun = shown.snapshot_id.slice(0, 12);
      assert.ok(!old.includes(shownRun), 'the run on screen is in the old list');
      assert.ok(!old.includes(runs[s.live]), 'the live server is in the old list');
      assert.ok(old.length <= s.live, 'more old runs than restarts');
      if (drop) {
        drops++; assert.deepEqual(old, s.old, 'a drop taught something');
        if (m.run === s.live) assert.ok(s.shown.snapshot_id.startsWith(runs[m.run]) && Number(s.shown.snapshot_id.slice(13)) > m.n, 'newer data from the live server was dropped');
      }
      go((t) => { t.mail.splice(i, 1); t.shown = shown; t.old = old; });
    });
  };
  walk({ shown: null, old: [], ch: [], mail: [], live: 0, n: 0 }, 8);
  assert.ok(seen > 10000 && drops > 100 && restarts > 100, `too few orders: ${seen} arrivals, ${drops} drops, ${restarts} restarts`);
  console.log(`   ${seen} arrivals, ${drops} drops, ${restarts} restarts`);
});

// ----- waking up with a stream that still looks open but is silent -----
test('wake: the online event keeps the silent stream, and its read replaces the older data, with any ID', async () => {
  for (const at of [`${A}:6`, `${A}:10`, `${B}:1`, ...bad]) {
    const a = app(snap('before sleep', `${A}:5`)); a.open(); const r = a.online();
    eq(a.streams.length, 1); eq(a.gets.length, 1); await r(snap('current', at));
    eq(a.tag, 'current', `ID ${JSON.stringify(at)}`); eq(a.timers.length, 0);
    await a.online()(snap('next', `${B}:2`)); eq(a.tag, 'next', `after ${JSON.stringify(at)}`);
  }
});
test('wake after a restart: the new run wins, whichever of its read and the old stream arrives first', async () => {
  for (const first of ['stream', 'read']) {
    const a = app(snap('before sleep', `${A}:5`)), es = a.open(), r = a.online();
    const steps = [() => a.send(es, snap('buffered', `${A}:900`)), () => r(snap('new', `${B}:1`))];
    if (first === 'read') steps.reverse();
    for (const step of steps) await step();
    eq(a.tag, 'new', `${first} first`); await a.online()(snap('new 2', `${B}:2`)); eq(a.tag, 'new 2'); assert.deepEqual(a.old(), [A]);
  }
});
test('the same data with a different ID: a tick does not redraw, and a read is ordered by its ID', async () => {
  const a = app(snap('same', `${A}:5`)), es = a.open();
  a.tick(es, 'h-same', `${A}:6`); eq(a.count.draw, 0); eq(a.gets.length, 0); eq(a.id, `${A}:6`);
  await a.read()(snap('same', `${A}:5`)); eq(a.count.draw, 0); eq(a.id, `${A}:6`);
  await a.read()(snap('same', `${A}:7`)); eq(a.count.draw, 1); eq(a.id, `${A}:7`);
});
test('a refresh read with an unknown ID gets #158\'s check, which can drop one but not the next one', async () => {
  for (const id of bad) {
    const a = app(snap('shown', `${A}:5`)), es = a.open(), r = a.read();
    a.send(es, snap('stream', id)); await r(snap('dropped', id)); eq(a.tag, 'stream');
    await a.online()(snap('current', id)); eq(a.tag, 'current'); await a.online()(snap('valid', `${A}:1`)); eq(a.tag, 'valid');
  }
});

// ----- offline copy -----
test('live data always replaces the offline copy, even with a lower n', async () => {
  const a = app(snap('offline', `${A}:50`), { cached: true }); await a.read()(snap('live', `${A}:10`));
  eq(a.tag, 'live'); eq(a.ctx.SNAP_FROM_CACHE, false);
  const b = app(snap('offline', `${A}:50`), { cached: true }); b.send(b.open(), snap('live', `${A}:10`)); eq(b.tag, 'live');
});
test('an offline reply is used only if nothing is on screen', async () => {
  const a = app(); await a.read()(snap('offline', `${A}:5`), true); eq(a.tag, 'offline'); eq(a.ctx.SNAP_FROM_CACHE, true);
  const b = app(snap('shown', `${A}:5`)); await b.read()(snap('offline', `${A}:99`), true); eq(b.tag, 'shown');
});

// ----- edits -----
const ocr = (on, more = {}) => ({ ocr: { configured: true, enabled: on, fallback_configured: true, fallback_enabled: on, ...more } });
for (const [fn, key] of [['toggleOcr', 'enabled'], ['toggleOcrFallback', 'fallback_enabled']]) {
  test(`${fn}: a build from before the save can't undo it; a later one is applied`, async () => {
    const a = app(snap('s', `${A}:1`, ocr(false))), es = a.open(); a.run(`${fn}()`);
    await a.posts[0].ok({ ok: true, ...ocr(true), snapshot_id: `${A}:3` }); eq(a.id, `${A}:3`);
    a.send(es, snap('before', `${A}:2`, ocr(false))); eq(a.ctx.SNAP.ocr[key], true); eq(a.tag, 's');
    a.send(es, snap('after', `${A}:4`, ocr(false))); eq(a.tag, 'after');
  });
  test(`${fn}: the edit is skipped if the shown build started after the save`, async () => {
    const a = app(snap('s', `${A}:1`, ocr(false))), es = a.open(); a.run(`${fn}()`);
    a.send(es, snap('later', `${A}:4`, ocr(false))); await a.posts[0].ok({ ok: true, ...ocr(true), snapshot_id: `${A}:3` });
    eq(a.ctx.SNAP.ocr[key], false); eq(a.id, `${A}:4`);
  });
  test(`${fn}: a failed save changes nothing; a reply without a usable ID works as before`, async () => {
    const a = app(snap('s', `${A}:1`, ocr(false))); a.run(`${fn}()`); await a.posts[0].fail();
    eq(a.ctx.SNAP.ocr[key], false); eq(a.id, `${A}:1`);
    for (const id of [undefined, 'x', `${B}:9`]) {
      const b = app(snap('s', `${A}:5`, ocr(false))); b.run(`${fn}()`); await b.posts[0].ok({ ok: true, ...ocr(true), ...(id ? { snapshot_id: id } : {}) });
      eq(b.ctx.SNAP.ocr[key], true); eq(b.id, `${A}:5`);
    }
  });
}
const gh = (unread, through = 9) => ({ github_intake: { unread, owner_unread: unread, contributor_unread: 0, through } });
test('Clear: a build from before the save can\'t undo it, even if a snapshot arrived meanwhile', async () => {
  const a = app(snap('s', `${A}:1`, gh(3))), es = a.open(); a.run('ghClear()');
  a.send(es, snap('meanwhile', `${A}:2`, gh(3))); await a.posts[0].ok({ ok: true, snapshot_id: `${A}:4` });
  eq(a.ctx.SNAP.github_intake.unread, 0); eq(a.id, `${A}:4`); eq(a.gets.length, 1);
  a.send(es, snap('before', `${A}:3`, gh(3))); eq(a.ctx.SNAP.github_intake.unread, 0);
  a.send(es, snap('after', `${A}:5`, gh(1, 10))); eq(a.ctx.SNAP.github_intake.unread, 1);
});
test('Clear: newer activity or a later build on screen is kept, and a failed save changes nothing', async () => {
  const a = app(snap('s', `${A}:1`, gh(3))), es = a.open(); a.run('ghClear()');
  a.send(es, snap('more', `${A}:2`, gh(4, 10))); await a.posts[0].ok({ ok: true, snapshot_id: `${A}:3` });
  eq(a.ctx.SNAP.github_intake.unread, 4); eq(a.id, `${A}:2`);
  const b = app(snap('s', `${A}:1`, gh(3))), eb = b.open(); b.run('ghClear()');
  b.send(eb, snap('later', `${A}:5`, gh(2))); await b.posts[0].ok({ ok: true, snapshot_id: `${A}:3` });
  eq(b.ctx.SNAP.github_intake.unread, 2); eq(b.id, `${A}:5`);
  const c = app(snap('s', `${A}:1`, gh(3))); c.run('ghClear()'); await c.posts[0].fail(); eq(c.ctx.SNAP.github_intake.unread, 3); eq(c.id, `${A}:1`);
  const d = app(snap('s', undefined, gh(3))); d.run('ghClear()'); await d.posts[0].ok({ ok: true }); eq(d.ctx.SNAP.github_intake.unread, 0);
});

test('Clear updates the tile on screen, even if a snapshot replaced it and the IDs can\'t be compared', async () => {
  for (const [screen, next, saved] of [[`${A}:1`, `${A}:2`, undefined], [`${A}:1`, `${A}:2`, 'x'], [`${A}:1`, `${A}:2`, `${B}:9`], [`${A}:1`, `${B}:1`, `${A}:9`], [undefined, undefined, undefined], [undefined, undefined, `${A}:3`]]) {
    for (const through of [9, 10]) {                                         // 10: there is newer activity
      const a = app(snap('s', screen, gh(3))), es = a.open(); a.run('ghClear()');
      a.send(es, snap('replaced', next, gh(4, through))); eq(a.tag, 'replaced'); const id = a.id;
      await a.posts[0].ok({ ok: true, ...(saved === undefined ? {} : { snapshot_id: saved }) });
      const g = a.ctx.SNAP.github_intake, name = JSON.stringify([screen, next, saved, through]);
      assert.deepEqual([g.unread, g.owner_unread, g.contributor_unread], through === 9 ? [0, 0, 0] : [4, 4, 0], name);
      eq(a.id, id, name); eq(a.gets.length, 1, name);
    }
  }
});
test('Clear: a tile that has gone, an offline copy that was replaced, or a failed save', async () => {
  const a = app(snap('s', `${A}:1`, gh(3))), es = a.open(); a.run('ghClear()');
  a.send(es, snap('off', `${A}:2`, { github_intake: null })); await a.posts[0].ok({ ok: true }); eq(a.ctx.SNAP.github_intake, null); eq(a.gets.length, 1);
  const b = app(snap('offline', `${A}:5`, gh(3)), { cached: true }), eb = b.open(); b.run('ghClear()');
  b.send(eb, snap('live', `${A}:6`, gh(3))); await b.posts[0].ok({ ok: true }); eq(b.ctx.SNAP.github_intake.unread, 0); eq(b.id, `${A}:6`);
  const c = app(snap('s', `${A}:1`, gh(3))), ec = c.open(); c.run('ghClear()');
  c.send(ec, snap('replaced', `${A}:2`, gh(3))); const was = c.state(); await c.posts[0].fail(); eq(c.state(), was); eq(c.gets.length, 0);
});
for (const [name, press, want] of [['OCR', 'toggleOcr()', (s) => s.ocr.enabled], ['Clear', 'ghClear()', (s) => s.github_intake.unread === 0]]) {
  test(`${name}: a build between the screen's and the save is dropped; the next tick or snapshot replaces it, even if a read fails`, async () => {
    const start = () => {
      const a = app(snap('s', `${A}:1`, { ...ocr(false), ...gh(3) })), es = a.open(); a.run(press);
      return [a, es, a.posts[0].ok({ ok: true, ...(name === 'OCR' ? ocr(true) : {}), snapshot_id: `${A}:3` })];
    };
    const [a, es, saved] = start(); await saved; const n = a.gets.length;
    if (n) await a.gets[0](null);                                            // Clear's own read fails
    a.send(es, snap('saved', `${A}:2`, { ...ocr(true), ...gh(0) })); eq(a.tag, 's'); assert.ok(want(a.ctx.SNAP));
    a.tick(es, 'h-saved', `${A}:4`); eq(a.gets.length, n + 1); await a.gets[n](null); eq(a.tag, 's');
    a.tick(es, 'h-saved', `${A}:5`); eq(a.gets.length, n + 2); await a.gets[n + 1](snap('saved', `${A}:6`, { ...ocr(true), ...gh(0) }));
    eq(a.tag, 'saved'); eq(a.timers.length, 0); assert.ok(want(a.ctx.SNAP));
    const [b, eb, savedB] = start(); await savedB;
    b.send(eb, snap('between', `${A}:2`, { ...ocr(true), ...gh(0) })); eq(b.tag, 's');
    b.send(eb, snap('after', `${A}:4`, { ...ocr(true), ...gh(0) })); eq(b.tag, 'after');
  });
}

// ----- cost -----
test('normal use adds no reads, timers or redraws', () => {
  const a = app(snap('s', `${A}:1`)), es = a.open();
  for (let n = 2; n < 12; n++) { a.send(es, snap('t' + n, `${A}:${n * 2}`)); a.tick(es, 'h-t' + n, `${A}:${n * 2 + 1}`); }
  eq(a.gets.length, 0); eq(a.timers.length, 0); eq(a.streams.length, 1); eq(a.count.draw, 10); eq(a.count.conn, 10);
});

function ok(v) { assert.ok(v); }
let failed = 0;
for (const [name, fn] of cases) {
  try { await fn(); console.log(`ok   ${name}`); } catch (e) { failed++; console.log(`FAIL ${name}: ${String(e.message).split('\n').join(' ').slice(0, 160)}`); }
}
if (failed) { console.log(`${failed} of ${cases.length} snapshot order checks failed`); process.exit(1); }
console.log(`Dashboard snapshot order: all ${cases.length} checks passed`);
