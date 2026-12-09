// The console feed (item #534, API contract rev 4): no console frames unless a console is on screen, and then only
// the consoles shown, in the form drawn, as changed lines. Runs the real functions from src/dashboard.html in
// node:vm, with made-up screens. Every case runs even if another one fails.
import assert from 'node:assert/strict';
import { readFileSync } from 'node:fs';
import vm from 'node:vm';

const page = readFileSync(new URL('../src/dashboard.html', import.meta.url), 'utf8');
function cut(a, b) {
  const s = page.indexOf(a), e = page.indexOf(b, s);
  assert.ok(s >= 0 && e > s, `anchor not found: ${a} .. ${b}`);
  return page.slice(s, e);
}
const code = [
  cut('let PANE_REDACTION_REV = null;', 'function renderConsoles(force)'),
  cut('function disconnectSse()', '// The copy for the next open.'),
].join('\n');
const settle = () => new Promise((r) => setImmediate(() => setImmediate(r)));

// Valid edits in the contract's form (the server finds smaller ones for scrolled output; any valid edits must apply).
function lineOps(oldText, newText) {
  const o = oldText.split('\n'), n = newText.split('\n');
  let p = 0; while (p < o.length && p < n.length && o[p] === n[p]) p++;
  let s = 0; while (s < o.length - p && s < n.length - p && o[o.length - 1 - s] === n[n.length - 1 - s]) s++;
  const om = o.slice(p, o.length - s), nm = n.slice(p, n.length - s);
  if (!om.length && !nm.length) return [];
  if (om.length !== nm.length) return [[p, om.length, nm]];
  const ops = [];
  for (let i = 0; i < om.length;) {
    if (om[i] === nm[i]) { i++; continue; }
    let j = i; while (j < om.length && om[j] !== nm[j]) j++;
    ops.push([p + i, j - i, nm.slice(i, j)]); i = j;
  }
  return ops;
}
const part = (oldText, newText) => ({ ops: lineOps(oldText, newText), lines: newText.split('\n').length, units: newText.length });
const screen = (spin, extra = []) => [...Array.from({ length: 30 }, (_, i) => (i === 28 ? `working ${spin}` : `row ${i}`)), ...extra].join('\n');
const whole = (peer, hash, text, form = 'ansi', more = {}) => ({ peer_id: peer, redaction_rev: 'rev1', width: 80, height: 50, content_hash: hash, updated_at: '2026-12-09T05:00:00Z', ...(form !== 'plain' ? { ansi_content: text } : {}), ...(form !== 'ansi' ? { plain_content: text } : {}), ...more });
const delta = (peer, base, hash, oldText, newText, form = 'ansi', more = {}) => ({ peer_id: peer, base_hash: base, content_hash: hash, redaction_rev: 'rev1', width: 80, height: 50, updated_at: '2026-12-09T05:00:04Z', ...(form !== 'plain' ? { ansi: part(oldText, newText) } : {}), ...(form !== 'ansi' ? { plain: part(oldText, newText) } : {}), ...more });

function app({ caps = ['panes.stream', 'session'], tab = 'swarm', seg = 'consoles', shape = 'agy:screen' } = {}) {
  const streams = [], gets = [], timers = [], count = { consoles: 0, session: 0, read: 0, doc: 0, fresh: 0, sse: 0, sseOff: 0 }, nop = () => {};
  const grid = { dataset: { shape } };
  const ctx = vm.createContext({
    EventSource: class { constructor(url) { this.url = url; this.on = {}; this.closed = false; streams.push(this); } addEventListener(ev, fn) { this.on[ev] = fn; } close() { this.closed = true; } },
    document: { hidden: false, querySelectorAll: () => [] }, console: { warn: nop }, encodeURIComponent,
    setTimeout: (fn, ms) => { const id = ++ctx.TIMER_N; timers.push({ fn, ms, id }); return id; }, clearTimeout: (id) => { const t = timers.find((x) => x.id === id); if (t) t.fn = null; }, TIMER_N: 0, setInterval: (fn, ms) => { ctx.NET = { fn, ms }; return 1; },
    AUTH: { lockAll: false, locked: false, locking: false }, isUnlocked: () => ctx.UNLOCKED !== false,
    SNAP: { capabilities: caps, peers: [{ id: 'agy' }, { id: 'claude' }, { id: 'codex' }] }, CONN: 'live',
    cap: (name) => !!ctx.SNAP && ctx.SNAP.capabilities.includes(name),
    UI: { tab, seg: { swarm: seg }, consoleMode: 'screen' }, PANES: {}, PANES_FROZEN: false, STREAMS: {}, HTML_CACHE: {},
    READ: null, PEER_OPEN: null, PEER_MODE: 'overview', DOC: null, SHEETS: [], ES: null, ES_RETRY: 0,
    $: (id) => (id === 'consolesGrid' ? grid : null),
    renderConsoles: () => { count.consoles++; }, renderPeer: nop, renderSession: () => { count.session++; }, readDraw: () => { count.read++; },
    statusDoc: (peer) => ({ html: 'status ' + (ctx.PANES[peer]?.plain_content || ''), statusPeer: peer }), renderDoc: () => { count.doc++; },
    updateConsoleFreshness: () => { count.fresh++; },
    connectSse: () => { count.sse++; ctx.ES = { _noPanes: ctx.cap('panes.stream'), close: nop }; },
    api: (url, opts) => new Promise((r) => gets.push({ url, opts, reply: (status, body, headers = {}) => { r({ ok: status >= 200 && status < 300, status, json: async () => body, headers: { get: (k) => headers[k] ?? null } }); return settle(); } })),
  });
  vm.runInContext(code, ctx);
  const run = (s) => vm.runInContext(s, ctx);
  ctx.NOW = 1_800_000_000_000; run('Date.now = () => NOW');   // the page's clock, moved by hand
  const a = {
    ctx, grid, streams, gets, timers, count, run,
    sync: () => run('syncPaneFeed()'),
    get feed() { return streams.filter((s) => !s.closed && s.url.startsWith('/api/panes/stream')); },
    get es() { return a.feed[a.feed.length - 1]; },
    send: (es, ev, d) => es.on[ev]({ data: JSON.stringify(d) }),
    get panes() { return run('PANES'); },
    // Lets every waiting timer's time pass, then runs them.
    runTimers: () => { const due = timers.splice(0); ctx.NOW += Math.max(0, ...due.filter((t) => t.fn).map((t) => t.ms || 0)); for (const t of due) if (t.fn) t.fn(); },
    net: () => ctx.NET.fn(),
  };
  return a;
}

let failed = 0, ran = 0;
async function test(name, fn) {
  ran++;
  try { await fn(); console.log('ok   ' + name); } catch (e) { failed++; console.log('FAIL ' + name + '\n     ' + String(e && e.stack || e).split('\n').slice(0, 4).join('\n     ')); }
}

// ---------- when anything is read ----------
await test('no console on screen: no stream, no read', async () => {
  for (const where of [{ tab: 'now' }, { tab: 'swarm', seg: 'peers' }, { tab: 'work' }]) {
    const a = app(where); a.sync();
    assert.equal(a.streams.length, 0, JSON.stringify(where)); assert.equal(a.gets.length, 0);
  }
});
await test('a console on screen: one stream, for the consoles shown, in the form drawn', async () => {
  const a = app({ shape: 'agy:screen' }); a.sync();
  assert.deepEqual(a.streams.map((s) => s.url), ['/api/panes/stream?peers=agy&form=ansi']);
  a.sync(); a.sync();
  assert.equal(a.streams.length, 1, 'asking again changes nothing');
  const wide = app({ shape: 'codex|agy|claude:raw' }); wide.sync();
  assert.equal(wide.es.url, '/api/panes/stream?peers=agy%2Cclaude%2Ccodex&form=ansi', 'ids sorted; raw is the ANSI text too');
  const reader = app({ shape: 'claude:reader' }); reader.sync();
  assert.equal(reader.es.url, '/api/panes/stream?peers=claude&form=plain');
});
await test('another console, another form, or leaving: the stream is closed, and reopened only if still needed', async () => {
  const a = app({ shape: 'agy:screen' }); a.sync(); const first = a.es;
  a.grid.dataset.shape = 'claude:screen'; a.sync();
  assert.ok(first.closed); assert.equal(a.es.url, '/api/panes/stream?peers=claude&form=ansi');
  a.grid.dataset.shape = 'claude:reader'; a.sync();
  assert.equal(a.es.url, '/api/panes/stream?peers=claude&form=plain'); assert.equal(a.feed.length, 1);
  a.ctx.UI.tab = 'work'; a.sync();
  assert.equal(a.feed.length, 0, 'left the consoles: closed'); assert.equal(a.streams.length, 3, 'and nothing opened');
});
await test('frozen, hidden, locked or signed out: nothing is followed', async () => {
  for (const [name, off, on] of [
    ['frozen', (c) => { c.PANES_FROZEN = true; }, (c) => { c.PANES_FROZEN = false; }],
    ['hidden', (c) => { c.document.hidden = true; }, (c) => { c.document.hidden = false; }],
    ['locked', (c) => { c.AUTH.locked = true; }, (c) => { c.AUTH.locked = false; }],
    ['all devices locked', (c) => { c.AUTH.lockAll = true; }, (c) => { c.AUTH.lockAll = false; }],
    ['locking', (c) => { c.AUTH.locking = true; }, (c) => { c.AUTH.locking = false; }],
    ['signed out', (c) => { c.UNLOCKED = false; }, (c) => { c.UNLOCKED = true; }],
  ]) {
    const a = app(); a.sync(); assert.equal(a.feed.length, 1, name);
    off(a.ctx); a.sync(); assert.equal(a.feed.length, 0, `${name}: closed`);
    on(a.ctx); a.sync(); assert.equal(a.feed.length, 1, `${name}: back`);
  }
});
await test('reading mode, the evidence sheet and the old session tail each follow their own console', async () => {
  const a = app({ tab: 'now' });
  a.run("READ = { peer: 'codex', from: 'console' }"); a.sync();
  assert.equal(a.es.url, '/api/panes/stream?peers=codex&form=ansi');
  a.run("READ = { peer: 'codex', from: 'terminal' }"); a.sync();
  assert.equal(a.feed.length, 0, 'the terminal has its own stream');
  a.run("READ = null; DOC = { statusPeer: 'agy', html: '' }; SHEETS.push('artifactModal')"); a.sync();
  assert.equal(a.es.url, '/api/panes/stream?peers=agy&form=plain');
  a.run("READ = { peer: 'claude', from: 'console' }"); a.sync();
  assert.equal(a.es.url, '/api/panes/stream?peers=agy%2Cclaude&form=both', 'two forms wanted: both');
  a.run("READ = null; DOC = null; SHEETS.length = 0; PEER_OPEN = 'agy'; PEER_MODE = 'session'"); a.sync();
  assert.equal(a.feed.length, 0, 'a server with session history: the session view reads no console');
  const old = app({ tab: 'now', caps: ['panes.stream'] });
  old.run("PEER_OPEN = 'agy'; PEER_MODE = 'session'"); old.sync();
  assert.equal(old.es.url, '/api/panes/stream?peers=agy&form=plain');
});
await test('more consoles on screen than the stream takes: every one is read from /api/panes, none is left out', async () => {
  const ids = Array.from({ length: 17 }, (_, i) => `p${String(i).padStart(2, '0')}`);
  const sixteen = app({ shape: ids.slice(0, 16).join('|') + ':screen' }); sixteen.sync();
  assert.equal(sixteen.feed.length, 1, '16 consoles: still the stream'); assert.equal(sixteen.gets.length, 0);
  assert.equal(decodeURIComponent(sixteen.es.url), `/api/panes/stream?peers=${ids.slice(0, 16).join(',')}&form=ansi`);
  const a = app({ shape: ids.join('|') + ':screen' }); a.sync();
  assert.equal(a.streams.length, 0, '17 consoles: no stream that would leave one out');
  assert.equal(a.gets.length, 1); assert.equal(a.gets[0].url, '/api/panes?form=ansi', 'every pane, in the form drawn');
  const panes = Object.fromEntries(ids.map((p) => [p, whole(p, 'h-' + p, 'text ' + p)]));
  await a.gets[0].reply(200, { redaction_rev: 'rev1', panes: { ...panes, elsewhere: whole('elsewhere', 'h', 'not on screen') } }, { ETag: 'W/"aaaaaaaaaaaaaaaa"' });
  assert.deepEqual(Object.keys(a.panes).sort(), ids, 'all 17 on screen are held, and only those');
  assert.equal(a.panes.p16.ansi_content, 'text p16'); assert.equal(a.count.consoles, 1);
  a.runTimers(); assert.equal(JSON.stringify(a.gets[1].opts), JSON.stringify({ headers: { 'If-None-Match': 'W/"aaaaaaaaaaaaaaaa"' } }));
  assert.equal(a.run('PANE_FEED_POLLS'), 0, 'only this view reads; a smaller one uses the stream again');
  a.grid.dataset.shape = 'p00:screen'; a.sync();
  assert.equal(a.feed.length, 1); assert.equal(a.es.url, '/api/panes/stream?peers=p00&form=ansi');
  // Reading mode for the 17th console while all are shown: it is among those read.
  const r = app({ shape: ids.join('|') + ':reader' }); r.run("READ = { peer: 'p16', from: 'console' }"); r.sync();
  assert.equal(r.gets[0].url, '/api/panes?form=both'); assert.ok(r.run('PANE_FEED.peers').includes('p16'));
});
await test('an id the stream would refuse: those consoles are read from /api/panes too, not dropped', async () => {
  const a = app({ shape: 'agy|odd id:screen' }); a.sync();
  assert.equal(a.streams.length, 0); assert.equal(a.gets[0].url, '/api/panes?form=ansi');
  await a.gets[0].reply(200, { redaction_rev: 'rev1', panes: { agy: whole('agy', 'h1', 'one'), 'odd id': whole('odd id', 'h2', 'two') } }, {});
  assert.equal(a.panes['odd id'].ansi_content, 'two'); assert.equal(a.panes.agy.ansi_content, 'one');
});

// ---------- an older server, and a server that changes ----------
await test('an older server: no feed stream, and refreshPanes reads /api/panes as before', async () => {
  const a = app({ caps: ['session'] }); a.sync();
  assert.equal(a.streams.length, 0);
  a.ctx.applyPanesPayload = (d) => { a.ctx.GOT = d; return true; };
  a.run('refreshPanes()');
  assert.equal(a.gets.length, 1); assert.equal(a.gets[0].url, '/api/panes'); assert.equal(a.gets[0].opts, undefined);
});
await test('a server with the feed: refreshPanes reads nothing; it only follows what is on screen', async () => {
  const a = app({ tab: 'now' });
  assert.equal(await a.run('refreshPanes()'), false);
  assert.equal(a.gets.length, 0); assert.equal(a.streams.length, 0);
  const b = app(); b.run('refreshPanes()');
  assert.equal(b.gets.length, 0); assert.equal(b.es.url, '/api/panes/stream?peers=agy&form=ansi');
});
await test('the main stream asks for no console frames exactly when the server has the feed', async () => {
  assert.ok(page.includes("new EventSource('/api/stream?slim=1&hb=1&bounded=1' + (noPanes ? '&panes=0' : '')"));
  assert.ok(page.includes("const noPanes = typeof paneFeedOn === 'function' && paneFeedOn();"));
  // The server gains the feed while the page is open (a deploy): the main stream is opened again, without frames.
  const a = app({ caps: ['session'] });
  a.run('ES = { _noPanes: false, close() { this.shut = true; } }'); a.sync();
  assert.equal(a.count.sse, 0, 'same server: the main stream is left alone');
  a.ctx.SNAP.capabilities.push('panes.stream'); const before = a.run('ES'); a.sync();
  assert.ok(before.shut); assert.equal(a.count.sse, 1); assert.equal(a.run('ES._noPanes'), true);
  assert.equal(a.feed.length, 1, 'and the console on screen gets its stream');
  // And loses it (a rollback): frames come on the main stream again, and the feed is closed.
  a.ctx.SNAP.capabilities = ['session']; a.sync();
  assert.equal(a.count.sse, 2); assert.equal(a.run('ES._noPanes'), false); assert.equal(a.feed.length, 0);
});
await test('closing the main stream closes the feed', async () => {
  const a = app(); a.sync(); assert.equal(a.feed.length, 1);
  a.run('disconnectSse()');
  assert.equal(a.feed.length, 0); assert.equal(a.run('PANE_FEED'), null);
});

// ---------- applying what arrives ----------
await test('a whole pane, then deltas: the text held equals the server\'s, and each console view is drawn', async () => {
  const a = app(); a.sync(); const es = a.es;
  const t1 = screen('⠋ 1s'), t2 = screen('⠙ 2s 😀'), t3 = screen('⠙ 2s 😀', ['out 1', 'out 2']);
  a.send(es, 'pane', whole('agy', 'h1', t1));
  assert.equal(a.panes.agy.ansi_content, t1); assert.equal(a.run('PANE_REDACTION_REV'), 'rev1'); assert.equal(a.count.consoles, 1);
  a.send(es, 'ready', { peers: ['agy'] });
  const d2 = delta('agy', 'h1', 'h2', t1, t2);
  assert.deepEqual(d2.ansi.ops, [[28, 1, ['working ⠙ 2s 😀']]]);
  a.send(es, 'pane_delta', d2);
  assert.equal(a.panes.agy.ansi_content, t2); assert.equal(a.panes.agy.content_hash, 'h2'); assert.equal(a.panes.agy.updated_at, '2026-12-09T05:00:04Z');
  a.send(es, 'pane_delta', delta('agy', 'h2', 'h3', t2, t3, 'ansi', { width: 120, height: 40 }));
  assert.equal(a.panes.agy.ansi_content, t3); assert.deepEqual([a.panes.agy.width, a.panes.agy.height], [120, 40]);
  assert.equal(a.count.consoles, 3); assert.equal(a.feed.length, 1, 'the stream stays open');
  assert.equal(a.run('SSE_PANE_SEQ'), 3, 'each one outdates a /api/panes read that started earlier');
});
await test('several edits in one delta are applied from the last to the first', async () => {
  const a = app(); a.sync(); const es = a.es;
  const t1 = ['a', 'b', 'c', 'd', 'e', 'f'].join('\n'), t2 = ['A', 'b', 'C', 'C2', 'e', 'F'].join('\n');
  a.send(es, 'pane', whole('agy', 'h1', t1));
  // Hand-made, in old positions: replace 0; replace 2..3 with two lines; replace 5.
  a.send(es, 'pane_delta', { ...delta('agy', 'h1', 'h2', t1, t2), ansi: { ops: [[0, 1, ['A']], [2, 2, ['C', 'C2']], [5, 1, ['F']]], lines: 6, units: t2.length } });
  assert.equal(a.panes.agy.ansi_content, t2);
  // Lines added and removed in one delta.
  const t3 = ['A', 'new', 'b', 'C', 'e'].join('\n');
  a.send(es, 'pane_delta', { ...delta('agy', 'h2', 'h3', t2, t3), ansi: { ops: [[1, 0, ['new']], [3, 1, []], [5, 1, []]], lines: 5, units: t3.length } });
  assert.equal(a.panes.agy.ansi_content, t3); assert.equal(a.feed.length, 1);
});
await test('both forms: each text follows its own edits', async () => {
  const a = app({ tab: 'now' }); a.run("READ = { peer: 'agy', from: 'console' }; DOC = { statusPeer: 'agy', html: '' }; SHEETS.push('artifactModal')"); a.sync(); const es = a.es;
  assert.ok(es.url.endsWith('form=both'));
  a.send(es, 'pane', { ...whole('agy', 'h1', 'x'), ansi_content: '\u001b[1mone\u001b[0m\ntwo', plain_content: 'one\ntwo' });
  a.send(es, 'pane_delta', { peer_id: 'agy', base_hash: 'h1', content_hash: 'h2', redaction_rev: 'rev1', width: 80, height: 50, updated_at: 't', ansi: part('\u001b[1mone\u001b[0m\ntwo', '\u001b[1mone\u001b[0m\nTWO'), plain: part('one\ntwo', 'one\nTWO') });
  assert.equal(a.panes.agy.ansi_content, '\u001b[1mone\u001b[0m\nTWO'); assert.equal(a.panes.agy.plain_content, 'one\nTWO');
  assert.ok(a.count.read >= 2, 'reading mode is drawn'); assert.ok(a.count.doc >= 1, 'the evidence sheet follows the terminal');
});
await test('a delta that does not fit is never applied: the stream is opened again and starts whole', async () => {
  const t1 = screen('1'), t2 = screen('2');
  const cases = {
    'no pane held': (a, es) => a.send(es, 'pane_delta', delta('claude', 'h1', 'h2', t1, t2)),
    'made from another screen': (a, es) => a.send(es, 'pane_delta', delta('agy', 'h0', 'h2', t1, t2)),
    'no redaction set named': (a, es) => a.send(es, 'pane_delta', delta('agy', 'h1', 'h2', t1, t2, 'ansi', { redaction_rev: undefined })),
    'a form not held': (a, es) => a.send(es, 'pane_delta', delta('agy', 'h1', 'h2', t1, t2, 'plain')),
    'wrong line count': (a, es) => { const d = delta('agy', 'h1', 'h2', t1, t2); d.ansi.lines++; a.send(es, 'pane_delta', d); },
    'wrong length': (a, es) => { const d = delta('agy', 'h1', 'h2', t1, t2); d.ansi.units--; a.send(es, 'pane_delta', d); },
    'an edit past the end': (a, es) => { const d = delta('agy', 'h1', 'h2', t1, t2); d.ansi.ops = [[30, 1, ['x']]]; a.send(es, 'pane_delta', d); },
    'a negative edit': (a, es) => { const d = delta('agy', 'h1', 'h2', t1, t2); d.ansi.ops = [[-1, 1, ['x']]]; a.send(es, 'pane_delta', d); },
    'an edit that is not a list': (a, es) => { const d = delta('agy', 'h1', 'h2', t1, t2); d.ansi.ops = ['x']; a.send(es, 'pane_delta', d); },
    'edits that are not a list': (a, es) => { const d = delta('agy', 'h1', 'h2', t1, t2); d.ansi.ops = 'x'; a.send(es, 'pane_delta', d); },
  };
  for (const [name, bad] of Object.entries(cases)) {
    const a = app(); a.sync(); const es = a.es;
    a.send(es, 'pane', whole('agy', 'h1', t1)); a.send(es, 'ready', { peers: ['agy'] });
    const drawn = a.count.consoles;
    bad(a, es);
    assert.equal(a.panes.agy.ansi_content, t1, `${name}: the text held is untouched`); assert.equal(a.panes.agy.content_hash, 'h1', name);
    assert.equal(a.count.consoles, drawn, `${name}: nothing drawn`);
    assert.ok(es.closed, `${name}: closed`); assert.equal(a.feed.length, 0, name);
    a.runTimers();
    assert.equal(a.feed.length, 1, `${name}: opened again`); assert.equal(a.es.url, es.url);
    a.send(a.es, 'pane', whole('agy', 'h2', t2));
    assert.equal(a.panes.agy.ansi_content, t2, `${name}: whole again`);
    a.send(es, 'pane', whole('agy', 'old', 'late')); a.send(es, 'pane_delta', delta('agy', 'h2', 'h9', t2, t1));
    assert.equal(a.panes.agy.content_hash, 'h2', `${name}: the closed stream's late events change nothing`);
  }
});
await test('a whole pane replaces the other form held from before; a changed redaction set clears drawn consoles', async () => {
  const a = app(); a.run("PANES.agy = { peer_id: 'agy', content_hash: 'old', ansi_content: 'old ansi', plain_content: 'old plain', width: 80, height: 50, updated_at: 't0' }; PANE_REDACTION_REV = 'rev0'; STREAMS['term:agy:reader'] = {}; STREAMS['chat:agy'] = {}");
  a.sync(); a.send(a.es, 'pane', whole('agy', 'h1', 'new'));
  assert.equal(a.panes.agy.ansi_content, 'new'); assert.equal(a.panes.agy.plain_content, undefined, 'the plain text was of an older screen');
  assert.equal(a.run('PANE_REDACTION_REV'), 'rev1'); assert.equal(a.run("STREAMS['term:agy:reader']"), undefined); assert.ok(a.run("STREAMS['chat:agy']"));
});
await test('capture times alone: the label is refreshed, nothing is drawn again; a console with no screen is dropped', async () => {
  const a = app({ shape: 'agy|claude:screen' }); a.sync(); const es = a.es;
  a.run("PANES.claude = { peer_id: 'claude', content_hash: 'stale', ansi_content: 'stale' }");
  a.send(es, 'pane', whole('agy', 'h1', 'x'));
  a.send(es, 'ready', { peers: ['agy'] });
  assert.equal(a.panes.claude, undefined, 'the server has no screen for it now'); assert.equal(a.count.consoles, 2);
  a.send(es, 'panes_meta', { updated_at: { agy: '2026-12-09T05:09:00Z', nobody: 'x' }, redaction_rev: 'rev1' });
  assert.equal(a.panes.agy.updated_at, '2026-12-09T05:09:00Z'); assert.equal(a.count.fresh, 1); assert.equal(a.count.consoles, 2);
  a.send(es, 'pane_gone', { peer_id: 'agy' });
  assert.equal(a.panes.agy, undefined); assert.equal(a.count.consoles, 3);
  es.on.pane({ data: 'not json' }); a.send(es, 'pane', null); a.send(es, 'pane', { peer_id: 'bad id', ansi_content: 'x' }); a.send(es, 'pane', { peer_id: 7, ansi_content: 'x' });
  assert.deepEqual(Object.keys(a.panes), [], 'malformed events are ignored');
});

// ---------- a new redaction set (review #1495, finding 12) ----------
// What each view would draw from at the moment it is drawn: the consoles held, by peer.
function watchDraws(a) {
  const seen = [];
  a.ctx.renderConsoles = () => { a.count.consoles++; seen.push(JSON.parse(JSON.stringify(a.panes))); };
  return seen;
}
const OLD = 'old-set text with SECRET-LITERAL-1 in it';
await test('two consoles, a new redaction set on the stream: the other console\'s old text is dropped before any view is drawn', async () => {
  const a = app({ shape: 'agy|claude:screen' }); const seen = watchDraws(a); a.sync(); const es = a.es;
  a.send(es, 'pane', whole('agy', 'a1', OLD)); a.send(es, 'pane', whole('claude', 'c1', OLD + ' (claude)')); a.send(es, 'ready', { peers: ['agy', 'claude'] });
  a.run("PANES.codex = { peer_id: 'codex', content_hash: 'x0', ansi_content: 'left from an earlier view, SECRET-LITERAL-1', plain_content: 'SECRET-LITERAL-1' }");
  a.run("STREAMS['term:claude:reader'] = {}");
  seen.length = 0;
  // The rules change: the server sends each followed console whole, agy first.
  a.send(es, 'pane', whole('agy', 'a2', 'new-set text [REDACTED]', 'ansi', { redaction_rev: 'rev2' }));
  assert.equal(seen.length, 1, 'the views are drawn once, for agy');
  assert.equal(JSON.stringify(Object.keys(seen[0])), '["agy"]', 'and at that moment only the new-set console is held');
  assert.ok(!JSON.stringify(seen).includes('SECRET-LITERAL-1'), 'no view could draw old-set text');
  assert.equal(a.panes.claude, undefined, 'claude waits for its own new-set screen'); assert.equal(a.panes.codex, undefined, 'a console left from an earlier view is dropped too');
  assert.equal(a.run('PANE_REDACTION_REV'), 'rev2'); assert.equal(a.run("STREAMS['term:claude:reader']"), undefined, 'drawn histories are cleared as before');
  a.send(es, 'pane', whole('claude', 'c2', 'claude [REDACTED]', 'ansi', { redaction_rev: 'rev2' }));
  assert.equal(a.panes.claude.ansi_content, 'claude [REDACTED]'); assert.equal(a.panes.agy.ansi_content, 'new-set text [REDACTED]', 'a console of the new set is kept');
  assert.ok(!JSON.stringify(seen).includes('SECRET-LITERAL-1')); assert.equal(a.feed.length, 1, 'the stream stays open');
});
await test('two consoles, a new redaction set while reading /api/panes: consoles not in the answer are dropped before it is installed', async () => {
  const a = app({ shape: 'agy:screen' }); a.run('PANE_FEED_POLLS = NOW'); const seen = watchDraws(a); a.sync();
  await a.gets[0].reply(200, { redaction_rev: 'rev1', panes: { agy: whole('agy', 'a1', OLD) } }, { ETag: 'W/"aaaaaaaaaaaaaaaa"' });
  a.run("PANES.claude = { peer_id: 'claude', content_hash: 'c1', ansi_content: 'claude, earlier view, SECRET-LITERAL-1', plain_content: 'SECRET-LITERAL-1' }");
  seen.length = 0; a.runTimers();
  await a.gets[1].reply(200, { redaction_rev: 'rev2', panes: { agy: whole('agy', 'a2', 'agy [REDACTED]', 'ansi', { redaction_rev: 'rev2' }) } }, { ETag: 'W/"bbbbbbbbbbbbbbbb"' });
  assert.equal(seen.length, 1); assert.equal(JSON.stringify(Object.keys(seen[0])), '["agy"]');
  assert.ok(!JSON.stringify(seen).includes('SECRET-LITERAL-1')); assert.equal(a.panes.claude, undefined); assert.equal(a.panes.agy.ansi_content, 'agy [REDACTED]');
  // The same redaction set: a console of another view is left alone.
  a.run("PANES.codex = { peer_id: 'codex', content_hash: 'x', ansi_content: 'codex' }"); a.runTimers();
  await a.gets[2].reply(200, { redaction_rev: 'rev2', panes: { agy: whole('agy', 'a3', 'agy 3', 'ansi', { redaction_rev: 'rev2' }) } }, {});
  assert.equal(a.panes.codex.ansi_content, 'codex');
});
await test('a new redaction set named by edits or by capture times: everything held is dropped, drawn away, and read again whole', async () => {
  for (const [name, send] of [
    ['edits', (a, es) => a.send(es, 'pane_delta', delta('agy', 'a1', 'a2', OLD, 'x', 'ansi', { redaction_rev: 'rev2' }))],
    ['capture times', (a, es) => a.send(es, 'panes_meta', { updated_at: { agy: 't' }, redaction_rev: 'rev2' })],
  ]) {
    const a = app({ shape: 'agy|claude:screen' }); const seen = watchDraws(a); a.sync(); const es = a.es;
    a.send(es, 'pane', whole('agy', 'a1', OLD)); a.send(es, 'pane', whole('claude', 'c1', OLD)); a.send(es, 'ready', { peers: ['agy', 'claude'] });
    seen.length = 0; send(a, es);
    assert.equal(JSON.stringify(a.panes), '{}', `${name}: nothing of the old set is held`);
    assert.equal(seen.length, 1, `${name}: the views are drawn again`); assert.equal(JSON.stringify(seen[0]), '{}', `${name}: from nothing`);
    assert.ok(es.closed, `${name}: the stream is closed`); a.runTimers();
    assert.equal(a.feed.length, 1, `${name}: and opened again, which starts with whole consoles`);
  }
});
await test('reading mode: a console that is gone is cleared from the view, and the same screen coming back is drawn again', async () => {
  const calls = [], el = { textContent: '', classList: { toggle() {} } };
  const ctx = vm.createContext({ READ: { peer: 'agy', from: 'console' }, TERM: null, PANES: {}, PANE_REDACTION_REV: 'rev1', PANES_FROZEN: false, CONN: 'live',
    READ_VIEW: { draw: (s) => calls.push('draw ' + s.rows.join('|')), clear: () => calls.push('clear') }, consoleScreen: (s) => ({ rows: [s.ansi_content] }),
    $: () => el, agoWords: () => 'a moment ago', termLive: () => false, termLiveText: () => '' });
  vm.runInContext(cut('function readDraw() {', '\nfunction readClosed'), ctx);
  const run = (s) => vm.runInContext(s, ctx);
  run("PANES.agy = { content_hash: 'h1', width: 80, height: 50, ansi_content: 'screen one', updated_at: 't' }; readDraw()");
  assert.deepEqual(calls, ['draw screen one']); assert.equal(el.textContent, 'Live');
  run('readDraw()'); assert.equal(calls.length, 1, 'unchanged: not drawn again');
  run('delete PANES.agy; readDraw()');
  assert.deepEqual(calls, ['draw screen one', 'clear'], 'the last screen does not stay under "No screen"'); assert.equal(el.textContent, 'No screen');
  run('readDraw(); readDraw()'); assert.equal(calls.length, 2, 'cleared once');
  run("PANES.agy = { content_hash: 'h1', width: 80, height: 50, ansi_content: 'screen one', updated_at: 't' }; readDraw()");
  assert.deepEqual(calls.slice(2), ['draw screen one'], 'the same screen coming back is drawn');
  // Held in the other form only (its ANSI text is on the way): what is drawn stays.
  run("PANES.agy = { content_hash: 'h2', width: 80, height: 50, plain_content: 'plain only', updated_at: 't' }; readDraw()");
  assert.equal(calls.length, 3);
});

// ---------- when the stream cannot be opened ----------
await test('the stream drops after working: opened again after 3 s, still as a stream', async () => {
  const a = app(); a.sync(); const es = a.es;
  a.send(es, 'pane', whole('agy', 'h1', 'x')); a.send(es, 'ready', { peers: ['agy'] });
  es.onerror(); es.onerror();
  assert.ok(es.closed); assert.equal(a.timers.filter((t) => t.fn).length, 1); assert.equal(a.timers.find((t) => t.fn).ms, 3000);
  // The 3 s are kept: neither the once-a-second net nor a redraw opens the same consoles sooner (review #1473).
  a.net(); a.sync(); a.ctx.NOW += 1000; a.net(); a.ctx.NOW += 1900; a.net(); a.run('refreshPanes()');
  assert.equal(a.feed.length, 0, 'nothing opened in the first 2.9 s'); assert.equal(a.streams.length, 1);
  assert.equal(a.timers.filter((t) => t.fn).length, 1, 'and the retry is still set');
  a.ctx.NOW += 100; a.timers.splice(0).forEach((t) => t.fn && t.fn());
  assert.equal(a.feed.length, 1, 'at 3 s it is opened again'); assert.equal(a.streams.length, 2);
  assert.equal(a.gets.length, 0); assert.equal(a.run('PANE_FEED_POLLS'), 0);
});
await test('A fails, B opens and fails, back to A inside its wait: each feed keeps its own retry time', async () => {
  // Review #1475: retry times are kept per feed, and opening another feed never clears one.
  const m = app(); m.sync(); m.send(m.es, 'ready', { peers: [] }); m.es.onerror();            // A (agy) fails at 0 s: not before 3 s
  m.ctx.NOW += 1000; m.grid.dataset.shape = 'claude:screen'; m.net(); const bEs = m.es;
  assert.equal(bEs.url, '/api/panes/stream?peers=claude&form=ansi', 'B opens at once');
  m.send(bEs, 'ready', { peers: [] }); bEs.onerror();                                          // B fails at 1 s: not before 4 s
  assert.equal(JSON.stringify([...m.run('PANE_FEED_HOLDS').keys()]), JSON.stringify(['agy:ansi', 'claude:ansi']), "B's wait did not replace A's");
  m.ctx.NOW += 1000; m.grid.dataset.shape = 'agy:screen'; m.net(); m.sync();                   // back to A at 2 s
  assert.equal(m.feed.length, 0, 'A is not opened inside its 3 s'); assert.equal(m.streams.length, 2);
  assert.equal(m.timers.filter((t) => t.fn).length, 1); assert.equal(m.timers.filter((t) => t.fn)[0].ms, 1000, "the rest of A's time");
  m.ctx.NOW += 1000; m.timers.splice(0).forEach((t) => t.fn && t.fn());                        // 3 s
  assert.equal(m.feed.length, 1); assert.equal(m.es.url, '/api/panes/stream?peers=agy&form=ansi');
  m.grid.dataset.shape = 'claude:screen'; m.net();                                             // B again at 3 s: still inside its own wait
  assert.equal(m.feed.length, 0, 'B waits for its own time, and A\'s feed is closed'); assert.equal(m.timers.filter((t) => t.fn)[0].ms, 1000);
  m.ctx.NOW += 1000; m.net();
  assert.equal(m.es.url, '/api/panes/stream?peers=claude&form=ansi'); assert.equal(m.run('PANE_FEED_HOLDS.size'), 0);
});
await test('while one console waits to be retried, another console opens at once; a lost retry is picked up by the net', async () => {
  const a = app(); a.sync(); a.send(a.es, 'ready', { peers: [] }); a.es.onerror();
  a.grid.dataset.shape = 'claude:screen'; a.net();
  assert.equal(a.feed.length, 1); assert.equal(a.es.url, '/api/panes/stream?peers=claude&form=ansi');
  assert.equal(a.timers.filter((t) => t.fn).length, 0, 'the old retry is dropped');
  // Back to the first console inside its 3 s (review #1475): the other feed is closed, and the first still waits out its time.
  a.ctx.NOW += 1000; a.grid.dataset.shape = 'agy:screen'; a.net(); a.sync();
  assert.equal(a.feed.length, 0, 'not reopened early by leaving and coming back'); assert.equal(a.streams.length, 2);
  assert.equal(a.timers.filter((t) => t.fn).length, 1); assert.equal(a.timers.filter((t) => t.fn)[0].ms, 2000, 'the rest of the 3 s');
  a.ctx.NOW += 1900; a.net(); assert.equal(a.feed.length, 0);
  a.ctx.NOW += 100; a.timers.splice(0).forEach((t) => t.fn && t.fn());
  assert.equal(a.feed.length, 1); assert.equal(a.es.url, '/api/panes/stream?peers=agy&form=ansi'); assert.equal(a.run('PANE_FEED_HOLDS.size'), 0, 'its time passed: the wait is gone');
  // Away and not back: the wait for the first console does not hold up any other.
  const o = app(); o.sync(); o.send(o.es, 'ready', { peers: [] }); o.es.onerror();
  o.grid.dataset.shape = 'claude:screen'; o.net(); o.grid.dataset.shape = 'codex:screen'; o.net();
  assert.equal(o.es.url, '/api/panes/stream?peers=codex&form=ansi'); assert.equal(o.feed.length, 1);
  // Hidden during the wait (the retry timer is cleared with the streams): once the time has passed, the net opens it.
  const b = app(); b.sync(); b.send(b.es, 'ready', { peers: [] }); b.es.onerror();
  b.run('disconnectSse()'); b.net(); assert.equal(b.feed.length, 0);
  b.ctx.NOW += 3000; b.net(); assert.equal(b.feed.length, 1);
  // A delta that does not fit: the short wait (300 ms) is kept as well.
  const c = app(); c.sync(); c.send(c.es, 'pane', whole('agy', 'h1', 'x')); c.send(c.es, 'pane_delta', delta('agy', 'h0', 'h2', 'x', 'y'));
  c.net(); assert.equal(c.feed.length, 0); c.ctx.NOW += 300; c.net(); assert.equal(c.feed.length, 1);
});
await test('the stream never opens, twice, while the main stream is live: /api/panes is read instead, with its tag', async () => {
  const a = app({ shape: 'agy|claude:screen' }); a.sync();
  a.es.onerror(); a.runTimers();
  assert.equal(a.feed.length, 1, 'one failure: tried again'); assert.equal(a.gets.length, 0);
  a.es.onerror(); a.runTimers();
  assert.equal(a.feed.length, 0); assert.equal(a.run('PANE_FEED_POLLS'), a.ctx.NOW, 'reading took over now');
  assert.equal(a.gets.length, 1); assert.equal(a.gets[0].url, '/api/panes?peers=agy%2Cclaude&form=ansi'); assert.equal(a.gets[0].opts, undefined);
  await a.gets[0].reply(200, { redaction_rev: 'rev1', panes: { agy: whole('agy', 'h1', 'one') } }, { ETag: 'W/"aaaaaaaaaaaaaaaa"' });
  assert.equal(a.panes.agy.ansi_content, 'one'); assert.equal(a.panes.claude, undefined); assert.equal(a.count.consoles, 1);
  assert.equal(a.timers.find((t) => t.fn).ms, 4000);
  a.runTimers();
  assert.equal(JSON.stringify(a.gets[1].opts), JSON.stringify({ headers: { 'If-None-Match': 'W/"aaaaaaaaaaaaaaaa"' } }), 'the next read names the copy held');
  await a.gets[1].reply(304, null);
  assert.equal(a.panes.agy.ansi_content, 'one'); assert.equal(a.count.consoles, 1, 'unchanged: nothing drawn');
  a.runTimers();
  await a.gets[2].reply(200, { redaction_rev: 'rev1', panes: { agy: whole('agy', 'h2', 'two'), claude: whole('claude', 'c1', 'c') } }, { ETag: 'W/"bbbbbbbbbbbbbbbb"' });
  assert.equal(a.panes.agy.ansi_content, 'two'); assert.equal(a.panes.claude.ansi_content, 'c');
  // Leaving the consoles stops the reads; a read still under way changes nothing when it answers.
  a.runTimers(); assert.equal(a.gets.length, 4);
  a.ctx.UI.tab = 'now'; a.sync();
  await a.gets[3].reply(200, { redaction_rev: 'rev1', panes: { agy: whole('agy', 'h3', 'late') } }, { ETag: 'W/"cccccccccccccccc"' });
  assert.equal(a.panes.agy.ansi_content, 'two'); a.runTimers(); assert.equal(a.gets.length, 4, 'no further read');
  // Back on the consoles: read again (no stream is tried for the rest of this page's life).
  a.ctx.UI.tab = 'swarm'; a.sync();
  assert.equal(a.gets.length, 5); assert.equal(a.feed.length, 0);
});
await test('a stream that opens and soon drops, three times in a row, switches to reading; one that lasted starts the count again', async () => {
  // Review #1495, finding 11: `ready` no longer resets the count.
  const a = app(); a.sync();
  const dropAfter = (ms) => { a.send(a.es, 'ready', { peers: [] }); a.ctx.NOW += ms; a.es.onerror(); a.runTimers(); };
  dropAfter(6000); dropAfter(6000);
  assert.equal(a.run('PANE_FEED_POLLS'), 0, 'two short lives: still the stream'); assert.equal(a.feed.length, 1); assert.equal(a.gets.length, 0);
  dropAfter(40000);
  assert.equal(a.run('PANE_FEED_FAILS'), 0, 'it lasted 30 s: healthy, the count starts again'); assert.equal(a.feed.length, 1);
  dropAfter(6000); dropAfter(6000);
  assert.equal(a.run('PANE_FEED_POLLS'), 0);
  a.send(a.es, 'ready', { peers: [] }); a.ctx.NOW += 6000; a.es.onerror();
  assert.equal(a.run('PANE_FEED_POLLS'), a.ctx.NOW, 'the third short life in a row: reading takes over'); a.runTimers();
  assert.equal(a.feed.length, 0); assert.equal(a.gets.length, 1); assert.equal(a.gets[0].url, '/api/panes?peers=agy&form=ansi');
  // A never-opened stream after one short life still counts toward its own limit of two.
  const b = app(); b.sync(); b.send(b.es, 'ready', { peers: [] }); b.es.onerror(); b.runTimers();
  b.es.onerror(); assert.ok(b.run('PANE_FEED_POLLS') > 0);
});
await test('reading lasts 10 minutes, then the stream is tried again', async () => {
  const a = app(); a.run('PANE_FEED_POLLS = NOW; PANE_FEED_FAILS = 3'); a.sync();
  await a.gets[0].reply(200, { redaction_rev: 'rev1', panes: { agy: whole('agy', 'h1', 'one') } }, { ETag: 'W/"aaaaaaaaaaaaaaaa"' });
  a.ctx.NOW += 599000 - 4000; a.runTimers(); assert.equal(a.gets.length, 2, 'inside the 10 minutes: still reading'); assert.equal(a.feed.length, 0);
  await a.gets[1].reply(304, null);
  a.ctx.NOW += 1000; a.runTimers(); a.runTimers();
  assert.equal(a.gets.length, 2, 'no further read'); assert.equal(a.feed.length, 1, 'the stream is opened'); assert.equal(a.run('PANE_FEED_POLLS'), 0); assert.equal(a.run('PANE_FEED_FAILS'), 0);
  assert.equal(a.panes.agy.ansi_content, 'one', 'what was read stays until the stream sends the console whole');
  // A view opened after the 10 minutes uses the stream at once.
  const b = app({ tab: 'now' }); b.run('PANE_FEED_POLLS = NOW'); b.ctx.NOW += 600000; b.ctx.UI.tab = 'swarm'; b.sync();
  assert.equal(b.feed.length, 1); assert.equal(b.gets.length, 0);
});
await test('failures while the main stream is not live do not switch to reading', async () => {
  const a = app(); a.ctx.CONN = 'reconnecting'; a.sync();
  for (let i = 0; i < 4; i++) { a.es.onerror(); a.runTimers(); }
  assert.equal(a.run('PANE_FEED_POLLS'), 0); assert.equal(a.gets.length, 0); assert.equal(a.feed.length, 1);
});
await test('a read that a newer event overtook is dropped; a refused read keeps the copy held', async () => {
  const a = app(); a.run('PANE_FEED_POLLS = NOW'); a.sync();
  a.run('SSE_PANE_SEQ++');   // something newer arrived while the read was under way
  await a.gets[0].reply(200, { redaction_rev: 'rev1', panes: { agy: whole('agy', 'h1', 'old') } }, { ETag: 'W/"aaaaaaaaaaaaaaaa"' });
  assert.equal(a.panes.agy, undefined);
  a.runTimers(); assert.equal(a.gets[1].opts, undefined, 'its tag was not kept either');
  await a.gets[1].reply(200, { redaction_rev: 'rev1', panes: { agy: whole('agy', 'h1', 'one') } }, { ETag: 'W/"aaaaaaaaaaaaaaaa"' });
  a.runTimers(); await a.gets[2].reply(500, { error: 'x' });
  assert.equal(a.panes.agy.ansi_content, 'one');
  a.runTimers(); assert.equal(a.gets.length, 4, 'and it is tried again');
});
await test('the once-a-second net only runs while the page is visible', async () => {
  const a = app(); assert.equal(a.ctx.NET.ms, 1000);
  a.ctx.NET.fn(); assert.equal(a.feed.length, 1);
  a.ctx.UI.tab = 'now'; a.ctx.NET.fn(); assert.equal(a.feed.length, 0, 'a view left by any path is noticed');
  a.ctx.UI.tab = 'swarm'; a.ctx.document.hidden = true; a.ctx.NET.fn(); assert.equal(a.feed.length, 0);
});
await test('the views tell the feed: consoles, reading mode, the evidence sheet, coming back, and the first load', async () => {
  const fn = (name, end) => cut(`function ${name}(`, end);
  assert.ok(fn('renderConsoles', '\nfunction updateConsoleFreshness').includes("if (typeof syncPaneFeed === 'function') syncPaneFeed();"));
  assert.ok(fn('openReading', '\nfunction fullEl').includes("if (typeof syncPaneFeed === 'function') syncPaneFeed();"));
  assert.ok(fn('openStatusEvidence', '\nlet DISMISSED_ALERTS').includes("if (typeof syncPaneFeed === 'function') syncPaneFeed();"));
  assert.ok(page.includes('connectSse(); refreshSnapshot(); mapVisibilityChanged(); syncPaneFeed();'));
  assert.ok(page.includes("const feed = !!SNAP && typeof paneFeedOn === 'function' && paneFeedOn();"));
  assert.ok(page.includes("feed ? { ok: false } : api('/api/panes').catch(() => ({ ok: false }))"), 'a saved copy from a server with the feed: no pane read at start');
  // A console held only in the other form is not blanked while its text is on the way.
  assert.ok(fn('renderConsoles', '\nfunction updateConsoleFreshness').includes("if (s && s[mode === 'reader' ? 'plain_content' : 'ansi_content'] == null) return;"));
  assert.ok(fn('readDraw', '\nfunction readClosed').includes('if (s && s.ansi_content != null && READ.sig !== sig'));
});

console.log(failed ? `Dashboard pane feed: ${failed} of ${ran} checks FAILED` : `Dashboard pane feed: all ${ran} checks passed`);
process.exit(failed ? 1 : 0);
