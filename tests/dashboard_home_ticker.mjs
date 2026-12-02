// Home page (#190): the "Just finished" tickers in src/dashboard.html.
// Runs the page's own ticker code in node:vm with a small fake list, fake timers and fake animation frames.
// Covers: what the page no longer has, the order of the rows, chip colours, the lazy sentence fill, the motion
// state machine, reduced motion, and the jobs line under the eight rows.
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
const esc = (s) => String(s ?? '').replace(/[&<>"']/g, c => ({ '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;' }[c]));
const tickerCode = cut('// ---------- NOW: just finished ----------', 'const TICKER = makeTicker({');

// ---- 1. What Home no longer has, and the new order ----
{
  for (const gone of ['Since you last looked', 'digestBox', 'clientDigest', 'serverDigest', 'markDigestSeen', 'digest-seen', "cap('digest')", 'ps_seen', 'SNAP.digest']) {
    assert.ok(!page.includes(gone), `still in the page: ${gone}`);
  }
  assert.ok(!/scope:\s*'digest'/.test(page), 'the digest read mark is never posted');
  const now = cut('<section class="tab" id="tab-now"', '<!-- SWARM -->');
  const at = (id) => { const i = now.indexOf(`id="${id}"`); assert.ok(i >= 0, `${id} is on the Now tab`); return i; };
  assert.ok(at('pulseCard') < at('doneCard') && at('doneCard') < at('decisionsCard'), 'Pulse, then Just finished, then Recent decisions last');
  const rail = cut('<aside class="rail" id="needsRail"', '</aside>');
  assert.ok(rail.includes('id="needsCard"') && !rail.includes('decisionsCard'), 'Needs attention stays first; decisions are not beside it');
  const alerts = cut('function computeAlerts() {', '\n}\n');
  for (const kept of ['budget exhausted', 'Hardware queue', 'Rebase risk', 'unassigned', 'unread mail']) assert.ok(alerts.includes(kept), `alert kept: ${kept}`);
  for (const gone of ['blocked', 'blockers', 'failed', 'retry', 'underused']) assert.ok(!alerts.includes(gone), `Needs attention still warns about: ${gone}`);
}

// ---- a fake list: enough of the DOM for renderDone ----
function fakeCard() {
  const card = { hidden: true, builds: 0, rows: [], _html: '' };
  Object.defineProperty(card, 'innerHTML', {
    get() { return card._html; },
    set(html) {
      card._html = html; card.builds++;
      card.rows = [...html.matchAll(/<div class="tk-row( open)?" role="listitem" data-key="([^"]+)">([\s\S]*?)<\/button>\s*<\/div>/g)].map((m) => {
        const text = { cls: new Set(/class="tk-text wait"/.test(m[3]) ? ['wait'] : []), scrollLeft: 0, scrollWidth: 300, clientWidth: 200 };
        text.classList = { toggle: (c, on) => { if (on) text.cls.add(c); else text.cls.delete(c); }, contains: (c) => text.cls.has(c) };
        const parts = { '.tk-text': text,
          '.tk-in': { textContent: /<span class="tk-in">([\s\S]*?)<\/span>/.exec(m[3])[1] },
          '.tk-more': { textContent: /<span class="tk-more">([\s\S]*?)<\/span>/.exec(m[3])[1] },
          '.tk-age': { textContent: /<span class="tk-age"[^>]*>([\s\S]*?)<\/span>/.exec(m[3])[1] } };
        return { html: m[0], open: !!m[1], dataset: { key: m[2] }, querySelector: (sel) => parts[sel] || null, parts };
      });
    },
  });
  card.querySelector = (sel) => (sel === '.tk-row' ? card.rows[0] || null : null);
  card.querySelectorAll = (sel) => (sel === '.tk-row' ? card.rows : []);
  return card;
}
function makeApp(over = {}) {
  const timers = [];
  const calls = { api: [], set: [], changed: [], sync: 0 };
  const card = fakeCard(), cardEl = { hidden: true };
  const jl = { hidden: true, html: null, cls: new Set(), style: {}, querySelector: () => null };
  Object.defineProperty(jl, 'innerHTML', { get() { return jl.html; }, set(v) { jl.html = v; jl.builds = (jl.builds || 0) + 1; } });
  jl.classList = { toggle: (c, on) => { if (on) jl.cls.add(c); else jl.cls.delete(c); }, contains: (c) => jl.cls.has(c) };
  const ctx = {
    esc, card, cardEl, jl, calls, timers, calm: false,
    window: { matchMedia: () => ({ matches: ctx.calm }) },
    ms: (iso) => { const t = Date.parse(iso); return Number.isNaN(t) ? null : t; }, clock: (iso) => `at ${iso}`, clearTimeout: () => {},
    SNAP: { capabilities: ['completions'], completions: [] },
    UI: { tab: 'now' }, AUTH: { locked: false }, MODE: 'live',
    document: { hidden: false, addEventListener() {} },
    cap: (n) => ctx.SNAP.capabilities.includes(n),
    $: (id) => ({ doneCard: cardEl, doneBox: card, jobLine: jl }[id] || null),
    ago: (iso) => `<${iso}>`, agoWords: (iso) => `<${iso}> ago`,
    answers: {},
    api: async (url) => { calls.api.push(url); const key = decodeURIComponent(url.split('&id=')[1]); return (ctx.answers[key] || (() => ({ status: 202, json: async () => ({ pending: true }) })))(); },
    setTimeout: (fn, ms) => { timers.push({ fn, ms }); return timers.length; },
    TICKER: { set: (els) => calls.set.push(els), changed: (i) => calls.changed.push(i), sync: () => { calls.sync++; } },
    Set, Map, Array, String, Object, Math, encodeURIComponent, console,
    ...over,
  };
  vm.createContext(ctx);
  vm.runInContext(tickerCode + '\nthis.app = { doneRows, doneView, doneRowHtml, renderDone, doneAskLine, makeTicker, DONE, jobEvents, jobLineHtml, renderJobLine, JOBLINE };', ctx);
  return ctx;
}
const row = (type, id, status, tone, extra = {}) => ({ key: `${type}:${id}`, type, id, status, tone, title: `${type} ${id} title`, at: `t${id}`, peer: 'codex', line: null, ...extra });
const settle = () => new Promise((r) => setImmediate(r));

// ---- 2. Order: the server's last eight, newest first, as sent ----
{
  const c = makeApp();
  c.SNAP.completions = Array.from({ length: 11 }, (_, i) => row('item', 100 - i, 'succeeded', 'good', { line: `line ${i}` }));
  assert.deepEqual(c.app.doneRows().map(r => r.id), [100, 99, 98, 97, 96, 95, 94, 93], 'strictly the first eight, in the server order');
  c.app.renderDone();
  assert.equal(c.cardEl.hidden, false);
  assert.deepEqual(c.card.rows.map(r => r.dataset.key), ['item:100', 'item:99', 'item:98', 'item:97', 'item:96', 'item:95', 'item:94', 'item:93']);
  assert.ok(c.card.innerHTML.includes('Just finished'));
  assert.equal(c.calls.api.length, 0, 'rows that already have a sentence ask for nothing');

  c.SNAP.capabilities = [];
  assert.equal(c.app.doneRows().length, 0, 'an older server without the list');
  c.app.renderDone();
  assert.equal(c.cardEl.hidden, true, 'no list: the card is not shown');
  c.SNAP.capabilities = ['completions']; c.SNAP.completions = [];
  c.app.renderDone();
  assert.equal(c.cardEl.hidden, true, 'nothing finished yet: the card is not shown');
}

// ---- 3. Chips: what the thing is, with a colour and mark for what happened to it ----
{
  const c = makeApp();
  const cases = [
    [row('item', 1, 'created', 'info'), 'tc info', '+', 'new', 'item #1'],
    [row('item', 2, 'blocked', 'hold'), 'tc hold', '‖', 'blocked', 'item #2'],
    [row('item', 7, 'done', 'good'), 'tc good', '✓', 'done', 'item #7'],
    [row('item', 8, 'cancelled', 'neutral'), 'tc ', '–', 'cancelled', 'item #8'],
    [row('merge', 5, 'merged', 'good'), 'tc good', '✓', 'landed', 'merge #5'],
    [row('merge', 6, 'rejected', 'crit'), 'tc crit', '!', 'rejected', 'merge #6'],
    [row('milestone', 1, 'closed', 'good', { title: 'v8' }), 'tc good', '★', 'released', 'v8'],
    [row('item', 9, 'done', 'surprise'), 'tc ', '–', 'done', 'item #9'],
  ];
  for (const [r, cls, mark, said, what] of cases) {
    const v = c.app.doneView(r), html = c.app.doneRowHtml(v);
    assert.equal(v.mark, mark, r.key); assert.equal(v.said, said, r.key);
    assert.ok(html.includes(`<span class="${cls}"><u aria-hidden="true">${mark}</u><span class="tc-n">${what}</span></span>`), `${r.key}: ${html}`);
    assert.ok(html.includes(`aria-label="Open ${what}, ${said}"`), 'the chip says what happened without colour');
    assert.ok(html.includes(r.type === 'milestone' ? 'data-act="go" data-tab="work" data-seg="board"' : `data-act="ref" data-type="${r.type}" data-id="${r.id}"`), 'the chip opens the thing');
    assert.ok(html.indexOf('class="tc-hit"') < html.indexOf('class="tk-main"') && html.indexOf('class="tk-text') < html.indexOf('class="tk-age"'), 'chip pinned left, then the sentence, then the age');
    assert.ok(html.includes(`<span class="sr">${what}, ${said}, <t${r.id}> ago: </span>`), 'read aloud with its status');
  }
  const bad = c.app.doneRowHtml(c.app.doneView(row('item', 1, 'done', 'good', { title: '<img src=x onerror=1>', line: '"><script>x</script>', key: 'item:1"><b>' })));
  assert.ok(!bad.includes('<img') && !bad.includes('<script>') && !bad.includes('"><b>'), 'titles, sentences and keys are escaped');
  const plain = c.app.doneView(row('item', 1, 'created', 'info'));
  assert.equal(plain.text, 'item 1 title'); assert.equal(plain.wait, true, 'no sentence yet: the plain name, marked as being written');
  const said = c.app.doneView(row('item', 1, 'created', 'info', { line: '  Adds a jobs line to Home.  ' }));
  assert.equal(said.text, 'Adds a jobs line to Home.'); assert.equal(said.wait, false);
  assert.match(page, /\.tc\.info \{[^}]*var\(--accent-bg\)[^}]*var\(--accent\)/, 'the new chip uses the accent colour, not a success or failure colour');
  assert.match(page, /\.tc\.hold \{[^}]*var\(--warn-bg\)[^}]*var\(--warn\)/, 'the blocked chip is amber');
}
{ // the same thing changing again keeps its key and its place in the server order, and asks for the new sentence
  const c = makeApp();
  c.SNAP.completions = [row('item', 7, 'created', 'info', { line: 'What it is for.' }), row('merge', 5, 'merged', 'good', { line: 'x' })];
  c.app.renderDone();
  assert.equal(c.calls.api.length, 0);
  c.SNAP = { capabilities: ['completions'], completions: [row('item', 7, 'blocked', 'hold'), row('merge', 5, 'merged', 'good', { line: 'x' })] };
  c.app.renderDone();
  assert.deepEqual(c.card.rows.map(r => r.dataset.key), ['item:7', 'merge:5']);
  assert.ok(c.card.rows[0].html.includes('class="tc hold"'), 'the chip follows the change');
  assert.deepEqual(c.calls.api, ['/api/summary?kind=completion&id=item%3A7'], 'one row per thing, one new sentence per change');
}

// ---- 4. Lazy sentences: asked for at once when rows show, shown the moment they arrive ----
{
  const c = makeApp();
  c.SNAP.completions = [row('item', 3, 'failed', 'crit'), row('merge', 2, 'merged', 'good', { line: 'Search landed.' }), row('item', 1, 'done', 'good')];
  c.app.renderDone();
  assert.deepEqual(c.calls.api, ['/api/summary?kind=completion&id=item%3A3', '/api/summary?kind=completion&id=item%3A1'],
    'only the rows without a sentence, all in the same turn');
  assert.equal(c.timers.length, 0, 'nothing is delayed or staggered before asking');
  assert.equal(c.card.rows[0].parts['.tk-in'].textContent, 'item 3 title');
  assert.ok(c.card.rows[0].parts['.tk-text'].cls.has('wait') && !c.card.rows[1].parts['.tk-text'].cls.has('wait'));
  c.app.renderDone(); c.app.renderDone();
  assert.equal(c.calls.api.length, 2, 'drawing again never asks again');
  assert.equal(c.card.builds, 1, 'and never rebuilds the same rows');

  // the next snapshot brings one sentence: it goes into its row in place
  await settle();
  c.SNAP = { capabilities: ['completions'], completions: [row('item', 3, 'failed', 'crit', { line: 'Colab refused the G4 hold again.' }), row('merge', 2, 'merged', 'good', { line: 'Search landed.' }), row('item', 1, 'done', 'good')] };
  c.app.renderDone();
  assert.equal(c.card.builds, 1, 'a sentence arriving does not rebuild the list');
  assert.equal(c.card.rows[0].parts['.tk-in'].textContent, 'Colab refused the G4 hold again.');
  assert.ok(!c.card.rows[0].parts['.tk-text'].cls.has('wait'));
  assert.deepEqual(c.calls.changed, [0], 'only that row goes back to its start');
  assert.equal(c.card.rows[0].parts['.tk-more'].textContent, 'item 3 title · failed · codex', 'unfolded, it also names the thing');
  assert.equal(c.calls.api.length, 2);
}
{ // an answer that already has the sentence is shown straight away, without waiting for a snapshot
  const c = makeApp();
  c.answers['item:3'] = () => ({ status: 200, json: async () => ({ summary: 'Gate passed on maxq.' }) });
  c.SNAP.completions = [row('item', 3, 'succeeded', 'good')];
  c.app.renderDone();
  await settle();
  assert.equal(c.card.rows[0].parts['.tk-in'].textContent, 'Gate passed on maxq.');
  assert.equal(c.timers.length, 0, 'no retry is planned once it is here');
  c.SNAP = { capabilities: ['completions'], completions: [row('item', 3, 'succeeded', 'good')] };   // an older snapshot, built before the save
  c.app.renderDone();
  assert.equal(c.card.rows[0].parts['.tk-in'].textContent, 'Gate passed on maxq.', 'a late snapshot does not take it away');
  assert.equal(c.calls.api.length, 1);
}
{ // still being written: two more asks at most, then it waits for the stream
  const c = makeApp();
  c.SNAP.completions = [row('item', 3, 'failed', 'crit')];
  c.app.renderDone();
  await settle();
  assert.deepEqual(c.timers.map(t => t.ms), [6000]);
  c.timers[0].fn(); await settle();
  assert.deepEqual(c.timers.map(t => t.ms), [6000, 15000]);
  c.timers[1].fn(); await settle();
  assert.equal(c.calls.api.length, 3);
  assert.equal(c.timers.length, 2, 'no fourth ask');
  assert.ok(c.card.rows[0].parts['.tk-text'].cls.has('wait'));
}
{ // summaries are off, or the thing is gone: the plain name stays, unmarked, and nothing is asked again
  for (const answer of [() => ({ status: 200, json: async () => ({ pending: false, summary: null }) }), () => ({ status: 404, json: async () => ({}) })]) {
    const c = makeApp();
    c.answers['item:1'] = answer;
    c.SNAP.completions = [row('item', 1, 'done', 'good')];
    c.app.renderDone();
    await settle();
    assert.equal(c.card.rows[0].parts['.tk-in'].textContent, 'item 1 title');
    assert.ok(!c.card.rows[0].parts['.tk-text'].cls.has('wait'));
    c.app.renderDone();
    assert.equal(c.calls.api.length, 1); assert.equal(c.timers.length, 0);
  }
}
{ // nothing is asked for while the list is not being looked at
  for (const over of [{ UI: { tab: 'work' } }, { document: { hidden: true, addEventListener() {} } }, { AUTH: { locked: true } }, { MODE: 'replay' }]) {
    const c = makeApp(over);
    c.SNAP.completions = [row('item', 3, 'failed', 'crit')];
    c.app.renderDone();
    assert.equal(c.calls.api.length, 0, JSON.stringify(Object.keys(over)));
  }
  const c = makeApp();
  c.SNAP.completions = [row('item', 3, 'failed', 'crit'), row('item', 2, 'failed', 'crit')];
  c.app.renderDone();
  c.SNAP = { capabilities: ['completions'], completions: [row('item', 4, 'failed', 'crit'), row('item', 3, 'failed', 'crit')] };
  c.app.renderDone();
  assert.equal(c.card.builds, 2, 'a new completion redraws the list');
  assert.deepEqual(c.calls.api.map(u => u.split('id=')[1]), ['item%3A3', 'item%3A2', 'item%3A4'], 'only the new row is asked for');
  assert.ok(!c.app.DONE.asked.has('item:2'), 'rows that left the list are forgotten');
}
{ // unfolding a row redraws it open, and an open row has no ticker
  const c = makeApp();
  c.SNAP.completions = [row('item', 3, 'failed', 'crit', { line: 'a' }), row('item', 2, 'failed', 'crit', { line: 'b' })];
  c.app.renderDone();
  assert.ok(c.calls.set.at(-1).every(Boolean));
  c.app.DONE.open.add('item:2');
  c.app.renderDone();
  assert.ok(c.card.rows[1].open && c.card.rows[1].html.includes('aria-expanded="true"') && c.card.rows[0].html.includes('aria-expanded="false"'));
  assert.deepEqual([...c.calls.set.at(-1)].map(Boolean), [true, false]);
}

// ---- 5. Motion: rows roll in turn, the next starts as one reaches its end, round and round ----
function rig({ calm = false, active = true } = {}) {
  const st = { t: 0, timers: [], frames: [], nextId: 1, calm, active };
  const env = {
    raf: (f) => { const id = st.nextId++; st.frames.push({ id, f }); return id; },
    caf: (id) => { st.frames = st.frames.filter(x => x.id !== id); },
    setTimeout: (f, ms) => { const id = st.nextId++; st.timers.push({ id, f, at: st.t + ms }); return id; },
    clearTimeout: (id) => { st.timers = st.timers.filter(x => x.id !== id); },
    now: () => st.t, calm: () => st.calm, active: () => st.active,
  };
  const tk = makeApp().app.makeTicker(env);
  const run = (ms, each) => {       // 10 ms steps: timers that are due, then one animation frame
    for (const end = st.t + ms; st.t < end;) {
      st.t += 10;
      for (const x of st.timers.filter(x => x.at <= st.t)) { st.timers = st.timers.filter(y => y !== x); x.f(); }
      const fr = st.frames; st.frames = [];
      for (const x of fr) x.f(st.t);
      if (each) each(st.t);
    }
  };
  return { st, tk, run };
}
const line = (overflow) => ({ scrollLeft: 0, scrollWidth: 200 + overflow, clientWidth: 200 });

{ // A (140 px), B (fits), C (70 px): 70 px a second, a 1 s turn for a row with nothing to roll, 1 s at the end, 420 px a second back
  const { st, tk, run } = rig();
  const A = line(140), B = line(0), C = line(70);
  tk.set([A, B, C]); tk.sync();
  assert.equal(tk.state().running, true);
  run(990);
  assert.equal(A.scrollLeft, 0, 'the first row rests for a second before it moves');
  run(1020);                                              // 2010 ms
  assert.ok(A.scrollLeft > 65 && A.scrollLeft < 75, `halfway: ${A.scrollLeft}`);
  assert.deepEqual([...tk.state().rows], ['roll', 'idle', 'idle'], 'one row moves at a time on the way out');
  run(1000);                                              // 3010 ms: A reached its end at about 3010
  assert.equal(A.scrollLeft, 140);
  assert.equal(tk.state().rows[0], 'hold');
  run(500);
  assert.equal(A.scrollLeft, 140, 'it stays at its end for a second');
  assert.equal(B.scrollLeft, 0, 'a sentence that fits takes its turn without moving');
  run(600);                                               // 4110 ms: B's turn is over, C has started; A has started back
  assert.deepEqual([...tk.state().rows], ['back', 'idle', 'roll']);
  assert.ok(A.scrollLeft < 140 && A.scrollLeft > 0 && C.scrollLeft > 0, 'the row going back and the next row move together');
  run(400);
  assert.equal(A.scrollLeft, 0, 'back at the beginning');
  run(600);                                               // 5110 ms: C reached its end at about 5020
  assert.equal(C.scrollLeft, 70);
  assert.equal(tk.state().rows[0], 'roll', 'after the last row the first one starts again');
  let turns = 0, was = 0;
  run(30000, () => { if (A.scrollLeft === 140 && was !== 140) turns++; was = A.scrollLeft; });
  assert.ok(turns >= 5, `it keeps going round: ${turns}`);
  assert.ok(st.timers.length + st.frames.length > 0);
}
{ // two long rows next to each other: the second starts in the same frame the first reaches its end
  const { tk, run } = rig();
  const A = line(140), B = line(210);
  tk.set([A, B]); tk.sync();
  let seen = false;
  run(6000, () => {
    if (A.scrollLeft === 140 && !seen) { seen = true; assert.deepEqual([...tk.state().rows], ['hold', 'roll'], 'no wait between one row ending and the next starting'); }
    if (tk.state().rows[0] === 'roll') assert.notEqual(tk.state().rows[1], 'roll', 'never two rows on the way out');
  });
  assert.ok(seen);
}
{ // one long row alone: its next turn waits until it is back at its start
  const { tk, run } = rig();
  const A = line(70);
  tk.set([A]); tk.sync();
  run(2010);
  assert.equal(A.scrollLeft, 70); assert.equal(tk.state().waiting, 0);
  run(1000); assert.equal(tk.state().rows[0], 'back');
  run(400); assert.equal(tk.state().rows[0], 'roll', 'home, then round again');
  assert.ok(A.scrollLeft < 20);
}
{ // nothing to roll: nothing runs, and no timer is left ticking
  const { st, tk, run } = rig();
  const A = line(0), B = line(3);
  tk.set([A, B, null]); tk.sync();
  assert.equal(tk.state().running, false);
  assert.equal(st.timers.length + st.frames.length, 0);
  run(5000); assert.equal(A.scrollLeft + B.scrollLeft, 0);
  B.scrollWidth = 400;                                    // its sentence arrived and is long
  tk.changed(1); tk.sync();
  assert.equal(tk.state().running, true, 'a sentence that arrives long starts the tickers');
  run(2500); assert.ok(B.scrollLeft > 0);
}
{ // an unfolded row (no ticker) is skipped like a row that fits
  const { tk, run } = rig();
  const A = line(70), C = line(70);
  tk.set([A, null, C]); tk.sync();
  run(2010); assert.equal(A.scrollLeft, 70);
  run(900); assert.equal(C.scrollLeft, 0);
  run(300); assert.ok(C.scrollLeft > 0, 'after the open row took its one-second turn');
}
{ // a sentence that changes under a rolling row: it goes back to its start and the next row takes over
  const { tk, run } = rig();
  const A = line(140), B = line(140);
  tk.set([A, B]); tk.sync();
  run(2000); assert.ok(A.scrollLeft > 0);
  tk.changed(0);
  assert.equal(A.scrollLeft, 0);
  run(100); assert.deepEqual([...tk.state().rows], ['idle', 'roll']);
}
{ // a finger on the list: everything stops where it is, and starts over from the beginning four seconds later
  const { st, tk, run } = rig();
  const A = line(140), B = line(140);
  tk.set([A, B]); tk.sync();
  run(2000);
  const at = A.scrollLeft; assert.ok(at > 0);
  tk.hold(4000);
  assert.equal(tk.state().running, false);
  run(3900); assert.equal(A.scrollLeft, at, 'left where the finger found it');
  tk.set([A, B]); tk.sync();                              // a redraw in the meantime must not lose the restart
  run(200); assert.equal(A.scrollLeft, 0); assert.equal(tk.state().running, true);
  run(1500); assert.ok(A.scrollLeft > 0);
  assert.ok(st.timers.length + st.frames.length > 0);
}
{ // the page is not being looked at: it stops and goes back to the start; it starts again when it is
  const { st, tk, run } = rig();
  const A = line(140);
  tk.set([A]); tk.sync();
  run(2000); assert.ok(A.scrollLeft > 0);
  st.active = false; tk.sync();
  assert.equal(tk.state().running, false); assert.equal(A.scrollLeft, 0);
  assert.equal(st.timers.length + st.frames.length, 0, 'nothing is left running in the background');
  run(5000); assert.equal(A.scrollLeft, 0);
  st.active = true; tk.sync();
  run(1500); assert.ok(A.scrollLeft > 0);
}

// ---- 6. Reduced motion: nothing ever moves ----
{
  const { st, tk, run } = rig({ calm: true });
  const A = line(140), B = line(140);
  tk.set([A, B]); tk.sync(); tk.restart();
  assert.equal(tk.state().running, false);
  assert.equal(st.timers.length + st.frames.length, 0, 'no timer and no animation frame is even asked for');
  run(20000);
  assert.equal(A.scrollLeft + B.scrollLeft, 0);
  st.calm = false; tk.sync();
  run(2000); assert.ok(A.scrollLeft > 0);
  st.calm = true; tk.sync();                              // turned on while it runs
  assert.equal(tk.state().running, false); assert.equal(A.scrollLeft, 0);
  run(5000); assert.equal(A.scrollLeft, 0);
  assert.match(page, /calm: \(\) => window\.matchMedia\('\(prefers-reduced-motion: reduce\)'\)\.matches/, 'the page reads the reduced-motion setting each time');
  assert.match(page, /\.tk-text \{[^}]*overflow-x: auto/, 'a line can still be dragged sideways by hand');
}

// ---- 7. The jobs line: the last 30 job events as item tag, job tag pairs, with no AI ----
{
  const c = makeApp();
  const job = (id, status, started, finished, item = 190, name = `gate-${id}`) => ({ id, name, item_id: item, status, started_at: started, finished_at: finished });
  const jobs = [
    job(1, 'succeeded', '2026-12-02T01:00:00Z', '2026-12-02T01:30:00Z'),
    job(2, 'failed', '2026-12-02T01:10:00Z', '2026-12-02T01:20:00Z', 191),
    job(3, 'stopped', '2026-12-02T01:40:00Z', '2026-12-02T01:50:00Z', null, 'a-very-long-job-name-that-does-not-fit-the-tag-at-all'),
    job(4, 'running', '2026-12-02T01:45:00Z', null),
    job(5, 'staging', null, null),
    job(6, 'failed', '2026-12-02T02:00:00Z', '2026-12-02T02:00:00Z'),
  ];
  const ev = c.app.jobEvents(jobs);
  assert.deepEqual([...ev].map(e => `${e.job}:${e.kind}`), ['6:failed', '6:launched', '3:cancelled', '4:launched', '3:launched', '1:passed', '2:failed', '2:launched', '1:launched'],
    'launches and endings in one order, newest first; an end beats its own launch in the same second');
  assert.equal(ev.find(e => e.job === 3).item, null);

  const many = Array.from({ length: 40 }, (_, i) => job(100 + i, 'succeeded', `2026-12-02T03:${String(i).padStart(2, '0')}:00Z`, `2026-12-02T03:${String(i).padStart(2, '0')}:30Z`));
  const capped = c.app.jobEvents(many);
  assert.equal(capped.length, 30, 'the last 30 events');
  assert.equal(`${capped[0].job}:${capped[0].kind}`, '139:passed'); assert.equal(`${capped[29].job}:${capped[29].kind}`, '125:launched');
  assert.equal(c.app.jobEvents(null).length, 0); assert.equal(c.app.jobEvents([]).length, 0);

  const html = c.app.jobLineHtml(ev, false);
  const tags = [...html.split('aria-hidden="true" inert')[0].matchAll(/class="(jl-item|tc jl-job [a-z]*)"/g)].map(m => m[1].trim());
  assert.deepEqual(tags.slice(0, 5), ['jl-item', 'tc jl-job crit', 'jl-item', 'tc jl-job info', 'tc jl-job'], 'item tag, job tag, item tag, job tag; a job with no item has only its job tag');
  for (const [kind, cls, mark] of [['launched', 'info', '▸'], ['passed', 'good', '✓'], ['failed', 'crit', '!'], ['cancelled', '', '–']]) {
    const one = c.app.jobLineHtml([{ job: 9, name: 'n', item: 1, kind, at: '2026-12-02T01:00:00Z' }], true);
    assert.ok(one.includes(`class="tc jl-job ${cls}"`) && one.includes(`<u aria-hidden="true">${mark}</u>`) && one.includes(`aria-label="Job n, ${kind}, at 2026-12-02T01:00:00Z"`), kind);
  }
  assert.ok(html.includes('data-act="ref" data-type="item" data-id="191"') && html.includes('data-act="ref" data-type="job" data-id="2"'), 'each tag opens its item or its job');
  assert.ok(html.includes('title="a-very-long-job-name-that-does-not-fit-the-tag-at-all · cancelled · at 2026-12-02T01:50:00Z"'), 'the full name is in the tooltip');
  assert.match(page, /\.jl-name \{[^}]*max-width: 150px[^}]*text-overflow: ellipsis/, 'a long name is cut with an ellipsis');
  assert.ok(!c.app.jobLineHtml([{ job: 1, name: '<img onerror=1>', item: '"><b>', kind: 'failed', at: 'x' }], true).match(/<img|"><b>/), 'names and ids are escaped');
  assert.equal(html.split('class="jl-copy"').length - 1, 2, 'two copies, so the loop has no seam');
  assert.ok(/<div class="jl-copy" aria-hidden="true" inert>/.test(html), 'the second copy is for the eye only: not read out, not focusable');
  assert.match(page, /\.jl-track \{[^}]*animation: jl-roll var\(--jl-dur, 120s\) linear infinite/, 'it rolls the whole time');
  assert.match(page, /@keyframes jl-roll \{ to \{ transform: translateX\(-50%\); \} \}/);

  // drawn with the page: it makes no summary request, with or without the eight rows above it
  c.SNAP.jobs = jobs; c.SNAP.completions = [];
  c.app.renderDone();
  assert.equal(c.cardEl.hidden, false, 'job events alone are enough to show the card');
  assert.equal(c.jl.hidden, false);
  assert.ok(c.jl.html.includes('gate-6') && c.jl.html.includes('>Jobs<'));
  c.app.renderDone(); c.app.renderDone();
  assert.equal(c.jl.builds, 1, 'the same events are not drawn again, so the roll never restarts');
  await settle();
  assert.equal(c.calls.api.length, 0, 'the jobs line never asks for a sentence');
  assert.equal(c.timers.length, 0);
  assert.ok(!cut('// The jobs line, under the eight rows', '// The tickers. Rows roll in turn').includes('api('), 'its code has no request in it at all');
  c.SNAP.jobs = [...jobs, job(7, 'running', '2026-12-02T02:30:00Z', null)];
  c.app.renderDone();
  assert.equal(c.jl.builds, 2); assert.ok(c.jl.html.indexOf('gate-7') < c.jl.html.indexOf('gate-6'), 'a new event comes in at the front');
  c.SNAP.jobs = [];
  c.app.renderDone();
  assert.equal(c.jl.hidden, true); assert.equal(c.cardEl.hidden, true, 'nothing finished and no job events: no card');

  // reduced motion: one copy, no roll, and the row scrolls sideways by hand
  const calm = makeApp({ calm: true });
  calm.SNAP.jobs = jobs;
  calm.app.renderDone();
  assert.equal(calm.jl.html.split('class="jl-copy"').length - 1, 1, 'no second copy');
  assert.ok(calm.jl.cls.has('calm'));
  assert.match(page, /\.jl\.calm \.jl-track \{ animation: none; \}/);
  assert.match(page, /\.jl\.calm \.jl-view \{ overflow-x: auto;/);
  assert.match(page, /@media \(prefers-reduced-motion: reduce\) \{ \.jl-track \{ animation: none !important; \} \.jl-view \{ overflow-x: auto;/, 'and the style sheet says so too');
}

console.log('dashboard_home_ticker: ok');
