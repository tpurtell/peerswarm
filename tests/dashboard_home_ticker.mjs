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
const unesc = (h) => h.replace(/<[^>]+>/g, '').replace(/&lt;/g, '<').replace(/&gt;/g, '>').replace(/&quot;/g, '"').replace(/&#39;/g, "'").replace(/&amp;/g, '&');
function inner(html) { // an element whose markup can be set, and whose text is that markup without its tags
  const el = { html };
  Object.defineProperty(el, 'innerHTML', { get() { return el.html; }, set(v) { el.html = v; } });
  Object.defineProperty(el, 'textContent', { get() { return unesc(el.html); }, set(v) { el.html = esc(v); } });
  return el;
}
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
          '.tk-in': inner(/<span class="tk-in">([\s\S]*?)<\/span>/.exec(m[3])[1]),
          '.tk-more': { textContent: /<span class="tk-more">([\s\S]*?)<\/span>/.exec(m[3])[1] },
          '.tk-age': { textContent: /<span class="tk-age"[^>]*>([\s\S]*?)<\/span>/.exec(m[3])[1] },
          '.tk-sr': { textContent: /<span class="sr tk-sr">([\s\S]*?)<\/span>/.exec(m[3])[1] } };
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
  // the jobs line: its label button and its list are there once the line has been drawn
  // Its strip is the rolling part; a tag is found again by its event (in the list) or its id (on the strip), as the page asks for it.
  const doc = { hidden: false, addEventListener() {}, activeElement: null };
  const jlList = { hidden: true, html: '', builds: 0 };
  Object.defineProperty(jlList, 'innerHTML', { get() { return jlList.html; }, set(v) { jlList.html = v; jlList.builds++; } });
  const strip = { attrs: {}, btns: [], setAttribute(k, v) { this.attrs[k] = v; }, removeAttribute(k) { delete this.attrs[k]; }, querySelectorAll: () => strip.btns };
  const jl = { hidden: true, html: null, cls: new Set(), style: {}, list: jlList, strip, focused: [] };
  const part = (extra) => ({ _in: jl, id: '', dataset: {}, closest: () => null, focus() { doc.activeElement = this; jl.focused.push(this.id || `${this.dataset.type}:${this.dataset.ev || this.dataset.id}`); }, ...extra });
  const jlLabel = part({ id: 'jobLineTitle', attrs: {}, setAttribute(k, v) { this.attrs[k] = v; } });
  jl.label = jlLabel;
  jl.tag = (type, where, key) => part({ dataset: where === 'list' ? { type, ev: key } : { type, id: key }, closest: (sel) => (where === 'list' && sel === '.jl-list' ? jlList : null) });
  jl.contains = (x) => !!x && x._in === jl;
  jl.querySelector = (sel) => {
    if (!jl.html) return null;
    if (sel === '.jl-h') return jlLabel;
    if (sel === '.jl-list') return jlList;
    if (sel === '.jl-view') return strip;
    let m = /^\.jl-list \[data-type="(\w+)"\]\[data-ev="([^"]+)"\]$/.exec(sel);
    if (m) return new RegExp(`data-type="${m[1]}" data-id="[^"]*" data-ev="${m[2]}"`).test(jlList.html) ? jl.tag(m[1], 'list', m[2]) : null;
    m = /^\.jl-copy:not\(\[inert\]\) \[data-type="(\w+)"\]\[data-id="([^"]+)"\]$/.exec(sel);
    if (m) return jl.html.includes(`data-type="${m[1]}" data-id="${m[2]}"`) ? jl.tag(m[1], 'strip', m[2]) : null;
    return null;
  };
  Object.defineProperty(jl, 'innerHTML', { get() { return jl.html; }, set(v) {
    jl.html = v; jl.builds = (jl.builds || 0) + 1; jlLabel.attrs = { 'aria-expanded': 'false' }; jlList.html = ''; jlList.hidden = true; strip.attrs = {};
    strip.btns = Array.from({ length: (v.split('aria-hidden="true" inert')[0].match(/role="button"/g) || []).length }, () => ({ tabIndex: 0 }));
    if (doc.activeElement && doc.activeElement._in === jl) doc.activeElement = null;   // the old control is gone with the old markup
  } });
  jl.classList = { toggle: (c, on) => { if (on) jl.cls.add(c); else jl.cls.delete(c); }, contains: (c) => jl.cls.has(c) };
  const ctx = {
    esc, card, cardEl, jl, calls, timers, calm: false, CHEV: '<chev/>', CSS: { escape: (v) => String(v) },
    window: { matchMedia: () => ({ matches: ctx.calm }) },
    ms: (iso) => { const t = Date.parse(iso); return Number.isNaN(t) ? null : t; }, clock: (iso) => `at ${iso}`, clearTimeout: () => {},
    SNAP: { capabilities: ['completions', 'job_events'], completions: [], job_events: [] },
    UI: { tab: 'now' }, AUTH: { locked: false }, MODE: 'live',
    document: doc,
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
  vm.runInContext(tickerCode + '\nthis.app = { doneRows, doneView, doneRowHtml, renderDone, doneAskLine, makeTicker, DONE, doneLineHtml, jobEvents, jobLineHtml, jobListHtml, renderJobLine, JOBLINE, doneToggle, JOBS_KEY };', ctx);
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
  c.SNAP.capabilities = ['completions', 'job_events']; c.SNAP.completions = [];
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
    assert.ok(html.includes(`<span class="sr tk-sr">${what}, ${said}, <t${r.id}> ago: </span>`), 'read aloud with its status');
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
  c.SNAP = { capabilities: ['completions', 'job_events'], job_events: [], completions: [row('item', 7, 'blocked', 'hold'), row('merge', 5, 'merged', 'good', { line: 'x' })] };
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
  c.SNAP = { capabilities: ['completions', 'job_events'], job_events: [], completions: [row('item', 3, 'failed', 'crit', { line: 'Colab refused the G4 hold again.' }), row('merge', 2, 'merged', 'good', { line: 'Search landed.' }), row('item', 1, 'done', 'good')] };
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
  c.SNAP = { capabilities: ['completions', 'job_events'], job_events: [], completions: [row('item', 3, 'succeeded', 'good')] };   // an older snapshot, built before the save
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
{ // locked, or a server error, says nothing about the sentence: the row keeps waiting and is asked for again
  for (const status of [401, 500, 503]) {
    const c = makeApp();
    c.answers['item:1'] = () => ({ status, json: async () => ({ error: 'x' }) });
    c.SNAP.completions = [row('item', 1, 'done', 'good')];
    c.app.renderDone();
    await settle();
    assert.ok(c.card.rows[0].parts['.tk-text'].cls.has('wait'), `${status}: not given up on`);
    assert.equal(c.app.DONE.off.size, 0);
    assert.deepEqual(c.timers.map(t => t.ms), [6000], `${status}: one more try is planned`);
    c.answers['item:1'] = () => ({ status: 200, json: async () => ({ summary: 'Here now.' }) });
    c.timers[0].fn(); await settle();
    assert.equal(c.card.rows[0].parts['.tk-in'].textContent, 'Here now.');
  }
  const unlock = cut('async function unlocked() {', '\n}\n');
  assert.ok(unlock.includes('DONE.asked.clear(); DONE.off.clear();'), 'unlocking asks again for whatever was refused while locked');
}
{ // what the page remembers is per change, as the server's hash is: a thing that changes again starts clean
  const c = makeApp();
  c.answers['item:7'] = () => ({ status: 200, json: async () => ({ summary: 'Done: the kernel port landed.' }) });
  c.SNAP.completions = [row('item', 7, 'done', 'good', { at: 't-first' })];
  c.app.renderDone(); await settle();
  assert.equal(c.card.rows[0].parts['.tk-in'].textContent, 'Done: the kernel port landed.');
  assert.equal(c.card.rows[0].parts['.tk-sr'].textContent, 'item #7, done, <t-first> ago: ');

  // reopened and closed again: same key and status, a later time, and the server has no sentence for it yet
  c.answers['item:7'] = () => ({ status: 202, json: async () => ({ pending: true }) });
  c.SNAP = { capabilities: ['completions', 'job_events'], job_events: [], completions: [row('item', 7, 'done', 'good', { at: 't-second' })] };
  c.app.renderDone(); await settle();
  assert.equal(c.card.builds, 2, 'a change redraws the row');
  assert.equal(c.card.rows[0].parts['.tk-in'].textContent, 'item 7 title', 'the sentence for the earlier close is not shown for this one');
  assert.ok(c.card.rows[0].parts['.tk-text'].cls.has('wait'));
  assert.equal(c.calls.api.length, 2, 'and the new one is asked for');
  assert.deepEqual([...c.app.DONE.lines.keys()], [], 'nothing is kept for a change that is no longer shown');

  // an "off" answer for one change does not silence the next change of the same thing
  const d = makeApp();
  d.answers['item:9'] = () => ({ status: 404, json: async () => ({}) });
  d.SNAP.completions = [row('item', 9, 'created', 'info')];
  d.app.renderDone(); await settle();
  assert.ok(!d.card.rows[0].parts['.tk-text'].cls.has('wait'));
  d.SNAP = { capabilities: ['completions', 'job_events'], job_events: [], completions: [row('item', 9, 'blocked', 'hold', { at: 't-later' })] };
  d.app.renderDone();
  assert.ok(d.card.rows[0].parts['.tk-text'].cls.has('wait'));
  assert.equal(d.calls.api.length, 2);
}
{ // the age that is read aloud moves with the age that is shown
  const c = makeApp();
  let n = 1;
  c.agoWords = (iso) => `${n}m ago`; c.ago = (iso) => `${n}m`;
  c.SNAP.completions = [row('item', 1, 'done', 'good', { line: 'x' })];
  c.app.renderDone();
  assert.equal(c.card.rows[0].parts['.tk-sr'].textContent, 'item #1, done, 1m ago: ');
  n = 5; c.app.renderDone();
  assert.equal(c.card.builds, 1);
  assert.equal(c.card.rows[0].parts['.tk-age'].textContent, '5m');
  assert.equal(c.card.rows[0].parts['.tk-sr'].textContent, 'item #1, done, 5m ago: ');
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
  c.SNAP = { capabilities: ['completions', 'job_events'], job_events: [], completions: [row('item', 4, 'failed', 'crit'), row('item', 3, 'failed', 'crit')] };
  c.app.renderDone();
  assert.equal(c.card.builds, 2, 'a new completion redraws the list');
  assert.deepEqual(c.calls.api.map(u => u.split('id=')[1]), ['item%3A3', 'item%3A2', 'item%3A4'], 'only the new row is asked for');
  assert.deepEqual([...c.app.DONE.asked.keys()].sort(), ['item:3|failed|t3', 'item:4|failed|t4'], 'rows that left the list are forgotten');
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

{ // review #595: a sentence changing while its row waits at its end, or is on its way back, must not stop the tickers
  // (a) one row, waiting for itself to get home, changes while going back: its turn starts at once
  let { st, tk, run } = rig();
  let A = line(70);
  tk.set([A]); tk.sync();
  run(3100);                                              // rolled (to 2000), held (to 3000), now going back with its next turn waiting
  assert.deepEqual([tk.state().rows[0], tk.state().waiting], ['back', 0]);
  tk.changed(0);
  assert.equal(A.scrollLeft, 0);
  assert.deepEqual([tk.state().rows[0], tk.state().waiting, tk.state().running], ['roll', -1, true], 'not left idle with nothing scheduled');
  run(1100); assert.equal(A.scrollLeft, 70, 'and it rolls on');
  let turns = 0, was = 0;
  run(20000, () => { if (A.scrollLeft === 70 && was !== 70) turns++; was = A.scrollLeft; });
  assert.ok(turns >= 4, `still going round: ${turns}`);

  // (b) the same, changed while it waits at its end
  ({ st, tk, run } = rig());
  A = line(70);
  tk.set([A]); tk.sync();
  run(2500);
  assert.deepEqual([tk.state().rows[0], tk.state().waiting], ['hold', 0]);
  tk.changed(0);
  assert.equal(tk.state().rows[0], 'roll');
  run(700);                                               // past the moment the old one-second wait would have ended
  assert.equal(tk.state().rows[0], 'roll', 'the old wait does not turn it round mid-roll');
  assert.ok(A.scrollLeft > 30, `${A.scrollLeft}`);
  run(400); assert.equal(A.scrollLeft, 70);
  assert.equal(tk.state().rows[0], 'hold');
  run(1500); assert.equal(tk.state().rows[0], 'roll', 'its own wait and return still work');

  // (c) two rows: the first changes while holding, and is rolling again before its old wait would have ended
  ({ st, tk, run } = rig());
  A = line(70); const B = line(14);
  tk.set([A, B]); tk.sync();
  run(2010);                                              // A at its end and holding; B started
  tk.changed(0);                                          // A's new sentence
  run(210);                                               // B (14 px) reached its end: A's turn again, 800 ms before A's old wait is due
  assert.deepEqual([...tk.state().rows], ['roll', 'hold']);
  run(900);
  assert.equal(tk.state().rows[0], 'roll', 'the cancelled wait never fires');
  let seenB = 0, wasB = 0;
  run(15000, () => { if (B.scrollLeft === 14 && wasB !== 14) seenB++; wasB = B.scrollLeft; });
  assert.ok(seenB >= 3, `the turn still passes from row to row: ${seenB}`);

  // (d) stopping clears every wait
  ({ st, tk, run } = rig());
  A = line(70);
  tk.set([A]); tk.sync(); run(2500);
  st.active = false; tk.sync();
  assert.deepEqual([tk.state().timers, tk.state().frame, st.timers.length], [0, false, 0]);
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
  const e = (job, kind, at, item = 190, name = `gate-${job}`) => ({ job, name, item, kind, at });
  const sent = [e(6, 'failed', '02:00'), e(6, 'launched', '02:00'), e(3, 'cancelled', '01:50', null, 'a-very-long-job-name-that-does-not-fit-the-tag-at-all'), e(4, 'launched', '01:45'),
    e(3, 'launched', '01:40', null), e(1, 'passed', '01:30'), e(2, 'failed', '01:20', 191), e(2, 'launched', '01:10', 191), e(1, 'launched', '01:00')];
  c.SNAP.job_events = sent;
  const ev = c.app.jobEvents();
  assert.deepEqual([...ev].map(x => `${x.job}:${x.kind}`), ['6:failed', '6:launched', '3:cancelled', '4:launched', '3:launched', '1:passed', '2:failed', '2:launched', '1:launched'],
    'the order the server sends: newest first');
  assert.equal(ev[2].item, null);
  c.SNAP.job_events = [...Array.from({ length: 40 }, (_, i) => e(100 + i, 'passed', `t${i}`)), null, e(1, 'exploded', 'x')];
  assert.equal(c.app.jobEvents().length, 30, 'never more than 30');
  c.SNAP.job_events = [e(1, 'exploded', 'x'), null, e(2, 'passed', 'y')];
  assert.deepEqual([...c.app.jobEvents()].map(x => x.job), [2], 'an event with no chip here is left out');
  c.SNAP.capabilities = ['completions'];
  assert.equal(c.app.jobEvents().length, 0, 'a server without the list: no line');
  c.SNAP.capabilities = ['completions', 'job_events']; c.SNAP.job_events = undefined;
  assert.equal(c.app.jobEvents().length, 0);

  const html = c.app.jobLineHtml(ev, false);
  const tags = [...html.split('aria-hidden="true" inert')[0].matchAll(/class="(jl-item|tc jl-job [a-z]*)"/g)].map(m => m[1].trim());
  assert.deepEqual(tags.slice(0, 5), ['jl-item', 'tc jl-job crit', 'jl-item', 'tc jl-job info', 'tc jl-job'], 'item tag, job tag, item tag, job tag; a job with no item has only its job tag');
  for (const [kind, cls, mark] of [['launched', 'info', '▸'], ['passed', 'good', '✓'], ['failed', 'crit', '!'], ['cancelled', '', '–']]) {
    const one = c.app.jobLineHtml([{ job: 9, name: 'n', item: 1, kind, at: '2026-12-02T01:00:00Z' }], true);
    assert.ok(one.includes(`class="tc jl-job ${cls}"`) && one.includes(`<u aria-hidden="true">${mark}</u>`) && one.includes(`aria-label="Job n, ${kind}, at 2026-12-02T01:00:00Z"`), kind);
    assert.equal(c.app.jobLineHtml([{ job: 9, name: 'n', item: null, kind, at: 'x' }], true).includes('jl-item'), false, 'no item, no item tag');
  }
  assert.ok(html.includes('data-act="ref" data-type="item" data-id="191"') && html.includes('data-act="ref" data-type="job" data-id="2"'), 'each tag opens its item or its job');
  assert.ok(html.includes('title="a-very-long-job-name-that-does-not-fit-the-tag-at-all · cancelled · at 01:50"'), 'the full name is in the tooltip');
  assert.match(page, /\.jl-name \{[^}]*max-width: 150px[^}]*text-overflow: ellipsis/, 'a long name is cut with an ellipsis');
  assert.ok(!c.app.jobLineHtml([{ job: 1, name: '<img onerror=1>', item: '"><b>', kind: 'failed', at: 'x' }], true).match(/<img|"><b>/), 'names and ids are escaped');
  assert.equal(html.split('class="jl-copy"').length - 1, 2, 'two copies, so the loop has no seam');
  assert.ok(/<div class="jl-copy" aria-hidden="true" inert>/.test(html), 'the second copy is for the eye only: not read out, not focusable');
  assert.match(page, /\.jl-track \{[^}]*animation: jl-roll var\(--jl-dur, 120s\) linear infinite/, 'it rolls the whole time');
  assert.match(page, /@keyframes jl-roll \{ to \{ transform: translateX\(-50%\); \} \}/);

  // drawn with the page: it makes no summary request, with or without the eight rows above it
  c.SNAP.job_events = sent; c.SNAP.completions = [];
  c.app.renderDone();
  assert.equal(c.cardEl.hidden, false, 'job events alone are enough to show the card');
  assert.equal(c.jl.hidden, false);
  assert.ok(c.jl.html.includes('gate-6') && c.jl.html.includes('<chev/>Jobs</button>'));
  c.app.renderDone(); c.app.renderDone();
  assert.equal(c.jl.builds, 1, 'the same events are not drawn again, so the roll never restarts');
  await settle();
  assert.equal(c.calls.api.length, 0, 'the jobs line never asks for a sentence');
  assert.equal(c.timers.length, 0);
  assert.ok(!cut('// The jobs line, under the eight rows', '// The tickers. Rows roll in turn').includes('api('), 'its code has no request in it at all');
  c.SNAP.job_events = [e(7, 'launched', '02:30'), ...sent];
  c.app.renderDone();
  assert.equal(c.jl.builds, 2); assert.ok(c.jl.html.indexOf('gate-7') < c.jl.html.indexOf('gate-6'), 'a new event comes in at the front');
  c.SNAP.job_events = [];
  c.app.renderDone();
  assert.equal(c.jl.hidden, true); assert.equal(c.cardEl.hidden, true, 'nothing finished and no job events: no card');

  // reduced motion: one copy, no roll, and the row scrolls sideways by hand
  const calm = makeApp({ calm: true });
  calm.SNAP.job_events = sent;
  calm.app.renderDone();
  assert.equal(calm.jl.html.split('class="jl-copy"').length - 1, 1, 'no second copy');
  assert.ok(calm.jl.cls.has('calm'));
  assert.match(page, /#jobLine\.calm \.jl-track \{ animation: none; \}/);
  assert.match(page, /#jobLine\.calm \.jl-view \{ overflow-x: auto;/);
  assert.match(page, /@media \(prefers-reduced-motion: reduce\) \{ \.jl-track \{ animation: none !important; \} \.jl-view \{ overflow-x: auto;/, 'and the style sheet says so too');
}

// ---- 8. One thing open at a time (item #208): a row or the jobs line; opening one folds the other ----
{
  const c = makeApp();
  const e = (job, kind, at, item = 190, name = `gate-${job}`) => ({ job, name, item, kind, at });
  c.SNAP.completions = [row('item', 3, 'created', 'info', { line: 'a' }), row('item', 2, 'done', 'good', { line: 'b' }), row('merge', 1, 'merged', 'good', { line: 'c' })];
  c.SNAP.job_events = [e(9, 'failed', '02:00'), e(9, 'launched', '01:50'), e(8, 'passed', '01:40', null, 'a-very-long-job-name-that-does-not-fit-the-tag-at-all'), e(7, 'cancelled', '01:30', 191)];
  c.app.renderDone();
  const open = () => c.card.rows.filter(r => r.open).map(r => r.dataset.key);
  const expanded = () => c.card.rows.map(r => /aria-expanded="(true|false)"/.exec(r.html)[1]).join(',');
  assert.deepEqual(open(), []);

  c.app.doneToggle('item:3');
  assert.deepEqual(open(), ['item:3']); assert.equal(expanded(), 'true,false,false');
  c.app.doneToggle('merge:1');                              // another row: the first one folds
  assert.deepEqual(open(), ['merge:1'], 'opening a row closes the row that was open');
  assert.equal(expanded(), 'false,false,true');
  assert.deepEqual([...c.app.DONE.open], ['merge:1']);
  assert.deepEqual([...c.calls.set.at(-1)].map(Boolean), [true, true, false], 'the folded row rolls again; only the open one has no ticker');
  c.app.doneToggle('item:2'); c.app.doneToggle('item:3'); c.app.doneToggle('item:2');
  assert.deepEqual(open(), ['item:2'], 'however many are tapped, one is open');
  c.app.doneToggle('item:2');                               // the open row again: it folds, and nothing is open
  assert.deepEqual(open(), []); assert.equal(c.app.DONE.open.size, 0);

  // the jobs line unfolds into a list, in place
  const builds = c.jl.builds;
  assert.equal(c.jl.label.attrs['aria-expanded'], 'false'); assert.equal(c.jl.list.hidden, true); assert.equal(c.jl.list.html, '');
  c.app.doneToggle('item:3');
  c.app.doneToggle(c.app.JOBS_KEY);
  assert.deepEqual(open(), [], 'opening the jobs line folds the open row');
  assert.ok(c.jl.cls.has('open')); assert.equal(c.jl.label.attrs['aria-expanded'], 'true'); assert.equal(c.jl.list.hidden, false);
  assert.equal(c.jl.builds, builds, 'the rolling line itself is not redrawn, so it does not jump back to its start');
  const rows = [...c.jl.list.html.matchAll(/<div class="jl-row" role="listitem">([\s\S]*?)<\/div>/g)].map(m => m[1]);
  assert.equal(rows.length, 4, 'one row per event');
  assert.deepEqual(rows.map(r => /data-type="job" data-id="(\d+)"/.exec(r)[1] + ':' + /<span class="jl-said">(\w+)<\/span>/.exec(r)[1]), ['9:failed', '9:launched', '8:passed', '7:cancelled'], 'newest first, as on the line');
  assert.ok(rows[0].indexOf('class="jl-item"') < rows[0].indexOf('class="tc jl-job crit"') && rows[0].includes('data-type="item" data-id="190"'), 'item tag, then job tag');
  assert.ok(rows[0].includes('<u aria-hidden="true">!</u>') && rows[1].includes('class="tc jl-job info"') && rows[2].includes('class="tc jl-job good"') && rows[3].includes('class="tc jl-job "'), 'the same chips as on the line');
  assert.ok(rows[2].includes('<span class="jl-none"></span>') && !rows[2].includes('jl-item'), 'a job with no item keeps its place without an item tag');
  assert.ok(rows[2].includes('a-very-long-job-name-that-does-not-fit-the-tag-at-all') && rows[3].includes('<span class="jl-when">at 01:30</span>'));
  assert.match(page, /\.jl-row \.jl-name \{ max-width: none;/, 'names are in full in the list');
  const listBuilds = c.jl.list.builds;
  c.app.renderDone(); c.app.renderDone();
  assert.equal(c.jl.list.builds, listBuilds, 'drawing again does not rebuild the list');

  c.app.doneToggle('merge:1');                              // a row: the jobs line folds
  assert.deepEqual(open(), ['merge:1']);
  assert.ok(!c.jl.cls.has('open')); assert.equal(c.jl.label.attrs['aria-expanded'], 'false'); assert.equal(c.jl.list.hidden, true); assert.equal(c.jl.list.html, '');
  c.app.doneToggle(c.app.JOBS_KEY); c.app.doneToggle(c.app.JOBS_KEY);
  assert.ok(!c.jl.cls.has('open'), 'tapping it again folds it'); assert.equal(c.app.DONE.open.size, 0);

  // open while the events change: the list follows; 30 at most
  c.app.doneToggle(c.app.JOBS_KEY);
  c.SNAP = { capabilities: ['completions', 'job_events'], completions: c.SNAP.completions, job_events: Array.from({ length: 40 }, (_, i) => e(100 - i, 'passed', `t${i}`)) };
  c.app.renderDone();
  assert.ok(c.jl.cls.has('open')); assert.equal(c.jl.label.attrs['aria-expanded'], 'true', 'still open after the line was redrawn for new events');
  assert.equal(c.jl.list.html.split('class="jl-row"').length - 1, 30);
  assert.ok(c.jl.list.html.indexOf('data-id="100"') < c.jl.list.html.indexOf('data-id="99"'));
  c.SNAP = { capabilities: ['completions', 'job_events'], completions: [], job_events: [] };
  c.app.renderDone();
  assert.equal(c.jl.hidden, true);
  assert.equal(c.calls.api.length, 0, 'none of this asks for a sentence');

  // rows that leave the list are forgotten, the jobs line is not
  const d = makeApp();
  d.SNAP.completions = [row('item', 3, 'done', 'good', { line: 'a' })]; d.SNAP.job_events = [e(1, 'passed', 'x')];
  d.app.renderDone(); d.app.doneToggle(d.app.JOBS_KEY);
  d.SNAP = { capabilities: ['completions', 'job_events'], completions: [row('item', 4, 'done', 'good', { line: 'b' })], job_events: [e(1, 'passed', 'x')] };
  d.app.renderDone();
  assert.ok(d.jl.cls.has('open'), 'the jobs line stays open when the rows above it change');

  // reduced motion: the list opens the same way; nothing rolls either way
  const calm = makeApp({ calm: true });
  calm.SNAP.job_events = [e(1, 'passed', 'x'), e(2, 'failed', 'y')];
  calm.app.renderDone(); calm.app.doneToggle(calm.app.JOBS_KEY);
  assert.ok(calm.jl.cls.has('open') && calm.jl.cls.has('calm')); assert.equal(calm.jl.list.html.split('class="jl-row"').length - 1, 2);

  // the control: a real button with its state, a tap anywhere else on the line, and the roll paused while open
  const html = c.app.jobLineHtml([e(1, 'passed', 'x')], false);
  assert.match(html, /^<button class="jl-h" id="jobLineTitle" data-act="jl-open" aria-expanded="false" aria-controls="jobList">/);
  assert.match(html, /<div class="jl-list" id="jobList" role="list" aria-labelledby="jobLineTitle" hidden><\/div>$/);
  assert.match(html, /<div class="jl-view" data-act="jl-open">/, 'a tap on the rolling strip that is not on a tag toggles it');
  assert.match(page, /#jobLine\.open \.jl-track \{ animation-play-state: paused; \}|#jobLine\.open \.jl-track[^{]*\{ animation-play-state: paused; \}|, #jobLine\.open \.jl-track \{ animation-play-state: paused; \}/, 'the line stops rolling while its list is open');
  const acts = cut("  'tk-open'(d) {", "  'peer-console'(d)");
  assert.ok(acts.includes("'tk-open'(d) { doneToggle(d.key);") && acts.includes("'jl-open'() { doneToggle(JOBS_KEY); const b = $('jobLineTitle'); if (b) b.focus("), 'both go through the same toggle, and the keyboard stays on the control');
  assert.match(page, /\.jl-h \.xp-chev \{ transition: none; \}/, 'with reduced motion the chevron does not animate');

  // the JSON viewer has a .jl class of its own: the jobs line must not style it
  assert.equal((page.match(/^\s*\.jl\s*\{/gm) || []).length, 1, 'only the JSON viewer styles .jl');
  assert.match(page, /\.jl \{ padding-left: 14px; overflow-wrap: anywhere; \}/);
  assert.ok(!/\.jl[.:][a-z]/.test(page.slice(0, page.indexOf('<script>'))), 'no .jl.state or .jl:hover rule is left for the jobs line');
}

// ---- 9. Review #651: the open list is not a control, the status is never squeezed out, and the keyboard is looked after ----
{
  const e = (job, kind, at, item = 190, name = `gate-${job}`) => ({ job, name, item, kind, at });
  const events = [e(9, 'failed', '02:00'), e(9, 'launched', '01:50'), e(8, 'passed', '01:40', null), e(7, 'cancelled', '01:30', 191)];
  const snap = (job_events) => ({ capabilities: ['completions', 'job_events'], completions: [], job_events });

  // (3) a tap on a row's status, time or empty space does nothing: only the label and the strip fold the list
  const c = makeApp();
  c.SNAP = snap(events); c.app.renderDone(); c.app.doneToggle(c.app.JOBS_KEY);
  assert.match(page, /<div id="jobLine" hidden><\/div>/, 'the line as a whole is not a control any more');
  const acts = (h) => [...h.matchAll(/data-act="([\w-]+)"/g)].map(m => m[1]);
  assert.ok(c.jl.list.html.length > 0 && acts(c.jl.list.html).every(a => a === 'ref'), 'inside the list only the tags do anything, and what they do is open their item or job');
  assert.equal(acts(c.jl.list.html).length, 7, '4 job tags and 3 item tags');
  const shell = c.jl.html.replace(/<div class="jl-copy"[\s\S]*?<\/div>(?=<div class="jl-copy"|<\/div><\/div>)/g, '');
  assert.deepEqual(acts(shell), ['jl-open', 'jl-open'], 'the toggle is on the JOBS button and on the strip, nowhere else');
  assert.ok(!/<div class="jl-list"[^>]*data-act/.test(c.jl.html), 'the list has no action of its own to bubble to');
  for (const part of ['jl-said', 'jl-when', 'jl-none', 'jl-row']) assert.ok(!new RegExp(`class="${part}"[^>]*data-act`).test(c.jl.list.html), `${part} is not a control`);

  // (4) on a narrow card the job name is the part that gives way
  assert.match(page, /\.jl-said \{ flex: none; [^}]*white-space: nowrap; \}/, 'what happened keeps its full width');
  assert.match(page, /\.jl-when \{ flex: none; margin-left: auto; [^}]*white-space: nowrap;/, 'so does the time');
  assert.match(page, /\.jl-row \.jl-job \{ flex: 0 1 auto; min-width: 0; white-space: normal; overflow-wrap: anywhere;/, 'a long job name shrinks and wraps');
  assert.ok(!/\.jl-said \{[^}]*(flex: 1|min-width: 0|overflow: hidden)/.test(page), 'the status can no longer shrink to nothing');

  // (2) while the list is open the strip's copies of the same tags are out of the tab order, and back when it folds
  assert.equal(c.jl.strip.btns.length, 7);
  assert.ok(c.jl.strip.btns.every(b => b.tabIndex === -1), 'not reachable by Tab while the list shows the same events');
  assert.equal(c.jl.strip.attrs['aria-hidden'], 'true', 'and not read out twice');
  c.app.doneToggle(c.app.JOBS_KEY);
  assert.ok(c.jl.strip.btns.every(b => b.tabIndex === 0)); assert.equal('aria-hidden' in c.jl.strip.attrs, false, 'restored when the list folds');
  c.app.doneToggle(c.app.JOBS_KEY);
  c.SNAP = snap([e(10, 'launched', '02:10'), ...events]); c.app.renderDone();   // redrawn while open
  assert.ok(c.jl.strip.btns.length === 9 && c.jl.strip.btns.every(b => b.tabIndex === -1), 'still out of the tab order after a redraw');

  // (1) a live update redraws the line: the keyboard goes back to the control it was on
  const k = makeApp();
  k.SNAP = snap(events); k.app.renderDone(); k.app.doneToggle(k.app.JOBS_KEY);
  k.document.activeElement = k.jl.label;                                // on the JOBS button
  k.SNAP = snap([e(10, 'launched', '02:10'), ...events]); k.app.renderDone();
  assert.equal(k.document.activeElement, k.jl.label, 'the JOBS button keeps the keyboard across a redraw');
  assert.equal(k.jl.label.attrs['aria-expanded'], 'true');

  k.document.activeElement = k.jl.tag('job', 'list', '9:failed');        // on an event's job tag in the list
  k.SNAP = snap([e(11, 'launched', '02:20'), e(10, 'launched', '02:10'), ...events]); k.app.renderDone();
  assert.deepEqual([k.document.activeElement.dataset.type, k.document.activeElement.dataset.ev], ['job', '9:failed'], 'the same event tag, though it moved down the list');
  k.document.activeElement = k.jl.tag('item', 'list', '7:cancelled');    // an item tag: found again by its own event, not by another row for the same item
  k.SNAP = snap([e(12, 'passed', '02:30', 191), e(11, 'launched', '02:20'), ...events]); k.app.renderDone();
  assert.deepEqual([k.document.activeElement.dataset.type, k.document.activeElement.dataset.ev], ['item', '7:cancelled']);
  k.SNAP = snap([e(13, 'passed', '02:40'), e(12, 'passed', '02:30', 191)]); k.app.renderDone();   // its event has left the list
  assert.equal(k.document.activeElement, k.jl.label, 'when the event is gone the keyboard goes to the JOBS button, not nowhere');

  k.app.doneToggle(k.app.JOBS_KEY);                                      // folded: a tag on the strip
  k.document.activeElement = k.jl.tag('job', 'strip', '13');
  k.SNAP = snap([e(14, 'launched', '02:50'), e(13, 'passed', '02:40'), e(12, 'passed', '02:30', 191)]); k.app.renderDone();
  assert.deepEqual([k.document.activeElement.dataset.type, k.document.activeElement.dataset.id], ['job', '13'], 'a strip tag is found again by its job');

  const before = k.jl.focused.length;
  k.app.renderDone(); k.app.renderDone();                                 // nothing changed: nothing is redrawn and focus is not touched
  assert.equal(k.jl.focused.length, before);
  const other = { _in: null, id: 'somewhere-else', dataset: {} };
  k.document.activeElement = other;
  k.SNAP = snap([e(15, 'launched', '03:00'), e(14, 'launched', '02:50')]); k.app.renderDone();
  assert.equal(k.document.activeElement, other, 'focus elsewhere on the page is never taken');
}

// ---- 10. "Title: detail" lines (item #210): the title is set stronger, and nothing else about the line changes ----
{
  const c = makeApp();
  const html = (r) => c.app.doneLineHtml(c.app.doneView(r));
  assert.equal(html(row('item', 1, 'done', 'good', { line: 'Mail unread fix: chat read marks now count for mail sent to you' })),
    '<b class="tk-t">Mail unread fix</b>: chat read marks now count for mail sent to you');
  assert.equal(html(row('item', 1, 'done', 'good', { line: 'A line with no colon at all' })), 'A line with no colon at all', 'no colon: plain text');
  assert.equal(html(row('item', 1, 'done', 'good', { line: 'Odd:no space after it' })), 'Odd:no space after it');
  assert.equal(html(row('item', 1, 'done', 'good', { line: ': starts with it' })), ': starts with it');
  const far = 'This sentence runs on for quite a long while before it ever gets to: a colon';
  assert.equal(html(row('item', 1, 'done', 'good', { line: far })), far, 'a colon far into the line is not a title');
  assert.equal(html(row('item', 1, 'created', 'info', { title: 'ERNIE 5.5 Flash: wire the cache' })), 'ERNIE 5.5 Flash: wire the cache', "no line yet: the item's own name is shown plain, colon or not");
  assert.equal(html(row('item', 1, 'done', 'good', { line: 'Two: colons: here' })), '<b class="tk-t">Two</b>: colons: here', 'only the first one splits');
  assert.equal(html(row('item', 1, 'done', 'good', { line: '<img src=x>: "><script>x</script>' })), '<b class="tk-t">&lt;img src=x&gt;</b>: &quot;&gt;&lt;script&gt;x&lt;/script&gt;', 'both parts are escaped');
  assert.match(page, /\.tk-t \{ font-weight: 650; \}/);

  // drawn in the row, and patched in place when it arrives later
  c.SNAP.completions = [row('item', 3, 'done', 'good', { line: 'Kernel port: landed and unblocks the bench' }), row('item', 2, 'created', 'info')];
  c.app.renderDone();
  assert.ok(c.card.rows[0].html.includes('<span class="tk-in"><b class="tk-t">Kernel port</b>: landed and unblocks the bench</span>'));
  assert.equal(c.card.rows[0].parts['.tk-in'].textContent, 'Kernel port: landed and unblocks the bench', 'the text itself is unchanged');
  assert.equal(c.card.rows[1].parts['.tk-in'].innerHTML, 'item 2 title');
  c.SNAP = { capabilities: ['completions', 'job_events'], job_events: [], completions: [c.SNAP.completions[0], row('item', 2, 'created', 'info', { line: 'Jobs list: unfolds the jobs line into rows' })] };
  c.app.renderDone();
  assert.equal(c.card.builds, 1, 'still patched in place');
  assert.equal(c.card.rows[1].parts['.tk-in'].innerHTML, '<b class="tk-t">Jobs list</b>: unfolds the jobs line into rows');
  assert.deepEqual(c.calls.changed, [1]);
  c.app.renderDone();
  assert.deepEqual(c.calls.changed, [1], 'the same line is not written again');
}

console.log('dashboard_home_ticker: ok');
