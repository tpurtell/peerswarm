// The item page (Item #164): the first screen, the sections, finding, the order, and following the item while it is open.
// Runs the real functions from src/dashboard.html in node:vm, with example data only.
import assert from 'node:assert/strict';
import { readFileSync } from 'node:fs';
import vm from 'node:vm';

const page = readFileSync(new URL('../src/dashboard.html', import.meta.url), 'utf8');
function cut(a, b) {
  const start = page.indexOf(a), end = page.indexOf(b, start);
  assert.ok(start >= 0 && end > start, `anchor not found: ${a} .. ${b}`);
  return page.slice(start, end);
}

// A small stand-in for the few DOM calls the page makes on its own nodes.
class El {
  constructor(id = '') { this.id = id; this.children = []; this.dataset = {}; this.parent = null; this._html = ''; this.textContent = ''; this.hidden = false; this.attrs = {}; this.value = ''; this.classList = { toggle() {}, add() {}, remove() {} }; }
  set innerHTML(v) { this._html = v; El.writes++; } get innerHTML() { return this._html; }
  get firstChild() { return this.children[0] || null; }
  get nextSibling() { const p = this.parent; return p ? p.children[p.children.indexOf(this) + 1] || null : null; }
  get isConnected() { return !!this.parent; }
  insertBefore(el, at) { if (el.parent) el.parent.children.splice(el.parent.children.indexOf(el), 1); el.parent = this; const i = at ? this.children.indexOf(at) : this.children.length; this.children.splice(i, 0, el); El.moves++; }
  replaceWith(el) { const p = this.parent, i = p.children.indexOf(this); p.children[i] = el; el.parent = p; this.parent = null; }
  remove() { if (this.parent) this.parent.children.splice(this.parent.children.indexOf(this), 1); this.parent = null; }
  contains() { return false; } querySelector() { return null; } querySelectorAll() { return []; }
  setAttribute(k, v) { this.attrs[k] = v; } getBoundingClientRect() { return { top: 0, bottom: 0 }; }
  get offsetHeight() { return 0; } focus() { El.focused = this; } scrollIntoView() {}
}
El.writes = 0; El.moves = 0; El.focused = null;

function world(over = {}) {
  const els = {}, calls = { api: [], md: 0, ls: [], removed: [], timers: [], term: 0 }, on = {};
  const $ = (id) => els[id] || (els[id] = new El(id));
  $('modalContent').parent = $('scroller'); $('scroller').scrollTop = 0; Object.defineProperty($('modalContent'), 'parentElement', { get() { return $('scroller'); } });
  const ctx = {
    SNAP: { items: [{ id: 7, title: 'Example item', status: 'in_progress', priority: 'p1', kind: 'feature', owner_peer: 'claude', updated_at: '2026-01-02T10:00:00Z' }], operator_asks: [], reviews: [], merges: [], jobs: [], summaries: {}, github_repo: 'example/repo' },
    DOC: null, C1: {}, CI: {}, CHEV: '', calls, $, El, on, X: new Set(),
    LS: { get: () => null, set: (k, v) => calls.ls.push([k, JSON.stringify(v)]) },
    localStorage: { removeItem: (k) => calls.removed.push(k) }, caches: { delete: async () => true }, window: { addEventListener: (t, f) => { on['window:' + t] = f; } },
    document: { activeElement: null, body: { classList: { remove() {} } }, hidden: false, addEventListener: (t, f) => { const before = on[t]; on[t] = before ? (e) => { before(e); f(e); } : f; }, createElement: () => new El(), contains: () => false },   // every listener of a kind runs, as in the page
    history: { state: null, replaceState() {} }, location: { hash: '' }, CSS: { escape: (s) => s },
    esc: (s) => String(s ?? '').replace(/[&<>"]/g, c => ({ '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;' }[c])),
    ms: (s) => { const t = Date.parse(s); return isNaN(t) ? null : t; },
    mdPlain: (s) => String(s ?? '').replace(/\*\*|`/g, ''), mdBody: (s) => { calls.md++; return `<md>${s}</md>`; }, mdLine: (s) => String(s), fmtRefs: (s) => String(s),
    agoWords: () => '1m ago', ago: () => '1m', clock: () => '10:00', fmtDay: () => 'Fri, Jan 2', fmtTok: (n) => String(n),
    tag: (t) => `<tag>${t}</tag>`, pn: (p) => `<pn>${p}</pn>`, pvar: () => 'c', stPill: (k, s) => `<pill>${s}</pill>`, st: (k, s) => ['neu', s], chip: (k, id) => `<chip>${k} ${id}</chip>`,
    ctxChipHtml: (r) => `<chip data-act="ref" data-type="${r.kind}">${r.kind} ${r.id} ${r.label} ${r.status}</chip>`, aboutBtn: () => '<about>', aiMark: (n) => `<ai>${n.at}</ai>`,
    smNorm: (s) => (s ? { title: s.short_title || '', line: s.summary || '', next: s.next || '', at: s.updated_at || null } : null),
    getSummary: (type, id) => ctx.SNAP.summaries?.[type]?.[String(id)] || ctx.DOC?.itemData?.summaries?.[type]?.[String(id)] || null,
    discKey: (r) => String(r.origin || 'chat') + ':' + r.id, discPeer: () => '', ctxBody: (r, b) => b, attBody: (r) => r.body, attStrip: () => '',
    blockersOf: () => [], blocksOf: () => [], isLinkArtifact: () => false, linkArtifactRow: () => '', markTableOverflow() {},
    reviewRow: (r) => `<review ${r.id}>`, jobRow: (r) => `<job ${r.id}>`, mergeRow: (r) => `<merge ${r.id}>`,
    termSignedOut() { calls.term++; },                 // the terminal's own part of locking (#161)
    artDrop() { calls.art = (calls.art || 0) + 1; },   // the fetched message pictures (#213)
    docLive: (d) => !!d && d === ctx.DOC, renderDoc() {}, openDoc(d) { ctx.DOC = d; }, cap: (name) => name !== 'questions.item', showItem() {},   // the question box (#165) is off here; tests/dashboard_questions.mjs covers it
    api: async (u) => { calls.api.push(u); return ctx.respond(u); }, respond: () => ({ ok: true, json: async () => ctx.detail }),
    setTimeout: (fn, n) => { calls.timers.push([fn, n]); return calls.timers.length; }, clearTimeout() {},
    Date, Math, Number, String, Array, Object, Set, Map, JSON, Promise, Element: El, encodeURIComponent, decodeURIComponent,
    ...over,
  };
  vm.runInNewContext(cut('const ITEM_TABS = [', '// ---------- GitHub Inbound (contract 9.9') +
    '\nObject.assign(globalThis, { itemLong, itemPreview, itemSorted, itemFound, itemSnippet, itemUpdateRow, itemPatchList, itemHeadHtml, itemAboutHtml, itemTabsHtml, itemSig, itemSync, itemLoad, itemPaint, itemNewView, itemDoc, openItem, itemSetTab, itemGoTo, itemRecheck, ITEM_PREF, ITEM_STEP });', ctx);
  return ctx;
}
const tick = () => new Promise(r => setImmediate(r));
function act(w, name, d = {}) { // run one entry of the page's own action table
  const a = page.indexOf(`  '${name}'(`), b = page.indexOf('\n', a); assert.ok(a > 0, 'no action ' + name);
  w._d = d; return vm.runInNewContext(`({ ${page.slice(a, b).trim().replace(/,$/, '')} })['${name}'](_d)`, w);
}
function runTimers(w) { const t = w.calls.timers.splice(0); t.forEach(([fn]) => fn()); return t.length; }
const shownKeys = (w) => w.$('itList').children.map(e => e.dataset.key).filter(k => !k.startsWith('day:'));
const long = 'A long comment. ' + 'word '.repeat(200);
function detail(n = 75) { // an example item with n comments, the newest last (the order the server sends)
  const discussion = Array.from({ length: n }, (_, i) => ({ origin: 'comment', id: i + 1, actor: i % 5 ? 'claude' : 'codex', kind: 'comment', body: i === 0 ? 'The very first note mentions zebra once.' : i === 3 ? long + ' needle <b>here</b>' : `Note ${i + 1}`, created_at: new Date(Date.UTC(2026, 0, 1, 0, i)).toISOString() }));
  return { item: { id: 7, title: 'Example item', status: 'in_progress', body: 'Example description.', updated_at: '2026-01-02T10:00:00Z' }, discussion, comments: [], reviews: [{ id: 3, status: 'approved', round: 1, created_at: '2026-01-01T00:00:00Z' }], merges: [], jobs: [], artifacts: [], events: [], summaries: {} };
}

// 1. A long comment is plain words until it is opened: its Markdown is not built before that.
{
  const w = world(), iv = w.itemNewView(), row = { key: 'comment:4', t: '', r: detail().discussion[3] };
  const closed = w.itemUpdateRow(row, iv);
  assert.equal(w.calls.md, 0, 'a closed long comment must not build Markdown');
  assert.match(closed, /Show all · [\d,.]+ characters/);
  assert.match(closed, /aria-expanded="false"/);
  iv.open.add('comment:4');
  const open = w.itemUpdateRow(row, iv);
  assert.equal(w.calls.md, 1);
  assert.match(open, /Show less/); assert.match(open, /needle/);
  assert.equal(w.itemLong('short'), false);
  assert.ok(w.itemPreview('# Title\n\n- **bold** `code`\n```\nhidden\n```', 100).startsWith('Title bold code'));
  // A 40-character commit id is cut to 12 in a preview only. Ordinary words and numbers are left alone, and so is the full text.
  const sha = '8d52fe6a3bd9388945e2307390dc583b7704c543', note = `Fixed in ${sha} (run 1234567890123, word deadbeefcafe, id ${sha}x).`;
  assert.equal(w.itemPreview(note, 300), `Fixed in 8d52fe6a3bd9… (run 1234567890123, word deadbeefcafe, id ${sha}x).`);
  const d1 = { discussion: [{ origin: 'comment', id: 1, actor: 'claude', body: note + ' ' + 'pad '.repeat(200), created_at: '2026-01-01T00:00:00Z' }] };
  assert.equal(w.itemFound(d1, sha).length, 1, 'the full id is still what is searched');
  assert.ok(w.itemSnippet(d1.discussion[0].body, sha).includes(`<mark>${sha}</mark>`), 'and a match on it is shown whole');
  const shut = w.itemUpdateRow({ key: 'comment:1', t: '', r: d1.discussion[0] }, iv);
  assert.ok(shut.includes('Fixed in 8d52fe6a3bd9… (') && !shut.includes(`Fixed in ${sha}`));
  iv.open.add('comment:1');
  assert.ok(w.itemUpdateRow({ key: 'comment:1', t: '', r: d1.discussion[0] }, iv).includes(sha), 'the opened comment has the whole id');
}

// 2. Newest first unless the device chose otherwise; finding looks at every update the server sent, not only the rows drawn.
{
  const w = world(), d = detail();
  assert.equal(w.itemSorted(d, 'updates')[0].key, 'comment:75');
  const hits = w.itemFound(d, 'ZEBRA');
  assert.deepEqual(hits.map(x => x.key), ['comment:1'], 'the oldest of 75 updates is found although only 30 rows are drawn');
  assert.equal(w.itemFound(d, 'codex').length, 15, 'the author is searched too');
  const snip = w.itemSnippet(d.discussion[3].body, 'needle');
  assert.match(snip, /<mark>needle<\/mark>/, 'a match deep in a long comment is shown');
  assert.ok(!snip.includes('<b>'), 'the comment text is escaped');
  w.ITEM_PREF.order = 'old';
  assert.equal(w.itemSorted(d, 'updates')[0].key, 'comment:1');
}

// 3. An update touches only the rows that changed: the others keep their nodes.
{
  const w = world(), box = new El('list');
  w.itemPatchList(box, [['a', 'A'], ['b', 'B'], ['c', 'C']]);
  const [a, b, c] = box.children;
  El.writes = 0;
  const changed = w.itemPatchList(box, [['n', 'N'], ['a', 'A'], ['b', 'B2'], ['c', 'C']]);
  assert.equal(changed, 2);
  assert.deepEqual(box.children.map(e => e.dataset.key), ['n', 'a', 'b', 'c']);
  assert.equal(box.children[1], a, 'an unchanged row keeps its node');
  assert.equal(box.children[3], c);
  assert.notEqual(box.children[2], b, 'a changed row is replaced');
  assert.equal(El.writes, 2, 'only the new and the changed row are written');
  w.itemPatchList(box, [['a', 'A'], ['c', 'C']]);
  assert.deepEqual(box.children.map(e => e.dataset.key), ['a', 'c']);
}

// 4. The first screen: status, asks, the saved summary and its "Next" only when there is one, and how old it is.
{
  const w = world(), d = detail(3);
  w.DOC = { itemData: d };
  w.SNAP.operator_asks = [{ id: 1, item_id: 3, status: 'answered' }];
  let html = w.itemHeadHtml('7', d, '');
  assert.match(html, /<pill>in_progress<\/pill>/); assert.match(html, /Example item/);
  assert.match(html, /No open decision is linked to this item/);
  assert.ok(!/>Next</.test(html), 'no "Next" is shown when the data has none');
  assert.match(html, /Latest/); assert.match(html, /data-key="comment:3"/);
  d.summaries = { item: { 7: { summary: 'Doing the thing.', next: 'Run the gate.', updated_at: '2025-12-31T00:00:00Z' } } };
  html = w.itemHeadHtml('7', d, '');
  assert.match(html, />Next<\/span>Run the gate\. <ai>/, '"Next" carries the AI mark and its time');
  assert.equal(html.split('written before the latest update').length - 1, 2, 'an older summary says so on both lines');
  d.summaries.item[7].updated_at = '2026-02-01T00:00:00Z';
  assert.ok(!w.itemHeadHtml('7', d, '').includes('written before'));
  w.SNAP.operator_asks = [{ id: 9, item_id: 7, status: 'open', subject: 'Pick a default' }, { id: 10, item_id: 8, status: 'open', subject: 'Other' }];
  html = w.itemHeadHtml('7', d, '');
  assert.match(html, /Needs you<\/span>.*Pick a default/s); assert.ok(!html.includes('Other')); assert.ok(!html.includes('No open decision'));
  d.jobs = [{ id: 5, status: 'running', name: 'gate' }, { id: 6, status: 'failed', name: 'old' }];
  html = w.itemHeadHtml('7', d, '');
  assert.match(html, /Running<\/span>.*data-act="ref"[^>]*>job 5 gate running/s, 'a job chip opens its log'); assert.ok(!html.includes('job 6'));
  assert.match(w.itemHeadHtml('7', null, true), /Loading the rest of this item/);
  assert.ok(!w.itemHeadHtml('7', null, false).includes('Loading'), '"Loading" only while something is loading');
}

// 5. A section with nothing in it has no tab; the chosen one is marked for screen readers.
{
  const w = world(), iv = w.itemNewView();
  const tabs = w.itemTabsHtml(detail(2), iv);
  assert.deepEqual([...tabs.matchAll(/data-tab="(\w+)"/g)].map(m => m[1]), ['overview', 'updates', 'reviews']);
  assert.match(tabs, /id="ittab-overview" aria-selected="true"[^>]*tabindex="0"/);
  assert.match(tabs, /aria-label="Updates, 2 updates"/);
  iv.tab = 'jobs';
  assert.ok(w.itemTabsHtml(detail(2), iv).includes('data-tab="jobs"'), 'the open section keeps its tab');
}

// 6. Following the item: one request per change, one at a time, none when nothing about the item changed.
{
  const w = world(); w.detail = detail(3);
  w.location.hash = '#item/7/updates';
  await w.openItem('7');
  await new Promise(r => setImmediate(r));
  const doc = w.DOC;
  assert.equal(doc.iv.tab, 'updates', '#item/<id>/<section> opens that section');
  assert.deepEqual(w.calls.api, ['/api/item?id=7']);
  assert.equal(w.$('itCount').textContent, '3 updates');
  assert.deepEqual(w.$('itList').children.map(e => e.dataset.key).filter(k => !k.startsWith('day:')), ['comment:3', 'comment:2', 'comment:1']);
  w.itemSync(); w.itemSync();
  assert.equal(w.calls.api.length, 1, 'nothing changed: nothing is asked');
  // a comment arrives: the snapshot's row for the item changes
  w.SNAP.items[0].updated_at = '2026-01-02T10:05:00Z';
  w.detail = detail(4);
  doc.iv.at = 0;                                    // the last request was long enough ago
  const first = w.$('itList').children.find(e => e.dataset.key === 'comment:3');
  w.itemSync(); w.itemSync(); w.itemSync();
  assert.equal(w.calls.api.length, 2, 'one request for the change, however often the page is drawn meanwhile');
  await new Promise(r => setImmediate(r));
  assert.equal(w.$('itCount').textContent, '4 updates');
  assert.equal(w.$('itList').children.find(e => e.dataset.key === 'comment:3'), first, 'the rows already on screen were not rebuilt');
  // a second change straight after: not asked at once, a timer waits out the few seconds
  w.SNAP.items[0].updated_at = '2026-01-02T10:05:01Z';
  w.calls.timers.length = 0;
  w.itemSync(); w.itemSync();
  assert.equal(w.calls.api.length, 2); assert.equal(w.calls.timers.length, 1);
  // a refresh that fails keeps what is on screen and says so
  doc.iv.at = 0; doc.iv.timer = 0; w.respond = () => ({ ok: false, status: 500 });
  w.itemSync(); await new Promise(r => setImmediate(r));
  assert.equal(w.$('itCount').textContent, '4 updates');
  assert.match(w.$('itErr').innerHTML, /could not be loaded.*data-act="item-retry"/s);
  // the page was closed: a late answer draws nothing
  w.respond = () => ({ ok: true, json: async () => detail(9) });
  doc.iv.at = 0; w.SNAP.items[0].updated_at = 'x'; w.itemSync(); w.DOC = null;
  await new Promise(r => setImmediate(r));
  assert.equal(w.$('itCount').textContent, '4 updates');
}

// 7. The saved view choice is the order only, and locking the device removes it.
{
  const w = world();
  const act = cut("  'item-order'() {", "  'item-find-clear'()").trim().replace(/,$/, '');
  vm.runInNewContext(`({ ${act} })['item-order']()`, Object.assign(w, { itemPaint() {} }));
  assert.deepEqual(w.calls.ls, [['ps_item_view', '{"order":"old"}']], 'only the order is saved: nothing from an item');
  vm.runInNewContext(cut('async function purgeLocalData()', '// A read was refused') + '\nglobalThis._p = purgeLocalData();', w);
  await w._p;
  assert.deepEqual(w.calls.removed, ['ps_item_view']);
  assert.equal(w.calls.term, 1, 'locking still signs the terminal out too');
}

// 8. A job log or a file opened from the item page offers the way back: the same item, section and place, without
// asking the server again. Closing the page, or locking the device, forgets it.
{
  const w = world(); w.detail = detail(40);
  w.SHEETS = ['artifactModal']; w.openSheet = () => {};
  vm.runInNewContext(cut('function openDoc(d) {', 'function openDetail(') + '\n' + cut('function itemKeep(doc)', "document.addEventListener('input'"), w);
  const ret = cut("  'item-return'() {", '\n').trim().replace(/,$/, '');
  const goBack = () => vm.runInNewContext(`({ ${ret} })['item-return']()`, w);
  w.location.hash = '#item/7/updates';
  await w.openItem('7'); await new Promise(r => setImmediate(r));
  const item = w.DOC; item.iv.open.add('comment:4'); w.$('scroller').scrollTop = 420;
  w.openDoc({ title: 'Job log', loading: true });
  assert.equal(w.DOC.fromItem.id, '7');
  w.openDoc({ title: 'Job log', text: 'done' });
  assert.equal(w.DOC.fromItem.id, '7', 'the sheet that replaces the loading one still knows the way back');
  w.$('scroller').scrollTop = 0;
  goBack(); await new Promise(r => setImmediate(r));
  assert.equal(w.DOC.itemId, '7'); assert.equal(w.DOC.iv.tab, 'updates'); assert.ok(w.DOC.iv.open.has('comment:4'));
  assert.equal(w.$('scroller').scrollTop, 420, 'back at the place it was left');
  assert.equal(w.DOC.fromItem, null);
  assert.equal(w.calls.api.length, 1, 'coming back does not ask sooner than the few seconds allow');
  assert.equal(w.calls.timers.length, 1, 'the check that coming back always makes is waiting its turn');
  // closing the page: the next sheet has no way back to it
  w.openDoc({ title: 'Job log' }); assert.ok(w.DOC.fromItem);
  w.SHEETS.length = 0;
  w.openDoc({ title: 'Something else' });
  assert.equal(w.DOC.fromItem, null);
  // locking: the remembered page is dropped with the rest
  w.SHEETS.push('artifactModal'); w.DOC = item; w.openDoc({ title: 'Job log' }); assert.ok(w.DOC.fromItem);
  vm.runInNewContext(cut('async function purgeLocalData()', '// A read was refused') + '\nglobalThis._p = purgeLocalData();', w);
  await w._p;
  assert.equal(w.DOC.fromItem, null);
}

// 9. Review #524 (6, 11): a load that fails is said in one place on every tab, with a retry that works. "Loading…" shows
// only while something is loading, and what was loaded before stays.
{
  const w = world(); w.detail = detail(3);
  w.respond = () => ({ ok: false, status: 500 });
  w.location.hash = '#item/7/updates';
  w.openItem('7');
  assert.equal(w.$('itCount').textContent, 'Loading…', 'while the first request is on its way');
  await tick();
  assert.match(w.$('itErr').innerHTML, /could not be loaded \(HTTP 500\).*data-act="item-retry"/s, 'a failed section link says so and offers the retry');
  assert.equal(w.$('itCount').textContent, '', 'and no longer says it is loading');
  w.respond = () => ({ ok: true, json: async () => w.detail });
  act(w, 'item-retry');
  assert.equal(w.$('itErr').innerHTML, ''); assert.equal(w.$('itCount').textContent, 'Loading…');
  await tick();
  assert.equal(w.$('itCount').textContent, '3 updates'); assert.equal(shownKeys(w).length, 3); assert.equal(w.$('itErr').innerHTML, '');
  // a refresh that fails while the Overview is open is shown there too, and the item stays
  w.itemSetTab('overview'); await tick();
  w.respond = () => ({ ok: false, status: 502 }); w.SNAP.items[0].updated_at = 'later'; w.DOC.iv.at = 0;
  w.itemSync(); await tick();
  assert.match(w.$('itErr').innerHTML, /newer copy could not be loaded.*data-act="item-retry"/s);
  assert.match(w.$('itHead').innerHTML, /Example item/);
}

// 10. Review #524 (9): "No open decision" is said only when the snapshot's list of asks is known to hold every open one.
{
  const w = world(), d = detail(2);
  const open40 = Array.from({ length: 40 }, (_, i) => ({ id: 100 + i, item_id: 900 + i, status: 'open', subject: 'Other ' + i }));
  w.SNAP.operator_asks = open40;                    // full of open asks for other items: this item's ask may be past the end
  let html = w.itemHeadHtml('7', d, false);
  assert.ok(!html.includes('No open decision'), 'a list that may be cut short proves nothing');
  assert.ok(!html.includes('Needs you'));
  w.SNAP.operator_asks = open40.slice(0, 5).concat([{ id: 1, item_id: 3, status: 'answered' }]);   // it reaches an answered ask: every open one is here
  assert.ok(w.itemHeadHtml('7', d, false).includes('No open decision is linked to this item'));
  w.SNAP.operator_asks = open40.slice(0, 39).concat([{ id: 99, item_id: 7, status: 'open', subject: 'Pick one' }]);
  html = w.itemHeadHtml('7', d, false);
  assert.match(html, /Needs you<\/span>.*Pick one/s); assert.ok(!html.includes('No open decision'));
  w.SNAP.operator_asks = [];                         // an empty list may be one the server could not load
  assert.ok(!w.itemHeadHtml('7', d, false).includes('No open decision'), 'an empty list proves nothing either');
  delete w.SNAP.operator_asks;
  assert.ok(!w.itemHeadHtml('7', d, false).includes('No open decision'));
}

// 11. Review #524 (12): a message about the item, a new file, an event and a rewritten summary each change what the
// snapshot says about it; and a section that is opened, or a page that comes back, is checked once.
{
  const w = world(), sig = () => w.itemSig('7'), s0 = sig();
  w.SNAP.mail = [{ id: 5, item_id: null, context_refs: [{ kind: 'item', id: '8' }] }]; assert.equal(sig(), s0, 'mail about another item changes nothing');
  w.SNAP.mail.push({ id: 6, item_id: null, context_refs: [{ kind: 'item', id: '7' }] }); const s1 = sig(); assert.notEqual(s1, s0);
  w.SNAP.artifacts = [{ id: 2, item_id: 7 }]; const s2 = sig(); assert.notEqual(s2, s1);
  w.SNAP.events = [{ id: 9, details_json: '{"item_id":7}' }, { id: 10, details_json: 'not json' }, { id: 11, details_json: '{"item_id":70}' }]; const s3 = sig(); assert.notEqual(s3, s2);
  assert.ok(s3.includes('|9|'), 'only the event about this item counts');
  w.SNAP.summaries = { item: { 7: { updated_at: 't1' } } }; assert.notEqual(sig(), s3);
  w.detail = detail(3);
  await w.openItem('7'); await tick();
  assert.equal(w.calls.api.length, 1);
  w.DOC.iv.at = 0; w.itemSetTab('updates'); w.itemSetTab('updates');
  assert.equal(w.calls.api.length, 2, 'opening a section asks once');
  await tick();
  w.DOC.iv.at = 0; w.on.visibilitychange(); w.on['window:online']();
  assert.equal(w.calls.api.length, 3, 'coming back asks once, one request at a time');
  await tick();
  w.itemSync(); w.itemSync(); assert.equal(w.calls.api.length, 3, 'and nothing asks on its own after that');
  w.document.hidden = true; w.on.visibilitychange(); assert.equal(w.calls.api.length, 3);
}

// 12. Review #524 (8): when only time has passed, nothing is sorted, searched or built again, even with a search open and
// a long comment expanded.
{
  const w = world(); w.detail = detail(75);
  w.location.hash = '#item/7/updates';
  await w.openItem('7'); await tick();
  const iv = w.DOC.iv; iv.q = 'needle'; iv.open.add('comment:4'); w.itemPaint(w.DOC);
  assert.deepEqual(shownKeys(w), ['comment:4']);
  const md = w.calls.md, node = w.$('itList').children.find(e => e.dataset.key === 'comment:4');
  assert.ok(md >= 1); El.writes = 0;
  for (const age of [26000, 61000, 3600000]) { iv.painted -= age; iv.built -= age; w.itemSync(); }
  assert.equal(w.calls.md, md, 'no Markdown is built for the passing of time');
  assert.equal(El.writes, 0, 'and nothing is written');
  assert.equal(w.$('itList').children.find(e => e.dataset.key === 'comment:4'), node);
  assert.equal(w.calls.api.length, 1);
}

// 13. Review #524 (10, 7): a review or merge chip on the Overview opens the row this page already holds, and the keyboard
// follows to where the reader lands.
{
  const w = world(); w.detail = detail(40);
  w.detail.reviews = [{ id: 3, status: 'approved', round: 2, reviewer_peer: 'agy', created_at: '2026-01-01T00:00:00Z' }];
  w.detail.merges = [{ id: 4, status: 'merged', branch: 'work/x', created_at: '2026-01-01T00:00:00Z' }];
  await w.openItem('7'); await tick();
  const head = w.$('itHead').innerHTML;
  assert.match(head, /data-act="item-go" data-tab="reviews" data-key="review:3"[^>]*>review 3 R2 by agy approved/);
  assert.match(head, /data-act="item-go" data-tab="merges" data-key="merge:4"/);
  act(w, 'item-go', { tab: 'reviews', key: 'review:3' });
  assert.equal(w.DOC.iv.tab, 'reviews'); assert.ok(w.X.has('review:3'), 'the row is opened');
  assert.equal(El.focused, w.$('itList').children.find(e => e.dataset.key === 'review:3'), 'the keyboard is on the row');
  act(w, 'item-go', { tab: 'updates', key: 'comment:2' });       // the 39th newest of 40: beyond the first 30 rows
  assert.equal(El.focused.dataset.key, 'comment:2'); assert.ok(shownKeys(w).length > 30);
  w.itemSetTab('overview');
  act(w, 'item-tab', { tab: 'updates' });
  assert.equal(El.focused, w.$('ittab-updates'), 'a section shortcut puts the keyboard on its tab');
  const before = El.focused;
  await tick(); w.DOC.iv.at = 0; w.SNAP.items[0].updated_at = 'x'; w.detail = detail(41); w.itemSync(); await tick();
  assert.equal(w.$('itCount').textContent, '41 updates'); assert.equal(El.focused, before, 'a live update moves no focus');
}

// 14. Review #524 (3): the item changes again while a request is on its way. Exactly one more request follows, through
// the page's own timer, and the newest data is what is shown.
{
  const w = world(); w.detail = detail(3);
  w.location.hash = '#item/7/updates';
  await w.openItem('7'); await tick();
  let release; w.respond = () => new Promise(r => { release = () => r({ ok: true, json: async () => detail(4) }); });
  w.SNAP.items[0].updated_at = 'change-1'; w.DOC.iv.at = 0; w.calls.timers.length = 0;
  w.itemSync();
  assert.equal(w.calls.api.length, 2);
  w.SNAP.items[0].updated_at = 'change-2';            // while the request is pending
  w.itemSync(); w.itemSync();
  assert.equal(w.calls.api.length, 2, 'one request at a time');
  w.respond = () => ({ ok: true, json: async () => detail(5) });
  release(); await tick();
  assert.equal(w.$('itCount').textContent, '4 updates');
  assert.equal(w.calls.api.length, 2, 'the follow-up waits out the few seconds');
  assert.equal(w.calls.timers.length, 1);
  assert.ok(w.calls.timers[0][1] > 0 && w.calls.timers[0][1] <= 4000);
  w.DOC.iv.at -= 4001;                               // the few seconds pass
  assert.equal(runTimers(w), 1); await tick();
  assert.equal(w.calls.api.length, 3, 'exactly one more request');
  assert.equal(w.$('itCount').textContent, '5 updates');
  assert.equal(shownKeys(w)[0], 'comment:5');
  runTimers(w); w.itemSync(); await tick();
  assert.equal(w.calls.api.length, 3);
}

// 15. Review #524 (1): summaries that only GET /api/item returns reach the title and the rows of Reviews and Jobs,
// through the page's own load, paint, getSummary, smNorm, reviewRow and jobRow.
{
  const w = world({ relArtifact: () => '', branchTarget: () => null, smDetail: () => '', chips: () => '', ctxActions: () => '', xp: (k, head, body) => `<xp ${k}>${head}${body}</xp>`,
    jobLocks: () => [], jobPill: () => '', fmtDuration: () => '', retryLine: () => '', leaseTag: () => '' });
  delete w.smNorm; delete w.getSummary; delete w.reviewRow; delete w.jobRow;
  vm.runInNewContext([cut('function getSummary(type, id) {', 'function aiTag(sm)'), cut('function smNorm(sm) {', 'function aiMark(n)'),
    cut('function reviewRow(rv) {', 'function renderWork()'), cut('function jobRow(j, noPeer) {', '// ---------- Retries')].join('\n'), w);
  w.detail = detail(2); w.detail.jobs = [{ id: 1, name: 'old-job', command: 'run it', status: 'succeeded', started_at: '2026-01-01T00:00:00Z' }];
  w.detail.reviews = [{ id: 3, status: 'approved', round: 1, kind: 'code', author_peer: 'claude', reviewer_peer: 'agy', summary: 'The reviewer wrote this.', blockers_count: 0, important_count: 0, nits_count: 0, created_at: '2026-01-01T00:00:00Z' }];
  w.detail.summaries = { item: { 7: { short_title: 'Item Summary Title', summary: 'Body' } }, review: { 3: { short_title: 'Old Review Verdict', summary: 'Passed cleanly, from the item only.' } }, job: { 1: { short_title: 'Old Job Outcome', summary: 'Succeeded, from the item only.' } } };
  await w.openItem('7'); await tick();
  assert.equal(w.$('modalTitle').textContent, 'Item #7 · Item Summary Title');
  w.itemSetTab('reviews');
  assert.match(w.$('itList').children[0].innerHTML, /^<xp review:3>[\s\S]*Passed cleanly, from the item only\./, 'the real review row shows the summary the item brought');
  w.itemSetTab('jobs');
  assert.match(w.$('itList').children[0].innerHTML, /data-act="job" data-id="1"[\s\S]*Old Job Outcome[\s\S]*Succeeded, from the item only\./, 'and so does the real job row');
  w.DOC = null;
  assert.equal(w.getSummary('review', 3), null, 'nothing is left over once the item page is gone');
}

// 16. Review #524 (4): Updates mounts the newest 30 of 75; the page's own Show more and Find reach the older ones.
{
  const w = world(); w.detail = detail(75);
  w.location.hash = '#item/7/updates';
  await w.openItem('7'); await tick();
  assert.deepEqual(shownKeys(w), Array.from({ length: 30 }, (_, i) => 'comment:' + (75 - i)), 'only the newest 30 rows are mounted');
  assert.match(w.$('itMore').innerHTML, /data-act="item-show-more"[^>]*>Show 30 more · 45 not shown/);
  act(w, 'item-show-more');
  assert.equal(shownKeys(w).length, 60); assert.equal(shownKeys(w)[59], 'comment:16');
  act(w, 'item-show-more'); assert.equal(shownKeys(w).length, 75); assert.equal(w.$('itMore').innerHTML, '');
  const box = w.$('itFind'); box.value = 'zebra';
  w.on.input({ target: box }); assert.equal(runTimers(w), 1);
  assert.deepEqual(shownKeys(w), ['comment:1'], 'the find box reaches the oldest update');
  assert.equal(w.$('itCount').textContent, '1 of 75 updates matches');
  act(w, 'item-find-clear');
  assert.equal(box.value, ''); assert.equal(shownKeys(w).length, 30);
}

// 17. Review #524 (5): the job log's own drawing carries the button back, and the sheet's own closing forgets the item.
{
  const w = world(); w.detail = detail(40);
  Object.assign(w, { SHEETS: ['artifactModal'], openSheet() {}, PEER_OPEN: null, CHAT_PEER: null, CHAT_BODY_CACHE: null, LAST_FOCUS: null, sessStop() {} });
  delete w.renderDoc;
  vm.runInNewContext(cut('function openDoc(d) {', 'function openDetail(') + '\n' + cut('function renderDoc(reset) {', '// A table wider than its box says so under it.') + '\n' + cut('function hideSheet(id) {', 'function closeSheet(') + '\nglobalThis.hideSheet = hideSheet;', w);
  w.location.hash = '#item/7/jobs';
  await w.openItem('7'); await tick();
  w.$('scroller').scrollTop = 300;
  w.openDoc({ title: 'Job log', text: 'line 1' });
  assert.match(w.$('modalTools').innerHTML, /<button class="chip" data-act="item-return" aria-label="Back to item #7">‹ Item #7<\/button>/, 'the job log shows the way back');
  w.$('scroller').scrollTop = 0;
  // The page's own table of actions and its own click listener; the click lands on the button as it was drawn.
  w.TERM_ACT = {};                                   // the terminal adds its own actions to the table (#161); none is needed here
  vm.runInNewContext(cut('const ACT = {', "document.addEventListener('keydown', (ev) => {\n  if (ev.key === 'Escape'"), w);
  const drawn = /<button class="chip" ([^>]*)>‹ Item #7<\/button>/.exec(w.$('modalTools').innerHTML)[1];
  const button = { dataset: Object.fromEntries([...drawn.matchAll(/data-([a-z-]+)="([^"]*)"/g)].map(m => [m[1], m[2]])) };
  let prevented = 0;
  w.on.click({ target: { closest: (sel) => (sel === '[data-act]' ? button : null) }, preventDefault() { prevented++; } });
  await tick();
  assert.equal(prevented, 1, 'the click was taken by the page');
  assert.equal(w.DOC.itemId, '7'); assert.equal(w.DOC.iv.tab, 'jobs'); assert.equal(w.$('scroller').scrollTop, 300);
  w.openDoc({ title: 'Job log', text: 'line 1' }); assert.ok(w.DOC.fromItem);
  w.hideSheet('artifactModal');
  assert.equal(w.DOC.fromItem, null, 'closing the sheet forgets the item page');
  w.SHEETS.push('artifactModal'); w.openDoc({ title: 'Another log', text: 'x' });
  assert.equal(w.DOC.fromItem, null);
  assert.ok(!w.$('modalTools').innerHTML.includes('item-return'), 'a sheet opened later has no button back');
}

// 18. Going back to the item while its refresh is still on its way. The page that comes back has a request state of
// its own: the old answer changes nothing on it, it never has two requests of its own at once, and it still asks for
// what the old answer would have brought.
{
  const w = world(); w.detail = detail(3);
  w.SHEETS = ['artifactModal']; w.openSheet = () => {};
  vm.runInNewContext(cut('function openDoc(d) {', 'function openDetail(') + '\n' + cut('function itemKeep(doc)', "document.addEventListener('input'"), w);
  w.location.hash = '#item/7/updates';
  await w.openItem('7'); await tick();
  const held = [];
  w.respond = () => new Promise(r => held.push((n) => r({ ok: true, json: async () => detail(n) })));
  w.SNAP.items[0].updated_at = 'changed'; w.DOC.iv.at = 0;
  w.itemSync();
  assert.equal(w.calls.api.length, 2); assert.equal(held.length, 1, 'the refresh is on its way');
  const old = w.DOC;
  w.openDoc({ title: 'Job log', text: 'x' });
  act(w, 'item-return');
  const back = w.DOC;
  assert.notEqual(back, old); assert.notEqual(back.iv, old.iv, 'the page that comes back has its own state');
  assert.equal(back.iv.tab, 'updates'); assert.equal(back.iv.busy, false);
  assert.equal(w.calls.api.length, 2, 'going back does not ask sooner than the few seconds allow');
  back.iv.at -= 4001; runTimers(w); w.itemSync();
  assert.equal(w.calls.api.length, 3, 'the page that came back asks for the change itself'); assert.equal(held.length, 2);
  assert.equal(back.iv.busy, true);
  held[0](4); await tick();                          // the old page's answer arrives while the new request is pending
  assert.equal(back.iv.busy, true, 'the old answer does not end the new page\'s request');
  assert.equal(w.$('itCount').textContent, '3 updates', 'and draws nothing');
  assert.equal(back.iv.err, ''); assert.equal(back.iv.stale, '');
  back.iv.at -= 4001; runTimers(w); w.itemSync(); w.itemSync();
  assert.equal(w.calls.api.length, 3, 'no third request starts while one is pending');
  held[1](6); await tick();
  assert.equal(w.$('itCount').textContent, '6 updates', 'only the new answer changes the page');
  assert.equal(back.itemData.discussion.length, 6);
  runTimers(w); w.itemSync(); await tick();
  assert.equal(w.calls.api.length, 3);
}

// 19. Going back keeps the warning of a refresh that failed, and always checks once more: a check the left page had
// not finished is not lost, even when the snapshot says nothing changed.
{
  const setup = async () => {
    const w = world(); w.detail = detail(3);
    w.SHEETS = ['artifactModal']; w.openSheet = () => {};
    vm.runInNewContext(cut('function openDoc(d) {', 'function openDetail(') + '\n' + cut('function itemKeep(doc)', "document.addEventListener('input'"), w);
    w.location.hash = '#item/7/updates';
    await w.openItem('7'); await tick();
    return w;
  };
  { // a refresh failed; a log is opened; back
    const w = await setup();
    w.respond = () => ({ ok: false, status: 500 }); w.SNAP.items[0].updated_at = 'changed'; w.DOC.iv.at = 0;
    w.itemSync(); await tick();
    assert.match(w.$('itErr').innerHTML, /newer copy could not be loaded/); assert.equal(w.calls.api.length, 2);
    w.openDoc({ title: 'Job log', text: 'x' });
    w.calls.timers.length = 0;
    act(w, 'item-return');
    assert.match(w.$('itErr').innerHTML, /newer copy could not be loaded.*data-act="item-retry"/s, 'the warning is still there');
    assert.equal(w.calls.api.length, 2, 'not before the few seconds have passed'); assert.equal(w.calls.timers.length, 1);
    w.respond = () => ({ ok: true, json: async () => detail(4) });
    w.DOC.iv.at -= 4001; assert.equal(runTimers(w), 1); await tick();
    assert.equal(w.calls.api.length, 3, 'exactly one more request');
    assert.equal(w.$('itErr').innerHTML, '', 'a load that works takes the warning away'); assert.equal(w.$('itCount').textContent, '4 updates');
    runTimers(w); w.itemSync(); w.itemSync(); await tick();
    assert.equal(w.calls.api.length, 3);
  }
  { // a section was opened (same signature) and its check is on its way; a log is opened; back
    const w = await setup();
    const held = []; w.respond = () => new Promise(r => held.push((n) => r({ ok: true, json: async () => detail(n) })));
    w.DOC.iv.at = 0; w.itemSetTab('reviews');
    assert.equal(w.calls.api.length, 2); assert.equal(held.length, 1, 'the section\'s check is on its way');
    const sig = w.itemSig('7');
    w.openDoc({ title: 'Job log', text: 'x' });
    w.calls.timers.length = 0;
    act(w, 'item-return');
    const back = w.DOC;
    assert.equal(w.itemSig('7'), sig); assert.equal(back.iv.sig, sig, 'the snapshot says nothing changed');
    assert.equal(w.calls.api.length, 2); assert.equal(w.calls.timers.length, 1, 'the check is waiting its turn');
    back.iv.at -= 4001; assert.equal(runTimers(w), 1);
    assert.equal(w.calls.api.length, 3, 'the page that came back checks once itself'); assert.equal(held.length, 2);
    held[0](9); await tick();                        // the left page's answer
    assert.equal(back.itemData.discussion.length, 3, 'the old answer changes nothing'); assert.equal(back.iv.busy, true);
    held[1](5); await tick();
    assert.equal(back.itemData.discussion.length, 5); assert.equal(back.iv.busy, false);
    back.iv.at -= 4001; runTimers(w); w.itemSync(); w.itemSync(); await tick();
    assert.equal(w.calls.api.length, 3, 'exactly once');
  }
}

console.log('dashboard item page tests passed');
