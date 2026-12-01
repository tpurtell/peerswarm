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
  get offsetHeight() { return 0; } focus() {}
}
El.writes = 0; El.moves = 0;

function world(over = {}) {
  const els = {}, calls = { api: [], md: 0, ls: [], removed: [], timers: [] };
  const $ = (id) => els[id] || (els[id] = new El(id));
  $('modalContent').parent = $('scroller'); $('scroller').scrollTop = 0; Object.defineProperty($('modalContent'), 'parentElement', { get() { return $('scroller'); } });
  const ctx = {
    SNAP: { items: [{ id: 7, title: 'Example item', status: 'in_progress', priority: 'p1', kind: 'feature', owner_peer: 'claude', updated_at: '2026-01-02T10:00:00Z' }], operator_asks: [], reviews: [], merges: [], jobs: [], summaries: {}, github_repo: 'example/repo' },
    DOC: null, C1: {}, CI: {}, CHEV: '', calls, $, El,
    LS: { get: () => null, set: (k, v) => calls.ls.push([k, JSON.stringify(v)]) },
    localStorage: { removeItem: (k) => calls.removed.push(k) }, caches: { delete: async () => true }, window: {},
    document: { activeElement: null, body: {}, hidden: false, addEventListener() {}, createElement: () => new El() },
    history: { state: null, replaceState() {} }, location: { hash: '' }, CSS: { escape: (s) => s },
    esc: (s) => String(s ?? '').replace(/[&<>"]/g, c => ({ '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;' }[c])),
    ms: (s) => { const t = Date.parse(s); return isNaN(t) ? null : t; },
    mdPlain: (s) => String(s ?? '').replace(/\*\*|`/g, ''), mdBody: (s) => { calls.md++; return `<md>${s}</md>`; }, mdLine: (s) => String(s), fmtRefs: (s) => String(s),
    agoWords: () => '1m ago', ago: () => '1m', clock: () => '10:00', fmtDay: () => 'Fri, Jan 2', fmtTok: (n) => String(n),
    tag: (t) => `<tag>${t}</tag>`, pn: (p) => `<pn>${p}</pn>`, pvar: () => 'c', stPill: (k, s) => `<pill>${s}</pill>`, st: (k, s) => ['neu', s], chip: (k, id) => `<chip>${k} ${id}</chip>`,
    ctxChipHtml: (r) => `<chip>${r.kind} ${r.id} ${r.label} ${r.status}</chip>`, aboutBtn: () => '<about>', aiMark: (n) => `<ai>${n.at}</ai>`,
    smNorm: (s) => (s ? { title: s.short_title || '', line: s.summary || '', next: s.next || '', at: s.updated_at || null } : null),
    getSummary: (type, id) => ctx.SNAP.summaries?.[type]?.[String(id)] || ctx.DOC?.itemData?.summaries?.[type]?.[String(id)] || null,
    discKey: (r) => String(r.origin || 'chat') + ':' + r.id, discPeer: () => '', ctxBody: (r, b) => b, attBody: (r) => r.body, attStrip: () => '',
    blockersOf: () => [], blocksOf: () => [], isLinkArtifact: () => false, linkArtifactRow: () => '', markTableOverflow() {},
    reviewRow: (r) => `<review ${r.id}>`, jobRow: (r) => `<job ${r.id}>`, mergeRow: (r) => `<merge ${r.id}>`,
    docLive: (d) => !!d && d === ctx.DOC, renderDoc() {}, openDoc(d) { ctx.DOC = d; }, cap: () => true, showItem() {},
    api: async (u) => { calls.api.push(u); return ctx.respond(u); }, respond: () => ({ ok: true, json: async () => ctx.detail }),
    setTimeout: (fn, n) => { calls.timers.push([fn, n]); return calls.timers.length; }, clearTimeout() {},
    Date, Math, Number, String, Array, Object, Set, Map, JSON, Promise, Element: El, encodeURIComponent, decodeURIComponent,
    ...over,
  };
  vm.runInNewContext(cut('const ITEM_TABS = [', '// ---------- GitHub Inbound (contract 9.9') +
    '\nObject.assign(globalThis, { itemLong, itemPreview, itemSorted, itemFound, itemSnippet, itemUpdateRow, itemPatchList, itemHeadHtml, itemAboutHtml, itemTabsHtml, itemSig, itemSync, itemLoad, itemPaint, itemNewView, itemDoc, openItem, ITEM_PREF, ITEM_STEP });', ctx);
  return ctx;
}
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
  assert.match(html, /Running<\/span>.*job 5 gate running/s); assert.ok(!html.includes('job 6'));
  assert.match(w.itemHeadHtml('7', null, 'It could not be loaded.'), /It could not be loaded\..*Try again/s);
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
  assert.match(w.$('itNote').innerHTML, /could not be loaded.*Try again/s);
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
  assert.equal(w.calls.api.length, 1, 'nothing changed meanwhile: the item is not asked for again');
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

console.log('dashboard item page tests passed');
