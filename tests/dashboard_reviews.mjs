// Work > Reviews (Item #168): one row per piece of work, Unfinished / Done / All, and the two green checks.
// Runs the real functions from src/dashboard.html in node:vm, with example data only.
import assert from 'node:assert/strict';
import { readFileSync } from 'node:fs';
import vm from 'node:vm';

const page = readFileSync(new URL('../src/dashboard.html', import.meta.url), 'utf8');
const a = page.indexOf('// ---------- Work > Reviews: one row per piece of work'), b = page.indexOf('function renderWork() {', a);
assert.ok(a >= 0 && b > a, 'the Reviews code is where this test expects it');
const esc = (s) => String(s ?? '').replace(/[&<>"]/g, c => ({ '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;' }[c]));
const ctx = {
  SNAP: null, X: new Set(), PIN: { rw: null }, CI1: {}, CHEV: '', esc,
  MERGE_OPEN: (m) => !['merged', 'rejected', 'cancelled'].includes(m.status),
  st: (k, s) => ['neu', s === 'merged' ? 'landed' : String(s).replace(/_/g, ' ')], stPill: (k, s) => `<pill>${s}</pill>`,
  agoWords: () => '2h ago', ago: () => '2h', smNorm: () => null, getSummary: () => null, fmtRefs: (s) => esc(s),
  chip: (k, id) => `<chip ${k} ${id}>`, chips: (k, ids) => ids.map(id => `<chip ${k} ${id}>`).join(''),
  reviewRow: (r) => `<review ${r.id}>`, sortOpt: () => [0, 0, 0, (x, y) => y.id - x.id], sortChip: () => '<sort>',
  String, Array, Object, Map, Set, Math,
};
vm.runInNewContext(page.slice(a, b) + '\nObject.assign(globalThis, { reviewWorks, reviewWorkListHtml, hasLabel, setView: (v) => { RV_VIEW = v; }, RV_SHOWN });', ctx);

const same = (x, y, m) => assert.equal(JSON.stringify(x), JSON.stringify(y), m);   // arrays made inside the vm are compared by value
const item = (id, status, o = {}) => ({ id, title: 'Example item ' + id, status, labels: '', updated_at: '2026-01-02T10:00:00Z', ...o });
const rev = (id, o = {}) => ({ id, kind: 'code', item_id: null, merge_id: null, author_peer: 'claude', reviewer_peer: 'codex', round: 1, status: 'approved', created_at: '2026-01-02T08:00:00Z', updated_at: '2026-01-02T09:00:00Z', ...o });
const merge = (id, item_id, status) => ({ id, item_id, status, branch: 'work/example-' + id, base_branch: 'dev' });
const load = (items, reviews, merges = []) => { ctx.SNAP = { items, reviews, merges }; const r = ctx.reviewWorks(); return { ...r, by: Object.fromEntries(r.works.map(w => [w.key, w])) }; };
const html = (v) => { ctx.setView(v); return ctx.reviewWorkListHtml(); };
const rowKeys = (h) => [...h.matchAll(/data-xk="rw:([^"]+)"/g)].map(m => m[1]).concat([...h.matchAll(/Not linked to an item<\/div><review (\d+)>/g)].map(m => 'review:' + m[1]));
const count = (h, v) => +new RegExp(`data-v="${v}"[^>]*>.*?<span class="ct">(\\d+)<`).exec(h)[1];

// 1. An item in review with no review is listed, and the page says only what it can know.
let s = load([item(1, 'review'), item(2, 'open'), item(3, 'done')], []);
same(s.works.map(w => w.key), ['item:1'], 'only the item in review; an open or done item with no review is not review work');
assert.equal(s.by['item:1'].line, 'No review recorded');
assert.equal(s.by['item:1'].done, false);
s = load([item(1, 'review')], Array.from({ length: 60 }, (_, i) => rev(100 + i, { item_id: 9 })));
assert.equal(s.capped, true);
assert.equal(s.by['item:1'].line, 'No review in the newest 60', 'with 60 reviews in the snapshot an older one could exist');
assert.ok(html('unfinished').includes('This page has only the newest 60 reviews.'));

// 2. Several rounds: a later round by a different reviewer settles an earlier one's findings. One row for the item.
s = load([item(1, 'review')], [rev(11, { item_id: 1, status: 'changes_requested', reviewer_peer: 'codex' }), rev(12, { item_id: 1, round: 2, status: 'approved', reviewer_peer: 'agy' })]);
assert.equal(s.works.length, 1);
same(s.by['item:1'].reviews.map(r => r.id), [12, 11], 'newest first');
assert.equal(s.by['item:1'].line, 'Approved 2h ago · no landed merge recorded', 'approved is not landed, and the page does not say why');
s = load([item(1, 'in_progress')], [rev(11, { item_id: 1 }), rev(12, { item_id: 1, round: 2, status: 'changes_requested' })]);
assert.equal(s.by['item:1'].line, 'Changes requested 2h ago · no newer round');
assert.equal(load([item(1, 'review')], [rev(11, { item_id: 1, status: 'pending' })]).by['item:1'].line, 'Waiting for codex to review, asked 2h ago');
assert.equal(load([item(1, 'review')], [rev(11, { item_id: 1, kind: 'design' })]).by['item:1'].line, 'Design review: approved 2h ago · no landed merge recorded');
assert.equal(load([item(1, 'review')], [rev(11, { item_id: 1, status: 'something_new' })]).by['item:1'].line, 'Not clear');

let h;
// 3. Links are only the saved ids: a review's item, else its merge's item, else its merge, else nothing.
s = load([item(1, 'review', { title: 'Same title' }), item(2, 'done', { title: 'Same title' })],
  [rev(21, { merge_id: 5 }), rev(22, { merge_id: 6 }), rev(23, { branch: 'work/example-5' }), rev(24, { status: 'cancelled' })],
  [merge(5, 1, 'pending'), merge(6, null, 'merged')]);
same(s.works.map(w => w.key).sort(), ['item:1', 'merge:6', 'review:23', 'review:24']);
same(s.by['item:1'].reviews.map(r => r.id), [21], 'through its merge\'s item');
assert.equal(s.by['item:1'].line, 'Approved 2h ago · merge #5 pending');
assert.equal(s.by['merge:6'].done, true);
assert.equal(s.by['review:23'].done, false, 'a review with no link is unclear, so unfinished: the same branch name links nothing');
assert.equal(s.by['review:23'].line, 'Not linked to an item');
assert.equal(s.by['review:24'].done, true, 'a cancelled review with no link waits for nothing');
// Counts match the rows, and every review can still be reached in All.
for (const v of ['unfinished', 'done', 'all']) { const h = html(v); assert.equal(rowKeys(h).length, count(h, v), v); }
same(rowKeys(html('unfinished')).sort(), ['item:1', 'review:23']);
same(rowKeys(html('done')).sort(), ['merge:6', 'review:24']);
assert.equal(count(html('all'), 'all'), 4);
assert.ok(/aria-pressed="true" data-act="rv-view" data-v="unfinished"/.test(html('unfinished')));
// A closed row builds no rounds; an open one lists them with its links.
assert.ok(!html('all').includes('<review 21>'));
ctx.X.add('rw:item:1');
assert.ok(/<chip item 1><chip merge 5>[\s\S]*<review 21>/.test(html('all')));
ctx.X.clear();

// A merge row with no item that landed shows only the check, not "landed" twice. Item rows keep their status and checks.
load([item(1, 'done')], [rev(25, { merge_id: 6 }), rev(26, { merge_id: 7 }), rev(27, { item_id: 1 })], [merge(6, null, 'merged'), merge(7, null, 'rejected'), merge(8, 1, 'merged')]);
h = html('done');
const part = (k) => new RegExp(`data-xk="rw:${k}"[\\s\\S]*?(?=data-xk="rw:|$)`).exec(h)[0];
assert.ok(part('merge:6').includes('✓ Landed') && !part('merge:6').includes('<pill>') && part('merge:6').includes('Merge landed'));
assert.ok(part('merge:7').includes('<pill>rejected</pill>') && !part('merge:7').includes('✓'));
assert.ok(part('item:1').includes('<pill>done</pill>') && part('item:1').includes('✓ Landed'));

// 4. Several merges on one item, one landed: "Landed" says only that, and says another is open.
s = load([item(1, 'review')], [rev(31, { item_id: 1 })], [merge(7, 1, 'merged'), merge(8, 1, 'testing')]);
h = html('unfinished');
assert.ok(h.includes('✓ Landed') && !h.includes('✓ Live'));
assert.ok(h.includes('aria-label="Landed: merge #7 is recorded as merged into dev. This shows that merge landed, not that all of the work did or that it is running. Another merge for this item is still open."'));
assert.ok(h.includes('One linked merge landed. Merge #8 is still open.'));
assert.equal(s.by['item:1'].line, 'Approved 2h ago · merge #8 testing');

// 5. Waived and cancelled reviews.
s = load([item(1, 'review'), item(2, 'review')], [rev(41, { item_id: 1, status: 'waived' }), rev(42, { item_id: 2, status: 'cancelled' })]);
assert.equal(s.by['item:1'].line, 'Review waived 2h ago · no landed merge recorded');
assert.equal(s.by['item:2'].line, 'Not clear · the latest review was cancelled 2h ago');
assert.ok(!s.by['item:1'].done && !s.by['item:2'].done);

// 6. The label must be exactly "live". Done, approved, a PR number or a similar label give no check.
assert.equal(ctx.hasLabel({ labels: 'peerswarm, live ,ux' }, 'live'), true);
for (const l of ['', 'alive', 'live2', 'not-live', 'Live', 'delivered', 'landed', 'shipped']) assert.equal(ctx.hasLabel({ labels: l }, 'live'), false, l);
s = load([item(1, 'done', { labels: 'ux,live' }), item(2, 'done', { labels: 'alive', gh_pr_number: 9 }), item(3, 'done'), item(4, 'done', { labels: 'live' })],
  [rev(51, { item_id: 1 }), rev(52, { item_id: 2 }), rev(53, { item_id: 3, status: 'waived' }), rev(54, { item_id: 4 })], [merge(9, 4, 'merged'), merge(10, 3, 'rejected')]);
h = html('done');
const row = (id) => new RegExp(`data-xk="rw:item:${id}"[\\s\\S]*?(?=data-xk="rw:|$)`).exec(h)[0];
assert.ok(row(1).includes('✓ Live') && !row(1).includes('✓ Landed'));
assert.ok(!row(2).includes('✓') && !row(3).includes('✓'), 'a done item without proof gets no check');
assert.ok(row(4).includes('✓ Landed') && row(4).includes('✓ Live'), 'both when both are true');
assert.ok(row(1).includes('aria-label="Live: a coordinator recorded this as running, with the label live, after an approved live plan."'));
assert.equal(s.by['item:3'].line, 'Item done');

// 7. More than 40 rows: Show more adds the next 40, and only shown rows are built.
load(Array.from({ length: 95 }, (_, i) => item(200 + i, 'review')), []);
h = html('unfinished');
assert.equal(rowKeys(h).length, 40);
assert.ok(h.includes('data-act="more-reviews">Show 40 more (55 left)</button>'));
ctx.RV_SHOWN.unfinished = 80;
h = html('unfinished');
assert.equal(rowKeys(h).length, 80);
assert.ok(h.includes('>Show 15 more</button>'));
assert.equal(count(h, 'unfinished'), 95, 'the count is of all the work, not of the rows shown so far');
ctx.PIN.rw = 'item:294';   // a row a link opened is listed although it is past the rows shown
assert.ok(rowKeys(html('unfinished')).includes('item:294'));
assert.ok(html('done').includes('No finished work has a review here.'));

console.log('Dashboard reviews checks passed');
