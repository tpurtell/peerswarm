// Work > Reviews (Item #168): one row per piece of work, Unfinished / Done / All, and the two green checks.
// Runs the real functions from src/dashboard.html in node:vm, with example data only. The last part runs the whole
// page script and presses the real buttons.
import assert from 'node:assert/strict';
import { readFileSync } from 'node:fs';
import vm from 'node:vm';

const page = readFileSync(new URL('../src/dashboard.html', import.meta.url), 'utf8');
const a = page.indexOf('// ---------- Work > Reviews: one row per piece of work'), b = page.indexOf('function renderWork() {', a);
assert.ok(a >= 0 && b > a, 'the Reviews code is where this test expects it');
const esc = (s) => String(s ?? '').replace(/[&<>"]/g, c => ({ '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;' }[c]));
const ctx = {
  SNAP: null, X: new Set(), PIN: { rw: null }, CI1: {}, CHEV: '', esc,
  LS: { get: (_k, d) => d }, ms: (t) => Date.parse(t) || 0,
  st: (k, s) => ['neu', s === 'merged' ? 'landed' : String(s).replace(/_/g, ' ')], stPill: (k, s) => `<pill>${s}</pill>`,
  agoWords: () => '2h ago', ago: () => '2h', smNorm: () => null, getSummary: () => null, fmtRefs: (s) => esc(s),
  chip: (k, id) => `<chip ${k} ${id}>`, chips: (k, ids) => ids.map(id => `<chip ${k} ${id}>`).join(''),
  reviewRow: (r) => `<review ${r.id}>`,
  String, Array, Object, Map, Set, Math,
};
const sortStart = page.indexOf('const byNum ='), sortEnd = page.indexOf('function setSort(', sortStart);
assert.ok(sortStart >= 0 && sortEnd > sortStart, 'real shared list sort definitions');
vm.runInNewContext(page.slice(sortStart, sortEnd) + '\n' + page.slice(a, b) + '\nObject.assign(globalThis, { reviewWorks, reviewWorkListHtml, reviewFocusAfterMore, hasLabel, setView: (v) => { RV_VIEW = v; }, setOrder: (v) => { SORT.reviews = v; }, sortOpt, RV_SHOWN });', ctx);

const same = (x, y, m = 'the same values') => assert.equal(JSON.stringify(x), JSON.stringify(y), m);   // arrays made inside the vm are compared by value
const item = (id, status, o = {}) => ({ id, title: 'Example item ' + id, status, labels: '', updated_at: '2026-01-02T10:00:00Z', ...o });
const rev = (id, o = {}) => ({ id, kind: 'code', item_id: null, merge_id: null, author_peer: 'claude', reviewer_peer: 'codex', round: 1, status: 'approved', created_at: '2026-01-02T08:00:00Z', updated_at: '2026-01-02T09:00:00Z', ...o });
const merge = (id, item_id, status) => ({ id, item_id, status, branch: 'work/example-' + id, base_branch: 'dev' });
const load = (items, reviews, merges = []) => { ctx.SNAP = { items, reviews, merges }; const r = ctx.reviewWorks(); return { ...r, by: Object.fromEntries(r.works.map(w => [w.key, w])) }; };
const html = (v) => { ctx.setView(v); return ctx.reviewWorkListHtml(); };
const rowKeys = (h) => [...h.matchAll(/data-xk="rw:([^"]+)"/g)].map(m => m[1]).concat([...h.matchAll(/Not linked to an item<\/div><review (\d+)>/g)].map(m => 'review:' + m[1]));
const count = (h, v) => +new RegExp(`data-v="${v}"[^>]*>.*?<span class="ct">(\\d+)<`).exec(h)[1];
const part = (h, k) => new RegExp(`data-xk="rw:${k}"[\\s\\S]*?(?=data-xk="rw:|$)`).exec(h)[0];
let s, h;

// 1. An item in review with no review is listed, and the page says only what it can know.
s = load([item(1, 'review'), item(2, 'open'), item(3, 'done')], []);
same(s.works.map(w => w.key), ['item:1'], 'only the item in review; an open or done item with no review is not review work');
same(s.by['item:1'].lines, ['No review recorded']);
assert.equal(s.by['item:1'].done, false);
s = load([item(1, 'review')], Array.from({ length: 60 }, (_, i) => rev(100 + i, { item_id: 9 })));
assert.equal(s.capped, true);
same(s.by['item:1'].lines, ['No review in the newest 60'], 'with 60 reviews in the snapshot an older one could exist');
assert.ok(html('unfinished').includes('This page has only the newest 60 reviews.'));

// 2. Several rounds: a later round by a different reviewer settles an earlier one's findings. One row for the item.
s = load([item(1, 'review')], [rev(11, { item_id: 1, status: 'changes_requested', reviewer_peer: 'codex' }), rev(12, { item_id: 1, round: 2, status: 'approved', reviewer_peer: 'agy' })]);
assert.equal(s.works.length, 1);
same(s.by['item:1'].reviews.map(r => r.id), [12, 11], 'newest first');
same(s.by['item:1'].lines, ['Code review approved 2h ago'], 'a review with no merge says nothing about a merge');
assert.equal(s.by['item:1'].note, 'No merge is linked.');
s = load([item(1, 'in_progress')], [rev(11, { item_id: 1 }), rev(12, { item_id: 1, round: 2, status: 'changes_requested' })]);
same(s.by['item:1'].lines, ['Code review asked for changes 2h ago · no newer code review']);
same(load([item(1, 'review')], [rev(11, { item_id: 1, status: 'pending' })]).by['item:1'].lines, ['Code review waiting for codex, asked 2h ago']);
same(load([item(1, 'review')], [rev(11, { item_id: 1, kind: 'design' })]).by['item:1'].lines, ['Design review approved 2h ago']);
same(load([item(1, 'review')], [rev(11, { item_id: 1, status: 'something_new' })]).by['item:1'].lines, ['Not clear']);

// 3. Links are only the saved ids: a review's item, else its merge's item, else its merge, else nothing.
s = load([item(1, 'review', { title: 'Same title' }), item(2, 'done', { title: 'Same title' })],
  [rev(21, { merge_id: 5 }), rev(22, { merge_id: 6 }), rev(23, { branch: 'work/example-5' }), rev(24, { status: 'cancelled' })],
  [merge(5, 1, 'pending'), merge(6, null, 'merged')]);
same(s.works.map(w => w.key).sort(), ['item:1', 'merge:6', 'review:23', 'review:24']);
same(s.by['item:1'].reviews.map(r => r.id), [21], 'through its merge\'s item');
same(s.by['item:1'].lines, ['Code review approved 2h ago · its merge #5 is pending']);
assert.equal(s.by['item:1'].note, '', 'the review\'s own merge is not said twice');
assert.equal(s.by['merge:6'].done, true);
assert.equal(s.by['review:23'].done, false, 'a review with no link is unclear, so unfinished: the same branch name links nothing');
same(s.by['review:23'].lines, ['Not linked to an item']);
assert.equal(s.by['review:24'].done, true, 'a cancelled review with no link waits for nothing');
// Counts match the rows, and every review can still be reached in All.
for (const v of ['unfinished', 'done', 'all']) { h = html(v); assert.equal(rowKeys(h).length, count(h, v), v); }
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
assert.ok(part(h, 'merge:6').includes('✓ Landed') && !part(h, 'merge:6').includes('<pill>') && part(h, 'merge:6').includes('Merge landed'));
assert.ok(part(h, 'merge:7').includes('<pill>rejected</pill>') && !part(h, 'merge:7').includes('✓'));
assert.ok(part(h, 'item:1').includes('<pill>done</pill>') && part(h, 'item:1').includes('✓ Landed'));

// 3b. The review's own item comes first (#536): a review of item 1 whose merge names item 2 is listed under item 1
// only. That merge stays with item 2: it gives item 1 no check and is not in item 1's merges.
s = load([item(1, 'review'), item(2, 'review')], [rev(28, { item_id: 1, merge_id: 9 })], [merge(9, 2, 'merged')]);
same(s.works.map(w => w.key).sort(), ['item:1', 'item:2']);
same([s.by['item:1'].reviews.map(r => r.id), s.by['item:2'].reviews.map(r => r.id)], [[28], []], 'under its own item, not its merge\'s');
same([s.by['item:1'].merges.map(m => m.id), s.by['item:2'].merges.map(m => m.id)], [[], [9]], 'the merge stays with the item it names');
same(s.by['item:1'].lines, ['Code review approved 2h ago · its merge #9, which belongs to item #2, landed']);
h = html('unfinished');
assert.ok(!part(h, 'item:1').includes('✓') && part(h, 'item:2').includes('✓ Landed'), 'another item\'s merge never gives a check');
assert.equal(s.by['item:2'].note, 'A linked merge, #9, landed.');

// 4. What follows a verdict is only about that review's own merge; other merges are said separately, all of them (#536).
s = load([item(1, 'review')], [rev(31, { item_id: 1, merge_id: 10 })], [merge(10, 1, 'merged'), merge(11, 1, 'testing')]);
same(s.by['item:1'].lines, ['Code review approved 2h ago · its merge #10 landed'], 'the approval is of merge #10, not of the open #11');
assert.equal(s.by['item:1'].note, 'Another linked merge, #11, is testing.');
h = html('unfinished');
assert.ok(h.includes('✓ Landed') && !h.includes('✓ Live'));
assert.ok(h.includes('aria-label="Landed: merge #10 is recorded as merged into dev. The merge names this item. This shows that merge landed, not that all of the work did or that it is running. Another linked merge is still open."'));
assert.ok(h.includes('<div class="t3">Another linked merge, #11, is testing.</div>'));
s = load([item(1, 'review')], [rev(32, { item_id: 1, merge_id: 99 })], [merge(10, 1, 'pending')]);
same(s.by['item:1'].lines, ['Code review approved 2h ago · its merge #99 isn\'t on this page'], 'a merge the page does not have is said so; another one is not used');
assert.equal(s.by['item:1'].note, 'A linked merge, #10, is pending.', 'and #10 is not "another": #99 is not a linked merge');
s = load([item(1, 'review')], [rev(33, { item_id: 1 })], [merge(10, 1, 'merged')]);
same(s.by['item:1'].lines, ['Code review approved 2h ago'], 'no merge_id: the verdict covers no merge');
assert.equal(s.by['item:1'].note, 'A linked merge, #10, landed.');
s = load([item(1, 'review')], [rev(34, { item_id: 1 })], [merge(10, 1, 'pending'), merge(11, 1, 'testing')]);
assert.equal(s.by['item:1'].note, 'Linked merges: #10 is pending, #11 is testing.', 'two open merges: both, not only the first');
s = load([item(1, 'review')], [rev(35, { item_id: 1, merge_id: 12 })], [merge(10, 1, 'pending'), merge(11, 1, 'rejected'), merge(12, 1, 'merged')]);
assert.equal(s.by['item:1'].note, 'Other linked merges: #10 is pending, #11 was rejected.');
// Rounds: each kind is told for itself, so a newer review of one kind never hides the other kind's open changes.
s = load([item(1, 'review')], [rev(36, { item_id: 1, status: 'changes_requested' }), rev(37, { item_id: 1, kind: 'design' }), rev(30, { item_id: 1, status: 'approved' })]);
same(s.by['item:1'].lines, ['Design review approved 2h ago', 'Code review asked for changes 2h ago · no newer code review'], 'newer reviews of both kinds');
assert.equal(s.by['item:1'].p.id, 36, 'and the order of reviews goes by the one that needs someone');
s = load([item(1, 'review')], [rev(38, { item_id: 1 }), rev(39, { item_id: 1, kind: 'design', status: 'pending' })]);
same(s.by['item:1'].lines, ['Design review waiting for codex, asked 2h ago', 'Code review approved 2h ago'], 'a newer design review is shown as its own line');
assert.ok(!s.by['item:1'].lines.join(' ').includes('no newer'), 'and nothing claims there is no newer review');
assert.equal(s.by['item:1'].p.id, 39);

// "Another" and "other" count only merges that are really this item's (#168 wording): a review's merge that belongs to
// another item, or that the page does not have, is not one of them. Every linked merge is still listed once.
s = load([item(1, 'review'), item(2, 'done')], [rev(61, { item_id: 1, merge_id: 9 })], [merge(9, 2, 'merged'), merge(10, 1, 'pending')]);
same(s.by['item:1'].lines, ['Code review approved 2h ago · its merge #9, which belongs to item #2, landed']);
assert.equal(s.by['item:1'].note, 'A linked merge, #10, is pending.', 'one linked merge: not "another"');
s = load([item(1, 'review'), item(2, 'done')], [rev(62, { item_id: 1, merge_id: 9 })], [merge(9, 2, 'merged'), merge(10, 1, 'pending'), merge(11, 1, 'merged')]);
assert.equal(s.by['item:1'].note, 'Linked merges: #10 is pending, #11 landed.', 'two linked merges: not "other"');
s = load([item(1, 'review'), item(2, 'done')], [rev(63, { item_id: 1, merge_id: 9 })], [merge(9, 2, 'merged')]);
assert.equal(s.by['item:1'].note, 'No merge is linked.', 'none of its own');
s = load([item(1, 'review')], [rev(64, { item_id: 1, merge_id: 99 })], [merge(10, 1, 'pending')]);
same([s.by['item:1'].lines[0], s.by['item:1'].note], ['Code review approved 2h ago · its merge #99 isn\'t on this page', 'A linked merge, #10, is pending.'], 'a missing merge is not a linked one');
s = load([item(1, 'review')], [rev(65, { item_id: 1, merge_id: 99 })], [merge(10, 1, 'pending'), merge(11, 1, 'testing')]);
assert.equal(s.by['item:1'].note, 'Linked merges: #10 is pending, #11 is testing.');
s = load([item(1, 'review')], [rev(66, { item_id: 1, merge_id: 99 })], []);
assert.equal(s.by['item:1'].note, 'No merge is linked.');
s = load([item(1, 'review')], [rev(67, { item_id: 1, merge_id: 10 })], [merge(10, 1, 'merged'), merge(11, 1, 'pending'), merge(12, 1, 'testing')]);
assert.equal(s.by['item:1'].note, 'Other linked merges: #11 is pending, #12 is testing.', 'still "other" when the told merge is this item\'s');

// The page has every merge but only the newest 60 reviews: at the limit it claims less (#168 wording).
const filler = (n) => Array.from({ length: n }, (_, i) => rev(500 + i, { item_id: 77 }));
s = load([item(1, 'review'), item(2, 'review')], [rev(900, { item_id: 2, merge_id: 20 }), ...filler(58)], [merge(20, null, 'merged')]);
assert.equal(ctx.SNAP.reviews.length, 59);
assert.equal(s.capped, false);
assert.equal(s.by['item:1'].note, 'No merge is linked.', '59 reviews: the page has them all');
h = html('unfinished');
assert.ok(h.includes('review #900 of this item names the merge. This shows that merge landed') && !h.includes('Older reviews'), '59: the label adds nothing');
s = load([item(1, 'review'), item(2, 'review')], [rev(900, { item_id: 2, merge_id: 20 }), ...filler(59)], [merge(20, null, 'merged')]);
assert.equal(ctx.SNAP.reviews.length, 60);
assert.equal(s.capped, true);
assert.equal(s.by['item:1'].note, 'No linked merge found here. Older reviews aren\'t on this page.', '60 reviews: an older review could link a merge');
same(s.by['item:1'].lines, ['No review in the newest 60']);
h = html('unfinished');
assert.ok(part(h, 'item:2').includes('✓ Landed'), 'the check stays at the limit');
assert.ok(h.includes("aria-label=\"Landed: merge #20 is recorded as merged into dev. The merge names no item; review #900 of this item names the merge. Older reviews aren't on this page, so they weren't checked for another item. This shows that merge landed, not that all of the work did or that it is running.\""), 'and its label says what was not checked');
s = load([item(1, 'review')], [rev(901, { item_id: 1, merge_id: 10 }), ...filler(59)], [merge(10, 1, 'merged')]);
h = html('unfinished');
assert.ok(h.includes('aria-label="Landed: merge #10 is recorded as merged into dev. The merge names this item. This shows that merge landed') && !part(h, 'item:1').includes('Older reviews'), 'a merge that names the item needs no review, so the limit changes nothing');
s = load([item(1, 'done')], [rev(902, { item_id: 1 }), ...filler(59)], []);
assert.equal(s.by['item:1'].note, '', 'finished work makes no claim about merges at the limit either');

// Every linked merge of an unfinished row is said exactly once, whatever the review's status (#5761): a cancelled or an
// unknown review still names its own merge, without sounding like an approval.
const said = (w, id) => (w.lines.join(' | ') + ' | ' + w.note).split('#' + id + ' ').length - 1 + ((w.lines.join(' | ') + ' | ' + w.note).split('#' + id + ',').length - 1);
const once = (w, m) => { for (const x of w.merges) assert.equal(said(w, x.id), 1, `${m}: merge #${x.id} is said ${said(w, x.id)} times in ${JSON.stringify([w.lines, w.note])}`); };
for (const [status, head] of [['cancelled', 'Not clear · the latest code review was cancelled 2h ago'], ['something_new', 'Not clear']]) {
  for (const [ms, word] of [['pending', 'is pending'], ['rejected', 'was rejected'], ['merged', 'landed']]) {
    s = load([item(1, 'review')], [rev(70, { item_id: 1, merge_id: 10, status })], [merge(10, 1, ms)]);
    same([s.by['item:1'].lines, s.by['item:1'].note], [[`${head} · its merge #10 ${word}`], ''], `${status} review, ${ms} merge`);
    once(s.by['item:1'], `${status}/${ms}`);
    assert.ok(!/approved/.test(s.by['item:1'].lines[0]), 'and it does not sound approved');
  }
  s = load([item(1, 'review')], [rev(71, { item_id: 1, merge_id: 99, status })], []);
  same([s.by['item:1'].lines, s.by['item:1'].note], [[`${head} · its merge #99 isn't on this page`], 'No merge is linked.'], `${status} review, missing merge`);
  s = load([item(1, 'review'), item(2, 'done')], [rev(72, { item_id: 1, merge_id: 9, status })], [merge(9, 2, 'pending'), merge(10, 1, 'pending')]);
  same([s.by['item:1'].lines, s.by['item:1'].note], [[`${head} · its merge #9, which belongs to item #2, is pending`], 'A linked merge, #10, is pending.'], `${status} review, another item's merge`);
  same(s.by['item:1'].merges.map(m => m.id), [10], 'the other item\'s merge is not this item\'s');
  once(s.by['item:1'], `${status}/other item`);
  s = load([item(1, 'review')], [rev(73, { item_id: 1, merge_id: 10, status })], [merge(10, 1, 'pending'), merge(11, 1, 'testing')]);
  same([s.by['item:1'].lines, s.by['item:1'].note], [[`${head} · its merge #10 is pending`], 'Another linked merge, #11, is testing.'], `${status} review with another linked merge`);
  once(s.by['item:1'], `${status}/two merges`);
  s = load([item(1, 'review')], [rev(74, { item_id: 1, merge_id: 10, kind: 'design' }), rev(75, { item_id: 1, merge_id: 11, status })], [merge(10, 1, 'merged'), merge(11, 1, 'pending'), merge(12, 1, 'testing')]);
  same([s.by['item:1'].lines, s.by['item:1'].note], [[`${head} · its merge #11 is pending`, 'Design review approved 2h ago · its merge #10 landed'], 'Another linked merge, #12, is testing.'], `${status} code review and a design review`);
  once(s.by['item:1'], `${status}/both kinds`);
  s = load([item(1, 'done')], [rev(76, { item_id: 1, merge_id: 10, status })], [merge(10, 1, 'merged')]);
  same([s.by['item:1'].lines, s.by['item:1'].note], [['Item done'], ''], 'a done row does not change');
  s = load([item(1, 'done')], [rev(77, { item_id: 1, merge_id: 10, status })], [merge(10, 1, 'pending')]);
  same([s.by['item:1'].lines, s.by['item:1'].note], [['Item done'], 'A linked merge, #10, is pending.'], 'nor one with a merge still open');
}
// The same holds for every status the page knows.
for (const status of ['pending', 'in_progress', 'changes_requested', 'approved', 'waived', 'commented', 'cancelled', 'x']) {
  s = load([item(1, 'review')], [rev(78, { item_id: 1, merge_id: 10, status })], [merge(10, 1, 'pending'), merge(11, 1, 'merged')]);
  once(s.by['item:1'], status);
}

// 5. Waived and cancelled reviews.
s = load([item(1, 'review'), item(2, 'review')], [rev(41, { item_id: 1, status: 'waived' }), rev(42, { item_id: 2, status: 'cancelled' })]);
same(s.by['item:1'].lines, ['Code review waived 2h ago']);
same(s.by['item:2'].lines, ['Not clear · the latest code review was cancelled 2h ago']);
assert.ok(!s.by['item:1'].done && !s.by['item:2'].done);

// 6. A merge that names no item (#536). It is linked to an item only when reviews of exactly that one item name it.
s = load([item(1, 'review')], [rev(43, { item_id: 1, merge_id: 20 })], [merge(20, null, 'merged')]);
same(s.works.map(w => w.key), ['item:1'], 'the merge is not also listed by itself');
same(s.by['item:1'].merges.map(m => m.id), [20]);
h = html('unfinished');
assert.ok(part(h, 'item:1').includes('✓ Landed') && (h.match(/✓ Landed/g) || []).length === 1, 'Landed appears, once');
assert.ok(h.includes('aria-label="Landed: merge #20 is recorded as merged into dev. The merge names no item; review #43 of this item names the merge. This shows that merge landed, not that all of the work did or that it is running."'));
ctx.X.add('rw:item:1'); assert.ok(html('unfinished').includes('<chip item 1><chip merge 20>'), 'the open row links that merge'); ctx.X.clear();
s = load([item(1, 'review'), item(2, 'review')], [rev(44, { item_id: 1, merge_id: 20 }), rev(45, { item_id: 2, merge_id: 20 })], [merge(20, null, 'merged')]);
same([s.by['item:1'].merges.length, s.by['item:2'].merges.length, s.works.length], [0, 0, 2], 'reviews of two items name it: nobody guesses whose it is');
assert.ok(!html('unfinished').includes('✓'));
s = load([item(1, 'review')], [rev(46, { item_id: 1, merge_id: 20 }), rev(47, { merge_id: 20 })], [merge(20, null, 'merged')]);
same(s.works.map(w => w.key).sort(), ['item:1', 'merge:20'], 'a review with no item still needs the merge\'s own row');
same([s.by['item:1'].reviews.map(r => r.id), s.by['merge:20'].reviews.map(r => r.id)], [[46], [47]]);
s = load([], [rev(48, { merge_id: 20 })], [merge(20, null, 'pending')]);
same(s.works.map(w => w.key), ['merge:20'], 'neither names an item: listed under the merge, as before');
same(s.by['merge:20'].lines, ['Code review approved 2h ago · its merge #20 is pending']);

// 7. The label must be exactly "live". Done, approved, a PR number or a similar label give no check.
assert.equal(ctx.hasLabel({ labels: 'peerswarm, live ,ux' }, 'live'), true);
for (const l of ['', 'alive', 'live2', 'not-live', 'Live', 'delivered', 'landed', 'shipped']) assert.equal(ctx.hasLabel({ labels: l }, 'live'), false, l);
s = load([item(1, 'done', { labels: 'ux,live' }), item(2, 'done', { labels: 'alive', gh_pr_number: 9 }), item(3, 'done'), item(4, 'done', { labels: 'live' }), item(5, 'done')],
  [rev(51, { item_id: 1 }), rev(52, { item_id: 2 }), rev(53, { item_id: 3, status: 'waived' }), rev(54, { item_id: 4 }), rev(55, { item_id: 5 })], [merge(9, 4, 'merged'), merge(10, 3, 'rejected'), merge(11, 5, 'merged'), merge(12, 5, 'pending')]);
h = html('done');
assert.ok(part(h, 'item:1').includes('✓ Live') && !part(h, 'item:1').includes('✓ Landed'));
assert.ok(!part(h, 'item:2').includes('✓') && !part(h, 'item:3').includes('✓'), 'a done item without proof gets no check');
assert.ok(part(h, 'item:4').includes('✓ Landed') && part(h, 'item:4').includes('✓ Live'), 'both when both are true');
assert.ok(part(h, 'item:1').includes('aria-label="Live: a coordinator recorded this as running, with the label live, after an approved live plan."'));
same(s.by['item:3'].lines, ['Item done']);
assert.equal(s.by['item:4'].note, '', 'finished work with nothing open says no more');
assert.equal(s.by['item:5'].note, 'Linked merges: #11 landed, #12 is pending.', 'finished work with a merge still open says so');

// 8. More than 40 rows: Show more adds the next 40, and only shown rows are built.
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
delete ctx.RV_SHOWN.unfinished; ctx.PIN.rw = null;
// Where the keyboard goes after Show more (#536): the first row that was not shown before.
same(ctx.reviewFocusAfterMore(['a', 'b'], ['a', 'b', 'c', 'd'], true), ['row', 'c']);
same(ctx.reviewFocusAfterMore(['a', 'b'], ['a', 'b', 'c'], false), ['row', 'c'], 'also the last time, when the button is gone');
same(ctx.reviewFocusAfterMore(['a', 'b', 'z'], ['a', 'b', 'c', 'd', 'z'], true), ['row', 'c'], 'a pinned row that was already showing is not the new one');
same(ctx.reviewFocusAfterMore(['a', 'b', 'z'], ['a', 'b', 'z'], true), ['more', ''], 'no new row: the button');
same(ctx.reviewFocusAfterMore(['a', 'b'], ['a', 'b'], false), ['row', 'b'], 'no new row and no button: the last row');
same(ctx.reviewFocusAfterMore([], [], false), ['view', ''], 'nothing listed: the view button, never nothing');

// 8a. The actual shared order options sort only the filtered top-level work, never its rounds.
{
  const rows = [
    item(1, 'review'), item(2, 'review'), item(3, 'review'), item(4, 'done'),
    item(5, 'review', { updated_at: '2026-01-02T08:00:00Z' }),
  ];
  const reviews = [
    rev(10, { item_id: 1, status: 'pending', updated_at: '2026-01-02T09:00:00Z' }),
    rev(20, { item_id: 2, status: 'changes_requested', blockers_count: 2, updated_at: '2026-01-02T11:00:00Z' }),
    rev(30, { item_id: 3, important_count: 1, updated_at: '2026-01-02T10:00:00Z' }),
    rev(40, { item_id: 4, updated_at: '2026-01-02T12:00:00Z' }),
  ];
  s = load(rows, reviews);
  for (const [order, ids] of [
    ['pending', [1, 2, 3, 5]], ['updated', [2, 3, 1, 5]], ['findings', [2, 3, 1, 5]],
    ['newest', [3, 2, 1, 5]], ['oldest', [5, 1, 2, 3]],
  ]) {
    ctx.setOrder(order);
    same(rowKeys(html('unfinished')), ids.map(i => 'item:' + i), order + ': sorted unfinished work');
    same(rowKeys(html('done')), ['item:4'], order + ': the Done filter is unchanged');
    assert.equal(count(html('all'), 'all'), 5, 'the sort does not change counts');
  }
  ctx.setOrder('unknown-option');
  assert.equal(ctx.sortOpt('reviews')[0], 'pending', 'unknown saved option falls back to Pending first');
  same(rowKeys(html('unfinished')), ['item:1', 'item:2', 'item:3', 'item:5'], 'default order unchanged');
  // Ties for no-review rows have a unique deterministic work key, even if snapshots arrive in a different order.
  const tied = [item(12, 'review'), item(10, 'review'), item(11, 'review')];
  for (const snapshotRows of [tied, tied.slice().reverse()]) {
    load(snapshotRows, []);
    same(rowKeys(html('unfinished')), ['item:10', 'item:11', 'item:12'], 'equal sort values use numeric work keys');
  }
  ctx.setOrder('pending');
}

// 9. The whole page (#536): a fresh page opens Reviews on Unfinished, and the real buttons change the view and show more.
{
  const els = new Map(), listeners = [], storage = new Map();
  const el = (id = '') => ({ id, dataset: {}, style: {}, hidden: false, textContent: '', value: '', innerHTML: '', children: [], classList: { add() {}, remove() {}, toggle() {}, contains: () => false },
    setAttribute() {}, getAttribute: () => null, removeAttribute() {}, addEventListener() {}, removeEventListener() {}, appendChild() {}, contains: () => false, querySelector: () => null, querySelectorAll: () => [],
    closest(sel) { return sel === '[data-act]' && this.dataset.act ? this : null; }, focus() {}, blur() {}, scrollIntoView() {}, getContext: () => null, getBoundingClientRect: () => ({ top: 0, bottom: 0, left: 0, right: 0, width: 0, height: 0 }) });
  const $ = (id) => { if (!els.has(id)) els.set(id, el(id)); return els.get(id); };
  const snap = { project: 'example', hostname: 'example', integration_branch: 'dev', master: 'agy', server_time: '2026-01-02T10:00:00Z', capabilities: [], peers: [{ id: 'agy', vendor: 'google', role: 'master', status: 'idle' }],
    milestones: [], items: [...Array.from({ length: 95 }, (_, i) => item(200 + i, 'review', { kind: 'feature', priority: 'p1' })), item(1, 'done', { kind: 'feature', priority: 'p1' })], reviews: [rev(9, { item_id: 1 })], merges: [], jobs: [], subagents: [], mail: [], events: [], artifacts: [], operator_asks: [], resources: [], hosts: [],
    budget: { cluster: {}, peers: [], recommendations: [] }, summaries: {},
    ocr: { configured: true, enabled: true, fallback_configured: true, fallback_enabled: true, binary_found: true, key_configured: true } };
  const body = el('body');
  const win = { innerWidth: 390, innerHeight: 844, document: { body, documentElement: el('html'), activeElement: body, hidden: false, getElementById: $, querySelector: () => null, querySelectorAll: () => [], createElement: () => el(),
      addEventListener: (t, f) => { if (t === 'click') listeners.push(f); }, removeEventListener() {} },
    location: { hash: '#work/reviews', search: '', pathname: '/', origin: 'http://localhost:7788' }, history: { state: null, replaceState() {}, pushState() {} },
    localStorage: { getItem: (k) => (storage.has(k) ? storage.get(k) : null), setItem: (k, v) => { storage.set(k, String(v)); }, removeItem: (k) => { storage.delete(k); } },
    navigator: { onLine: true }, console, performance, AbortController, URL, URLSearchParams, CSS: { escape: (x) => String(x) }, EventSource: class { addEventListener() {} close() {} },
    matchMedia: () => ({ matches: false, addEventListener() {} }), requestAnimationFrame: () => 0, cancelAnimationFrame() {}, setTimeout: () => 0, clearTimeout() {}, setInterval: () => 0, clearInterval() {}, scrollTo() {}, addEventListener() {}, removeEventListener() {},
    fetch: async (url) => (String(url).startsWith('/api/snapshot') ? { ok: true, status: 200, headers: { get: () => null }, json: async () => snap } : String(url).startsWith('/api/auth/status') ? { ok: true, status: 200, headers: { get: () => null }, json: async () => ({ legacy: true }) } : { ok: false, status: 404, headers: { get: () => null }, json: async () => ({}) }) };
  win.window = win; win.self = win; win.globalThis = win;
  const start = page.indexOf('<script>'), end = page.lastIndexOf('</script>');
  vm.runInNewContext(page.slice(start + '<script>'.length, end), win, { filename: 'src/dashboard.html' });
  for (let i = 0; i < 4; i++) await new Promise(r => setImmediate(r));
  const box = $('reviewsBox'), saved = () => JSON.stringify([...storage].sort());
  const press = (data) => { const t = el(); Object.assign(t.dataset, data); let stopped = false; for (const f of listeners) f({ target: t, detail: 1, preventDefault() { stopped = true; } }); return stopped; };
  const now = () => ({ pressed: /aria-pressed="true" data-act="rv-view" data-v="(\w+)"/.exec(box.innerHTML)?.[1], rows: rowKeys(box.innerHTML).length, more: />(Show \d+ more[^<]*)</.exec(box.innerHTML)?.[1] || '',
    counts: ['unfinished', 'done', 'all'].map(v => count(box.innerHTML, v)).join('/') });
  same([vm.runInContext('RV_VIEW', win), vm.runInContext('Object.keys(RV_SHOWN).length', win)], ['unfinished', 0], 'nothing was set before the first draw');
  same(now(), { pressed: 'unfinished', rows: 40, more: 'Show 40 more (55 left)', counts: '95/1/96' }, 'a fresh page opens on Unfinished');
  const before = saved();
  assert.equal(press({ act: 'more-reviews' }), true);
  same(now(), { pressed: 'unfinished', rows: 80, more: 'Show 15 more', counts: '95/1/96' });
  press({ act: 'rv-view', v: 'done' });
  same(now(), { pressed: 'done', rows: 1, more: '', counts: '95/1/96' });
  press({ act: 'rv-view', v: 'all' });
  same(now(), { pressed: 'all', rows: 40, more: 'Show 40 more (56 left)', counts: '95/1/96' });
  press({ act: 'more-reviews' }); press({ act: 'more-reviews' });
  same(now(), { pressed: 'all', rows: 96, more: '', counts: '95/1/96' }, 'the last press shows every row and the button goes');
  press({ act: 'rv-view', v: 'unfinished' });
  same(now(), { pressed: 'unfinished', rows: 80, more: 'Show 15 more', counts: '95/1/96' }, 'each view keeps the rows it was showing');
  win.applySnapshot({ ...snap, items: snap.items.map(i => (i.id === 200 ? { ...i, title: 'Renamed' } : i)) });
  same(now(), { pressed: 'unfinished', rows: 80, more: 'Show 15 more', counts: '95/1/96' }, 'a live update keeps the view and the rows shown');
  assert.equal(saved(), before, 'choosing a view and Show more save nothing, under any key');
  for (const [k, v] of storage) assert.ok(!/RV_VIEW|RV_SHOWN|unfinished|"rw:/.test(k + ' ' + v), 'nothing of the view is saved under ' + k);

  // The header now offers the ordinary sort chip opposite the switches, not in an extra list row.
  const header = box.innerHTML.slice(0, box.innerHTML.indexOf('<div class="mscs rv"'));
  assert.ok(/class="card-h rv-head"/.test(header), 'responsive Reviews header');
  assert.ok(header.indexOf('data-act="sort" data-list="reviews"') >= 0, 'the chip is in the top-level header');
  assert.ok(header.indexOf('data-list="reviews"') < header.indexOf('data-act="ocr-toggle"'), 'the order is opposite the OCR switches');
  assert.ok(header.includes('data-act="ocr-fallback-toggle"'), 'both switches remain');
  assert.equal((box.innerHTML.match(/data-act="sort" data-list="reviews"/g) || []).length, 1, 'no duplicate below the filters');
  assert.ok(header.includes('Pending first'), 'the fresh page names its default order');
  const menu = $('sortMenu');
  menu.querySelector = () => el(); menu.offsetWidth = 210; menu.offsetHeight = 200;
  assert.equal(press({ act: 'sort', list: 'reviews' }), true);
  assert.equal(menu.hidden, false, 'the existing order menu opens');
  for (const opt of ['pending', 'updated', 'findings', 'newest', 'oldest'])
    assert.ok(menu.innerHTML.includes(`data-opt="${opt}"`), 'menu option ' + opt);
  assert.ok(menu.innerHTML.includes('aria-checked="true" data-act="sort-pick" data-list="reviews" data-opt="pending"'), 'the default is selected');
  const stateBeforeSort = now();
  assert.equal(press({ act: 'sort-pick', list: 'reviews', opt: 'updated' }), true);
  assert.equal(menu.hidden, true, 'choosing an order closes the menu');
  assert.equal(JSON.parse(storage.get('ps_sort')).reviews, 'updated', 'ordinary per-list persisted preference');
  same(now(), stateBeforeSort, 'choosing an order leaves the active filter, counts and number shown intact');
  assert.ok(box.innerHTML.includes('Order: most recently updated first.'), 'chip names the selected order');
  win.applySnapshot({ ...snap, items: snap.items.map(i => ({ ...i, updated_at: '2026-01-02T12:00:00Z' })) });
  assert.ok(box.innerHTML.includes('Order: most recently updated first.'), 'the order survives a redraw');
  assert.equal(JSON.parse(storage.get('ps_sort')).reviews, 'updated', 'the preference stays saved');

}

console.log('Dashboard reviews checks passed');
