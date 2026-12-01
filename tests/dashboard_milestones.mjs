// Regression tests for the Work tab milestones card (src/dashboard.html):
// closed milestones are hidden by default behind an accessible toggle chip,
// open milestones stay pinned at the top, and board item filtering is unchanged.
import assert from 'node:assert/strict';
import { readFileSync } from 'node:fs';

const page = readFileSync(new URL('../src/dashboard.html', import.meta.url), 'utf8');

function cut(a, b) {
  const start = page.indexOf(a);
  const end = page.indexOf(b, start);
  assert.ok(start >= 0 && end > start, `missing slice: ${a} -> ${b}`);
  return page.slice(start, end);
}

// Verify theme-aware styling tokens exist for the toggle chip and closed tag.
assert.match(page, /\.chip\s*\{[^}]*var\(--line\)[^}]*var\(--surf\)[^}]*var\(--tx2\)/s, '.chip uses theme tokens');
assert.match(page, /\.chip\[aria-pressed="true"\]\s*\{[^}]*var\(--accent-bg\)[^}]*var\(--accent-line\)[^}]*var\(--tx\)/s, 'pressed .chip uses theme tokens');
assert.match(page, /\.tag\s*\{[^}]*var\(--mute-bg\)[^}]*var\(--tx2\)/s, '.tag uses theme tokens');

const rendered = {};
let focusedCount = 0;
let lastFocusOpts = null;
const fakeToggleBtn = {
  focus(opts) {
    focusedCount++;
    lastFocusOpts = opts;
  },
};
const fakeDocument = { activeElement: null };

const harness = new Function(
  'rendered',
  'fakeDocument',
  'fakeToggleBtn',
  [
    'let SNAP = null;',
    'const document = fakeDocument;',
    'const UI = { seg: { work: "board" }, itemKind: "all", itemGroup: "status" };',
    'const PIN = {};',
    'const CHEV = "<svg/>";',
    'let SHOW_CLOSED_MILESTONES = false;',
    'function $(id) {',
    '  if (id === "milestonesBox") return { querySelector(sel) { return sel === \'[data-act="milestones-closed"]\' && rendered.milestonesBox?.includes(\'data-act="milestones-closed"\') ? fakeToggleBtn : null; } };',
    '  return null;',
    '}',
    'function put(id, html) { rendered[id] = html; return true; }',
    'function cap() { return false; }',
    'function renderSegbar() {}',
    'function ghSync() {}',
    'function sortChip() { return ""; }',
    'function sorted(_k, arr) { return arr; }',
    'function withPinned(arr) { return arr; }',
    'function grp(k, t, c, inner) { return `<grp:${k}:${c}>${inner}</grp>`; }',
    'function itemRow(i) { return `<item:${i.id}:${i.milestone_id ?? "none"}>`; }',
    'function pn(id) { return id; }',
    'function pvar() { return "var(--p-other)"; }',
    'function pendingMerges() { return []; }',
    'function openReviewList() { return { all: [], open: [], cur: new Set(), isOpen: () => false }; }',
    cut('function esc(s)', 'function fmtTok(n)'),
    cut('function tag(text', 'const CHEV ='),
    cut('function isMilestoneClosed(m)', 'function itemRow(it, noOwner)'),
    cut('function renderWork()', 'function ms2(iso)'),
    `const ACT = { ${cut("'milestones-closed'(d, el) {", "'ocr-toggle'()")} };`,
    'return {',
    '  isMilestoneClosed, milestoneRow, milestonesBoxHtml, renderWork,',
    '  setSnap: (s) => { SNAP = s; },',
    '  getShowClosed: () => SHOW_CLOSED_MILESTONES,',
    '  setShowClosed: (v) => { SHOW_CLOSED_MILESTONES = v; },',
    '  toggleClosed: (el) => ACT["milestones-closed"]({}, el),',
    '};',
  ].join('\n'),
)(rendered, fakeDocument, fakeToggleBtn);

const { isMilestoneClosed, milestoneRow, milestonesBoxHtml, renderWork, setSnap, getShowClosed, setShowClosed, toggleClosed } = harness;

// 1. Default state: SHOW_CLOSED_MILESTONES starts false.
assert.equal(getShowClosed(), false, 'closed milestones hidden by default');
assert.equal(isMilestoneClosed({ status: 'closed' }), true);
assert.equal(isMilestoneClosed({ status: 'CLOSED' }), true);
assert.equal(isMilestoneClosed({ status: 'open' }), false);
assert.equal(isMilestoneClosed({}), false, 'missing status defaults to open');

const sampleMilestones = [
  { id: 8, title: 'v8', status: 'open', is_active: true, open_count: 3, in_progress_count: 2, review_count: 1, blocked_count: 0, done_count: 4 },
  { id: 1, title: 'v1', status: 'closed', is_active: false, open_count: 0, in_progress_count: 0, review_count: 0, blocked_count: 0, done_count: 10 },
  { id: 2, title: 'v2', status: 'closed', is_active: true, open_count: 0, in_progress_count: 0, review_count: 0, blocked_count: 0, done_count: 8 },
  { id: 9, title: 'backlog', status: 'open', is_active: false, open_count: 5, in_progress_count: 0, review_count: 0, blocked_count: 1, done_count: 0 },
];
const sampleItems = [
  { id: 101, kind: 'feature', status: 'in_progress', title: 'Active work', milestone_id: 8, milestone_title: 'v8' },
  { id: 102, kind: 'bug', status: 'open', title: 'Straggler on closed milestone', milestone_id: 1, milestone_title: 'v1' },
  { id: 103, kind: 'chore', status: 'done', title: 'Completed work', milestone_id: 2, milestone_title: 'v2' },
];

// 2. Mixed open + closed milestones: closed hidden by default, toggle shows exact closed count.
setSnap({ milestones: sampleMilestones, items: sampleItems, peers: [] });
renderWork();
let box = rendered.milestonesBox;
assert.ok(box.includes('★ v8'), 'active open milestone shown');
assert.ok(box.includes('backlog'), 'non-active open milestone shown');
assert.ok(!box.includes('>v1<'), 'closed milestone v1 hidden by default');
assert.ok(!box.includes('>v2<'), 'closed milestone v2 hidden by default');
assert.ok(box.includes('Milestones <span class="t3" style="font-weight:700">2</span>'), 'header count reflects open milestones');
assert.ok(
  box.includes('<button type="button" class="chip" aria-pressed="false" data-act="milestones-closed">Show closed<span class="ct">2</span></button>'),
  'accessible toggle button with exact closed count',
);
// Board items belonging to closed milestones are NOT unexpectedly hidden.
assert.ok(rendered.kanbanBoard.includes('<item:101:8>'));
assert.ok(rendered.kanbanBoard.includes('<item:102:1>'), 'open item on closed milestone stays visible on board');
assert.ok(rendered.kanbanBoard.includes('<item:103:2>'), 'done item on closed milestone stays visible on board');

// 3. Clicking toggle expands closed milestones below open milestones, with keyboard focus preserved.
fakeDocument.activeElement = fakeToggleBtn;
toggleClosed(fakeToggleBtn);
assert.equal(getShowClosed(), true);
assert.equal(focusedCount, 1, 'keyboard focus restored onto toggle button');
assert.deepEqual(lastFocusOpts, { preventScroll: true });
box = rendered.milestonesBox;
assert.ok(box.includes('aria-pressed="true"'), 'toggle reflects expanded state');
assert.ok(box.includes('Milestones <span class="t3" style="font-weight:700">4</span>'), 'header count reflects all shown milestones');
assert.ok(box.includes('>v1<'), 'closed milestone v1 visible when toggled on');
assert.ok(box.includes('>v2<'), 'closed milestone v2 visible when toggled on');
assert.ok(!box.includes('★ v2'), 'closed milestone never displays active star');
assert.equal((box.match(/<span class="tag ">closed<\/span>/g) || []).length, 2, 'each closed milestone carries a closed tag');
assert.ok(box.indexOf('backlog') < box.indexOf('>v1<'), 'open milestones stay above closed milestones');

// 4. Clicking toggle again collapses closed milestones cleanly.
fakeDocument.activeElement = null;
toggleClosed(fakeToggleBtn);
assert.equal(getShowClosed(), false);
assert.equal(focusedCount, 1, 'non-focused click does not force focus');
box = rendered.milestonesBox;
assert.ok(box.includes('aria-pressed="false"'));
assert.ok(!box.includes('>v1<'));
assert.ok(!box.includes('>v2<'));
assert.ok(box.includes('★ v8'));
assert.ok(box.includes('backlog'));

// 5. Zero closed milestones: no toggle clutter, and stale expanded state resets cleanly.
setShowClosed(true);
setSnap({ milestones: sampleMilestones.filter(m => m.status === 'open'), items: sampleItems, peers: [] });
renderWork();
assert.equal(getShowClosed(), false, 'expanded flag resets when no closed milestones remain');
box = rendered.milestonesBox;
assert.ok(!box.includes('data-act="milestones-closed"'), 'toggle hidden when zero closed milestones');
assert.ok(box.includes('★ v8'));
assert.ok(box.includes('backlog'));

// 6. All milestones closed: shows empty open-milestones state + toggle, and expands cleanly.
setSnap({ milestones: sampleMilestones.filter(m => m.status === 'closed'), items: sampleItems, peers: [] });
renderWork();
box = rendered.milestonesBox;
assert.ok(box.includes('No open milestones.'), 'clear message when only closed milestones exist');
assert.ok(!box.includes('No milestones yet.'), 'does not claim zero milestones exist');
assert.ok(box.includes('Milestones <span class="t3" style="font-weight:700">0</span>'));
assert.ok(box.includes('data-act="milestones-closed"'));
assert.ok(!box.includes('>v1<'));
toggleClosed(null);
box = rendered.milestonesBox;
assert.ok(box.includes('>v1<'));
assert.ok(box.includes('>v2<'));
assert.ok(!box.includes('No open milestones.'));

// 7. Zero milestones at all: shows original creation hint with no toggle.
setSnap({ milestones: [], items: [], peers: [] });
renderWork();
box = rendered.milestonesBox;
assert.ok(box.includes('No milestones yet.'));
assert.ok(!box.includes('data-act="milestones-closed"'));

// 8. HTML escaping & malformed count safety.
const xssHtml = milestonesBoxHtml([
  { id: 10, title: '<script>alert("x")</script>&\'', status: 'open', is_active: false },
  { id: 11, title: '<img src=x onerror=alert(1)>', status: 'closed', is_active: false, done_count: null },
], true);
assert.ok(!xssHtml.includes('<script>'), 'open milestone title is escaped');
assert.ok(!xssHtml.includes('<img '), 'closed milestone title is escaped');
assert.ok(xssHtml.includes('&lt;script&gt;alert(&quot;x&quot;)&lt;/script&gt;&amp;&#39;'));
assert.ok(xssHtml.includes('&lt;img src=x onerror=alert(1)&gt;'));
assert.ok(!xssHtml.includes('NaN'), 'missing counts do not render NaN');

// 9. Link mode (Pulse / Status cards) still renders navigable row cleanly.
const linkHtml = milestoneRow(sampleMilestones[0], true);
assert.ok(linkHtml.includes('data-act="go" data-tab="work" data-seg="board"'));
assert.ok(linkHtml.includes('★ v8'));

console.log('Dashboard milestones regression checks passed');
