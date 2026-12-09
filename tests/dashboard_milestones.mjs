// Regression tests for the Work tab milestones card (src/dashboard.html).
// Executes the full embedded <script> in node:vm against a DOM seeded strictly
// from the real HTML markup in src/dashboard.html (returning null for unknown IDs)
// to verify the real production default, persistent mounted toggle button across
// live snapshot updates, cross-tab zero-closed reset in applySnapshot, edge cases,
// and XSS escaping.
import assert from 'node:assert/strict';
import { readFileSync } from 'node:fs';
import vm from 'node:vm';

const page = readFileSync(new URL('../src/dashboard.html', import.meta.url), 'utf8');

// Verify theme-aware styling tokens exist for the toggle chip and closed tag.
assert.match(page, /\.chip\s*\{[^}]*var\(--line\)[^}]*var\(--surf\)[^}]*var\(--tx2\)/s, '.chip uses theme tokens');
assert.match(page, /\.chip\[aria-pressed="true"\]\s*\{[^}]*var\(--accent-bg\)[^}]*var\(--accent-line\)[^}]*var\(--tx\)/s, 'pressed .chip uses theme tokens');
assert.match(page, /\.tag\s*\{[^}]*var\(--mute-bg\)[^}]*var\(--tx2\)/s, '.tag uses theme tokens');

const scriptStart = page.indexOf('<script>');
const scriptEnd = page.lastIndexOf('</script>');
assert.ok(scriptStart >= 0 && scriptEnd > scriptStart, 'embedded <script> block exists');
const markupSource = page.slice(0, scriptStart);
const scriptSource = page.slice(scriptStart + '<script>'.length, scriptEnd);

function makeSnapshot(milestones, items = []) {
  return {
    project: 'test-project',
    hostname: 'test-host',
    integration_branch: 'dev',
    master: 'agy',
    server_time: '2026-12-01T10:00:00Z',
    capabilities: [],
    peers: [{ id: 'agy', vendor: 'google', role: 'master', status: 'idle' }],
    milestones,
    items,
    merges: [],
    reviews: [],
    jobs: [],
    subagents: [],
    mail: [],
    events: [],
    artifacts: [],
    operator_asks: [],
    resources: [],
    hosts: [],
    budget: { cluster: {}, peers: [], recommendations: [] },
    summaries: {},
  };
}

const VOID_TAGS = new Set([
  'area', 'base', 'br', 'col', 'embed', 'hr', 'img', 'input', 'link', 'meta',
  'param', 'source', 'track', 'wbr', 'path', 'circle', 'rect', 'line', 'polyline', 'polygon', 'use',
]);

function createHarness(initialSnapshot) {
  const elements = new Map();
  const docListeners = new Map();
  const storage = new Map();

  function makeClassList(initial = '') {
    const set = new Set(String(initial).split(/\s+/).filter(Boolean));
    return {
      add: (...cs) => cs.forEach(c => set.add(c)),
      remove: (...cs) => cs.forEach(c => set.delete(c)),
      toggle: (c, force) => {
        const on = force == null ? !set.has(c) : !!force;
        if (on) set.add(c); else set.delete(c);
        return on;
      },
      contains: (c) => set.has(c),
    };
  }

  class FakeElement {
    constructor(tagName = 'DIV') {
      this.id = '';
      this.tagName = String(tagName).toUpperCase();
      this.dataset = {};
      this.style = {};
      this.attributes = new Map();
      this.classList = makeClassList();
      this.hidden = false;
      this.clientWidth = 0;
      this.scrollWidth = 0;
      this.scrollTop = 0;
      this.scrollLeft = 0;
      this.textContent = '';
      this._html = '';
      this._children = [];
      this.parentNode = null;
      this.focusCalls = 0;
      this.lastFocusOpts = null;
    }
    appendChild(child) {
      child.parentNode = this;
      this._children.push(child);
      return child;
    }
    get innerHTML() { return this._html; }
    set innerHTML(html) {
      // Simulate real browser DOM replacement: detach all descendants and drop
      // focus from any detached descendant back to document.body.
      if (this.contains(document.activeElement) && document.activeElement !== this) {
        document.activeElement = document.body;
      }
      for (const c of this._children) c.parentNode = null;
      this._children = [];
      this._html = String(html ?? '');
    }
    contains(node) {
      if (!node) return false;
      if (node === this) return true;
      for (const c of this._children) {
        if (c.contains(node)) return true;
      }
      return false;
    }
    querySelector(sel) {
      const m = sel.match(/^\[data-([a-z0-9-]+)="([^"]*)"\]$/);
      for (const c of this._children) {
        if (m) {
          const camel = m[1].replace(/-([a-z])/g, (_, ch) => ch.toUpperCase());
          if (c.dataset[camel] === m[2]) return c;
        }
        const nested = c.querySelector(sel);
        if (nested) return nested;
      }
      return null;
    }
    querySelectorAll() { return []; }
    closest(sel) {
      let cur = this;
      while (cur) {
        if (sel === '[data-act]' && cur.dataset.act) return cur;
        if (sel === 'a' && cur.tagName === 'A') return cur;
        if (sel === 'textarea, input, select' && /^(TEXTAREA|INPUT|SELECT)$/.test(cur.tagName)) return cur;
        cur = cur.parentNode;
      }
      return null;
    }
    focus(opts) {
      this.focusCalls++;
      this.lastFocusOpts = opts ?? null;
      document.activeElement = this;
    }
    blur() {
      if (document.activeElement === this) document.activeElement = document.body;
    }
    getAttribute(k) { return this.attributes.has(k) ? this.attributes.get(k) : null; }
    setAttribute(k, v) { this.attributes.set(k, String(v)); }
    removeAttribute(k) { this.attributes.delete(k); }
    addEventListener() {}
    removeEventListener() {}
    scrollIntoView() {}
  }

  // Parse the real HTML markup from src/dashboard.html to populate elements and
  // parent/child relationships strictly from actual markup.
  const root = new FakeElement('DOCUMENT');
  let body = null;
  let documentElement = null;
  const cleanedMarkup = markupSource
    .replace(/<!--[\s\S]*?-->/g, '')
    .replace(/<style\b[\s\S]*?<\/style>/gi, '');
  const stack = [root];
  const tagRe = /<(\/?)([a-zA-Z][\w-]*)((?:"[^"]*"|'[^']*'|[^>"'/]|\/(?!>))*)(\/?)>/g;
  const attrRe = /([a-zA-Z_:][\w:.-]*)(?:\s*=\s*(?:"([^"]*)"|'([^']*)'|([^\s"'>]+)))?/g;

  for (const m of cleanedMarkup.matchAll(tagRe)) {
    const isClose = m[1] === '/';
    const tagLower = m[2].toLowerCase();
    const rawAttrs = m[3] || '';
    const isSelfClose = m[4] === '/' || VOID_TAGS.has(tagLower);

    if (isClose) {
      for (let i = stack.length - 1; i > 0; i--) {
        if (stack[i].tagName === tagLower.toUpperCase()) {
          stack.length = i;
          break;
        }
      }
      continue;
    }

    const el = new FakeElement(tagLower);
    for (const am of rawAttrs.matchAll(attrRe)) {
      const name = am[1];
      const val = am[2] ?? am[3] ?? am[4] ?? '';
      el.setAttribute(name, val);
      if (name === 'id') {
        el.id = val;
        elements.set(val, el);
      } else if (name === 'class') {
        el.classList = makeClassList(val);
      } else if (name === 'hidden') {
        el.hidden = true;
      } else if (name.startsWith('data-')) {
        const camel = name.slice(5).replace(/-([a-z])/g, (_, ch) => ch.toUpperCase());
        el.dataset[camel] = val;
      }
    }
    stack[stack.length - 1].appendChild(el);
    if (tagLower === 'html' && !documentElement) documentElement = el;
    if (tagLower === 'body' && !body) body = el;
    if (!isSelfClose) stack.push(el);
  }
  assert.ok(documentElement, '<html> parsed from src/dashboard.html');
  assert.ok(body, '<body> parsed from src/dashboard.html');

  const document = {
    body,
    documentElement,
    activeElement: body,
    hidden: false,
    getElementById(id) {
      return elements.get(id) || null;
    },
    querySelector() { return null; },
    querySelectorAll() { return []; },
    createElement(tag) { return new FakeElement(tag); },
    addEventListener(type, fn) {
      if (!docListeners.has(type)) docListeners.set(type, []);
      docListeners.get(type).push(fn);
    },
    removeEventListener() {},
  };

  const location = { hash: '#work/board', search: '', pathname: '/', origin: 'http://localhost:7788' };
  const history = {
    state: null,
    replaceState(_s, _t, url) {
      if (typeof url === 'string' && url.includes('#')) location.hash = url.slice(url.indexOf('#'));
    },
    pushState(_s, _t, url) {
      if (typeof url === 'string' && url.includes('#')) location.hash = url.slice(url.indexOf('#'));
    },
  };
  const localStorage = {
    getItem: (k) => (storage.has(k) ? storage.get(k) : null),
    setItem: (k, v) => { storage.set(k, String(v)); },
    removeItem: (k) => { storage.delete(k); },
  };
  const navigator = { onLine: true };

  const context = {
    document,
    location,
    history,
    localStorage,
    navigator,
    console,
    performance,
    AbortController,
    URL,
    URLSearchParams,
    CSS: { escape: (s) => String(s) },
    EventSource: class { addEventListener() {} close() {} },
    matchMedia: () => ({ matches: false, addEventListener() {} }),
    requestAnimationFrame: () => 0,
    cancelAnimationFrame: () => {},
    setTimeout: () => 0,
    clearTimeout: () => {},
    setInterval: () => 0,
    clearInterval: () => {},
    scrollTo: () => {},
    addEventListener: () => {},
    removeEventListener: () => {},
    fetch: async (url) => {
      if (String(url).startsWith('/api/snapshot')) {
        return { ok: true, status: 200, headers: { get: () => null }, json: async () => initialSnapshot };
      }
      if (String(url).startsWith('/api/auth/status')) {
        return { ok: true, status: 200, headers: { get: () => null }, json: async () => ({ legacy: true }) };
      }
      return { ok: false, status: 404, headers: { get: () => null }, json: async () => ({}) };
    },
  };
  context.window = context;
  context.self = context;
  context.globalThis = context;

  vm.runInNewContext(scriptSource, context, { filename: 'src/dashboard.html' });

  function dispatchClick(target) {
    let prevented = false;
    const ev = { target, preventDefault() { prevented = true; } };
    for (const fn of (docListeners.get('click') || [])) fn(ev);
    return prevented;
  }

  return {
    context,
    document,
    el: (id) => document.getElementById(id),
    saved: () => JSON.stringify([...storage].sort()),   // every key and value the page has saved
    dispatchClick,
    applySnapshot: (snap) => context.applySnapshot(snap),
    setTab: (tab, seg) => context.setTab(tab, seg),
    milestoneRow: (m, link) => context.milestoneRow(m, link),
    milestonesListHtml: (mss, show) => context.milestonesListHtml(mss, show),
    isMilestoneClosed: (m) => context.isMilestoneClosed(m),
  };
}

const sampleMilestones = [
  { id: 8, title: 'v8', status: 'open', is_active: true, open_count: 3, in_progress_count: 2, review_count: 1, blocked_count: 0, done_count: 4 },
  { id: 1, title: 'v1', status: 'closed', is_active: false, open_count: 0, in_progress_count: 0, review_count: 0, blocked_count: 0, done_count: 10 },
  { id: 2, title: 'v2', status: 'closed', is_active: true, open_count: 0, in_progress_count: 0, review_count: 0, blocked_count: 0, done_count: 8 },
  { id: 9, title: 'backlog', status: 'open', is_active: false, open_count: 5, in_progress_count: 0, review_count: 0, blocked_count: 1, done_count: 0 },
];
const sampleItems = [
  { id: 101, kind: 'feature', status: 'in_progress', priority: 'p1', title: 'Active work', milestone_id: 8, milestone_title: 'v8', updated_at: '2026-12-01T10:00:00Z' },
  { id: 102, kind: 'bug', status: 'open', priority: 'p1', title: 'Straggler on closed milestone', milestone_id: 1, milestone_title: 'v1', updated_at: '2026-12-01T10:00:00Z' },
  { id: 103, kind: 'chore', status: 'done', priority: 'p2', title: 'Completed work', milestone_id: 2, milestone_title: 'v2', updated_at: '2026-12-01T10:00:00Z' },
];

// 1. Boot the real dashboard script on #work/board without overriding any state:
//    verifies real HTML IDs exist, unknown IDs return null, and real SHOW_CLOSED_MILESTONES default is false.
const app = createHarness(makeSnapshot(sampleMilestones, sampleItems));
await new Promise(r => setImmediate(r));
await new Promise(r => setImmediate(r));

assert.equal(app.el('nonexistent_dashboard_id'), null, 'getElementById returns null for unknown IDs');
const msBox = app.el('milestonesBox');
const msHead = app.el('milestonesHead');
const msCount = app.el('milestonesCount');
const msClosedBtn = app.el('milestonesClosedBtn');
const msClosedCount = app.el('milestonesClosedCount');
const msList = app.el('milestonesList');
const kanbanBoard = app.el('kanbanBoard');
assert.ok(msBox && msHead && msCount && msClosedBtn && msClosedCount && msList && kanbanBoard, 'all milestone/board elements exist in src/dashboard.html');
assert.equal(msClosedBtn.getAttribute('type'), 'button');
assert.equal(msBox.contains(msClosedBtn), true);

assert.equal(app.isMilestoneClosed({ status: 'closed' }), true);
assert.equal(app.isMilestoneClosed({ status: 'CLOSED' }), true);
assert.equal(app.isMilestoneClosed({ status: 'open' }), false);
assert.equal(app.isMilestoneClosed({}), false, 'missing status defaults to open');

let listHtml = msList.innerHTML;
assert.equal(msHead.hidden, false, 'milestones header visible when milestones exist');
assert.equal(msCount.textContent, '2', 'header count reflects open milestones');
assert.equal(msClosedBtn.hidden, false, 'toggle button visible when closed milestones exist');
assert.equal(msClosedBtn.getAttribute('aria-pressed'), 'false', 'toggle unpressed by real default');
assert.equal(msClosedCount.textContent, '2', 'toggle shows exact closed count');
assert.ok(listHtml.includes('★ v8'), 'active open milestone shown on first render');
assert.ok(listHtml.includes('backlog'), 'non-active open milestone shown on first render');
assert.ok(!listHtml.includes('>v1<'), 'closed milestone v1 hidden by real default');
assert.ok(!listHtml.includes('>v2<'), 'closed milestone v2 hidden by real default');

// The board opens on the current milestone (#167): only its items are listed.
assert.ok(kanbanBoard.innerHTML.includes('id="item-101"'));
assert.ok(!kanbanBoard.innerHTML.includes('id="item-102"'), 'an item of another milestone is not on the current milestone\'s board');
assert.ok(!kanbanBoard.innerHTML.includes('id="item-103"'));

// 2. Real delegated click on focused toggle button expands closed milestones while
//    keeping the EXACT SAME mounted button node attached and focused.
const btnBefore = msBox.querySelector('[data-act="milestones-closed"]');
assert.equal(btnBefore, msClosedBtn);
btnBefore.focus();
assert.equal(app.document.activeElement, btnBefore);

const prevented = app.dispatchClick(btnBefore);
assert.equal(prevented, true, 'delegated click handler handled milestones-closed');

const btnAfterToggle = msBox.querySelector('[data-act="milestones-closed"]');
assert.equal(btnAfterToggle, btnBefore, 'toggle button stays mounted in place on click');
assert.equal(msBox.contains(btnBefore), true, 'toggle button remains inside milestonesBox');
assert.equal(app.document.activeElement, btnBefore, 'focus stays on mounted toggle button');
assert.equal(btnBefore.getAttribute('aria-pressed'), 'true');
assert.equal(msCount.textContent, '4', 'header count reflects all shown milestones');

listHtml = msList.innerHTML;
assert.ok(listHtml.includes('>v1<'), 'closed milestone v1 visible when toggled on');
assert.ok(listHtml.includes('>v2<'), 'closed milestone v2 visible when toggled on');
assert.ok(!listHtml.includes('★ v2'), 'closed milestone never displays active star');
assert.equal((listHtml.match(/<span class="tag ">closed<\/span>/g) || []).length, 2, 'each closed milestone carries a closed tag');
assert.ok(listHtml.indexOf('backlog') < listHtml.indexOf('>v1<'), 'open milestones stay above closed milestones');

// 3. Live snapshot update while toggle button has focus:
//    updating open milestone counts AND closed milestone count keeps the EXACT SAME
//    button node mounted and focused, updating its count and rows in place.
const updatedMilestones = [
  ...sampleMilestones.map(m => (m.id === 8 ? { ...m, done_count: 5, open_count: 2 } : m)),
  { id: 3, title: 'v3', status: 'closed', is_active: false, open_count: 0, in_progress_count: 0, review_count: 0, blocked_count: 0, done_count: 6 },
];
app.applySnapshot(makeSnapshot(updatedMilestones, [...sampleItems, ...[104, 105, 106, 107, 108].map(id => ({ ...sampleItems[0], id, status: 'done' }))]));
const btnAfterLive = msBox.querySelector('[data-act="milestones-closed"]');
assert.equal(btnAfterLive, btnBefore, 'exact same toggle button node stays mounted across live snapshot updates');
assert.equal(msBox.contains(btnBefore), true);
assert.equal(app.document.activeElement, btnBefore, 'focus never drops during live snapshot update');
assert.equal(btnBefore.getAttribute('aria-pressed'), 'true');
assert.equal(msClosedCount.textContent, '3', 'closed count updates in place');
assert.equal(msCount.textContent, '5', 'visible milestone count updates in place');
assert.ok(msList.innerHTML.includes('5 done'), 'updated milestone count rendered in list');
assert.ok(msList.innerHTML.includes('>v3<'), 'newly closed milestone rendered when expanded');

// 4. Delegated click while unfocused collapses closed milestones without stealing focus.
btnBefore.blur();
assert.equal(app.document.activeElement, app.document.body);
app.dispatchClick(btnBefore);
assert.equal(msBox.querySelector('[data-act="milestones-closed"]'), btnBefore);
assert.equal(btnBefore.getAttribute('aria-pressed'), 'false');
assert.equal(app.document.activeElement, app.document.body, 'unfocused click does not steal focus');
assert.ok(!msList.innerHTML.includes('>v1<'));
assert.ok(!msList.innerHTML.includes('>v2<'));
assert.ok(!msList.innerHTML.includes('>v3<'));

// 5. Cross-tab zero-closed reset in applySnapshot:
//    expand closed milestones, switch away from Work tab, receive a 0-closed snapshot
//    on another tab, then receive closed milestones again and return to Work tab -> must be hidden.
app.dispatchClick(btnBefore);
assert.equal(btnBefore.getAttribute('aria-pressed'), 'true');
app.setTab('now');
app.applySnapshot(makeSnapshot(sampleMilestones.filter(m => m.status === 'open'), sampleItems));
app.applySnapshot(makeSnapshot(sampleMilestones, sampleItems));
app.setTab('work', 'board');
assert.equal(btnBefore.getAttribute('aria-pressed'), 'false', 'applySnapshot reset SHOW_CLOSED_MILESTONES even while on another tab');
assert.ok(!msList.innerHTML.includes('>v1<'), 'closed milestones hidden after returning to Work tab');

// 6. Zero closed milestones on Work tab: toggle button hidden, open milestones shown.
app.applySnapshot(makeSnapshot(sampleMilestones.filter(m => m.status === 'open'), sampleItems));
assert.equal(msHead.hidden, false);
assert.equal(msClosedBtn.hidden, true, 'toggle hidden when zero closed milestones');
assert.equal(msCount.textContent, '2');
assert.ok(msList.innerHTML.includes('★ v8'));
assert.ok(msList.innerHTML.includes('backlog'));

// 7. All milestones closed: shows empty open-milestones state + visible toggle, expands on click.
app.applySnapshot(makeSnapshot(sampleMilestones.filter(m => m.status === 'closed'), sampleItems));
assert.equal(msHead.hidden, false);
assert.equal(msClosedBtn.hidden, false);
assert.equal(msClosedBtn.getAttribute('aria-pressed'), 'false');
assert.equal(msCount.textContent, '0');
assert.equal(msClosedCount.textContent, '2');
assert.ok(msList.innerHTML.includes('No open milestones.'), 'clear message when only closed milestones exist');
assert.ok(!msList.innerHTML.includes('No milestones yet.'), 'does not claim zero milestones exist');
assert.ok(!msList.innerHTML.includes('>v1<'));
app.dispatchClick(btnBefore);
assert.equal(msCount.textContent, '2');
assert.ok(msList.innerHTML.includes('>v1<'));
assert.ok(msList.innerHTML.includes('>v2<'));
assert.ok(msList.innerHTML.includes('No open milestones. Showing every item.'), 'with no open milestone the board shows everything, and says so');
assert.ok(kanbanBoard.innerHTML.includes('id="item-101"') && kanbanBoard.innerHTML.includes('id="item-102"') && kanbanBoard.innerHTML.includes('id="item-103"'));

// 8. Zero milestones at all: hides header and toggle, shows original creation hint.
app.applySnapshot(makeSnapshot([], []));
assert.equal(msHead.hidden, true);
assert.equal(msClosedBtn.hidden, true);
assert.ok(msList.innerHTML.includes('No milestones yet.'));

// 9. HTML escaping & malformed count safety.
const xssHtml = app.milestonesListHtml([
  { id: 10, title: '<script>alert("x")</script>&\'', status: 'open', is_active: false },
  { id: 11, title: '<img src=x onerror=alert(1)>', status: 'closed', is_active: false, done_count: null },
], true);
assert.ok(!xssHtml.includes('<script>'), 'open milestone title is escaped');
assert.ok(!xssHtml.includes('<img '), 'closed milestone title is escaped');
assert.ok(xssHtml.includes('&lt;script&gt;alert(&quot;x&quot;)&lt;/script&gt;&amp;&#39;'));
assert.ok(xssHtml.includes('&lt;img src=x onerror=alert(1)&gt;'));
assert.ok(!xssHtml.includes('NaN'), 'missing counts do not render NaN');

// 10. Link mode (Pulse / Status cards) still renders navigable row cleanly.
const linkHtml = app.milestoneRow(sampleMilestones[0], true);
assert.ok(linkHtml.includes('data-act="go" data-tab="work" data-seg="board"'));
assert.ok(linkHtml.includes('★ v8'));

// ---------- #167: the board shows one milestone at a time ----------
{
  const ms = (id, title, o = {}) => ({ id, title, status: 'open', is_active: false, ...o });
  const it = (id, milestone_id, o = {}) => ({ id, kind: 'feature', status: 'open', priority: 'p1', title: 'Item ' + id, milestone_id, updated_at: '2026-12-01T10:00:00Z', ...o });
  const V8 = ms(8, 'v8', { is_active: true }), BL = ms(9, 'backlog'), V7 = ms(7, 'v7', { status: 'closed' });
  const items = [it(1, 8), it(2, 8, { status: 'in_progress', kind: 'bug' }), it(3, 8, { status: 'done' }), it(4, 8, { status: 'cancelled' }), it(5, 9), it(6, 7, { status: 'done' })];
  const a = createHarness(makeSnapshot([V8, BL, V7], items));
  await new Promise(r => setImmediate(r)); await new Promise(r => setImmediate(r));
  const list = a.el('milestonesList'), board = a.el('kanbanBoard'), filters = a.el('itemFilters');
  const has = (id) => board.innerHTML.includes(`id="item-${id}"`);
  const on = (key) => new RegExp(`aria-pressed="true" data-act="ms-view" data-ms="${key}"`).test(list.innerHTML);
  const tap = (key) => { const b = a.document.createElement('button'); b.dataset.act = 'ms-view'; b.dataset.ms = key; return a.dispatchClick(b); };
  const chosen = () => vm.runInContext('MS_VIEW', a.context);
  const shown = () => [1, 2, 3, 4, 5, 6, 10].filter(has).join(',');

  // Opens on the current milestone, with one button per open milestone and no "No milestone" or closed one.
  assert.equal(chosen(), null);
  assert.ok(on('8') && !on('9'), 'the current milestone is the pressed choice');
  assert.equal(shown(), '1,2,3,4');
  assert.ok(list.innerHTML.includes('aria-label="v8, current milestone, 2 open items"'), 'the label says which is current, and counts only unfinished items');
  assert.ok(list.innerHTML.includes('aria-label="backlog, 1 open item"'));
  assert.ok(!list.innerHTML.includes('data-ms="none"') && !list.innerHTML.includes('data-ms="7"'));
  assert.ok(/Showing<\/span><b[^>]*>★ v8<\/b>/.test(list.innerHTML), 'the view is named under the choices');
  assert.ok(list.innerHTML.includes('1 done · 0 in review · 1 in progress · 1 open'), 'the progress line is counted from the same items');
  // The kind chips count the milestone's items only.
  assert.ok(/data-kind="all">All<span class="ct">4</.test(filters.innerHTML) && /data-kind="bug">bug<span class="ct">1</.test(filters.innerHTML));

  // A tap shows only that milestone. It stays through live updates, a tab change, and a move of the star.
  const savedAtStart = a.saved();
  assert.equal(tap('9'), true);
  assert.equal(a.saved(), savedAtStart, 'choosing a view saves nothing, under any key');
  assert.ok(on('9') && !on('8'));
  assert.equal(shown(), '5');
  a.applySnapshot(makeSnapshot([V8, BL, V7], [...items, it(10, 9)]));
  assert.equal(shown(), '5,10');
  a.setTab('now'); a.setTab('work', 'board');
  assert.equal(shown(), '5,10');
  // A live update that moves an item between milestones changes the lists and counts, never the view.
  a.applySnapshot(makeSnapshot([V8, BL, V7], items.map(i => (i.id === 1 ? { ...i, milestone_id: 9 } : i))));
  assert.ok(on('9'));
  assert.equal(shown(), '1,5');
  assert.ok(list.innerHTML.includes('aria-label="v8, current milestone, 1 open item"') && list.innerHTML.includes('aria-label="backlog, 2 open items"'));
  // An empty milestone is still a choice.
  a.applySnapshot(makeSnapshot([V8, BL, V7], items.filter(i => i.milestone_id !== 9)));
  assert.ok(on('9') && list.innerHTML.includes('aria-label="backlog, 0 open items"') && list.innerHTML.includes('Showing backlog. It has no items.'));
  assert.equal(shown(), '');
  const V9 = ms(10, 'v9', { is_active: true });
  a.applySnapshot(makeSnapshot([V9, { ...V8, is_active: false }, BL, V7], items));
  assert.ok(on('9'), 'a chosen view stays when another milestone becomes current');
  assert.ok(list.innerHTML.includes('★ v9') && !list.innerHTML.includes('★ v8'), 'and the star label moves');

  // A kind chosen in one milestone stays (at 0) in a milestone that has none of it.
  tap('8'); a.dispatchClick(Object.assign(a.document.createElement('button'), { dataset: { act: 'item-kind', kind: 'bug' } }));
  assert.equal(shown(), '2');
  tap('9');
  assert.equal(shown(), '');
  assert.ok(/aria-pressed="true" data-act="item-kind" data-kind="bug">bug<span class="ct">0</.test(filters.innerHTML), 'the chosen kind stays chosen, at 0');
  assert.equal(JSON.parse(a.context.localStorage.getItem('ps_ui')).itemKind, 'bug');
  // An empty group is one short line with its name and 0: no "None", nothing to open.
  assert.ok(board.innerHTML.includes('<section class="card grp none"><div class="grp-h">') && />In progress<\/span><span class="ct">0</.test(board.innerHTML) && !board.innerHTML.includes('None'));
  assert.equal((board.innerHTML.match(/<section class="card grp /g) || []).length, 5, 'every group is still there, in order');
  tap('8');
  assert.equal(shown(), '2', 'and it filters again in a milestone that has that kind');
  tap('9');
  a.dispatchClick(Object.assign(a.document.createElement('button'), { dataset: { act: 'item-kind', kind: 'all' } }));

  // A link to a milestone (the rows on Now and Status) opens the board on that milestone, also after another view
  // was chosen. Any other link to Work keeps the chosen view.
  const press = (html) => { const b = a.document.createElement('div'); for (const m of html.slice(0, html.indexOf('>')).matchAll(/data-([a-z-]+)="([^"]*)"/g)) b.dataset[m[1].replace(/-([a-z])/g, (_, c) => c.toUpperCase())] = m[2]; return a.dispatchClick(b); };
  a.applySnapshot(makeSnapshot([V8, BL, V7], items));
  tap('9'); a.setTab('now');
  assert.equal(press(a.milestoneRow(V8, true)), true);
  assert.equal(a.context.location.hash, '#work/board');
  assert.ok(on('8') && !on('9'), 'a tapped milestone link shows that milestone, not the view chosen before');
  assert.equal(shown(), '1,2,3,4');
  tap('9'); a.setTab('now');
  press('<button data-act="go" data-tab="work" data-seg="board">');
  assert.ok(on('9'), 'another link to the board keeps the chosen view');
  press('<button data-act="seg" data-tab="work" data-seg="merges">'); press('<button data-act="seg" data-tab="work" data-seg="board">');
  assert.equal(shown(), '5');
  press(a.milestoneRow({ ...V8, id: 99 }, true));   // a link to a milestone that is gone: the board opens on the current one
  assert.ok(on('8'));
  for (const v of JSON.parse(a.saved())) assert.ok(!/"(9|99|none)"|MS_VIEW/.test(v[1]) || v[0] !== 'ps_ui', 'the saved UI choices do not hold the view');

  // With no choice made, the view follows the current milestone.
  vm.runInContext('MS_VIEW = null', a.context);
  a.applySnapshot(makeSnapshot([V8, BL, V7], items));
  assert.ok(on('8'));
  a.applySnapshot(makeSnapshot([{ ...V8, is_active: false }, { ...BL, is_active: true }, V7], items));
  assert.ok(on('9') && list.innerHTML.includes('★ backlog'));
  assert.equal(shown(), '5');
  // No current milestone: the first open one.
  a.applySnapshot(makeSnapshot([{ ...V8, is_active: false }, BL, V7], items));
  assert.ok(on('8') && !list.innerHTML.includes('★'));

  // Items with no milestone get their own choice, only while there are any.
  a.applySnapshot(makeSnapshot([V8, BL, V7], [...items, it(10, null)]));
  assert.ok(list.innerHTML.includes('aria-label="No milestone, 1 open item"'));
  tap('none');
  assert.equal(shown(), '10');
  assert.ok(/Showing<\/span><b[^>]*>No milestone<\/b>/.test(list.innerHTML));

  // The last item with no milestone gets one while that view is on: the view stays, says it is empty, keeps its button.
  a.applySnapshot(makeSnapshot([V8, BL, V7], [...items, it(10, 8)]));
  assert.ok(on('none') && list.innerHTML.includes('aria-label="No milestone, 0 open items"'));
  assert.ok(list.innerHTML.includes('Showing No milestone. It has no items.'));
  assert.equal(shown(), '');
  // The milestone being viewed is deleted: the board goes to the current one, else the first open one, else everything.
  // The pressed button and the list agree each time.
  tap('9');
  a.applySnapshot(makeSnapshot([V8, V7], items.filter(i => i.milestone_id !== 9)));
  assert.ok(on('8') && !list.innerHTML.includes('data-ms="9"'));
  assert.equal(shown(), '1,2,3,4');
  tap('6'); a.applySnapshot(makeSnapshot([{ ...V8, is_active: false }, BL, V7], items));   // 6 never existed: the same as deleted, and no current one
  assert.ok(on('8') && !list.innerHTML.includes('★'));
  assert.equal(shown(), '1,2,3,4');
  a.applySnapshot(makeSnapshot([V7], items));
  assert.ok(!/aria-pressed="true" data-act="ms-view"/.test(list.innerHTML) && list.innerHTML.includes('No open milestones. Showing every item.'));
  assert.equal(shown(), '1,2,3,4,5,6');
  a.applySnapshot(makeSnapshot([V8, BL, V7], [...items, it(10, null)]));
  tap('none');

  // A link to an item in another view switches to that view and says so; one in this view changes nothing.
  a.context.showItem(5);
  assert.equal(chosen(), '9');
  assert.equal(a.el('toastText').textContent, 'Item #5 is in backlog. The board now shows backlog.');
  assert.ok(has(5) && on('9'));
  a.el('toastText').textContent = '';
  a.context.showItem(10);
  assert.equal(chosen(), 'none');
  assert.equal(a.el('toastText').textContent, 'Item #10 has no milestone. The board now shows items with no milestone.');
  a.el('toastText').textContent = '';
  a.context.showItem(10);
  assert.equal(a.el('toastText').textContent, '');
  // ...also into a closed milestone, which is then listed with its label although "Show closed" is off.
  a.context.showItem(6);
  assert.equal(shown(), '6');
  assert.ok(on('7') && /data-ms="7"[^>]*aria-label="v7, closed, 0 open items"/.test(list.innerHTML));
  assert.equal(a.el('milestonesClosedBtn').getAttribute('aria-pressed'), 'false');

  // The milestone being viewed closes: it stays, labelled closed.
  tap('9');
  a.applySnapshot(makeSnapshot([V8, { ...BL, status: 'closed' }, V7], items));
  assert.ok(on('9') && /data-ms="9"[^>]*aria-label="backlog, closed, 1 open item"/.test(list.innerHTML));
  assert.equal(shown(), '5');
  assert.ok(!list.innerHTML.includes('data-ms="7"'), 'other closed milestones stay behind Show closed');

  // An empty milestone says so. A group longer than 40 has "Show more": the next 40 each time, kept through live
  // updates, never saved, and only the shown rows are built.
  const many = Array.from({ length: 95 }, (_, i) => it(100 + i, 8));
  a.applySnapshot(makeSnapshot([V8, BL], many));
  assert.ok(list.innerHTML.includes('Showing backlog. It has no items.'));
  tap('8');
  const rows = () => (board.innerHTML.match(/id="item-\d+"/g) || []).length;
  const more = () => { const b = a.document.createElement('button'); b.dataset.act = 'more-board'; b.dataset.k = '8:status:open'; a.dispatchClick(b); };
  assert.equal(rows(), 40);
  assert.ok(board.innerHTML.includes('data-act="more-board" data-k="8:status:open">Show 40 more (55 left)</button>'));
  more();
  assert.equal(rows(), 80);
  assert.ok(board.innerHTML.includes('>Show 15 more</button>'));
  a.applySnapshot(makeSnapshot([V8, BL], many.map(i => (i.id === 100 ? { ...i, title: 'Renamed' } : i))));
  assert.equal(rows(), 80, 'a live update keeps what is shown');
  const savedBeforeMore = a.saved();
  more();
  assert.equal(rows(), 95);
  assert.ok(!board.innerHTML.includes('more-board'), 'no button once every row is shown');
  tap('9'); tap('8');
  assert.equal(a.saved(), savedBeforeMore, 'Show more and choosing a view save nothing, under any key');
  // What the page does save for the board (the tab, open groups, kind and order) holds neither the view nor the rows shown.
  for (const [k, v] of JSON.parse(a.saved())) assert.ok(!/MS_VIEW|BOARD_SHOWN|8:status:open|"(80|95|120)"|:(80|95|120)\b/.test(k + ' ' + v), 'nothing saved under ' + k);
}

// In-review and blocked rows have distinct counts, collapse keys and deep links.
{
  const milestone = { id: 8, title: 'v8', status: 'open', is_active: true };
  const item = (id, status) => ({ id, status, milestone_id: 8, title: `Item ${id}`, kind: 'task', priority: 'p1', updated_at: '2026-12-01T10:00:00Z' });
  const a = createHarness(makeSnapshot([milestone], [item(21, 'review'), item(22, 'blocked'), item(23, 'blocked')]));
  await new Promise(r => setImmediate(r)); await new Promise(r => setImmediate(r));
  const board = a.el('kanbanBoard');
  const section = (key) => board.innerHTML.match(new RegExp(`data-xk="grp:status:${key}"[\\s\\S]*?</section>`))[0];
  assert.match(section('review'), />In review<\/span><span class="ct">1</);
  assert.match(section('blocked'), />Blocked<\/span><span class="ct">2</);
  assert.ok(section('review').includes('id="item-21"') && !section('review').includes('id="item-22"'));
  assert.ok(section('blocked').includes('id="item-22"') && section('blocked').includes('id="item-23"') && !section('blocked').includes('id="item-21"'));
  vm.runInContext("X.delete('grp:status:review'); X.delete('grp:status:blocked')", a.context);
  a.context.showItem(22);
  assert.equal(vm.runInContext("X.has('grp:status:blocked')", a.context), true);
  assert.equal(vm.runInContext("X.has('grp:status:review')", a.context), false);
  a.context.showItem(21);
  assert.equal(vm.runInContext("X.has('grp:status:review')", a.context), true);
}

console.log('Dashboard milestones regression checks passed');
