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

// Board items belonging to closed milestones are NOT unexpectedly hidden.
assert.ok(kanbanBoard.innerHTML.includes('id="item-101"'));
assert.ok(kanbanBoard.innerHTML.includes('id="item-102"'), 'open item on closed milestone stays visible on board');
assert.ok(kanbanBoard.innerHTML.includes('id="item-103"'), 'done item on closed milestone stays visible on board');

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
app.applySnapshot(makeSnapshot(updatedMilestones, sampleItems));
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
assert.ok(!msList.innerHTML.includes('No open milestones.'));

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

console.log('Dashboard milestones regression checks passed');
