// Regression tests for the Work tab milestones card (src/dashboard.html).
// Executes the full embedded <script> in node:vm with a minimal DOM harness
// (no new Function, no source-slice boundaries) to verify the real production
// default, delegated click toggle, keyboard focus preservation across toggles
// and live snapshot updates, edge cases, and XSS escaping.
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

function createHarness(initialSnapshot) {
  let nextBtnId = 1;
  const elements = new Map();
  const docListeners = new Map();
  const storage = new Map();

  function makeClassList() {
    const set = new Set();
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
    constructor(id = '', tagName = 'DIV') {
      this.id = id;
      this.tagName = tagName;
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
      this.focusCalls = 0;
      this.lastFocusOpts = null;
    }
    get innerHTML() { return this._html; }
    set innerHTML(html) {
      // Simulate real browser DOM replacement: detach old children and drop
      // focus from any detached child back to document.body.
      if (this._children.includes(document.activeElement)) {
        document.activeElement = document.body;
      }
      this._children = [];
      this._html = String(html ?? '');

      // Instantiate a fresh button node whenever the milestones toggle appears.
      const toggleMatch = this._html.match(/<button\b([^>]*)data-act="milestones-closed"([^>]*)>/);
      if (toggleMatch) {
        const attrs = toggleMatch[1] + ' ' + toggleMatch[2];
        const btn = new FakeElement('', 'BUTTON');
        btn.instanceId = nextBtnId++;
        btn.dataset.act = 'milestones-closed';
        const pressed = attrs.match(/aria-pressed="([^"]*)"/);
        if (pressed) btn.setAttribute('aria-pressed', pressed[1]);
        const type = attrs.match(/type="([^"]*)"/);
        if (type) btn.setAttribute('type', type[1]);
        this._children.push(btn);
      }
    }
    contains(node) {
      return !!node && (node === this || this._children.includes(node));
    }
    querySelector(sel) {
      if (sel === '[data-act="milestones-closed"]') {
        return this._children.find(c => c.dataset.act === 'milestones-closed') || null;
      }
      return null;
    }
    querySelectorAll() { return []; }
    closest(sel) {
      if (sel === '[data-act]' && this.dataset.act) return this;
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

  const body = new FakeElement('body', 'BODY');
  const documentElement = new FakeElement('html', 'HTML');
  const document = {
    body,
    documentElement,
    activeElement: body,
    hidden: false,
    getElementById(id) {
      if (!elements.has(id)) elements.set(id, new FakeElement(id));
      return elements.get(id);
    },
    querySelector() { return null; },
    querySelectorAll() { return []; },
    createElement(tag) { return new FakeElement('', String(tag).toUpperCase()); },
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
    milestoneRow: (m, link) => context.milestoneRow(m, link),
    milestonesBoxHtml: (mss, show) => context.milestonesBoxHtml(mss, show),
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
//    verifies the real production SHOW_CLOSED_MILESTONES default is false.
const app = createHarness(makeSnapshot(sampleMilestones, sampleItems));
await new Promise(r => setImmediate(r));
await new Promise(r => setImmediate(r));

assert.equal(app.isMilestoneClosed({ status: 'closed' }), true);
assert.equal(app.isMilestoneClosed({ status: 'CLOSED' }), true);
assert.equal(app.isMilestoneClosed({ status: 'open' }), false);
assert.equal(app.isMilestoneClosed({}), false, 'missing status defaults to open');

const msBox = app.el('milestonesBox');
let html = msBox.innerHTML;
assert.ok(html.includes('★ v8'), 'active open milestone shown on first render');
assert.ok(html.includes('backlog'), 'non-active open milestone shown on first render');
assert.ok(!html.includes('>v1<'), 'closed milestone v1 hidden by real default');
assert.ok(!html.includes('>v2<'), 'closed milestone v2 hidden by real default');
assert.ok(html.includes('Milestones <span class="t3" style="font-weight:700">2</span>'), 'header count reflects open milestones');
assert.ok(
  html.includes('<button type="button" class="chip" aria-pressed="false" data-act="milestones-closed">Show closed<span class="ct">2</span></button>'),
  'accessible toggle button with exact closed count',
);

// Board items belonging to closed milestones are NOT unexpectedly hidden.
const boardHtml = app.el('kanbanBoard').innerHTML;
assert.ok(boardHtml.includes('id="item-101"'));
assert.ok(boardHtml.includes('id="item-102"'), 'open item on closed milestone stays visible on board');
assert.ok(boardHtml.includes('id="item-103"'), 'done item on closed milestone stays visible on board');

// 2. Real delegated click on focused toggle button expands closed milestones and
//    moves keyboard focus onto the newly rendered button instance (not the detached old one).
const btn1 = msBox.querySelector('[data-act="milestones-closed"]');
assert.ok(btn1, 'toggle button rendered');
btn1.focus();
assert.equal(app.document.activeElement, btn1);

const prevented = app.dispatchClick(btn1);
assert.equal(prevented, true, 'delegated click handler handled milestones-closed');

const btn2 = msBox.querySelector('[data-act="milestones-closed"]');
assert.ok(btn2, 'new toggle button rendered after toggle');
assert.notEqual(btn2, btn1, 'put() replaced innerHTML with a distinct button instance');
assert.equal(msBox.contains(btn1), false, 'old button instance was detached');
assert.equal(msBox.contains(btn2), true, 'new button instance is attached');
assert.equal(app.document.activeElement, btn2, 'focus moved to the NEW button instance');
assert.equal(btn2.focusCalls, 1);
assert.deepEqual({ ...btn2.lastFocusOpts }, { preventScroll: true });
assert.equal(btn2.getAttribute('aria-pressed'), 'true');

html = msBox.innerHTML;
assert.ok(html.includes('Milestones <span class="t3" style="font-weight:700">4</span>'), 'header count reflects all shown milestones');
assert.ok(html.includes('>v1<'), 'closed milestone v1 visible when toggled on');
assert.ok(html.includes('>v2<'), 'closed milestone v2 visible when toggled on');
assert.ok(!html.includes('★ v2'), 'closed milestone never displays active star');
assert.equal((html.match(/<span class="tag ">closed<\/span>/g) || []).length, 2, 'each closed milestone carries a closed tag');
assert.ok(html.indexOf('backlog') < html.indexOf('>v1<'), 'open milestones stay above closed milestones');

// 3. Live snapshot update while toggle button has keyboard focus:
//    updating milestone counts replaces innerHTML and preserves focus on the NEW button instance.
const updatedMilestones = sampleMilestones.map(m => (m.id === 8 ? { ...m, done_count: 5, open_count: 2 } : m));
app.applySnapshot(makeSnapshot(updatedMilestones, sampleItems));
const btn3 = msBox.querySelector('[data-act="milestones-closed"]');
assert.ok(btn3, 'toggle button still present after live snapshot update');
assert.notEqual(btn3, btn2, 'live snapshot re-render created a fresh button instance');
assert.equal(msBox.contains(btn2), false, 'previous button instance was detached');
assert.equal(app.document.activeElement, btn3, 'live snapshot re-render preserved keyboard focus on the NEW button instance');
assert.equal(btn3.focusCalls, 1);
assert.deepEqual({ ...btn3.lastFocusOpts }, { preventScroll: true });
assert.ok(msBox.innerHTML.includes('5 done'), 'updated milestone count rendered');

// 4. Unchanged live snapshot hits HTML_CACHE: no button replacement, no redundant focus call.
app.applySnapshot(makeSnapshot(updatedMilestones, sampleItems));
assert.equal(msBox.querySelector('[data-act="milestones-closed"]'), btn3, 'cached render keeps existing button instance');
assert.equal(btn3.focusCalls, 1, 'no redundant focus call when HTML is unchanged');

// 5. Delegated click while unfocused collapses closed milestones without stealing focus.
btn3.blur();
assert.equal(app.document.activeElement, app.document.body);
app.dispatchClick(btn3);
const btn4 = msBox.querySelector('[data-act="milestones-closed"]');
assert.ok(btn4 && btn4 !== btn3);
assert.equal(btn4.getAttribute('aria-pressed'), 'false');
assert.equal(app.document.activeElement, app.document.body, 'unfocused click does not steal focus');
assert.equal(btn4.focusCalls, 0);
assert.ok(!msBox.innerHTML.includes('>v1<'));
assert.ok(!msBox.innerHTML.includes('>v2<'));

// 6. Zero closed milestones: toggle disappears cleanly and expanded state resets so
//    any milestone closed later starts hidden by default.
app.dispatchClick(btn4); // expand again
assert.equal(msBox.querySelector('[data-act="milestones-closed"]').getAttribute('aria-pressed'), 'true');
app.applySnapshot(makeSnapshot(sampleMilestones.filter(m => m.status === 'open'), sampleItems));
assert.equal(msBox.querySelector('[data-act="milestones-closed"]'), null, 'no toggle when zero closed milestones');
assert.ok(msBox.innerHTML.includes('★ v8'));
assert.ok(msBox.innerHTML.includes('backlog'));
// Re-introducing a closed milestone must start hidden (not stuck open from earlier).
app.applySnapshot(makeSnapshot(sampleMilestones, sampleItems));
assert.equal(msBox.querySelector('[data-act="milestones-closed"]').getAttribute('aria-pressed'), 'false', 'newly closed milestone starts hidden after reset');
assert.ok(!msBox.innerHTML.includes('>v1<'));

// 7. All milestones closed: shows empty open-milestones state + toggle, expands on click.
app.applySnapshot(makeSnapshot(sampleMilestones.filter(m => m.status === 'closed'), sampleItems));
html = msBox.innerHTML;
assert.ok(html.includes('No open milestones.'), 'clear message when only closed milestones exist');
assert.ok(!html.includes('No milestones yet.'), 'does not claim zero milestones exist');
assert.ok(html.includes('Milestones <span class="t3" style="font-weight:700">0</span>'));
assert.ok(!html.includes('>v1<'));
app.dispatchClick(msBox.querySelector('[data-act="milestones-closed"]'));
html = msBox.innerHTML;
assert.ok(html.includes('>v1<'));
assert.ok(html.includes('>v2<'));
assert.ok(!html.includes('No open milestones.'));

// 8. Zero milestones at all: shows original creation hint with no toggle.
app.applySnapshot(makeSnapshot([], []));
html = msBox.innerHTML;
assert.ok(html.includes('No milestones yet.'));
assert.equal(msBox.querySelector('[data-act="milestones-closed"]'), null);

// 9. HTML escaping & malformed count safety.
const xssHtml = app.milestonesBoxHtml([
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
