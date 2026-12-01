// Regression tests for Item #158 (including all Review #514 R1 findings).
// Uses node:vm (zero `new Function`) to execute the real functions from src/dashboard.html.
import assert from 'node:assert/strict';
import { readFileSync } from 'node:fs';
import vm from 'node:vm';

const page = readFileSync(new URL('../src/dashboard.html', import.meta.url), 'utf8');

function cut(a, b) {
  const start = page.indexOf(a);
  const end = page.indexOf(b, start);
  assert.ok(start >= 0 && end > start, `anchor not found: ${a} .. ${b}`);
  return page.slice(start, end);
}

// 1. Verify putKeep skips DOM query & scrollLeft layout reads on HTML_CACHE hit.
{
  let queryCalls = 0;
  let scrollLeftReads = 0;
  let innerWrites = 0;
  const fakeTable = {
    classList: { contains: () => false, add: () => {} },
    closest: () => null,
    get scrollLeft() { scrollLeftReads++; return 0; },
    set scrollLeft(_) {},
    querySelector: () => null,
  };
  const fakeEl = {
    contains: () => false,
    querySelectorAll: () => { queryCalls++; return [fakeTable]; },
    set innerHTML(v) { innerWrites++; this._html = v; },
    get innerHTML() { return this._html || ''; },
  };
  const ctx = {
    document: { activeElement: null, body: {}, addEventListener: () => {} },
    $: (id) => (id === 'chatInner' ? fakeEl : null),
    markTableOverflow: () => {},
    CSS: { escape: (s) => s },
    Map, Set, Object,
  };
  const code = cut('const HTML_CACHE = {};', 'function flushPendingHtml()');
  vm.runInNewContext(code + '\nglobalThis._putKeep = putKeep; globalThis._HTML_CACHE = HTML_CACHE;', ctx);

  assert.equal(ctx._putKeep('chatInner', '<div class="md-tablebox">hi</div>'), true);
  assert.equal(innerWrites, 1);
  const queriesAfterFirst = queryCalls;
  const scrollReadsAfterFirst = scrollLeftReads;

  assert.equal(ctx._putKeep('chatInner', '<div class="md-tablebox">hi</div>'), false);
  assert.equal(ctx._putKeep('chatInner', '<div class="md-tablebox">hi</div>'), false);
  assert.equal(queryCalls, queriesAfterFirst, 'putKeep must not call querySelectorAll on HTML_CACHE hit');
  assert.equal(scrollLeftReads, scrollReadsAfterFirst, 'putKeep must not read scrollLeft on HTML_CACHE hit');
  assert.equal(innerWrites, 1, 'putKeep must not rewrite innerHTML on HTML_CACHE hit');
}

// 2. Verify lazy Recent decisions & historical decisionRow expansion via real keyboard handler
// preserves keyboard focus on the replacement header (Review #514 R1 #5 & #7).
{
  let mdBodyCalls = 0;
  const X = new Set();

  // Minimal live DOM tree for decisionsBox supporting data-xk, data-act="xp", focus, and keydown.
  class MiniEl {
    constructor(attrs = {}, parent = null) {
      this.dataset = {};
      this.attrs = {};
      this.classes = new Set();
      this.children = [];
      this.parent = parent;
      this.rawHtml = '';
      for (const [k, v] of Object.entries(attrs)) {
        this.attrs[k] = v;
        if (k.startsWith('data-')) {
          const camel = k.slice(5).replace(/-([a-z])/g, (_, c) => c.toUpperCase());
          this.dataset[camel] = v;
        }
        if (k === 'class') v.split(/\s+/).filter(Boolean).forEach(c => this.classes.add(c));
      }
      this.classList = {
        contains: (c) => this.classes.has(c),
        toggle: (c, force) => {
          const on = force === undefined ? !this.classes.has(c) : !!force;
          if (on) this.classes.add(c); else this.classes.delete(c);
          return on;
        },
      };
    }
    setAttribute(k, v) { this.attrs[k] = String(v); }
    getAttribute(k) { return this.attrs[k] ?? null; }
    contains(other) {
      let cur = other;
      while (cur) { if (cur === this) return true; cur = cur.parent; }
      return false;
    }
    closest(sel) {
      let cur = this;
      while (cur) {
        if (sel === '[data-xk]' && cur.dataset.xk != null) return cur;
        cur = cur.parent;
      }
      return null;
    }
    matches(sel) {
      return sel === '[role="button"][data-act]' && this.attrs.role === 'button' && this.dataset.act != null;
    }
    focus() { fakeDoc.activeElement = this; }
    click() {
      if (this.dataset.act === 'xp') ctx._xp(this.dataset, this);
    }
    querySelector(sel) {
      if (sel === ':scope > [data-act="xp"]') {
        return this.children.find(c => c.dataset.act === 'xp') || null;
      }
      if (sel === '[data-act="xp"]') {
        for (const c of this.children) {
          if (c.dataset.act === 'xp') return c;
          const hit = c.querySelector(sel);
          if (hit) return hit;
        }
        return null;
      }
      const m = /^\[data-xk="([^"]+)"\]$/.exec(sel);
      if (m) {
        if (this.dataset.xk === m[1]) return this;
        for (const c of this.children) {
          const hit = c.querySelector(sel);
          if (hit) return hit;
        }
      }
      return null;
    }
  }

  function parseExpanders(html, root) {
    root.children = [];
    root.rawHtml = html;
    // Parse outer decisions grp and nested ask:<id> xp boxes with their headers and bodies.
    const grpM = /<div class="([^"]*grp[^"]*)" data-xk="([^"]+)">\s*<div class="grp-h" role="button" tabindex="0" aria-expanded="([^"]+)" data-act="xp">/.exec(html);
    if (!grpM) return;
    const grpEl = new MiniEl({ class: grpM[1], 'data-xk': grpM[2] }, root);
    const grpHdr = new MiniEl({ class: 'grp-h', role: 'button', 'aria-expanded': grpM[3], 'data-act': 'xp' }, grpEl);
    grpEl.children.push(grpHdr);
    root.children.push(grpEl);

    const xpRe = /<div class="([^"]*xp[^"]*)" data-xk="([^"]+)"[^>]*><div class="xp-h" role="button" tabindex="0" aria-expanded="([^"]+)" data-act="xp">[\s\S]*?<\/div>(?:<div class="xp-m">[\s\S]*?<\/div>)?<div class="xp-b">([\s\S]*?)<\/div><\/div>/g;
    let xm;
    while ((xm = xpRe.exec(html))) {
      const box = new MiniEl({ class: xm[1], 'data-xk': xm[2] }, grpEl);
      const hdr = new MiniEl({ class: 'xp-h', role: 'button', 'aria-expanded': xm[3], 'data-act': 'xp' }, box);
      box.bodyHtml = xm[4];
      box.children.push(hdr);
      grpEl.children.push(box);
    }
  }

  const decisionsBox = new MiniEl({ id: 'decisionsBox' });
  const fakeDoc = {
    activeElement: null,
    querySelector: (sel) => decisionsBox.querySelector(sel),
  };
  const HTML_CACHE = {};
  const ask = {
    id: 42,
    status: 'answered',
    from_peer: 'agy',
    subject: 'Approve rollout',
    body: '## Big markdown\n\n| a | b |\n| - | - |\n| 1 | 2 |',
    recommendation: '**Option A**',
    answer: 'Approved',
    answered_by: 'operator',
    answered_at: '2026-12-01T10:00:00Z',
    updated_at: '2026-12-01T10:00:00Z',
  };

  const ctx = {
    X,
    SNAP: { operator_asks: [ask] },
    ALERTS: [],
    DISMISSED_ALERTS: [],
    HTML_CACHE,
    C1: { compact: true },
    CHEV: '<chev/>',
    document: fakeDoc,
    CSS: { escape: (s) => s },
    $: (id) => {
      if (id === 'decisionsBox') return decisionsBox;
      return { hidden: false, className: '', textContent: '', dataset: {} };
    },
    put: (id, html) => {
      if (HTML_CACHE[id] === html) return false;
      HTML_CACHE[id] = html;
      if (id === 'decisionsBox') parseExpanders(html, decisionsBox);
      return true;
    },
    putKeep: () => false,
    sorted: (_k, arr) => arr,
    sortChip: () => '<sort/>',
    isUnlocked: () => true,
    renderGhInbound: () => {},
    cap: () => false,
    clientDigest: () => null,
    digestTick: () => {},
    askCard: () => '',
    typingIn: () => false,
    budgetNotices: () => [],
    getSummary: () => null,
    stPill: () => '<pill/>',
    pn: (p) => `<b>${p}</b>`,
    ago: () => '1m',
    agoWords: () => '1 minute ago',
    fmtRefs: (s) => s,
    askAnswer: (a) => a.answer,
    mdBody: (s) => { mdBodyCalls++; return `<md>${s}</md>`; },
    mdLine: (s) => s,
    mdPreview: (s) => s,
    esc: (s) => String(s ?? ''),
    chip: (t, id) => `<chip ${t}:${id}/>`,
    persistOpen: () => {},
    markTableOverflow: () => {},
    loadOpenFull: () => {},
    Set, Object, Array, String,
  };

  const code = [
    cut('function xp(key, head, body', 'function grp(key'),
    cut('function decisionRow(a)', 'function clientDigest()'),
    cut('function renderNeeds()', '// ---------- NOW: constellation'),
    'const ACT = { ' + cut('xp(d, el) {', "'toggle-key'(d)") + ' };',
  ].join('\n');
  vm.runInNewContext(code + '\nglobalThis._renderNeeds = renderNeeds; globalThis._xp = ACT.xp;', ctx);

  // Initial render: decisions collapsed -> no closed rows parsed, 0 mdBody calls.
  ctx._renderNeeds();
  assert.equal(mdBodyCalls, 0, 'collapsed decisions group must not call mdBody');
  const decBoxBefore = fakeDoc.querySelector('[data-xk="decisions"]');
  const decHdrBefore = decBoxBefore.querySelector(':scope > [data-act="xp"]');
  assert.equal(fakeDoc.querySelector('[data-xk="ask:42"]'), null, 'closed rows absent while collapsed');

  // Focus decisions header and activate via keyboard (Enter triggers click -> ACT.xp).
  decHdrBefore.focus();
  assert.equal(fakeDoc.activeElement, decHdrBefore);
  assert.equal(decHdrBefore.matches('[role="button"][data-act]'), true);
  decHdrBefore.click();

  // After expanding decisions: ask:42 row appears (still collapsed -> 0 mdBody calls),
  // AND focus moved cleanly to the replacement decisions header!
  const decBoxAfter = fakeDoc.querySelector('[data-xk="decisions"]');
  const decHdrAfter = decBoxAfter.querySelector(':scope > [data-act="xp"]');
  assert.notEqual(decHdrAfter, decHdrBefore, 'renderNeeds replaced header node');
  assert.equal(fakeDoc.activeElement, decHdrAfter, 'keyboard focus must remain on replacement decisions header');
  assert.equal(decHdrAfter.getAttribute('aria-expanded'), 'true');
  const askBoxBefore = fakeDoc.querySelector('[data-xk="ask:42"]');
  assert.ok(askBoxBefore, 'expanding decisions must render closed ask rows');
  assert.equal(askBoxBefore.bodyHtml, '', 'collapsed decision row body must stay empty');
  assert.equal(mdBodyCalls, 0, 'collapsed decision row must still defer mdBody');

  // Focus ask:42 header and activate via keyboard (Space/Enter -> click -> ACT.xp).
  const askHdrBefore = askBoxBefore.querySelector(':scope > [data-act="xp"]');
  askHdrBefore.focus();
  askHdrBefore.click();

  const askBoxAfter = fakeDoc.querySelector('[data-xk="ask:42"]');
  const askHdrAfter = askBoxAfter.querySelector(':scope > [data-act="xp"]');
  assert.equal(mdBodyCalls, 2, 'expanding ask:42 must render body + recommendation via mdBody');
  assert.ok(askBoxAfter.bodyHtml.includes('<md>## Big markdown'), 'decision body HTML must appear');
  assert.ok(askBoxAfter.bodyHtml.includes('<md>**Option A**</md>'), 'decision recommendation HTML must appear');
  assert.equal(fakeDoc.activeElement, askHdrAfter, 'keyboard focus must remain on replacement ask header');
  assert.equal(askHdrAfter.getAttribute('aria-expanded'), 'true');
}

// 3. Verify renderChat skips forced layout reads (scrollTop, chatHold, putKeep, chatPin) when chatInner HTML is unchanged.
{
  let scrollTopReads = 0;
  let chatHoldCalls = 0;
  let putKeepCalls = 0;
  let chatPinCalls = 0;
  const HTML_CACHE = {};
  const fakeChatBody = {
    get scrollTop() { scrollTopReads++; return 120; },
    set scrollTop(_) {},
  };
  const fakeBar = {};
  const ctx = {
    SNAP: {
      peers: [{ id: 'codex', vendor: 'openai', status: 'busy', role: 'peer' }],
      operator_chat: { threads: { codex: { last_message_id: 1, unread: 0, awaiting_reply: false } } },
    },
    CHAT_PEER: 'codex',
    CHAT: { codex: { _last: 1 } },
    DRAFTS: {},
    HTML_CACHE,
    C1: { compact: true },
    $: (id) => (id === 'chatBody' ? fakeChatBody : id === 'chatBar' ? fakeBar : null),
    put: (id, html) => {
      if (HTML_CACHE[id] === html) return false;
      HTML_CACHE[id] = html;
      return true;
    },
    putKeep: (id, html) => {
      putKeepCalls++;
      if (HTML_CACHE[id] === html) return false;
      HTML_CACHE[id] = html;
      return true;
    },
    pvar: () => 'var(--p-openai)',
    esc: (s) => String(s ?? ''),
    cap: () => true,
    loadChat: () => {},
    chatThread: () => ({
      messages: [{ id: 1, from: 'codex', to: 'operator', kind: 'chat', body: 'Hello', subject: '', created_at: '2026-12-01T10:00:00Z' }],
      asks: [],
      summary: null,
      partial: false,
    }),
    ms2: (s) => Date.parse(s),
    fmtDay: () => 'Tue, Dec 1',
    clock: () => '10:00 AM',
    chatBodyRenderer: () => (b) => `<p>${b}</p>`,
    ctxBody: (_m, b) => b,
    attBody: (m) => m.body,
    attStrip: () => '',
    ctxRow: () => '',
    chip: () => '',
    fmtRefs: (s) => s,
    askAnswer: (a) => a.answer,
    mdLine: (s) => s,
    aiTag: () => '',
    peerOf: () => ({ id: 'codex', status: 'busy' }),
    streamState: () => ({ follow: false }),
    chatKey: () => 'chat:codex',
    chatHold: () => { chatHoldCalls++; return [['1', 0]]; },
    chatPin: () => { chatPinCalls++; return { follow: false }; },
    chatRestore: () => true,
    setScroll: () => {},
    typingIn: () => true,
    isUnlocked: () => true,
    renderTray: () => { HTML_CACHE.chatTray = ''; },
    Array, Date, String,
  };
  const code = cut('function renderChat(toEnd) {', '// ---------- Context:');
  vm.runInNewContext(code + '\nglobalThis._renderChat = renderChat;', ctx);

  ctx._renderChat('open');
  assert.equal(putKeepCalls, 1);
  assert.ok(chatPinCalls >= 1);
  const readsAfterOpen = scrollTopReads;
  const holdAfterOpen = chatHoldCalls;
  const pinAfterOpen = chatPinCalls;

  ctx._renderChat();
  ctx._renderChat();
  assert.equal(putKeepCalls, 1, 'unchanged renderChat must not call putKeep');
  assert.equal(scrollTopReads, readsAfterOpen, 'unchanged renderChat must not read scrollTop');
  assert.equal(chatHoldCalls, holdAfterOpen, 'unchanged renderChat must not call chatHold');
  assert.equal(chatPinCalls, pinAfterOpen, 'unchanged renderChat must not call chatPin');
}

// 4. Verify cached Intl formatters and autoGrow strict pure-append check (Review #514 R1 #6).
{
  const ctx = {
    Intl, Date, Math, String,
    ms: (s) => Date.parse(s),
  };
  const clockCode = cut('const FMT_CLOCK =', 'function pct(');
  const growCode = cut('function autoGrow(ta)', 'let SEARCH_T = 0;');
  vm.runInNewContext(clockCode + '\n' + growCode + '\nglobalThis._clock = clock; globalThis._fmtDay = fmtDay; globalThis._autoGrow = autoGrow;', ctx);

  const iso = '2026-12-01T10:35:00Z';
  assert.equal(ctx._clock(iso), new Date(iso).toLocaleTimeString([], { hour: 'numeric', minute: '2-digit' }));
  assert.equal(ctx._fmtDay(Date.parse(iso)), new Date(iso).toLocaleDateString([], { weekday: 'short', month: 'short', day: 'numeric' }));

  const sets = [];
  const ta = {
    value: 'a\nb\nc',
    scrollHeight: 90,
    style: {
      _h: '',
      get height() { return this._h; },
      set height(v) { sets.push(v); this._h = v; },
    },
  };
  ctx._autoGrow(ta);
  assert.deepEqual(sets, ['auto', '92px']);
  sets.length = 0;

  // Confirmed pure single-line append skips height='auto'.
  ta.value = 'a\nb\ncd';
  ctx._autoGrow(ta);
  assert.deepEqual(sets, [], 'pure single-line append must not reset height to auto');

  // Appending a newline must remeasure from auto.
  ta.value = 'a\nb\ncd\n';
  ta.scrollHeight = 110;
  ctx._autoGrow(ta);
  assert.deepEqual(sets, ['auto', '112px'], 'newline append must remeasure from auto');
  sets.length = 0;

  // Replacing multi-line text with a LONGER single-line phrase must remeasure from auto so it shrinks!
  ta.value = 'one single longer line replacing newlines';
  ta.scrollHeight = 38;
  ctx._autoGrow(ta);
  assert.deepEqual(sets, ['auto', '40px'], 'replacement that grows char length but reduces line count must reset to auto');
  sets.length = 0;

  // Deleting text must reset to auto.
  ta.value = 'one';
  ctx._autoGrow(ta);
  assert.deepEqual(sets, ['auto', '40px']);
}

// 5. Verify renderConsoles replaces displayed text on redaction update with identical content_hash,
// and panes_meta updates capture age without re-rendering terminal text (Review #514 R1 #2 & #3).
{
  const renderedCalls = [];
  const termEl = { _sig: null };
  const stEl = { textContent: '' };
  const atEl = { textContent: '' };
  const gridEl = { dataset: { shape: 'agy:reader' }, className: 'terms' };
  const ctx = {
    SNAP: { peers: [{ id: 'agy', vendor: 'google', status: 'busy' }] },
    UI: { tab: 'swarm', seg: { swarm: 'consoles' }, pane: null, paneMode: 'reader' },
    PANES_FROZEN: false,
    PANES: {
      agy: {
        width: 120,
        height: 40,
        content_hash: 'same-raw-hash',
        plain_content: 'token=sk-live-secret',
        ansi_content: 'token=sk-live-secret',
        updated_at: '2026-12-01T10:00:00Z',
      },
    },
    window: { matchMedia: () => ({ matches: true }) },
    $: (id) => ({ consolesGrid: gridEl, 'term-agy': termEl, 'termst-agy': stEl, 'termat-agy': atEl }[id] || null),
    put: () => false,
    pvar: () => 'var(--p-google)',
    peerHex: () => '#38bdf8',
    esc: (s) => String(s ?? ''),
    agoWords: (iso) => `at ${iso}`,
    readerText: (s) => s,
    ansiLines: (s) => [s],
    followBtn: () => '',
    streamRender: (_k, _a, _b, lines) => { renderedCalls.push(Array.from(lines)); },
    String,
  };
  const code = cut('function renderConsoles(force)', 'function subRow(s)');
  vm.runInNewContext(code + '\nglobalThis._renderConsoles = renderConsoles; globalThis._updateConsoleFreshness = updateConsoleFreshness;', ctx);

  ctx._renderConsoles();
  assert.equal(renderedCalls.length, 1);
  assert.deepEqual(renderedCalls[0], ['token=sk-live-secret']);
  assert.equal(atEl.textContent, '120×40 · at 2026-12-01T10:00:00Z');

  // Same content_hash, newly redacted text -> renderConsoles MUST replace displayed lines!
  ctx.PANES.agy.plain_content = 'token=[REDACTED]';
  ctx._renderConsoles();
  assert.equal(renderedCalls.length, 2, 'redacted text change with same raw content_hash must re-render terminal');
  assert.deepEqual(renderedCalls[1], ['token=[REDACTED]']);

  // Freshness-only update via updateConsoleFreshness updates capture age without re-rendering lines.
  ctx.PANES.agy.updated_at = '2026-12-01T10:00:06Z';
  ctx._updateConsoleFreshness();
  assert.equal(renderedCalls.length, 2, 'freshness update must not re-render terminal lines');
  assert.equal(atEl.textContent, '120×40 · at 2026-12-01T10:00:06Z');
}

// 6. Verify /api/item summaries fallback in getSummary + itemDoc (Review #514 R1 #4).
{
  const seenReviewSummaries = [];
  const seenJobSummaries = [];
  const ctx = {
    SNAP: {
      items: [{ id: 12, title: 'Old item', status: 'done', priority: 'p1', kind: 'bug' }],
      summaries: { item: {}, review: {}, job: {} },
      github_repo: 'example/repo',
    },
    DOC: null,
    C1: { compact: true },
    CI: { item: true },
    smNorm: (s) => s ? { title: s.short_title, line: s.summary, model: s.model } : null,
    esc: (s) => String(s ?? ''),
    chip: () => '',
    stPill: () => '',
    tag: () => '',
    pn: () => '',
    mdLine: (s) => s,
    mdBody: (s) => s,
    aiMark: () => '',
    agoWords: () => '1m ago',
    aboutBtn: () => '',
    blockersOf: () => [],
    blocksOf: () => [],
    ms: (s) => Date.parse(s),
    cap: () => true,
    reviewRow: (rv) => { seenReviewSummaries.push(ctx._getSummary('review', rv.id)?.short_title || null); return ''; },
    mergeRow: () => '',
    jobRow: (j) => { seenJobSummaries.push(ctx._getSummary('job', j.id)?.short_title || null); return ''; },
    artifactRowHtml: () => '',
    discSection: () => '',
    Array, Object, String,
  };
  const code = [
    cut('function cap(name)', 'function aiTag(sm)'),
    cut('function itemDoc(id, d, err)', 'async function openItem(id)'),
  ].join('\n');
  vm.runInNewContext(code + '\nglobalThis._itemDoc = itemDoc; globalThis._getSummary = getSummary;', ctx);

  const detail = {
    item: { id: 12, title: 'Old item', status: 'done', body: 'details' },
    reviews: [{ id: 1, status: 'approved' }],
    merges: [],
    jobs: [{ id: 1, name: 'old-job', status: 'succeeded' }],
    artifacts: [],
    events: [],
    comments: [],
    discussion: [],
    summaries: {
      item: { '12': { short_title: 'Item Summary Title', summary: 'Item summary body', model: 'm' } },
      review: { '1': { short_title: 'Old Review Verdict', summary: 'Passed', model: 'm' } },
      job: { '1': { short_title: 'Old Job Outcome', summary: 'Succeeded', model: 'm' } },
    },
  };
  const doc = ctx._itemDoc(12, detail);
  assert.ok(doc.title.includes('Item Summary Title'));
  assert.deepEqual(seenReviewSummaries, ['Old Review Verdict']);
  assert.deepEqual(seenJobSummaries, ['Old Job Outcome']);
  // Scoped ITEM_DETAIL_SUMMARIES must not leak after itemDoc returns.
  assert.equal(ctx._getSummary('review', 1), null);
}

// 7. Verify lease countdowns update in place on heartbeat ticks without rebuilding tabs (Review #514 R1 #8).
{
  let nowMs = Date.parse('2026-12-01T10:00:30Z');
  const leaseHoldSpan = { dataset: { leaseSince: '2026-12-01T10:00:00Z', leaseUntil: String(Date.parse('2026-12-01T10:01:00Z') / 1000) }, textContent: '' };
  const peerHoldSpan = { dataset: { leaseSinceBare: '2026-12-01T10:00:00Z', leaseUntil: String(Date.parse('2026-12-01T10:01:00Z') / 1000) }, textContent: '' };
  const hwRoot = { querySelectorAll: () => [leaseHoldSpan] };
  const peerRoot = { querySelectorAll: () => [peerHoldSpan] };
  const ctx = {
    UI: { tab: 'hw', seg: { hw: 'leases' } },
    PEER_OPEN: 'agy',
    PEER_MODE: 'overview',
    $: (id) => ({ hwContent: hwRoot, peerOverview: peerRoot }[id] || null),
    fmtDuration: (iso) => `${Math.round((nowMs - Date.parse(iso)) / 1000)}s`,
    fmtUntil: (iso) => `${Math.round((Date.parse(iso) - nowMs) / 1000)}s`,
    Date, Number,
  };
  const code = cut('function formatLeaseTiming(', 'function leaseRow(r)');
  vm.runInNewContext(code + '\nglobalThis._updateLeaseCountdowns = updateLeaseCountdowns;', ctx);

  ctx._updateLeaseCountdowns();
  assert.equal(leaseHoldSpan.textContent, '30s in · 30s left');
  assert.equal(peerHoldSpan.textContent, '30s · 30s left');

  nowMs += 3000;
  ctx._updateLeaseCountdowns();
  assert.equal(leaseHoldSpan.textContent, '33s in · 27s left');
  assert.equal(peerHoldSpan.textContent, '33s · 27s left');
}

// 8. Verify connectSse requests hb=1, checks snapshot_hash on tick (reconciling on mismatch),
// updates lease/console freshness on matching tick, and handles panes_meta (Review #514 R1 #2, #8, #10).
{
  const listeners = {};
  let openedUrl = '';
  let applyCalls = 0;
  let refreshCalls = 0;
  let renderConnCalls = 0;
  let clockBadgeCalls = 0;
  let leaseCalls = 0;
  let consoleFreshCalls = 0;
  class FakeEventSource {
    constructor(url) { openedUrl = url; }
    addEventListener(ev, fn) { listeners[ev] = fn; }
    close() {}
  }
  const ctx = {
    EventSource: FakeEventSource,
    document: { hidden: false },
    navigator: { onLine: true },
    AUTH: { lockAll: false, legacy: false, lastMint: 0 },
    CONN: 'connecting',
    SNAP: { server_time: '2026-12-01T10:00:00Z', snapshot_hash: 'aaaa1111bbbb2222', hostname: 'raptor' },
    SNAP_AT: 0,
    UI: { tab: 'now', seg: {} },
    PEER_OPEN: null,
    PEER_MODE: 'overview',
    CHAT: {},
    CHAT_PEER: null,
    PANES: { agy: { updated_at: '2026-12-01T10:00:00Z' } },
    cap: () => true,
    applySnapshot: () => { applyCalls++; },
    refreshSnapshot: () => { refreshCalls++; },
    renderConn: () => { renderConnCalls++; },
    updateClockBadge: () => { clockBadgeCalls++; },
    updateLeaseCountdowns: () => { leaseCalls++; },
    updateConsoleFreshness: () => { consoleFreshCalls++; },
    clearTimeout, setTimeout, Date, JSON, Object,
  };
  const sseCode = cut('let ES = null, ES_RETRY = 0;', 'function disconnectSse()');
  vm.runInNewContext(sseCode + '\nglobalThis._connectSse = connectSse; globalThis._getState = () => ({ CONN, SNAP_AT, server_time: SNAP.server_time, paneUpd: PANES.agy.updated_at });', ctx);

  ctx._connectSse();
  assert.equal(openedUrl, '/api/stream?slim=1&hb=1');
  assert.equal(typeof listeners.tick, 'function', 'connectSse must attach tick listener');
  assert.equal(typeof listeners.panes_meta, 'function', 'connectSse must attach panes_meta listener');

  // Matching snapshot_hash tick updates clock, leases, console freshness, and SNAP_AT without applySnapshot.
  listeners.tick({ data: JSON.stringify({ server_time: '2026-12-01T10:00:03Z', snapshot_hash: 'aaaa1111bbbb2222' }) });
  const st1 = ctx._getState();
  assert.equal(st1.CONN, 'live');
  assert.ok(st1.SNAP_AT > 0);
  assert.equal(st1.server_time, '2026-12-01T10:00:03Z');
  assert.equal(applyCalls, 0);
  assert.equal(refreshCalls, 0);
  assert.equal(clockBadgeCalls, 1);
  assert.equal(leaseCalls, 1);
  assert.equal(consoleFreshCalls, 1);
  assert.equal(renderConnCalls, 1);

  // Mismatched snapshot_hash tick MUST trigger refreshSnapshot() instead of marking stale SNAP fresh!
  const prevSnapAt = st1.SNAP_AT;
  listeners.tick({ data: JSON.stringify({ server_time: '2026-12-01T10:00:06Z', snapshot_hash: 'cccc3333dddd4444' }) });
  assert.equal(refreshCalls, 1, 'mismatched snapshot_hash on tick must trigger refreshSnapshot()');
  assert.equal(ctx._getState().SNAP_AT, prevSnapAt, 'mismatched tick must not mark stale SNAP fresh');
  assert.equal(ctx._getState().server_time, '2026-12-01T10:00:03Z');

  // panes_meta updates PANES[pid].updated_at and refreshes console freshness in place.
  listeners.panes_meta({ data: JSON.stringify({ updated_at: { agy: '2026-12-01T10:00:09Z' } }) });
  assert.equal(ctx._getState().paneUpd, '2026-12-01T10:00:09Z');
  assert.equal(consoleFreshCalls, 2);
}

console.log('Dashboard 3s tick perf regression checks passed');
