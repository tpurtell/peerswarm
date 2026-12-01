// Regression tests for Item #158 (including Review #514 R1 & Review #516 R2 findings).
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

// 2. Verify lazy Recent decisions & historical decisionRow expansion through the PRODUCTION
// keydown listener (Enter + Space) preserves keyboard focus on replacement headers
// (Review #514 R1 #5/#7 + Review #516 R2 Nit #1).
{
  let mdBodyCalls = 0;
  const X = new Set();
  const docListeners = {};

  class MiniEl {
    constructor(attrs = {}, parent = null) {
      this.dataset = {};
      this.attrs = {};
      this.classes = new Set();
      this.children = [];
      this.parent = parent;
      this.rawHtml = '';
      this.tagName = 'DIV';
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
        if (sel === '[data-act]' && cur.dataset.act != null) return cur;
        cur = cur.parent;
      }
      return null;
    }
    matches(sel) {
      return sel === '[role="button"][data-act]' && this.attrs.role === 'button' && this.dataset.act != null;
    }
    focus() { fakeDoc.activeElement = this; }
    click() {
      const clickEv = { target: this, preventDefault() {} };
      for (const fn of (docListeners.click || [])) fn(clickEv);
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
    addEventListener: (ev, fn) => { (docListeners[ev] ||= []).push(fn); },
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
    SHEETS: [],
    DOC: null,
    SEARCH: { q: '' },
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
    closeSheet: () => {},
    runSearch: () => {},
    openSearch: () => {},
    saveOperatorToken: () => {},
    sendChat: () => {},
    ghStep: () => {},
    PEER_OPEN: null,
    Set, Object, Array, String,
  };

  const code = [
    cut('function xp(key, head, body', 'function grp(key'),
    cut('function decisionRow(a)', 'function clientDigest()'),
    cut('function renderNeeds()', '// ---------- Constellation companions'),
    'const ACT = { ' + cut('xp(d, el) {', "'toggle-key'(d)") + ' };',
    cut("document.addEventListener('click', (ev) => {", '// Anything that carries data-copy'),
  ].join('\n');
  vm.runInNewContext(code + '\nglobalThis._renderNeeds = renderNeeds;', ctx);

  assert.equal((docListeners.keydown || []).length, 1, 'production keydown listener must be registered');
  assert.equal((docListeners.click || []).length, 1, 'production click listener must be registered');

  const pressKey = (key, target) => {
    let prevented = false;
    const ev = { key, target, preventDefault() { prevented = true; } };
    for (const fn of docListeners.keydown) fn(ev);
    return prevented;
  };

  // Initial render: decisions collapsed -> no closed rows parsed, 0 mdBody calls.
  ctx._renderNeeds();
  assert.equal(mdBodyCalls, 0, 'collapsed decisions group must not call mdBody');
  const decBoxBefore = fakeDoc.querySelector('[data-xk="decisions"]');
  const decHdrBefore = decBoxBefore.querySelector(':scope > [data-act="xp"]');
  assert.equal(fakeDoc.querySelector('[data-xk="ask:42"]'), null, 'closed rows absent while collapsed');

  // Focus decisions header and press Enter through the real keydown listener!
  decHdrBefore.focus();
  assert.equal(pressKey('Enter', decHdrBefore), true, 'Enter on expander header must preventDefault and activate');

  const decBoxAfter = fakeDoc.querySelector('[data-xk="decisions"]');
  const decHdrAfter = decBoxAfter.querySelector(':scope > [data-act="xp"]');
  assert.notEqual(decHdrAfter, decHdrBefore, 'renderNeeds replaced header node');
  assert.equal(fakeDoc.activeElement, decHdrAfter, 'keyboard focus must remain on replacement decisions header');
  assert.equal(decHdrAfter.getAttribute('aria-expanded'), 'true');
  const askBoxBefore = fakeDoc.querySelector('[data-xk="ask:42"]');
  assert.ok(askBoxBefore, 'expanding decisions via Enter must render closed ask rows');
  assert.equal(askBoxBefore.bodyHtml, '', 'collapsed decision row body must stay empty');
  assert.equal(mdBodyCalls, 0, 'collapsed decision row must still defer mdBody');

  // Focus ask:42 header and press Space (' ') through the real keydown listener!
  const askHdrBefore = askBoxBefore.querySelector(':scope > [data-act="xp"]');
  askHdrBefore.focus();
  assert.equal(pressKey(' ', askHdrBefore), true, 'Space on expander header must preventDefault and activate');

  const askBoxAfter = fakeDoc.querySelector('[data-xk="ask:42"]');
  const askHdrAfter = askBoxAfter.querySelector(':scope > [data-act="xp"]');
  assert.equal(mdBodyCalls, 2, 'expanding ask:42 via Space must render body + recommendation via mdBody');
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

  ta.value = 'a\nb\ncd';
  ctx._autoGrow(ta);
  assert.deepEqual(sets, [], 'pure single-line append must not reset height to auto');

  ta.value = 'a\nb\ncd\n';
  ta.scrollHeight = 110;
  ctx._autoGrow(ta);
  assert.deepEqual(sets, ['auto', '112px'], 'newline append must remeasure from auto');
  sets.length = 0;

  ta.value = 'one single longer line replacing newlines';
  ta.scrollHeight = 38;
  ctx._autoGrow(ta);
  assert.deepEqual(sets, ['auto', '40px'], 'replacement that grows char length but reduces line count must reset to auto');
  sets.length = 0;

  ta.value = 'one';
  ctx._autoGrow(ta);
  assert.deepEqual(sets, ['auto', '40px']);
}

// 5. Verify redaction_rev invalidates pane-backed STREAMS histories (term:, peek:, tail:) + DOM
// while normal same-redaction_rev refreshes preserve scrolled-out history (Review #516 R2 #9).
{
  const renderedCalls = [];
  const termEl = { _sig: null, _skey: 'term:agy:reader', innerHTML: '<div class="ln">old secret</div>' };
  const peekEl = { _sig: 'agy:same-raw-hash:rev1:old', _skey: 'peek:agy', innerHTML: '<div class="ln">old secret</div>' };
  const tailEl = { _sig: 'same-raw-hash:rev1:old', _skey: 'tail:agy', innerHTML: '<div class="ln">old secret</div>' };
  const stEl = { textContent: '' };
  const atEl = { textContent: '' };
  const gridEl = { dataset: { shape: 'agy:reader' }, className: 'terms' };
  const STREAMS = {
    'term:agy:reader': { lines: ['scrolled-out-secret', 'line2'], cap: 1, follow: true, unseen: 0, top: 0 },
    'peek:agy': { lines: ['scrolled-out-secret', 'line2'], cap: 1, follow: true, unseen: 0, top: 0 },
    'tail:agy': { lines: ['scrolled-out-tail-secret', 'line2'], cap: 1, follow: true, unseen: 0, top: 0 },
    'chat:agy': { lines: ['unrelated-chat-state'], cap: 0, follow: true, unseen: 0, top: 0 },
  };
  const HTML_CACHE = { peerOverview: '<div>cached</div>' };
  const ctx = {
    SNAP: { peers: [{ id: 'agy', vendor: 'google', status: 'busy' }] },
    UI: { tab: 'swarm', seg: { swarm: 'consoles' }, pane: null, consoleMode: 'reader' },
    PEER_OPEN: null,
    PEER_MODE: 'overview',
    PANES_FROZEN: false,
    STREAMS,
    HTML_CACHE,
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
    document: { querySelectorAll: (sel) => (sel === '.term-b' ? [termEl, peekEl, tailEl] : []) },
    window: { matchMedia: () => ({ matches: true }) },
    $: (id) => ({ consolesGrid: gridEl, 'term-agy': termEl, 'termst-agy': stEl, 'termat-agy': atEl, peekTail: peekEl, sessTailPre: tailEl }[id] || null),
    put: () => false,
    pvar: () => 'var(--p-google)',
    peerHex: () => '#38bdf8',
    esc: (s) => String(s ?? ''),
    agoWords: (iso) => `at ${iso}`,
    readerText: (s) => s,
    ansiLines: (s) => [s],
    followBtn: () => '',
    cap: () => false,
    renderPeer: () => {},
    renderSession: () => {},
    api: () => Promise.resolve({ ok: false }),
    streamRender: (_k, _a, _b, lines) => { renderedCalls.push(Array.from(lines)); },
    Object, String, Promise,
  };
  const code = cut('let PANE_REDACTION_REV = null;', 'function subRow(s)');
  vm.runInNewContext(code + '\nglobalThis._applyRev = applyPaneRedactionRev; globalThis._renderConsoles = renderConsoles; globalThis._updateConsoleFreshness = updateConsoleFreshness;', ctx);

  // Initial redaction_rev sets baseline without clearing history.
  assert.equal(ctx._applyRev('rev1'), false);
  ctx._renderConsoles();
  assert.equal(renderedCalls.length, 1);
  assert.deepEqual(renderedCalls[0], ['token=sk-live-secret']);
  assert.deepEqual(STREAMS['term:agy:reader'].lines, ['scrolled-out-secret', 'line2']);

  // Normal capture refresh with the SAME redaction_rev MUST preserve console, peek, and tail histories!
  assert.equal(ctx._applyRev('rev1'), false);
  ctx.PANES.agy.content_hash = 'next-raw-hash';
  ctx.PANES.agy.plain_content = 'line3';
  ctx._renderConsoles();
  assert.equal(renderedCalls.length, 2);
  assert.ok(STREAMS['term:agy:reader'], 'same redaction_rev must preserve console history');
  assert.ok(STREAMS['peek:agy'], 'same redaction_rev must preserve peek history');
  assert.ok(STREAMS['tail:agy'], 'same redaction_rev must preserve legacy tail history');
  assert.equal(HTML_CACHE.peerOverview, '<div>cached</div>');

  // Freshness-only update via updateConsoleFreshness updates capture age without re-rendering lines.
  ctx.PANES.agy.updated_at = '2026-12-01T10:00:06Z';
  ctx._updateConsoleFreshness();
  assert.equal(renderedCalls.length, 2, 'freshness update must not re-render terminal lines');
  assert.equal(atEl.textContent, '120×40 · at 2026-12-01T10:00:06Z');

  // CHANGED redaction_rev MUST wipe pane-backed STREAMS histories (including tail:), clear .term-b DOM caches & sigs,
  // invalidate peerOverview cache, keep chat streams intact, and force re-render of newly redacted text!
  assert.equal(ctx._applyRev('rev2'), true);
  assert.equal(STREAMS['term:agy:reader'], undefined, 'changed redaction_rev must delete console STREAMS history');
  assert.equal(STREAMS['peek:agy'], undefined, 'changed redaction_rev must delete peek STREAMS history');
  assert.equal(STREAMS['tail:agy'], undefined, 'changed redaction_rev must delete legacy tail STREAMS history');
  assert.ok(STREAMS['chat:agy'], 'changed redaction_rev must preserve non-pane streams');
  assert.equal(termEl._sig, null);
  assert.equal(termEl._skey, null);
  assert.equal(termEl.innerHTML, '');
  assert.equal(peekEl._sig, null);
  assert.equal(peekEl._skey, null);
  assert.equal(peekEl.innerHTML, '');
  assert.equal(tailEl._sig, null);
  assert.equal(tailEl._skey, null);
  assert.equal(tailEl.innerHTML, '');
  assert.equal(HTML_CACHE.peerOverview, null);

  ctx.PANES.agy.plain_content = 'token=[REDACTED]';
  ctx._renderConsoles();
  assert.equal(renderedCalls.length, 3, 'newly redacted capture must re-render console');
  assert.deepEqual(renderedCalls[2], ['token=[REDACTED]']);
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
  assert.equal(ctx._getSummary('review', 1), null);
}

// 7. Verify lease countdowns update in place using the REAL DOM IDs derived directly from
// src/dashboard.html markup (Review #516 R2 #4 & #8).
{
  const leasesSegMatch = /<div class="seg" data-seg="leases">[\s\S]*?<div class="list" id="([^"]+)">/.exec(page);
  assert.ok(leasesSegMatch, 'could not derive leases container id from dashboard.html markup');
  const leasesContainerId = leasesSegMatch[1];

  const peerSheetMatch = /<div class="sheet-b" id="peerBody">[\s\S]*?<div class="cols" id="([^"]+)"/.exec(page);
  assert.ok(peerSheetMatch, 'could not derive peer overview container id from dashboard.html markup');
  // Second cols div inside peerBody is peerOverview (first is peerHead).
  const peerOverviewMatch = /id="peerBody">[\s\S]*?id="peerHead"><\/div><div class="cols" id="([^"]+)"/.exec(page);
  assert.ok(peerOverviewMatch, 'could not derive peerOverview id from dashboard.html markup');
  const peerOverviewId = peerOverviewMatch[1];

  let nowMs = Date.parse('2026-12-01T10:00:30Z');
  const leaseHoldSpan = { dataset: { leaseSince: '2026-12-01T10:00:00Z', leaseUntil: String(Date.parse('2026-12-01T10:01:00Z') / 1000) }, textContent: '' };
  const peerHoldSpan = { dataset: { leaseSinceBare: '2026-12-01T10:00:00Z', leaseUntil: String(Date.parse('2026-12-01T10:01:00Z') / 1000) }, textContent: '' };
  const domById = {
    [leasesContainerId]: { querySelectorAll: () => [leaseHoldSpan] },
    [peerOverviewId]: { querySelectorAll: () => [peerHoldSpan] },
  };
  const ctx = {
    UI: { tab: 'hw', seg: { hw: 'leases' } },
    PEER_OPEN: 'agy',
    PEER_MODE: 'overview',
    $: (id) => domById[id] || null,
    fmtDuration: (iso) => `${Math.round((nowMs - Date.parse(iso)) / 1000)}s`,
    fmtUntil: (iso) => `${Math.round((Date.parse(iso) - nowMs) / 1000)}s`,
    Date, Number,
  };
  const code = cut('function formatLeaseTiming(', 'function leaseRow(r)');
  vm.runInNewContext(code + '\nglobalThis._updateLeaseCountdowns = updateLeaseCountdowns;', ctx);

  ctx._updateLeaseCountdowns();
  assert.equal(leaseHoldSpan.textContent, '30s in · 30s left', `updateLeaseCountdowns must target real markup #${leasesContainerId}`);
  assert.equal(peerHoldSpan.textContent, '30s · 30s left', `updateLeaseCountdowns must target real markup #${peerOverviewId}`);

  nowMs += 3000;
  ctx._updateLeaseCountdowns();
  assert.equal(leaseHoldSpan.textContent, '33s in · 27s left');
  assert.equal(peerHoldSpan.textContent, '33s · 27s left');
}

// 8. Verify single-flight heartbeat reconciliation + SSE_SEQ stale-HTTP discard guard
// with deferred HTTP responses (Review #516 R2 #7) + tick/panes_meta handling.
{
  const listeners = {};
  let openedUrl = '';
  const applied = [];
  let apiCalls = 0;
  const pendingFetches = [];
  let renderConnCalls = 0;
  let clockBadgeCalls = 0;
  let leaseCalls = 0;
  let consoleFreshCalls = 0;
  const revCalls = [];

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
    SNAPSHOT_URL: '/api/snapshot?slim=1',
    CONN: 'connecting',
    SNAP: { server_time: '2026-12-01T10:00:00Z', snapshot_hash: 'aaaa1111bbbb2222', hostname: 'raptor', tag: 'initial' },
    SNAP_AT: 0,
    UI: { tab: 'swarm', seg: { swarm: 'peers' } }, // where the clock is shown (item #143)
    PEER_OPEN: null,
    PEER_MODE: 'overview',
    CHAT: {},
    CHAT_PEER: null,
    PANES: { agy: { updated_at: '2026-12-01T10:00:00Z' } },
    SSE_PANE_SEQ: 0,
    cap: () => true,
    fromSwCache: () => false,
    api: () => {
      apiCalls++;
      return new Promise((resolve) => { pendingFetches.push(resolve); });
    },
    applySnapshot: (snap) => { ctx.SNAP = snap; applied.push(snap); },
    applyPanesPayload: (d) => { ctx.PANES = d.panes || {}; return true; },
    renderConn: () => { renderConnCalls++; },
    updateClockBadge: () => { clockBadgeCalls++; },
    updateLeaseCountdowns: () => { leaseCalls++; },
    updateConsoleFreshness: () => { consoleFreshCalls++; },
    applyPaneRedactionRev: (rev) => { revCalls.push(rev); return false; },
    console, clearTimeout, setTimeout, Date, JSON, Object, Promise, Error,
  };

  const refreshCode = cut('let SSE_SEQ = 0;', '// ---------- Answering asks:');
  const sseCode = cut('let ES = null, ES_RETRY = 0;', 'function disconnectSse()');
  vm.runInNewContext(
    refreshCode + '\n' + sseCode + '\nglobalThis._connectSse = connectSse; globalThis._getState = () => ({ CONN, SNAP_AT, snap: SNAP, paneUpd: PANES.agy.updated_at });',
    ctx,
  );

  ctx._connectSse();
  assert.equal(openedUrl, '/api/stream?slim=1&hb=1');
  assert.equal(typeof listeners.tick, 'function');
  assert.equal(typeof listeners.panes_meta, 'function');

  // Matching snapshot_hash tick updates clock, leases, console freshness, and SNAP_AT without HTTP fetch.
  listeners.tick({ data: JSON.stringify({ server_time: '2026-12-01T10:00:03Z', snapshot_hash: 'aaaa1111bbbb2222' }) });
  const st1 = ctx._getState();
  assert.equal(st1.CONN, 'live');
  assert.ok(st1.SNAP_AT > 0);
  assert.equal(st1.snap.server_time, '2026-12-01T10:00:03Z');
  assert.equal(apiCalls, 0);
  assert.equal(clockBadgeCalls, 1);
  assert.equal(leaseCalls, 1);
  assert.equal(consoleFreshCalls, 1);
  assert.equal(renderConnCalls, 1);

  // Two consecutive mismatched ticks MUST coalesce into a single in-flight HTTP fetch (single-flight)!
  const prevSnapAt = st1.SNAP_AT;
  listeners.tick({ data: JSON.stringify({ server_time: '2026-12-01T10:00:06Z', snapshot_hash: 'cccc3333dddd4444' }) });
  listeners.tick({ data: JSON.stringify({ server_time: '2026-12-01T10:00:09Z', snapshot_hash: 'cccc3333dddd4444' }) });
  assert.equal(apiCalls, 1, 'concurrent mismatched heartbeats must share one single-flight refreshSnapshot()');
  assert.equal(ctx._getState().SNAP_AT, prevSnapAt, 'mismatched tick must not mark stale SNAP fresh');

  // While that HTTP fetch is STILL pending, a newer live SSE snapshot arrives!
  listeners.snapshot({
    data: JSON.stringify({ server_time: '2026-12-01T10:00:10Z', snapshot_hash: 'eeee5555ffff6666', tag: 'newer-sse' }),
  });
  assert.equal(ctx._getState().snap.tag, 'newer-sse');

  // Now the delayed HTTP recovery response resolves with stale state -> MUST be discarded!
  pendingFetches.shift()({
    ok: true,
    json: async () => ({ server_time: '2026-12-01T10:00:06Z', snapshot_hash: 'cccc3333dddd4444', tag: 'stale-http' }),
  });
  await new Promise(r => setTimeout(r, 10));
  assert.equal(ctx._getState().snap.tag, 'newer-sse', 'delayed HTTP refreshSnapshot must not overwrite newer SSE snapshot');
  assert.equal(applied.length, 1);

  // After single-flight clears, a subsequent mismatched tick with NO intervening SSE applies cleanly!
  listeners.tick({ data: JSON.stringify({ server_time: '2026-12-01T10:00:13Z', snapshot_hash: '9999888877776666' }) });
  assert.equal(apiCalls, 2);
  pendingFetches.shift()({
    ok: true,
    json: async () => ({ server_time: '2026-12-01T10:00:13Z', snapshot_hash: '9999888877776666', tag: 'fresh-http' }),
  });
  await new Promise(r => setTimeout(r, 10));
  assert.equal(ctx._getState().snap.tag, 'fresh-http', 'uninterrupted recovery fetch must apply');

  // panes_meta updates PANES[pid].updated_at, propagates redaction_rev, and refreshes console freshness.
  listeners.panes_meta({ data: JSON.stringify({ updated_at: { agy: '2026-12-01T10:00:15Z' }, redaction_rev: 'rev99' }) });
  assert.equal(ctx._getState().paneUpd, '2026-12-01T10:00:15Z');
  assert.equal(revCalls[revCalls.length - 1], 'rev99');
  assert.equal(consoleFreshCalls, 2);

  // A matching tick updates the clock only where it's shown. Now and the other Swarm sections do no work for it.
  for (const [tab, swarm, updates] of [['now', 'peers', 0], ['swarm', 'consoles', 0], ['swarm', 'peers', 1]]) {
    ctx.UI = { tab, seg: { swarm } };
    const before = clockBadgeCalls;
    listeners.tick({ data: JSON.stringify({ server_time: '2026-12-01T10:00:16Z', snapshot_hash: '9999888877776666' }) });
    assert.equal(clockBadgeCalls - before, updates, `clock updates on ${tab}/${swarm}`);
  }
  assert.equal(apiCalls, 2);
}

// 9. Verify unlocked() HTTP /api/panes ordering against newer SSE panes/panes_meta events
// and non-stale unlocked() redaction_rev application + history invalidation (Review #516 R2 follow-up #9).
{
  const listeners = {};
  const pendingPaneFetches = [];
  let renderConsolesCalls = 0;
  let updateConsoleFreshCalls = 0;
  const STREAMS = {
    'term:agy:reader': { lines: ['old-term'], cap: 0, follow: true, unseen: 0, top: 0 },
    'peek:agy': { lines: ['old-peek'], cap: 0, follow: true, unseen: 0, top: 0 },
    'tail:agy': { lines: ['old-tail'], cap: 0, follow: true, unseen: 0, top: 0 },
    'chat:agy': { lines: ['keep-chat'], cap: 0, follow: true, unseen: 0, top: 0 },
  };
  const HTML_CACHE = { peerOverview: '<div>cached</div>', lockBar: 'x', chatBar: 'y' };
  const fakeTerm = { _sig: 'sig', _skey: 'tail:agy', innerHTML: '<div>old</div>' };

  class FakeEventSource {
    constructor() {}
    addEventListener(ev, fn) { listeners[ev] = fn; }
    close() {}
  }

  const ctx = {
    EventSource: FakeEventSource,
    document: { hidden: false, querySelectorAll: (sel) => (sel === '.term-b' ? [fakeTerm] : []) },
    navigator: { onLine: true },
    AUTH: { locked: true, lockAll: true, legacy: false, forbidden: 'locked', lastMint: 0 },
    FULL_TRIED: new Set(['item:1']),
    HTML_CACHE,
    STREAMS,
    SNAP: { server_time: '2026-12-01T10:00:00Z', snapshot_hash: 'h1', peers: [{ id: 'agy' }] },
    SNAP_AT: 0,
    CONN: 'connecting',
    UI: { tab: 'swarm', seg: { swarm: 'consoles' } },
    PEER_OPEN: null,
    PEER_MODE: 'overview',
    CHAT: {},
    CHAT_PEER: null,
    PANES: {},
    cap: () => false,
    renderLock: () => {},
    updateAuthBar: () => {},
    renderAll: () => {},
    renderConn: () => {},
    renderPeer: () => {},
    renderSession: () => {},
    renderConsoles: () => { renderConsolesCalls++; },
    updateClockBadge: () => {},
    updateLeaseCountdowns: () => {},
    updateConsoleFreshness: () => { updateConsoleFreshCalls++; },
    refreshSnapshot: async () => true,
    applySnapshot: () => {},
    api: (url) => {
      assert.equal(url, '/api/panes', `unexpected fetch url in pane lifecycle test: ${url}`);
      return new Promise((resolve) => { pendingPaneFetches.push(resolve); });
    },
    console, clearTimeout, setTimeout, Date, JSON, Object, Promise, Set,
  };

  const paneHelpersCode = cut('let PANE_REDACTION_REV = null;', 'function renderConsoles(force)');
  const unlockedCode = cut('async function unlocked()', 'function updateAuthBar()');
  const sseCode = cut('let ES = null, ES_RETRY = 0;', 'function disconnectSse()');
  vm.runInNewContext(
    paneHelpersCode + '\n' + unlockedCode + '\n' + sseCode
    + '\nglobalThis._unlocked = unlocked; globalThis._getPaneState = () => ({ PANES, rev: PANE_REDACTION_REV, seq: SSE_PANE_SEQ });',
    ctx,
  );

  // 9a. unlocked() starts an async HTTP /api/panes fetch AND opens SSE.
  // A newer SSE `event: panes` arrives before the HTTP fetch resolves -> stale HTTP MUST be discarded!
  await ctx._unlocked();
  assert.equal(pendingPaneFetches.length, 1, 'unlocked() must fetch /api/panes via refreshPanes()');

  listeners.panes({
    data: JSON.stringify({
      redaction_rev: 'rev-sse',
      panes: { agy: { plain_content: 'fresh-sse-text', updated_at: '2026-12-01T10:00:10Z' } },
    }),
  });
  assert.equal(ctx._getPaneState().PANES.agy.plain_content, 'fresh-sse-text');
  assert.equal(ctx._getPaneState().rev, 'rev-sse');
  assert.equal(renderConsolesCalls, 1);

  pendingPaneFetches.shift()({
    ok: true,
    json: async () => ({
      redaction_rev: 'rev-old',
      panes: { agy: { plain_content: 'stale-http-text', updated_at: '2026-12-01T10:00:01Z' } },
    }),
  });
  await new Promise(r => setTimeout(r, 10));
  assert.equal(ctx._getPaneState().PANES.agy.plain_content, 'fresh-sse-text', 'stale HTTP /api/panes must not overwrite newer SSE panes');
  assert.equal(ctx._getPaneState().rev, 'rev-sse', 'stale HTTP /api/panes must not revert PANE_REDACTION_REV');
  assert.ok(STREAMS['term:agy:reader'], 'discarded stale HTTP /api/panes must not invalidate streams');
  assert.equal(renderConsolesCalls, 1);

  // 9b. A newer SSE `event: panes_meta` arriving while HTTP /api/panes is in flight ALSO discards stale HTTP!
  await ctx._unlocked();
  assert.equal(pendingPaneFetches.length, 1);
  listeners.panes_meta({
    data: JSON.stringify({
      redaction_rev: 'rev-sse',
      updated_at: { agy: '2026-12-01T10:00:20Z' },
    }),
  });
  assert.equal(ctx._getPaneState().PANES.agy.updated_at, '2026-12-01T10:00:20Z');
  assert.equal(updateConsoleFreshCalls, 1);

  pendingPaneFetches.shift()({
    ok: true,
    json: async () => ({
      redaction_rev: 'rev-older-than-meta',
      panes: { agy: { plain_content: 'stale-after-meta', updated_at: '2026-12-01T10:00:05Z' } },
    }),
  });
  await new Promise(r => setTimeout(r, 10));
  assert.equal(ctx._getPaneState().PANES.agy.plain_content, 'fresh-sse-text', 'stale HTTP /api/panes after panes_meta must be discarded');
  assert.equal(ctx._getPaneState().PANES.agy.updated_at, '2026-12-01T10:00:20Z');
  assert.equal(ctx._getPaneState().rev, 'rev-sse');

  // 9c. Non-stale unlocked() /api/panes with a new redaction_rev applies PANES, updates PANE_REDACTION_REV,
  // wipes term:/peek:/tail: histories (preserving chat:), and re-renders consoles!
  await ctx._unlocked();
  assert.equal(pendingPaneFetches.length, 1);
  pendingPaneFetches.shift()({
    ok: true,
    json: async () => ({
      redaction_rev: 'rev-new',
      panes: { agy: { plain_content: 'redacted-from-unlock', updated_at: '2026-12-01T10:00:30Z' } },
    }),
  });
  await new Promise(r => setTimeout(r, 10));
  assert.equal(ctx._getPaneState().PANES.agy.plain_content, 'redacted-from-unlock');
  assert.equal(ctx._getPaneState().rev, 'rev-new');
  assert.equal(STREAMS['term:agy:reader'], undefined, 'non-stale unlocked /api/panes rev change must wipe term: history');
  assert.equal(STREAMS['peek:agy'], undefined, 'non-stale unlocked /api/panes rev change must wipe peek: history');
  assert.equal(STREAMS['tail:agy'], undefined, 'non-stale unlocked /api/panes rev change must wipe tail: history');
  assert.ok(STREAMS['chat:agy'], 'non-stale unlocked /api/panes rev change must preserve chat: stream');
  assert.equal(fakeTerm._sig, null);
  assert.equal(fakeTerm.innerHTML, '');
  assert.equal(HTML_CACHE.peerOverview, null);
  assert.equal(renderConsolesCalls, 2, 'non-stale unlocked /api/panes must re-render consoles');
}

console.log('Dashboard 3s tick perf regression checks passed');
