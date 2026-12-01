// Regression tests for Item #158: 3-second snapshot-tick stall eliminations.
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

  // First render writes DOM once.
  assert.equal(ctx._putKeep('chatInner', '<div class="md-tablebox">hi</div>'), true);
  assert.equal(innerWrites, 1);
  const queriesAfterFirst = queryCalls;
  const scrollReadsAfterFirst = scrollLeftReads;

  // Identical HTML on subsequent 3s ticks must short-circuit BEFORE any querySelectorAll or scrollLeft read!
  assert.equal(ctx._putKeep('chatInner', '<div class="md-tablebox">hi</div>'), false);
  assert.equal(ctx._putKeep('chatInner', '<div class="md-tablebox">hi</div>'), false);
  assert.equal(queryCalls, queriesAfterFirst, 'putKeep must not call querySelectorAll on HTML_CACHE hit');
  assert.equal(scrollLeftReads, scrollReadsAfterFirst, 'putKeep must not read scrollLeft on HTML_CACHE hit');
  assert.equal(innerWrites, 1, 'putKeep must not rewrite innerHTML on HTML_CACHE hit');
}

// 2. Verify collapsed decisionRow defers mdBody parsing until ask:<id> is expanded in X.
{
  let mdBodyCalls = 0;
  const X = new Set();
  const ctx = {
    X,
    C1: { compact: true },
    CHEV: '<chev/>',
    getSummary: () => null,
    stPill: () => '<pill/>',
    pn: (p) => `<b>${p}</b>`,
    ago: () => '1m',
    agoWords: () => '1 minute ago',
    fmtRefs: (s) => s,
    askAnswer: (a) => a.answer,
    mdBody: (s) => { mdBodyCalls++; return `<md>${s}</md>`; },
    esc: (s) => String(s ?? ''),
    chip: (t, id) => `<chip ${t}:${id}/>`,
  };
  const code = [
    cut('function xp(key, head, body', 'function grp(key'),
    cut('function decisionRow(a)', 'function clientDigest()'),
  ].join('\n');
  vm.runInNewContext(code + '\nglobalThis._decisionRow = decisionRow;', ctx);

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

  const collapsedHtml = ctx._decisionRow(ask);
  assert.equal(mdBodyCalls, 0, 'collapsed decisionRow must not call mdBody');
  assert.ok(collapsedHtml.includes('<div class="xp-b"></div>'));

  X.add('ask:42');
  const expandedHtml = ctx._decisionRow(ask);
  assert.equal(mdBodyCalls, 2, 'expanded decisionRow must render body + recommendation via mdBody');
  assert.ok(expandedHtml.includes('<md>## Big markdown'));
  assert.ok(expandedHtml.includes('<md>**Option A**</md>'));
}

// 3. Verify renderNeeds skips closed decisionRow rendering when 'decisions' group is collapsed.
assert.ok(
  page.includes("X.has('decisions')") && page.includes("key === 'decisions' || key.startsWith('ask:')"),
  'decisions group must lazily render rows and re-render on expand'
);

// 4. Verify renderChat skips forced layout reads (scrollTop, chatHold, putKeep, chatPin) when chatInner HTML is unchanged.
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

  // Initial render populates chatInner & performs layout/pinning once.
  ctx._renderChat('open');
  assert.equal(putKeepCalls, 1);
  assert.ok(chatPinCalls >= 1);
  const readsAfterOpen = scrollTopReads;
  const holdAfterOpen = chatHoldCalls;
  const pinAfterOpen = chatPinCalls;

  // Subsequent 3s ticks with unchanged chatInner & focused composer must do ZERO forced layout reads!
  ctx._renderChat();
  ctx._renderChat();
  assert.equal(putKeepCalls, 1, 'unchanged renderChat must not call putKeep');
  assert.equal(scrollTopReads, readsAfterOpen, 'unchanged renderChat must not read scrollTop');
  assert.equal(chatHoldCalls, holdAfterOpen, 'unchanged renderChat must not call chatHold');
  assert.equal(chatPinCalls, pinAfterOpen, 'unchanged renderChat must not call chatPin');
}

// 5. Verify cached Intl formatters and autoGrow fast-path.
{
  const ctx = {
    Intl, Date, Math,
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
    value: 'a',
    scrollHeight: 38,
    style: {
      _h: '',
      get height() { return this._h; },
      set height(v) { sets.push(v); this._h = v; },
    },
  };
  ctx._autoGrow(ta);
  assert.deepEqual(sets, ['auto', '40px']);
  sets.length = 0;
  // Appending on same line must NOT reset height to 'auto' or rewrite identical height!
  ta.value = 'ab';
  ctx._autoGrow(ta);
  assert.deepEqual(sets, [], 'single-line append must not thrash height to auto');
  // Deleting text must reset to 'auto' so textarea shrinks cleanly.
  ta.value = 'a';
  ctx._autoGrow(ta);
  assert.deepEqual(sets, ['auto', '40px']);
}

// 6. Verify connectSse requests hb=1 and handles event: tick without calling applySnapshot/renderAll.
{
  const listeners = {};
  let openedUrl = '';
  let applyCalls = 0;
  let renderConnCalls = 0;
  let clockBadgeCalls = 0;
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
    SNAP: { server_time: '2026-12-01T10:00:00Z', hostname: 'raptor' },
    SNAP_AT: 0,
    UI: { tab: 'now', seg: {} },
    PEER_OPEN: null,
    PEER_MODE: 'overview',
    CHAT: {},
    CHAT_PEER: null,
    PANES: {},
    cap: () => true,
    applySnapshot: () => { applyCalls++; },
    renderConn: () => { renderConnCalls++; },
    updateClockBadge: () => { clockBadgeCalls++; },
    clearTimeout, setTimeout, Date, JSON,
  };
  const sseCode = cut('let ES = null, ES_RETRY = 0;', 'function disconnectSse()');
  vm.runInNewContext(sseCode + '\nglobalThis._connectSse = connectSse; globalThis._getState = () => ({ CONN, SNAP_AT, server_time: SNAP.server_time });', ctx);

  ctx._connectSse();
  assert.equal(openedUrl, '/api/stream?slim=1&hb=1');
  assert.equal(typeof listeners.tick, 'function', 'connectSse must attach tick listener');

  listeners.tick({ data: JSON.stringify({ server_time: '2026-12-01T10:00:03Z' }) });
  const st = ctx._getState();
  assert.equal(st.CONN, 'live');
  assert.ok(st.SNAP_AT > 0);
  assert.equal(st.server_time, '2026-12-01T10:00:03Z');
  assert.equal(applyCalls, 0, 'tick event must not trigger full applySnapshot');
  assert.equal(clockBadgeCalls, 1, 'tick event must refresh clockBadge on #now');
  assert.equal(renderConnCalls, 1, 'tick event must refresh connection indicator');
}

console.log('Dashboard 3s tick perf regression checks passed');
