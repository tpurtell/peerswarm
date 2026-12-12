// Item #247 (TJ #9057): in a chat thread, what PeerSwarm sent in the operator's name (job alerts, relayed decisions,
// burst and scheduling notes) looks different from what the operator typed. The page's own renderChat is run here on
// messages shaped as GET /api/operator/chat returns them.
// TJ #20486: a system message is drawn closed, as its tag and one line, with a button that opens it; what was opened
// is kept by message id. What the operator typed and what a coordinator wrote are never closed.
//   node tests/dashboard_chat_system.mjs
import assert from 'node:assert/strict';
import { readFileSync } from 'node:fs';
import vm from 'node:vm';

const page = readFileSync(new URL('../src/dashboard.html', import.meta.url), 'utf8');
const cut = (start, end) => {
  const a = page.indexOf(start), b = page.indexOf(end, a + start.length);
  assert.ok(a >= 0 && b > a, `page part not found: ${start}`);
  return page.slice(a, b);
};

// One thread with codex, as the server sends it. `system` is present (true) only on messages from "operator" that
// the operator did not type; the server leaves it out otherwise.
const at = (n) => `2026-12-03T10:${String(n).padStart(2, '0')}:00Z`;
const base = { priority: 'high', subject: '', delivered_at: at(59), read_at: null, item_id: null, ask_id: null, artifact_path: null, reply_to: null };
const MESSAGES = [
  { ...base, id: 9041, from: 'operator', to: 'codex', kind: 'chat', body: 'Is the fidelity gate rerun queued?', created_at: at(1) },
  { ...base, id: 9044, from: 'codex', to: 'operator', kind: 'chat', body: 'Yes, **queued** behind the build lock.', created_at: at(2) },
  { ...base, id: 9047, from: 'operator', to: 'codex', kind: 'alert', system: true, subject: "Durable job #4299 'ergo178-fidelity-consumer-gate' FAILED (exit=101)",
    body: "Durable job #4299 'ergo178-fidelity-consumer-gate' FAILED (exit=101)\n\nLog: `data/2026/12/03/job-ergo178.log`", created_at: at(3) },
  { ...base, id: 9050, from: 'operator', to: 'codex', kind: 'decision', system: true, subject: 'Operator decision (#93): #213 chat artifacts', body: 'Operator decision (#93): #213 chat artifacts\n\nShip on tests.', created_at: at(4) },
  { ...base, id: 9052, from: 'operator', to: 'codex', kind: 'assign', system: true, subject: 'Burst mode for codex: raise concurrency', body: 'Burst mode for codex: raise concurrency (12 ready candidates).', created_at: at(5) },
  { ...base, id: 9054, from: 'operator', to: 'all', kind: 'status', system: true, body: 'Policy & tooling live: self-serve GPU locks.', created_at: at(6) },
  { ...base, id: 9055, from: 'operator', to: 'codex', kind: 'chat', system: true, body: 'Scheduled check-in: anything blocked?', created_at: at(7) },
  { ...base, id: 9056, from: 'operator', to: 'all', kind: 'chat', body: 'Everyone: hold merges for ten minutes.', created_at: at(8) },
  { ...base, id: 9057, from: 'operator', to: 'codex', kind: 'chat', body: 'Thanks. <b>Go ahead</b>.', created_at: at(9) },
];

function draw(messages, open = messages.map(m => String(m.id))) {   // open: the system messages the reader has opened (all of them unless given)
  const HTML_CACHE = {};
  const ctx = {
    SNAP: { peers: [{ id: 'codex', role: 'peer', status: 'busy' }], operator_chat: { threads: { codex: { last_message_id: messages.at(-1).id, unread: 0, awaiting_reply: false } } } },
    CHAT_PEER: 'codex', CHAT: { codex: { _last: messages.at(-1).id } }, DRAFTS: {}, HTML_CACHE, C1: {},
    $: (id) => (id === 'chatBody' ? { scrollTop: 0 } : id === 'chatBar' ? {} : null),
    put: (id, html) => { HTML_CACHE[id] = html; return true; }, putKeep: (id, html) => { HTML_CACHE[id] = html; return true; },
    pvar: (id) => `var(--p-${id})`, esc: (s) => String(s ?? '').replace(/&/g, '&amp;').replace(/</g, '&lt;').replace(/>/g, '&gt;').replace(/"/g, '&quot;'),
    cap: () => true, loadChat() {}, chatNewId: () => null, chatThread: () => ({ messages, asks: [], summary: null, partial: false }),
    ms2: (s) => Date.parse(s), fmtDay: () => 'Thu, Dec 3', clock: (s) => s.slice(11, 16),
    chatBodyRenderer: () => (body, typed) => (typed ? `<div class="bub-t">${ctx.esc(body)}</div>` : `<div class="doc msg bub-md">${ctx.esc(body)}</div>`),   // the two shapes msgBody makes: typed text, or Markdown
    ctxBody: (_m, b) => b, attBody: (m) => m.body, attStrip: () => '', ctxRow: () => '', chip: () => '', fmtRefs: (s) => ctx.esc(s), askAnswer: () => '', mdLine: (s) => s, aiTag: () => '',
    artAttached: () => '', peerOf: () => ({ id: 'codex', status: 'busy' }), streamState: () => ({ follow: true }), chatKey: () => 'chat:codex', chatHold: () => [], chatPin: () => ({ follow: true }),
    chatRestore: () => true, setScroll() {}, typingIn: () => true, isUnlocked: () => true, renderTray() {}, Array, Date, String,
    SYS_OPEN: new Set(open), mdPlain: (t) => String(t ?? '').replace(/\*\*|`/g, ''),
  };
  vm.runInNewContext(cut('function sysLine(m) {', 'function sysToggle(') + cut('function renderChat(toEnd) {', '// ---------- Context:') + '\nrenderChat("open");', ctx);
  const out = new Map();
  for (const part of HTML_CACHE.chatInner.split(/(?=<div class="bub )/)) {   // one piece for each bubble
    const m = /^<div class="(bub [^"]*)" data-mid="(\d+)"[^>]*>([\s\S]*)$/.exec(part); if (!m) continue;
    const foot = /<div class="bub-m">([^<]*)<\/div>/.exec(m[3]);
    out.set(Number(m[2]), { cls: m[1], inner: m[3], foot: foot ? foot[1] : null });
  }
  return out;
}
const ctxEsc = (s) => String(s ?? '').replace(/&/g, '&amp;').replace(/</g, '&lt;').replace(/>/g, '&gt;').replace(/"/g, '&quot;');
const tagOf = (b) => { const m = /<(div|span) class="bub-w">([\s\S]*?)<\/\1>/.exec(b.inner); return m ? m[2].replace(/<svg[\s\S]*?<\/svg>/, '').trim() : null; };

// ---- 1. Each kind of message ----
{
  const b = draw(MESSAGES);
  assert.equal(b.size, MESSAGES.length, 'every message is drawn');

  // what the operator typed: the blue bubble, exactly as before
  for (const id of [9041, 9057]) {
    assert.equal(b.get(id).cls, 'bub me', `#${id} is the operator's own`);
    assert.equal(tagOf(b.get(id)), null, 'no tag');
    assert.ok(b.get(id).inner.includes('<div class="bub-t">'), 'drawn as typed text');
  }
  assert.ok(b.get(9057).inner.includes('&lt;b&gt;Go ahead&lt;/b&gt;'), 'typed text is still escaped');
  assert.equal(b.get(9056).cls, 'bub me'); assert.equal(tagOf(b.get(9056)), 'to everyone', 'a broadcast the operator typed keeps its note');

  // a coordinator's reply: unchanged
  assert.equal(b.get(9044).cls, 'bub them'); assert.equal(tagOf(b.get(9044)), 'codex');
  assert.ok(b.get(9044).inner.includes('doc msg bub-md'));

  // sent by PeerSwarm in the operator's name: on the same side, marked, tagged with what it is
  const want = { 9047: 'System · alert', 9050: 'System · decision', 9052: 'System · assign', 9054: 'System · status · to everyone', 9055: 'System' };
  for (const [id, tag] of Object.entries(want)) {
    const x = b.get(Number(id));
    assert.equal(x.cls, 'bub me sys open', `#${id} is a system message (opened here)`);
    assert.equal(tagOf(x), tag, `#${id} says what it is`);
    assert.ok(x.inner.includes('<svg class="ic" aria-hidden="true"><use href="#i-gear"/></svg>'), 'with the small icon');
    assert.ok(x.inner.includes('doc msg bub-md') && !x.inner.includes('bub-t'), 'its text is Markdown the machine wrote, not typed text');
    assert.match(x.foot, /^10:\d\d · delivered$/, 'time and delivery state as on any message');
  }
  assert.ok(b.get(9047).inner.includes('<div style="font-weight:700">') === false, 'a subject the body already starts with is not repeated');

  // scrolling by: the blue bubbles are exactly the ones the operator typed
  const blue = [...b].filter(([, x]) => x.cls === 'bub me').map(([id]) => id);
  assert.deepEqual(blue, MESSAGES.filter(m => m.from === 'operator' && !m.system).map(m => m.id));
}

// ---- 1a. Item #700: automated alerts now come from "system", not in the operator's name ----
// The server sends them as from "system" with system: true. They are drawn exactly as the system messages above, are
// never the first new message from the other side, and never raise a toast.
{
  const fromSystem = [
    { ...base, id: 9101, from: 'codex', to: 'operator', kind: 'chat', body: 'On it.', created_at: at(1) },
    { ...base, id: 9102, from: 'system', to: 'codex', kind: 'alert', system: true, subject: "Durable job #4300 'gate' FAILED (exit=1)", body: "Durable job #4300 'gate' FAILED (exit=1)", created_at: at(2) },
    { ...base, id: 9103, from: 'system', to: 'codex', kind: 'request', system: true, body: 'Wake trigger fired: gpu0 free', created_at: at(3) },
    { ...base, id: 9104, from: 'codex', to: 'operator', kind: 'chat', body: 'Rerunning it.', created_at: at(4) },
  ];
  const b = draw(fromSystem);
  assert.equal(b.get(9102).cls, 'bub me sys open', 'a system alert is on the system side');
  assert.equal(tagOf(b.get(9102)), 'System · alert');
  assert.equal(tagOf(b.get(9103)), 'System · request');
  assert.ok(!b.get(9102).inner.includes('bub-t'), 'never drawn as typed text');
  const closed = draw(fromSystem, []);
  assert.equal(closed.get(9103).cls, 'bub me sys', 'closed until pressed, as any system message');
  assert.equal(closed.get(9101).cls, 'bub them');
  const newId = (mark) => vm.runInNewContext(cut('function chatNewId(peer, messages) {', 'function chatPlace(') + '\nchatNewId("codex", MSGS)', { CHAT_NEW: { codex: mark }, MSGS: fromSystem, Number });
  assert.equal(newId(9101), 9104, 'a system alert is not the first new message from the coordinator');
  assert.equal(newId(9100), 9101);
  // The page's own handler for a live chat event (review 2521): run it while another thread is open, with a toast spy.
  const handlerSrc = cut("es.addEventListener('chat', (e) => {", '  es.onerror = () => {').trim();
  const live = (msg, open = 'agy') => {
    const toasts = [], drawn = [];
    const es = { addEventListener: (name, fn) => { if (name === 'chat') es.chat = fn; } };
    vm.runInNewContext(handlerSrc, {
      es, CHAT: { codex: { messages: [], _last: 0 } }, CHAT_PEER: open, JSON, Array,
      renderChat: () => drawn.push('render'), markChatRead: () => drawn.push('read'), openChat() {},
      toast: (text, o) => toasts.push([text, o && o.action]), mdPlain: (t) => String(t ?? ''), mdFirst: (t) => String(t ?? '').split('\n')[0],
    });
    es.chat({ data: JSON.stringify({ peer: 'codex', message: msg }) });
    return { toasts, drawn };
  };
  const alertNow = live({ ...fromSystem[1] });
  assert.deepEqual(alertNow.toasts, [], 'a system alert in another thread raises no toast');
  const reply = live({ ...fromSystem[3] });
  assert.deepEqual(reply.toasts, [['codex: Rerunning it.', 'Open']], 'a coordinator reply in another thread still does');
  assert.deepEqual(live({ ...base, id: 9105, from: 'operator', to: 'codex', kind: 'chat', body: 'from another device', created_at: at(5) }).toasts, [], 'nor what the operator typed');
  assert.deepEqual(live({ ...fromSystem[1] }, 'codex'), { toasts: [], drawn: ['render', 'read'] }, 'in the open thread an alert is drawn, never toasted');
}

// ---- 1b. A system message is closed until its strip is pressed (TJ #20486) ----
{
  const SYS = [9047, 9050, 9052, 9054, 9055];
  const b = draw(MESSAGES, ['9050']);   // the reader has opened one
  assert.equal(b.size, MESSAGES.length);
  for (const id of SYS.filter(id => id !== 9050)) {
    const x = b.get(id), msg = MESSAGES.find(m => m.id === id);
    assert.equal(x.cls, 'bub me sys', `#${id} is closed`);
    const btn = /^\s*<button class="sys-h" data-act="sys-toggle" data-id="(\d+)" aria-expanded="false">([\s\S]*)<\/button>\s*<\/div>\s*$/.exec(x.inner);
    assert.ok(btn, `#${id}: the whole of a closed message is one button, marked as not expanded`);
    assert.equal(Number(btn[1]), id);
    assert.ok(!/<(div|a|button)\b/.test(btn[2]), 'only text and icons inside the button');
    assert.ok(tagOf(x).startsWith('System'), 'the tag stays');
    assert.ok(btn[2].includes('<span class="sys-tm">10:'), 'with the time');
    assert.ok(btn[2].includes('<svg class="ic"><use href="#i-chev"/></svg>'), 'and the arrow');
    const line = /<span class="sys-l">([^<]*)<\/span>/.exec(btn[2]);
    assert.ok(line && line[1], 'and one line');
    assert.ok(!line[1].includes('\n') && !/[`*]/.test(line[1]), 'one line, without the Markdown marks');
    assert.ok(msg.body.replace(/[`*]/g, '').startsWith(line[1].replace(/&#39;|&quot;|&amp;/g, m => ({ '&#39;': "'", '&quot;': '"', '&amp;': '&' }[m]))) || line[1] === ctxEsc(msg.subject), 'the subject, or the first line of the text');
    assert.ok(!x.inner.includes('doc msg') && !x.inner.includes('sys-b') && x.foot === null, 'its text is not drawn');
  }
  assert.ok(b.get(9047).inner.includes('<span class="sys-l">Durable job #4299 &#39;ergo178-fidelity-consumer-gate&#39; FAILED (exit=101)</span>') || b.get(9047).inner.includes("<span class=\"sys-l\">Durable job #4299 'ergo178-fidelity-consumer-gate' FAILED (exit=101)</span>"), 'the line is the subject');
  // the opened one: the same button, marked expanded and tied to its text; the line and the time are in the text now
  const o = b.get(9050);
  assert.equal(o.cls, 'bub me sys open');
  assert.match(o.inner, /^\s*<button class="sys-h" data-act="sys-toggle" data-id="9050" aria-expanded="true" aria-controls="sysb-9050">/);
  assert.ok(!o.inner.includes('sys-l') && !o.inner.includes('sys-tm'));
  assert.match(o.inner, /<\/button>\s*<div class="sys-b" id="sysb-9050">[\s\S]*doc msg bub-md[\s\S]*<div class="bub-m">10:04 · delivered<\/div><\/div><\/div>\s*$/);
  // nothing else is ever closed
  for (const id of MESSAGES.map(m => m.id).filter(id => !SYS.includes(id))) {
    const x = b.get(id);
    assert.ok(!x.cls.includes('sys') && !x.inner.includes('sys-h') && x.foot, `#${id} is drawn in full`);
    assert.ok(x.inner.includes('bub-t') || x.inner.includes('doc msg'), 'with its text');
  }
  // closed by default; a line with Markdown marks, a heading or a list mark is cleaned; no text at all still draws
  const odd = draw([
    { ...base, id: 1, from: 'operator', to: 'codex', kind: 'alert', system: true, body: '\n\n### Action Required (`codex`: **launch 2** now)\n- more', created_at: at(1) },
    { ...base, id: 2, from: 'operator', to: 'codex', kind: 'alert', system: true, body: '- <b>first</b> point\nsecond', created_at: at(2) },
    { ...base, id: 3, from: 'operator', to: 'codex', kind: 'alert', system: true, body: '', created_at: at(3) },
    { ...base, id: 4, from: 'codex', to: 'operator', kind: 'status', body: 'a status from a coordinator\nstays open', created_at: at(4) },
  ], []);
  assert.ok(odd.get(1).inner.includes('<span class="sys-l">Action Required (codex: launch 2 now)</span>'));
  assert.ok(odd.get(2).inner.includes('<span class="sys-l">&lt;b&gt;first&lt;/b&gt; point</span>'), 'escaped');
  assert.ok(odd.get(3).inner.includes('<span class="sys-l"></span>') && odd.get(3).cls === 'bub me sys');
  assert.ok(odd.get(4).cls === 'bub them' && odd.get(4).inner.includes('doc msg') && !odd.get(4).inner.includes('sys-h'));
  // the page: what is opened is kept in this browser, the action is wired, and the press keeps the keyboard on the button
  // what was saved is read with care: anything but a list counts as nothing opened, and never stops the page
  const read = (saved) => vm.runInNewContext(cut('const SYS_OPEN = new Set(', '\n') + '\n[...SYS_OPEN]', { LS: { get: (k, d) => (k === 'ps_sys_open' ? saved : d) }, Array, String });
  assert.deepEqual([...read([20488, '7'])], ['20488', '7']);
  for (const bad of [null, 'x', { a: 1 }, 5, true]) assert.deepEqual([...read(bad)], []);
  // a message without an id is looked up under the same key its button sends
  const noId = draw([{ ...base, id: 5, from: 'operator', to: 'codex', kind: 'alert', system: true, body: 'has an id', created_at: at(1) }], ['']);
  assert.equal(noId.get(5).cls, 'bub me sys');
  assert.match(cut('if (sys) {', 'return sep +'), /const mid = String\(m\.id \?\? ''\), open = SYS_OPEN\.has\(mid\)/);
  assert.match(page, /LS\.set\('ps_sys_open', \[\.\.\.SYS_OPEN\]\.slice\(-300\)\);/);
  assert.match(page, /'sys-toggle'\(d\) \{ sysToggle\(d\.id\); \},/);
}

// ---- 1c. Pressing the strip: the page's own sysToggle, run on a small model of the thread box (review 2214) ----
// Every bubble is a row of the box: a closed system message 50 px, an open one 250 px, any other 100 px; the box shows
// 400 px. renderChat here redraws that model from SYS_OPEN, as the real one redraws the thread from it.
{
  function box(kinds, { open = [], scrollTop = null, follow = true } = {}) {
    const saved = [], state = { follow, top: 0, held: null }, focused = [];
    const SYS_OPEN = new Set(open);
    let rows = [], total = 0;
    const cb = {
      clientHeight: 400, scrollTop: 0, get scrollHeight() { return total; },
      getBoundingClientRect: () => ({ top: 60 }),
      querySelectorAll: (sel) => (sel === '.bub.sys' ? rows.filter(r => r.sys) : rows).map(r => r.el),
    };
    const clamp = () => { cb.scrollTop = Math.max(0, Math.min(cb.scrollTop, Math.max(0, total - cb.clientHeight))); };
    const layout = () => {
      let y = 0;
      rows = kinds.map((k, i) => {
        const id = String(100 + i), sys = k === 's', isOpen = sys && SYS_OPEN.has(id), h = sys ? (isOpen ? 250 : 50) : 100, top = y; y += h;
        const head = { expanded: String(isOpen), focus: (o) => focused.push([id, o]) };
        return { id, sys, top, h, head, el: { dataset: { mid: id }, getBoundingClientRect: () => ({ top: 60 + top - cb.scrollTop, bottom: 60 + top + h - cb.scrollTop }), querySelector: (q) => (q === '.sys-h' && sys ? head : null) } };
      });
      total = y; clamp();   // a box that got shorter cannot stay scrolled past its end
    };
    const ctx = {
      SYS_OPEN, LS: { set: (k, v) => saved.push([k, v]) }, $: (id) => (id === 'chatBody' ? cb : null), String, Math,
      streamState: () => state, chatKey: () => 'chat:codex',
      renderChat: () => { layout(); if (state.follow) cb.scrollTop = Math.max(0, total - cb.clientHeight); },   // a pinned thread goes to its end on a redraw
      setScroll: (el, top) => { el.scrollTop = top; clamp(); }, endGap: (el) => el.scrollHeight - el.scrollTop - el.clientHeight,
      chatPin: (on) => { if (on != null) state.follow = on; if (state.follow) cb.scrollTop = Math.max(0, total - cb.clientHeight); return state; },
      chatHold: () => [['held', cb.scrollTop]],
    };
    layout(); cb.scrollTop = scrollTop == null ? Math.max(0, total - cb.clientHeight) : scrollTop; clamp();
    vm.runInNewContext(cut('function sysToggle(', 'function chatThread(peer) {') + '\nthis.sysToggle = sysToggle;', ctx);
    const row = (id) => rows.find(r => r.id === String(id));
    return { toggle: (id) => ctx.sysToggle(id), at: (id) => row(id).top - cb.scrollTop, head: (id) => row(id).head, gap: () => total - cb.scrollTop - cb.clientHeight, cb, state, saved, focused, SYS_OPEN };
  }
  // A pinned thread; the message pressed is 300 px below the top of the view and opening it adds 200 px. Going to the
  // end would leave its strip in view 200 px higher: it must not move.
  {
    const t = box(['c', 'c', 'c', 'c', 'c', 'c', 's', 's']);   // 700 px: the view shows 300..700, #106 at 600 and #107 at 650
    assert.equal(t.gap(), 0); assert.equal(t.at(106), 300);
    t.toggle(106);
    assert.equal(t.head(106).expanded, 'true', 'it is open (aria-expanded)');
    assert.equal(t.at(106), 300, 'its strip is where it was pressed');
    assert.equal(t.gap(), 200, 'the thread grew below the view');
    assert.equal(t.state.follow, false, 'and is no longer pinned: the reader is reading this message');
    assert.deepEqual(t.state.held, [['held', t.cb.scrollTop]], 'the place is kept for the next redraw');
    assert.equal(t.state.top, t.cb.scrollTop);
    assert.equal(JSON.stringify(t.saved.at(-1)), JSON.stringify(['ps_sys_open', ['106']]));
    assert.equal(JSON.stringify(t.focused.at(-1)), JSON.stringify(['106', { preventScroll: true }]), 'the keyboard is on the new button, without a scroll');
    // closing it again: the strip still does not move, the view is at the end again, and the thread is pinned again
    t.toggle(106);
    assert.equal(t.head(106).expanded, 'false'); assert.equal(t.at(106), 300); assert.equal(t.gap(), 0);
    assert.equal(t.state.follow, true, 'pinned again only because the view is at the end');
    assert.equal(JSON.stringify(t.saved.at(-1)), JSON.stringify(['ps_sys_open', []])); assert.deepEqual(t.focused.at(-1)[0], '106');
  }
  // The newest message of a pinned thread: it opens downwards, the strip stays, the thread is not pinned.
  {
    const t = box(['c', 'c', 'c', 'c', 'c', 'c', 's', 's']);
    t.toggle(107);
    assert.equal(t.at(107), 350); assert.equal(t.gap(), 200); assert.equal(t.state.follow, false); assert.equal(t.head(107).expanded, 'true');
  }
  // Reading back in the middle of a thread, not pinned: opening and closing never move the strip or pin the thread.
  {
    const t = box(['c', 's', 'c', 'c', 's', 'c', 'c', 'c', 'c', 'c'], { scrollTop: 100, follow: false });   // #104 at 350, 250 px into the view
    assert.equal(t.at(104), 250);
    t.toggle(104); assert.equal(t.at(104), 250); assert.equal(t.state.follow, false); assert.equal(t.head(104).expanded, 'true');
    t.toggle(104); assert.equal(t.at(104), 250); assert.equal(t.state.follow, false); assert.equal(t.head(104).expanded, 'false');
    // one above the view was open; closing the one in view still keeps its place
    const u = box(['c', 's', 'c', 'c', 's', 'c', 'c', 'c', 'c', 'c'], { open: ['101'], scrollTop: 300, follow: false });
    assert.equal(u.at(104), 250); u.toggle(104); assert.equal(u.at(104), 250); assert.equal(JSON.stringify(u.saved.at(-1)), JSON.stringify(['ps_sys_open', ['101', '104']]));
  }
  // A message closed at the end of a thread too short to keep its place: the box clamps, and the thread is pinned.
  {
    const t = box(['c', 'c', 'c', 's'], { open: ['103'], follow: false });   // 550 px, the view at its end (150..550)
    t.toggle(103);
    assert.equal(t.cb.scrollHeight, 350); assert.equal(t.cb.scrollTop, 0); assert.equal(t.state.follow, true);
  }
  // an id that is not in the thread changes what is saved and nothing else
  { const t = box(['c', 's']); const top = t.cb.scrollTop; t.toggle(999); assert.equal(t.cb.scrollTop, top); assert.equal(t.focused.length, 0); }
}

// ---- 2. Only the server's flag decides, and only for the operator's side ----
{
  const odd = draw([
    { ...base, id: 1, from: 'operator', to: 'codex', kind: 'alert', body: 'an older server sends no flag', created_at: at(1) },
    { ...base, id: 2, from: 'operator', to: 'codex', kind: 'chat', system: false, body: 'typed', created_at: at(2) },
    { ...base, id: 3, from: 'operator', to: 'codex', kind: 'chat', system: 'true', body: 'not the boolean', created_at: at(3) },
    { ...base, id: 4, from: 'codex', to: 'operator', kind: 'alert', system: true, body: 'a coordinator is never a system message', created_at: at(4) },
    { ...base, id: 5, from: 'operator', to: 'codex', kind: '<img src=x>', system: true, body: 'kind is escaped', created_at: at(5) },
  ]);
  assert.deepEqual([1, 2, 3, 4].map(id => odd.get(id).cls), ['bub me', 'bub me', 'bub me', 'bub them']);
  assert.equal(tagOf(odd.get(4)), 'codex · alert');
  assert.ok(odd.get(5).inner.includes('System · &lt;img src=x&gt;') && !odd.get(5).inner.includes('<img'));
  // the server's side of it
  const rs = (name) => readFileSync(new URL(`../src/${name}`, import.meta.url), 'utf8');
  assert.ok(rs('operator.rs').includes('from_peer == "operator" && !client_id.is_some_and(|c| c.starts_with("c-"))'), 'typed in the dashboard = a client id that starts with c-');
  assert.ok(rs('operator.rs').includes('system: is_system_message(&m.from_peer, m.client_id.as_deref()),'), 'the thread as loaded');
  assert.ok(rs('server.rs').includes('"system": system,') && rs('server.rs').includes('operator::is_system_message(&from, client_id.as_deref())'), 'and a message that arrives live');
  assert.match(page, /client_id: 'c-' \+ Date\.now\(\)\.toString\(36\)/, 'the page sends that client id with what the operator types');
}

// ---- 3. The look: muted and dashed, from theme colours only, so it holds in light and dark; no size of its own ----
{
  const rules = [...page.matchAll(/^  (\.bub\.me\.sys[^{]*)\{([^}]*)\}/gm)].map(m => [m[1].trim(), m[2].trim()]);
  const main = rules.find(([sel]) => sel === '.bub.me.sys');
  assert.ok(main, 'the rule exists');
  assert.match(main[1], /background: var\(--surf2\);/); assert.match(main[1], /color: var\(--tx2\);/); assert.match(main[1], /border: 1px dashed var\(--line2\);/);
  assert.match(main[1], /font-size: 14px;/, 'a little smaller than the 15.5px of a typed message');
  for (const [sel, body] of rules) {
    assert.ok(!/#[0-9a-fA-F]{3,8}\b|rgba?\(/.test(body), `${sel}: no fixed colour, only theme colours`);
    assert.ok(!/(^|[\s;])(max-)?width:\s*\d+(px|%)/.test(body.replace(/\.ic[^}]*/, '')) || sel.endsWith('.ic'), `${sel}: no width of its own, so it fits a phone like any bubble`);
  }
  assert.match(page, /\.bub \{ max-width: 86%;[^}]*overflow-wrap: anywhere;/, 'the width every bubble has');
  // the blue bubble's own rules for links and code would be unreadable on the muted background: both are set again
  assert.ok(rules.some(([sel]) => sel === '.bub.me.sys a') && rules.some(([sel]) => sel.includes('.bub.me.sys .doc.msg code')));
  assert.ok(page.indexOf('.bub.me.sys {') > page.indexOf('.bub.me { align-self: flex-end; background: #0369a1;'), 'after the blue rule, so it wins');
  // every colour it uses is defined for dark, for light by system setting, and for light by choice
  for (const tok of ['--surf', '--surf2', '--line2', '--tx2', '--tx3', '--accent']) {
    const defs = page.match(new RegExp(`${tok}: [^;]+;`, 'g')) || [];
    assert.ok(defs.length >= 3, `${tok} is set in each theme (${defs.length})`);
  }
  assert.match(page, /\.bub\.me \{ align-self: flex-end; background: #0369a1; color: #fff; border-bottom-right-radius: 5px; \}/, "the operator's own bubble is untouched");
  assert.match(page, /\.bub\.them \{ align-self: flex-start; background: var\(--surf\); border: 1px solid var\(--line\);/, "and so is a coordinator's");
}

console.log('dashboard_chat_system: ok');
