// The question box on the item page (Item #165). Runs the page's own functions in node:vm with example data and a
// fake fetch. No model, key or server is used.
import assert from 'node:assert/strict';
import { readFileSync } from 'node:fs';
import vm from 'node:vm';
import { webcrypto } from 'node:crypto';   // the browser's crypto. Not every Node has it as a global (Node 18 does not), so it is imported

const page = readFileSync(new URL('../src/dashboard.html', import.meta.url), 'utf8');
function cut(a, b) { const s = page.indexOf(a), e = page.indexOf(b, s); assert.ok(s >= 0 && e > s, `anchor not found: ${a} .. ${b}`); return page.slice(s, e); }

class El {
  constructor(id = '') { this.id = id; this.children = []; this.dataset = {}; this.parent = null; this._html = ''; this.textContent = ''; this.hidden = false; this.disabled = false; this.attrs = {}; this.value = ''; this.classList = { toggle() {}, add() {}, remove() {} }; }
  set innerHTML(v) { this._html = v; } get innerHTML() { return this._html; }
  get firstChild() { return this.children[0] || null; } get nextSibling() { const p = this.parent; return p ? p.children[p.children.indexOf(this) + 1] || null : null; }
  get isConnected() { return !!this.parent; }
  insertBefore(el, at) { if (el.parent) el.parent.children.splice(el.parent.children.indexOf(el), 1); el.parent = this; this.children.splice(at ? this.children.indexOf(at) : this.children.length, 0, el); }
  replaceWith(el) { const p = this.parent, i = p.children.indexOf(this); p.children[i] = el; el.parent = p; this.parent = null; }
  remove() { if (this.parent) this.parent.children.splice(this.parent.children.indexOf(this), 1); this.parent = null; }
  contains() { return false; } closest() { return null; } querySelector() { return null; } querySelectorAll() { return []; }
  setAttribute(k, v) { this.attrs[k] = v; } getBoundingClientRect() { return { top: 0, bottom: 0 }; } get offsetHeight() { return 0; } focus() { El.focused = this; } scrollIntoView() {}
}
const tick = () => new Promise(r => setImmediate(r));
const ID = /^[0-9]{13}-[0-9a-f]{32}$/;
function sent(c) { // one request's body: its ID is checked and taken off, and the rest is returned as text to compare
  const { request_id, ...rest } = c.body;
  assert.match(String(request_id), ID, 'the request has an ID in the agreed form');
  assert.ok(Math.abs(Number(request_id.slice(0, 13)) - Date.now()) < 60000, 'whose time is now');
  return JSON.stringify(rest);
}
const esc = (s) => String(s ?? '').replace(/[&<>"']/g, c => ({ '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;' }[c]));

function world({ questions = true, crypto = webcrypto } = {}) {
  const els = {}, on = {}, calls = { fetch: [], ls: [], store: [], auth: 0, status: 0, openRef: [], goTo: [], history: [], timers: [], cleared: [], ext: 0, lock: 0 };
  const made = new Set();   // ids that exist: the fake page only has what was drawn
  const $ = (id) => { if (id.startsWith('itQa') && id !== 'itQa' && !made.has(id)) return null; return els[id] || (els[id] = new El(id)); };
  $('modalContent'); Object.defineProperty(els.modalContent, 'parentElement', { get() { return $('scroller'); } });
  const ctx = {
    SNAP: { capabilities: questions ? ['questions.item'] : [], items: [{ id: 7, title: 'Example item', status: 'in_progress', updated_at: '2026-01-02T10:00:00Z' }], operator_asks: [], reviews: [], merges: [], jobs: [], summaries: {} },
    DOC: null, AUTH: { gen: 0, legacy: false }, SHEETS: ['artifactModal'], C1: {}, CI: {}, CHEV: '', calls, $, on, X: new Set(), El,
    LS: { get: () => null, set: (k, v) => calls.ls.push([k, JSON.stringify(v)]) },
    localStorage: { setItem: (k, v) => calls.store.push(['local', k, v]), getItem: () => null, removeItem() {} }, sessionStorage: { setItem: (k, v) => calls.store.push(['session', k, v]), getItem: () => null, removeItem() {} },
    window: { addEventListener() {} },
    document: { activeElement: null, body: { classList: { remove() {} } }, hidden: false, addEventListener: (t, f) => { const before = on[t]; on[t] = before ? (e) => { before(e); f(e); } : f; }, createElement: () => new El(), contains: () => false },
    history: { state: null, replaceState: (...a) => calls.history.push(a) }, location: { hash: '' }, CSS: { escape: (s) => s },
    esc, ms: (s) => { const t = Date.parse(s); return isNaN(t) ? null : t; },
    mdPlain: (s) => String(s ?? ''), mdBody: (s) => `<md>${esc(s)}</md>`, mdLine: (s) => esc(s), fmtRefs: (s) => esc(s),
    extHtml: (s) => { calls.ext++; return `<p>${esc(s)}</p>`; },                    // the real one is the outside-text Markdown viewer; here it only escapes, which is what matters for these checks
    agoWords: () => '1m ago', ago: () => '1m', clock: () => '10:00', fmtDay: () => 'Fri, Jan 2', fmtTok: (n) => String(n), urlHost: (u) => new URL(u).host,
    tag: (t) => `<tag>${esc(t)}</tag>`, pn: (p) => `<pn>${esc(p)}</pn>`, pvar: () => 'c', stPill: (k, s) => `<pill>${s}</pill>`, st: (k, s) => ['neu', s], chip: (k, id) => `<chip>${k} ${id}</chip>`,
    ctxChipHtml: (r) => `<chip data-act="ref">${r.kind} ${r.id}</chip>`, aboutBtn: () => '', aiMark: () => '', smNorm: () => null, getSummary: () => null,
    discKey: (r) => String(r.origin || 'chat') + ':' + r.id, discPeer: () => '', ctxBody: (r, b) => b, attBody: (r) => r.body, attStrip: () => '',
    blockersOf: () => [], blocksOf: () => [], isLinkArtifact: () => false, linkArtifactRow: () => '', markTableOverflow() {},
    reviewRow: (r) => `<review ${r.id}>`, jobRow: (r) => `<job ${r.id}>`, mergeRow: (r) => `<merge ${r.id}>`,
    refInfo: (type, id) => ({ found: type === 'ask' && String(id) === '5' }),
    ghUrl: (e) => { try { const u = new URL(String(e.url || '')); return u.protocol === 'https:' && u.hostname === 'github.com' ? u.href : ''; } catch { return ''; } },
    openRef: (k, id) => calls.openRef.push([k, id]), tokenForRequests: () => '', authRequired: (whole) => { calls.auth++; calls.authArg = whole; }, loadAuthStatus: async () => { calls.status++; },
    EPOCH_KEY: 'k', updateAuthBar() {}, serverLock: () => { calls.lock++; return new Promise(() => {}); },   // the logout request is held open: it never answers
    renderDoc() {}, openSheet() {}, cap: (n) => ctx.SNAP.capabilities.includes(n) || n === 'item.detail', showItem() {},
    api: async () => ({ ok: true, json: async () => ctx.detail }),
    fetch: (url, opts) => { let done; const p = new Promise((res, rej) => { done = { res, rej }; }); const c = { url, opts, body: JSON.parse(opts.body), answer: (status, d) => done.res({ status, json: async () => { if (d === undefined) throw new Error('not JSON'); return d; } }), drop: () => done.rej(new Error('network')) };
      opts.signal.addEventListener('abort', () => { c.aborted = true; if (!ctx.deafToStop) done.rej(new Error('aborted')); }); calls.fetch.push(c); return p; },   // deafToStop: a browser whose request finishes although it was told to stop
    setTimeout: (fn, n) => { calls.timers.push([fn, n]); return calls.timers.length; }, clearTimeout: (id) => { calls.cleared.push(id); },
    crypto, AbortController, Date, Math, Number, String, Array, Object, Set, Map, JSON, Promise, Element: El, URL, encodeURIComponent, decodeURIComponent,
  };
  vm.runInNewContext(cut('const ITEM_TABS = [', '// ---------- GitHub Inbound (contract 9.9') + '\n' + cut('function openDoc(d) {', 'function openDetail(') + '\n' + cut('function hideSheet(id) {', 'function closeSheet(') + '\n' + cut('async function lockAll() {', 'function openSettings(msg') +
    '\nObject.assign(globalThis, { openItem, itemSetTab, itemPanelShell, itemPaint, itemSync, qaPaint, qaSend, qaStop, qaClearAll, qaLeave, qaState, qaSourceTarget, qaAnswerHtml, qaFailure, qaOpenSource, openDoc, hideSheet, docLive, lockAll, qaGen: () => QA_GEN });',
    Object.assign(ctx, { PEER_OPEN: null, CHAT_PEER: null, CHAT_BODY_CACHE: null, LAST_FOCUS: null, sessStop() {}, readClosed() {}, termClosed() {} }));
  // the fake page: drawing the box's shell makes its parts exist
  const box = $('itQa'); let html = ''; Object.defineProperty(box, 'innerHTML', { get: () => html, set: (v) => { html = v; for (const m of String(v).matchAll(/id="(itQa\w+)"/g)) made.add(m[1]); if (!v) { for (const id of [...made]) { made.delete(id); delete els[id]; } } } });
  ctx.act = (name, d = {}) => { const a = page.indexOf(`  '${name}'(`), b = page.indexOf('\n', a); assert.ok(a > 0, 'no action ' + name); ctx._d = d; return vm.runInNewContext(`({ ${page.slice(a, b).trim().replace(/,$/, '')} })['${name}'](_d)`, ctx); };
  ctx.type = (text) => { const t = $('itQaText'); t.value = text; on.input({ target: t }); };
  ctx.key = (o = {}) => { let stopped = 0; on.keydown(Object.assign({ target: $('itQaText'), key: 'Enter', shiftKey: false, isComposing: false, keyCode: 13, repeat: false, altKey: false, metaKey: false, ctrlKey: false, preventDefault() { stopped++; } }, o)); return stopped; };
  ctx.out = () => ($('itQaOut') ? $('itQaOut').innerHTML : '').replace(/&#39;/g, "'");   // apostrophes read as typed; everything else stays escaped
  return ctx;
}
const NOT = ['job logs and commands', 'review report files', 'other files', 'history events', 'screens'];
function detail() {
  return { item: { id: 7, title: 'Example item', status: 'in_progress', body: 'Example.', updated_at: '2026-01-02T10:00:00Z' }, comments: [],
    discussion: [1, 2, 3].map(i => ({ origin: 'comment', id: i, actor: 'claude', kind: 'comment', body: 'Note ' + i, created_at: `2026-01-01T00:0${i}:00Z` })),
    reviews: [{ id: 23, status: 'approved', round: 1, created_at: '2026-01-01T00:00:00Z' }], merges: [{ id: 4, status: 'merged', branch: 'work/x', created_at: '2026-01-01T00:00:00Z' }],
    jobs: [{ id: 111, name: 'example', status: 'running', started_at: '2026-01-01T00:00:00Z' }], artifacts: [], events: [], summaries: {} };
}
const answer = (o = {}) => Object.assign({ result: 'answered', answer: 'It passed. ⟦1⟧', model: 'deepseek/example-model', data_at: '2026-01-02T10:00:00Z', sources: [{ n: 1, kind: 'comment', id: 2, label: 'Comment by claude', at: '2026-01-01T00:02:00Z', url: null }], sources_removed: 0,
  coverage: { mode: 'all', complete: true, records_total: 9, read_in_full: 9, shown_in_part: 0, not_included: NOT }, cut_short: false, usage: { calls: 1, input_tokens: 10, output_tokens: 5 }, questions_left_this_hour: 17 }, o);
async function opened(o) { const w = world(o); w.detail = detail(); await w.openItem('7'); await tick(); return w; }
async function asked(w, text = 'Why is this in progress?') { w.act('qa-toggle'); w.type(text); w.act('qa-send'); return w.calls.fetch[w.calls.fetch.length - 1]; }

// 1. Off unless the server says "questions.item": then the page is exactly as before, and nothing can be sent.
{
  const off = await opened({ questions: false });
  assert.ok(!off.itemPanelShell('overview').includes('itQa'), 'no box in the page without the capability');
  assert.equal(off.itemPanelShell('overview'), '<section class="card itcard" id="itHead"></section><section class="card itcard" id="itAbout"></section><section class="card" id="itSecs"></section>', 'the Overview is the one from before #165');
  off.act('qa-toggle'); off.act('qa-send'); await off.qaSend(off.DOC, 'forced');
  assert.equal(off.calls.fetch.length, 0); assert.equal(off.DOC.qa, undefined);
  const w = await opened();
  assert.ok(w.itemPanelShell('overview').includes('<section class="card qabox" id="itQa"'));
  assert.ok(w.$('itQa').innerHTML.includes('data-act="qa-toggle"') && w.$('itQaBody').hidden, 'it starts as one closed row');
}

// 2. Opening and typing send nothing. The notice is there before anything can be sent. Ask is off for an empty question.
{
  const w = await opened();
  w.act('qa-toggle');
  const shell = w.$('itQa').innerHTML;
  assert.match(shell, /<div class="t3" id="itQaNote">This sends your question and text from this item's records to a DeepSeek AI model\. PeerSwarm removes secrets it recognizes first, but it can't catch everything\. One press can make more than one model call, and any of them may be charged\. Nothing is sent until you press Ask\.<\/div>/, 'the notice, with the cost of one press, is in plain view and not behind a button');
  assert.match(shell, /<details class="qawhat"><summary>What's sent\?<\/summary>.*comments, messages, reviews and linked GitHub text\. It doesn't read job commands or logs, files or screens, but a comment or message might quote them\./s);
  assert.ok(!/deepseek\/|v4/.test(shell), 'no exact model is named before an answer says it');
  assert.equal(w.$('itQaBody').hidden, false); assert.equal(w.$('itQaSend').disabled, true, 'Ask is off while the question is empty');
  assert.equal(w.$('itQaLeft').textContent, '', 'no number of questions left before the server has said one');
  w.type('   '); assert.equal(w.$('itQaSend').disabled, true);
  w.type('Why?'); assert.equal(w.$('itQaSend').disabled, false);
  w.DOC.qa.text = 'x'.repeat(501); w.qaPaint(w.DOC); assert.equal(w.$('itQaSend').disabled, true, 'and for one that is too long');
  await w.qaSend(w.DOC); w.act('qa-send');
  w.itemSync(); w.itemSetTab('updates'); w.itemSetTab('overview');
  assert.equal(w.calls.fetch.length, 0, 'opening, typing, a too long question, live updates and changing section send nothing');
}

// 3. One press, one request, in the agreed form. A second press while it waits, a held Enter and composing text send nothing.
{
  const w = await opened();
  const c = await asked(w, '  Why is this in progress?  ');
  assert.equal(w.calls.fetch.length, 1);
  assert.equal(c.url, '/api/operator/question');
  assert.equal(sent(c), '{"about":{"kind":"item","id":7},"question":"Why is this in progress?"}');
  assert.ok(!c.url.includes(c.body.request_id) && !JSON.stringify(c.opts.headers).includes(c.body.request_id), 'the ID is in the body only');
  assert.equal(c.opts.method, 'POST'); assert.equal(c.opts.keepalive, false); assert.equal(c.opts.cache, 'no-store'); assert.equal(c.opts.credentials, 'same-origin');
  assert.equal(JSON.stringify(c.opts.headers), '{"Content-Type":"application/json","X-PeerSwarm-Session":"1"}');
  assert.equal(w.$('itQaSend').disabled, true);
  assert.match(w.out(), /You asked<\/span>Why is this in progress\?.*Reading this item….*data-act="qa-stop"/s, 'the wait is said, with Stop');
  w.act('qa-send'); w.type('Another?'); w.act('qa-send'); assert.equal(w.key(), 1); w.qaSend(w.DOC, 'forced');
  assert.equal(w.calls.fetch.length, 1, 'nothing more is sent while one is waiting');
  c.answer(200, answer()); await tick();
  assert.equal(w.$('itQaLeft').textContent, '17 questions left this hour');
  // Enter sends once; Shift+Enter, a held key and composing do not
  w.type('Second question');
  w.key({ shiftKey: true }); w.key({ repeat: true }); w.key({ isComposing: true }); w.key({ keyCode: 229 });
  assert.equal(w.calls.fetch.length, 1);
  assert.equal(w.key(), 1); assert.equal(w.calls.fetch.length, 2, 'Enter sends once');
  const second = w.calls.fetch[1];
  assert.equal(sent(second), '{"about":{"kind":"item","id":7},"question":"Second question"}', 'an earlier question or answer is never sent again');
  assert.notEqual(second.body.request_id, c.body.request_id, 'each press has its own ID');
  assert.ok(!JSON.stringify(second.body).includes('It passed'));
  second.answer(200, answer({ answer: 'Second answer.', sources: [], questions_left_this_hour: 16 })); await tick();
  assert.match(w.out(), /Second question.*Second answer\..*Why is this in progress\?.*It passed\./s, 'the newest answer is first, and older ones stay on this page');
  assert.equal(w.calls.fetch.length, 2, 'and nothing was sent by itself');
}

// 4. What each reply says: the model and data time, sources, and coverage that never claims more than the server did.
{
  const w = await opened();
  (await asked(w)).answer(200, answer()); await tick();
  let o = w.out();
  assert.match(o, /✦ AI<\/span> · <span class="mono">deepseek\/example-model<\/span> · data from 10:00/);
  assert.match(o, /<div class="itk">Sources<\/div>/); assert.ok(!/verified/i.test(o.replace("That doesn't prove", '')), 'sources are never called verified');
  assert.match(o, /Sources are records the model was given\. That doesn't prove they support the answer\./);
  assert.match(o, /The server sent the model all 9 records it counted for this item, in full\. That doesn't mean the model understood them, or that nothing outside those records matters\. Not included: job logs and commands, review report files, other files, history events, screens\./);
  w.type('Q2'); w.act('qa-send');
  w.calls.fetch[1].answer(200, answer({ result: 'partly', answer: 'Probably. ⟦1⟧', sources_removed: 1, cut_short: true, coverage: { mode: 'tools', complete: false, records_total: 640, read_in_full: 14, shown_in_part: 60, not_included: NOT } })); await tick();
  o = w.out().split('qaentry')[1];
  assert.match(o, /Partly answered\./); assert.match(o, /The answer was cut off at its length limit\./); assert.match(o, /1 source mark was removed/);
  assert.match(o, /It didn't look through everything\. The server sent 14 of the 640 records it counted in full, and part of 60 more\. Not included: job logs and commands/);
  assert.ok(!o.includes('all 640') && !/everything it|read everything/i.test(o), 'partial coverage never reads as complete');
  w.type('Q3'); w.act('qa-send');
  w.calls.fetch[2].answer(200, answer({ result: 'not_found', answer: 'The records do not say.', sources: [], coverage: { mode: 'tools', complete: false, records_total: 640, read_in_full: 9, shown_in_part: 40, not_included: NOT } })); await tick();
  o = w.out().split('qaentry')[1];
  assert.match(o, /Not found in what it read\./); assert.match(o, /It named no source\./); assert.match(o, /It didn't look through everything\./);
  // a reply whose coverage is missing or odd still claims nothing
  w.type('Q4'); w.act('qa-send'); w.calls.fetch[3].answer(200, answer({ coverage: { complete: 'yes' } })); await tick();
  assert.match(w.out().split('qaentry')[1], /It didn't look through everything\./, 'only the server\'s own true says it was all sent');
}

// 5. Errors: what happened, whether it counted, and Try again as one new press. Nothing is sent again by itself.
{
  const cases = [
    [429, { code: 'question_limit', counted: false, retry_after_secs: 1260 }, /This hour's questions are used up\. The next one can be asked in about 21 minutes\. It did not count\./, false],
    [429, { code: 'question_busy', counted: false, retry_after_secs: 10 }, /Two questions are already being answered\. Try again in 10 seconds\. It did not count\./, true],
    [504, { code: 'timed_out', counted: true }, /No complete answer came within 45 seconds\. It counted as one of this hour's questions, and a call may have been charged\./, true],
    [504, { code: 'timed_out', counted: false }, /No complete answer came within 45 seconds\. It did not count\./, true],
    [500, { code: 'question_failed' }, /The server could not finish this question\. It may have counted\./, true],
    [502, { code: 'provider_failed', counted: true }, /The AI model's reply failed or could not be used\. It counted/, true],
    [400, { code: 'bad_request', counted: false }, /empty or too long, so nothing was sent to the model\. It did not count\./, false],
    [404, { code: 'questions_off', counted: false }, /Questions are turned off\. It did not count\./, false],
    [404, { code: 'not_found', counted: false }, /There is no item with this number\. It did not count\./, false],
    [413, { error: 'too big' }, /too large to send\. It did not count\./, false],
    [503, undefined, /could not be answered \(HTTP 503\)\. It may have counted\./, true],
    // the two answers to a copy of a press, and "counted: null" (unknown), which is never read as "did not count"
    [409, { code: 'already_received', counted: null }, /<span>The server had already received this question, so it wasn't asked again\. The answer may have been lost\. It may have counted and been charged\.<\/span>/, true],
    [409, { code: 'request_expired', counted: null }, /<span>This question was sent too long ago, or this device's clock is wrong, so it wasn't asked\. An earlier copy may have counted\. If the clock is wrong, asking again won't work until it is set right\.<\/span>/, true],
    [409, { code: 'some_new_code', counted: null }, /could not be answered \(some_new_code\)\. It may have counted\./, false],
    [429, { code: 'question_busy', counted: null, retry_after_secs: 10 }, /Try again in 10 seconds\. It may have counted\./, true],
    [500, { code: 'question_failed', counted: null }, /The server could not finish this question\. It may have counted\./, true],
  ];
  for (const [st, d, want, retry] of cases) {
    const w = await opened(); (await asked(w, 'A question')).answer(st, d); await tick();
    assert.match(w.out(), want, `${st} ${d && d.code}`);
    assert.equal(w.out().includes('data-act="qa-retry"'), retry, `Try again for ${st} ${d && d.code}`);
    assert.equal(w.$('itQaText').value, 'A question', 'the question is kept');
    assert.equal(w.calls.fetch.length, 1, 'no second request by itself');
    if (d && d.code === 'question_limit') assert.equal(w.$('itQaLeft').textContent, '0 questions left this hour');
    if (d && d.counted === null) assert.ok(!w.out().includes('did not count') && !/twice|again and again|asked two/.test(w.out().replace(/Try again[^<]*/g, '')), 'unknown is never said as "did not count", and nothing says it was asked twice');
  }
  // every press has a correct ID of its own; none is used twice
  const many = await opened(); const ids = [];
  for (let i = 0; i < 12; i++) { many.act('qa-toggle'); many.act('qa-toggle'); many.type('Question ' + i); many.act(i % 2 ? 'qa-send' : 'qa-send'); const c = many.calls.fetch[i]; sent(c); ids.push(c.body.request_id); c.answer(i % 3 ? 500 : 200, i % 3 ? { code: 'question_failed' } : answer()); await tick(); }
  assert.equal(new Set(ids).size, 12, 'twelve presses, twelve different IDs');
  assert.equal(new Set(ids.map(x => x.slice(14))).size, 12, 'and twelve different random parts');
  // without real random numbers nothing is sent, and no weaker ID is made
  for (const bad of [null, {}, { getRandomValues: () => { throw new Error('no'); } }, { getRandomValues: () => [1, 2, 3] }]) {
    const n = await opened({ crypto: bad }); n.act('qa-toggle'); n.type('No random numbers'); n.act('qa-send'); await tick();
    assert.equal(n.calls.fetch.length, 0, 'nothing is sent without a proper ID'); assert.match(n.out(), /can't make the random number a question needs, so nothing was sent\. It did not count\./);
  }
  const w = await opened(); (await asked(w, 'A question')).drop(); await tick();
  assert.match(w.out(), /No answer arrived\. It may have counted\./); assert.equal(w.$('itQaText').value, 'A question');
  (await (async () => { w.type('B'); w.act('qa-send'); return w.calls.fetch[1]; })()).answer(200, undefined); await tick();
  assert.match(w.out(), /No answer arrived\. It may have counted\./, 'a reply that is not an answer is not shown as one');
  w.itemSync(); await tick(); assert.equal(w.calls.fetch.length, 2);
  const i = [...w.out().matchAll(/data-act="qa-retry" data-e="(\d+)"/g)].map(m => m[1]);
  w.act('qa-retry', { e: i[i.length - 1] });
  assert.equal(w.calls.fetch.length, 3, 'Try again is one new request');
  assert.equal(sent(w.calls.fetch[2]), '{"about":{"kind":"item","id":7},"question":"A question"}');
  assert.equal(new Set(w.calls.fetch.map(c => c.body.request_id)).size, 3, 'Try again has a new ID: one is never used twice, even after an error');
  w.act('qa-retry', { e: '0' }); assert.equal(w.calls.fetch.length, 3, 'and not while one is waiting');
  assert.match(w.out(), /Try again sends the question as a new one, which may count and be charged again\./);
  // the page's own wait limit ends the wait the same way
  const t = await opened(); const c = await asked(t, 'Slow');
  const [fn, ms] = t.calls.timers[t.calls.timers.length - 1]; assert.equal(ms, 60000); fn(); await tick();
  assert.ok(c.aborted); assert.match(t.out(), /No answer arrived\. It may have counted\./);
}

// 6. Stop, changing section and leaving. A late answer is never shown, and never on another item.
{
  const w = await opened(); const c = await asked(w, 'Stop me');
  w.act('qa-stop'); await tick();
  assert.ok(c.aborted, 'Stop ends the wait');
  assert.match(w.out(), /Stopped waiting\. The server may still finish this question, so it may still count and be charged\./);
  c.answer(200, answer({ answer: 'LATE' })); await tick();
  assert.ok(!w.out().includes('LATE'), 'an answer after Stop is dropped'); assert.equal(w.calls.fetch.length, 1);
  // even when the request itself is not stopped and its answer does arrive: it is not this request any more
  const d = await opened(); d.deafToStop = true; const cd = await asked(d, 'Stop me too');
  d.act('qa-stop'); cd.answer(200, answer({ answer: 'LATE ANYWAY' })); await tick();
  assert.equal(d.DOC.qa.list.length, 1, 'only the line that says it was stopped'); assert.ok(!d.out().includes('LATE ANYWAY'));
  d.type('Next'); d.act('qa-send'); cd.answer(200, answer({ answer: 'LATE ANYWAY' })); await tick();
  assert.equal(d.DOC.qa.busy && d.DOC.qa.busy.q, 'Next', 'and it cannot end the wait of a newer question');
  // a change of section is not leaving: the request runs on, and the Overview comes back from memory
  const s = await opened(); const c2 = await asked(s, 'Keep going'); s.type('half-typed');
  s.itemSetTab('updates'); await tick();
  assert.ok(!c2.aborted); s.$('itQa').innerHTML = '';   // the Overview's nodes are gone with the panel
  c2.answer(200, answer({ answer: 'Arrived while away.' })); await tick();
  s.itemSetTab('overview');
  assert.equal(s.$('itQaText').value, 'half-typed', 'the typed text is back'); assert.match(s.out(), /Arrived while away\./); assert.equal(s.$('itQaBody').hidden, false);
  // leaving: a job log or a file takes the sheet. (Coming back makes a new, empty box: that is the agreed behaviour, not a bug.)
  const l = await opened(); const c3 = await asked(l, 'Leaving'); const left = l.DOC;
  l.openDoc({ title: 'Job log', text: 'x' });
  assert.ok(c3.aborted, 'the wait stops when the item is left'); assert.equal(left.qa, null, 'and its questions and answers are forgotten');
  assert.equal(l.$('itQa').innerHTML, '', 'and nothing of them is left on the page');
  c3.answer(200, answer({ answer: 'LATE' })); await tick();
  assert.equal(left.qa, null); assert.equal(l.DOC.qa, undefined);
  // another item: nothing of the first one shows there
  const o = await opened(); const c4 = await asked(o, 'For item 7'); const first = o.DOC;
  o.SNAP.items.push({ id: 8, title: 'Other', status: 'open' }); await o.openItem('8'); await tick();
  assert.ok(c4.aborted); assert.equal(first.qa, null);
  c4.answer(200, answer({ answer: 'ABOUT ITEM 7' })); await tick();
  assert.equal(o.DOC.itemId, '8'); assert.ok(!o.out().includes('ABOUT ITEM 7') && !o.$('itQa').innerHTML.includes('For item 7'), 'an answer never shows on another item');
  // closing the sheet
  // closing the sheet only hides it, so the box is emptied too: no typed text, question or answer stays in the hidden page
  const h = await opened(); (await asked(h, 'Asked before closing')).answer(200, answer({ answer: 'ANSWER BEFORE CLOSING' })); await tick();
  h.type('Closing'); h.act('qa-send'); const c5 = h.calls.fetch[1], hd = h.DOC; h.type('typed before closing');
  assert.ok(h.$('itQa').innerHTML.includes('itQaText') && h.out().includes('ANSWER BEFORE CLOSING') && h.$('itQaText').value === 'typed before closing');
  h.hideSheet('artifactModal'); assert.ok(c5.aborted); assert.equal(hd.qa, null);
  assert.equal(h.$('itQa').innerHTML, '', 'the box is empty on the hidden page'); assert.equal(h.$('itQaText'), null, 'with no text box holding the typed text'); assert.equal(h.out(), '', 'and no question or answer');
}

// 7. Lock, sign-out and 401 clear the typed text, every question and answer, and the wait, at once. Nothing brings them back.
{
  const w = await opened();
  (await asked(w, 'First')).answer(200, answer({ answer: 'OLD ANSWER' })); await tick();
  w.type('typed but not sent'); w.act('qa-send'); const c = w.calls.fetch[1]; w.type('more typing');
  const gen = w.qaGen();
  w.qaClearAll();
  assert.ok(c.aborted, 'the wait is stopped'); assert.equal(w.qaGen(), gen + 1);
  assert.equal(w.DOC.qa.list.length, 0); assert.equal(w.DOC.qa.text, ''); assert.equal(w.DOC.qa.busy, null); assert.equal(w.DOC.qa.open, false);
  assert.equal(w.$('itQaText').value, '', 'the typed text is gone from the page');
  assert.ok(!w.$('itQa').innerHTML.includes('OLD ANSWER') && !w.$('itQa').innerHTML.includes('First') && !w.$('itQa').innerHTML.includes('typed'), 'and so is every question and answer');
  c.answer(200, answer({ answer: 'LATE AFTER LOCK' })); await tick();
  assert.equal(w.DOC.qa.list.length, 0); assert.ok(!w.$('itQa').innerHTML.includes('LATE'), 'a late answer does not bring anything back');
  const k = await opened(); k.deafToStop = true; const ck = await asked(k, 'Before the lock'); const before = k.DOC.qa;
  k.qaClearAll(); ck.answer(200, answer({ answer: 'LATE AFTER LOCK' })); await tick();
  assert.equal(before.list.length, 0, 'not even in the memory that was cleared'); assert.equal(k.DOC.qa.list.length, 0); assert.ok(!k.$('itQa').innerHTML.includes('LATE'));
  // where it is called: at the press in lockAll, before any wait; and first in the two paths every sign-out takes
  assert.match(cut('async function lockAll() {', 'serverLock()'), /^async function lockAll\(\) \{\n  if \(AUTH\.locking\) return;\n  qaClearAll\(\);/, 'lockAll clears at the press, before it waits for the server');
  assert.match(page, /\nasync function purgeLocalData\(\) \{[^\n]*\n  qaClearAll\(\);\n/, 'purgeLocalData (a lock in another tab, and every reload path) clears first');
  assert.match(page, /\nfunction authRequired\(whole\) \{\n  qaClearAll\(\);\n/, 'authRequired (any 401) clears first');
  assert.match(page, /AUTH_BC\.onmessage = \(ev\) => \{ if \(ev\.data && ev\.data\.type === 'locked' && !AUTH\.locking\) \{[^}]*purgeLocalData\(\)/, 'a lock in another tab goes through purgeLocalData');
  // this request's own 401: clear first, then the page's usual 401 handling, and no second request
  const u = await opened(); (await asked(u, 'Secret question')).answer(401, { code: 'auth_required' }); await tick();
  assert.equal(u.calls.auth, 1); assert.equal(u.calls.authArg, false); assert.equal(u.calls.fetch.length, 1, 'never sent again after a 401');
  assert.equal(u.DOC.qa.list.length, 0); assert.ok(!u.$('itQa').innerHTML.includes('Secret question'));
  // signin_stale: clear, then read the status again; the answer is not shown
  const st = await opened(); (await asked(st, 'Stale')).answer(409, { code: 'signin_stale', counted: true, answer: 'SHOULD NOT SHOW' }); await tick();
  assert.equal(st.calls.status, 1); assert.equal(st.calls.auth, 0); assert.equal(st.DOC.qa.list.length, 0); assert.ok(!st.$('itQa').innerHTML.includes('Stale'));
  // a sign-in or lock that finished while it waited: the answer is for another sign-in, so it is dropped
  const g = await opened(); const cg = await asked(g, 'Old sign-in'); g.AUTH.gen++; cg.answer(200, answer({ answer: 'FOR THE OLD SIGN-IN' })); await tick();
  assert.ok(!g.out().includes('FOR THE OLD SIGN-IN')); assert.equal(g.DOC.qa.busy, null);
}

// 8. Sources open the row this page holds, fall back as agreed, and are never built from the model's text.
{
  const w = await opened(); const doc = w.DOC, t = (s) => JSON.stringify(w.qaSourceTarget(doc, s));
  assert.equal(t({ kind: 'comment', id: 2 }), '{"go":["updates","comment:2"]}');
  assert.equal(t({ kind: 'comment', id: 999 }), 'null', 'a comment that is not on the page is plain text');
  assert.equal(t({ kind: 'review', id: 23 }), '{"go":["reviews","review:23"]}'); assert.equal(t({ kind: 'review', id: 99 }), '{"ref":["review","99"]}');
  assert.equal(t({ kind: 'job', id: 111 }), '{"go":["jobs","job:111"]}'); assert.equal(t({ kind: 'job', id: 5 }), '{"ref":["job","5"]}');
  assert.equal(t({ kind: 'merge', id: 4 }), '{"go":["merges","merge:4"]}'); assert.equal(t({ kind: 'merge', id: 5 }), '{"ref":["merge","5"]}');
  assert.equal(t({ kind: 'mail', id: 77 }), '{"ref":["mail","77"]}');
  assert.equal(t({ kind: 'ask', id: 5 }), '{"ref":["ask","5"]}'); assert.equal(t({ kind: 'ask', id: 6 }), 'null', 'an ask the page cannot find is plain text');
  assert.equal(t({ kind: 'item', id: 7 }), '{"top":true}'); assert.equal(t({ kind: 'item', id: 3 }), '{"ref":["item","3"]}');
  assert.equal(t({ kind: 'github', id: 1, url: 'https://github.com/example/example/issues/12' }), '{"url":"https://github.com/example/example/issues/12"}');
  assert.equal(t({ kind: 'github', id: 1, url: 'https://evil.example/x' }), 'null'); assert.equal(t({ kind: 'github', id: 1, url: 'javascript:alert(1)' }), 'null');
  assert.equal(t({ kind: 'screen', id: 1 }), 'null'); assert.equal(t({ kind: 'comment' }), 'null');
  // pressing one: the right row, or the fallback; never a guess
  const srcs = [{ n: 1, kind: 'comment', id: 2, label: 'Comment by claude' }, { n: 2, kind: 'review', id: 99, label: 'An older review' }, { n: 3, kind: 'comment', id: 999, label: 'Not loaded' }, { n: 4, kind: 'item', id: 7, label: 'This item' }];
  (await asked(w)).answer(200, answer({ answer: 'A ⟦1⟧ B ⟦2⟧ C ⟦3⟧ D ⟦4⟧ E ⟦7⟧', sources: srcs })); await tick();
  const o = w.out();
  assert.match(o, /A <button class="qamark" data-act="qa-src" data-e="0" data-n="1" aria-label="Source 1: Comment by claude">1<\/button> B <button class="qamark"[^>]*data-n="2"/);
  assert.match(o, /C <span class="qamark plain" aria-label="Source 3">3<\/span>/, 'a source with nothing to open is not a button');
  assert.ok(o.includes('E </p>') || /E\s*<\/p>/.test(o), 'a mark with no source from the server is removed');
  assert.match(o, /<li><span class="qan">3<\/span><span class="t2">Not loaded/);
  w.act('qa-src', { e: '0', n: '2' }); assert.deepEqual(w.calls.openRef, [['review', '99']]);
  w.act('qa-src', { e: '0', n: '3' }); w.act('qa-src', { e: '0', n: '9' }); w.act('qa-src', { e: '5', n: '1' }); assert.equal(w.calls.openRef.length, 1, 'nothing opens for plain text, an unknown number or an unknown answer');
  w.itemSetTab('updates'); w.itemSetTab('overview'); w.act('qa-src', { e: '0', n: '4' }); assert.equal(w.DOC.iv.tab, 'overview'); assert.equal(w.$('scroller').scrollTop, 0);
  w.act('qa-src', { e: '0', n: '1' }); assert.equal(w.DOC.iv.tab, 'updates', 'a comment source opens Updates at that comment'); assert.ok(w.DOC.iv.open.has('comment:2'));
  assert.ok(w.DOC.qa && w.DOC.qa.list.length === 1, 'going to a source on this page keeps the answer');
}

// 9. The model's text and the server's labels are text. Marks become buttons only where they stand in text.
{
  const w = await opened();
  const bad = '<img src=x onerror="alert(1)"><script>alert(2)</script> ⟦1⟧';
  w.extHtml = (s) => `<p>${esc(s)}</p><a href="https://example.org/?q=⟦1⟧" title="⟦1⟧">link ⟦1⟧</a>`;   // as if a mark had landed inside a link's address
  (await asked(w)).answer(200, answer({ answer: bad, model: '<b>model</b>', sources: [{ n: 1, kind: 'comment', id: 2, label: '<i onclick="x()">label</i>', at: null }], coverage: { complete: false, not_included: ['<u>files</u>'] } })); await tick();
  const o = w.out();
  assert.ok(!/<img|<script|<i onclick|<b>model|<u>files/.test(o), 'nothing from the model or the labels is drawn as HTML');
  assert.ok(o.includes('&lt;img src=x onerror=&quot;alert(1)&quot;&gt;') && o.includes('&lt;b&gt;model&lt;/b&gt;') && o.includes('&lt;u&gt;files&lt;/u&gt;'));
  assert.ok(o.includes('href="https://example.org/?q=⟦1⟧" title="⟦1⟧"'), 'a mark inside a tag is left exactly as it was');
  assert.equal(o.split('<button class="qamark"').length - 1, 2, 'both marks in text became buttons');
  const link = o.slice(o.indexOf('<a href="https://example.org'), o.indexOf('</a>') + 4);
  assert.ok(link.endsWith('title="⟦1⟧">link</a>'), 'the link keeps its own text and address, and has no mark in it');
  assert.ok(o.includes('link</a> <button class="qamark" data-act="qa-src" data-e="0" data-n="1"'), 'the mark from the link\'s text is a button just after the link');
  assert.match(o, /<li><span class="qan">1<\/span><button class="btn sm ghost qasrc" data-act="qa-src" data-e="0" data-n="1">/, 'the Sources list is as before');
  // Marks in a link's own text. Sources: 1 and 2 open a row of this page; 3 has nothing to open, so it is a plain number.
  const B = (n) => `<button class="qamark" data-act="qa-src" data-e="0" data-n="${n}" aria-label="Source ${n}: S${n}">${n}</button>`, P = (n) => `<span class="qamark plain" aria-label="Source ${n}">${n}</span>`;
  const A = '<a href="https://example.org/x" target="_blank" rel="noopener noreferrer">', H = ' <span class="exthost">(example.org ↗)</span>';
  const srcs = [{ n: 1, kind: 'comment', id: 2, label: 'S1' }, { n: 2, kind: 'review', id: 23, label: 'S2' }, { n: 3, kind: 'comment', id: 999, label: 'S3' }];
  const drawn = async (html) => { const x = await opened(); x.extHtml = () => html; (await asked(x)).answer(200, answer({ sources: srcs })); await tick(); const t = x.out(); return t.slice(t.indexOf('<div class="qaans">') + 19, t.indexOf('</div>', t.indexOf('<div class="qaans">'))); };
  const nothingInLinks = (t) => { for (const m of t.matchAll(/<a[\s>][\s\S]*?<\/a>/g)) assert.ok(!/qamark|<button|data-act/.test(m[0]), 'no mark or button inside a link: ' + m[0]); };
  // a normal link, as the page draws it: the mark goes after the link and its host label
  let t = await drawn(`<p>See ${A}the page ⟦1⟧</a>${H} now. ⟦2⟧</p>`); nothingInLinks(t);
  assert.equal(t, `<p>See ${A}the page</a>${H} ${B(1)} now. ${B(2)}</p>`, 'a mark in a normal link is a button after the link and its label');
  // several marks in one link keep their order; one that cannot be opened is a plain number, also outside the link
  t = await drawn(`<p>${A}a ⟦2⟧ b ⟦3⟧ c ⟦1⟧</a>${H}.</p>`); nothingInLinks(t);
  assert.equal(t, `<p>${A}a b c</a>${H} ${B(2)} ${P(3)} ${B(1)}.</p>`);
  // a link with only a mark is not drawn: no empty link and no label for it, only the mark
  t = await drawn(`<p>Said here: ${A}⟦1⟧</a>${H} and ${A}<strong> ⟦2⟧ </strong></a>${H}.</p>`);
  assert.ok(!t.includes('<a') && !t.includes('</a>') && !t.includes('exthost'), 'no empty link is left');
  assert.equal(t, `<p>Said here:  ${B(1)} and <strong> </strong> ${B(2)}.</p>`);
  // formatting inside the link, and a link with no host label
  t = await drawn(`<p>${A}<strong>in ⟦1⟧</strong> <em>link</em></a> then ⟦2⟧</p>`); nothingInLinks(t);
  assert.equal(t, `<p>${A}<strong>in</strong> <em>link</em></a> ${B(1)} then ${B(2)}</p>`);
  // a mark with no source from the server is removed in a link too, and a link without marks is left exactly as it was
  t = await drawn(`<p>${A}x ⟦9⟧ y</a>${H} and ${A}plain</a>${H}</p>`);
  assert.equal(t, `<p>${A}x y</a>${H} and ${A}plain</a>${H}</p>`);
  // unusual HTML: a link that never closes, a link inside a link, a closing tag with no link
  t = await drawn(`<p>${A}never closed ⟦1⟧ more`); assert.equal(t, `<p>${A}never closed more ${B(1)}`, 'its mark is put at the end, outside nothing it could be inside');
  t = await drawn(`<p>${A}outer ⟦1⟧ <a href="https://example.org/y">inner ⟦2⟧</a> tail ⟦3⟧</a> after</p>`);
  assert.equal(t, `<p>${A}outer <a href="https://example.org/y">inner</a> tail</a> ${B(1)} ${B(2)} ${P(3)} after</p>`);
  t = await drawn(`<p>stray</a> ⟦1⟧</p>`); assert.equal(t, `<p>stray</a> ${B(1)}</p>`);
  // pressing a moved mark opens its source on the item page
  const n = await opened(); n.extHtml = () => `<p>${A}the page ⟦1⟧</a>${H}</p>`; (await asked(n)).answer(200, answer({ sources: srcs })); await tick();
  assert.ok(n.out().includes(`</a>${H} ${B(1)}`)); n.act('qa-src', { e: '0', n: '1' }); assert.equal(n.DOC.iv.tab, 'updates'); assert.equal(n.calls.openRef.length, 0);
}

// 10. Nothing is saved or put in the address, a draft, a log or a chat: page memory only.
{
  const w = await opened(); const logged = []; const was = console.log, wasW = console.warn; console.log = console.warn = (...a) => logged.push(a.join(' '));
  try {
    w.calls.history.length = 0;
    (await asked(w, 'A private question')).answer(200, answer({ answer: 'A private answer. ⟦1⟧' })); await tick();
    w.type('half-typed private text'); w.itemSetTab('updates'); w.itemSetTab('overview'); w.act('qa-toggle'); w.act('qa-toggle');
  } finally { console.log = was; console.warn = wasW; }
  const everywhere = JSON.stringify([w.calls.ls, w.calls.store, w.calls.history, logged, w.location.hash]);
  assert.ok(!/private/.test(everywhere), 'no question, answer or typed text left the page\'s memory');
  const rid = w.calls.fetch[0].body.request_id, held = JSON.stringify([w.DOC.qa, w.$('itQa').innerHTML, w.out()], (k, v) => (v instanceof AbortController ? undefined : v));
  assert.match(rid, ID); assert.ok(!everywhere.includes(rid) && !everywhere.includes(rid.slice(14)), 'the request ID is not stored, logged or put in the address');
  assert.ok(!held.includes(rid) && !held.includes(rid.slice(14)), 'and it is not kept in the page\'s memory or shown after the send');
  assert.deepEqual(w.calls.store, []); assert.deepEqual(w.calls.ls, []);
  const src = cut('// ---------- Questions about an item (#165', '// ---------- GitHub Inbound (contract 9.9');
  for (const banned of ['localStorage', 'sessionStorage', 'LS.set', 'LS.get', 'saveDraft', 'data-draft', 'operatorPost', 'caches', 'sendChat', 'console.', 'replaceState', 'pushState', 'keepalive: true', 'api(']) assert.ok(!src.includes(banned), 'the question code never uses ' + banned);
  assert.equal(src.split('fetch(').length - 1, 1, 'and it has exactly one place that sends');
}

// 11. Typing brings only the count and Ask up to date. The answers are built again when their data changes, not on a keystroke.
{
  const w = await opened();
  for (const [i, t] of ['One', 'Two', 'Three'].entries()) { w.act(i ? 'qa-toggle' : 'qa-toggle'); w.type('Question ' + t); w.act('qa-send'); w.calls.fetch[i].answer(200, answer({ answer: `Answer ${t}. ⟦1⟧ ⟦2⟧`, sources: [{ n: 1, kind: 'comment', id: 2, label: 'Comment by claude' }, { n: 2, kind: 'comment', id: 999, label: 'Not loaded yet' }] })); await tick(); }
  const built = w.calls.ext, shown = w.out();
  for (let i = 1; i <= 40; i++) w.type('x'.repeat(i));
  assert.equal(w.calls.ext - built, 0, 'forty keystrokes built no answer again');
  assert.equal(w.out(), shown); assert.equal(w.$('itQaCount').textContent, '40/500'); assert.equal(w.$('itQaSend').disabled, false);
  w.type(''); assert.equal(w.$('itQaCount').textContent, ''); assert.equal(w.$('itQaSend').disabled, true, 'the count and Ask still follow the text');
  assert.match(shown, /<li><span class="qan">2<\/span><span class="t2">Not loaded yet/);
  w.DOC.itemData.discussion.push({ origin: 'comment', id: 999, actor: 'codex', kind: 'comment', body: 'Now loaded', created_at: '2026-01-01T00:09:00Z' }); w.itemPaint(w.DOC);
  assert.ok(w.calls.ext - built >= 3, 'new data builds the answers again');
  assert.match(w.out(), /<li><span class="qan">2<\/span><button class="btn sm ghost qasrc" data-act="qa-src" data-e="0" data-n="2">Not loaded yet/, 'and a source that can now be opened becomes a button');
}

// 12. The length limit is the server's: 500 Unicode characters after trimming. An emoji is one. Too long stays in the box and is not sent.
{
  const E = '😀', w = await opened(); w.act('qa-toggle');
  assert.ok(!w.$('itQa').innerHTML.includes('maxlength'), 'the text box has no limit of its own, which would count differently and cut the text');
  w.type(E.repeat(250) + '?');                           // 251 characters for the server; 501 for a count of UTF-16 units
  assert.equal(w.$('itQaCount').textContent, '251/500'); assert.equal(w.$('itQaSend').disabled, false);
  w.act('qa-send'); assert.equal(w.calls.fetch.length, 1, '250 emoji and a question mark are sent');
  assert.equal(w.calls.fetch[0].body.question, E.repeat(250) + '?', 'whole, with no emoji cut in half');
  w.calls.fetch[0].answer(200, answer()); await tick();
  w.type('  ' + E.repeat(500) + ' \n');
  assert.equal(w.$('itQaCount').textContent, '500/500'); assert.equal(w.$('itQaSend').disabled, false);
  assert.equal(w.key(), 1); assert.equal(w.calls.fetch.length, 2, 'exactly 500 are sent'); assert.equal(w.calls.fetch[1].body.question, E.repeat(500));
  w.calls.fetch[1].answer(200, answer()); await tick();
  const long = E.repeat(500) + 'a'; w.type(long);
  assert.equal(w.$('itQaCount').textContent, '501/500 · too long', 'the count says it is over'); assert.equal(w.$('itQaSend').disabled, true);
  w.act('qa-send'); w.key(); await w.qaSend(w.DOC); await w.qaSend(w.DOC, long);
  w.DOC.qa.list.unshift({ q: long, msg: 'As if an earlier question were too long.', retry: true }); w.act('qa-retry', { e: '0' });
  assert.equal(w.calls.fetch.length, 2, '501 are not sent by Ask, Enter or Try again');
  assert.equal(w.$('itQaText').value, long, 'and the text stays in the box, whole'); assert.equal(w.DOC.qa.text, long);
}

// 13. While Lock waits for the server, nothing is sent: not by Ask, Enter or Try again.
{
  const w = await opened(); w.act('qa-toggle');
  w.lockAll();                                           // the press; the logout request never answers here
  assert.equal(w.calls.lock, 1); assert.equal(w.AUTH.locking, true, 'the lock is still waiting for the server');
  w.act('qa-toggle'); w.type('Asked while the lock waits');
  assert.equal(w.$('itQaSend').disabled, true, 'Ask is off');
  w.act('qa-send'); w.key(); w.qaSend(w.DOC, 'forced');
  w.DOC.qa.list.unshift({ q: 'An earlier question', msg: 'It failed.', retry: true }); w.act('qa-retry', { e: '0' });
  assert.equal(w.calls.fetch.length, 0, 'nothing is sent while the logout request is open');
  assert.equal(w.DOC.qa.list.length, 1, 'and Try again leaves its line where it was');
}

// 14. A late "signed out" from an older sign-in is dropped: it ends its own wait and touches nothing of the newer sign-in.
{
  for (const [st, d] of [[401, { code: 'auth_required' }], [409, { code: 'signin_stale', counted: true }]]) {
    const w = await opened(); (await asked(w, 'Kept')).answer(200, answer({ answer: 'KEPT ANSWER' })); await tick();
    w.type('Asked under the old sign-in'); w.act('qa-send'); const c = w.calls.fetch[1], gen = w.qaGen();
    w.AUTH.gen++;                                        // the sign-in was renewed while it waited; the item page stayed open
    w.type('typed under the new sign-in');
    c.answer(st, d); await tick();
    assert.equal(w.calls.auth, 0, `an old ${st} does not sign the newer session out`); assert.equal(w.calls.status, 0, `an old ${st} does not make the page read its status again`);
    assert.equal(w.qaGen(), gen, 'nothing was cleared'); assert.match(w.out(), /KEPT ANSWER/); assert.equal(w.$('itQaText').value, 'typed under the new sign-in');
    assert.equal(w.DOC.qa.busy, null, 'its own wait has ended'); assert.equal(w.$('itQaSend').disabled, false);
    // a newer question on the same page goes on as usual
    w.act('qa-send'); assert.equal(w.calls.fetch.length, 3); w.calls.fetch[2].answer(200, answer({ answer: 'NEW ANSWER' })); await tick();
    assert.match(w.out(), /NEW ANSWER.*KEPT ANSWER/s);
  }
  // an old request that was stopped, then answered "signed out" while a newer question waits: the newer one is not touched
  const s = await opened(); s.deafToStop = true; const old = await asked(s, 'Old'); s.act('qa-stop'); s.AUTH.gen++;
  s.type('Newer'); s.act('qa-send'); old.answer(401, { code: 'auth_required' }); await tick();
  assert.equal(s.calls.auth, 0); assert.equal(s.DOC.qa.busy && s.DOC.qa.busy.q, 'Newer');
  s.calls.fetch[1].answer(200, answer({ answer: 'NEWER ANSWER' })); await tick(); assert.match(s.out(), /NEWER ANSWER/);
  // this sign-in's own 401 and signin_stale still clear everything and tell the page, as before
  const u = await opened(); (await asked(u, 'Current')).answer(401, { code: 'auth_required' }); await tick();
  assert.equal(u.calls.auth, 1); assert.equal(u.calls.authArg, false); assert.equal(u.DOC.qa.list.length, 0); assert.ok(!u.$('itQa').innerHTML.includes('Current'));
  const v = await opened(); (await asked(v, 'Current')).answer(409, { code: 'signin_stale' }); await tick();
  assert.equal(v.calls.status, 1); assert.equal(v.calls.auth, 0); assert.equal(v.DOC.qa.list.length, 0);
}

console.log('dashboard questions tests passed');
