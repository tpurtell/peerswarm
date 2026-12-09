// The terminal (#161): the page's own code with a fake page and fake answers. No browser, server or live data.
import assert from 'node:assert/strict';
import { readFileSync } from 'node:fs';
import vm from 'node:vm';
const page = readFileSync(new URL('../src/dashboard.html', import.meta.url), 'utf8');
function cut(a, b) {
  const start = page.indexOf(a), end = page.indexOf(b, start);
  assert.ok(start >= 0 && end > start, a);
  return page.slice(start, end);
}
const section = cut('// ---------- Terminal (#161) ----------', '// ---------- End of terminal ----------');

// Nothing in it may keep anything: no storage, cache, worker, log or database.
for (const word of ['localStorage', 'sessionStorage', 'indexedDB', 'caches.', 'postMessage', 'console.', 'LS.set', 'saveUI', 'saveDraft', 'data-draft', 'sendBeacon', ' api('])
  assert.ok(!section.includes(word), `the terminal uses ${word}`);
const sw = readFileSync(new URL('../src/sw.js', import.meta.url), 'utf8');
assert.ok(!sw.includes('terminal'), 'the service worker never handles it');

function load() {
  const els = {}, listeners = {}, calls = [], timers = [];
  const el = (id) => els[id] || (els[id] = {
    id, style: { setProperty() {} }, dataset: {}, classList: { toggle() {}, add() {}, remove() {} }, hidden: false, innerHTML: '', textContent: '', value: '',
    children: [], clientWidth: 400, clientHeight: 300, setAttribute() {}, addEventListener() {}, focus() {}, blur() {}, querySelector: () => null, querySelectorAll: () => [],
  });
  const view = { draws: [], clears: 0, draw(d) { this.draws.push(d); }, clear() { this.clears++; this.draws = []; }, fit() {}, resized() {} };
  const env = {
    $: el, SHEETS: [], PANES: {}, AUTH: { session: true, gen: 0, locking: false }, signedOut: 0, now: 1000, reply: null,
    document: { hidden: false, body: {}, activeElement: null, addEventListener: (n, f) => (listeners[n] ||= []).push(f), querySelectorAll: () => [], contains: () => false, documentElement: { style: { setProperty() {} } } },
    fetch: async (url, o = {}) => {
      const call = { url, o, body: o.body ? JSON.parse(o.body) : null };
      calls.push(call);
      const r = await env.reply(call);
      if (r === 'lost') throw new Error('network');
      return { status: r.status || 200, ok: (r.status || 200) < 400, json: async () => r.json };
    },
  };
  const api = new Function('env', 'view', `
    const { $, SHEETS, PANES, AUTH, document, fetch } = env;
    const window = { addEventListener() {} }, performance = { now: () => env.now };
    const setInterval = () => 0, clearInterval = () => {}, setTimeout = () => 0, clearTimeout = () => {}, requestAnimationFrame = () => {};
    let CONN = 'live', PANES_FROZEN = false, PANE_REDACTION_REV = null, SNAP = {};
    const peerOf = (id) => ({ id, cli: id, vendor: 'x' }), peerHex = () => '#fff', toast = () => {}, openSettings = () => {}, agoWords = () => 'just now';
    const openSheet = (id) => { SHEETS.push(id); }, closeSheet = (id) => hideSheet(id), closeAllSheets = () => {};
    const hideSheet = (id) => { const i = SHEETS.indexOf(id); if (i >= 0) SHEETS.splice(i, 1); if (id === 'readSheet') readClosed(); if (id === 'termSheet') termClosed(); };
    const put = (id, html) => { $(id).innerHTML = html; };
    const authResultCurrent = (g) => g === AUTH.gen && !AUTH.locking;
    const authRequired = () => { env.signedOut++; AUTH.session = false; termSignedOut(); };
    ${cut('function esc(s)', 'function fmtTok(n)')}
    ${cut('const ANSI_16 =', 'function ansiToHtml')}
    ${section}
    TERM_VIEW = view; READ_VIEW = Object.create(view);
    return { termLines, termKey, termPhysical, termTapMod, consoleScreen, openTerminal, termClosed, termPress, termText, termPick, termPoll, termPump, termKeep, openReading, hideSheet, TERM_ACT, TERM_LETTERS, TERM_SYMBOLS, T: () => TERM };
  `)(env, view);
  return { api, env, calls, listeners, view, el };
}
const settle = async () => { for (let i = 0; i < 60; i++) await Promise.resolve(); };
async function check(name, run) { try { await run(); } catch (e) { e.message = `${name}: ${e.message}`; throw e; } }

// ---- drawing: exact and safe ----
{
  const { api } = load();
  assert.deepEqual(api.termLines('<img src=x onerror=alert(1)>&"\''), ['&lt;img src=x onerror=alert(1)&gt;&amp;&quot;&#39;'].map(s => s.replace('&#39;', api.termLines("'")[0])));
  for (const evil of ['\x1b]8;;javascript:alert(1)\x07link\x1b]8;;\x07', '\x1b[38;2;1);x:y(;2;3mA', '\x1b[48:2::9:8:7mB', '\x1b[>0;1cC', '\x1bPdcs\x1b\\D', '\x07\x00E'])
    for (const line of api.termLines(evil)) assert.ok(!/javascript|<a|style="[^"]*x:y|\x1b|\x00|\x07/.test(line), line);
  assert.deepEqual(api.termLines('a\n\nb'), ['a', '', 'b'], 'blank rows stay');
  assert.ok(api.termLines('\x1b[7mpick\x1b[27m no')[0].startsWith('<span style="color:#03060d;background:#e2e8f0">pick</span> no'), 'reverse video is visible');
  assert.ok(api.termLines('\x1b[31mred\nstill')[1].includes('color:#ef4444'), 'a colour goes on to the next row');
  assert.ok(api.termLines('\x1b[4:3mwavy\x1b[4:0m')[0].includes('underline'));
  assert.equal(api.termLines('\x0eqx\x0fq')[0], '<i>─</i><i>│</i>q', 'line drawing');
  assert.equal(api.termLines('日─')[0], '<i class="w2">日</i><i>─</i>', 'wide characters take two columns');
  const s = api.consoleScreen({ ansi_content: 'old 1\nold 2\nrow 1\nrow 2\n\n', width: 80, height: 3 });
  assert.deepEqual([s.rows, s.cols, s.height], [['row 1', 'row 2', ''], 80, 3], 'the visible rows, not the scrollback');
}

// ---- keys and modifiers ----
{
  const { api } = load();
  const send = (k, m = {}) => api.termKey(k, m).send || null;
  assert.deepEqual(send('a'), { text: 'a' });
  assert.deepEqual(send('a', { shift: true }), { text: 'A' });
  assert.deepEqual(send('c', { ctrl: true }), { key: 'c', ctrl: true, alt: false, shift: false });
  assert.deepEqual(send('up', { ctrl: true, shift: true }), { key: 'up', ctrl: true, alt: false, shift: true });
  for (const [k, m] of [['enter', { ctrl: true }], ['enter', { shift: true }], ['enter', { alt: true, shift: true }], ['tab', { ctrl: true }], ['escape', { ctrl: true }], ['backspace', { shift: true }],
    ['1', { ctrl: true }], ['3', { ctrl: true }], ['!', { ctrl: true }], ['(', { ctrl: true, alt: true }], ['{', { ctrl: true }], ['#', { ctrl: true }], ['é', { alt: true }]])
    assert.ok(api.termKey(k, m).why && !api.termKey(k, m).send, `${k} ${JSON.stringify(m)} is never changed into another key`);
  assert.ok(send('tab', { shift: true }) && send('enter', { alt: true }) && send('[', { ctrl: true }) && send('1', { alt: true }));
  for (const [k, same] of [['m', 'Enter'], ['M', 'Enter'], ['j', 'New line'], ['i', 'Tab'], ['h', 'Bksp'], ['[', 'Escape']]) assert.ok(api.termKey(k, { ctrl: true }).label.includes(same), `Ctrl+${k} says what it does`);
  const all = new Set([...api.TERM_LETTERS, ...api.TERM_SYMBOLS.flat()].join(''));
  for (let c = 33; c < 127; c++) { const ch = String.fromCharCode(c); assert.ok(all.has(ch) || all.has(ch.toLowerCase()), `the keyboard has ${ch}`); }
  assert.deepEqual(['off', 'once', 'lock'].map(api.termTapMod), ['once', 'lock', 'off']);
  const real = (key, o = {}) => api.termPhysical(Object.assign({ key, ctrlKey: false, altKey: false, shiftKey: false, metaKey: false }, o));
  assert.deepEqual(real('A', { shiftKey: true }), { key: 'A', mods: { ctrl: false, alt: false } });
  assert.deepEqual(real('Escape').key, 'escape');
  assert.deepEqual(real('Tab', { shiftKey: true }), { key: 'tab', mods: { ctrl: false, alt: false, shift: true } });
  assert.deepEqual(real('å', { altKey: true, code: 'KeyA' }), { key: 'a', mods: { ctrl: false, alt: true } });
  assert.deepEqual(real('@', { ctrlKey: true, altKey: true, getModifierState: (m) => m === 'AltGraph' }), { key: '@', mods: {} });
  for (const [k, o] of [['a', { isComposing: true }], ['a', { keyCode: 229 }], ['Dead', {}], ['Process', {}]]) assert.equal(real(k, o), 'wait', 'composed text is never sent twice');
  for (const [k, o] of [['Shift', {}], ['c', { metaKey: true }], ['F6', {}], ['V', { ctrlKey: true, shiftKey: true }]]) assert.equal(real(k, o), null);
}

// ---- sending ----
const screen = (more = {}) => Object.assign({ peer: 'claude', cli: 'claude', control_on: true, pane: 'P1', hash: 'H1', cols: 80, height: 2, ansi: 'SCREEN', cursor: { x: 0, y: 0, on: true },
  mode: '', dead: false, input_unsafe: false, options: [], control: { known: true, tag: null } }, more);
async function open(state = {}, peer = 'claude') {
  const p = load();
  const s = Object.assign({ screen: screen({ peer, cli: peer }), tag: null, n: 0, take: null, keys: null, option: null, alerts: { status: 405, json: {} }, hold: null }, state);
  p.s = s;
  p.env.reply = async ({ url, body }) => {
    if (url.startsWith('/api/terminal/screen')) return { json: Object.assign({}, s.screen, { control: { known: true, tag: s.tag } }) };
    if (url.endsWith('/control')) {
      if (body.action === 'take') { const r = s.take && await s.take(body); if (r) return r; s.tag = 'tag' + ++s.n; return { json: { control: 'id' + s.n, tag: s.tag } }; }
      if (body.action === 'end') s.tag = null;
      return { json: { ok: true } };
    }
    if (url.endsWith('/keys')) { if (s.hold) await s.hold; return (s.keys && s.keys(body)) || { json: { result: 'sent' } }; }
    if (url.endsWith('/option')) return s.option(body);
    if (url.startsWith('/api/operator/prompt/')) return s.alerts;
    throw new Error('unexpected ' + url);
  };
  p.to = (end) => p.calls.filter(c => c.url.endsWith(end)).map(c => c.body);
  p.api.openTerminal(peer);
  await settle();
  return p;
}
{ // looking sends nothing. The first key takes control. Keys typed meanwhile wait, then go in order
  let free; const hold = new Promise(r => { free = r; });
  const p = await open({ hold });
  assert.ok(p.calls.every(c => !c.body || c.url.startsWith('/api/operator/prompt/alerts')), 'nothing but reading');
  assert.ok(p.calls.every(c => c.o.headers['X-PeerSwarm-Session'] === '1' && c.o.cache === 'no-store' && c.o.credentials === 'same-origin' && !('X-Operator-Token' in c.o.headers)));
  p.api.termPress('h'); await settle();
  p.api.termPress('i'); p.api.termPress('!'); p.api.termPress('enter'); await settle();
  assert.equal(p.to('/keys').length, 1, 'one request at a time');
  free(); await settle();
  assert.deepEqual(p.to('/keys').map(b => [b.seq, b.control, b.pane, b.keys]), [
    [1, 'id1', 'P1', [{ text: 'h' }]], [2, 'id1', 'P1', [{ text: 'i!' }, { key: 'enter', ctrl: false, alt: false, shift: false }]]]);
  assert.equal(p.to('/control').filter(b => b.action === 'take').length, 1);
  assert.ok(p.el('tmCtl').innerHTML.includes("You're controlling claude"));
}
for (const [why, answer] of [['lost', 'lost'], ['server error', { status: 500, json: {} }], ['unknown', { json: { result: 'unknown' } }], ['repeated', { status: 409, json: { code: 'repeated', error: 'x' } }], ['not JSON', { json: null }]]) {
  const p = await open({ keys: () => answer });
  p.api.termPress('y'); p.api.termPress('enter'); p.api.termPress('enter'); await settle();
  assert.equal(p.to('/keys').length, 1, `${why}: never sent again, and nothing waiting is sent`);
  assert.deepEqual([p.api.T().queue.length, p.api.T().control], [0, null], `${why}: that control is never used again`);
  assert.ok(p.el('tmNotes').innerHTML.includes('It may have been sent. Check the screen'), why);
  p.s.keys = null;
  p.api.termPress('a'); await settle();
  assert.deepEqual(p.to('/keys').slice(1).map(b => [b.control, b.seq]), [['id2', 1]], `${why}: the next key takes a new control first`);
}
{ // a clear refusal says so, and drops what was waiting
  const p = await open({ keys: () => ({ status: 409, json: { code: 'copy_mode', error: 'tmux is in copy mode, so nothing was sent.' } }) });
  p.api.termPress('y'); p.api.termPress('enter'); await settle();
  assert.ok(p.to('/keys').length === 1 && p.api.T().queue.length === 0 && p.el('tmNotes').innerHTML.includes('nothing was sent'));
}
{ // PeerSwarm is typing: one more short wait, then it gives up without sending
  const p = await open({ take: () => ({ status: 409, json: { code: 'peerswarm_typing' } }) });
  p.api.termPress('enter'); await settle();
  assert.deepEqual([p.to('/control').length, p.to('/keys').length, p.api.T().queue.length], [2, 0, 0]);
  assert.ok(p.el('tmNotes').innerHTML.includes('PeerSwarm is still typing, so nothing was sent'));
}
{ // another device: a key never takes control back by itself
  const p = await open({ take: (b) => b.from_other ? null : { status: 409, json: { code: 'other_device' } } });
  p.s.tag = 'theirs';
  p.api.termPress('a'); await settle(); p.api.termPress('b'); await settle();
  assert.deepEqual([p.to('/control').length, p.to('/keys').length], [1, 0]);
  assert.ok(p.el('tmCtl').innerHTML.includes('Take control'));
  await p.api.TERM_ACT['term-take'](); await settle();
  assert.equal(p.to('/keys').length, 0, 'taking control sends nothing');
  p.api.termPress('c'); await settle();
  assert.deepEqual(p.to('/keys').map(b => b.keys), [[{ text: 'c' }]]);
  // and when someone else takes it, this one knows, and its modifiers turn off
  p.api.TERM_ACT['term-mod']({ mod: 'ctrl' });
  p.s.tag = 'theirs'; p.env.now += 10; p.api.termPoll(); await settle();
  assert.ok(p.api.T().control === null && p.api.T().lost && p.api.T().mods.ctrl === 'off' && p.el('tmNotes').innerHTML.includes('Another device took control'));
  // once nobody has control, it's only viewing again
  p.s.tag = null; p.env.now += 10; p.api.termPoll(); await settle();
  assert.ok(!p.api.T().lost && p.el('tmCtl').innerHTML.includes('Viewing claude'));
}
{ // modifiers: for one key, or until turned off. A refused key is never sent without them
  const p = await open();
  const mod = (m) => p.api.TERM_ACT['term-mod']({ mod: m }), st = () => p.api.T().mods;
  mod('ctrl'); p.api.termPress('c'); await settle();
  assert.equal(st().ctrl, 'off');
  mod('alt'); mod('alt'); p.api.termPress('x'); p.api.termPress('enter'); await settle();
  assert.equal(st().alt, 'lock'); mod('alt'); assert.equal(st().alt, 'off');
  mod('ctrl'); p.api.termPress('enter'); mod('ctrl'); p.api.termPress('1'); await settle();
  assert.ok(p.el('tmNotes').innerHTML.includes('send Ctrl+1 correctly, so nothing was sent'));
  mod('alt'); p.api.termPress('c', { ctrl: true }); await settle();   // a page modifier and a real one together
  const k = (key, ctrl, alt) => ({ key, ctrl, alt, shift: false });
  assert.deepEqual(p.to('/keys').flatMap(b => b.keys), [k('c', true, false), k('x', false, true), k('enter', false, true), k('c', true, true)]);
}
{ // text and paste: never more than one line, and never Enter
  const p = await open();
  for (const bad of ['a\nb', 'a\r', 'a b', 'a\x1b[201~', 'x'.repeat(1801), '']) assert.equal(p.api.termText(bad), false);
  assert.equal(p.api.termText('café 🙂; $(x)'), true); await settle();
  assert.deepEqual(p.to('/keys').flatMap(b => b.keys), [{ text: 'café 🙂; $(x)' }]);
}
for (const [why, info] of [['view only', { control_on: false }], ['not running', { dead: true }], ['copy mode', { mode: 'copy-mode' }], ['other panes', { input_unsafe: true }]]) {
  const p = await open({ screen: screen(info) });
  p.api.termPress('enter'); p.api.termText('x'); await settle();
  assert.equal(p.to('/keys').length + p.to('/control').length, 0, why);
}
{ // reading mode can't send or renew anything, and going back checks control first
  const p = await open();
  p.api.termPress('a'); await settle();
  p.api.TERM_ACT['term-mod']({ mod: 'alt' });
  const sent = () => p.calls.filter(c => c.body && c.url.startsWith('/api/terminal/')).length;
  const before = sent();
  p.api.openReading('claude', 'terminal');
  const key = (k) => p.listeners.keydown.forEach(f => f({ key: k, target: p.env.document.body, preventDefault() {}, stopPropagation() {} }));
  p.api.termPress('enter'); p.api.termText('x'); p.api.termPick('o', 'H1'); p.api.termKeep(); await p.api.TERM_ACT['term-leave']();
  key('Enter'); key('a');
  p.listeners.paste.forEach(f => f({ clipboardData: { getData: () => 'pasted' }, target: p.env.document.body, preventDefault() {} }));
  p.listeners.beforeinput.forEach(f => f({ target: { id: 'tmText' }, cancelable: true, inputType: 'insertText', data: 'x', preventDefault() {} }));
  await settle();
  assert.equal(sent(), before);
  key('Escape'); await settle();   // leaves reading mode, and is not sent
  assert.deepEqual([p.env.SHEETS, p.to('/keys').length, p.api.T().mods.alt], [['termSheet'], 1, 'once'], 'back as it was');
  p.api.openReading('claude', 'terminal');
  p.env.now += 15000; p.api.hideSheet('readSheet'); await settle();
  assert.ok(p.api.T().control === null && p.api.T().mods.alt === 'off' && p.el('tmNotes').innerHTML.includes('Your control ended while you were reading'));
}
{ // Escape goes to the terminal, and holding Enter or Escape down sends it once
  const p = await open({}, 'agy');
  const key = (k, o = {}) => { let stopped = 0; p.listeners.keydown.forEach(f => f(Object.assign({ key: k, target: p.env.document.body, preventDefault() {}, stopPropagation() { stopped++; } }, o))); return stopped; };
  assert.equal(key('Escape'), 1, 'the page never sees it, so it never closes the terminal');
  key('Escape', { repeat: true }); key('Enter'); key('Enter', { repeat: true }); key('Escape', { isComposing: true }); await settle();
  assert.deepEqual(p.to('/keys').flatMap(b => b.keys).map(k => k.key), ['escape', 'enter']);
  assert.deepEqual(p.env.SHEETS, ['termSheet']);
  assert.ok(p.el('tmPanel').innerHTML.includes('may stop its current work'));
}
{ // suggestions: only on a pick, with the exact screen they were drawn for
  const opts = [{ id: 'choose-2', label: '2. <b>Yes</b>' }];
  const answer = { json: { result: 'stopped', sent: ['Down'], steps: 2 } };
  const p = await open({ screen: screen({ options: opts }), option: () => answer });
  assert.equal(p.api.T().tab, 'options', 'it starts on them');
  assert.ok(p.el('tmPanel').innerHTML.includes('2. &lt;b&gt;Yes&lt;/b&gt;'));
  p.api.termPick('choose-2', 'H1'); await settle();
  assert.equal(p.calls.filter(c => c.body && c.url.startsWith('/api/terminal/')).length, 0, 'not in the first moment');
  p.env.now += 700;
  p.api.termPick('choose-2', 'OLD'); p.api.termPick('made-up', 'H1'); await settle();
  assert.equal(p.to('/option').length, 0);
  p.api.termPick('choose-2', 'H1'); p.api.termPick('choose-2', 'H1'); await settle();
  assert.deepEqual(p.to('/option'), [{ peer: 'claude', pane: 'P1', control: 'id1', seq: 1, option: 'choose-2', hash: 'H1' }], 'once, with no keys or label');
  assert.ok(p.el('tmNotes').innerHTML.includes('Stopped. Sent Down.'));
  // the screen changes: they go, and the panel doesn't change to keys under a thumb
  p.s.screen = screen({ hash: 'H2' }); p.api.termPoll(); await settle();
  assert.deepEqual([p.api.T().options, p.api.T().tab, p.api.T().hash], [[], 'options', 'H2']);
}
// Keys and text entered while a suggestion runs, or while control is being taken with the button, are never sent,
// whatever the result. The page says so, next to that result.
const NOT_SENT = "Your last keys or text weren't sent";
const no = (code) => ({ status: 409, json: { code, error: `Example ${code}.` } });
for (const [why, setup, shows] of [
  ['done', { answer: { json: { result: 'done', sent: ['Down', 'Enter'], steps: 2 } } }, 'Done. Sent Down, then Enter.'],
  ['stopped', { answer: { json: { result: 'stopped', sent: ['Down'], steps: 2 } } }, 'Stopped. Sent Down.'],
  ['no answer', { answer: 'lost' }, 'It may have been sent.'],
  ['unknown', { answer: { json: { result: 'unknown' } } }, 'It may have been sent.'],
  ['refused', { answer: no('screen_changed') }, 'Example screen_changed.'],
  ['control ended', { answer: no('control_ended') }, 'Example control_ended.'],
  ['another device takes control', { answer: { json: { result: 'stopped', sent: [], steps: 2 } }, taken: true }, 'Stopped. Sent'],
  ['control refused', { take: no('other_device') }, 'Another device has control'],
  ['PeerSwarm is typing', { take: no('peerswarm_typing') }, 'PeerSwarm is still typing'],
  ['control has no answer', { take: 'lost' }, 'Control couldn&#39;t be taken'],
  ['Take control refused', { take: no('peerswarm_typing'), button: true }, 'PeerSwarm is still typing'],
]) await check(`input while busy: ${why}`, async () => {
  let free, fails = setup.take === 'lost' ? 1 : 2; const hold = new Promise(r => { free = r; });   // it tries again only if PeerSwarm is typing
  if (why === 'control refused') fails = 1;
  const p = await open({ screen: screen({ options: [{ id: 'menu-2', label: 'Two' }] }), option: async () => { await hold; return setup.answer; },
    take: setup.take ? async () => { await hold; return fails-- > 0 ? setup.take : null; } : null });
  const notes = () => p.el('tmNotes').innerHTML;
  p.env.now += 700;
  if (setup.button) p.api.TERM_ACT['term-take'](); else p.api.termPick('menu-2', 'H1');
  await settle();
  p.api.termPress('enter');
  p.el('tmText').value = 'typed text'; p.api.TERM_ACT['term-type']();
  if (setup.taken) { p.s.tag = 'theirs'; p.env.now += 10; p.api.termPoll(); }
  await settle();
  assert.ok(notes().includes(NOT_SENT), 'it says so at once');
  free(); await settle();
  assert.deepEqual([p.to('/keys').length, p.api.T().queue.length, p.el('tmText').value], [0, 0, 'typed text'], 'nothing is sent, and the text stays in its box');
  assert.ok(notes().includes(shows) && notes().includes(NOT_SENT), 'both messages: ' + notes());
  // The next key sends only itself.
  p.s.take = null; p.s.tag = null; p.env.now += 10; p.api.termPoll(); await settle();
  p.api.termPress('z'); await settle();
  assert.deepEqual(p.to('/keys').flatMap(b => b.keys), [{ text: 'z' }]);
  assert.ok(!notes().includes(NOT_SENT));
});
await check('reading mode drops what was waiting', async () => {
  let free; const hold = new Promise(r => { free = r; });
  const p = await open({ hold });
  p.api.termPress('a'); await settle(); p.api.termPress('enter'); await settle();
  p.api.openReading('claude', 'terminal');
  free(); await settle();
  p.api.hideSheet('readSheet'); await settle();
  assert.ok(p.el('tmNotes').innerHTML.includes(NOT_SENT));
  p.api.termPress('z'); await settle();
  assert.deepEqual(p.to('/keys').flatMap(b => b.keys), [{ text: 'a' }, { text: 'z' }]);
});
await check('signing out while reading sends and reads nothing more', async () => {
  const p = await open();
  p.api.termPress('a'); await settle();
  p.api.openReading('claude', 'terminal'); await settle();
  const before = p.calls.length;
  p.env.reply = async () => ({ status: 401, json: { code: 'auth_required' } });
  p.api.termPoll(); await settle();
  assert.deepEqual([p.calls.length - before, p.env.SHEETS, p.api.T()], [1, [], null]);
});
await check('the Suggestions count changes without touching the text box', async () => {
  const p = await open();
  p.api.T().tab = 'keys'; p.api.T().phone = true; p.el('tmText').value = 'half a mess';
  const panel = p.el('tmPanel').innerHTML = 'the same panel';
  p.s.screen = screen({ hash: 'H2', options: [{ id: 'menu-1', label: 'One' }] }); p.api.termPoll(); await settle();
  assert.deepEqual([p.el('tmSug').textContent, p.el('tmText').value, p.el('tmPanel').innerHTML], ['Suggestions (1)', 'half a mess', panel]);
});
{ // nothing opens, closes or is marked as seen by itself. Alerts work if they are there
  const alerts = { json: { ok: true, peer: 'claude', devices: 1, alerts: [{ id: 'a1', label: 'approval', first: { at: 'x', result: 'sent' }, seen_at: null }] } };
  const p = await open({ alerts });
  p.api.termPress('a'); await settle(); await settle();
  assert.equal(p.to('/seen').length, 0);
  assert.ok(p.el('tmNotes').innerHTML.includes('Mark seen'));
  p.api.TERM_ACT['term-seen']({ id: 'a1' }); await settle();
  assert.deepEqual(p.to('/seen'), [{ peer: 'claude', id: 'a1' }]);
}
{ // Done with text that may not be sent: a message, and nothing to confirm
  const text = 'You may have unsent text. Reminders wait up to 10 minutes.';
  const p = await open();
  const notes = () => p.el('tmNotes').innerHTML;
  p.api.termPress('a'); await settle();
  p.s.screen = screen({ unsent_text: true }); p.env.now += 10; p.api.termPoll(); await settle();
  assert.ok(!notes().includes(text), 'not while they have control');
  p.api.TERM_ACT['term-done'](); await settle();
  assert.ok(notes().includes(text) && p.to('/control').at(-1).action === 'end');
  assert.equal(p.to('/keys').length, 1);
  p.s.screen = screen({ unsent_text: false }); p.env.now += 10; p.api.termPoll(); await settle();
  assert.ok(!notes().includes(text));
}
{ // why reminders are paused, in plain words. An unconfirmed alert is never called fixed
  const said = async (paused) => {
    const p = await open({ alerts: { json: { ok: true, peer: 'claude', devices: 1, alerts: [{ id: 'a1', label: 'approval', first: { at: 'x', result: 'sent' }, reminder_count: 0, reminders: [], paused, next_reminder_at: null, seen_at: null }] } } });
    await settle();
    return p.el('tmNotes').innerHTML;
  };
  for (const [paused, text] of [['cannot_read', 'read the screen, so reminders are paused.'], ['dismissed', 'Dismissed, so reminders are paused.'],
    ['unconfirmed', 'confirm this is still happening, so reminders are paused.'], ['waiting', 'Waiting for the other alert.'],
    ['something_new', 'Reminders are paused.'], ['toString', 'Reminders are paused.'], ['<img src=x>', 'Reminders are paused.']]) {
    const html = await said(paused);
    assert.ok(html.includes(text) && html.includes('Mark seen') && !/<img|fixed|undefined|native code/.test(html), `${paused}: ${html}`);
  }
  assert.ok(!/paused|Waiting/.test(await said(null)));
}
{ // a key refused because the lock is busy: nothing was sent. It's never sent again, and control stays
  const p = await open({ keys: () => ({ status: 409, json: { code: 'peerswarm_typing', error: 'PeerSwarm is typing here, so nothing was sent.' } }) });
  p.api.termPress('y'); await settle();
  assert.deepEqual([p.to('/keys').length, p.api.T().control.id], [1, 'id1']);
  assert.ok(p.el('tmNotes').innerHTML.includes('so nothing was sent') && !p.el('tmNotes').innerHTML.includes('may have been sent'));
  p.s.keys = null;
  p.api.termPress('n'); await settle();
  assert.deepEqual(p.to('/keys').map(b => [b.seq, b.keys[0].text]), [[1, 'y'], [2, 'n']], 'the next key is a new request');
}
{ // closing, hiding, signing out and another coordinator
  const p = await open();
  p.api.termPress('a'); await settle();
  p.env.now += 100;
  assert.equal(p.view.draws.length > 0, true);
  p.api.hideSheet('termSheet'); await settle();
  assert.deepEqual(p.to('/control').map(b => b.action), ['take', 'end']);
  assert.ok(p.calls.at(-1).o.keepalive && p.api.T() === null && p.view.draws.length === 0 && p.el('tmPanel').innerHTML === '');

  const q = await open();
  q.api.termPress('a'); await settle();
  q.api.TERM_ACT['term-mod']({ mod: 'shift' });
  q.env.document.hidden = true; q.listeners.visibilitychange.forEach(f => f()); await settle();
  assert.ok(q.to('/control').at(-1).action === 'end' && q.api.T().mods.shift === 'off');

  const r = await open();
  let late; r.env.reply = () => new Promise(done => { late = done; });
  r.api.T().polling = false; r.api.termPoll(); await settle();
  const answer = late;
  r.env.reply = async () => ({ status: 401, json: {} });
  r.api.openTerminal('codex'); await settle();
  assert.ok(r.env.signedOut === 1 && r.api.T() === null && r.view.draws.length === 0, 'a 401 clears it');
  answer({ json: screen() }); await settle();
  assert.equal(r.view.draws.length, 0, 'a late answer is never shown');

  const s = await open({ keys: () => ({ status: 401, json: {} }) });
  s.api.termPress('a'); s.api.termPress('b'); await settle();
  assert.deepEqual([s.env.signedOut, s.to('/keys').length, s.api.T()], [1, 1, null], 'a refused key is never sent again');
}
// ---- links, with the page's real startup code: the whole script, as a browser runs it ----
const script = page.slice(page.indexOf('<script>') + '<script>'.length, page.lastIndexOf('</script>'));
async function start({ search = '', hash = '', session = true, openSnapshot = false } = {}) {
  const s = { session, calls: [], toasts: [], sw: [], win: {}, every: [], reloads: 0 };
  class El {
    constructor(id = '') { Object.assign(this, { id, dataset: {}, style: { setProperty() {} }, children: [], value: '', innerHTML: '', textContent: '', hidden: false, clientWidth: 400, clientHeight: 300 });
      this.classList = { add() {}, remove() {}, toggle() {}, contains: () => false }; }
    get firstChild() { return this._f ||= new El(); } get lastChild() { return this._l ||= new El(); } get firstElementChild() { return this.firstChild; } get lastElementChild() { return this.lastChild; }
    get parentElement() { return this._p ||= new El(); }
    getBoundingClientRect() { return { left: 0, top: 0, right: 400, bottom: 300, width: 400, height: 300 }; }
    getContext() { return new Proxy({}, { get: () => () => ({ addColorStop() {}, width: 0 }), set: () => true }); }
    querySelector() { return null; } querySelectorAll() { return []; } closest() { return null; } contains() { return false; } matches() { return false; }
    addEventListener() {} removeEventListener() {} setAttribute() {} getAttribute() { return null; } removeAttribute() {} insertAdjacentHTML() { this.children.push(new El()); } appendChild() {} remove() {} focus() {} blur() {} scrollIntoView() {} setPointerCapture() {}
  }
  const els = new Map(), el = (id) => { if (!els.has(id)) els.set(id, new El(id)); return els.get(id); };
  const location = { pathname: '/', search, hash, origin: 'http://localhost:7788', host: 'localhost:7788', reload() { s.reloads++; s.atReload = s.run(`[TERM === null, SHEETS.includes('termSheet'), $('tmPanel').innerHTML, TERM_VIEW.rows.length]`); } };
  const at = (url) => { const u = new URL(String(url || '') || location.hash, 'http://localhost:7788/' + location.search + location.hash); location.search = u.search; location.hash = u.hash; };
  const stack = [{ state: null, url: location.search + hash }]; let i = 0;
  const history = {
    get state() { return stack[i].state; },
    pushState(state, _t, url) { at(url); stack.splice(++i, stack.length, { state, url: location.search + location.hash }); },
    replaceState(state, _t, url) { at(url); stack[i] = { state, url: location.search + location.hash }; },
    back() { if (!i) return; i--; at('/' + stack[i].url); (s.win.popstate || []).forEach(f => f({ state: stack[i].state })); },
  };
  const peers = ['agy', 'claude', 'codex'].map(id => ({ id, cli: id, vendor: 'x', status: 'idle', schedule_state: 'active', pane_alive: true }));
  const ctx = {
    location, history, console, URL, URLSearchParams, AbortController, TextEncoder, Intl, performance, HTMLElement: El, Element: El,
    document: { body: el('body'), documentElement: el('html'), activeElement: el('body'), hidden: false, getElementById: el, querySelector: () => null, querySelectorAll: (q) => (q === '.tv.inpage' && els.has('term-agy') ? [el('term-agy')] : []), createElement: () => new El(), contains: () => true, addEventListener() {} },
    navigator: { onLine: true, userAgent: 'test', serviceWorker: { register: async () => ({}), addEventListener: (n, f) => { if (n === 'message') s.sw.push(f); } } },
    isSecureContext: true, innerWidth: 400, innerHeight: 800, devicePixelRatio: 1, CSS: { escape: String }, getComputedStyle: () => ({ getPropertyValue: () => '' }),
    localStorage: { getItem: () => null, setItem() {}, removeItem() {} }, matchMedia: () => ({ matches: false, addEventListener() {} }),
    BroadcastChannel: class { constructor() { s.tabs = this; } postMessage() {} },
    EventSource: class { constructor() { s.on = {}; } addEventListener(n, f) { s.on[n] = f; } close() {} }, requestAnimationFrame: () => 0, cancelAnimationFrame() {}, scrollTo() {},
    setTimeout: () => 0, clearTimeout() {}, setInterval: (f) => s.every.push(f), clearInterval: (n) => { if (n) s.every[n - 1] = null; },
    addEventListener: (n, f) => (s.win[n] ||= []).push(f), removeEventListener() {},
    fetch: async (url, o = {}) => {
      const path = String(url).split('?')[0];
      s.calls.push((o.method || 'GET') + ' ' + path);
      const reply = (status, json) => ({ ok: status < 400, status, headers: { get: () => null }, json: async () => json, text: async () => '', clone() { return this; } });
      if (path === '/api/operator/session') return reply(200, { session: { active: s.session, via: s.session ? 'passkey' : null }, passkeys: { enabled: false } });
      if (path === '/api/snapshot') return s.session || openSnapshot ? reply(200, { server_time: new Date().toISOString(), project: 'test', master: 'agy', capabilities: [], peers }) : reply(401, {});
      if (path === '/api/operator/logout') { s.session = false; return reply(200, { ok: true, locked: true, auth_epoch: 1, sessions_revoked: 1 }); }
      if (path === '/api/terminal/screen') return s.session ? reply(200, screen({ peer: 'x' })) : reply(401, { code: 'auth_required' });
      return reply(404, {});
    },
  };
  ctx.window = ctx.self = ctx.globalThis = ctx;
  vm.createContext(ctx);
  vm.runInContext(script, ctx, { filename: 'src/dashboard.html' });
  s.run = (code) => vm.runInContext(code, ctx);
  s.wait = async () => { for (let n = 0; n < 8; n++) { await new Promise(r => setImmediate(r)); } };
  s.open = () => s.run('TERM && SHEETS.includes("termSheet") ? TERM.peer : null');
  s.location = location; s.history = history;
  await s.wait();
  return s;
}
const links = {
  async 'a new window'() {
    const s = await start({ hash: '#terminal/claude' });
    assert.equal(s.open(), 'claude');
    return s;
  },
  async 'a new window with ?inbox=1'() {
    const s = await start({ search: '?inbox=1', hash: '#terminal/claude' });
    assert.equal(s.open(), 'claude');
    return s;
  },
  async 'a new window with ?inbox=1 and no terminal link'() {
    const s = await start({ search: '?inbox=1' });
    assert.deepEqual([s.open(), s.location.hash, s.run('UI.tab')], [null, '#now', 'now']);
    return s;
  },
  async 'signing in first, when the server shows nothing until then'() {
    const s = await start({ hash: '#terminal/claude', session: false });
    assert.deepEqual([s.open(), s.run('SNAP'), s.location.hash], [null, null, '#terminal/claude']);
    s.session = true;
    await s.run('loadAuthStatus().then(() => refreshSnapshot())');
    await s.wait();
    assert.equal(s.open(), 'claude');
    return s;
  },
  async 'signing in first, when the server shows the dashboard anyway'() {
    const s = await start({ hash: '#terminal/claude', session: false, openSnapshot: true });
    assert.deepEqual([s.open(), s.run('TERM_WAITING')], [null, 'claude']);
    assert.ok(!s.calls.some(c => c.includes('/api/terminal/')), 'nothing is read before signing in');
    s.session = true;
    await s.run('loadAuthStatus()');
    s.every.filter(Boolean).forEach(f => f());
    await s.wait();
    assert.deepEqual([s.open(), s.run('TERM_WAITING')], ['claude', null]);
    return s;
  },
  async 'an open dashboard, then another coordinator'() {
    const s = await start();
    assert.equal(s.open(), null);
    const tap = async (peer) => { s.sw.forEach(f => f({ data: { type: 'open-inbox', ask_id: null, url: `/?inbox=1#terminal/${peer}` } })); await s.wait(); };
    await tap('claude');
    assert.equal(s.open(), 'claude');
    await tap('codex');
    assert.deepEqual([s.open(), s.run('SHEETS.length')], ['codex', 1]);
    return s;
  },
  async 'an unknown coordinator'() {
    const s = await start({ hash: '#terminal/nobody' });
    assert.deepEqual([s.open(), s.run('SHEETS.length')], [null, 0]);
    assert.ok(s.run(`$('toastText').textContent`).includes('No coordinator with that name') && !s.calls.some(c => c.includes('/api/terminal/')));
    return s;
  },
  async 'Back'() {
    const s = await start({ hash: '#terminal/claude' });
    assert.equal(s.open(), 'claude');
    s.history.back();
    await s.wait();
    assert.deepEqual([s.open(), s.run('TERM'), s.run('SHEETS.length'), s.location.hash.startsWith('#terminal')], [null, null, 0, false]);
    return s;
  },
};
// The stream (#158). A tick updates the Consoles' times without drawing the screens again, and new panes draw them. The
// closed terminal has no timers and reads nothing.
{
  const s = await start();
  const timers = s.every.length, before = s.calls.length;
  s.run("go('swarm', 'consoles')");
  const pane = (text, at) => ({ peer_id: 'agy', ansi_content: text, plain_content: text, width: 80, height: 2, content_hash: text, updated_at: at });
  const send = (name, data) => s.on[name]({ data: JSON.stringify(data) });
  const label = () => s.run(`$('termat-agy').textContent`);
  send('panes', { redaction_rev: 'r1', panes: { agy: pane('one', '2026-12-01T10:00:00Z') } });
  s.run(`globalThis.drawn = 0; { const v = $('term-agy')._view, draw = v.draw, clear = v.clear; v.draw = (d) => { drawn++; draw(d); }; v.clear = () => { globalThis.cleared = true; clear(); }; }`);
  s.run(`PANES.agy.updated_at = new Date().toISOString()`);
  send('tick', { server_time: new Date().toISOString() });
  assert.ok(label().includes('80') && s.run('drawn') === 0, 'a tick only updates the time');
  send('panes', { redaction_rev: 'r1', panes: { agy: pane('two', new Date().toISOString()) } });
  assert.deepEqual([s.run('drawn'), s.run('!!globalThis.cleared')], [1, false], 'new output is drawn');
  send('panes', { redaction_rev: 'r2', panes: { agy: pane('two', new Date().toISOString()) } });
  assert.deepEqual([s.run('drawn'), s.run('cleared')], [2, true], 'new redaction clears the screen and draws it again');
  for (let i = 0; i < 5; i++) send('tick', { server_time: new Date().toISOString() });
  await s.wait();
  assert.deepEqual([s.every.length, s.calls.slice(before).filter(c => c.includes('/api/terminal/') || c.includes('/prompt/'))], [timers, []], 'the closed terminal does nothing');
  s.run("openReading('agy', 'console')");
  assert.equal(s.every.filter(Boolean).length, timers + 1, 'reading mode has one timer');
  s.run("hideSheet('readSheet')");
  assert.equal(s.every.filter(Boolean).length, timers, 'and it stops when reading mode closes');
}

// Lock with the terminal open: here, in another tab, or on another device. It's closed and cleared before the page reloads.
for (const [where, lock] of [['here', (s) => s.run('lockAll()')], ['in another tab', (s) => s.tabs.onmessage({ data: { type: 'locked' } })],
  ['on another device', (s) => { s.session = false; return s.run('termPoll()'); }]]) {
  const s = await start({ hash: '#terminal/claude' });
  assert.ok(s.open() === 'claude' && s.run('TERM_VIEW.rows.length') > 0, where);
  await lock(s);
  await s.wait();
  assert.deepEqual([s.reloads, Array.from(s.atReload)], [1, [true, false, '', 0]], `Lock ${where}`);
}

// Cases that wait for another branch. Each must fail until it's here, and then be taken off this list.
const WAITING = [];
for (const [name, run] of Object.entries(links)) {
  let failed = null, s = null;
  try { s = await run(); } catch (e) { failed = e; }
  if (WAITING.includes(name)) {
    assert.ok(failed && failed.code === 'ERR_ASSERTION', `"${name}" works now, so take it off the WAITING list`);
    console.log(`WAITING for the combined branch: ${name}`);
    continue;
  }
  if (failed) throw new Error(`${name}: ${failed.stack}`);
  assert.ok(!s.calls.some(c => c.startsWith('POST /api/terminal/') || c.includes('prompt/seen')), `${name}: opening only looks`);
}
console.log('dashboard_terminal.mjs: all checks passed');
