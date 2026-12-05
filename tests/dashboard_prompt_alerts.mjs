// Alerts that paged the operator (item #271): the tiles at the top of Needs-you, the alert's page with the saved screen,
// Seen, the way to the terminal and the quiet list of ended alerts, in src/dashboard.html.
// Runs the page's own code in node:vm with a stub snapshot and a stub server.
// Covers: a server without `prompt_alerts`, the order, the tile and the ended row, the page for each answer the server
// can give (a screen, none, signed out, an older server, an error, an alert that's gone), that the screen and every
// field are only ever drawn as text, what Seen sends and shows, that a closed page keeps no screen, and #alert links,
// including the push's #alert/<peer> with no ID (ask #111): the newest active alert, waiting for fresh data, or the terminal.
import assert from 'node:assert/strict';
import { readFileSync } from 'node:fs';
import vm from 'node:vm';

const page = readFileSync(new URL('../src/dashboard.html', import.meta.url), 'utf8');
function cut(from, to) {
  const i = page.indexOf(from);
  assert.ok(i >= 0 && page.indexOf(from, i + 1) < 0, `marker not found once: ${from}`);
  const j = page.indexOf(to, i);
  assert.ok(j > i, `end marker not found: ${to}`);
  return page.slice(i, j);
}
const code = [
  cut('// ---------- Alerts that paged you (item #271) ----------', '// ---------- /Alerts that paged you ----------'),
  cut('function applyRoute() {', "// An alert's link, #terminal/<peer>."),
  'this.app = { promptAlerts, paUnseen, paFind, paTile, paPastRow, paDoc, paLoad, paSeen, paForget, paRepaint, paTerminal, openPromptAlert, applyRoute, PA_SEEN, waiting: () => PA_WAIT };',
].join('\n');

const esc = (s) => String(s ?? '').replace(/[&<>"']/g, c => ({ '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;' }[c]));
const NOW = Date.parse('2026-12-05T12:00:00Z');
const at = (minsAgo) => new Date(NOW - minsAgo * 60000).toISOString().replace('.000Z', 'Z');
const HOSTILE = '<img src=x onerror=alert(1)><script>x</script>"\'&';
const row = (peer, id, over = {}) => Object.assign({ peer, id, source: 'check', label: 'approval', first_at: at(12), reminder_count: 2, paused: null,
  seen_at: null, active: true, terminal_link: `/?inbox=1#terminal/${peer}` }, over);
const ROWS = () => [
  row('codex', 'c-seen', { source: 'ds', label: 'usage', first_at: at(40), reminder_count: 3, seen_at: at(25) }),
  row('claude', 'a-new'),
  row('agy', 'g-old', { first_at: at(30), reminder_count: 0, paused: 'cannot_read' }),
  row('claude', 'a-ended', { first_at: at(170), active: false, ended_at: at(160), reminder_count: 1 }),
  row('agy', 'g-ended', { source: 'ds', label: 'question', first_at: at(400), active: false, ended_at: at(300), reminder_count: 0, seen_at: at(350) }),
];

// The page's code reads the clock while it draws, not only when it loads: it gets NOW, so the test does not depend on today's time.
const FixedDate = class extends Date { static now() { return NOW; } };

function make(snap, server = {}) {
  const did = [];
  const c = {
    did, SNAP: snap, SNAP_FROM_CACHE: false, DOC: null, HTML_CACHE: {}, AUTH: { gen: 1 }, unlocked: true, sheetOpen: false,
    TABS: ['now', 'swarm'], UI: { tab: 'now' }, location: { hash: '' }, Date: FixedDate, Object, Array, Number, String, Set, encodeURIComponent, decodeURIComponent,
    esc, ms: (iso) => { const t = iso ? new Date(iso).getTime() : NaN; return isNaN(t) ? null : t; },
    fmtSecs: (s) => `${Math.round(s / 60)}m`, clock: (iso) => `at ${String(iso).slice(11, 16)}`, agoWords: (iso) => `${Math.round((NOW - Date.parse(iso)) / 60000)}m ago`,
    pill: (cls, text) => `<pill ${cls}>${esc(text)}</pill>`, pn: (id) => `<pn>${esc(id)}</pn>`, CHEV: '<chev>',
    termPaused: (p) => (p === 'cannot_read' ? "Can't read the screen, so reminders are paused." : 'Reminders are paused.'),
    peerOf: (id) => (['claude', 'codex', 'agy'].includes(id) ? { id, status: id === 'claude' ? 'asking' : 'busy' } : null),
    statusEvidence: (p) => (p && p.status === 'asking' ? { status: 'asking' } : null),
    isUnlocked: () => c.unlocked, authResultCurrent: (g) => g === c.AUTH.gen,
    docLive: (doc) => !!doc && c.DOC === doc && c.sheetOpen,
    openDoc: (d) => { c.DOC = Object.assign({ title: 'Detail', text: '' }, d); c.sheetOpen = true; did.push(['doc', c.DOC.title]); },
    renderDoc: () => did.push(['draw']), $: () => null,
    history: { state: null, replaceState: (_s, _t, hash) => { c.location.hash = hash; } },
    toast: (text, o) => did.push(['toast', text, !!(o && o.error)]), openSettings: (msg) => did.push(['settings', msg]),
    renderChrome: () => {}, renderNeeds: () => did.push(['needs']), refreshSnapshot: () => did.push(['refresh']), closeAllSheets: () => { c.sheetOpen = false; did.push(['close-all']); },
    setTab: (t) => did.push(['tab', t]), openTerminalLink: (peer) => did.push(['terminal', peer]),
    termFetch: async (url, body, ms) => {
      did.push(['post', url, JSON.stringify(body)]);
      const answer = (url.endsWith('/seen') ? server.seen : server.alerts) || { status: 404, d: { error: 'not found' } };
      if (answer.throws) throw new Error('offline');
      return { status: answer.status, d: answer.d || {}, ok: answer.status === 200 && !!answer.d };
    },
  };
  c.ms2 = (iso) => c.ms(iso) || 0;
  const realNow = Date.now; Date.now = () => NOW;
  try { vm.runInNewContext(code, c); } finally { Date.now = realNow; }
  return c;
}
const posts = (c) => c.did.filter(x => x[0] === 'post');
const noMarkup = (html, what) => { for (const bad of ['<img', '<script', 'onerror=alert(1)>']) assert.ok(!html.includes(bad), `${what}: ${bad}`); };

// ---------- The list ----------
// A server from before the feature, or a broken value: nothing is drawn, and nothing is asked.
for (const snap of [{}, { prompt_alerts: null }, { prompt_alerts: 'x' }, { prompt_alerts: [null, 5, {}, { peer: 'claude' }, { id: 'x' }, { peer: 'claude', id: '' }] }]) {
  const c = make(snap);
  assert.deepEqual([c.app.promptAlerts().length, c.app.paUnseen().length, posts(c).length], [0, 0, 0]);
}
let c = make({ prompt_alerts: ROWS() });
// Not yet seen first (the oldest page first), then seen, then ended (the newest first).
assert.deepEqual(c.app.promptAlerts().map(a => a.id), ['g-old', 'a-new', 'c-seen', 'a-ended', 'g-ended']);
assert.deepEqual(c.app.paUnseen().map(a => a.id), ['g-old', 'a-new']);
// `ended_at` alone also means ended, and a missing `active` means active.
c = make({ prompt_alerts: [row('claude', 'x', { active: undefined }), row('claude', 'y', { active: true, ended_at: at(1) })] });
assert.deepEqual(c.app.promptAlerts().map(a => [a.id, a.active]), [['x', true], ['y', false]]);

// ---------- The tile and the ended row ----------
c = make({ prompt_alerts: ROWS() });
let tile = c.app.paTile(c.app.paFind('claude', 'a-new'));
for (const part of ['Claude needs you', 'An approval prompt', '>CHECK<', 'Paged you 12m ago', '2 reminders since', 'data-act="palert" data-peer="claude" data-id="a-new"', 'data-act="palert-seen" data-peer="claude" data-id="a-new"']) assert.ok(tile.includes(part), part);
tile = c.app.paTile(c.app.paFind('codex', 'c-seen'));
for (const part of ['Codex needs you', 'A usage page over the prompt', '>DS<', 'Seen 25m ago', 'reminders stopped']) assert.ok(tile.includes(part), part);
assert.ok(!tile.includes('palert-seen'), 'a seen alert has no Seen button');
tile = c.app.paTile(c.app.paFind('agy', 'g-old'));
assert.ok(tile.includes("Can&#39;t read the screen, so reminders are paused.") && !tile.includes('reminders since'), 'a paused alert says why');
let past = c.app.paPastRow(c.app.paFind('claude', 'a-ended'));
for (const part of ['<b>claude</b>', 'Ended 160m ago', 'lasted 10m', '1 reminder<', 'data-act="palert" data-peer="claude" data-id="a-ended"']) assert.ok(past.includes(part), part);
assert.ok(!past.includes('palert-seen') && !past.includes('· seen') && c.app.paPastRow(c.app.paFind('agy', 'g-ended')).includes('no reminders · seen'));
// Every field is another program's text.
c = make({ prompt_alerts: [row('claude', HOSTILE, { source: HOSTILE, label: HOSTILE, paused: HOSTILE }), row('claude', 'e', { source: HOSTILE, label: HOSTILE, active: false, ended_at: at(1) })] });
noMarkup(c.app.paTile(c.app.promptAlerts()[0]), 'tile');
noMarkup(c.app.paPastRow(c.app.promptAlerts()[1]), 'ended row');
noMarkup(c.app.paDoc({ peer: 'claude', id: HOSTILE, state: 'error', msg: HOSTILE }).html, 'page');

// ---------- The alert's page ----------
const detail = (id, over = {}) => Object.assign({ id, source: 'check', label: 'approval', active: true, first: { at: at(12), result: 'accepted' }, reminder_count: 2, reminders: [],
  paused: null, next_reminder_at: new Date(NOW + 8 * 60000).toISOString(), seen_at: null, evidence: { captured_at: at(12), screen: `Do you want to proceed?\n❯ 1. Yes\n${HOSTILE}\n\n\n` } }, over);
const answer = (alerts) => ({ status: 200, d: { ok: true, peer: 'claude', devices: 1, alerts } });
async function open(server, id = 'a-new', snap = { prompt_alerts: ROWS() }, setup = () => {}) {
  const k = make(snap, server); setup(k);
  k.app.openPromptAlert('claude', encodeURIComponent(id));
  await new Promise((res) => setImmediate(res));
  return k;
}
// A saved screen: asked for once, by this coordinator's name only, and drawn as text.
c = await open({ alerts: answer([detail('a-other', { evidence: { captured_at: at(1), screen: 'ANOTHER ALERT' } }), detail('a-new')]) });
assert.deepEqual(posts(c), [['post', '/api/operator/prompt/alerts', '{"peer":"claude"}']]);
assert.equal(c.location.hash, '#alert/claude/a-new');
assert.equal(c.DOC.title, 'Claude needs you');
let html = c.DOC.html;
for (const part of ['<pn>claude</pn>', 'paging you', 'An approval prompt', "PeerSwarm&#39;s prompt check (CHECK)", '<dd class="mono">approval</dd>', 'at 11:48 · 12m ago', '2 sent · next at at 12:08',
  'data-act="palert-term" data-peer="claude"', 'data-act="palert-seen" data-peer="claude" data-id="a-new"', 'data-act="peer-status" data-id="claude"',
  'Do you want to proceed?\n❯ 1. Yes\n&lt;img src=x onerror=alert(1)&gt;&lt;script&gt;x&lt;/script&gt;&quot;&#39;&amp;</pre>', 'data-act="palert-wrap"', 'data-act="palert-copy"']) assert.ok(html.includes(part), part);
noMarkup(html, 'the saved screen');
assert.ok(!html.includes('ANOTHER ALERT'), "only this alert's screen");
assert.equal(c.DOC.text, '', 'the screen is not copied into the sheet\'s other parts');
// `rows` when there is no `screen`.
c = await open({ alerts: answer([detail('a-new', { evidence: { captured_at: at(12), rows: ['row one', 7, '<b>row two</b>'] } })]) });
assert.ok(c.DOC.html.includes('row one\n&lt;b&gt;row two&lt;/b&gt;</pre>'));
// Each answer without a screen says what happened, keeps the facts and the actions, and draws no screen.
const cases = [
  [{ alerts: answer([detail('a-new', { evidence: null })]) }, 'No screen was saved for this alert.'],
  [{ alerts: answer([detail('a-new', { evidence: { captured_at: at(1), screen: '  \n ' } })]) }, 'No screen was saved for this alert.'],
  [{ alerts: answer([detail('a-new', { evidence: { screen: { html: '<img>' } } })]) }, 'No screen was saved for this alert.'],
  [{ alerts: answer([]) }, 'This alert is no longer kept, so its screen is gone.'],
  [{ alerts: { status: 404, d: { error: 'not found' } } }, "This server doesn't keep the screen for an alert."],
  [{ alerts: { status: 405, d: null } }, "This server doesn't keep the screen for an alert."],
  [{ alerts: { status: 401, d: { error: 'Sign in on this device to see or mark alerts.' } } }, 'Sign in on this device to see the saved screen.'],
  [{ alerts: { status: 500, d: { error: 'The alerts could not be read.' } } }, "The saved screen couldn't be read: The alerts could not be read."],
  [{ alerts: { status: 200, d: { ok: true } } }, "The saved screen couldn't be read."],
  [{ alerts: { throws: true } }, "The saved screen couldn't be read."],
];
for (const [server, says] of cases) {
  c = await open(server);
  assert.ok(c.DOC.html.includes(says), says);
  assert.ok(!c.DOC.html.includes('pa-screen') && c.DOC.html.includes('data-act="palert-term"') && c.DOC.html.includes('First paged'), says);
}
// A locked device asks for nothing.
c = await open({ alerts: answer([detail('a-new')]) }, 'a-new', { prompt_alerts: ROWS() }, (k) => { k.unlocked = false; });
assert.deepEqual([posts(c).length, c.DOC.html.includes('Sign in on this device to see the saved screen.'), c.DOC.html.includes('pa-screen')], [0, true, false]);
// An answer for a session that has ended since is dropped.
c = make({ prompt_alerts: ROWS() }, { alerts: answer([detail('a-new')]) });
c.app.openPromptAlert('claude', 'a-new'); c.AUTH.gen++;
await new Promise((res) => setImmediate(res));
assert.ok(!c.DOC.html.includes('pa-screen'));
// An ended alert: history, with its screen. It can still be marked seen, once.
c = await open({ alerts: answer([detail('a-ended', { active: false, ended_at: at(160), next_reminder_at: null })]) }, 'a-ended');
for (const part of ['<pill >ended</pill>', '<dt>Ended</dt>', 'lasted 10m', 'This alert has ended.', 'pa-screen', 'data-act="palert-term"']) assert.ok(c.DOC.html.includes(part), part);
assert.ok(c.DOC.html.includes('data-act="palert-seen" data-peer="claude" data-id="a-ended"') && !c.DOC.html.includes('peer-status'));
assert.ok(!c.app.paDoc({ peer: 'agy', id: 'g-ended', state: 'none' }).html.includes('palert-seen'), 'an ended alert that was seen');
// The page follows the snapshot, and is drawn again only when something changed.
c = await open({ alerts: answer([detail('a-new')]) });
let draws = c.did.filter(x => x[0] === 'draw').length;
c.app.paRepaint(c.DOC);
assert.equal(c.did.filter(x => x[0] === 'draw').length, draws, 'no change, no redraw');
c.SNAP = { prompt_alerts: ROWS().map(a => (a.id === 'a-new' ? Object.assign(a, { active: false, ended_at: at(0) }) : a)) };
c.app.paRepaint(c.DOC);
assert.ok(c.DOC.html.includes('This alert has ended.') && c.DOC.html.includes('pa-screen') && !c.DOC.html.includes('peer-status'));
c.SNAP = { prompt_alerts: [] };
c.app.paRepaint(c.DOC);
assert.ok(c.DOC.html.includes('This alert is no longer kept.') && !c.DOC.html.includes('pa-screen'));
// A closed page keeps no screen text, and a late answer changes nothing.
c = await open({ alerts: answer([detail('a-new')]) });
const closed = c.DOC; c.sheetOpen = false; c.app.paForget(closed);
assert.deepEqual([closed.html, closed.text, closed.pa.ev, closed.pa.detail], ['', '', null, null]);
c = make({ prompt_alerts: ROWS() }, { alerts: answer([detail('a-new')]) });
c.app.openPromptAlert('claude', 'a-new'); const late = c.DOC; c.sheetOpen = false; c.app.paForget(late);
await new Promise((res) => setImmediate(res));
assert.deepEqual([late.html, late.pa.ev], ['', null]);

// ---------- Seen ----------
const seenOk = { seen: { status: 200, d: { ok: true, code: 'seen', seen_at: at(0) } } };
c = make({ prompt_alerts: ROWS() }, seenOk);
await c.app.paSeen('claude', 'a-new');
assert.deepEqual(posts(c), [['post', '/api/operator/prompt/seen', '{"peer":"claude","id":"a-new"}']]);
assert.deepEqual([c.app.paFind('claude', 'a-new').seen_at, c.app.paUnseen().map(a => a.id), c.did.some(x => x[0] === 'toast' && !x[2]), c.did.some(x => x[0] === 'refresh')], [at(0), ['g-old'], true, false]);
assert.ok(!c.app.paTile(c.app.paFind('claude', 'a-new')).includes('palert-seen'));
c.SNAP = { prompt_alerts: ROWS().map(a => (a.id === 'a-new' ? Object.assign(a, { seen_at: at(0) }) : a)) };   // the snapshot says so too: the page's own note goes
c.app.promptAlerts();
assert.deepEqual(Object.keys(c.app.PA_SEEN), []);
// Refused, missing or failed: an error, nothing shown as seen, and fresh data is asked for.
for (const [seen, says] of [[{ status: 409, d: { error: 'That alert has changed or ended. Check again.' } }, 'That alert has changed or ended. Check again.'],
  [{ status: 404, d: {} }, "This server can't save Seen yet."], [{ status: 401, d: { error: 'x' } }, 'Sign in on this device to mark an alert seen.'],
  [{ status: 500, d: null }, "Seen couldn't be saved."], [{ status: 200, d: { ok: false } }, "Seen couldn't be saved."], [{ throws: true }, "Seen couldn't be saved. Nothing changed."]]) {
  c = make({ prompt_alerts: ROWS() }, { seen });
  await c.app.paSeen('claude', 'a-new');
  assert.deepEqual([posts(c).length, c.did.filter(x => x[0] === 'toast'), c.app.paFind('claude', 'a-new').seen_at, c.did.some(x => x[0] === 'refresh')], [1, [['toast', says, true]], null, true], says);
}
// A locked device, or an alert that isn't in the data, sends nothing.
c = make({ prompt_alerts: ROWS() }, seenOk); c.unlocked = false;
await c.app.paSeen('claude', 'a-new');
await c.app.paSeen('claude', 'nothing');
assert.deepEqual([posts(c).length, c.did.filter(x => x[0] === 'settings').length], [0, 1]);
// From the open page: its button goes, and the screen stays.
c = await open(Object.assign({ alerts: answer([detail('a-new')]) }, seenOk));
await c.app.paSeen('claude', 'a-new');
assert.ok(!c.DOC.html.includes('palert-seen') && c.DOC.html.includes('pa-screen') && c.DOC.html.includes('stopped, because you marked it seen') && c.DOC.html.includes('<dt>Seen</dt>'));

// ---------- Links ----------
// #alert/<peer>/<id> opens the page. An unknown alert or coordinator says so, and asks the server nothing.
c = make({ prompt_alerts: ROWS() }, { alerts: answer([detail('a-new')]) });
c.location.hash = '#alert/claude/a-new'; c.app.applyRoute();
assert.deepEqual([c.did.filter(x => x[0] === 'doc'), c.did.filter(x => x[0] === 'tab')[0]], [[['doc', 'Claude needs you']], ['tab', 'now']]);
for (const hash of ['#alert/claude/nothing', '#alert/nobody/a-new', '#alert/claude/%', '#alert/__proto__/a-new', '#alert/codex/a-new']) {
  c = make({ prompt_alerts: ROWS() });
  c.location.hash = hash; c.app.applyRoute();
  assert.deepEqual([c.did.filter(x => x[0] === 'doc').length, c.did.filter(x => x[0] === 'toast').length, posts(c).length], [0, 1, 0], hash);
}
// An ID with other characters survives the link.
c = make({ prompt_alerts: [row('claude', 'a/b c#d')] });
c.app.openPromptAlert('claude', encodeURIComponent('a/b c#d'));
assert.equal(c.location.hash, '#alert/claude/a%2Fb%20c%23d');
// Before any data: nothing. With only the saved copy of the data: it waits for fresh data rather than saying it's gone.
c = make(null); c.app.openPromptAlert('claude', 'a-new');
assert.deepEqual(c.did, []);
c = make({ prompt_alerts: [] }); c.SNAP_FROM_CACHE = true; c.app.openPromptAlert('claude', 'a-new');
assert.deepEqual([c.did.length, JSON.stringify(c.app.waiting())], [0, '{"peer":"claude","id":"a-new"}']);
// The push's link (ask #111), #alert/<peer> with no ID: that coordinator's newest active alert, by its name only.
const fresh = (k, snap) => { k.SNAP = snap; k.SNAP_FROM_CACHE = false; vm.runInContext(cut('  if (PA_WAIT && !SNAP_FROM_CACHE) {', '\n'), k); };
const newer = () => [...ROWS(), row('claude', 'a-newer', { first_at: at(2), seen_at: at(1) }), row('claude', 'a-newest-ended', { first_at: at(1), active: false, ended_at: at(0) })];
for (const [rows, want] of [[ROWS(), 'a-new'], [newer(), 'a-newer']]) {
  c = make({ prompt_alerts: rows }, { alerts: answer([detail(want)]) });
  c.location.hash = '#alert/claude'; c.app.applyRoute();
  await new Promise((res) => setImmediate(res));
  assert.deepEqual([c.did.filter(x => x[0] === 'doc'), posts(c), c.location.hash, c.DOC.pa.id], [[['doc', 'Claude needs you']], [['post', '/api/operator/prompt/alerts', '{"peer":"claude"}']], `#alert/claude/${want}`, want], want);
}
// The saved copy of the data already has one: it opens at once.
c = make({ prompt_alerts: ROWS() }); c.SNAP_FROM_CACHE = true; c.location.hash = '#alert/claude'; c.app.applyRoute();
assert.deepEqual([c.location.hash, c.app.waiting()], ['#alert/claude/a-new', null]);
// The saved copy has none: it waits for fresh data, and then opens the alert that arrived.
const ended = () => ROWS().filter(a => !(a.peer === 'claude' && a.active));
c = make({ prompt_alerts: ended() }); c.SNAP_FROM_CACHE = true; c.location.hash = '#alert/claude'; c.app.applyRoute();
assert.deepEqual([c.did.filter(x => x[0] !== 'tab'), c.location.hash, JSON.stringify(c.app.waiting())], [[], '#alert/claude', '{"peer":"claude","id":""}']);
fresh(c, { prompt_alerts: [...ended(), row('claude', 'a-arrived', { first_at: at(0) })] });
assert.deepEqual([c.location.hash, c.app.waiting(), c.did.filter(x => x[0] === 'terminal')], ['#alert/claude/a-arrived', null, []]);
// Fresh data with no active alert for that coordinator: its terminal, so the tap still lands somewhere useful.
c = make({ prompt_alerts: ended() }); c.SNAP_FROM_CACHE = true; c.location.hash = '#alert/claude'; c.app.applyRoute();
fresh(c, { prompt_alerts: ended() });
assert.deepEqual([c.location.hash, c.did.filter(x => x[0] === 'terminal' || x[0] === 'doc' || x[0] === 'toast'), posts(c), c.app.waiting()], ['#terminal/claude', [['terminal', 'claude']], [], null]);
for (const snap of [{ prompt_alerts: ended() }, {}, { prompt_alerts: [] }]) {
  c = make(snap); c.location.hash = '#alert/claude'; c.app.applyRoute();
  assert.deepEqual([c.location.hash, c.did.filter(x => x[0] === 'terminal' || x[0] === 'doc' || x[0] === 'toast'), posts(c)], ['#terminal/claude', [['terminal', 'claude']], []]);
}
// Another coordinator's alert is never opened for this one's link.
c = make({ prompt_alerts: ROWS() }); c.location.hash = '#alert/codex'; c.app.applyRoute();
assert.equal(c.location.hash, '#alert/codex/c-seen');
c = make({ prompt_alerts: ROWS() }); c.location.hash = '#alert/nobody'; c.app.applyRoute();
assert.deepEqual([c.location.hash, c.did.filter(x => x[0] === 'terminal' || x[0] === 'doc')], ['#terminal/nobody', [['terminal', 'nobody']]]);
// The way to the terminal is the alert's terminal link, by the coordinator's name only.
c = await open({ alerts: answer([detail('a-new')]) });
c.did.length = 0; c.app.paTerminal('claude');
assert.deepEqual([c.did, c.location.hash], [[['close-all'], ['terminal', 'claude']], '#terminal/claude']);

// ---------- The page around it ----------
const needs = cut('<section class="card" id="needsCard">', '</section>');
const order = ['id="lockBar"', 'id="promptAlertList"', 'id="ghInboundBox"', 'id="operatorInboxList"', 'id="alertList"', 'id="promptAlertPast"'].map(x => needs.indexOf(x));
assert.ok(order.every((x, i) => x >= 0 && (i === 0 || x > order[i - 1])), 'the tiles are first in Needs-you, and the ended alerts last');
const acts = cut('const ACT = {', '\n};');
for (const act of ['palert(d)', "'palert-seen'(d)", "'palert-term'(d)", "'palert-wrap'()", "'palert-copy'()", "'palert-retry'()"]) assert.ok(acts.includes(`\n  ${act} {`), act);
// The screen is never stored on the device, and only ever put in the page through esc().
const own = cut('// ---------- Alerts that paged you (item #271) ----------', '// ---------- /Alerts that paged you ----------');
assert.ok(!/LS\.|localStorage|sessionStorage|caches\.|indexedDB/.test(own), 'nothing here is stored');
assert.deepEqual(own.match(/\$\{[^}]*\.screen[^}]*\}/g), ['${esc(pa.ev.screen)}']);

console.log('Prompt alert checks passed');
