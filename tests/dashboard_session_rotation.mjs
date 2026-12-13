// Rotating a session from its notice (item #734): the Rotate button on a session_rotation_due notice, the one confirm
// step, and the state of the rotation on the notice, in src/dashboard.html.
// Runs the page's own code in node:vm with a stub snapshot and a stub server.
// Covers: a server without `session.rotation`, the notice with its button and copy line, what the confirm step says for
// each answer of the preview, that only the two confirm buttons ever send a start (one each press, with a new
// request_id), every state the server can save, which notices stay listed when read, Cancel, Got it, the push's
// #rotate/<id> link (it opens the confirm step and sends nothing), and that every server field is drawn as text.
// The last part presses the drawn buttons through the page's own action table and click listener, so a button with
// a wrong or missing data-act, or an action that is not wired to its function, fails here.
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
  cut('// Operator notices (contract §9.2)', '// ---------- Alerts that paged you (item #271) ----------'),
  cut('function applyRoute() {', "// An alert's link, #terminal/<peer>."),
  cut('const ACT = {', "document.addEventListener('keydown', (ev) => {\n  if (ev.key === 'Escape'"),   // the action table and the click listener
  'this.app = { budgetNotices, dismissBudgetNotice, rotOn, rotOf, rotNotice, rotOpen, rotClose, rotCheck, rotGo, rotCancel, openRotate, applyRoute, ROT, BN_SEEN, ACT, pin: () => ROT_PIN, waiting: () => ROT_WAIT };',
].join('\n');

const esc = (s) => String(s ?? '').replace(/[&<>"']/g, c => ({ '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;' }[c]));
const NOW = Date.parse('2026-12-13T12:00:00Z');
class FixedDate extends Date { constructor(...a) { super(...(a.length ? a : [NOW])); } static now() { return NOW; } }
const at = (minsAgo) => new Date(NOW - minsAgo * 60000).toISOString().replace('.000Z', 'Z');
const HOSTILE = '<img src=x onerror=alert(1)><script>x</script>"\'&';
const CMD = 'peerswarm restart --peer codex --fresh --reason "session rotation"';
const notice = (id, over = {}, rotation) => Object.assign({ id, kind: 'budget_notice', severity: 'warn', peer_id: 'codex', vendor: 'openai', account: 'default',
  transition: 'session_rotation_due', old_state: 'active', new_state: 'rotation_due', title: 'Codex session due for rotation',
  body: 'Active codex session is 500 MB and 14.2d old (500 MB >= 250 MB, 14.2d >= 7d). Rotate with handoff: `' + CMD + '`', url: `/?inbox=1#rotate/${id}`,
  details: Object.assign({ age_days: 14.2, size_mb: 500.1, warn_days: 7, warn_mb: 250, session_key: '/x/rollout.jsonl', command: CMD }, rotation ? { rotation } : {}),
  created_at: at(180), read_at: null }, over);
const rot = (state, over = {}) => Object.assign({ rotation_id: 'r1aaaaaaaa', mode: 'idle', state, message: `message for ${state}`, requested_at: at(10) }, over);
const preview = (over = {}) => Object.assign({ notice_id: 7, peer: 'codex', can_rotate: true, blocked: null, status: 'busy', busy: true, idle: false, operator_control: false,
  subagents: 2, jobs: { running: 3, queued: 1 }, session: { size_mb: 500.1, age_days: 14.2 }, command: CMD, idle_wait_hours: 12, rotation: null, checked_at: at(0) }, over);

function make(notices, { caps = ['session.rotation'], server = {}, cached = false } = {}) {
  const did = [], sent = [], gets = [], store = {}, listeners = {};
  const c = {
    did, sent, gets, SNAP: { capabilities: caps, operator_notices: notices, budget: { peers: [] }, peers: [{ id: 'codex' }, { id: 'claude' }] }, SNAP_FROM_CACHE: cached,
    HTML_CACHE: {}, AUTH: { gen: 1 }, unlocked: true, TABS: ['now', 'swarm', 'budget'], UI: { tab: 'now' }, X: new Set(), location: { hash: '' },
    Date: FixedDate, Object, Array, Number, String, Set, Math, Uint8Array, encodeURIComponent, decodeURIComponent,
    LS: { get: (k, d) => (k in store ? store[k] : d), set: (k, v) => { store[k] = v; } },
    esc, ms2: (iso) => { const t = iso ? new Date(iso).getTime() : NaN; return isNaN(t) ? 0 : t; },
    agoWords: (iso) => `${Math.round((NOW - Date.parse(iso)) / 60000)}m ago`, clock: (iso) => `at ${String(iso).slice(11, 16)}`,
    paName: (p) => p.charAt(0).toUpperCase() + p.slice(1), peerOf: (id) => (['claude', 'codex'].includes(id) ? { id } : null),
    cap: (name) => c.SNAP.capabilities.includes(name), isUnlocked: () => c.unlocked, authResultCurrent: (g) => g === c.AUTH.gen,
    $: () => null, put: (id, html) => { did.push(['put', id]); return true; }, requestAnimationFrame: () => {},
    document: { hidden: false, activeElement: null, addEventListener: (type, fn) => { (listeners[type] ||= []).push(fn); } }, listeners,
    copyText: (t) => did.push(['copy', t]),
    TERM_ACT: {}, HOST_ACT: {},   // the terminal's and the host page's actions are merged into the table; none are used here
    setTimeout: () => 1, clearTimeout: () => {}, crypto: globalThis.crypto,
    history: { state: null, replaceState: (_s, _t, hash) => { c.location.hash = hash; } },
    toast: (text, o) => did.push(['toast', text, !!(o && o.error)]), openSettings: (msg) => did.push(['settings', msg]),
    renderChrome: () => {}, renderNeeds: () => did.push(['needs']), refreshSnapshot: () => did.push(['refresh']), closeAllSheets: () => {},
    setTab: (t) => did.push(['tab', t]), openTerminalLink: (peer) => did.push(['terminal', peer]), openPromptAlert: () => {}, focusAsk: () => {}, openPeer: () => {},
    openChat: () => {}, openChatAt: () => {}, openSettingsAt: () => {}, openStatusEvidence: () => {}, openGhInbound: () => {}, openItem: () => {}, openJobLog: () => {}, openHost: () => {},
    api: async (url) => {
      gets.push(url);
      if (server.previewThrows) throw new Error('network');
      const r = typeof server.preview === 'function' ? server.preview(url) : server.preview || { status: 200, d: preview() };
      return { status: r.status, json: async () => r.d };
    },
    operatorPost: async (path, body) => {
      sent.push([path, body]);
      const r = (path.endsWith('/start') ? server.start : server.cancel) || { status: 200, d: { notice_id: body.notice_id, peer: 'codex', rotation: rot(body.mode === 'now' ? 'rotating' : 'waiting', { rotation_id: body.request_id || body.rotation_id, mode: body.mode }), already_received: false, already_running: false } };
      if (r.throws) throw new Error('network');
      if (r.status !== 200) { const e = new Error(r.d.error); e.status = r.status; e.code = r.d.code; e.data = r.d; throw e; }
      return r.d;
    },
  };
  vm.createContext(c);
  vm.runInContext(code, c);
  return c;
}
const shown = (c) => c.app.budgetNotices();
const html = (c, id = 7) => { const n = shown(c).find(x => x.id === id); assert.ok(n, `notice ${id} is not listed`); return c.app.rotNotice(n); };
const text = (h) => h.replace(/<[^>]+>/g, ' ').replace(/\s+/g, ' ').replace(/&#39;/g, "'").replace(/&quot;/g, '"').replace(/&gt;/g, '>').replace(/&lt;/g, '<').replace(/&amp;/g, '&');
const starts = (c) => c.sent.filter(([p]) => p.endsWith('/start'));
// A press on the button with that text in the drawn notice, as the browser delivers it: a click event whose target is
// the button, given to the page's own click listener. A disabled button gets no click. Returns false if there is none.
const unesc = (t) => t.replace(/&#39;/g, "'").replace(/&quot;/g, '"').replace(/&gt;/g, '>').replace(/&lt;/g, '<').replace(/&amp;/g, '&');
function press(c, label, id = 7) {
  const m = [...html(c, id).matchAll(/<button ([^>]*)>([^<]*)<\/button>/g)].find(x => x[2].trim() === label);
  if (!m) return false;
  if (/(^|\s)disabled(\s|$)/.test(m[1].replace(/"[^"]*"/g, '""'))) return 'disabled';
  const dataset = {};
  for (const a of m[1].matchAll(/data-([a-z-]+)="([^"]*)"/g)) dataset[a[1].replace(/-([a-z])/g, (_x, ch) => ch.toUpperCase())] = unesc(a[2]);
  const el = { dataset, disabled: false, classList: { contains: () => false }, closest: (sel) => (sel === '[data-act]' && dataset.act ? el : null) };
  assert.equal(c.listeners.click.length, 1, 'the page has one click listener');
  let prevented = false;
  c.listeners.click[0]({ target: el, preventDefault: () => { prevented = true; } });
  return prevented;   // true: the page had an action for this button's data-act
}
const settle = () => new Promise(r => setImmediate(r));

// 1. A server without the capability: the notice is listed as before, nothing here is on, and a link opens nothing.
{
  const c = make([notice(7)], { caps: ['budget.notices'] });
  assert.equal(c.app.rotOn(), false);
  assert.equal(shown(c).length, 1); assert.equal(shown(c)[0].keep, false);
  c.location.hash = '#rotate/7'; c.app.applyRoute();
  c.app.rotOpen('7'); await c.app.rotGo('7', 'now');
  assert.deepEqual(c.did.filter(d => d[0] === 'tab'), [['tab', 'now']], 'the link lands on Needs-you');
  assert.equal(c.location.hash, '#now');
  assert.equal(c.gets.length, 0); assert.equal(c.sent.length, 0);
  // read or dismissed: gone, as before
  assert.equal(shown(make([notice(7, { read_at: at(5) }, rot('waiting'))], { caps: [] })).length, 0);
}

// 2. The notice: one Rotate button, the command only as a copy line, and text that is not "run this command".
{
  const c = make([notice(7)]);
  const h = html(c), t = text(h);
  assert.equal((h.match(/data-act="rot-open"/g) || []).length, 1);
  assert.match(h, />Rotate<\/button>/);
  assert.match(t, /It is 500 MB and 14 days old\. A rotation starts a new session with a handoff\./);
  assert.ok(!/Rotate with handoff|>=|run /i.test(t), 'the server sentence with the command is not shown');
  assert.match(h, new RegExp(`<div class="rot-cmd"><code class="mono">${esc(CMD).replace(/[.*+?^${}()|[\]\\]/g, '\\$&')}</code><button class="btn sm ghost" data-act="copy" data-text="${esc(CMD).replace(/[.*+?^${}()|[\]\\]/g, '\\$&')}"`));
  assert.match(h, /data-act="notice-seen" data-id="7"/);
  assert.equal(c.gets.length + c.sent.length, 0, 'drawing asks the server nothing');
  // no numbers: the server's sentence without its command
  const c2 = make([notice(7, { details: { command: CMD } })]);
  assert.match(text(html(c2)), /Active codex session is 500 MB and 14\.2d old \(500 MB >= 250 MB, 14\.2d >= 7d\)\. A rotation starts/);
}

// 3. Rotate opens the confirm step: one GET, no POST. What it says for a busy coordinator.
{
  const c = make([notice(7)]);
  c.app.rotOpen('7');
  assert.match(text(html(c)), /Rotate Codex's session\? Checking what Codex is doing…/);
  assert.ok(!/data-act="rot-go"/.test(html(c)), 'no way to start before the answer');
  await Promise.resolve(); await new Promise(r => setImmediate(r));
  assert.deepEqual(c.gets, ['/api/operator/session-rotation?notice=7']);
  assert.equal(c.sent.length, 0);
  const h = html(c), t = text(h);
  assert.match(h, /role="alertdialog"/);
  assert.match(t, /Codex restarts on a new session and gets a handoff of where it was\./);
  assert.match(t, /Codex is in the middle of a turn\. Rotate now interrupts it\./);
  assert.match(t, /2 running subagents will be stopped\./);
  assert.match(t, /3 detached jobs keep running, and 1 queued job stays queued\./);
  assert.match(t, /Rotate when idle needs 30 seconds with no turn and no running subagents\. A busy Codex may never get there; it gives up after 12 hours\./);
  assert.match(h, /class="btn primary" data-act="rot-go" data-id="7" data-mode="idle"[^>]*>Rotate when idle</, 'busy: waiting is the marked choice');
  assert.match(h, /class="btn " data-act="rot-go" data-id="7" data-mode="now"[^>]*>Rotate now</);
  assert.equal((h.match(/data-act="rot-go"/g) || []).length, 2);
  assert.match(h, /data-act="rot-close"[^>]*>Not now</);
  assert.ok(!/notice-seen|rot-open|rot-cmd/.test(h), 'only the confirm step while it is open');
  c.app.rotClose('7');
  assert.match(html(c), />Rotate<\/button>/); assert.equal(c.sent.length, 0);
}

// 4. The other answers of the preview.
{
  const open = async (d, status = 200) => { const c = make([notice(7)], { server: { preview: { status, d } } }); c.app.rotOpen('7'); await new Promise(r => setImmediate(r)); return c; };
  let c = await open(preview({ status: 'idle', busy: false, idle: true, subagents: 0, jobs: { running: 0, queued: 0 } }));
  let t = text(html(c));
  assert.match(t, /Codex is idle now, so nothing is interrupted\. No subagents are running\. No detached jobs are running\./);
  assert.ok(!/Rotate when idle needs/.test(t));
  assert.match(html(c), /class="btn primary" data-act="rot-go" data-id="7" data-mode="now"/);
  c = await open(preview({ status: 'idle', busy: false, idle: false, subagents: 1, jobs: { running: 1, queued: 0 } }));
  assert.match(text(html(c)), /Codex is between turns, but its subagents are still working\. 1 running subagent will be stopped\. 1 detached job keeps running\./);
  // someone has the terminal: now is refused, waiting is allowed
  c = await open(preview({ can_rotate: false, operator_control: true, blocked: { code: 'terminal_in_use', message: "Someone has control of codex's terminal. End that control first." } }));
  assert.match(text(html(c)), /Someone has control of codex's terminal\. End that control first\. Rotate when idle waits for that too\./);
  assert.match(html(c), /data-mode="now"[^>]* disabled>/); assert.match(html(c), /class="btn primary" data-act="rot-go" data-id="7" data-mode="idle" data-fk="rot-idle-7" >/);
  await c.app.rotGo('7', 'idle'); assert.equal(starts(c)[0][1].mode, 'idle');
  // it can't be rotated at all: the reason, and no way to start
  c = await open(preview({ can_rotate: false, blocked: { code: 'session_pinned', message: HOSTILE } }));
  assert.ok(!/data-act="rot-go"/.test(html(c))); assert.ok(html(c).includes(esc(HOSTILE))); assert.ok(!html(c).includes('<img'));
  // already rotated: said calmly, with nothing to press but Got it
  c = await open(preview({ can_rotate: false, blocked: { code: 'already_rotated', message: 'Already rotated: codex has a newer session than the one this notice is about.' } }));
  assert.match(text(html(c)), /Codex was already rotated Already rotated: codex has a newer session/);
  assert.match(html(c), /class="alert info rot"/); assert.ok(!/rot-open|rot-go|alertdialog/.test(html(c))); assert.match(html(c), /notice-seen/);
  // no answer, and an error with words
  c = make([notice(7)], { server: { previewThrows: true } }); c.app.rotOpen('7'); await new Promise(r => setImmediate(r));
  assert.match(text(html(c)), /Couldn't check what Codex is doing now\./); assert.match(html(c), /data-act="rot-check"[^>]*>Check again</); assert.ok(!/rot-go/.test(html(c)));
  c = await open({ error: 'There is no such session rotation notice.', code: 'not_found' }, 404);
  assert.match(text(html(c)), /There is no such session rotation notice\./); assert.ok(!/rot-go/.test(html(c)));
  // the server can't tell whether it runs (503 state_unknown): said calmly, with a way to try again and none to start
  c = await open({ error: 'The rotation records could not be read or saved, so nothing was started: x', code: 'state_unknown' }, 503);
  assert.match(text(html(c)), /PeerSwarm can't tell right now whether Codex is running, so nothing was started\. Try again in a moment\./);
  assert.ok(!/could not be read|rot-go|var\(--crit\)/.test(html(c))); assert.match(html(c), /data-act="rot-check"[^>]*>Check again</);
  // a coordinator that is not running: one button, the session starts with its handoff, and no word about subagents
  c = await open(preview({ status: 'dead', busy: false, idle: true, subagents: 2, jobs: { running: 3, queued: 0 } }));
  t = text(html(c));
  assert.match(t, /Start a new session for Codex\? Codex isn't running\. A new session starts with its handoff\. 3 detached jobs keep running\. Not now Start now/);
  assert.ok(!/subagent|when idle|interrupt/.test(t));
  assert.equal((html(c).match(/data-act="rot-go"/g) || []).length, 1); assert.match(html(c), /class="btn primary" data-act="rot-go" data-id="7" data-mode="now"[^>]*>Start now</);
  await c.app.rotGo('7', 'now'); assert.equal(starts(c).length, 1); assert.equal(starts(c)[0][1].mode, 'now');
  // dead, but refused (stopped on purpose): the reason, as for any other refusal
  c = await open(preview({ status: 'dead', can_rotate: false, busy: false, idle: true, blocked: { code: 'peer_stopped', message: 'codex was stopped on purpose. Start it first.' } }));
  assert.match(text(html(c)), /Rotate Codex's session\? codex was stopped on purpose\. Start it first\. Not now/); assert.ok(!/rot-go/.test(html(c)));
  // the preview says one is already under way (started on another device): its state, not the confirm step
  c = await open(preview({ rotation: rot('rotating', { message: 'Saving a handoff and stopping Codex.' }) }));
  assert.match(text(html(c)), /Rotating Codex's session Saving a handoff and stopping Codex\./);
}

// 5. Only the two confirm buttons send a start: one per press, each with its own request_id.
{
  const c = make([notice(7)]);
  await c.app.rotGo('7', 'now');
  assert.equal(c.sent.length, 0, 'no start without the confirm step');
  c.app.rotOpen('7'); await new Promise(r => setImmediate(r));
  await c.app.rotGo('7', 'later'); assert.equal(c.sent.length, 0);
  const a = c.app.rotGo('7', 'now'), b = c.app.rotGo('7', 'now'), d = c.app.rotGo('7', 'idle');
  assert.match(html(c), /disabled>Starting…</);
  await Promise.all([a, b, d]);
  assert.equal(c.sent.length, 1, 'a second press while it is being sent does nothing');
  const [path, body] = c.sent[0];
  assert.equal(path, '/api/operator/session-rotation/start');
  assert.deepEqual(Object.keys(body).sort(), ['mode', 'notice_id', 'request_id']);
  assert.equal(body.notice_id, 7); assert.equal(body.mode, 'now'); assert.match(body.request_id, /^[a-z0-9]{8,40}$/);
  assert.match(text(html(c)), /Rotating Codex's session message for rotating/, 'the answer is shown before the next snapshot');
  assert.ok(c.did.some(x => x[0] === 'refresh'));
  // a new press later has a new id
  const c2 = make([notice(7)]);
  c2.app.rotOpen('7'); await new Promise(r => setImmediate(r)); await c2.app.rotGo('7', 'idle');
  assert.notEqual(c2.sent[0][1].request_id, body.request_id); assert.equal(c2.sent[0][1].mode, 'idle');
  assert.match(text(html(c2)), /Codex rotates when idle message for waiting/);
  // refused: the reason stays in the confirm step, and nothing else is sent
  const c3 = make([notice(7)], { server: { start: { status: 409, d: { error: "Someone has control of codex's terminal. End that control first.", code: 'terminal_in_use' } } } });
  c3.app.rotOpen('7'); await new Promise(r => setImmediate(r)); await c3.app.rotGo('7', 'now');
  assert.match(text(html(c3)), /Rotate Codex's session\?.*Someone has control of codex's terminal/); assert.equal(c3.sent.length, 1);
  const c4 = make([notice(7)], { server: { start: { status: 409, d: { error: 'Already rotated: codex has a newer session than the one this notice is about.', code: 'already_rotated' } } } });
  c4.app.rotOpen('7'); await new Promise(r => setImmediate(r)); await c4.app.rotGo('7', 'now');
  assert.match(text(html(c4)), /Codex was already rotated Already rotated/); assert.ok(!/rot-go|rot-open/.test(html(c4)));
  // a start the server could not decide (503 state_unknown): calm words in the step, the choices stay
  const c8 = make([notice(7)], { server: { start: { status: 503, d: { error: 'x could not be read', code: 'state_unknown' } } } });
  c8.app.rotOpen('7'); await new Promise(r => setImmediate(r)); await c8.app.rotGo('7', 'now');
  assert.match(text(html(c8)), /PeerSwarm can't tell right now whether Codex is running, so nothing was started\. Try again in a moment\./);
  assert.ok(!/var\(--crit\)|could not be read/.test(html(c8))); assert.equal((html(c8).match(/data-act="rot-go"/g) || []).length, 2); assert.equal(c8.sent.length, 1);
  const c5 = make([notice(7)], { server: { start: { throws: true } } });
  c5.app.rotOpen('7'); await new Promise(r => setImmediate(r)); await c5.app.rotGo('7', 'now');
  assert.match(text(html(c5)), /No answer from the server, so this may not have been sent/); assert.equal(c5.sent.length, 1);
  // one was already running: its state, and a line saying so
  const c6 = make([notice(7)], { server: { start: { status: 200, d: { notice_id: 7, peer: 'codex', rotation: rot('waiting'), already_received: false, already_running: true } } } });
  c6.app.rotOpen('7'); await new Promise(r => setImmediate(r)); await c6.app.rotGo('7', 'now');
  assert.match(text(html(c6)), /Codex rotates when idle/); assert.ok(c6.did.some(x => x[0] === 'toast' && /already asked for/.test(x[1])));
  // locked device: nothing is asked or sent
  const c7 = make([notice(7)]); c7.unlocked = false; c7.app.rotOpen('7');
  assert.equal(c7.gets.length + c7.sent.length, 0); assert.ok(c7.did.some(x => x[0] === 'settings'));
}

// 6. Every saved state, from the snapshot alone (so on any device).
{
  let c = make([notice(7, {}, rot('waiting', { message: 'Waiting until Codex is idle.', expires_at: at(-710) }))]);
  let h = html(c);
  assert.match(text(h), /Codex rotates when idle Waiting until Codex is idle\. Asked 10m ago · stops waiting at at 23:50/);
  assert.match(h, /data-act="rot-cancel" data-id="7"[^>]*>Cancel</); assert.ok(!/notice-seen|rot-open|rot-go/.test(h)); assert.match(h, /role="status"/);
  await c.app.rotCancel('7');
  assert.equal(JSON.stringify(c.sent), JSON.stringify([['/api/operator/session-rotation/cancel', { notice_id: 7, rotation_id: 'r1aaaaaaaa' }]]));
  c = make([notice(7, {}, rot('waiting'))], { server: { cancel: { status: 200, d: { notice_id: 7, peer: 'codex', rotation: rot('cancelled', { message: 'Cancelled. Codex was not rotated.' }) } } } });
  await c.app.rotCancel('7');
  assert.match(text(html(c)), /Codex session due for rotation Cancelled\. Codex was not rotated\. It is 500 MB/); assert.match(html(c), />Rotate<\/button>/);
  c = make([notice(7, {}, rot('waiting'))], { server: { cancel: { status: 409, d: { error: 'It has started.', code: 'already_started', rotation: rot('rotating', { message: 'Saving a handoff and stopping Codex.' }) } } } });
  await c.app.rotCancel('7');
  assert.ok(c.did.some(x => x[0] === 'toast' && /Too late to cancel/.test(x[1]) && x[2])); assert.match(text(html(c)), /Rotating Codex's session/);

  c = make([notice(7, { read_at: at(60) }, rot('rotating', { message: "Codex's new session is starting.", step: 'starting', started_at: at(1) }))]);
  h = html(c);
  assert.match(text(h), /Rotating Codex's session Codex's new session is starting\. Started 1m ago/);
  assert.match(h, /rot-spin/); assert.ok(!/<button/.test(h), 'nothing to press while it rotates');
  await c.app.rotCancel('7'); c.app.rotOpen('7'); await c.app.rotGo('7', 'now'); assert.equal(c.sent.length, 0);

  const done = rot('done', { message: 'Codex is on a new session and has its handoff.', finished_at: at(3) });
  c = make([notice(7, { read_at: at(3) }, done)]);
  h = html(c);
  assert.match(text(h), /✓ Codex is on a new session Codex is on a new session and has its handoff\. 3m ago/);
  assert.match(h, /class="alert info rot"/); assert.ok(!/rot-open|rot-term/.test(h)); assert.match(h, /notice-seen/);
  assert.equal(shown(make([notice(7, { read_at: at(20) }, Object.assign({}, done, { finished_at: at(20) }))])).length, 0, 'a finished one goes quiet after a while');
  c = make([notice(7, { read_at: at(300) }, rot('done', { message: 'Codex is on a new session, but its startup message was not sent.', warning: 'handoff_not_sent', finished_at: at(300) }))]);
  h = html(c);
  assert.match(h, /class="alert warn rot"/); assert.match(h, /data-act="rot-term" data-id="codex"[^>]*>Open terminal</);

  const failed = rot('failed', { message: 'The rotation failed: the new session did not reach its prompt (status dead). Codex is not running.', finished_at: at(2), error: { code: 'peer_not_ready', message: 'x', peer_running: false } });
  c = make([notice(7, {}, failed)]);
  h = html(c);
  assert.match(text(h), /Codex session rotation failed The rotation failed: the new session did not reach its prompt \(status dead\)\. Codex is not running\. 2m ago/);
  assert.match(h, /class="alert crit rot"/); assert.match(h, /data-act="rot-open"[^>]*>Try again</); assert.match(h, /rot-term/); assert.match(h, /notice-seen/);
  c.app.rotOpen('7'); await new Promise(r => setImmediate(r));
  assert.equal(c.sent.length, 0, 'Try again opens the confirm step, it does not start'); assert.match(html(c), /data-act="rot-go"/);
  c = make([notice(7, {}, Object.assign({}, failed, { error: { code: 'restart_failed', message: 'x', peer_running: true } }))]);
  assert.ok(!/rot-term/.test(html(c)));
  // read before it failed: still shown. Dismissed after it failed: gone
  assert.equal(shown(make([notice(7, { read_at: at(30) }, failed)])).length, 1);
  assert.equal(shown(make([notice(7, { read_at: at(1) }, failed)])).length, 0);

  c = make([notice(7, {}, rot('expired', { message: 'Codex was not idle within 12 hours, so it was not rotated.', finished_at: at(5) }))]);
  assert.match(text(html(c)), /Codex was not idle within 12 hours, so it was not rotated\. It is 500 MB/); assert.match(html(c), />Rotate<\/button>/);
  c = make([notice(7, {}, rot('superseded', { message: 'Codex already has a newer session, so there was nothing to rotate.', finished_at: at(5) }))]);
  h = html(c);
  assert.match(text(h), /Codex was already rotated Codex already has a newer session, so there was nothing to rotate\./); assert.ok(!/rot-open|rot-go/.test(h)); assert.match(h, /notice-seen/);
}

// 7. Which notices are listed: one being worked on stays whatever was read or dismissed here, and is never cut off.
{
  const many = [];
  for (let i = 30; i > 20; i--) many.push(notice(i, { peer_id: 'claude', transition: 'credits_started', created_at: at(i) }));
  many.push(notice(7, { read_at: at(100), created_at: at(900) }, rot('waiting')));
  const c = make(many);
  c.app.BN_SEEN.add('7');
  const ids = shown(c).map(n => n.id);
  assert.equal(ids.length, 7); assert.equal(ids[6], 7);
  // Got it on a failed one: gone here at once, and the read is sent as before by the page's own code
  const f = make([notice(7, { read_at: at(30) }, rot('failed', { finished_at: at(2) }))]);
  f.app.dismissBudgetNotice('7');
  assert.equal(shown(f).length, 0); assert.ok(f.app.BN_SEEN.has('7:r1aaaaaaaa'));
  // a later rotation of the same notice that fails is shown again
  f.SNAP.operator_notices = [notice(7, { read_at: at(30) }, rot('failed', { rotation_id: 'r2bbbbbbbb', finished_at: at(1) }))];
  assert.equal(shown(f).length, 1);
}

// 8. The push's link, #rotate/<id>: the confirm step for that notice. It never starts anything.
{
  let c = make([notice(7), notice(9, { peer_id: 'claude', title: 'Claude session due for rotation' })]);
  c.location.hash = '#rotate/9'; c.app.applyRoute();
  await new Promise(r => setImmediate(r));
  assert.deepEqual(c.did.filter(d => d[0] === 'tab'), [['tab', 'now']]);
  assert.deepEqual(c.gets, ['/api/operator/session-rotation?notice=9']);
  assert.equal(c.sent.length, 0, 'the link sends nothing');
  assert.match(html(c, 9), /role="alertdialog"/); assert.ok(!/alertdialog/.test(html(c, 7)));
  c.app.rotClose('9'); assert.equal(c.location.hash, '#now');
  // a notice that was read: listed again for the link, and it says what happened
  c = make([notice(7, { read_at: at(600) }, rot('done', { message: 'Codex is on a new session and has its handoff.', finished_at: at(600) }))]);
  c.location.hash = '#rotate/7'; c.app.applyRoute(); await new Promise(r => setImmediate(r));
  assert.equal(c.gets.length + c.sent.length, 0); assert.match(text(html(c)), /Codex is on a new session and has its handoff\./);
  // one that is waiting: its state, not a second confirm step
  c = make([notice(7, {}, rot('waiting'))]);
  c.location.hash = '#rotate/7'; c.app.applyRoute(); await new Promise(r => setImmediate(r));
  assert.equal(c.gets.length + c.sent.length, 0); assert.match(html(c), /rot-cancel/);
  // unknown, hostile and odd ids
  c = make([notice(7)]);
  for (const bad of ['99', '7%27%3E%3Cimg', '%E0%A4%A', 'x']) { c.location.hash = '#rotate/' + bad; c.app.applyRoute(); }
  await new Promise(r => setImmediate(r));
  assert.equal(c.gets.length + c.sent.length, 0); assert.equal(c.did.filter(x => x[0] === 'toast' && x[2]).length, 4);
  // the saved copy of the data may be from before the notice: wait for fresh data
  c = make([], { cached: true });
  c.location.hash = '#rotate/7'; c.app.applyRoute();
  assert.equal(c.app.waiting(), '7'); assert.equal(c.did.filter(x => x[0] === 'toast').length, 0);
}

// 9. Every field from the server is drawn as text.
{
  const c = make([notice(7, { peer_id: 'codex', title: HOSTILE, details: { size_mb: HOSTILE, age_days: HOSTILE, command: HOSTILE } }, rot('failed', { message: HOSTILE, rotation_id: HOSTILE, finished_at: at(1), error: { code: HOSTILE, message: HOSTILE, peer_running: false } }))],
    { server: { preview: { status: 200, d: preview({ status: HOSTILE, subagents: HOSTILE, jobs: { running: HOSTILE, queued: HOSTILE }, idle_wait_hours: HOSTILE, blocked: { code: 'terminal_in_use', message: HOSTILE } }) } } });
  let h = html(c);
  assert.ok(!/<img|<script/.test(h)); assert.ok(h.includes(esc(HOSTILE)));
  c.app.rotOpen('7'); await new Promise(r => setImmediate(r));
  h = html(c);
  assert.ok(!/<img|<script/.test(h)); assert.match(h, /alertdialog/);
  const c2 = make([notice(7, { body: HOSTILE, details: { command: HOSTILE } })]);
  assert.ok(!/<img|<script/.test(html(c2)));
}

// 10. The same flows by pressing the drawn buttons: each one reaches its action through data-act and the click listener.
{
  // Rotate, then Not now: one GET, nothing sent, and the notice is as before
  let c = make([notice(7)]);
  assert.equal(press(c, 'Rotate'), true); await settle();
  assert.equal(JSON.stringify(c.gets), JSON.stringify(['/api/operator/session-rotation?notice=7'])); assert.match(html(c), /role="alertdialog"/);
  assert.equal(press(c, 'Rotate'), false, 'no Rotate button while the confirm step is open');
  assert.equal(press(c, 'Not now'), true);
  assert.ok(!/alertdialog/.test(html(c))); assert.equal(c.sent.length, 0);
  // Copy: the command, and nothing is sent
  assert.equal(press(c, 'Copy'), true);
  assert.equal(JSON.stringify(c.did.filter(x => x[0] === 'copy')), JSON.stringify([['copy', CMD]])); assert.equal(c.sent.length, 0);
  // Rotate, then Rotate when idle: one start in mode idle, and the notice waits
  press(c, 'Rotate'); await settle();
  assert.equal(press(c, 'Rotate when idle'), true); await settle();
  assert.equal(starts(c).length, 1); assert.equal(starts(c)[0][1].mode, 'idle'); assert.equal(starts(c)[0][1].notice_id, 7);
  assert.match(text(html(c)), /Codex rotates when idle/);
  assert.equal(press(c, 'Rotate when idle'), false); assert.equal(press(c, 'Rotate now'), false); assert.equal(press(c, 'Rotate'), false);
  // Cancel: one cancel for that rotation
  c.SNAP.operator_notices = [notice(7, {}, rot('waiting', { rotation_id: starts(c)[0][1].request_id }))];
  assert.equal(press(c, 'Cancel'), true); await settle();
  assert.equal(JSON.stringify(c.sent[1]), JSON.stringify(['/api/operator/session-rotation/cancel', { notice_id: 7, rotation_id: starts(c)[0][1].request_id }]));
  assert.equal(c.sent.length, 2);
  // Rotate, then Rotate now: one start in mode now, with a new id
  c = make([notice(7)]);
  press(c, 'Rotate'); await settle();
  assert.equal(press(c, 'Rotate now'), true); await settle();
  assert.equal(starts(c).length, 1); assert.equal(starts(c)[0][1].mode, 'now'); assert.match(starts(c)[0][1].request_id, /^[a-z0-9]{8,40}$/);
  assert.match(text(html(c)), /Rotating Codex's session/); assert.ok(!/<button/.test(html(c)));
  // Try again (the retry after a failure): the confirm step, nothing sent. Then its choice starts one
  c = make([notice(7, {}, rot('failed', { message: 'The rotation failed: x. Codex is not running.', finished_at: at(2), error: { code: 'restart_failed', message: 'x', peer_running: false } }))]);
  assert.equal(press(c, 'Try again'), true); await settle();
  assert.match(html(c), /role="alertdialog"/); assert.equal(c.sent.length, 0); assert.equal(c.gets.length, 1);
  assert.equal(press(c, 'Not now'), true);
  assert.equal(press(c, 'Open terminal'), true); assert.ok(c.did.some(x => x[0] === 'terminal' && x[1] === 'codex'));
  press(c, 'Try again'); await settle(); assert.equal(press(c, 'Rotate now'), true); await settle();
  assert.equal(starts(c).length, 1); assert.equal(starts(c)[0][1].mode, 'now');
  // Got it on the failed notice: gone, and still nothing more sent by these functions
  c = make([notice(7, {}, rot('failed', { finished_at: at(2) }))]);
  assert.equal(press(c, 'Got it'), true); assert.equal(shown(c).length, 0);
  // a coordinator that is not running: Start now sends one start in mode now
  c = make([notice(7)], { server: { preview: { status: 200, d: preview({ status: 'dead', busy: false, idle: true }) } } });
  press(c, 'Rotate'); await settle();
  assert.equal(press(c, 'Rotate when idle'), false);
  assert.equal(press(c, 'Start now'), true); await settle();
  assert.equal(starts(c).length, 1); assert.equal(starts(c)[0][1].mode, 'now');
  // Check again asks the preview once more and sends nothing
  let n = 0;
  c = make([notice(7)], { server: { preview: () => (n++ ? { status: 200, d: preview() } : { status: 503, d: { error: 'x', code: 'state_unknown' } }) } });
  press(c, 'Rotate'); await settle();
  assert.equal(press(c, 'Rotate now'), false);
  assert.equal(press(c, 'Check again'), true); await settle();
  assert.equal(c.gets.length, 2); assert.equal(c.sent.length, 0); assert.match(html(c), /data-mode="now"/);
  // a greyed-out Rotate now takes no press, and Rotate when idle beside it works
  c = make([notice(7)], { server: { preview: { status: 200, d: preview({ can_rotate: false, blocked: { code: 'terminal_in_use', message: 'In use.' } }) } } });
  press(c, 'Rotate'); await settle();
  assert.equal(press(c, 'Rotate now'), 'disabled'); assert.equal(c.sent.length, 0);
  assert.equal(press(c, 'Rotate when idle'), true); await settle(); assert.equal(starts(c)[0][1].mode, 'idle');
  // every data-act this notice can draw has an action in the page's table
  const acts = new Set();
  const ask = make([notice(7)]); press(ask, 'Rotate'); await settle();
  const unsure = make([notice(7)], { server: { preview: { status: 503, d: { error: 'x', code: 'state_unknown' } } } }); press(unsure, 'Rotate'); await settle();
  for (const h of [html(make([notice(7)])), html(make([notice(7, {}, rot('waiting'))])), html(make([notice(7, {}, rot('failed', { finished_at: at(1), error: { peer_running: false } }))])), html(ask), html(unsure)])
    for (const m of h.matchAll(/data-act="([^"]+)"/g)) acts.add(m[1]);
  assert.equal(JSON.stringify([...acts].sort()), JSON.stringify(['copy', 'notice-seen', 'rot-cancel', 'rot-check', 'rot-close', 'rot-go', 'rot-open', 'rot-term']));
  for (const a of acts) assert.equal(typeof c.app.ACT[a], 'function', `no action for data-act="${a}"`);
}

console.log('dashboard_session_rotation: ok');
