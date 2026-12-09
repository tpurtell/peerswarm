// Mail tab unread count (#207). Runs the page's own mailUnread, renderSegbar and renderSwarm from src/dashboard.html in
// node:vm, with made-up mail. Mail to the operator is never read or acked: the operator reads it in the chat, which keeps
// one read mark per thread in SNAP.operator_read.chat. So it is read once its id is at or below that mark. Mail between
// coordinators is still read only by read_at or acked_at.
import assert from 'node:assert/strict';
import { readFileSync } from 'node:fs';
import vm from 'node:vm';

const page = readFileSync(new URL('../src/dashboard.html', import.meta.url), 'utf8');
function cut(from, to) {
  const i = page.indexOf(from);
  assert.ok(i >= 0, `marker not found: ${from}`);
  const j = page.indexOf(to, i);
  assert.ok(j > i, `end marker not found: ${to}`);
  return page.slice(i, j);
}
const code = [
  cut('function mailUnread(m) {', 'function refInfo(type, id) {'),
  cut('function renderSegbar(tab) {', 'const SEG_SHOWN = {};'),
  cut('function renderSwarm() {', 'function eventRefs(e) {'),
].join('\n');

const marks = { claude: { message_id: 100, at: 't' }, codex: { message_id: 50, at: 't' }, all: { message_id: 80, at: 't' } };
const MAIL = [
  { id: 90, thread_id: 'op-claude', from_peer: 'claude', to_peer: 'operator' },   // below claude's mark: read in the chat
  { id: 100, thread_id: 'op-claude', from_peer: 'claude', to_peer: 'operator' },  // at the mark: read
  { id: 101, thread_id: 'op-claude', from_peer: 'claude', to_peer: 'operator' },  // above the mark: unread
  { id: 60, thread_id: 'op-codex', from_peer: 'codex', to_peer: 'operator' },     // above codex's mark: unread
  { id: 70, thread_id: 'op-all', from_peer: 'codex', to_peer: 'operator' },       // op-all, at or below the mark of 'all': read
  { id: 85, thread_id: 'op-all', from_peer: 'codex', to_peer: 'operator' },       // op-all, above both marks: unread
  { id: 30, thread_id: 'op-agy', from_peer: 'agy', to_peer: 'operator' },         // agy has no mark yet: unread
  { id: 20, thread_id: 'thr-1', from_peer: 'claude', to_peer: 'codex' },          // between peers, far below every mark: still unread
  { id: 21, thread_id: 'thr-1', from_peer: 'codex', to_peer: 'claude', read_at: 'r' },
  { id: 22, thread_id: 'thr-2', from_peer: 'agy', to_peer: 'claude', acked_at: 'a' },
  { id: 23, thread_id: 'thr-3', from_peer: 'claude', to_peer: 'operator', acked_at: 'a' },  // acked still counts as read
  { id: 24, thread_id: 'thr-4', from_peer: 'agy', to_peer: '__proto__' },          // an odd name is just a peer
];
const UNREAD = [101, 60, 85, 30, 20, 24];

function makeApp(snap, filter = 'all') {
  const html = {};
  const ctx = {
    html, SNAP: snap, UI: { seg: { swarm: 'mail' }, mailFilter: filter }, MAIL_LIMIT: 25,
    SEGS: { swarm: [['peers', 'Coordinators'], ['mail', 'Mail']] },
    put: (id, h) => { html[id] = h; return true; },
    sorted: (_k, rows) => rows.slice(), sortChip: () => '', esc: (s) => String(s ?? ''),
    mailRow: (m) => `<mail ${m.id}/>`, cap: () => true, segbarFit: () => {}, renderMapChips: () => {},
    $: () => null, document: { querySelectorAll: () => [] },
    Object, Number, String, Math,
  };
  vm.createContext(ctx);
  vm.runInContext(code, ctx);
  return ctx;
}
const unreadIds = (c, mail) => mail.filter(m => c.mailUnread(m)).map(m => m.id);
const chip = (c, k) => Number(c.html.mailFilters.match(new RegExp(`data-f="${k}">[^<]*<span class="ct">(\\d+)<`))[1]);
const segCount = (c) => { const m = c.html['segbar-swarm'].match(/data-seg="mail">Mail(?:<span class="ct">(\d+)<\/span>)?/); return m[1] ? Number(m[1]) : 0; };
const feed = (c) => [...c.html.mailFeed.matchAll(/<mail (\d+)\/>/g)].map(m => Number(m[1]));

// ---- 1. The rule: at or below the thread's mark is read, above it is not; op-all uses the mark of 'all' ----
{
  const c = makeApp({ mail: MAIL, operator_read: { chat: marks } });
  assert.deepEqual(unreadIds(c, MAIL), UNREAD);
}

// ---- 2. The Mail segment count, the Unread chip and the Unread filter all use it ----
{
  const c = makeApp({ mail: MAIL, operator_read: { chat: marks }, peers: [] }, 'unread');
  c.renderSegbar('swarm');
  c.renderSwarm();
  assert.equal(segCount(c), UNREAD.length, 'the Mail segment counts only what is unread');
  assert.equal(chip(c, 'unread'), UNREAD.length, 'the Unread chip agrees');
  assert.deepEqual(feed(c), UNREAD, 'the Unread filter shows the same mail');
}

// ---- 3. TJ's case: seven replies to the operator, all read in the chat, are not unread ----
{
  const seven = Array.from({ length: 7 }, (_, i) => ({ id: 200 + i, thread_id: `op-${['agy', 'codex', 'claude'][i % 3]}`, from_peer: ['agy', 'codex', 'claude'][i % 3], to_peer: 'operator' }));
  const read = { agy: { message_id: 210 }, codex: { message_id: 210 }, claude: { message_id: 210 } };
  const c = makeApp({ mail: seven, operator_read: { chat: read }, peers: [] });
  c.renderSegbar('swarm');
  c.renderSwarm();
  assert.equal(segCount(c), 0, 'no count on the Mail segment');
  assert.equal(chip(c, 'unread'), 0);
  // One more reply after the reader left the chat is unread again.
  seven.push({ id: 211, thread_id: 'op-claude', from_peer: 'claude', to_peer: 'operator' });
  c.renderSegbar('swarm');
  assert.equal(segCount(c), 1);
}

// ---- 4. Mail between coordinators is unchanged, and no marks (an older server) means the old count ----
{
  const peerMail = MAIL.filter(m => m.to_peer !== 'operator');
  const c = makeApp({ mail: peerMail, operator_read: { chat: marks } });
  assert.deepEqual(unreadIds(c, peerMail), peerMail.filter(m => !m.acked_at && !m.read_at).map(m => m.id));
  const old = makeApp({ mail: MAIL });
  assert.deepEqual(unreadIds(old, MAIL), MAIL.filter(m => !m.acked_at && !m.read_at).map(m => m.id));
}

// ---- 5. Every place that counted unread mail uses the one rule ----
{
  assert.equal((page.match(/!m\.acked_at && !m\.read_at/g) || []).length, 0, 'no unread test of its own is left anywhere in the page');
  assert.ok((page.match(/mailUnread\b/g) || []).length >= 7, 'the segment, the chip, the filter, the sort, the row and the link state all ask mailUnread');
}

console.log('dashboard_mail_unread: all checks passed');
