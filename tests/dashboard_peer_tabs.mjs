// Coordinator page (#191): one row of standard tabs in place of the long scroll, in src/dashboard.html.
// Runs the page's own coordinator-sheet code in node:vm with stub rows.
// Covers: the tab row and its counts, one kind of content per tab, the chosen tab staying put across coordinators
// and reloads, the Session tab, and links.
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
  cut('const PEER_SEGS = [', 'const UI = Object.assign({'),
  cut("let PEER_MODE = UI.peerSeg === 'session'", 'function leaseLine(h, waiting) {'),
  cut('function renderPeer() {', '// Swipe left or right in the coordinator view'),
  'const ACT = { ' + cut("'peer-seg'(d) {", "'tk-open'(d)") + ' };',
  cut('function applyRoute() {', '// An alert\'s link, #terminal/<peer>.'),
  'this.app = { openPeer, renderPeer, applyRoute, ACT, PEER_SEGS, mode: () => PEER_MODE, open: () => PEER_OPEN };',
].join('\n');

const DATA = {
  agy: { items: ['A1'], subs: [], jobs: [], done: ['AD1'], held: [], waiting: ['AW1'], toDo: [], authored: [], merges: [], mailIn: ['AM1'], mailOut: [], unacked: 0 },
  claude: { items: ['C1', 'C2'], subs: ['CS1'], jobs: ['CJ1', 'CJ2'], done: [], held: ['CH1'], waiting: [], toDo: ['CR1'], authored: ['CR2'], merges: ['CMG1'], mailIn: ['CM1'], mailOut: ['CM2'], unacked: 3 },
  codex: { items: [], subs: [], jobs: [], done: [], held: [], waiting: [], toDo: [], authored: [], merges: [], mailIn: [], mailOut: [], unacked: 0 },
};
function makeApp(stored = {}) {
  const html = {}, log = [], els = {};
  const el = (id) => (els[id] ||= { id, hidden: false, scrollTop: 77, dataset: {}, textContent: '', attrs: {}, setAttribute(k, v) { this.attrs[k] = v; } });
  const ctx = {
    html, log,
    UI: { tab: 'swarm', peerSeg: 'work', ...stored }, TABS: ['now', 'swarm', 'work', 'hw', 'budget'],
    SNAP: { peers: Object.keys(DATA).map(id => ({ id })), operator_chat: { threads: { claude: { unread: 2 } } } },
    PEER_OPEN: null, HTML_CACHE: {}, CHEV: '<chev/>',
    location: { hash: '' },
    history: { state: { sheets: ['peerSheet'] }, replaceState: (st, _t, hash) => log.push(['replace', hash]) },
    $: el,
    put: (id, h) => { html[id] = h; return true; },
    saveUI: () => log.push(['save', ctx.UI.peerSeg]),
    openSheet: (id, hash) => log.push(['sheet', hash]),
    sessStop: () => log.push(['sessStop']), sessOpen: (id, opts) => log.push(['sessOpen', id, opts && opts.around]),
    sessKey: (id) => 'sess:' + id, paintFollow: (k) => log.push(['follow', k]),
    restoreStreams: () => {}, typingIn: () => false, toast: (t) => log.push(['toast', t]),
    segbarFit: (bar, name, chosen) => log.push(['fit', name, chosen, bar && bar.id]),
    setTab: () => {}, focusBudget: () => {}, openChat: () => {}, focusAsk: () => {}, openSettingsAt: () => {}, openStatusEvidence: () => {}, openTerminalLink: () => {}, openGhInbound: () => {}, openItem: () => {}, cap: () => true,
    peerOf: (id) => (DATA[id] ? { id, model: 'model-' + id, cli: 'cli', vendor: 'v', tmux_target: 'ps:' + id, restart_count: 1, nudge_count: 2, unacked_count: DATA[id].unacked, last_heartbeat_at: 'hb' } : null),
    peerData: (id) => { const d = DATA[id]; return { budget: { peer_id: id }, items: d.items, subsRunning: d.subs, subsDone: [], jobsRunning: d.jobs, jobsDone: d.done, held: d.held, waiting: d.waiting,
      reviewsToDo: d.toDo, reviewsAuthored: d.authored, merges: d.merges, mailIn: d.mailIn.map(x => ({ x, created_at: 2 })), mailOut: d.mailOut.map(x => ({ x, created_at: 1 })) }; },
    peerActivity: (id) => ({ title: 'Doing ' + id, text: 'what it is doing', sm: null }),
    activeAccount: () => ({}), weeklyLeft: () => ({ w: 98, wk: { state: 'dated' }, said: '98% left' }),
    peerPoolBar: (_p, _a, wl) => ({ multi: false, activePct: wl.w, standbyPct: 0, totalPct: wl.w, idealPct: null, undated: false, said: wl.said, tip: '' }),
    pvar: (id) => 'var(--p-' + id + ')', statusPill: () => '<status/>', tag: () => '<tag/>', meter: () => '<meter/>', meterStacked: () => '<meter/>', quotaColor: () => 'c', pill: () => '<pill/>',
    agoWords: (x) => x + ' ago', esc: (s) => String(s ?? ''), mdLine: (s) => s, aiTag: () => '', ms2: (x) => x, pct: (v) => v + '%',
    itemRow: (i) => `<item ${i}/>`, subRow: (s) => `<sub ${s}/>`, jobRow: (j) => `<job ${j}/>`, leaseLine: (h, w) => `<lease ${h} ${w ? 'waiting' : 'held'}/>`,
    reviewRow: (r) => `<review ${r}/>`, mergeRow: (m) => `<merge ${m}/>`, mailRow: (m) => `<mail ${m.x}/>`, budgetRow: () => '<div class="xp budget"/>',
    encodeURIComponent, decodeURIComponent, String, Object, Array, Math,
  };
  vm.createContext(ctx);
  vm.runInContext(code, ctx);
  return ctx;
}
const tabs = (c) => [...c.html.peerSegbar.matchAll(/<button class="segbtn" role="tab" aria-selected="(true|false)" data-act="peer-seg" data-seg="(\w+)">([^<]*)(?:<span class="ct">(\d+)<\/span>)?<\/button>/g)]
  .map(m => ({ seg: m[2], label: m[3], on: m[1] === 'true', n: m[4] ? Number(m[4]) : 0 }));
const last = (c, kind) => c.log.filter(l => l[0] === kind).at(-1);

// ---- 1. The tab row: the standard segmented bar, six tabs, counts where there is something ----
{
  const c = makeApp();
  c.app.openPeer('claude');
  assert.equal(c.app.open(), 'claude');
  assert.deepEqual(last(c, 'sheet'), ['sheet', '#peer/claude'], 'the first tab needs nothing extra in the link');
  assert.match(page, /<div id="peerModeBar"[^>]*><div class="segbar" id="peerSegbar" role="tablist" style="position:static;margin:0"><\/div><\/div>/, 'the same bar as Swarm, Work and Hardware, there from the start');
  assert.equal(c.$('peerSegbar').attrs['aria-label'], 'Sections for claude');
  assert.equal(c.html.peerModeBar, undefined, 'the bar is never rebuilt, only its buttons: its sideways scroll survives a count change or a coordinator switch (review #595)');
  assert.match(c.html.peerSegbar, /^<button class="segbtn"/);
  assert.deepEqual(tabs(c), [
    { seg: 'work', label: 'Work', on: true, n: 2 }, { seg: 'jobs', label: 'Jobs', on: false, n: 3 }, { seg: 'reviews', label: 'Reviews', on: false, n: 3 },
    { seg: 'mail', label: 'Mail', on: false, n: 3 }, { seg: 'session', label: 'Session', on: false, n: 0 }, { seg: 'account', label: 'Account', on: false, n: 0 },
  ]);
  assert.deepEqual(last(c, 'fit'), ['fit', 'peer', 'work', 'peerSegbar'], 'the chosen tab is brought into view, with the edge fade when more is off screen');
  assert.equal(c.html.peerTabs.match(/class="peertab"/g).length, 3, 'the coordinator tabs above are unchanged');
  assert.ok(c.html.peerHead.includes('Message (2)') && c.html.peerHead.includes('data-act="peer-console"') && c.html.peerHead.includes('98% left'), 'name, quota and the two buttons stay on top');
  assert.ok(!c.html.peerHead.includes('what it is doing'), 'the long sentence is not in the header any more');
  assert.equal(c.$('peerBody').scrollTop, 0);
}

// ---- 2. One kind of thing per tab, each list unfolded and starting at the top ----
{
  const c = makeApp();
  c.app.openPeer('claude');
  const pane = (seg) => { c.app.ACT['peer-seg']({ seg }); return c.html.peerOverview; };
  const work = c.html.peerOverview;
  assert.ok(work.includes('Doing claude') && work.includes('<item C1/><item C2/>') && work.includes('<sub CS1/>') && work.includes('Working on') && work.includes('Subagents'));
  assert.ok(!/<job |<lease |<review |<merge |<mail |class="kvs"/.test(work), 'Work has no jobs, reviews, mail or account rows');
  const jobs = pane('jobs');
  assert.ok(jobs.includes('<job CJ1/><job CJ2/><lease CH1 held/>') && !/<item |<review |<mail /.test(jobs));
  const reviews = pane('reviews');
  assert.ok(reviews.includes('To review') && reviews.includes('<review CR1/>') && reviews.includes('Its work under review') && reviews.includes('<review CR2/>') && reviews.includes('In the merge queue') && reviews.includes('<merge CMG1/>'));
  assert.ok(!/<item |<job |<mail /.test(reviews));
  const mail = pane('mail');
  assert.ok(mail.includes('<mail CM1/><mail CM2/>') && mail.includes('3 unread') && !/<item |<job |<review /.test(mail), 'newest first');
  const account = pane('account');
  assert.ok(account.includes('class="xp open budget"') && account.includes('class="kvs"') && account.includes('ps:claude') && !/<item |<job |<mail /.test(account));
  for (const p of [work, jobs, reviews, mail, account]) {
    assert.ok(!p.includes('data-act="xp"') && !p.includes('grp-h'), 'nothing is folded away inside a tab');
    assert.ok(!p.includes('Latest output') && !p.includes('peekTail'), 'the output peek is gone: Session shows it');
  }
  // an empty coordinator still has every tab, each with one plain line
  c.app.openPeer('codex');
  assert.equal(tabs(c).length, 6); assert.ok(tabs(c).every(t => t.n === 0));
  assert.ok(pane('work').includes('No item in progress.') && pane('jobs').includes('No running job, no lease held or queued.') && pane('reviews').includes('Nothing open.') && pane('mail').includes('No recent mail.'));
  c.app.openPeer('agy'); c.app.ACT['peer-seg']({ seg: 'jobs' });
  assert.ok(c.html.peerOverview.includes('<lease AW1 waiting/>') && c.html.peerOverview.includes('Recently finished') && c.html.peerOverview.includes('<job AD1/>'));
}

// ---- 3. The chosen tab stays put: across coordinators, and on this device ----
{
  const c = makeApp();
  c.app.openPeer('claude');
  c.$('peerBody').scrollTop = 500;
  c.app.ACT['peer-seg']({ seg: 'jobs' });
  assert.equal(c.UI.peerSeg, 'jobs');
  assert.deepEqual(last(c, 'save'), ['save', 'jobs'], 'kept on this device');
  assert.deepEqual(last(c, 'replace'), ['replace', '#peer/claude/jobs'], 'the address follows the tab without adding a back step');
  assert.equal(c.$('peerBody').scrollTop, 0, 'a tab opens at its top');
  assert.equal(tabs(c).find(t => t.on).seg, 'jobs');

  c.app.openPeer('agy');                                   // swipe or tap to another coordinator
  assert.equal(c.UI.peerSeg, 'jobs');
  assert.equal(tabs(c).find(t => t.on).seg, 'jobs', 'still on Jobs');
  assert.deepEqual(last(c, 'sheet'), ['sheet', '#peer/agy/jobs']);
  assert.ok(c.html.peerOverview.includes('<lease AW1 waiting/>') && !c.html.peerOverview.includes('CJ1'), "the other coordinator's jobs");
  c.app.openPeer('codex'); c.app.openPeer('claude');
  assert.equal(tabs(c).find(t => t.on).seg, 'jobs');
  assert.ok(c.html.peerOverview.includes('<job CJ1/>'));

  const again = makeApp({ peerSeg: 'reviews' });           // a reload: the stored choice
  again.app.openPeer('claude');
  assert.equal(tabs(again).find(t => t.on).seg, 'reviews');
  assert.ok(again.html.peerOverview.includes('<review CR1/>'));
  assert.match(page, /if \(!PEER_SEGS\.some\(\(\[k\]\) => k === UI\.peerSeg\)\) UI\.peerSeg = 'work';/, 'a stored tab this page does not have falls back to Work');

  const n = c.log.length;
  c.app.ACT['peer-seg']({ seg: 'jobs' });                  // the tab already showing
  assert.equal(c.log.length, n, 'tapping the tab that is showing does nothing');
  c.app.ACT['peer-seg']({ seg: 'nonsense' });
  assert.equal(c.UI.peerSeg, 'jobs', 'an unknown tab is ignored');
}

// ---- 4. Session is one of the tabs ----
{
  const c = makeApp();
  c.app.openPeer('claude');
  assert.equal(c.app.mode(), 'overview');
  c.app.ACT['peer-seg']({ seg: 'session' });
  assert.equal(c.app.mode(), 'session');
  assert.deepEqual(last(c, 'sessOpen'), ['sessOpen', 'claude', undefined]);
  assert.equal(c.$('peerHead').hidden, true, 'the reader gets the whole sheet');
  assert.equal(c.$('peerOverview').hidden, true); assert.equal(c.$('peerSession').hidden, false);
  assert.equal(c.$('peerBody').dataset.stream, 'sess:claude');
  assert.equal(tabs(c).find(t => t.on).seg, 'session', 'the tab row stays, so the way back is one tap');
  const opens = c.log.filter(l => l[0] === 'sessOpen').length;
  c.app.ACT['peer-seg']({ seg: 'session' });
  assert.equal(c.log.filter(l => l[0] === 'sessOpen').length, opens, 'tapping Session again does not reopen its stream');

  const stops = c.log.filter(l => l[0] === 'sessStop').length;
  c.app.openPeer('agy');
  assert.ok(c.log.filter(l => l[0] === 'sessStop').length > stops, "the previous coordinator's stream is closed");
  assert.deepEqual(last(c, 'sessOpen'), ['sessOpen', 'agy', undefined], "still on Session, now agy's");

  const before = c.log.filter(l => l[0] === 'sessStop').length;
  c.app.ACT['peer-seg']({ seg: 'mail' });
  assert.equal(c.app.mode(), 'overview');
  assert.equal(c.log.filter(l => l[0] === 'sessStop').length, before + 1, 'leaving Session closes its stream');
  assert.equal(c.$('peerHead').hidden, false); assert.equal(c.$('peerSession').hidden, true);
  assert.equal(c.$('peerBody').dataset.stream, undefined);
  assert.ok(c.html.peerOverview.includes('<mail AM1/>'));

  c.app.openPeer('claude', 'session', { around: 41 });     // a search hit in a session
  assert.deepEqual(last(c, 'sessOpen'), ['sessOpen', 'claude', 41]);
  assert.equal(c.UI.peerSeg, 'session');
}

// ---- 5. Links ----
{
  const c = makeApp();
  c.location.hash = '#peer/claude/reviews';
  c.app.applyRoute();
  assert.equal(c.app.open(), 'claude'); assert.equal(c.UI.peerSeg, 'reviews');
  c.location.hash = '#peer/agy';                           // an older link: the coordinator, on the tab last used
  c.app.applyRoute();
  assert.equal(c.app.open(), 'agy'); assert.equal(c.UI.peerSeg, 'reviews');
  c.location.hash = '#peer/agy/bogus';
  c.app.applyRoute();
  assert.equal(c.UI.peerSeg, 'reviews', 'an unknown tab in a link is ignored');
  c.location.hash = '#peer/nobody/jobs';
  c.app.applyRoute();
  assert.equal(c.app.open(), 'agy'); assert.ok(last(c, 'toast')[1].includes('nobody'));
  assert.equal(c.UI.peerSeg, 'reviews', 'a link to no coordinator changes nothing');
}

// ---- 6. The old long scroll is gone from the page ----
{
  for (const gone of ["'peer-mode'", 'data-act="peer-mode"', "'sec:items'", 'function sec(', 'Latest output', 'peekTail', 'peek:']) {
    assert.ok(!page.includes(gone), `still in the page: ${gone}`);
  }
}

console.log('dashboard_peer_tabs: ok');
