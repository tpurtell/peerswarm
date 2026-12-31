// The GitHub inbox on the dashboard (item #1696): what it shows, what it sends, and what it refuses to do.
// The part of the page between "[ghx:start]" and "[ghx:end]" runs here as it is, with the rest of the page stood in for.
// Run: node tests/dashboard_github_inbox.mjs
import assert from 'node:assert/strict';
import { readFileSync } from 'node:fs';
import vm from 'node:vm';

const page = readFileSync(new URL('../src/dashboard.html', import.meta.url), 'utf8');
const part = (start, end) => {
  const a = page.indexOf(start), b = page.indexOf(end, a);
  assert.ok(a >= 0 && b > a && page.indexOf(start, a + 1) < 0, start);
  return page.slice(a, b + end.length);
};
const block = part('// [ghx:start]', '// [ghx:end]');
const helpers = part('function esc(s) {', '\n}\n') + part('function ms(iso) {', '\n') + part('function ago(iso) {', '\n}\n') + part('function agoWords(iso) {', '\n')
  + part('function pill(cls, text) {', '\n') + part('function tag(text, cls = \'\') {', '\n') + part('function ghUrl(e) {', '\n}\n');

const SHA = '9f86d081884c7d659a2feaa0c55ad015a3bf4f1b';
const card = (o = {}) => Object.assign({
  thread_id: '101', repo: 'example-org/tool', subject_type: 'PullRequest', number: 42, subject_title: 'Add H_out upper-triangle exporter', thread_state: 'open', kind: 'outbound_pr_review',
  html_url: 'https://github.com/example-org/tool/pull/42#pullrequestreview-999', pr_head_sha: SHA, latest_ext_author: 'sample-dev', latest_ext_author_id: 12345, latest_ext_ts: '2026-12-31T00:20:00Z',
  latest_ext_revision: 'a1b2c3', status: 'new', is_new: true, cleared_reason: null, agent_replied_by: null, agent_replied_at: null, agent_answered_current: false,
  summary: { status: 'ready', headline: 'Requested unit test for empty H_out edge case', bullets: ['Asks for empty-layer guard'], suggested_action: 'fix', model: 'm' },
  action_state: null, action_mail_id: null, matched_rule: null, auto_dispatch_due_at: null, chat_seed: 'Re: example-org/tool#42\nhttps://github.com/example-org/tool/pull/42#pullrequestreview-999\n\n',
}, o);

// One page: its snapshot, what the server answers, and everything the inbox did.
function world({ ls = {}, caps = ['github.inbox.v2', 'github.inbox.rules'], inbox = { enabled: true, new_count: 1, seq: 42, poll_status: 'ok', rules_enabled_count: 0 }, items = [card()], undo = 1, answer } = {}) {
  const w = { posts: [], gets: [], toasts: [], timers: [], html: {}, chats: [], drafts: {}, sheet: null, listeners: {} };
  items = JSON.parse(JSON.stringify(items));   // each page has its own copies: one test's hand-off is not another's starting point
  const el = { dataset: {}, contains: () => false, querySelectorAll: () => [], querySelector: () => null };
  const ctx = {
    LS: { get: (k, d) => (k in ls ? JSON.parse(ls[k]) : d), set: (k, v) => { ls[k] = JSON.stringify(v); } },
    SNAP: { capabilities: caps, github_inbox: inbox, master: 'agy', peers: [{ id: 'agy' }, { id: 'claude' }] }, UI: { undo }, DRAFTS: w.drafts, DOC: null, CHAT_PEER: null, CHEV: '<chev>',
    cap: (n) => ctx.SNAP.capabilities.includes(n), peerOf: (id) => ctx.SNAP.peers.find(p => p.id === id) || null, clock: () => '14:32', isUnlocked: () => true,
    $: (id) => id === 'composeBody' ? null : el, put: (id, html) => { const ch = w.html[id] !== html; w.html[id] = html; return ch; }, holdsFocus: () => false,
    docLive: (d) => !!d && d === ctx.DOC && !!w.sheet, openDoc: (d) => { ctx.DOC = d; w.sheet = d; }, renderDoc: () => {}, closeAllSheets: () => { w.sheet = null; },
    openChat: (peer) => { w.chats.push(peer); ctx.CHAT_PEER = peer; }, saveDraft: (k, v) => { if (v) w.drafts[k] = v; else delete w.drafts[k]; }, autoGrow: () => {}, openSettings: () => {},
    toast: (text, opts = {}) => { w.toasts.push({ text, ...opts }); },
    api: async (url) => { w.gets.push(url); const a = answer && answer('GET', url); if (a instanceof Error) throw a; if (a) return { ok: a.status < 400, status: a.status, json: async () => a.body };
      const one = /thread_id=([^&]+)/.exec(url), view = one ? '' : /view=(\w+)/.exec(url)[1];
      return { ok: true, status: 200, json: async () => ({ items: one ? items.filter(i => i.thread_id === decodeURIComponent(one[1])) : view === 'new' ? items.filter(i => i.status === 'new' && i.is_new !== false) : view === 'dispatched' ? items.filter(i => i.action_state) : items, counts: { new: items.length, dispatched: 0, replied: 0, dismissed: 0, all: items.length }, seq: ctx.SNAP.github_inbox.seq, more: false }) }; },
    operatorPost: async (path, body) => { w.posts.push({ path, body: JSON.parse(JSON.stringify(body)) }); const a = answer && answer('POST', path, body); if (a instanceof Error) throw a;
      if (a && a.status >= 400) throw Object.assign(new Error(a.body.error || 'HTTP ' + a.status), { status: a.status, code: a.body.code, data: a.body }); return a ? a.body : { ok: true, dismissed: 1, seq: 43 }; },
    document: { addEventListener: (type, fn) => { (w.listeners[type] ||= []).push(fn); }, activeElement: null, hidden: false }, window: { addEventListener: (type, fn) => { (w.listeners[type] ||= []).push(fn); } }, history: { replaceState: () => {}, state: null }, requestAnimationFrame: () => {},
    setTimeout: (fn, t) => { w.timers.push({ fn, t }); return w.timers.length; }, clearTimeout: (n) => { if (w.timers[n - 1]) w.timers[n - 1].cleared = true; },
    crypto: { randomUUID: () => 'rid-' + (++w.rid) }, CSS: { escape: (s) => s }, Date, Math, JSON, String, Number, Array, Object, Set, Promise, Error, URL, console,
  };
  w.rid = 0; w.ctx = ctx;
  vm.runInNewContext(helpers + block + '\n;globalThis.T = { GHX, GHX_ACT, ghxOn, ghxRulesOn, ghxUrl, ghxRowHtml, ghxTileHtml, ghxListHtml, ghxStates, ghxSync, ghxLoad, ghxSend, ghxPress, ghxChat, ghxDismiss, ghxDismissAll, ghxRuleNew, ghxRuleBody, ghxRuleFor, ghxOpenLink, ghxFormHtml, ghxRulesHtml, ghxShown, ghxCount, ghxFlush, ghxItem, ghxPollHtml };', ctx);
  Object.assign(w, ctx.T);
  // The buttons as the page draws them, and a press on one: what a press sends comes from the button, as on the page.
  // `html` may be a drawing made earlier, for a screen that has not been drawn again since.
  w.draw = (id) => { const was = w.GHX.open; w.GHX.open = id; const h = w.ghxRowHtml(w.ghxItem(id)); w.GHX.open = was; return h; };
  const attr = (tag, name) => (new RegExp(` ${name}="([^"]*)"`).exec(tag) || [])[1];
  w.press = (id, k, html = w.draw(id)) => { const tag = (new RegExp(`<button[^>]*data-act="ghx-act" data-id="${id}" data-k="${k}"[^>]*>`).exec(html) || [''])[0]; return w.GHX_ACT['ghx-act']({ id, k, rev: attr(tag, 'data-rev'), sha: attr(tag, 'data-sha') }, {}); };
  w.dismiss = (id, html = w.draw(id)) => { const tag = (new RegExp(`<button[^>]*data-act="ghx-dismiss" data-id="${id}"[^>]*>`).exec(html) || [''])[0]; return w.GHX_ACT['ghx-dismiss']({ id, rev: attr(tag, 'data-rev') }, {}); };
  w.dismissAll = (html = w.ghxListHtml()) => { const tag = (/<button[^>]*data-act="ghx-dismiss-all"[^>]*>/.exec(html) || [''])[0]; return w.GHX_ACT['ghx-dismiss-all']({ seq: attr(tag, 'data-seq') }); };
  w.send = (id, action, note) => { const it = w.ghxItem(id); return w.ghxSend(id, action, note, { rev: it.latest_ext_revision, sha: it.pr_head_sha || '' }); };
  w.fire = async () => { for (const t of w.timers.splice(0)) if (!t.cleared) await t.fn(); await tick(); };
  return w;
}
const tick = () => new Promise(r => setImmediate(r));
const J = (x) => JSON.parse(JSON.stringify(x));   // a value made inside the page's context, as a plain one to compare
async function loaded(opts) { const w = world(opts); w.ghxSync(); await tick(); return w; }
let n = 0; const ok = (name) => { n++; console.log('ok   ' + name); };

// ---------- Only with the capability ----------
{
  assert.equal(world().ghxOn(), true);
  assert.equal(world({ caps: ['github.intake'] }).ghxOn(), false, 'a server without github.inbox.v2 keeps its view');
  assert.equal(world({ inbox: { enabled: false, seq: 1 } }).ghxOn(), false, 'switched off on the server');
  assert.equal(world({ inbox: null }).ghxOn(), false);
  assert.equal(world({ caps: ['github.inbox.v2'] }).ghxRulesOn(), false);
  const w = world({ caps: ['github.intake'] }); w.ghxSync(); await tick();
  assert.equal(w.gets.length, 0, 'nothing is asked of a server without the inbox');
  assert.match(page, /function renderGhInbound\(\) \{[^\n]*\n  if \(ghxOn\(\)\) \{ ghxPaint\(\); return; \}/, 'the old tile is drawn unless the inbox is on');
  assert.match(page, /else if \(a === 'gh-inbox'\) \{[^\n]*if \(ghxOn\(\)\) ghxOpenLink\(b\);/, 'a phone alert\'s link opens its row');
  assert.match(readFileSync(new URL('../src/push.rs', import.meta.url), 'utf8'), /\/#gh-inbox\/\{thread_id\}/, 'the link the server sends is the one the page reads');
  ok('shown only with github.inbox.v2; rules only with github.inbox.rules');
}

// ---------- The way to GitHub ----------
{
  const w = world();
  for (const good of ['https://github.com/a/b/pull/1', 'https://github.com/a/b/issues/2#issuecomment-3', 'HTTPS://GitHub.com/a/b']) assert.ok(w.ghxUrl(good).startsWith('https://github.com/'), good);
  for (const bad of ['http://github.com/a/b', 'https://github.com.evil.example/a', 'https://evil.example/github.com/', 'https://user@github.com/a', 'https://github.com:444/a', 'https://www.github.com/a/b', 'javascript:alert(1)', '//github.com/a', 'https://gist.github.com/a', '', null, undefined, 5, {}])
    assert.equal(w.ghxUrl(bad), '', 'refused: ' + JSON.stringify(bad));
  const html = w.ghxRowHtml(card());
  assert.match(html, /<a class="ghx-go" href="https:\/\/github\.com\/example-org\/tool\/pull\/42#pullrequestreview-999" target="_blank" rel="noopener noreferrer"/);
  for (const bad of ['javascript:alert(1)', 'https://github.com.evil.example/x']) assert.ok(!w.ghxRowHtml(card({ html_url: bad })).includes('<a '), 'no link is drawn for ' + bad);
  ok('the link is https://github.com/ only, in a new tab, noopener noreferrer; anything else gets no link');
}

// ---------- Outside text is text ----------
{
  const w = world();
  const evil = card({ subject_title: '<img src=x onerror=alert(1)>', latest_ext_author: '<b>x</b>', repo: 'a/"><script>alert(2)</script>', number: '<i>',
    summary: { status: 'ready', headline: '<script>alert(3)</script>', bullets: ['<a href="javascript:alert(4)">x</a>', '"><svg onload=alert(5)>'], suggested_action: '"><b>', model: '<m>' },
    agent_replied_by: '<u>agy</u>', agent_answered_current: true, thread_state: '<s>', kind: '<k>' });
  w.GHX.open = evil.thread_id; w.GHX.lists.new.items = [evil];
  for (const html of [w.ghxRowHtml(evil), w.ghxTileHtml(), w.ghxListHtml()]) {
    const tags = [...html.matchAll(/<([a-zA-Z][\w-]*)/g)].map(m => m[1].toLowerCase());
    for (const t of tags) assert.ok(['div', 'span', 'b', 'i', 'bdi', 'a', 'svg', 'path', 'button', 'ul', 'li', 'section', 'label', 'input', 'chev'].includes(t), 'unexpected element <' + t + '>');
    assert.ok(!/<[^>]*\son\w+\s*=|<script|href="javascript/i.test(html), 'no handler, script or javascript: link');
    assert.ok(html.includes('&lt;script&gt;alert(3)&lt;/script&gt;'));
  }
  const f = world(); f.GHX.rules.list = [{ id: 1, repo: '<r>', author_login: '<img src=x>', author_id: 1, scope: '<s>', enabled: true, guidance: '<script>g</script>', last_matched_at: null }];
  assert.ok(!/<img|<script|<r>|<s>/.test(f.ghxRulesHtml()));
  f.ghxRuleNew(evil); assert.ok(!/<img|<script|<b>x/.test(f.ghxFormHtml()));
  ok('titles, names, summaries and rule text are escaped everywhere they are drawn');
}

// ---------- What a row offers ----------
{
  const w = world();
  const open = (c) => { w.GHX.open = c.thread_id; return w.ghxRowHtml(c); };
  assert.ok(!/data-act="ghx-(act|chat|dismiss|rule)"/.test(w.ghxRowHtml(card({ thread_id: 'closed' }))), 'a closed row has no buttons, only the way to GitHub');
  const acts = (html) => [...html.matchAll(/data-act="ghx-act" data-id="[^"]*" data-k="(\w+)"/g)].map(m => m[1]);
  assert.deepEqual(acts(open(card())), ['fix', 'reject'], 'no land on a review of our own pull request');
  assert.deepEqual(acts(open(card({ kind: 'inbound_pr' }))), ['fix', 'land', 'reject']);
  assert.deepEqual(acts(open(card({ kind: 'inbound_pr', pr_head_sha: null }))), ['fix', 'reject'], 'no land without the commit');
  assert.deepEqual(acts(open(card({ kind: 'inbound_pr', pr_head_sha: 'abc' }))), ['fix', 'reject']);
  assert.deepEqual(acts(open(card({ kind: 'inbound_issue' }))), ['fix', 'reject']);
  assert.match(open(card()), /class="btn hint" data-act="ghx-act" data-id="101" data-k="fix"[^>]*\(suggested by the summary\)/, 'the suggestion is a hint on its button');
  assert.ok(!open(card({ summary: { status: 'fallback', headline: '', bullets: [], suggested_action: 'fix' } })).includes('btn hint'), 'no hint from a summary that is not ready');
  assert.deepEqual(acts(open(card({ action_state: 'dispatched:fix' }))), [], 'handed off: the actions step back');
  assert.match(open(card({ action_state: 'dispatched:fix' })), /agy has it: fix/);
  assert.deepEqual(acts(open(card({ status: 'replied', is_new: false, cleared_reason: 'owner_reply' }))), [], 'answered: nothing to hand off');
  assert.ok(!open(card({ status: 'dismissed', is_new: false })).includes('ghx-dismiss'));
  assert.match(open(card()), /data-act="ghx-rule"/);
  assert.ok(!world({ caps: ['github.inbox.v2'] }).ghxRowHtml(Object.assign(card(), {})).includes('ghx-rule'));
  { const v = world({ caps: ['github.inbox.v2'] }); v.GHX.open = '101'; assert.ok(!v.ghxRowHtml(card()).includes('data-act="ghx-rule"'), 'no rule shortcut without github.inbox.rules'); }
  ok('buttons only on the open row; land only for an inbound pull request with its commit; the suggestion is a hint');
}

// ---------- Quiet states ----------
{
  const w = world(), words = (c) => J(w.ghxStates(c).map(s => s[1]));
  assert.deepEqual(words(card()), []);
  assert.match(words(card({ agent_replied_by: 'agy', agent_replied_at: '2026-12-31T00:30:00Z', agent_answered_current: true }))[0], /^Answered by agy/);
  assert.deepEqual(words(card({ agent_replied_by: 'agy', agent_answered_current: false })), [], 'an older answer does not cover a newer comment');
  assert.deepEqual(words(card({ action_state: 'auto_handled' })), ['Sent to agy by your rule']);
  assert.match(words(card({ auto_dispatch_due_at: new Date(Date.now() + 10 * 60000).toISOString() }))[0], /^Goes to agy by your rule in 10 min$/);
  assert.deepEqual(words(card({ status: 'replied', cleared_reason: 'owner_merged' })), ['You merged it']);
  assert.deepEqual(words(card({ status: 'dismissed' })), ['Dismissed']);
  w.GHX.lists.new.items = [card({ thread_id: 'a', agent_replied_by: 'agy', agent_answered_current: true }), card({ thread_id: 'b' }), card({ thread_id: 'c', action_state: 'dispatched:fix' }), card({ thread_id: 'd' })];
  assert.deepEqual(w.ghxShown('new').map(i => i.thread_id), ['b', 'd', 'a', 'c'], 'what waits for the operator comes first, each group in the server\'s order');
  ok('answered by a coordinator, handed off, auto-handled and due are quiet states; untouched items come first');
}

// ---------- Reading follows SNAP.github_inbox.seq ----------
{
  const w = await loaded();
  assert.deepEqual(w.gets, ['/api/github-inbox?view=new&limit=50&offset=0']);
  w.ghxSync(); w.ghxSync(); await tick();
  assert.equal(w.gets.length, 1, 'the same sequence number: not read again');
  w.ctx.SNAP.github_inbox.seq = 43; w.ghxSync(); await tick();
  assert.equal(w.gets.length, 2, 'the number moved: read again');
  w.GHX.lists.new.seq = 50; w.ghxSync(); w.ctx.SNAP.github_inbox.seq = 44; w.ghxSync(); await tick();
  assert.equal(w.gets.length, 2, 'a list that is already newer than the snapshot is not read in a loop');
  const e = await loaded({ answer: (m) => m === 'GET' ? { status: 500, body: { error: 'x' } } : null });
  assert.equal(e.GHX.lists.new.error.status, 500);
  assert.match(e.ghxTileHtml(), /could not be loaded \(HTTP 500\)[\s\S]*data-act="ghx-retry"/);
  e.ghxSync(); await tick(); assert.equal(e.gets.length, 1, 'a failed read is not repeated at once');
  const off = await loaded({ answer: (m) => m === 'GET' ? new Error('net') : null });
  assert.match(off.ghxTileHtml(), /No connection\./);
  const sc = await loaded({ inbox: { enabled: true, new_count: 1, seq: 42, poll_status: 'missing_scope', scope_hint: 'Token <b>cannot</b> read notifications.' } });
  assert.match(sc.ghxTileHtml(), /class="ghx-line warn"[^>]*><span class="clamp2">Token &lt;b&gt;cannot&lt;\/b&gt; read notifications\.<\/span>/);
  ok('reads once per sequence number; a failure is a calm line with Retry; missing_scope is one line');
}

// ---------- Acting ----------
{
  const pr = card({ kind: 'inbound_pr' });
  // The server's answer carries the item as it now is: still status "new", no longer new, handed off.
  const handedOff = (m, p, b) => m === 'POST' ? { status: 200, body: { ok: true, mail_id: 9, item: Object.assign({}, pr, { is_new: false, action_state: 'dispatched:' + b.action }) } } : null;
  let w = await loaded({ items: [pr], answer: handedOff });
  w.press('101', 'fix'); await tick();
  assert.deepEqual(w.posts[0], { path: '/api/operator/github-inbox/action', body: { thread_id: '101', ext_revision: 'a1b2c3', action: 'fix', request_id: 'rid-1' } });
  assert.equal(w.toasts.at(-1).text, 'Sent to agy: fix. It is under Handed off.');
  assert.deepEqual([w.ghxShown('new').length, w.ghxCount(), w.ctx.SNAP.github_inbox.new_count], [0, 0, 0], 'handed off: it leaves New and the number at once, as the server\'s answer says');
  assert.equal(w.GHX.lists.dispatched.asked, undefined, 'Handed off is read again');
  { const ls = {}; const a = await loaded({ ls, items: [pr], answer: handedOff }); await a.send('101', 'fix', '');
    assert.deepEqual(Object.keys(ls).filter(k => /ghx/.test(k)), [], 'nothing about it is kept on this device: where an item is listed is the server\'s to say');
    assert.ok(!/ps_ghx_sent|ghxForget/.test(page)); }
  { const back = await loaded({ items: [Object.assign({}, pr, { latest_ext_revision: 'newer', is_new: true, action_state: null })] });
    assert.equal(back.ghxShown('new').length, 1, 'something new on the thread: the server lists it under New again, with its buttons');
    back.GHX.open = '101'; assert.match(back.ghxRowHtml(back.GHX.lists.new.items[0]), /data-k="fix"/); }
  { const plain = await loaded({ items: [pr] }); await plain.send('101', 'reject', '');   // an answer without the item
    assert.equal(plain.ghxShown('new').length, 0, 'an answer that does not carry the item: it still leaves New');
    assert.equal(plain.ctx.SNAP.github_inbox.new_count, 1, 'and the number waits for the server'); }
  { const still = await loaded({ items: [Object.assign({}, pr, { is_new: false, action_state: 'dispatched:fix' })] }); still.GHX.view = 'dispatched'; await still.ghxLoad('dispatched', false); still.GHX.open = '101';
    const h = still.ghxRowHtml(still.GHX.lists.dispatched.items[0]);
    assert.match(h, /agy has it: fix/); assert.match(h, /data-act="ghx-chat"/); assert.match(h, /data-act="ghx-dismiss"/); assert.match(h, /Ask agy for something else/, 'handed off, status still "new": Chat, Dismiss and asking for something else stay open'); }

  w = await loaded({ items: [pr] });
  w.press('101', 'land'); await tick();
  assert.equal(w.posts.length, 0, 'land asks once more first');
  assert.deepEqual([w.GHX.confirm.id, w.GHX.confirm.action], ['101', 'land']);
  w.GHX.open = '101'; assert.match(w.ghxRowHtml(w.GHX.lists.new.items[0]), /land this pull request at commit <span class="mono">9f86d08<\/span>/);
  w.GHX.confirm.note = '  after CI  '; w.GHX_ACT['ghx-confirm']({}, {}); await tick();
  assert.deepEqual(w.posts[0].body, { thread_id: '101', ext_revision: 'a1b2c3', action: 'land', expected_head_sha: SHA, note: 'after CI', request_id: 'rid-1' }, 'land always names the commit that was on screen');
  w.press('101', 'reject'); await tick(); assert.equal(w.posts.length, 1, 'reject asks once more first');
  w.GHX_ACT['ghx-cancel'](); assert.equal(w.GHX.confirm, null);

  w = await loaded();   // a review on our own pull request
  await w.send('101', 'land', ''); assert.equal(w.posts.length, 0, 'land is never sent for anything but an inbound pull request');
  w = await loaded({ items: [card({ kind: 'inbound_pr', pr_head_sha: 'short' })] });
  await w.send('101', 'land', ''); assert.equal(w.posts.length, 0, 'or without a whole commit id');

  let fail = true;
  w = await loaded({ answer: (m) => m === 'POST' && fail ? new Error('net') : null });
  await w.send('101', 'fix', ''); fail = false; await w.send('101', 'fix', ''); await w.send('101', 'fix', '');
  assert.deepEqual(w.posts.map(p => p.body.request_id), ['rid-1', 'rid-1', 'rid-2'], 'a press sent again after a lost connection keeps its request id; a new press gets a new one');

  const newer = Object.assign({}, card(), { latest_ext_revision: 'zzz', summary: { status: 'ready', headline: 'Pushed again', bullets: [], suggested_action: 'fix' } });
  w = await loaded({ answer: (m) => m === 'POST' ? { status: 409, body: { error: 'stale', code: 'stale_revision', item: newer } } : null });
  await w.send('101', 'fix', '');
  assert.equal(w.GHX.lists.new.items[0].latest_ext_revision, 'zzz', 'a stale press shows the item as it is now');
  assert.match(w.toasts.at(-1).text, /changed on GitHub\. Nothing was sent/);
  ok('fix is one press; land and reject ask once more; land carries expected_head_sha; a handed-off item leaves New; 409 shows the new state');
}

// ---------- Chat ----------
{
  let w = await loaded();
  w.ghxChat('101');
  assert.deepEqual([w.chats, w.drafts['chat:agy']], [['agy'], card().chat_seed], 'an empty box gets the seed');
  w = await loaded(); w.drafts['chat:agy'] = 'half a thought';
  w.ghxChat('101');
  assert.equal(w.drafts['chat:agy'], 'half a thought', 'an unsent draft is never replaced');
  assert.equal(w.toasts.at(-1).action, 'Add the link');
  w.toasts.at(-1).onAction();
  assert.equal(w.drafts['chat:agy'], 'half a thought\n\n' + card().chat_seed, 'the seed is added below it only when asked');
  w = await loaded(); w.drafts['chat:agy'] = card().chat_seed + 'can you look?';
  w.ghxChat('101'); assert.equal(w.toasts.length, 0, 'a draft that is already about this item needs no word');
  ok('chat opens the coordinator with chat_seed and never overwrites an unsent draft');
}

// ---------- Dismiss ----------
{
  let w = await loaded({ items: [card(), card({ thread_id: '102', number: 43 })] });
  w.dismiss('101');
  assert.deepEqual(w.ghxShown('new').map(i => i.thread_id), ['102'], 'gone from the screen at once');
  assert.equal(w.posts.length, 0, 'not sent inside the undo window');
  assert.equal(w.toasts.at(-1).action, 'Undo');
  w.toasts.at(-1).onAction();
  assert.deepEqual(w.ghxShown('new').map(i => i.thread_id), ['101', '102'], 'Undo brings it back');
  await w.fire(); assert.equal(w.posts.length, 0, 'and nothing is sent');
  w.dismiss('101'); await w.fire();
  assert.deepEqual(w.posts[0], { path: '/api/operator/github-inbox/dismiss', body: { thread_id: '101', ext_revision: 'a1b2c3' } });
  assert.deepEqual(J(w.GHX.lists.new.items.map(i => i.thread_id)), ['102']);

  w = await loaded({ undo: 0, items: [card(), card({ thread_id: '102' })] });
  w.dismissAll(); await tick();
  assert.deepEqual(w.posts[0].body, { all: true, through_seq: 42 }, 'all: up to what the list showed');
  assert.equal(w.ghxCount(), 0);

  const newer = Object.assign({}, card(), { latest_ext_revision: 'zzz' });
  w = await loaded({ undo: 0, answer: (m) => m === 'POST' ? { status: 409, body: { error: 'stale', code: 'stale_revision', item: newer } } : null });
  w.dismiss('101'); assert.equal(w.ghxShown('new').length, 0); await tick();
  assert.deepEqual(w.ghxShown('new').map(i => i.latest_ext_revision), ['zzz'], 'refused as stale: back, in its new state');
  assert.match(w.toasts.at(-1).text, /Something new arrived on example-org\/tool#42, so it is back/);
  w = await loaded({ undo: 0, answer: (m) => m === 'POST' ? { status: 500, body: { error: 'boom' } } : null });
  w.dismiss('101'); await tick();
  assert.equal(w.ghxShown('new').length, 1, 'a failed dismiss puts the row back');
  w = await loaded(); w.dismiss('101'); w.ghxFlush(); await tick();
  assert.equal(w.posts.length, 1, 'leaving the page sends what was dismissed');
  ok('dismiss is at once on screen, undoable, local; 409 stale_revision brings the item back as it is now');
}

// ---------- Rules ----------
{
  const w = await loaded({ items: [card({ kind: 'inbound_pr' })] });
  w.ghxRuleFor('101');
  const f = w.GHX.form;
  assert.deepEqual([f.repo, f.author_login, f.author_id, f.scope, f.enabled, f.id], ['example-org/tool', 'sample-dev', 12345, 'inbound_pr', true, null], 'the shortcut fills in repository, author, author id and scope');
  for (const [kind, scope] of [['outbound_pr_review', 'outbound_pr'], ['outbound_issue_reply', 'outbound_issue'], ['inbound_issue', 'inbound_issue'], ['mention', 'any']]) { w.ghxRuleNew(card({ kind })); assert.equal(w.GHX.form.scope, scope); }
  assert.equal(typeof w.ghxRuleBody(Object.assign({}, f, { guidance: '' })), 'string', 'guidance is required');
  assert.equal(typeof w.ghxRuleBody(Object.assign({}, f, { guidance: 'x', repo: 'norepo' })), 'string');
  assert.deepEqual(J(w.ghxRuleBody(Object.assign({}, f, { guidance: ' do it ' }))), { repo: 'example-org/tool', author_login: 'sample-dev', scope: 'inbound_pr', enabled: true, guidance: 'do it', author_id: 12345 });
  assert.equal('author_id' in w.ghxRuleBody(Object.assign({}, f, { guidance: 'x', author_login: '@someone-else' })), false, 'another name is looked up by the server, not sent with this one\'s id');
  const rule = { id: 7, repo: 'example-org/tool', author_login: 'sample-dev', author_id: 12345, scope: 'outbound_pr', enabled: true, guidance: 'g' };
  const e = await loaded({ items: [card({ matched_rule: rule })] });
  e.ghxRuleFor('101'); assert.deepEqual([e.GHX.form.id, e.GHX.form.fixed], [7, true], 'an item that already has a rule opens that rule');
  e.GHX.rules.list = [rule]; e.GHX_ACT['ghx-rule-toggle']({ id: '7' }, {}); await tick();
  assert.deepEqual(e.posts[0], { path: '/api/operator/github-inbox/rules/upsert', body: { repo: 'example-org/tool', author_login: 'sample-dev', author_id: 12345, scope: 'outbound_pr', enabled: false, guidance: 'g' } });
  e.GHX_ACT['ghx-rule-edit']({ id: '7' }); e.GHX_ACT['ghx-rule-del'](); assert.equal(e.posts.length, 1, 'delete asks once more'); e.GHX_ACT['ghx-rule-del-yes'](); await tick();
  assert.deepEqual(e.posts[1], { path: '/api/operator/github-inbox/rules/delete', body: { id: 7 } });
  const bad = await loaded({ answer: (m) => m === 'POST' ? { status: 422, body: { error: 'x', code: 'unresolvable_author_id' } } : null });
  bad.ghxRuleNew(card()); bad.GHX.form.guidance = 'x'; bad.GHX_ACT['ghx-rule-save'](); await tick();
  assert.match(bad.GHX.form.error, /GitHub knows no account with that name/);
  ok('rules: list, create from an item, edit, switch off, delete; an unknown name is said in the form');
}

// ---------- No summary yet, and the stand-in for one ----------
{
  const w = await loaded({ items: [card({ thread_id: '1', subject_title: 'Crash on start', summary: { status: 'pending', headline: '', bullets: [] } }),
    card({ thread_id: '2', subject_title: 'Crash on start', summary: { status: 'fallback', headline: 'Crash on start', bullets: ['It <b>fails</b> with exit code 3 on my machine.'] } })] });
  const [a, b] = w.GHX.lists.new.items;
  assert.match(w.ghxRowHtml(a), /class="ghx-hl clamp2"[^>]*>Crash on start<[\s\S]*No summary yet: this is the title/, 'pending: the title stands in for the empty headline');
  w.GHX.open = '2'; const h = w.ghxRowHtml(b);
  assert.match(h, /<ul class="ghx-bul quote"><li><bdi>It &lt;b&gt;fails&lt;\/b&gt; with exit code 3 on my machine\.<\/bdi><\/li><\/ul>/, 'the stand-in: the excerpt the server filled in is shown, as text');
  assert.ok(!h.includes('AI summary') && h.includes('summary not ready yet'), 'and it is not called an AI summary');
  assert.ok(!/class="btn hint"/.test(h), 'no suggestion without a summary');
  ok('a pending summary shows the title; the server\'s stand-in headline and excerpt are shown and not called a summary');
}

// ---------- A phone alert's link ----------
{
  const w = await loaded({ items: [card(), card({ thread_id: '102' })] });
  w.ghxOpenLink('102'); await tick();
  assert.deepEqual([w.GHX.open, w.GHX.want, w.sheet && w.sheet.ghx], ['102', null, 'list']);
  const g = await loaded(); g.ghxOpenLink('999'); await tick(); await tick();
  assert.deepEqual([g.GHX.open, g.GHX.note], [null, 'That thread is not in the inbox any more.']);
  assert.ok(g.gets.some(u => u.endsWith('?thread_id=999')) && !g.gets.some(u => u.includes('view=all')), 'one that is not under New is asked for by itself');
  const h = await loaded({ items: [card(), card({ thread_id: '77', is_new: false, action_state: 'dispatched:fix' })] });
  h.ghxOpenLink('77'); await tick(); await tick(); await tick();
  assert.deepEqual([h.GHX.view, h.GHX.open, h.GHX.want], ['dispatched', '77', null], 'one that was handed off opens under Handed off');
  const far = await loaded({ items: [card(), card({ thread_id: '88', is_new: false, status: 'dismissed' })], answer: (m, u) => m === 'GET' && u.includes('view=all') ? { status: 200, body: { items: [card()], seq: 42, more: true } } : null });
  far.ghxOpenLink('88'); await tick(); await tick(); await tick();
  assert.deepEqual([far.GHX.view, far.GHX.open, far.ghxShown('all')[0].thread_id], ['all', '88', '88'], 'one that the first rows of All do not reach is still shown, on top');
  const down = await loaded({ answer: (m, u) => m === 'GET' && u.includes('thread_id') ? { status: 500, body: {} } : null }); down.ghxOpenLink('999'); await tick(); await tick();
  assert.equal(down.GHX.note, 'That thread could not be looked up just now.');
  ok('#gh-inbox/<thread id> opens that row; one that is gone is said to be gone');
}

// ---------- Review #5863 ----------
{ // 1. What is sent is what was on screen, also when the list changed under an open question
  const pr = card({ kind: 'inbound_pr' }), NEWSHA = 'b'.repeat(40);
  const later = (w) => { w.GHX.lists.new.items[0] = Object.assign({}, pr, { latest_ext_revision: 'pushed-again', pr_head_sha: NEWSHA }); };
  let w = await loaded({ items: [pr] });
  w.press('101', 'land'); later(w);                         // a new commit arrives while the question is open
  w.GHX.open = '101'; const html = w.ghxRowHtml(w.GHX.lists.new.items[0]);
  assert.match(html, /at commit <span class="mono">9f86d08<\/span>/, 'the question still names the commit it was asked about');
  assert.match(html, /This thread has changed since you were asked[\s\S]*data-act="ghx-confirm"[^>]* disabled/, 'and says that the thread has changed');
  w.GHX_ACT['ghx-confirm']({}, {}); await tick();
  assert.deepEqual([w.posts[0].body.ext_revision, w.posts[0].body.expected_head_sha], ['a1b2c3', SHA], 'land sends the commit and the activity that were on screen, never newer ones');
  w = await loaded({ items: [pr] }); w.press('101', 'reject'); later(w); w.GHX_ACT['ghx-confirm']({}, {}); await tick();
  assert.equal(w.posts[0].body.ext_revision, 'a1b2c3', 'reject too');
  w = await loaded({ items: [pr] }); { const drawn = w.draw('101'); later(w); w.press('101', 'fix', drawn); await tick(); }
  assert.equal(w.posts[0].body.ext_revision, 'a1b2c3', 'fix: a button drawn before the change sends what it was drawn for');
  w = await loaded({ undo: 0, items: [pr] }); { const drawn = w.draw('101'); later(w); w.dismiss('101', drawn); await tick(); }
  assert.equal(w.posts[0].body.ext_revision, 'a1b2c3', 'dismiss too');
  w = await loaded({ undo: 0, items: [pr, card({ thread_id: '102' })] }); { const drawn = w.ghxListHtml(); w.GHX.lists.new.seq = 50; w.dismissAll(drawn); await tick(); }
  assert.deepEqual(w.posts[0].body, { all: true, through_seq: 42 }, 'dismiss all: up to what was on screen, not what arrived since');
  ok('review 1: land, reject, fix and dismiss send what was on screen when the list changes underneath');
}
{ // 2. A dismissal does not hide that something else arrived just before it
  let w = await loaded({ undo: 0, items: [card(), card({ thread_id: '102' })], answer: (m) => m === 'POST' ? { status: 200, body: { ok: true, dismissed: 1, seq: 44 } } : null });
  w.dismiss('101'); await tick();
  assert.equal(w.GHX.lists.new.seq, 42, 'the server moved by two: something else happened, so the list does not claim to be up to date');
  const before = w.gets.length; w.ctx.SNAP.github_inbox.seq = 44; w.ghxSync(); await tick();
  assert.equal(w.gets.length, before + 1, 'and it is read again');
  w = await loaded({ undo: 0, items: [card(), card({ thread_id: '102' })] });   // the server answers seq 43: only this dismissal happened
  w.dismiss('101'); await tick(); const n0 = w.gets.length; w.ctx.SNAP.github_inbox.seq = 43; w.ghxSync(); await tick();
  assert.equal(w.gets.length, n0, 'a move by exactly one is this dismissal alone: nothing to read');
  ok('review 2: the list is taken as current after a dismissal only when the number moved by exactly one');
}
{ // 3. Undo: sent when the phone leaves the page, and one at a time
  let w = await loaded({ items: [card(), card({ thread_id: '102' })] });
  w.dismiss('101'); assert.equal(w.posts.length, 0);
  assert.ok((w.listeners.visibilitychange || []).length, 'the page listens for being hidden');
  w.ctx.document.hidden = true; w.listeners.visibilitychange.forEach(fn => fn()); await tick();
  assert.equal(w.posts.length, 1, 'switching to another app sends what was dismissed');
  w = await loaded({ items: [card(), card({ thread_id: '102' })] });
  w.dismiss('101'); w.dismiss('101'); assert.equal(w.GHX.pending.length, 1, 'a second press on the same row does nothing');
  w.dismiss('102'); await tick();
  assert.deepEqual([w.posts.map(p => p.body.thread_id), w.GHX.pending.map(j => j.ids[0])].map(J), [['101'], ['102']], 'a second dismissal sends the first: one Undo at a time');
  w.toasts.at(-1).onAction(); await w.fire();
  assert.deepEqual([w.posts.length, J(w.ghxShown('new').map(i => i.thread_id))], [1, ['102']], 'and its Undo brings back exactly its own row');
  ok('review 3: pending dismissals are sent on visibilitychange, and never overlap');
}
{ // 4. An item that was not new does not lower the number of new ones, does not flash back, and the keyboard stays put
  const handed = card({ is_new: false, action_state: 'dispatched:fix' });
  const mk = (answer) => loaded({ undo: 0, items: [handed], inbox: { enabled: true, new_count: 3, seq: 42, poll_status: 'ok' }, answer });
  let w = await mk(); w.GHX.view = 'dispatched'; await w.ghxLoad('dispatched', false); w.GHX.counts.new = 3;
  w.dismiss('101'); await tick();
  assert.deepEqual([w.ctx.SNAP.github_inbox.new_count, w.GHX.counts.new], [3, 3], 'dismissed from Handed off: the number of new ones stays');
  assert.equal(w.GHX.lists.dispatched.items[0].status, 'dismissed', 'its copy under Handed off says dismissed before it is shown again');
  assert.equal(w.GHX.focus, 'v:dispatched', 'the keyboard stays in Handed off');
  w = await mk((m, p, b) => m === 'POST' ? { status: 200, body: { ok: true, mail_id: 9, item: Object.assign({}, handed, { action_state: 'dispatched:' + b.action }) } } : null);
  w.GHX.view = 'dispatched'; await w.ghxLoad('dispatched', false); w.GHX.counts.new = 3; w.GHX.again = '101';
  w.press('101', 'reject'); w.GHX_ACT['ghx-confirm']({}, {}); await tick();
  assert.equal(w.posts.length, 1);
  assert.deepEqual([w.ctx.SNAP.github_inbox.new_count, w.GHX.counts.new], [3, 3], 'asked again from Handed off: the number of new ones stays');
  ok('review 4: only an item that was new lowers the count; no flash-back; focus stays in its list');
}
{ // 5. A rule saved before the rules were ever opened
  const saved = { id: 12, repo: 'example-org/tool', author_login: 'sample-dev', author_id: 12345, scope: 'outbound_pr', enabled: true, guidance: 'x' };
  const w = await loaded({ inbox: { enabled: true, new_count: 1, seq: 42, poll_status: 'ok', rules_enabled_count: 3 }, answer: (m) => m === 'POST' ? { status: 200, body: { ok: true, created: true, rule: saved } } : null });
  w.ghxRuleFor('101'); w.GHX.form.guidance = 'x'; w.GHX_ACT['ghx-rule-save'](); await tick();
  assert.equal(w.GHX.rules.list, null, 'one saved rule is not taken for the whole list');
  assert.equal(w.ctx.SNAP.github_inbox.rules_enabled_count, 4, 'three rules were on, and now four are');
  const e = await loaded({ items: [card({ matched_rule: saved })], inbox: { enabled: true, new_count: 1, seq: 42, poll_status: 'ok', rules_enabled_count: 3 } });
  e.ghxRuleFor('101'); e.GHX_ACT['ghx-rule-del'](); e.GHX_ACT['ghx-rule-del-yes'](); await tick();
  assert.equal(e.ctx.SNAP.github_inbox.rules_enabled_count, 2, 'deleting one that was on, from a card: one fewer');
  ok('review 5: a rule made from a card leaves the unread list unread and moves the count by one');
}
{ // 7 to 10
  const handedHere = card({ thread_id: '201' });
  const w = await loaded({ items: [handedHere, card({ thread_id: '202' })], inbox: { enabled: true, new_count: 2, seq: 42, poll_status: 'ok' } });
  await w.send('201', 'fix', '');                        // the server still counts it as new
  assert.ok(!/class="ghx-more"/.test(w.ghxTileHtml()), '7: no "1 more" row for an item this page has filed under Handed off');
  const locked = world({ inbox: { enabled: true, new_count: 2, seq: 42, poll_status: 'ok' } }); locked.ctx.isUnlocked = () => false;
  assert.ok(!locked.ghxTileHtml().includes('ghx-sk'), '8: a locked device shows no rows that would never arrive');
  const t = await loaded(); t.GHX.view = 'all'; t.GHX.open = '101'; await t.send('101', 'fix', '');
  assert.equal(t.GHX.open, null, '9: acting from the Now tile closes the row whatever the sheet last showed');
  const f = await loaded(); f.ghxRuleNew(card()); f.GHX.form.busy = 'save';
  assert.match(f.ghxFormHtml(), /<input[^>]*data-ghx-f="repo"[^>]* disabled>[\s\S]*<textarea[^>]*data-ghx-f="guidance"[^>]* disabled /, '10: the form cannot be typed in while it is being saved');
  ok('review 7 to 10: the tile\'s rest row, the locked tile, the open row, the busy form');
}

// ---------- Review #5871 ----------
{ // 1. The row a link opened is kept only while it is the open one: dismissed, handed off or answered on GitHub, it does not come back
  const linked = card({ thread_id: '200' });
  // New's own rows never hold thread 200 (it is further down, or it has left); the thread itself can be asked for.
  const mk = async (o = {}) => { const st = { there: true, more: false };
    const w = await loaded({ undo: 0, items: [card(), linked], inbox: { enabled: true, new_count: 2, seq: 42, poll_status: 'ok' }, answer: (m, u, b) => m === 'GET' && u.includes('thread_id=') ? { status: 200, body: { items: st.there ? [linked] : [], seq: st.w ? st.w.ctx.SNAP.github_inbox.seq : 42, more: false } }
      : m === 'GET' && u.includes('view=new') ? { status: 200, body: { items: [card()], seq: st.w ? st.w.ctx.SNAP.github_inbox.seq : 42, more: st.more } }
      : m === 'POST' && u.endsWith('/action') ? { status: 200, body: { ok: true, mail_id: 9, item: Object.assign({}, linked, { is_new: false, action_state: 'dispatched:' + b.action }) } } : null, ...o });
    w.st = st; st.w = w; w.ghxOpenLink('200'); await tick(); await tick(); await tick();
    assert.deepEqual([w.GHX.view, w.GHX.open, w.ghxShown('new')[0].thread_id], ['new', '200', '200'], 'a row beyond the first rows still opens from a link');
    return w; };
  const again = async (w) => { w.ctx.SNAP.github_inbox.seq += 2; w.ghxSync(); await tick(); await tick(); await tick(); return w.ghxShown('new').map(it => it.thread_id); };
  let w = await mk(); w.dismiss('200'); await tick(); w.st.there = false;
  assert.deepEqual(await again(w), ['101'], 'link, dismiss, read again: it stays gone');
  assert.ok(!w.GHX.lists.new.items.some(it => it.thread_id === '200') && !/data-row="200"/.test(w.ghxTileHtml()), 'and it is not on the Now tile');
  w = await mk(); await w.send('200', 'fix', '');
  assert.deepEqual(await again(w), ['101'], 'link, Fix, read again: it stays gone');
  w = await mk(); w.st.there = false;   // answered on GitHub: the whole list comes without it
  assert.deepEqual([await again(w), w.GHX.open, w.GHX.one], [['101'], null, null], 'link, a reply on GitHub, read again: the whole newer list wins and the row closes');
  w = await mk(); w.st.there = false; w.st.more = true;   // the same when the list is only its first rows: the thread is asked for again
  assert.deepEqual([await again(w), w.GHX.open], [['101'], null], 'a list that is only its first rows: the thread is asked for again, and goes');
  w = await mk(); w.st.more = true;
  assert.deepEqual(await again(w), ['200', '101'], 'still there and still open: it stays on top');
  w.GHX_ACT['ghx-open']({ id: '200' });
  assert.deepEqual([w.ghxShown('new').map(it => it.thread_id), w.GHX.one], [['101'], null], 'collapsed: it is an item like any other again');
  ok('review 5871-1: a row opened by a link does not come back after dismiss, hand-off or a reply on GitHub');
}
{ // 2 to 5, and the two small wordings
  const handed = card({ is_new: false, action_state: 'dispatched:fix' });
  let w = await loaded({ items: [card({ thread_id: '102' }), handed], inbox: { enabled: true, new_count: 1, seq: 42, poll_status: 'ok' } });
  w.GHX.lists.new.items.push(handed); w.GHX.view = 'dispatched'; await w.ghxLoad('dispatched', false);
  w.dismiss('101'); assert.equal(w.ghxCount(), 1, '2: an item that was no longer counted is not taken off the number while Undo is open');
  w.ctx.SNAP.github_inbox.poll_status = 'rate_limited'; assert.match(w.ghxPollHtml(), /GitHub asked for a pause/, '3: a pause GitHub asked for is said');
  const pr = card({ kind: 'inbound_pr' });
  w = await loaded({ items: [pr] }); w.press('101', 'land'); w.GHX.open = '101';
  assert.ok(!/<input[^>]*data-ghx-note[^>]* disabled/.test(w.ghxRowHtml(w.GHX.lists.new.items[0])));
  w.GHX.lists.new.items[0] = Object.assign({}, pr, { latest_ext_revision: 'newer' });
  assert.match(w.ghxRowHtml(w.GHX.lists.new.items[0]), /<input[^>]*data-ghx-note[^>]* disabled>/, '4: the note box is closed with the button when the thread has changed');
  const key = w.listeners.keydown.at(-1), ev = (disabled) => ({ key: 'Enter', preventDefault() {}, target: { disabled, matches: (q) => q === '[data-ghx-note]', blur() {} } });
  key(ev(true)); await tick(); assert.equal(w.posts.length, 0, '4: Enter in a closed note box sends nothing');
  w = await loaded({ items: [card()] }); w.dismiss('101'); const t = w.toasts.at(-1); w.ctx.document.hidden = true; w.listeners.visibilitychange.forEach(fn => fn()); await tick();
  t.onAction(); assert.deepEqual([w.posts.length, w.toasts.at(-1).text, w.ghxShown('new').length], [1, 'It was already dismissed.', 0], '5: Undo after it was sent does not say "Not dismissed."');
  w = await loaded({ items: [card({ subject_title: '', summary: { status: 'fallback', headline: 'Could you add a test', bullets: [] } }), card({ thread_id: '2', summary: { status: 'failed', headline: 'T', bullets: ['words'] } })] });
  assert.match(w.ghxRowHtml(w.GHX.lists.new.items[0]), /No summary yet: this is the start of the comment/);
  w.GHX.open = '2'; assert.match(w.ghxRowHtml(w.GHX.lists.new.items[1]), /<ul class="ghx-bul quote">/, 'the comment\'s own words are set as a quote');
  ok('review 5871-2 to 5: the count under Undo, the pause, the closed note box, Undo after sending; quote and wording');
}

// ---------- Review #5884 ----------
{ // I1: Per-thread failure warning is visible when poll_status === 'ok' && poll_error is non-empty,
  // never claims GitHub failed, escapes HTML, and disappears cleanly once recovered.
  const warnMsg = '6 threads could not be read (e.g. HTTP 500 <script>x</script>); retrying with backoff';
  const lastOk = new Date(Date.now() - 60_000).toISOString();
  const w = await loaded({
    inbox: {
      enabled: true, new_count: 1, seq: 42, poll_status: 'ok',
      poll_error: warnMsg, last_success_at: lastOk, rules_enabled_count: 0,
    },
  });
  const pollHtml = w.ghxPollHtml();
  assert.match(pollHtml, /GitHub was read /, 'poll_status=ok still reports when GitHub was read');
  assert.ok(!pollHtml.includes('The last check of GitHub failed'), 'must never say global GitHub check failed while poll_status=ok');
  assert.match(
    pollHtml,
    /<span class="ghx-warn" role="status">6 threads could not be read \(e\.g\. HTTP 500 &lt;script&gt;x&lt;\/script&gt;\); retrying with backoff<\/span>/,
    'warning renders in amber .ghx-warn tone with HTML escaped'
  );
  const tileHtml = w.ghxTileHtml();
  assert.match(
    tileHtml,
    /<div class="ghx-line warn" role="status"><span class="clamp2">6 threads could not be read \(e\.g\. HTTP 500 &lt;script&gt;x&lt;\/script&gt;\); retrying with backoff<\/span><\/div>/,
    'Now tile also surfaces per-thread failure warning while poll_status=ok'
  );

  // Recovery: clearing poll_error removes both warning elements cleanly.
  w.ctx.SNAP.github_inbox.poll_error = null;
  const recoveredPoll = w.ghxPollHtml();
  assert.match(recoveredPoll, /GitHub was read /);
  assert.ok(!recoveredPoll.includes('ghx-warn'), 'warning clears from footer once recovered');
  assert.ok(!w.ghxTileHtml().includes('ghx-line warn'), 'warning clears from Now tile once recovered');

  // Contrast: global poll_status === 'error' still reports global failure.
  w.ctx.SNAP.github_inbox.poll_status = 'error';
  w.ctx.SNAP.github_inbox.poll_error = 'HTTP 500 on /notifications';
  const errPoll = w.ghxPollHtml();
  assert.match(errPoll, /The last check of GitHub failed \(HTTP 500 on \/notifications\)/);
  assert.ok(!errPoll.includes('ghx-warn'));
  ok('review 5884-I1: poll_status=ok surfaces per-thread poll_error warning in footer & Now tile and clears on recovery');
}
console.log(`Dashboard GitHub inbox: all ${n} checks passed`);
