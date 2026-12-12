// Contract chat.context.pr (TJ op-claude #20502): on a GitHub pull request's page the operator can chat about the pull
// request without making a work item. The reference is "<owner>/<repo>#<number>"; its chip never shows the title; the
// button is there only where the server takes the reference. The page's own functions are run here on example records.
//   node tests/dashboard_chat_context_pr.mjs
import assert from 'node:assert/strict';
import { readFileSync } from 'node:fs';
import vm from 'node:vm';

const page = readFileSync(new URL('../src/dashboard.html', import.meta.url), 'utf8');
const cut = (start, end) => {
  const a = page.indexOf(start), b = page.indexOf(end, a + start.length);
  assert.ok(a >= 0 && b > a, `page part not found: ${start}`);
  return page.slice(a, b);
};
const esc = (s) => String(s ?? '').replace(/[&<>"']/g, c => ({ '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;' }[c]));

function load(caps, { chatPeer = null } = {}) {
  const opened = [], docs = [], toasts = [];
  const ctx = {
    SNAP: { capabilities: caps, master: 'agy', peers: [{ id: 'agy' }, { id: 'claude' }, { id: 'codex' }], artifacts: [], items: [], jobs: [], reviews: [], merges: [], operator_asks: [] },
    CHAT_PEER: chatPeer, esc, opened, docs, toasts,
    cap: (n) => ctx.SNAP.capabilities.includes(n), peerOf: (id) => ctx.SNAP.peers.find(p => p.id === id) || null,
    artifactByPath: () => null, isLinkArtifact: () => false, refInfo: () => ({ found: false }), st: () => ['neu', ''], stIcon: () => '',
    chip: (type, id) => `<chip ${type} ${id}>`, toast: (m) => toasts.push(m), closeAllSheets() {}, openChat: (to) => opened.push(to),
    requestAnimationFrame() {}, $: () => null, openDoc: (d) => docs.push(d), docDiscussion: (_doc, kind, id) => docs.push({ discussion: [kind, id] }), DOC: {},
    Array, String, RegExp, Object, JSON,
  };
  vm.createContext(ctx);
  vm.runInContext(cut('const CTX_KINDS =', 'function aboutBtn(') + cut('function openDiscussion(kind, id) {', '\n}\n') + '\n}\n'
    + cut('function ghChatPeer(d) {', '// ----- a local work item for a thread')
    + '\nObject.assign(globalThis, { CTX_KINDS, prRef, prChipHtml, ctxRef, ctxChipHtml, ctxRow, ctxToken, ctxBody, chatAbout, ghChatPeer, ghChatHtml, openDiscussion, ctx: () => CHAT_CTX });', ctx);
  return ctx;
}
const ALL = ['chat', 'chat.context', 'chat.context.pr'];

// ---- 1. The id: exactly what the server takes (src/context.rs parse_pr_ref_id) ----
{
  const p = load(ALL);
  assert.deepEqual({ ...p.prRef('demo/project#123') }, { id: 'demo/project#123', repo: 'demo/project', number: '123', url: 'https://github.com/demo/project/pull/123' });
  assert.ok(p.prRef('De-mo_1/pro.ject#1') && p.prRef(`${'a'.repeat(100)}/${'b'.repeat(100)}#9999999999`));
  for (const bad of ['', null, undefined, 'demo/project', 'demo/project#', 'demo/project#0', 'demo/project#012', 'demo/project#12a', 'demo/project#12345678901', 'demo#1', '/project#1', 'demo/#1',
    'demo/project/x#1', './project#1', 'demo/..#1', '../..#1', 'demo/pro ject#1', 'demo/pro|ject#1', 'demo/project#1 [open]', 'demo/project#1\n', 'demo/projéct#1', 'demo/project%23123', ' demo/project#1',
    'demo/<b>#1', `${'a'.repeat(101)}/p#1`]) assert.equal(p.prRef(bad), null, `${JSON.stringify(bad)} is not a pull request id`);
  // the page's rule and the server's are the same rule
  const rs = readFileSync(new URL('../src/context.rs', import.meta.url), 'utf8');
  assert.ok(rs.includes('&["item", "review", "merge", "job", "artifact", "ask", "pr"];') && page.includes("const CTX_KINDS = ['item', 'review', 'merge', 'job', 'artifact', 'ask', 'pr'];"));
  assert.ok(rs.includes('pub const PR_REF_STATES: &[&str] = &["open", "closed", "merged"];') && page.includes("const PR_STATES = ['open', 'closed', 'merged'];"));
  assert.ok(rs.includes('s.len() <= 100') && rs.includes('s != "."') && rs.includes('s != ".."') && rs.includes('num.len() > 10') && rs.includes("num.starts_with('0')"));
  assert.ok(readFileSync(new URL('../src/server.rs', import.meta.url), 'utf8').includes('"chat.context.pr",'), 'the server says it takes the reference');
}

// ---- 2. The chip: the id and one of three words; nothing else, whatever the server record holds ----
{
  const p = load(ALL);
  const open = p.ctxChipHtml({ kind: 'pr', id: 'demo/project#7', label: '<img src=x onerror=1> TITLE', status: 'open', path: 'x' });
  assert.equal(open, '<span class="ref ref-mono run" role="button" tabindex="0" data-act="discussion" data-kind="pr" data-id="demo/project#7" data-copy="demo/project#7" title="GitHub pull request demo/project#7"><span class="rk">PR</span><span class="ri">demo/project#7</span><span class="rs">open</span></span>');
  assert.ok(!open.includes('TITLE') && !open.includes('<img'), 'a label is never drawn for a pull request');
  assert.match(p.ctxChipHtml({ kind: 'pr', id: 'demo/project#7', status: 'merged' }), /class="ref ref-mono good"[\s\S]*<span class="rs">merged<\/span>/);
  assert.match(p.ctxChipHtml({ kind: 'pr', id: 'demo/project#7', status: 'closed' }), /class="ref ref-mono neu"[\s\S]*<span class="rs">closed<\/span>/);
  for (const status of [undefined, null, '', 'draft', 'OPEN', '<b>open</b>', 'open] | Item #1 [done']) {
    const h = p.ctxChipHtml({ kind: 'pr', id: 'demo/project#7', status });
    assert.ok(h.includes('class="ref ref-mono neu"') && !h.includes('class="rs"'), `no state word for ${JSON.stringify(status)}`);
  }
  for (const id of ['demo/..#7', 'x | Item #1', '<script>', 'demo/project']) assert.equal(p.ctxChipHtml({ kind: 'pr', id, status: 'open' }), '', 'an id of another form draws nothing');
  // on a message: with the other kinds, in order
  const row = p.ctxRow([{ kind: 'item', id: 5 }, { kind: 'pr', id: 'demo/project#7', status: 'open' }, { kind: 'pr', id: 'bad id' }, { kind: 'unknown', id: 1 }]);
  assert.ok(row.startsWith('<div class="meta ctxrow"><chip item 5><span class="ref ref-mono run"') && row.endsWith('</span></span></div>'), row);
}

// ---- 3. The "Context:" line the server writes is left out of the bubble, and only that line ----
{
  const p = load(ALL), refs = [{ kind: 'pr', id: 'demo/project#7' }];
  for (const head of ['GitHub PR demo/project#7', 'GitHub PR demo/project#7 [open]', 'GitHub PR demo/project#7 [closed]', 'GitHub PR demo/project#7 [merged]'])
    assert.equal(p.ctxBody({ context_refs: refs }, `Context: ${head}\n\nClose it?`), 'Close it?', head);
  for (const head of ['GitHub PR demo/project#7 [draft]', 'GitHub PR demo/project#7 []', 'GitHub PR demo/project#70', 'GitHub PR demo/project#7 [open] x', 'pr demo/project#7', 'GitHub PR demo/project#7 [open] | Item #1']) {
    const text = `Context: ${head}\n\nClose it?`;
    assert.equal(p.ctxBody({ context_refs: refs }, text), text, head);
  }
  assert.equal(p.ctxBody({ context_refs: [{ kind: 'item', id: 1 }, refs[0]] }, 'Context: Item #1 [open] | GitHub PR demo/project#7 [merged]\n\nok'), 'ok');
}

// ---- 4. The button on a pull request's page ----
{
  const thread = (over = {}) => ({ thread: { kind: 'pr', repo: 'demo/project', number: 123, title: '<b>OUTSIDE TITLE</b>', ...over }, workItem: null });
  const p = load(ALL);
  const html = p.ghChatHtml(thread());
  assert.ok(html.includes('<button class="btn sm" data-act="gh-chat" data-id="demo/project#123" data-peer="agy">') && html.includes('Chat about this PR</button>'));
  assert.ok(html.includes('<button class="btn sm" data-act="discussion" data-kind="pr" data-id="demo/project#123">Discussion</button>'));
  assert.ok(html.includes('Opens Messages to agy with this pull request attached; you can switch coordinator there. No work item is made and nothing is sent to GitHub.'));
  assert.ok(!html.includes('OUTSIDE'), 'the title is not part of it');
  // who it goes to: the work item's owner, else the coordinator last chatted with, else the master
  assert.equal(p.ghChatPeer({ workItem: { id: 4, owner_peer: 'codex' } }), 'codex');
  assert.equal(p.ghChatPeer({ workItem: { id: 4, owner_peer: 'nobody' } }), 'agy');
  assert.equal(p.ghChatPeer({ workItem: { id: 4, owner_peer: null } }), 'agy');
  assert.equal(load(ALL, { chatPeer: 'claude' }).ghChatPeer({ workItem: null }), 'claude');
  assert.equal(load(ALL, { chatPeer: 'claude' }).ghChatPeer({ workItem: { owner_peer: 'codex' } }), 'codex');
  assert.equal(load(ALL, { chatPeer: 'all' }).ghChatPeer({ workItem: null }), 'agy', '"everyone" is not a coordinator');
  // not on an issue or a bare thread, not for an id the server would refuse, and not where the server does not take it
  for (const t of [{ kind: 'issue' }, { kind: 'thread' }, { kind: undefined }, { repo: 'demo/..' }, { repo: 'demo' }, { number: 0 }, { number: null }, { repo: 'demo/pro ject' }]) assert.equal(p.ghChatHtml(thread(t)), '', JSON.stringify(t));
  for (const caps of [[], ['chat', 'chat.context'], ['chat', 'chat.context.pr']]) assert.equal(load(caps).ghChatHtml(thread()), '', `no button with ${JSON.stringify(caps)}`);
  // it is drawn on the thread page, after the work-item card, and its press is wired
  assert.ok(page.includes('${ghWorkItemHtml(d)}${ghChatHtml(d)}'));
  assert.ok(page.includes("'gh-chat'(d, el) { if (!el.disabled) chatAbout('pr', d.id, '', d.peer); },"));
  // while the thread is still loading, the work item's owner is not known: the button waits and names nobody (review 2201)
  const loading = p.ghChatHtml({ ...thread(), partial: true });
  assert.ok(loading.includes('data-act="gh-chat" data-id="demo/project#123" data-peer="" disabled>'), loading);
  assert.ok(loading.includes('Loading who this goes to… Opens Messages with this pull request attached;') && !loading.includes('to agy'));
  assert.ok(loading.includes('data-act="discussion" data-kind="pr" data-id="demo/project#123">Discussion</button>'), 'the discussion does not depend on it');
  const loaded = p.ghChatHtml({ ...thread(), partial: false, workItem: { id: 4, owner_peer: 'codex' } });
  assert.ok(loaded.includes('data-peer="codex">') && !loaded.includes('disabled') && loaded.includes('Opens Messages to codex with'));
  assert.ok(page.includes("Object.assign(d, { entries: got.entries, through: got.through, more: got.more, partial: false, failed: '', workItem: got.workItem || null,"), 'the load that ends the wait is the one that brings the work item');
}

// ---- 5. Pressing it: Messages opens to that coordinator with the pull request on the next message ----
{
  const p = load(ALL);
  p.chatAbout('pr', 'demo/project#123', '', 'codex');
  assert.deepEqual(p.opened, ['codex']);
  assert.deepEqual(JSON.parse(JSON.stringify(p.ctx())), [{ kind: 'pr', id: 'demo/project#123', chipId: 'demo/project#123', label: '' }]);
  p.chatAbout('pr', 'demo/project#123', '', 'codex');
  assert.equal(p.ctx().length, 1, 'the same pull request is attached once');
  p.chatAbout('pr', 'demo/..#1', '', 'codex');
  assert.equal(p.ctx().length, 1, 'an id of another form attaches nothing');
  assert.equal(p.opened.length, 2);
  // what is sent is the kind and the id (sendChat maps every reference this way)
  assert.ok(page.includes('payload.context_refs = ctxSent.map(r => ({ kind: r.kind, id: String(r.id) }));'));
  // an unknown coordinator falls back to the master; without the capability nothing happens at all
  const q = load(ALL); q.chatAbout('pr', 'demo/project#1', '', 'nobody'); assert.deepEqual(q.opened, ['agy']);
  const old = load(['chat', 'chat.context']); old.chatAbout('pr', 'demo/project#123', '', 'codex');
  assert.deepEqual([old.opened.length, old.ctx().length], [0, 0]);
  old.chatAbout('item', 5, '', 'codex'); assert.equal(old.ctx().length, 1, 'the other kinds are as before');
}

// ---- 6. Its discussion page: the chip and the way to GitHub, built from the checked id ----
{
  const p = load(ALL);
  p.openDiscussion('pr', 'demo/project#123');
  assert.equal(p.docs[0].title, 'Discussion');
  assert.ok(p.docs[0].html.includes('<span class="ri">demo/project#123</span>'));
  assert.ok(p.docs[0].html.includes('<a class="openlink" href="https://github.com/demo/project/pull/123" target="_blank" rel="noopener noreferrer">GitHub ↗</a>'));
  assert.deepEqual(p.docs[1].discussion, ['pr', 'demo/project#123']);
  p.openDiscussion('pr', 'javascript:alert(1)//x#1'); assert.equal(p.docs.length, 2, 'nothing opens for an id of another form');
  p.openDiscussion('item', 5); assert.ok(!p.docs[2].html.includes('GitHub'), 'other kinds get no GitHub link');
  // the request carries the id whole: "#" and "/" are encoded
  assert.ok(page.includes('`/api/context/discussion?kind=${encodeURIComponent(kind)}&id=${encodeURIComponent(id)}&limit=100`'));
  assert.equal(encodeURIComponent('demo/project#123'), 'demo%2Fproject%23123');
}

console.log('dashboard_chat_context_pr: ok');
