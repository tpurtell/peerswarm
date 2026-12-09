// Global work search and the separate Swarm session entry points: ordinary example records only.
import assert from 'node:assert/strict';
import { readFileSync } from 'node:fs';
import vm from 'node:vm';
const page = readFileSync(new URL('../src/dashboard.html', import.meta.url), 'utf8');
const a = page.indexOf('// ---------- Search: project records'), b = page.indexOf('// ---------- Messages:', a);
assert.ok(a >= 0 && b > a);
const elements = new Map(), rendered = new Map(), calls = [], deferred = [], toasts = [];
const el = (id) => {
  if (!elements.has(id)) elements.set(id, { textContent: '', value: '', placeholder: '', focus() {} });
  return elements.get(id);
};
let paneEnumerations = 0, timerId = 0;
const timers = new Map(), openedItems = [];
const t = '2026-01-02T10:00:00Z';
const ctx = {
  SNAP: {
    capabilities: ['search', 'session'], peers: [{ id: 'codex' }, { id: 'agy' }],
    items: [{ id: 12, owner_peer: 'codex', title: 'Example project', updated_at: t }],
    operator_asks: [{ id: 14, from_peer: 'agy', subject: 'Example decision', created_at: t }],
    mail: [{ id: 16, from_peer: 'agy', to_peer: 'codex', subject: 'Example mail', created_at: t }],
    jobs: [{ id: 18, peer_id: 'codex', name: 'Example gate', started_at: t }],
    subagents: [{ id: 20, peer_id: 'agy', name: 'Example reviewer', started_at: t }],
    events: [{ id: 22, actor: 'agy', kind: 'item', summary: 'Example milestone progress', created_at: t }],
  },
  PANES: new Proxy({ codex: { plain_content: 'Example terminal tail', updated_at: t } }, { ownKeys(target) { paneEnumerations++; return Reflect.ownKeys(target); } }),
  $: el, openSheet() {}, put: (id, html) => rendered.set(id, html),
  cap: (name) => ctx.SNAP?.capabilities.includes(name) || false,
  ms2: Date.parse, clock: (s) => s, ago: (s) => s,
  esc: (s) => String(s ?? '').replace(/[&<>"]/g, c => ({ '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;' }[c])),
  sorted: (_list, rows) => rows.slice(), sortChip: () => '', pvar: () => '#fff', tag: (s) => s, pn: (s) => s, CHEV: '',
  api: (url) => { calls.push(url); return new Promise((resolve, reject) => { resolve.reject = reject; deferred.push(resolve); }); },
  toast: (message) => toasts.push(message),
  URLSearchParams, setTimeout: (fn, delay) => { const id = ++timerId; timers.set(id, { fn, delay }); return id; },
  clearTimeout: id => timers.delete(id), window: {}, openItem: id => openedItems.push(id),
};
vm.createContext(ctx);
vm.runInContext('let SEARCH_T = 0;\n' + page.slice(a, b) + '\nObject.assign(globalThis, { SEARCH, openSearch, openSessionSearch, searchInputChanged, runSearch });', ctx);
// Execute the real scope/button actions and contextual fallback entry points.
const action = (key) => {
  const match = page.match(new RegExp('^\\s*' + key + '\\(([^)]*)\\)\\s*\\{([^}]+)\\}', 'm'));
  assert.ok(match, key);
  return vm.runInContext('(function(' + match[1] + ') {' + match[2] + '})', ctx);
};
const scope = action("'search-scope'"), sessionButton = action("'sess-search'");
const generalButton = action('search');
ctx.ACT = { 'item-page': action("'item-page'") };
const hStart = page.indexOf('  hit(d) {'), hEnd = page.indexOf('\n  },\n};', hStart);
assert.ok(hStart >= 0 && hEnd > hStart);
const hitAction = vm.runInContext('(function(d) {' + page.slice(hStart + '  hit(d) {'.length, hEnd) + '})', ctx);
const fireTimer = () => {
  assert.equal(timers.size, 1);
  const [id, timer] = [...timers][0]; timers.delete(id); timer.fn();
};

vm.runInContext(page.slice(page.indexOf('function openThread(tid)'), page.indexOf('function openRef(type, id)')), ctx);
const ids = () => [...ctx.SEARCH.hits].map(h => h.nav.id).sort((a, b) => String(a).localeCompare(String(b)));
const types = () => [...ctx.SEARCH.hits].map(h => h.type);
const flush = async () => { for (let i = 0; i < 12; i++) await Promise.resolve(); };
const reply = (id, more = false, peer = 'codex') => ({
  ok: true, status: 200,
  json: async () => ({ hits: [{ event: { kind: 'message', peer, ts: t, role: 'assistant', id, text: 'Example session entry' } }],
    next_before: more ? 'page-2' : null, has_more: more, total_estimate: more ? 2 : 1 }),
});

// The session capability no longer makes global search enumerate the server index or terminal tails.
ctx.openSearch('Example');
assert.deepEqual(ids(), [12, 14, 16, 18, 20, undefined]);
const eventNav = ctx.SEARCH.hits.find(h => h.type === 'event').nav;
assert.deepEqual({ ...eventNav }, { act: 'go', tab: 'swarm', seg: 'events' });
assert.deepEqual(types().sort(), ['ask', 'event', 'item', 'job', 'mail', 'subagent']);
assert.equal(calls.length, 0);
assert.equal(paneEnumerations, 0);
assert.equal(el('searchTitle').textContent, 'Search work');
assert.equal(el('searchInput').placeholder, 'Search items, mail, jobs…');
assert.ok(rendered.get('searchResults').includes('Search sessions from Swarm.'));
assert.equal(ctx.SEARCH.more, false);

// Exact item numbers, even a single digit, select the item itself rather than text matches.
ctx.SNAP.items.push({ id: 7, owner_peer: 'codex', title: 'One digit', updated_at: t });
ctx.SNAP.items.push({ id: 112, owner_peer: 'agy', title: 'Related item 12', updated_at: t });
for (const q of ['12', '#12', 'item #12', 'Item 012']) {
  ctx.openSearch(q, 'all');
  assert.deepEqual(ids(), [12]);
  assert.deepEqual(types(), ['item']);
  assert.deepEqual({ ...ctx.SEARCH.hits[0].nav }, { act: 'item-page', id: 12 });
  assert.ok(rendered.get('searchResults').includes('#12 Example project'));
}
ctx.openSearch('7');
assert.deepEqual(ids(), [7]);
scope({ peer: 'agy' });
assert.deepEqual(ids(), [], 'a known item outside the peer scope is not fetched again');
assert.equal(calls.length, 0);
ctx.openSearch('12', 'all');

// An older item is looked up once via the existing PM endpoint, not the session index.
ctx.SNAP.capabilities.push('item.detail');
const oldItem = { id: 103, owner_peer: 'agy', title: 'Archived project', body: 'Earlier work summary', updated_at: t };
const itemReply = (item) => ({ ok: true, status: 200, json: async () => item });
// Typing prefixes does not fetch expensive detail until the longer debounce settles.
for (const q of ['1', '10', '103']) {
  ctx.searchInputChanged(q);
  assert.equal(timers.size, 1);
  assert.equal([...timers.values()][0].delay, 500);
  assert.equal(calls.length, 0);
}
fireTimer();
assert.equal(calls.pop(), '/api/item?id=103');
assert.equal(ctx.SEARCH.busy, true);
deferred.shift()(itemReply(oldItem)); await flush();
assert.deepEqual(ids(), [103]);
assert.equal(ctx.SEARCH.hits[0].nav.act, 'item-page');
hitAction({ i: 0 });
assert.deepEqual(openedItems, [103], 'the actual hit dispatcher opens the full item page');
assert.ok(rendered.get('searchResults').includes('#103 Archived project'));
assert.equal(ctx.SEARCH.busy, false);
scope({ peer: 'codex' });
assert.equal(calls.pop(), '/api/item?id=103');
deferred.shift()(itemReply(oldItem)); await flush();
assert.deepEqual(ids(), []);
assert.equal(ctx.SEARCH.note, 'Item #103 belongs to a different peer.');
assert.equal(ctx.SEARCH.busy, false);
ctx.openSearch('#103', 'agy');
assert.equal(calls.pop(), '/api/item?id=103');
deferred.shift()(itemReply(oldItem)); await flush();
assert.deepEqual(ids(), [103]);

// Ordinary missing and unavailable items finish the lookup without switching modes.
ctx.openSearch('104', 'all');
assert.equal(calls.pop(), '/api/item?id=104');
deferred.shift()({ ok: false, status: 404 }); await flush();
assert.deepEqual(ids(), []);
assert.equal(ctx.SEARCH.busy, false);
assert.ok(rendered.get('searchResults').includes('No match.'));
assert.equal(ctx.SEARCH.note, 'No item #104.');
ctx.openSearch('105', 'all');
assert.equal(calls.pop(), '/api/item?id=105');
deferred.shift()({ ok: false, status: 500 }); await flush();
assert.equal(ctx.SEARCH.note, 'Item lookup: HTTP 500');
assert.equal(ctx.SEARCH.busy, false);

// A later ordinary work query owns the presentation, even if the item lookup completes later.
ctx.openSearch('103', 'all');
assert.equal(calls.pop(), '/api/item?id=103');
ctx.openSearch('12');
const currentItemHtml = rendered.get('searchResults');
deferred.shift()(itemReply(oldItem)); await flush();
assert.deepEqual(ids(), [12]);
assert.equal(rendered.get('searchResults'), currentItemHtml);
assert.equal(ctx.SEARCH.busy, false);
// A stale ordinary miss cannot replace the newer result or note.
ctx.openSearch('104', 'all'); calls.pop();
ctx.openSearch('12');
const latestHtml = rendered.get('searchResults'), latestNote = ctx.SEARCH.note;
deferred.shift()({ ok: false, status: 404 }); await flush();
assert.equal(ctx.SEARCH.note, latestNote);
assert.equal(rendered.get('searchResults'), latestHtml);
// An explicit search (Enter) consumes the pending input debounce instead of sending twice.
ctx.searchInputChanged('103');
assert.equal(timers.size, 1);
const explicit = ctx.runSearch(false);
assert.equal(timers.size, 0);
assert.equal(calls.pop(), '/api/item?id=103');
deferred.shift()(itemReply(oldItem)); await explicit;
assert.deepEqual(ids(), [103]);
assert.equal(calls.length, 0);
ctx.SNAP.capabilities = ['search', 'session'];
ctx.openSearch('#103');
assert.deepEqual(ids(), []);
assert.equal(calls.length, 0);
assert.equal(paneEnumerations, 0);
ctx.SNAP.items.splice(-2, 2); // restore the original fixtures for the text-search checks

// Existing body, command and brief matching stays case-insensitive.
ctx.SNAP.items.push({ id: 24, owner_peer: 'codex', title: 'Item details', body: 'Extended detail phrase', updated_at: '2026-01-02T11:00:00Z' });
ctx.SNAP.operator_asks.push({ id: 26, from_peer: 'agy', subject: 'Ask details', body: 'Extended detail phrase', created_at: t });
ctx.SNAP.mail.push({ id: 28, from_peer: 'agy', to_peer: 'codex', subject: 'Mail details', body: 'Extended detail phrase', created_at: t });
ctx.SNAP.jobs.push({ id: 30, peer_id: 'codex', name: 'Job details', command: 'Extended detail phrase', started_at: t });
ctx.SNAP.subagents.push({ id: 32, peer_id: 'agy', name: 'Brief details', brief: 'Extended detail phrase', started_at: t });
ctx.openSearch('DETAIL PHRASE');
assert.deepEqual(ids(), [24, 26, 28, 30, 32]);
assert.equal(ctx.SEARCH.hits[0].nav.id, 24, 'recent work first');
assert.ok(rendered.get('searchResults').includes('<mark>detail phrase</mark>'));
assert.equal(calls.length, 0);
assert.equal(paneEnumerations, 0);
ctx.openSearch('Example');

// Existing coordinator scope, matching, and no-session fallback are preserved.
scope({ peer: 'codex' });
assert.equal(ctx.SEARCH.mode, 'work');
assert.deepEqual(types().sort(), ['item', 'job', 'mail']);
ctx.SNAP.capabilities = [];
scope({ peer: 'all' });
assert.equal(ctx.SEARCH.mode, 'work');
assert.equal(types().length, 6);
assert.equal(calls.length, 0);
assert.equal(paneEnumerations, 0);
ctx.SNAP.capabilities = ['search', 'session'];

// Swarm's session search still uses the same indexed endpoint, coordinator scope, hit navigation and paging.
ctx.PEER_OPEN = 'codex'; el('sessSearch').value = 'Example';
sessionButton();
assert.equal(el('searchTitle').textContent, 'Search sessions');
assert.equal(el('searchInput').placeholder, 'Search sessions…');
assert.equal(calls.pop(), '/api/search?q=Example&peer=codex&limit=30');
deferred.shift()(reply('event-1', true)); await flush();
assert.equal(ctx.SEARCH.hits[0].nav.act, 'sess-hit');
assert.equal(ctx.SEARCH.hits[0].nav.peer, 'codex');
assert.equal(ctx.SEARCH.next, 'page-2');
assert.equal(ctx.SEARCH.more, true);
const more = ctx.runSearch(true);
assert.equal(calls.pop(), '/api/search?q=Example&peer=codex&limit=30&before=page-2');
deferred.shift()(reply('event-2')); await more;
assert.deepEqual(ids(), ['event-1', 'event-2']);

// A scope action keeps the mode and issues the corresponding fresh indexed request.
scope({ peer: 'agy' });
assert.equal(ctx.SEARCH.mode, 'session');
assert.equal(calls.pop(), '/api/search?q=Example&peer=agy&limit=30');
deferred.shift()(reply('event-4', true, 'agy')); await flush();
assert.deepEqual(ids(), ['event-4']);
assert.equal(ctx.SEARCH.hits[0].nav.peer, 'agy');

// Ordinary failed pagination keeps the loaded page; a failed fresh query reports the error.
const rejectedMore = ctx.runSearch(true);
assert.equal(calls.pop(), '/api/search?q=Example&peer=agy&limit=30&before=page-2');
deferred.shift().reject(new Error('Example network failure')); await rejectedMore;
assert.deepEqual(ids(), ['event-4']);
assert.equal(ctx.SEARCH.note, 'Example network failure');
assert.equal(ctx.SEARCH.busy, false);
assert.equal(ctx.SEARCH.more, true);
assert.equal(ctx.SEARCH.next, 'page-2');
ctx.openSessionSearch('Different example', 'agy');
assert.equal(calls.pop(), '/api/search?q=Different+example&peer=agy&limit=30');
deferred.shift()({ ok: false, status: 500 }); await flush();
assert.deepEqual(ids(), []);
assert.equal(ctx.SEARCH.note, 'search: HTTP 500');
assert.equal(ctx.SEARCH.busy, false);
assert.equal(ctx.SEARCH.more, false);
assert.equal(ctx.SEARCH.next, null);

// A blank same-mode query clears the prior results and pending request presentation.
ctx.openSessionSearch('Example', 'codex');
calls.pop(); deferred.shift()(reply('event-5', true)); await flush();
assert.deepEqual(ids(), ['event-5']);
el('sessSearch').value = '  '; sessionButton();
assert.deepEqual(ids(), []);
assert.equal(ctx.SEARCH.note, '');
assert.equal(ctx.SEARCH.busy, false);
assert.equal(ctx.SEARCH.more, false);
assert.equal(ctx.SEARCH.next, null);
assert.equal(calls.length, 0);
assert.ok(rendered.get('searchResults').includes('Type to search sessions'));
ctx.openSessionSearch('Another example', 'codex');
calls.pop();
el('sessSearch').value = ''; sessionButton();
const emptyResults = rendered.get('searchResults');
deferred.shift()(reply('event-8', true)); await flush();
assert.deepEqual(ids(), []);
assert.equal(ctx.SEARCH.note, '');
assert.equal(ctx.SEARCH.busy, false);
assert.equal(ctx.SEARCH.more, false);
assert.equal(rendered.get('searchResults'), emptyResults);


// A number typed into Swarm search still means session text, not an item lookup.
ctx.openSessionSearch('12', 'codex');
assert.equal(calls.pop(), '/api/search?q=12&peer=codex&limit=30');
deferred.shift()(reply('numeric-session')); await flush();
assert.deepEqual(ids(), ['numeric-session']);

// Global and session search are independent: switching discards older session result presentation.
ctx.openSessionSearch('Example', 'codex');
assert.equal(calls.pop(), '/api/search?q=Example&peer=codex&limit=30');
generalButton();
assert.equal(ctx.SEARCH.mode, 'work');
assert.equal(ctx.SEARCH.q, '');
ctx.openSearch('Example');
assert.equal(ctx.SEARCH.peer, 'all');
assert.deepEqual(types().sort(), ['ask', 'event', 'item', 'job', 'mail', 'subagent']);
const workNote = ctx.SEARCH.note, workResults = rendered.get('searchResults');
deferred.shift()(reply('event-3')); await flush();
assert.equal(ctx.SEARCH.note, workNote);
assert.equal(rendered.get('searchResults'), workResults);
assert.deepEqual(types().sort(), ['ask', 'event', 'item', 'job', 'mail', 'subagent']);
assert.equal(ctx.SEARCH.busy, false);
assert.equal(ctx.SEARCH.more, false);
assert.equal(ctx.SEARCH.next, null);
assert.equal(calls.length, 0);
assert.equal(paneEnumerations, 0);

// A failed old search must not change the now-current work presentation.
ctx.openSessionSearch('Example', 'codex'); calls.pop();
ctx.openSearch('Example');
deferred.shift().reject(new Error('Example network failure')); await flush();
assert.equal(ctx.SEARCH.note, workNote);
assert.equal(rendered.get('searchResults'), workResults);
assert.equal(ctx.SEARCH.busy, false);

// Contextual missing records search historical mentions rather than the snapshot just checked.
ctx.openThread('example-thread');
assert.equal(ctx.SEARCH.mode, 'session');
assert.equal(calls.pop(), '/api/search?q=example-thread&peer=all&limit=30');
deferred.shift()(reply('event-6')); await flush();
await ctx.lookupRef('review', 35);
assert.equal(calls.pop(), '/api/search?q=review+%2335&peer=all&limit=30');
assert.ok(toasts.at(-1).includes('Searching session history for references.'));
deferred.shift()(reply('event-7')); await flush();
ctx.openSearch('Example');
ctx.openSearch('');
assert.deepEqual(ids(), []);
assert.equal(ctx.SEARCH.note, '');
assert.equal(ctx.SEARCH.busy, false);

// On an older server, the explicit Swarm session entry keeps its previous local terminal-tail fallback.
ctx.SNAP.capabilities = [];
ctx.openSessionSearch('Example', 'codex');
assert.ok(types().includes('console'));
assert.ok(paneEnumerations > 0);
const seenPanes = paneEnumerations;
ctx.openSearch('Example');
assert.ok(!types().includes('console'));
assert.equal(paneEnumerations, seenPanes);
assert.equal(ctx.SEARCH.peer, 'all');
assert.equal(calls.length, 0);

// Both Swarm entry points opt into session mode; general search always chooses work mode.
assert.match(page, /else\s+if\s*\(ev\.key\s*===\s*'Enter'\s*&&\s*t\.id\s*===\s*'sessSearch'\)\s*\{\s*openSessionSearch\(/);
console.log('Dashboard global work and Swarm session search checks passed');
