// Global work search and the separate Swarm session entry points: ordinary example records only.
import assert from 'node:assert/strict';
import { readFileSync } from 'node:fs';
import vm from 'node:vm';
const page = readFileSync(new URL('../src/dashboard.html', import.meta.url), 'utf8');
const a = page.indexOf('// ---------- Search: project records'), b = page.indexOf('// ---------- Messages:', a);
assert.ok(a >= 0 && b > a);
const elements = new Map(), rendered = new Map(), calls = [], deferred = [];
const el = (id) => {
  if (!elements.has(id)) elements.set(id, { textContent: '', value: '', placeholder: '', focus() {} });
  return elements.get(id);
};
let paneEnumerations = 0;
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
  api: (url) => { calls.push(url); return new Promise(resolve => deferred.push(resolve)); },
  URLSearchParams, clearTimeout() {}, window: {},
};
vm.createContext(ctx);
vm.runInContext('let SEARCH_T = 0;\n' + page.slice(a, b) + '\nObject.assign(globalThis, { SEARCH, openSearch, openSessionSearch, runSearch });', ctx);
const ids = () => [...ctx.SEARCH.hits].map(h => h.nav.id).sort((a, b) => a - b);
const types = () => [...ctx.SEARCH.hits].map(h => h.type);
const flush = async () => { for (let i = 0; i < 12; i++) await Promise.resolve(); };
const reply = (id, more = false) => ({
  ok: true, status: 200,
  json: async () => ({ hits: [{ event: { kind: 'message', peer: 'codex', ts: t, role: 'assistant', id, text: 'Example session entry' } }],
    next_before: more ? 'page-2' : null, has_more: more, total_estimate: more ? 2 : 1 }),
});

// The session capability no longer makes global search enumerate the server index or terminal tails.
ctx.openSearch('Example');
assert.deepEqual(ids().filter(x => x != null), [12, 14, 16, 18, 20]);
assert.deepEqual(types().sort(), ['ask', 'event', 'item', 'job', 'mail', 'subagent']);
assert.equal(calls.length, 0);
assert.equal(paneEnumerations, 0);
assert.equal(el('searchTitle').textContent, 'Search work');
assert.equal(el('searchInput').placeholder, 'Search items, mail, jobs…');
assert.ok(rendered.get('searchResults').includes('Search sessions from Swarm.'));
assert.equal(ctx.SEARCH.more, false);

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
ctx.SEARCH.peer = 'codex'; await ctx.runSearch(false);
assert.deepEqual(types().sort(), ['item', 'job', 'mail']);
ctx.SNAP.capabilities = [];
ctx.SEARCH.peer = 'all'; await ctx.runSearch(false);
assert.equal(types().length, 6);
assert.equal(calls.length, 0);
assert.equal(paneEnumerations, 0);
ctx.SNAP.capabilities = ['search', 'session'];

// Swarm's session search still uses the same indexed endpoint, coordinator scope, hit navigation and paging.
ctx.openSessionSearch('Example', 'codex');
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

// Global and session search are independent: switching discards older session result presentation.
ctx.openSessionSearch('Example', 'codex');
assert.equal(calls.pop(), '/api/search?q=Example&peer=codex&limit=30');
ctx.openSearch('Example');
assert.equal(ctx.SEARCH.peer, 'all');
assert.deepEqual(types().sort(), ['ask', 'event', 'item', 'job', 'mail', 'subagent']);
deferred.shift()(reply('event-3')); await flush();
assert.deepEqual(types().sort(), ['ask', 'event', 'item', 'job', 'mail', 'subagent']);
assert.equal(ctx.SEARCH.busy, false);
assert.equal(ctx.SEARCH.more, false);
assert.equal(ctx.SEARCH.next, null);
assert.equal(calls.length, 0);
assert.equal(paneEnumerations, 0);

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
assert.match(page, /'sess-search'\(\) \{ openSessionSearch\(/);
assert.match(page, /t\.id === 'sessSearch'\) \{ openSessionSearch\(/);
assert.match(page, /search\(\) \{ openSearch\(\); \}/);
console.log('Dashboard global work and Swarm session search checks passed');
