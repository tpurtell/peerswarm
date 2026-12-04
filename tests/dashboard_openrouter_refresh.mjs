// Item #281: exercise the real refresh/render and snapshot ordering functions, without HTTP.
import assert from 'node:assert/strict';
import { readFileSync } from 'node:fs';
import vm from 'node:vm';

const page = readFileSync(new URL('../src/dashboard.html', import.meta.url), 'utf8');
function cut(a, b) {
  const start = page.indexOf(a), end = page.indexOf(b, start);
  assert.ok(start >= 0 && end > start);
  return page.slice(start, end);
}
const n = 'aaaaaaaaaaaa:', report = (cost, models = true) => ({
  models: models ? [{ model: 'vendor/model', cost_usd: cost, calls: 1 }] : [],
  total_24h_cost_usd: cost,
});
let wholeWrites = 0, button = null, live = false, populated = {}, empty = {}, unlocked = true;
const mkButton = html => {
  const attrs = {};
  for (const [, key, value] of html.matchAll(/(aria-[\w-]+)="([^"]*)"/g)) attrs[key] = value;
  return { attrs, setAttribute(k, v) { attrs[k] = v; }, removeAttribute(k) { delete attrs[k]; } };
};
const slot = {
  querySelector: sel => sel === 'button' ? button : null,
  set innerHTML(html) { button = html ? mkButton(html) : null; },
};
const scroll = { scrollLeft: 42 };
const nodes = Object.fromEntries(['.or-hdr-meta', '.or-meta', 'tbody', 'tfoot', '.card-b'].map(s => [s, { innerHTML: '', style: {} }]));
populated.querySelector = s => s === '.tbl-scroll' ? scroll : nodes[s];
empty.querySelector = s => nodes[s];
const el = { querySelector: s => s === '.or-refresh' ? slot : s === '.or-card-live' && live ? populated :
  s === '.or-card-empty' && !live && wholeWrites ? empty : null };
const render = (_id, html) => {
  wholeWrites++; live = html.includes('or-card-live');
  button = html.includes('data-act="openrouter-refresh"') ? mkButton(html) : null;
};
const posts = [], toasts = [];
const ctx = vm.createContext({
  SNAP: { snapshot_id: n + '1', budget: { openrouter_usage: report(1, false) }, capabilities: ['budget.openrouter_refresh'] },
  SNAP_FROM_CACHE: false, AUTH: { gen: 1 }, HTML_CACHE: {},
  cap: c => ctx.SNAP.capabilities.includes(c), isUnlocked: () => unlocked,
  authResultCurrent: g => g === ctx.AUTH.gen,
  $: id => id === 'budgetOpenRouterCard' ? el : null, put: render, putKeepScroll: render,
  patchSlot: (root, s, html) => { root.querySelector(s).innerHTML = html; },
  esc: s => s, fmtTinyUsd: x => '$' + x, fmtTok: String, agoWords: String,
  toast: (s, opt) => toasts.push([s, opt]),
  operatorPost: (path, payload, opts) => new Promise((ok, no) => posts.push({ path, payload, opts, ok, no })),
});
vm.runInContext([
  cut('let OR_REFRESH_BUSY = false;', 'function renderTab()'),
  cut('const OLD_RUNS = new Set();', 'function connectSse()'),
].join('\n'), ctx);
const run = s => vm.runInContext(s, ctx);
const renderSnap = () => run('renderOpenRouterUsage(SNAP.budget.openrouter_usage)');
const refresh = () => run('refreshOpenRouterUsage()');

// Empty state has an accessible button, a pending click spins, second tap sends no request;
// a live update of the empty state must not replace the button or card.
renderSnap();
assert.equal(button.attrs['aria-label'], 'Refresh OpenRouter usage');
const emptyButton = button;
let pending = refresh(); await refresh();
assert.equal(posts.length, 1);
assert.equal(posts[0].path, '/api/operator/openrouter-refresh');
assert.equal(posts[0].opts.once, true);
assert.equal(button.attrs['aria-busy'], 'true');
assert.equal(button.attrs['aria-disabled'], 'true');
renderSnap();
assert.equal(button, emptyButton);
assert.equal(wholeWrites, 1);

// Fresh result transitions into the populated state and clears busy, with no global redraw.
posts.shift().ok({ ok: true, snapshot_id: n + '2', openrouter_usage: report(2) });
await pending;
assert.equal(ctx.SNAP.budget.openrouter_usage.total_24h_cost_usd, 2);
assert.equal(ctx.SNAP.snapshot_id, n + '2');
assert.equal(button.attrs['aria-busy'], undefined);
assert.equal(wholeWrites, 2);
const liveButton = button;

// Already-populated refresh patches the table and preserves the existing button and scroll.
pending = refresh();
posts.shift().ok({ ok: true, snapshot_id: n + '3', openrouter_usage: report(3) });
await pending;
assert.equal(button, liveButton);
assert.equal(wholeWrites, 2);
assert.equal(scroll.scrollLeft, 42);
assert.match(nodes.tbody.innerHTML, /\$3/);

// Failure leaves the figures intact and permits another request.
pending = refresh();
posts.shift().no(Object.assign(new Error('Telemetry unavailable'), { status: 503 }));
await pending;
assert.equal(button.attrs['aria-busy'], undefined);
assert.equal(ctx.SNAP.budget.openrouter_usage.total_24h_cost_usd, 3);
assert.equal(toasts.at(-1)[1].error, true);

// A stream arriving during a refresh wins over a late edit reply; an older stream after an
// applied reply is rejected by the existing snapshot order guard.
pending = refresh();
ctx.SNAP.snapshot_id = n + '5';
ctx.SNAP.budget.openrouter_usage = report(5); renderSnap();
assert.equal(button.attrs['aria-busy'], 'true');
posts.shift().ok({ ok: true, snapshot_id: n + '4', openrouter_usage: report(4) });
await pending;
assert.equal(ctx.SNAP.budget.openrouter_usage.total_24h_cost_usd, 5);
assert.equal(run("isOlder({ snapshot_id: 'aaaaaaaaaaaa:2' }, 'aaaaaaaaaaaa')"), true);

// A late result from before a restart cannot replace the new server's figures.
pending = refresh();
ctx.SNAP.snapshot_id = 'bbbbbbbbbbbb:1';
ctx.SNAP.budget.openrouter_usage = report(6); renderSnap();
posts.shift().ok({ ok: true, snapshot_id: n + '6', openrouter_usage: report(0) });
await pending;
assert.equal(ctx.SNAP.budget.openrouter_usage.total_24h_cost_usd, 6);

// Partial readings still move the healthy endpoint forward, and the unavailable one is
// labeled with its own age rather than the new poll time; never-known credits are explicit.
pending = refresh();
posts.shift().ok({ ok: true, snapshot_id: 'bbbbbbbbbbbb:2', openrouter_usage: {
  ...report(7), snapshot_at: 'new-time', key_refreshed: true, credits_refreshed: false,
  byok_usage_daily_usd: 2, credits_remaining_usd: 4, credits_observed_at: 'old-time',
} });
await pending;
assert.match(nodes['.or-meta'].innerHTML, /OR daily BYOK \$2.*credits \$4 left.*credits last seen old-time \(not refreshed\).*polled new-time/);
assert.match(toasts.at(-1)[0], /partially refreshed: credits not refreshed/);
pending = refresh();
posts.shift().ok({ ok: true, snapshot_id: 'bbbbbbbbbbbb:3', openrouter_usage: {
  ...report(8), snapshot_at: 'later-time', key_refreshed: false, key_observed_at: 'new-time',
  byok_usage_daily_usd: 2, credits_refreshed: true, credits_remaining_usd: 3,
} });
await pending;
assert.match(nodes['.or-meta'].innerHTML, /key data last seen new-time \(not refreshed\).*credits \$3 left.*polled later-time/);
ctx.SNAP.budget.openrouter_usage = { ...report(8), snapshot_at: 'last-time', key_refreshed: true, credits_refreshed: false };
renderSnap();
assert.match(nodes['.or-meta'].innerHTML, /credits unavailable.*polled last-time/);
pending = refresh();
posts.shift().ok({ ok: true, snapshot_id: 'bbbbbbbbbbbb:4', openrouter_usage: {
  ...report(8), snapshot_at: 'last-time', key_refreshed: false, credits_refreshed: false,
} });
await pending;
assert.match(toasts.at(-1)[0], /refresh incomplete: neither reading refreshed/);
assert.equal(toasts.at(-1)[1].error, true);

// A server without the write capability or a locked user cannot activate this route.
ctx.SNAP.capabilities = []; renderSnap(); assert.equal(button, null); await refresh();
ctx.SNAP.capabilities = ['budget.openrouter_refresh']; unlocked = false; renderSnap();
assert.equal(button, null); await refresh(); assert.equal(posts.length, 0);
unlocked = true; renderSnap(); assert.ok(button);
pending = refresh(); ctx.AUTH.gen++; unlocked = false;
// Old reply :2 arrives after :4 and the sign-in changed; neither the figures nor auth
// state of the new session may be overwritten by this request.
posts.shift().ok({ ok: true, snapshot_id: 'bbbbbbbbbbbb:2', openrouter_usage: report(0) });
await pending;
assert.equal(ctx.SNAP.budget.openrouter_usage.total_24h_cost_usd, 8);
assert.equal(button, null);
console.log('OpenRouter refresh: empty/live, guarded auth, dedup, failure and snapshot ordering passed');
