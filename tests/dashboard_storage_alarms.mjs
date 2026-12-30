// Storage alarms on Home (#1664) in src/dashboard.html: the block at the top of Needs you and the quiet line at its foot.
// Runs the page's own storage code in node:vm with a stub snapshot and a stub server whose replies follow the contract
// (GET /api/storage-alerts). Covers: no capability (no request), off (nothing drawn), 404, unreadable and malformed answers
// (a missed read, never a vanished alarm), all healthy, low rows worst first, btrfs metadata, stale with a kept reason, unknown, an empty list, a server that stops
// answering, a read or a body that never ends, readings that grow old on screen (a tab looked at again after a long pause),
// healthy rows that contradict themselves, escaping, GiB rounding and the once-a-minute read.
import assert from 'node:assert/strict';
import { readFileSync } from 'node:fs';
import vm from 'node:vm';

const page = readFileSync(new URL('../src/dashboard.html', import.meta.url), 'utf8');
function cut(from, to) {
  const i = page.indexOf(from); assert.ok(i >= 0, `marker not found: ${from}`);
  const j = page.indexOf(to, i); assert.ok(j > i, `end marker not found: ${to}`);
  return page.slice(i, j);
}
const code = cut('// ---------- STORAGE ALARMS (#1664) ----------', '// ---------- /STORAGE ALARMS ----------')
  + '\nthis.app = { STORAGE, storageGib, storageRead, storageCounts, storageNeeds, STORAGE_EVERY_MS, STORAGE_WAIT_MS, STORAGE_STALE_MS };';

const GIB = 1073741824, T0 = Date.parse('2026-12-30T12:00:00Z');
const iso = (minAgo) => new Date(T0 - minAgo * 60000).toISOString();
const esc = (s) => String(s ?? '').replace(/[&<>"']/g, c => ({ '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;' }[c]));
const mount = (host, mnt, free, thr, state = 'healthy', x = {}) => ({ host, mount: mnt, free_bytes: free == null ? null : free * GIB, threshold_bytes: thr * GIB,
  observed_at: iso(1), state, reasons: [], metadata_percent: null, unallocated_bytes: null, ...x });
const answer = (mounts, x = {}) => ({ enabled: true, updated_at: iso(1), mounts, ...x });
function makeApp({ caps = ['storage.alerts', 'host.detail'] } = {}) {
  const html = {}, sent = [], timers = [];
  const hang = (signal) => new Promise((_, no) => signal.addEventListener('abort', () => no(new Error('aborted'))));   // ends only when given up
  const ctx = {
    html, sent, timers, now: 0, reply: { status: 200, body: answer([]) }, drawn: 0,
    SNAP: { capabilities: caps, host_telemetry: [{ host: 'raptor' }] }, SNAP_FROM_CACHE: false, CHEV: '<chev/>',
    document: { hidden: false }, isUnlocked: () => true,
    cap: (n) => ctx.SNAP.capabilities.includes(n), hostTabs: () => ctx.tabs.map(k => [k, k]), tabs: ['now', 'jobs', 'storage', 'clean'],
    put: (id, h) => { html[id] = h; },
    api: async (url, opts) => {
      sent.push({ url, opts }); const r = ctx.reply;
      if (r === 'offline') throw new Error('offline');
      if (r === 'stalled') return hang(opts.signal);
      if (r === 'stalled-body') return { ok: true, status: 200, json: () => hang(opts.signal) };
      return { ok: r.status >= 200 && r.status < 300, status: r.status, json: async () => { if (r.body === undefined) throw new Error('not JSON'); return r.body; } };
    },
    setTimeout: (fn, ms) => { timers.push({ fn, ms }); return timers.length; }, clearTimeout: (i) => { if (timers[i - 1]) timers[i - 1].fn = null; }, AbortController,
    renderChrome: () => {}, renderNeeds: () => { ctx.drawn++; ctx.app.storageNeeds(); },
    esc, pill: (c, t) => `<pill ${c}>${esc(t)}</pill>`,
    ms: (v) => { const t = v ? new Date(v).getTime() : NaN; return isNaN(t) ? null : t; },
    ago: (v) => { const m = Math.floor((T0 + ctx.now - new Date(v).getTime()) / 60000); return m < 1 ? 'now' : m < 60 ? `${m}m` : `${Math.floor(m / 60)}h`; },
    agoWords: (v) => { const a = ctx.ago(v); return a === 'now' ? 'just now' : a + ' ago'; },
    Date: { now: () => T0 + ctx.now }, String, Number, Math, Array, Object, Infinity, isFinite,
  };
  vm.createContext(ctx); vm.runInContext(code, ctx);
  return ctx;
}
const settle = async () => { for (let i = 0; i < 12; i++) await Promise.resolve(); await new Promise(r => setImmediate(r)); };
const text = (h) => h.replace(/<[^>]+>/g, ' ').replace(/\s+/g, ' ').trim();
const rows = (h) => h.split('<div class="stor-foot')[0].split('<div class="alert ').slice(1);
async function show(body, status = 200, c = makeApp()) { c.reply = { status, body }; const n = c.app.storageNeeds(); await settle(); return Object.assign(c, { first: n, n: c.app.storageCounts(), top: c.html.storageAlarm, foot: c.html.storageQuiet }); }

// ---- 1. A server without the capability: no request, nothing drawn ----
{
  const c = makeApp({ caps: ['host.detail'] });
  assert.deepEqual({ ...c.app.storageNeeds() }, { low: 0, unsure: 0, healthy: 0 }); await settle();
  assert.equal(c.sent.length, 0); assert.equal(c.html.storageAlarm, ''); assert.equal(c.html.storageQuiet, '');
}
// ---- 2. Off: nothing drawn, nothing counted ----
{
  const c = await show({ enabled: false, mounts: [mount('raptor', '/', 1, 400, 'low')] });
  assert.equal(c.sent.length, 1); assert.equal(c.top, ''); assert.equal(c.foot, '');
  assert.deepEqual({ ...c.n }, { low: 0, unsure: 0, healthy: 0 });
  c.reply = 'offline'; c.now += 60000; c.app.storageNeeds(); await settle();
  assert.equal(c.html.storageAlarm, '', 'off stays hidden through a missed read');
}
// ---- 2b. An answer that cannot be used is a missed read, never "off" ----
const BAD = [[404, { error: 'No such page.' }], [200, undefined], [200, null], [200, []], [200, 'ok'], [200, { enabled: true }], [200, { enabled: true, mounts: {} }],
  [200, answer([null])], [200, answer([{ host: 'raptor', mount: '/' }])], [200, answer([{ ...mount('raptor', '/', 1, 400), host: 7 }])], [500, {}]];
for (const [status, body] of BAD) {
  const c = await show(body, status);   // no data yet: one "?" line, and not healthy
  assert.equal(text(c.top), "Storage not known ? Storage alarms can't be read. The server's answer could not be used. Trying again every minute.", JSON.stringify(body));
  assert.equal(c.foot, ''); assert.deepEqual({ ...c.n }, { low: 0, unsure: 1, healthy: 0 });
  const low = await show(answer([mount('raptor', '/mnt/fast8t', 466, 600, 'low', { reasons: ['free_space'] })]));   // an alarm on screen stays
  for (let i = 1; i <= 3; i++) {
    low.reply = { status, body }; low.now += 60000; low.app.storageNeeds(); await settle();
    assert.ok(low.html.storageAlarm.includes('<b>raptor</b>') && low.app.storageCounts().low === 1, `kept through miss ${i}: ${JSON.stringify(body)}`);
    assert.equal(text(low.html.storageAlarm).includes('Not updating'), i === 3);
  }
}
// ---- 3. All healthy: one line with the tightest mount, no block ----
{
  const c = await show(answer([mount('dodo', '/', 900, 400), mount('raptor', '/mnt/fast8t', 712.9, 600), mount('maxq', '/', 2000, 400)]));
  assert.equal(c.top, ''); assert.deepEqual({ ...c.n }, { low: 0, unsure: 0, healthy: 3 });
  assert.equal(text(c.foot), '✓ Storage: all 3 mounts above alarm level · tightest raptor /mnt/fast8t, 712 GiB free (alarm below 600) · checked 1m ago');
}
// ---- 4. Low rows lead, worst first; none is left out; the healthy ones are one count ----
{
  const many = Array.from({ length: 12 }, (_, i) => mount(`spark${i}`, '/', 390 - i, 400, 'low', { reasons: ['free_space'] }));
  const c = await show(answer([mount('maxq', '/', 2000, 400), mount('raptor', '/mnt/fast8t', 465.66, 600, 'low', { reasons: ['free_space'], since: iso(185) }), ...many,
    mount('dodo', '/', 12, 400, 'low', { reasons: ['free_space'] })]));
  const r = rows(c.top);
  assert.equal(r.length, 14); assert.equal(c.foot, ''); assert.deepEqual({ ...c.n }, { low: 14, unsure: 0, healthy: 1 });
  assert.ok(r[0].includes('<b>dodo</b>') && r[1].includes('<b>raptor</b>') && r[2].includes('<b>spark11</b>') && r[13].includes('<b>spark0</b>'));
  assert.equal(text('<' + r[1]), '! raptor /mnt/fast8t Low 465 GiB free · alarm below 600 GiB Free space low Low for 3h · read 1m ago'); assert.ok(r[1].includes('<chev/>'));
  assert.ok(r[1].startsWith('crit" role="button" tabindex="0" data-act="host" data-host="raptor" data-tab="storage"'), 'a host with a detail page opens its Storage tab');
  c.tabs = ['now', 'jobs', 'clean']; c.app.storageNeeds(); assert.ok(c.html.storageAlarm.includes('data-host="raptor" data-tab="clean"'), 'Clean up when there is no Storage tab');
  c.tabs = ['now', 'jobs']; c.app.storageNeeds(); assert.ok(!c.html.storageAlarm.includes('data-act'), 'neither tab: not a button');
  assert.ok(r[0].startsWith('crit">') && !r[0].includes('chev'), 'a host the page has no detail for is not a button');
  assert.ok(text(c.top).startsWith('Storage alarm 14 low') && text(c.top).endsWith('1 other mount healthy · checked 1m ago'));
}
// ---- 5. btrfs metadata alone: the row is low by the server's reason, with the figures it gave ----
{
  const c = await show(answer([mount('raptor', '/mnt/slow8t', 812, 400, 'low', { reasons: ['btrfs_metadata'], metadata_percent: 92.4, unallocated_bytes: 1048576, metadata_threshold_percent: 90, unallocated_threshold_bytes: GIB })]));
  assert.equal(text(c.top), 'Storage alarm 1 low ! raptor /mnt/slow8t Low 812 GiB free · alarm below 400 GiB Btrfs metadata nearly full: 92 % used (alarm at 90 %), <0.01 GiB unallocated (alarm below 1.0 GiB) Read 1m ago checked 1m ago'.replace('<0.01', '&lt;0.01'));
  const bare = await show(answer([mount('raptor', '/', 812, 400, 'low', { reasons: ['btrfs_metadata', 'free_space'] })]));
  assert.ok(text(bare.top).includes('Btrfs metadata nearly full · free space low'));
  const high = await show(answer([mount('raptor', '/', 812, 400, 'healthy', { metadata_percent: 99 })]));
  assert.equal(high.top, '', 'a percentage alone is no breach'); assert.equal(high.n.low, 0);
}
// ---- 6. Stale and unknown: shown, not low, never healthy; a kept reason stays as unresolved ----
{
  const c = await show(answer([mount('maxq', '/', 2000, 400), mount('kiwi', '/', 310, 400, 'stale', { reasons: ['free_space'], observed_at: iso(200), since: iso(300) }),
    mount('emu', '/', 800, 400, 'stale', { observed_at: iso(90) }), mount('moa', '/', null, 400, 'unknown', { observed_at: null }), mount('rhea', '/', 500, 400, 'degraded')]));
  const r = rows(c.top).map(x => text('<' + x));
  assert.deepEqual({ ...c.n }, { low: 0, unsure: 4, healthy: 1 }); assert.equal(c.foot, '');
  assert.equal(r[0], '? kiwi / Stale Was 310 GiB free · alarm below 400 GiB Unresolved: free space low Last read 3h ago · unresolved since 5h ago');
  assert.ok(r.includes('? emu / Stale Was 800 GiB free · alarm below 400 GiB Last read 1h ago · not known to be healthy'));
  assert.ok(r.includes('? moa / Unknown Free space not read · alarm below 400 GiB Never read · not known to be healthy'));
  assert.ok(r.some(x => x.startsWith('? rhea / Unknown')), 'a state word this page does not know is not healthy');
  assert.ok(text(c.top).startsWith('Storage not fully known 4 not known'));
  const mixed = await show(answer([mount('kiwi', '/', 310, 400, 'stale', { reasons: ['free_space'] }), mount('dodo', '/', 399, 400, 'low', { reasons: ['free_space'] })]));
  assert.ok(text(mixed.top).startsWith('Storage alarm 1 low · 1 not known ! dodo'), 'low before stale, whatever the free space');
}
// ---- 7. On, but no mount listed: said, not healthy ----
{
  const c = await show(answer([]));
  assert.deepEqual({ ...c.n }, { low: 0, unsure: 1, healthy: 0 }); assert.equal(c.foot, '');
  assert.ok(text(c.top).includes('Storage alarms are on, but the server lists no mount.'));
}
// ---- 8. Strings are escaped; long names stay whole ----
{
  const evil = '<img src=x onerror=1>', long = '/mnt/' + 'very-long-mount-name/'.repeat(8);
  const c = await show(answer([mount(evil, '"/><script>', 1, 400, 'low', { reasons: ['<b>x</b>'] }), mount('raptor', long, 2, 400, 'low')]));
  assert.ok(!/<img|<script|<b>x/.test(c.top)); assert.ok(c.top.includes(esc(evil)) && c.top.includes('&lt;b&gt;x&lt;/b&gt;') && c.top.includes(long));
  const ok = await show(answer([mount(evil, '<i>', 900, 400)]));
  assert.ok(!/<img|<i>/.test(ok.foot) && ok.foot.includes(esc(evil)));
}
// ---- 9. GiB, rounded down ----
{
  const g = makeApp().app.storageGib;
  assert.deepEqual([g(600 * GIB), g(599.99 * GIB), g(9.99 * GIB), g(0.5 * GIB), g(1048576), g(0), g(null)], ['600', '599', '9.9', '0.50', '<0.01', '0', null]);
}
// ---- 10. Read at most once a minute, not while hidden, locked or on a cached snapshot ----
{
  const c = await show(answer([mount('raptor', '/', 900, 400)]));
  assert.equal(c.sent.length, 1); assert.equal(c.sent[0].url, '/api/storage-alerts');
  c.now += 59000; c.app.storageNeeds(); await settle(); assert.equal(c.sent.length, 1);
  c.now += 1000; c.document.hidden = true; c.app.storageNeeds(); await settle(); assert.equal(c.sent.length, 1);
  c.document.hidden = false; c.isUnlocked = () => false; c.app.storageNeeds(); await settle(); assert.equal(c.sent.length, 1);
  c.isUnlocked = () => true; c.SNAP_FROM_CACHE = true; c.app.storageNeeds(); await settle(); assert.equal(c.sent.length, 1);
  c.SNAP_FROM_CACHE = false; c.app.storageNeeds(); c.app.storageNeeds(); await settle(); assert.equal(c.sent.length, 2, 'one read, also when asked twice');
  assert.ok(c.app.STORAGE_EVERY_MS >= 30000);
}
// ---- 11. A server that stops answering: what is shown stays, and after three misses it is no longer healthy ----
{
  const c = await show(answer([mount('raptor', '/', 900, 400)]));
  for (const [i, reply] of ['offline', { status: 500, body: {} }, 'offline'].entries()) {
    c.reply = reply; c.now += 60000; c.app.storageNeeds(); await settle();
    if (i < 2) assert.ok(c.html.storageQuiet.includes('all 1 mount above'), 'kept through a miss');
  }
  assert.equal(c.html.storageQuiet, ''); assert.equal(c.app.storageCounts().unsure, 1);
  assert.equal(text(c.html.storageAlarm), 'Storage not fully known not updating 1 mount healthy at the last answer · Not updating · last answer 4m ago');
  c.reply = { status: 200, body: answer([mount('raptor', '/', 900, 400, 'healthy', { observed_at: iso(-3) })], { updated_at: iso(-3) }) }; c.now += 60000; c.app.storageNeeds(); await settle();
  assert.equal(c.html.storageAlarm, ''); assert.ok(c.html.storageQuiet.includes('all 1 mount above'));
  c.reply = { status: 200, body: { enabled: false } }; c.now += 60000; c.app.storageNeeds(); await settle();
  assert.equal(c.html.storageQuiet, '', 'switched off later: gone');
}
// ---- 12. A read, or its body, that never ends: given up after 20 s, a missed read, and the next one still goes out ----
for (const how of ['stalled', 'stalled-body']) {
  const c = await show(answer([mount('raptor', '/', 900, 400)]));
  for (let i = 1; i <= 3; i++) {
    c.reply = how; c.now += 60000; c.app.storageNeeds(); await settle();
    assert.equal(c.sent.length, 1 + i, `${how}: read ${i} went out`); assert.equal(c.app.STORAGE.loading, true);
    const t = c.timers.at(-1); assert.equal(t.ms, 20000); assert.ok(c.app.STORAGE_WAIT_MS <= 20000);
    c.now += t.ms; t.fn(); await settle();
    assert.equal(c.app.STORAGE.loading, false, `${how}: given up`); assert.equal(c.app.STORAGE.fails, i);
  }
  assert.equal(c.html.storageQuiet, '', `${how}: no longer healthy`); assert.equal(c.app.storageCounts().unsure, 1);
  assert.ok(text(c.html.storageAlarm).includes('Not updating'));
  c.reply = { status: 200, body: answer([mount('raptor', '/', 900, 400, 'healthy', { observed_at: iso(-4) })], { updated_at: iso(-4) }) }; c.now += 60000; c.app.storageNeeds(); await settle();
  assert.ok(c.html.storageQuiet.includes('all 1 mount above'), `${how}: a good answer brings it back`);
  assert.equal(c.timers.at(-1).fn, null, 'the timer of a finished read is cleared');
}
// ---- 13. Readings grow old on screen: a tab looked at again after a long pause shows no green before the new answer ----
{
  const c = await show(answer([mount('raptor', '/', 900, 400), mount('maxq', '/', 700, 400), mount('dodo', '/', 100, 400, 'low', { reasons: ['free_space'] }), mount('kiwi', '/', 90, 400, 'low')]));
  assert.deepEqual({ ...c.n }, { low: 2, unsure: 0, healthy: 2 });
  c.now += 180000; c.app.storageNeeds(); assert.equal(c.app.storageCounts().healthy, 2, 'three minutes old is still good');
  c.document.hidden = true; c.now += 40 * 60000; c.document.hidden = false; c.reply = 'stalled';
  const n = c.app.storageNeeds();   // the first draw on coming back, before any answer
  assert.deepEqual({ ...n }, { low: 0, unsure: 4, healthy: 0 }); assert.equal(c.html.storageQuiet, '');
  const t = text(c.html.storageAlarm), r = rows(c.html.storageAlarm).map(x => text('<' + x));
  assert.ok(t.startsWith('Storage not fully known 4 not known'));
  assert.ok(r[0].startsWith('? kiwi / Stale Was 90 GiB free · alarm below 400 GiB Unresolved: low at the last reading'), 'a low alarm stays, as unresolved');
  assert.ok(r[1].startsWith('? dodo / Stale Was 100 GiB free · alarm below 400 GiB Unresolved: free space low'));
  assert.equal(r[2], '? 2 readings too old to trust · not known to be healthy maxq / · raptor /', 'the once healthy ones are one line, each named');
  const ok = await show(answer([mount('raptor', '/', 900, 400)]));   // alone: still not green
  ok.now += 181000; ok.reply = 'stalled'; ok.app.storageNeeds();
  assert.equal(ok.html.storageQuiet, ''); assert.ok(text(ok.html.storageAlarm).includes('1 reading too old to trust'));
  ok.timers.at(-1).fn(); await settle();
  ok.reply = { status: 200, body: answer([mount('raptor', '/', 900, 400, 'healthy', { observed_at: iso(-4) })], { updated_at: iso(-4) }) }; ok.now += 60000; ok.app.storageNeeds(); await settle();
  assert.ok(ok.html.storageQuiet.includes('all 1 mount above'), 'green again with a new answer');
}
// ---- 13b. Age is told by the server's own times, not this device's clock ----
{
  const skew = makeApp(); skew.now = -6 * 3600000;   // a device six hours behind
  const c = await show(answer([mount('raptor', '/', 900, 400)]), 200, skew);
  assert.ok(c.foot.includes('all 1 mount above'), 'a slow clock does not make a fresh reading stale, nor the reverse');
  const late = await show(answer([mount('raptor', '/', 900, 400, 'healthy', { observed_at: iso(10) })]));   // healthy, but read ten minutes before the answer
  assert.equal(late.foot, ''); assert.ok(text(late.top).includes('1 reading too old to trust'));
  const snap = makeApp(); snap.SNAP.server_time = iso(-5);   // the snapshot's server time is later than the answer's own
  const viaSnap = await show(answer([mount('raptor', '/', 900, 400)]), 200, snap);
  assert.equal(viaSnap.foot, '', 'the latest server time the page has is the one that counts');
}
// ---- 14. A healthy row that contradicts itself is not healthy ----
{
  const c = await show(answer([mount('maxq', '/', 2000, 400), mount('dodo', '/', 399, 400), mount('emu', '/', null, 400), mount('kiwi', '/', 900, 400, 'healthy', { observed_at: null }),
    mount('moa', '/', 900, 400, 'healthy', { observed_at: 'yesterday' }), mount('rhea', '/', 900, 400, 'healthy', { reasons: ['btrfs_metadata'] }), mount('ostrich', '/', -5 * 1, 400)]));
  assert.deepEqual({ ...c.n }, { low: 1, unsure: 5, healthy: 1 }); assert.equal(c.foot, '');
  const r = rows(c.top).map(x => text('<' + x));
  assert.ok(r[0].startsWith('! dodo / Low 399 GiB free · alarm below 400 GiB Free space low'), 'below its level: low');
  assert.ok(r[1].startsWith('? rhea / Unknown Was 900 GiB free · alarm below 400 GiB Unresolved: btrfs metadata nearly full'));
  for (const h of ['emu', 'kiwi', 'moa', 'ostrich']) assert.ok(r.some(x => x.startsWith(`? ${h} / Unknown`)), h);
}
// ---- 15. The page around it ----
{
  const needs = cut('<section class="card" id="needsCard">', '</section>');
  const order = ['id="lockBar"', 'id="storageAlarm"', 'id="promptAlertList"', 'id="alertList"', 'id="storageQuiet"'].map(x => needs.indexOf(x));
  assert.ok(order.every((x, i) => x >= 0 && (i === 0 || x > order[i - 1])), 'the alarm leads Needs you, the quiet line ends it');
  const own = cut('// ---------- STORAGE ALARMS (#1664) ----------', '// ---------- /STORAGE ALARMS ----------');
  assert.ok(!/fetch\(|method:|localStorage|setInterval|new Date\(/.test(own), 'read only, through api(), on the page\'s own tick');
}
console.log('Storage alarm checks passed');
