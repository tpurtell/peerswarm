// Budget runway wording (#302): how long an account's weekly allowance lasts, said against its weekly reset.
// "lasts +5h" / "runs out −2d 5h" / "~2d 5h left" in the compact row, the expanded card and the Shortest runway tile.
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

const NOW = Date.parse('2026-12-05T12:00:00Z');
class FixedDate extends Date { static now() { return NOW; } }
const ctx = vm.createContext({ Date: FixedDate, UI: { burnUnit: 'tok' }, READ_AHEAD_MS: 60e3, isFinite, Math, Object, String });
vm.runInContext([
  cut('function ms(iso)', '\n'),
  'const fmtTok = (n) => String(n); const fmtUsd = (n) => "$" + n; const esc = (s) => String(s); const pct = (v) => v == null ? "–" : Math.round(v) + "%";',
  cut('function meter(v,', 'function quotaColor('),
  cut('function accountRate(a)', 'function creditsText(a)'),
  cut('function winNow(', 'function acctNow('), 'const acctNow = (a, now) => ({ weekly: winNow(a.weekly_remaining_pct, a.weekly_observed_at, a.weekly_resets_at, now, 90 * 60e3), five: winNow(null, null, null, now, 90 * 60e3) });',
  cut('function acctView(', '// A reading that is there but is not current'),
  cut('function rateText(a)', '// ---------- Budget: ask the server'),
  'globalThis.T = { meter, meterStacked, accountRate, peerPoolRemaining, peerPoolPace, peerPoolBar, peerPoolRate, spanText, runwayOf, hoursLeftText, shortestRunway, rateText, acctView };',
].join('\n'), ctx);
const T = ctx.T;

const inHours = (h) => new Date(NOW + h * 3600e3).toISOString();
// An account whose allowance lasts `hours` more hours and whose week resets in `reset` hours (null: no reset time).
const acct = (hours, reset, more = {}) => Object.assign({ est_hours_left: hours, weekly_resets_at: reset == null ? null : inHours(reset), weekly_remaining_pct: 50, empirical_tokens_per_pct: 1000 }, more);
const short = (hours, reset, more) => T.runwayOf(T.accountRate(acct(hours, reset, more)));
const visible = (html) => html.replace(/<span class="sr">[^<]*<\/span>/g, '').replace(/<[^>]+>/g, '');
const MINUS = '−';

let failed = 0;
const cases = [];
const test = (name, fn) => cases.push([name, fn]);

test('spanText: minutes, hours, days', () => {
  assert.equal(T.spanText(0.75), '45m');
  assert.equal(T.spanText(0.001), '1m');
  assert.equal(T.spanText(0.995), '1h');          // 59.7 minutes is an hour, never "60m"
  assert.equal(T.spanText(5), '5h');
  assert.equal(T.spanText(23.4), '23h');
  assert.equal(T.spanText(23.6), '1d');
  assert.equal(T.spanText(30), '1d 6h');
  assert.equal(T.spanText(48), '2d');
  assert.equal(T.spanText(53), '2d 5h');
  assert.equal(T.spanText(0.75, true), '45 minutes');
  assert.equal(T.spanText(1, true), '1 hour');
  assert.equal(T.spanText(30, true), '1 day 6 hours');
  assert.equal(T.spanText(53, true), '2 days 5 hours');
});

test('even: under a minute either side of the reset never shows a signed 1m', () => {
  const w = short(24, 24);
  assert.deepEqual([w.kind, w.text, w.num, w.long], ['over', 'lasts to the reset', '\u00b10', 'runs out right at the weekly reset']);
});

test('surplus: lasts +Xh, +Xd Yh, +Xm', () => {
  let w = short(29, 24);
  assert.deepEqual([w.kind, w.text, w.num, w.long], ['over', 'lasts +5h', '+5h', 'lasts 5 hours past the weekly reset']);
  w = short(54, 24);
  assert.deepEqual([w.kind, w.text, w.long], ['over', 'lasts +1d 6h', 'lasts 1 day 6 hours past the weekly reset']);
  w = short(24.75, 24);
  assert.deepEqual([w.kind, w.text, w.long], ['over', 'lasts +45m', 'lasts 45 minutes past the weekly reset']);
});

test('shortfall: runs out −Xh, −Xd Yh, −Xm, with the real minus sign', () => {
  let w = short(21, 24);
  assert.deepEqual([w.kind, w.text, w.num, w.long], ['short', `runs out ${MINUS}3h`, `${MINUS}3h`, 'runs out 3 hours before the weekly reset']);
  w = short(47, 100);
  assert.deepEqual([w.kind, w.text, w.long], ['short', `runs out ${MINUS}2d 5h`, 'runs out 2 days 5 hours before the weekly reset']);
  w = short(23.5, 24);
  assert.equal(w.text, `runs out ${MINUS}30m`);
  assert.ok(w.margin < 0);
});

test('zero burn and a huge surplus are capped, never +999d', () => {
  // Nothing used 20 h into the week: the page derives an infinite runway.
  let w = T.runwayOf(T.accountRate({ est_hours_left: null, weekly_resets_at: inHours(148), weekly_remaining_pct: 100 }));
  assert.deepEqual([w.kind, w.text, w.margin], ['over', 'lasts past reset', Infinity]);
  assert.match(w.long, /nothing used yet this week/);
  w = short(24 + 24000, 24);
  assert.deepEqual([w.kind, w.text, w.num, w.long], ['over', 'lasts +>7d', '+>7d', 'lasts more than 7 days past the weekly reset']);
  assert.equal(short(24 + 168, 24).text, 'lasts +7d');
  assert.equal(short(24 + 169, 24).text, 'lasts +>7d');
  for (const h of [0.01, 3, 99, 500, 1e6, Infinity]) assert.doesNotMatch(short(h, 24).text, /\d{3,}|Infinity|NaN/);
});

test('no reset time, or one already past: ~Xd Yh left', () => {
  let w = short(53, null);
  assert.deepEqual([w.kind, w.text, w.num, w.long], ['left', '~2d 5h left', '~2d 5h', 'about 2 days 5 hours left at this rate']);
  assert.equal(short(142, null).text, '~5d 22h left');
  assert.equal(short(0.5, null).text, '~30m left');
  assert.equal(short(53, -2).text, '~2d 5h left');         // a reset in the past says nothing
  assert.equal(short(null, null), null);
  assert.equal(T.hoursLeftText(T.accountRate(acct(null, null))), '');
  // The page's own verdict on the reading: an old one gives no runway at all; a current one with no reset time ahead
  // keeps the server's hours, with nothing to compare them to.
  assert.equal(T.hoursLeftText(T.accountRate(acct(53, 24, { now: { weekly: { pace: false, current: false } } }))), '');
  assert.equal(visible(T.hoursLeftText(T.accountRate(acct(53, null, { now: { weekly: { pace: false, current: true } } })))), '~2d 5h left');
  assert.equal(visible(T.hoursLeftText(T.accountRate(acct(53, -2, { now: { weekly: { pace: false, current: true } } })))), '~2d 5h left');
  assert.equal(T.hoursLeftText(T.accountRate(acct(null, null, { now: { weekly: { pace: false, current: true } } }))), '');
  assert.equal(visible(T.hoursLeftText(T.accountRate(acct(29, 24, { now: { weekly: { pace: true, current: true } } })))), 'lasts +5h');
});

test('the page keeps the hours of a current reading with no reset ahead, and drops those of an old one', () => {
  const read = (minsAgo) => new Date(NOW - minsAgo * 60e3).toISOString();
  const row = (a) => visible(T.hoursLeftText(T.accountRate(T.acctView(a, NOW))));
  assert.equal(row(acct(53, null, { weekly_observed_at: read(2) })), '~2d 5h left');
  assert.equal(row(acct(53, -2, { weekly_observed_at: read(2) })), '~2d 5h left');      // read after a reset that has passed
  assert.equal(row(acct(29, 24, { weekly_observed_at: read(2) })), 'lasts +5h');
  assert.equal(row(acct(47, 100, { weekly_observed_at: read(2) })), `runs out ${MINUS}2d 5h`);
  assert.equal(row(acct(53, null, { weekly_observed_at: read(600) })), '');              // an old reading
  assert.equal(row(acct(53, 24, { weekly_observed_at: read(600) })), '');
  assert.equal(row(acct(53, -2, { weekly_observed_at: read(180) })), '');                // from before the reset
  assert.equal(row(acct(53, null, { weekly_observed_at: null })), '');                   // no time on the reading
});

test('never a bare count of hours', () => {
  for (const [h, reset] of [[142, 100], [142, 200], [142, null], [112, 30], [9.4, null], [300, null]]) {
    const a = acct(h, reset);
    for (const s of [visible(T.hoursLeftText(T.accountRate(a))), visible(T.rateText(a))]) assert.doesNotMatch(s, /\d+(\.\d+)? h\b|\d{3,}h/, s);
  }
});

test('compact row: short text on screen, the sentence as tooltip and for screen readers, warning colour only on a shortfall', () => {
  const over = T.hoursLeftText(T.accountRate(acct(29, 24)));
  assert.equal(visible(over), 'lasts +5h');
  assert.ok(over.includes('title="lasts 5 hours past the weekly reset"'));
  assert.ok(over.includes('<span class="sr">lasts 5 hours past the weekly reset</span>'));
  assert.ok(over.includes('<span aria-hidden="true">lasts +5h</span>'));
  assert.ok(!over.includes('--warn'));
  const sh = T.hoursLeftText(T.accountRate(acct(47, 100)));
  assert.equal(visible(sh), `runs out ${MINUS}2d 5h`);
  assert.ok(sh.includes('color:var(--warn)'));
  assert.ok(!T.hoursLeftText(T.accountRate(acct(53, null))).includes('--warn'));
});

test('expanded card speaks the same language', () => {
  assert.equal(visible(T.rateText(acct(29, 24))), '1000 tokens per 1% · lasts +5h past the reset');
  assert.equal(visible(T.rateText(acct(47, 100))), `1000 tokens per 1% · runs out ${MINUS}2d 5h before the reset`);
  assert.ok(T.rateText(acct(47, 100)).includes('color:var(--warn)'));
  assert.equal(visible(T.rateText(acct(53, null))), '1000 tokens per 1% · about 2d 5h left');
  assert.equal(visible(T.rateText(acct(24000, 24))), '1000 tokens per 1% · lasts +>7d past the reset');
  assert.equal(visible(T.rateText({ est_hours_left: null, weekly_resets_at: inHours(148), weekly_remaining_pct: 100 })), "0.00% per hour (this week's average) · nothing used yet this week");
  assert.equal(T.rateText({}), 'no rate yet: waiting for the first usage reading');
});

test('Shortest runway: a shortfall comes before no-reset, which comes before a surplus', () => {
  const act = (list) => list.map(([id, a]) => ({ p: { peer_id: id }, a }));
  const pick = (list) => { const x = T.shortestRunway(act(list)); return x && [x.p.peer_id, x.w.num]; };
  // The account with the fewest hours outlasts its reset; the one with more hours runs out before its own.
  assert.deepEqual(pick([['agy', acct(10, 5)], ['claude', acct(60, 100)]]), ['claude', `${MINUS}1d 16h`]);
  // Two shortfalls: the bigger one first.
  assert.deepEqual(pick([['agy', acct(20, 24)], ['claude', acct(47, 100)], ['codex', acct(30, 10)]]), ['claude', `${MINUS}2d 5h`]);
  // No shortfall: an account with no reset to compare is listed before a surplus.
  assert.deepEqual(pick([['agy', acct(29, 24)], ['codex', acct(53, null)]]), ['codex', '~2d 5h']);
  // Only surpluses: the smallest margin first.
  assert.deepEqual(pick([['agy', acct(54, 24)], ['claude', acct(29, 24)], ['codex', acct(24000, 24)]]), ['claude', '+5h']);
  // Zero burn is never the shortest runway, and nothing known gives no tile value.
  const idle = { est_hours_left: null, weekly_resets_at: inHours(148), weekly_remaining_pct: 100 };
  assert.deepEqual(pick([['agy', idle], ['claude', acct(54, 24)]]), ['claude', '+1d 6h']);
  assert.equal(pick([['agy', idle], ['codex', acct(null, null)]]), null);
  assert.equal(pick([]), null);
});

test('the tile uses the shared wording and warns on a shortfall', () => {
  const line = page.split('\n').find(l => l.includes("tile('Shortest runway'"));
  assert.ok(line, 'Shortest runway tile missing');
  assert.ok(line.includes('runway.w.num') && line.includes('runway.w.long'));
  assert.ok(line.includes("runway.w.kind === 'short' ||"));
  assert.ok(page.includes('const runway = shortestRunway(act);'));
  assert.ok(!/Math\.round\(runway\.r\.hours\)\} h/.test(page));
});

test('multi-account pool awareness for Tightest, Shortest runway, and Furthest behind', () => {
  // Claude: active 10% (pace -15.8) + standby 100% (pace +66.8) -> pool 55%, +25.5 pts ahead, huge runway
  const claudeActive = acct(62.5, 36.8, { account_id: 'tpurtell', is_active: true, plan_usd: 200, weekly_remaining_pct: 10.0, pace_delta_pct: -15.8 });
  const claudeStandby = acct(null, 49.8, { account_id: 'vimoin', is_active: false, plan_usd: 200, weekly_remaining_pct: 100.0, pace_delta_pct: 66.8 });
  const claudePeer = {
    peer_id: 'claude',
    accounts: [claudeActive, claudeStandby],
    pacing: { pool_runway_hours: 687.5, pool_runway_reset_hours: 36.8, actual_rate_pct_per_hr: 0.16 },
  };
  // Agy: active 53.9% (pace -24.4) + standby 3.8% (pace -33.2) -> pool 28.9%, -28.8 pts behind, 55.5h vs 56.7h reset (-1h short)
  const agyActive = acct(51.8, 130.9, { account_id: 'tpurtell', is_active: true, plan_usd: 200, weekly_remaining_pct: 53.9, pace_delta_pct: -24.4 });
  const agyStandby = acct(null, 56.7, { account_id: 'birdwhiz', is_active: false, plan_usd: 200, weekly_remaining_pct: 3.8, pace_delta_pct: -33.2 });
  const agyPeer = {
    peer_id: 'agy',
    accounts: [agyActive, agyStandby],
    pacing: { pool_runway_hours: 55.5, pool_runway_reset_hours: 56.7, actual_rate_pct_per_hr: 1.04 },
  };
  // Tightest must pick agy pool (28.9%), NOT claude's active 10% (pool 55.0%)
  const remClaude = T.peerPoolRemaining(claudePeer, claudeActive);
  const remAgy = T.peerPoolRemaining(agyPeer, agyActive);
  assert.equal(remClaude.pct, 55.0);
  assert.equal(remClaude.detail, '10% + 100%');
  assert.equal(remAgy.pct, 28.9);
  assert.equal(remAgy.detail, '54% + 4%');
  assert.ok(remAgy.pct < remClaude.pct);

  // Furthest behind must pick agy pool (-28.8 pts), while claude pool is +25.5 pts ahead
  const paceClaude = T.peerPoolPace(claudePeer, claudeActive);
  const paceAgy = T.peerPoolPace(agyPeer, agyActive);
  assert.equal(paceClaude.pace, 25.5);
  assert.equal(paceAgy.pace, -28.8);

  // Shortest runway picks agy (-1h shortfall) using pool runway, not active-only (-3d 7h)
  const pick = T.shortestRunway([{ p: claudePeer, a: claudeActive }, { p: agyPeer, a: agyActive }]);
  assert.equal(pick.p.peer_id, 'agy');
  assert.equal(pick.w.kind, 'short');
  assert.equal(pick.w.num, `${MINUS}1h`);

  // Client-side multi-account fallback (when server pacing is omitted) still pools accounts
  const claudeNoPacing = { peer_id: 'claude', accounts: [claudeActive, claudeStandby] };
  const rFallback = T.peerPoolRate(claudeNoPacing, claudeActive);
  assert.ok(rFallback.multi);
  assert.ok(rFallback.hours > 600, `expected combined ~687h runway, got ${rFallback.hours}`);
  assert.equal(T.runwayOf(rFallback).kind, 'over');

  // Horizontal stacked pool bar: solid active share + outlined standby share, pool even-pace tick
  const clA = Object.assign({}, claudeActive, { ideal_weekly_remaining_pct: 25.8 });
  const clB = Object.assign({}, claudeStandby, { ideal_weekly_remaining_pct: 33.2 });
  const bar = T.peerPoolBar({ peer_id: 'claude', accounts: [clA, clB] }, clA);
  assert.equal(bar.multi, true);
  assert.equal(bar.activePct, 5.0);
  assert.equal(bar.standbyPct, 50.0);
  assert.equal(bar.totalPct, 55.0);
  assert.equal(bar.idealPct, 29.5);
  assert.equal(bar.said, '55% left');
  // bar end (55.0) - even-pace tick (29.5) == +25.5 pts (exact match with peerPoolPace!)
  assert.equal(Math.round((bar.totalPct - bar.idealPct) * 10) / 10, paceClaude.pace);
  const html = T.meterStacked(bar.activePct, bar.standbyPct, '#d97706', bar.idealPct, false, bar.tip);
  assert.ok(html.includes('<i class="split" style="width:5%"></i>'));
  assert.ok(html.includes('<em class="sb join" style="left:5%;width:50%"></em>'));
  assert.ok(html.includes('left:29.5%" title="Even pace (30%)"'));
});

for (const [name, fn] of cases) {
  try { await fn(); console.log(`ok   ${name}`); } catch (e) { failed++; console.log(`FAIL ${name}: ${String(e.message).split('\n').join(' ').slice(0, 240)}`); }
}
if (failed) { console.log(`${failed} of ${cases.length} budget runway checks failed`); process.exit(1); }
console.log(`Dashboard budget runway: all ${cases.length} checks passed`);
