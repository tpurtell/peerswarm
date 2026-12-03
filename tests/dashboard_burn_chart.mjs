// Budget token/value burn chart: 5m uniform grid, area-preserving binomial smoothing,
// Fritsch-Carlson monotone cubic spline, partial right-edge rate fix, and Both|In|Out toggle.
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

// Verify markup contains the Both | In | Out buttons next to $ <-> tok.
assert.ok(page.includes('id="burnScopeBar"'), 'burnScopeBar group missing');
assert.ok(page.includes('data-act="burn-scope" data-scope="both"'), 'Both button missing');
assert.ok(page.includes('data-act="burn-scope" data-scope="in"'), 'In button missing');
assert.ok(page.includes('data-act="burn-scope" data-scope="out"'), 'Out button missing');

const code = [
  cut('function chartFrame(', '// Split at missing minute buckets:'),
].join('\n');

function makeEnv(snap, ui = {}) {
  const beziers = [];
  const lines = [];
  const texts = [];
  const elems = {};
  const makeEl = (id, ds = {}) => ({
    id, hidden: false, textContent: '', style: {}, dataset: ds,
    attrs: {},
    setAttribute(k, v) { this.attrs[k] = v; },
    querySelectorAll: () => [],
  });
  const btnBoth = makeEl('btnBurnScopeBoth', { scope: 'both' });
  const btnIn = makeEl('btnBurnScopeIn', { scope: 'in' });
  const btnOut = makeEl('btnBurnScopeOut', { scope: 'out' });
  const bar = makeEl('burnScopeBar');
  bar.querySelectorAll = () => [btnBoth, btnIn, btnOut];
  elems.burnChartTitle = makeEl('burnChartTitle');
  elems.burnUnitUsd = makeEl('burnUnitUsd');
  elems.burnUnitTok = makeEl('burnUnitTok');
  elems.btnBurnUnit = makeEl('btnBurnUnit');
  elems.burnScopeBar = bar;

  const canvasCtx = {
    font: '', textAlign: '', lineWidth: 1, strokeStyle: '', fillStyle: '', lineJoin: '', lineCap: '',
    beginPath() {},
    moveTo() {},
    lineTo(x, y) { lines.push([x, y]); },
    bezierCurveTo(c1x, c1y, c2x, c2y, x, y) { beziers.push([c1x, c1y, c2x, c2y, x, y]); },
    stroke() {},
    arc() {},
    fill() {},
    fillText(t) { texts.push(String(t)); },
  };
  const legend = {};
  const ctx = {
    SNAP: snap,
    SERIES: { token_series: null, server_time: null },
    UI: Object.assign({ burnUnit: 'usd', burnScope: 'both' }, ui),
    SANS: 'sans-serif',
    ms2: s => (typeof s === 'number' ? s : s ? Date.parse(s) : NaN),
    series: k => (snap[k] || []),
    chartSetup: () => ({ ctx: canvasCtx, w: 600, h: 220, ink: '#999', ink1: '#fff', grid: '#333', surf: '#111' }),
    $: id => elems[id] || null,
    put: (id, html) => { legend[id] = html; },
    cssVar: () => '#4ea1ff',
    pvar: p => `var(--p-${p})`,
    pn: p => `<b>${p}</b>`,
    fmtUsd: v => `$${v.toFixed(1)}`,
    fmtTok: v => `${v}t`,
    beziers, lines, texts, elems, legend,
    Date, Math, Number, Array, Set, Object, String,
  };
  vm.createContext(ctx);
  vm.runInContext(code, ctx);
  return ctx;
}

// 1. smoothBurnVals: constant preservation (no edge droop), non-negativity, area preservation
{
  const c = makeEnv({ peers: [], token_series: [] });
  const flat = c.smoothBurnVals([10, 10, 10, 10, 10, 10]);
  for (const v of flat) assert.ok(Math.abs(v - 10) < 1e-9, `edge droop detected: ${flat}`);

  const spike = [0, 0, 0, 0, 16, 0, 0, 0, 0];
  const sm = c.smoothBurnVals(spike);
  assert.deepEqual(sm, [0, 0, 1, 4, 6, 4, 1, 0, 0], '5-point binomial kernel must spread impulse smoothly');
  const sum = sm.reduce((a, b) => a + b, 0);
  assert.equal(sum, 16, 'binomial smoothing must preserve total burn area');
}

// 2. Both | In | Out toggle switches titles, active aria-pressed, and plotted values cleanly
{
  const t0 = Date.parse('2026-12-03T12:00:00Z');
  const mk = (m, inTok, outTok, inUsd, outUsd) => ({
    bucket: new Date(t0 + m * 60000).toISOString().replace('.000Z', 'Z'),
    peer_id: 'codex',
    total_tokens: inTok + outTok,
    input_tokens: inTok,
    output_tokens: outTok,
    total_usd: inUsd + outUsd,
    input_usd: inUsd,
    output_usd: outUsd,
  });
  const snap = {
    server_time: '2026-12-03T12:17:30Z', // 150s into the 12:15 bucket -> 2x pro-rate
    peers: [{ id: 'codex' }],
    token_series: [
      mk(0, 10000, 100, 1.0, 0.5),
      mk(5, 10000, 100, 1.0, 0.5),
      mk(10, 10000, 100, 1.0, 0.5),
      mk(15, 5000, 50, 0.5, 0.25), // half-elapsed bucket -> pro-rates to exact steady 1.0 / 0.5!
    ],
  };

  // Both ($) -> steady $1.5 per 5m = $18.0/h across all 4 points (no partial-bucket cliff!)
  const cBoth = makeEnv(snap, { burnUnit: 'usd', burnScope: 'both' });
  cBoth.drawTokenChart();
  assert.equal(cBoth.elems.burnChartTitle.textContent, 'API burn ($/h), last 12 h');
  assert.ok(cBoth.legend.tokenLegend.includes('$18.0/h'), `expected steady $18.0/h, got ${cBoth.legend.tokenLegend}`);
  assert.ok(cBoth.beziers.length >= 3, 'monotone cubic spline should emit bezier segments');
  for (const seg of cBoth.beziers) {
    for (const v of seg) assert.ok(Number.isFinite(v), 'bezier coord must be finite');
    // y coordinates must never overshoot below the plot baseline (pad.t + ph = 196)
    assert.ok(seg[1] <= 196.01 && seg[3] <= 196.01 && seg[5] <= 196.01, `overshoot below baseline: ${seg}`);
  }

  // Output only (tok) -> steady 100 per 5m = 1200t/h
  const cOut = makeEnv(snap, { burnUnit: 'tok', burnScope: 'out' });
  cOut.drawTokenChart();
  assert.equal(cOut.elems.burnChartTitle.textContent, 'Output token burn (/h), last 12 h');
  assert.ok(cOut.legend.tokenLegend.includes('1200t/h'), `expected 1200t/h, got ${cOut.legend.tokenLegend}`);
  assert.ok(cOut.legend.tokenLegend.includes('out · smoothed 5m rate'));

  // Embryonic live bucket (<60s elapsed at 12:15:20Z) must be dropped instead of diving to 0
  const snapEmbryonic = {
    ...snap,
    server_time: '2026-12-03T12:15:20Z',
    token_series: [
      mk(0, 10000, 100, 1.0, 0.5),
      mk(5, 10000, 100, 1.0, 0.5),
      mk(10, 10000, 100, 1.0, 0.5),
      mk(15, 200, 2, 0.02, 0.01),
    ],
  };
  const cEmb = makeEnv(snapEmbryonic, { burnUnit: 'usd', burnScope: 'both' });
  cEmb.drawTokenChart();
  assert.ok(cEmb.legend.tokenLegend.includes('$18.0/h'), `embryonic bucket must not drag rate down: ${cEmb.legend.tokenLegend}`);
}

// 3. Legacy 10m series without input/output split hides #burnScopeBar gracefully
{
  const snapLegacy = {
    server_time: '2026-12-03T12:25:00Z',
    peers: [{ id: 'codex' }],
    token_series: [
      { bucket: '2026-12-03T12:00:00Z', peer_id: 'codex', total_tokens: 5000, total_usd: 2.0 },
      { bucket: '2026-12-03T12:10:00Z', peer_id: 'codex', total_tokens: 5000, total_usd: 2.0 },
    ],
  };
  const cLeg = makeEnv(snapLegacy, { burnUnit: 'usd', burnScope: 'out' });
  cLeg.drawTokenChart();
  assert.equal(cLeg.elems.burnScopeBar.hidden, true, 'legacy server without split must hide scope bar');
  assert.ok(cLeg.legend.tokenLegend.includes('smoothed 10m rate'), `legend: ${cLeg.legend.tokenLegend}`);
}

console.log('dashboard_burn_chart: ok');
