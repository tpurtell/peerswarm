// Run with node tests/gpu-history-chart.js. No browser or dependencies needed.
const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');
const vm = require('node:vm');

const html = fs.readFileSync(path.join(__dirname, '../src/dashboard.html'), 'utf8');
const source = html.slice(html.indexOf('function gpuChartSegments('), html.indexOf('// ---------- Operator access ----------'));
const now = Date.parse('2026-11-30T12:00:30Z');
const span = 4 * 60 * 60 * 1000, t0 = now - span;
let data = {}, notes = '', frame, mean = [], peak = [], noData = '', width = 360, theme = 'light';
const sandbox = {
  SNAP: {server_time: new Date(now).toISOString()}, Date, Math, Number,
  ms2: x => Date.parse(x) || 0,
  gpuSeriesBy: () => JSON.parse(JSON.stringify(data)),
  isLocalGpu: p => p.host === 'raptor',
  chartSetup: () => ({w: width, h: 220, ink: '#000', ctx: {fillText: s => {noData = s;}}}),
  chartFrame: (g, pad, max, fmt, start, end) => { frame = [start, end]; return {pw: g.w - pad.l - pad.r, ph: g.h - pad.t - pad.b}; },
  drawLine: (g, points, color) => mean.push({points, color}),
  cssVar: () => theme === 'dark' ? '#080c16' : '#fff',
  getComputedStyle: () => ({colorScheme: theme}), document: {documentElement: {}}, SANS: 'sans-serif',
  put: (id, value) => { assert.equal(id, 'gpuChartNote'); notes = value; }, esc: s => String(s),
};
vm.createContext(sandbox);
vm.runInContext(source, sandbox);
sandbox.drawGpuPeaks = (g, segments, color) => peak.push({segments, color});
const make = (host, t, avg, max) => ({host, created_at: new Date(t).toISOString(), util_pct: avg, ...(max === undefined ? {} : {util_peak_pct: max})});
function render() { notes = ''; frame = null; mean = []; peak = []; noData = ''; sandbox.drawGpuChart(); }

// Exact boundary, missing one minute (including a partial cutoff bucket), and invalid readings.
assert.equal(vm.runInContext(`gpuChartSegments([[${t0 - 1},99],[${t0},20],[${t0 + 30000},30],[${t0 + 150000},80],[${now + 1},90],[${now},NaN]],${t0},${now},(t,v)=>[t,v]).length`, sandbox), 2);
data = {
  'raptor:0': [make('raptor', t0, 20, 100), make('raptor', t0 + 30000, 30, 30), make('raptor', t0 + 150000, 80, 80), make('raptor', now - 30000, 40, 70)],
  'raptor:1': [make('raptor', t0, 40, 80), make('raptor', now - 30000, 50, 60)],
  'spark:0': [make('spark', t0, 10, 95), make('spark', now - 30000, 50, 50)],
  'spark2:0': [make('spark2', t0, 30, 60)],
};
for (const size of [360, 1200]) for (const mode of ['light', 'dark']) {
  width = size; theme = mode; render();
  assert.deepEqual(frame, [t0, now]);
  assert.match(notes, /Solid: 1-minute mean/);
  assert.match(notes, /highest individual peak/);
  assert.doesNotMatch(notes, /observed span/);
  assert.equal(peak.length, 3);
  assert(peak[0].segments.some(s => s.some(p => p[1] === 10)), 'short peak reaches 100%');
  assert(mean.length > 3, 'missing minutes split lines');
  for (const l of mean) for (const [x, y] of l.points) assert(x >= 40 && x <= size - 12 && y >= 10 && y <= 196);
}

// Old server has recent raw history without peak fields; no manufactured four hours.
data = {'raptor:0': [make('raptor', now - 120000, 40), make('raptor', now - 60000, 50)]};
render(); assert.deepEqual(frame, [t0, now]); assert.match(notes, /older server/); assert.match(notes, /0h 2m observed span/);
assert(peak.every(l => l.segments.length === 0));

// Empty/too-old data clears stale legend instead of drawing zero utilization.
data = {'raptor:0': [make('raptor', t0 - 60000, 99, 99)]}; render();
assert.match(noData, /No GPU samples in the last 4 hours/); assert.equal(notes, ''); assert.equal(mean.length, 0);
console.log('GPU history chart tests passed');
