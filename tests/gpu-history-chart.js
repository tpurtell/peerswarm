// Run with node tests/gpu-history-chart.js. No browser or dependencies needed.
const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');
const vm = require('node:vm');

const html = fs.readFileSync(path.join(__dirname, '../src/dashboard.html'), 'utf8');
const source = html.slice(html.indexOf('function gpuSeriesBy('), html.indexOf('function shortGpu('))
  + html.slice(html.indexOf('function drawLine('), html.indexOf('function drawTokenChart('))
  + html.slice(html.indexOf('function gpuChartSegments('), html.indexOf('// ---------- Operator access ----------'));
const now = Date.parse('2026-11-30T12:00:30Z');
const span = 4 * 60 * 60 * 1000, t0 = now - span;
let notes = '', frame, mean = [], peak = [], noData = '', width = 360, theme = 'light';
const sandbox = {
  SNAP: {server_time: new Date(now).toISOString()}, SERIES: {gpu_history_series: null, gpu_series: null, server_time: null}, Date, Math, Number,
  ms2: x => Date.parse(x) || 0,
  series: name => sandbox.SNAP[name] || sandbox.SERIES[name] || [],
  gpuKey: p => `${p.host}:${p.gpu_index}`,
  isLocalGpu: p => p.host === 'raptor',
  chartSetup: () => ({w: width, h: 220, ink: '#000', ctx: {fillText: s => {noData = s;}}}),
  chartFrame: (g, pad, max, fmt, start, end, ticks) => { frame = [start, end, ticks]; return {pw: g.w - pad.l - pad.r, ph: g.h - pad.t - pad.b}; },
  cssVar: () => theme === 'dark' ? '#080c16' : '#fff',
  getComputedStyle: () => ({colorScheme: theme}), document: {documentElement: {}}, SANS: 'sans-serif',
  put: (id, value) => { assert.equal(id, 'gpuChartNote'); notes = value; }, esc: s => String(s),
};
vm.createContext(sandbox);
vm.runInContext(source, sandbox);
const realDrawLine = sandbox.drawLine;
sandbox.drawLine = (g, points, color, markEnd) => mean.push({points, color, markEnd});
sandbox.drawGpuPeaks = (g, segments, color) => peak.push({segments, color});
const make = (host, t, avg, max) => ({host, created_at: new Date(t).toISOString(), util_pct: avg, ...(max === undefined ? {} : {util_peak_pct: max})});
const flatten = by => Object.entries(by).flatMap(([key, points]) => points.map(p => ({...p, gpu_index: Number(key.split(':')[1])})));
const raw = flatten({'raptor:0': [make('raptor', now - 45000, 87), make('raptor', now - 30000, 11), make('raptor', now - 15000, 92)]});
function setSeries(recent, history, cached = false) {
  sandbox.SNAP = {server_time: new Date(now).toISOString()};
  sandbox.SERIES = {gpu_series: null, gpu_history_series: null, server_time: cached ? new Date(now).toISOString() : null};
  const target = cached ? sandbox.SERIES : sandbox.SNAP;
  target.gpu_series = recent;
  if (history !== undefined) target.gpu_history_series = history;
}
const tileValues = () => Array.from(sandbox.gpuSeriesBy()['raptor:0'] || [], p => p.util_pct);
function render() { notes = ''; frame = null; mean = []; peak = []; noData = ''; sandbox.drawGpuChart(); }

// Exact boundary, missing one minute (including a partial cutoff bucket), and invalid readings.
assert.equal(vm.runInContext(`gpuChartSegments([[${t0 - 1},99],[${t0},20],[${t0 + 30000},30],[${t0 + 150000},80],[${now + 1},90],[${now},NaN]],${t0},${now},(t,v)=>[t,v]).length`, sandbox), 2);
const history = flatten({
  'raptor:0': [make('raptor', t0, 20, 100), make('raptor', t0 + 30000, 30, 30), make('raptor', t0 + 150000, 80, 80), make('raptor', now - 30000, 40, 70)],
  'raptor:1': [make('raptor', t0, 40, 80), make('raptor', now - 30000, 50, 60)],
  'spark:0': [make('spark', t0, 10, 95), make('spark', now - 30000, 50, 50)],
  'spark2:0': [make('spark2', t0, 30, 60)],
});
// The actual gpuSeriesBy() default serves the tiles unchanged, regardless of
// whether raw/history fields live in the full snapshot or the chart cache.
for (const cached of [false, true]) {
  setSeries(raw, history, cached);
  assert.deepEqual(tileValues(), [87, 11, 92]);
  assert.equal(sandbox.gpuSeriesBy('gpu_history_series')['raptor:0'].length, 4);
}
setSeries(raw, history);
for (const size of [360, 1200]) for (const mode of ['light', 'dark']) {
  width = size; theme = mode; render();
  assert.deepEqual(frame, [t0, now, 4]);
  assert.match(notes, /Solid: 1-minute mean/);
  assert.match(notes, /highest individual peak/);
  assert.match(notes, /partial device coverage/); // spark2 only has first bucket
  assert.equal(peak.length, 3);
  assert(peak[0].segments.some(s => s.some(p => p[1] === 10)), 'short peak reaches 100%');
  assert(mean.length > 3, 'missing minutes split lines');
  assert(mean.some(l => l.markEnd === false), 'intermediate segments have no end dot');
  for (const l of mean) for (const [x, y] of l.points) assert(x >= 40 && x <= size - 12 && y >= 10 && y <= 196);
}

// Old server has recent raw history without peak fields; no manufactured four hours.
setSeries(flatten({'raptor:0': [make('raptor', now - 120000, 40), make('raptor', now - 60000, 50)]}), undefined, true);
render(); assert.deepEqual(frame, [t0, now, 4]); assert.match(notes, /older server/); assert.match(notes, /first to last sample: 0h 1m/);
assert.deepEqual(tileValues(), [40, 50]);
assert(peak.every(l => l.segments.length === 0));
// A legacy full snapshot wins over a stale history cache from a newer server.
setSeries(raw, undefined); sandbox.SERIES.gpu_history_series = history;
render(); assert.match(notes, /older server/); assert.deepEqual(tileValues(), [87, 11, 92]);

// A stopped collection reports stale history, even if it once covered four hours.
setSeries(raw, flatten({'raptor:0': [make('raptor', t0, 20, 100), make('raptor', now - 600000, 50, 60)]}));
render(); assert.match(notes, /newest sample 10m before chart fetch/);

// A normal history fetch cycle must not produce false partial/stale notes
// while the independent live snapshot advances. A genuinely stale cache does.
const complete = flatten(Object.fromEntries([0, 1].map(i => [`raptor:${i}`, Array.from({length: 240}, (_, j) => make('raptor', t0 + j*60000, 40+i, 80))])));
setSeries(raw, complete, true);
for (const age of [0, 30, 60, 90, 119, 130]) {
  sandbox.SNAP.server_time = new Date(now + age*1000).toISOString();
  render(); assert.deepEqual(frame, [t0, now, 4]);
  assert.doesNotMatch(notes, /partial device coverage|newest sample|chart data fetched/);
}
sandbox.SNAP.server_time = new Date(now + 240000).toISOString();
render(); assert.match(notes, /chart data fetched 4m ago/); assert.doesNotMatch(notes, /partial device coverage/);

// Empty/too-old data clears stale legend instead of drawing zero utilization.
setSeries(raw, []); render();
assert.match(noData, /No GPU samples in the last 4 hours/); assert.equal(notes, ''); assert.equal(mean.length, 0);
assert.deepEqual(tileValues(), [87, 11, 92]);
setSeries([], flatten({'raptor:0': [make('raptor', t0 - 60000, 99, 99)]})); render();
assert.match(noData, /No GPU samples in the last 4 hours/);

// Actual drawing helper: no endpoint dots on a multi-point historical
// segment, but isolated samples and the final segment are visible.
let dots = 0;
const ctx = {beginPath(){}, moveTo(){}, lineTo(){}, stroke(){}, fill(){}, arc(){dots++;}};
const g = {ctx, surf:'#fff'};
realDrawLine(g, [[1,2],[3,4]], '#000', false); assert.equal(dots, 0);
realDrawLine(g, [[1,2]], '#000', false); assert.equal(dots, 2);
realDrawLine(g, [[1,2],[3,4]], '#000', true); assert.equal(dots, 4);
console.log('GPU history chart tests passed');
