// Tests for the dashboard's Markdown renderer (src/dashboard.html), which also draws text from outside the swarm
// (GitHub comments). Two things are checked: what it produces, and that the time it takes grows in proportion to the
// text, whatever the text holds.
//
//   node tests/dashboard_md.mjs                      the page in this checkout
//   node tests/dashboard_md.mjs --file other.html    another copy of the page (to see the timing cases fail on an older one)
//   node tests/dashboard_md.mjs --compare old.html   also draw a few thousand generated texts with both and list every difference
//                                                    (--texts N for more of them)
//
// Each timing case runs in its own process with a hard timeout, so a renderer that hangs fails the case and nothing else.
import { readFileSync } from 'node:fs';
import { spawnSync } from 'node:child_process';
import { fileURLToPath } from 'node:url';
import { dirname, join } from 'node:path';

const HERE = dirname(fileURLToPath(import.meta.url));
const arg = (name) => { const i = process.argv.indexOf(name); return i >= 0 ? process.argv[i + 1] : null; };
const FILE = arg('--file') || join(HERE, '..', 'src', 'dashboard.html');

function load(file) { // the renderer's functions, cut out of the page and given the few things they call
  const s = readFileSync(file, 'utf8');
  const cut = (a, b) => { const i = s.indexOf(a); if (i < 0) throw new Error('not found in ' + file + ': ' + a); const j = s.indexOf(b, i); if (j < 0) throw new Error('not found in ' + file + ': ' + b); return s.slice(i, j); };
  const src = [
    'const SNAP = { items: [], artifacts: [] }; const peerOf = () => null; const relArtifact = (p) => p;',
    'const chip = (t, id) => `<chip:${t}:${id}>`;',
    'function urlHost(u) { try { return new URL(u).host; } catch { return ""; } }',
    cut('function esc(s) {', 'function fmtTok(n)'),
    cut('function extHtml(md) {', 'function renderGhInbound'),
    cut('let MD_EXTERNAL = false;', 'function jsonTree('),
    'return { esc, linkify, extHtml, mdDoc, mdInline, mdTint, setExternal: (v) => { MD_EXTERNAL = v; },',
    '  mdFirst: typeof mdFirst === "function" ? mdFirst : null, mdLine: typeof mdLine === "function" ? mdLine : null, mdBody: typeof mdBody === "function" ? mdBody : null };',
  ].join('\n');
  return new Function(src)();
}

// ---- texts built to be slow for a renderer that rescans: long runs of spaces, of its own markers, things left open ----
const rep = (x, n) => x.repeat(Math.max(1, Math.floor(n)));
const CASES = {
  'heading: spaces, hashes, spaces':   (n) => '# a' + rep(' ', n / 3) + rep('#', n / 3) + rep(' ', n / 3) + 'x',
  'heading: long run of spaces':       (n) => '# a' + rep(' ', n) + 'x',
  'heading: spaces then two words':    (n) => '# ' + rep(' ', n) + 'x y',
  'heading: U+2028 in the text':       (n) => '# a' + rep(' ', n) + 'x',
  'heading: only hashes':              (n) => '# ' + rep('#', n),
  'table rule: spaces then a letter':  (n) => 'a|b\n' + rep(' ', n) + 'x',
  'table rule: dash, spaces, letter':  (n) => 'a|b\n-' + rep(' ', n) + 'x',
  'table rule: many cells, bad end':   (n) => 'a|b\n' + rep('|-', n / 2) + 'x',
  'table rule: colons and dashes':     (n) => 'a|b\n' + rep(':-', n / 2) + 'x',
  'list: spaces then U+2028':          (n) => '-' + rep(' ', n) + 'x y',
  'list: indent then a letter':        (n) => rep(' ', n) + 'x',
  'list: deep nesting':                (n) => Array.from({ length: Math.floor(Math.sqrt(n)) }, (_, i) => rep(' ', i * 2) + '- a').join('\n'),
  'rule: dashes then spaces':          (n) => '- - -' + rep(' ', n) + 'x',
  'rule: many dashes, bad end':        (n) => '-' + rep(' -', n / 2) + 'x',
  'fence: opening of many ticks':      (n) => '```' + rep('`', n) + 'x\nabc',
  'fence: almost-closing lines':       (n) => '```\n' + rep('```' + rep(' ', 60) + 'x\n', n / 64),
  'quote: many markers on a line':     (n) => rep('> ', n / 2) + 'x',
  'quote: many quoted lines':          (n) => rep('> a\n', n / 4),
  'link: only opening brackets':       (n) => rep('[', n),
  'link: brackets then one close':     (n) => rep('[', n) + ']',
  'link: only closing brackets':       (n) => rep(']', n),
  'link: "[](" with no end':           (n) => rep('[](', n / 3),
  'link: "[](" then "x y)"':           (n) => rep('[](', n / 3) + 'x y)',
  'link: "](" pairs':                  (n) => rep('](', n / 2),
  'link: address then spaces':         (n) => rep('[a](b', n / 10) + rep(' ', n / 2) + 'y',
  'link: open titles':                 (n) => rep('[a](b "', n / 7),
  'link: title then no bracket':       (n) => rep('[a](b "t" ', n / 10),
  'link: bang brackets':               (n) => rep('![', n / 2),
  'code: only ticks':                  (n) => rep('`', n),
  'code: one tick, long text':         (n) => '`' + rep('a', n),
  'emphasis: "**a" repeated':          (n) => rep('**a', n / 3),
  'emphasis: "*a " repeated':          (n) => rep('*a ', n / 3),
  'emphasis: underscores':             (n) => rep('_a', n / 2),
  'emphasis: tildes':                  (n) => rep('~~a', n / 3),
  'address: closing brackets':         (n) => 'http://a' + rep(')', n),
  'address: trailing full stops':      (n) => 'http://a' + rep('.', n),
  'address: many addresses':           (n) => rep('http://a ', n / 9),
  'address: brackets both ways':       (n) => 'http://a' + rep('(', n / 2) + rep(')', n / 2),
  'table: many columns, short rows':   (n) => rep('|a', n / 8) + '\n' + rep('|-', n / 8) + '\n' + rep('|\n', n / 4),
  'table: long header, many rows':     (n) => '|a|' + rep('h', n / 2) + '|c|d|\n|-|-|-|-|\n|x|' + rep('y', 60) + '|z|w|\n' + rep('|x|y\n', n / 12),
  'table: one row of many cells':      (n) => 'a|b\n-|-\n' + rep('|', n),
  'code block: "/*" never closed':     (n) => '```c\n' + rep('/*', Math.min(n, 39000) / 2),
  'code block: escaped quotes':        (n) => '```js\n"' + rep('\\"', Math.min(n, 39000) / 2),
  'code block: single quotes':         (n) => "```py\n'" + rep("\\'", Math.min(n, 39000) / 2),
  'code block: digits and underscores': (n) => '```js\n' + rep('1_', Math.min(n, 39000) / 2) + 'a',
  'code block: exponents':             (n) => '```js\n' + rep('1e+', Math.min(n, 39000) / 3),
  'code block: hashes':                (n) => '```py\n' + rep('#', Math.min(n, 39000)),
  'many short bad lines':              (n) => rep('# \n[](\n|\n- \n> \n```\n**\n`\nhttp://\n', n / 34),
  'a whole comment, repeated':         (n) => rep('## Result\n\nRan `cargo test` on [the branch](https://example.org/a/b): **57 passed**, 4 failed (see #12).\n\n| case | time |\n|---|---|\n| a | 1.2 |\n\n- one\n- two\n\n> quoted\n\n```sh\necho "done" # ok\n```\n\n', n / 190),
};
const SIZES = [8000, 16000, 32000, 64000];

if (arg('--case')) { // one case in its own process: print the milliseconds, best of three
  const md = load(FILE), text = CASES[arg('--case')](Number(arg('--n')));
  let best = Infinity;
  for (let i = 0; i < 3; i++) { const t = process.hrtime.bigint(); md.extHtml(text); const ms = Number(process.hrtime.bigint() - t) / 1e6; if (ms < best) best = ms; if (ms > 800) break; }
  console.log(best.toFixed(2));
  process.exit(0);
}

let failed = 0;
const check = (name, ok, detail) => { if (!ok) { failed++; console.log('FAIL  ' + name + (detail ? '\n      ' + detail : '')); } };
const md = load(FILE);
const ext = (t) => md.extHtml(t), doc = (t) => md.mdDoc(t, null);

// ---- what it produces ----
const eq = (name, got, want) => check(name, got === want, 'got  ' + JSON.stringify(got) + '\n      want ' + JSON.stringify(want));
eq('heading', doc('# Title'), '<h2 class="md-h1">Title</h2>');
eq('heading, closing hashes', doc('## Title ##'), '<h3 class="md-h2">Title</h3>');
eq('heading, closing hashes and spaces', doc('# a ##   '), '<h2 class="md-h1">a</h2>');
eq('heading, a hash inside', doc('# a # b ##'), '<h2 class="md-h1">a # b</h2>');
eq('heading, hash without a space before it stays', doc('# C#'), '<h2 class="md-h1">C#</h2>');
eq('heading, empty', doc('# '), '<h2 class="md-h1"></h2>');
eq('heading, only closing hashes', doc('# ##'), '<h2 class="md-h1"></h2>');
eq('heading, six levels', doc('###### x'), '<h6 class="md-h6">x</h6>');
eq('seven hashes is not a heading', doc('####### x'), '<p>####### x</p>');
eq('hash without a space is not a heading', doc('#x'), '<p>#x</p>');
eq('heading text holding U+2028 is not a heading', doc('# a b'), '<p># a b</p>');
eq('heading, U+2028 only at the end', doc('# a '), '<h2 class="md-h1">a</h2>');
check('table, outer pipes', /<table><thead><tr><th>a<\/th><th>b<\/th><\/tr><\/thead><tbody><tr><td>1<\/td><td>2<\/td><\/tr><\/tbody>/.test(doc('| a | b |\n|---|---|\n| 1 | 2 |')));
check('table, no outer pipes', /<th>a<\/th><th>b<\/th>.*<td>1<\/td><td>2<\/td>/.test(doc('a | b\n--- | ---\n1 | 2')));
check('table, alignment colons', /<th style="text-align:center">a<\/th><th style="text-align:right">b<\/th>/.test(doc('|a|b|\n|:-:|-:|\n|1|2|')));
check('table, a short row is padded', /<tr><td>1<\/td><td><\/td><td><\/td><\/tr>/.test(doc('|a|b|c|\n|-|-|-|\n|1|')));
check('table rule with an empty cell is not a rule', !/<table/.test(doc('a|b\n-||-\n1|2')));
check('table rule of text is not a rule', !/<table/.test(doc('a|b\nx|y\n1|2')));
check('wide table with long cells has cards', /md-tbl wide cards/.test(doc('|a|b|c|d|\n|-|-|-|-|\n|1|' + 'x'.repeat(60) + '|3|4|')) && /<dt>b<\/dt><dd>x{60}<\/dd>/.test(doc('|a|b|c|d|\n|-|-|-|-|\n|1|' + 'x'.repeat(60) + '|3|4|')));
eq('list', doc('- a\n- b'), '<ul class="md-l"><li>a</li><li>b</li></ul>');
eq('ordered list', doc('3. a\n4. b'), '<ol class="md-l" start="3"><li>a</li><li>b</li></ol>');
eq('list item holding U+2028 is not a list', doc('- a b'), '<p>- a b</p>');
eq('link', doc('[t](https://example.org/a)'), '<p><a href="https://example.org/a" target="_blank" rel="noopener noreferrer">t</a></p>');
eq('link with a title', doc('[t](https://example.org/a "the title")'), '<p><a href="https://example.org/a" target="_blank" rel="noopener noreferrer">t</a></p>');
eq('image becomes a link', doc('![alt](https://example.org/a.png)'), '<p><a href="https://example.org/a.png" target="_blank" rel="noopener noreferrer">image: alt</a></p>');
eq('link, first bracket wins', doc('[a[b](https://example.org/)'), '<p><a href="https://example.org/" target="_blank" rel="noopener noreferrer">a[b</a></p>');
eq('link, other schemes are text', doc('[x](javascript:alert(1))'), '<p>x)</p>');
eq('two links', doc('[a](http://x.org/1) and [b](http://x.org/2)'), '<p><a href="http://x.org/1" target="_blank" rel="noopener noreferrer">a</a> and <a href="http://x.org/2" target="_blank" rel="noopener noreferrer">b</a></p>');
eq('brackets that are not a link', doc('[a] (b) [c]'), '<p>[a] (b) [c]</p>');
eq('address, trailing punctuation outside', doc('see http://x.org/a.'), '<p>see <a href="http://x.org/a" target="_blank" rel="noopener">http://x.org/a</a>.</p>');
eq('address in brackets', doc('(http://x.org/a)'), '<p>(<a href="http://x.org/a" target="_blank" rel="noopener">http://x.org/a</a>)</p>');
eq('address with its own brackets', doc('http://x.org/a_(b)'), '<p><a href="http://x.org/a_(b)" target="_blank" rel="noopener">http://x.org/a_(b)</a></p>');
eq('code block, C comment and string', doc('```c\nint x = 1; /* c */ "s"\n```'), '<pre class="md-code doc"><code>int x = <span class="t-n">1</span>; <span class="t-c">/* c */</span> <span class="t-s">&quot;s&quot;</span></code></pre>');
eq('code block, unclosed comment and quote are plain', doc('```c\n/* open "q\n```'), '<pre class="md-code doc"><code>/* open &quot;q</code></pre>');
eq('code block, python', doc("```py\ndef f(): # c\n  return 'a\\'b'\n```"), '<pre class="md-code doc"><code><span class="t-k">def</span> f(): <span class="t-c"># c</span>\n  <span class="t-k">return</span> <span class="t-s">&#39;a\\&#39;b&#39;</span></code></pre>');
check('outside text: no element from raw HTML', !/<(script|img|iframe)/.test(ext('<script>x</script> <img src=x onerror=1> [a](javascript:x) ![i](http://x.org/i.png)')));
check('outside text: links carry their host', /<a href="https:\/\/example\.org\/a" target="_blank" rel="noopener noreferrer">t<\/a> <span class="exthost">\(example\.org ↗\)<\/span>/.test(ext('[t](https://example.org/a)')));

// ---- time: each case at four sizes, each in its own process ----
// A case fails if it does not finish, or if it is both slow at the largest size and has grown much faster than the text
// did. Eight times the text should take about eight times as long; a renderer that rescans takes sixty-four times. Both
// conditions are needed so that a busy machine, which slows every size alike, does not fail a linear renderer.
const SLOW_MS = 100, GROWTH = 12, HARD_TIMEOUT_MS = 6000;
const rows = [];
for (const name of Object.keys(CASES)) {
  const ms = SIZES.map((n) => {
    const r = spawnSync(process.execPath, [fileURLToPath(import.meta.url), '--file', FILE, '--case', name, '--n', String(n)], { timeout: HARD_TIMEOUT_MS, encoding: 'utf8' });
    return r.status === 0 ? Number(r.stdout.trim()) : null;   // null: timed out, or the renderer threw
  });
  rows.push([name, ms]);
  const first = ms[0], worst = ms[ms.length - 1];
  check('time: ' + name, ms.every((x) => x != null) && !(worst > SLOW_MS && worst > GROWTH * Math.max(first, 1)), 'ms at ' + SIZES.join('/') + ': ' + ms.map((x) => x == null ? 'over ' + HARD_TIMEOUT_MS : x.toFixed(1)).join(' / '));
}
console.log('\nmilliseconds for one comment of ' + SIZES.map((n) => n / 1000 + 'k').join(', ') + ' characters (each in its own process; "-" = over ' + HARD_TIMEOUT_MS + ' ms or an error)');
for (const [name, ms] of rows) console.log('  ' + name.padEnd(38) + ms.map((x) => (x == null ? '-' : x.toFixed(1)).padStart(9)).join(''));

// ---- optional: the same texts through another copy of the page, every difference listed ----
if (arg('--compare')) {
  const old = load(arg('--compare'));
  let seed = 12345; const rnd = (k) => { seed = (seed * 1103515245 + 12345) & 0x7fffffff; return seed % k; };
  const ATOMS = ['#', '# ', '## ', ' ', '  ', '\n', '\n\n', '|', '-', '---', ':', '[', ']', '(', ')', '![', '](', '"', "'", '`', '```', '```c\n', '```py\n', '```js\n', '*', '**', '_', '__', '~~', '>', '> ', '- ', '1. ', 'a', 'b c', 'x', '1', '1.5e3', '/*', '*/', '//', '\\', '\\"', 'http://x.org/a', 'https://e.org/b)', '.', '!', ' ', '\t', 'if', 'def ', '<b>', '&'];
  const gen = () => { let t = ''; const k = 1 + rnd(40); for (let i = 0; i < k; i++) t += ATOMS[rnd(ATOMS.length)]; return t; };
  let diffs = 0, shown = 0, total = 0;
  const cmp = (label, a, b, input) => { total++; if (a !== b) { diffs++; if (shown++ < 12) console.log('DIFF  ' + label + '\n      in  ' + JSON.stringify(input) + '\n      old ' + JSON.stringify(a) + '\n      new ' + JSON.stringify(b)); } };
  const safe = (f) => { try { return f(); } catch (e) { return 'threw ' + e.message; } };
  for (let i = 0, k = Number(arg('--texts')) || 6000; i < k; i++) {
    const t = gen();
    cmp('outside text', safe(() => old.extHtml(t)), safe(() => md.extHtml(t)), t);
    cmp('document', safe(() => old.mdDoc(t, null)), safe(() => md.mdDoc(t, null)), t);
    cmp('address', safe(() => old.linkify(t)), safe(() => md.linkify(t)), t);
    for (const lang of ['c', 'js', 'py', 'rust', 'sh', 'json']) cmp('code ' + lang, safe(() => old.mdTint(t, lang)), safe(() => md.mdTint(t, lang)), t);
  }
  console.log(`\ncompared ${total} drawings with ${arg('--compare')}: ${diffs} differ`);
}
console.log(failed ? `\n${failed} check(s) failed` : '\nall checks passed');
process.exit(failed ? 1 : 0);
