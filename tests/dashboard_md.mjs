// Tests for the dashboard's Markdown renderer (src/dashboard.html), which also draws text from outside the swarm
// (GitHub comments). Two things are checked: what it produces, and that the time it takes grows in proportion to the
// text, whatever the text holds.
//
//   node tests/dashboard_md.mjs                      the page in this checkout
//   node tests/dashboard_md.mjs --file other.html    another copy of the page (to see the timing cases fail on an older one)
//   node tests/dashboard_md.mjs --compare old.html   also draw a few thousand generated texts with both and list every difference
//                                                    (--texts N for more of them)
//   node tests/dashboard_md.mjs --no-timing          only what it produces (a few seconds)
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
    'const SNAP = { items: [{ id: 1 }, { id: 36 }], artifacts: [], github_repo: "example-org/example-engine" }; const peerOf = (p) => (p === "claude" ? {} : null); const relArtifact = (p) => p;',
    'const chip = (t, id) => `<chip:${t}:${id}>`; const chatBodyRef = (_, read) => read();',
    'function urlHost(u) { try { return new URL(u).host; } catch { return ""; } }',
    cut('function esc(s) {', 'function fmtTok(n)'),
    cut('function extHtml(md) {', 'function renderGhInbound'),
    cut('let MD_EXTERNAL = false;', 'function jsonTree('),
    'const opt = (f) => { try { return eval(f); } catch { return null; } };',
    'return { esc, linkify, extHtml, mdDoc, mdInline, mdTint, fmtRefs, setExternal: (v) => { MD_EXTERNAL = v; },',
    '  mdFirst: opt("mdFirst"), mdLine: opt("mdLine"), mdBody: opt("mdBody"), mdPreview: opt("mdPreview"), mdCut: opt("mdCut"), CI: { item: true },',
    '  mdLinks: opt("mdLinks"), mdOneLine: opt("mdOneLine"), mdDropOdd: opt("mdDropOdd"), refAbsArtifact: opt("refAbsArtifact"), refCodeArtifact: opt("refCodeArtifact"),',
    '  mdLabel: opt("mdLabel"), mdPlain: opt("mdPlain"), msgBody: opt("msgBody"), askAnswer: opt("askAnswer"), setRepo: (v) => { SNAP.github_repo = v; } };',
  ].join('\n');
  const md = new Function(src)();
  md.missing = NEEDED.filter((n) => md[n] == null);   // looked up by name: a function renamed, or moved out of the parts of the page read above, is not found
  return md;
}
// The functions the message, reference and scanner checks are run through. On the page in this checkout every one of
// them must be there: a check that cannot find its function fails, it is not skipped. An older page given with --file
// or --compare may lack some; then the checks that need them do not run, and that is said.
const NEEDED = ['mdFirst', 'mdLine', 'mdBody', 'mdPreview', 'mdCut', 'mdLinks', 'mdOneLine', 'mdDropOdd', 'refAbsArtifact', 'refCodeArtifact', 'mdLabel', 'mdPlain', 'msgBody', 'askAnswer'];

// ---- texts built to be slow for a renderer that rescans: long runs of spaces, of its own markers, things left open ----
const rep = (x, n) => x.repeat(Math.max(1, Math.floor(n)));
const CASES = {
  'heading: spaces, hashes, spaces':   (n) => '# a' + rep(' ', n / 3) + rep('#', n / 3) + rep(' ', n / 3) + 'x',
  'heading: long run of spaces':       (n) => '# a' + rep(' ', n) + 'x',
  'heading: spaces then two words':    (n) => '# ' + rep(' ', n) + 'x y',
  'heading: U+2028 in the text':       (n) => '# a' + rep('\u2028', n) + 'x',
  'heading: only hashes':              (n) => '# ' + rep('#', n),
  'table rule: spaces then a letter':  (n) => 'a|b\n' + rep(' ', n) + 'x',
  'table rule: dash, spaces, letter':  (n) => 'a|b\n-' + rep(' ', n) + 'x',
  'table rule: many cells, bad end':   (n) => 'a|b\n' + rep('|-', n / 2) + 'x',
  'table rule: colons and dashes':     (n) => 'a|b\n' + rep(':-', n / 2) + 'x',
  'list: deep nesting then many blank lines': (n) => { let t = ''; for (let k = 0; k < 150; k++) t += rep(' ', 2 * k) + '- a\n'; return t + rep('\n', n / 2) + 'x'; },
  'list: spaces then U+2028':          (n) => '-' + rep(' ', n) + 'x\u2028y',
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
// ---- the same for text the swarm writes (mail, asks, chat, comments), which also has references made into chips ----
// via: body = a whole message, line = one line in a row, preview = what a closed row shows, cut = a text the server cut
// short, refs = a title or subject. Run only against a page that has these (they came with message rendering).
const MSG = {
  'line: a long run of spaces':               ['line', (n) => 'a' + rep(' ', n) + 'x'],
  'line: spaces between line breaks':         ['line', (n) => rep(' ', n / 2) + '\n' + rep(' ', n / 2) + 'x'],
  'line: many line breaks':                   ['line', (n) => rep('a\n', n / 2)],
  'preview: heading, spaces, hashes':         ['preview', (n) => '# a' + rep(' ', n / 3) + rep('#', n / 3) + rep(' ', n / 3) + 'x'],
  'preview: heading, long run of spaces':     ['preview', (n) => '# a' + rep(' ', n) + 'x'],
  'preview: heading of many bold markers':    ['preview', (n) => '# ' + rep('**a', n / 3)],
  'preview: heading of many ticks':           ['preview', (n) => '# ' + rep('`a', n / 2) + '`'],
  'preview: table rule of spaces':            ['preview', (n) => 'a|b\n' + rep(' ', n) + 'x\ntext'],
  'preview: many table lines first':          ['preview', (n) => rep('|a|b|\n', n / 6) + 'text'],
  'preview: many blank and quote lines':      ['preview', (n) => rep('>\n\n', n / 3) + 'text'],
  'preview: list marker, long indent':        ['preview', (n) => rep(' ', n) + '- x'],
  'preview: many digits then a letter':       ['preview', (n) => rep('1', n) + 'x'],
  'preview: a paragraph of bold markers':     ['preview', (n) => rep('**a', n / 3)],
  'cut: many bold markers, odd':              ['cut', (n) => rep('**a', n / 3 | 1)],
  'cut: many ticks, odd':                     ['cut', (n) => rep('`a', n / 2 | 1)],
  'cut: many fences':                         ['cut', (n) => rep('```\na\n', n / 6)],
  'cut: many table rows at the end':          ['cut', (n) => 'text\n' + rep('|a|b|\n', n / 6)],
  'body: path with many "/work/data/"':       ['body', (n) => 'see /x' + rep('/work/data/a', n / 12)],
  'body: path with many segments':            ['body', (n) => 'see ' + rep('/a', n / 2)],
  'body: path, many dots, no ending':         ['body', (n) => 'see /x/work/data/' + rep('a.', n / 2) + '!'],
  'body: code holding such a path':           ['body', (n) => '`/x' + rep('/work/data/2026/a', n / 17) + '`'],
  'body: code holding many segments':         ['body', (n) => '`' + rep('a/', n / 2) + 'b`'],
  'body: data path, many dots':               ['body', (n) => 'data/2026/' + rep('a.md-', n / 5) + '!'],
  'body: data paths repeated':                ['body', (n) => rep('(data/2026/a', n / 12)],
  'body: file and many line numbers':         ['body', (n) => 'src/a.rs:1' + rep(',1', n / 2) + 'x'],
  'body: many path segments, no file':        ['body', (n) => rep('a/', n / 2) + 'b'],
  'body: branch with many segments':          ['body', (n) => 'work/claude/' + rep('a/', n / 2)],
  'body: many branches':                      ['body', (n) => rep('work/claude/a ', n / 14)],
  'body: owner/repo, long names':             ['body', (n) => rep('a' + rep('b', 38) + '/' + rep('c', 100) + 'x ', n / 142)],
  'body: "GH" then spaces':                   ['body', (n) => 'GH' + rep(' ', n) + 'x'],
  'body: "GH", spaces, colon, spaces':        ['body', (n) => 'GH' + rep(' ', n / 2) + ':' + rep(' ', n / 2) + 'x'],
  'body: "GitHub pull" then spaces':          ['body', (n) => 'GitHub' + rep(' ', n / 2) + 'pull' + rep(' ', n / 2) + 'x'],
  'body: many "GH #1"':                       ['body', (n) => rep('GH #1 ', n / 6)],
  'body: "GH #1" with a long list':           ['body', (n) => 'GH #1' + rep(', #2', n / 4) + 'x'],
  'body: "issues #1" with a long list':       ['body', (n) => 'issues #1' + rep('/#2', n / 3) + 'x'],
  'body: "issue" then spaces':                ['body', (n) => 'issue' + rep(' ', n) + 'x'],
  'body: "item #1" with a long list':         ['body', (n) => 'items #1' + rep(', #2', n / 4) + 'x'],
  'body: "item #1" list of "and"':            ['body', (n) => 'items #1' + rep(' and #2', n / 7) + 'x'],
  'body: "item" then spaces':                 ['body', (n) => 'item #1' + rep(' ', n) + 'x'],
  'body: "item #1", spaces, "and", spaces':   ['body', (n) => 'item #1' + rep(' ', n / 2) + 'and' + rep(' ', n / 2) + 'x'],
  'body: many bare "#1" in item text':        ['item', (n) => rep('#1 ', n / 3)],
  'body: many words':                         ['body', (n) => rep('item review merge ask job mail PR issue GH GitHub ', n / 50)],
  'body: asterisks around words':             ['body', (n) => rep(' *a b', n / 5)],
  'body: one asterisk, long text':            ['body', (n) => ' *a' + rep(' b', n / 2)],
  'body: link labels with references':        ['body', (n) => rep('[GH #1 `c` item #36](http://x.org/a) ', n / 37)],
  'refs: a title of many references':         ['refs', (n) => rep('item #1, review #2 / GH #3 ', n / 27)],
  'refs: a title of spaces':                  ['refs', (n) => 'item' + rep(' ', n) + 'x'],
  'item: GH then one long list':              ['item', (n) => 'GH #1' + rep('/#2', n / 3)],
  'item: many "GH #1, "':                     ['item', (n) => rep('GH #1, ', n / 7)],
  'item: "issues #1" then " and #2" many':    ['item', (n) => 'issues #1' + rep(' and #2', n / 7)],
  'item: GH #1, spaces, "and", many':         ['item', (n) => rep('GH #1' + rep(' ', 40) + 'and ', n / 49)],
  'item: one GH #1 then spaces':              ['item', (n) => 'GH #1' + rep(' ', n) + 'x'],
  'item: owner/repo lists':                   ['item', (n) => rep('a/b#1/#2, #3 ', n / 13)],
  'item: file paths with a hash':             ['item', (n) => rep('src/a.html#1 docs/b.md#2 ', n / 25)],
  'item: "PR #1" with a long list':           ['item', (n) => 'PR #1' + rep(', #2', n / 4) + 'x'],
  'item: "pull request" then spaces':         ['item', (n) => 'pull request' + rep(' ', n) + 'x'],
  'item: many "PR #1 and "':                  ['item', (n) => rep('PR #1 and ', n / 10)],
  'item: "PRs #1", spaces, "and", many':      ['item', (n) => rep('PRs #1' + rep(' ', 40) + 'and ', n / 50)],
  'cut: table rows without leading pipes':    ['cut', (n) => 'Intro\n\n' + rep('a | b\n--- | ---\n', n / 16)],
  'cut: lines with pipes, no table':          ['cut', (n) => rep('a | b\n', n / 6)],
  'cut: fences of both kinds':                ['cut', (n) => rep('```\n~~~\n', n / 8)],
  'preview: tables without leading pipes':    ['preview', (n) => rep('a | b\n--- | ---\n1 | 2\n\n', n / 22) + 'x'],
  'preview: an open fence':                   ['preview', (n) => '````\n' + rep('```\n~~~\n', n / 8)],
  'body: links with code and refs in labels': ['body', (n) => rep('[`c` GH #1 **b**](http://x.org/a) ', n / 34)],
  'body: a whole message, repeated':          ['body', (n) => rep('## Status\n\nMerged work/claude/a@1234abc (review #12, item #36). See data/2026/11/30/report.md and src/a.rs:10.\n\n| a | b |\n|---|---|\n| 1 | 2 |\n\n- GH #7 closed\n- merge #37 queued\n\n', n / 180)],
};
const VIA = {
  body: (md, t) => md.mdBody(t), item: (md, t) => md.mdBody(t, md.CI), line: (md, t) => md.mdLine(t), preview: (md, t) => md.mdPreview(t), cut: (md, t) => md.mdBody(md.mdCut(t)), refs: (md, t) => md.fmtRefs(t),
};
const SIZES = [8000, 16000, 32000, 64000];

if (arg('--case')) { // one case in its own process: print the milliseconds, best of three
  const md = load(FILE), name = arg('--case'), msg = MSG[name];
  const text = (msg ? msg[1] : CASES[name])(Number(arg('--n'))), run = msg ? (t) => VIA[msg[0]](md, t) : (t) => md.extHtml(t);
  let best = Infinity;
  for (let i = 0; i < 3; i++) { const t = process.hrtime.bigint(); run(text); const ms = Number(process.hrtime.bigint() - t) / 1e6; if (ms < best) best = ms; if (ms > 800) break; }
  console.log(best.toFixed(2));
  process.exit(0);
}

let failed = 0, ran = 0;
const check = (name, ok, detail) => { ran++; if (!ok) { failed++; console.log('FAIL  ' + name + (detail ? '\n      ' + detail : '')); } };
const md = load(FILE);
if (md.missing.length && !arg('--file')) {
  for (const n of md.missing) check(`the page has the function ${n} where the tests read it`, false, `${n} was not found: renamed, or moved out of the part of ${FILE} the tests load. The checks that need it cannot run.`);
  console.log(`\n${failed} check(s) failed; nothing else was run`);
  process.exit(1);
}
if (md.missing.length) console.log(`NOT RUN on ${FILE}: the checks that need ${md.missing.join(', ')} (this page does not have ${md.missing.length === 1 ? 'it' : 'them'})`);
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
eq('heading text holding U+2028 is not a heading', doc('# a\u2028b'), '<p># a\u2028b</p>');
eq('heading, U+2028 only at the end', doc('# a\u2028'), '<h2 class="md-h1">a</h2>');
check('table, outer pipes', /<table><thead><tr><th>a<\/th><th>b<\/th><\/tr><\/thead><tbody><tr><td>1<\/td><td>2<\/td><\/tr><\/tbody>/.test(doc('| a | b |\n|---|---|\n| 1 | 2 |')));
check('table, no outer pipes', /<th>a<\/th><th>b<\/th>.*<td>1<\/td><td>2<\/td>/.test(doc('a | b\n--- | ---\n1 | 2')));
check('table, alignment colons', /<th style="text-align:center">a<\/th><th style="text-align:right">b<\/th>/.test(doc('|a|b|\n|:-:|-:|\n|1|2|')));
check('table, a short row is padded', /<tr><td>1<\/td><td><\/td><td><\/td><\/tr>/.test(doc('|a|b|c|\n|-|-|-|\n|1|')));
check('table rule with an empty cell is not a rule', !/<table/.test(doc('a|b\n-||-\n1|2')));
check('table rule of text is not a rule', !/<table/.test(doc('a|b\nx|y\n1|2')));
check('wide table with long cells has cards', /md-tbl wide cards/.test(doc('|a|b|c|d|\n|-|-|-|-|\n|1|' + 'x'.repeat(60) + '|3|4|')) && /<dt>b<\/dt><dd>x{60}<\/dd>/.test(doc('|a|b|c|d|\n|-|-|-|-|\n|1|' + 'x'.repeat(60) + '|3|4|')));
eq('list', doc('- a\n- b'), '<ul class="md-l"><li>a</li><li>b</li></ul>');
eq('ordered list', doc('3. a\n4. b'), '<ol class="md-l" start="3"><li>a</li><li>b</li></ol>');
eq('list item holding U+2028 is not a list', doc('- a\u2028b'), '<p>- a\u2028b</p>');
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

// ---- the one-pass scanners find exactly what the patterns they replaced found (generated texts, fixed seed) ----
{
  let seed = 987654321; const rnd = (k) => { seed = (seed * 1103515245 + 12345) & 0x7fffffff; return seed % k; };
  const gen = (atoms, max) => { let t = ''; for (let i = 0, k = 1 + rnd(max); i < k; i++) t += atoms[rnd(atoms.length)]; return t; };
  const same = (name, count, atoms, max, oldFn, newFn) => {
    let bad = null;
    for (let i = 0; i < count && !bad; i++) { const t = gen(atoms, max), a = oldFn(t), b = newFn(t); if (a !== b) bad = [t, a, b]; }
    check('same as the pattern: ' + name, !bad, bad && 'in  ' + JSON.stringify(bad[0]) + '\n      pattern ' + JSON.stringify(bad[1]) + '\n      scanner ' + JSON.stringify(bad[2]));
  };
  if (md.mdLinks) same('links', 40000, ['[', ']', '(', ')', '!', '"', ' ', '  ', 'a', 'b c', '\n', '](', '[](', 'http://x.org/a', '\t', '\u2028', '\\'], 24,
    (t) => t.replace(/(!?)\[([^\]\n]*)\]\(\s*([^)\s]+)(?:\s+"[^"]*")?\s*\)/g, (m, b, x, u) => `<${b}|${x}|${u}>`), (t) => md.mdLinks(t, (b, x, u) => `<${b}|${x}|${u}>`));
  if (md.refAbsArtifact) same('artifact paths in text', 40000, ['/', '//', 'work', 'data', '/work/data/', '/work/', 'a', 'B_1', '.md', '.', '-', '@', '+', ' ', '(', ',', '.toolongext', '.x1', '\n', '&amp;'], 16,
    (t) => t.replace(/(^|[\s(])((?:\/[\w.@+-]+)+\/work\/(data\/[\w.@+\/-]+\.[a-z0-9]{1,6}))(?![\w\/])/g, (m, pre, full, rel) => pre + '<' + rel + '>'), (t) => md.refAbsArtifact(t, (rel) => '<' + rel + '>'));
  if (md.refCodeArtifact) same('artifact path as a code span', 40000, ['/', '//', 'work', 'data', '/work/data/', '/work/', 'data/2026/', '2026', '20', 'a', 'B_1', '.md', '.', '-', '@', ' ', '.toolongext', '.x1'], 12,
    (t) => { const m = /^(?:(?:\/[\w.@+-]+)+\/work\/)?(data\/20\d\d\/[\w.@+\/-]+\.[a-z0-9]{1,6})$/.exec(t); return m ? m[1] : ''; }, (t) => md.refCodeArtifact(t));
  if (md.mdOneLine) same('line breaks to spaces', 20000, [' ', '\n', 'a', '\t', 'b c', '\u2028', '\n\n'], 12, (t) => t.replace(/\s*\n\s*/g, ' '), (t) => md.mdOneLine(t));
  if (md.mdDropOdd) same('unpaired markers', 20000, ['*', '**', '`', 'a', ' ', '***', 'b'], 14,
    (t) => { if ((t.match(/\*\*/g) || []).length % 2) t = t.replace(/\*\*(?!.*\*\*)/, ''); if ((t.match(/`/g) || []).length % 2) t = t.replace(/`(?!.*`)/, ''); return t; }, (t) => md.mdDropOdd(t));
}
if (md.mdBody) { // ---- messages: what the line, preview and cut forms produce ----
  eq('line: breaks become one space', md.mdLine('a  \n\n  b\nc'), 'a b c');
  eq('preview: a heading alone is the preview', md.mdFirst('# Title ##\n\n| a | b |\n|---|---|\n| 1 | 2 |'), 'Title');
  eq('preview: the first paragraph under a heading is the preview', md.mdFirst('# Title ##\n\ntext\nmore\n\nlater'), 'text more');
  eq('preview: of two headings with nothing under them, the first', md.mdFirst('# One\n## Two'), 'One');
  eq('preview: a paragraph before a heading', md.mdFirst('First line\n# Title'), 'First line');
  eq('preview: a table is skipped', md.mdFirst('| a | b |\n|---|---|\n| 1 | 2 |\n\nAfter.'), 'After.');
  check('preview: a long heading is cut like a long paragraph', md.mdFirst('# ' + 'word '.repeat(200)).length <= 301 && md.mdFirst('# ' + 'word '.repeat(200)).endsWith('…'));
  eq('preview: a heading cut inside bold loses the marker', md.mdFirst('# **' + 'word '.repeat(200)).slice(0, 9), 'word word');
  eq('cut: a table stump is dropped', md.mdCut('Intro:\n\n| A | B |\n|--'), 'Intro: …');
  eq('cut: an unpaired bold marker is dropped', md.mdCut('A **bold start that is cu'), 'A bold start that is cu …');
  check('message: an artifact path written in full is one chip', md.mdBody('see /home/x/repo/work/data/2026/11/30/report.md.').includes('<chip:artifact:data/2026/11/30/report.md>'));
  // ---- review #189 ----
  const A = (href, label) => `<a href="${href}" target="_blank" rel="noopener noreferrer">${label}</a>`, GHU = 'https://github.com/example-org/example-engine';
  const ghA = (path, label) => A(GHU + path, label), CI = { item: true }, refs = (t) => md.fmtRefs(t, CI);
  // I2: the text of a link is text. Code in it is plain code; nothing in it becomes a link, a chip or a button.
  eq('link label: code', md.mdLine('[`foo`](https://example.com)'), A('https://example.com', '<code>foo</code>'));
  eq('link label: a GitHub reference stays text', md.mdLine('[GH #12](https://example.com)'), A('https://example.com', 'GH #12'));
  eq('link label: bold, an item, a branch in code', md.mdLine('[**bold** item #1 `work/claude/x`](https://example.com)'), A('https://example.com', '<b>bold</b> item #1 <code>work/claude/x</code>'));
  eq('link label: an image link', md.mdLine('![GH #12 `c`](https://example.com/a.png)'), A('https://example.com/a.png', 'image: GH #12 <code>c</code>'));
  eq('link label: code before and inside', md.mdLine('`a` [`b` c](https://example.com) `d`'), '<code>a</code> ' + A('https://example.com', '<code>b</code> c') + ' <code>d</code>');
  eq('link label: outside the link the same text is still live', md.mdLine('GH #12 [GH #12](https://example.com) item #36'), ghA('/issues/12', 'GH #12') + ' ' + A('https://example.com', 'GH #12') + ' <chip:item:36>');
  check('link label: an address that is not allowed leaves text, no link', !/<a |href/.test(md.mdLine('[GH #12 `c`](javascript:x)')) && md.mdLine('[GH #12 `c`](javascript:x)').includes('GH #12 <code>c</code>'));
  // nothing interactive inside a link, and no placeholder character in what is drawn, whatever the label holds
  const nestedIn = (html) => { let depth = 0, bad = ''; html.replace(/<\/?a\b[^>]*>|<chip:[^>]*>|<[a-z]+\b[^>]*(?:role="button"|data-act=)[^>]*>/g, (tag) => { if (/^<\/a/.test(tag)) depth = Math.max(0, depth - 1); else { if (depth > 0 && !bad) bad = tag; if (/^<a\b/.test(tag)) depth++; } return tag; }); return bad; };
  const LAB = ['GH #12', 'GitHub PR #7', 'PR #7', 'item #1', '#36', 'example-org/other#5', '`foo`', '`work/claude/x`', '`data/2026/11/30/r.md`', '`[NIT]`', '`src/a.rs:10`', 'work/claude/x@1234abc', 'data/2026/11/30/r.md', 'src/a.rs:10', '**b**', '*i*', 'https://in.example/x', '\u00000\u0000', '\u00001\u0000', '\u00010\u0001', '\u00020\u0002', '[NIT]', 'plain'];
  const URLS = ['https://example.com/a', 'http://x.org', 'data/2026/11/30/r.md', 'javascript:x', '#frag'];
  let labelRuns = 0, labelBad = '';
  for (let i = 0; i < LAB.length && !labelBad; i++) for (let j = 0; j < LAB.length && !labelBad; j++) for (const u of URLS) for (const bang of ['', '!']) {
    const t = 'x `pre` [first](https://first.example) ' + bang + '[' + LAB[i] + ' ' + LAB[j] + '](' + u + ') ' + LAB[j] + ' y';
    for (const [via, f] of [['body', (x) => md.mdBody(x)], ['item', (x) => md.mdBody(x, CI)], ['line', (x) => md.mdLine(x)], ['preview', (x) => md.mdPreview(x)], ['outside', (x) => md.extHtml(x)], ['doc', (x) => md.mdDoc(x, 'data/2026/11/30/')]]) {
      const html = f(t); labelRuns++;
      const n = nestedIn(html), nul = /[\u0000-\u0002]/.test(html);
      if (n || nul) { labelBad = via + ': ' + JSON.stringify(t) + ' -> ' + (n ? 'inside a link: ' + n : 'a placeholder character') + ' in ' + JSON.stringify(html); break; }
    }
    if (labelBad) break;
  }
  check(`link labels: no link, chip or button inside a link, no placeholder character (${labelRuns} drawings)`, !labelBad, labelBad);
  check('link label: outside text gets no chip anywhere', !/<chip:/.test(md.extHtml('[item #36 `work/claude/x`](https://example.com) item #1')));
  // I3: a list after a reference is all that kind of reference; in an item's text no number of it becomes an item
  eq('list: GH #12/#36', refs('GH #12/#36'), ghA('/issues/12', 'GH #12') + '/' + ghA('/issues/36', '#36'));
  eq('list: GH #12, #36 and #1', refs('GH #12, #36 and #1'), ghA('/issues/12', 'GH #12') + ', ' + ghA('/issues/36', '#36') + ' and ' + ghA('/issues/1', '#1'));
  eq('list: GitHub PRs #12 + #36', refs('GitHub PRs #12 + #36'), ghA('/pull/12', 'GitHub PRs #12') + ' + ' + ghA('/pull/36', '#36'));
  eq('list: gh:#12/#36', refs('gh:#12/#36'), ghA('/issues/12', 'gh:#12') + '/' + ghA('/issues/36', '#36'));
  eq('list: issues #12/#36 is text', refs('issues #12/#36'), 'issues #12/#36');
  eq('list: PRs #12, #36 are pull requests', refs('PRs #12, #36'), ghA('/pull/12', 'PRs #12') + ', ' + ghA('/pull/36', '#36'));
  eq('list: pull request #1 and #36 are pull requests', refs('pull request #1 and #36.'), ghA('/pull/1', 'pull request #1') + ' and ' + ghA('/pull/36', '#36') + '.');
  eq('list: issue #12 & #36 is text', refs('issue #12 & #36'), 'issue #12 &amp; #36');
  eq('list: another repository', refs('example-org/other#12/#36'), A('https://github.com/example-org/other/issues/12', 'example-org/other#12') + '/' + A('https://github.com/example-org/other/issues/36', '#36'));
  eq('list: items are still items', refs('item #1/#36'), '<chip:item:1>/<chip:item:36>');
  eq('list: a bare number in an item text is still that item', refs('see #36, then GH #12'), 'see <chip:item:36>, then ' + ghA('/issues/12', 'GH #12'));
  eq('list: the list ends where the words change', refs('GH #12 and item #36'), ghA('/issues/12', 'GH #12') + ' and <chip:item:36>');
  check('list: the same in a message body', md.mdBody('GH #12/#36 and issues #1, #36', CI).includes(ghA('/issues/36', '#36')) && !/<chip:item/.test(md.mdBody('GH #12/#36 and issues #1, #36', CI)));
  // ---- one number, many things: #36 is an item, a review, a job, a message, a merge and an old GitHub issue at once ----
  const plain = (t) => md.fmtRefs(t);            // text that does not belong to an item
  eq('same number: "issue #36" is not linked', plain('see issue #36'), 'see issue #36');
  eq('same number: "issue #36" in an item\'s text is not taken for the item either', refs('see issue #36'), 'see issue #36');
  eq('same number: the written kinds go where they say', plain('item #36, review #36, job #36, mail #36, merge #36, ask #36'), '<chip:item:36>, <chip:review:36>, <chip:job:36>, <chip:mail:36>, <chip:merge:36>, <chip:ask:36>');
  eq('same number: GitHub is GitHub only when named', plain('GitHub issue #36, GH #36, GitHub #36 and example-org/other#36'), ghA('/issues/36', 'GitHub issue #36') + ', ' + ghA('/issues/36', 'GH #36') + ', ' + ghA('/issues/36', 'GitHub #36') + ' and ' + A('https://github.com/example-org/other/issues/36', 'example-org/other#36'));
  eq('same number: a pull request goes to /pull/', plain('PR #36, pull request #36, GitHub PR #36, Pull Request: #36'), ghA('/pull/36', 'PR #36') + ', ' + ghA('/pull/36', 'pull request #36') + ', ' + ghA('/pull/36', 'GitHub PR #36') + ', ' + ghA('/pull/36', 'Pull Request: #36'));
  eq('same number: a bare number is never GitHub', plain('#36 #1899 #2942 #123456 (#2970)'), '#36 #1899 #2942 #123456 (#2970)');
  eq('same number: a bare number in an item\'s text is that item only when there is one', refs('#36 #1899 #2942'), '<chip:item:36> #1899 #2942');
  eq('real text: a landed pull request', plain('Landed PR #2970 (Merge #70, Item #117)'), 'Landed ' + ghA('/pull/2970', 'PR #2970') + ' (<chip:merge:70>, <chip:item:117>)');
  // A failed job's alert (jobs.rs) carries no raw log chip since item #123: its subject and body must link the job itself.
  check('real text: a failed job alert links its job', plain("Durable job #36 'gate' FAILED (exit=1)").includes('<chip:job:36>')
    && md.mdBody('Detached job #36 (`gate` on `local`) exited with code 1.\nWorkdir: /w\nLog: data/2026/12/02/job-gate-20261202-101010.log\nRun `peerswarm job logs 36` to inspect.', CI).includes('<chip:job:36>'));
  eq('real text: a merge is never a pull request', plain('Merge #70 and merges #70/#71'), '<chip:merge:70> and <chip:merge:70>/<chip:merge:71>');
  eq('real text: a full address keeps its target', plain('https://github.com/example-org/example-engine/pull/2970 and https://github.com/example-org/other/issues/36'), '<a href="https://github.com/example-org/example-engine/pull/2970" target="_blank" rel="noopener">https://github.com/example-org/example-engine/pull/2970</a> and <a href="https://github.com/example-org/other/issues/36" target="_blank" rel="noopener">https://github.com/example-org/other/issues/36</a>');
  md.setRepo(''); const noRepo = plain('PR #2970, GH #36, item #36 and example-org/other#36'); md.setRepo('example-org/example-engine');
  eq('no repository known: no link is made up, and the rest still works', noRepo, 'PR #2970, GH #36, <chip:item:36> and ' + A('https://github.com/example-org/other/issues/36', 'example-org/other#36'));
  // the same in a message: in a list, in a table, and never inside code
  const inMsg = md.mdBody('Landed PR #2970 (Merge #70, Item #117).\n\n- PR #36 and issue #36\n- item #36, job #36\n  - review #36\n\n| What | Where |\n|---|---|\n| PR #36 | mail #36 |\n| issue #36 | #1899 |\n\n`PR #36` `item #36` `GH #36`\n\n```\nPR #36 item #36 GH #36 https://github.com/example-org/example-engine/pull/36\n```');
  const count = (re) => (inMsg.match(re) || []).length;
  check('message: the pull requests are links, in the sentence, the list and the table', count(/<a href="https:\/\/github\.com\/example-org\/example-engine\/pull\/(2970|36)" target="_blank" rel="noopener noreferrer">PR #\d+<\/a>/g) === 3, inMsg);
  check('message: the item, job, review, mail and merge chips are there, in the list and the table', ['<chip:merge:70>', '<chip:item:117>', '<li><chip:item:36>, <chip:job:36>', '<li><chip:review:36></li>', '<td><chip:mail:36></td>'].every((x) => inMsg.includes(x)), inMsg);
  check('message: "issue #36" and a bare number are text, in the list and the table', inMsg.includes(' and issue #36<') && inMsg.includes('<td>issue #36</td><td>#1899</td>'), inMsg);
  check('message: nothing in code is a link or a chip', inMsg.includes('<code>PR #36</code> <code>item #36</code> <code>GH #36</code>') && /<pre class="md-code doc"><code>PR #36 item #36 GH #36 https:\/\/github\.com\/example-org\/example-engine\/pull\/36<\/code><\/pre>/.test(inMsg), inMsg);
  // smaller points
  eq('a file and a place in it is not a repository', refs('src/dashboard.html#42 docs/options.md#4 src/main.rs#3 tests/a.py#9'), 'src/dashboard.html#42 docs/options.md#4 src/main.rs#3 tests/a.py#9');
  eq('a repository whose name ends like a file', refs('vercel/next.js#12 rust-lang/docs.rs#5'), A('https://github.com/vercel/next.js/issues/12', 'vercel/next.js#12') + ' ' + A('https://github.com/rust-lang/docs.rs/issues/5', 'rust-lang/docs.rs#5'));
  eq('preview: a table without leading pipes is skipped whole', md.mdFirst('A | B\n--- | ---\n1 | 2\n\nAfter the table.'), 'After the table.');
  eq('preview: a paragraph before such a table', md.mdFirst('Intro\n\nA | B\n--- | ---\n1 | 2'), 'Intro');
  eq('cut: a table without leading pipes that runs to the cut is dropped', md.mdCut('Text\n\nA | B\n--- | ---\n1 | 2'), 'Text …');
  eq('cut: the row of dashes itself cut', md.mdCut('Text\n\nA | B\n--- | -:'), 'Text …');
  eq('cut: a whole table before more text is kept', md.mdCut('A | B\n--- | ---\n1 | 2\n\nafter'), 'A | B\n--- | ---\n1 | 2\n\nafter …');
  eq('cut: a tilde line does not close a backtick block', md.mdCut('Intro\n```\ncode\n~~~\nstill code'), 'Intro …');
  eq('cut: a shorter fence does not close a longer one', md.mdCut('Intro\n````\ncode\n```\nstill code'), 'Intro …');
  eq('cut: a closed block is kept', md.mdCut('Intro\n```\ncode\n```\nafter'), 'Intro\n```\ncode\n```\nafter …');
  eq('cut: a block closed on the last line is kept', md.mdCut('Intro\n~~~\ncode\n~~~'), 'Intro\n~~~\ncode\n~~~ …');
  eq('preview: a tilde line inside a backtick block is still code', md.mdFirst('```\ncode\n~~~\nnot this\n```\nThe first line'), 'The first line');
  md.setExternal(true); md.extHtml('x'); const stillOutside = md.fmtRefs('item #36'); md.setExternal(false);
  eq('outside text inside outside text: the mark is put back as it was found', stillOutside, 'item #36');
  // ---- what the operator typed, an answer, the words on a button ----
  eq('typed: the operator\'s own text is not Markdown', md.msgBody('# of rows?\n* a *  and **b**\n1. one\n- two', true), '<div class="bub-t"># of rows?\n* a *  and **b**\n1. one\n- two</div>');
  eq('typed: the same in a mail row, which scrolls when long', md.msgBody('# a\n- b', true, 'scrolly'), '<div class="bub-t scrolly"># a\n- b</div>');
  eq('typed: its references and code are drawn as before', md.msgBody('see item #1 and `x`', true), '<div class="bub-t">see <chip:item:1> and <code>x</code></div>');
  check('typed: a coordinator\'s text is Markdown', /<h2 class="md-h1">of rows\?<\/h2>/.test(md.msgBody('# of rows?', false)) && /<b>b<\/b>/.test(md.msgBody('**b**', false)));
  eq('answer: one of the coordinator\'s options is its Markdown', md.askAnswer({ answer: 'Switch to **FP8**', options: ['Keep BF16', 'Switch to **FP8**'] }), 'Switch to <b>FP8</b>');
  eq('answer: a typed answer is shown as typed', md.askAnswer({ answer: 'no **stars** please', options: ['Keep BF16'], answered_by: 'operator-pwa' }), 'no **stars** please');
  eq('button: bold and code, and nothing to tap', md.mdLabel('Switch to **FP8** with `-j 4`, item #1, https://example.com [x](https://example.com)'), 'Switch to <b>FP8</b> with <code>-j 4</code>, item #1, https://example.com [x](https://example.com)');
  eq('button: bold marks inside code stay code', md.mdLabel('`**x**`'), '<code>**x**</code>');
  eq('toast: plain words', md.mdPlain('Switch to **FP8** with `-j 4`'), 'Switch to FP8 with -j 4');
  // ---- safety: a message can quote text from outside (a GitHub comment, a log, a web page). Whatever it holds, the page
  // makes no element, attribute or address from it: it is shown as the text it is, and only http(s) addresses are links.
  const HOSTILE = '<script>x()</script> <img src=x onerror="x()"> <a href="javascript:x()" onclick="x()">t</a> <div unclosed\n'
    + '[run](javascript:x()) [d](data:text/html,<script>x()</script>) [v](vbscript:x) [j](JaVaScRiPt:x) [f](file:///etc/passwd) [r](//evil.example/x) ![i](https://x.example/i.png) [<img src=x onerror=x()> **<svg>**](https://example.com/ok)\n\n'
    + '# <svg onload=x()>\n\n| <b>h</b> | [c](javascript:x) |\n|---|---|\n| <i onmouseover=x()>c</i> | `<script>` |\n\n- <iframe src=x>\n  - **<object>** *<embed>* ~~<form>~~\n\n> <style>*{}</style>\n\n'
    + '```html\n</code></pre><script>x()</script>\n';
  const OWN = new Set(['div', 'p', 'br', 'b', 'i', 's', 'code', 'pre', 'a', 'span', 'table', 'thead', 'tbody', 'tr', 'th', 'td', 'ul', 'ol', 'li', 'h2', 'h3', 'h4', 'h5', 'h6', 'blockquote', 'hr', 'dl', 'dt', 'dd', 'button', 'input']);
  const unsafe = (html) => { // the first thing in the drawn HTML that the renderer itself would never write, or ''
    let bad = '';
    html.replace(/<\/?([a-zA-Z][\w:-]*)((?:[^>"']|"[^"]*"|'[^']*')*)>/g, (tag, name, attrs) => {
      if (bad || name === 'chip:artifact' || /^chip:/.test(name)) return '';
      if (!OWN.has(name)) bad = 'element ' + tag.slice(0, 60);
      else if (/(?:^|[\s/])(on[a-z]+|srcdoc|formaction|src)\s*=/i.test(attrs)) bad = 'attribute in ' + tag.slice(0, 80);
      else { const h = /(?:^|[\s/])href\s*=\s*(?:"([^"]*)"|'([^']*)'|([^\s>]+))/i.exec(attrs); const u = h && (h[1] ?? h[2] ?? h[3]); if (u != null && !/^https?:\/\/[^\s/]/i.test(u)) bad = 'address ' + u.slice(0, 60); }
      return '';
    });
    return bad;
  };
  const hostileForms = { 'a message': md.mdBody(HOSTILE), 'an item\'s text': md.mdBody(HOSTILE, CI), 'a line': md.mdLine(HOSTILE), 'a preview': md.mdPreview(HOSTILE), 'a cut text': md.mdBody(md.mdCut(HOSTILE)),
    'the operator\'s own text': md.msgBody(HOSTILE, true), 'a button': md.mdLabel(HOSTILE), 'an answer': md.askAnswer({ answer: HOSTILE, options: [HOSTILE] }), 'a document': md.mdDoc(HOSTILE, 'data/2026/11/30/x.md') };
  for (const [what, html] of Object.entries(hostileForms)) check('safety: nothing in ' + what + ' becomes an element, an event or an address that runs', !unsafe(html), unsafe(html) + ' in ' + JSON.stringify(html.slice(0, 300)));
  check('safety: the hostile text is still there to read, as text', md.mdBody(HOSTILE).includes('&lt;script&gt;x()&lt;/script&gt;') && md.mdBody(HOSTILE).includes('onerror=&quot;x()&quot;') && md.mdBody(HOSTILE).includes('&lt;/code&gt;&lt;/pre&gt;&lt;script&gt;'));
  for (const [what, html] of Object.entries({ 'a single-quoted address': "<a href='javascript:x'>t</a>", 'an unquoted address': '<a href=javascript:x>t</a>', 'an address in capitals': '<a HREF="JaVaScRiPt:x">t</a>', 'an address after a slash': '<a/href="data:text/html,x">t</a>',
    'an event after a slash': '<b/onclick=x>t</b>', 'an event in capitals': '<b ONCLICK="x">t</b>', 'an event in single quotes': "<p onmouseover='x'>t</p>", 'a source after a slash': '<span/src=x>t</span>' }))
    check('safety: the check itself sees ' + what, unsafe(html) !== '', html);
  for (const [what, html] of Object.entries({ 'a double-quoted link': '<a href="https://example.com/a?b=1&amp;c=2" target="_blank" rel="noopener">t</a>', 'a single-quoted link': "<a href='http://example.com/'>t</a>", 'an unquoted link': '<a href=https://example.com/a>t</a>',
    'a link in capitals': '<a HREF="HTTPS://EXAMPLE.COM/">t</a>', 'a copy button': '<span class="fileref" role="button" tabindex="0" data-act="copy" data-text="src/a.rs:10" title="Copy path">src/a.rs:10</span>' }))
    check('safety: the check lets ' + what + ' pass', unsafe(html) === '', unsafe(html));
  check('safety: the check itself sees an element, an event and a bad address', unsafe('<p><script>x</script></p>') !== '' && unsafe('<p><b onclick="x">t</b></p>') !== '' && unsafe('<a href="javascript:x">t</a>') !== '' && unsafe('<a href="data:text/html,x">t</a>') !== '' && unsafe('<p><img src="x"></p>') !== '' && unsafe('<p><a href="https://example.com/a" target="_blank">t</a></p>') === '');
  check('message: an artifact path in code is a chip', md.mdBody('`/a/b/work/data/2026/x.md` and `data/2026/y.json`').includes('<chip:artifact:data/2026/x.md>') && md.mdBody('`data/2026/y.json`').includes('<chip:artifact:data/2026/y.json>'));
}

// ---- time: each case at four sizes, each in its own process ----
// A case fails if it does not finish, or if it is both slow at the largest size and has grown much faster than the text
// did. Eight times the text should take about eight times as long; a renderer that rescans takes sixty-four times. Both
// conditions are needed so that a busy machine, which slows every size alike, does not fail a linear renderer.
const SLOW_MS = 100, GROWTH = 12, HARD_TIMEOUT_MS = 6000;
const rows = [];
const NAMES = process.argv.includes('--no-timing') ? [] : Object.keys(CASES).concat(md.mdBody ? Object.keys(MSG) : []);
for (const name of NAMES) {
  const ms = SIZES.map((n) => {
    const r = spawnSync(process.execPath, [fileURLToPath(import.meta.url), '--file', FILE, '--case', name, '--n', String(n)], { timeout: HARD_TIMEOUT_MS, encoding: 'utf8' });
    return r.status === 0 ? Number(r.stdout.trim()) : null;   // null: timed out, or the renderer threw
  });
  rows.push([name, ms]);
  const first = ms[0], worst = ms[ms.length - 1];
  check('time: ' + name, ms.every((x) => x != null) && !(worst > SLOW_MS && worst > GROWTH * Math.max(first, 1)), 'ms at ' + SIZES.join('/') + ': ' + ms.map((x) => x == null ? 'over ' + HARD_TIMEOUT_MS : x.toFixed(1)).join(' / '));
}
if (rows.length) {
  console.log('\nmilliseconds for one text of ' + SIZES.map((n) => n / 1000 + 'k').join(', ') + ' characters (each in its own process; "-" = over ' + HARD_TIMEOUT_MS + ' ms or an error)');
  for (const [name, ms] of rows) console.log('  ' + name.padEnd(44) + ms.map((x) => (x == null ? '-' : x.toFixed(1)).padStart(9)).join(''));
}

// ---- optional: the same texts through another copy of the page, every difference listed ----
if (arg('--compare')) {
  const old = load(arg('--compare'));
  let seed = 12345; const rnd = (k) => { seed = (seed * 1103515245 + 12345) & 0x7fffffff; return seed % k; };
  const ATOMS = ['#', '# ', '## ', ' ', '  ', '\n', '\n\n', '|', '-', '---', ':', '[', ']', '(', ')', '![', '](', '"', "'", '`', '```', '```c\n', '```py\n', '```js\n', '*', '**', '_', '__', '~~', '>', '> ', '- ', '1. ', 'a', 'b c', 'x', '1', '1.5e3', '/*', '*/', '//', '\\', '\\"', 'http://x.org/a', 'https://e.org/b)', '.', '!', '\u2028', '\t', 'if', 'def ', '<b>', '&'];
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
console.log(`\n${ran} checks ran${rows.length ? `, ${rows.length} of them timing cases` : ' (no timing cases: --no-timing)'}`);
console.log(failed ? `${failed} check(s) failed` : 'all checks passed');
process.exit(failed ? 1 : 0);
