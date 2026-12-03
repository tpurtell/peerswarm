// Artifacts linked in a chat or mail message (item #213), in src/dashboard.html.
// A Markdown link or image whose address is a file in the artifact store is drawn by what the file is: a small
// preview for an image, the document viewer for a .md, a chip for anything else. Runs the page's own renderer.
// Covers: which file is which, the preview markup, the grid, the chip, escaping, what is never drawn, and the viewer.
import assert from 'node:assert/strict';
import { readFileSync } from 'node:fs';

const page = readFileSync(new URL('../src/dashboard.html', import.meta.url), 'utf8');
function cut(a, b) {
  const i = page.indexOf(a); assert.ok(i >= 0, `marker not found: ${a}`);
  const j = page.indexOf(b, i); assert.ok(j > i, `end marker not found: ${b}`);
  return page.slice(i, j);
}
const src = [
  'const SNAP = { items: [], artifacts: [{ id: 5, rel_path: "2026/12/03/weights.bin", size_bytes: 12288 }, { id: 6, rel_path: "2026/12/03/notes.txt", size_bytes: 300 }], github_repo: "" };',
  'const peerOf = () => null; const relArtifact = (p) => (String(p).startsWith("/store/work/") ? String(p).slice(12) : /^data\\//.test(p) ? p : null);',
  'const chip = (t, id) => `<chip:${t}:${id}>`; const chatBodyRef = (_, read) => read();',
  'function urlHost(u) { try { return new URL(u).host; } catch { return ""; } }',
  'const sheet = { opened: [], els: {}, images: [] };',
  'const $ = (id) => (sheet.els[id] ||= { id, attrs: {}, style: {}, getAttribute(k) { return k === "href" ? this.href : this.attrs[k]; } });',
  'class Image { constructor() { sheet.images.push(this); } }',
  'const ZOOM = { pts: new Map() }; const zoomSet = () => {}; const openSheet = (id) => sheet.opened.push(id);',
  'const ATT_SEEN = { 7: { id: 7, name: "upload.png" } }; const attUrl = (a, w) => `/api/operator/attachments/${a.id}${w ? "?w=" + w : ""}`; const attThumbW = () => 640;',
  cut('function esc(s) {', 'function fmtTok(n)'),
  cut('function isLinkPath(p) {', '\n'),
  cut('function artifactByPath(path) {', '\n'),
  cut('function fmtBytes(n) {', '\n'),
  cut('function attExt(name) {', '\n'),
  cut('function isRawJobFilePath(rel) {', '\n}\n') + '\n}',
  cut('function extHtml(md) {', 'function renderGhInbound'),
  cut('let MD_EXTERNAL = false;', 'function jsonTree('),
  cut('function openImage(id) {', '(function () {'),
  'return { mdBody, mdLine, mdDoc, artKind, artName, artThumbUrl, artFullUrl, artImage, artFile, artLink, artGrid, artAttached, openArtImage, openImage, sheet, SNAP, setExternal: (v) => { MD_EXTERNAL = v; } };',
].join('\n');
const app = new Function(src)();
const count = (h, needle) => h.split(needle).length - 1;
const THUMB = (p, w) => `/api/artifact-thumb?path=${encodeURIComponent(p)}&amp;w=${w}`;

// ---- 1. Which file is which ----
{
  for (const p of ['data/2026/12/03/ernie-min.png', 'data/a/b.jpg', 'data/a/b.jpeg', 'data/a/B.JPG', 'data/a/b.webp', 'data/a/b.gif']) assert.equal(app.artKind(p), 'image', p);
  for (const p of ['data/a/report.md', 'data/a/README.markdown', 'data/a/x.mdx']) assert.equal(app.artKind(p), 'md', p);
  for (const p of ['data/a/diagram.svg', 'data/a/paper.pdf', 'data/a/run.json', 'data/a/out.txt', 'data/a/weights.bin', 'data/a/archive.tar.gz', 'data/a/png', 'data/a/shot.png.txt', 'data/a/x.bmp', 'data/a/x.tiff'])
    assert.equal(app.artKind(p), 'file', p);
  assert.equal(app.artName('data/2026/12/03/ernie-min.png'), 'ernie-min.png');
}

// ---- 2. An image: a small preview from the thumbnail endpoint, never the full image ----
{
  const h = app.mdBody('Here is the card:\n\n![card](data/2026/12/03/ernie-min.png)');
  const p = 'data/2026/12/03/ernie-min.png';
  assert.ok(h.includes(`<button class="artimg" data-act="art-view" data-path="${p}" aria-label="Open the image card">`), h);
  assert.ok(h.includes(`<img loading="lazy" decoding="async" width="88" height="88" alt="card" src="${THUMB(p, 160)}" srcset="${THUMB(p, 160)} 1x, ${THUMB(p, 320)} 2x">`), h);
  assert.ok(!h.includes('raw=1') && !h.includes('/api/artifact?'), 'the message itself never loads the full image');
  assert.deepEqual([...new Set([...h.matchAll(/&amp;w=(\d+)/g)].map(m => m[1]))].sort(), ['160', '320'], 'only the two widths the server has');
  assert.equal(count(h, '<span class="arts">'), 0, 'one image alone is not a grid');

  // a link to an image, without the "!", is a preview too; with no text the file's name is its label
  const l = app.mdBody('[the min card](data/2026/12/03/ernie-min.png) and ![](data/2026/12/03/b.webp)');
  assert.equal(count(l, 'class="artimg"'), 2);
  assert.ok(l.includes('alt="the min card"') && l.includes('aria-label="Open the image b.webp"') && l.includes('alt="b.webp"'), l);

  // a path may also be written in full, as the coordinators' tools print it
  const abs = app.mdBody('![x](/store/work/data/2026/12/03/full.png)');
  assert.ok(abs.includes('data-path="data/2026/12/03/full.png"'), abs);
}

// ---- 3. A Markdown report opens the document viewer; other files get a chip with name and size ----
{
  const md = app.mdBody('Read [the report](data/2026/12/03/report.md) first.');
  assert.ok(md.includes('<span class="fileref" role="button" tabindex="0" data-act="artifact" data-path="data/2026/12/03/report.md">the report</span>'), md);
  assert.ok(!md.includes('artimg') && !md.includes('artfile'));

  const f = app.mdBody('[weights](data/2026/12/03/weights.bin)');
  assert.ok(f.includes('<span class="artfile" role="button" tabindex="0" data-act="artifact" data-path="data/2026/12/03/weights.bin">'), f);
  assert.ok(f.includes('<span class="atti" aria-hidden="true">bin</span>') && f.includes('<b>weights</b>') && f.includes('<small>12 KB · opens here</small>'), f);
  const bare = app.mdBody('[](data/2026/12/03/notes.txt)');
  assert.ok(bare.includes('<b>notes.txt</b>') && bare.includes('<small>300 B · opens here</small>'), 'no text: the file name');
  const unknown = app.mdBody('[log](data/2026/12/03/unlisted.json)');
  assert.ok(unknown.includes('<b>log</b>') && unknown.includes('<small>opens here</small>'), 'a file the snapshot does not list has no size, and still opens');
  const styled = app.mdBody('[**bold** name](data/2026/12/03/weights.bin)');
  assert.ok(styled.includes('<b><b>bold</b> name</b>'), 'the label keeps its emphasis');
}

// ---- 4. SVG is never drawn: no preview, no <img>, only a chip ----
{
  for (const text of ['![diagram](data/2026/12/03/diagram.svg)', '[diagram](data/2026/12/03/diagram.svg)']) {
    const h = app.mdBody(text);
    assert.ok(h.includes('class="artfile"') && h.includes('data-act="artifact"'), h);
    assert.ok(!h.includes('<img') && !h.includes('artifact-thumb') && !h.includes('<svg'), 'no image element and no thumbnail request for an SVG');
  }
}

// ---- 5. Consecutive images are one grid ----
{
  const three = app.mdBody('![a](data/x/a.png)\n![b](data/x/b.jpg)\n![c](data/x/c.gif)');
  assert.equal(count(three, '<span class="arts">'), 1);
  const grid = /<span class="arts">([\s\S]*?)<\/span>/.exec(three)[1];
  assert.equal(count(grid, '<button class="artimg"'), 3, 'all three are in the grid');
  assert.ok(!grid.includes('<br>') && !/>\s+</.test(grid), 'nothing between them: the grid sets the gaps');
  assert.deepEqual([...grid.matchAll(/data-path="([^"]+)"/g)].map(m => m[1]), ['data/x/a.png', 'data/x/b.jpg', 'data/x/c.gif'], 'in the order written');
  // TJ #8614: each is a plain lazy <img> the browser loads by itself (the session cookie signs it in); the page has no queue of its own
  assert.deepEqual([...grid.matchAll(/<img loading="lazy" decoding="async" width="88" height="88" alt="[^"]*" src="([^"]+)" srcset="[^"]+">/g)].map(m => m[1]),
    ['data/x/a.png', 'data/x/b.jpg', 'data/x/c.gif'].map(f => THUMB(f, 160)), 'three plain pictures, each with its own address');
  assert.equal(count(grid, '<img '), 3); assert.ok(!grid.includes('data-art'));
  for (const gone of ['artFetch', 'artPump', 'artWant', 'artDrop', 'artScan', 'ART.on', 'ART_FLIGHT', 'createObjectURL(await r.blob())']) assert.ok(!page.includes(gone), `no client queue: ${gone}`);

  const sameLine = app.mdBody('![a](data/x/a.png) ![b](data/x/b.png)');
  assert.equal(count(sameLine, '<span class="arts">'), 1); assert.equal(count(sameLine, 'class="artimg"'), 2);

  const apart = app.mdBody('![a](data/x/a.png) then some words ![b](data/x/b.png)');
  assert.equal(count(apart, '<span class="arts">'), 0, 'images with text between them are not a grid');
  assert.equal(count(apart, 'class="artimg"'), 2);

  const two = app.mdBody('![a](data/x/a.png)\n![b](data/x/b.png)\nwords\n![c](data/x/c.png)\n![d](data/x/d.png)\n![e](data/x/e.png)');
  assert.deepEqual([...two.matchAll(/<span class="arts">([\s\S]*?)<\/span>/g)].map(m => count(m[1], 'class="artimg"')), [2, 3], 'each run is its own grid');

  const mixed = app.mdBody('![a](data/x/a.png)\n[r](data/x/r.md)\n![b](data/x/b.png)');
  assert.equal(count(mixed, '<span class="arts">'), 0, 'a report between two images keeps them apart');
  assert.match(page, /\.arts \{ display: flex; flex-wrap: wrap; gap: 6px;/);
  assert.match(page, /\.artimg \{[^}]*width: 88px; height: 88px;/, 'small, fixed-size previews');
  assert.match(page, /\.artimg img \{[^}]*object-fit: cover;/);
}

// ---- 6. Escaping, and what is not an artifact ----
{
  const evil = app.mdBody('![a"><script>alert(1)</script>](data/x/a.png)');
  assert.ok(!evil.includes('<script>') && evil.includes('alt="a&quot;&gt;&lt;script&gt;alert(1)&lt;/script&gt;"'), evil);
  assert.ok(evil.includes('aria-label="Open the image a&quot;&gt;&lt;script&gt;'), 'the label is escaped too');
  const chip = app.mdBody('[<img src=x onerror=1>](data/x/a.bin)');
  assert.ok(!chip.includes('<img') && chip.includes('&lt;img src=x onerror=1&gt;'), chip);

  for (const text of [
    '![x](data/../../etc/passwd.png)', '![x](data/x/../../secret.png)', '![x](data/./a.png)', '![x](data/x/a%2e%2e/b.png)',
    '![x](data/"onload="alert(1).png)', '![x](../data/x/a.png)', '![x](other/x/a.png)', '![x](/etc/passwd.png)', '![x](data/x/noextension)',
    '![x](javascript:alert(1).png)', '![x](data:image/png;base64,AAAA)',
  ]) {
    const h = app.mdBody(text);
    assert.ok(!h.includes('artimg') && !h.includes('artifact-thumb') && !h.includes('<img'), `not drawn as an image: ${text} -> ${h}`);
    assert.ok(!/<b>\)|onload="alert/.test(h), `nothing written in the address becomes markup: ${h}`);
  }
  for (const text of ['![x](data/x/a.png?v=2)', '![x](data/x/a.png?raw=1&x=<b>)', '![x](data/x/a.png#"><b>)']) {
    const q = app.mdBody(text);
    assert.ok(q.includes('data-path="data/x/a.png"') && !q.includes('<b>') && !q.includes('raw=1') && !q.includes('v=2'), `a query or fragment after the path is dropped, not sent on: ${q}`);
  }

  // an image somewhere else on the internet is a link, never loaded by the page
  const ext = app.mdBody('![chart](https://example.com/chart.png)');
  assert.ok(ext.includes('<a href="https://example.com/chart.png" target="_blank" rel="noopener noreferrer">image: chart</a>') && !ext.includes('<img'), ext);

  // text from outside the swarm (a GitHub comment) never becomes an artifact preview
  app.setExternal(true);
  const gh = app.mdDoc('![x](data/x/a.png) [r](data/x/weights.bin)', null);
  app.setExternal(false);
  assert.ok(!gh.includes('artimg') && !gh.includes('artfile') && !gh.includes('data-act="artifact"'), gh);

  // a one-line preview of a message keeps a plain link: no image is loaded for a row that only shows a line
  const lite = app.mdLine('![card](data/x/a.png) and [w](data/x/weights.bin)');
  assert.ok(!lite.includes('<img') && !lite.includes('artfile') && count(lite, 'class="fileref"') === 2, lite);
}

// ---- 7. A message's own attached artifact (mail --artifact) ----
{
  const img = app.artAttached('data/2026/12/03/card.png');
  assert.ok(img.startsWith('<button class="artimg" data-act="art-view" data-path="data/2026/12/03/card.png" aria-label="Open the image card.png">'), img);
  assert.equal(app.artAttached('/store/work/data/2026/12/03/card.png'), img, 'a path written in full is the same file');
  assert.ok(app.artAttached('data/2026/12/03/weights.bin').includes('class="artfile"'));
  assert.equal(app.artAttached('data/2026/12/03/report.md'), '<chip:artifact:data/2026/12/03/report.md>', 'a report keeps its chip, which opens the viewer');
  assert.equal(app.artAttached('data/2026/12/03/job-gate-20261203-000000.log'), '<chip:artifact:data/2026/12/03/job-gate-20261203-000000.log>', 'a raw job file is never previewed');
  assert.equal(app.artAttached('link:12'), '<chip:artifact:link:12>');
  assert.equal(app.artAttached('/somewhere/else/shot.png'), '<chip:artifact:/somewhere/else/shot.png>', 'outside the store: no preview is asked for');
  assert.ok(page.includes("${m.artifact_path ? artAttached(m.artifact_path) : ''}</div>` : ''}`;"), 'the mail row uses it');
  assert.ok(page.includes('${attStrip(m.attachments)}${m.artifact_path ? `<div class="arts">${artAttached(m.artifact_path)}</div>` : \'\'}'), 'and so does a chat bubble');
}

// ---- 8. A tap opens the image viewer: the 320 preview at once, then the full image ----
{
  const p = 'data/2026/12/03/ernie-min.png', full = `/api/artifact?path=${encodeURIComponent(p)}&raw=1`, thumb = `/api/artifact-thumb?path=${encodeURIComponent(p)}&w=320`;
  app.openArtImage(p);
  const s = app.sheet;
  assert.deepEqual(s.opened, ['imgSheet']);
  assert.equal(s.els.imgTitle.textContent, 'ernie-min.png');
  assert.equal(s.els.imgFull.src, thumb, 'the small one shows while the full image loads');
  assert.equal(s.els.imgOpen.href, full);
  assert.equal(s.images.at(-1).src, full);
  s.images.at(-1).onload();
  assert.equal(s.els.imgFull.src, full, 'then the full image takes its place');

  app.openImage(7);                                        // an uploaded attachment still opens the same way
  assert.equal(s.els.imgTitle.textContent, 'upload.png');
  assert.equal(s.els.imgFull.src, '/api/operator/attachments/7?w=640'); assert.equal(s.els.imgOpen.href, '/api/operator/attachments/7');
  s.images.at(-2).onload();
  assert.equal(s.els.imgFull.src, '/api/operator/attachments/7?w=640', 'an image that finishes loading after another was opened does not replace it');
  assert.ok(page.includes("'art-view'(d) { openArtImage(d.path); },"));
}

console.log('dashboard_chat_artifacts: ok');
