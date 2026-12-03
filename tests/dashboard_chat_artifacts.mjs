// Artifacts linked in a chat or mail message (item #213), in src/dashboard.html.
// A Markdown link or image whose address is a file in the artifact store is drawn by what the file is: a small
// preview for an image, the document viewer for a .md, a chip for anything else. Runs the page's own renderer.
// Covers: which file is which, the preview markup, the grid, the chip, escaping, what is never drawn, the viewer,
// and the queue that fetches the previews (at most two at a time, 503 retries, dropped when the sign-in changes).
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
  'const window = { devicePixelRatio: 1 }; const AUTH = { gen: 1, locked: false };',
  'const net = { calls: [], open: [], timers: [], made: [], revoked: [], imgs: [] };',
  'const api = (url) => { net.calls.push(url); return new Promise((resolve) => net.open.push({ url, resolve })); };',
  'const URL = { createObjectURL: (b) => { const u = "blob:" + net.made.length + ":" + b.from; net.made.push(u); return u; }, revokeObjectURL: (u) => net.revoked.push(u) };',
  'const setTimeout = (fn, ms) => { net.timers.push({ fn, ms }); return net.timers.length; };',
  'const document = { querySelectorAll: (sel) => (sel === "img[data-art]" ? net.imgs : net.imgs.filter(i => !i.dataset.seen)) };',
  'const $ = (id) => (sheet.els[id] ||= { id, attrs: {}, style: {}, getAttribute(k) { return k === "href" ? this.href : this.attrs[k]; }, removeAttribute(k) { delete this[k]; } });',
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
  'return { mdBody, mdLine, mdDoc, artKind, artName, artThumbUrl, artFullUrl, artImage, artFile, artLink, artGrid, artAttached, openArtImage, openImage, sheet, SNAP, ART, AUTH, net, window, artWant, artScan, artDrop, artPump, setExternal: (v) => { MD_EXTERNAL = v; } };',
].join('\n');
const app = new Function(src)();
const count = (h, needle) => h.split(needle).length - 1;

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
  assert.ok(h.includes(`<img decoding="async" width="88" height="88" alt="card" data-art="${p}" data-w="160">`), h);
  assert.ok(!/<img[^>]*\s(src|srcset)=/.test(h) && !h.includes('/api/'), 'the picture has no address of its own: the browser asks the server for nothing by itself');
  app.window.devicePixelRatio = 3;
  assert.ok(app.mdBody('![card](data/x/a.png)').includes('data-w="320"'), 'a dense screen gets the larger of the two widths');
  app.window.devicePixelRatio = 1;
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
    assert.ok(!h.includes('<img') && !h.includes('data-art') && !h.includes('<svg'), 'no image element and no thumbnail request for an SVG');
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
    assert.ok(!h.includes('artimg') && !h.includes('data-art') && !h.includes('<img'), `not drawn as an image: ${text} -> ${h}`);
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
  const p = 'data/2026/12/03/ernie-min.png', full = `/api/artifact?path=${encodeURIComponent(p)}&raw=1`;
  app.ART.urls.set('160|' + p, 'blob:kept-160');
  app.openArtImage(p);
  const s = app.sheet;
  assert.deepEqual(s.opened, ['imgSheet']);
  assert.equal(s.els.imgTitle.textContent, 'ernie-min.png');
  assert.equal(s.els.imgFull.src, 'blob:kept-160', 'the preview already fetched shows while the full image loads');
  assert.equal(app.net.calls.length, 0, 'opening the viewer asks the queue for nothing');
  assert.equal(s.els.imgOpen.href, full);
  assert.equal(s.images.at(-1).src, full);
  s.images.at(-1).onload();
  assert.equal(s.els.imgFull.src, full, 'then the full image takes its place');

  app.ART.urls.clear();
  s.els.imgFull.src = 'old';
  app.openArtImage('data/x/never-fetched.png');
  assert.equal('src' in s.els.imgFull, false, 'no preview fetched yet: the viewer is empty until the full image is in, not showing the last one');
  s.images.at(-1).onload();
  assert.equal(s.els.imgFull.src, '/api/artifact?path=data%2Fx%2Fnever-fetched.png&raw=1');

  app.openImage(7);                                        // an uploaded attachment still opens the same way
  assert.equal(s.els.imgTitle.textContent, 'upload.png');
  assert.equal(s.els.imgFull.src, '/api/operator/attachments/7?w=640'); assert.equal(s.els.imgOpen.href, '/api/operator/attachments/7');
  s.images.at(-2).onload();
  assert.equal(s.els.imgFull.src, '/api/operator/attachments/7?w=640', 'an image that finishes loading after another was opened does not replace it');
  assert.ok(page.includes("'art-view'(d) { openArtImage(d.path); },"));
}

// ---- 9. The grid's pictures are fetched by a queue (review #675) ----
{
  const { ART, AUTH, net } = app;
  const tick = () => new Promise((r) => setImmediate(r));
  const reset = () => { app.artDrop(); AUTH.gen = 1; AUTH.locked = false; for (const k of ['calls', 'open', 'timers', 'made', 'revoked', 'imgs']) net[k].length = 0; };
  const img = (path, w = 160) => { const i = { dataset: { art: path, w: String(w) }, removeAttribute(k) { delete this[k]; } }; net.imgs.push(i); return i; };
  const ok = (from) => ({ status: 200, ok: true, headers: { get: () => null }, blob: async () => ({ from }) });
  const busy = (after) => ({ status: 503, ok: false, headers: { get: (h) => (h === 'Retry-After' ? after : null) } });
  const answer = async (i, res) => { net.open.splice(i, 1)[0].resolve(res); await tick(); await tick(); };
  const inFlight = () => net.open.length;
  const url = (p, w = 160) => `/api/artifact-thumb?path=${encodeURIComponent(p)}&w=${w}`;

  // a grid of eight: never more than two asked for at once, every one fetched, in order
  reset();
  const eight = Array.from({ length: 8 }, (_, n) => img(`data/x/${n}.png`));
  app.artScan();
  assert.equal(inFlight(), 2, 'two at a time, the number the server makes at once');
  assert.deepEqual(net.calls, [url('data/x/0.png'), url('data/x/1.png')]);
  let most = 0;
  for (let n = 0; n < 8; n++) { most = Math.max(most, inFlight()); await answer(0, ok(`p${n}`)); most = Math.max(most, inFlight()); }
  assert.equal(most, 2, 'never a third in flight');
  assert.equal(net.calls.length, 8); assert.equal(inFlight(), 0);
  assert.deepEqual(net.calls, eight.map((_, n) => url(`data/x/${n}.png`)));
  assert.ok(eight.every((i, n) => i.src === `blob:${n}:p${n}`), 'each picture got its own preview');
  assert.equal(ART.on, 0); assert.equal(ART.want.size, 0);

  // the same message drawn again, and the same picture twice: no new request
  const again = img('data/x/3.png'), twiceA = img('data/x/new.png'), twiceB = img('data/x/new.png');
  app.artScan();
  assert.equal(again.src, 'blob:3:p3', 'shown at once from memory');
  assert.equal(net.calls.length, 9, 'one request for a picture that is on the page twice');
  await answer(0, ok('new'));
  assert.ok(twiceA.src === twiceB.src && twiceA.src.endsWith(':new'));
  app.artScan();
  assert.equal(net.calls.length, 9, 'a picture already looked at is not asked for again');

  // 503: asked for again after the time the server names, doubled each time, four tries, then left alone
  reset();
  const slow = img('data/x/slow.png'), next = img('data/x/next.png'), third = img('data/x/third.png');
  app.artScan();
  await answer(0, busy('2'));
  assert.deepEqual(net.timers.map(t => t.ms), [2000], 'Retry-After, in seconds');
  assert.equal(net.calls.at(-1), url('data/x/third.png'), 'its place goes to the next picture meanwhile');
  assert.equal(inFlight(), 2);
  net.timers[0].fn(); await tick();
  assert.equal(inFlight(), 2, 'the retry waits its turn: still two in flight');
  await answer(0, ok('next')); await answer(0, ok('third'));
  assert.equal(net.calls.at(-1), url('data/x/slow.png'));
  await answer(0, busy(null)); assert.equal(net.timers.at(-1).ms, 2000, 'no Retry-After: one second, doubled for the second try');
  net.timers.at(-1).fn(); await tick(); await answer(0, busy('1')); assert.equal(net.timers.at(-1).ms, 4000);
  net.timers.at(-1).fn(); await tick(); await answer(0, busy('60'));
  assert.equal(net.timers.length, 3, 'the fourth refusal is the last: no fifth try');
  assert.equal(net.calls.filter(u => u === url('data/x/slow.png')).length, 4);
  assert.equal('src' in slow, false); assert.ok(next.src && third.src);
  assert.equal(ART.on, 0); assert.equal(ART.want.size, 0, 'nothing is left waiting');
  const far = img('data/x/far.png'); app.artScan(); await answer(0, busy('3600'));
  assert.equal(net.timers.at(-1).ms, 8000, 'a wait is never longer than eight seconds');

  // a refusal (not an image, too big, gone) or a failed request: the box stays empty, and the queue moves on
  reset();
  const bad = img('data/x/bad.png'), lost = img('data/x/lost.png'), fine = img('data/x/fine.png');
  app.artScan();
  await answer(0, { status: 415, ok: false, headers: { get: () => null } });
  net.open.splice(0, 1)[0].resolve(Promise.reject(new Error('offline'))); await tick(); await tick();
  await answer(0, ok('fine'));
  assert.equal('src' in bad, false); assert.equal('src' in lost, false); assert.ok(fine.src);
  assert.equal(net.timers.length, 0, 'neither is retried'); assert.equal(ART.on, 0);

  // a very long run: the queue is bounded, and what did not fit is picked up on a later look
  reset();
  const many = Array.from({ length: 70 }, (_, n) => img(`data/y/${n}.png`));
  app.artScan();
  assert.equal(inFlight(), 2); assert.equal(ART.q.length, 60, 'at most sixty wait');
  assert.equal(ART.want.size, 62);
  assert.equal(many.filter(i => i.dataset.seen).length, 62, 'the eight that did not fit are not marked as looked at');
  for (let n = 0; n < 4; n++) await answer(0, ok(`y${n}`));
  app.artScan();                                           // the next look (any change to the page): four places came free
  assert.equal(ART.q.length, 60); assert.equal(many.filter(i => i.dataset.seen).length, 66);
  while (net.open.length) { await answer(0, ok('y')); app.artScan(); }
  assert.equal(net.calls.length, 70, 'every one is asked for in the end, once');
  assert.ok(many.every(i => i.src), 'and every one is shown');
  assert.equal(ART.on, 0); assert.equal(ART.want.size, 0); assert.equal(ART.q.length, 0);

  // signing out, locking, or another session: everything stops and every picture is forgotten
  reset();
  const a = img('data/z/a.png'), b = img('data/z/b.png'), c = img('data/z/c.png'), d = img('data/z/d.png');
  app.artScan();
  await answer(0, ok('a'));
  assert.ok(a.src);
  const pending = net.open.slice();                        // b and c are in flight, d waits
  app.artDrop();
  assert.equal('src' in a, false, 'a picture on the page is taken off it');
  assert.deepEqual(net.revoked, ['blob:0:a'], 'and its memory is given back');
  assert.equal(ART.urls.size + ART.want.size + ART.q.length + ART.on, 0);
  net.open.length = 0;
  pending[0].resolve(ok('b-late')); pending[1].resolve(busy('1')); await tick(); await tick();
  assert.equal('src' in b, false, 'an answer that arrives after the sign-out is not shown');
  assert.deepEqual(net.made, ['blob:0:a'], 'nor even made into a picture');
  assert.equal(net.timers.length, 0, 'and a 503 from before it is not retried');
  assert.equal(net.calls.length, 3, 'the one that was waiting was never asked for');
  assert.equal(ART.on, 0, 'the late answers do not take the count below zero'); assert.equal(ART.want.size, 0);

  // the sign-in changing on its own (another tab) cancels too, without artDrop being called
  reset();
  const e = img('data/z/e.png');
  app.artScan();
  AUTH.gen++;
  await answer(0, ok('e-late'));
  assert.equal('src' in e, false); assert.equal(ART.urls.size, 0);
  assert.equal(ART.on, 0, 'the in-flight place is given back even without artDrop');
  assert.equal(ART.want.size, 0, 'and nothing is left waiting for an answer that was dropped');

  // a renewed session (a 401, then api() signs in again and moves AUTH.gen on, with no artDrop): previews keep loading (review #678)
  reset();
  const r1 = img('data/r/1.png'), r2 = img('data/r/2.png'), r3 = img('data/r/3.png'), r4 = img('data/r/4.png');
  app.artScan();
  AUTH.gen++;                                              // both in flight belong to the older sign-in now
  await answer(0, ok('r1-old')); await answer(0, busy('1'));
  assert.equal('src' in r1, false); assert.equal('src' in r2, false);
  assert.equal(net.timers.length, 0, 'a 503 from the older sign-in is not retried');
  assert.equal(inFlight(), 2, 'both places were given back: the two that waited are asked for');
  assert.deepEqual(net.calls.slice(-2), [url('data/r/3.png'), url('data/r/4.png')]);
  await answer(0, ok('r3')); await answer(0, ok('r4'));
  assert.ok(r3.src && r4.src, 'and shown, under the new sign-in');
  assert.equal(ART.on, 0); assert.equal(ART.want.size, 0);
  app.artScan();                                           // the next look asks again for the two whose answers were dropped
  assert.deepEqual(net.calls.slice(-2), [url('data/r/1.png'), url('data/r/2.png')]);
  await answer(0, ok('r1')); await answer(0, ok('r2'));
  assert.ok(r1.src.endsWith(':r1') && r2.src.endsWith(':r2'), 'the same picture can be fetched again');
  assert.equal(net.calls.length, 6); assert.equal(ART.on, 0); assert.equal(ART.want.size, 0);
  // the sign-in changes while a 503 retry is waiting: the retry is given up, and its box is looked at again
  reset();
  const s1 = img('data/r/s.png');
  app.artScan();
  await answer(0, busy('1'));
  AUTH.gen++; net.timers[0].fn(); await tick();
  assert.equal(net.calls.length, 1); assert.equal(ART.want.size, 0);
  app.artScan(); await answer(0, ok('s'));
  assert.ok(s1.src.endsWith(':s')); assert.equal(ART.on, 0);
  // locked: nothing is asked for at all
  reset(); AUTH.locked = true;
  img('data/z/f.png'); app.artScan();
  assert.equal(net.calls.length, 0);
  // after unlocking, what is on the page is looked at again
  AUTH.locked = false; app.artDrop(); app.artScan();
  assert.equal(net.calls.length, 1);

  // memory is bounded: the oldest fetched picture is let go
  reset();
  for (let n = 0; n < 85; n++) { img(`data/m/${n}.png`); }
  app.artScan();
  for (let n = 0; n < 62; n++) await answer(0, ok(`m${n}`));
  app.artScan();
  while (net.open.length) await answer(0, ok('m'));
  assert.ok(ART.urls.size <= 80, `at most eighty kept: ${ART.urls.size}`);

  // where it is wired in
  for (const fn of ['async function purgeLocalData() {', 'function authRequired(whole) {', 'async function lockAll() {']) assert.ok(cut(fn, '\n}\n').includes('artDrop();'), `${fn} drops the pictures`);
  assert.ok(cut('async function unlocked() {', '\n}\n').includes('artDrop(); artScan();'), 'unlocking fetches what is on the page again');
  assert.match(page, /new MutationObserver\(\(\) => \{ if \(!due\) due = requestAnimationFrame\(\(\) => \{ due = 0; artScan\(\); \}\); \}\)\.observe\(document\.body, \{ childList: true, subtree: true \}\)/, 'new messages are noticed wherever they are drawn');
  assert.ok(!/localStorage|sessionStorage|caches\./.test(cut('const ART = {', 'function openArtImage')), 'nothing about the pictures is stored on the device');
}

console.log('dashboard_chat_artifacts: ok');
