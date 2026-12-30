// Video and audio artifacts in the document sheet (item #1643), in src/dashboard.html. Runs the page's own code on a
// small stand-in page. Covers: which file is which, the player's markup (controls, playsinline, preload="metadata",
// never autoplay), the box's shape before the file loads, the line of facts, every reason there is no player (an older
// server, a file over the limit, a format this browser does not play, a locked device, a codec it cannot decode), and
// that closing stops the player and lets go of the file. What a real browser does with the file is checked headless
// (see the item); only a real iPhone shows Safari's own player.
import assert from 'node:assert/strict';
import { readFileSync } from 'node:fs';

const page = readFileSync(new URL('../src/dashboard.html', import.meta.url), 'utf8');
function cut(a, b) {
  const i = page.indexOf(a); assert.ok(i >= 0, `marker not found: ${a}`);
  const j = page.indexOf(b, i); assert.ok(j > i, `end marker not found: ${b}`);
  return page.slice(i, j);
}

function harness({ caps = ['artifact.media'], canPlay = 'maybe', head = 200 } = {}) {
  const T = { caps, canPlay, head, heads: [], calls: [] };
  class El {
    constructor(tag, html = '') {
      this.tag = tag; this.html = html; this.hidden = / hidden(>|\s)/.test(html.slice(0, html.indexOf('>') + 1)); this.listeners = {}; this.isConnected = true; this.textContent = ''; this.videoWidth = 0; this.videoHeight = 0;
      this.attrs = Object.fromEntries([...html.slice(0, html.indexOf('>') + 1).matchAll(/ ([a-z-]+)(?:="([^"]*)")?/g)].map(m => [m[1], m[2] ?? '']));
      this.dataset = { path: unesc(this.attrs['data-path'] ?? '') }; this.style = { cssText: this.attrs.style || '' };
      const cls = (this.attrs.class || '').split(' ');
      this.classList = { contains: (c) => cls.includes(c) };
      this.kids = [];
    }
    get firstElementChild() { return this.kids[0] || null; }
    get lastElementChild() { return this.kids[this.kids.length - 1] || null; }
    set innerHTML(h) { // just the two shapes the page writes: a note, or a box with its player followed by a hidden note
      this._html = h; this.kids = [];
      const box = /^<div class="mediabox[^>]*>/.exec(h);
      if (box) {
        const b = new El('div', box[0]), m = /<(video|audio)[^>]*>/.exec(h), el = new El(m[1], m[0]);
        b.kids = [el]; el.parentElement = b; this.kids.push(b);
      }
      for (const n of h.matchAll(/<div class="medianote"[^>]*>([^<]*)/g)) { const e = new El('div', n[0]); e.textContent = unesc(n[1]); this.kids.push(e); }
      if (h === '') for (const p of this.players || []) p.isConnected = false;
      this.players = this.kids.flatMap(k => k.kids);
    }
    get innerHTML() { return this._html || ''; }
    querySelectorAll(sel) { assert.equal(sel, 'video, audio'); return this.players || []; }
    hasAttribute(k) { return k in this.attrs; } getAttribute(k) { return k in this.attrs ? this.attrs[k] : null; }
    removeAttribute(k) { T.calls.push('removeAttribute ' + k); delete this.attrs[k]; }
    pause() { T.calls.push('pause'); } load() { T.calls.push('load'); }
    addEventListener(n, fn) { this.listeners[n] = fn; }
  }
  const unesc = (s) => s.replace(/&quot;/g, '"').replace(/&#39;/g, "'").replace(/&lt;/g, '<').replace(/&gt;/g, '>').replace(/&amp;/g, '&');
  const view = new El('div'), ids = { modalView: view };
  const src = [
    'const $ = (id) => ids[id]; let DOC = null;',
    'const SNAP = { capabilities: T.caps };',
    'const document = { createElement: (k) => ({ canPlayType: (t) => { T.asked = k + " " + t; return T.canPlay; } }) };',
    'const api = async (url, opts) => { T.heads.push([url, opts && opts.method]); if (T.head === "throw") throw new Error("offline"); return { status: T.head }; };',
    cut('function esc(s) {', 'function fmtTok(n)'),
    cut('function cap(name) {', '\n'),
    cut('function fmtBytes(n) {', '\n'),
    cut('function attExt(name) {', '\n'),
    cut('function artName(path) {', '\n'),
    cut('function artFullUrl(path) {', '\n'),
    cut('function docKind(path, text) {', 'function openDoc(d)'),
    cut('// ---------- Video and audio artifacts (#1643', '// A table wider than its box'),
    'return { docKind, docNoText, mediaPlayable, mediaClock, mediaFacts, mediaWhyNot, mediaShape, mediaKeeps, mediaRelease, mediaMount, setDoc: (d) => { DOC = d; } };',
  ].join('\n');
  return { app: new Function('ids', 'T', src)(ids, T), T, view };
}
const VIDEO = { kind: 'video', path: 'data/2026/12/30/clip.mp4', title: 'clip.mp4', media: { kind: 'video', content_type: 'video/mp4', playable: true, max_bytes: 134217728, duration_ms: 10042, width: 896, height: 512 } };
const doc = (over) => JSON.parse(JSON.stringify(Object.assign({}, VIDEO, over)));

// ---- 1. Which file is which: the server's list, and nothing else ----
{
  const { app } = harness();
  for (const p of ['a/clip.mp4', 'a/CLIP.MP4', 'a/x.m4v', 'a/x.webm']) assert.equal(app.docKind(p, ''), 'video', p);
  for (const p of ['a/x.m4a', 'a/x.mp3', 'a/x.wav', 'a/x.OGG']) assert.equal(app.docKind(p, ''), 'audio', p);
  for (const p of ['a/x.mov', 'a/x.mkv', 'a/x.avi', 'a/x.svg', 'a/x.html', 'a/x.mp4.txt', 'a/mp4', 'a/x.flac']) assert.ok(!['video', 'audio'].includes(app.docKind(p, '')), p);
  assert.equal(app.docKind('a/x.png', ''), 'image'); assert.equal(app.docKind('a/x.md', ''), 'md'); assert.equal(app.docKind('a/x.log', ''), 'log');
  for (const k of ['video', 'audio', 'binary']) assert.ok(app.docNoText({ kind: k }), k);
  for (const k of ['md', 'json', 'image', 'log', 'code']) assert.ok(!app.docNoText({ kind: k }), k);
}

// ---- 2. The player: controls, inline on a phone, only the header is loaded, and nothing starts by itself ----
{
  const { app, view, T } = harness();
  const d = doc(); app.setDoc(d); app.mediaMount(view, d);
  const box = view.firstElementChild, v = box.firstElementChild, note = view.lastElementChild;
  assert.equal(v.tag, 'video');
  assert.ok(v.hasAttribute('controls') && v.hasAttribute('playsinline') && v.getAttribute('preload') === 'metadata');
  assert.ok(!v.hasAttribute('autoplay') && !v.hasAttribute('muted') && !v.hasAttribute('loop'), 'never autoplay');
  assert.equal(v.getAttribute('src'), '/api/artifact?path=data%2F2026%2F12%2F30%2Fclip.mp4&amp;raw=1', 'the artifact address, signed by the cookie: no token in it');
  assert.equal(box.dataset.path, d.path);
  assert.equal(box.style.cssText, 'aspect-ratio:896 / 512;width:min(100%, calc(min(70dvh, 720px) * 1.7500))', 'the picture\'s shape before the file loads; never taller than 70% of the window');
  assert.ok(note.hidden && note.textContent === '', 'no message while it can play');
  assert.equal(T.asked, 'video video/mp4');
  assert.ok(app.mediaPlayable(d) && app.mediaKeeps(view, d), 'a redraw keeps this player');
  assert.ok(!app.mediaKeeps(view, doc({ path: 'data/other.mp4' })) && !app.mediaKeeps(view, doc({ loading: true })) && !app.mediaKeeps(view, doc({ kind: 'log' })));
  // the header did not say the size (WebM), or said otherwise: the box takes the real shape once the browser knows it
  const w = doc({ path: 'data/a.webm', media: { kind: 'video', content_type: 'video/webm', playable: true } }); app.setDoc(w); app.mediaMount(view, w);
  const wb = view.firstElementChild, wv = wb.firstElementChild;
  assert.match(wb.style.cssText, /^aspect-ratio:16 \/ 9;/);
  wv.videoWidth = 1080; wv.videoHeight = 1920; wv.listeners.loadedmetadata();
  assert.match(wb.style.cssText, /^aspect-ratio:1080 \/ 1920;width:min\(100%, calc\(min\(70dvh, 720px\) \* 0\.5625\)\)$/);
  assert.ok(view.lastElementChild.hidden);
  // a name cannot leave its attribute
  const odd = doc({ path: 'data/a"b<c>&d.mp4', title: '"><img src=x onerror=1>' }); app.setDoc(odd); app.mediaMount(view, odd);
  assert.ok(!/<img/.test(view.innerHTML) && view.firstElementChild.dataset.path === odd.path);
  assert.equal(view.firstElementChild.firstElementChild.getAttribute('src'), '/api/artifact?path=data%2Fa%22b%3Cc%3E%26d.mp4&amp;raw=1');
}

// ---- 3. Audio: a compact player ----
{
  const { app, view } = harness();
  const d = doc({ kind: 'audio', path: 'data/voice.m4a', media: { kind: 'audio', content_type: 'audio/mp4', playable: true, duration_ms: 61000 } });
  app.setDoc(d); app.mediaMount(view, d);
  const a = view.firstElementChild.firstElementChild;
  assert.equal(a.tag, 'audio');
  assert.ok(a.hasAttribute('controls') && a.getAttribute('preload') === 'metadata' && !a.hasAttribute('autoplay'));
  assert.ok(view.firstElementChild.classList.contains('audio') && view.firstElementChild.style.cssText === '');
  a.listeners.loadedmetadata(); assert.ok(view.lastElementChild.hidden, 'no picture is expected of audio');
}

// ---- 4. The line of facts ----
{
  const { app } = harness();
  assert.equal(app.mediaFacts(doc(), 2596592), '<div class="t3">MP4 video · 2.5 MB · 0:10 · 896 × 512</div>');
  assert.equal(app.mediaFacts(doc(), null), '<div class="t3">MP4 video · 0:10 · 896 × 512</div>');
  assert.equal(app.mediaFacts(doc({ kind: 'audio', path: 'a/x.ogg', media: { duration_ms: 3723400, width: 5, height: 5 } }), 900), '<div class="t3">Ogg audio · 900 B · 1:02:03</div>');
  assert.equal(app.mediaFacts(doc({ path: 'a/x.webm', media: null }), null), '<div class="t3">WebM video</div>');
  assert.equal(app.mediaFacts({ kind: 'binary', path: 'a/weights.bin' }, 5127), '<div class="t3">Binary file · 5 KB</div>');
  assert.equal(app.mediaClock(59600), '1:00');
}

// ---- 5. Every reason there is no player is said in words, and no bytes are shown as text ----
{
  // a server from before artifact.media: nothing is fetched or played, and there is no download link to a refusal
  let h = harness({ caps: ['artifact.raw'] });
  let d = doc({ media: null }); h.app.setDoc(d); h.app.mediaMount(h.view, d);
  assert.equal(h.view.players.length, 0);
  assert.equal(h.view.firstElementChild.textContent, 'This is a video. This server cannot play or download video yet: it needs a newer PeerSwarm. The file is at the path above.');
  assert.ok(!h.app.mediaPlayable(d), 'no Download link');
  d = doc({ kind: 'audio', path: 'a/x.mp3', media: null }); h.app.mediaMount(h.view, d);
  assert.match(h.view.firstElementChild.textContent, /^This is an audio file\. This server cannot play or download audio yet/);
  // over the server's limit
  h = harness(); d = doc({ media: { kind: 'video', content_type: 'video/mp4', playable: false, max_bytes: 134217728 } }); h.app.mediaMount(h.view, d);
  assert.equal(h.view.players.length, 0);
  assert.equal(h.view.firstElementChild.textContent, 'This video is larger than 128 MB, the most the dashboard plays or downloads. The file is at the path above.');
  assert.ok(!h.app.mediaPlayable(d));
  // a format this browser does not play at all: said at once, with the download
  h = harness({ canPlay: '' }); d = doc({ path: 'a/x.webm', media: { kind: 'video', content_type: 'video/webm', playable: true } }); h.app.mediaMount(h.view, d);
  assert.equal(h.view.players.length, 0);
  assert.equal(h.view.firstElementChild.textContent, 'This browser cannot play this format (webm). Download it to play it in another app.');
  assert.ok(h.app.mediaPlayable(d), 'the Download link stays');
  // the server refused the text view (locked, gone)
  h = harness(); d = doc({ note: 'This device is locked. Unlock to play this.' }); h.app.mediaMount(h.view, d);
  assert.equal(h.view.firstElementChild.textContent, d.note); assert.ok(!h.app.mediaPlayable(d));
  // any other binary file
  h = harness(); d = { kind: 'binary', path: 'a/weights.bin', title: 'weights.bin' }; h.app.mediaMount(h.view, d);
  assert.equal(h.view.firstElementChild.textContent, 'This is a binary file, so there is no text to show here.');
  assert.ok(!h.app.mediaPlayable(d));
}

// ---- 6. A player that fails asks the server why, says it, and is taken off the screen ----
for (const [head, want] of [
  [200, /^This browser cannot play this file \(its format or codec is not supported here\)\. Download it/],
  [401, /^This device is locked\. Unlock to play this\.$/],
  [413, /larger than the dashboard plays or downloads/],
  [404, /no longer serves this file/],
  [403, /no longer serves this file/],
  [500, /could not be loaded/],
  ['throw', /could not be loaded/],
]) {
  const { app, view, T } = harness({ head });
  const d = doc(); app.setDoc(d); app.mediaMount(view, d);
  const box = view.firstElementChild, v = box.firstElementChild, note = view.lastElementChild;
  await v.listeners.error();
  assert.deepEqual(T.heads, [['/api/artifact?path=data%2F2026%2F12%2F30%2Fclip.mp4&raw=1', 'HEAD']], `${head}: one HEAD`);
  assert.ok(!note.hidden && want.test(note.textContent), `${head}: ${note.textContent}`);
  assert.ok(box.hidden && v.getAttribute('src') === null, `${head}: the dead player is gone`);
}
{
  // a picture codec the browser cannot decode while the sound plays: the player stays, and says so
  const { app, view } = harness();
  const d = doc(); app.setDoc(d); app.mediaMount(view, d);
  const v = view.firstElementChild.firstElementChild; v.videoWidth = 0; v.listeners.loadedmetadata();
  assert.ok(!view.lastElementChild.hidden && /cannot show this video's picture/.test(view.lastElementChild.textContent) && !view.firstElementChild.hidden);
  // a late error of a sheet that shows something else by now writes nothing
  const h = harness(); const d2 = doc(); h.app.setDoc(d2); h.app.mediaMount(h.view, d2);
  const v2 = h.view.firstElementChild.firstElementChild, n2 = h.view.lastElementChild;
  h.app.setDoc({ kind: 'log' }); await v2.listeners.error();
  assert.ok(n2.hidden && h.T.heads.length === 0);
}

// ---- 7. Closing the sheet stops the player and lets go of the file ----
{
  const { app, view, T } = harness();
  const d = doc(); app.setDoc(d); app.mediaMount(view, d);
  const v = view.firstElementChild.firstElementChild;
  T.calls.length = 0; app.mediaRelease();
  assert.deepEqual(T.calls, ['pause', 'removeAttribute src', 'load'], 'paused, then the source removed and the element reset: the browser drops its connection');
  assert.equal(view.innerHTML, ''); assert.ok(!v.isConnected);
  T.calls.length = 0; app.mediaRelease(); assert.deepEqual(T.calls, [], 'nothing to do twice');
  assert.match(page, /if \(id === 'artifactModal'\) mediaRelease\(\);/, 'hideSheet releases the player');
  assert.match(page, /if \(mediaKeeps\(view, d\)\) \{[^}]*return; \}[^\n]*\n\s*mediaRelease\(\);/, 'renderDoc keeps the same file\'s player and releases any other');
}

// ---- 8. No "Wrap lines" and no "Copy" for a file with no text; a Download link for media; "Chat about this" stays ----
{
  const tools = cut("$('modalTools').innerHTML = d.loading ? '' :", "$('modalAfter').innerHTML");
  assert.match(tools, /d\.html == null && !noText \? `<button class="chip" aria-pressed="\$\{d\.wrap\}" data-act="doc-wrap">Wrap lines/);
  assert.match(tools, /d\.text && !noText \? `<button class="chip" data-act="doc-copy">Copy/);
  assert.match(tools, /mediaPlayable\(d\) \? `<a class="chip" href="\$\{esc\(artFullUrl\(d\.path\)\)\}&amp;download=1" download="\$\{esc\(artName\(d\.path\)\)\}">Download<\/a>/);
  assert.match(tools, /data-act="chat-about"[^`]*>Chat about this/);
}
console.log('dashboard_media: ok');
