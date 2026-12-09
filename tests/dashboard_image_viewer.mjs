// The image viewer for pictures in messages (item #289), in src/dashboard.html. Runs the page's own viewer code on a small stand-in page.
// Covers: which pictures belong together, the small preview first and the full image laid over it once decoded (a plain
// <img> at the server's own address), the neighbours loaded ahead, swipe / pinch / pan / double tap and what must not change
// picture (a still finger, an up-and-down drag, a touch the browser took), the keys, the two buttons and the counter,
// focus, less motion, and that nothing in the viewer turns off the browser's press-and-hold menu.
// Sections 8 to 13 are the review of dbc86ba3: the viewer over the document sheet, a preview that is replaced while a finger
// is on it, which pictures are one message outside a chat bubble, a stale preload, a failed load, three fingers, and a resize.
import assert from 'node:assert/strict';
import { readFileSync } from 'node:fs';

const page = readFileSync(new URL('../src/dashboard.html', import.meta.url), 'utf8');
function cut(a, b) {
  const i = page.indexOf(a); assert.ok(i >= 0, `marker not found: ${a}`);
  const j = page.indexOf(b, i); assert.ok(j > i, `end marker not found: ${b}`);
  return page.slice(i, j);
}
const viewer = cut('// The image viewer (#289).', "\n(function () {\n  $('chatFile')");

// ---- a stand-in page: just enough of an element for the viewer ----
function harness({ calm = false } = {}) {
  const T = { now: 1000, timers: [], calm, decodes: [], focused: null, closed: [], opened: [], win: {} };
  class El {
    constructor(tag) { this.tagName = tag.toUpperCase(); this.children = []; this.parentNode = null; this.attrs = {}; this.style = {}; this.dataset = {}; this.listeners = {}; this.className = ''; this.hidden = false; this.clientWidth = 0; this.clientHeight = 0;
      this.naturalWidth = 0; this.naturalHeight = 0; this.complete = false; this.currentSrc = ''; this.alt = '';
      const el = this;
      this.classList = { has: (c) => el.className.split(/\s+/).includes(c), contains: (c) => this.classList.has(c),
        add: (c) => { if (!this.classList.has(c)) el.className = (el.className + ' ' + c).trim(); }, remove: (c) => { el.className = el.className.split(/\s+/).filter(x => x && x !== c).join(' '); },
        toggle: (c, on) => { on ? this.classList.add(c) : this.classList.remove(c); } };
      if (tag === 'img') this.decode = () => new Promise((ok, no) => T.decodes.push({ img: el, ok: () => { el.naturalWidth = 1200; el.naturalHeight = 675; el.complete = true; ok(); }, no: () => no(new Error('decode')) }));
    }
    get offsetWidth() { return 0; }
    get parentElement() { return this.parentNode; }
    appendChild(c) { if (c.parentNode) c.remove(); c.parentNode = this; this.children.push(c); return c; }
    remove() { if (this.parentNode) { this.parentNode.children = this.parentNode.children.filter(x => x !== this); this.parentNode = null; } }
    setAttribute(k, v) { this.attrs[k] = String(v); } getAttribute(k) { return k in this.attrs ? this.attrs[k] : null; } removeAttribute(k) { delete this.attrs[k]; } hasAttribute(k) { return k in this.attrs; }
    addEventListener(n, fn, opts) { (this.listeners[n] ||= []).push({ fn, opts }); }
    fire(n, e) { for (const l of this.listeners[n] || []) l.fn(e); return e; }
    all() { return this.children.flatMap(c => [c, ...c.all()]); }
    matches(sel) { return sel.split(',').some(s => { s = s.trim(); if (s[0] === '#') return this.id === s.slice(1);
      const m = /^(\w+)?(?:\.([\w-]+))?(?:\.([\w-]+))?(?:\[data-act="([\w-]+)"\])?(\[href\])?$/.exec(s); if (!m) throw new Error('selector not supported here: ' + s);
      return (!m[1] || this.tagName === m[1].toUpperCase()) && (!m[2] || this.classList.has(m[2])) && (!m[3] || this.classList.has(m[3])) && (!m[4] || this.dataset.act === m[4]) && (!m[5] || this.href != null); }); }
    querySelectorAll(sel) { return this.all().filter(e => e.matches(sel)); }
    querySelector(sel) { return this.querySelectorAll(sel)[0] || null; }
    closest(sel) { let e = this; while (e) { if (e.matches(sel)) return e; e = e.parentNode; } return null; }
    contains(e) { while (e) { if (e === this) return true; e = e.parentNode; } return false; }
    getBoundingClientRect() { return { left: this.left || 0, top: this.top || 0, width: this.clientWidth, height: this.clientHeight }; }
    focus() { T.focused = this; }
    setPointerCapture() {}
  }
  const body = new El('body'), ids = {};
  const mk = (tag, id, parent = body) => { const e = new El(tag); e.id = id; ids[id] = e; parent.appendChild(e); return e; };
  const sheet = mk('div', 'imgSheet'); mk('h2', 'imgTitle', sheet); mk('span', 'imgPos', sheet); const open = mk('a', 'imgOpen', sheet); open.href = ''; const close = mk('button', 'imgCloseBtn', sheet);
  const stage = mk('div', 'imgStage', sheet); stage.clientWidth = 390; stage.clientHeight = 780; stage.top = 60; mk('div', 'imgTrack', stage);
  mk('button', 'imgPrev', sheet); mk('button', 'imgNext', sheet); mk('span', 'imgSay', sheet);
  const document = { createElement: (t) => new El(t), listeners: {}, addEventListener(n, fn) { (this.listeners[n] ||= []).push(fn); }, fire(n, e) { for (const f of this.listeners[n] || []) f(e); return e; },
    get activeElement() { return T.focused; }, contains: (e) => body.contains(e) };
  const src = [
    'const $ = (id) => ids[id];',
    'const window = { matchMedia: () => ({ matches: T.calm }), addEventListener: (n, fn) => { (T.win[n] ||= []).push(fn); } }; const Date = { now: () => T.now };',
    'const setTimeout = (fn, ms) => { T.timers.push({ fn, ms }); };',
    'const SHEETS = []; const openSheet = (id) => { T.opened.push(id); if (!SHEETS.includes(id)) SHEETS.push(id); }; const closeSheet = (id) => { T.closed.push(id); };',
    'const ATT_SEEN = { 7: { id: 7, name: "upload.png" } }; const attUrl = (a, w) => `/api/operator/attachments/${a.id}${w ? "?w=" + w : ""}`; const attThumbW = () => 640;',
    cut('function artName(path) {', 'function artImage('),
    viewer,
    'return { IMGV, ZOOM, SHEETS, imgAxis, imgSwipeStep, imgGroup, openImage, openArtImage, openImageUrl, openImages, imgStep, imgShow, imgClosed, imgDrawn, zoomAt, zoomSet };',
  ].join('\n');
  const app = new Function('T', 'ids', 'document', src)(T, ids, document);
  // a message with previews: three artifact pictures and one upload, in a bubble
  const bub = new El('div'); bub.className = 'bub them'; body.appendChild(bub);
  const preview = (act, key, val, loaded) => { const b = new El('button'); b.dataset.act = act; b.dataset[key] = val; const im = new El('img'); im.alt = 'alt of ' + val; if (loaded) { im.complete = true; im.naturalWidth = 320; im.currentSrc = `http://host/thumb-in-message?${val}`; } b.appendChild(im); bub.appendChild(b); return b; };
  const btns = [preview('art-view', 'path', 'data/x/a.png', true), preview('art-view', 'path', 'data/x/b.jpg', false), preview('att-view', 'id', '7', true), preview('art-view', 'path', 'data/x/c.png', true)];
  const tick = async () => { for (let i = 0; i < 6; i++) await null; };
  const cur = () => app.IMGV.slides.get(app.IMGV.i);
  let pid = 0;
  const pe = (type, x, y, extra = {}) => { const e = { type, pointerId: 1, pointerType: 'touch', isPrimary: true, button: 0, clientX: x, clientY: y, prevented: false, preventDefault() { this.prevented = true; }, ...extra }; stage.fire(type, e); T.events.push(e); return e; };
  T.events = [];
  const drag = (x0, y0, x1, y1, { ms = 120, steps = 6, end = 'pointerup' } = {}) => { pe('pointerdown', x0, y0); for (let i = 1; i <= steps; i++) { T.now += ms / steps; pe('pointermove', x0 + (x1 - x0) * i / steps, y0 + (y1 - y0) * i / steps); } pe(end, x1, y1); };
  const tap = (x, y) => { pe('pointerdown', x, y); T.now += 60; pe('pointerup', x, y); stage.fire('click', { clientX: x, clientY: y }); T.now += 30; };
  return { T, app, ids, stage, document, body, btns, tick, cur, pe, drag, tap, sheet, El, preview, mk };
}
const FULL = (p) => `/api/artifact?path=${encodeURIComponent(p)}&raw=1`, THUMB = (p, w) => `/api/artifact-thumb?path=${encodeURIComponent(p)}&w=${w}`;
const srcs = (sl) => sl.zoom.children.map(i => i.src);

// ---- 1. What a one-finger drag is ----
{
  const { app } = harness();
  assert.equal(app.imgAxis(0, 0), '', 'a still finger (a press and hold) is not a drag');
  assert.equal(app.imgAxis(8, 3), '', 'a wobble is not a drag'); assert.equal(app.imgAxis(-11, 11), '');
  assert.equal(app.imgAxis(30, 4), 'x'); assert.equal(app.imgAxis(-40, -20), 'x');
  assert.equal(app.imgAxis(30, 25), 'y', 'a diagonal move is not a sideways drag'); assert.equal(app.imgAxis(3, 40), 'y'); assert.equal(app.imgAxis(-20, 20), 'y');
  assert.equal(app.imgSwipeStep(-200, 300, 390), 1, 'far to the left: next'); assert.equal(app.imgSwipeStep(200, 300, 390), -1, 'far to the right: previous');
  assert.equal(app.imgSwipeStep(-40, 500, 390), 0, 'short and slow: stay'); assert.equal(app.imgSwipeStep(-40, 60, 390), 1, 'short and quick: next'); assert.equal(app.imgSwipeStep(-20, 10, 390), 0, 'too short, however quick');
  assert.equal(app.imgSwipeStep(-100, 900, 1440), 0); assert.equal(app.imgSwipeStep(-130, 900, 1440), 1, 'on a wide screen 120 px is far enough');
}

// ---- 2. A tap opens the set the picture belongs to: the preview at once, then the full image in the same box ----
{
  const h = harness(), { app, ids, T, btns } = h;
  T.focused = btns[1];
  app.openArtImage('data/x/b.jpg', btns[1]);
  assert.deepEqual(T.opened, ['imgSheet']);
  assert.equal(app.IMGV.list.length, 4, 'every preview of the message, uploads too'); assert.equal(app.IMGV.i, 1);
  assert.deepEqual(app.IMGV.list.map(e => e.name), ['a.png', 'b.jpg', 'upload.png', 'c.png'], 'in the order drawn');
  assert.deepEqual(app.IMGV.list.map(e => e.full), [FULL('data/x/a.png'), FULL('data/x/b.jpg'), '/api/operator/attachments/7', FULL('data/x/c.png')]);
  assert.equal(app.IMGV.list[0].thumb, 'http://host/thumb-in-message?data/x/a.png', 'a preview the message has already loaded is used as it is: it shows at once');
  assert.equal(app.IMGV.list[1].thumb, THUMB('data/x/b.jpg', 320), 'one not loaded yet: the 320 preview'); assert.equal(app.IMGV.list[2].thumb, 'http://host/thumb-in-message?7');
  assert.equal(app.IMGV.list[1].alt, 'alt of data/x/b.jpg');
  assert.equal(ids.imgTitle.textContent, 'b.jpg'); assert.equal(ids.imgOpen.href, FULL('data/x/b.jpg'), 'the Full size link');
  assert.equal(ids.imgPos.textContent, '2 / 4'); assert.equal(ids.imgPos.hidden, false); assert.equal(ids.imgSay.textContent, 'Image 2 of 4: b.jpg');
  assert.equal(ids.imgPrev.hidden, false); assert.equal(ids.imgPrev.getAttribute('aria-disabled'), 'false'); assert.equal(ids.imgNext.getAttribute('aria-disabled'), 'false');
  assert.deepEqual([...app.IMGV.slides.keys()].sort(), [0, 1, 2], 'the picture and its two neighbours');
  const sl = h.cur();
  assert.deepEqual(srcs(sl), [THUMB('data/x/b.jpg', 320)], 'only the preview is on the page at first');
  assert.equal(sl.el.hasAttribute('aria-hidden'), false); assert.equal(app.IMGV.slides.get(0).el.getAttribute('aria-hidden'), 'true'); assert.equal(app.IMGV.slides.get(2).el.getAttribute('aria-hidden'), 'true');
  assert.deepEqual(srcs(app.IMGV.slides.get(0)), ['http://host/thumb-in-message?data/x/a.png'], "the neighbours' previews load at once");
  assert.equal(ids.imgTrack.style.transform, 'translate3d(calc(-1 * (100% + 16px) + 0px), 0, 0)'); assert.equal(sl.el.style.left, 'calc(1 * (100% + 16px))');
  // the full image: loading off the page, at the server's own address
  assert.equal(T.decodes.length, 1, 'the current full image loads first, alone');
  const full = T.decodes[0].img;
  assert.equal(full.tagName, 'IMG'); assert.equal(full.src, FULL('data/x/b.jpg')); assert.equal(full.parentNode, null, 'not on the page until it is decoded');
  T.decodes[0].ok(); await h.tick();
  assert.equal(full.parentNode, sl.zoom, 'then it is laid over the preview, in the same box');
  assert.ok(full.classList.has('full') && full.classList.has('on'));
  assert.equal(sl.zoom.children.length, 2, 'the preview stays under it for the short fade'); assert.equal(sl.thumb.alt, '', 'and is no longer read out');
  assert.equal(full.alt, 'alt of data/x/b.jpg');
  assert.equal(T.timers.length, 1); T.timers[0].fn();
  assert.deepEqual(srcs(sl), [FULL('data/x/b.jpg')], 'then only the full image is left: a real <img> with the same-origin address');
  assert.ok(!/^blob:|^data:/.test(full.src));
  // then the neighbours' full images
  assert.deepEqual(T.decodes.slice(1).map(d => d.img.src).sort(), ['/api/operator/attachments/7', FULL('data/x/a.png')].sort(), "after it, both neighbours' full images load");
  T.decodes[1].ok(); T.decodes[2].ok(); await h.tick();
  assert.ok(srcs(app.IMGV.slides.get(2)).includes('/api/operator/attachments/7'));

  // next: the neighbour is already there; the far side is dropped, the new neighbour made
  app.imgStep(1);
  assert.equal(app.IMGV.i, 2); assert.equal(ids.imgTitle.textContent, 'upload.png'); assert.equal(ids.imgPos.textContent, '3 / 4'); assert.equal(ids.imgOpen.href, '/api/operator/attachments/7');
  assert.deepEqual([...app.IMGV.slides.keys()].sort(), [1, 2, 3], 'at most three slides are kept');
  assert.ok(ids.imgTrack.classList.has('anim'), 'the change is animated'); assert.equal(ids.imgTrack.style.transform, 'translate3d(calc(-2 * (100% + 16px) + 0px), 0, 0)');
  assert.equal(T.decodes.length, 3, 'a full image that was loaded ahead is not asked for again');
  await h.tick(); assert.equal(T.decodes.length, 4); assert.equal(T.decodes[3].img.src, FULL('data/x/c.png'));
  app.imgStep(1); assert.equal(ids.imgNext.getAttribute('aria-disabled'), 'true'); assert.equal(ids.imgPos.textContent, '4 / 4');
  app.imgStep(1); assert.equal(app.IMGV.i, 3, 'nothing after the last');
  // closing: pictures are let go, and focus returns to the preview when another sheet is still open
  app.SHEETS.length = 0; app.SHEETS.push('chatSheet'); app.imgClosed();
  assert.equal(app.IMGV.slides.size, 0); assert.equal(ids.imgTrack.children.length, 0); assert.equal(T.focused, btns[1], 'focus is back on the preview');
}

// ---- 3. An upload, a picture alone, a late or failed load ----
{
  const h = harness(), { app, ids, T, btns } = h;
  app.openImage(7, btns[2]);
  assert.equal(app.IMGV.i, 2); assert.equal(ids.imgTitle.textContent, 'upload.png'); assert.equal(ids.imgPos.textContent, '3 / 4');
  app.openImage('nope', btns[2]); assert.equal(app.IMGV.i, 2, 'an unknown upload opens nothing');

  app.openImageUrl('one.png', '/t', '/f');
  assert.equal(app.IMGV.list.length, 1); assert.equal(ids.imgPos.hidden, true); assert.equal(ids.imgPrev.hidden, true); assert.equal(ids.imgNext.hidden, true); assert.equal(ids.imgSay.textContent, '');
  assert.equal(app.IMGV.slides.size, 1);
  const stray = new h.El('button'); stray.dataset.act = 'art-view'; stray.dataset.path = 'data/x/solo.png';   // a preview that is not on the page any more
  app.openArtImage('data/x/solo.png', stray); assert.equal(app.IMGV.list.length, 1); assert.equal(ids.imgOpen.href, FULL('data/x/solo.png')); assert.equal(h.cur().thumb.src, THUMB('data/x/solo.png', 320));

  // a full image that arrives after its slide was dropped is not put anywhere
  const n0 = T.decodes.length;
  app.openArtImage('data/x/a.png', btns[0]);
  const first = T.decodes[n0]; assert.equal(first.img.src, FULL('data/x/a.png'));
  app.imgShow(3, false);
  first.ok(); await h.tick();
  assert.equal(first.img.parentNode, null, 'a late full image for a slide that is gone is dropped');
  // a full image that fails: the preview stays, and the next visit tries again
  const d = T.decodes.find(x => x.img.src === FULL('data/x/c.png')); d.no(); d.img.onerror && d.img.onerror(new Error('x')); await h.tick();
  assert.deepEqual(srcs(h.cur()), ['http://host/thumb-in-message?data/x/c.png']); assert.equal(h.cur().full, null);
  // decode() refusing a picture that did load: its load decides
  app.openArtImage('data/x/a.png', btns[0]);
  const d2 = T.decodes.at(-1); d2.no(); await h.tick(); assert.equal(d2.img.parentNode, null); d2.img.onload(); await h.tick();
  assert.equal(d2.img.parentNode, h.cur().zoom, 'shown once it has loaded');
}

// ---- 4. Touch: swipe, and everything that must not change picture ----
{
  const h = harness(), { app, ids, T, btns, stage } = h;
  app.openArtImage('data/x/b.jpg', btns[1]);
  for (const d of T.decodes.slice()) d.ok(); await h.tick(); for (const d of T.decodes.slice()) d.ok(); await h.tick();
  const pos = () => ids.imgPos.textContent, track = () => ids.imgTrack.style.transform;
  const cy = 450;
  // while the finger drags, the row follows it
  h.pe('pointerdown', 300, cy); T.now += 40; h.pe('pointermove', 292, cy + 1);
  assert.equal(track(), 'translate3d(calc(-1 * (100% + 16px) + 0px), 0, 0)', 'nothing moves before the finger has clearly moved sideways');
  T.now += 40; h.pe('pointermove', 200, cy + 6);
  assert.equal(track(), 'translate3d(calc(-1 * (100% + 16px) + -100px), 0, 0)'); assert.ok(!ids.imgTrack.classList.has('anim'), 'it follows the finger, not an animation');
  T.now += 40; h.pe('pointermove', 100, cy + 6); T.now += 40; h.pe('pointerup', 100, cy + 6);
  assert.equal(pos(), '3 / 4', 'a swipe left: next'); assert.ok(ids.imgTrack.classList.has('anim'));
  h.drag(80, cy, 300, cy); assert.equal(pos(), '2 / 4', 'a swipe right: previous');
  h.drag(240, cy, 190, cy, { ms: 60 }); assert.equal(pos(), '3 / 4', 'a short quick flick'); h.drag(190, cy, 240, cy, { ms: 60 }); assert.equal(pos(), '2 / 4');
  h.drag(240, cy, 200, cy, { ms: 600 }); assert.equal(pos(), '2 / 4', 'a short slow drag springs back'); assert.equal(track(), 'translate3d(calc(-1 * (100% + 16px) + 0px), 0, 0)');
  h.drag(200, 300, 210, 600); assert.equal(pos(), '2 / 4', 'up and down: nothing'); assert.equal(T.closed.length, 0);
  h.drag(200, 300, 100, 400); assert.equal(pos(), '2 / 4', 'diagonal: nothing');
  // a press and hold: the finger stays, nothing of ours happens
  h.pe('pointerdown', 200, cy); T.now += 900; h.pe('pointermove', 202, cy + 1); T.now += 300; h.pe('pointerup', 202, cy + 1); stage.fire('click', { clientX: 202, clientY: cy + 1 });
  assert.equal(pos(), '2 / 4'); assert.equal(app.ZOOM.s, 1); assert.equal(T.closed.length, 0, 'a press and hold is not a tap');
  // the browser takes the touch part way through a drag (its menu opened): the row goes back
  h.pe('pointerdown', 300, cy); T.now += 50; h.pe('pointermove', 150, cy); h.pe('pointercancel', 150, cy);
  assert.equal(pos(), '2 / 4'); assert.equal(track(), 'translate3d(calc(-1 * (100% + 16px) + 0px), 0, 0)');
  // a touch that ended without a word does not turn the next one into a pinch
  h.pe('pointerdown', 300, cy, { pointerId: 5 }); h.drag(300, cy, 80, cy); assert.equal(pos(), '3 / 4'); h.drag(80, cy, 300, cy);
  // the ends: the row gives a little and comes back
  app.imgShow(0, false);
  h.pe('pointerdown', 100, cy); T.now += 50; h.pe('pointermove', 300, cy);
  assert.equal(track(), 'translate3d(calc(0 * (100% + 16px) + 60px), 0, 0)', 'pulled past the first picture: a third of the way'); h.pe('pointerup', 300, cy);
  assert.equal(pos(), '1 / 4');
  app.imgShow(1, false);

  // double tap zooms in about the finger, and again zooms out
  h.tap(250, cy); h.tap(250, cy);
  assert.equal(app.ZOOM.s, 2.5); assert.match(h.cur().zoom.style.transform, /scale\(2\.5\)/); assert.equal(T.closed.length, 0);
  // zoomed in: one finger moves the picture and never changes it
  const x0 = app.ZOOM.x; T.now += 1000;
  h.drag(300, cy, 100, cy); assert.equal(pos(), '2 / 4', 'zoomed in, a sideways drag does not change picture'); assert.equal(app.ZOOM.x, x0 - 200); assert.equal(track(), 'translate3d(calc(-1 * (100% + 16px) + 0px), 0, 0)');
  h.drag(300, cy, -900, cy); assert.equal(app.ZOOM.x, -(390 * 2.5 - 390) / 2, 'it stops at the edge of the picture'); assert.equal(pos(), '2 / 4');
  assert.equal(app.ZOOM.y, 0, 'a picture that is not taller than the stage does not move up or down');
  T.now += 1000; h.tap(200, cy); h.tap(200, cy); assert.equal(app.ZOOM.s, 1); assert.equal(h.cur().zoom.style.transform, '');
  // pinch: two fingers
  T.now += 1000;
  h.pe('pointerdown', 150, cy, { pointerId: 1 }); h.pe('pointerdown', 250, cy, { pointerId: 2, isPrimary: false });
  h.pe('pointermove', 100, cy, { pointerId: 1 }); h.pe('pointermove', 300, cy, { pointerId: 2, isPrimary: false });
  assert.equal(app.ZOOM.s, 2, 'fingers twice as far apart: twice the size');
  h.pe('pointerup', 300, cy, { pointerId: 2, isPrimary: false });
  h.pe('pointermove', 20, cy, { pointerId: 1 }); h.pe('pointerup', 20, cy, { pointerId: 1 });
  assert.equal(pos(), '2 / 4', 'the finger left over from a pinch moves the picture; it is not a swipe'); assert.equal(app.ZOOM.s, 2);
  // a pinch back to normal size, and the finger left over is still not a swipe
  h.pe('pointerdown', 100, cy, { pointerId: 1 }); h.pe('pointerdown', 300, cy, { pointerId: 2, isPrimary: false });
  h.pe('pointermove', 180, cy, { pointerId: 1 }); h.pe('pointermove', 220, cy, { pointerId: 2, isPrimary: false });
  assert.equal(app.ZOOM.s, 1); h.pe('pointerup', 220, cy, { pointerId: 2, isPrimary: false }); h.pe('pointermove', 20, cy, { pointerId: 1 }); h.pe('pointerup', 20, cy, { pointerId: 1 });
  assert.equal(pos(), '2 / 4'); assert.equal(app.ZOOM.s, 1);
  h.drag(300, cy, 80, cy); assert.equal(pos(), '3 / 4', 'at normal size a new swipe changes picture again');
  // a step while zoomed in goes on at normal size
  T.now += 1000; h.tap(200, cy); h.tap(200, cy); assert.equal(app.ZOOM.s, 2.5); app.imgStep(-1); assert.equal(app.ZOOM.s, 1); assert.equal(pos(), '2 / 4');

  // a tap on the picture keeps the viewer; a tap beside it closes (the picture is 390 x 219 in a 390 x 780 stage that starts at 60)
  T.now += 1000; h.tap(200, cy); assert.equal(T.closed.length, 0);
  T.now += 1000; h.tap(200, 100); assert.deepEqual(T.closed, ['imgSheet'], 'a tap beside the picture closes');
  T.now += 1000; h.drag(200, 100, 200, 180); h.stage.fire('click', { clientX: 200, clientY: 180 }); assert.equal(T.closed.length, 1, 'a drag that ends beside the picture is not a tap');

  // nothing above cancelled a touch: the browser keeps its press-and-hold menu
  assert.ok(T.events.length > 80); assert.ok(T.events.every(e => e.prevented === false), 'no pointer event of a touch was cancelled');
  const ds = { prevented: false, preventDefault() { this.prevented = true; } }; stage.fire('dragstart', ds); assert.equal(ds.prevented, false, 'a touch may lift the picture; only a mouse drag is kept for moving it');
  h.pe('pointerdown', 10, 10, { pointerType: 'mouse' }); h.pe('pointerup', 10, 10, { pointerType: 'mouse' });
  const dm = { prevented: false, preventDefault() { this.prevented = true; } }; stage.fire('dragstart', dm); assert.equal(dm.prevented, true);
  const n = T.events.length; h.pe('pointerdown', 10, 10, { pointerType: 'mouse', button: 2 }); h.pe('pointermove', 300, 10, { pointerType: 'mouse', button: 2 }); h.pe('pointerup', 300, 10, { pointerType: 'mouse', button: 2 });
  assert.ok(T.events.slice(n).every(e => !e.prevented), 'a right click is left to the browser');
  // the wheel zooms (a mouse; it is the one thing cancelled, so the page behind does not scroll)
  const w = { deltaY: -300, clientX: 195, clientY: 450, prevented: false, preventDefault() { this.prevented = true; } }; stage.fire('wheel', w);
  assert.ok(app.ZOOM.s > 2.7 && app.ZOOM.s < 2.72 && w.prevented);
}

// ---- 5. Keys: arrows change picture, Tab stays inside ----
{
  const h = harness(), { app, ids, T, btns, document } = h;
  app.openArtImage('data/x/a.png', btns[0]);
  const key = (k, extra = {}) => document.fire('keydown', { key: k, prevented: false, preventDefault() { this.prevented = true; }, ...extra });
  assert.equal(key('ArrowRight').prevented, true); assert.equal(ids.imgPos.textContent, '2 / 4');
  key('ArrowLeft'); assert.equal(ids.imgPos.textContent, '1 / 4'); key('ArrowLeft'); assert.equal(ids.imgPos.textContent, '1 / 4', 'nothing before the first');
  assert.equal(key('ArrowRight', { metaKey: true }).prevented, false, 'a browser shortcut is left alone'); assert.equal(ids.imgPos.textContent, '1 / 4');
  // Tab goes round the controls that are shown
  T.focused = ids.imgCloseBtn;
  const order = []; for (let i = 0; i < 5; i++) { assert.equal(key('Tab').prevented, true); order.push(T.focused.id); }
  assert.deepEqual(order, ['imgPrev', 'imgNext', 'imgOpen', 'imgCloseBtn', 'imgPrev']);
  key('Tab', { shiftKey: true }); assert.equal(T.focused.id, 'imgCloseBtn'); key('Tab', { shiftKey: true }); assert.equal(T.focused.id, 'imgOpen');
  T.focused = btns[0]; key('Tab'); assert.equal(T.focused.id, 'imgOpen', 'focus outside comes back in');
  app.openImageUrl('one.png', '/t', '/f'); T.focused = ids.imgCloseBtn; key('Tab'); assert.equal(T.focused.id, 'imgOpen', 'a picture alone: the hidden buttons are skipped'); key('Tab'); assert.equal(T.focused.id, 'imgCloseBtn');
  // with another sheet on top, or the viewer closed, the keys are not taken
  app.SHEETS.push('termSheet'); assert.equal(key('ArrowRight').prevented, false); assert.equal(key('Tab').prevented, false);
}

// ---- 6. Less motion: no slide animation, no fade ----
{
  const h = harness({ calm: true }), { app, ids, T, btns } = h;
  app.openArtImage('data/x/a.png', btns[0]);
  T.decodes[0].ok(); await h.tick();
  assert.deepEqual(srcs(h.cur()), [FULL('data/x/a.png')], 'the full image replaces the preview at once'); assert.equal(T.timers.length, 0);
  app.imgStep(1); assert.ok(!ids.imgTrack.classList.has('anim')); assert.equal(ids.imgPos.textContent, '2 / 4');
  h.drag(300, 450, 80, 450); assert.ok(!ids.imgTrack.classList.has('anim')); assert.equal(ids.imgPos.textContent, '3 / 4');
}

// ---- 7. The page: markup, styles, and what is not there ----
{
  const html = cut('<!-- Full-screen image viewer', '<!-- The full-screen terminal');
  assert.match(html, /role="dialog" aria-modal="true" aria-labelledby="imgTitle"/);
  assert.match(html, /<div class="sheet-bg" id="imgSheet" data-sheet="img" style="background:#000;padding:0;align-items:stretch;z-index:75">/);
  assert.match(html, /<a class="openlink" id="imgOpen" target="_blank" rel="noopener noreferrer">Full size ↗<\/a>/, 'the Full size link is kept');
  assert.match(html, /<button class="iconbtn" data-act="close-sheet" aria-label="Close">/, 'and the close button');
  assert.match(html, /<button class="imgnav prev" id="imgPrev" data-act="img-prev" aria-label="Previous image" hidden>/); assert.match(html, /<button class="imgnav next" id="imgNext" data-act="img-next" aria-label="Next image" hidden>/);
  assert.match(html, /<span class="imgpos" id="imgPos" hidden><\/span>/); assert.match(html, /<span class="sr" id="imgSay" aria-live="polite"><\/span>/);
  assert.ok(!/draggable|<canvas|<img/.test(html), 'no fixed picture element, nothing that stops it being lifted or saved');
  assert.ok(page.includes("  'att-view'(d, el) { openImage(d.id, el); },\n  'art-view'(d, el) { openArtImage(d.path, el); },\n  'img-prev'() { imgStep(-1); },\n  'img-next'() { imgStep(1); },"));
  assert.ok(page.includes("  if (id === 'imgSheet') imgClosed();"), 'closing the sheet lets the pictures go');

  const css = cut('  .imgview {', '  /* Context: what a message is about');
  assert.ok(!css.includes('touch-callout'), 'the press-and-hold menu is never turned off');
  assert.match(css, /\.imgstage \{[^}]*touch-action: none;/, 'gestures are handed to the page by CSS, not by cancelling events');
  assert.equal(css.split('user-select').length - 1, 2, 'user-select is set once (with its -webkit- twin)');
  assert.match(css, /@media \(pointer: fine\), \(pointer: none\) \{ \.imgstage \{ -webkit-user-select: none; user-select: none; \}/, 'and only where there is no touch screen');
  assert.match(css, /\.imgzoom img \{ position: absolute; inset: 0; width: 100%; height: 100%; object-fit: contain; \}/, 'preview and full image share one box');
  assert.match(css, /@media \(hover: none\) and \(pointer: coarse\) \{ \.imgnav:not\(:focus-visible\) \{/, 'on a phone the two buttons are out of sight, and still there for a screen reader or a keyboard');
  assert.match(css, /\.imgnav \{[^}]*width: 44px; height: 44px;/);
  assert.match(page, /@media \(prefers-reduced-motion: reduce\) \{ \* \{ transition: none !important;/, 'the fade and the slide are off with less motion');

  // what the viewer's code may cancel: the wheel, a mouse's drag-lift, and its own keys. Never a pointer or touch event.
  const prevents = viewer.split('\n').filter(l => l.includes('preventDefault') && !l.trimStart().startsWith('//'));
  assert.equal(prevents.length, 4, prevents.join('\n'));
  assert.ok(prevents[0].includes("addEventListener('dragstart', (e) => { if (G.mouse) e.preventDefault(); })"));
  assert.ok(prevents[1].includes("addEventListener('wheel', (e) => { e.preventDefault();"));
  assert.ok(prevents[2].includes("e.key === 'ArrowLeft' || e.key === 'ArrowRight'") && prevents[3].trim() === 'e.preventDefault();');
  for (const gone of ['touchstart', 'touchmove', 'createObjectURL', 'getContext', 'blob:', 'contextmenu', 'stopPropagation']) assert.ok(!viewer.includes(gone), `not in the viewer: ${gone}`);
  assert.ok(viewer.includes('img.src = e.full;') && viewer.includes('img.decode ? img.decode()'), 'the full image is a plain <img>, decoded before it is shown');
}

// ---- 8. The viewer is over every sheet a picture can be opened from, and under reading mode ----
{
  const z = (id) => { const m = new RegExp(`<div class="sheet-bg([^"]*)" id="${id}"[^>]*>`).exec(page); assert.ok(m, id); const inline = /z-index:\s*(\d+)/.exec(m[0]); if (inline) return +inline[1];
    for (const cls of m[1].trim().split(/\s+/).filter(Boolean)) { const own = new RegExp(`\\.sheet-bg\\.${cls} \\{[^}]*z-index: (\\d+);`).exec(page); if (own) return +own[1]; }
    const rule = /\.sheet-bg \{[^}]*z-index: (\d+);/.exec(page); assert.ok(rule, `z-index of ${id}`); return +rule[1]; };
  const img = z('imgSheet');
  assert.equal(img, 75);
  assert.equal(z('artifactModal'), 70, 'the document sheet (item updates, discussions, a Markdown artifact) comes later in the page, so an equal number would cover the viewer');
  for (const id of ['artifactModal', 'chatSheet', 'peerSheet', 'hostSheet', 'termSheet']) assert.ok(z(id) < img, `the viewer is above ${id}`);
  assert.ok(z('readSheet') > img, 'and under reading mode');
  assert.ok(+/\.menu \{ position: fixed; z-index: (\d+);/.exec(page)[1] > img && +/\.toast \{[^}]*z-index: (\d+);/.exec(page)[1] > img, 'and under a menu and a toast');
  for (const m of page.matchAll(/<div class="sheet-bg[^"]*" id="(\w+)"/g)) if (m[1] !== 'imgSheet') assert.notEqual(z(m[1]), img, `${m[1]} does not share the viewer's level`);
}

// ---- 9. A preview is never taken off the page while a finger is down (the finger may be on it) ----
for (const calm of [false, true]) {
  const h = harness({ calm }), { app, ids, T, btns } = h;
  app.openArtImage('data/x/a.png', btns[0]);
  const sl = h.cur(), thumb = sl.thumb, cy = 450;
  h.pe('pointerdown', 300, cy); T.now += 30; h.pe('pointermove', 250, cy);          // a swipe starts on the preview
  assert.equal(ids.imgTrack.style.transform, 'translate3d(calc(0 * (100% + 16px) + -50px), 0, 0)');
  T.decodes[0].ok(); await h.tick();                                                // the full image arrives mid-swipe
  for (const t of T.timers.splice(0)) t.fn();                                        // and the fade is over
  assert.equal(sl.fullEl.parentNode, sl.zoom, 'the full image is shown');
  assert.equal(thumb.parentNode, sl.zoom, `the preview is still on the page while the finger is down (less motion: ${calm})`);
  assert.equal(thumb.style.visibility, 'hidden', 'only hidden');
  assert.equal(app.IMGV.later.length, 1); assert.equal(app.IMGV.down, 1);
  T.now += 30; h.pe('pointermove', 120, cy);
  assert.equal(ids.imgTrack.style.transform, 'translate3d(calc(0 * (100% + 16px) + -180px), 0, 0)', 'the swipe goes on');
  T.now += 30; h.pe('pointerup', 120, cy);
  assert.equal(ids.imgPos.textContent, '2 / 4', 'and ends as a swipe');
  assert.equal(thumb.parentNode, null, 'the preview is removed once the finger is up'); assert.equal(app.IMGV.later.length, 0); assert.equal(app.IMGV.down, 0);
  // two fingers: it waits for the last one
  app.openArtImage('data/x/c.png', btns[3]);
  const s2 = h.cur();
  h.pe('pointerdown', 150, cy, { pointerId: 1 }); h.pe('pointerdown', 250, cy, { pointerId: 2, isPrimary: false });
  assert.equal(T.decodes.at(-1).img.src, FULL('data/x/c.png')); T.decodes.at(-1).ok(); await h.tick(); for (const t of T.timers.splice(0)) t.fn();
  h.pe('pointerup', 250, cy, { pointerId: 2, isPrimary: false });
  assert.equal(s2.thumb.parentNode, s2.zoom, 'one finger is still down'); assert.equal(app.IMGV.down, 1);
  h.pe('pointercancel', 150, cy, { pointerId: 1 });
  assert.equal(s2.thumb.parentNode, null, 'a touch the browser took counts as lifted');
  // with no finger down it goes at once (after the fade, or at once with less motion)
  app.openArtImage('data/x/a.png', btns[0]); const s3 = h.cur(); T.decodes.at(-1).ok(); await h.tick(); for (const t of T.timers.splice(0)) t.fn();
  assert.equal(s3.thumb.parentNode, null);
  // closing with a finger down leaves nothing waiting
  app.openArtImage('data/x/a.png', btns[0]); const s4 = h.cur(); h.pe('pointerdown', 200, cy); T.decodes.at(-1).ok(); await h.tick(); for (const t of T.timers.splice(0)) t.fn();
  assert.equal(app.IMGV.later.length, 1); app.imgClosed(); assert.equal(app.IMGV.later.length, 0); assert.equal(app.IMGV.down, 0); assert.equal(s4.thumb.parentNode, null);
  assert.ok(T.events.every(e => e.prevented === false));
}
assert.ok(viewer.includes("if (IMGV.down > 0) { el.style.visibility = 'hidden'; IMGV.later.push(el); } else el.remove();"));
assert.ok(!viewer.includes('sl.thumb.remove()'), 'the preview is only ever removed through imgDrop');

// ---- 10. One message, outside a chat bubble: its text, its uploads and its attached artifact are one set ----
{
  const h = harness(), { app, body, El } = h;
  const box = (cls, parent, id) => { const e = new El('div'); e.className = cls; if (id) e.id = id; parent.appendChild(e); return e; };
  const pv = (parent, act, key, val) => { const b = new El('button'); b.dataset.act = act; b.dataset[key] = val; b.appendChild(new El('img')); parent.appendChild(b); return b; };
  const message = (cls) => { // text with two pictures in a grid, one more in a later paragraph, then the strip of uploads
    const m = box(cls, body), doc = box('doc msg', m), arts = box('arts', doc);
    const a = pv(arts, 'art-view', 'path', 'data/m/1.png'), b = pv(arts, 'art-view', 'path', 'data/m/2.png'), c = pv(box('p', doc), 'art-view', 'path', 'data/m/3.png');
    const up = pv(box('attimgs', box('atts', m)), 'att-view', 'id', '7');
    return { m, a, b, c, up };
  };
  const names = (g) => g.list.map(e => e.name);
  const ALL = ['1.png', '2.png', '3.png', 'upload.png'];
  for (const cls of ['itupd', 'itupd me', 'xp-b', 'bub them', 'some-other-row']) {
    const x = message(cls);
    assert.deepEqual(names(app.imgGroup(x.up)), ALL, `${cls}: an upload opens with the pictures in the text`); assert.equal(app.imgGroup(x.up).i, 3);
    assert.deepEqual(names(app.imgGroup(x.a)), ALL, `${cls}: a picture in the text opens with the uploads`); assert.equal(app.imgGroup(x.c).i, 2);
  }
  // two updates one after the other stay apart
  const page2 = box('itpage', body), u1 = box('itupd', page2), u2 = box('itupd', page2);
  const p1 = pv(box('attimgs', box('atts', u1)), 'att-view', 'id', '7'), p2 = pv(box('doc msg', u2), 'art-view', 'path', 'data/m/9.png');
  assert.deepEqual(names(app.imgGroup(p1)), ['upload.png']); assert.deepEqual(names(app.imgGroup(p2)), ['9.png']);
  // an update shown inside the document sheet is still its own set; a document's own pictures are one set
  const view = box('', body, 'modalView'), inner = box('itupd', view), d1 = pv(box('p', view), 'art-view', 'path', 'data/d/1.png'), d2 = pv(box('p', view), 'art-view', 'path', 'data/d/2.png');
  const i1 = pv(box('doc msg', inner), 'art-view', 'path', 'data/m/8.png');
  assert.deepEqual(names(app.imgGroup(i1)), ['8.png']);
  assert.deepEqual(names(app.imgGroup(d2)), ['8.png', '1.png', '2.png'], 'a document: every picture in it'); assert.equal(app.imgGroup(d2).i, 2);
}

// ---- 11. A full image that arrives for a viewer that has moved on starts no preload; a load that fails first is not left unhandled ----
{
  const h = harness(), { app, T, btns } = h;
  app.openArtImage('data/x/b.jpg', btns[1]);
  const old = T.decodes[0];
  app.openArtImage('data/x/b.jpg', btns[1]);                 // opened again at the same place, before the first load answered
  assert.equal(T.decodes.length, 2);
  old.ok(); await h.tick();
  assert.equal(T.decodes.length, 2, 'the old load starts no preload of the neighbours');
  assert.equal(old.img.parentNode, null);
  T.decodes[1].ok(); await h.tick();
  assert.equal(T.decodes.length, 4, 'the current one does');
  // the load fails before decode() has answered: nothing is reported as unhandled (node ends a test file on an unhandled rejection)
  app.openImageUrl('one.png', '/t', '/f');
  const d = T.decodes.at(-1); d.img.onerror(new Error('load failed')); await h.tick(); await new Promise(r => setImmediate(r));
  d.no(); await h.tick(); await new Promise(r => setImmediate(r));
  assert.equal(h.cur().full, null); assert.equal(h.cur().thumb.parentNode, h.cur().zoom, 'the preview stays');
  assert.ok(viewer.includes('loaded.catch(() => {});'));
}

// ---- 12. Three fingers back to two: the pinch starts again from those two ----
{
  const h = harness(), { app, T, btns } = h, cy = 450;
  app.openArtImage('data/x/a.png', btns[0]);
  h.pe('pointerdown', 150, cy, { pointerId: 1 }); h.pe('pointerdown', 250, cy, { pointerId: 2, isPrimary: false });
  h.pe('pointermove', 100, cy, { pointerId: 1 }); h.pe('pointermove', 300, cy, { pointerId: 2, isPrimary: false });
  assert.equal(app.ZOOM.s, 2);
  h.pe('pointerdown', 200, 700, { pointerId: 3, isPrimary: false });
  h.pe('pointermove', 20, cy, { pointerId: 1 }); assert.equal(app.ZOOM.s, 2, 'three fingers do nothing');
  h.pe('pointerup', 300, cy, { pointerId: 2, isPrimary: false });                        // fingers 1 (20, 450) and 3 (200, 700) are left, 308 px apart
  const x = app.ZOOM.x, y = app.ZOOM.y;
  h.pe('pointermove', 21, cy, { pointerId: 1 });
  assert.ok(Math.abs(app.ZOOM.s - 2) < 0.01, `no jump when a third finger lifts (${app.ZOOM.s})`); assert.ok(Math.abs(app.ZOOM.x - x) < 2 && Math.abs(app.ZOOM.y - y) < 2);
  h.pe('pointerup', 200, 700, { pointerId: 3, isPrimary: false }); h.pe('pointerup', 21, cy, { pointerId: 1 });
  assert.equal(app.IMGV.down, 0); assert.ok(Math.abs(app.ZOOM.s - 2) < 0.01);
}

// ---- 13. A resize while zoomed in keeps the picture inside its new edges ----
{
  const h = harness(), { app, T, btns, stage } = h;
  assert.equal((T.win.resize || []).length, 1);
  app.openArtImage('data/x/a.png', btns[0]); T.decodes[0].ok(); await h.tick();
  app.zoomSet(3); h.drag(100, 450, 2000, 450);
  assert.equal(app.ZOOM.x, 390, 'at the left edge of a 390 px stage at 3x');
  stage.clientWidth = 300; stage.clientHeight = 600; T.win.resize[0]();
  assert.equal(app.ZOOM.x, 300, 'the new stage is narrower: the picture is brought back inside it'); assert.match(h.cur().zoom.style.transform, /translate\(300px, 0px\) scale\(3\)/);
  app.zoomSet(1); app.ZOOM.x = 0; stage.clientWidth = 390; T.win.resize[0](); assert.equal(h.cur().zoom.style.transform, '', 'at normal size a resize changes nothing');
  app.SHEETS.length = 0; app.ZOOM.s = 2; app.ZOOM.x = 9999; T.win.resize[0](); assert.equal(app.ZOOM.x, 9999, 'with the viewer closed it does nothing');
}

console.log('dashboard_image_viewer: ok');
