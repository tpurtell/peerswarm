// Regression test of the chat's body-only cache. Load the actual page function without the
// dashboard's browser/bootstrap or live data. A render counter represents the Markdown work.
import assert from 'node:assert/strict';
import { readFileSync } from 'node:fs';
const page = readFileSync(new URL('../src/dashboard.html', import.meta.url), 'utf8');
const start = page.indexOf('let CHAT_BODY_CACHE = null;');
const end = page.indexOf('function renderChat(toEnd)', start);
assert.ok(start >= 0 && end > start);
const { render, count, update, cache } = new Function(`
  let SNAP = { peers: [{ id: 'codex', vendor: 'openai', status: 'idle' }], items: [{ id: 12, status: 'open' }] };
  let calls = 0;
  const cap = name => SNAP.capabilities?.includes(name) || false;
  const msgBody = (body, typed) => JSON.stringify([++calls, body, typed]);
  ${page.slice(start, end)}
  return { render: chatBodyRenderer, count: () => calls, update: patch => { SNAP = { ...SNAP, ...patch }; },
    cache: () => CHAT_BODY_CACHE };
`)();

let body = render('codex');
const first = body('item #12 **hello**', false);
const typed = body('item #12 **hello**', true);
assert.notEqual(typed, first, 'the same text typed by an operator must not be treated as Markdown');
assert.equal(count(), 2);
// A fresh snapshot with unchanged reference context is common while the clock/status advances.
update({ server_time: '2026-12-01T00:00:00Z', peers: [{ id: 'codex', vendor: 'openai', status: 'working' }] });
body = render('codex');
assert.equal(body('item #12 **hello**', false), first);
assert.equal(body('item #12 **hello**', true), typed);
assert.equal(body('new reply', false), body('new reply', false));
assert.equal(count(), 3, 'unchanged refresh only parses the new reply');
for (const patch of [
  { items: [{ id: 12, status: 'done' }] },
  { reviews: [{ id: 2, status: 'approved' }] },
  { merges: [{ id: 3, status: 'merged' }] },
  { operator_asks: [{ id: 4, status: 'answered' }] },
  { jobs: [{ id: 5, status: 'running' }] },
  { mail: [{ id: 6, read_at: '2026-12-01' }] },
  { artifacts: [{ id: 7, rel_path: 'data/2026/test.md' }] },
  { summaries: { item: { 12: { short_title: 'New title' } } } },
  { github_repo: 'example/project' },
  { capabilities: ['job.retry_chain'] },
  { peers: [{ id: 'codex', vendor: 'google' }] },
]) {
  update(patch);
  const before = count();
  const r = render('codex');
  r('item #12 **hello**', false);
  assert.equal(count(), before + 1, 'live reference inputs must invalidate old HTML');
  r('item #12 **hello**', false);
  assert.equal(count(), before + 1, 'a body is parsed only once in that render');
}
const before = count();
render('agy')('item #12 **hello**', false);
assert.equal(count(), before + 1, 'switching threads does not reuse the previous peer cache');
assert.equal(cache().rows.size, 1, 'only bodies in the current render are retained');
render('agy')('different', false);
assert.equal(cache().rows.size, 1, 'a body no longer shown is not retained');
console.log('Chat body cache regression checks passed');
