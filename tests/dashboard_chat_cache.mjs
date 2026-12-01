// Regression tests for chat's body-only cache, using the actual Markdown and reference renderers
// without the browser/bootstrap or live data. Count cached-path body renders and compare to fresh HTML.
import assert from 'node:assert/strict';
import { readFileSync } from 'node:fs';
const page = readFileSync(new URL('../src/dashboard.html', import.meta.url), 'utf8');
function cut(a, b) {
  const start = page.indexOf(a), end = page.indexOf(b, start);
  assert.ok(start >= 0 && end > start, a);
  return page.slice(start, end);
}
const { render, count, update, cache, fresh, jobById, retryState } = new Function([
  'let SNAP = {}; let calls = 0;',
  cut('function esc(s)', 'function fmtTok(n)'),
  cut('function cap(name)', 'function aiTag(sm)'),
  cut('const PEER_HEX =', 'function chips(type'),
  cut('function isLinkPath(p)', 'function urlHost(u)'),
  cut('function relArtifact(p)', '// ---------- State ----------'),
  cut('function jobById(id)', 'function jobPill(j)'),
  cut('let CHAT_BODY_CACHE =', 'function renderChat(toEnd)'),
  cut('let MD_EXTERNAL = false;', 'function jsonTree('),
  `const original = msgBody;
   msgBody = (...args) => { calls++; return original(...args); };
   return { render: chatBodyRenderer, count: () => calls, update: patch => { SNAP = { ...SNAP, ...patch }; },
     cache: () => CHAT_BODY_CACHE, fresh: original, jobById, retryState };`,
].join('\n'))();

const branch = 'work/codex/result@abcdef0';
const peers = [{ id: 'codex', vendor: 'openai', status: 'idle' }];
const item = { id: 12, status: 'open', title: 'Original item', owner_peer: 'codex' };
const job = { id: 5, status: 'failed', name: 'Job', peer_id: 'codex', superseded_by_job_id: 8 };
const latest = { id: 8, status: 'running', name: 'Retry', peer_id: 'codex' };
const mail = { id: 6, from_peer: 'codex', to_peer: 'agy', subject: 'Referenced' };
const unrelated = { id: 99, from_peer: 'agy', to_peer: 'claude', subject: 'Unrelated' };
const artifact = { rel_path: 'data/2026/test.md', description: 'Original artifact', url: 'https://example.org/old', title: 'Old link' };
const review = { id: 2, branch: 'work/codex/result', head_sha: 'abcdef01234', status: 'pending', author_peer: 'codex', reviewer_peer: 'agy', round: 1 };
const merge = { id: 3, branch: 'work/codex/result', head_sha: 'abcdef01234', status: 'pending', summary: 'Merge', submitted_by: 'codex' };
update({ peers, items: [item], jobs: [job, latest], mail: [mail, unrelated], reviews: [review], merges: [],
  artifacts: [artifact], operator_asks: [{ id: 4, status: 'open', subject: 'Ask' }], capabilities: ['job.retry_chain'] });
const bodies = [
  ['item #12 **hello**', false], ['item #12 **hello**', true], ['plain reply', false],
  ['job #5 and job #8', false], ['mail #6', false], ['`test.md` and data/2026/test.md', false],
  [branch, true], ['`' + branch + '`', false], ['work/newpeer/unknown', false], ['PR #7', true],
  ['review #2 and merge #3 and ask #4', false], ['`missing.md`', false], ['item #404', false],
];
function refresh(patch, expectedChanges) {
  update(patch);
  const before = count(), body = render('codex');
  for (const [text, typed] of bodies) {
    const html = body(text, typed);
    assert.equal(html, fresh(text, typed), 'stale rendering: ' + text);
    assert.equal(body(text, typed), html, 'reuse within the same render');
  }
  assert.equal(count() - before, expectedChanges);
}
refresh({}, bodies.length);
assert.notEqual(fresh(...bodies[0]), fresh(...bodies[1]), 'typed text is not Markdown');
refresh({ peers: [{ ...peers[0], status: 'working' }], server_time: '2026-12-01T00:00:00Z',
  jobs: [{ ...job, description: 'New description', updated_at: 'later' }, { ...latest, started_at: 'later', command: 'new command' }],
  mail: [mail, { ...unrelated, read_at: 'now' }, { ...unrelated, id: 100, body: 'New unrelated mail' }],
  items: [{ ...item, body: 'New description', updated_at: 'later' }],
  artifacts: [artifact, { rel_path: 'data/2026/other.md', description: 'unrelated' }],
  summaries: { item: { 99: { short_title: 'Unrelated' } }, job: { 5: { summary: 'Long summary not used in chip' } } },
}, 0);
refresh({ items: [{ ...item, status: 'done' }] }, 2);
refresh({ summaries: { item: { 12: { short_title: 'Short title' } } } }, 2);
refresh({ jobs: [job, { ...latest, status: 'succeeded' }] }, 1);
refresh({ jobs: [{ ...job, retry_link_source: 'inferred' }, { ...latest, status: 'succeeded' }] }, 1);
refresh({ capabilities: [] }, 1);
refresh({ mail: [{ ...mail, read_at: 'now' }] }, 1);
refresh({ mail: [{ ...mail, read_at: 'later', acked_at: 'later', body: 'unused' }] }, 0);
refresh({ mail: [{ ...mail, read_at: 'later', subject: 'Updated subject' }] }, 1);
refresh({ artifacts: [{ ...artifact, url: 'https://example.org/new', title: 'New link' }] }, 1);
refresh({ artifacts: [{ rel_path: 'data/2026/missing.md' }, artifact] }, 2);
refresh({ reviews: [{ ...review, status: 'approved' }] }, 3);
refresh({ merges: [merge] }, 3);
refresh({ peers: [...peers, { id: 'newpeer', vendor: 'google' }] }, 1);
refresh({ peers: [{ ...peers[0], vendor: 'google' }, { id: 'newpeer', vendor: 'google' }] }, 7);
refresh({ github_repo: 'example/project' }, 1);
refresh({ github_repo: 'example/new-project' }, 1);
refresh({ items: [{ ...item, status: 'done' }, { id: 404, title: 'Now present', status: 'open' }] }, 1);
const before = count();
render('agy')(...bodies[0]);
assert.equal(count(), before + 1, 'switching threads does not retain previous peer cache');
assert.equal(cache().rows.size, 1, 'only bodies in current render are retained');
render('agy')('different', false);
assert.equal(cache().rows.size, 1, 'a body no longer shown is not retained');
// Job lookups are shared by alerts and references; every replacement snapshot must invalidate the index.
update({ capabilities: ['job.retry_chain'], jobs: [job, latest] });
assert.equal(jobById('5'), job);
assert.equal(jobById(8), latest);
assert.equal(retryState(job).outcome, 'retrying');
const passed = { ...latest, status: 'succeeded' };
update({ jobs: [job, passed] });
assert.equal(jobById('8'), passed);
assert.equal(retryState(job).outcome, 'resolved');
update({ jobs: [job] });
assert.equal(jobById(8), null);
assert.equal(retryState(job).latestStatus, null);
update({ jobs: [] });
assert.equal(jobById(5), null);
console.log('Chat body cache and job lookup regression checks passed');
