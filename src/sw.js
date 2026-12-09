// PeerSwarm service worker: Web Push, an app shell that opens from the cache at once, and the last snapshot for instant paint.
const SHELL_CACHE = 'peerswarm-shell-v5';
const DATA_CACHE = 'peerswarm-data-v1';
const SHELL_ASSETS = ['/', '/manifest.webmanifest', '/icon-180.png', '/icon-192.png'];

self.addEventListener('install', (event) => {
  self.skipWaiting();
  event.waitUntil(
    caches.open(SHELL_CACHE).then((c) => Promise.all(SHELL_ASSETS.map((u) => c.add(u).catch(() => {})))).catch(() => {})
  );
});

self.addEventListener('activate', (event) => {
  event.waitUntil(
    caches.keys()
      .then((keys) => Promise.all(keys.filter((k) => k !== SHELL_CACHE && k !== DATA_CACHE).map((k) => caches.delete(k))))
      .then(() => self.clients.claim())
  );
});

function isHtml(res) {
  return ((res && res.headers.get('content-type')) || '').toLowerCase().includes('text/html');
}

// True when the page the network sent is not the one in the cache. A server that sends an ETag is compared by it;
// one that does not is compared by its text.
async function shellChanged(cached, fresh) {
  const a = cached.headers.get('etag'), b = fresh.headers.get('etag');
  if (a && b) return a !== b;
  try { return (await cached.text()) !== (await fresh.text()); } catch (_) { return false; }
}

async function tellClients(msg) {
  const clients = await self.clients.matchAll({ type: 'window', includeUncontrolled: true });
  for (const client of clients) client.postMessage(msg);
}

// The page itself: the cached copy at once, so opening never waits for the network. The network copy is fetched
// behind it; when it differs, it is stored for the next open and the open pages are told a newer one is ready.
// With nothing cached yet, the network answer is the page. Only an HTML answer is ever stored under '/', so nothing
// else can replace the shell.
// Navigations are numbered. A network copy is stored only if no later navigation has already stored the page or
// found it already stored, so a slow answer from before a deploy cannot replace the newer page; and it is compared
// with what is stored at that moment, not with what was stored when the navigation began. A navigation counts as
// seen only once its write has succeeded (or nothing needed writing), so a failed write never shuts out an older
// answer that is still newer than the stored page. Storing is best effort: a full disk never turns a good network
// answer into an error.
// Writes go one after another through a single chain: the "is a later one seen?" check, the comparison and the
// write of one navigation all finish before the next navigation's begin, so two writes can never complete out of order.
// The same ordering keeps the manifest's refreshes in order.
function orderedWrites() {
  let seq = 0, seen = 0, chain = Promise.resolve();
  return {
    next: () => ++seq,
    // Runs write() for request number n unless a later one has already been seen; n is seen once write() succeeds.
    store(n, write) {
      const run = chain.then(async () => { if (n < seen) return; await write(); seen = n; });
      chain = run.catch(() => {});
      return chain;
    },
  };
}
const SHELL_WRITES = orderedWrites();
function storeShell(cache, seq, res) {
  let tell = false;
  return SHELL_WRITES.store(seq, async () => {
    const stored = await cache.match('/');
    const changed = stored ? await shellChanged(stored, res.clone()) : true;
    if (changed) await cache.put('/', res);
    tell = changed && !!stored;
  }).then(() => (tell ? tellClients({ type: 'shell-updated' }).catch(() => {}) : undefined));
}
async function shellResponse(event) {
  const seq = SHELL_WRITES.next();
  const cache = await caches.open(SHELL_CACHE);
  const cached = await cache.match('/');
  const live = fetch(event.request).then((res) => {
    if (res && res.ok && isHtml(res)) event.waitUntil(storeShell(cache, seq, res.clone()));
    return res;
  });
  if (!cached) return live;
  event.waitUntil(live.catch(() => {})); // the check finishes after we have replied; offline is not an error here
  return cached;
}

// The saved snapshot is also written by the open pages. Every writer holds this lock (see the page's
// withSnapshotCopyLock), so a page's "is the stored copy still mine? then remove it" cannot be split by a write here.
function withSnapshotCopyLock(fn) {
  const locks = typeof navigator !== 'undefined' && navigator.locks;
  return locks && typeof locks.request === 'function' ? locks.request('peerswarm-snapshot-copy', fn) : fn();
}

// The snapshot: always the network; a copy is kept so the next cold start can paint immediately
// (the page marks cached data as stale until live data arrives). The copy may wait for the lock after the reply has
// gone, so the fetch event is kept alive until it is written.
async function snapshotResponse(event) {
  const request = event.request;
  const cache = await caches.open(DATA_CACHE);
  try {
    const res = await fetch(request);
    if (res && res.ok) {
      const copy = res.clone();
      event.waitUntil(Promise.resolve().then(() => withSnapshotCopyLock(() => cache.put('/api/snapshot', copy))).catch(() => {}));
    }
    // Signed out or refused: the copy kept for offline use belongs to a session that no longer exists.
    else if (res && (res.status === 401 || res.status === 403)) await withSnapshotCopyLock(() => cache.delete('/api/snapshot'));
    return res;
  } catch (err) {
    const cached = await cache.match('/api/snapshot');
    if (!cached) throw err;
    // Mark the fallback so the page keeps saying the data is stale instead of treating it as live.
    const headers = new Headers(cached.headers);
    headers.set('X-PeerSwarm-Cached', '1');
    return new Response(cached.body, { status: cached.status, statusText: cached.statusText, headers });
  }
}

// Cached first, refreshed behind it.
async function staticResponse(event) {
  const request = event.request;
  const cache = await caches.open(SHELL_CACHE);
  const cached = await cache.match(request);
  const live = fetch(request).then((res) => {
    if (res && res.ok) { const copy = res.clone(); event.waitUntil(Promise.resolve().then(() => cache.put(request, copy)).catch(() => {})); }
    return res;
  });
  if (!cached) return live;
  event.waitUntil(live.catch(() => {})); // refresh in the background; offline is not an error here
  return cached;
}

// The manifest carries the workspace's name, which can change without a new build: it is never final. It is kept
// under its plain path, cached first and refreshed behind it. A copy that an older worker kept under a ?v= address
// still answers until the plain one is written, and is dropped only after that write succeeded (best effort: only a
// failed write of the plain copy keeps a refresh from counting as seen). Refreshes are numbered and written in order,
// so a slow, older answer never replaces a newer name.
const MANIFEST = '/manifest.webmanifest', MANIFEST_WRITES = orderedWrites();
async function manifestResponse(event) {
  const n = MANIFEST_WRITES.next();
  const cache = await caches.open(SHELL_CACHE);
  const versioned = async () => (await cache.keys()).filter((k) => { const u = new URL(k.url); return u.pathname === MANIFEST && u.search; });
  let cached = await cache.match(MANIFEST);
  if (!cached) {
    const old = (await versioned())[0];
    if (old) cached = await cache.match(old);
    // Another refresh may have written the plain copy and dropped the old one meanwhile.
    if (!cached) cached = await cache.match(MANIFEST);
  }
  const live = fetch(event.request).then((res) => {
    if (res && res.ok) {
      const copy = res.clone();
      event.waitUntil(MANIFEST_WRITES.store(n, async () => {
        await cache.put(MANIFEST, copy);
        try { for (const k of await versioned()) await cache.delete(k); } catch (_) {}
      }));
    }
    return res;
  });
  if (!cached) return live;
  event.waitUntil(live.catch(() => {}));
  return cached;
}

// An asset asked for with ?v=<asset version> never changes under that address: the cached copy is final, and
// nothing is fetched again. Copies of the same path under an older version are dropped when a new one is stored.
async function versionedResponse(event) {
  const request = event.request, url = new URL(request.url);
  const cache = await caches.open(SHELL_CACHE);
  const cached = await cache.match(request);
  if (cached) return cached;
  let res;
  try { res = await fetch(request); } catch (err) {
    // Offline before this version was ever fetched: the copy stored at install (without a version) keeps the
    // saved page's icons and manifest working. It is not stored under the versioned address.
    const plain = await cache.match(url.pathname);
    if (plain) return plain;
    throw err;
  }
  if (res && res.ok) {
    const copy = res.clone();
    event.waitUntil((async () => {
      for (const k of await cache.keys()) {
        const u = new URL(k.url);
        if (u.pathname === url.pathname && u.search && u.search !== url.search) await cache.delete(k);
      }
      await cache.put(request, copy);
    })().catch(() => {}));
  }
  return res;
}

// The whole-snapshot reads the page makes. A read for changed sections only (since=) is never stored: the page
// merges it and keeps the copy itself.
const SNAPSHOT_READS = ['', '?slim=1', '?slim=1&bounded=1'];

self.addEventListener('fetch', (event) => {
  const req = event.request;
  if (req.method !== 'GET') return; // operator POSTs always go straight to the server
  const url = new URL(req.url);
  if (url.origin !== self.location.origin) return;
  if (url.pathname === '/' || url.pathname === '/index.html') {
    event.respondWith(shellResponse(event)); // the app page only; a navigation to any other path goes to the network
  } else if (url.pathname === '/api/snapshot' && SNAPSHOT_READS.includes(url.search)) {
    event.respondWith(snapshotResponse(event)); // kept under one key whichever shape the page asked for
  } else if (url.pathname === '/manifest.webmanifest') {
    // It carries the workspace's name, which can change without a new build: never final, kept under its plain path.
    event.respondWith(manifestResponse(event));
  } else if (/^\/(icon-\d+|apple-touch-icon)\.png$/.test(url.pathname)) {
    event.respondWith(/^\?v=[0-9a-f]{12}$/.test(url.search) ? versionedResponse(event) : staticResponse(event));
  }
  // Everything else (event streams, panes, logs, artifacts, search) is live only.
});

self.addEventListener('push', (event) => {
  let data = {
    title: 'PeerSwarm Decision Needed',
    body: 'Open PeerSwarm Operator Inbox to review and reply.',
    url: '/?inbox=1',
    tag: 'peerswarm-operator',
    ask_id: null,
  };
  if (event.data) {
    try {
      const parsed = event.data.json();
      data = Object.assign(data, parsed);
    } catch (_) {
      data.body = event.data.text() || data.body;
    }
  }
  event.waitUntil(
    self.registration.showNotification(data.title, {
      body: data.body,
      icon: '/icon-192.png',
      badge: '/icon-192.png',
      tag: data.tag || 'peerswarm-operator',
      renotify: true,
      data: { url: data.url || '/?inbox=1', ask_id: data.ask_id },
    })
  );
});

self.addEventListener('notificationclick', (event) => {
  event.notification.close();
  const rawUrl = event.notification.data && event.notification.data.url;
  // Only a path on this origin is ever opened or handed to the page. Browsers read "/\\" as "//", so check the result too.
  const ownOrigin = (u) => { try { return new URL(u, self.location.origin).origin === self.location.origin; } catch (_) { return false; } };
  const targetUrl = typeof rawUrl === 'string' && rawUrl.startsWith('/') && !rawUrl.startsWith('//') && ownOrigin(rawUrl) ? rawUrl : '/?inbox=1';
  const askId = event.notification.data ? event.notification.data.ask_id : null;
  const openFresh = () => (self.clients.openWindow ? self.clients.openWindow(targetUrl) : undefined);
  event.waitUntil(
    self.clients.matchAll({ type: 'window', includeUncontrolled: true }).then((clients) => {
      for (const client of clients) {
        if ('focus' in client) {
          // The page routes on the URL hash (#ask/6, #chat/claude, …); plain /?inbox=1 opens Needs-you.
          client.postMessage({ type: 'open-inbox', ask_id: askId, url: targetUrl });
          // Return the focus promise so the worker stays alive until the app is in front (iOS needs this).
          return client.focus().catch(openFresh);
        }
      }
      return openFresh();
    })
  );
});
