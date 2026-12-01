// PeerSwarm service worker: Web Push, an offline app shell, and the last snapshot for instant paint.
const SHELL_CACHE = 'peerswarm-shell-v4';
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

function timeout(ms) {
  return new Promise((resolve) => setTimeout(() => resolve(null), ms));
}

function isHtml(res) {
  return ((res && res.headers.get('content-type')) || '').toLowerCase().includes('text/html');
}

// The page itself: fresh from the network when it answers quickly, otherwise the cached shell,
// so the app opens on a bad connection. The cache is refreshed whenever the network does answer.
// Only an HTML answer is ever stored under '/', so nothing else can replace the shell.
async function shellResponse(event) {
  const cache = await caches.open(SHELL_CACHE);
  const cached = await cache.match('/');
  const live = fetch(event.request).then((res) => {
    if (res && res.ok && isHtml(res)) cache.put('/', res.clone());
    return res;
  });
  if (!cached) return live;
  event.waitUntil(live.catch(() => {})); // let a slow answer finish and refresh the cache after we have replied
  const first = await Promise.race([live.catch(() => null), timeout(3500)]);
  return first && first.ok && isHtml(first) ? first : cached;
}

// The snapshot: always the network; a copy is kept so the next cold start can paint immediately
// (the page marks cached data as stale until live data arrives).
async function snapshotResponse(request) {
  const cache = await caches.open(DATA_CACHE);
  try {
    const res = await fetch(request);
    if (res && res.ok) cache.put('/api/snapshot', res.clone());
    // Signed out or refused: the copy kept for offline use belongs to a session that no longer exists.
    else if (res && (res.status === 401 || res.status === 403)) await cache.delete('/api/snapshot');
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

async function staticResponse(event) {
  const request = event.request;
  const cache = await caches.open(SHELL_CACHE);
  const cached = await cache.match(request);
  const live = fetch(request).then((res) => {
    if (res && res.ok) cache.put(request, res.clone());
    return res;
  });
  if (!cached) return live;
  event.waitUntil(live.catch(() => {})); // refresh in the background; offline is not an error here
  return cached;
}

self.addEventListener('fetch', (event) => {
  const req = event.request;
  if (req.method !== 'GET') return; // operator POSTs always go straight to the server
  const url = new URL(req.url);
  if (url.origin !== self.location.origin) return;
  if (url.pathname === '/' || url.pathname === '/index.html') {
    event.respondWith(shellResponse(event)); // the app page only; a navigation to any other path goes to the network
  } else if (url.pathname === '/api/snapshot' && (!url.search || url.search === '?slim=1')) {
    event.respondWith(snapshotResponse(req)); // kept under one key whichever shape the page asked for
  } else if (url.pathname === '/manifest.webmanifest' || /^\/icon-\d+\.png$/.test(url.pathname)) {
    event.respondWith(staticResponse(event));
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
