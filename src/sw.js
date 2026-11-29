// PeerSwarm service worker: Web Push, an offline app shell, and the last snapshot for instant paint.
const SHELL_CACHE = 'peerswarm-shell-v2';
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

// The page itself: fresh from the network when it answers quickly, otherwise the cached shell,
// so the app opens on a bad connection. The cache is refreshed whenever the network does answer.
async function shellResponse(request) {
  const cache = await caches.open(SHELL_CACHE);
  const cached = await cache.match('/');
  const live = fetch(request).then((res) => {
    if (res && res.ok) cache.put('/', res.clone());
    return res;
  });
  if (!cached) return live;
  const first = await Promise.race([live.catch(() => null), timeout(3500)]);
  return first && first.ok ? first : cached;
}

// The snapshot: always the network; a copy is kept so the next cold start can paint immediately
// (the page marks cached data as stale until live data arrives).
async function snapshotResponse(request) {
  const cache = await caches.open(DATA_CACHE);
  try {
    const res = await fetch(request);
    if (res && res.ok) cache.put('/api/snapshot', res.clone());
    return res;
  } catch (err) {
    const cached = await cache.match('/api/snapshot');
    if (cached) return cached;
    throw err;
  }
}

async function staticResponse(request) {
  const cache = await caches.open(SHELL_CACHE);
  const cached = await cache.match(request);
  const live = fetch(request).then((res) => {
    if (res && res.ok) cache.put(request, res.clone());
    return res;
  });
  return cached || live;
}

self.addEventListener('fetch', (event) => {
  const req = event.request;
  if (req.method !== 'GET') return; // operator POSTs always go straight to the server
  const url = new URL(req.url);
  if (url.origin !== self.location.origin) return;
  if (req.mode === 'navigate' || url.pathname === '/' || url.pathname === '/index.html') {
    event.respondWith(shellResponse(req));
  } else if (url.pathname === '/api/snapshot' && !url.search) {
    event.respondWith(snapshotResponse(req));
  } else if (url.pathname === '/manifest.webmanifest' || /^\/icon-\d+\.png$/.test(url.pathname)) {
    event.respondWith(staticResponse(req));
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
  const targetUrl = (event.notification.data && event.notification.data.url) || '/?inbox=1';
  const askId = event.notification.data ? event.notification.data.ask_id : null;
  event.waitUntil(
    self.clients.matchAll({ type: 'window', includeUncontrolled: true }).then((clients) => {
      for (const client of clients) {
        if ('focus' in client) {
          client.focus();
          // The page routes on the URL hash (#ask/6, #chat/claude, …); plain /?inbox=1 opens Needs-you.
          client.postMessage({ type: 'open-inbox', ask_id: askId, url: targetUrl });
          return;
        }
      }
      if (self.clients.openWindow) {
        return self.clients.openWindow(targetUrl);
      }
    })
  );
});
