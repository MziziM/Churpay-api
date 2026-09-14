// Kill switch for the previous site's service worker. Returning visitors still hold that worker, which would keep
// serving the old home page from cache; this one replaces it, clears every cache, unregisters itself and reloads.
self.addEventListener('install', () => self.skipWaiting());
self.addEventListener('activate', (event) => {
  event.waitUntil(
    caches.keys()
      .then((keys) => Promise.all(keys.map((key) => caches.delete(key))))
      .then(() => self.registration.unregister())
      .then(() => self.clients.matchAll({ type: 'window' }))
      .then((clients) => clients.forEach((client) => client.navigate(client.url)))
      .catch(() => undefined)
  );
});
