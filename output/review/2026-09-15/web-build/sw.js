const SW_VERSION = "v20260509-web-brand";
const STATIC_CACHE = `churpay-static-${SW_VERSION}`;
const NAV_CACHE = `churpay-nav-${SW_VERSION}`;

function isBypassedPath(pathname) {
  if (pathname.startsWith("/api/")) return true;
  return false;
}

function shouldBypassRequest(request) {
  const url = new URL(request.url);
  if (url.origin !== self.location.origin) return true;
  return isBypassedPath(url.pathname);
}

async function networkFirstNavigation(request) {
  const cache = await caches.open(NAV_CACHE);
  try {
    const networkResponse = await fetch(request, { cache: "no-store" });
    if (networkResponse && networkResponse.ok) {
      await cache.put(request, networkResponse.clone());
    }
    return networkResponse;
  } catch (error) {
    const cached = await cache.match(request);
    if (cached) return cached;
    const fallback = await cache.match("/");
    if (fallback) return fallback;
    throw error;
  }
}

async function staleWhileRevalidateStatic(request) {
  const cache = await caches.open(STATIC_CACHE);
  const cached = await cache.match(request);

  const networkPromise = fetch(request)
    .then(async (networkResponse) => {
      if (networkResponse && networkResponse.ok) {
        await cache.put(request, networkResponse.clone());
      }
      return networkResponse;
    })
    .catch(() => null);

  if (cached) {
    void networkPromise;
    return cached;
  }

  const networkResponse = await networkPromise;
  if (networkResponse) return networkResponse;
  return fetch(request);
}

self.addEventListener("install", (event) => {
  event.waitUntil(self.skipWaiting());
});

self.addEventListener("activate", (event) => {
  event.waitUntil(
    (async () => {
      const keys = await caches.keys();
      await Promise.all(
        keys
          .filter((key) => key.startsWith("churpay-") && key !== STATIC_CACHE && key !== NAV_CACHE)
          .map((key) => caches.delete(key))
      );
      await self.clients.claim();
    })()
  );
});

self.addEventListener("fetch", (event) => {
  const { request } = event;
  if (request.method !== "GET") return;
  if (shouldBypassRequest(request)) return;

  if (request.mode === "navigate") {
    event.respondWith(networkFirstNavigation(request));
    return;
  }

  const destination = request.destination || "";
  const pathname = new URL(request.url).pathname;
  const isStaticAsset =
    ["script", "style", "image", "font", "manifest"].includes(destination) || pathname.startsWith("/assets/");

  if (isStaticAsset) {
    event.respondWith(staleWhileRevalidateStatic(request));
  }
});
