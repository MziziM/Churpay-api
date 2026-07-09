const CACHE_NAME = "churpay-admin-v20260708reportsux1";
const ADMIN_SHELL_URL = "/admin/";
const ADMIN_BETA_URL = "/admin/beta.html";
const ADMIN_DASHBOARD_CSS = "/admin/dashboard.css";
const ADMIN_ASSET_URLS = [
  ADMIN_SHELL_URL,
  "/admin/vendor/tabler-icons/tabler-icons.min.css?v=3.20.0",
  "/brand/tokens.css",
];

self.addEventListener("install", (event) => {
  event.waitUntil(
    caches.open(CACHE_NAME).then((cache) => cache.addAll(ADMIN_ASSET_URLS)).catch(() => undefined)
  );
  self.skipWaiting();
});

self.addEventListener("activate", (event) => {
  event.waitUntil(
    caches.keys().then((keys) =>
      Promise.all(
        keys.map((key) => (key === CACHE_NAME ? undefined : caches.delete(key)))
      )
    ).catch(() => undefined)
  );
  self.clients.claim();
});

self.addEventListener("message", (event) => {
  if (event.data && event.data.type === "SKIP_WAITING") self.skipWaiting();
});

self.addEventListener("fetch", (event) => {
  const { request } = event;
  if (request.method !== "GET") return;

  const url = new URL(request.url);
  if (url.origin !== self.location.origin) return;
  if (!url.pathname.startsWith("/admin")) return;
  if (url.pathname === ADMIN_BETA_URL || url.pathname === ADMIN_DASHBOARD_CSS) {
    event.respondWith(fetch(request, { cache: "no-store" }));
    return;
  }

  if (request.mode === "navigate") {
    event.respondWith(
      fetch(request).catch(() =>
        url.pathname === ADMIN_BETA_URL
          ? caches.match(ADMIN_BETA_URL).then((match) => match || caches.match(ADMIN_SHELL_URL))
          : caches.match(ADMIN_SHELL_URL)
      )
    );
    return;
  }

  event.respondWith(
    fetch(request).catch(() => caches.match(request, { ignoreSearch: true }))
  );
});
