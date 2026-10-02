/* The rep's workspace keeps working with no signal: the page, its files and the last pipeline it saw come from
   this cache when the network is gone. Controls /super/sales-beta.html only. Network first, always: the cache
   is a fallback, never the answer while there is signal (versioned ?v= files excepted, which never change). */
const CACHE_NAME = "churpay-sales-v20261002a";
const SHELL_URL = "/super/sales-beta.html";

self.addEventListener("install", (event) => {
  event.waitUntil(caches.open(CACHE_NAME).then((cache) => cache.add(new Request(SHELL_URL, { cache: "reload" }))).catch(() => undefined));
  self.skipWaiting();
});

self.addEventListener("activate", (event) => {
  event.waitUntil(
    caches.keys().then((keys) => Promise.all(keys.map((key) => (key.startsWith("churpay-sales-") && key !== CACHE_NAME ? caches.delete(key) : undefined)))).catch(() => undefined)
  );
  self.clients.claim();
});

self.addEventListener("message", (event) => {
  if (event.data && event.data.type === "SKIP_WAITING") self.skipWaiting();
  // signing out empties what was kept for the person who was signed in
  if (event.data && event.data.type === "CLEAR") event.waitUntil(caches.delete(CACHE_NAME));
});

const keep = (request, response) => {
  if (response && response.ok && response.type === "basic") {
    const copy = response.clone();
    caches.open(CACHE_NAME).then((cache) => cache.put(request, copy)).catch(() => undefined);
  }
  return response;
};
const networkFirst = (request, fallback) =>
  fetch(request).then((response) => keep(request, response)).catch(() => caches.match(request).then((match) => match || (fallback ? fallback() : Response.error())));

self.addEventListener("fetch", (event) => {
  const { request } = event;
  if (request.method !== "GET") return;
  const url = new URL(request.url);
  if (url.origin !== self.location.origin) return;

  if (request.mode === "navigate") {
    if (url.pathname !== SHELL_URL) return;
    event.respondWith(fetch(request, { cache: "no-store" }).then((response) => keep(SHELL_URL, response)).catch(() => caches.match(SHELL_URL)));
    return;
  }

  if (url.pathname.startsWith("/api/super/sales/")) {
    if (/\/calendar\/|\/export\.csv$/.test(url.pathname)) return;
    event.respondWith(networkFirst(request, () => new Response(JSON.stringify({ error: "No signal. This has not been opened on this phone before." }), { status: 503, headers: { "Content-Type": "application/json" } })));
    return;
  }
  if (url.pathname.startsWith("/api/")) return;

  if (/^\/(super|admin|assets|brand)\//.test(url.pathname) || /^\/(favicon|apple-touch-icon)/.test(url.pathname)) {
    // a ?v= file is immutable: the cache can answer at once
    if (url.searchParams.has("v")) {
      event.respondWith(caches.match(request).then((match) => match || fetch(request).then((response) => keep(request, response))));
      return;
    }
    event.respondWith(networkFirst(request));
  }
});
