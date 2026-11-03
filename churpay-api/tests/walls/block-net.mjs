// Preload: the test API may only talk to this machine. Every other fetch / http(s) request fails and is logged.
import http from "node:http"; import https from "node:https"; import net from "node:net";
const local = (h) => !h || /^(localhost|127\.0\.0\.1|::1|\[::1\])$/i.test(String(h));
const log = (h) => console.error(`[walls] BLOCKED outside call to ${h}`);
const of = (a) => { try { if (typeof a === "string" || a instanceof URL) return new URL(String(a)).hostname; return a?.hostname || a?.host; } catch { return "?"; } };
const realFetch = globalThis.fetch;
globalThis.fetch = (input, init) => { const h = of(typeof input === "object" && input?.url ? input.url : input); if (!local(h)) { log(h); return Promise.reject(new Error("blocked by walls test")); } return realFetch(input, init); };
for (const mod of [http, https]) for (const fn of ["request", "get"]) { const orig = mod[fn]; mod[fn] = function (a, b, c) { const h = of(a); if (!local(h)) { log(h); throw new Error("blocked by walls test"); } return orig.call(this, a, b, c); }; }
const origConnect = net.Socket.prototype.connect;
net.Socket.prototype.connect = function (...args) { const o = args[0]; const h = typeof o === "object" ? o.host : args[1]; const port = typeof o === "object" ? o.port : o; if (h && !local(h) && port !== 5432) { log(h); throw new Error("blocked by walls test"); } return origConnect.apply(this, args); };
console.log("[walls] outside network blocked");
