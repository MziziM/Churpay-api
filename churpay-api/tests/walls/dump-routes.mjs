// Preload (node --import): when the API calls app.listen, write every route with its full mounted path to $ROUTE_DUMP.
import { createRequire } from "node:module"; import fs from "node:fs";
const require = createRequire(process.cwd() + "/package.json");
const express = require("express");
const prefixOf = (layer) => {
  if (layer.path !== undefined && typeof layer.path === "string") return layer.path;
  const src = layer.regexp?.source || "";
  if (layer.regexp?.fast_slash) return "";
  // ^\/api\/?(?=\/|$)  ->  /api ;  keys like :id come back as (?:\/([^\/]+?))
  let p = src.replace(/^\^/, "").replace(/\\\/\?\(\?=\\\/\|\$\)$/, "").replace(/\(\?:\\\/\(\[\^\\\/\]\+\?\)\)/g, () => "/:" + "param").replace(/\\\//g, "/").replace(/\$$/, "").replace(/\/\?$/, "");
  return p === "/" ? "" : p;
};
const walk = (stack, base, out) => {
  for (const layer of stack || []) {
    if (layer.route) {
      const paths = Array.isArray(layer.route.path) ? layer.route.path : [layer.route.path];
      const methods = Object.keys(layer.route.methods).filter((m) => m !== "_all");
      const guards = layer.route.stack.map((l) => l.name).filter((n) => n && n !== "<anonymous>");
      for (const p of paths) if (typeof p === "string") for (const m of methods) out.push({ method: m.toUpperCase(), path: (base + p).replace(/\/+/g, "/"), guards });
    } else if (layer.name === "router" && layer.handle?.stack) {
      const pre = Array.isArray(layer.path) ? null : prefixOf(layer);
      if (pre === null) continue;
      walk(layer.handle.stack, base + pre, out);
    }
  }
};
const orig = express.application.listen;
express.application.listen = function (...args) {
  const out = []; walk(this._router?.stack, "", out);
  fs.writeFileSync(process.env.ROUTE_DUMP, JSON.stringify(out, null, 1));
  console.log(`[walls] dumped ${out.length} routes`);
  return orig.apply(this, args);
};
