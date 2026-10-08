// GET /api/super/stream: the live channel for the owner portal, the sales app and the staff page (src/realtime.js).
// A server-sent event stream: "data: {table, ids}" lines, a heartbeat every 20 s (nginx closes a quiet proxy after
// 65 s), and an end after 30 minutes so the browser reconnects and the sign-in is checked again.
import express from "express";
import { subscribe, visibleTo } from "./realtime.js";

const HEARTBEAT_MS = 20000;
const MAX_MS = 30 * 60 * 1000;

export function createStreamRouter({ requireSuperRole }) {
  const router = express.Router();
  router.get("/stream", requireSuperRole("OWNER", "SUPPORT", "SALES", "ACCOUNTANT", "HR", "STANDBY"), (req, res) => {
    const role = String(req.superAdmin?.superRole || "").toUpperCase();
    const email = String(req.superAdmin?.email || "").toLowerCase();
    res.status(200).set({
      "Content-Type": "text/event-stream; charset=utf-8",
      "Cache-Control": "no-cache, no-transform",
      Connection: "keep-alive",
      "X-Accel-Buffering": "no", // nginx passes each event on at once
    });
    res.flushHeaders?.();
    const write = (chunk) => { try { res.write(chunk); res.flush?.(); } catch { /* closed */ } };
    write("retry: 5000\n\n");
    write(`data: ${JSON.stringify({ t: "hello" })}\n\n`);
    const off = subscribe((ev) => { if (visibleTo(ev, role, email)) write(`data: ${JSON.stringify(ev)}\n\n`); });
    const beat = setInterval(() => write(": ping\n\n"), HEARTBEAT_MS);
    const stop = setTimeout(() => res.end(), MAX_MS);
    const close = () => { off(); clearInterval(beat); clearTimeout(stop); };
    req.on("close", close);
    res.on("close", close);
  });
  return router;
}
