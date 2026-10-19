// The owner's own list on Pulse (founder 2026-10-19: 'add it', after the owner-portal review): decisions and errands only
// the owner can do, ticked off as they are done; each opens the tab where it is done. Today (routes.super-today.js) stays
// read-only; this list is the owner's to write.
import express from "express";

export function createOwnerTodosRouter({ db, requireSuperRole }) {
  const router = express.Router();
  // the owner's own list on Pulse (2026-10-19): add, tick off, open where it is done
  const requireOnlyOwner = requireSuperRole("OWNER");
  const TODO_COLS = `id, title, detail, go_tab as "goTab", go_pill as "goPill", done_at as "doneAt", created_at as "createdAt"`;
  const clean = (v, max) => String(v ?? "").trim().slice(0, max);
  router.get("/owner-todos", requireOnlyOwner, async (req, res) => {
    try {
      const items = await db.any(`select ${TODO_COLS} from owner_todos where done_at is null or done_at > now() - interval '14 days' order by (done_at is not null), sort, created_at`);
      res.json({ items });
    } catch (err) { if (err?.code === "42P01") return res.json({ items: [] }); console.error("[super/owner-todos]", err?.message || err); res.status(500).json({ error: "Internal server error" }); }
  });
  router.post("/owner-todos", requireOnlyOwner, async (req, res) => {
    const title = clean(req.body?.title, 160);
    if (!title) return res.status(400).json({ error: "Write what needs doing." });
    try {
      const row = await db.one(`insert into owner_todos (title, detail, sort, created_by) values ($1, nullif($2, ''), 200, $3) returning ${TODO_COLS}`,
        [title, clean(req.body?.detail, 400), clean(req.superAdmin?.email, 200).toLowerCase() || "owner"]);
      res.status(201).json({ item: row });
    } catch (err) { console.error("[super/owner-todos]", err?.message || err); res.status(500).json({ error: "Internal server error" }); }
  });
  router.patch("/owner-todos/:id", requireOnlyOwner, async (req, res) => {
    if (!/^[0-9a-f-]{36}$/i.test(String(req.params.id))) return res.status(400).json({ error: "Invalid record reference." });
    try {
      const done = req.body?.done === true ? true : req.body?.done === false ? false : null;
      const row = await db.oneOrNone(
        `update owner_todos set done_at = case when $2::boolean is null then done_at when $2 then coalesce(done_at, now()) else null end,
                done_by = case when $2 then $3 when $2 = false then null else done_by end
          where id = $1 returning ${TODO_COLS}`, [req.params.id, done, clean(req.superAdmin?.email, 200).toLowerCase()]);
      if (!row) return res.status(404).json({ error: "Not found." });
      res.json({ item: row });
    } catch (err) { console.error("[super/owner-todos]", err?.message || err); res.status(500).json({ error: "Internal server error" }); }
  });
  router.delete("/owner-todos/:id", requireOnlyOwner, async (req, res) => {
    if (!/^[0-9a-f-]{36}$/i.test(String(req.params.id))) return res.status(400).json({ error: "Invalid record reference." });
    try { await db.none(`delete from owner_todos where id = $1`, [req.params.id]); res.json({ ok: true }); }
    catch (err) { console.error("[super/owner-todos]", err?.message || err); res.status(500).json({ error: "Internal server error" }); }
  });
  return router;
}
