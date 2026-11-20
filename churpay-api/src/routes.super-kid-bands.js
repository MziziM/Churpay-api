// Owner › Growth › Kids bands (founder 2026-10-28): make a batch of wristband codes, download the printer's file, give
// a pack of 500 to a church (that switches bands on there) and switch a church back to stickers. Owner only.
import express from "express";
import { BAND_PACK_SIZE, bandPrinterCsv, makeBandCodes, nextBatchId, packIdFor } from "./kid-bands.js";

const fail = (status, message) => Object.assign(new Error(message), { status });
const UUID = /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/i;
const MAX_BATCH = 20000;

export function createKidBandsRouter({ db, requireSuperRole }) {
  const r = express.Router();
  const requireOwner = requireSuperRole("OWNER");
  const who = (req) => String(req.superAdmin?.email || req.user?.email || "owner").slice(0, 160);
  const wrap = (fn) => async (req, res) => {
    try {
      await fn(req, res);
    } catch (e) {
      const status = e.status || 500;
      if (status === 500) console.error("[super/kid-bands]", e.message, e.stack);
      res.status(status).json({ error: status === 500 ? "Could not complete that. Please try again." : e.message });
    }
  };
  const setEnabled = (t, churchId, enabled, by) =>
    t.none(
      `insert into church_kid_band_settings (church_id, enabled, updated_by, updated_at) values ($1, $2, $3, now())
       on conflict (church_id) do update set enabled = excluded.enabled, updated_by = excluded.updated_by, updated_at = now()`,
      [churchId, enabled, by]
    );

  r.get("/kid-bands", requireOwner, wrap(async (_req, res) => {
    const [batches, packs, churches, all] = await Promise.all([
      db.any(`select b.id, b.codes, b.made_at as "madeAt",
                     count(distinct k.pack_id)::int as packs,
                     count(distinct k.pack_id) filter (where k.church_id is not null)::int as given,
                     count(*) filter (where k.status <> 'NEW')::int as used
                from kid_band_batches b join kid_bands k on k.batch_id = b.id group by b.id order by b.id desc`),
      db.any(`select k.pack_id as id, k.batch_id as "batchId", count(*)::int as codes, max(k.church_id::text) as "churchId",
                     max(c.name) as "churchName", max(k.given_at) as "givenAt",
                     count(*) filter (where k.status <> 'NEW')::int as used
                from kid_bands k left join churches c on c.id = k.church_id group by k.pack_id, k.batch_id order by k.pack_id`),
      db.any(`select s.church_id as id, c.name, s.enabled, s.updated_at as "updatedAt",
                     (select count(*)::int from kid_bands b where b.church_id = s.church_id and b.status = 'NEW') as "left",
                     (select count(*)::int from kid_bands b where b.church_id = s.church_id and b.status <> 'NEW') as used
                from church_kid_band_settings s join churches c on c.id = s.church_id order by c.name`),
      db.any(`select id, name, join_code as "joinCode", coalesce(active, true) as active from churches order by name, coalesce(active, true) desc limit 2000`), // Demo Church too: the showroom can show bands
    ]);
    res.json({ ok: true, packSize: BAND_PACK_SIZE, batches, packs, churches, allChurches: all });
  }));

  r.post("/kid-bands/batches", requireOwner, wrap(async (req, res) => {
    const count = Math.round(Number(req.body?.count));
    if (!Number.isFinite(count) || count < BAND_PACK_SIZE || count > MAX_BATCH || count % BAND_PACK_SIZE) {
      throw fail(400, `Make between ${BAND_PACK_SIZE} and ${MAX_BATCH} codes, in packs of ${BAND_PACK_SIZE}.`);
    }
    const batch = await db.tx(async (t) => {
      await t.none("lock table kid_band_batches in exclusive mode");
      const last = await t.oneOrNone("select id from kid_band_batches order by id desc limit 1");
      const id = nextBatchId(last?.id);
      const taken = new Set((await t.any("select code from kid_bands")).map((x) => x.code));
      const codes = makeBandCodes(count, taken);
      await t.none("insert into kid_band_batches (id, codes, made_by) values ($1, $2, $3)", [id, count, who(req)]);
      for (let i = 0; i < codes.length; i += 1000) {
        const slice = codes.slice(i, i + 1000);
        await t.none(
          "insert into kid_bands (code, batch_id, pack_id) select unnest($1::text[]), $2, unnest($3::text[])",
          [slice, id, slice.map((_c, j) => packIdFor(id, i + j))]
        );
      }
      return { id, codes: count, packs: count / BAND_PACK_SIZE };
    });
    res.status(201).json({ ok: true, batch });
  }));

  // the file the printer works from: one line per band, in pack order
  r.get("/kid-bands/batches/:batchId/printer.csv", requireOwner, wrap(async (req, res) => {
    const id = String(req.params.batchId || "").toUpperCase();
    if (!/^B\d{3,}$/.test(id)) throw fail(400, "Unknown batch.");
    const rows = await db.any(`select code, pack_id as "packId" from kid_bands where batch_id = $1 order by pack_id, code`, [id]);
    if (!rows.length) throw fail(404, "Unknown batch.");
    res.setHeader("Content-Type", "text/csv; charset=utf-8");
    res.setHeader("Content-Disposition", `attachment; filename="Churpay kids bands ${id}.csv"`);
    res.send(bandPrinterCsv(rows));
  }));

  // give a pack to a church: its 500 codes now work only at that church's kids desk, and bands switch on there
  r.post("/kid-bands/packs/:packId/give", requireOwner, wrap(async (req, res) => {
    const packId = String(req.params.packId || "").toUpperCase();
    const churchId = String(req.body?.churchId || "").trim();
    if (!UUID.test(churchId)) throw fail(400, "Choose a church.");
    const out = await db.tx(async (t) => {
      const church = await t.oneOrNone("select id, name from churches where id = $1", [churchId]);
      if (!church) throw fail(404, "Church not found.");
      const pack = await t.oneOrNone("select count(*)::int as n, max(church_id::text) as church from kid_bands where pack_id = $1", [packId]);
      if (!pack?.n) throw fail(404, "Unknown pack.");
      if (pack.church && pack.church !== churchId) throw fail(409, "This pack was already given to another church. Take it back first.");
      await t.none("update kid_bands set church_id = $2, given_at = coalesce(given_at, now()) where pack_id = $1", [packId, churchId]);
      await setEnabled(t, churchId, true, who(req));
      return { packId, church: church.name, codes: pack.n };
    });
    res.json({ ok: true, ...out });
  }));

  // a pack sent to the wrong church comes back, as long as none of its bands was used
  r.post("/kid-bands/packs/:packId/take-back", requireOwner, wrap(async (req, res) => {
    const packId = String(req.params.packId || "").toUpperCase();
    const pack = await db.oneOrNone("select count(*)::int as n, count(*) filter (where status <> 'NEW')::int as used from kid_bands where pack_id = $1", [packId]);
    if (!pack?.n) throw fail(404, "Unknown pack.");
    if (pack.used) throw fail(409, `${pack.used} bands from this pack were already used, so it stays with the church.`);
    await db.tx(async (t) => {
      const owner = await t.oneOrNone("select max(church_id::text) as church from kid_bands where pack_id = $1", [packId]);
      await t.none("update kid_bands set church_id = null, given_at = null where pack_id = $1", [packId]);
      // the church's last pack: back on sticker labels
      const left = owner?.church ? await t.one("select count(*)::int as n from kid_bands where church_id = $1", [owner.church]) : { n: 1 };
      if (owner?.church && !left.n) await setEnabled(t, owner.church, false, who(req));
    });
    res.json({ ok: true, packId });
  }));

  // switch a church between bands and sticker labels; its packs stay its own
  r.post("/kid-bands/churches/:churchId", requireOwner, wrap(async (req, res) => {
    const churchId = String(req.params.churchId || "").trim();
    if (!UUID.test(churchId)) throw fail(400, "Unknown church.");
    const enabled = req.body?.enabled === true;
    await setEnabled(db, churchId, enabled, who(req));
    res.json({ ok: true, enabled });
  }));

  return r;
}
