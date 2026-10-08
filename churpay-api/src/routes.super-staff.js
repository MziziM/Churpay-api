// Admin › Staff access (founder 2026-10-08: roles beyond owner, support and sales): an accountant (Finance, read-only),
// an HR person (HR, but approving and paying a pay run stay the owner's) and a standby person (Today and alerts). The
// owner adds them with a temporary password shown once, and can switch them off; sign-in also asks for the code sent
// by email, as for everyone. Owner only.
import express from "express";
import bcrypt from "bcryptjs";
import crypto from "node:crypto";

const ROLES = Object.freeze({ ACCOUNTANT: "Accountant · Finance, read-only", HR: "HR · team, pay runs to prepare, claims, leave", STANDBY: "Standby · Today and alerts" });
const text = (v, max = 200) => String(v ?? "").trim().slice(0, max);
const email = (v) => text(v, 200).toLowerCase();
const temporaryPassword = () => `Cp-${crypto.randomBytes(9).toString("base64url")}`;

export function createStaffRouter({ db, requireSuperRole }) {
  const router = express.Router();
  const requireOwner = requireSuperRole("OWNER");
  const fail = (res, status, error) => res.status(status).json({ error });
  const COLUMNS = `id, lower(email) as email, full_name as "fullName", phone, role, active, created_at as "createdAt"`;

  router.get("/staff", requireOwner, async (_req, res) => {
    try { res.json({ staff: await db.any(`select ${COLUMNS} from company_staff order by active desc, full_name`), roles: ROLES }); }
    catch (err) { if (err?.code === "42P01") return res.json({ staff: [], roles: ROLES }); console.error("[super/staff]", err?.message || err); res.status(500).json({ error: "Internal server error" }); }
  });

  router.post("/staff", requireOwner, async (req, res) => {
    try {
      const to = email(req.body?.email), fullName = text(req.body?.fullName, 120), role = String(req.body?.role || "");
      if (!/^[^@\s]+@[^@\s]+\.[^@\s]+$/.test(to)) return fail(res, 400, "Write their email address.");
      if (!fullName) return fail(res, 400, "Write their name.");
      if (!ROLES[role]) return fail(res, 400, "Choose what they may see.");
      const existing = await db.oneOrNone(`select super_role as role from super_admin_credentials where lower(email) = $1`, [to]);
      if (existing && !["ACCOUNTANT", "HR", "STANDBY"].includes(existing.role)) return fail(res, 409, "That email already signs in to Churpay with another role. Use a different email.");
      const password = temporaryPassword();
      const hash = await bcrypt.hash(password, 10);
      await db.tx(async (t) => {
        await t.none(`insert into company_staff (email, full_name, phone, role, created_by) values ($1, $2, nullif($3,''), $4, $5)
                      on conflict (lower(email)) do update set full_name = excluded.full_name, phone = excluded.phone, role = excluded.role, active = true, updated_at = now()`,
          [to, fullName, text(req.body?.phone, 40), role, email(req.superAdmin?.email)]);
        await t.none(`insert into super_admin_credentials (email, password_hash, super_role, created_at, updated_at) values ($1, $2, $3, now(), now())
                      on conflict (email) do update set password_hash = excluded.password_hash, super_role = excluded.super_role, updated_at = now()`, [to, hash, role]);
      });
      // shown once; only the hash is kept
      res.status(201).json({ staff: await db.one(`select ${COLUMNS} from company_staff where lower(email) = $1`, [to]), temporaryPassword: password, signInUrl: "/super/login/" });
    } catch (err) { console.error("[super/staff] add", err?.message || err); res.status(500).json({ error: "Internal server error" }); }
  });

  // switch someone off (they are signed out at once) or on, or change what they may see
  router.patch("/staff/:id", requireOwner, async (req, res) => {
    try {
      if (!/^[0-9a-f-]{36}$/i.test(String(req.params.id))) return fail(res, 404, "That person was not found.");
      const row = await db.oneOrNone(`select ${COLUMNS} from company_staff where id = $1`, [String(req.params.id)]);
      if (!row) return fail(res, 404, "That person was not found.");
      const role = ROLES[req.body?.role] ? req.body.role : row.role;
      const active = typeof req.body?.active === "boolean" ? req.body.active : row.active;
      await db.tx(async (t) => {
        await t.none(`update company_staff set role = $2, active = $3, updated_at = now() where id = $1`, [row.id, role, active]);
        await t.none(`update super_admin_credentials set super_role = $2, updated_at = now() where lower(email) = $1`, [row.email, role]);
      });
      res.json({ staff: await db.one(`select ${COLUMNS} from company_staff where id = $1`, [row.id]) });
    } catch (err) { console.error("[super/staff] change", err?.message || err); res.status(500).json({ error: "Internal server error" }); }
  });

  return router;
}
