// Growth › CRM: Churpay's own sales pipeline.
//
// Two roles reach these routes. OWNER sees every lead and manages the reps. SALES (a sales rep) sees and edits
// only the leads they own, and can reach nothing else under /api/super (see requireSuperAdmin in auth.js).
import express from "express";
import crypto from "node:crypto";
import bcrypt from "bcryptjs";

const failure = (status, message) => Object.assign(new Error(message), { status });
const text = (v, max = 300) =>
  String(v ?? "")
    .trim()
    .slice(0, max);
const email = (v) => text(v, 200).toLowerCase();
const uuid = (v) => {
  if (!/^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/i.test(String(v || "")))
    throw failure(400, "Invalid record reference.");
  return v;
};
const wrap = (fn) => async (req, res) => {
  try {
    await fn(req, res);
  } catch (e) {
    if (e?.code === "42P01") {
      return res.status(503).json({ error: "Sales CRM upgrade in progress. Run migrations and retry." });
    }
    if (!e.status) console.error("[super/sales]", e?.message || e, e?.stack);
    res.status(e.status || 500).json({ error: e.status ? e.message : "Could not complete this request. Please retry." });
  }
};

export const LEAD_STAGES = ["NEW", "CONTACTED", "DEMO", "ONBOARDING", "TRIAL", "WON", "LOST"];
const OPEN_STAGES = ["NEW", "CONTACTED", "DEMO", "ONBOARDING", "TRIAL"];
const LEAD_SOURCES = ["BOOK_DEMO", "WEBSITE", "REP_LINK", "REFERRAL", "APP_STORE", "CONFERENCE", "NETWORK", "WALK_IN", "OTHER"];
const LEAD_INTERESTS = ["STARTER", "GROWTH", "CHURCH_PLUS", "UNSURE"];
const SIZE_BANDS = ["SMALL", "MEDIUM", "LARGE"];
const ACTIVITY_KINDS = ["CALL", "WHATSAPP", "VISIT", "DEMO", "EMAIL", "NOTE"];
const ACTIVITY_OUTCOMES = ["REACHED", "NO_ANSWER"];
const LEAD_VIEWS = ["week", "booked", "followup", "won", "lost", "all"];
const SALES_TIMEZONE = "Africa/Johannesburg";

const oneOf = (value, allowed, fallback) => {
  const key = text(value, 40).toUpperCase().replace(/[\s+-]+/g, "_");
  return allowed.includes(key) ? key : fallback;
};

function parseWhen(value) {
  if (value === null || value === "" || typeof value === "undefined") return null;
  const date = new Date(value);
  if (Number.isNaN(date.getTime())) throw failure(400, "Next step date is not a valid date.");
  return date.toISOString();
}

// What the Status column says. Derived, never stored, so it cannot drift from the facts on the lead.
export function leadStatus(lead, now = new Date()) {
  const stage = String(lead.stage || "NEW").toUpperCase();
  if (stage === "WON") return { label: "Won", tone: "ok" };
  if (stage === "LOST") return { label: "Lost", tone: "off" };
  const due = lead.nextStepAt ? new Date(lead.nextStepAt) : null;
  const overdue = due && due.getTime() < now.getTime();
  if (stage === "DEMO" && due && !overdue) return { label: "Booked", tone: "new" };
  if (Number(lead.noAnswerCount || 0) >= 2) return { label: `No answer ×${Number(lead.noAnswerCount)}`, tone: "late" };
  if (overdue) return { label: "Overdue", tone: "late" };
  if (stage === "TRIAL") return { label: "Nudge", tone: "wait" };
  if (stage === "ONBOARDING") return { label: "Onboarding", tone: "wait" };
  if (stage === "NEW") return { label: "New", tone: "new" };
  return { label: "Follow up", tone: "wait" };
}

const LEAD_COLUMNS = `
  l.id,
  l.church_name as "churchName",
  l.contact_name as "contactName",
  l.contact_role as "contactRole",
  l.phone,
  l.email,
  l.area,
  l.size_band as "sizeBand",
  l.source,
  l.source_detail as "sourceDetail",
  l.interest,
  l.stage,
  l.next_step as "nextStep",
  l.next_step_at as "nextStepAt",
  l.lost_reason as "lostReason",
  lower(l.owner_email) as "ownerEmail",
  coalesce(r.full_name, l.owner_email) as "ownerName",
  l.contact_message_id as "contactMessageId",
  l.onboarding_request_id as "onboardingRequestId",
  l.church_id as "churchId",
  l.no_answer_count as "noAnswerCount",
  l.last_activity_at as "lastActivityAt",
  l.won_at as "wonAt",
  l.lost_at as "lostAt",
  l.created_at as "createdAt",
  l.updated_at as "updatedAt"
`;
const LEAD_FROM = `from sales_leads l left join sales_reps r on lower(r.email) = lower(l.owner_email)`;

// SQL for each pill. "This week" is what needs doing now: due this week, overdue, or newly arrived.
const VIEW_SQL = {
  week: `l.stage in ('NEW','CONTACTED','DEMO','ONBOARDING','TRIAL') and (
      l.next_step_at < date_trunc('week', now() at time zone '${SALES_TIMEZONE}') at time zone '${SALES_TIMEZONE}' + interval '7 days'
      or l.created_at >= date_trunc('week', now() at time zone '${SALES_TIMEZONE}') at time zone '${SALES_TIMEZONE}'
    )`,
  booked: `l.stage = 'DEMO' and l.next_step_at >= now()`,
  followup: `l.stage in ('NEW','CONTACTED','DEMO','ONBOARDING','TRIAL') and not (l.stage = 'DEMO' and l.next_step_at >= now())`,
  won: `l.stage = 'WON' and l.won_at >= now() - interval '30 days'`,
  lost: `l.stage = 'LOST'`,
  all: `true`,
};

const PAID_SUBSCRIPTION_SQL = `
  upper(coalesce(nullif(to_jsonb(pi)->>'source', ''), nullif(coalesce(pi.metadata, '{}'::jsonb)->>'source', ''), '')) = 'CHURPAY_GROWTH_SUBSCRIPTION'
  and upper(coalesce(pi.status, '')) in ('PAID', 'COMPLETE', 'COMPLETED', 'CONFIRMED', 'SUCCESS', 'SUCCESSFUL')`;

// Which of the three commissions a plan earns. Annual wins over tier: the workbook pays R1,000 for any annual plan.
export function commissionKind(planCode) {
  const code = String(planCode || "").toUpperCase();
  if (/ANNUAL|YEAR/.test(code)) return "ANNUAL";
  if (/CHURCH_PLUS/.test(code)) return "CHURCH_PLUS_MONTHLY";
  if (/GROWTH/.test(code)) return "GROWTH_MONTHLY";
  return null;
}

// "2026-09" → the first of that month; anything else → this month in church time.
export function statementMonth(value, now = new Date()) {
  const match = /^(\d{4})-(\d{2})$/.exec(String(value || ""));
  if (match && Number(match[2]) >= 1 && Number(match[2]) <= 12) return `${match[1]}-${match[2]}-01`;
  const local = now.toLocaleDateString("en-CA", { timeZone: SALES_TIMEZONE });
  return `${local.slice(0, 7)}-01`;
}

export function createSalesCrmRouter({ db, requireSuperRole }) {
  const router = express.Router();
  const requireSales = requireSuperRole("OWNER", "SALES");
  const requireOwner = requireSuperRole("OWNER");

  const actor = (req) => email(req.superAdmin?.email);
  const isRep = (req) => String(req.superAdmin?.superRole || "").toUpperCase() === "SALES";

  // A rep's token lives 12 hours. Deactivating them has to bite at once, so every request re-checks the row.
  async function loadActor(req) {
    const me = actor(req);
    let rep = await db.oneOrNone(
      `select id, lower(email) as email, full_name as "fullName", phone, active, earns_commission as "earnsCommission",
              referral_code as "referralCode"
       from sales_reps where lower(email) = $1 limit 1`,
      [me]
    );
    if (isRep(req)) {
      if (!rep?.active) throw failure(403, "This sales account is no longer active.");
      return rep;
    }
    if (!rep) {
      rep = await db.one(
        `insert into sales_reps (email, full_name, earns_commission, referral_code)
         values ($1, $2, false, $3)
         on conflict (lower(email)) do update set updated_at = now()
         returning id, lower(email) as email, full_name as "fullName", phone, active, earns_commission as "earnsCommission",
                   referral_code as "referralCode"`,
        [me, text(process.env.SUPER_ADMIN_NAME, 80) || "Owner", newReferralCode(text(process.env.SUPER_ADMIN_NAME, 80) || "owner")]
      );
    }
    return rep;
  }

  function newReferralCode(fullName) {
    const first = String(fullName || "").trim().split(/\s+/)[0].toLowerCase().replace(/[^a-z]/g, "") || "rep";
    return `${first.slice(0, 16)}-${crypto.randomBytes(2).toString("hex")}`;
  }

  async function logActivity(t, leadId, { kind, outcome = null, note = null, actorEmail }) {
    await t.none(
      `insert into sales_activities (lead_id, kind, outcome, note, actor_email) values ($1,$2,$3,nullif($4,''),$5)`,
      [leadId, kind, outcome, text(note, 2000), actorEmail]
    );
  }

  // Keeps the pipeline honest without anyone typing: demo bookings and church enquiries become leads, a lead whose
  // contact starts onboarding moves to ONBOARDING, and an approved church moves to TRIAL or WON.
  let lastSyncAt = 0;
  async function syncLeads({ force = false } = {}) {
    const now = Date.now();
    if (!force && now - lastSyncAt < 60_000) return;
    lastSyncAt = now;

    await db.none(
      `
      insert into sales_leads (
        church_name, contact_name, phone, email, source, source_detail, interest, stage,
        next_step, next_step_at, contact_message_id, created_by, created_at
      )
      select
        coalesce(nullif(trim(m.church_name), ''), m.full_name),
        m.full_name,
        nullif(trim(m.phone), ''),
        lower(m.email),
        case when m.source = 'book-demo' then 'BOOK_DEMO' else 'WEBSITE' end,
        case when m.source = 'book-demo' then 'Demo booking' else 'Website message' end,
        'UNSURE',
        case
          when m.source = 'book-demo' and m.preferred_date is not null
            and upper(coalesce(m.booking_status, 'BOOKED')) in ('BOOKED', 'CONFIRMED') then 'DEMO'
          else 'NEW'
        end,
        case
          when m.source = 'book-demo' and m.preferred_date is not null
            and upper(coalesce(m.booking_status, 'BOOKED')) in ('BOOKED', 'CONFIRMED') then 'Demo'
          else 'First call'
        end,
        case
          when m.source = 'book-demo' and m.preferred_date is not null
            then (m.preferred_date + coalesce(m.preferred_time, time '09:00')) at time zone '${SALES_TIMEZONE}'
          else null
        end,
        m.id,
        'system',
        m.created_at
      from public_contact_messages m
      where (m.source = 'book-demo' or nullif(trim(m.church_name), '') is not null)
        and not exists (select 1 from sales_leads l where l.contact_message_id = m.id)
      `
    );

    const linked = await db.any(
      `
      update sales_leads l
      set
        onboarding_request_id = o.id,
        stage = case when l.stage in ('NEW', 'CONTACTED', 'DEMO') then 'ONBOARDING' else l.stage end,
        updated_at = now()
      from church_onboarding_requests o
      where l.onboarding_request_id is null
        and l.stage not in ('WON', 'LOST')
        and o.created_at >= l.created_at - interval '1 day'
        and (
          (l.email is not null and lower(l.email) in (lower(o.admin_email), lower(o.church_contact_email), lower(o.pastor_email)))
          or (
            length(regexp_replace(coalesce(l.phone, ''), '\\D', '', 'g')) >= 9
            and right(regexp_replace(l.phone, '\\D', '', 'g'), 9) in (
              right(regexp_replace(coalesce(o.admin_phone, ''), '\\D', '', 'g'), 9),
              right(regexp_replace(coalesce(o.church_contact_phone, ''), '\\D', '', 'g'), 9),
              right(regexp_replace(coalesce(o.pastor_phone, ''), '\\D', '', 'g'), 9)
            )
          )
        )
      returning l.id
      `
    );
    for (const row of linked) {
      await logActivity(db, row.id, { kind: "STAGE", note: "Started onboarding on churpay.com", actorEmail: "system" });
    }

    // A church that applied through a rep's link (churpay.com/onboarding?rep=code). If the contact match above
    // already tied it to a lead nobody owns, the rep gets that lead; if no lead exists at all, one is made for them.
    await db.none(
      `
      update sales_leads l
      set owner_email = lower(r.email), updated_at = now()
      from church_onboarding_requests o
      join sales_reps r on lower(r.referral_code) = lower(o.sales_rep_code) and r.active
      where l.onboarding_request_id = o.id and l.owner_email is null
      `
    );
    const viaLink = await db.any(
      `
      insert into sales_leads (
        church_name, contact_name, phone, email, area, source, source_detail, interest, stage,
        owner_email, onboarding_request_id, created_by, created_at
      )
      select
        o.church_name, o.admin_full_name, o.admin_phone, lower(o.admin_email), o.church_city, 'REP_LINK', 'Signed up with ' || r.full_name || '''s link',
        case when upper(coalesce(o.subscription_plan_code, '')) like '%CHURCH_PLUS%' then 'CHURCH_PLUS'
             when upper(coalesce(o.subscription_plan_code, '')) like '%GROWTH%' then 'GROWTH' else 'STARTER' end,
        'ONBOARDING', lower(r.email), o.id, 'system', o.created_at
      from church_onboarding_requests o
      join sales_reps r on lower(r.referral_code) = lower(o.sales_rep_code) and r.active
      where o.sales_rep_code is not null
        and not exists (select 1 from sales_leads l where l.onboarding_request_id = o.id)
      returning id
      `
    );
    for (const row of viaLink) {
      await logActivity(db, row.id, { kind: "STAGE", note: "Applied through the rep's signup link", actorEmail: "system" });
    }

    const moved = await db.any(
      `
      with facts as (
        select
          l.id,
          o.approved_church_id as church_id,
          (select s.status from church_subscriptions s where s.church_id = o.approved_church_id order by s.updated_at desc limit 1) as sub_status,
          (select s.trial_ends_at from church_subscriptions s where s.church_id = o.approved_church_id order by s.updated_at desc limit 1) as trial_ends_at
        from sales_leads l
        join church_onboarding_requests o on o.id = l.onboarding_request_id
        where l.stage in ('NEW', 'CONTACTED', 'DEMO', 'ONBOARDING', 'TRIAL')
          and o.approved_church_id is not null
      )
      update sales_leads l
      set
        church_id = f.church_id,
        stage = case when upper(coalesce(f.sub_status, '')) = 'TRIALING' then 'TRIAL' else 'WON' end,
        won_at = case when upper(coalesce(f.sub_status, '')) = 'TRIALING' then l.won_at else coalesce(l.won_at, now()) end,
        -- a trial gets its own next step (the day it ends); a won church has nothing left to chase
        next_step = case when upper(coalesce(f.sub_status, '')) <> 'TRIALING' then null when l.stage <> 'TRIAL' then 'Trial ends' else l.next_step end,
        next_step_at = case when upper(coalesce(f.sub_status, '')) <> 'TRIALING' then null when l.stage <> 'TRIAL' then f.trial_ends_at else l.next_step_at end,
        updated_at = now()
      from facts f
      where f.id = l.id
        and l.stage <> (case when upper(coalesce(f.sub_status, '')) = 'TRIALING' then 'TRIAL' else 'WON' end)
      returning l.id, l.stage
      `
    );
    for (const row of moved) {
      await logActivity(db, row.id, {
        kind: "STAGE",
        note: row.stage === "TRIAL" ? "Church approved; paid plan trial started" : "Church is live on Churpay",
        actorEmail: "system",
      });
    }

    await accrueCommissions();
  }

  // One commission per church, earned the moment its first paid subscription payment clears, for whoever owns the
  // lead then. A church that was already paying before the lead existed earns nothing: nobody sold it.
  async function accrueCommissions() {
    const due = await db.any(
      `
      select distinct on (l.church_id)
        l.id as "leadId", l.church_id as "churchId", lower(l.owner_email) as "repEmail", p.first_paid_at as "earnedAt",
        (select s.plan_code from church_subscriptions s where s.church_id = l.church_id order by s.updated_at desc limit 1) as "planCode",
        r.commission_growth_cents as growth, r.commission_church_plus_cents as plus, r.commission_annual_cents as annual
      from sales_leads l
      join sales_reps r on lower(r.email) = lower(l.owner_email) and r.earns_commission
      join lateral (
        select min(coalesce(pi.updated_at, pi.created_at)) as first_paid_at
        from payment_intents pi
        where pi.church_id = l.church_id and ${PAID_SUBSCRIPTION_SQL}
      ) p on p.first_paid_at is not null and p.first_paid_at >= l.created_at
      where l.church_id is not null
        and not exists (select 1 from sales_commissions c where c.church_id = l.church_id)
      order by l.church_id, l.created_at asc
      `
    );
    for (const row of due) {
      const kind = commissionKind(row.planCode);
      if (!kind) continue;
      const amount = kind === "ANNUAL" ? row.annual : kind === "CHURCH_PLUS_MONTHLY" ? row.plus : row.growth;
      const inserted = await db.oneOrNone(
        `insert into sales_commissions (rep_email, church_id, lead_id, plan_code, kind, amount_cents, earned_at)
         values ($1,$2,$3,$4,$5,$6,$7) on conflict (church_id) do nothing returning id`,
        [row.repEmail, row.churchId, row.leadId, row.planCode, kind, amount, row.earnedAt]
      );
      if (inserted) {
        await logActivity(db, row.leadId, { kind: "STAGE", note: `First paid invoice cleared · commission R${(amount / 100).toFixed(0)} earned`, actorEmail: "system" });
        await db.none(`update sales_leads set stage = 'WON', won_at = coalesce(won_at, $2), next_step = null, next_step_at = null, updated_at = now() where id = $1 and stage <> 'WON'`, [row.leadId, row.earnedAt]);
      }
    }
  }

  function scope(req, params) {
    if (!isRep(req)) return "true";
    params.push(actor(req));
    return `lower(l.owner_email) = $${params.length}`;
  }

  async function loadLead(req, leadId) {
    const params = [uuid(leadId)];
    const lead = await db.oneOrNone(`select ${LEAD_COLUMNS} ${LEAD_FROM} where l.id = $1 and ${scope(req, params)}`, params);
    if (!lead) throw failure(404, "Lead not found.");
    return lead;
  }

  const present = (lead) => ({ ...lead, status: leadStatus(lead) });

  async function resolveOwner(req, requested, fallback) {
    if (isRep(req)) return actor(req);
    if (typeof requested === "undefined") return fallback;
    const wanted = email(requested);
    if (!wanted) return null;
    const rep = await db.oneOrNone(`select lower(email) as email from sales_reps where lower(email) = $1 and active`, [wanted]);
    if (!rep) throw failure(400, "That owner is not an active member of the sales team.");
    return rep.email;
  }

  router.get(
    "/sales/me",
    requireSales,
    wrap(async (req, res) => {
      const me = await loadActor(req);
      res.json({ role: isRep(req) ? "SALES" : "OWNER", me });
    })
  );

  // A rep is handed a temporary password by the owner; this is how they replace it with their own.
  router.post(
    "/sales/me/password",
    requireSuperRole("SALES"),
    wrap(async (req, res) => {
      await loadActor(req);
      const current = String(req.body?.currentPassword || "");
      const next = String(req.body?.newPassword || "");
      if (next.length < 10) throw failure(400, "Choose a password of at least 10 characters.");
      const row = await db.oneOrNone(
        `select password_hash as "passwordHash" from super_admin_credentials where lower(email) = $1 and super_role = 'SALES'`,
        [actor(req)]
      );
      const matches = row ? await bcrypt.compare(current, row.passwordHash).catch(() => false) : false;
      if (!matches) throw failure(401, "Your current password is not right.");
      await db.none(`update super_admin_credentials set password_hash = $2, updated_at = now() where lower(email) = $1`, [
        actor(req),
        await bcrypt.hash(next, 10),
      ]);
      res.json({ ok: true });
    })
  );

  router.get(
    "/sales/leads",
    requireSales,
    wrap(async (req, res) => {
      await loadActor(req);
      await syncLeads().catch((err) => console.error("[super/sales] sync failed", err?.message || err));

      const view = LEAD_VIEWS.includes(String(req.query.view || "")) ? String(req.query.view) : "week";
      const params = [];
      const where = [scope(req, params)];
      const search = text(req.query.search, 80);
      if (search) {
        params.push(`%${search.toLowerCase()}%`);
        where.push(
          `(lower(l.church_name) like $${params.length} or lower(coalesce(l.contact_name,'')) like $${params.length} or lower(coalesce(l.area,'')) like $${params.length} or coalesce(l.phone,'') like $${params.length} or lower(coalesce(l.email,'')) like $${params.length})`
        );
      }
      if (!isRep(req) && req.query.owner) {
        if (String(req.query.owner) === "unassigned") where.push(`l.owner_email is null`);
        else {
          params.push(email(req.query.owner));
          where.push(`lower(l.owner_email) = $${params.length}`);
        }
      }
      const base = where.join(" and ");

      const counts = await db.one(
        `select
           count(*) filter (where ${VIEW_SQL.week})::int as week,
           count(*) filter (where ${VIEW_SQL.booked})::int as booked,
           count(*) filter (where ${VIEW_SQL.followup})::int as followup,
           count(*) filter (where ${VIEW_SQL.won})::int as won,
           count(*) filter (where ${VIEW_SQL.lost})::int as lost,
           count(*)::int as "all",
           count(*) filter (where l.owner_email is null and l.stage not in ('WON','LOST'))::int as unassigned
         ${LEAD_FROM} where ${base}`,
        params
      );
      const leads = await db.any(
        `select ${LEAD_COLUMNS} ${LEAD_FROM}
         where ${base} and ${VIEW_SQL[view]}
         order by
           case when l.stage in ('WON','LOST') then 1 else 0 end,
           l.next_step_at asc nulls last,
           l.created_at desc
         limit 500`,
        params
      );
      res.json({ view, counts, leads: leads.map(present) });
    })
  );

  router.post(
    "/sales/leads",
    requireSales,
    wrap(async (req, res) => {
      await loadActor(req);
      const body = req.body || {};
      const churchName = text(body.churchName, 160);
      if (!churchName) throw failure(400, "Church name is required.");
      const ownerEmail = await resolveOwner(req, body.ownerEmail, actor(req));
      const stage = oneOf(body.stage, OPEN_STAGES, "NEW");
      const lead = await db.tx(async (t) => {
        const row = await t.one(
          `insert into sales_leads (
             church_name, contact_name, contact_role, phone, email, area, size_band,
             source, source_detail, interest, stage, next_step, next_step_at, owner_email, created_by
           ) values (
             $1, nullif($2,''), nullif($3,''), nullif($4,''), nullif($5,''), nullif($6,''), $7,
             $8, nullif($9,''), $10, $11, nullif($12,''), $13, $14, $15
           ) returning id`,
          [
            churchName,
            text(body.contactName, 120),
            text(body.contactRole, 80),
            text(body.phone, 40),
            email(body.email),
            text(body.area, 120),
            oneOf(body.sizeBand, SIZE_BANDS, null),
            oneOf(body.source, LEAD_SOURCES, "OTHER"),
            text(body.sourceDetail, 160),
            oneOf(body.interest, LEAD_INTERESTS, "UNSURE"),
            stage,
            text(body.nextStep, 160),
            parseWhen(body.nextStepAt),
            ownerEmail,
            actor(req),
          ]
        );
        if (text(body.note, 2000)) {
          await logActivity(t, row.id, { kind: "NOTE", note: body.note, actorEmail: actor(req) });
          await t.none(`update sales_leads set last_activity_at = now() where id = $1`, [row.id]);
        }
        return row;
      });
      res.status(201).json({ lead: present(await loadLead(req, lead.id)) });
    })
  );

  router.get(
    "/sales/leads/:leadId",
    requireSales,
    wrap(async (req, res) => {
      await loadActor(req);
      const lead = await loadLead(req, req.params.leadId);
      const activities = await db.any(
        `select a.id, a.kind, a.outcome, a.note, a.created_at as "createdAt",
                lower(a.actor_email) as "actorEmail", coalesce(r.full_name, a.actor_email) as "actorName"
         from sales_activities a left join sales_reps r on lower(r.email) = lower(a.actor_email)
         where a.lead_id = $1 order by a.created_at desc limit 200`,
        [lead.id]
      );
      res.json({ lead: present(lead), activities });
    })
  );

  router.patch(
    "/sales/leads/:leadId",
    requireSales,
    wrap(async (req, res) => {
      await loadActor(req);
      const lead = await loadLead(req, req.params.leadId);
      const body = req.body || {};
      const has = (key) => Object.prototype.hasOwnProperty.call(body, key);

      const next = {
        churchName: has("churchName") ? text(body.churchName, 160) : lead.churchName,
        contactName: has("contactName") ? text(body.contactName, 120) : lead.contactName,
        contactRole: has("contactRole") ? text(body.contactRole, 80) : lead.contactRole,
        phone: has("phone") ? text(body.phone, 40) : lead.phone,
        email: has("email") ? email(body.email) : lead.email,
        area: has("area") ? text(body.area, 120) : lead.area,
        sizeBand: has("sizeBand") ? oneOf(body.sizeBand, SIZE_BANDS, null) : lead.sizeBand,
        source: has("source") ? oneOf(body.source, LEAD_SOURCES, lead.source) : lead.source,
        sourceDetail: has("sourceDetail") ? text(body.sourceDetail, 160) : lead.sourceDetail,
        interest: has("interest") ? oneOf(body.interest, LEAD_INTERESTS, lead.interest) : lead.interest,
        stage: has("stage") ? oneOf(body.stage, LEAD_STAGES, lead.stage) : lead.stage,
        nextStep: has("nextStep") ? text(body.nextStep, 160) : lead.nextStep,
        nextStepAt: has("nextStepAt") ? parseWhen(body.nextStepAt) : lead.nextStepAt,
        lostReason: has("lostReason") ? text(body.lostReason, 300) : lead.lostReason,
        ownerEmail: await resolveOwner(req, has("ownerEmail") ? body.ownerEmail : undefined, lead.ownerEmail),
      };
      if (!next.churchName) throw failure(400, "Church name is required.");
      if (next.stage === "LOST" && !next.lostReason) throw failure(400, "Say why this lead was lost.");

      const stageChanged = next.stage !== lead.stage;
      await db.tx(async (t) => {
        await t.none(
          `update sales_leads set
             church_name = $2, contact_name = nullif($3,''), contact_role = nullif($4,''), phone = nullif($5,''),
             email = nullif($6,''), area = nullif($7,''), size_band = $8, source = $9, source_detail = nullif($10,''),
             interest = $11, stage = $12, next_step = nullif($13,''), next_step_at = $14, lost_reason = nullif($15,''),
             owner_email = $16,
             won_at = case when $12 = 'WON' then coalesce(won_at, now()) else null end,
             lost_at = case when $12 = 'LOST' then coalesce(lost_at, now()) else null end,
             updated_at = now()
           where id = $1`,
          [
            lead.id, next.churchName, next.contactName || "", next.contactRole || "", next.phone || "", next.email || "",
            next.area || "", next.sizeBand, next.source, next.sourceDetail || "", next.interest, next.stage,
            next.nextStep || "", next.nextStepAt, next.lostReason || "", next.ownerEmail,
          ]
        );
        if (stageChanged) {
          const label = next.stage === "LOST" ? `Marked lost: ${next.lostReason}` : `Stage: ${lead.stage} → ${next.stage}`;
          await logActivity(t, lead.id, { kind: "STAGE", note: label, actorEmail: actor(req) });
        }
        if ((next.ownerEmail || null) !== (lead.ownerEmail || null)) {
          await logActivity(t, lead.id, {
            kind: "STAGE",
            note: next.ownerEmail ? `Assigned to ${next.ownerEmail}` : "Unassigned",
            actorEmail: actor(req),
          });
        }
      });
      // A rep who hands a lead away can no longer load it; the owner role always can.
      const params = [lead.id];
      const fresh = await db.oneOrNone(`select ${LEAD_COLUMNS} ${LEAD_FROM} where l.id = $1`, params);
      res.json({ lead: present(fresh) });
    })
  );

  router.post(
    "/sales/leads/:leadId/activities",
    requireSales,
    wrap(async (req, res) => {
      await loadActor(req);
      const lead = await loadLead(req, req.params.leadId);
      const body = req.body || {};
      const kind = oneOf(body.kind, ACTIVITY_KINDS, null);
      if (!kind) throw failure(400, "Choose what happened: call, WhatsApp, visit, demo, email or note.");
      const outcome = ["CALL", "WHATSAPP"].includes(kind) ? oneOf(body.outcome, ACTIVITY_OUTCOMES, null) : null;
      const note = text(body.note, 2000);
      if (kind === "NOTE" && !note) throw failure(400, "Write the note first.");
      const has = (key) => Object.prototype.hasOwnProperty.call(body, key);

      await db.tx(async (t) => {
        await logActivity(t, lead.id, { kind, outcome, note, actorEmail: actor(req) });
        // Actually reaching them moves a NEW lead on by itself and clears the no-answer streak; an unanswered call does not.
        const reached = outcome === "REACHED" || ["VISIT", "DEMO"].includes(kind);
        await t.none(
          `update sales_leads set
             last_activity_at = now(),
             no_answer_count = case when $2 then no_answer_count + 1 when $3 then 0 else no_answer_count end,
             stage = case when stage = 'NEW' and $4 then 'CONTACTED' else stage end,
             next_step = case when $5 then nullif($6,'') else next_step end,
             next_step_at = case when $7 then $8 else next_step_at end,
             updated_at = now()
           where id = $1`,
          [
            lead.id,
            outcome === "NO_ANSWER",
            reached,
            reached || kind === "EMAIL",
            has("nextStep"),
            text(body.nextStep, 160),
            has("nextStepAt"),
            has("nextStepAt") ? parseWhen(body.nextStepAt) : null,
          ]
        );
      });
      res.status(201).json({ lead: present(await loadLead(req, lead.id)) });
    })
  );

  router.delete(
    "/sales/leads/:leadId",
    requireOwner,
    wrap(async (req, res) => {
      const result = await db.result(`delete from sales_leads where id = $1`, [uuid(req.params.leadId)]);
      if (!result.rowCount) throw failure(404, "Lead not found.");
      res.json({ ok: true });
    })
  );

  // ---- the sales team (owner only) -------------------------------------------------------------------------
  const REP_COLUMNS = `
    r.id, lower(r.email) as email, r.full_name as "fullName", r.phone, r.active,
    r.earns_commission as "earnsCommission", r.created_at as "createdAt", r.referral_code as "referralCode",
    r.commission_growth_cents as "commissionGrowthCents", r.commission_church_plus_cents as "commissionChurchPlusCents",
    r.commission_annual_cents as "commissionAnnualCents", r.bonus_target as "bonusTarget", r.bonus_cents as "bonusCents",
    (select count(*)::int from sales_leads l where lower(l.owner_email) = lower(r.email) and l.stage not in ('WON','LOST')) as "openLeads",
    (select count(*)::int from sales_leads l where lower(l.owner_email) = lower(r.email) and l.stage = 'WON' and l.won_at >= now() - interval '30 days') as "won30d",
    (select max(a.created_at) from sales_activities a where lower(a.actor_email) = lower(r.email)) as "lastActivityAt",
    exists (select 1 from super_admin_credentials c where lower(c.email) = lower(r.email) and c.super_role = 'SALES') as "canSignIn"
  `;

  router.get(
    "/sales/reps",
    requireSales,
    wrap(async (req, res) => {
      await loadActor(req);
      if (isRep(req)) return res.json({ reps: [] });
      const reps = await db.any(`select ${REP_COLUMNS} from sales_reps r order by r.active desc, r.created_at asc`);
      res.json({ reps });
    })
  );

  const temporaryPassword = () => crypto.randomBytes(9).toString("base64url");

  router.post(
    "/sales/reps",
    requireOwner,
    wrap(async (req, res) => {
      await loadActor(req);
      const repEmail = email(req.body?.email);
      const fullName = text(req.body?.fullName, 120);
      if (!/^[^@\s]+@[^@\s]+\.[^@\s]+$/.test(repEmail)) throw failure(400, "Enter the rep's email address.");
      if (!fullName) throw failure(400, "Enter the rep's name.");

      const taken = await db.oneOrNone(
        `select coalesce(super_role, 'OWNER') as role from super_admin_credentials where lower(email) = $1`,
        [repEmail]
      );
      const ownerEmail = String(process.env.SUPER_ADMIN_EMAIL || "").toLowerCase().trim();
      if (repEmail === ownerEmail || (taken && taken.role !== "SALES")) {
        throw failure(409, "That email already signs in to the owner or support portal. Use a different address.");
      }
      if (await db.oneOrNone(`select 1 from sales_reps where lower(email) = $1`, [repEmail])) {
        throw failure(409, "That person is already on the sales team.");
      }

      const password = temporaryPassword();
      const passwordHash = await bcrypt.hash(password, 10);
      await db.tx(async (t) => {
        await t.none(`insert into sales_reps (email, full_name, phone, referral_code) values ($1, $2, nullif($3,''), $4)`, [
          repEmail,
          fullName,
          text(req.body?.phone, 40),
          newReferralCode(fullName),
        ]);
        await t.none(
          `insert into super_admin_credentials (email, password_hash, super_role, created_at, updated_at)
           values ($1, $2, 'SALES', now(), now())
           on conflict (email) do update set password_hash = excluded.password_hash, super_role = 'SALES', updated_at = now()`,
          [repEmail, passwordHash]
        );
      });
      const rep = await db.one(`select ${REP_COLUMNS} from sales_reps r where lower(r.email) = $1`, [repEmail]);
      // Shown once. Only the hash is kept.
      res.status(201).json({ rep, temporaryPassword: password, signInUrl: "/super/login/?for=sales" });
    })
  );

  router.patch(
    "/sales/reps/:repId",
    requireOwner,
    wrap(async (req, res) => {
      await loadActor(req);
      const rep = await db.oneOrNone(`select id, lower(email) as email, full_name, phone, active from sales_reps where id = $1`, [
        uuid(req.params.repId),
      ]);
      if (!rep) throw failure(404, "Sales team member not found.");
      const body = req.body || {};
      const has = (key) => Object.prototype.hasOwnProperty.call(body, key);
      const fullName = has("fullName") ? text(body.fullName, 120) : rep.full_name;
      if (!fullName) throw failure(400, "Enter a name.");
      const active = has("active") ? body.active === true : rep.active;
      if (!active && rep.email === actor(req)) throw failure(400, "You cannot deactivate yourself.");

      await db.none(`update sales_reps set full_name = $2, phone = nullif($3,''), active = $4, updated_at = now() where id = $1`, [
        rep.id,
        fullName,
        has("phone") ? text(body.phone, 40) : rep.phone || "",
        active,
      ]);
      // commission terms, in rands on the form; they apply to commissions earned from now on
      const terms = [["commissionGrowth", "commission_growth_cents"], ["commissionChurchPlus", "commission_church_plus_cents"], ["commissionAnnual", "commission_annual_cents"], ["bonus", "bonus_cents"]];
      for (const [key, column] of terms) {
        if (!has(key)) continue;
        const rands = Number(body[key]);
        if (!Number.isFinite(rands) || rands < 0 || rands > 100000) throw failure(400, "Commission amounts must be between R0 and R100,000.");
        await db.none(`update sales_reps set ${column} = $2, updated_at = now() where id = $1`, [rep.id, Math.round(rands * 100)]);
      }
      if (has("bonusTarget")) {
        const target = Math.round(Number(body.bonusTarget));
        if (!Number.isFinite(target) || target < 1 || target > 500) throw failure(400, "The bonus target is a number of churches.");
        await db.none(`update sales_reps set bonus_target = $2, updated_at = now() where id = $1`, [rep.id, target]);
      }
      if (has("earnsCommission")) await db.none(`update sales_reps set earns_commission = $2, updated_at = now() where id = $1`, [rep.id, body.earnsCommission === true]);

      let password = null;
      if (body.resetPassword === true) {
        const credential = await db.oneOrNone(
          `select 1 from super_admin_credentials where lower(email) = $1 and super_role = 'SALES'`,
          [rep.email]
        );
        if (!credential) throw failure(400, "This person has no sales sign-in to reset.");
        password = temporaryPassword();
        await db.none(`update super_admin_credentials set password_hash = $2, updated_at = now() where lower(email) = $1`, [
          rep.email,
          await bcrypt.hash(password, 10),
        ]);
      }
      const fresh = await db.one(`select ${REP_COLUMNS} from sales_reps r where r.id = $1`, [rep.id]);
      res.json({ rep: fresh, temporaryPassword: password });
    })
  );

  // ---- bulk assign (owner): hand a batch of leads to one person ---------------------------------------------
  router.post(
    "/sales/leads/assign",
    requireOwner,
    wrap(async (req, res) => {
      await loadActor(req);
      const ids = Array.isArray(req.body?.leadIds) ? req.body.leadIds.slice(0, 500).map(uuid) : [];
      if (!ids.length) throw failure(400, "Choose at least one lead.");
      const ownerEmail = await resolveOwner(req, req.body?.ownerEmail ?? "", null);
      if (!ownerEmail) throw failure(400, "Choose who takes these leads.");
      const moved = await db.tx(async (t) => {
        const rows = await t.any(
          `update sales_leads set owner_email = $2, updated_at = now()
           where id = any($1::uuid[]) and coalesce(lower(owner_email), '') <> $2 returning id`,
          [ids, ownerEmail]
        );
        for (const row of rows) await logActivity(t, row.id, { kind: "STAGE", note: `Assigned to ${ownerEmail}`, actorEmail: actor(req) });
        return rows.length;
      });
      res.json({ ok: true, assigned: moved });
    })
  );

  // ---- commission ------------------------------------------------------------------------------------------
  async function commissionStatement(repEmail, month) {
    const rep = await db.oneOrNone(
      `select lower(email) as email, full_name as "fullName", earns_commission as "earnsCommission", bonus_target as "bonusTarget", bonus_cents as "bonusCents",
              commission_growth_cents as "growthCents", commission_church_plus_cents as "churchPlusCents", commission_annual_cents as "annualCents"
       from sales_reps where lower(email) = $1`,
      [repEmail]
    );
    if (!rep) throw failure(404, "Sales team member not found.");
    const rows = await db.any(
      `select c.id, c.church_id as "churchId", coalesce(ch.name, l.church_name, 'Church') as "churchName", c.plan_code as "planCode", c.kind,
              c.amount_cents as "amountCents", c.earned_at as "earnedAt", c.status, c.paid_at as "paidAt"
       from sales_commissions c
       left join churches ch on ch.id = c.church_id
       left join sales_leads l on l.id = c.lead_id
       where lower(c.rep_email) = $1
         and date_trunc('month', c.earned_at at time zone '${SALES_TIMEZONE}')::date = $2::date
       order by c.earned_at asc`,
      [repEmail, month]
    );
    const paid = await db.oneOrNone(
      `select churches, commission_cents as "commissionCents", bonus_cents as "bonusCents", note, paid_at as "paidAt", paid_by as "paidBy"
       from sales_commission_statements where lower(rep_email) = $1 and month = $2::date`,
      [repEmail, month]
    );
    const commissionCents = rows.reduce((sum, r) => sum + Number(r.amountCents || 0), 0);
    const reached = rows.length >= Number(rep.bonusTarget || 0) && Number(rep.bonusTarget || 0) > 0;
    const bonusCents = paid ? Number(paid.bonusCents || 0) : reached ? Number(rep.bonusCents || 0) : 0;
    const history = await db.any(
      `select to_char(date_trunc('month', c.earned_at at time zone '${SALES_TIMEZONE}'), 'YYYY-MM') as month,
              count(*)::int as churches, sum(c.amount_cents)::int as "commissionCents",
              bool_and(c.status = 'PAID') as paid
       from sales_commissions c where lower(c.rep_email) = $1
       group by 1 order by 1 desc limit 12`,
      [repEmail]
    );
    return {
      rep,
      month: month.slice(0, 7),
      rows,
      churches: rows.length,
      commissionCents,
      bonus: { target: Number(rep.bonusTarget || 0), cents: bonusCents, reached: paid ? bonusCents > 0 : reached, toGo: Math.max(0, Number(rep.bonusTarget || 0) - rows.length) },
      totalCents: commissionCents + bonusCents,
      paid: paid || null,
      history,
    };
  }

  router.get(
    "/sales/commission",
    requireSales,
    wrap(async (req, res) => {
      const me = await loadActor(req);
      await syncLeads().catch((err) => console.error("[super/sales] sync failed", err?.message || err));
      const repEmail = isRep(req) ? me.email : email(req.query.rep) || me.email;
      res.json(await commissionStatement(repEmail, statementMonth(req.query.month)));
    })
  );

  // Paying a month freezes it: the rows are marked paid and the totals are kept as they were paid, bonus included.
  router.post(
    "/sales/commission/pay",
    requireOwner,
    wrap(async (req, res) => {
      await loadActor(req);
      const repEmail = email(req.body?.repEmail);
      const month = statementMonth(req.body?.month);
      if (month >= statementMonth(null)) throw failure(400, "A month is paid after it has ended, so late payments are not missed.");
      const statement = await commissionStatement(repEmail, month);
      if (statement.paid) throw failure(409, "That month is already marked paid.");
      if (!statement.rows.length) throw failure(400, "Nothing was earned in that month.");
      await db.tx(async (t) => {
        await t.none(
          `insert into sales_commission_statements (rep_email, month, churches, commission_cents, bonus_cents, note, paid_by)
           values ($1, $2::date, $3, $4, $5, nullif($6,''), $7)`,
          [repEmail, month, statement.churches, statement.commissionCents, statement.bonus.cents, text(req.body?.note, 300), actor(req)]
        );
        await t.none(`update sales_commissions set status = 'PAID', paid_at = now(), paid_by = $2 where id = any($1::uuid[])`, [statement.rows.map((r) => r.id), actor(req)]);
      });
      res.json(await commissionStatement(repEmail, month));
    })
  );

  return router;
}
