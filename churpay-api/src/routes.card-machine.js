// Card-machine app API (mounted at /api/card-machine) and WAPPoint's signed result notice (/webhooks/paycloud).
// How it fits together is explained at the top of card-machine.js.
import express from "express";
import bcrypt from "bcryptjs";
import { db } from "./db.js";
import { requireAuth, normalizeAccountType, normalizeDeviceMode } from "./auth.js";
import { resolveChurchLifeTimezone } from "./church-life-datetime.js";
import { applyPaymentEvent } from "./payments/apply-payment-event.js";
import { loadChurchLook } from "./church-look.js";
import { HALO_INTENT_ACTION, HALO_ROUTE, createHaloTransaction, getHaloStatus, haloConfig, readHaloAnswer, haloRefMatches } from "./halo.js";
import {
  CARD_MACHINE_CHANNEL,
  CARD_MACHINE_DEVICE_MODE,
  CARD_MACHINE_MAX_GIFT_RAND,
  CARD_MACHINE_PROVIDER,
  CARD_MACHINE_SOURCE,
  cardMachinePaymentConfig,
  initialsFor,
  loadCardGiving,
  checkNoticeMerchant,
  makeBusinessOrderNo,
  maskPhone,
  parsePaycloudNoticeBody,
  readPaycloudNotice,
  summarizeTerminalResult,
  PAYCLOUD_CANCEL_CODES,
  toPaycloudAmt,
  verifyPaycloudSignature,
} from "./card-machine.js";

const router = express.Router();
// any 8-4-4-4-12 id Postgres accepts: some older rows (Demo Church's General Offering, 11111111-1111-…) were made by hand and
// carry no version digit, and a stricter check refused them with "Choose a fund." (Tap on Phone test, 2026-11-10)
export const UUID_REGEX = /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/i;
const PIN_TRIES = new Map(); // device id -> { count, until }
const PIN_TRY_LIMIT = 5;
const PIN_LOCK_MS = 5 * 60 * 1000;

function money(value) {
  const rounded = Math.round(Number(value) * 100) / 100;
  return Number.isFinite(rounded) ? Number(rounded.toFixed(2)) : 0;
}

function todayIso() {
  try {
    return new Intl.DateTimeFormat("en-CA", {
      timeZone: resolveChurchLifeTimezone(),
      year: "numeric",
      month: "2-digit",
      day: "2-digit",
    }).format(new Date());
  } catch (_err) {
    return new Date().toISOString().slice(0, 10);
  }
}

function requireCardMachine(req, res, next) {
  return requireAuth(req, res, () => {
    const accountType = normalizeAccountType(req.user?.accountType);
    const deviceMode = normalizeDeviceMode(req.user?.deviceMode);
    const churchId = String(req.user?.churchId || req.user?.church_id || "").trim();
    if (accountType !== "DEVICE" || deviceMode !== CARD_MACHINE_DEVICE_MODE || !UUID_REGEX.test(churchId)) {
      return res.status(403).json({ error: "This sign-in is not a church giving device.", code: "NOT_A_CARD_MACHINE" });
    }
    return loadCardGiving(db, churchId)
      .then((giving) => {
        if (!giving.enabled) {
          return res.status(403).json({ error: "Card giving is not switched on for this church yet.", code: "CARD_MACHINE_OFF" });
        }
        req.cardMachine = { churchId, deviceId: String(req.user.id), giving };
        return next();
      })
      .catch((err) => {
        console.error("[card-machine] switch check", err?.message || err);
        return res.status(500).json({ error: "Could not check card giving for this church." });
      });
  });
}

router.use(requireCardMachine);

async function loadFund(churchId, fundId) {
  if (!UUID_REGEX.test(String(fundId || ""))) return null;
  return db.oneOrNone(`select id, code, name, active from funds where id=$1 and church_id=$2`, [fundId, churchId]);
}

async function loadService(churchId, serviceId) {
  if (!UUID_REGEX.test(String(serviceId || ""))) return null;
  return db.oneOrNone(
    `select id, service_name as "serviceName", service_date as "serviceDate", starts_at as "startsAt", location
     from church_services where id=$1 and church_id=$2 limit 1`,
    [serviceId, churchId]
  );
}

async function loadUsher(churchId, usherId) {
  if (!UUID_REGEX.test(String(usherId || ""))) return null;
  return db.oneOrNone(
    `select id, full_name as "fullName" from members
     where id=$1 and church_id=$2 and deleted_at is null and coalesce(account_type,'PERSONAL') not in ('DEVICE','OFFICE')
     limit 1`,
    [usherId, churchId]
  );
}

function giftRow(row) {
  const metadata = row?.metadata && typeof row.metadata === "object" ? row.metadata : {};
  const terminal = metadata.terminal && typeof metadata.terminal === "object" ? metadata.terminal : null;
  return {
    id: row.id,
    status: row.status,
    amount: money(row.amount),
    reference: row.m_payment_id,
    fundId: row.fund_id,
    fundName: row.fund_name || null,
    giverName: metadata.withoutName ? null : row.payer_name || null,
    withoutName: Boolean(metadata.withoutName),
    card: terminal?.cardLast4 ? { last4: terminal.cardLast4 } : null,
    createdAt: row.created_at,
  };
}

// Everything the machine needs after sign-in: the church, today's services, the funds and how to call WiseCashier.
router.get("/setup", async (req, res) => {
  try {
    const { churchId, deviceId } = req.cardMachine;
    const [church, device, services, funds] = await Promise.all([
      db.oneOrNone(`select id, name, logo_url as "logoUrl", admin_portal_settings as settings from churches where id=$1`, [churchId]),
      db.oneOrNone(`select full_name as "fullName", username from members where id=$1`, [deviceId]),
      db.manyOrNone(
        `select id, service_name as "serviceName", service_date as "serviceDate", starts_at as "startsAt", location
         from church_services
         where church_id=$1 and published = true and service_date = $2::date
         order by starts_at asc nulls last, service_name asc
         limit 12`,
        [churchId, todayIso()]
      ),
      db.manyOrNone(
        `select id, code, name from funds where church_id=$1 and active = true order by
           case lower(code) when 'tithe' then 0 when 'offering' then 1 else 2 end, name asc
         limit 12`,
        [churchId]
      ),
    ]);
    if (!church) return res.status(404).json({ error: "Church not found." });
    // the same look as the church's app: its picture palette, cover photo and welcome line
    const look = await loadChurchLook(db, churchId).catch(() => null);
    const palette = String(church.settings?.illustrationPalette || "");
    return res.json({
      ok: true,
      church: {
        id: church.id,
        name: church.name,
        initials: initialsFor(church.name),
        logoUrl: church.logoUrl || null,
        illustrationPalette: ["churpay-teal", "soweto-sunset", "highveld", "jozi-market", "black-white"].includes(palette) ? palette : "churpay-teal",
        coverUrl: look?.coverUrl || null,
        coverFocus: look?.coverFocus || null,
        welcomeLine: look?.welcomeLine || null,
      },
      machine: { name: device?.fullName || "Card machine", username: device?.username || null },
      today: todayIso(),
      services,
      funds,
      payment: cardMachinePaymentConfig(),
      // Tap on Phone through Halo: ready once this server has a Halo API key and the church its Halo merchant ID
      halo: { ready: haloConfig().ready && Boolean(req.cardMachine.giving?.haloMerchantId), action: HALO_INTENT_ACTION },
      maxGift: CARD_MACHINE_MAX_GIFT_RAND,
    });
  } catch (err) {
    console.error("[card-machine/setup]", err?.message || err);
    return res.status(500).json({ error: "Could not load this device's church." });
  }
});

// Ushers sign in with the personal counter PIN the office gave them (the same PIN as cash counts).
router.get("/ushers", async (req, res) => {
  try {
    const rows = await db.manyOrNone(
      `select id, full_name as "fullName" from members
       where church_id=$1 and deleted_at is null and counter_pin_hash is not null
         and coalesce(account_type,'PERSONAL') not in ('DEVICE','OFFICE')
       order by full_name asc limit 200`,
      [req.cardMachine.churchId]
    );
    return res.json({ ok: true, ushers: rows.map((row) => ({ ...row, initials: initialsFor(row.fullName) })) });
  } catch (err) {
    console.error("[card-machine/ushers]", err?.message || err);
    return res.status(500).json({ error: "Could not load ushers." });
  }
});

router.post("/usher", async (req, res) => {
  try {
    const { churchId, deviceId } = req.cardMachine;
    const tries = PIN_TRIES.get(deviceId);
    if (tries && tries.until > Date.now() && tries.count >= PIN_TRY_LIMIT) {
      return res.status(429).json({ error: "Too many wrong PINs. Wait 5 minutes and try again.", code: "PIN_LOCKED" });
    }
    const memberId = String(req.body?.memberId || "").trim();
    const pin = String(req.body?.pin || "").trim();
    if (!UUID_REGEX.test(memberId) || !/^\d{4}$/.test(pin)) {
      return res.status(400).json({ error: "Choose your name and type your 4-digit PIN." });
    }
    const row = await db.oneOrNone(
      `select id, full_name as "fullName", counter_pin_hash as "pinHash" from members
       where id=$1 and church_id=$2 and deleted_at is null and coalesce(account_type,'PERSONAL') not in ('DEVICE','OFFICE')`,
      [memberId, churchId]
    );
    const ok = Boolean(row?.pinHash) && (await bcrypt.compare(pin, row.pinHash));
    if (!ok) {
      const current = tries && tries.until > Date.now() ? tries : { count: 0, until: Date.now() + PIN_LOCK_MS };
      current.count += 1;
      PIN_TRIES.set(deviceId, current);
      // 422, not 401: a 401 would sign the whole machine out
      return res.status(422).json({ error: "That PIN is not right.", code: "COUNTER_PIN_INCORRECT" });
    }
    PIN_TRIES.delete(deviceId);
    return res.json({ ok: true, usher: { id: row.id, fullName: row.fullName, initials: initialsFor(row.fullName) } });
  } catch (err) {
    console.error("[card-machine/usher]", err?.message || err);
    return res.status(500).json({ error: "Could not check the PIN." });
  }
});

// "Who is giving?": by phone digits or by name. Phone numbers go back masked (last 4 digits only).
router.get("/people", async (req, res) => {
  try {
    const q = String(req.query?.q || "").trim().slice(0, 60);
    const digits = q.replace(/\D+/g, "");
    if (q.length < 2) return res.json({ ok: true, people: [] });
    const params = [req.cardMachine.churchId];
    let where;
    if (digits.length >= 3 && digits.length === q.replace(/[\s()+-]/g, "").length) {
      const local = digits.startsWith("0") ? digits.slice(1) : digits.startsWith("27") ? digits.slice(2) : digits;
      params.push(`%${local}%`);
      where = `regexp_replace(coalesce(m.phone,''), '\\D', '', 'g') like $2`;
    } else {
      params.push(`%${q.replace(/[%_\\]/g, "\\$&")}%`);
      where = `m.full_name ilike $2 escape '\\'`;
    }
    const rows = await db.manyOrNone(
      `select m.id, m.full_name as "fullName", m.phone, m.role
       from members m
       where m.church_id=$1 and m.deleted_at is null
         and coalesce(m.account_type,'PERSONAL') not in ('DEVICE','OFFICE')
         and ${where}
       order by m.full_name asc
       limit 8`,
      params
    );
    return res.json({
      ok: true,
      people: rows.map((row) => ({
        id: row.id,
        fullName: row.fullName,
        initials: initialsFor(row.fullName),
        phoneMasked: maskPhone(row.phone),
        role: String(row.role || "member").toLowerCase(),
      })),
    });
  } catch (err) {
    console.error("[card-machine/people]", err?.message || err);
    return res.status(500).json({ error: "Could not search people." });
  }
});

// Start a gift: a PENDING payment intent the terminal then charges. Nothing is recorded as given yet.
router.post("/gifts", async (req, res) => {
  try {
    const { churchId, deviceId, giving } = req.cardMachine;
    const payment = cardMachinePaymentConfig();
    const route = String(req.body?.route || "").trim().toLowerCase() === HALO_ROUTE ? HALO_ROUTE : "wisecashier";
    const halo = haloConfig();
    const haloLive = route === HALO_ROUTE && halo.ready && Boolean(giving?.haloMerchantId);
    const amount = money(req.body?.amount);
    if (!(amount > 0) || amount > CARD_MACHINE_MAX_GIFT_RAND) {
      return res.status(400).json({ error: `Type an amount between R1 and R${CARD_MACHINE_MAX_GIFT_RAND.toLocaleString("en-ZA")}.` });
    }
    const fund = await loadFund(churchId, req.body?.fundId);
    if (!fund || fund.active === false) return res.status(400).json({ error: "Choose a fund." });
    const usher = await loadUsher(churchId, req.body?.usherId);
    if (!usher) return res.status(400).json({ error: "An usher must be signed in." });
    const serviceId = String(req.body?.serviceId || "").trim();
    const service = serviceId ? await loadService(churchId, serviceId) : null;
    if (serviceId && !service) return res.status(400).json({ error: "That service was not found." });

    const giver = req.body?.giver && typeof req.body.giver === "object" ? req.body.giver : {};
    let member = null;
    let payerName = "";
    let payerPhone = null;
    let payerEmail = null;
    let payerType = "member";
    let withoutName = false;
    if (giver.memberId) {
      if (!UUID_REGEX.test(String(giver.memberId))) return res.status(400).json({ error: "Choose who is giving." });
      member = await db.oneOrNone(
        `select id, full_name, phone, email from members
         where id=$1 and church_id=$2 and deleted_at is null and coalesce(account_type,'PERSONAL') not in ('DEVICE','OFFICE')`,
        [giver.memberId, churchId]
      );
      if (!member) return res.status(404).json({ error: "That person is not in this church." });
      payerName = member.full_name || "";
      payerPhone = member.phone || null;
      payerEmail = member.email || null;
    } else if (giver.visitorName) {
      payerName = String(giver.visitorName).trim().slice(0, 120);
      payerPhone = String(giver.visitorPhone || "").replace(/[^\d+]/g, "").slice(0, 20) || null;
      // the visitor's email for the receipt (optional, founder 2026-11-10: "whatsapp or email just like ... on app")
      const email = String(giver.visitorEmail || "").trim().toLowerCase().slice(0, 160);
      if (email && !/^[^\s@]+@[^\s@]+\.[^\s@]+$/.test(email)) return res.status(400).json({ error: "That email address doesn't look right." });
      payerEmail = email || null;
      payerType = "visitor";
    } else {
      // "Give without a name": counts for the church, no receipt, no 18A
      withoutName = true;
      payerName = "Card machine gift";
      payerType = "visitor";
    }

    const businessOrderNo = makeBusinessOrderNo();
    const serviceDate = service?.serviceDate ? String(service.serviceDate instanceof Date ? service.serviceDate.toISOString().slice(0, 10) : service.serviceDate).slice(0, 10) : todayIso();
    const itemName = `${service?.serviceName || "Card machine"} - ${fund.name} (Card machine)`.slice(0, 100);
    const metadata = {
      source: CARD_MACHINE_SOURCE,
      deviceId,
      usherId: usher.id,
      usherName: usher.fullName,
      serviceId: service?.id || null,
      memberId: member?.id || null,
      withoutName,
      route,
    };
    // The card fee is WAPPoint's and comes off at settlement to the church; Churpay adds no fee on card-machine gifts.
    const intent = await db.one(
      `insert into payment_intents (
         church_id, fund_id, amount, currency, status, provider, channel, source,
         member_name, member_phone, payer_name, payer_phone, payer_email, payer_type, on_behalf_of_member_id,
         item_name, m_payment_id, provider_intent_ref,
         platform_fee_amount, platform_fee_pct, platform_fee_fixed, amount_gross, superadmin_cut_amount, superadmin_cut_pct,
         service_date, metadata, created_at, updated_at
       ) values (
         $1,$2,$3,'ZAR','PENDING',$4,$5,$6,
         $7,$8,$7,$8,$9,$10,$11,
         $12,$13,$13,
         0,0,0,$3,0,0,
         $14::date,$15::jsonb,now(),now()
       ) returning id, m_payment_id, amount, status, created_at`,
      [
        churchId,
        fund.id,
        amount,
        CARD_MACHINE_PROVIDER,
        CARD_MACHINE_CHANNEL,
        CARD_MACHINE_SOURCE,
        withoutName ? null : payerName,
        withoutName ? null : payerPhone,
        payerEmail,
        payerType,
        member?.id || null,
        itemName,
        businessOrderNo,
        serviceDate,
        JSON.stringify(metadata),
      ]
    );
    const gift = { id: intent.id, reference: intent.m_payment_id, amount: money(intent.amount), status: intent.status };
    if (route === HALO_ROUTE) {
      if (!haloLive) {
        // no Halo key or merchant ID yet: the app runs its practice payment and nothing is recorded
        return res.status(201).json({ ok: true, gift, terminal: { route: HALO_ROUTE, ready: false } });
      }
      try {
        const tx = await createHaloTransaction({ config: halo, merchantId: giving.haloMerchantId, reference: businessOrderNo, amountRand: amount });
        await db.none(
          `update payment_intents set metadata = coalesce(metadata,'{}'::jsonb) || jsonb_build_object('halo', jsonb_build_object('id', $2::text)),
             updated_at = now() where id = $1`,
          [intent.id, tx.id]
        );
        return res.status(201).json({
          ok: true,
          gift,
          // exactly what the app passes to Halo.Go / Halo.Link
          terminal: { route: HALO_ROUTE, ready: true, action: HALO_INTENT_ACTION, extras: { is_tap: true, transaction_id: tx.id, jwt: tx.token } },
        });
      } catch (err) {
        console.error("[card-machine/gifts] halo start", err?.message || err);
        await db.none(`update payment_intents set status='FAILED', updated_at=now() where id=$1 and status='PENDING'`, [intent.id]);
        return res.status(502).json({ error: "Tap on Phone could not start. Check the signal and try again." });
      }
    }
    return res.status(201).json({
      ok: true,
      gift,
      // exactly what the app passes to WiseCashier
      terminal: {
        action: payment.intentAction,
        version: payment.version,
        appId: payment.appId,
        transType: "SALE",
        transData: {
          businessOrderNo,
          paymentScenario: payment.paymentScenario,
          amt: toPaycloudAmt(amount),
          note: `${fund.name}`.slice(0, 128),
          notifyUrl: payment.notifyUrl,
          POSMode: "1",
        },
      },
    });
  } catch (err) {
    console.error("[card-machine/gifts] create", err?.message || err);
    return res.status(500).json({ error: "Could not start the gift." });
  }
});

async function loadOwnGift(req, res) {
  const id = String(req.params?.id || "").trim();
  if (!UUID_REGEX.test(id)) {
    res.status(400).json({ error: "Invalid gift." });
    return null;
  }
  const row = await db.oneOrNone(
    `select pi.*, f.name as fund_name from payment_intents pi left join funds f on f.id = pi.fund_id
     where pi.id=$1 and pi.church_id=$2 and pi.channel=$3`,
    [id, req.cardMachine.churchId, CARD_MACHINE_CHANNEL]
  );
  if (!row) {
    res.status(404).json({ error: "Gift not found." });
    return null;
  }
  return row;
}

// Halo: our server asks Halo for the transaction's real outcome. Approved (with our reference and amount) records the
// gift; Declined / UnableToGoOnline / Voided close it; anything else leaves it waiting. Returns the gift row after.
async function settleHaloGift(row, answer = null) {
  const haloId = row?.metadata?.halo?.id;
  if (!haloId || !["PENDING", "FAILED"].includes(row.status)) return row;
  let s = null;
  try {
    s = await getHaloStatus({ config: haloConfig(), id: haloId });
  } catch (err) {
    console.warn("[card-machine/halo] status check", haloId, err?.message || err);
  }
  const expected = money(row.amount_gross ?? row.amount);
  if (s?.status === "PAID") {
    if (!haloRefMatches(row.m_payment_id, s.paymentReference) || (s.amountRand !== null && money(s.amountRand) !== expected)) {
      console.error("[card-machine/halo] approved but reference or amount differs", haloId, s.paymentReference, s.amountRand, row.m_payment_id, expected);
      return row;
    }
    await applyPaymentEvent({
      provider: CARD_MACHINE_PROVIDER,
      intentId: row.id,
      providerIntentRef: row.m_payment_id,
      providerRef: s.transactionId || haloId,
      providerEventId: `halo:${haloId}:PAID`,
      status: "PAID",
      amount: expected,
      churchId: row.church_id,
      source: CARD_MACHINE_SOURCE,
      payload: { amount_gross: expected, halo: s },
      metadata: { halo: { id: haloId, disposition: s.disposition, responseCode: s.responseCode } },
    });
  } else if (row.status === "PENDING") {
    let next = null;
    if (s?.status === "FAILED") next = "FAILED";
    else if (answer && !answer.approved && !answer.unclear) next = answer.cancelled ? "CANCELLED" : "FAILED";
    if (next) {
      await db.none(
        `update payment_intents set status=$2, updated_at=now(),
           metadata = coalesce(metadata,'{}'::jsonb) || jsonb_build_object('haloDisposition', $3::text)
         where id=$1 and status='PENDING'`,
        [row.id, next, s?.disposition || answer?.type || ""]
      );
    }
  }
  return db.one(`select pi.*, f.name as fund_name from payment_intents pi left join funds f on f.id = pi.fund_id where pi.id=$1`, [row.id]);
}

// The app reports what WiseCashier said. Approved stays PENDING until WAPPoint's signed notice; a decline or cancel
// closes the gift so it never counts.
router.post("/gifts/:id/terminal-result", async (req, res) => {
  try {
    const row = await loadOwnGift(req, res);
    if (!row) return;
    if (row.metadata?.route === HALO_ROUTE && row.metadata?.halo?.id) {
      const answer = readHaloAnswer(req.body || {});
      await db.none(
        `update payment_intents set metadata = coalesce(metadata,'{}'::jsonb) || jsonb_build_object('terminal', $2::jsonb), updated_at=now() where id=$1`,
        [row.id, JSON.stringify({ route: HALO_ROUTE, ...answer })]
      );
      const after = await settleHaloGift({ ...row, metadata: { ...row.metadata } }, answer);
      return res.json({ ok: true, gift: giftRow({ ...after, fund_name: row.fund_name }), approvedOnMachine: answer.approved, unclear: answer.unclear });
    }
    const terminal = summarizeTerminalResult(req.body || {});
    // An unclear answer (network or bank timeout, or no answer) leaves the gift waiting: only WAPPoint's signed notice
    // decides it, so a charged card is never shown as failed and charged twice.
    const nextStatus =
      row.status === "PENDING" && !terminal.approved && !terminal.unclear ? (PAYCLOUD_CANCEL_CODES.has(terminal.result) ? "CANCELLED" : "FAILED") : null;
    const updated = await db.one(
      `update payment_intents
       set metadata = coalesce(metadata,'{}'::jsonb) || jsonb_build_object('terminal', $2::jsonb),
           status = coalesce($3, status),
           updated_at = now()
       where id=$1
       returning *`,
      [row.id, JSON.stringify(terminal), nextStatus]
    );
    return res.json({ ok: true, gift: giftRow({ ...updated, fund_name: row.fund_name }), approvedOnMachine: terminal.approved, unclear: terminal.unclear });
  } catch (err) {
    console.error("[card-machine/gifts] terminal-result", err?.message || err);
    return res.status(500).json({ error: "Could not save the payment answer." });
  }
});

router.get("/gifts/:id", async (req, res) => {
  try {
    let row = await loadOwnGift(req, res);
    if (!row) return;
    // a Halo gift still waiting: ask Halo (the app asks every few seconds while it waits)
    if (row.status === "PENDING" && row.metadata?.route === HALO_ROUTE && row.metadata?.halo?.id) row = await settleHaloGift(row);
    return res.json({ ok: true, gift: giftRow(row) });
  } catch (err) {
    console.error("[card-machine/gifts] read", err?.message || err);
    return res.status(500).json({ error: "Could not load the gift." });
  }
});

// "Close the service": this machine's card gifts for the service (or today when there is no service), by fund.
router.get("/summary", async (req, res) => {
  try {
    const { churchId, deviceId } = req.cardMachine;
    const serviceId = String(req.query?.serviceId || "").trim();
    const byService = UUID_REGEX.test(serviceId);
    const rows = await db.manyOrNone(
      `select f.name as "fundName", pi.status, count(*)::int as count, coalesce(sum(pi.amount),0)::numeric as total,
              count(*) filter (where coalesce(pi.metadata->>'withoutName','false') = 'true')::int as "withoutName"
       from payment_intents pi left join funds f on f.id = pi.fund_id
       where pi.church_id=$1 and pi.channel=$2 and pi.metadata->>'deviceId' = $3
         and pi.status in ('PAID','PENDING')
         and ${byService ? "pi.metadata->>'serviceId' = $4" : "pi.service_date = $4::date"}
       group by f.name, pi.status`,
      [churchId, CARD_MACHINE_CHANNEL, deviceId, byService ? serviceId : todayIso()]
    );
    const funds = new Map();
    let total = 0;
    let count = 0;
    let withoutName = 0;
    let waiting = 0;
    for (const row of rows) {
      const amount = money(row.total);
      if (row.status === "PAID") {
        total += amount;
        count += row.count;
        withoutName += row.withoutName;
        funds.set(row.fundName || "Other", money((funds.get(row.fundName || "Other") || 0) + amount));
      } else {
        waiting += row.count;
      }
    }
    return res.json({
      ok: true,
      total: money(total),
      count,
      withoutName,
      waitingForBank: waiting,
      funds: Array.from(funds, ([name, amount]) => ({ name, amount })).sort((a, b) => b.amount - a.amount),
    });
  } catch (err) {
    console.error("[card-machine/summary]", err?.message || err);
    return res.status(500).json({ error: "Could not add up the gifts." });
  }
});

// ---- WAPPoint's signed result notice --------------------------------------------------------------------------
// PayCloud wants HTTP 200 with the plain text "success", or it retries 15 times over 12 hours.
export const paycloudRawParser = express.raw({ type: () => true, limit: "256kb" });

export async function handlePaycloudNotice(req, res) {
  const reply = (status, text) => res.status(status).type("text/plain").send(text);
  try {
    const publicKey = process.env.PAYCLOUD_GATEWAY_PUBLIC_KEY;
    if (!publicKey) {
      console.error("[webhooks/paycloud] PAYCLOUD_GATEWAY_PUBLIC_KEY is not set; notice refused");
      return reply(503, "not configured");
    }
    const params = parsePaycloudNoticeBody(req.body, req.headers["content-type"]);
    if (!verifyPaycloudSignature(params, publicKey)) {
      console.warn("[webhooks/paycloud] bad signature");
      return reply(400, "bad signature");
    }
    const notice = readPaycloudNotice(params);
    if (!notice.businessOrderNo) {
      console.warn("[webhooks/paycloud] notice without an order number", Object.keys(params));
      return reply(400, "missing order");
    }
    const intent = await db.oneOrNone(
      `select id, church_id, amount, amount_gross, status from payment_intents
       where m_payment_id=$1 and provider=$2 and channel=$3 limit 1`,
      [notice.businessOrderNo, CARD_MACHINE_PROVIDER, CARD_MACHINE_CHANNEL]
    );
    if (!intent) {
      console.warn("[webhooks/paycloud] unknown order", notice.businessOrderNo);
      return reply(404, "unknown order");
    }
    const giving = await loadCardGiving(db, intent.church_id);
    const merchant = checkNoticeMerchant({
      expected: giving.merchantNo,
      received: notice.merchantNo,
      production: String(process.env.NODE_ENV || "").toLowerCase() === "production",
    });
    if (!merchant.ok) {
      console.error("[webhooks/paycloud] notice refused:", merchant.reason, notice.businessOrderNo, notice.merchantNo, intent.church_id);
      return reply(400, "wrong merchant");
    }
    if (notice.status === "NOT_A_PAYMENT") {
      // A refund or cancellation of a card gift, made on WAPPoint's side. Kept on the gift for the office to see;
      // it never changes a paid gift by itself (refunds are done through Churpay's refund flow).
      console.warn("[webhooks/paycloud] refund or cancellation notice", notice.transType, notice.statusRaw, notice.businessOrderNo);
      await db.none(
        `update payment_intents set updated_at=now(),
           metadata = coalesce(metadata,'{}'::jsonb) || jsonb_build_object('paycloudReversal',
             jsonb_build_object('transType', $2::text, 'status', $3::text, 'transNo', $4::text, 'at', now()))
         where id=$1`,
        [intent.id, notice.transType, notice.statusRaw, notice.transactionId || ""]
      );
      return reply(200, "success");
    }
    if (notice.status === "PAID") {
      const expected = money(intent.amount_gross ?? intent.amount);
      if (notice.amountRand !== null && money(notice.amountRand) !== expected) {
        console.error("[webhooks/paycloud] amount mismatch", notice.businessOrderNo, notice.amountRand, expected);
        return reply(400, "amount mismatch");
      }
      if (notice.amountRand === null) console.warn("[webhooks/paycloud] notice has no amount field we know", Object.keys(params));
      await applyPaymentEvent({
        provider: CARD_MACHINE_PROVIDER,
        intentId: intent.id,
        providerIntentRef: notice.businessOrderNo,
        providerRef: notice.transactionId || notice.businessOrderNo,
        providerEventId: `paycloud:${notice.transactionId || notice.businessOrderNo}:PAID`,
        status: "PAID",
        amount: expected,
        churchId: intent.church_id,
        source: CARD_MACHINE_SOURCE,
        payload: { amount_gross: expected, paycloud: params },
        metadata: { notice: { statusRaw: notice.statusRaw, cardLast4: notice.cardLast4 } },
      });
      return reply(200, "success");
    }
    if (notice.status === "FAILED") {
      await db.none(
        `update payment_intents set status='FAILED', updated_at=now(),
           metadata = coalesce(metadata,'{}'::jsonb) || jsonb_build_object('paycloudStatus', $2::text)
         where id=$1 and status='PENDING'`,
        [intent.id, notice.statusRaw]
      );
      return reply(200, "success");
    }
    console.warn("[webhooks/paycloud] status not understood", notice.statusRaw, notice.businessOrderNo);
    return reply(200, "success");
  } catch (err) {
    console.error("[webhooks/paycloud] error", err?.message || err);
    // not "success": PayCloud will retry
    return reply(500, "error");
  }
}

// Tap on Phone without the app coming back: Android may close our app while Halo takes the card, so the server asks Halo
// itself about every waiting Tap on Phone gift of the last day, every minute (live test 2026-11-10: approved at Halo, never
// reported by the app). Recording still happens only on Halo's own Approved with our reference and amount.
export async function sweepHaloGifts({ limit = 25 } = {}) {
  if (!haloConfig().ready) return { checked: 0 };
  const rows = await db.manyOrNone(
    `select pi.*, f.name as fund_name from payment_intents pi left join funds f on f.id = pi.fund_id
      where pi.channel = $1 and pi.status = 'PENDING' and pi.metadata->>'route' = $2 and pi.metadata->'halo'->>'id' is not null
        and pi.created_at > now() - interval '1 day' and pi.created_at < now() - interval '20 seconds'
      order by pi.created_at asc limit $3`,
    [CARD_MACHINE_CHANNEL, HALO_ROUTE, limit]
  );
  let paid = 0;
  for (const row of rows) {
    try {
      const after = await settleHaloGift(row);
      if (after?.status === "PAID") paid += 1;
    } catch (err) {
      console.warn("[card-machine/halo] sweep", row.id, err?.message || err);
    }
  }
  return { checked: rows.length, paid };
}

export default router;
