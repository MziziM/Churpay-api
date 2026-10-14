// Ticket types, early-bird prices and discount codes for church events (founder 2026-10-14: churches were selling
// conference and camp tickets on Quicket). One place decides what a ticket costs, so the app, the public page and the
// portal can never disagree.
//
// Sold counts and code uses come from church_event_ticket_purchases joined to their payment: paid and not refunded,
// or still being paid (started in the last 30 minutes, so two buyers cannot take the last ticket at once).

const HELD_MINUTES = 30;
const ACTIVE_PURCHASE_SQL = `(
  (upper(pi.status) = 'PAID' and coalesce(pi.metadata->'eventTicketRefund', 'null'::jsonb) = 'null'::jsonb)
  or (upper(pi.status) = 'PENDING' and pi.created_at > now() - interval '${HELD_MINUTES} minutes')
)`;

const money = (n) => Math.round(Number(n || 0) * 100) / 100;
const clean = (v, n) => String(v == null ? "" : v).replace(/\s+/g, " ").trim().slice(0, n);

export function ticketError(message, statusCode = 400, code = "TICKET_INVALID") {
  return Object.assign(new Error(message), { statusCode, code });
}

/** What a ticket type costs right now: the early-bird price until its date, then the full price. */
export function currentTicketPrice(type, now = new Date()) {
  const early = type?.earlyPrice != null && Number(type.earlyPrice) > 0 && type?.earlyUntil && new Date(type.earlyUntil) > now;
  return { price: money(early ? type.earlyPrice : type.price), early: !!early };
}

export async function listTicketTypes(t, eventId, { activeOnly = false } = {}) {
  const rows = await t.any(
    `select tt.id, tt.event_id as "eventId", tt.name, tt.price, tt.early_price as "earlyPrice", tt.early_until as "earlyUntil",
            tt.capacity, tt.sort, tt.active,
            coalesce((select sum(p.quantity) from church_event_ticket_purchases p join payment_intents pi on pi.id = p.payment_intent_id
                      where p.ticket_type_id = tt.id and ${ACTIVE_PURCHASE_SQL}), 0)::int
            + coalesce((select count(*) from church_event_external_registrations x
                        where x.event_id = tt.event_id and x.source = 'COMP' and upper(x.status) <> 'CANCELLED'
                          and x.metadata->>'ticketTypeId' = tt.id::text), 0)::int as sold
     from church_event_ticket_types tt
     where tt.event_id = $1 ${activeOnly ? "and tt.active" : ""}
     order by tt.sort, tt.created_at`,
    [eventId]
  );
  const now = new Date();
  return rows.map((r) => {
    const { price, early } = currentTicketPrice(r, now);
    const capacity = r.capacity == null ? null : Number(r.capacity);
    return {
      id: r.id,
      eventId: r.eventId,
      name: r.name,
      price: money(r.price),
      earlyPrice: r.earlyPrice == null ? null : money(r.earlyPrice),
      earlyUntil: r.earlyUntil || null,
      capacity,
      sort: Number(r.sort || 0),
      active: r.active !== false,
      sold: Number(r.sold || 0),
      remaining: capacity == null ? null : Math.max(0, capacity - Number(r.sold || 0)),
      currentPrice: price,
      earlyBird: early,
    };
  });
}

/** Ticket types for many events at once (event lists in the app and on the public page). */
export async function listTicketTypesForEvents(t, eventIds) {
  const ids = [...new Set((eventIds || []).filter(Boolean))];
  const out = new Map();
  if (!ids.length) return out;
  const hasAny = await t.any("select distinct event_id from church_event_ticket_types where event_id = any($1::uuid[]) and active", [ids]);
  for (const { event_id: id } of hasAny) out.set(id, await listTicketTypes(t, id, { activeOnly: true }));
  return out;
}

async function promoUses(t, promoId) {
  const row = await t.one(
    `select count(*)::int as n from church_event_ticket_purchases p join payment_intents pi on pi.id = p.payment_intent_id
     where p.promo_code_id = $1 and ${ACTIVE_PURCHASE_SQL}`,
    [promoId]
  );
  return row.n;
}

export async function listPromoCodes(t, eventId) {
  const rows = await t.any(
    `select c.id, c.code, c.kind, c.value, c.max_uses as "maxUses", c.valid_until as "validUntil", c.ticket_type_id as "ticketTypeId",
            c.active, c.created_at as "createdAt", tt.name as "ticketTypeName"
     from church_event_promo_codes c left join church_event_ticket_types tt on tt.id = c.ticket_type_id
     where c.event_id = $1 order by c.created_at`,
    [eventId]
  );
  return Promise.all(rows.map(async (r) => ({ ...r, value: money(r.value), uses: await promoUses(t, r.id) })));
}

/**
 * The price of `quantity` tickets: the chosen type (or the event's single price when it has no types), the early-bird
 * price while it lasts, and a discount code. Throws a 4xx error with a plain message when something is not allowed.
 */
export async function resolveTicketChoice(t, { event, ticketTypeId = "", promoCode = "", quantity = 1, now = new Date() }) {
  const eventId = event?.id;
  const types = await listTicketTypes(t, eventId, { activeOnly: true });
  let type = null;
  let basePrice;
  let early = false;
  if (types.length) {
    const wanted = clean(ticketTypeId, 64);
    // an app from before ticket types sends no type: it buys the first one, at its price
    type = wanted ? types.find((x) => x.id === wanted) : types[0];
    if (!type) throw ticketError("Choose a ticket type.", 400, "TICKET_TYPE_REQUIRED");
    if (type.remaining != null && type.remaining < quantity) {
      throw ticketError(type.remaining > 0 ? `Only ${type.remaining} ${type.name} ticket${type.remaining === 1 ? "" : "s"} left.` : `${type.name} tickets are sold out.`, 409, "TICKET_TYPE_SOLD_OUT");
    }
    basePrice = type.currentPrice;
    early = type.earlyBird;
  } else {
    basePrice = money(event?.price);
  }
  if (!(basePrice > 0)) throw ticketError("This event does not need a ticket payment.", 400, "TICKET_NOT_PAID");

  let promo = null;
  let discount = 0;
  const code = clean(promoCode, 40).toUpperCase();
  if (code) {
    const row = await t.oneOrNone(
      `select id, code, kind, value, max_uses as "maxUses", valid_until as "validUntil", ticket_type_id as "ticketTypeId", active
       from church_event_promo_codes where event_id = $1 and upper(code) = $2 limit 1`,
      [eventId, code]
    );
    if (!row || row.active === false) throw ticketError("That discount code is not valid for this event.", 400, "PROMO_INVALID");
    if (row.validUntil && new Date(row.validUntil) <= now) throw ticketError("That discount code has expired.", 400, "PROMO_EXPIRED");
    if (row.ticketTypeId && row.ticketTypeId !== type?.id) throw ticketError("That discount code is for a different ticket type.", 400, "PROMO_WRONG_TYPE");
    if (row.maxUses != null && (await promoUses(t, row.id)) >= Number(row.maxUses)) throw ticketError("That discount code has been used up.", 409, "PROMO_USED_UP");
    discount = row.kind === "PERCENT" ? money((basePrice * Number(row.value)) / 100) : money(row.value);
    if (discount >= basePrice) {
      throw ticketError("That code would make the ticket free. Ask the church for a complimentary ticket instead.", 400, "PROMO_TOO_BIG");
    }
    promo = { id: row.id, code: row.code.toUpperCase() };
  }
  const unitPrice = money(basePrice - discount);
  return { type, basePrice, unitPrice, early, promo, discount, quantity };
}

/** Keeps what was bought with its payment. */
export async function recordTicketPurchase(t, { paymentIntentId, churchId, eventId, choice }) {
  await t.none(
    `insert into church_event_ticket_purchases (payment_intent_id, church_id, event_id, ticket_type_id, ticket_type_name, quantity,
                                                base_price, unit_price, early_bird, promo_code_id, promo_code, discount)
     values ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12)
     on conflict (payment_intent_id) do nothing`,
    [
      paymentIntentId, churchId, eventId, choice.type?.id || null, choice.type?.name || null, choice.quantity || 1,
      choice.basePrice, choice.unitPrice, choice.early === true, choice.promo?.id || null, choice.promo?.code || null, choice.discount || 0,
    ]
  );
}

/** Saves an event's ticket types: new ones added, changed ones updated, removed ones switched off (never deleted once
 *  sold). Returns the lowest active price, which becomes the event's own price. */
export async function saveTicketTypes(t, { churchId, eventId, types }) {
  const list = Array.isArray(types) ? types.slice(0, 20) : [];
  const keepIds = [];
  let sort = 0;
  for (const raw of list) {
    const name = clean(raw?.name, 80);
    const price = money(raw?.price);
    if (!name) throw ticketError("Give every ticket type a name.");
    if (!(price > 0)) throw ticketError(`Give "${name}" a price above R0. Use a complimentary ticket for guests who do not pay.`);
    const earlyPrice = raw?.earlyPrice === "" || raw?.earlyPrice == null ? null : money(raw.earlyPrice);
    const earlyUntil = raw?.earlyUntil ? new Date(raw.earlyUntil) : null;
    if (earlyPrice != null && !(earlyPrice > 0 && earlyPrice < price)) throw ticketError(`The early-bird price for "${name}" must be less than its full price.`);
    if (earlyPrice != null && !(earlyUntil && Number.isFinite(earlyUntil.getTime()))) throw ticketError(`Choose until when the early-bird price for "${name}" applies.`);
    const capacity = raw?.capacity === "" || raw?.capacity == null ? null : Math.trunc(Number(raw.capacity));
    if (capacity != null && !(capacity > 0)) throw ticketError(`The number of "${name}" tickets must be 1 or more, or empty for no limit.`);
    const id = /^[0-9a-f-]{36}$/i.test(String(raw?.id || "")) ? raw.id : null;
    const row = id
      ? await t.oneOrNone(
          `update church_event_ticket_types set name=$3, price=$4, early_price=$5, early_until=$6, capacity=$7, sort=$8, active=true, updated_at=now()
           where id=$1 and event_id=$2 returning id`,
          [id, eventId, name, price, earlyPrice, earlyPrice == null ? null : earlyUntil, capacity, sort]
        )
      : null;
    const saved = row || (await t.one(
      `insert into church_event_ticket_types (church_id, event_id, name, price, early_price, early_until, capacity, sort)
       values ($1,$2,$3,$4,$5,$6,$7,$8) returning id`,
      [churchId, eventId, name, price, earlyPrice, earlyPrice == null ? null : earlyUntil, capacity, sort]
    ));
    keepIds.push(saved.id);
    sort += 1;
  }
  await t.none(
    `update church_event_ticket_types set active=false, updated_at=now() where event_id=$1 and not (id = any($2::uuid[]))`,
    [eventId, keepIds]
  );
  const min = await t.oneOrNone("select min(price) as p from church_event_ticket_types where event_id=$1 and active", [eventId]);
  return min?.p == null ? null : money(min.p);
}

export async function savePromoCode(t, { churchId, eventId, body }) {
  const code = clean(body?.code, 40).toUpperCase().replace(/[^A-Z0-9_-]/g, "");
  const kind = String(body?.kind || "").toUpperCase() === "AMOUNT" ? "AMOUNT" : "PERCENT";
  const value = money(body?.value);
  if (code.length < 3) throw ticketError("Use at least 3 letters or numbers for the code.");
  if (!(value > 0)) throw ticketError("Give the discount a value above 0.");
  if (kind === "PERCENT" && value >= 100) throw ticketError("A percentage discount must be less than 100%. Use a complimentary ticket to give a ticket away.");
  const maxUses = body?.maxUses === "" || body?.maxUses == null ? null : Math.trunc(Number(body.maxUses));
  if (maxUses != null && !(maxUses > 0)) throw ticketError("The number of uses must be 1 or more, or empty for no limit.");
  const validUntil = body?.validUntil ? new Date(body.validUntil) : null;
  if (validUntil && !Number.isFinite(validUntil.getTime())) throw ticketError("That end date is not a date.");
  const ticketTypeId = /^[0-9a-f-]{36}$/i.test(String(body?.ticketTypeId || "")) ? body.ticketTypeId : null;
  if (ticketTypeId && !(await t.oneOrNone("select 1 from church_event_ticket_types where id=$1 and event_id=$2", [ticketTypeId, eventId]))) {
    throw ticketError("That ticket type is not on this event.");
  }
  try {
    return await t.one(
      `insert into church_event_promo_codes (church_id, event_id, code, kind, value, max_uses, valid_until, ticket_type_id)
       values ($1,$2,$3,$4,$5,$6,$7,$8) returning id`,
      [churchId, eventId, code, kind, value, maxUses, validUntil, ticketTypeId]
    );
  } catch (err) {
    if (err?.code === "23505") throw ticketError(`The code ${code} already exists on this event.`, 409, "PROMO_EXISTS");
    throw err;
  }
}
