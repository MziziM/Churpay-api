#!/usr/bin/env node
// Fills the sales demo church (churches.is_demo) so it looks like a busy South African church when a rep shows it:
// members and households, a year of giving, Sundays with check-ins, visitors, new converts and kids, connect groups,
// ministries with next month's rotas, events with sign-ups, a building project, prayer requests, expenses, calendar.
// It also puts the church on the Church+ tier so no feature shows as locked (Church Life is opened in code for is_demo).
//
//   node scripts/seed-demo-church.mjs            seed (refuses if the seed is already there)
//   node scripts/seed-demo-church.mjs --reset    remove the previous seed first, then seed again (dates move to today)
//   node scripts/seed-demo-church.mjs --remove   only remove the seed
//
// Safety: only ever touches a church marked is_demo. Seeded people have NO phone numbers or email addresses, so no
// reminder, receipt, SMS or WhatsApp can reach a real person. Gifts are records only — the demo church is not on
// Paystack. Every seeded row is tagged (member ids DM-…, references DEMO…, notes "demo-seed", codes DEMO-…) so a
// reset removes exactly the seed and nothing a rep or admin added by hand.
import "dotenv/config";
import crypto from "node:crypto";
import { db } from "../src/db.js";

const TAG = "demo-seed";
const args = process.argv.slice(2);
const RESET = args.includes("--reset");
const REMOVE = args.includes("--remove");

// ---------------------------------------------------------------- deterministic randomness (same church every run)
let seed = 20260923;
const rand = () => {
  seed = (seed * 1103515245 + 12345) % 2147483648;
  return seed / 2147483648;
};
const pick = (list) => list[Math.floor(rand() * list.length)];
const chance = (p) => rand() < p;
const between = (lo, hi) => lo + Math.floor(rand() * (hi - lo + 1));

const FIRST_F = ["Lerato", "Nomsa", "Zanele", "Ayanda", "Naledi", "Palesa", "Thandiwe", "Refilwe", "Nokuthula", "Busisiwe", "Khanyisile", "Mpho", "Dineo", "Lindiwe", "Precious", "Grace", "Faith", "Sibongile", "Nthabiseng", "Keabetswe", "Tumi", "Boitumelo", "Nandi", "Amahle", "Rethabile", "Charlotte", "Anne", "Priya", "Fatima", "Michelle"];
const FIRST_M = ["Thabo", "Sipho", "Bongani", "Kagiso", "Themba", "Mandla", "Tshepo", "Lwazi", "Sibusiso", "Musa", "Katlego", "Karabo", "Neo", "Lebo", "Vusi", "Jabu", "Tebogo", "Andile", "Siyabonga", "Kabelo", "Blessing", "Johannes", "Pieter", "David", "Samuel", "Daniel", "Joseph", "Michael", "Ravi", "Yusuf"];
const LAST = ["Dlamini", "Nkosi", "Khumalo", "Mokoena", "Zulu", "Ndlovu", "Mahlangu", "Sithole", "Molefe", "Mthembu", "Mabena", "Radebe", "Maseko", "Ngcobo", "Shabalala", "Buthelezi", "Mofokeng", "Tshabalala", "Nkuna", "Baloyi", "Maluleke", "Motaung", "Pillay", "Naidoo", "van der Merwe", "Botha", "Petersen", "Adams", "Mokwena", "Sebola"];
const SUBURBS = [["Soweto", "Orlando West"], ["Soweto", "Pimville"], ["Randburg", "Ferndale"], ["Roodepoort", "Florida"], ["Johannesburg", "Melville"], ["Johannesburg", "Rosettenville"], ["Midrand", "Halfway House"], ["Sandton", "Rivonia"], ["Alexandra", "Alexandra"], ["Germiston", "Primrose"]];
const STREETS = ["Vilakazi St", "Main Rd", "Church St", "Jan Smuts Ave", "Beyers Naude Dr", "Oak Ave", "Rivonia Rd", "Klip River Dr", "Pretoria St", "Commissioner St"];
const KIDS_F = ["Amara", "Zoe", "Lesedi", "Wandile", "Karabo", "Olwethu", "Hope", "Mbali", "Oratile", "Leah"];
const KIDS_M = ["Liam", "Lethabo", "Junior", "Ethan", "Bokang", "Siyamthanda", "Nathan", "Kamo", "Luthando", "Noah"];

const uuid = () => crypto.randomUUID();
const day = (offsetDays, hours = 0, minutes = 0) => {
  const d = new Date();
  d.setUTCHours(0, 0, 0, 0);
  d.setUTCDate(d.getUTCDate() + offsetDays);
  d.setUTCHours(hours - 2, minutes, 0, 0); // SAST is UTC+2
  return d;
};
const iso = (d) => d.toISOString().slice(0, 10);
// the Sunday on or before today, then n weeks from it
const lastSundayOffset = -new Date().getUTCDay();
const sunday = (weeksFromLast, h = 9, m = 0) => day(lastSundayOffset + weeksFromLast * 7, h, m);

async function insertMany(t, table, columns, rows, chunk = 400) {
  for (let i = 0; i < rows.length; i += chunk) {
    const part = rows.slice(i, i + chunk);
    const params = [];
    const values = part.map((row) => `(${row.map((v) => { params.push(v); return `$${params.length}`; }).join(",")})`);
    await t.query(`insert into ${table} (${columns.join(",")}) values ${values.join(",")}`, params);
  }
}

// newer features may not be on every database yet: their sections are skipped there
async function hasTable(t, table) {
  return Boolean(await t.oneOrNone("select 1 from information_schema.tables where table_schema = 'public' and table_name = $1", [table]));
}

async function findDemoChurch(t) {
  const rows = await t.any("select id, name, join_code from churches where is_demo is true order by name");
  if (rows.length !== 1) throw new Error(`expected exactly one church marked is_demo, found ${rows.length}`);
  return rows[0];
}

async function removeSeed(t, churchId) {
  const seeded = `(select id from members where church_id = $1 and member_id like 'DM-%')`;
  const steps = [
    ["volunteer_term_ratings", `church_id = $1 and term_id in (select id from volunteer_role_terms where church_id = $1 and performance_notes = '${TAG}')`],
    ["volunteer_role_terms", `church_id = $1 and performance_notes = '${TAG}'`],
    ["church_testimonies", `church_id = $1 and member_pk in ${seeded}`],
    ["church_service_plans", `church_id = $1 and notes = '${TAG}'`],
    ["church_pastor_engagements", `church_id = $1 and pastor_member_pk in ${seeded}`],
    ["church_pledges", `church_id = $1 and notes = '${TAG}'`],
    ["recurring_givings", `church_id = $1 and notes = '${TAG}'`],
    ["church_cash_count_entries", `church_id = $1 and cash_count_id in (select id from church_cash_counts where church_id = $1 and device_label = '${TAG}')`],
    ["church_cash_counts", `church_id = $1 and device_label = '${TAG}'`],
    ["church_payroll_items", `church_id = $1 and run_id in (select id from church_payroll_runs where church_id = $1 and notes = '${TAG}')`],
    ["church_payroll_runs", `church_id = $1 and notes = '${TAG}'`],
    ["church_payroll_employees", `church_id = $1 and notes = '${TAG}'`],
    ["church_expense_budgets", `church_id = $1 and notes = '${TAG}'`],
    ["church_payouts", `church_id = $1 and paystack_transfer_code like 'DEMO-%'`],
    ["church_tax_certificates", `church_id = $1 and certificate_number like 'DEMO18A-%'`],
    ["church_assets", `church_id = $1 and notes = '${TAG}'`],
    ["church_liabilities", `church_id = $1 and notes = '${TAG}'`],
    ["church_resource_bookings", `church_id = $1 and notes = '${TAG}'`],
    ["church_prayer_team_assignments", `church_id = $1 and member_pk in ${seeded}`],
    ["church_apologies", `church_id = $1 and member_pk in ${seeded}`],
    ["church_help_requests", `church_id = $1 and raised_by_member_pk in ${seeded}`],
    ["church_broadcasts", `church_id = $1 and idempotency_key like 'demo-seed-%'`],
    ["church_broadcast_saved_audiences", `church_id = $1 and created_by in ${seeded}`],
    ["church_broadcast_templates", `church_id = $1 and created_by in ${seeded}`],
    ["churpay_form_submissions", `form_id in (select id from churpay_forms where church_id = $1 and slug like 'demo-%')`],
    ["churpay_forms", `church_id = $1 and slug like 'demo-%'`],
    ["job_applications", `job_id in (select id from job_adverts where church_id = $1 and slug like 'demo-%')`],
    ["job_adverts", `church_id = $1 and slug like 'demo-%'`],
    ["church_group_attendance", `church_id = $1 and (notes = '${TAG}' or member_pk in ${seeded})`],
    ["church_group_meetings", `church_id = $1 and notes = '${TAG}'`],
    ["church_group_members", `church_id = $1 and member_pk in ${seeded}`],
    ["church_groups", `church_id = $1 and code like 'DEMO-%'`],
    ["ministry_schedule_assignments", `church_id = $1 and (notes = '${TAG}' or member_pk in ${seeded})`],
    ["ministry_schedules", `church_id = $1 and notes = '${TAG}'`],
    ["church_ministry_roles", `church_id = $1 and ministry_id in (select id from church_ministries where church_id = $1 and code like 'DEMO-%')`],
    ["church_ministries", `church_id = $1 and code like 'DEMO-%'`],
    ["church_event_registrations", `church_id = $1 and member_pk in ${seeded}`],
    ["church_events", `church_id = $1 and description like '%' || chr(8203)`],
    ["church_prayer_requests", `church_id = $1 and member_pk in ${seeded}`],
    ["church_followups", `church_id = $1 and notes = '${TAG}'`],
    ["church_children_checkins", `church_id = $1 and checkin_notes = '${TAG}'`],
    ["church_household_children", `church_id = $1 and notes = '${TAG}'`],
    ["church_checkins", `church_id = $1 and notes = '${TAG}'`],
    ["church_attendance_records", `church_id = $1 and notes = '${TAG}'`],
    ["church_calendar_activities", `church_id = $1 and notes = '${TAG}'`],
    ["church_expenses", `church_id = $1 and notes = '${TAG}'`],
    ["transactions", `church_id = $1 and reference like 'DEMO%'`],
    ["payment_intents", `church_id = $1 and m_payment_id like 'DEMO-%'`],
    ["church_projects", `church_id = $1 and slug like 'demo-%'`],
    ["church_services", `church_id = $1 and notes = '${TAG}'`],
    // households the households engine built from seeded people (untagged, so found through their members)
    ["church_households", `church_id = $1 and id in (select household_id from church_household_members where member_pk in ${seeded})
       and not exists (select 1 from church_household_members x where x.household_id = church_households.id and x.member_pk not in ${seeded})`],
    ["church_household_members", `church_id = $1 and member_pk in ${seeded}`],
    ["church_member_profiles", `church_id = $1 and member_pk in ${seeded}`],
    ["members", `church_id = $1 and member_id like 'DM-%'`],
  ];
  const removed = {};
  for (const [table, where] of steps) {
    if (!(await hasTable(t, table))) continue;
    const res = await t.result(`delete from ${table} where ${where}`, [churchId]);
    if (res.rowCount) removed[table] = res.rowCount;
  }
  return removed;
}

async function seedChurch(t, church) {
  const churchId = church.id;
  const counts = {};
  const unusableHash = `!demo-no-login-${crypto.randomBytes(12).toString("hex")}`; // never matches a bcrypt check

  // Reps show every feature, so the demo church is on the top tier: Advanced Finance, recurring giving and Payroll
  // are tier-gated (platform_fee_tier). No real money moves through it, so the tier's fees never apply to anyone.
  await t.none("update churches set platform_fee_tier = 'CHURCH_PLUS' where id = $1 and is_demo is true", [churchId]);
  counts.tier = "CHURCH_PLUS";

  // ---------------------------------------------------------------- people and households
  const people = [];
  const households = [];
  let n = 0;
  for (let h = 0; h < 78; h += 1) {
    const last = pick(LAST);
    const [city, suburb] = pick(SUBURBS);
    const address = `${between(3, 240)} ${pick(STREETS)}`;
    const size = pick([1, 1, 2, 2, 2, 3, 3, 4]);
    const house = { name: `${last} household`, city, suburb, address, adults: [] };
    for (let a = 0; a < Math.min(size, 2); a += 1) {
      const female = a === 0 ? chance(0.55) : !house.adults[0].female;
      n += 1;
      const person = {
        id: uuid(),
        memberId: `DM-${String(n).padStart(4, "0")}`,
        name: `${female ? pick(FIRST_F) : pick(FIRST_M)} ${last}`,
        female,
        joined: day(-between(30, 1400)),
        dob: iso(day(-between(20 * 365, 70 * 365))),
        house,
        role: "member",
      };
      house.adults.push(person);
      people.push(person);
    }
    house.kids = size > 2 ? size - 2 + (chance(0.4) ? 1 : 0) : chance(0.2) ? 1 : 0;
    households.push(house);
  }
  // young adults living alone
  while (people.length < 214) {
    n += 1;
    const female = chance(0.55);
    const [city, suburb] = pick(SUBURBS);
    people.push({
      id: uuid(), memberId: `DM-${String(n).padStart(4, "0")}`, name: `${female ? pick(FIRST_F) : pick(FIRST_M)} ${pick(LAST)}`,
      female, joined: day(-between(20, 1100)), dob: iso(day(-between(18 * 365, 32 * 365))), house: { name: null, city, suburb, address: `${between(3, 240)} ${pick(STREETS)}` }, role: "member",
    });
  }
  // the staff a rep points at
  const staff = [
    ["Sipho Dlamini", "pastor", false], ["Grace Dlamini", "pastor", true], ["Lerato Mokoena", "finance", true],
    ["Nomsa Khumalo", "kids_team", true], ["Themba Ndlovu", "usher", false], ["Refilwe Molefe", "comms", true],
  ];
  staff.forEach(([name, role, female], i) => {
    const p = people[i];
    p.name = name; p.role = role; p.female = female; p.joined = day(-between(900, 1500));
  });
  const pastor = people[0];

  await insertMany(t, "members",
    ["id", "full_name", "password_hash", "role", "church_id", "organization_id", "member_id", "account_type", "email_verified", "date_of_birth", "profile_claim_source", "created_at", "updated_at"],
    people.map((p) => [p.id, p.name, unusableHash, p.role, churchId, churchId, p.memberId, "PERSONAL", false, p.dob, "IMPORTED", p.joined, p.joined]));
  counts.members = people.length;

  await insertMany(t, "church_member_profiles",
    ["church_id", "organization_id", "member_pk", "member_id", "household_name", "household_role", "ministry_tags", "join_date", "address_line1", "suburb", "city", "province", "country", "gender", "baptism_status", "notes", "created_at", "updated_at"],
    people.map((p) => [churchId, churchId, p.id, p.memberId, p.house.name, p.house.name ? (p.house.adults?.[0] === p ? "HEAD" : "SPOUSE") : null, "[]", iso(p.joined),
      p.house.address, p.house.suburb, p.house.city, "Gauteng", "South Africa", p.female ? "FEMALE" : "MALE", chance(0.7) ? "YES" : "NO", TAG, p.joined, p.joined]));

  const kids = [];
  for (const house of households) {
    for (let k = 0; k < house.kids; k += 1) {
      const female = chance(0.5);
      kids.push({ id: uuid(), parent: house.adults[0], name: `${female ? pick(KIDS_F) : pick(KIDS_M)} ${house.adults[0].name.split(" ").slice(1).join(" ")}`, female, dob: iso(day(-between(2 * 365, 12 * 365))) });
    }
  }
  await insertMany(t, "church_household_children",
    ["id", "church_id", "organization_id", "parent_member_pk", "child_name", "date_of_birth", "gender", "relationship", "notes", "active", "allergy_status", "created_at", "updated_at"],
    kids.map((k) => [k.id, churchId, churchId, k.parent.id, k.name, k.dob, k.female ? "FEMALE" : "MALE", "CHILD", TAG, true, chance(0.1) ? "RECORDED" : "NONE", k.parent.joined, k.parent.joined]));
  counts.children = kids.length;

  // ---------------------------------------------------------------- funds and a year of giving
  const fundNames = [["Tithe", "TITHE"], ["General Offering", "OFFERING"], ["Building Fund", "BUILDING"], ["Missions", "MISSIONS"]];
  const funds = {};
  for (const [name, code] of fundNames) {
    const existing = await t.oneOrNone("select id from funds where church_id = $1 and lower(name) = lower($2) limit 1", [churchId, name]);
    funds[code] = existing?.id || (await t.one("insert into funds (name, code, active, church_id, organization_id) values ($1,$2,true,$3,$3) returning id", [name, code, churchId])).id;
  }
  // ---------------------------------------------------------------- a building project
  let projectId = (await t.oneOrNone("select id from church_projects where church_id = $1 and slug = 'demo-new-sanctuary'", [churchId]))?.id;
  if (!projectId) {
    projectId = (await t.one(
      `insert into church_projects (church_id, fund_id, title, slug, summary, story, target_amount, currency, status, visibility, starts_at, ends_at, approved_at)
       values ($1,$2,'A new sanctuary for 800','demo-new-sanctuary','We have outgrown the hall. Help us build a sanctuary that seats 800.',
       'Two services are full every Sunday. The new sanctuary will seat 800, with a kids wing and a community hall for the soup kitchen during the week.',
       2500000,'ZAR','APPROVED','PUBLIC',$3,$4,now()) returning id`,
      [churchId, funds.BUILDING, day(-200), day(420)])).id;
  }

  const gifts = [];
  for (let w = 51; w >= 0; w -= 1) {
    const growth = 0.34 + (51 - w) * 0.003; // a church that is growing
    for (const p of people) {
      if (!chance(growth)) continue;
      const fund = chance(0.62) ? funds.TITHE : chance(0.6) ? funds.OFFERING : chance(0.7) ? funds.BUILDING : funds.MISSIONS;
      const amount = pick([50, 100, 100, 150, 200, 200, 250, 300, 500, 500, 750, 1000, 1500, 2000]);
      const at = sunday(-w, 9, between(10, 80));
      gifts.push({ p, fund, amount, at, channel: chance(0.75) ? "app" : "web" });
    }
  }
  // the reps' member-app login (demo.member@churpay.com, create-demo-accounts --member) gives R1 000 a month to the
  // Building Fund toward its pledge (seedNewerFeatures), so Profile › My pledges shows progress in a demo (2026-10-01)
  const demoMember = await t.oneOrNone("select id, full_name as name from members where church_id = $1 and lower(email) = 'demo.member@churpay.com' limit 1", [churchId]);
  if (demoMember) for (const w of [-16, -12, -8, -4, -1]) gifts.push({ p: demoMember, fund: funds.BUILDING, amount: 1000, at: sunday(w, 9, 30), channel: "app" });
  const piRows = [];
  const txRows = [];
  for (const g of gifts) {
    const pi = uuid();
    const tx = uuid();
    const fee = Math.round((2.5 + g.amount * 0.01) * 100) / 100;
    const ref = crypto.randomBytes(6).toString("hex").toUpperCase();
    const project = g.fund === funds.BUILDING ? projectId : null;
    piRows.push([pi, churchId, churchId, g.fund, g.amount, "ZAR", "PAID", "paystack", g.p.name, g.p.name, "member", g.channel, `DEMO-${ref}`, fee, 0.01, 2.5, g.amount + fee, 0, g.amount, iso(g.at), g.at, g.at, g.channel === "app" ? "DIRECT_APP" : "PUBLIC_GIVE", JSON.stringify({ memberId: g.p.id, demoSeed: true })]);
    txRows.push([tx, churchId, churchId, g.fund, pi, g.amount, fee, 0.01, 2.5, g.amount + fee, 0, g.amount, g.p.name, "member", `DEMO${ref}`, g.channel, "paystack", project, g.at]);
  }
  await insertMany(t, "payment_intents",
    ["id", "church_id", "organization_id", "fund_id", "amount", "currency", "status", "provider", "member_name", "payer_name", "payer_type", "channel", "m_payment_id", "platform_fee_amount", "platform_fee_pct", "platform_fee_fixed", "amount_gross", "payfast_fee_amount", "church_net_amount", "service_date", "created_at", "updated_at", "source", "metadata"],
    piRows);
  await insertMany(t, "transactions",
    ["id", "church_id", "organization_id", "fund_id", "payment_intent_id", "amount", "platform_fee_amount", "platform_fee_pct", "platform_fee_fixed", "amount_gross", "payfast_fee_amount", "church_net_amount", "payer_name", "payer_type", "reference", "channel", "provider", "project_id", "created_at"],
    txRows);
  counts.gifts = gifts.length;

  // ---------------------------------------------------------------- Sundays: services, check-ins, visitors, kids
  const services = [];
  for (let w = -25; w <= 5; w += 1) {
    const date = iso(sunday(w));
    const existing = await t.oneOrNone("select id from church_services where church_id = $1 and service_date = $2 order by starts_at limit 1", [churchId, date]);
    const id = existing?.id || (await t.one(
      `insert into church_services (church_id, organization_id, service_name, service_date, starts_at, ends_at, location, notes, published, service_category)
       values ($1,$1,'Sunday service',$2,$3,$4,'Main auditorium',$5,true,'MAIN') returning id`,
      [churchId, date, sunday(w, 9), sunday(w, 11), TAG])).id;
    services.push({ id, w, date });
  }
  const past = services.filter((s) => s.w <= 0);
  const checkins = [];
  const kidCheckins = [];
  const attendance = [];
  const followups = [];
  for (const s of past) {
    const turnout = 0.58 + (s.w + 25) * 0.004;
    let adults = 0;
    for (const p of people) {
      if (!chance(turnout)) continue;
      adults += 1;
      checkins.push([churchId, churchId, s.id, p.id, p.memberId, pick(["QR", "QR", "TAP", "USHER"]), sunday(s.w, 8, between(30, 70)), TAG]);
    }
    let kidsIn = 0;
    for (const k of kids) {
      if (!chance(0.66)) continue;
      kidsIn += 1;
      const inAt = sunday(s.w, 8, between(40, 58));
      kidCheckins.push([churchId, churchId, s.id, k.id, k.parent.id, k.parent.memberId, k.parent.name, k.name, "KIOSK", inAt, TAG, sunday(s.w, 11, between(5, 25)), "PARENT"]);
    }
    const guests = between(3, 11);
    attendance.push([churchId, churchId, s.id, s.date, adults + kidsIn + guests, adults, 0, kidsIn, guests, TAG]);
    for (let v = 0; v < between(1, 3); v += 1) {
      const name = `${chance(0.5) ? pick(FIRST_F) : pick(FIRST_M)} ${pick(LAST)}`;
      const recent = s.w >= -3;
      followups.push([churchId, churchId, s.id, name, "NEW_CONVERTS", recent ? pick(["OPEN", "IN_PROGRESS"]) : "CLOSED", recent ? "HIGH" : "MEDIUM", `Welcome ${name.split(" ")[0]}`, "Gave their life to Jesus at the altar call. Call this week and invite to the new believers class.", TAG, sunday(s.w, 11)]);
    }
    for (let v = 0; v < between(1, 2); v += 1) {
      const name = `${chance(0.5) ? pick(FIRST_F) : pick(FIRST_M)} ${pick(LAST)}`;
      const recent = s.w >= -2;
      followups.push([churchId, churchId, s.id, name, "VISITOR_CALL", recent ? "OPEN" : "CLOSED", "MEDIUM", `First visit: ${name}`, "First-time visitor. Thank them for coming and ask how we can pray.", TAG, sunday(s.w, 11)]);
    }
  }
  await insertMany(t, "church_checkins", ["church_id", "organization_id", "service_id", "member_pk", "member_id", "method", "checked_in_at", "notes"], checkins);
  await insertMany(t, "church_children_checkins", ["church_id", "organization_id", "service_id", "household_child_id", "parent_member_pk", "parent_member_id", "parent_name", "child_name", "checkin_method", "checked_in_at", "checkin_notes", "checked_out_at", "checkout_method"], kidCheckins);
  await insertMany(t, "church_attendance_records", ["church_id", "organization_id", "service_id", "service_date", "total_attendance", "adults_count", "youth_count", "children_count", "first_time_guests", "notes"], attendance);
  await insertMany(t, "church_followups", ["church_id", "organization_id", "service_id", "visitor_name", "followup_type", "status", "priority", "title", "details", "notes", "created_at"], followups);
  Object.assign(counts, { sundays: past.length, checkins: checkins.length, kidCheckins: kidCheckins.length, followups: followups.length });

  // ---------------------------------------------------------------- connect groups
  const groupDefs = [["Soweto Connect", "Soweto", 2], ["Randburg Young Adults", "Randburg", 3], ["Women of Purpose", "Melville", 1], ["Men of Valour", "Roodepoort", 4], ["Midrand Families", "Midrand", 3], ["Alex Bible Study", "Alexandra", 2], ["Sandton Professionals", "Sandton", 4], ["Germiston Prayer Cell", "Germiston", 5]];
  const pool = people.slice(6);
  let cursor = 0;
  const groupMemberRows = [];
  const meetingRows = [];
  const attendanceRows = [];
  for (const [i, [name, place, dow]] of groupDefs.entries()) {
    const size = between(9, 16);
    const members = [];
    for (let k = 0; k < size; k += 1) members.push(pool[(cursor += 1) % pool.length]);
    const groupId = uuid();
    await t.none(
      `insert into church_groups (id, church_id, organization_id, name, code, group_type, description, leader_member_pk, active, default_location, meeting_day_of_week, meeting_start_time, meeting_duration_minutes, auto_create_meetings, discoverable)
       values ($1,$2,$2,$3,$4,'SMALL_GROUP',$5,$6,true,$7,$8,'19:00',90,false,true)`,
      [groupId, churchId, name, `DEMO-G${i + 1}`, `Weekly connect group in ${place}.`, members[0].id, `${place} home group`, dow]);
    members.forEach((m, k) => groupMemberRows.push([churchId, churchId, groupId, m.id, m.memberId, k === 0 ? "LEADER" : k === 1 ? "ASSISTANT" : "MEMBER", iso(m.joined), true]));
    for (let w = -7; w <= 1; w += 1) {
      const meetingId = uuid();
      const date = day(lastSundayOffset + w * 7 + dow, 19);
      const done = w <= 0 && date < new Date();
      meetingRows.push([meetingId, churchId, churchId, groupId, iso(date), date, new Date(date.getTime() + 90 * 60000), `${place} home group`, TAG, done ? "COMPLETED" : "SCHEDULED"]);
      if (done) members.forEach((m) => attendanceRows.push([churchId, churchId, groupId, meetingId, m.id, m.memberId, chance(0.78) ? "PRESENT" : "ABSENT", TAG]));
    }
  }
  await insertMany(t, "church_group_members", ["church_id", "organization_id", "group_id", "member_pk", "member_id", "member_role", "joined_on", "active"], groupMemberRows);
  await insertMany(t, "church_group_meetings", ["id", "church_id", "organization_id", "group_id", "meeting_date", "starts_at", "ends_at", "location", "notes", "status"], meetingRows);
  await insertMany(t, "church_group_attendance", ["church_id", "organization_id", "group_id", "meeting_id", "member_pk", "member_id", "status", "notes"], attendanceRows);
  counts.groups = groupDefs.length;

  // ---------------------------------------------------------------- ministries, roles and the next four Sundays' rotas
  const ministryDefs = [["Worship Team", ["Worship leader", "Vocals", "Keys", "Drums", "Sound desk"]], ["Ushers & Welcome", ["Head usher", "Welcome team", "Car park"]], ["Kids Church", ["Kids teacher", "Kids helper", "Check-in desk"]], ["Media", ["Livestream", "Slides", "Photography"]], ["Hospitality", ["Tea & coffee", "New visitors table"]]];
  const upcoming = services.filter((s) => s.w >= 1 && s.w <= 4);
  let volunteerCursor = 40;
  const assignmentRows = [];
  const ministryTeams = [];
  for (const [i, [name, roles]] of ministryDefs.entries()) {
    const ministryId = uuid();
    await t.none("insert into church_ministries (id, church_id, organization_id, name, code, description, active) values ($1,$2,$2,$3,$4,$5,true)",
      [ministryId, churchId, name, `DEMO-M${i + 1}`, `${name} serves every Sunday.`]);
    const roleIds = [];
    for (const role of roles) {
      roleIds.push((await t.one("insert into church_ministry_roles (church_id, organization_id, ministry_id, role_name, default_term_months, active) values ($1,$1,$2,$3,12,true) returning id", [churchId, ministryId, role])).id);
    }
    const team = roleIds.map((roleId, k) => ({ roleId, person: people[(volunteerCursor + 1 + k) % people.length] }));
    ministryTeams.push({ ministryId, name, team });
    for (const s of upcoming) {
      const scheduleId = (await t.one(
        "insert into ministry_schedules (church_id, organization_id, ministry_id, service_id, schedule_date, title, notes, status) values ($1,$1,$2,$3,$4,$5,$6,'PUBLISHED') returning id",
        [churchId, ministryId, s.id, s.date, `${name} · Sunday`, TAG])).id;
      roleIds.forEach((roleId) => {
        const v = people[(volunteerCursor += 1) % people.length];
        assignmentRows.push([churchId, churchId, scheduleId, v.id, v.memberId, roleId, s.w === 1 ? pick(["CONFIRMED", "CONFIRMED", "ASSIGNED"]) : pick(["CONFIRMED", "ASSIGNED", "ASSIGNED"]), TAG]);
      });
    }
  }
  await insertMany(t, "ministry_schedule_assignments", ["church_id", "organization_id", "schedule_id", "member_pk", "member_id", "ministry_role_id", "status", "notes"], assignmentRows);
  counts.ministries = ministryDefs.length;
  counts.rotaSlots = assignmentRows.length;

  // ---------------------------------------------------------------- events with sign-ups (the zero-width mark tags them)
  const Z = "​";
  const eventDefs = [
    ["Youth Camp 2026", "Three days in the Magaliesberg: worship, teaching, games and a night hike. Grades 8 to 12.", 24, 3, "Hartbeespoort Christian Camp", 120],
    ["Women's Conference: Rooted", "A Saturday of worship and teaching for every woman in the house. Lunch included.", 17, 0, "Main auditorium", 300],
    ["Family Fun Day", "Jumping castles, a soccer tournament, food stalls and a braai. Bring the whole family and a neighbour.", 38, 0, "Church grounds", null],
    ["Baptism Sunday", "Being baptised? Join the class at 08:00 and bring a change of clothes.", 10, 0, "Main auditorium", null],
  ];
  const regRows = [];
  for (const [title, description, inDays, lengthDays, venue, capacity] of eventDefs) {
    const eventId = uuid();
    const starts = day(inDays, 9);
    await t.none(
      `insert into church_events (id, church_id, organization_id, title, description, starts_at, ends_at, venue, status, published_at, capacity, is_ticketed, seating_mode)
       values ($1,$2,$2,$3,$4,$5,$6,$7,'PUBLISHED',now(),$8,false,'GENERAL')`,
      [eventId, churchId, title, `${description}${Z}`, starts, day(inDays + lengthDays, 16), venue, capacity]);
    const signups = between(24, 70);
    for (let k = 0; k < signups; k += 1) {
      const p = people[(k * 7 + title.length) % people.length];
      if (regRows.some((r) => r[2] === eventId && r[3] === p.id)) continue;
      regRows.push([churchId, churchId, eventId, p.id, p.memberId, "REGISTERED"]);
    }
  }
  await insertMany(t, "church_event_registrations", ["church_id", "organization_id", "event_id", "member_pk", "member_id", "status"], regRows);
  counts.events = eventDefs.length;
  counts.eventSignups = regRows.length;

  // ---------------------------------------------------------------- prayer, expenses, calendar
  const prayers = [
    ["HEALTH", "Surgery on Thursday", "Please pray for my mother's hip operation at Chris Hani Baragwanath this Thursday."],
    ["FAMILY", "My son", "Pray for my son who has stopped coming to church. We miss him."],
    ["FINANCIAL", "New job", "I was retrenched in August. Praying for a new job before the end of the year."],
    ["THANKSGIVING", "Thank you Lord", "We found a school for our daughter after months of waiting. God is faithful!"],
    ["GRIEF", "Losing my father", "My father passed away last week. Please pray for our family."],
    ["GENERAL", "Matric exams", "Pray for all our matriculants writing exams this month."],
    ["HEALTH", "Healing", "Diagnosed with diabetes. Asking for strength to change my lifestyle."],
    ["FAMILY", "Marriage", "Pray for my marriage. We are seeing the pastor for counselling."],
  ];
  await insertMany(t, "church_prayer_requests", ["church_id", "organization_id", "member_pk", "member_id", "category", "visibility", "subject", "message", "status", "created_at"],
    prayers.map(([category, subject, message], i) => {
      const p = people[20 + i * 9];
      return [churchId, churchId, p.id, p.memberId, category, category === "THANKSGIVING" ? "CHURCH" : "TEAM_ONLY", subject, message, i < 3 ? "NEW" : i < 6 ? "IN_PROGRESS" : "CLOSED", day(-i * 3)];
    }));

  const expenseRows = [];
  for (let m = 11; m >= 0; m -= 1) {
    const monthDay = (d) => { const x = day(0); x.setUTCMonth(x.getUTCMonth() - m, d); return x; };
    for (const [category, payee, description, amount] of [
      ["Salaries", "Staff payroll", "Monthly staff salaries", 68000],
      ["Rent & utilities", "City of Johannesburg", "Electricity and water", between(7800, 11200)],
      ["Rent & utilities", "Hall rental", "Sunday hall rental", 12000],
      ["Outreach", "Soweto soup kitchen", "Groceries for the soup kitchen", between(3500, 6500)],
      ["Ministry", "Kids Church", "Kids church materials", between(800, 2400)],
      ["Media & equipment", "Musica / Takealot", "Cables, batteries and streaming", between(900, 4800)],
    ]) {
      const date = monthDay(between(1, 26));
      if (date > new Date()) continue;
      expenseRows.push([churchId, amount, category, payee, description, iso(date), TAG, "APPROVED", date, date]);
    }
  }
  await insertMany(t, "church_expenses", ["church_id", "amount", "category", "payee", "description", "expense_date", "notes", "status", "created_at", "approved_at"], expenseRows);
  counts.expenses = expenseRows.length;

  const activities = [
    ["Elders meeting", "MEETING", 3, "18:30", "20:00", "Boardroom", "NONE"],
    ["Midweek prayer", "MEETING", 0, "18:00", "19:00", "Main auditorium", "WEEKLY"],
    ["Soweto outreach", "OUTREACH", 13, "09:00", "13:00", "Orlando Stadium", "NONE"],
    ["Heritage Day family service", "SERVICE", 1, "09:00", "11:00", "Main auditorium", "NONE"],
    ["Leaders' retreat", "CAMP", 45, "08:00", "17:00", "Magaliesberg", "NONE"],
  ];
  await insertMany(t, "church_calendar_activities", ["church_id", "organization_id", "title", "kind", "starts_on", "start_time", "end_time", "venue", "notes", "recurrence", "visible_to_members", "status"],
    activities.map(([title, kind, inDays, start, end, venue, recurrence]) => [churchId, churchId, title, kind, iso(day(inDays + (recurrence === "WEEKLY" ? 3 - new Date().getUTCDay() + 7 : 0))), start, end, venue, TAG, recurrence, true, "ACTIVE"]));

  // ---------------------------------------------------------------- branches (stage 1: money per branch)
  // Two branches so reps can show "By branch" on Finance: the main one and Soweto. About a third of the people,
  // gifts and spending belong to Soweto. Branches are kept across --reset; their money is re-tagged each time.
  const hasBranchColumns = await t.oneOrNone(
    "select 1 from information_schema.columns where table_name = 'transactions' and column_name = 'campus_id'"
  );
  if (hasBranchColumns) {
    const branch = async (name, code) => (await t.oneOrNone("select id from church_campuses where church_id = $1 and code = $2", [churchId, code]))
      || t.one("insert into church_campuses (church_id, name, code, status) values ($1,$2,$3,'ACTIVE') returning id", [churchId, name, code]);
    const main = await branch("Main campus", "MAIN");
    const soweto = await branch("Soweto", "SOWETO");
    await t.none("update church_campuses set is_main = (id = $2) where church_id = $1", [churchId, main.id]);
    await t.none(`update church_member_profiles set campus_id = case when right(member_pk::text, 1) in ('0','1','2','3','4') then $3::uuid else $2::uuid end
                   where church_id = $1 and member_pk in (select id from members where church_id = $1 and member_id like 'DM-%')`, [churchId, main.id, soweto.id]);
    await t.none(`update payment_intents set campus_id = case when right(id::text, 1) in ('0','1','2','3','4') then $3::uuid else $2::uuid end
                   where church_id = $1 and m_payment_id like 'DEMO-%'`, [churchId, main.id, soweto.id]);
    await t.none(`update transactions t set campus_id = pi.campus_id from payment_intents pi
                   where t.church_id = $1 and t.reference like 'DEMO%' and pi.id = t.payment_intent_id`, [churchId]);
    await t.none(`update church_expenses set campus_id = case when right(id::text, 1) in ('0','1','2','3') then $3::uuid else $2::uuid end
                   where church_id = $1 and notes = $4`, [churchId, main.id, soweto.id, TAG]);
    counts.branches = "Main campus (main), Soweto";
  }

  Object.assign(counts, await seedNewerFeatures(t, { churchId, people, staff: people.slice(0, 6), pastor, funds, services, ministryTeams }));
  counts.pastor = pastor.name;
  return counts;
}

// ---------------------------------------------------------------- pages added after the first seed: service plans and
// testimonies, volunteer ratings, pastor diaries, pledges, recurring giving, a cash count to approve, payroll, budgets
async function seedNewerFeatures(t, { churchId, people, staff, pastor, funds, services, ministryTeams }) {
  const counts = {};
  const [sipho, grace, lerato, nomsa, themba] = staff;

  if (await hasTable(t, "church_service_plans")) {
    const item = (kind, title, minutes, leader = "", notes = "") => ({ key: "", kind, notes, title, leader, songId: null, resources: [], arrangement: "", durationSeconds: minutes * 60 });
    const sermons = ["Rooted in grace", "Faith that works", "The God who sees", "Built on the rock", "Living water", "Salt and light"];
    const songs = [["Way Maker", "Bayete Inkosi"], ["Goodness of God", "Ngiyabonga Jesu"], ["Great Are You Lord", "Siyabonga"], ["Build My Life", "Jehovah Ke Modisa"]];
    const planned = services.filter((s) => s.w >= -2 && s.w <= 3);
    for (const [i, s] of planned.entries()) {
      const [a, b] = songs[i % songs.length];
      const items = [
        item("PRAYER", "Welcome and opening prayer", 5, sipho.name),
        item("SONG", a, 6, "Worship Team"), item("SONG", b, 5, "Worship Team"),
        item("READING", "Scripture reading", 4, grace.name),
        item("OTHER", "Announcements", 4, "Refilwe Molefe"),
        item("MESSAGE", `Message · ${sermons[i % sermons.length]}`, 35, i % 3 === 2 ? grace.name : sipho.name),
        item("OTHER", "Offering and closing", 8, sipho.name),
      ];
      const published = s.w <= 1;
      await t.none(
        `insert into church_service_plans (service_id, church_id, items, rehearsal_at, notes, updated_by, published_at, published_by)
         values ($1,$2,$3::jsonb,$4,$5,$6,$7,$8) on conflict (service_id) do nothing`,
        [s.id, churchId, JSON.stringify(items), sunday(s.w - 0, 7, 30), TAG, sipho.id, published ? day(-1) : null, published ? sipho.id : null]);
    }
    counts.servicePlans = planned.length;
  }

  if (await hasTable(t, "church_testimonies")) {
    const stories = [
      ["Healed after surgery", "The doctors said six months of recovery. The church prayed, and I was back at work in six weeks."],
      ["A job after a year", "I was retrenched last year. Last month I signed a contract at the hospital in Soweto. God provided."],
      ["My son came home", "My son had not been to church in three years. Two Sundays ago he walked in and sat next to me."],
      ["Debt free", "Through the money class we paid off R48,000 of debt in eighteen months."],
      ["Matric results", "My daughter passed matric with four distinctions after a very hard year. Thank you for praying."],
    ];
    const rows = [];
    services.filter((s) => s.w >= -2 && s.w <= 2).forEach((s, i) => {
      const [title, story] = stories[i];
      const p = people[30 + i * 11];
      const status = s.w <= 1 ? "APPROVED" : "PENDING";
      rows.push([churchId, p.id, title, story, s.id, status, status === "APPROVED" ? sipho.id : null, status === "APPROVED" ? day(s.w * 7 - 3) : null, day(s.w * 7 - 5)]);
    });
    await insertMany(t, "church_testimonies", ["church_id", "member_pk", "title", "story", "service_id", "status", "reviewed_by", "reviewed_at", "created_at"], rows);
    // approved ones sit on their service plan before the message, as approving does in the portal
    for (const r of rows.filter((x) => x[5] === "APPROVED")) {
      const name = people.find((p) => p.id === r[1]).name;
      const plan = await t.oneOrNone("select items from church_service_plans where service_id = $1 and notes = $2", [r[4], TAG]);
      if (!plan) continue;
      const testimonyId = (await t.one("select id from church_testimonies where service_id = $1 and member_pk = $2", [r[4], r[1]])).id;
      const items = plan.items;
      const at = items.findIndex((x) => x.kind === "MESSAGE");
      items.splice(at >= 0 ? at : items.length, 0, { title: `Testimony · ${name}`, durationSeconds: 300, kind: "TESTIMONY", songId: null, key: null, arrangement: null, leader: name, notes: r[2], resources: [], illo: null, illoPicked: false, testimonyId });
      await t.none("update church_service_plans set items = $2::jsonb where service_id = $1", [r[4], JSON.stringify(items)]);
    }
    counts.testimonies = rows.length;
  }

  if (await hasTable(t, "volunteer_role_terms")) {
    let terms = 0;
    let ratings = 0;
    for (const { ministryId, team } of ministryTeams) {
      for (const [k, { roleId, person }] of team.entries()) {
        const exists = await t.oneOrNone("select 1 from volunteer_role_terms where church_id = $1 and member_pk = $2 and ministry_id = $3 and status in ('ACTIVE','REVIEW_DUE')", [churchId, person.id, ministryId]);
        if (exists) continue;
        const start = day(-between(60, 300));
        const attendance = between(62, 100);
        const term = await t.one(
          `insert into volunteer_role_terms (church_id, organization_id, member_pk, member_id, ministry_id, ministry_role_id, start_date, term_length_months, status, attendance_rate, reliability_rate, training_completed, system_rating, performance_notes, role_type)
           values ($1,$1,$2,$3,$4,$5,$6,12,'ACTIVE',$7,$8,$9,$10,$11,$12) returning id`,
          [churchId, person.id, person.memberId, ministryId, roleId, iso(start), attendance, between(70, 100), chance(0.7), attendance >= 85 ? "HEALTHY" : attendance >= 72 ? "NORMAL" : "NEEDS_ATTENTION", TAG, k === 0 ? "LEADER" : "MEMBER"]);
        terms += 1;
        if (await hasTable(t, "volunteer_term_ratings")) {
          for (let r = 0; r < between(1, 3); r += 1) {
            const score = attendance >= 85 ? pick([4, 5, 5]) : pick([3, 3, 4]);
            await t.none("insert into volunteer_term_ratings (church_id, term_id, member_pk, rated_by, rater_role, score, comment, created_at) values ($1,$2,$3,$4,$5,$6,$7,$8)",
              [churchId, term.id, person.id, r % 2 ? grace.id : sipho.id, "PASTOR", score, score >= 5 ? "Always early and ready." : score === 4 ? "Reliable, good with people." : "Missed two Sundays this term.", day(-between(3, 80))]);
            ratings += 1;
          }
        }
      }
    }
    Object.assign(counts, { volunteerTerms: terms, volunteerRatings: ratings });
  }

  if (await hasTable(t, "church_pastor_engagements")) {
    const diary = [
      [sipho, "Hospital visit · Chris Hani Baragwanath", 1, "10:00", "11:00", "Ward 21", false, "PRIVATE"],
      [sipho, "Marriage counselling · the Ndlovus", 2, "18:00", "19:00", "Pastor's office", false, "PRIVATE"],
      [sipho, "Fraternal breakfast", 3, "07:00", "08:30", "Soweto Hotel", false, "PUBLIC"],
      [sipho, "Wedding rehearsal", 5, "15:00", "16:30", "Main auditorium", false, "PUBLIC"],
      [grace, "Women's ministry planning", 2, "10:00", "11:30", "Boardroom", false, "PUBLIC"],
      [grace, "Bereavement visit · Mokoena family", 1, "14:00", "15:00", "Pimville", false, "PRIVATE"],
      [grace, "Online prayer meeting", 4, "20:00", "21:00", null, true, "PUBLIC"],
      [sipho, "Elders meeting", 9, "18:30", "20:00", "Boardroom", false, "PRIVATE"],
    ];
    await insertMany(t, "church_pastor_engagements", ["church_id", "pastor_member_pk", "title", "starts_on", "start_time", "end_time", "venue", "is_online", "visibility", "created_by"],
      diary.map(([p, title, inDays, start, end, venue, online, visibility]) => [churchId, p.id, title, iso(day(inDays)), start, end, venue, online, visibility, p.id]));
    counts.diary = diary.length;
  }

  if (await hasTable(t, "church_pledges")) {
    const pledgers = people.slice(6).filter((_, i) => i % 8 === 0).slice(0, 24);
    await insertMany(t, "church_pledges", ["church_id", "fund_id", "member_id", "donor_name", "pledged_amount", "start_date", "target_date", "status", "notes", "created_by"],
      pledgers.map((p, i) => [churchId, funds.BUILDING, p.id, p.name, pick([5000, 10000, 10000, 15000, 25000, 50000]), iso(day(-200)), iso(day(420)), i === 3 ? "FULFILLED" : "ACTIVE", TAG, lerato.id]));
    counts.pledges = pledgers.length;
    const demoMember = await t.oneOrNone("select id, full_name from members where church_id = $1 and lower(email) = 'demo.member@churpay.com' limit 1", [churchId]);
    if (demoMember) {
      await t.none(
        `insert into church_pledges (church_id, fund_id, member_id, donor_name, pledged_amount, start_date, target_date, status, notes, created_by)
         values ($1,$2,$3,$4,12000,$5,$6,'ACTIVE',$7,$8)`,
        [churchId, funds.BUILDING, demoMember.id, demoMember.full_name || "Demo member", iso(day(-130)), iso(day(230)), TAG, lerato.id]
      );
      counts.pledges += 1;
    }
  }

  // Finance › Funds "Targets this month": each fund's monthly target set a little above what it took on average over the
  // last three full months, rounded to R1 000, so the bricks show real progress (funds.monthly_target, 2026-10-01)
  const hasTarget = await t.oneOrNone("select 1 from information_schema.columns where table_name = 'funds' and column_name = 'monthly_target'");
  if (hasTarget) {
    const set = await t.result(
      `update funds f set monthly_target = greatest(1000, round(coalesce(x.avg_month, 0) * 1.1 / 1000) * 1000)
         from (select fund_id, sum(amount) / 3.0 as avg_month from transactions
                where church_id = $1 and created_at >= date_trunc('month', now()) - interval '3 months' and created_at < date_trunc('month', now())
                group by fund_id) x
        where f.id = x.fund_id and f.church_id = $1`,
      [churchId]
    );
    counts.fundTargets = set.rowCount;
  }

  const hasTaxRef = await t.oneOrNone("select 1 from information_schema.columns where table_name = 'church_member_profiles' and column_name = 'tax_reference'");
  if (hasTaxRef && (await hasTable(t, "church_tax_settings")) && (await hasTable(t, "church_tax_certificates"))) {
    // Section 18A switched on, three in four givers with a tax number (the rest show under Needs a detail),
    // and last tax year's certificates issued to those who have one
    await t.none(
      `insert into church_tax_settings (church_id, section18a_enabled, legal_name, pbo_number, tax_reference, registered_address, receipt_prefix, signatory_name, signatory_title)
       values ($1, true, 'Demo Church NPC', '930099999', '9099999999', '12 Vilakazi St, Orlando West, Soweto, 1804', 'DEMO18A', $2, 'Senior Pastor')
       on conflict (church_id) do update set section18a_enabled = true, receipt_prefix = 'DEMO18A',
         legal_name = coalesce(nullif(church_tax_settings.legal_name, ''), excluded.legal_name),
         pbo_number = coalesce(nullif(church_tax_settings.pbo_number, ''), excluded.pbo_number),
         registered_address = coalesce(nullif(church_tax_settings.registered_address, ''), excluded.registered_address),
         signatory_name = coalesce(nullif(church_tax_settings.signatory_name, ''), excluded.signatory_name)`,
      [churchId, sipho.name]);
    const withTax = people.filter((p) => !/[a-c]$/.test(p.id));
    for (const p of withTax) {
      await t.none("update church_member_profiles set tax_reference = $3 where church_id = $1 and member_pk = $2", [churchId, p.id, `0${between(100000000, 999999999)}`]);
    }
    const now = new Date();
    const taxYear = now.getUTCMonth() + 1 >= 3 ? now.getUTCFullYear() : now.getUTCFullYear() - 1; // the year that ended last February
    const ids = withTax.map((p) => p.id);
    const issued = await t.result(
      `insert into church_tax_certificates (church_id, tax_year, donor_key, donor_name, total_amount, giving_count, period_start, period_end, certificate_sequence, certificate_number, status, issued_by, issued_at, donor_tax_reference, donor_address)
       select $1, $2::int, d.donor_key, d.donor_name, d.total, d.n, $3::date, $4::date, row_number() over (order by d.donor_name),
              'DEMO18A-' || $2::int || '-' || lpad((row_number() over (order by d.donor_name))::text, 4, '0'), 'ISSUED', $5, $6, d.tax_ref, d.address
         from (
           select lower(trim(pi.member_name)) as donor_key, max(pi.member_name) as donor_name, sum(t.amount)::numeric(14,2) as total, count(*)::int as n,
                  max(p.tax_reference) as tax_ref, max(concat_ws(', ', p.address_line1, p.suburb, p.city)) as address
             from transactions t join payment_intents pi on pi.id = t.payment_intent_id
             join church_member_profiles p on p.church_id = t.church_id and p.member_pk::text = pi.metadata->>'memberId'
            where t.church_id = $1 and t.reference like 'DEMO%' and p.member_pk = any($7::uuid[])
              and coalesce(pi.service_date, t.created_at::date) >= $3::date and coalesce(pi.service_date, t.created_at::date) <= $4::date
            group by 1
         ) d
       on conflict do nothing`,
      [churchId, taxYear, `${taxYear - 1}-03-01`, `${taxYear}-02-${taxYear % 4 === 0 ? 29 : 28}`, lerato.id, new Date(Date.UTC(taxYear, 3, 15)), ids]);
    counts.section18a = `on, ${withTax.length} with tax numbers, ${issued.rowCount} certificates for ${taxYear}`;
  }

  if (await hasTable(t, "recurring_givings")) {
    const givers = people.slice(6).filter((_, i) => i % 6 === 1).slice(0, 30);
    await insertMany(t, "recurring_givings", ["member_id", "church_id", "organization_id", "fund_id", "status", "frequency", "cycles", "cycles_completed", "billing_date", "donation_amount", "platform_fee_amount", "gross_amount", "currency", "notes", "last_charged_at", "next_billing_date", "provider", "last_error", "created_at"],
      givers.map((p, i) => {
        const amount = pick([200, 300, 500, 500, 750, 1000, 1500, 2500]);
        const fee = Math.round((2.5 + amount * 0.01) * 100) / 100;
        const status = i % 10 === 4 ? "PAUSED" : i % 13 === 7 ? "FAILED" : "ACTIVE";
        const billDay = pick([1, 15, 25]);
        const next = day(0); next.setUTCDate(billDay); if (next < new Date()) next.setUTCMonth(next.getUTCMonth() + 1);
        return [p.id, churchId, churchId, chance(0.75) ? funds.TITHE : funds.BUILDING, status, 3, 0, between(2, 11), iso(day(-between(60, 330))), amount, fee, amount + fee, "ZAR", TAG,
          day(-between(3, 28)), status === "ACTIVE" ? iso(next) : null, "paystack", status === "FAILED" ? "Card declined: insufficient funds" : null, day(-between(60, 330))];
      }));
    counts.recurring = givers.length;
  }

  if (await hasTable(t, "church_cash_counts")) {
    // last Sunday's count, waiting for the admin to approve (Finance › Cash giving and Home › Awaiting you)
    const last = services.find((s) => s.w === 0);
    if (last && themba && nomsa) {
      const count = await t.one(
        "insert into church_cash_counts (church_id, service_id, recorder_member_id, witness_member_id, device_label, status, submitted_at) values ($1,$2,$3,$4,$5,'PENDING',$6) returning id",
        [churchId, last.id, themba.id, nomsa.id, TAG, sunday(0, 11, 40)]);
      const entries = [[funds.TITHE, 3850], [funds.OFFERING, 2470], [funds.BUILDING, 1200]];
      for (const [fundId, rands] of entries) {
        await t.none("insert into church_cash_count_entries (cash_count_id, church_id, fund_id, amount_cents) values ($1,$2,$3,$4)", [count.id, churchId, fundId, rands * 100]);
      }
      counts.cashCount = "R7,520 waiting for approval";
    }
  }

  if (await hasTable(t, "church_payroll_employees")) {
    const roster = [
      [sipho, "Senior Pastor", 28000, "MONTHLY"], [grace, "Associate Pastor", 18000, "MONTHLY"], [lerato, "Finance Officer", 12500, "MONTHLY"],
      [nomsa, "Children's Ministry Coordinator", 6500, "STIPEND"], [people[4], "Caretaker", 5200, "MONTHLY"],
    ];
    const employees = [];
    for (const [i, [p, title, salary, payType]] of roster.entries()) {
      const row = await t.one(
        `insert into church_payroll_employees (church_id, member_id, employee_number, full_name, role_title, pay_type, base_salary, bank_name, bank_account_last4, status, start_date, notes)
         values ($1,$2,$3,$4,$5,$6,$7,$8,$9,'ACTIVE',$10,$11) returning id`,
        [churchId, p.id, `EMP-${String(i + 1).padStart(3, "0")}`, p.name, title, payType, salary, pick(["FNB", "Capitec", "Standard Bank", "Absa"]), String(between(1000, 9999)), iso(day(-between(400, 1500))), TAG]);
      employees.push({ id: row.id, name: p.name, title, salary });
    }
    // the last three months paid; this month a draft waiting for approval
    for (let m = 3; m >= 0; m -= 1) {
      const start = day(0); start.setUTCDate(1); start.setUTCMonth(start.getUTCMonth() - m);
      const end = new Date(start); end.setUTCMonth(end.getUTCMonth() + 1); end.setUTCDate(0);
      const pay = new Date(end); pay.setUTCDate(25);
      const items = employees.map((e) => {
        const paye = e.salary > 8000 ? Math.round((e.salary - 8000) * 0.18) : 0;
        const uif = Math.round(Math.min(e.salary, 17712) * 0.01 * 100) / 100;
        return { ...e, paye, uif, net: e.salary - paye - uif };
      });
      const gross = items.reduce((a, x) => a + x.salary, 0);
      const ded = items.reduce((a, x) => a + x.paye + x.uif, 0);
      const paid = m > 0;
      const label = start.toLocaleString("en-ZA", { month: "long", year: "numeric", timeZone: "UTC" });
      const run = await t.one(
        `insert into church_payroll_runs (church_id, title, period_start, period_end, pay_date, status, gross_total, deduction_total, net_total, notes, approved_by, approved_at, paid_by, paid_at, created_by)
         values ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$11,$12,$11) returning id`,
        [churchId, `${label} salaries`, iso(start), iso(end), iso(pay), paid ? "PAID" : "DRAFT", gross, ded, gross - ded, TAG, paid ? lerato.id : null, paid ? pay : null]);
      await insertMany(t, "church_payroll_items", ["church_id", "run_id", "employee_id", "employee_name", "role_title", "gross_pay", "deductions", "net_pay"],
        items.map((x) => [churchId, run.id, x.id, x.name, x.title, x.salary, x.paye + x.uif, x.net]));
    }
    counts.payroll = `${employees.length} staff, 4 runs`;
  }

  if (await hasTable(t, "church_payouts")) {
    // a Paystack settlement every Monday for the Sunday before: settled ones paid into the church's account, linked to their gifts
    const weeks = await t.any(
      `select date_trunc('week', created_at) as wk, sum(church_net_amount)::numeric(12,2) as net, sum(platform_fee_amount)::numeric(12,2) as fee
         from transactions where church_id = $1 and reference like 'DEMO%' group by 1 order by 1`, [churchId]);
    let paid = 0;
    for (const w of weeks) {
      const settle = new Date(new Date(w.wk).getTime() + 7 * 86400000 + 8 * 3600000); // the Monday after, 10:00 SAST
      const done = settle < new Date();
      const code = `DEMO-TRF-${iso(settle).replace(/-/g, "")}`;
      const payout = await t.one(
        `insert into church_payouts (church_id, paystack_transfer_code, amount_zar, platform_fee_amount, net_to_church_amount, currency, status, bank_name, bank_account_last4, recipient_name, settlement_date, initiated_at, settled_at, source, created_at, updated_at)
         values ($1,$2,$3,$4,$3,'ZAR',$5,'FNB','4821','Demo Church',$6,$7,$8,'MANUAL',$7,$7) returning id`,
        [churchId, code, w.net, w.fee, done ? "SUCCESS" : "PENDING", iso(settle), new Date(settle.getTime() - 2 * 3600000), done ? settle : null]);
      await t.none(
        `insert into church_payout_transactions (payout_id, transaction_id, amount_share_zar)
         select $2, id, church_net_amount from transactions where church_id = $1 and reference like 'DEMO%' and date_trunc('week', created_at) = $3`,
        [churchId, payout.id, w.wk]);
      if (done) paid += 1;
    }
    counts.payouts = `${paid} paid, ${weeks.length - paid} pending`;
  }

  if (await hasTable(t, "church_expense_budgets")) {
    const lines = [["Salaries", 70000], ["Rent & utilities", 23000], ["Outreach", 6000], ["Ministry", 2500], ["Media & equipment", 4000]];
    for (let m = -2; m <= 1; m += 1) {
      const month = day(0); month.setUTCDate(1); month.setUTCMonth(month.getUTCMonth() + m);
      for (const [category, amount] of lines) {
        await t.none(
          `insert into church_expense_budgets (church_id, period_month, category, budget_amount, notes, status, approved_by, approved_at)
           values ($1,$2,$3,$4,$5,'APPROVED',$6,now()) on conflict do nothing`,
          [churchId, iso(month), category, amount, TAG, lerato.id]);
      }
    }
    counts.budgets = "4 months";
  }
  Object.assign(counts, await seedOperations(t, { churchId, people, staff, services, funds }));
  return counts;
}

// ---------------------------------------------------------------- the rest of the portal: assets and liabilities,
// rooms and bookings (kids rooms too), committees, prayer team, apologies, help requests, broadcasts, forms, jobs
async function seedOperations(t, { churchId, people, staff, services, funds }) {
  const counts = {};
  const [sipho, grace, lerato, nomsa, themba, refilwe] = staff;
  const has = (table) => hasTable(t, table);

  if (await has("church_assets")) {
    const assets = [
      ["Yamaha TF1 sound desk", "Sound & media", "Main auditorium", 1, 68000, 820, "GOOD", 60],
      ["Epson laser projector", "Sound & media", "Main auditorium", 2, 24500, 500, "GOOD", 48],
      ["Stackable chairs", "Furniture", "Main auditorium", 300, 450, 700, "GOOD", 96],
      ["Roland keyboard", "Instruments", "Main auditorium", 1, 21000, 1100, "FAIR", 72],
      ["Pearl drum kit", "Instruments", "Main auditorium", 1, 18500, 1300, "GOOD", 84],
      ["Dell laptops (office)", "IT", "Church office", 3, 14000, 400, "GOOD", 36],
      ["Toyota Quantum bus (16 seater)", "Vehicles", "Church grounds", 1, 520000, 1500, "FAIR", 120],
      ["Honda 7kVA generator", "Equipment", "Church grounds", 1, 32000, 900, "POOR", 60],
    ];
    await insertMany(t, "church_assets", ["church_id", "name", "category", "location", "quantity", "unit_cost", "purchase_date", "condition", "status", "useful_life_months", "salvage_value", "depreciation_method", "custodian_name", "notes", "created_by"],
      assets.map(([name, category, location, qty, cost, daysAgo, condition, life]) => [churchId, name, category, location, qty, cost, iso(day(-daysAgo)), condition, condition === "POOR" ? "MAINTENANCE" : "ACTIVE", life, 0, "STRAIGHT_LINE", category === "Vehicles" ? themba.name : sipho.name, TAG, lerato.id]));
    counts.assets = assets.length;
  }

  if (await has("church_liabilities")) {
    const rows = [
      ["Sanctuary deposit loan", "Loans", "LOAN", "Absa Bank", 350000, 262500, -400, 900, "CURRENT"],
      ["Hall rental · September", "Rent & utilities", "UNPAID_BILL", "Orlando Community Hall", 12000, 12000, -20, 5, "OPEN"],
      ["City of Johannesburg · water and lights", "Rent & utilities", "UNPAID_BILL", "City of Johannesburg", 9840, 9840, -35, -5, "OVERDUE"],
      ["PAYE and UIF · September", "Payroll", "PAYROLL", "SARS", 7420, 7420, -1, 6, "OPEN"],
      ["Youth camp deposits held", "Events", "DEPOSIT_HELD", "Camp families", 8400, 8400, -30, 24, "OPEN"],
    ];
    await insertMany(t, "church_liabilities", ["church_id", "name", "category", "liability_type", "creditor_name", "original_amount", "outstanding_amount", "issue_date", "due_date", "status", "notes", "created_by"],
      rows.map(([name, category, type, creditor, original, outstanding, issued, due, status]) => [churchId, name, category, type, creditor, original, outstanding, iso(day(issued)), iso(day(due)), status, TAG, lerato.id]));
    counts.liabilities = rows.length;
  }

  if (await has("church_resources")) {
    // rooms and equipment stay across resets (like branches); their bookings are re-made each time
    const resource = async (name, kind, capacity, approval) =>
      (await t.oneOrNone("select id from church_resources where church_id = $1 and lower(name) = lower($2)", [churchId, name]))?.id
      || (await t.one("insert into church_resources (church_id, name, kind, capacity, approval_required, active) values ($1,$2,$3,$4,$5,true) returning id", [churchId, name, kind, capacity, approval])).id;
    const hall = await resource("Main auditorium", "ROOM", 400, true);
    const board = await resource("Boardroom", "ROOM", 14, false);
    const fellowship = await resource("Fellowship hall", "ROOM", 120, true);
    const projector = await resource("Portable projector", "EQUIPMENT", 1, false);
    const gazebo = await resource("Gazebo and tables", "EQUIPMENT", 1, true);
    const kidsRooms = [["Nursery (0–2)", 12, 0, 2], ["Little Lights (3–5)", 20, 3, 5], ["Explorers (6–9)", 25, 6, 9], ["Pre-teens (10–12)", 25, 10, 13]];
    const kidsIds = [];
    for (const [name, cap] of kidsRooms) kidsIds.push(await resource(name, "ROOM", cap, false));
    const hasRoom = await t.oneOrNone("select 1 from information_schema.columns where table_name = 'church_household_children' and column_name = 'room_id'");
    if (hasRoom) {
      for (const [i, [, , lo, hi]] of kidsRooms.entries()) {
        await t.none(`update church_household_children set room_id = $2 where church_id = $1 and notes = $3
                       and date_part('year', age(current_date, date_of_birth)) between $4 and $5`, [churchId, kidsIds[i], TAG, lo, hi]);
      }
    }
    if (await has("church_resource_bookings")) {
      const bookings = [
        [board, "Elders meeting", 3, 18, 20, "APPROVED", sipho],
        [fellowship, "Women's conference lunch", 17, 12, 15, "APPROVED", grace],
        [hall, "Wedding: Khumalo and Ndlovu", 9, 13, 17, "PENDING", sipho],
        [gazebo, "Family fun day stalls", 38, 8, 17, "PENDING", refilwe],
        [projector, "Youth movie night", 5, 18, 22, "APPROVED", nomsa],
        [fellowship, "Soup kitchen packing", 2, 9, 12, "APPROVED", themba],
      ];
      await insertMany(t, "church_resource_bookings", ["church_id", "resource_id", "title", "starts_at", "ends_at", "status", "requested_by", "approved_by", "notes"],
        bookings.map(([res, title, inDays, from, to, status, who]) => [churchId, res, title, day(inDays, from), day(inDays, to), status, who.id, status === "APPROVED" ? sipho.id : null, TAG]));
      counts.bookings = bookings.length;
    }
    counts.rooms = `${3 + kidsRooms.length} rooms, 2 equipment`;
  }

  if (await has("volunteer_role_terms")) {
    // committees are leadership teams with offices and two-year terms (never on a service plan)
    const boards = [["Church Board", ["Chairperson", "Deputy chairperson", "Secretary", "Treasurer", "Member"]], ["Finance Committee", ["Chairperson", "Secretary", "Treasurer", "Member"]], ["Youth Committee", ["Chairperson", "Secretary", "Member"]]];
    let seats = 0;
    for (const [i, [name, offices]] of boards.entries()) {
      const ministry = await t.one("insert into church_ministries (church_id, organization_id, name, code, description, active, kind) values ($1,$1,$2,$3,$4,true,'LEADERSHIP') returning id",
        [churchId, name, `DEMO-B${i + 1}`, `${name} of Demo Church.`]);
      for (const [k, office] of offices.entries()) {
        const role = await t.one("insert into church_ministry_roles (church_id, organization_id, ministry_id, role_name, default_term_months, active) values ($1,$1,$2,$3,24,true) returning id", [churchId, ministry.id, office]);
        const holders = office === "Member" ? [people[60 + i * 7], people[61 + i * 7]] : [i === 1 && office === "Treasurer" ? lerato : people[50 + i * 7 + k]];
        for (const p of holders) {
          const open = await t.oneOrNone("select 1 from volunteer_role_terms where church_id = $1 and member_pk = $2 and ministry_id = $3 and status in ('ACTIVE','REVIEW_DUE')", [churchId, p.id, ministry.id]);
          if (open) continue;
          await t.none(
            `insert into volunteer_role_terms (church_id, organization_id, member_pk, member_id, ministry_id, ministry_role_id, start_date, term_length_months, status, performance_notes, role_type)
             values ($1,$1,$2,$3,$4,$5,$6,24,'ACTIVE',$7,$8)`,
            [churchId, p.id, p.memberId, ministry.id, role.id, iso(day(-between(100, 600))), TAG, office === "Chairperson" ? "LEADER" : office === "Deputy chairperson" ? "DEPUTY" : "MEMBER"]);
          seats += 1;
        }
      }
    }
    counts.committees = `${boards.length} committees, ${seats} seats`;
  }

  if (await has("church_prayer_team_assignments")) {
    const team = [[grace, "PRAYER_TEAM_LEAD"], [people[70], "PRAYER_TEAM"], [people[71], "PRAYER_TEAM"], [people[72], "CARE_TEAM"], [sipho, "PASTORAL"]];
    await insertMany(t, "church_prayer_team_assignments", ["church_id", "organization_id", "member_pk", "team_role", "active"], team.map(([p, role]) => [churchId, churchId, p.id, role, true]));
    counts.prayerTeam = team.length;
  }

  if (await has("church_apologies")) {
    const next = services.find((s) => s.w === 1);
    const last = services.find((s) => s.w === 0);
    const reasons = [["Sick", "Down with flu, will watch the stream."], ["Travel", "Visiting family in Polokwane this weekend."], ["Work", "Working a Sunday shift at the hospital."], ["Family", "My mother's 70th birthday in Durban."], ["Sick", "Recovering after surgery, please pray."], ["Travel", "Out of town for a funeral."]];
    const rows = [];
    reasons.forEach(([reason, message], i) => {
      const s = i < 4 ? next : last;
      if (!s) return;
      const p = people[90 + i * 5];
      const done = s === last;
      rows.push([churchId, churchId, s.id, p.id, p.memberId, reason, message, done ? "ACKNOWLEDGED" : "SUBMITTED", done ? sipho.id : null, done ? day(-2) : null, done ? "We missed you. Praying for you and the family." : null, done ? sipho.id : null, done ? day(-2) : null, day(i < 4 ? -1 : -6)]);
    });
    await insertMany(t, "church_apologies", ["church_id", "organization_id", "service_id", "member_pk", "member_id", "reason", "message", "status", "resolved_by", "resolved_at", "pastoral_reply", "pastoral_replied_by", "pastoral_replied_at", "created_at"], rows);
    counts.apologies = rows.length;
  }

  if (await has("church_help_requests")) {
    const rows = [
      ["COMMUNITY", "Mahlangu household", "FOOD", "Family of five without food this week", "Mother lost her job; three school children. Lives two streets from the church.", "URGENT", "NEW", null],
      ["MEMBER", "Sithole household", "MEDICAL", "Transport to dialysis", "Needs a lift to Bara on Tuesdays and Thursdays for the next month.", "NORMAL", "ASSIGNED", themba],
      ["COMMUNITY", "Gogo Zulu", "REPAIRS", "Roof leaking before the rains", "Pensioner living alone; the roof leaks over the bedroom.", "NORMAL", "IN_PROGRESS", people[73]],
      ["MEMBER", "Radebe household", "SCHOOL", "School shoes and uniforms", "Two children starting at a new school in January.", "LOW", "HELPED", grace],
    ];
    await insertMany(t, "church_help_requests", ["church_id", "organization_id", "raised_by_member_pk", "for_whom", "household_name", "suburb", "city", "need_type", "title", "details", "urgency", "household_knows", "status", "assigned_member_pk", "assigned_at", "created_at"],
      rows.map(([who, house, need, title, details, urgency, status, helper], i) => [churchId, churchId, people[110 + i * 3].id, who, house, pick(["Orlando West", "Pimville", "Alexandra"]), "Johannesburg", need, title, details, urgency, true, status, helper?.id || null, helper ? day(-i - 1) : null, day(-i * 4 - 1)]));
    counts.helpRequests = rows.length;
  }

  if (await has("church_broadcasts")) {
    const sent = [
      ["ALL_MEMBERS", "Sunday: Heritage Day family service", "Wear your traditional attire this Sunday. Service starts at 09:00, braai after church.", 2, 198],
      ["WOMEN", "Women's Conference: Rooted", "Registration is open. Lunch included. Tap to register before Friday.", 6, 104],
      ["PARENTS", "Kids church this Sunday", "Kids check-in opens at 08:40. Please bring your pickup code.", 9, 46],
      ["MISSED_3_WEEKS", "We miss you", "It has been a while. Pastor Sipho would love to see you this Sunday.", 12, 14],
      ["ALL_MEMBERS", "Building fund update", "We have raised R280,400 for the new sanctuary. Thank you for every gift.", 16, 201],
      ["YOUTH", "Youth camp: last places", "Only 20 places left for Youth Camp 2026. Pay the deposit on the form.", 20, 38],
    ];
    await insertMany(t, "church_broadcasts", ["church_id", "organization_id", "segment_key", "title", "body", "status", "audience_count", "sent_count", "failed_count", "created_by", "created_at", "sent_at", "idempotency_key"],
      sent.map(([seg, title, body, ago, n], i) => [churchId, churchId, seg, title, body, "SENT", n, n - (i % 3), i % 3, refilwe.id, day(-ago, 10), day(-ago, 10, 5), `demo-seed-${i}`]));
    if (await has("church_broadcast_saved_audiences")) {
      await insertMany(t, "church_broadcast_saved_audiences", ["church_id", "organization_id", "name", "segment_key", "description", "active", "created_by"], [
        [churchId, churchId, "Parents of kids church", "PARENTS", "Everyone with a child in kids church", true, refilwe.id],
        [churchId, churchId, "Missed three Sundays", "MISSED_3_WEEKS", "Members not seen for three weeks", true, refilwe.id],
        [churchId, churchId, "Young adults", "YOUTH", "18 to 30", true, refilwe.id],
      ]);
    }
    if (await has("church_broadcast_templates")) {
      await insertMany(t, "church_broadcast_templates", ["church_id", "organization_id", "name", "title", "body", "default_segment_key", "active", "created_by"], [
        [churchId, churchId, "Sunday reminder", "See you on Sunday", "Service starts at 09:00. Kids check-in opens at 08:40.", "ALL_MEMBERS", true, refilwe.id],
        [churchId, churchId, "Pledge reminder", "Your building fund pledge", "Thank you for your pledge. Give toward it any time in the app.", "ALL_MEMBERS", true, refilwe.id],
        [churchId, churchId, "Welcome visitor", "Welcome to Demo Church", "It was a joy to have you. Can we pray for you this week?", "FIRST_TIME_VISITORS", true, refilwe.id],
      ]);
    }
    counts.broadcasts = sent.length;
  }

  if (await has("churpay_forms")) {
    const camp = await t.one(
      `insert into churpay_forms (church_id, owner_type, slug, title, description, form_type, status, visibility, currency, amount, deposit_percent, payment_mode, require_payment_proof, fields, settings, starts_at, ends_at, created_by)
       values ($1,'CHURCH','demo-youth-camp-2026','Youth Camp 2026 registration','Three days in the Magaliesberg for grades 8 to 12.','CAMP','PUBLISHED','PRIVATE','ZAR',1200,50,'DEPOSIT',false,$2::jsonb,'{}'::jsonb,$3,$4,$5) returning id`,
      [churchId, JSON.stringify([
        { name: "camper_name", type: "text", label: "Camper name", required: true },
        { name: "grade", type: "select", label: "Grade", options: ["8", "9", "10", "11", "12"], required: true },
        { name: "t_shirt_size", type: "select", label: "T-shirt size", options: ["S", "M", "L", "XL"], required: true },
        { name: "medical_notes", type: "textarea", label: "Medical notes", required: false },
        { name: "consent", type: "checkbox", label: "I consent to the camp rules", required: true },
      ]), day(-20), day(23), nomsa.id]);
    const baptism = await t.one(
      `insert into churpay_forms (church_id, owner_type, slug, title, description, form_type, status, visibility, currency, amount, payment_mode, require_payment_proof, fields, settings, starts_at, ends_at, created_by)
       values ($1,'CHURCH','demo-baptism-class','Baptism class sign-up','Being baptised on Baptism Sunday? Sign up for the class.','REGISTRATION','PUBLISHED','PRIVATE','ZAR',0,'NONE',false,$2::jsonb,'{}'::jsonb,$3,$4,$5) returning id`,
      [churchId, JSON.stringify([
        { name: "full_name", type: "text", label: "Full name", required: true },
        { name: "testimony", type: "textarea", label: "How did you come to faith?", required: false },
      ]), day(-14), day(9), sipho.id]);
    const subs = [];
    for (let i = 0; i < 18; i += 1) {
      const p = people[130 + i * 4];
      const status = i % 6 === 5 ? "PAYMENT_REVIEW" : "CONFIRMED";
      const paid = i % 3 === 0 ? 1200 : 600;
      subs.push([camp.id, p.name, "SUBMITTED" === status ? status : status, JSON.stringify({ camper_name: `${pick(KIDS_F.concat(KIDS_M))} ${p.name.split(" ").slice(1).join(" ")}`, grade: pick(["8", "9", "10", "11", "12"]), t_shirt_size: pick(["S", "M", "L"]), consent: true }),
        "ZAR", paid, status === "CONFIRMED" ? "PAID" : "PROOF_UPLOADED", status === "CONFIRMED" ? "PAYSTACK" : "EFT", `DEMO-FORM-${1000 + i}`, JSON.stringify({ demoSeed: true }), day(-between(1, 18)), status === "CONFIRMED" ? day(-1) : null]);
    }
    for (let i = 0; i < 9; i += 1) {
      const p = people[150 + i * 5];
      subs.push([baptism.id, p.name, "CONFIRMED", JSON.stringify({ full_name: p.name, testimony: "I gave my life to Jesus at the altar call this year." }), "ZAR", 0, "NOT_REQUIRED", null, `DEMO-FORM-${2000 + i}`, JSON.stringify({ demoSeed: true }), day(-between(1, 12)), day(-1)]);
    }
    await insertMany(t, "churpay_form_submissions", ["form_id", "full_name", "status", "answers", "currency", "amount", "payment_status", "payment_method", "receipt_reference", "metadata", "created_at", "confirmed_at"], subs);
    counts.forms = `2 forms, ${subs.length} answers`;
  }

  if (await has("job_adverts")) {
    await insertMany(t, "job_adverts", ["title", "slug", "church_id", "organization_id", "employment_type", "location", "department", "summary", "description", "requirements", "status", "published_at", "expires_at", "created_by"], [
      ["Youth Pastor", "demo-youth-pastor", churchId, churchId, "FULL_TIME", "Soweto", "Ministry", "Lead our youth ministry of 120 teenagers.", "Plan Friday youth, camps and the young adults group with the senior pastor.", "Theology diploma; three years in youth ministry.", "PUBLISHED", day(-10), day(30), sipho.id],
      ["Bookkeeper (part time)", "demo-bookkeeper", churchId, churchId, "PART_TIME", "Soweto", "Finance", "Two days a week in the church office.", "Capture expenses, reconcile the bank statement and prepare the month-end pack.", "Pastel or Xero experience.", "PUBLISHED", day(-4), day(20), lerato.id],
    ]);
    counts.jobs = 2;
  }
  return counts;
}

async function main() {
  const result = await db.tx(async (t) => {
    const church = await findDemoChurch(t);
    const already = await t.one("select count(*)::int as n from members where church_id = $1 and member_id like 'DM-%'", [church.id]);
    let removed = null;
    if (REMOVE || RESET) removed = await removeSeed(t, church.id);
    else if (already.n) throw new Error(`${church.name} is already seeded (${already.n} demo members). Use --reset to refresh it.`);
    const counts = REMOVE ? null : await seedChurch(t, church);
    return { church, removed, counts };
  });
  console.log(`Demo church: ${result.church.name} (${result.church.join_code})`);
  if (result.removed) console.log("removed previous seed:", JSON.stringify(result.removed));
  if (result.counts) console.log("seeded:", JSON.stringify(result.counts));
}

main()
  .catch((err) => {
    console.error(err?.message || err);
    process.exitCode = 1;
  })
  .finally(() => db.close());
