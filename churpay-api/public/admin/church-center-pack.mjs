// Church Center (Planning Center) exports → Churpay migration rows.
// A church moving from Church Center exports three or four CSVs: a People list (with Person ID, household and campus
// columns), Groups members, and Giving donations. This module recognises each file from its headers and turns the
// whole pack into the rows the migration framework already knows (campus, person, profile, child, group,
// group_member, gift_history), so the admin drops the files in and never maps a column by hand.
import { parseCsv } from "/admin/import-format.mjs";

const normal = (x) => String(x || "").toLowerCase().replace(/[_\-./()]/g, " ").replace(/\s+/g, " ").trim();
const slug = (x) => normal(x).replace(/[^a-z0-9]+/g, "-").replace(/^-+|-+$/g, "").slice(0, 60) || "x";

const COLUMNS = {
  people: {
    id: ["person id", "people id", "planning center id", "id"],
    firstName: ["first name", "given name"],
    lastName: ["last name", "surname", "family name"],
    fullName: ["name", "full name"],
    nickname: ["nickname", "goes by"],
    gender: ["gender", "sex"],
    birthdate: ["birthdate", "birthday", "date of birth", "dob"],
    membership: ["membership", "membership status", "membership type"],
    status: ["status", "people status", "person status"],
    email: ["email", "primary email", "home email", "email address", "primary email address"],
    phone: ["mobile phone", "mobile phone number", "mobile", "primary phone", "phone", "phone number", "cell phone", "cellphone", "home phone"],
    householdId: ["household id", "household ids", "primary household id"],
    householdName: ["household name", "household names", "household"],
    householdPrimary: ["household primary contact", "household primary contact id", "primary contact", "primary contact id"],
    campus: ["campus", "campus name", "primary campus"],
    child: ["child", "is child", "child?"],
    grade: ["grade", "school grade"],
    school: ["school", "school name"],
    medical: ["medical notes", "medical", "allergies", "allergy notes"],
    street: ["address street", "home address street", "street", "address line 1", "address"],
    city: ["address city", "home address city", "city"],
    province: ["address state", "home address state", "state", "province"],
    postal: ["address zip", "home address zip", "zip", "postal code", "postcode"],
    createdAt: ["created at", "created"],
  },
  groups: {
    groupId: ["group id"],
    groupName: ["group name", "group"],
    groupType: ["group type", "type"],
    personId: ["person id", "member id", "people id", "id"],
    firstName: ["first name"],
    lastName: ["last name"],
    fullName: ["name", "full name", "member name", "person name"],
    email: ["email", "primary email"],
    phone: ["mobile phone", "phone", "phone number"],
    role: ["role", "membership role", "group role", "member role"],
    joinedAt: ["joined at", "joined", "date joined"],
    leader: ["leader", "group leader", "leaders"],
    description: ["description", "group description"],
  },
  donations: {
    id: ["donation id", "gift id", "id"],
    receivedAt: ["received at", "received", "date received", "donation date", "date", "created at"],
    personId: ["person id", "donor id", "people id"],
    donorName: ["person name", "donor name", "donor", "name", "full name"],
    firstName: ["first name"],
    lastName: ["last name"],
    email: ["email", "donor email", "primary email"],
    fund: ["fund", "fund name", "designation", "designation fund"],
    amount: ["amount", "designation amount", "total", "amount cents"],
    method: ["payment method", "method", "payment type", "source"],
    status: ["payment status", "status"],
    fee: ["fee", "processing fee", "fees"],
    batch: ["batch", "batch name", "batch id"],
    check: ["check number", "cheque number", "reference"],
    campus: ["campus", "campus name"],
    note: ["note", "memo", "notes"],
    refunded: ["refunded", "refund", "refunded at"],
    recurring: ["recurring", "recurring donation", "is recurring"],
  },
  households: {
    id: ["household id", "id"],
    name: ["household name", "name"],
    primary: ["primary contact id", "primary contact", "household primary contact"],
    memberIds: ["member ids", "people ids", "person ids", "members"],
  },
};

function pickColumns(headers, spec) {
  const found = {};
  const byNormal = new Map(headers.map((h) => [normal(h), h]));
  for (const [key, names] of Object.entries(spec)) {
    for (const name of names) {
      if (byNormal.has(name)) { found[key] = byNormal.get(name); break; }
    }
  }
  return found;
}

/** Which Church Center export is this? Judged from the headers alone. */
export function detectExport(headers) {
  const h = new Set(headers.map(normal));
  const has = (...names) => names.some((n) => h.has(n));
  if (has("amount", "designation amount") && has("fund", "fund name", "designation", "received at", "donation id", "payment method")) return "donations";
  if (has("group name", "group id") && has("role", "membership role", "group role", "person id", "member id", "first name")) return "groups";
  if (has("household id", "household name") && !has("first name", "last name", "email", "birthdate") && has("primary contact id", "member ids", "people ids")) return "households";
  if (has("first name", "last name", "name", "full name") && has("email", "primary email", "mobile phone", "phone", "birthdate", "household id", "household name", "person id", "membership")) return "people";
  return null;
}

const MONTHS = { jan: 1, feb: 2, mar: 3, apr: 4, may: 5, jun: 6, jul: 7, aug: 8, sep: 9, sept: 9, oct: 10, nov: 11, dec: 12 };
const pad = (n) => String(n).padStart(2, "0");
function ymd(y, m, d) {
  if (!(m >= 1 && m <= 12 && d >= 1 && d <= 31)) return null;
  return `${y}-${pad(m)}-${pad(d)}`;
}
/** Church Center writes dates as YYYY-MM-DD, ISO timestamps, or US month/day/year. Returns YYYY-MM-DD or null. */
export function parseDate(value, format = "MDY") {
  const v = String(value || "").trim();
  if (!v) return null;
  let m = /^(\d{4})-(\d{2})-(\d{2})/.exec(v);
  if (m) return ymd(+m[1], +m[2], +m[3]);
  m = /^(\d{1,2})[\/.\-](\d{1,2})[\/.\-](\d{2,4})/.exec(v);
  if (m) {
    const a = +m[1], b = +m[2], y = m[3].length === 2 ? 2000 + +m[3] : +m[3];
    const mdy = format !== "DMY" && !(a > 12 && b <= 12);
    return mdy ? ymd(y, a, b) : ymd(y, b, a);
  }
  m = /^([A-Za-z]{3,9})\.? (\d{1,2}),? (\d{4})/.exec(v) || /^(\d{1,2}) ([A-Za-z]{3,9})\.? (\d{4})/.exec(v);
  if (m) {
    const first = /^\d/.test(m[1]);
    const mon = MONTHS[normal(first ? m[2] : m[1]).slice(0, 4)] || MONTHS[normal(first ? m[2] : m[1]).slice(0, 3)];
    return mon ? ymd(+m[3], mon, +(first ? m[1] : m[2])) : null;
  }
  const t = Date.parse(v);
  return Number.isNaN(t) ? null : new Date(t).toISOString().slice(0, 10);
}
/** Timestamp for gift history: keeps the time when the export has one, else midnight UTC of the date. */
export function parseWhen(value, format = "MDY") {
  const v = String(value || "").trim();
  if (/^\d{4}-\d{2}-\d{2}T/.test(v) && !Number.isNaN(Date.parse(v))) return new Date(Date.parse(v)).toISOString();
  const d = parseDate(v, format);
  return d ? d + "T00:00:00.000Z" : null;
}
export function parseAmount(value) {
  const cleaned = String(value || "").replace(/[Rr$€£]|ZAR|USD/g, "").replace(/\s/g, "").replace(/,(?=\d{3}(\D|$))/g, "").replace(/,/g, ".");
  if (!/^-?\d+(\.\d{1,2})?$/.test(cleaned)) return null;
  return Number(cleaned);
}
const truthy = (v) => /^(true|yes|y|1|x|child)$/i.test(String(v || "").trim());
const ageOn = (birth, today = new Date()) => {
  if (!birth) return null;
  const b = new Date(birth + "T00:00:00Z");
  let age = today.getUTCFullYear() - b.getUTCFullYear();
  if (today.getUTCMonth() < b.getUTCMonth() || (today.getUTCMonth() === b.getUTCMonth() && today.getUTCDate() < b.getUTCDate())) age -= 1;
  return age;
};

function rowObject(headers, values) {
  return Object.fromEntries(headers.map((key, i) => [key, values[i] == null ? "" : String(values[i]).trim()]));
}
function personName(src, col) {
  const full = col.fullName ? src[col.fullName] : "";
  const first = col.firstName ? src[col.firstName] : "", last = col.lastName ? src[col.lastName] : "";
  return (full || [first, last].filter(Boolean).join(" ")).trim();
}

function convertPeople(parsed, options, out) {
  const col = pickColumns(parsed.headers, COLUMNS.people);
  const usedHeaders = new Set(Object.values(col));
  if (!col.firstName && !col.fullName) throw new Error("The People export needs a First Name or Name column.");
  if (!col.id) out.warnings.push("The People export has no Person ID column, so email, phone or name is used as the source ID. Include Person ID for a repeatable import.");
  const people = [];
  const households = new Map();
  for (const [index, values] of parsed.rows.entries()) {
    const src = rowObject(parsed.headers, values);
    const name = personName(src, col);
    if (!name) { out.warnings.push(`People row ${index + 2} has no name and was skipped.`); continue; }
    const email = col.email ? src[col.email].toLowerCase() : "";
    const phone = col.phone ? src[col.phone] : "";
    const id = (col.id && src[col.id]) || email || phone || slug(name + " " + (col.birthdate ? src[col.birthdate] : ""));
    const birth = col.birthdate ? parseDate(src[col.birthdate], options.dateFormat) : null;
    const isChild = col.child ? truthy(src[col.child]) : (birth ? ageOn(birth) < 18 : false);
    const householdId = (col.householdId && src[col.householdId]) || (col.householdName && src[col.householdName] ? "hh:" + slug(src[col.householdName]) : "");
    const person = {
      id, name, email, phone, birth, isChild,
      householdId, householdName: col.householdName ? src[col.householdName] : "",
      primaryOf: col.householdPrimary ? src[col.householdPrimary] : "",
      campus: col.campus ? src[col.campus] : "",
      grade: col.grade ? src[col.grade] : "", school: col.school ? src[col.school] : "",
      medical: col.medical ? src[col.medical] : "",
      membership: col.membership ? src[col.membership] : "", status: col.status ? src[col.status] : "",
      gender: col.gender ? src[col.gender] : "", nickname: col.nickname ? src[col.nickname] : "",
      address: [col.street && src[col.street], col.city && src[col.city], col.province && src[col.province], col.postal && src[col.postal]].filter(Boolean).join(", "),
      extra: Object.fromEntries(Object.entries(src).filter(([k, v]) => !usedHeaders.has(k) && v)),
    };
    people.push(person);
    if (householdId) {
      if (!households.has(householdId)) households.set(householdId, { name: person.householdName, members: [] });
      households.get(householdId).members.push(person);
    }
  }
  // the adult who stands for each household: the named primary contact, else the first adult
  const primaryFor = new Map();
  for (const [hid, hh] of households) {
    const adults = hh.members.filter((p) => !p.isChild);
    const named = hh.members.find((p) => p.primaryOf && (p.primaryOf === p.id || normal(p.primaryOf) === normal(p.name) || truthy(p.primaryOf)));
    primaryFor.set(hid, named || adults[0] || null);
  }
  const campuses = new Map();
  for (const p of people) {
    if (p.campus && !campuses.has(slug(p.campus))) campuses.set(slug(p.campus), p.campus);
  }
  for (const [code, name] of campuses) out.push("campus", code, { name, code: code.toUpperCase().slice(0, 24) });
  for (const p of people) {
    const hh = p.householdId ? households.get(p.householdId) : null;
    const primary = p.householdId ? primaryFor.get(p.householdId) : null;
    out.push("person", p.id, {
      fullName: p.name, email: p.email || undefined, phone: p.phone || undefined, dateOfBirth: p.birth || undefined,
      linkExisting: options.linkExisting !== false,
    });
    const customFields = { ...p.extra };
    if (p.membership) customFields.membership = p.membership;
    if (p.status) customFields.status = p.status;
    if (p.gender) customFields.gender = p.gender;
    if (p.nickname) customFields.nickname = p.nickname;
    if (p.address) customFields.address = p.address;
    if (p.school) customFields.school = p.school;
    customFields.source = "Church Center";
    out.push("profile", "profile:" + p.id, {
      personId: p.id,
      householdName: (hh && hh.name) || p.householdName || "",
      householdRole: p.isChild ? "CHILD" : primary && primary.id === p.id ? "PRIMARY" : "ADULT",
      campusId: p.campus ? slug(p.campus) : undefined,
      customFields,
      notes: p.medical ? "Medical: " + p.medical : "",
    });
    if (p.isChild) {
      if (primary && primary.id !== p.id) {
        out.push("child", "child:" + p.id, {
          parentId: primary.id, personId: p.id, name: p.name, dateOfBirth: p.birth || undefined,
          schoolGrade: p.grade || "", medicalNotes: p.medical || "",
          allergyStatus: p.medical ? "RECORDED" : "UNKNOWN", allergyNotes: p.medical || "",
        });
      } else {
        out.warnings.push(`${p.name} is a child with no adult in the household, so no pickup link was made.`);
      }
    }
  }
  out.people = people.length;
  out.households = households.size;
}

function convertGroups(parsed, options, out) {
  const col = pickColumns(parsed.headers, COLUMNS.groups);
  if (!col.groupName && !col.groupId) throw new Error("The Groups export needs a Group Name column.");
  const groups = new Map();
  let skipped = 0;
  for (const [index, values] of parsed.rows.entries()) {
    const src = rowObject(parsed.headers, values);
    const gname = col.groupName ? src[col.groupName] : "";
    const gid = (col.groupId && src[col.groupId]) || (gname ? "g:" + slug(gname) : "");
    if (!gid) { out.warnings.push(`Groups row ${index + 2} has no group and was skipped.`); continue; }
    if (!groups.has(gid)) {
      groups.set(gid, { name: gname || gid, type: col.groupType ? src[col.groupType] : "", description: col.description ? src[col.description] : "", leaderId: "" });
    }
    const pid = (col.personId && src[col.personId]) || (col.email && src[col.email] ? src[col.email].toLowerCase() : "") || (col.phone && src[col.phone]) || "";
    if (!pid) { skipped += 1; continue; }
    const role = col.role ? src[col.role] : "";
    const isLeader = /leader|admin|owner|coordinator/i.test(role) || (col.leader && truthy(src[col.leader]));
    if (isLeader && !groups.get(gid).leaderId) groups.get(gid).leaderId = pid;
    out.push("group_member", gid + ":" + pid, { groupId: gid, personId: pid, role: isLeader ? "LEADER" : "MEMBER", joinedAt: col.joinedAt ? parseDate(src[col.joinedAt], options.dateFormat) : undefined });
  }
  for (const [gid, g] of groups) {
    out.push("group", gid, { name: g.name, description: [g.type, g.description].filter(Boolean).join(" · "), leaderId: g.leaderId || undefined });
  }
  if (skipped) out.warnings.push(`${skipped} group membership row${skipped === 1 ? "" : "s"} had no Person ID, email or phone and were skipped.`);
  out.groups = groups.size;
}

function convertDonations(parsed, options, out) {
  const col = pickColumns(parsed.headers, COLUMNS.donations);
  if (!col.amount) throw new Error("The Giving export needs an Amount column.");
  if (!col.receivedAt) throw new Error("The Giving export needs a Received At or Date column.");
  let total = 0, count = 0, unpaid = 0, refunded = 0, unlinked = 0;
  for (const [index, values] of parsed.rows.entries()) {
    const src = rowObject(parsed.headers, values);
    const amount = parseAmount(src[col.amount]);
    if (amount === null) { out.warnings.push(`Giving row ${index + 2}: amount "${src[col.amount]}" was not understood and was skipped.`); continue; }
    const status = col.status ? src[col.status] : "";
    if (status && !/paid|succe|complete|settled|cleared|received|posted/i.test(status)) { unpaid += 1; continue; }
    const when = parseWhen(src[col.receivedAt], options.dateFormat);
    if (!when) { out.warnings.push(`Giving row ${index + 2}: date "${src[col.receivedAt]}" was not understood and was skipped.`); continue; }
    const pid = col.personId ? src[col.personId] : "";
    if (!pid) unlinked += 1;
    const wasRefunded = col.refunded ? truthy(src[col.refunded]) || /\d/.test(src[col.refunded]) : false;
    if (wasRefunded) refunded += 1;
    const fund = col.fund ? src[col.fund] : "";
    const method = col.method ? src[col.method] : "";
    const batch = col.batch ? src[col.batch] : "";
    const donorName = (col.donorName && src[col.donorName]) || [col.firstName && src[col.firstName], col.lastName && src[col.lastName]].filter(Boolean).join(" ");
    const id = (col.id && src[col.id]) || slug([when, pid || donorName, amount, fund].join(" "));
    out.push("gift_history", id, {
      personId: pid || undefined,
      occurredAt: when,
      amount,
      currency: "ZAR",
      description: [fund || "Giving", method, batch ? "batch " + batch : "", wasRefunded ? "refunded" : ""].filter(Boolean).join(" · "),
      fund, method, status, batch,
      fee: col.fee ? parseAmount(src[col.fee]) : undefined,
      donorName: donorName || undefined,
      donorEmail: col.email ? src[col.email] : undefined,
      campus: col.campus ? src[col.campus] : undefined,
      note: col.note ? src[col.note] : undefined,
      refunded: wasRefunded,
      recurring: col.recurring ? truthy(src[col.recurring]) : undefined,
      sourceFields: src,
    });
    total += wasRefunded ? 0 : amount;
    count += 1;
  }
  if (unpaid) out.warnings.push(`${unpaid} donation${unpaid === 1 ? "" : "s"} that never settled (pending or failed) were left out.`);
  if (unlinked) out.warnings.push(`${unlinked} donation${unlinked === 1 ? "" : "s"} carry no Person ID and will be kept as unlinked history.`);
  if (refunded) out.warnings.push(`${refunded} refunded donation${refunded === 1 ? "" : "s"} are kept and marked refunded; they do not count in the total.`);
  out.gifts = count;
  out.giftTotal = Math.round(total * 100) / 100;
}

function convertHouseholds(parsed, options, out) {
  const col = pickColumns(parsed.headers, COLUMNS.households);
  let n = 0;
  for (const values of parsed.rows) {
    const src = rowObject(parsed.headers, values);
    const id = col.id ? src[col.id] : "";
    if (!id) continue;
    out.householdNames.set(id, { name: col.name ? src[col.name] : "", primary: col.primary ? src[col.primary] : "" });
    n += 1;
  }
  out.warnings.push(`${n} household record${n === 1 ? "" : "s"} read; household names on the People export take precedence.`);
}

/**
 * files: [{ name, text }] — every CSV the church exported. Returns { rows, kinds, summary, warnings }.
 * rows are ordered the way the framework applies them (campus → person → profile → child → group → group_member → history).
 */
export function convertPack(files, options = {}) {
  const opts = { dateFormat: options.dateFormat || "MDY", linkExisting: options.linkExisting !== false };
  const rowsByEntity = { campus: [], person: [], profile: [], child: [], group: [], group_member: [], gift_history: [] };
  const seen = new Set();
  const out = {
    warnings: [], householdNames: new Map(), people: 0, households: 0, groups: 0, gifts: 0, giftTotal: 0,
    push(entity, externalId, data) {
      const key = entity + ":" + externalId;
      if (seen.has(key)) return;
      seen.add(key);
      const clean = Object.fromEntries(Object.entries(data).filter(([, v]) => v !== undefined && v !== ""));
      rowsByEntity[entity].push({ entity, externalId: String(externalId).slice(0, 180), data: clean });
    },
  };
  const kinds = [];
  const parsedFiles = files.map((file) => {
    const parsed = parseCsv(file.text);
    const kind = detectExport(parsed.headers);
    kinds.push({ name: file.name, kind, rows: parsed.rows.length, headers: parsed.headers });
    return { ...file, parsed, kind };
  });
  const order = ["households", "people", "groups", "donations"];
  for (const kind of order) {
    for (const file of parsedFiles.filter((f) => f.kind === kind)) {
      if (kind === "households") convertHouseholds(file.parsed, opts, out);
      if (kind === "people") convertPeople(file.parsed, opts, out);
      if (kind === "groups") convertGroups(file.parsed, opts, out);
      if (kind === "donations") convertDonations(file.parsed, opts, out);
    }
  }
  for (const file of parsedFiles.filter((f) => !f.kind)) {
    out.warnings.push(`${file.name} was not recognised as a People, Groups or Giving export (columns: ${file.parsed.headers.slice(0, 6).join(", ")}…). Use the mapped upload below for it.`);
  }
  const rows = Object.values(rowsByEntity).flat();
  const summary = {
    campus: rowsByEntity.campus.length,
    person: rowsByEntity.person.length,
    profile: rowsByEntity.profile.length,
    child: rowsByEntity.child.length,
    group: rowsByEntity.group.length,
    group_member: rowsByEntity.group_member.length,
    gift_history: rowsByEntity.gift_history.length,
    households: out.households,
    giftTotal: out.giftTotal,
  };
  return { rows, kinds, summary, warnings: out.warnings };
}
