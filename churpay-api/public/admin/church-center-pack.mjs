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
  // Serving teams: one row per person per team (Planning Center Services "Team members", ChurchSuite rotas,
  // Elvanto volunteers, or a church's own spreadsheet). Founder 2026-09-29: positions come across, not just names.
  serving: {
    personId: ["person id", "people id", "member id", "planning center id", "id"],
    firstName: ["first name", "given name"],
    lastName: ["last name", "surname", "family name"],
    fullName: ["name", "full name", "person name", "member name", "volunteer", "volunteer name", "person"],
    email: ["email", "primary email", "email address"],
    phone: ["mobile phone", "mobile", "phone", "phone number", "cell phone", "cellphone"],
    team: ["team", "team name", "ministry", "department", "serving team", "service team", "rota"],
    position: ["position", "position name", "team position", "role", "instrument", "serving role", "job"],
    started: ["start date", "started", "since", "joined", "date joined", "date added", "added at", "started serving"],
    leader: ["team leader", "leader", "is leader", "leads team"],
    status: ["status", "archived", "active"],
  },
  // Service plans: rows carry a service (date, time, name) and either a running-order item or a person scheduled
  // on a team in a position with their answer. Both kinds can sit in one file or in separate files.
  plans: {
    date: ["service date", "plan date", "date", "sort date", "service day"],
    time: ["service time", "time", "start time", "starts at", "start"],
    service: ["service", "service name", "service type", "plan", "plan title", "plan name", "series title", "event"],
    itemTitle: ["item", "item title", "item name", "song", "song title", "element", "segment"],
    itemType: ["item type", "type", "kind", "category"],
    length: ["length", "duration", "minutes", "length minutes", "item length", "mins"],
    order: ["order", "sequence", "item order", "position in plan", "#"],
    key: ["key", "song key"],
    notes: ["notes", "item notes", "description"],
    team: ["team", "team name", "ministry", "department", "serving team"],
    position: ["position", "position name", "team position", "role", "instrument"],
    personId: ["person id", "people id", "member id"],
    firstName: ["first name"],
    lastName: ["last name", "surname"],
    fullName: ["name", "full name", "person name", "person", "volunteer", "scheduled person"],
    email: ["email", "primary email", "email address"],
    phone: ["mobile phone", "mobile", "phone", "phone number"],
    status: ["status", "response", "confirmation", "accepted", "answer"],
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
  const dated = has("service date", "plan date", "date", "sort date", "service day");
  const teamCol = has("team", "team name", "ministry", "department", "serving team", "service team", "rota");
  const positionCol = has("position", "position name", "team position", "role", "instrument", "serving role", "job");
  if (dated && (has("item", "item title", "item name", "song", "song title", "element", "segment") || (teamCol && positionCol))) return "plans";
  if (teamCol && (positionCol || has("first name", "name", "full name", "person name", "volunteer", "email"))) return "serving";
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
    out.indexPerson(person.id, { email, phone, name });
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

const digits = (x) => String(x || "").replace(/\D/g, "").slice(-9);
/** The person a Serving or Plans row means: the People file's person (by ID, email, phone or name), else a new
 *  person row that links to the member already on Churpay with that email or phone. */
function resolvePerson(src, col, out, options, label) {
  const name = personName(src, col);
  const email = col.email ? String(src[col.email] || "").toLowerCase().trim() : "";
  const phone = col.phone ? String(src[col.phone] || "").trim() : "";
  const byId = col.personId ? String(src[col.personId] || "").trim() : "";
  const found = (byId && out.peopleIndex.ids.has(byId) && byId) || (email && out.peopleIndex.email.get(email)) || (phone && out.peopleIndex.phone.get(digits(phone))) || (name && out.peopleIndex.name.get(normal(name)));
  if (found) return found;
  const key = byId || email || phone || (name ? "n:" + slug(name) : "");
  if (!key) return "";
  if (!name && !email && !phone) { out.warnings.push(`${label}: person ${key} is not in the People file and has no name, email or phone.`); return ""; }
  out.push("person", key, { fullName: name || email || phone, email: email || undefined, phone: phone || undefined, linkExisting: options.linkExisting !== false });
  out.indexPerson(key, { email, phone, name });
  return key;
}
const inactive = (v) => /^(archived|inactive|removed|deleted|false|no|0)$/i.test(String(v || "").trim());
function teamRows(out, teamName, positionName) {
  const teamKey = "t:" + slug(teamName);
  out.push("ministry", teamKey, { name: teamName });
  let roleKey = "";
  if (positionName) { roleKey = teamKey + ":r:" + slug(positionName); out.push("ministry_role", roleKey, { ministryId: teamKey, name: positionName }); }
  return { teamKey, roleKey };
}

function convertServing(parsed, options, out) {
  const col = pickColumns(parsed.headers, COLUMNS.serving);
  if (!col.team) throw new Error("The Serving file needs a Team column.");
  let n = 0;
  for (const [index, values] of parsed.rows.entries()) {
    const src = rowObject(parsed.headers, values);
    const team = String(src[col.team] || "").trim();
    if (!team) continue;
    if (col.status && inactive(src[col.status]) && !/^active$/i.test(normal(col.status))) continue;
    const position = col.position ? String(src[col.position] || "").trim() : "";
    const { teamKey, roleKey } = teamRows(out, team, position);
    const personKey = resolvePerson(src, col, out, options, `Serving row ${index + 2}`);
    if (!personKey) continue;
    const leader = (col.leader && truthy(src[col.leader])) || /leader|head|coordinator|captain/i.test(position);
    out.push("volunteer_term", (roleKey || teamKey + ":member") + ":" + personKey, {
      ministryId: teamKey, roleId: roleKey || undefined, personId: personKey,
      startDate: col.started ? parseDate(src[col.started], options.dateFormat) || undefined : undefined,
      leader: leader || undefined,
    });
    n += 1;
  }
  out.serving += n;
}

const itemKind = (type, title, key) => {
  // the file's own item type decides; without one, only clear words in the title (or a song key) do
  const from = (text) => {
    const t = normal(text);
    if (/\b(song|hymn|music|worship song|praise)\b/.test(t)) return "SONG";
    if (/\b(reading|scripture|bible|verse|psalm|psalms)\b/.test(t)) return "READING";
    if (/\b(prayer|pray)\b/.test(t)) return "PRAYER";
    if (/\b(sermon|message|preach|preaching)\b/.test(t)) return "MESSAGE";
    return "";
  };
  if (String(type || "").trim()) return from(type) || "OTHER";
  return from(title) || (key ? "SONG" : "OTHER");
};
const seconds = (v) => {
  const x = String(v || "").trim();
  if (!x) return 300;
  let m = /^(\d+):(\d{2}):(\d{2})$/.exec(x); if (m) return (+m[1]) * 3600 + (+m[2]) * 60 + (+m[3]);
  m = /^(\d+):(\d{2})$/.exec(x); if (m) return (+m[1]) * 60 + (+m[2]);
  m = /^(\d+(?:\.\d+)?)\s*(s|sec|secs|seconds)$/i.exec(x); if (m) return Math.round(+m[1]);
  m = /^(\d+(?:\.\d+)?)/.exec(x); if (m) return Math.round(+m[1] * 60);
  return 300;
};
const clock = (v) => {
  const m = /(\d{1,2})[:h.](\d{2})\s*([ap]\.?m\.?)?/i.exec(String(v || ""));
  if (!m) return "";
  let h = +m[1]; const pm = m[3] && /p/i.test(m[3]); const am = m[3] && /a/i.test(m[3]);
  if (pm && h < 12) h += 12; if (am && h === 12) h = 0;
  return h < 24 && +m[2] < 60 ? `${pad(h)}:${m[2]}` : "";
};

function convertPlans(parsed, options, out) {
  const col = pickColumns(parsed.headers, COLUMNS.plans);
  if (!col.date) throw new Error("The Service plans file needs a Date column.");
  const services = new Map();
  for (const [index, values] of parsed.rows.entries()) {
    const src = rowObject(parsed.headers, values);
    const date = parseDate(src[col.date], options.dateFormat);
    if (!date) { out.warnings.push(`Plans row ${index + 2}: date "${src[col.date]}" was not understood and was skipped.`); continue; }
    const time = clock(col.time ? src[col.time] : src[col.date]);
    const name = (col.service && String(src[col.service] || "").trim()) || "Service";
    const svcKey = `svc:${date}:${time}:${slug(name)}`;
    if (!services.has(svcKey)) services.set(svcKey, { name, date, time, items: [] });
    const svc = services.get(svcKey);
    const title = col.itemTitle ? String(src[col.itemTitle] || "").trim() : "";
    if (title) {
      const key = col.key ? String(src[col.key] || "").trim() : "";
      svc.items.push({
        order: col.order ? Number(String(src[col.order]).replace(/[^\d.]/g, "")) || svc.items.length + 1 : svc.items.length + 1,
        title: title.slice(0, 180), kind: itemKind(col.itemType ? src[col.itemType] : "", title, key),
        durationSeconds: Math.min(14400, seconds(col.length ? src[col.length] : "")), key: key.slice(0, 30), notes: col.notes ? String(src[col.notes] || "").slice(0, 2000) : "",
      });
    }
    const team = col.team ? String(src[col.team] || "").trim() : "";
    if (team) {
      const position = col.position ? String(src[col.position] || "").trim() : "";
      const { teamKey, roleKey } = teamRows(out, team, position);
      const schedKey = `sch:${svcKey}:${slug(team)}`;
      out.push("schedule", schedKey, { ministryId: teamKey, serviceId: svcKey, date, title: `${name} · ${team}` });
      const personKey = resolvePerson(src, col, out, options, `Plans row ${index + 2}`);
      if (personKey) {
        out.push("assignment", `${schedKey}:${personKey}`, { scheduleId: schedKey, personId: personKey, roleId: roleKey || undefined, status: col.status ? String(src[col.status] || "").trim() : undefined });
        out.assignments += 1;
      }
    }
  }
  for (const [svcKey, svc] of services) {
    out.push("service", svcKey, { name: svc.name, date: svc.date, startsAt: svc.time ? `${svc.date}T${svc.time}:00+02:00` : undefined });
    if (svc.items.length) {
      const items = svc.items.sort((a, b) => a.order - b.order).slice(0, 200).map(({ order, ...item }) => item);
      out.push("service_plan", svcKey, { serviceId: svcKey, items });
      out.planItems += items.length;
    }
  }
  out.services += services.size;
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
  const rowsByEntity = { campus: [], person: [], profile: [], child: [], group: [], group_member: [], service: [], service_plan: [], ministry: [], ministry_role: [], volunteer_term: [], schedule: [], assignment: [], gift_history: [] };
  const seen = new Set();
  const out = {
    warnings: [], householdNames: new Map(), households: 0, groups: 0, gifts: 0, giftTotal: 0, serving: 0, services: 0, planItems: 0, assignments: 0,
    people: 0, peopleIndex: { ids: new Set(), email: new Map(), phone: new Map(), name: new Map() },
    indexPerson(key, { email, phone, name } = {}) {
      this.peopleIndex.ids.add(key);
      if (email && !this.peopleIndex.email.has(email)) this.peopleIndex.email.set(email, key);
      if (phone && digits(phone) && !this.peopleIndex.phone.has(digits(phone))) this.peopleIndex.phone.set(digits(phone), key);
      if (name && !this.peopleIndex.name.has(normal(name))) this.peopleIndex.name.set(normal(name), key);
    },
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
  const order = ["households", "people", "groups", "serving", "plans", "donations"];
  for (const kind of order) {
    for (const file of parsedFiles.filter((f) => f.kind === kind)) {
      if (kind === "households") convertHouseholds(file.parsed, opts, out);
      if (kind === "people") convertPeople(file.parsed, opts, out);
      if (kind === "groups") convertGroups(file.parsed, opts, out);
      if (kind === "serving") convertServing(file.parsed, opts, out);
      if (kind === "plans") convertPlans(file.parsed, opts, out);
      if (kind === "donations") convertDonations(file.parsed, opts, out);
    }
  }
  for (const file of parsedFiles.filter((f) => !f.kind)) {
    out.warnings.push(`${file.name} was not recognised as a People, Groups, Serving, Service plans or Giving file (columns: ${file.parsed.headers.slice(0, 6).join(", ")}…). Use the mapped upload below for it.`);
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
    ministry: rowsByEntity.ministry.length,
    ministry_role: rowsByEntity.ministry_role.length,
    volunteer_term: rowsByEntity.volunteer_term.length,
    service: rowsByEntity.service.length,
    service_plan: rowsByEntity.service_plan.length,
    planItems: out.planItems,
    schedule: rowsByEntity.schedule.length,
    assignment: rowsByEntity.assignment.length,
    households: out.households,
    giftTotal: out.giftTotal,
  };
  return { rows, kinds, summary, warnings: out.warnings };
}
