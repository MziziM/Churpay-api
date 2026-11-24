// Church Center (Planning Center) exports → Churpay migration rows.
// A church moving from Church Center exports three or four CSVs: a People list (with Person ID, household and campus
// columns), Groups members, and Giving donations. This module recognises each file from its headers and turns the
// whole pack into the rows the migration framework already knows (campus, person, profile, child, group,
// group_member, gift_history), so the admin drops the files in and never maps a column by hand.
import { parseCsv } from "/admin/import-format.mjs";

const normal = (x) => String(x || "").toLowerCase().replace(/[_\-./()]/g, " ").replace(/\s+/g, " ").trim();
const slug = (x) => normal(x).replace(/[^a-z0-9]+/g, "-").replace(/^-+|-+$/g, "").slice(0, 60) || "x";

// Disciple Soft and other South African apps (founder 2026-11-24: Faith Tabernacle moves from Disciple Soft →
// "please build around disciple soft"). Its exports are not published, so these are the headings such apps use:
// Member No, Surname, Cell Number, Cell Group, Branch, Contribution Type, Receipt No. Any heading not named here
// still comes across, kept on the person's profile.
const MEMBER_NO = ["member no", "member number", "membership no", "membership number", "member id", "member code", "member #", "membership id"];
const PHONES = ["cell number", "cell no", "cellphone number", "cell phone number", "cellphone no", "contact number", "contact no", "mobile number", "mobile no", "telephone", "tel", "whatsapp", "whatsapp number", "phone no"];
const CELL_GROUP = ["cell group", "cell group name", "cell name", "home cell", "home cell group", "life group", "small group", "care group", "fellowship", "fellowship group"];
const COLUMNS = {
  people: {
    id: ["person id", "people id", "planning center id", ...MEMBER_NO, "id"],
    firstName: ["first name", "first names", "firstname", "given name", "given names"],
    lastName: ["last name", "surname", "family name", "lastname"],
    fullName: ["name", "full name", "full names", "member name", "member", "names", "name and surname", "name & surname", "name surname"],
    cellGroup: CELL_GROUP,
    cellLeader: ["cell leader", "cell group leader", "group leader"],
    joined: ["date joined", "join date", "joined", "membership date", "date of joining", "member since"],
    nickname: ["nickname", "goes by"],
    gender: ["gender", "sex"],
    birthdate: ["birthdate", "birthday", "date of birth", "dob", "birth date", "d o b"],
    membership: ["membership", "membership status", "membership type", "member type", "member status", "membership category"],
    status: ["status", "people status", "person status"],
    email: ["email", "primary email", "home email", "email address", "primary email address", "e mail", "e mail address"],
    phone: ["mobile phone", "mobile phone number", "mobile", "primary phone", "phone", "phone number", "cell phone", "cellphone", ...PHONES, "home phone"],
    householdId: ["household id", "household ids", "primary household id", "family id", "family no", "family number"],
    householdName: ["household name", "household names", "household", "family"],
    householdPrimary: ["household primary contact", "household primary contact id", "primary contact", "primary contact id", "family head", "head of family", "head of household"],
    campus: ["campus", "campus name", "primary campus", "branch", "branch name", "assembly", "congregation", "site"],
    child: ["child", "is child", "child?"],
    grade: ["grade", "school grade"],
    school: ["school", "school name"],
    medical: ["medical notes", "medical", "allergies", "allergy notes"],
    street: ["address street", "home address street", "street", "address line 1", "address", "residential address", "home address", "physical address", "street address"],
    suburb: ["suburb", "area", "township"],
    city: ["address city", "home address city", "city", "town"],
    province: ["address state", "home address state", "state", "province"],
    postal: ["address zip", "home address zip", "zip", "postal code", "postcode"],
    createdAt: ["created at", "created"],
  },
  groups: {
    groupId: ["group id"],
    groupName: ["group name", "group", ...CELL_GROUP, "cell"],
    groupType: ["group type", "type"],
    personId: ["person id", "member id", "people id", ...MEMBER_NO, "id"],
    firstName: ["first name", "first names", "firstname"],
    lastName: ["last name", "surname", "lastname"],
    fullName: ["name", "full name", "full names", "member name", "person name", "member", "names"],
    email: ["email", "primary email", "email address"],
    phone: ["mobile phone", "phone", "phone number", "mobile", "cellphone", "cell phone", ...PHONES],
    role: ["role", "membership role", "group role", "member role", "cell role"],
    joinedAt: ["joined at", "joined", "date joined"],
    leader: ["leader", "group leader", "leaders", "cell leader", "cell group leader", "leader name"],
    description: ["description", "group description"],
  },
  donations: {
    id: ["donation id", "gift id", "receipt no", "receipt number", "receipt", "receipt #", "transaction id", "transaction no", "id"],
    receivedAt: ["received at", "received", "date received", "donation date", "date", "date paid", "payment date", "transaction date", "contribution date", "date captured", "giving date", "created at"],
    personId: ["person id", "donor id", "people id", ...MEMBER_NO],
    donorName: ["person name", "donor name", "donor", "name", "full name", "full names", "member name", "member", "contributor", "giver", "names"],
    firstName: ["first name", "first names", "firstname"],
    lastName: ["last name", "surname", "lastname"],
    email: ["email", "donor email", "primary email", "email address"],
    phone: ["mobile phone", "phone", "phone number", "mobile", "cellphone", "cell phone", ...PHONES],
    fund: ["fund", "fund name", "designation", "designation fund", "contribution type", "giving type", "offering type", "contribution", "category", "type", "account", "income type"],
    amount: ["amount", "designation amount", "amount paid", "amount r", "amount zar", "contribution amount", "total amount", "value", "total", "amount cents"],
    method: ["payment method", "method", "payment type", "payment mode", "mode of payment", "mode", "paid by", "paid via", "channel", "source"],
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

/** Which export is this? Judged from the headers alone. */
export function detectExport(headers) {
  const h = new Set(headers.map(normal));
  const has = (...names) => names.some((n) => h.has(n));
  const any = (list) => list.some((n) => h.has(n));
  const P = COLUMNS.people, D = COLUMNS.donations;
  const named = any(P.firstName) || any(P.lastName) || any(P.fullName);
  // a pledge list is promises, not gifts: it must never be read as giving
  if ([...h].some((x) => /\bpledge/.test(x))) return "pledges";
  if (any(D.amount) && (has("fund", "fund name", "designation", "received at", "donation id", "payment method") || any(D.receivedAt) || any(D.id.filter((x) => x !== "id")) || has("contribution type", "giving type", "offering type"))) return "donations";
  if (has("household id", "household name") && !has("first name", "last name", "email", "birthdate") && has("primary contact id", "member ids", "people ids")) return "households";
  // A members list with a Cell Group or Department column is still the members list: it carries the person's own
  // details (two or more of gender, birth date, address, membership, ID number, marital status and the like).
  const personal = [any(P.gender), any(P.birthdate), any(P.street), any(P.membership), any(P.joined), has("id number", "id no", "identity number"), has("marital status"), has("title"), has("occupation"), any(P.email) && any(P.phone)].filter(Boolean).length;
  if (named && personal >= 2) return "people";
  const groupCol = has("group name", "group id", "group", ...CELL_GROUP) || (h.has("cell") && (any(PHONES) || has("phone", "mobile", "cellphone", "mobile phone")));
  if (groupCol && (has("role", "membership role", "group role", "person id", "member id") || named || any(MEMBER_NO))) return "groups";
  const dated = has("service date", "plan date", "date", "sort date", "service day");
  const teamCol = has("team", "team name", "ministry", "department", "serving team", "service team", "rota");
  const positionCol = has("position", "position name", "team position", "role", "instrument", "serving role", "job");
  if (dated && (has("item", "item title", "item name", "song", "song title", "element", "segment") || (teamCol && positionCol))) return "plans";
  if (teamCol && (positionCol || has("first name", "name", "full name", "person name", "volunteer", "email"))) return "serving";
  if (named && (any(P.email) || any(P.phone) || any(P.birthdate) || any(P.householdId) || any(P.householdName) || any(P.id.filter((x) => x !== "id")) || any(P.membership) || any(P.gender))) return "people";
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
  // an Excel sheet keeps a date as a day number (45000 is 2023-03-15)
  if (/^\d{4,5}(\.\d+)?$/.test(v) && +v >= 3654 && +v <= 73050) return new Date(Math.round((Math.floor(+v) - 25569) * 86400000)).toISOString().slice(0, 10);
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
const digits = (x) => String(x || "").replace(/\D/g, "").slice(-9);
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

/** The same person written two ways ("Sipho Dlamini", "Sipho B. Dlamini", "Sipho D")? Judged by the first name. */
export function sameFirstName(a, b) {
  // a title is not a name: "Dr Manyangane Raymond Billa" is "Manyangane Billa"
  const first = (x) => normal(x).split(" ").filter((w) => w && !/^(dr|mr|mrs|ms|miss|mnr|mev|prof|pastor|ps|pst|rev|reverend|bishop|apostle|prophet|prophetess|evangelist|elder|deacon|deaconess|bro|brother|sis|sister|mama|baba)$/.test(w))[0] || "";
  return !!first(a) && first(a) === first(b);
}
function convertPeople(parsed, options, out) {
  const col = pickColumns(parsed.headers, COLUMNS.people);
  // "Name | Surname": the Name column is the first name
  if (col.fullName && col.lastName && !col.firstName && normal(col.fullName) !== "full name" && normal(col.fullName) !== "full names") { col.firstName = col.fullName; delete col.fullName; }
  // A bare "Cell" heading is a phone number in most South African sheets and a cell group in Disciple Soft: the
  // cells themselves say which.
  const bareCell = parsed.headers.find((x) => normal(x) === "cell");
  if (bareCell) {
    const idx = parsed.headers.indexOf(bareCell);
    const filled = parsed.rows.map((r) => String(r[idx] || "").trim()).filter(Boolean);
    const numbers = filled.filter((x) => x.replace(/\D/g, "").length >= 9).length;
    if (filled.length && numbers >= filled.length / 2) { if (!col.phone) col.phone = bareCell; }
    else if (!col.cellGroup) col.cellGroup = bareCell;
  }
  const usedHeaders = new Set(Object.values(col));
  if (!col.firstName && !col.fullName) throw new Error("The People export needs a First Name or Name column.");
  if (!col.id) out.warnings.push("The People export has no Person ID column, so email, phone or name is used as the source ID. Include Person ID for a repeatable import.");
  const people = [];
  const households = new Map();
  const usedIds = new Map();
  let badEmails = 0;
  for (const [index, values] of parsed.rows.entries()) {
    const src = rowObject(parsed.headers, values);
    const name = personName(src, col);
    if (!name) { out.warnings.push(`People row ${index + 2} has no name and was skipped.`); continue; }
    // An email cell may hold "N/A", two addresses, or a typing slip: the first real address in it is used, and
    // anything else is kept as written on the profile. A bad email never stops a person coming across
    // (Faith Tabernacle 2026-11-24: 31 of 106 refused with "Email is invalid").
    const emailWritten = col.email ? src[col.email].trim() : "";
    const email = (/[^\s@,;<>()"']+@[^\s@,;<>()"']+\.[a-z0-9-]{2,}/i.exec(emailWritten) || [""])[0].toLowerCase().replace(/[.]+$/, "");
    const emailNote = emailWritten && emailWritten.toLowerCase() !== email && !/^(n\/?a|none|nil|no|-+|\.+|x+)$/i.test(emailWritten) ? emailWritten : "";
    if (emailWritten && !email) badEmails += 1;
    const phone = col.phone ? src[col.phone] : "";
    // The source ID. Without a member number it falls back to the email or phone, and a family that shares one
    // phone must not become one person (Faith Tabernacle 2026-11-24: 106 members imported, 56 showed).
    let id = (col.id && src[col.id]) || email || phone || slug(name + " " + (col.birthdate ? src[col.birthdate] : ""));
    if (usedIds.has(id) && !sameFirstName(usedIds.get(id), name)) {
      id = slug(name + " " + (col.birthdate ? src[col.birthdate] : ""));
      for (let k = 2; usedIds.has(id) && !sameFirstName(usedIds.get(id), name); k++) id = slug(name) + "-" + k;
    }
    if (!usedIds.has(id)) usedIds.set(id, name);
    const birth = col.birthdate ? parseDate(src[col.birthdate], options.dateFormat) : null;
    const isChild = col.child ? truthy(src[col.child]) : (birth ? ageOn(birth) < 18 : false);
    const householdId = (col.householdId && src[col.householdId]) || (col.householdName && src[col.householdName] ? "hh:" + slug(src[col.householdName]) : "");
    const person = {
      id, name, email, phone, birth, isChild, emailNote,
      householdId, householdName: col.householdName ? src[col.householdName] : "",
      primaryOf: col.householdPrimary ? src[col.householdPrimary] : "",
      campus: col.campus ? src[col.campus] : "",
      grade: col.grade ? src[col.grade] : "", school: col.school ? src[col.school] : "",
      medical: col.medical ? src[col.medical] : "",
      membership: col.membership ? src[col.membership] : "", status: col.status ? src[col.status] : "",
      gender: col.gender ? src[col.gender] : "", nickname: col.nickname ? src[col.nickname] : "",
      cellGroup: col.cellGroup ? src[col.cellGroup] : "", cellLeader: col.cellLeader ? src[col.cellLeader] : "",
      joined: col.joined ? parseDate(src[col.joined], options.dateFormat) || src[col.joined] : "",
      street: col.street ? src[col.street] : "", suburb: col.suburb ? src[col.suburb] : "", city: col.city ? src[col.city] : "", province: col.province ? src[col.province] : "", postal: col.postal ? src[col.postal] : "",
      extra: Object.fromEntries(Object.entries(src).filter(([k, v]) => !usedHeaders.has(k) && v)),
    };
    people.push(person);
    out.indexPerson(person.id, { email, phone, name });
    if (householdId) {
      if (!households.has(householdId)) households.set(householdId, { name: person.householdName, members: [] });
      households.get(householdId).members.push(person);
    }
  }
  // One phone or email, several people (a couple, a parent and children): a sign-in belongs to one person, so the
  // first adult keeps it and the others carry it as a note on their profile. Nobody is merged into somebody else.
  const heldEmail = new Map(), heldPhone = new Map();
  let shared = 0;
  for (const p of [...people.filter((x) => !x.isChild), ...people.filter((x) => x.isChild)]) {
    let counted = false;
    if (p.email) {
      const h = heldEmail.get(p.email);
      if (!h) heldEmail.set(p.email, p);
      else if (!sameFirstName(h.name, p.name)) { p.sharedEmail = p.email; p.email = ""; counted = true; }
    }
    if (p.phone && digits(p.phone)) {
      const h = heldPhone.get(digits(p.phone));
      if (!h) heldPhone.set(digits(p.phone), p);
      else if (!sameFirstName(h.name, p.name)) { p.sharedPhone = p.phone; p.sharedWith = h.name; p.phone = ""; counted = true; }
    }
    if (counted) shared += 1;
  }
  if (badEmails) out.warnings.push(`${badEmails} ${badEmails === 1 ? "person has" : "people have"} no usable email address in the file (blank words like N/A, or a typing slip). They come across without an email.`);
  if (shared) out.warnings.push(`${shared} ${shared === 1 ? "person shares" : "people share"} a phone number or email with someone else in the file. Each sign-in needs its own, so it stays with the first adult and is kept as a note on the others. Everyone comes across.`);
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
    // each part of the address under its own name, so it lands in its own box on the member form
    if (p.street) customFields.address = p.street;
    if (p.suburb) customFields.suburb = p.suburb;
    if (p.city) customFields.city = p.city;
    if (p.province) customFields.province = p.province;
    if (p.postal) customFields["postal code"] = p.postal;
    if (p.school) customFields.school = p.school;
    if (p.joined) customFields.joined = p.joined;
    if (p.sharedPhone) customFields["shared phone"] = p.sharedPhone + (p.sharedWith ? ` (${p.sharedWith})` : "");
    if (p.sharedEmail) customFields["shared email"] = p.sharedEmail;
    if (p.emailNote) customFields["email as written"] = p.emailNote;
    customFields.source = options.sourceName || "Church Center";
    // the member's cell group, from the members list itself
    if (p.cellGroup) {
      const gid = "g:" + slug(p.cellGroup);
      const leads = !!p.cellLeader && (truthy(p.cellLeader) || normal(p.cellLeader) === normal(p.name));
      out.group(gid, { name: p.cellGroup, leaderId: leads ? p.id : "", leaderName: leads || truthy(p.cellLeader) ? "" : p.cellLeader });
      out.push("group_member", gid + ":" + p.id, { groupId: gid, personId: p.id, role: leads ? "LEADER" : "MEMBER" });
    }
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
  let skipped = 0;
  for (const [index, values] of parsed.rows.entries()) {
    const src = rowObject(parsed.headers, values);
    const gname = col.groupName ? src[col.groupName] : "";
    const gid = (col.groupId && src[col.groupId]) || (gname ? "g:" + slug(gname) : "");
    if (!gid) { out.warnings.push(`Groups row ${index + 2} has no group and was skipped.`); continue; }
    const leaderCell = col.leader ? src[col.leader] : "";
    const name = personName(src, col);
    out.group(gid, { name: gname || gid, type: col.groupType ? src[col.groupType] : "", description: col.description ? src[col.description] : "" });
    // the member: by ID, email or phone as before, and by name when that is all the file has
    const pid = (col.personId && src[col.personId]) || (col.email && src[col.email] ? src[col.email].toLowerCase() : "") || (col.phone && src[col.phone]) || "";
    const person = pid && (!name || out.peopleIndex.ids.has(pid)) ? pid : resolvePerson(src, col, out, options, `Groups row ${index + 2}`) || pid;
    const role = col.role ? src[col.role] : "";
    const isLeader = /leader|admin|owner|coordinator/i.test(role) || (!!leaderCell && (truthy(leaderCell) || (!!name && normal(leaderCell) === normal(name))));
    // "Cell Leader" holding somebody else's name names the group's leader
    if (leaderCell && !truthy(leaderCell) && !isLeader) out.group(gid, { leaderName: leaderCell });
    if (!person) { skipped += 1; continue; }
    if (isLeader) out.group(gid, { leaderId: person });
    out.push("group_member", gid + ":" + person, { groupId: gid, personId: person, role: isLeader ? "LEADER" : "MEMBER", joinedAt: col.joinedAt ? parseDate(src[col.joinedAt], options.dateFormat) : undefined });
  }
  if (skipped) out.warnings.push(`${skipped} group membership row${skipped === 1 ? "" : "s"} had no Person ID, email, phone or name and were skipped.`);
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
    const donorName = (col.donorName && src[col.donorName]) || [col.firstName && src[col.firstName], col.lastName && src[col.lastName]].filter(Boolean).join(" ");
    let pid = col.personId ? src[col.personId] : "";
    // no ID on the gift: the giver is found in the People file by email, phone or name
    if (!pid) {
      const email = col.email ? String(src[col.email] || "").toLowerCase().trim() : "";
      const phone = col.phone ? digits(src[col.phone]) : "";
      pid = (email && out.peopleIndex.email.get(email)) || (phone && out.peopleIndex.phone.get(phone)) || (donorName && out.peopleIndex.name.get(normal(donorName))) || "";
    }
    if (!pid) unlinked += 1;
    const wasRefunded = col.refunded ? truthy(src[col.refunded]) || /\d/.test(src[col.refunded]) : false;
    if (wasRefunded) refunded += 1;
    const fund = col.fund ? src[col.fund] : "";
    const method = col.method ? src[col.method] : "";
    const batch = col.batch ? src[col.batch] : "";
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
  if (unlinked) out.warnings.push(`${unlinked} donation${unlinked === 1 ? "" : "s"} could not be tied to a person in the People file and will be kept as unlinked history.`);
  if (refunded) out.warnings.push(`${refunded} refunded donation${refunded === 1 ? "" : "s"} are kept and marked refunded; they do not count in the total.`);
  out.gifts = count;
  out.giftTotal = Math.round(total * 100) / 100;
}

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

/** Every line of a CSV as cells. Excel in South Africa often saves with semicolons, so the first line decides. */
export function csvRows(text) {
  const value = String(text || "").replace(/^\uFEFF/, "");
  const first = value.split(/\r?\n/).find((l) => l.trim()) || "";
  const outside = first.replace(/"[^"]*"/g, "");
  const sep = (outside.match(/;/g) || []).length > (outside.match(/,/g) || []).length ? ";" : (outside.match(/\t/g) || []).length > (outside.match(/,/g) || []).length ? "\t" : ",";
  const rows = []; let row = [], cell = "", quoted = false;
  for (let i = 0; i < value.length; i++) {
    const c = value[i];
    if (quoted) { if (c === '"' && value[i + 1] === '"') { cell += '"'; i++; } else if (c === '"') quoted = false; else cell += c; }
    else if (c === '"' && !cell) quoted = true;
    else if (c === sep) { row.push(cell); cell = ""; }
    else if (c === "\n" || c === "\r") { if (c === "\r" && value[i + 1] === "\n") i++; row.push(cell); if (row.some((x) => x.trim())) rows.push(row); row = []; cell = ""; }
    else cell += c;
  }
  row.push(cell); if (row.some((x) => x.trim())) rows.push(row);
  return rows;
}
/** Rows → { headers, rows, kind }. A report often has its title and date above the headings: the headings are the
 *  first of the top lines this move recognises. Blank or repeated headings are given a name so nothing is lost. */
export function tableOf(allRows) {
  const lines = (allRows || []).map((r) => (r || []).map((x) => (x == null ? "" : String(x).trim())));
  if (!lines.length) throw new Error("This file is empty.");
  let at = 0, kind = detectExport(lines[0]);
  for (let i = 1; !kind && i < Math.min(lines.length, 15); i++) { const k = detectExport(lines[i]); if (k) { kind = k; at = i; } }
  const seen = new Set();
  const headers = lines[at].map((x, i) => { let name = x || `Column ${i + 1}`; let k = 2; while (seen.has(name.toLowerCase())) name = `${x || `Column ${i + 1}`} ${k++}`; seen.add(name.toLowerCase()); return name; });
  const rows = lines.slice(at + 1).filter((r) => r.some(Boolean)).map((r) => headers.map((_, i) => r[i] || ""));
  return { headers, rows, kind };
}

/**
 * files: [{ name, text }] or [{ name, rows }] (an Excel sheet read on the server) — every file the church exported.
 * Returns { rows, kinds, summary, warnings }.
 * rows are ordered the way the framework applies them (campus → person → profile → child → group → group_member → history).
 */
export function convertPack(files, options = {}) {
  const opts = { dateFormat: options.dateFormat || "MDY", linkExisting: options.linkExisting !== false, sourceName: options.sourceName || "Church Center" };
  const rowsByEntity = { campus: [], person: [], profile: [], child: [], group: [], group_member: [], service: [], service_plan: [], ministry: [], ministry_role: [], volunteer_term: [], schedule: [], assignment: [], gift_history: [] };
  const seen = new Set();
  const out = {
    warnings: [], householdNames: new Map(), households: 0, groups: new Map(), gifts: 0, giftTotal: 0, serving: 0, services: 0, planItems: 0, assignments: 0,
    people: 0, peopleIndex: { ids: new Set(), email: new Map(), phone: new Map(), name: new Map() },
    indexPerson(key, { email, phone, name } = {}) {
      this.peopleIndex.ids.add(key);
      if (email && !this.peopleIndex.email.has(email)) this.peopleIndex.email.set(email, key);
      if (phone && digits(phone) && !this.peopleIndex.phone.has(digits(phone))) this.peopleIndex.phone.set(digits(phone), key);
      if (name && !this.peopleIndex.name.has(normal(name))) this.peopleIndex.name.set(normal(name), key);
    },
    // a group met in the Groups file, the members list, or both: later facts fill the gaps, never overwrite
    group(gid, facts = {}) {
      const g = this.groups.get(gid) || { name: "", type: "", description: "", leaderId: "", leaderName: "" };
      for (const [k, v] of Object.entries(facts)) if (v && !g[k]) g[k] = v;
      this.groups.set(gid, g);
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
    const table = tableOf(file.rows || csvRows(file.text));
    const parsed = { headers: table.headers, rows: table.rows };
    const kind = table.kind === "pledges" ? null : table.kind;
    kinds.push({ name: file.name, kind, rows: parsed.rows.length, headers: parsed.headers, pledges: table.kind === "pledges" });
    return { ...file, parsed, kind, pledges: table.kind === "pledges" };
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
  // every group once, with its leader: the member marked as leader, else the person the leader column names
  for (const [gid, g] of out.groups) {
    const leaderId = g.leaderId || (g.leaderName && out.peopleIndex.name.get(normal(g.leaderName))) || "";
    if (g.leaderName && !leaderId) out.warnings.push(`${g.name}: the leader "${g.leaderName}" is not in the People file, so the group comes across without a leader.`);
    out.push("group", gid, { name: g.name || gid, description: [g.type, g.description].filter(Boolean).join(" · "), leaderId: leaderId || undefined });
    if (leaderId) out.push("group_member", gid + ":" + leaderId, { groupId: gid, personId: leaderId, role: "LEADER" });
  }
  for (const file of parsedFiles.filter((f) => f.pledges)) {
    out.warnings.push(`${file.name} is a list of pledges. Pledges are not moved yet; it was left out so that promises are not counted as gifts.`);
  }
  for (const file of parsedFiles.filter((f) => !f.kind && !f.pledges)) {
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
