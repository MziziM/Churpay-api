import { placeRegion, normalizeProvince } from "./sa-regions.js";

// Find churches by area for the CRM (founder 2026-10-16: 'how can add facebook account in crm to get the churches' →
// 'you can build it but … facebook have alot of churches than google maps'). Two sources behind one search:
// Google Maps (Places API, works with a key) and Facebook (Pages Search, only once Meta approves Churpay's app for
// Page Public Metadata Access). A source without its key says so instead of failing.

const GOOGLE_FIELDS = [
  "places.id", "places.displayName", "places.formattedAddress", "places.nationalPhoneNumber", "places.internationalPhoneNumber",
  "places.websiteUri", "places.googleMapsUri", "places.rating", "places.userRatingCount", "places.businessStatus", "places.addressComponents", "nextPageToken",
].join(",");

export function finderConfig(env = process.env) {
  return {
    google: Boolean(String(env.GOOGLE_PLACES_API_KEY || "").trim()),
    facebook: Boolean(String(env.META_PAGES_TOKEN || "").trim()),
  };
}

/** 082 123 4567 from +27 82 123 4567, 0821234567 or (082) 123-4567; anything else as it came. */
export function saPhone(raw) {
  let d = String(raw || "").replace(/\D/g, "");
  if (d.startsWith("27") && d.length === 11) d = `0${d.slice(2)}`;
  return d.length === 10 && d.startsWith("0") ? `${d.slice(0, 3)} ${d.slice(3, 6)} ${d.slice(6)}` : String(raw || "").trim() || null;
}

/** "12 Main Rd, Tembisa, 1632, South Africa" → "12 Main Rd, Tembisa" (the CRM's area; the town is read from it). */
export function areaFromAddress(address) {
  // the postcode first (it can come after the country), then the country
  return String(address || "").replace(/,?\s*\b\d{3,4}\b(?=\s*(,|$))/g, "").replace(/,?\s*South Africa\s*(?=,|$)/i, "").replace(/\s*,\s*$/, "").trim().slice(0, 120) || null;
}

/** A search typed as an area ("Tembisa") becomes a church search; "Rhema Tembisa" is searched as typed. */
export function googleQuery(q) {
  const s = String(q || "").trim();
  return /\b(church|churches|ministr|assembl|tabernacle|chapel|fellowship|cathedral|parish|mission)\w*/i.test(s) ? s : `churches in ${s}`;
}

/** Google's address parts → the CRM's city and province: a known suburb maps to its city (Soweto → Johannesburg). */
export function regionFromGoogle(components) {
  const part = (type) => (Array.isArray(components) ? components : []).find((c) => Array.isArray(c.types) && c.types.includes(type));
  const province = normalizeProvince(part("administrative_area_level_1")?.longText);
  for (const type of ["sublocality_level_1", "sublocality", "locality", "administrative_area_level_2"]) {
    const name = part(type)?.longText; const known = name ? placeRegion(name) : null;
    if (known) return { city: known.city, province: province || known.province };
  }
  return { city: part("locality")?.longText || null, province };
}

// The province and city of an address the town list does not know (founder 2026-10-26: 'in addresses of churches please
// provinces automatically when uploading them'): one Google Maps look-up in South Africa, address parts only. Null when
// there is no key or nothing is found; each address is asked once per process. When Google refuses or is slow it throws
// and nothing is remembered, so the church is asked again later (2026-10-26: unpaid billing refused every look-up).
const regionCache = new Map();
export async function regionByGoogle(textIn, { fetchImpl = fetch, env = process.env, timeoutMs = 5000 } = {}) {
  const key = String(env.GOOGLE_PLACES_API_KEY || "").trim();
  const q = String(textIn || "").replace(/\s+/g, " ").trim().slice(0, 200);
  if (!key || q.length < 3) return null;
  if (regionCache.has(q)) return regionCache.get(q);
  let out = null;
  const ctrl = new AbortController(); const timer = setTimeout(() => ctrl.abort(), timeoutMs);
  const res = await fetchImpl("https://places.googleapis.com/v1/places:searchText", {
      method: "POST", signal: ctrl.signal,
      headers: { "Content-Type": "application/json", "X-Goog-Api-Key": key, "X-Goog-FieldMask": "places.addressComponents" },
      body: JSON.stringify({ textQuery: /south africa/i.test(q) ? q : `${q}, South Africa`, regionCode: "ZA", languageCode: "en", pageSize: 1 }),
  }).finally(() => clearTimeout(timer));
  if (!res.ok) throw new Error(`Google Maps refused the look-up (${res.status})`);
  const data = await res.json().catch(() => ({}));
  const place = (data.places || [])[0] || null;
  const country = (place?.addressComponents || []).find((c) => (c.types || []).includes("country"));
  if (place && (!country || /^(ZA|South Africa)$/i.test(country.shortText || country.longText || ""))) {
    const r = regionFromGoogle(place.addressComponents);
    if (r.province) out = r;
  }
  if (regionCache.size > 2000) regionCache.clear();
  regionCache.set(q, out);
  return out;
}

export async function searchGoogle(q, { pageToken = null, fetchImpl = fetch, env = process.env } = {}) {
  const key = String(env.GOOGLE_PLACES_API_KEY || "").trim();
  if (!key) throw Object.assign(new Error("Google Maps search is not switched on yet: the Places API key is not on the server."), { status: 503 });
  const body = pageToken ? { textQuery: googleQuery(q), pageToken } : { textQuery: googleQuery(q), regionCode: "ZA", languageCode: "en", pageSize: 20 };
  const res = await fetchImpl("https://places.googleapis.com/v1/places:searchText", {
    method: "POST", headers: { "Content-Type": "application/json", "X-Goog-Api-Key": key, "X-Goog-FieldMask": GOOGLE_FIELDS }, body: JSON.stringify(body),
  });
  const data = await res.json().catch(() => ({}));
  if (!res.ok) throw Object.assign(new Error(`Google Maps: ${data.error?.message || res.status}`), { status: 502 });
  const results = (data.places || []).filter((p) => p.businessStatus !== "CLOSED_PERMANENTLY").map((p) => ({
    source: "GOOGLE", sourceId: p.id, name: String(p.displayName?.text || "").trim(), address: p.formattedAddress || null,
    area: areaFromAddress(p.formattedAddress), phone: saPhone(p.nationalPhoneNumber || p.internationalPhoneNumber),
    website: p.websiteUri || null, link: p.websiteUri || p.googleMapsUri || null, mapsLink: p.googleMapsUri || null,
    rating: p.rating || null, ratings: p.userRatingCount || 0, ...regionFromGoogle(p.addressComponents),
  })).filter((r) => r.name);
  return { results, nextPageToken: data.nextPageToken || null };
}

const SA_PLACE = /south africa|gauteng|kwazulu|natal|eastern cape|western cape|northern cape|limpopo|mpumalanga|free state|north west|johannesburg|pretoria|durban|soweto|tembisa/i;

export async function searchFacebook(q, { pageToken = null, fetchImpl = fetch, env = process.env } = {}) {
  const token = String(env.META_PAGES_TOKEN || "").trim();
  if (!token) throw Object.assign(new Error("Facebook search is waiting for Meta to approve Churpay's app (Page Public Metadata Access)."), { status: 503 });
  const url = pageToken || `https://graph.facebook.com/v21.0/pages/search?${new URLSearchParams({
    q: /\bchurch/i.test(q) ? q : `church ${q}`, fields: "id,name,link,location,single_line_address,phone,emails,website,verification_status", limit: "25", access_token: token })}`;
  const res = await fetchImpl(url);
  const data = await res.json().catch(() => ({}));
  if (!res.ok) throw Object.assign(new Error(`Facebook: ${data.error?.message || res.status}`), { status: 502 });
  const results = (data.data || []).map((p) => {
    const address = p.single_line_address || [p.location?.street, p.location?.city].filter(Boolean).join(", ") || null;
    return {
      source: "FACEBOOK", sourceId: p.id, name: String(p.name || "").trim(), address, area: areaFromAddress(address),
      phone: saPhone(p.phone), email: Array.isArray(p.emails) ? p.emails[0] || null : null, website: p.website || null,
      link: p.link || `https://www.facebook.com/${p.id}`, rating: null, ratings: 0,
    };
  }).filter((r) => r.name && (!r.address || SA_PLACE.test(r.address))); // Facebook's search is worldwide: South Africa only
  return { results, nextPageToken: data.paging?.next || null };
}
