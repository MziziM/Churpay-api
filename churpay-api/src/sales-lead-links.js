// Leads from Facebook page links (founder 2026-10-16). Facebook does not let a server read a page without signing in,
// so the link itself gives the lead: the address is tidied, the church's name is read from the page address, and the
// rep fills the rest by pasting the page's Intro text (read in the CRM, sales-crm.js).

/** A Facebook or website address, tidied so the same page is the same link: https, no tracking, no trailing slash. */
export function normalizeLink(raw) {
  let s = String(raw || "").trim().replace(/[)\].,;]+$/, "");
  if (!s) return null;
  if (!/^https?:\/\//i.test(s)) s = `https://${s}`;
  let u;
  try { u = new URL(s); } catch { return null; }
  if (!/\./.test(u.hostname)) return null;
  const host = u.hostname.toLowerCase().replace(/^(www|m|web|mobile|business)\./, "");
  if (host === "facebook.com" || host === "fb.com" || host === "fb.me") {
    const id = u.pathname === "/profile.php" ? u.searchParams.get("id") : null;
    const path = u.pathname.replace(/\/+$/, "").replace(/^\/(pg|pages\/category\/[^/]+)\//i, "/");
    if (id) return `https://www.facebook.com/profile.php?id=${encodeURIComponent(id)}`;
    if (!path || path === "/") return null;
    // /pages/Name/123, /people/Name/123, /groups/name and /share/abc keep their second part; a page is /Name
    const keep = /^\/(pages|people)\//i.test(path) ? 4 : /^\/(groups|share|p)\//i.test(path) ? 3 : 2;
    return `https://www.facebook.com${path.split("/").slice(0, keep).join("/")}`;
  }
  return `https://${u.hostname.toLowerCase()}${u.pathname.replace(/\/+$/, "")}`;
}

const SMALL = new Set(["of", "the", "and", "in", "for", "at", "de", "la"]);
/** "RhemaBibleChurchNorth" → "Rhema Bible Church North"; a numbered profile has no name to read. */
export function nameFromLink(link) {
  let u;
  try { u = new URL(link); } catch { return null; }
  if (u.pathname === "/profile.php") return null;
  const parts = u.pathname.split("/").filter(Boolean);
  // /pages/Grace-Family-Church/12345 keeps its name in the middle; a website uses its host name
  // a share link (/share/abc) says nothing about the church until it is opened
  if (/facebook\.com$/.test(u.hostname) && /^(share|p|sharer|watch|events|photo)$/i.test(parts[0] || "")) return null;
  let slug = /facebook\.com$/.test(u.hostname) ? (/^(pages|people|groups)$/i.test(parts[0]) ? parts[1] : parts[0]) : u.hostname.replace(/^www\./, "").split(".")[0];
  if (!slug) return null;
  slug = decodeURIComponent(slug).replace(/-\d{6,}$/, "");
  const words = slug
    .replace(/([a-z])([A-Z])/g, "$1 $2")
    .replace(/([A-Z]+)([A-Z][a-z])/g, "$1 $2")
    .replace(/([a-zA-Z])(\d)/g, "$1 $2")
    .replace(/[._\-+]+/g, " ")
    .trim().split(/\s+/).filter(Boolean);
  if (!words.length || words.join("").length < 3) return null;
  return words.map((w, i) => (i && SMALL.has(w.toLowerCase()) ? w.toLowerCase() : /^[A-Z0-9]+$/.test(w) && w.length <= 4 ? w : w.charAt(0).toUpperCase() + w.slice(1).toLowerCase())).join(" ").slice(0, 160);
}

/** Every link in pasted text, tidied, each once. */
export function linksFromText(text) {
  const found = String(text || "").match(/(?:https?:\/\/)?(?:[\w-]+\.)*(?:facebook\.com|fb\.com|fb\.me)\/[^\s<>"']+|https?:\/\/[^\s<>"']+/gi) || [];
  const out = [];
  for (const raw of found) { const l = normalizeLink(raw); if (l && !out.includes(l)) out.push(l); }
  return out;
}
