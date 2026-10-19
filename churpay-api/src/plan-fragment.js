// Plans shown as portal pages (founder 2026-10-19: 'i dont like the way share raise, launch and social open is not our
// ui/ux'). The plan documents (brand/documents/*.src.html) are built from the portal's own pieces inside a copy of the
// portal's frame (rail, top tabs, hero). For the portal page only the content is sent: from the plan's guide card to
// its last section, without the frame and the scripts. The whole document is kept for printing.
export function planParts(html) {
  const doc = String(html || "");
  const start = doc.indexOf('<section class="card beta-guide"');
  const end = doc.indexOf("<script>", start);
  const content = start >= 0 && end > start ? doc.slice(start, end).trim() : "";
  const text = (re) => (re.exec(doc)?.[1] || "").replace(/<[^>]+>/g, "").replace(/\s+/g, " ").trim();
  return { content, title: text(/<div class="greet sun"><div><h1>([\s\S]*?)<\/h1>/), sub: text(/<div class="greet sun"><div><h1>[\s\S]*?<\/h1><p>([\s\S]*?)<\/p>/) };
}
/** the route's answer: the page content, or (?print=1) the whole document */
export function planResponse(html, req) {
  return req.query?.print ? { html } : planParts(html);
}
