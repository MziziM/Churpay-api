// Live data from the Churpay API at build time. Real records only; the sample JSON is used solely when the API
// cannot be reached while building, and pages say so. Numbers that matter (stats, church list) are refreshed
// again in the browser by the components that show them.
import projectSamples from '../data/projects.json';
import eventSamples from '../data/events.json';
import statsSamples from '../data/stats.json';
import churchSamples from '../data/churches.json';
import legalFallback from '../data/legal.json';

export const API = import.meta.env.PUBLIC_API_BASE || 'https://api.churpay.com';

/** Churpay's WhatsApp line, the number the previous site published. One home so no page carries a placeholder. */
export const WHATSAPP_NUMBER = '+27 60 870 6840';
export function whatsapp(text) {
  return 'https://wa.me/27608706840' + (text ? '?text=' + encodeURIComponent(text) : '');
}
const TINTS = ['pale2', 'sky', 'pale', 'page'];

async function get(path, ms = 8000) {
  const controller = new AbortController();
  const timer = setTimeout(() => controller.abort(), ms);
  try {
    const res = await fetch(`${API}${path}`, { signal: controller.signal, headers: { Accept: 'application/json' } });
    if (!res.ok) return null;
    return await res.json();
  } catch {
    return null;
  } finally {
    clearTimeout(timer);
  }
}

const num = (v) => { const n = Number(v); return Number.isFinite(n) ? n : 0; };
const clip = (s, n) => { const t = String(s || '').replace(/\s+/g, ' ').trim(); return t.length > n ? t.slice(0, n - 1).replace(/\s\S*$/, '') + '…' : t; };
export const money = (n) => 'R' + Math.round(num(n)).toLocaleString('en-ZA').replace(/,/g, ' ');

/** Which illustration fits a project or event, from its words. */
export function artFor(text) {
  const t = String(text || '').toLowerCase();
  if (/roof|build|sanctuary|hall|renovat|plant|church/.test(t)) return { art: /roof|renovat/.test(t) ? 'ob-roof' : 'ob-church', vb: /roof|renovat/.test(t) ? '0 0 80 76' : '0 0 64 60' };
  if (/feed|food|meal|soup|kitchen|bowl/.test(t)) return { art: 'ob-bowl', vb: '0 0 80 76' };
  if (/camp|youth|retreat|tent|conference/.test(t)) return { art: 'ob-tent', vb: '0 0 80 76' };
  if (/shirt|merch|shop|hoodie|cap|bag/.test(t)) return { art: 'ob-shirt', vb: '0 0 80 76' };
  if (/mission|outreach|world|global/.test(t)) return { art: 'ob-globe', vb: '0 0 64 60' };
  if (/breakfast|women|men|people|fellowship|cell|group|marriage/.test(t)) return { art: 'ob-people', vb: '0 0 64 60' };
  if (/service|sunday|worship|prayer|night|vigil/.test(t)) return { art: 'ob-cal', vb: '0 0 64 60' };
  if (/gift|christmas|hamper|welfare/.test(t)) return { art: 'ob-gift', vb: '0 0 64 60' };
  return { art: 'ob-coins', vb: '0 0 64 60' };
}

export function projectHref(p) {
  if (!p.joinCode || !p.slug) return '/projects';
  const q = new URLSearchParams();
  if (p.fundCode) q.set('fund', p.fundCode);
  q.set('project', p.slug);
  q.set('story', '1');
  return `${API}/g/${encodeURIComponent(p.joinCode)}?${q.toString()}`;
}

export async function loadProjects() {
  const json = await get('/api/public/projects');
  if (!json || !Array.isArray(json.projects)) {
    return { projects: projectSamples.map((p, i) => ({ ...p, href: '/projects', sample: true, tint: p.tint || TINTS[i % TINTS.length] })), live: false };
  }
  const projects = json.projects.map((p, i) => {
    const raised = num(p.raisedAmount), target = num(p.targetAmount) || null, givers = num(p.giverCount);
    const { art, vb } = artFor(`${p.title} ${p.fundName || ''} ${p.summary || ''}`);
    return {
      id: p.id, slug: p.slug, art, vb, tint: TINTS[i % TINTS.length],
      title: p.title, church: p.churchName || 'Church', town: '',
      summary: clip(p.summary || p.story, 150), raised, target, givers,
      endsAt: p.endsAt || null,
      status: target ? (raised >= target ? 'FUNDED' : 'RAISING') : 'OPEN',
      progressLabel: p.progressLabel || '',
      photo: (p.coverImageUrl || (Array.isArray(p.imageUrls) && p.imageUrls.length))
        ? `${API}/api/public/projects/${encodeURIComponent(p.id)}/cover-image`
        : '',
      href: projectHref({ joinCode: p.joinCode, slug: p.slug, fundCode: p.fundCode }),
      sample: false,
    };
  });
  return { projects, live: true };
}

export async function loadEvents() {
  const json = await get('/api/public/church-life/events?limit=40');
  if (!json || !Array.isArray(json.events)) {
    return { events: eventSamples.map((e, i) => ({ ...e, href: '/events', sample: true, tint: e.tint || TINTS[i % TINTS.length] })), live: false };
  }
  const events = json.events.map((e, i) => {
    const title = e.title || e.name || 'Event';
    const price = num(e.ticketPrice ?? e.price ?? e.ticket_price);
    const ticketed = e.ticketed === true || e.hasTickets === true || price > 0;
    const { art, vb } = artFor(`${title} ${e.summary || e.description || ''}`);
    return {
      id: e.id, slug: e.slug || e.id, art, vb, tint: TINTS[i % TINTS.length],
      title, church: e.churchName || e.church || 'Church',
      venue: e.venue || e.location || e.locationName || '',
      startsAt: e.startsAt || e.startAt || e.starts_at || e.date || null,
      endsAt: e.endsAt || e.ends_at || null,
      price, ticketed,
      summary: clip(e.summary || e.description, 150),
      photo: (e.posterUrl || e.posterDataUrl || e.posterImageUrl)
        ? `${API}/api/public/church-life/events/${encodeURIComponent(e.id)}/poster-image`
        : '',
      href: e.id ? `${API}/church-life/events/${encodeURIComponent(e.id)}` : '/events',
      sample: false,
    };
  }).filter((e) => e.startsAt);
  return { events, live: true };
}

/** Platform numbers for the home page: giving processed, members, attendance. */
export async function loadStats() {
  const json = await get('/api/public/platform-stats');
  const rows = json && Array.isArray(json.stats) ? json.stats : null;
  if (!rows) return { stats: statsSamples, live: false, generatedAt: '' };
  return { stats: rows.map((s) => ({ key: s.key, label: s.label, value: s.value })), live: true, generatedAt: json.generatedAt || '' };
}

/** A church's initials for when it has not uploaded a logo: "The Great Commission…" → GC. */
export function churchInitials(name) {
  const words = String(name || '').replace(/^(the|a)\s+/i, '').split(/\s+/).filter((w) => /[a-z0-9]/i.test(w));
  const letters = words.slice(0, 2).map((w) => w[0]);
  return (letters.join('') || 'C').toUpperCase();
}

/** Where a church is, how to reach it and its next service (founder 2026-09-29: the directory offered only Give).
 *  Shared by the page build and the browser refresh so both draw the same card. */
export function churchVisit(c) {
  const where = [c.street, c.city].filter(Boolean).join(', ');
  const place = [c.name, c.street, c.city, c.province].filter(Boolean).join(', ');
  let next = '';
  if (c.nextServiceDate) {
    const d = new Date(`${c.nextServiceDate}T12:00:00`);
    const day = Number.isNaN(d.getTime()) ? '' : d.toLocaleDateString('en-ZA', { weekday: 'short', day: 'numeric', month: 'short' }).replace(/,/g, '');
    next = [day, c.nextServiceTime, c.nextServiceName].filter(Boolean).join(' · ');
  }
  return {
    where,
    next,
    phone: c.phone || '',
    email: c.email || '',
    directions: where ? `https://www.google.com/maps/dir/?api=1&destination=${encodeURIComponent(place)}` : '',
  };
}

/** Churches on Churpay, newest first. Churches without a logo are included and shown by their initials. */
export async function loadChurches({ limit = 24, offset = 0, q = '' } = {}) {
  const params = new URLSearchParams({ limit: String(limit), offset: String(offset) });
  if (q) params.set('q', q);
  const json = await get(`/api/public/churches?${params.toString()}`);
  const rows = json && Array.isArray(json.churches) ? json.churches : null;
  if (!rows) return { churches: churchSamples.map((c) => ({ ...c, initials: churchInitials(c.name) })), live: false, total: churchSamples.length };
  return {
    churches: rows.map((c) => ({
      id: c.id,
      name: c.name,
      joinCode: c.joinCode || '',
      initials: churchInitials(c.name),
      logo: c.hasLogo ? `${API}/api/public/churches/${encodeURIComponent(c.id)}/logo` : '',
      href: c.joinCode ? `${API}/g/${encodeURIComponent(c.joinCode)}` : '/give',
      ...churchVisit(c),
    })),
    live: true,
    total: Number(json?.meta?.count || rows.length),
  };
}

/** Fundraising shop items across churches; Buy opens the church's give page with the item. */
export async function loadShop() {
  const json = await get('/api/public/fundraising-shop/items?limit=60');
  const rows = json && Array.isArray(json.items) ? json.items : null;
  if (!rows) return { items: [], live: false };
  const items = rows.map((it, i) => {
    const join = it.churchJoinCode || it.joinCode || '';
    const { art, vb } = artFor(`${it.name} ${it.description || ''} shop`);
    return {
      id: it.id, name: it.name, description: clip(it.description, 140), price: num(it.price), church: it.churchName || 'Church', fund: it.fundName || '',
      collectNote: it.collectNote || '', impactNote: it.impactNote || '', soldCount: num(it.soldCount), tint: TINTS[i % TINTS.length], art, vb,
      photo: it.photoUrl || (Array.isArray(it.photoUrls) && it.photoUrls[0]) ? `${API}/api/public/fundraising-shop/items/${encodeURIComponent(it.id)}/photo` : '',
      href: join ? `${API}/g/${encodeURIComponent(join)}?shop=1&item=${encodeURIComponent(it.id)}` : '/shop',
    };
  });
  return { items, live: true };
}

/** Legal documents from the API, with the last published text as a fallback. */
export async function loadLegal(key) {
  const json = await get(`/api/public/legal-documents/${encodeURIComponent(key)}`);
  const doc = json && json.data;
  const titles = { terms: 'Terms and Conditions', privacy: 'Privacy Policy', 'acceptable-use': 'Acceptable Use Policy' };
  if (doc && doc.body) return { title: doc.title || titles[key], body: String(doc.body), live: true };
  return { title: titles[key] || 'Policy', body: legalFallback[key] || '', live: false };
}

/** Plain policy text → paragraphs and bullet lists. */
export function legalBlocks(body) {
  const lines = String(body || '').replace(/\r/g, '').split('\n');
  const blocks = []; let list = null;
  for (const raw of lines) {
    const line = raw.trim();
    if (!line) { list = null; continue; }
    if (/^[-•]\s+/.test(line)) { if (!list) { list = { type: 'ul', items: [] }; blocks.push(list); } list.items.push(line.replace(/^[-•]\s+/, '')); continue; }
    list = null;
    if (/^last updated/i.test(line)) blocks.push({ type: 'meta', text: line });
    else if (line.length < 60 && !/[.:]$/.test(line) && /^[A-Z]/.test(line) && line.split(' ').length <= 6) blocks.push({ type: 'h', text: line });
    else blocks.push({ type: 'p', text: line });
  }
  return blocks;
}
