// Live projects and events from the Churpay API at build time. Real records only; the sample JSON is used solely
// when the API cannot be reached while building, and pages say so.
import projectSamples from '../data/projects.json';
import eventSamples from '../data/events.json';

export const API = import.meta.env.PUBLIC_API_BASE || 'https://api.churpay.com';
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

/** Which illustration fits a project or event, from its words. */
export function artFor(text) {
  const t = String(text || '').toLowerCase();
  if (/roof|build|sanctuary|hall|renovat|plant|church/.test(t)) return { art: /roof|renovat/.test(t) ? 'ob-roof' : 'ob-church', vb: /roof|renovat/.test(t) ? '0 0 80 76' : '0 0 64 60' };
  if (/feed|food|meal|soup|kitchen|bowl/.test(t)) return { art: 'ob-bowl', vb: '0 0 80 76' };
  if (/camp|youth|retreat|tent|conference/.test(t)) return { art: 'ob-tent', vb: '0 0 80 76' };
  if (/shirt|merch|shop|hoodie/.test(t)) return { art: 'ob-shirt', vb: '0 0 80 76' };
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
      href: e.id ? `${API}/church-life/events/${encodeURIComponent(e.id)}` : '/events',
      sample: false,
    };
  }).filter((e) => e.startsAt);
  return { events, live: true };
}
