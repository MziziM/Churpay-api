/* beta-plans.js — Church Life › Services › Service plans on the admin portal, in the lock language.
   The flow (founder 2026-09-27): pick a service → build the order → put the team on it → publish.
   The list shows every upcoming service with where its plan is; opening one shows the order, the teams and the
   rehearsal, and one Publish sends it out: the pastors app reads the order (/church-life/services/:id/plan) and every
   draft team for the service goes to its people's Serving. Templates and the song library are their own tabs. */
(function () {
  var TOKEN_KEY = 'churpay.admin.token';
  var HORIZON_DAYS = 120;
  var KINDS = [['SONG', 'Song', 'ob-piano', 'new'], ['READING', 'Reading', 'ob-statement', 'ok'], ['PRAYER', 'Prayer', 'ob-pray', 'ok'], ['MESSAGE', 'Message', 'ob-mic', 'ok'], ['TESTIMONY', 'Testimony', 'ob-mic', 'new'], ['OTHER', 'Other', 'ob-cal', 'off']];
  var state = { host: null, ctx: null, tab: 'services', catalog: null, serviceId: '', service: null, plan: null, items: [], teams: [], ministries: [], loading: false, word: null, error: '' };

  function $(s, r) { return (r || document).querySelector(s); }
  function $$(s, r) { return Array.prototype.slice.call((r || document).querySelectorAll(s)); }
  function esc(v) { return String(v == null ? '' : v).replace(/[&<>"]/g, function (c) { return { '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;' }[c]; }); }
  // A person's picture on the plan: the instrument or job of their role (Drums → drum kit, Choir → hymn book), else a person.
  function roleIllo(role) { return (window.ChurpayIllos && window.ChurpayIllos.auto('role', role)) || 'ob-profile'; }
  function svg(id) { return '<svg viewBox="0 0 64 60" aria-hidden="true"><use href="#' + id + '"/></svg>'; }
  function stw(kind, text) { var icon = { ok: 'circle-check-filled', new: 'sparkles', wait: 'clock', late: 'alert-circle', off: 'circle' }[kind] || 'circle'; return '<em class="stw ' + kind + '"><i class="ti ti-' + icon + '"></i>' + esc(text) + '</em>'; }
  function api(path, options) {
    options = options || {};
    var headers = { 'Content-Type': 'application/json' };
    try { var token = localStorage.getItem(TOKEN_KEY); if (token) headers.Authorization = 'Bearer ' + token; } catch (e) {}
    return fetch(path, { method: options.method || 'GET', headers: headers, body: options.body ? JSON.stringify(options.body) : undefined, credentials: 'same-origin' })
      .then(function (res) { return res.text().then(function (text) { var json; try { json = text ? JSON.parse(text) : {}; } catch (e) { json = {}; } if (!res.ok) { var err = new Error(json.error || json.message || ('HTTP ' + res.status)); err.status = res.status; throw err; } return json; }); });
  }
  /* A song is drawn as one of the sprite's instruments, picked from its name so it looks the same everywhere. */
  var MUSIC = ['ob-piano', 'ob-guitar', 'ob-drum', 'ob-mic'];
  function songIllo(key) { var k = String(key || ''), h = 0; for (var i = 0; i < k.length; i++) h = (h * 31 + k.charCodeAt(i)) >>> 0; return MUSIC[h % MUSIC.length]; }
  /* Every picture a service uses, for the picker in the item form. */
  var CHURCH_ILLOS = ['ob-church', 'ob-pray', 'ob-mic', 'ob-piano', 'ob-guitar', 'ob-drum', 'ob-speaker', 'ob-mixer', 'ob-cable', 'ob-lights', 'ob-projector', 'ob-camera', 'ob-laptop', 'ob-statement', 'ob-cert', 'ob-candle', 'ob-bell', 'ob-coins', 'ob-plate', 'ob-gift', 'ob-people', 'ob-child', 'ob-bowl', 'ob-chair', 'ob-cal', 'ob-qr', 'ob-tent', 'ob-globe', 'ob-fridge', 'ob-bus', 'ob-car'];
  /* Like the asset pictures: the item's name decides (Offering gets the coins, Communion the plate); songs without a
     hint get an instrument, anything else its kind's picture. First match wins, so prayer beats worship. */
  var ITEM_ILLOS = [
    [/pray|intercession|blessing|benediction|altar call|ministry time/, 'ob-pray'], [/offering|tithe|giving|offertory|collection/, 'ob-coins'],
    [/communion|lord.?s supper|eucharist|bread and wine/, 'ob-plate'], [/baptis/, 'ob-bowl'], [/candle|advent|vigil/, 'ob-candle'], [/bell|call to worship/, 'ob-bell'],
    [/announce|notice|\bnews\b/, 'ob-speaker'], [/sermon|message|preach|homily|\bword\b|teaching|testimon/, 'ob-mic'],
    [/reading|scripture|bible|psalm|gospel|epistle|lesson/, 'ob-statement'], [/child|kids|dedication|sunday school/, 'ob-child'],
    [/welcome|greet|visitor|newcomer|fellowship/, 'ob-people'], [/mission|outreach|nations/, 'ob-globe'], [/video|stream|clip|photo/, 'ob-camera'],
    [/slide|screen|presentation|projector/, 'ob-projector'], [/lighting|\blights?\b/, 'ob-lights'], [/sound|mixer|audio/, 'ob-mixer'],
    [/tea|refreshment|lunch|meal|braai|food/, 'ob-fridge'], [/gift|birthday|anniversar|celebrat/, 'ob-gift'], [/certificate|graduat|commission|ordination/, 'ob-cert'],
    [/check.?in|register|\bqr\b/, 'ob-qr'], [/park|\bcars?\b/, 'ob-car'], [/transport|\bbus\b/, 'ob-bus'], [/tent|outdoor|crusade|camp/, 'ob-tent'], [/usher|seating/, 'ob-chair'],
    [/choir|solo|vocal|special item/, 'ob-mic'], [/piano|keys|organ|hymn/, 'ob-piano'], [/guitar|acoustic/, 'ob-guitar'], [/drum|percussion|praise/, 'ob-drum'], [/worship/, 'ob-piano']
  ];
  function autoIllo(item) {
    var t = String(item.title || '').toLowerCase();
    for (var i = 0; i < ITEM_ILLOS.length; i++) if (ITEM_ILLOS[i][0].test(t)) return ITEM_ILLOS[i][1];
    return item.kind === 'SONG' ? songIllo(item.songId || t) : kindMeta(item.kind)[2];
  }
  function itemIllo(item) { return item.illoPicked && item.illo ? item.illo : autoIllo(item); }
  function kindMeta(kind) { return KINDS.filter(function (k) { return k[0] === kind; })[0] || KINDS[KINDS.length - 1]; }
  function isoToday() { var d = new Date(); return d.getFullYear() + '-' + String(d.getMonth() + 1).padStart(2, '0') + '-' + String(d.getDate()).padStart(2, '0'); }
  function addDays(iso, n) { var d = new Date(iso + 'T00:00:00'); d.setDate(d.getDate() + n); return d.getFullYear() + '-' + String(d.getMonth() + 1).padStart(2, '0') + '-' + String(d.getDate()).padStart(2, '0'); }
  function dayOf(s) { return String(s.service_date).slice(0, 10); }
  function dayWord(iso) { if (!iso) return ''; var d = new Date(String(iso).slice(0, 10) + 'T00:00:00'); return d.toLocaleDateString('en-ZA', { weekday: 'short', day: 'numeric', month: 'short' }).replace(/,/g, ''); }
  function hhmm(v) { if (!v) return ''; var d = new Date(v); return isNaN(d.getTime()) ? '' : String(d.getHours()).padStart(2, '0') + ':' + String(d.getMinutes()).padStart(2, '0'); }
  function clock(seconds) { var m = Math.floor(seconds / 60), s = seconds % 60; return m + ':' + String(s).padStart(2, '0'); }
  function localInput(v) { if (!v) return ''; var d = new Date(v); if (isNaN(d.getTime())) return ''; return new Date(d - d.getTimezoneOffset() * 60000).toISOString().slice(0, 16); }
  function plural(n, one, many) { return n + ' ' + (n === 1 ? one : many); }
  function plannedSeconds() { return state.items.reduce(function (t, i) { return t + Number(i.durationSeconds || 0); }, 0); }
  /* The time an item starts: the service's clock (08:30, 08:50…) when the service has a start, else minutes in. */
  function startClock(elapsed) {
    var base = state.service && state.service.starts_at ? new Date(state.service.starts_at) : null;
    if (!base || isNaN(base.getTime())) return clock(elapsed);
    return hhmm(new Date(base.getTime() + elapsed * 1000));
  }
  /* Who leads an item, from the team already on this service (founder 2026-10-04: "we dont have [to] add leaders
     manually on service plans, we have selected them already"). An item named like a team (Intercession,
     Announcements, Interlude) is led by that team's person; a song by the worship team's leader. One person on the
     team is them; several, the leader or deputy; otherwise nobody is guessed and the leader stays as typed. */
  function nameWords(v) { return String(v || '').toLowerCase().replace(/[^a-z ]+/g, ' ').split(/\s+/).filter(function (w) { return w.length > 2 && !/^(the|team|ministry|and|for)$/.test(w); }).map(function (w) { return w.replace(/s$/, ''); }); }
  function teamPerson(t, leadOnly) {
    var on = (t.people || []).filter(function (p) { return p.status !== 'DECLINED'; });
    var leads = on.filter(function (p) {
      return /LEADER|DEPUTY/.test(String(p.role_type || '')) || /lead|director/i.test(p.role_name || '') ||
        (state.servingLeaders || []).some(function (x) { return x.team === t.ministry_name && x.name === p.full_name; }); // the team's leader on Serving
    });
    var p = leads.length ? leads[0] : (!leadOnly && on.length === 1 ? on[0] : null);
    return p ? { name: p.full_name, team: t.ministry_name } : null;
  }
  function teamLeaderFor(item) {
    var title = nameWords(item.title), i, t, hit;
    for (i = 0; i < state.teams.length; i++) {
      t = state.teams[i]; var tw = nameWords(t.ministry_name);
      if (tw.length && tw.some(function (w) { return title.indexOf(w) >= 0; }) && (hit = teamPerson(t, false))) return hit;
    }
    if (item.kind === 'SONG' || /praise|worship|song|hymn/i.test(item.title || '')) {
      for (i = 0; i < state.teams.length; i++) { t = state.teams[i]; if (/worship|praise|music|band|choir|vocal/i.test(t.ministry_name || '') && (hit = teamPerson(t, true))) return hit; }
    }
    return null;
  }
  /* Items whose leader came from the team follow the team; an empty leader takes it. True when anything changed. */
  function loadServingLeaders() {
    if (state.servingLeaders) return Promise.resolve();
    return api('/api/admin/serving').then(function (d) {
      state.servingLeaders = [];
      ((d && d.teams) || []).forEach(function (t) { (t.members || []).forEach(function (m) { if (/LEADER|DEPUTY/.test(String(m.role_type || ''))) state.servingLeaders.push({ name: m.name, team: t.name }); }); });
    }).catch(function () { state.servingLeaders = []; });
  }
  function applyTeamLeaders() {
    var changed = false;
    state.items.forEach(function (it) {
      if (it.leader && !it.leaderFromTeam) return;
      var a = teamLeaderFor(it);
      if (a && a.name !== it.leader) { it.leader = a.name; it.leaderFromTeam = true; changed = true; }
      else if (!a && it.leaderFromTeam) { it.leader = ''; it.leaderFromTeam = false; changed = true; }
    });
    return changed;
  }
  function published() { return !!(state.plan && state.plan.published_at); }
  function peopleCount() { return state.teams.reduce(function (t, x) { return t + (x.people || []).filter(function (p) { return p.status !== 'DECLINED'; }).length; }, 0); }

  /* Where a service's plan is: nothing yet, being put together, or out with the team. */
  function planStatus(s) {
    if (s.plan_published_at) return ['ok', 'Published'];
    if (s.item_count || s.team_count) return ['wait', 'Planning'];
    return ['off', 'No plan'];
  }

  /* ---------- render ---------- */
  function tabs() {
    var t = function (key, label, n) { return '<span data-plan-tab="' + key + '"' + (state.tab === key ? ' class="on"' : '') + '>' + label + (n != null ? '<b>' + n + '</b>' : '') + '</span>'; };
    var c = state.catalog || { songs: [], templates: [] };
    return '<div class="tabs" role="tablist" style="margin:0 0 14px">' + t('services', 'Services') + t('templates', 'Templates', c.templates.length) + t('songs', 'Song library', c.songs.length) + '</div>';
  }
  function render() {
    var host = state.host; if (!host) return;
    var body = state.tab === 'templates' ? renderTemplates() : state.tab === 'songs' ? renderSongs() : state.serviceId ? renderService() : renderList();
    host.innerHTML = '<div class="sunset-overview plans">' + tabs() + body + '</div>';
  }

  var SHOW_FIRST = 6;
  function renderList() {
    var today = isoToday(), cap = addDays(today, HORIZON_DAYS);
    var all = state.catalog ? state.catalog.services : [];
    var up = all.filter(function (s) { return dayOf(s) >= today && dayOf(s) <= cap; });
    var past = all.filter(function (s) { return dayOf(s) < today; }).reverse().slice(0, 3);
    // one short line per service: the date as a block, name + counts, the plan's status
    function line(s) {
      var st = planStatus(s), d = new Date(dayOf(s) + 'T00:00:00');
      var meta = [hhmm(s.starts_at) || null, s.item_count ? plural(s.item_count, 'item', 'items') : null, s.team_count ? plural(s.people_count, 'person', 'people') : null].filter(Boolean).join(' · ');
      return '<div class="pl" role="button" tabindex="0" data-plan-open="' + esc(s.id) + '"><span class="pl-d"><b>' + d.getDate() + '</b><em>' + d.toLocaleDateString('en-ZA', { weekday: 'short' }) + '</em></span>' +
        '<span class="pl-n"><b>' + esc(s.service_name) + '</b><small>' + esc(meta || 'nothing planned yet') + '</small></span>' + stw(st[0], st[1]) + '<i class="ti ti-chevron-right pl-go"></i></div>';
    }
    function month(iso) { return new Date(iso + 'T00:00:00').toLocaleDateString('en-ZA', { month: 'long', year: 'numeric' }); }
    // later services are grouped under their month so a long season still reads at a glance
    function grouped(list) {
      var out = '', last = '';
      list.forEach(function (s) { var m = month(dayOf(s)); if (m !== last) { out += '<div class="pl-m">' + esc(m) + '</div>'; last = m; } out += line(s); });
      return out;
    }
    var open = up.filter(function (s) { return !s.plan_published_at; }).length;
    var first = up.slice(0, SHOW_FIRST), rest = up.slice(SHOW_FIRST);
    var body = up.length
      ? '<div class="plan-lines">' + (state.showAll ? grouped(up) : first.map(line).join('')) + '</div>' +
        (rest.length ? '<button type="button" class="pl-more" data-plan-more>' + (state.showAll ? 'Show the next ' + SHOW_FIRST + ' only' : 'Show ' + rest.length + ' more · until ' + esc(dayWord(dayOf(up[up.length - 1])))) + '</button>' : '')
      : '<div class="rows"><div class="quiet">' + svg('ob-cal') + '<span><b>No services scheduled</b><small>Services come from the weekly schedule and the calendar</small></span>' + stw('off', 'Not yet') + '</div></div>';
    var upCard = '<section class="card sunset"><h3>Coming up</h3><div class="sub">' + (up.length ? plural(up.length, 'service', 'services') + (open ? ' · ' + open + ' not published' : ' · all published') : 'Nothing in the next ' + HORIZON_DAYS + ' days') + '</div><div class="ic"><span class="ic-go" data-go-panel="life" data-go-section="Services"><i class="ti ti-arrow-up-right"></i><em class="ic-t">Services</em></span></div>' +
      body + '<p class="tiny pl-how">Open a service → build the order → put the team on it → publish. The team is asked in the app.</p></section>';
    var pastCard = past.length ? '<section class="card sunset"><h3>Recent</h3><div class="sub">Last few services</div><div class="plan-lines">' + past.map(line).join('') + '</div></section>' : '';
    return '<div class="nv-grid hy2" style="grid-template-columns:1.6fr 1fr">' + upCard + '<div style="display:grid;gap:14px;align-content:start">' + pastCard + '</div></div>';
  }

  function renderService() {
    var s = state.service;
    var word = state.error ? stw('late', state.error) : state.word === 'saving' ? stw('wait', 'Saving') : state.word === 'saved' ? stw('ok', 'Saved') : '';
    var total = plannedSeconds(), people = peopleCount();
    var head = '<div class="plan-head"><button type="button" class="chip" data-plan-back><i class="ti ti-arrow-left"></i> All services</button>' +
      '<div class="plan-title"><b>' + esc(s ? s.service_name : 'Service') + '</b><small>' + esc(s ? dayWord(s.service_date) + (hhmm(s.starts_at) ? ' · ' + hhmm(s.starts_at) : '') : '') + '</small></div>' +
      (published() ? stw('ok', 'Published') : stw('wait', 'Not published')) + word + '<span class="sp"></span>' +
      '<button type="button" class="chip" data-plan-print' + (state.items.length ? '' : ' disabled') + '><i class="ti ti-printer"></i> Print order</button>' +
      (published() ? '<button type="button" class="chip" data-plan-unpublish>Unpublish</button>' : '<button type="button" class="chip dark" data-plan-publish' + (state.items.length ? '' : ' disabled title="Add the order first"') + '><i class="ti ti-send"></i> Publish to the team</button>') + '</div>';
    var hasRehearsal = !!(state.plan && state.plan.rehearsal_at);
    var steps = [['Order', state.items.length > 0], ['Team', people > 0], ['Rehearsal', hasRehearsal], ['Publish', published()]];
    var firstOpen = steps.map(function (x) { return x[1]; }).indexOf(false);
    // the four steps are buttons that take you to their part of the plan, not underlined words (founder 2026-10-22: 'even
    // service plan'); done ones carry a tick, the next one to do is dark
    var stepKeys = ['order', 'team', 'rehearsal', 'publish'];
    var stepBar = '<div class="plan-steps" role="group" aria-label="Plan steps">' + steps.map(function (x, i) { return '<button type="button" class="plan-step' + (x[1] ? ' done' : i === firstOpen ? ' now' : '') + '" data-plan-step="' + stepKeys[i] + '">' + (x[1] ? '<i class="ti ti-circle-check-filled"></i>' : '<b>' + (i + 1) + '</b>') + x[0] + '</button>'; }).join('') + '</div>';

    var elapsed = 0;
    var itemRows = state.items.map(function (item, i) {
      var k = kindMeta(item.kind); var start = startClock(elapsed); elapsed += Number(item.durationSeconds || 0);
      var meta = [Math.round(Number(item.durationSeconds || 0) / 60) + ' min', item.leader || null, item.key ? 'key ' + item.key : null, item.arrangement || null].filter(Boolean).join(' · ');
      return '<div data-plan-item="' + i + '">' + svg(itemIllo(item)) + '<span><b><em>' + start + '</em>' + esc(item.title || 'Untitled') + '</b><small>' + esc(meta) + '</small></span>' + stw(k[3], k[1]) +
        '<span class="rw-act"><button type="button" title="Move up" data-plan-up="' + i + '"><i class="ti ti-chevron-up"></i></button><button type="button" title="Move down" data-plan-down="' + i + '"><i class="ti ti-chevron-down"></i></button><button type="button" title="Edit" data-plan-edit="' + i + '"><i class="ti ti-pencil"></i></button><button type="button" title="Remove" data-plan-remove="' + i + '"><i class="ti ti-x"></i></button></span></div>';
    });
    var templates = state.catalog ? state.catalog.templates : [];
    if (!itemRows.length) itemRows.push('<div class="quiet">' + svg('ob-cal') + '<span><b>No running order yet</b><small>' + (templates.length ? 'Start from a template, or add the first item' : 'Add the first item · save it as a template to reuse it') + '</small></span>' + stw('off', 'Not yet') + '</div>');
    var orderCard = '<section class="card sunset" data-plan-card="order"><h3>1 · Running order</h3><div class="sub">' + (total ? plural(state.items.length, 'item', 'items') + ' · ' + Math.round(total / 60) + ' min planned' : 'Nothing planned yet') + '</div>' +
      '<div class="rows">' + (state.loading ? '<div></div><div></div>' : itemRows.join('')) + '</div>' +
      '<div class="plan-foot">' + (templates.length ? '<button type="button" class="chip" data-plan-template-pick><i class="ti ti-copy"></i> ' + (state.items.length ? 'Use a template' : 'Start from a template') + '</button>' : '') +
      '<button type="button" class="chip dark" data-plan-add><i class="ti ti-plus"></i> Add item</button><span class="sp"></span>' +
      '<button type="button" class="chip" data-plan-template-save' + (state.items.length ? '' : ' disabled') + '><i class="ti ti-bookmark"></i> Save as template</button></div></section>';

    var onService = state.teams.map(function (t) { return t.ministry_id; });
    var addable = state.ministries.filter(function (m) { return onService.indexOf(m.id) < 0; });
    var teamRows = state.teams.map(function (t) {
      var ppl = (t.people || []).map(function (p) {
        var st = p.status === 'CONFIRMED' ? ['ok', 'Accepted'] : p.status === 'SERVED' ? ['ok', 'Served'] : p.status === 'DECLINED' ? ['late', 'Can\'t make it'] : t.status === 'PUBLISHED' ? ['wait', 'Asked'] : ['off', 'Not asked yet'];
        var sub = [p.role_name && !/^(member|volunteer)$/i.test(p.role_name) ? p.role_name : null, p.status === 'DECLINED' && p.reason ? '“' + p.reason + '”' : null].filter(Boolean).join(' · ');
        return '<div class="team-person">' + svg(roleIllo(p.role_name)) + '<span><b>' + esc(p.full_name) + '</b>' + (sub ? '<small>' + esc(sub) + '</small>' : '') + '</span>' + stw(st[0], st[1]) + '<span class="rw-act"><button type="button" title="Take off the team" data-plan-person-remove="' + esc(p.id) + '"><i class="ti ti-x"></i></button></span></div>';
      }).join('');
      return '<div class="team">' + '<div class="team-head">' + svg(t.illo || (window.ChurpayIllos ? window.ChurpayIllos.auto('team', t.ministry_name) : 'ob-people')) + '<span><b>' + esc(t.ministry_name) + '</b><small>' + (t.people.length ? plural(t.people.length, 'person', 'people') : 'Nobody on it yet') + '</small></span>' +
        '<button type="button" class="chip" data-plan-person-add="' + esc(t.id) + '"><i class="ti ti-user-plus"></i> Add</button><span class="rw-act"><button type="button" title="Take this team off the service" data-plan-team-remove="' + esc(t.id) + '"><i class="ti ti-x"></i></button></span></div>' + ppl + '</div>';
    }).join('');
    if (!teamRows) teamRows = '<div class="rows"><div class="quiet">' + svg('ob-people') + '<span><b>No team on this service</b><small>' + (state.ministries.length ? 'Add the teams serving, then the people' : 'Set up teams in Church Life › Serving first') + '</small></span>' + stw('off', 'Not yet') + '</div></div>';
    var teamCard = '<section class="card sunset" data-plan-card="team"><h3>2 · Team</h3><div class="sub">' + (people ? plural(people, 'person', 'people') + ' on ' + plural(state.teams.length, 'team', 'teams') + (published() ? ' · asked in the app' : ' · asked when you publish') : 'Who is serving') + '</div><div class="ic"><span class="ic-go" data-go-panel="life" data-go-section="Serving"><i class="ti ti-arrow-up-right"></i><em class="ic-t">Serving</em></span></div>' +
      '<div class="teams">' + teamRows + '</div>' +
      (addable.length ? '<div class="plan-foot"><label class="fld" style="margin:0;flex:1"><select data-plan-team-pick><option value="">Add a team…</option>' + addable.map(function (m) { return '<option value="' + esc(m.id) + '">' + esc(m.name) + '</option>'; }).join('') + '</select></label></div>' : '') + '</section>';

    var rehearsalCard = '<section class="card sunset" data-plan-card="rehearsal"><h3>3 · Rehearsal and notes</h3><div class="sub">The team sees these with the order</div>' +
      '<div class="plan-meta" style="grid-template-columns:1fr"><label class="fld"><span>Rehearsal</span><input type="datetime-local" data-plan-rehearsal value="' + esc(localInput(state.plan && state.plan.rehearsal_at)) + '"></label><label class="fld"><span>Notes for the team</span><input type="text" maxlength="1000" data-plan-notes placeholder="Sound check 08:00, communion after the message" value="' + esc(state.plan && state.plan.notes || '') + '"></label></div></section>';

    var publishCard = '<section class="card sunset" data-plan-card="publish"><h3>4 · Publish</h3><div class="sub">' + (published() ? 'Published ' + dayWord(state.plan.published_at) + ' · changes go out as you save' : 'Nobody sees this plan until you publish') + '</div><div class="rows">' +
      '<div>' + svg('ob-church') + '<span><b>Pastors app</b><small>' + (published() ? 'Shows this order under Services' : 'Shows the order once published') + '</small></span>' + stw(published() ? 'ok' : 'off', published() ? 'Showing' : 'Not yet') + '</div>' +
      '<div>' + svg('ob-people') + '<span><b>The team</b><small>' + (people ? (published() ? 'Asked to accept or decline in Serving' : plural(people, 'person', 'people') + ' will be asked in the app') : 'Nobody on the team yet') + '</small></span>' + stw(published() && people ? 'ok' : 'off', published() && people ? 'Asked' : 'Not yet') + '</div>' +
      '</div>' + (s && s.published === false ? '<p class="tiny">This service is a draft on the Services page, so the pastors app cannot open it yet.</p>' : '') + '</section>';

    return head + stepBar + (state.loading ? '<div class="rows skel"><div></div><div></div><div></div></div>' : '<div class="nv-grid hy2" style="grid-template-columns:1.6fr 1fr">' + orderCard + '<div style="display:grid;gap:14px;align-content:start">' + teamCard + rehearsalCard + publishCard + '</div></div>');
  }

  function renderTemplates() {
    var templates = state.catalog ? state.catalog.templates : [];
    var rows = templates.length ? templates.map(function (t) { var n = (t.items || []).length; var mins = Math.round((t.items || []).reduce(function (a, i) { return a + Number(i.durationSeconds || 0); }, 0) / 60); return '<div>' + svg('ob-cert') + '<span><b>' + esc(t.name) + '</b><small>' + esc(plural(n, 'item', 'items') + ' · ' + mins + ' min · ' + (t.items || []).slice(0, 4).map(function (i) { return i.title; }).join(', ')) + '</small></span><span class="rw-act"><button type="button" title="Delete template" data-plan-template-delete="' + esc(t.id) + '"><i class="ti ti-trash"></i></button></span></div>'; }).join('') :
      '<div class="quiet">' + svg('ob-cert') + '<span><b>No templates yet</b><small>Build an order on a service, then Save as template</small></span>' + stw('off', 'Not yet') + '</div>';
    return '<section class="card sunset"><h3>Templates</h3><div class="sub">Orders you reuse · Sunday celebration, Youth night</div><div class="rows">' + rows + '</div></section>';
  }
  function renderSongs() {
    var songs = state.catalog ? state.catalog.songs : [];
    var rows = songs.length ? songs.map(function (g) { var arr = (g.arrangements || []).map(function (a) { return [a.title, a.key].filter(Boolean).join(' · '); }).filter(Boolean).join(', '); return '<div>' + svg(songIllo(g.id)) + '<span><b>' + esc(g.title) + '</b><small>' + esc([g.author || null, arr || null].filter(Boolean).join(' · ') || 'No arrangement yet') + '</small></span><button type="button" class="chip" data-plan-song-edit="' + esc(g.id) + '">Edit</button></div>'; }).join('') :
      '<div class="quiet">' + svg('ob-guitar') + '<span><b>No songs yet</b><small>Add the songs your worship team sings</small></span>' + stw('off', 'Not yet') + '</div>';
    return '<section class="card sunset"><h3>Song library</h3><div class="sub">Songs, keys and rehearsal links · pick them when you add a song to an order</div><div class="rows">' + rows + '</div><a class="band link" data-plan-song-add>Add a song</a></section>';
  }

  /* ---------- data ---------- */
  function loadCatalog() {
    return api('/api/admin/planning/catalog').then(function (c) { state.catalog = { songs: c.songs || [], templates: c.templates || [], services: c.services || [] }; });
  }
  function openService(serviceId) {
    state.serviceId = serviceId || ''; state.plan = null; state.items = []; state.teams = []; state.service = null; state.error = ''; state.word = null;
    if (!serviceId) { render(); return Promise.resolve(); }
    state.loading = true; render();
    return api('/api/admin/planning/services/' + serviceId).then(function (d) {
      state.service = d.service; state.plan = d.plan || { items: [], version: 0, notes: '', rehearsal_at: null }; state.items = JSON.parse(JSON.stringify(state.plan.items || []));
      state.teams = d.teams || []; state.ministries = d.ministries || [];
      state.loading = false; render();
      // empty leaders filled from the team already chosen
      loadServingLeaders().then(function () { if (state.items.length && applyTeamLeaders()) savePlan(); });
    }).catch(function (err) { state.loading = false; state.error = err.message || 'Could not load the plan'; render(); });
  }
  function backToList() { state.serviceId = ''; state.error = ''; state.word = null; render(); loadCatalog().then(render).catch(function () {}); }
  function savePlan() {
    if (!state.serviceId || !state.plan) return Promise.resolve();
    var rehearsal = $('[data-plan-rehearsal]', state.host), notes = $('[data-plan-notes]', state.host);
    applyTeamLeaders();
    state.items.forEach(function (it) { it.illo = itemIllo(it); it.illoPicked = !!it.illoPicked; });
    var body = { version: state.plan.version, items: state.items, rehearsalAt: rehearsal && rehearsal.value ? new Date(rehearsal.value).toISOString() : null, notes: notes ? notes.value : (state.plan.notes || '') };
    state.word = 'saving'; state.error = ''; render();
    return api('/api/admin/planning/services/' + state.serviceId, { method: 'PUT', body: body }).then(function (d) {
      state.plan = d.plan; state.items = JSON.parse(JSON.stringify(d.plan.items || [])); state.word = 'saved'; render();
    }).catch(function (err) { state.error = err.message || 'Could not save'; state.word = null; render(); if (err.status === 409) openService(state.serviceId); });
  }
  function teamCall(path, method, body) {
    state.error = ''; state.word = 'saving'; render();
    return api('/api/admin/planning/services/' + state.serviceId + path, { method: method, body: body }).then(function (d) { state.teams = d.teams || []; state.word = 'saved'; render(); if (applyTeamLeaders()) savePlan(); })
      .catch(function (err) { state.word = null; state.error = err.message || 'Could not save'; render(); throw err; });
  }

  /* ---------- modals ---------- */
  function closeModal() { var m = document.getElementById('betaPlanModal'); if (m) m.remove(); document.body.classList.remove('print-order'); }
  function modal(title, sub, bodyHtml, footHtml) {
    closeModal();
    var wrap = document.createElement('div'); wrap.className = 'sunset-modal-backdrop'; wrap.id = 'betaPlanModal';
    wrap.innerHTML = '<form class="modal"><div class="mh"><div><b>' + esc(title) + '</b><span>' + esc(sub) + '</span></div><i class="ti ti-x" data-plan-close></i></div>' + bodyHtml + '<div class="cal-error" hidden></div><div class="mf">' + footHtml + '</div></form>';
    document.body.appendChild(wrap);
    wrap.addEventListener('click', function (e) { if (e.target.closest('[data-plan-close]')) closeModal(); /* outside clicks keep the form (founder 2026-09-27) */ });
    return wrap;
  }
  function showError(wrap, err) { var box = $('.cal-error', wrap); if (box) { box.hidden = false; box.textContent = err.message || 'Could not save.'; } }
  function openItemModal(index) {
    var isEdit = index != null; var item = isEdit ? state.items[index] : { title: '', durationSeconds: 300, kind: 'OTHER', resources: [] };
    var songs = state.catalog ? state.catalog.songs : [];
    var wrap = modal(isEdit ? 'Edit item' : 'Add to the running order', isEdit ? item.title : 'Songs, readings, prayers and the message',
      '<label class="fld"><span>Name</span><input name="title" required maxlength="180" placeholder="Opening song, Announcements, Message" value="' + esc(item.title || '') + '"></label>' +
      '<div class="fopts" data-plan-kinds>' + KINDS.map(function (k) { return '<button type="button" class="chip' + (k[0] === (item.kind || 'OTHER') ? ' on' : '') + '" data-kind="' + k[0] + '">' + k[1] + '</button>'; }).join('') + '</div>' +
      '<div class="fld"><span>Picture · follows the name unless you pick one</span><div class="illo-pick" data-plan-illos><button type="button" class="' + (item.illoPicked ? '' : 'on') + '" data-illo="" title="Follow the name">' + svg(autoIllo(item)) + '<em>Auto</em></button>' + CHURCH_ILLOS.map(function (id) { return '<button type="button" class="' + (item.illoPicked && item.illo === id ? 'on' : '') + '" data-illo="' + id + '" title="' + id.slice(3) + '">' + svg(id) + '</button>'; }).join('') + '</div></div>' +
      '<label class="fld half"><span>Minutes</span><input name="minutes" type="number" min="0" max="240" step="1" required value="' + esc(Math.round(Number(item.durationSeconds || 300) / 60)) + '"></label><label class="fld half"><span>Leader</span><input name="leader" maxlength="120" list="planLeaderList" autocomplete="off" placeholder="Pick below or type a name" value="' + esc(item.leader || '') + '"><datalist id="planLeaderList"></datalist></label>' +
      '<div class="fld"><span data-plan-leader-why>Who leads it · the people on this service and the team leaders, or type any member\u2019s name above</span><div class="fopts" data-plan-leaders><em class="tiny">Loading names…</em></div></div>' +
      (songs.length ? '<label class="fld"><span>From the song library</span><select name="songId"><option value="">Not a library song</option>' + songs.map(function (g) { return '<option value="' + esc(g.id) + '"' + (g.id === item.songId ? ' selected' : '') + '>' + esc(g.title) + (g.author ? ' · ' + esc(g.author) : '') + '</option>'; }).join('') + '</select></label>' : '') +
      '<label class="fld half" style="margin-left:0"><span>Key</span><input name="key" maxlength="30" placeholder="G" value="' + esc(item.key || '') + '"></label><label class="fld half"><span>Arrangement</span><input name="arrangement" maxlength="120" placeholder="Standard" value="' + esc(item.arrangement || '') + '"></label>' +
      '<label class="fld"><span>Rehearsal links · one HTTPS link per line</span><textarea name="links" rows="2">' + esc((item.resources || []).map(function (r) { return r.url; }).join('\n')) + '</textarea></label>' +
      '<label class="fld"><span>Notes</span><textarea name="notes" rows="2" maxlength="1000">' + esc(item.notes || '') + '</textarea></label>',
      (isEdit ? '<button type="button" class="btn ghost sm" data-plan-modal-remove>Remove</button><span class="sp"></span>' : '') + '<button type="button" class="btn ghost sm" data-plan-close>Cancel</button><button type="submit" class="chip dark">' + (isEdit ? 'Save item' : 'Add item') + '</button>');
    var form = $('form', wrap);
    wrap.addEventListener('click', function (e) {
      var kb = e.target.closest('[data-kind]'); if (kb) { $$('[data-kind]', wrap).forEach(function (b) { b.classList.toggle('on', b === kb); }); refreshAuto(); paintLeaders(); return; }
      var ib = e.target.closest('[data-illo]'); if (ib) { $$('[data-illo]', wrap).forEach(function (b) { b.classList.toggle('on', b === ib); }); return; }
      if (e.target.closest('[data-plan-modal-remove]')) { state.items.splice(index, 1); closeModal(); savePlan(); }
    });
    var songSel = $('select[name="songId"]', wrap);
    /* Leader from real people (founder 2026-09-29: "why is it not using the leaders name from the team instead of adding
       the names manually or allow it to add from members"): this service's team first (worship people first for a
       song), then every serving team's leaders; typing searches all members. A guest's name can still be typed. */
    function paintLeaders() {
      var box = $('[data-plan-leaders]', wrap); if (!box) return;
      var kb2 = $('[data-kind].on', wrap); var kind = kb2 ? kb2.getAttribute('data-kind') : 'OTHER';
      var seen = {}, list = [];
      function add(name, why, rank) { var k = String(name || '').trim().toLowerCase(); if (!k || seen[k]) return; seen[k] = 1; list.push({ name: String(name).trim(), why: why, rank: rank }); }
      state.teams.forEach(function (t) {
        var worship = /worship|praise|music|band|choir|vocal/i.test(t.ministry_name || '');
        (t.people || []).forEach(function (p) {
          if (p.status === 'DECLINED') return;
          var lead = /LEADER|DEPUTY/.test(String(p.role_type || '')) || /lead|director/i.test(p.role_name || '');
          var role = p.role_name && !/^(member|volunteer)$/i.test(p.role_name) ? p.role_name : t.ministry_name;
          add(p.full_name, role + ' · this service', (kind === 'SONG' && worship ? 0 : 2) + (lead ? 0 : 1));
        });
      });
      (state.servingLeaders || []).forEach(function (x) { add(x.name, 'leads ' + x.team, kind === 'SONG' && /worship|praise|music|band|choir/i.test(x.team) ? 1 : 4); });
      list.sort(function (a, b) { return a.rank - b.rank || a.name.localeCompare(b.name); });
      var current = form.leader.value.trim().toLowerCase();
      box.innerHTML = list.length ? list.slice(0, 12).map(function (x) { return '<button type="button" class="chip' + (x.name.toLowerCase() === current ? ' on' : '') + '" data-leader="' + esc(x.name) + '" title="' + esc(x.why) + '">' + esc(x.name) + ' <small style="opacity:.7">' + esc(x.why) + '</small></button>'; }).join('')
        : '<em class="tiny">Nobody on this service yet. Type a name above to search the members.</em>';
    }
    loadServingLeaders().then(function () { paintLeaders(); fillFromTeam(); });
    wrap.addEventListener('click', function (e) {
      var lb = e.target.closest('[data-leader]'); if (!lb) return;
      form.leader.value = lb.getAttribute('data-leader'); paintLeaders();
    });
    // the leader follows the team on this service: filled as the name is typed, until someone else is picked
    var autoLeader = isEdit && item.leaderFromTeam ? item.leader : '';
    function fillFromTeam() {
      var kb2 = $('[data-kind].on', wrap);
      var a = teamLeaderFor({ title: form.title.value, kind: kb2 ? kb2.getAttribute('data-kind') : 'OTHER' });
      var why = $('[data-plan-leader-why]', wrap);
      if (a && (!form.leader.value.trim() || form.leader.value.trim() === autoLeader)) { form.leader.value = a.name; autoLeader = a.name; paintLeaders(); }
      if (why) why.textContent = a && form.leader.value.trim() === a.name ? 'Leads it · from the ' + a.team + (/\bteam$/i.test(a.team) ? '' : ' team') + ' on this service' : 'Who leads it · the people on this service and the team leaders, or type any member\u2019s name above';
    }
    form.title.addEventListener('input', fillFromTeam);
    wrap.addEventListener('click', function (e) { if (e.target.closest('[data-kind]') || e.target.closest('[data-leader]')) fillFromTeam(); });
    form.leader.addEventListener('input', function () { if (form.leader.value.trim() !== autoLeader) autoLeader = ''; });
    fillFromTeam();
    var leaderTimer = null;
    form.leader.addEventListener('input', function () {
      window.clearTimeout(leaderTimer); var q = form.leader.value.trim();
      leaderTimer = window.setTimeout(function () {
        if (q.length < 2) return;
        api('/api/admin/planning/people?search=' + encodeURIComponent(q)).then(function (d) {
          var dl = $('#planLeaderList', wrap); if (!dl) return;
          dl.innerHTML = (d.people || []).slice(0, 12).map(function (p) { return '<option value="' + esc(p.name || p.fullName || p.full_name) + '"></option>'; }).join('');
        }).catch(function () {});
        paintLeaders();
      }, 220);
    });
    function refreshAuto() {
      var kb2 = $('[data-kind].on', wrap); var a = $('[data-illo=""]', wrap);
      if (a) a.innerHTML = svg(autoIllo({ title: form.title.value, kind: kb2 ? kb2.getAttribute('data-kind') : 'OTHER', songId: songSel && songSel.value || null })) + '<em>Auto</em>';
    }
    form.title.addEventListener('input', refreshAuto);
    if (songSel) songSel.addEventListener('change', function () {
      var g = songs.filter(function (x) { return x.id === songSel.value; })[0]; if (!g) return;
      var first = (g.arrangements || [])[0] || {};
      form.title.value = g.title; if (first.key) form.key.value = first.key; if (first.title) form.arrangement.value = first.title;
      form.links.value = (first.resources || []).map(function (r) { return r.url; }).join('\n');
      $$('[data-kind]', wrap).forEach(function (b) { b.classList.toggle('on', b.getAttribute('data-kind') === 'SONG'); });
      refreshAuto();
    });
    form.addEventListener('submit', function (e) {
      e.preventDefault();
      var kb = $('[data-kind].on', wrap);
      var next = {
        title: form.title.value.trim(), durationSeconds: Math.round(Number(form.minutes.value || 0) * 60), kind: kb ? kb.getAttribute('data-kind') : 'OTHER',
        leader: form.leader.value.trim(), leaderFromTeam: !!autoLeader && form.leader.value.trim() === autoLeader, key: form.key.value.trim(), arrangement: form.arrangement.value.trim(), notes: form.notes.value.trim(),
        songId: songSel && songSel.value ? songSel.value : null,
        testimonyId: item.testimonyId || null, // an approved testimony stays tied to its member's request
        illoPicked: !!($('[data-illo].on', wrap) && $('[data-illo].on', wrap).getAttribute('data-illo')), illo: ($('[data-illo].on', wrap) && $('[data-illo].on', wrap).getAttribute('data-illo')) || null,
        resources: form.links.value.split('\n').map(function (x) { return x.trim(); }).filter(Boolean).map(function (url) { return { label: 'Rehearsal resource', url: url }; })
      };
      if (!next.title) { showError(wrap, new Error('Give the item a name.')); return; }
      if (next.resources.some(function (r) { return !/^https:\/\//i.test(r.url); })) { showError(wrap, new Error('Rehearsal links must start with https://')); return; }
      if (isEdit) state.items[index] = next; else state.items.push(next);
      closeModal(); savePlan();
    });
  }
  function openSongModal(song) {
    var isEdit = !!song; var first = (song && song.arrangements && song.arrangements[0]) || {};
    var wrap = modal(isEdit ? 'Edit song' : 'Add a song', isEdit ? song.title : 'The worship team sees the key and the rehearsal links',
      '<label class="fld"><span>Song title</span><input name="title" required maxlength="180" value="' + esc(song ? song.title : '') + '"></label>' +
      '<label class="fld half"><span>Author</span><input name="author" maxlength="180" value="' + esc(song ? song.author || '' : '') + '"></label><label class="fld half"><span>Licence or permission reference</span><input name="license" maxlength="180" value="' + esc(song ? song.license_reference || song.licenseReference || '' : '') + '"></label>' +
      '<label class="fld half"><span>Arrangement</span><input name="arrangement" maxlength="120" value="' + esc(first.title || 'Standard') + '"></label><label class="fld half"><span>Key</span><input name="key" maxlength="30" value="' + esc(first.key || '') + '"></label>' +
      '<label class="fld"><span>Rehearsal links · one HTTPS link per line</span><textarea name="links" rows="2">' + esc((first.resources || []).map(function (r) { return r.url; }).join('\n')) + '</textarea></label>',
      '<button type="button" class="btn ghost sm" data-plan-close>Cancel</button><button type="submit" class="chip dark">' + (isEdit ? 'Save song' : 'Add song') + '</button>');
    var form = $('form', wrap);
    form.addEventListener('submit', function (e) {
      e.preventDefault();
      var links = form.links.value.split('\n').map(function (x) { return x.trim(); }).filter(Boolean);
      if (links.some(function (u) { return !/^https:\/\//i.test(u); })) { showError(wrap, new Error('Rehearsal links must start with https://')); return; }
      var body = { title: form.title.value.trim(), author: form.author.value.trim(), licenseReference: form.license.value.trim(), arrangements: [{ title: form.arrangement.value.trim() || 'Standard', key: form.key.value.trim(), resources: links.map(function (url) { return { url: url, label: 'Rehearsal' }; }) }] };
      if (isEdit) body.version = song.version;
      var btn = $('button[type="submit"]', wrap); if (btn) btn.disabled = true;
      api(isEdit ? '/api/admin/planning/songs/' + song.id : '/api/admin/planning/songs', { method: isEdit ? 'PUT' : 'POST', body: body })
        .then(function () { closeModal(); return loadCatalog().then(render); })
        .catch(function (err) { if (btn) btn.disabled = false; showError(wrap, err); });
    });
  }
  function openTemplateSave() {
    var wrap = modal('Save as template', 'Reuse this running order for other services', '<label class="fld"><span>Template name</span><input name="name" required maxlength="180" placeholder="Sunday celebration, Youth night"></label>',
      '<button type="button" class="btn ghost sm" data-plan-close>Cancel</button><button type="submit" class="chip dark">Save template</button>');
    var form = $('form', wrap);
    form.addEventListener('submit', function (e) {
      e.preventDefault(); var btn = $('button[type="submit"]', wrap); if (btn) btn.disabled = true;
      api('/api/admin/planning/templates', { method: 'POST', body: { name: form.name.value.trim(), items: state.items, notes: state.plan && state.plan.notes || '' } })
        .then(function () { closeModal(); return loadCatalog().then(render); })
        .catch(function (err) { if (btn) btn.disabled = false; showError(wrap, err); });
    });
  }
  /* A template either becomes the order or goes after it — never stacked without asking. */
  function openTemplatePick() {
    var templates = state.catalog ? state.catalog.templates : [];
    var has = state.items.length > 0;
    var wrap = modal(has ? 'Use a template' : 'Start from a template', has ? 'This service already has ' + plural(state.items.length, 'item', 'items') : 'Its items become this service\'s order',
      '<label class="fld"><span>Template</span><select name="tpl">' + templates.map(function (t) { return '<option value="' + esc(t.id) + '">' + esc(t.name) + ' · ' + plural((t.items || []).length, 'item', 'items') + '</option>'; }).join('') + '</select></label>' +
      (has ? '<div class="fopts" data-plan-mode><button type="button" class="chip on" data-mode="replace">Replace the order</button><button type="button" class="chip" data-mode="append">Add after it</button></div>' : ''),
      '<button type="button" class="btn ghost sm" data-plan-close>Cancel</button><button type="submit" class="chip dark">Use template</button>');
    wrap.addEventListener('click', function (e) { var mb = e.target.closest('[data-mode]'); if (mb) $$('[data-mode]', wrap).forEach(function (b) { b.classList.toggle('on', b === mb); }); });
    $('form', wrap).addEventListener('submit', function (e) {
      e.preventDefault();
      var id = $('select[name="tpl"]', wrap).value; var tpl = templates.filter(function (x) { return x.id === id; })[0]; if (!tpl) return;
      var mode = $('[data-mode].on', wrap); var copy = JSON.parse(JSON.stringify(tpl.items || []));
      state.items = mode && mode.getAttribute('data-mode') === 'append' ? state.items.concat(copy) : copy;
      closeModal(); savePlan();
    });
  }
  function openPersonAdd(scheduleId) {
    var team = state.teams.filter(function (t) { return t.id === scheduleId; })[0]; if (!team) return;
    var ministry = state.ministries.filter(function (m) { return m.id === team.ministry_id; })[0] || { volunteers: [] };
    var on = (team.people || []).map(function (p) { return p.member_pk; });
    var vols = (ministry.volunteers || []).filter(function (v) { return on.indexOf(v.memberPk) < 0; });
    function pickRow(p) { return '<div class="act" role="button" tabindex="0" data-pick="' + esc(p.memberPk) + '" data-role="' + esc(p.roleId || '') + '">' + svg(roleIllo(p.role)) + '<span><b>' + esc(p.name) + '</b>' + (p.role && !/^(member|volunteer)$/i.test(p.role) ? '<small>' + esc(p.role) + '</small>' : '') + '</span><i class="ti ti-plus"></i></div>'; }
    var wrap = modal('Add to ' + team.ministry_name, 'They are asked in the app ' + (team.status === 'PUBLISHED' ? 'now' : 'when you publish'),
      (vols.length ? '<div class="sub" style="margin:0 0 6px">From ' + esc(team.ministry_name) + '</div><div class="rows" style="margin-top:0">' + vols.map(pickRow).join('') + '</div>' : '') +
      '<label class="fld" style="margin-top:12px"><span>Someone else · search by name</span><input name="q" autocomplete="off" placeholder="Type two letters"></label><div class="rows" data-plan-search></div>',
      '<button type="button" class="btn ghost sm" data-plan-close>Done</button>');
    var timer = null;
    $('input[name="q"]', wrap).addEventListener('input', function (e) {
      var q = e.target.value.trim(); window.clearTimeout(timer);
      timer = window.setTimeout(function () {
        if (q.length < 2) { $('[data-plan-search]', wrap).innerHTML = ''; return; }
        api('/api/admin/planning/people?search=' + encodeURIComponent(q)).then(function (d) { $('[data-plan-search]', wrap).innerHTML = (d.people || []).filter(function (p) { return on.indexOf(p.memberPk) < 0; }).map(pickRow).join('') || '<p class="tiny">Nobody by that name</p>'; }).catch(function (err) { showError(wrap, err); });
      }, 250);
    });
    $('form', wrap).addEventListener('submit', function (e) { e.preventDefault(); });
    wrap.addEventListener('click', function (e) {
      var b = e.target.closest('[data-pick]'); if (!b || b.classList.contains('done')) return;
      b.classList.add('done'); b.style.opacity = '.5';
      teamCall('/teams/' + scheduleId + '/people', 'POST', { memberPk: b.getAttribute('data-pick'), ministryRoleId: b.getAttribute('data-role') || null })
        .then(function () { on.push(b.getAttribute('data-pick')); var i = $('i.ti', b); if (i) i.className = 'ti ti-check'; })
        .catch(function (err) { b.classList.remove('done'); b.style.opacity = ''; showError(wrap, err); });
    });
  }
  function openPublish() {
    var people = peopleCount(), draftTeams = state.teams.filter(function (t) { return t.status !== 'PUBLISHED'; }).length;
    var wrap = modal('Publish this plan', state.service ? state.service.service_name + ' · ' + dayWord(state.service.service_date) : '',
      '<div class="sunset-overview plans"><div class="rows">' +
      '<div>' + svg('ob-church') + '<span><b>The pastors app shows the order</b><small>' + plural(state.items.length, 'item', 'items') + ' · ' + Math.round(plannedSeconds() / 60) + ' min</small></span><span></span></div>' +
      '<div>' + svg('ob-people') + '<span><b>' + (people ? plural(people, 'person', 'people') + (draftTeams ? (people === 1 ? ' is' : ' are') + ' asked to serve' : ' on the team') : 'No team yet') + '</b><small>' + (people ? (draftTeams ? 'They get a notice and accept or decline in Serving' : 'Already asked') : 'You can add the team later · they are asked as you add them') + '</small></span><span></span></div>' +
      '</div><p class="tiny">After publishing, changes you save go straight out. Unpublish hides the order again.</p></div>',
      '<button type="button" class="btn ghost sm" data-plan-close>Cancel</button><button type="submit" class="chip dark"><i class="ti ti-send"></i> Publish</button>');
    $('form', wrap).addEventListener('submit', function (e) {
      e.preventDefault(); var btn = $('button[type="submit"]', wrap); if (btn) btn.disabled = true;
      setPublished(true).then(closeModal).catch(function (err) { if (btn) btn.disabled = false; showError(wrap, err); });
    });
  }
  function setPublished(on) {
    return api('/api/admin/planning/services/' + state.serviceId + '/publish', { method: 'POST', body: { publish: on } })
      .then(function () { return openService(state.serviceId); });
  }
  /* The printed order (founder 2026-10-04, from a printout): the service's own clock (08:30, 08:50…) instead of
     minutes in, the church on top, the leader once, no type labels (a plan's "Message" or "Reading" on Interlude
     or Announcements only confused it), and who serves on each team under its own heading. */
  function openPrint() {
    var s = state.service; var elapsed = 0;
    var rows = state.items.map(function (item) {
      var start = startClock(elapsed); elapsed += Number(item.durationSeconds || 0);
      var leader = item.leader && String(item.title || '').toLowerCase().indexOf(String(item.leader).toLowerCase()) < 0 ? item.leader : null;
      return '<div>' + svg(itemIllo(item)) + '<span><b><em>' + start + '</em>' + esc(item.title) + '</b><small>' + esc([Math.round(Number(item.durationSeconds || 0) / 60) + ' min', leader, item.key ? 'key ' + item.key : null, item.arrangement, item.notes].filter(Boolean).join(' · ')) + '</small></span></div>';
    }).join('');
    var serving = function (t) { return t.people.filter(function (p) { return p.status !== 'DECLINED'; }); };
    var teams = state.teams.filter(function (t) { return serving(t).length; });
    var team = teams.length ? '<h4 class="plan-print-team">Serving on this service</h4>' + teams.map(function (t) { return '<p class="tiny"><b>' + esc(t.ministry_name) + '</b> · ' + esc(serving(t).map(function (p) { return p.full_name; }).join(', ')) + '</p>'; }).join('') : '';
    var total = plannedSeconds(); var mins = Math.round(total / 60);
    var length = mins >= 60 ? Math.floor(mins / 60) + ' h' + (mins % 60 ? ' ' + (mins % 60) + ' min' : '') : mins + ' min';
    var when = s ? [dayWord(s.service_date), hhmm(s.starts_at) ? hhmm(s.starts_at) + (total ? ' – ' + startClock(total) : '') : null, length].filter(Boolean).join(' · ') : '';
    var church = (state.ctx && state.ctx.profile && state.ctx.profile.churchName) || '';
    // the church's own logo heads the printed order (founder 2026-11-18: 'churches use their logos on documents')
    var logo = (window.ChurpayPrintDoc && window.ChurpayPrintDoc.logoUrl) || '';
    var head = '<div class="plan-print-head">' + (logo ? '<img src="' + esc(logo) + '" alt="" style="height:36px;width:auto;max-width:160px;object-fit:contain;justify-self:start;margin-bottom:6px">' : '') + (church ? '<small>' + esc(church) + '</small>' : '') + '<b>' + esc(s ? s.service_name : 'Running order') + '</b><span>' + esc(when) + '</span></div>';
    var wrap = modal(s ? s.service_name : 'Running order', when, '<div class="sunset-overview plans plan-print">' + head + '<div class="rows">' + rows + '</div>' + team + (state.plan && state.plan.notes ? '<p class="tiny">' + esc(state.plan.notes) + '</p>' : '') + '</div>',
      '<button type="button" class="btn ghost sm" data-plan-close>Close</button><button type="button" class="chip dark" data-plan-do-print><i class="ti ti-printer"></i> Print</button>');
    wrap.addEventListener('click', function (e) { if (e.target.closest('[data-plan-do-print]')) { var was = document.title; document.title = (s ? s.service_name + ' ' + dayWord(s.service_date) : 'Running order'); document.body.classList.add('print-order'); window.print(); window.setTimeout(function () { document.body.classList.remove('print-order'); document.title = was; }, 500); } });
  }

  /* ---------- events ---------- */
  function bind(host) {
    if (host.getAttribute('data-plans-bound')) return;
    host.setAttribute('data-plans-bound', '1');
    host.addEventListener('change', function (e) {
      if (e.target.matches('[data-plan-rehearsal], [data-plan-notes]')) { savePlan(); return; }
      if (e.target.matches('[data-plan-team-pick]') && e.target.value) { teamCall('/teams', 'POST', { ministryId: e.target.value }).catch(function () {}); }
    });
    host.addEventListener('keydown', function (e) { var r = e.target.closest && e.target.closest('[data-plan-open]'); if (r && (e.key === 'Enter' || e.key === ' ')) { e.preventDefault(); openService(r.getAttribute('data-plan-open')); } });
    host.addEventListener('click', function (e) {
      var t = e.target;
      var b;
      if (t.closest('[data-plan-more]')) { state.showAll = !state.showAll; render(); return; }
      if ((b = t.closest('[data-plan-tab]'))) { state.tab = b.getAttribute('data-plan-tab'); render(); return; }
      if ((b = t.closest('[data-plan-open]'))) { openService(b.getAttribute('data-plan-open')); return; }
      if (t.closest('[data-plan-back]')) { backToList(); return; }
      var stepBtn = t.closest('[data-plan-step]'); if (stepBtn) { var card = host.querySelector('[data-plan-card="' + stepBtn.getAttribute('data-plan-step') + '"]'); if (card) { card.scrollIntoView({ block: 'start' }); var f = card.querySelector('input, select, textarea, button'); if (f) window.setTimeout(function () { try { f.focus({ preventScroll: true }); } catch (_e) {} }, 350); } return; }
      if (t.closest('[data-plan-add]')) { openItemModal(null); return; }
      if (t.closest('[data-plan-print]')) { openPrint(); return; }
      if (t.closest('[data-plan-publish]')) { openPublish(); return; }
      if (t.closest('[data-plan-unpublish]')) { setPublished(false).catch(function (err) { state.error = err.message; render(); }); return; }
      if (t.closest('[data-plan-template-save]')) { openTemplateSave(); return; }
      if (t.closest('[data-plan-template-pick]')) { openTemplatePick(); return; }
      if ((b = t.closest('[data-plan-template-delete]'))) { var tid = b.getAttribute('data-plan-template-delete'); var tp = (state.catalog.templates || []).filter(function (x) { return x.id === tid; })[0]; if (tp && window.confirm('Delete the template "' + tp.name + '"? Services that used it keep their order.')) api('/api/admin/planning/templates/' + tid, { method: 'DELETE' }).then(loadCatalog).then(render).catch(function (err) { window.alert(err.message); }); return; }
      if (t.closest('[data-plan-song-add]')) { openSongModal(null); return; }
      if ((b = t.closest('[data-plan-song-edit]'))) { var g = (state.catalog.songs || []).filter(function (x) { return x.id === b.getAttribute('data-plan-song-edit'); })[0]; if (g) openSongModal(g); return; }
      if ((b = t.closest('[data-plan-person-add]'))) { openPersonAdd(b.getAttribute('data-plan-person-add')); return; }
      if ((b = t.closest('[data-plan-person-remove]'))) { teamCall('/people/' + b.getAttribute('data-plan-person-remove'), 'DELETE').catch(function () {}); return; }
      if ((b = t.closest('[data-plan-team-remove]'))) { var tm = state.teams.filter(function (x) { return x.id === b.getAttribute('data-plan-team-remove'); })[0]; if (tm && (!tm.people.length || window.confirm('Take ' + tm.ministry_name + ' off this service? Its ' + plural(tm.people.length, 'person', 'people') + ' come off too.'))) teamCall('/teams/' + tm.id, 'DELETE').catch(function () {}); return; }
      if ((b = t.closest('[data-plan-edit]'))) { openItemModal(Number(b.getAttribute('data-plan-edit'))); return; }
      if ((b = t.closest('[data-plan-remove]'))) { state.items.splice(Number(b.getAttribute('data-plan-remove')), 1); savePlan(); return; }
      if ((b = t.closest('[data-plan-up]'))) { var i = Number(b.getAttribute('data-plan-up')); if (i > 0) { var tmp = state.items[i - 1]; state.items[i - 1] = state.items[i]; state.items[i] = tmp; savePlan(); } return; }
      if ((b = t.closest('[data-plan-down]'))) { var j = Number(b.getAttribute('data-plan-down')); if (j < state.items.length - 1) { var tmp2 = state.items[j + 1]; state.items[j + 1] = state.items[j]; state.items[j] = tmp2; savePlan(); } return; }
    });
  }

  function render_(host, ctx) {
    state.host = host; state.ctx = ctx || {};
    host.innerHTML = '<div class="sunset-overview plans"><div class="rows skel"><div></div><div></div><div></div></div></div>';
    bind(host);
    // Serving's "Find someone" / "Put people on this service" opens that service straight away.
    if (window.ChurpayPlanOpen) { state.serviceId = window.ChurpayPlanOpen; state.tab = 'services'; window.ChurpayPlanOpen = ''; }
    loadCatalog().then(function () {
      if (state.serviceId && state.catalog.services.some(function (s) { return s.id === state.serviceId; })) return openService(state.serviceId);
      state.serviceId = ''; render();
    }).catch(function (err) { state.error = err.message || 'Could not load service plans'; state.catalog = { songs: [], templates: [], services: [] }; render(); });
  }
  window.ChurpaySunsetPlans = { render: render_ };
})();
