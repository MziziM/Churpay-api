/* beta-calendar.js — Church Life › Calendar on the admin portal (lock language: cards, rows, status words).
   The church adds the year's activities; SERVICE activities create services through the API; Sundays and
   other weekly service times are "given" (they come from the weekly service schedule). */
(function () {
  var TOKEN_KEY = 'churpay.admin.token';
  var KINDS = [['SERVICE', 'Service', 'ob-church'], ['EVENT', 'Event', 'ob-tent'], ['MEETING', 'Meeting', 'ob-people'], ['OUTREACH', 'Outreach', 'ob-globe'], ['CAMP', 'Camp or trip', 'ob-tent'], ['CONFERENCE', 'Conference', 'ob-cert'], ['HOLIDAY', 'Holiday', 'ob-cal'], ['OTHER', 'Other', 'ob-more']];
  var MONTHS = ['January', 'February', 'March', 'April', 'May', 'June', 'July', 'August', 'September', 'October', 'November', 'December'];
  var state = { year: new Date().getFullYear(), data: null, loading: false, error: '', period: null };
  /* The period chip on the top bar (Home) and this page look at the same range; default is this week. */
  function isoLocal(d) { return d.getFullYear() + '-' + String(d.getMonth() + 1).padStart(2, '0') + '-' + String(d.getDate()).padStart(2, '0'); }
  function defaultPeriod() { var s = new Date(); s.setDate(s.getDate() - ((s.getDay() + 6) % 7)); var e = new Date(s); e.setDate(s.getDate() + 6); return { from: isoLocal(s), to: isoLocal(e), key: 'week', label: 'This week' }; }
  function activePeriod() { return state.period || (window.BETA_PERIOD && window.BETA_PERIOD.from ? window.BETA_PERIOD : null) || defaultPeriod(); }
  function inPeriod(it) { var p = activePeriod(); var d = String(it.date || '').slice(0, 10); return d >= p.from && d <= p.to; }
  function monthInPeriod(m) { var p = activePeriod(); var mm = String(m + 1).padStart(2, '0'); return (state.year + '-' + mm + '-01') <= p.to && (state.year + '-' + mm + '-31') >= p.from; }
  function calendarChanged() { try { document.dispatchEvent(new CustomEvent('beta:calendar-changed')); } catch (e) {} }

  function $(s, r) { return (r || document).querySelector(s); }
  function esc(v) { return String(v == null ? '' : v).replace(/[&<>"]/g, function (c) { return { '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;' }[c]; }); }
  function svg(id) { return '<svg viewBox="0 0 64 60" aria-hidden="true"><use href="#' + id + '"/></svg>'; }
  function stw(kind, text) { var icon = { ok: 'circle-check-filled', new: 'sparkles', wait: 'clock', late: 'alert-circle', off: 'circle' }[kind] || 'circle'; return '<em class="stw ' + kind + '"><i class="ti ti-' + icon + '"></i>' + esc(text) + '</em>'; }
  function api(path, options) {
    options = options || {};
    var headers = { 'Content-Type': 'application/json' };
    try { var token = localStorage.getItem(TOKEN_KEY); if (token) headers.Authorization = 'Bearer ' + token; } catch (e) {}
    return fetch(path, { method: options.method || 'GET', headers: headers, body: options.body ? JSON.stringify(options.body) : undefined, credentials: 'same-origin' })
      .then(function (res) { return res.text().then(function (text) { var json; try { json = text ? JSON.parse(text) : {}; } catch (e) { json = {}; } if (!res.ok) { var err = new Error(json.error || json.message || ('HTTP ' + res.status)); err.status = res.status; throw err; } return json; }); });
  }
  function kindMeta(kind) { return KINDS.filter(function (k) { return k[0] === kind; })[0] || KINDS[KINDS.length - 1]; }
  function dayLabel(iso) { var d = new Date(iso + 'T00:00:00'); return d.toLocaleDateString('en-ZA', { weekday: 'short', day: 'numeric' }).replace(/,/g, ''); }
  function itemWord(item) {
    if (item.type === 'schedule') return stw('ok', 'Given');
    if (item.type === 'service') return item.source === 'schedule' ? stw('ok', 'Given') : item.source === 'event' ? stw('new', 'From event') : stw('ok', 'Service');
    if (item.type === 'event') return stw('new', String(item.status || '').toUpperCase() === 'PUBLISHED' ? 'Event' : 'Draft');
    if (item.status === 'CANCELLED') return stw('off', 'Cancelled');
    if (item.kind === 'SERVICE') return item.serviceId ? stw('ok', 'Service') : item.createsService ? stw('wait', 'Service pending') : stw('off', 'No check-in');
    return stw('new', 'Planned');
  }
  function itemIllo(item) { if (item.type === 'schedule' || item.type === 'service') return 'ob-church'; if (item.type === 'event') return 'ob-tent'; return kindMeta(item.kind)[2]; }

  function itemRow(it, extra) {
    var coming = Number(it.comingCount || 0) + Number(it.guestCount || 0);
    var meta = [dayLabel(it.date) + (it.endsOn && it.endsOn !== it.date ? ' – ' + dayLabel(it.endsOn) : ''), it.time || null, it.isOnline ? 'Online' : (it.venue || null), coming ? (coming + ' coming') : null].filter(Boolean).join(' · ');
    return '<div class="' + (it.type === 'activity' ? 'cal-activity' : 'quiet') + (extra || '') + '"' + (it.activityId ? ' data-cal-activity="' + it.activityId + '"' : '') + '>' + svg(itemIllo(it)) + '<span><b>' + esc(it.title) + '</b><small>' + esc(meta) + '</small></span>' + itemWord(it) + '</div>';
  }
  function render() {
    var host = document.getElementById('betaLifeCalendar'); if (!host) return;
    var data = state.data; var items = data ? data.items : [];
    var byMonth = MONTHS.map(function () { return []; });
    items.forEach(function (it) { var m = Number(String(it.date).slice(5, 7)) - 1; if (m >= 0 && m < 12) byMonth[m].push(it); });
    var counts = data ? data.counts : { activities: 0, services: 0, events: 0 };
    var sundays = data && data.schedule ? data.schedule.map(function (s) { return ['Sun', 'Mon', 'Tue', 'Wed', 'Thu', 'Fri', 'Sat'][s.dayOfWeek] + ' ' + s.startTime + ' ' + s.serviceName; }) : [];
    var givenCount = items.filter(function (i) { return i.type === 'schedule' || (i.type === 'service' && i.source === 'schedule'); }).length;
    var head = '<div class="sunset-page-head"><div><h3>Calendar</h3><p>Sundays are given from the weekly service times. Add services, camps, meetings and outreach; members see them in the app.</p></div>' +
      '<div class="acts"><button type="button" class="chip" data-cal-year="-1" title="Previous year"><i class="ti ti-chevron-left"></i></button><b class="num cal-year-word">' + state.year + '</b><button type="button" class="chip" data-cal-year="1" title="Next year"><i class="ti ti-chevron-right"></i></button>' +
      '<button type="button" class="chip dark" data-cal-add><i class="ti ti-plus"></i> Add activity</button></div></div>' +
      (state.error ? '<div class="fail"><i class="ti ti-alert-circle"></i><div><b>' + esc(state.error) + '</b><span>Reload the calendar and try again.</span></div><button type="button" class="btn ghost sm" data-cal-reload>Reload</button></div>' : '');
    var year = '<section class="card sunset"><h3>This year</h3><div class="sub">' + state.year + ' · what is on the calendar</div><div class="ic"><span data-cal-add title="Add activity"><i class="ti ti-plus"></i></span></div>' +
      '<div class="close-num"><b class="num">' + counts.activities + '</b><span>activit' + (counts.activities === 1 ? 'y' : 'ies') + ' added by the church</span></div><div class="rows">' +
      '<div>' + svg('ob-church') + '<span><b>Services</b><small>' + counts.services + ' on the calendar · ' + givenCount + ' given Sunday' + (givenCount === 1 ? '' : 's') + '</small></span>' + stw('ok', 'Given') + '</div>' +
      '<div>' + svg('ob-tent') + '<span><b>Events</b><small>' + (counts.events ? counts.events + ' with registrations, tickets or a deposit' : 'None yet') + '</small></span>' + stw(counts.events ? 'ok' : 'off', counts.events ? 'Live' : 'None') + '</div></div></section>';
    var times = '<section class="card sunset"><h3>Weekly service times</h3><div class="sub">' + (sundays.length ? 'Given every week · the kiosk and the pastors app read these' : 'None set yet') + '</div><div class="ic"><span data-go-panel="admin" data-go-section="Church profile" title="Change under Church profile"><i class="ti ti-arrow-up-right"></i></span></div><div class="rows">' +
      (sundays.length ? sundays.map(function (s) { return '<div>' + svg('ob-church') + '<span><b>' + esc(s.replace(/^\S+ \S+ /, '')) + '</b><small>' + esc(s.split(' ').slice(0, 2).join(' ')) + ' · every week</small></span>' + stw('ok', 'Given') + '</div>'; }).join('') : '<div class="quiet">' + svg('ob-church') + '<span><b>No weekly times</b><small>Set them under Admin › Church profile</small></span>' + stw('off', 'Not set') + '</div>') + '</div></section>';
    var grid = '<div class="cal-grid">' + MONTHS.map(function (name, m) {
      var rows = byMonth[m]; var shown = rows.slice(0, 8);
      return '<section class="card sunset cal-month' + (monthInPeriod(m) ? ' in-period' : '') + '" data-cal-month="' + m + '"><h3>' + name + '</h3><div class="sub">' + (rows.length ? rows.length + ' on the calendar' : 'Nothing planned yet') + '</div><div class="ic"><span data-cal-add-month="' + m + '" title="Add to ' + name + '"><i class="ti ti-plus"></i></span></div>' +
        '<div class="rows">' + (shown.length ? shown.map(function (it) { return itemRow(it, inPeriod(it) ? ' in-period' : ''); }).join('') : '<div class="quiet">' + svg('ob-cal') + '<span><b>Open month</b><small>Add a service, a camp, a meeting or an outreach</small></span>' + stw('off', 'Free') + '</div>') + '</div>' +
        (rows.length > 8 ? '<div class="band" data-cal-more="' + m + '">' + (rows.length - 8) + ' more in ' + name + '</div>' : '') + '</section>';
    }).join('') + '</div>';
    var p = activePeriod(); var pItems = items.filter(inPeriod).sort(function (x, y) { return String(x.date).localeCompare(String(y.date)) || String(x.time || '').localeCompare(String(y.time || '')); });
    var focus = '<section class="card sunset cal-period"><h3>' + esc(p.label || (p.from + ' – ' + p.to)) + '</h3><div class="sub">' + (pItems.length ? pItems.length + ' on the calendar · the same list Home shows' : 'Nothing on the calendar in this period') + '</div><div class="ic"><span data-cal-add title="Add activity"><i class="ti ti-plus"></i></span></div>' +
      '<div class="rows">' + (pItems.length ? pItems.map(function (it) { return itemRow(it, ' in-period'); }).join('') : '<div class="quiet">' + svg('ob-cal') + '<span><b>Free</b><small>Pick another period on the date chip, or add an activity</small></span>' + stw('off', 'Free') + '</div>') + '</div></section>';
    host.innerHTML = '<div class="sunset-overview cal">' + head + (state.loading && !data ? '<div class="rows skel"><div></div><div></div><div></div></div>' : '<div class="nv-grid hy">' + focus + year + times + '</div>' + grid) + '</div>';
  }

  function load() {
    state.loading = true; state.error = ''; render();
    api('/api/admin/church-life/calendar?year=' + state.year).then(function (data) { state.data = data; state.loading = false; render(); })
      .catch(function (err) { state.loading = false; state.error = err.message || 'Could not load the calendar.'; render(); });
  }

  function findActivity(id) { return state.data && state.data.activities.filter(function (a) { return a.id === id; })[0]; }
  function openModal(activity, month) {
    closeModal();
    var isEdit = !!activity;
    var defaultDate = activity ? activity.startsOn : (month != null ? state.year + '-' + String(month + 1).padStart(2, '0') + '-01' : new Date().toISOString().slice(0, 10));
    var kind = activity ? activity.kind : 'EVENT';
    var wrap = document.createElement('div'); wrap.className = 'sunset-modal-backdrop'; wrap.id = 'betaCalendarModal';
    wrap.innerHTML = '<form class="modal cal-modal"><div class="mh"><div><b>' + (isEdit ? 'Edit activity' : 'Add to the calendar') + '</b><span>' + (isEdit ? esc(activity.title) : 'Services create a check-in service automatically. Sundays are already given.') + '</span></div><i class="ti ti-x" data-cal-close></i></div>' +
      '<label class="fld"><span>Name</span><input name="title" required maxlength="120" placeholder="Good Friday service, Youth camp, Leaders\' meeting" value="' + esc(activity ? activity.title : '') + '"></label>' +
      '<div class="fopts" data-cal-kinds>' + KINDS.map(function (k) { return '<button type="button" class="chip' + (k[0] === kind ? ' on' : '') + '" data-kind="' + k[0] + '">' + k[1] + '</button>'; }).join('') + '</div>' +
      '<label class="fld half"><span>Date</span><input name="startsOn" type="date" required value="' + esc(defaultDate) + '"' + (isEdit ? ' disabled' : '') + '></label><label class="fld half"><span>Ends (optional)</span><input name="endsOn" type="date" value="' + esc(activity && activity.endsOn ? activity.endsOn : '') + '"' + (isEdit ? ' disabled' : '') + '></label>' +
      '<label class="fld half"><span>Starts at</span><input name="startTime" type="time" value="' + esc(activity && activity.startTime ? activity.startTime : '') + '"></label><label class="fld half"><span>Ends at (optional)</span><input name="endTime" type="time" value="' + esc(activity && activity.endTime ? activity.endTime : '') + '"></label>' +
      '<label class="fld"><span>Venue</span><input name="venue" maxlength="180" placeholder="Main hall, Riverside, Youth hall" value="' + esc(activity && activity.venue ? activity.venue : '') + '"></label>' +
      // Members see an "Online" badge and a Join button, so this is a real field rather than the word typed into Venue.
      '<label class="fld cal-online"><input type="checkbox" name="isOnline" data-cal-online' + (activity && activity.isOnline ? ' checked' : '') + '><span>This one is online</span></label>' +
      '<label class="fld" data-cal-online-url' + (activity && activity.isOnline ? '' : ' hidden') + '><span>Join link (optional)</span><input name="onlineUrl" maxlength="500" placeholder="meet.google.com/abc-defg-hij" value="' + esc(activity && activity.onlineUrl ? activity.onlineUrl : '') + '"></label>' +
      (isEdit ? '' : '<label class="fld half"><span>Repeats</span><select name="recurrence"><option value="NONE">Once</option><option value="WEEKLY">Every week</option><option value="MONTHLY">Every month</option><option value="YEARLY">Every year</option></select></label><label class="fld half"><span>Until</span><input name="recurrenceUntil" type="date" value="' + state.year + '-12-31"></label>') +
      '<label class="fld"><span>Notes</span><textarea name="notes" rows="2" maxlength="1000" placeholder="Anything the team should know">' + esc(activity && activity.notes ? activity.notes : '') + '</textarea></label>' +
      (isEdit ? '' : '<div class="note-row" data-cal-service-note' + (kind === 'SERVICE' ? '' : ' hidden') + '>' + svg('ob-church') + '<div><b>A service will be created for check-in</b><span>It shows in Services, the pastors app, the kiosk and the plans.</span></div></div>') +
      '<div class="mf">' + (isEdit ? '<button type="button" class="btn ghost sm" data-cal-cancel-activity>' + (activity.status === 'CANCELLED' ? 'Restore' : 'Cancel activity') + '</button><button type="button" class="btn ghost sm" data-cal-delete>Delete</button><span class="sp"></span>' : '') + '<button type="button" class="btn ghost sm" data-cal-close>Close</button><button type="submit" class="btn block" style="width:auto;margin:0;padding:0 16px">' + (isEdit ? 'Save changes' : 'Add to calendar') + '</button></div><div class="cal-error" hidden></div></form>';
    document.body.appendChild(wrap);
    var form = wrap.querySelector('form');
    wrap.addEventListener('click', function (e) {
      if (e.target === wrap || e.target.closest('[data-cal-close]')) { closeModal(); return; }
      var ob = e.target.closest('[data-cal-online]');
      if (ob) { var urlField = wrap.querySelector('[data-cal-online-url]'); if (urlField) urlField.hidden = !ob.checked; return; }
      var kb = e.target.closest('[data-kind]'); if (kb) { wrap.querySelectorAll('[data-kind]').forEach(function (b) { b.classList.toggle('on', b === kb); }); var note = wrap.querySelector('[data-cal-service-note]'); if (note) note.hidden = kb.getAttribute('data-kind') !== 'SERVICE'; return; }
      if (e.target.closest('[data-cal-cancel-activity]')) { save({ status: activity.status === 'CANCELLED' ? 'ACTIVE' : 'CANCELLED' }); return; }
      if (e.target.closest('[data-cal-delete]')) { if (!window.confirm('Delete "' + activity.title + '" from the calendar? Future services it created without check-ins are removed too.')) return; api('/api/admin/church-life/calendar/activities/' + activity.id, { method: 'DELETE' }).then(function () { closeModal(); load(); calendarChanged(); }).catch(showError); return; }
    });
    form.addEventListener('submit', function (e) {
      e.preventDefault();
      var f = new FormData(form); var body = {};
      ['title', 'startsOn', 'endsOn', 'startTime', 'endTime', 'venue', 'recurrence', 'recurrenceUntil', 'notes'].forEach(function (k) { var v = f.get(k); if (v != null && String(v).trim() !== '') body[k] = String(v).trim(); });
      // always sent, both ways: leaving it out would keep an activity online after the box is unticked
      body.isOnline = !!(wrap.querySelector('[data-cal-online]') || {}).checked;
      body.onlineUrl = body.isOnline ? String(f.get('onlineUrl') || '').trim() : '';
      var kindBtn = wrap.querySelector('[data-kind].on'); body.kind = kindBtn ? kindBtn.getAttribute('data-kind') : 'EVENT';
      save(body);
    });
    function showError(err) { var box = wrap.querySelector('.cal-error'); if (box) { box.hidden = false; box.textContent = err.message || 'Could not save.'; } }
    function save(body) {
      var btn = form.querySelector('button[type="submit"]'); if (btn) btn.disabled = true;
      var req = isEdit ? api('/api/admin/church-life/calendar/activities/' + activity.id, { method: 'PATCH', body: body }) : api('/api/admin/church-life/calendar/activities', { method: 'POST', body: body });
      req.then(function (out) { closeModal(); load(); calendarChanged(); if (out && out.servicesCreated) toast(out.servicesCreated + ' service' + (out.servicesCreated === 1 ? '' : 's') + ' created for check-in'); else if (out && out.servicesRemoved) toast(out.servicesRemoved + ' check-in service' + (out.servicesRemoved === 1 ? '' : 's') + ' removed · it is not a service any more'); })
        .catch(function (err) { if (btn) btn.disabled = false; showError(err); });
    }
    var first = form.querySelector('input[name="title"]'); if (first) first.focus();
  }
  function closeModal() { var m = document.getElementById('betaCalendarModal'); if (m) m.remove(); }
  function toast(text) { var t = document.createElement('div'); t.className = 'band cal-toast'; t.textContent = text; document.body.appendChild(t); window.setTimeout(function () { t.remove(); }, 3200); }

  document.addEventListener('click', function (e) {
    var host = e.target.closest('#betaLifeCalendar'); if (!host) return;
    var y = e.target.closest('[data-cal-year]'); if (y) { state.year += Number(y.getAttribute('data-cal-year')); load(); return; }
    if (e.target.closest('[data-cal-reload]')) { load(); return; }
    if (e.target.closest('[data-cal-add]')) { openModal(null); return; }
    var am = e.target.closest('[data-cal-add-month]'); if (am) { openModal(null, Number(am.getAttribute('data-cal-add-month'))); return; }
    var more = e.target.closest('[data-cal-more]'); if (more) { var card = more.closest('.cal-month'); if (card) card.classList.toggle('show-all'); return; }
    var a = e.target.closest('[data-cal-activity]'); if (a) { var act = findActivity(a.getAttribute('data-cal-activity')); if (act) openModal(act); }
  });
  document.addEventListener('click', function (e) {
    var b = e.target.closest('.panel[data-panel="life"] .section-tabs button'); if (!b) return;
    if (/calendar/i.test(b.textContent || '')) window.setTimeout(function () { if (!state.data) load(); }, 40);
  });
  function loadWhenVisible() { var host = document.getElementById('betaLifeCalendar'); if (host && host.offsetParent && !state.data && !state.loading) load(); }
  window.BetaCalendar = {
    setPeriod: function (p) {
      state.period = p && p.from && p.to ? { from: p.from, to: p.to, key: p.key || 'custom', label: p.label || (p.from + ' – ' + p.to) } : null;
      var host = document.getElementById('betaLifeCalendar'); var visible = !!(host && host.offsetParent);
      var y = Number(String(activePeriod().from).slice(0, 4));
      if (y && y !== state.year) { state.year = y; state.data = null; if (visible) load(); else render(); } else render();
      var focus = host && host.querySelector('.cal-period'); if (visible && focus) focus.scrollIntoView({ block: 'nearest', behavior: 'smooth' });
    },
    reload: load
  };
  document.addEventListener('beta:live-rendered', loadWhenVisible);
  window.setInterval(loadWhenVisible, 600);
  if (document.readyState === 'loading') document.addEventListener('DOMContentLoaded', render); else render();
})();
