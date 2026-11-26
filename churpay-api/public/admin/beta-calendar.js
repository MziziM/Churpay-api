/* beta-calendar.js — Church Life › Calendar on the admin portal (lock language: cards, rows, status words).
   The church adds the year's activities; SERVICE activities create services through the API; Sundays and
   other weekly service times are "given" (they come from the weekly service schedule).
   Founder 2026-11-26 ("the design for calender in admin can it take the form like on member while the functions not
   changed"): the Month view is the members' calendar: posters of what is coming first, the month with a mark on every
   day that has something on, and the day picked beside it. Year and Week, Add, Edit and the cards are as they were.
   A service's row opens its Edit window; the poster for all services is set from Weekly service times. */
(function () {
  var TOKEN_KEY = 'churpay.admin.token';
  var KINDS = [['SERVICE', 'Service', 'ob-church'], ['EVENT', 'Event', 'ob-tent'], ['MEETING', 'Meeting', 'ob-people'], ['OUTREACH', 'Outreach', 'ob-globe'], ['CAMP', 'Camp or trip', 'ob-tent'], ['CONFERENCE', 'Conference', 'ob-cert'], ['HOLIDAY', 'Holiday', 'ob-cal'], ['OTHER', 'Other', 'ob-more']];
  var MONTHS = ['January', 'February', 'March', 'April', 'May', 'June', 'July', 'August', 'September', 'October', 'November', 'December'];
  var VIEW_KEY = 'churpay.beta.calendarView';
  function savedView() { try { var v = localStorage.getItem(VIEW_KEY); return v === 'month' || v === 'week' || v === 'year' ? v : 'month'; } catch (e) { return 'month'; } }
  function mondayOf(d) { var x = new Date(d.getFullYear(), d.getMonth(), d.getDate()); x.setDate(x.getDate() - ((x.getDay() + 6) % 7)); return x; }
  var state = { year: new Date().getFullYear(), data: null, loading: false, error: '', period: null, view: savedView(), month: new Date().getMonth(), weekStart: null, showPast: false };
  /* The period chip on the top bar (Home) and this page look at the same range; default is this week. */
  function isoLocal(d) { return d.getFullYear() + '-' + String(d.getMonth() + 1).padStart(2, '0') + '-' + String(d.getDate()).padStart(2, '0'); }
  function defaultPeriod() { var s = new Date(); s.setDate(s.getDate() - ((s.getDay() + 6) % 7)); var e = new Date(s); e.setDate(s.getDate() + 6); return { from: isoLocal(s), to: isoLocal(e), key: 'week', label: 'This week' }; }
  function activePeriod() { return state.period || (window.BETA_PERIOD && window.BETA_PERIOD.from ? window.BETA_PERIOD : null) || defaultPeriod(); }
  function inPeriod(it) { var p = activePeriod(); var d = String(it.date || '').slice(0, 10); return d >= p.from && d <= p.to; }
  function monthInPeriod(m) { var p = activePeriod(); var mm = String(m + 1).padStart(2, '0'); return (state.year + '-' + mm + '-01') <= p.to && (state.year + '-' + mm + '-31') >= p.from; }
  state.weekStart = isoLocal(mondayOf(new Date()));
  state.picked = isoLocal(new Date());
  function periodTag() { var l = String(activePeriod().label || ''); return l && l.length <= 12 ? l : 'In range'; }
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
  function itemIllo(item) { if (item.illo) return item.illo; if (item.type === 'schedule' || item.type === 'service') return 'ob-church'; if (item.type === 'event') return 'ob-tent'; return kindMeta(item.kind)[2]; }

  function opensService(it) { return it.type === 'service' && !!it.serviceId && typeof window.BetaServiceEdit === 'function'; }
  /* what a click on this item opens: its activity, its service, or (a given Sunday with no service yet) nothing */
  function openAttr(it) { return it.activityId ? ' data-cal-activity="' + it.activityId + '"' : opensService(it) ? ' data-cal-service="' + it.serviceId + '"' : ''; }
  function findService(id) { return state.data && state.data.items.filter(function (i) { return i.type === 'service' && i.serviceId === id; })[0]; }
  function itemRow(it, extra, tag) {
    var coming = Number(it.comingCount || 0) + Number(it.guestCount || 0);
    var meta = [dayLabel(it.date) + (it.endsOn && it.endsOn !== it.date ? ' – ' + dayLabel(it.endsOn) : ''), it.time || null, it.isOnline ? 'Online' : (it.venue || null), coming ? (coming + ' coming') : null].filter(Boolean).join(' · ');
    var pic = it.imageUrl || it.allServicesImageUrl;
    return '<div class="' + (it.type === 'activity' || opensService(it) ? 'cal-activity' : 'quiet') + (extra || '') + '"' + openAttr(it) + '>' + (pic ? '<img class="ph" src="' + esc(pic) + '" alt="" loading="lazy">' : svg(itemIllo(it))) + '<span><b>' + esc(it.title) + (tag ? '<i class="cal-tag">' + esc(tag) + '</i>' : '') + '</b><small>' + esc(meta) + '</small></span>' + itemWord(it) + '</div>';
  }
  function render() {
    var host = document.getElementById('betaLifeCalendar'); if (!host) return;
    var data = state.data; var items = data ? data.items : [];
    var byMonth = MONTHS.map(function () { return []; });
    items.forEach(function (it) { var m = Number(String(it.date).slice(5, 7)) - 1; if (m >= 0 && m < 12) byMonth[m].push(it); });
    var counts = data ? data.counts : { activities: 0, services: 0, events: 0 };
    var sundays = data && data.schedule ? data.schedule.map(function (s) { return ['Sun', 'Mon', 'Tue', 'Wed', 'Thu', 'Fri', 'Sat'][s.dayOfWeek] + ' ' + s.startTime + ' ' + s.serviceName; }) : [];
    var allPoster = data && data.allServicesPosterUrl || '';
    var givenCount = items.filter(function (i) { return i.type === 'schedule' || (i.type === 'service' && i.source === 'schedule'); }).length;
    var now = new Date(); var thisYear = now.getFullYear(), thisMonth = now.getMonth(); var todayIso = isoLocal(now);
    var SHORT = ['Jan', 'Feb', 'Mar', 'Apr', 'May', 'Jun', 'Jul', 'Aug', 'Sept', 'Oct', 'Nov', 'Dec'];
    function parseIso(iso) { return new Date(iso + 'T00:00:00'); }
    var wkStart = parseIso(state.weekStart); var wkEnd = new Date(wkStart); wkEnd.setDate(wkStart.getDate() + 6);
    var stepWord = state.view === 'year' ? String(state.year)
      : state.view === 'month' ? MONTHS[state.month] + ' ' + state.year
      : wkStart.getDate() + (wkStart.getMonth() === wkEnd.getMonth() ? '' : ' ' + SHORT[wkStart.getMonth()]) + ' – ' + wkEnd.getDate() + ' ' + SHORT[wkEnd.getMonth()];
    var onNow = state.view === 'year' ? state.year === thisYear : state.view === 'month' ? (state.year === thisYear && state.month === thisMonth) : state.weekStart === isoLocal(mondayOf(now));
    var views = '<span class="cal-views" role="group" aria-label="Calendar view">' + [['year', 'Year'], ['month', 'Month'], ['week', 'Week']].map(function (v) { return '<button type="button" class="chip' + (state.view === v[0] ? ' on' : '') + '" data-cal-view="' + v[0] + '" aria-pressed="' + (state.view === v[0]) + '">' + v[1] + '</button>'; }).join('') + '</span>';
    var head = '<div class="sunset-page-head"><div><h3>Calendar</h3><p>Sundays are given from the weekly service times. Add services, camps, meetings and outreach; members see them in the app.</p></div>' +
      '<div class="acts">' + views + (onNow ? '' : '<button type="button" class="chip" data-cal-today>Today</button>') +
      '<button type="button" class="chip" data-cal-step="-1" title="Previous ' + state.view + '"><i class="ti ti-chevron-left"></i></button><b class="num cal-year-word">' + esc(stepWord) + '</b><button type="button" class="chip" data-cal-step="1" title="Next ' + state.view + '"><i class="ti ti-chevron-right"></i></button>' +
      '<button type="button" class="chip dark" data-cal-add><i class="ti ti-plus"></i> Add activity</button></div></div>' +
      (state.error ? '<div class="fail"><i class="ti ti-alert-circle"></i><div><b>' + esc(state.error) + '</b><span>Reload the calendar and try again.</span></div><button type="button" class="btn ghost sm" data-cal-reload>Reload</button></div>' : '');
    var year = '<section class="card sunset"><h3>This year</h3><div class="sub">' + state.year + ' · what is on the calendar</div><div class="ic"><span class="ic-go" data-cal-add title="Add activity"><i class="ti ti-plus"></i><em class="ic-t">Add</em></span></div>' +
      '<div class="close-num"><b class="num">' + counts.activities + '</b><span>activit' + (counts.activities === 1 ? 'y' : 'ies') + ' added by the church</span></div><div class="rows">' +
      '<div>' + svg('ob-church') + '<span><b>Services</b><small>' + counts.services + ' on the calendar · ' + givenCount + ' given Sunday' + (givenCount === 1 ? '' : 's') + '</small></span>' + stw('ok', 'Given') + '</div>' +
      '<div>' + svg('ob-tent') + '<span><b>Events</b><small>' + (counts.events ? counts.events + ' with registrations, tickets or a deposit' : 'None yet') + '</small></span>' + stw(counts.events ? 'ok' : 'off', counts.events ? 'Live' : 'None') + '</div></div></section>';
    var times = '<section class="card sunset"><h3>Weekly service times</h3><div class="sub">' + (sundays.length ? 'Given every week · the kiosk and the pastors app read these' : 'None set yet') + '</div><div class="ic"><span class="ic-go" data-go-panel="admin" data-go-section="Church profile" title="Change under Church profile"><i class="ti ti-arrow-up-right"></i><em class="ic-t">Change</em></span></div><div class="rows">' +
      (sundays.length ? sundays.map(function (s) { return '<div>' + svg('ob-church') + '<span><b>' + esc(s.replace(/^\S+ \S+ /, '')) + '</b><small>' + esc(s.split(' ').slice(0, 2).join(' ')) + ' · every week</small></span>' + stw('ok', 'Given') + '</div>'; }).join('') : '<div class="quiet">' + svg('ob-church') + '<span><b>No weekly times</b><small>Set them under Admin › Church profile</small></span>' + stw('off', 'Not set') + '</div>') +
      '<div class="cal-activity" data-cal-all-poster>' + (allPoster ? '<img class="ph" src="' + esc(allPoster) + '" alt="">' : svg('ob-cal')) + '<span><b>Poster for all services</b><small>' + (allPoster ? 'Every service' : 'None yet') + '</small></span>' + stw(allPoster ? 'ok' : 'off', allPoster ? 'Running' : 'None') + '</div>' +
      '</div></section>';
    function listCard(cls, attrs, title, sub, rows, addAttr, limit, emptyTitle, emptyText, more, titleTag) {
      var shown = limit ? rows.slice(0, limit) : rows; var rowTag = state.view === 'year' ? periodTag() : '';
      return '<section class="card sunset cal-month' + cls + '"' + attrs + '><h3>' + esc(title) + (titleTag ? '<i class="cal-tag">' + esc(titleTag) + '</i>' : '') + '</h3><div class="sub">' + esc(sub) + '</div><div class="ic"><span class="ic-go" ' + addAttr + ' title="Add here"><i class="ti ti-plus"></i><em class="ic-t">Add</em></span></div>' +
        '<div class="rows">' + (shown.length ? shown.map(function (it) { return itemRow(it, '', rowTag && inPeriod(it) ? rowTag : ''); }).join('') : '<div class="quiet">' + svg('ob-cal') + '<span><b>' + esc(emptyTitle) + '</b><small>' + esc(emptyText) + '</small></span>' + stw('off', 'Free') + '</div>') + '</div>' + (more || '') + '</section>';
    }
    var grid;
    if (state.view === 'week') {
      grid = '<div class="cal-grid">' + [0, 1, 2, 3, 4, 5, 6].map(function (n) {
        var d = new Date(wkStart); d.setDate(wkStart.getDate() + n); var iso = isoLocal(d);
        var rows = items.filter(function (it) { var from = String(it.date).slice(0, 10), to = String(it.endsOn || it.date).slice(0, 10); return iso >= from && iso <= to; });
        return listCard('', ' data-cal-day="' + iso + '"', d.toLocaleDateString('en-ZA', { weekday: 'long' }) + ' ' + d.getDate() + ' ' + SHORT[d.getMonth()], rows.length ? rows.length + ' on the calendar' : 'Nothing planned', rows, 'data-cal-add-date="' + iso + '"', 0, 'Open day', 'Add a service, a meeting or an outreach', '', iso === todayIso ? 'Today' : '');
      }).join('') + '</div>';
    } else if (state.view === 'month') {
      var mm = String(state.month + 1).padStart(2, '0'); var monthKey = state.year + '-' + mm;
      if (String(state.picked || '').slice(0, 7) !== monthKey) state.picked = todayIso.slice(0, 7) === monthKey ? todayIso : monthKey + '-01';
      var onDay = function (iso) { return items.filter(function (it) { var from = String(it.date).slice(0, 10), to = String(it.endsOn || it.date).slice(0, 10); return iso >= from && iso <= to; }); };
      var lead = (new Date(state.year, state.month, 1).getDay() + 6) % 7; var daysIn = new Date(state.year, state.month + 1, 0).getDate(); var cells = '';
      for (var b = 0; b < lead; b += 1) cells += '<i></i>';
      for (var dn = 1; dn <= daysIn; dn += 1) {
        var iso = monthKey + '-' + String(dn).padStart(2, '0'); var has = onDay(iso).length > 0;
        cells += '<button type="button" class="cal-day' + (has ? ' has' : '') + (iso === todayIso ? ' today' : '') + (iso === state.picked ? ' on' : '') + '" data-cal-pick="' + iso + '" aria-pressed="' + (iso === state.picked) + '" aria-label="' + esc(parseIso(iso).toLocaleDateString('en-ZA', { weekday: 'long', day: 'numeric', month: 'long' })) + '"><span>' + dn + '</span></button>';
      }
      var monthCard = '<section class="card sunset cal-m-month"><h3>' + MONTHS[state.month] + ' ' + state.year + '</h3><div class="cal-days">' + ['M', 'T', 'W', 'T', 'F', 'S', 'S'].map(function (w) { return '<em>' + w + '</em>'; }).join('') + cells + '</div></section>';
      var pd = parseIso(state.picked); var drows = onDay(state.picked);
      var dayCard = listCard(' cal-m-day', ' data-cal-day="' + state.picked + '"', pd.toLocaleDateString('en-ZA', { weekday: 'long' }) + ' ' + pd.getDate() + ' ' + MONTHS[pd.getMonth()], drows.length ? drows.length + ' on the calendar' : 'Nothing on this day', drows, 'data-cal-add-date="' + state.picked + '"', 0, 'Open day', 'Add a service, a meeting or an outreach', '', state.picked === todayIso ? 'Today' : '');
      grid = '<div class="cal-m">' + monthCard + dayCard + '</div>';
    } else {
      var foldable = state.year === thisYear && thisMonth > 0;
      var pastCount = foldable ? byMonth.slice(0, thisMonth).reduce(function (n, r) { return n + r.length; }, 0) : 0;
      var pastBand = foldable ? '<div class="cal-past"><span><b>Earlier this year</b><small>' + MONTHS[0] + (thisMonth > 1 ? ' to ' + MONTHS[thisMonth - 1] : '') + ' · ' + pastCount + ' on the calendar</small></span><button type="button" class="chip" data-cal-past aria-expanded="' + state.showPast + '">' + (state.showPast ? 'Hide earlier months' : 'Show earlier months') + '</button></div>' : '';
      grid = pastBand + '<div class="cal-grid">' + MONTHS.map(function (name, m) {
        if (foldable && !state.showPast && m < thisMonth) return '';
        var rows = byMonth[m]; var past = foldable && m < thisMonth;
        return listCard(past ? ' is-past' : '', ' data-cal-month="' + m + '"', name, rows.length ? rows.length + ' on the calendar' : 'Nothing planned yet', rows, 'data-cal-add-month="' + m + '"', 8, 'Open month', 'Add a service, a camp, a meeting or an outreach',
          rows.length > 8 ? '<div class="band" data-cal-open-month="' + m + '">' + (rows.length - 8) + ' more · open ' + name + '</div>' : '');
      }).join('') + '</div>';
    }
    var p = activePeriod(); var pItems = items.filter(inPeriod).sort(function (x, y) { return String(x.date).localeCompare(String(y.date)) || String(x.time || '').localeCompare(String(y.time || '')); });
    var focus = '<section class="card sunset cal-period"><h3>' + esc(p.label || (p.from + ' – ' + p.to)) + '</h3><div class="sub">' + (pItems.length ? pItems.length + ' on the calendar · the same list Home shows' : 'Nothing on the calendar in this period') + '</div><div class="ic"><span class="ic-go" data-cal-add title="Add activity"><i class="ti ti-plus"></i><em class="ic-t">Add</em></span></div>' +
      '<div class="rows">' + (pItems.length ? pItems.map(function (it) { return itemRow(it, ' in-period'); }).join('') : '<div class="quiet">' + svg('ob-cal') + '<span><b>Free</b><small>Pick another period on the date chip, or add an activity</small></span>' + stw('off', 'Free') + '</div>') + '</div></section>';
    // its poster where the church gave one, our own drawing where it did not (founder 2026-11-26)
    var coming = items.filter(function (it) { return String(it.date).slice(0, 10) >= todayIso && it.status !== 'CANCELLED'; }).slice(0, 8);
    var up = coming.length ? '<div class="cal-up"><b>Coming up</b><div class="cal-up-strip">' + coming.map(function (it) {
      var d = parseIso(String(it.date).slice(0, 10));
      return '<button type="button" class="cal-poster"' + (openAttr(it) || (it.type === 'schedule' ? ' data-cal-all-poster' : ' disabled')) + '>' + (it.imageUrl ? '<img src="' + esc(it.imageUrl) + '" alt="" loading="lazy">' : '<span class="cal-poster-illo">' + svg(itemIllo(it)) + '</span>') + '<b>' + esc(it.title) + '</b><small>' + d.getDate() + ' ' + SHORT[d.getMonth()] + (it.time ? ' · ' + esc(it.time) : '') + '</small></button>';
    }).join('') + '</div></div>' : '';
    var cards = '<div class="nv-grid hy">' + focus + year + times + '</div>';
    host.innerHTML = '<div class="sunset-overview cal">' + head + (state.loading && !data ? '<div class="rows skel"><div></div><div></div><div></div></div>' : state.view === 'month' ? up + grid + cards : up + cards + grid) + '</div>';
  }

  function load() {
    state.loading = true; state.error = ''; render();
    api('/api/admin/church-life/calendar?year=' + state.year).then(function (data) { state.data = data; state.loading = false; render(); })
      .catch(function (err) { state.loading = false; state.error = err.message || 'Could not load the calendar.'; render(); });
  }

  function goYear(y) { if (y !== state.year || !state.data) { state.year = y; state.data = null; load(); } else render(); }
  function setView(v) {
    state.view = v === 'month' || v === 'week' ? v : 'year';
    try { localStorage.setItem(VIEW_KEY, state.view); } catch (e) {}
    var now = new Date();
    if (state.view === 'week') { var ws = new Date(state.weekStart + 'T00:00:00'); if (ws.getFullYear() !== state.year) state.weekStart = isoLocal(mondayOf(state.year === now.getFullYear() ? now : new Date(state.year, state.month, 1))); }
    render();
  }
  function step(n) {
    if (state.view === 'year') { goYear(state.year + n); return; }
    if (state.view === 'month') { var m = state.month + n; var y = state.year; if (m < 0) { m = 11; y -= 1; } else if (m > 11) { m = 0; y += 1; } state.month = m; goYear(y); return; }
    var ws = new Date(state.weekStart + 'T00:00:00'); ws.setDate(ws.getDate() + 7 * n); state.weekStart = isoLocal(ws); state.month = ws.getMonth(); goYear(ws.getFullYear());
  }
  function findActivity(id) { return state.data && state.data.activities.filter(function (a) { return a.id === id; })[0]; }
  function openModal(activity, month, dateIso) {
    closeModal();
    var isEdit = !!activity;
    var defaultDate = activity ? activity.startsOn : dateIso ? dateIso : (month != null ? state.year + '-' + String(month + 1).padStart(2, '0') + '-01' : new Date().toISOString().slice(0, 10));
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
      // a photo or poster members see on the calendar in the app (founder 2026-10-27)
      '<div class="fld cal-photo"><span>Photo or poster (optional)</span><div class="cal-photo-row"><div class="cal-photo-prev" data-cal-photo-prev>' + (activity && activity.photoUrl ? '<img src="' + esc(activity.photoUrl) + '" alt="">' : svg('ob-cal')) + '</div><div class="cal-photo-acts"><label class="btn ghost sm">' + (activity && activity.photoUrl ? 'Change photo' : 'Choose a photo') + '<input type="file" accept="image/png,image/jpeg,image/webp" data-cal-photo-file hidden></label><button type="button" class="btn ghost sm" data-cal-photo-remove' + (activity && activity.photoUrl ? '' : ' style="display:none"') + '>Remove</button></div></div><small>Members see it on the calendar in the app. JPG, PNG or WebP.</small></div>' +
      (window.ChurpayIllos ? window.ChurpayIllos.picker({ name: 'illo', value: activity && activity.illo, kind: 'activity', text: activity ? activity.title : '', extra: kind, autoFrom: 'title' }) : '') +
      (isEdit ? '' : '<div class="note-row" data-cal-service-note' + (kind === 'SERVICE' ? '' : ' hidden') + '>' + svg('ob-church') + '<div><b>A service will be created for check-in</b><span>It shows in Services, the pastors app, the kiosk and the plans.</span></div></div>') +
      '<div class="mf">' + (isEdit ? '<button type="button" class="btn ghost sm" data-cal-cancel-activity>' + (activity.status === 'CANCELLED' ? 'Restore' : 'Cancel activity') + '</button><button type="button" class="btn ghost sm" data-cal-delete>Delete</button><span class="sp"></span>' : '') + '<button type="button" class="btn ghost sm" data-cal-close>Close</button><button type="submit" class="btn block" style="width:auto;margin:0;padding:0 16px">' + (isEdit ? 'Save changes' : 'Add to calendar') + '</button></div><div class="cal-error" hidden></div></form>';
    document.body.appendChild(wrap);
    var form = wrap.querySelector('form');
    var photoChange; // undefined: leave it; a data URL: set it; null: remove it
    var photoInput = wrap.querySelector('[data-cal-photo-file]');
    if (photoInput) photoInput.addEventListener('change', function () {
      var file = photoInput.files && photoInput.files[0]; if (!file) return;
      shrinkPhoto(file).then(function (dataUrl) {
        photoChange = dataUrl;
        var prev = wrap.querySelector('[data-cal-photo-prev]'); if (prev) prev.innerHTML = '<img src="' + dataUrl + '" alt="">';
        var rm = wrap.querySelector('[data-cal-photo-remove]'); if (rm) rm.style.display = ''; // .btn outranks [hidden]
      }).catch(showError);
    });
    wrap.addEventListener('click', function (e) {
      if (e.target.closest('[data-cal-photo-remove]')) { photoChange = null; var prev = wrap.querySelector('[data-cal-photo-prev]'); if (prev) prev.innerHTML = svg('ob-cal'); e.target.closest('[data-cal-photo-remove]').style.display = 'none'; if (photoInput) photoInput.value = ''; return; }
      if (e.target.closest('[data-cal-close]')) { closeModal(); return; } // outside clicks keep the form (founder 2026-09-27)
      var ob = e.target.closest('[data-cal-online]');
      if (ob) { var urlField = wrap.querySelector('[data-cal-online-url]'); if (urlField) urlField.hidden = !ob.checked; return; }
      var kb = e.target.closest('[data-kind]'); if (kb) { wrap.querySelectorAll('[data-kind]').forEach(function (b) { b.classList.toggle('on', b === kb); }); var pf = wrap.querySelector('.illo-field'); if (pf && window.ChurpayIllos) { pf.setAttribute('data-extra', kb.getAttribute('data-kind')); window.ChurpayIllos.refresh(pf); } var note = wrap.querySelector('[data-cal-service-note]'); if (note) note.hidden = kb.getAttribute('data-kind') !== 'SERVICE'; return; }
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
      if (wrap.querySelector('.illo-field')) body.illo = String(f.get('illo') || '').trim() || null;
      if (photoChange !== undefined) body.photo = photoChange;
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
  /* The poster that runs on every service that has none of its own (founder 2026-11-26). */
  function openPosterModal() {
    closeModal();
    var now = state.data && state.data.allServicesPosterUrl || '';
    var wrap = document.createElement('div'); wrap.className = 'sunset-modal-backdrop'; wrap.id = 'betaCalendarModal';
    wrap.innerHTML = '<form class="modal cal-modal"><div class="mh"><div><b>Poster for all services</b></div><i class="ti ti-x" data-cal-close></i></div>' +
      '<div class="fld cal-photo cal-all-poster"><div class="cal-photo-row"><div class="cal-photo-prev" data-cal-photo-prev>' + (now ? '<img src="' + esc(now) + '" alt="">' : svg('ob-cal')) + '</div><div class="cal-photo-acts"><label class="btn ghost sm">' + (now ? 'Change poster' : 'Choose a poster') + '<input type="file" accept="image/png,image/jpeg,image/webp" data-cal-photo-file hidden></label><button type="button" class="btn ghost sm" data-cal-photo-remove' + (now ? '' : ' style="display:none"') + '>Remove</button></div></div></div>' +
      '<div class="mf"><span class="sp"></span><button type="button" class="btn ghost sm" data-cal-close>Close</button><button type="submit" class="btn block" style="width:auto;margin:0;padding:0 16px">Save</button></div><div class="cal-error" hidden></div></form>';
    document.body.appendChild(wrap);
    var change; // undefined: leave it; a data URL: set it; null: remove it
    var input = wrap.querySelector('[data-cal-photo-file]');
    function showError(err) { var box = wrap.querySelector('.cal-error'); if (box) { box.hidden = false; box.textContent = err.message || 'Could not save.'; } }
    input.addEventListener('change', function () {
      var file = input.files && input.files[0]; if (!file) return;
      shrinkPhoto(file).then(function (dataUrl) { change = dataUrl; wrap.querySelector('[data-cal-photo-prev]').innerHTML = '<img src="' + dataUrl + '" alt="">'; wrap.querySelector('[data-cal-photo-remove]').style.display = ''; }).catch(showError);
    });
    wrap.addEventListener('click', function (e) {
      if (e.target.closest('[data-cal-photo-remove]')) { change = null; wrap.querySelector('[data-cal-photo-prev]').innerHTML = svg('ob-cal'); e.target.closest('[data-cal-photo-remove]').style.display = 'none'; input.value = ''; return; }
      if (e.target.closest('[data-cal-close]')) closeModal();
    });
    wrap.querySelector('form').addEventListener('submit', function (e) {
      e.preventDefault();
      if (change === undefined) { closeModal(); return; }
      var btn = wrap.querySelector('button[type="submit"]'); btn.disabled = true;
      api('/api/admin/church-life/services-poster', { method: 'PUT', body: { poster: change } })
        .then(function () { closeModal(); load(); calendarChanged(); toast(change ? 'The poster now runs on all services' : 'The poster for all services is removed'); })
        .catch(function (err) { btn.disabled = false; showError(err); });
    });
  }
  // A phone photo is several MB: shrink it to at most 1280px and about 900 KB of JPEG before it is sent.
  function shrinkPhoto(file) {
    return new Promise(function (resolve, reject) {
      if (!/^image\/(png|jpe?g|webp)$/i.test(String(file.type || ''))) return reject(new Error('Use a JPG, PNG or WebP picture.'));
      var reader = new FileReader();
      reader.onerror = function () { reject(new Error('Could not read that picture.')); };
      reader.onload = function () {
        var img = new Image();
        img.onerror = function () { reject(new Error('Could not open that picture.')); };
        img.onload = function () {
          var canvas = document.createElement('canvas'); var ctx = canvas.getContext('2d');
          var sizes = [1280, 1024, 800], qualities = [0.82, 0.72, 0.62];
          for (var s = 0; s < sizes.length; s += 1) {
            var ratio = Math.min(1, sizes[s] / Math.max(img.naturalWidth || 1, img.naturalHeight || 1));
            canvas.width = Math.max(1, Math.round((img.naturalWidth || 1) * ratio)); canvas.height = Math.max(1, Math.round((img.naturalHeight || 1) * ratio));
            ctx.fillStyle = '#fff'; ctx.fillRect(0, 0, canvas.width, canvas.height); ctx.drawImage(img, 0, 0, canvas.width, canvas.height);
            for (var q = 0; q < qualities.length; q += 1) { var out = canvas.toDataURL('image/jpeg', qualities[q]); if (out.length <= 1200000) return resolve(out); }
          }
          reject(new Error('That picture is too large. Use a smaller one.'));
        };
        img.src = String(reader.result || '');
      };
      reader.readAsDataURL(file);
    });
  }
  function toast(text) { var t = document.createElement('div'); t.className = 'band cal-toast'; t.textContent = text; document.body.appendChild(t); window.setTimeout(function () { t.remove(); }, 3200); }

  document.addEventListener('click', function (e) {
    var host = e.target.closest('#betaLifeCalendar'); if (!host) return;
    var vw = e.target.closest('[data-cal-view]'); if (vw) { setView(vw.getAttribute('data-cal-view')); return; }
    var st = e.target.closest('[data-cal-step]'); if (st) { step(Number(st.getAttribute('data-cal-step'))); return; }
    if (e.target.closest('[data-cal-today]')) { var n = new Date(); state.month = n.getMonth(); state.weekStart = isoLocal(mondayOf(n)); goYear(n.getFullYear()); return; }
    if (e.target.closest('[data-cal-past]')) { state.showPast = !state.showPast; render(); return; }
    var om = e.target.closest('[data-cal-open-month]'); if (om) { state.month = Number(om.getAttribute('data-cal-open-month')); setView('month'); return; }
    var ad = e.target.closest('[data-cal-add-date]'); if (ad) { openModal(null, null, ad.getAttribute('data-cal-add-date')); return; }
    if (e.target.closest('[data-cal-reload]')) { load(); return; }
    if (e.target.closest('[data-cal-add]')) { openModal(null); return; }
    var am = e.target.closest('[data-cal-add-month]'); if (am) { openModal(null, Number(am.getAttribute('data-cal-add-month'))); return; }
    var pk = e.target.closest('[data-cal-pick]'); if (pk) { state.picked = pk.getAttribute('data-cal-pick'); render(); return; }
    if (e.target.closest('[data-cal-all-poster]')) { openPosterModal(); return; }
    var sv = e.target.closest('[data-cal-service]'); if (sv) { var svc = findService(sv.getAttribute('data-cal-service')); if (svc && typeof window.BetaServiceEdit === 'function') window.BetaServiceEdit({ serviceId: svc.serviceId, serviceName: svc.title, serviceDate: svc.date, startsAtTime: svc.time || '', endsAtTime: svc.endTime || '', location: svc.venue || '', onlineUrl: svc.onlineUrl || '', notes: svc.notes || '', published: svc.published !== false, illo: svc.illo || '', posterFor: svc.imageUrl && svc.imageUrl !== svc.allServicesImageUrl ? 'this' : 'all' }); return; }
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
      var pf = new Date(String(activePeriod().from).slice(0, 10) + 'T00:00:00'); if (!isNaN(pf)) { state.month = pf.getMonth(); state.weekStart = isoLocal(mondayOf(pf)); }
      var y = Number(String(activePeriod().from).slice(0, 4));
      if (y && y !== state.year) { state.year = y; state.data = null; if (visible) load(); else render(); } else render();
      var focus = host && host.querySelector('.cal-period'); if (visible && focus) focus.scrollIntoView({ block: 'nearest', behavior: 'smooth' });
    },
    reload: load
  };
  document.addEventListener('beta:live-rendered', loadWhenVisible);
  var lastFresh = 0;
  document.addEventListener('beta:live-rendered', function (e) {
    if (!e.detail || e.detail.panel !== 'all' || !state.data || state.loading || Date.now() - lastFresh < 3000) return;
    var host = document.getElementById('betaLifeCalendar'); if (!host || !host.offsetParent || document.getElementById('betaCalendarModal')) return;
    lastFresh = Date.now(); load();
  });
  window.setInterval(loadWhenVisible, 600);
  if (document.readyState === 'loading') document.addEventListener('DOMContentLoaded', render); else render();
})();
