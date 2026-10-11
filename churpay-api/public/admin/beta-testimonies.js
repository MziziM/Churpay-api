/* beta-testimonies.js — Church Life › Services › Testimonies (founder 2026-09-29). Members send a testimony from
   Church Life in the app and may ask for a service; each service takes one. Here the church reads it, approves (it
   joins that service's running order as a Testimony item; the date can be moved) or declines with a reason. The
   member hears either way in the app. API: /api/admin/church-life/testimonies (src/testimonies.js). */
(function () {
  var TOKEN_KEY = 'churpay.admin.token';
  var state = { host: null, data: null, tab: 'PENDING', error: '' };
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
  function dayWord(iso) { if (!iso) return ''; var d = new Date(String(iso).slice(0, 10) + 'T12:00:00'); return isNaN(d) ? '' : d.toLocaleDateString('en-ZA', { weekday: 'short', day: 'numeric', month: 'short' }).replace(/,/g, ''); }
  function toast(text) { var t = document.createElement('div'); t.className = 'band cal-toast'; t.textContent = text; document.body.appendChild(t); window.setTimeout(function () { t.remove(); }, 3200); }
  function list() { return (state.data && state.data.testimonies) || []; }
  function mmss(secs) { secs = Number(secs || 0); return Math.floor(secs / 60) + ':' + String(Math.floor(secs % 60)).padStart(2, '0'); }
  function audioFetch(id) {
    var headers = {}; try { var token = localStorage.getItem(TOKEN_KEY); if (token) headers.Authorization = 'Bearer ' + token; } catch (e) {}
    return fetch('/api/admin/church-life/testimonies/' + encodeURIComponent(id) + '/audio', { headers: headers, credentials: 'same-origin' })
      .then(function (r) { if (!r.ok) throw new Error('Could not load the recording'); return r.blob(); });
  }
  // an AMR/3GP recording: no player, a download that fetches with the sign-in token when pressed
  function wireDownload(wrap, id) {
    var a = wrap.querySelector('[data-tm-audio-dl="' + id + '"]'); if (!a) return;
    a.addEventListener('click', function (ev) {
      ev.preventDefault(); a.textContent = 'Downloading…';
      audioFetch(id).then(function (blob) { var url = URL.createObjectURL(blob); var l = document.createElement('a'); l.href = url; l.download = 'testimony-' + id + '.3gp'; document.body.appendChild(l); l.click(); l.remove(); a.textContent = 'Download it'; })
        .catch(function (err) { a.textContent = err.message || 'Could not load the recording'; });
    });
  }
  // voice testimonies (founder 2026-10-10): the recording streams from the API with the sign-in token, into a blob the <audio> tag can play
  function loadAudio(wrap, id) {
    var el = wrap.querySelector('[data-tm-audio="' + id + '"]'), note = wrap.querySelector('[data-tm-audio-note]');
    if (!el) return;
    audioFetch(id)
      .then(function (blob) {
        var url = URL.createObjectURL(blob);
        var dl = function (why) { if (!note) return; note.innerHTML = ''; note.appendChild(document.createTextNode(why + ' ')); var a = document.createElement('a'); a.href = url; a.download = 'testimony-' + id + (/3gpp|amr/.test(blob.type) ? '.3gp' : '.m4a'); a.textContent = 'Download it to listen on your phone or in VLC'; note.appendChild(a); };
        // a phone's AMR/3GP recording: no browser plays it (older Android builds recorded this way; from 1.0.10 it is AAC)
        if (/3gpp|amr/.test(blob.type)) { el.remove(); dl('This recording is in a phone-only format (AMR).'); return; }
        // keep the note until the browser says it can play; if it cannot, the player goes and the note offers the file
        el.addEventListener('error', function () { el.remove(); dl('Chrome could not play this recording' + (el.error && el.error.code ? ' (code ' + el.error.code + ')' : '') + '.'); }, { once: true });
        el.addEventListener('loadedmetadata', function () { if (note) note.remove(); }, { once: true });
        if (note) note.textContent = 'Ready to play.';
        el.preload = 'metadata'; el.src = url;
      })
      .catch(function (err) { if (note) note.textContent = err.message || 'Could not load the recording'; });
  }

  function render() {
    var host = state.host; if (!host) return;
    if (!state.data) { host.innerHTML = '<div class="sunset-overview plans"><div class="rows skel"><div></div><div></div><div></div></div>' + (state.error ? '<p class="tiny">' + esc(state.error) + '</p>' : '') + '</div>'; return; }
    var counts = { PENDING: 0, APPROVED: 0, DECLINED: 0 };
    list().forEach(function (x) { if (counts[x.status] != null) counts[x.status] += 1; });
    var tabs = [['PENDING', 'Waiting'], ['APPROVED', 'Approved'], ['DECLINED', 'Declined']].map(function (tb) {
      return '<button type="button" class="chip' + (state.tab === tb[0] ? ' on' : '') + '" data-tm-tab="' + tb[0] + '">' + esc(tb[1]) + ' · ' + counts[tb[0]] + '</button>';
    }).join('');
    var rows = list().filter(function (x) { return x.status === state.tab; }).map(function (x) {
      var when = x.serviceDate ? dayWord(x.serviceDate) + (x.serviceName ? ' · ' + x.serviceName : '') : 'Not in a service';
      var word = x.status === 'APPROVED' ? stw('ok', 'Approved') : x.status === 'DECLINED' ? stw('late', 'Declined') : stw('wait', 'Waiting');
      if (x.hasAudio) when += ' · voice ' + mmss(x.audioSeconds);
      return '<div class="act" role="button" tabindex="0" data-tm-open="' + esc(x.id) + '">' + svg('ob-mic') + '<span><b>' + esc(x.memberName || 'Member') + ' · ' + esc(x.title) + '</b><small>' + esc(when + ' · sent ' + dayWord(x.createdAt)) + '</small></span>' + word + '</div>';
    }).join('') || '<div class="quiet">' + svg('ob-mic') + '<span><b>' + (state.tab === 'PENDING' ? 'Nothing waiting' : 'None yet') + '</b><small>Members send testimonies from Church Life in the app</small></span>' + stw('off', 'Quiet') + '</div>';
    var free = ((state.data && state.data.services) || []).filter(function (s) { return !s.taken; }).length;
    host.innerHTML = '<div class="sunset-overview plans">' + (state.error ? '<p class="tiny">' + esc(state.error) + '</p>' : '') +
      '<div class="nv-grid hy2" style="grid-template-columns:1.6fr 1fr">' +
      '<section class="card sunset"><h3>Testimonies</h3><div class="sub">What members want to share · approve to put it on the service plan</div><div class="fopts" style="margin:10px 0 4px">' + tabs + '</div><div class="rows">' + rows + '</div></section>' +
      '<section class="card sunset"><h3>How it works</h3><div class="sub">One testimony per service</div><div class="rows">' +
      '<div>' + svg('ob-cal') + '<span><b>Members choose a date</b><small>A service with a testimony shows as taken in the app · ' + free + ' free in the next months</small></span>' + stw('ok', 'Calendar') + '</div>' +
      '<div>' + svg('ob-mic') + '<span><b>Approve</b><small>It joins that service’s running order as a Testimony item; you can move the date</small></span>' + stw('ok', 'Plan') + '</div>' +
      '<div>' + svg('ob-bell') + '<span><b>Decline with a reason</b><small>The member is told in the app, and the date frees up</small></span>' + stw('new', 'Kind') + '</div>' +
      '</div></section></div></div>';
  }

  function closeModal() { var m = document.getElementById('betaTmModal'); if (m) m.remove(); }
  function open(x) {
    closeModal();
    var services = (state.data && state.data.services) || [];
    var opts = '<option value="">Not in a service (read only)</option>' + services.filter(function (s) { return !s.taken || s.id === x.serviceId; }).map(function (s) {
      return '<option value="' + esc(s.id) + '"' + (s.id === x.serviceId ? ' selected' : '') + '>' + esc(dayWord(s.serviceDate) + ' · ' + (s.serviceName || 'Service')) + '</option>';
    }).join('');
    var wrap = document.createElement('div'); wrap.className = 'sunset-modal-backdrop'; wrap.id = 'betaTmModal';
    wrap.innerHTML = '<form class="modal"><div class="mh"><div><b>' + esc(x.title) + '</b><span>' + esc((x.memberName || 'Member') + ' · sent ' + dayWord(x.createdAt)) + '</span></div><i class="ti ti-x" data-tm-close></i></div>' +
      (x.hasAudio ? '<div class="fld"><span>Their recording · ' + esc(mmss(x.audioSeconds)) + (x.audioMime ? ' · ' + esc(String(x.audioMime).replace('audio/', '').toUpperCase()) : '') + '</span>' +
        (/3gpp|amr/i.test(x.audioMime || '') ? '<p class="tiny" data-tm-audio-note style="margin:6px 0 0;font-size:13px;color:var(--ink)">This recording is in a phone-only format (AMR), which no browser plays. <a data-tm-audio-dl="' + esc(x.id) + '" href="#">Download it</a> to listen on a phone or in VLC. From app 1.0.10 recordings are AAC and play here.</p>'
          : '<audio controls preload="none" data-tm-audio="' + esc(x.id) + '" style="display:block;width:100%;height:40px;margin-top:6px"></audio><p class="tiny" data-tm-audio-note style="margin:4px 0 0">Loading the recording…</p>') + '</div>' : '') +
      (x.story ? '<div class="fld"><span>' + (x.hasAudio ? 'Written with it' : 'Their testimony') + '</span><p style="white-space:pre-wrap;margin:6px 0 0;line-height:1.55">' + esc(x.story) + '</p></div>' : '') +
      '<label class="fld"><span>Service they share it in · asked for ' + esc(x.serviceDate ? dayWord(x.serviceDate) : 'none') + '</span><select name="serviceId">' + opts + '</select></label>' +
      '<label class="fld"><span>Time on the running order (minutes)</span><input name="minutes" type="number" min="1" max="30" step="1" value="' + esc(x.minutes || 5) + '"></label>' +
      '<label class="fld"><span>Reason, if you decline (the member sees it)</span><textarea name="reason" rows="2" maxlength="500" placeholder="Please share it at the midweek service instead">' + esc(x.declineReason || '') + '</textarea></label>' +
      '<div class="cal-error" hidden></div>' +
      '<div class="mf"><button type="button" class="btn ghost sm" data-tm-close>Close</button><span class="sp"></span>' +
      (x.status !== 'DECLINED' ? '<button type="button" class="btn ghost sm" data-tm-decline>Decline</button>' : '') +
      '<button type="submit" class="chip dark">' + (x.status === 'APPROVED' ? 'Save' : 'Approve') + '</button></div></form>';
    document.body.appendChild(wrap);
    if (x.hasAudio) { if (/3gpp|amr/i.test(x.audioMime || '')) wireDownload(wrap, x.id); else loadAudio(wrap, x.id); }
    var form = $('form', wrap);
    function showError(err) { var box = $('.cal-error', wrap); box.hidden = false; box.textContent = err.message || 'Could not save.'; }
    wrap.addEventListener('click', function (e) {
      if (e.target.closest('[data-tm-close]')) { closeModal(); return; }
      if (e.target.closest('[data-tm-decline]')) {
        var b = e.target.closest('[data-tm-decline]'); b.disabled = true;
        api('/api/admin/church-life/testimonies/' + x.id + '/decline', { method: 'POST', body: { reason: form.reason.value.trim() } })
          .then(function () { closeModal(); toast('Declined · ' + (x.memberName || 'the member') + ' has been told'); load(); })
          .catch(function (err) { b.disabled = false; showError(err); });
      }
    });
    form.addEventListener('submit', function (e) {
      e.preventDefault(); var b = $('button[type="submit"]', wrap); b.disabled = true;
      api('/api/admin/church-life/testimonies/' + x.id + '/approve', { method: 'POST', body: { serviceId: form.serviceId.value || null, minutes: Number(form.minutes.value) || 5 } })
        .then(function (d) { closeModal(); toast(d.addedToRunningOrder ? 'Approved · added to the service plan' : 'Approved · ' + (x.memberName || 'the member') + ' has been told'); load(); })
        .catch(function (err) { b.disabled = false; showError(err); });
    });
  }

  function load() {
    return api('/api/admin/church-life/testimonies').then(function (d) { state.data = d; state.error = ''; render(); })
      .catch(function (err) { state.error = err.message || 'Could not load testimonies'; if (!state.data) state.data = { testimonies: [], services: [] }; render(); });
  }
  function bind(host) {
    if (host.__tmBound) return; host.__tmBound = true;
    host.addEventListener('click', function (e) {
      var b = e.target.closest('[data-tm-tab]'); if (b) { state.tab = b.getAttribute('data-tm-tab'); render(); return; }
      var r = e.target.closest('[data-tm-open]'); if (r) { var x = list().filter(function (y) { return y.id === r.getAttribute('data-tm-open'); })[0]; if (x) open(x); }
    });
    host.addEventListener('keydown', function (e) { var r = e.target.closest && e.target.closest('[data-tm-open]'); if (r && (e.key === 'Enter' || e.key === ' ')) { e.preventDefault(); r.click(); } });
  }
  window.ChurpayTestimonies = { render: function (host) { state.host = host; bind(host); render(); load(); } };
})();
