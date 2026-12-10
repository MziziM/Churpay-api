/* beta-gear.js — Money › Sound and camera (founder 2026-10-27: "camera and sound gear store", "target market is churches
   that are starting"; plan BQ6Kqjzf7mVWASRq1BMNac). Under test: shown only when the owner switched it on for the
   church (beta-labs.js). Free sound and camera items on Pass it on come first, then three packs that build on each
   other. "Raise for this" makes a fund with a target the members give to; "Order" waits for the pastor or the
   treasurer, then goes to the dealer; on delivery each item joins the asset register. API: /api/admin/gear
   (src/routes.pass-it-on.js). */
(function () {
  var TOKEN_KEY = 'churpay.admin.token';
  var state = { host: null, data: null, error: '' };
  function $(s, r) { return (r || document).querySelector(s); }
  function esc(v) { return String(v == null ? '' : v).replace(/[&<>"]/g, function (c) { return { '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;' }[c]; }); }
  function svg(id) { return '<svg viewBox="0 0 64 60" aria-hidden="true"><use href="#' + id + '"/></svg>'; }
  function stw(kind, text) { var icon = { ok: 'circle-check-filled', new: 'sparkles', wait: 'clock', late: 'alert-circle', off: 'circle' }[kind] || 'circle'; return '<em class="stw ' + kind + '"><i class="ti ti-' + icon + '"></i>' + esc(text) + '</em>'; }
  function rand(n) { return 'R' + Math.round(Number(n) || 0).toLocaleString('en-ZA').replace(/[  ,]/g, ' '); }
  function day(iso) { if (!iso) return ''; var d = new Date(String(iso).slice(0, 10) + 'T12:00:00'); return isNaN(d) ? '' : d.toLocaleDateString('en-ZA', { day: 'numeric', month: 'short', year: 'numeric' }); }
  function api(path, options) {
    options = options || {};
    var headers = { 'Content-Type': 'application/json' };
    try { var token = localStorage.getItem(TOKEN_KEY); if (token) headers.Authorization = 'Bearer ' + token; } catch (e) {}
    return fetch(path, { method: options.method || 'GET', headers: headers, body: options.body ? JSON.stringify(options.body) : undefined, credentials: 'same-origin' })
      .then(function (res) { return res.text().then(function (text) { var json; try { json = text ? JSON.parse(text) : {}; } catch (e) { json = {}; } if (!res.ok) { var err = new Error(json.error || ('Could not complete that (' + res.status + ')')); err.code = json.code; throw err; } return json; }); });
  }
  function toast(text) { var t = document.createElement('div'); t.className = 'band cal-toast'; t.textContent = text; document.body.appendChild(t); window.setTimeout(function () { t.remove(); }, 3200); }
  function d() { return state.data || {}; }
  function me() { return d().me || {}; }
  function row(icon, title, small, kind, word, attrs) { return '<div' + (attrs || '') + '>' + svg(icon) + '<span><b>' + esc(title) + '</b><small>' + esc(small) + '</small></span>' + stw(kind, word) + '</div>'; }
  function pack(id) { return (d().packs || []).filter(function (p) { return p.id === id; })[0]; }
  function raiseFor(id) { return (d().raises || []).filter(function (r) { return r.packId === id; })[0]; }
  function openOrderFor(id) { return (d().orders || []).filter(function (o) { return o.packId === id && (o.status === 'ASKED' || o.status === 'ORDERED'); })[0]; }
  var ORDER = { ASKED: ['wait', 'Waiting for a yes'], ORDERED: ['new', 'Ordered'], DELIVERED: ['ok', 'Delivered'], DECLINED: ['late', 'Not ordered'], CANCELLED: ['off', 'Cancelled'] };

  function render() {
    var host = state.host; if (!host) return;
    if (!state.data) { host.innerHTML = '<div class="sunset-overview plans"><div class="rows skel"><div></div><div></div><div></div></div>' + (state.error ? '<p class="tiny">' + esc(state.error) + '</p>' : '') + '</div>'; return; }
    var x = d();
    var free = (x.free || []).map(function (g) {
      return '<div class="act" role="button" tabindex="0" data-gear-free>' + svg(g.kind === 'CAMERA' ? 'ob-camera' : g.kind === 'MUSIC' ? 'ob-keyboard' : 'ob-mixer') + '<span><b>' + esc(g.title) + '</b><small>' + esc([g.churchName, g.area, g.province, g.conditionLabel].filter(Boolean).join(' · ')) + '</small></span>' + stw('new', 'Free') + '</div>';
    }).join('');
    var packs = (x.packs || []).map(function (p) {
      var r = raiseFor(p.id), o = openOrderFor(p.id);
      var got = r ? Math.min(100, Math.round((r.raised / r.target) * 100)) : 0, rr = 9, cc = 2 * Math.PI * rr;
      // raised against the target as a small pie (founder 2026-12-10: "replace all bars pie graphs")
      var bar = r ? '<div class="gear-pie"><svg viewBox="0 0 24 24" width="34" height="34" aria-hidden="true"><circle cx="12" cy="12" r="' + rr + '" fill="none" stroke="var(--chart-data-soft)" stroke-width="6"/><circle cx="12" cy="12" r="' + rr + '" fill="none" stroke="var(--chart-data)" stroke-width="6" stroke-dasharray="' + (got / 100 * cc).toFixed(2) + ' ' + cc.toFixed(2) + '" transform="rotate(-90 12 12)"/></svg><b>' + got + '%</b></div><small class="gear-raised">' + rand(r.raised) + ' of ' + rand(r.target) + ' given to ' + esc(r.fundName) + (r.targetDate ? ' · by ' + day(r.targetDate) : '') + '</small>' : '';
      var acts = o ? stw((ORDER[o.status] || ['off'])[0], o.ref + ' · ' + (ORDER[o.status] || ['', o.status])[1])
        : (r ? '' : '<button type="button" class="chip dark" data-gear-raise="' + esc(p.id) + '">Raise for this</button>') + '<button type="button" class="chip' + (r && r.raised >= r.target ? ' dark' : '') + '" data-gear-order="' + esc(p.id) + '">Order</button>';
      return '<div class="gear-pack"><div class="gear-pic">' + svg(p.illo) + svg(p.illo2) + '</div><b>' + p.step + ' · ' + esc(p.name) + '</b><small>' + esc(p.blurb) + '</small>' +
        '<ul>' + (p.items || []).map(function (i) { return '<li>' + esc(i) + '</li>'; }).join('') + '</ul>' +
        '<div class="gear-price">' + (p.estimate ? '≈ ' : '') + rand(p.price) + ' <small>' + (p.estimate ? 'estimate, the dealer confirms' : 'shop price today') + '</small></div>' + bar +
        '<div class="fopts">' + acts + '</div></div>';
    }).join('');
    var orders = (x.orders || []).map(function (o) {
      var p = pack(o.packId) || {}; var st = ORDER[o.status] || ['off', o.status];
      var word = o.status === 'ASKED' && (o.askedBy !== me().id || (x.approvers || 0) <= 1) ? stw('wait', 'Your yes?') : stw(st[0], st[1]);
      return '<div class="act" role="button" tabindex="0" data-gear-open="' + esc(o.id) + '">' + svg(p.illo || 'ob-mixer') + '<span><b>' + esc(o.ref + ' · ' + (p.name || o.packId)) + '</b><small>' + esc([rand(o.price), o.askedByName ? 'asked by ' + o.askedByName : '', day(o.createdAt)].filter(Boolean).join(' · ')) + '</small></span>' + word + '</div>';
    }).join('');
    host.innerHTML = '<div class="sunset-overview plans">' + (state.error ? '<p class="tiny">' + esc(state.error) + '</p>' : '') +
      (free ? '<section class="card sunset"><h3>Free first</h3><div class="sub">Sound and camera gear churches are giving away on Pass it on, your province first</div><div class="rows">' + free + '</div></section>' : '') +
      '<section class="card sunset"><h3>Sound and camera</h3><div class="sub">Under test · packs for a church that is starting, each one building on the last</div><div class="gear-packs">' + packs + '</div>' +
      '<p class="tiny" style="margin:10px 4px 0">Raise for this makes a fund your members give to in the app. An order waits for the pastor or the treasurer, then goes to the dealer, who invoices the church; the church pays by EFT.</p></section>' +
      (orders ? '<section class="card sunset"><h3>Orders</h3><div class="sub">Each delivered item joins the asset register</div><div class="rows">' + orders + '</div></section>' : '') + '</div>';
  }

  function closeModal() { var m = $('#betaGearModal'); if (m) m.remove(); }
  function modal(title, sub, inner) {
    closeModal();
    var wrap = document.createElement('div'); wrap.className = 'sunset-modal-backdrop'; wrap.id = 'betaGearModal';
    wrap.innerHTML = '<form class="modal"><div class="mh"><div><b>' + esc(title) + '</b><span>' + esc(sub || '') + '</span></div><i class="ti ti-x" data-gear-close></i></div>' + inner + '</form>';
    document.body.appendChild(wrap);
    wrap.addEventListener('click', function (e) { if (e.target.closest('[data-gear-close]')) closeModal(); });
    return wrap;
  }
  function showError(wrap, err) { var box = $('.cal-error', wrap); if (!box) { toast((err && err.message) || 'Could not save.'); return; } box.hidden = false; box.textContent = (err && err.message) || 'Could not save.'; }
  function busy(btn, on) { if (btn) btn.disabled = !!on; }

  function raiseForm(p) {
    var wrap = modal('Raise for this · ' + p.name, 'A fund your members give to in the app',
      '<label class="fld"><span>Fund name (members see this)</span><input name="name" maxlength="80" required value="' + esc('Our ' + p.name.toLowerCase()) + '"></label>' +
      '<label class="fld"><span>Target (R)</span><input name="target" inputmode="decimal" value="' + esc(Math.round(p.price)) + '"></label>' +
      '<label class="fld"><span>By (optional)</span><input name="targetDate" type="date"></label>' +
      '<p class="tiny" style="margin:4px">When the members have given the target, Order is ready, paid from this fund.</p>' +
      '<div class="cal-error" hidden></div><div class="mf"><button type="button" class="btn ghost sm" data-gear-close>Cancel</button><span class="sp"></span><button type="submit" class="chip dark">Start the fund</button></div>');
    var form = $('form', wrap);
    form.addEventListener('submit', function (e) {
      e.preventDefault(); var b = $('button[type="submit"]', wrap); busy(b, true);
      api('/api/admin/gear/raise', { method: 'POST', body: { packId: p.id, name: form.name.value, target: form.target.value, targetDate: form.targetDate.value || null } })
        .then(function (r) { closeModal(); toast('Fund started · ' + r.fund.name + ' is in the members’ app'); load(); })
        .catch(function (err) { busy(b, false); showError(wrap, err); });
    });
  }
  function orderForm(p) {
    var r = raiseFor(p.id);
    var wrap = modal('Order · ' + p.name, (p.estimate ? '≈ ' : '') + rand(p.price) + (p.estimate ? ' · the dealer confirms the price' : ''),
      '<div class="rows">' + (p.items || []).map(function (i) { return row(p.illo, i, '', 'ok', 'In the pack'); }).join('') + '</div>' +
      (r ? '<p class="tiny" style="margin:8px 4px">' + rand(r.raised) + ' of ' + rand(r.target) + ' given to ' + esc(r.fundName) + '.</p>' : '') +
      '<label class="fld"><span>A note for the dealer (optional)</span><textarea name="note" rows="2" maxlength="500" placeholder="We meet in a school hall; deliver on a weekday"></textarea></label>' +
      '<div class="cal-error" hidden></div><div class="mf"><button type="button" class="btn ghost sm" data-gear-close>Cancel</button><span class="sp"></span><button type="submit" class="chip dark">Send for a yes</button></div>');
    var form = $('form', wrap);
    form.addEventListener('submit', function (e) {
      e.preventDefault(); var b = $('button[type="submit"]', wrap); busy(b, true);
      api('/api/admin/gear/order', { method: 'POST', body: { packId: p.id, note: form.note.value } })
        .then(function (res) { closeModal(); toast(res.ref + ' · it waits for the pastor or the treasurer'); load(); })
        .catch(function (err) { busy(b, false); showError(wrap, err); });
    });
  }
  function openOrder(o) {
    var x = d(); var p = pack(o.packId) || { items: [] };
    var st = ORDER[o.status] || ['off', o.status];
    var parts = ['<div class="rows">' + row(p.illo || 'ob-mixer', p.name || o.packId, [rand(o.price), o.askedByName ? 'asked by ' + o.askedByName : '', day(o.createdAt)].filter(Boolean).join(' · '), st[0], st[1]) +
      (o.approvedByName ? row('ob-cert', (o.status === 'DECLINED' ? 'No from ' : 'Yes from ') + o.approvedByName, [day(o.approvedAt), o.declineReason].filter(Boolean).join(' · '), o.status === 'DECLINED' ? 'late' : 'ok', o.status === 'DECLINED' ? 'No' : 'Yes') : '') +
      (o.deliveredAt ? row('ob-tools', 'Delivered ' + day(o.deliveredAt), o.assetCount + ' items added to the asset register', 'ok', 'Register') : '') + '</div>'];
    if (o.note) parts.push('<div class="fld"><span>Note for the dealer</span><p style="margin:4px 0 0">' + esc(o.note) + '</p></div>');
    var foot = '';
    if (o.status === 'ASKED') {
      var self = o.askedBy === me().id && (x.approvers || 0) > 1;
      parts.push(self ? '<p class="tiny" style="margin:4px">Someone other than the person who asked says yes.</p>' : '<label class="fld"><span>To say no, why</span><input name="reason" maxlength="500"></label>');
      foot = '<button type="button" class="btn ghost sm danger" data-gear-cancel>Cancel the order</button><span class="sp"></span>' + (self ? '' : '<button type="button" class="btn ghost sm" data-gear-yes="DECLINED">Do not order</button><button type="button" class="chip dark" data-gear-yes="APPROVED">Yes, order it</button>');
    } else if (o.status === 'ORDERED') {
      var items = (p.items || []).filter(function (i) { return !/^(stand and cable|set up|takes the|room for)/i.test(i); });
      parts.push('<div class="fld"><span>When it arrives: serial numbers (optional)</span>' + items.map(function (i, n) { return '<input name="serial' + n + '" maxlength="80" placeholder="' + esc(i) + '" style="margin-top:6px">'; }).join('') + '</div>' +
        '<label class="fld"><span>Warranty (months)</span><input name="warranty" inputmode="numeric" value="12"></label>');
      foot = '<span class="sp"></span><button type="button" class="chip dark" data-gear-delivered>It arrived</button>';
    } else foot = '<span class="sp"></span>';
    var wrap = modal(o.ref, p.name || '', parts.join('') + '<div class="cal-error" hidden></div><div class="mf"><button type="button" class="btn ghost sm" data-gear-close>Close</button>' + foot + '</div>');
    wrap.addEventListener('click', function (e) {
      var y = e.target.closest('[data-gear-yes]');
      if (y) {
        var decision = y.getAttribute('data-gear-yes'); var reason = $('[name="reason"]', wrap);
        if (decision === 'DECLINED' && (!reason || !reason.value.trim())) { showError(wrap, new Error('To say no, type why.')); return; }
        busy(y, true);
        api('/api/admin/gear/orders/' + o.id + '/yes', { method: 'POST', body: { decision: decision, reason: reason ? reason.value : '' } })
          .then(function () { closeModal(); toast(decision === 'DECLINED' ? 'Not ordered' : 'Ordered · the dealer has it by email'); load(); })
          .catch(function (err) { busy(y, false); showError(wrap, err); });
        return;
      }
      var c = e.target.closest('[data-gear-cancel]');
      if (c) {
        if (c.getAttribute('data-confirm') !== '1') { c.setAttribute('data-confirm', '1'); c.textContent = 'Press again to cancel'; return; }
        busy(c, true);
        api('/api/admin/gear/orders/' + o.id + '/cancel', { method: 'POST', body: {} }).then(function () { closeModal(); toast('Cancelled'); load(); }).catch(function (err) { busy(c, false); showError(wrap, err); });
        return;
      }
      var dl = e.target.closest('[data-gear-delivered]');
      if (dl) {
        var serials = Array.prototype.map.call(wrap.querySelectorAll('[name^="serial"]'), function (i) { return i.value; });
        busy(dl, true);
        api('/api/admin/gear/orders/' + o.id + '/delivered', { method: 'POST', body: { serials: serials, warrantyMonths: ($('[name="warranty"]', wrap) || {}).value } })
          .then(function (r) { closeModal(); toast('Delivered · ' + r.assets + ' items are on your asset register'); load(); })
          .catch(function (err) { busy(dl, false); showError(wrap, err); });
      }
    });
  }

  function load() {
    return api('/api/admin/gear').then(function (json) { state.data = json; state.error = ''; render(); })
      .catch(function (err) { state.error = err.message; render(); });
  }
  function bind(host) {
    if (host.__gearBound) return; host.__gearBound = true;
    host.addEventListener('click', function (e) {
      var r = e.target.closest('[data-gear-raise]'); if (r) { var p = pack(r.getAttribute('data-gear-raise')); if (p) raiseForm(p); return; }
      var o = e.target.closest('[data-gear-order]'); if (o) { var p2 = pack(o.getAttribute('data-gear-order')); if (p2) orderForm(p2); return; }
      var op = e.target.closest('[data-gear-open]'); if (op) { var x = (d().orders || []).filter(function (y) { return y.id === op.getAttribute('data-gear-open'); })[0]; if (x) openOrder(x); return; }
      if (e.target.closest('[data-gear-free]')) {
        // the item opens on Church Life › Pass it on
        var life = document.querySelector('#nav button[data-tab="life"]'); if (life) life.click();
        window.setTimeout(function () { var pill = document.querySelector('.panel[data-panel="life"] .section-tabs button[data-section="pass-it-on"]'); if (pill) pill.click(); }, 150);
      }
    });
    host.addEventListener('keydown', function (e) { var t = e.target.closest && e.target.closest('[data-gear-open],[data-gear-free]'); if (t && (e.key === 'Enter' || e.key === ' ')) { e.preventDefault(); t.click(); } });
  }
  var css = document.createElement('style');
  css.textContent = '.gear-packs{display:grid;grid-template-columns:repeat(3,minmax(0,1fr));gap:10px;margin-top:12px}@media (max-width:900px){.gear-packs{grid-template-columns:minmax(0,1fr)}}' +
    '.gear-pack{border:1px solid var(--line);border-radius:18px;padding:12px;display:flex;flex-direction:column;gap:6px;min-width:0}' +
    '.gear-pic{height:86px;border-radius:14px;background:var(--art-pale2,#f3eee6);display:flex;align-items:center;justify-content:center;gap:4px}.gear-pic svg{width:60px;height:56px}' +
    '.gear-pack b{font-weight:500;font-size:14px}.gear-pack>small{font-size:12px;color:var(--muted);line-height:1.4}.gear-pack ul{margin:2px 0 0;padding-left:18px;font-size:12.5px;line-height:1.5}' +
    '.gear-price{font-size:20px;font-weight:500;font-variant-numeric:tabular-nums;margin-top:auto;padding-top:6px}.gear-price small{font-size:11.5px;color:var(--muted);font-weight:400}' +
    '.gear-pie{display:flex;align-items:center;gap:8px;margin-top:8px}.gear-pie b{font-size:13px;font-weight:600;font-variant-numeric:tabular-nums}.gear-bar{height:8px;border-radius:999px;background:var(--art-pale2,#f3eee6);overflow:hidden}.gear-bar i{display:block;height:100%;background:var(--action,#0d9488)}.gear-raised{font-size:11.5px;color:var(--muted)}';
  document.head.appendChild(css);
  window.ChurpayGear = { render: function (host) { state.host = host; bind(host); render(); load(); } };
})();
