/* beta-church-look.js — Admin › Branding › "Your church in the app" (founder 2026-10-28: "on cover photo can we be
   allowed to drag it to show what we want and ... the modal is not consistent with our modals ... that tick box too
   old"; "drag doesnt show us how it will appear on the app or portal"). The same sunset modal as the calendar: two
   previews, the app's header (also the give page) and the portal's Home banner, each with the logo on it; dragging
   either moves both (kept as percent across and down); then a welcome line and the church's links. */
(function () {
  var TOKEN_KEY = 'churpay.admin.token';
  var KINDS = [['live', 'Watch live', 'youtube.com/@yourchurch/live'], ['website', 'Website', 'yourchurch.co.za'], ['facebook', 'Facebook', 'facebook.com/yourchurch'], ['instagram', 'Instagram', 'instagram.com/yourchurch'], ['youtube', 'YouTube', 'youtube.com/@yourchurch']];

  function esc(v) { return String(v == null ? '' : v).replace(/[&<>"]/g, function (c) { return { '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;' }[c]; }); }
  function svg(id) { return '<svg viewBox="0 0 64 60" aria-hidden="true"><use href="#' + id + '"/></svg>'; }
  function clamp(n) { return Math.max(0, Math.min(100, Math.round(n))); }
  function api(path, options) {
    options = options || {};
    var headers = { 'Content-Type': 'application/json' };
    try { var token = localStorage.getItem(TOKEN_KEY); if (token) headers.Authorization = 'Bearer ' + token; } catch (e) {}
    return fetch(path, { method: options.method || 'GET', headers: headers, body: options.body ? JSON.stringify(options.body) : undefined, credentials: 'same-origin' })
      .then(function (res) { return res.text().then(function (text) { var json; try { json = text ? JSON.parse(text) : {}; } catch (e) { json = {}; } if (!res.ok) throw new Error(json.error || json.message || ('Could not save (HTTP ' + res.status + ').')); return json; }); });
  }
  // A phone photo is several MB: shrink it to at most 1280px and about 1 MB of JPEG before it is sent.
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

  function close() { var m = document.getElementById('betaChurchLookModal'); if (m) m.remove(); document.removeEventListener('keydown', onKey, true); }
  function onKey(e) { if (e.key === 'Escape' && document.getElementById('betaChurchLookModal')) { e.preventDefault(); e.stopPropagation(); close(); } }

  function open() {
    close();
    var live = window.betaLive || {}, church = live.church || {}, look = church.look || {};
    var logo = church.logoUrl || church.logo_url || '';
    var focus = { x: look.coverFocus ? clamp(look.coverFocus.x) : 50, y: look.coverFocus ? clamp(look.coverFocus.y) : 50 };
    var coverSrc = look.coverUrl || '';
    var coverChange; // undefined: leave the photo; a data URL: set it; null: remove it
    var links = {}; (look.links || []).forEach(function (l) { links[l.kind] = l.url; });
    var field = function (k) { return '<label class="fld"><span>' + esc(k[1]) + '</span><input name="' + k[0] + '" type="text" inputmode="url" autocomplete="off" placeholder="' + esc(k[2]) + '" value="' + esc(links[k[0]] || '') + '"></label>'; };

    var empty = '<div class="look-empty">' + svg('ob-camera') + '<b>Add a cover photo</b><span>Your building or your people</span></div>';
    var logoHtml = logo ? '<div class="look-logo"><img alt="" src="' + esc(logo) + '"></div>' : '';
    var nameHtml = '<div class="look-name"><b>' + esc(church.name || 'Your church') + '</b><span data-look-welcome-prev></span></div>';

    var wrap = document.createElement('div'); wrap.className = 'sunset-modal-backdrop'; wrap.id = 'betaChurchLookModal';
    wrap.innerHTML = '<form class="modal look-modal" novalidate><div class="mh"><div><b>Your church in the app</b><span>What members see at the top of Home, Church Life and when they give.</span></div><i class="ti ti-x" data-look-close role="button" aria-label="Close"></i></div>' +
      '<div class="look-previews">' +
      '<div class="look-pv"><small>In the app and on the give page</small><div class="look-phone"><div class="look-cover" data-look-cover>' + empty + logoHtml + '</div>' + nameHtml + '</div></div>' +
      '<div class="look-pv look-pv-wide"><small>On the portal\'s Home</small><div class="look-portal"><div class="look-cover" data-look-cover>' + empty + logoHtml + '</div>' + nameHtml + '<div class="look-portal-lines"><i></i><i></i></div></div></div>' +
      '</div><p class="look-hint" data-look-hint><i class="ti ti-arrows-move"></i>Drag either photo to choose what shows. Both move together.</p>' +
      '<div class="look-acts"><label class="btn ghost sm" data-look-pick><i class="ti ti-photo"></i><span>' + (coverSrc ? 'Change photo' : 'Choose a photo') + '</span><input type="file" accept="image/png,image/jpeg,image/webp" data-look-file hidden></label><button type="button" class="btn ghost sm" data-look-remove' + (coverSrc ? '' : ' style="display:none"') + '><i class="ti ti-trash"></i>Remove</button><small>JPG, PNG or WebP. A wide photo works best.</small></div>' +
      '<label class="fld"><span>Welcome line <i data-look-count></i></span><input name="welcomeLine" type="text" maxlength="140" autocomplete="off" placeholder="Welcome home. Sunday service at 09:00." value="' + esc(look.welcomeLine || '') + '"></label>' +
      '<div class="look-sub">Buttons on Home</div><div class="look-links">' + KINDS.map(function (k) { return field(k); }).join('') + '</div>' +
      '<div class="cal-error" hidden data-look-error></div>' +
      '<div class="mf"><button type="button" class="btn ghost sm" data-look-close>Close</button><button type="submit" class="btn block" style="width:auto;margin:0;padding:0 16px">Save</button></div></form>';
    document.body.appendChild(wrap);
    document.addEventListener('keydown', onKey, true);

    var form = wrap.querySelector('form'), boxes = [].slice.call(wrap.querySelectorAll('[data-look-cover]')), err = wrap.querySelector('[data-look-error]');
    var welcome = form.elements.welcomeLine, count = wrap.querySelector('[data-look-count]'), welcomePrevs = [].slice.call(wrap.querySelectorAll('[data-look-welcome-prev]'));
    var hint = wrap.querySelector('[data-look-hint]');
    var natural = null; // the photo's own size, for how far it can move
    function paint() {
      var src = coverChange === undefined ? coverSrc : (coverChange || '');
      boxes.forEach(function (box) {
        box.classList.toggle('has-photo', !!src);
        box.style.backgroundImage = src ? 'url("' + src.replace(/"/g, '%22') + '")' : '';
        box.style.backgroundPosition = focus.x + '% ' + focus.y + '%';
      });
      hint.style.visibility = src ? '' : 'hidden';
    }
    function loadNatural(src) { natural = null; if (!src) return; var img = new Image(); img.onload = function () { natural = { w: img.naturalWidth, h: img.naturalHeight }; }; img.src = src; }
    function words() { var n = welcome.value.length; count.textContent = n ? n + '/140' : ''; welcomePrevs.forEach(function (el) { el.textContent = welcome.value.trim(); }); }
    paint(); loadNatural(coverSrc); words();
    welcome.addEventListener('input', words);

    // drag either preview: the photo fills its box (cover), so it only moves along the side it overflows there;
    // the point is shared, so the other preview shows the same part at its own shape
    var drag = null;
    boxes.forEach(function (box) {
      box.addEventListener('pointerdown', function (e) {
        if (!box.classList.contains('has-photo') || !natural) return;
        e.preventDefault(); box.setPointerCapture(e.pointerId); box.classList.add('dragging');
        var bw = box.clientWidth, bh = box.clientHeight, scale = Math.max(bw / natural.w, bh / natural.h);
        drag = { box: box, x: e.clientX, y: e.clientY, fx: focus.x, fy: focus.y, ox: natural.w * scale - bw, oy: natural.h * scale - bh };
      });
      box.addEventListener('pointermove', function (e) {
        if (!drag || drag.box !== box) return;
        if (drag.ox > 1) focus.x = clamp(drag.fx - ((e.clientX - drag.x) / drag.ox) * 100);
        if (drag.oy > 1) focus.y = clamp(drag.fy - ((e.clientY - drag.y) / drag.oy) * 100);
        paint();
      });
      var endDrag = function () { drag = null; box.classList.remove('dragging'); };
      box.addEventListener('pointerup', endDrag); box.addEventListener('pointercancel', endDrag);
      box.addEventListener('click', function () { if (!box.classList.contains('has-photo')) wrap.querySelector('[data-look-file]').click(); });
    });

    wrap.querySelector('[data-look-file]').addEventListener('change', function (e) {
      var file = e.target.files && e.target.files[0]; if (!file) return;
      err.hidden = true;
      shrinkPhoto(file).then(function (dataUrl) {
        coverChange = dataUrl; focus = { x: 50, y: 50 }; loadNatural(dataUrl); paint();
        wrap.querySelector('[data-look-pick] span').textContent = 'Change photo';
        wrap.querySelector('[data-look-remove]').style.display = ''; // .btn outranks [hidden]
      }).catch(function (ex) { err.textContent = ex.message; err.hidden = false; });
    });
    wrap.addEventListener('click', function (e) {
      if (e.target.closest('[data-look-close]')) { close(); return; }
      if (e.target.closest('[data-look-remove]')) {
        coverChange = null; focus = { x: 50, y: 50 }; natural = null; paint();
        e.target.closest('[data-look-remove]').style.display = 'none';
        wrap.querySelector('[data-look-pick] span').textContent = 'Choose a photo'; wrap.querySelector('[data-look-file]').value = '';
      }
    });
    form.addEventListener('submit', function (e) {
      e.preventDefault();
      var btn = form.querySelector('[type="submit"]'); btn.disabled = true; btn.textContent = 'Saving…'; err.hidden = true;
      var body = { welcomeLine: welcome.value.trim(), links: {}, coverFocus: { x: focus.x, y: focus.y } };
      KINDS.forEach(function (k) { body.links[k[0]] = String(form.elements[k[0]].value || '').trim(); });
      if (coverChange !== undefined) body.cover = coverChange;
      api('/api/admin/church-look', { method: 'PUT', body: body }).then(function () {
        close();
        if (window.betaReloadLive) window.betaReloadLive('Saved. Members see it the next time they open the app.');
      }).catch(function (ex) {
        err.textContent = ex.message; err.hidden = false; btn.disabled = false; btn.textContent = 'Save';
      });
    });
  }

  window.ChurpayChurchLook = { open: open };
})();
