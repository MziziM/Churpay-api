/* admin/ron-charts.js — instrument-style charts for the ron-skin mockup.
   Hairline bars and a thin ring, drawn on the same canvas ids beta.html
   already uses (cpHomeArea, cpHomeFunds, cpHomeRecon). Sample data only. */
(function () {
  var css = getComputedStyle(document.documentElement);
  var C = function (n, f) { return (css.getPropertyValue(n) || f).trim() || f; };
  var teal = C('--teal', '#09A895'), ok = C('--ok', '#1D9E75'), bad = C('--bad', '#D85A30'),
      faint = '#C9CFD8', ink = C('--ink', '#0F172A');

  function ctx(id) {
    var c = document.getElementById(id); if (!c) return null;
    var dpr = window.devicePixelRatio || 1, w = c.clientWidth || c.parentNode.clientWidth, h = c.clientHeight || c.parentNode.clientHeight;
    c.width = w * dpr; c.height = h * dpr;
    var x = c.getContext('2d'); x.scale(dpr, dpr); x.font = '10.5px "Codec Pro", system-ui, sans-serif';
    return { x: x, w: w, h: h };
  }

  // Giving trend: 30 hairline bars, Sundays emphasised, refunds below the line.
  var a = ctx('cpHomeArea');
  if (a) {
    var days = [3.2,1.1,0.9,1.4,2.1,1.8,2.6, 12.4,1.3,0.8,1.9,2.3,1.6,3.1, 14.8,1.0,1.2,2.4,1.5,2.0,3.4, 16.9,1.4,0.7,1.8,2.2,1.9,3.8, 18.6,1.1];
    var refunds = {9:0.5, 22:0.8};
    var max = 20, base = a.h - 22, top = 10, gap = a.w / days.length;
    a.x.strokeStyle = faint; a.x.lineWidth = 1;
    days.forEach(function (v, i) {
      var x = Math.round(i * gap + gap / 2) + .5, hh = (v / max) * (base - top);
      a.x.beginPath(); a.x.strokeStyle = (i % 7 === 0) ? ok : faint; a.x.lineWidth = (i % 7 === 0) ? 2 : 1;
      a.x.moveTo(x, base); a.x.lineTo(x, base - hh); a.x.stroke();
      if (refunds[i]) { a.x.beginPath(); a.x.strokeStyle = bad; a.x.lineWidth = 2; a.x.moveTo(x, base + 2); a.x.lineTo(x, base + 2 + refunds[i] * 10); a.x.stroke(); }
    });
    a.x.fillStyle = '#98A2B3';
    ['1 Aug','8','15','22','29'].forEach(function (l, i) { a.x.fillText(l, i * 7 * gap + 2, a.h - 4); });
    a.x.textAlign = 'right'; a.x.fillText('R18,6k', a.w - 2, 12);
  }

  // Giving by fund: four clusters of hairlines, cluster width = share.
  var f = ctx('cpHomeFunds');
  if (f) {
    var funds = [['Tithe', 65, teal], ['Offering', 20, '#8A94A0'], ['Building', 12, '#F59E0B'], ['Missions', 3, '#C9CFD8']];
    var x0 = 0, base2 = f.h - 20;
    funds.forEach(function (fd) {
      var w = (fd[1] / 100) * f.w, n = Math.max(2, Math.floor(w / 5));
      f.x.strokeStyle = fd[2]; f.x.lineWidth = 1;
      for (var i = 0; i < n; i++) { var x = Math.round(x0 + i * 5) + .5, hh = 30 + ((i * 37) % 60); f.x.beginPath(); f.x.moveTo(x, base2); f.x.lineTo(x, base2 - hh); f.x.stroke(); }
      if (w > 48) { f.x.fillStyle = ink; f.x.textAlign = 'left'; f.x.fillText(fd[0] + ' ' + fd[1] + '%', x0 + 2, f.h - 5); }
      x0 += w + 6;
    });
  }

  // Reconciliation: thin ring, three segments.
  var r = ctx('cpHomeRecon');
  if (r) {
    var cx = r.w / 2, cy = r.h / 2, rad = Math.min(r.w, r.h) / 2 - 6, segs = [[0.86, ok], [0.10, '#F59E0B'], [0.04, bad]], start = -Math.PI / 2;
    r.x.lineWidth = 6; r.x.lineCap = 'butt';
    segs.forEach(function (s) { var end = start + s[0] * Math.PI * 2; r.x.beginPath(); r.x.strokeStyle = s[1]; r.x.arc(cx, cy, rad, start + 0.03, end - 0.03); r.x.stroke(); start = end; });
  }
})();
