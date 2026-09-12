/* admin/nexa-charts.js — NexaFlow-style charts on the beta's canvas ids.
   Rounded stacked bars, labelled progress bars, a thick ring. Sample data. */
function nexaCharts() {
  var css = getComputedStyle(document.documentElement);
  var C = function (n, f) { return (css.getPropertyValue(n) || f).trim() || f; };
  var action = C('--nx-action', '#087F73'), tint3 = C('--nx-tint-3', '#A9E2D9'), line = C('--line', '#E6ECEA'),
      faint = C('--faint', '#98A2B3'), ink = C('--ink', '#111827'), ok = C('--ok', '#1D9E75'), bad = C('--bad', '#D85A30'), warn = C('--amber', '#C78312');

  function ctx(id) {
    var c = document.getElementById(id); if (!c) return null;
    var dpr = window.devicePixelRatio || 1, w = c.parentNode.clientWidth, h = c.parentNode.clientHeight;
    c.width = w * dpr; c.height = h * dpr;
    var x = c.getContext('2d'); x.scale(dpr, dpr); x.font = '10px "Codec Pro", system-ui, sans-serif';
    return { x: x, w: w, h: h };
  }
  function rrect(x, X, y, w, h, r) { x.beginPath(); x.roundRect(X, y, w, h, r); x.fill(); }

  // Giving trend: monthly stacked bars (settled dark, pending light), Jan–Sep.
  var a = ctx('cpHomeArea');
  if (a) {
    var months = ['Jan','Feb','Mar','Apr','May','Jun','Jul','Aug','Sep'];
    var settled = [118,126,131,142,138,151,160,166,172], pending = [10,8,12,9,14,11,9,12,14];
    var padL = 30, padB = 20, top = 8, max = 200, plotW = a.w - padL - 6, plotH = a.h - padB - top;
    a.x.fillStyle = faint; a.x.textAlign = 'right';
    [0,50,100,150,200].forEach(function (v) { var y = top + plotH - (v / max) * plotH; a.x.fillText(v ? v + 'k' : '0', padL - 8, y + 3); a.x.strokeStyle = line; a.x.beginPath(); a.x.moveTo(padL, y + .5); a.x.lineTo(a.w - 6, y + .5); a.x.stroke(); });
    var slot = plotW / months.length, bw = Math.min(22, slot * 0.5);
    months.forEach(function (m, i) {
      var X = padL + i * slot + (slot - bw) / 2, hs = (settled[i] / max) * plotH, hp = (pending[i] / max) * plotH, base = top + plotH;
      a.x.fillStyle = tint3; rrect(a.x, X, base - hs - hp, bw, hs + hp, 6);
      a.x.fillStyle = action; rrect(a.x, X, base - hs, bw, hs, 6);
      a.x.fillStyle = faint; a.x.textAlign = 'center'; a.x.fillText(m, X + bw / 2, a.h - 5);
    });
  }

  // Giving by fund: labelled horizontal progress bars with percentages.
  var f = ctx('cpHomeFunds');
  if (f) {
    var funds = [['Tithe', 65, 'R121 170'], ['Offering', 20, 'R37 280'], ['Building', 12, 'R22 370'], ['Missions', 3, 'R5 600']];
    var rowH = f.h / funds.length;
    funds.forEach(function (fd, i) {
      var y = i * rowH + 4;
      f.x.fillStyle = ink; f.x.textAlign = 'left'; f.x.font = '11.5px "Codec Pro", system-ui, sans-serif'; f.x.fillText(fd[0], 0, y + 10);
      f.x.fillStyle = faint; f.x.textAlign = 'right'; f.x.font = '10.5px "Codec Pro", system-ui, sans-serif'; f.x.fillText(fd[2] + '  ·  ' + fd[1] + '%', f.w, y + 10);
      f.x.fillStyle = line; rrect(f.x, 0, y + 17, f.w, 6, 3);
      f.x.fillStyle = i === 0 ? action : tint3; rrect(f.x, 0, y + 17, f.w * fd[1] / 100, 6, 3);
    });
  }

  // Reconciliation: thick rounded ring, one accent segment.
  var r = ctx('cpHomeRecon');
  if (r) {
    var cx = r.w / 2, cy = r.h / 2, rad = Math.min(r.w, r.h) / 2 - 8;
    r.x.lineWidth = 10; r.x.lineCap = 'round';
    r.x.beginPath(); r.x.strokeStyle = line; r.x.arc(cx, cy, rad, 0, Math.PI * 2); r.x.stroke();
    r.x.beginPath(); r.x.strokeStyle = action; r.x.arc(cx, cy, rad, -Math.PI / 2, -Math.PI / 2 + 0.86 * Math.PI * 2); r.x.stroke();
  }
}
if (document.readyState === 'complete') { nexaCharts(); } else { window.addEventListener('load', nexaCharts); }
window.addEventListener('resize', nexaCharts);
