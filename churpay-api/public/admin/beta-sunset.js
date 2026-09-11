/* beta-sunset.js — behaviour for the app language on the beta portals.
   Injects the illustration sprite, a hero panel per tab, status words, and failure-state classes.
   Reads window.BETA_SUNSET = { portal: 'admin'|'super'|'support' }. Never touches data calls. */
(function(){
  var cfg = window.BETA_SUNSET || { portal: 'admin' };
  var SPRITE_URL = '/admin/illustrations-sunset.svg.html';

  var HERO = {
    admin: {
      home:   ['il-usher','0 0 150 104','Welcome back{name}.','{church}','ob-church','This Sunday','Services, check-in and the count, in one place.','Church Life','life'],
      giving: ['il-give','0 0 160 150','Finance','{church} · giving, cash, recurring, funds, pledges, 18A','ob-coins','Month close','Reconcile, approve counts, then pay out.','Overview',''],
      people: ['il-camper','0 0 150 104','People','{church} · members, visitors, follow-ups, groups','ob-people','Visitors and follow-ups','Welcome calls and care, this week.','Follow-ups',''],
      life:   ['il-sunday','0 0 392 150','Church Life','{church} · attendance, services, check-in, children, care','ob-church','This Sunday','Check-in opens before the first service.','Services',''],
      forms:  ['il-builder','0 0 150 104','Forms','{church} · church forms, organiser forms, responses, payments','ob-tent','Responses','Registrations, deposits and balances.','Responses',''],
      admin:  ['il-usher','0 0 150 104','Admin','{church} · profile, users, roles, branding, integrations, settings','ob-cert','Setup','Profile, bank, funds, invites.','Checklist','']
    },
    super: {
      pulse:    ['il-hero','0 0 392 190','Pulse','Platform health · churches, payouts, income, alerts','ob-church','Payout run','Review anomalies before the batch goes.','Payouts','money'],
      money:    ['il-give','0 0 160 150','Money','Income, payouts, transactions, funds','ob-coins','Payout batch','Held churches need an owner before the run.','Review batch',''],
      churches: ['il-sunday','0 0 392 150','Churches','Directory, onboarding, members','ob-church','Onboarding','FICA documents waiting for review.','Review queue',''],
      growth:   ['il-camper','0 0 150 104','Growth','Analytics, CRM, marketplace, projects','ob-globe','Demos this week','Bookings from the website and the app store.','Open CRM',''],
      admin:    ['il-usher','0 0 150 104','Admin','Settings, audit, support','ob-cert','Audit','Every owner and support action, today.','Open audit','']
    },
    support: {
      queue:      ['il-usher','0 0 150 104','Support queue','Open issues across churches','ob-gift','Oldest open','Escalations go to the owner.','Open queue',''],
      church360:  ['il-sunday','0 0 392 150','Church 360','One church, everything support may see and do','ob-church','Actions','Resend receipt, resend statement, nudge onboarding, resend verification.','',''],
      onboarding: ['il-builder','0 0 150 104','Onboarding review','FICA documents waiting','ob-cert','Queue','Approve, or request a resubmission with a reason.','Pending',''],
      notes:      ['il-camper','0 0 150 104','Notes','Per-church timeline','ob-more','Latest','What the last person on the case wrote.','','']
    }
  };

  function svgUse(id, vb){ return '<svg viewBox="' + vb + '" aria-hidden="true"><use href="#' + id + '"/></svg>'; }

  function injectSprite(){
    if (document.getElementById('sunsetSprite')) return;
    fetch(SPRITE_URL, { cache: 'force-cache' }).then(function(r){ return r.ok ? r.text() : ''; }).then(function(t){
      if (!t) return;
      var host = document.createElement('div'); host.id = 'sunsetSprite'; host.innerHTML = t;
      document.body.insertBefore(host, document.body.firstChild);
    }).catch(function(){});
  }

  function churchName(){
    var n = document.getElementById('betaChurchName');
    var t = n ? (n.textContent || '').trim() : '';
    return (t && !/workspace|loading/i.test(t)) ? t : '';
  }
  function firstName(){
    var w = document.getElementById('betaWho') || document.querySelector('[data-admin-name]');
    var t = w ? (w.textContent || '').trim().split(' ')[0] : '';
    return t ? ', ' + t : '';
  }

  function heroFor(tab){
    var set = HERO[cfg.portal] || HERO.admin;
    var h = set[tab]; if (!h) return null;
    var church = churchName();
    var title = h[2].replace('{name}', firstName());
    var sub = h[3].replace('{church}', church || (cfg.portal === 'admin' ? 'Your church' : 'Churpay'));
    var el = document.createElement('div'); el.className = 'beta-hero'; el.setAttribute('data-beta-hero', tab);
    el.innerHTML = '<div><h1>' + title + '</h1><p>' + sub + '</p>' +
      '<div class="line">' + svgUse(h[4], '0 0 64 60') + '<div><b>' + h[5] + '</b><span>' + h[6] + '</span></div>' +
      (h[7] ? '<button class="btn ghost" type="button"' + (h[8] ? ' data-jump-tab="' + h[8] + '"' : '') + '>' + h[7] + '</button>' : '') + '</div></div>' +
      '<div class="art">' + svgUse(h[0], h[1]) + '</div>';
    return el;
  }

  function placeHeroes(){
    document.querySelectorAll('.panel[data-panel]').forEach(function(panel){
      var tab = panel.getAttribute('data-panel');
      if (panel.querySelector('[data-beta-hero]')) return;
      var hero = heroFor(tab); if (!hero) return;
      panel.insertBefore(hero, panel.firstChild);
    });
  }
  function refreshHeroText(){
    document.querySelectorAll('[data-beta-hero]').forEach(function(el){
      var tab = el.getAttribute('data-beta-hero'); var fresh = heroFor(tab); if (!fresh) return;
      var p = el.querySelector('p'), h1 = el.querySelector('h1');
      if (p) p.textContent = fresh.querySelector('p').textContent;
      if (h1) h1.textContent = fresh.querySelector('h1').textContent;
    });
  }

  // status words: the beta already picks ok/warn/bad; we only change the word.
  var WORDS = {
    'paid':'Received','confirmed':'Received','cleared':'Received','settled':'Received','completed':'Received','success':'Received','successful':'Received',
    'pending':'On its way','awaiting':'On its way','processing':'On its way','awaiting bank':'On its way','awaiting review':'On its way',
    'recorded':'Counted','verified':'Counted',
    'failed':"Didn't go through",'rejected':"Didn't go through",'abandoned':"Didn't go through",'cancelled':"Didn't go through",'declined':"Didn't go through",
    'needs approval':'Needs you','needs review':'Needs you','flagged':'Needs you'
  };
  function reword(node){
    if (!node || node.getAttribute('data-sunset-word')) return;
    var text = ''; node.childNodes.forEach(function(n){ if (n.nodeType === 3) text += n.nodeValue; });
    var key = text.trim().toLowerCase();
    if (WORDS[key]) {
      node.childNodes.forEach(function(n){ if (n.nodeType === 3) n.nodeValue = ''; });
      node.appendChild(document.createTextNode(WORDS[key]));
      if (WORDS[key] === 'Needs you' || WORDS[key] === "Didn't go through") { node.classList.remove('ok'); node.classList.add('bad'); }
      if (WORDS[key] === 'On its way') { node.classList.remove('ok'); node.classList.remove('bad'); node.classList.add('warn'); }
    }
    node.setAttribute('data-sunset-word', '1');
  }
  function rewordAll(root){ (root || document).querySelectorAll('.st, .beta-row-status').forEach(reword); }

  // failure classes
  function markFailures(){
    document.querySelectorAll('.empty-state').forEach(function(es){
      var b = es.querySelector('b'); var failed = b && /couldn't load|could not load/i.test(b.textContent || '');
      es.classList.toggle('failed', !!failed);
    });
    var foot = document.getElementById('betaLiveStatus');
    if (foot) foot.classList.toggle('failbar', document.body.classList.contains('has-live-errors'));
  }

  function boot(){
    injectSprite(); placeHeroes(); rewordAll(); markFailures();
    var pending = false;
    var mo = new MutationObserver(function(){
      if (pending) return; pending = true;
      requestAnimationFrame(function(){ pending = false; placeHeroes(); refreshHeroText(); rewordAll(); markFailures(); });
    });
    mo.observe(document.body, { childList: true, subtree: true, characterData: true, attributes: true, attributeFilter: ['class'] });
    document.addEventListener('click', function(e){
      var b = e.target.closest('[data-beta-hero] [data-jump-tab]'); if (!b) return;
      var tab = b.getAttribute('data-jump-tab'); var nb = document.querySelector('.nav [data-tab="' + tab + '"]'); if (nb) nb.click();
    });
  }
  if (document.readyState === 'loading') document.addEventListener('DOMContentLoaded', boot); else boot();
})();
