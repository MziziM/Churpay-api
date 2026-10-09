/* Today: everything waiting for the owner, from every tab, in one list at the top of Pulse (founder 2026-10-07). Each
   line opens the tab and pill where it is done. Read from GET /api/super/today; refreshed every five minutes. */
(function(){
  'use strict';
  var TOKEN_KEY='churpay.super.token';
  function make(tag, cls, text){ var n=document.createElement(tag); if(cls) n.className=cls; if(typeof text!=='undefined'&&text!==null) n.textContent=String(text); return n; }
  function icon(name){ var i=make('i','ti ti-'+name); i.setAttribute('aria-hidden','true'); return i; }
  var ICON={'at-risk':'heart-broken',paystack:'scale',delegated:'user-check',runway:'flame',loss:'trending-down','tickets-late':'message-question',incidents:'alert-triangle',goals:'target-arrow',reviews:'messages',policies:'file-text',record:'building',signups:'building-church',invoices:'file-invoice',payouts:'alert-triangle','payouts-stuck':'clock',demos:'presentation','crm-overdue':'phone-call','crm-unassigned':'user-question',alerts:'bell-ringing',tickets:'message-question',projects:'checklist','pay-start':'wallet','pay-approve':'wallet','pay-paid':'wallet',bank:'building-bank',claims:'receipt',leave:'beach',deadline:'calendar-due',documents:'file-certificate',vat:'receipt-tax',kit:'packages'};
  var host=null, timer=null;
  function go(target){
    var tab=target[0], label=target[1];
    var nav=document.querySelector('#nav button[data-tab="'+tab+'"]'); if(nav) nav.click();
    window.setTimeout(function(){
      var bar=document.querySelector('.panel[data-panel="'+tab+'"] .section-tabs'); if(!bar) return;
      // a pill can carry a count after its label ("Onboarding 3"): match the label itself
      var btn=Array.prototype.slice.call(bar.querySelectorAll('button')).filter(function(b){ var l=b.querySelector('.qa-label'); var t=(l?l.textContent:b.textContent).trim(); return t===label||t.indexOf(label)===0; })[0];
      if(btn) btn.click(); window.scrollTo({top:0,behavior:'smooth'});
    },120);
  }
  // first thing under the Pulse banner: the overview cards are added to the panel after the page loads, so move above them
  function place(){
    var panel=host&&host.parentElement; if(!panel) return;
    var ov=panel.querySelector(':scope > .sunset-overview'); if(ov&&host.nextElementSibling!==ov) panel.insertBefore(host, ov);
  }
  function render(data){
    if(!host) return; place(); host.innerHTML='';
    var card=make('section','card sunset today-card'); card.setAttribute('data-sunset-record','1');
    var head=make('div','today-head'); var h=make('div'); h.appendChild(make('h3','','Today'));
    var items=data.items||[]; var late=items.filter(function(i){ return i.tone==='late'; }).length;
    h.appendChild(make('p','sub',items.length?(items.length+' thing'+(items.length===1?'':'s')+' waiting for you'+(late?' · '+late+' late':'')):'Nothing is waiting for you'));
    head.appendChild(h); card.appendChild(head);
    if(!items.length){ var ok=make('div','today-empty'); ok.appendChild(icon('circle-check')); ok.appendChild(document.createTextNode(' Sign-ups, invoices, payouts, the CRM, pay and the bank are all up to date.')); card.appendChild(ok); }
    var list=make('div','today-list');
    items.forEach(function(it){
      var row=make('button','today-row '+it.tone); row.type='button';
      var ic=make('span','today-ic'); ic.appendChild(icon(ICON[it.key]||'point')); row.appendChild(ic);
      var txt=make('span','today-txt'); txt.appendChild(make('b','',it.title)); txt.appendChild(make('small','',it.detail)); row.appendChild(txt);
      row.appendChild(make('em','stw '+(it.tone==='late'?'late':'wait'),it.tone==='late'?'Late':'To do'));
      var arrow=make('span','today-go'); arrow.appendChild(icon('arrow-right')); row.appendChild(arrow);
      // the standby person's page has only Today and Alerts: a line whose tab is not there just reads
      var target=it.go; if(it.key==='alerts'&&!document.querySelector('#nav button[data-tab="admin"]')) target=['alerts',''];
      if(!document.querySelector('#nav button[data-tab="'+target[0]+'"]')){ arrow.hidden=true; row.disabled=true; row.classList.add('today-static'); }
      row.addEventListener('click',function(){ go(target); });
      list.appendChild(row);
    });
    card.appendChild(list); host.appendChild(card);
  }
  function load(){
    var token=''; try{ token=localStorage.getItem(TOKEN_KEY)||''; }catch(_e){}
    return fetch('/api/super/today',{headers:{Authorization:'Bearer '+token},credentials:'same-origin'})
      .then(function(r){ return r.ok?r.json():null; }).then(function(d){ if(d) render(d); }).catch(function(){});
  }
  function mount(el){ if(!el||host) return; host=el; load(); timer=window.setInterval(load,5*60*1000);
    [800,2500,6000].forEach(function(ms){ window.setTimeout(place,ms); });
    // back on Pulse after doing something elsewhere: the list is fresh
    document.addEventListener('click',function(ev){ var b=ev.target.closest&&ev.target.closest('#nav button[data-tab="pulse"]'); if(b) window.setTimeout(load,200); }); }
  window.ChurpayToday={mount:mount,reload:load};
})();
