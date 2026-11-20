/* Today: everything waiting for the owner, from every tab, in one list at the top of Pulse (founder 2026-10-07). Each
   line opens the tab and pill where it is done. Read from GET /api/super/today; refreshed every five minutes. */
(function(){
  'use strict';
  var TOKEN_KEY='churpay.super.token';
  function make(tag, cls, text){ var n=document.createElement(tag); if(cls) n.className=cls; if(typeof text!=='undefined'&&text!==null) n.textContent=String(text); return n; }
  function icon(name){ var i=make('i','ti ti-'+name); i.setAttribute('aria-hidden','true'); return i; }
  var ICON={'at-risk':'heart-broken',paystack:'scale',delegated:'user-check',runway:'flame',loss:'trending-down','tickets-late':'message-question',incidents:'alert-triangle',goals:'target-arrow',reviews:'messages',policies:'file-text',record:'building',signups:'building-church',invoices:'file-invoice',payouts:'alert-triangle','payouts-stuck':'clock',demos:'presentation','crm-overdue':'phone-call','crm-unassigned':'user-question',alerts:'bell-ringing',tickets:'message-question',projects:'checklist','pay-start':'wallet','pay-approve':'wallet','pay-paid':'wallet',bank:'building-bank',claims:'receipt',leave:'beach',deadline:'calendar-due',documents:'file-certificate',vat:'receipt-tax',kit:'packages'};
  // the lock's rows carry an illustration from the sunset sprite, not a line icon in a circle (founder 2026-10-09:
  // "why is this not like our ui/ux")
  var ILLO={'whats-new':'ob-bell','at-risk':'ob-house',paystack:'ob-coins',delegated:'ob-cert',runway:'ob-candle',loss:'ob-coins','tickets-late':'ob-chat',incidents:'ob-switch',goals:'ob-globe',reviews:'ob-profile',policies:'ob-cert',record:'ob-statement',signups:'ob-church',invoices:'ob-statement',payouts:'ob-bank','payouts-stuck':'ob-bank',demos:'ob-projector','crm-overdue':'ob-call','crm-unassigned':'ob-people','crm-nostep':'ob-cal',alerts:'ob-bell',tickets:'ob-chat',projects:'ob-tools','pay-start':'ob-coins','pay-approve':'ob-coins','pay-paid':'ob-coins',bank:'ob-bank',claims:'ob-plate',leave:'ob-tent',deadline:'ob-cal',documents:'ob-cert',vat:'ob-statement',kit:'ob-laptop'};
  function illo(id){ var svg=document.createElementNS('http://www.w3.org/2000/svg','svg'); svg.setAttribute('viewBox','0 0 64 60'); svg.setAttribute('aria-hidden','true'); var use=document.createElementNS('http://www.w3.org/2000/svg','use'); use.setAttribute('href','#'+id); svg.appendChild(use); return svg; }
  function statusWord(kind, text){ var em=make('em','stw '+kind); var i=icon(kind==='late'?'alert-circle':'clock'); em.appendChild(i); em.appendChild(document.createTextNode(text)); return em; }
  var host=null, timer=null;
  // compact (founder 2026-11-12: 'can the list not be this long but compact'): the first five lines (late ones first),
  // the rest behind the card's See all chip; the choice holds across the five-minute refresh
  var SHOWN=5, expanded=false;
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
    if(items.length>SHOWN){ var ic=make('div','ic'); var more=make('button','ic-go'); more.type='button';
      more.appendChild(icon(expanded?'chevron-up':'chevron-down')); more.appendChild(make('em','ic-t',expanded?'Show less':'See all '+items.length));
      more.setAttribute('aria-expanded',expanded?'true':'false');
      more.addEventListener('click',function(){ expanded=!expanded; render(data); }); ic.appendChild(more); card.appendChild(ic); }
    if(!items.length){ var ok=make('div','today-empty'); ok.appendChild(icon('circle-check')); ok.appendChild(document.createTextNode(' Sign-ups, invoices, payouts, the CRM, pay and the bank are all up to date.')); card.appendChild(ok); }
    var list=make('div','today-list');
    items.forEach(function(it, idx){
      var row=make('button','today-row '+it.tone); row.type='button'; if(!expanded&&idx>=SHOWN) row.hidden=true;
      row.appendChild(illo(ILLO[it.key]||'ob-more'));
      // owner demo: the status word sits in the line (ink and bold), the row ends in a button — black when late
      // cleaner (founder 2026-11-12: 'clean up today'): only a late line says so (bold); every line is waiting for you, so
      // 'To do' on each was noise; the detail stays when there is one, otherwise the line is just its title
      var txt=make('span','today-txt'); txt.appendChild(make('b','',it.title));
      if(it.tone==='late'||it.detail){ var sm=make('small'); if(it.tone==='late') sm.appendChild(make('em','','Late')); if(it.detail) sm.appendChild(document.createTextNode((it.tone==='late'?' · ':'')+it.detail)); txt.appendChild(sm); }
      row.appendChild(txt);
      var arrow=make('span','today-btn','Open'); row.appendChild(arrow);
      // the standby person's page has only Today and Alerts: a line whose tab is not there just reads
      var target=it.go; if(it.key==='alerts'&&!document.querySelector('#nav button[data-tab="admin"]')) target=['alerts',''];
      if(!document.querySelector('#nav button[data-tab="'+target[0]+'"]')){ arrow.hidden=true; row.disabled=true; row.classList.add('today-static'); }
      row.addEventListener('click',function(){ go(target); });
      list.appendChild(row);
    });
    card.appendChild(list); host.appendChild(card);
    host.appendChild(todoHost); loadTodos();
  }
  // Your list (founder 2026-10-19: 'add it'): the owner's own decisions and errands, ticked off as they are done; each
  // opens the tab where it is done. Only the owner has it.
  var todoHost=make('div','owner-todos sales-crm finance hr lock'); todoHost.style.marginTop='12px';
  function api(path, opts){ var token=''; try{ token=localStorage.getItem(TOKEN_KEY)||''; }catch(_e){} opts=opts||{};
    return fetch('/api/super'+path,{method:opts.method||'GET',headers:Object.assign({Authorization:'Bearer '+token},opts.body?{'Content-Type':'application/json'}:{}),credentials:'same-origin',body:opts.body?JSON.stringify(opts.body):undefined})
      .then(function(r){ return r.json().catch(function(){ return {}; }).then(function(j){ if(!r.ok) throw new Error(j.error||('HTTP '+r.status)); return j; }); }); }
  function toast(t){ if(window.SalesCrm&&SalesCrm.toast) SalesCrm.toast(t); }
  // drawn with the lock's own card and rows (window.LockUI), like every owner page: a corner chip to add, a row per item
  // with its status word, a 28px Done pill, and the row itself opening the place it is done (founder 2026-10-19: 'my list
  // ui/ux i dont like … especially actions buttons of your list')
  function renderTodos(items){
    todoHost.innerHTML=''; var L=window.LockUI; if(!L) return;
    var open=items.filter(function(i){ return !i.doneAt; }), done=items.filter(function(i){ return i.doneAt; });
    var sub=open.length?(open.length+' to do'+(done.length?' · '+done.length+' done lately':'')):('All done'+(done.length?' · '+done.length+' done lately':''));
    var card=L.card('Your list',sub,{label:'Add',icon:'plus',onClick:addTodo});
    L.list(card,open.concat(done),function(it){
      var canGo=it.goTab&&!it.doneAt&&document.querySelector('#nav button[data-tab="'+it.goTab+'"]');
      return {illo:it.doneAt?'ob-cert':'ob-checklist',title:it.title,meta:it.detail||'',kind:it.doneAt?'ok':'wait',word:it.doneAt?'Done':'To do',
        actions:[{label:it.doneAt?'Undo':'Done',icon:it.doneAt?'arrow-back-up':'check',onClick:function(ev){ if(ev&&ev.stopPropagation) ev.stopPropagation(); toggleTodo(it); }}],
        onClick:canGo?function(){ go([it.goTab,it.goPill||'']); }:null};
    },'Nothing on your list. Press Add for anything only you can do.');
    todoHost.appendChild(card);
  }
  function addTodo(){ if(!window.SalesCrm) return; SalesCrm.formPanel({title:'Add to your list',mode:'Pulse',submitText:'Add',fields:[{key:'title',label:'What needs doing',required:true,wide:true},{key:'detail',label:'Detail (optional)',type:'textarea',wide:true}]})
    .then(function(v){ if(!v) return; return api('/owner-todos',{method:'POST',body:{title:v.title,detail:v.detail}}).then(function(){ toast('Added'); loadTodos(); }); }).catch(function(err){ toast(err.message); }); }
  function toggleTodo(it){ api('/owner-todos/'+it.id,{method:'PATCH',body:{done:!it.doneAt}}).then(function(){ toast(it.doneAt?'Back on your list':'Done'); loadTodos(); }).catch(function(err){ toast(err.message); }); }
  function loadTodos(){ return api('/owner-todos').then(function(d){ renderTodos(d.items||[]); }).catch(function(){ todoHost.innerHTML=''; }); }
  function dropSkeleton(){ var sk=host&&host.querySelector(':scope > .skel-grid'); if(sk) sk.remove(); }
  function load(){
    var token=''; try{ token=localStorage.getItem(TOKEN_KEY)||''; }catch(_e){}
    return fetch('/api/super/today',{headers:{Authorization:'Bearer '+token},credentials:'same-origin'})
      .then(function(r){ return r.ok?r.json():null; }).then(function(d){ if(d) render(d); else dropSkeleton(); }).catch(dropSkeleton);
  }
  function mount(el){ if(!el||host) return; host=el;
    // while Today is fetched for the first time the page shows its cards in outline, not an empty page (admin/skeleton.js)
    if(window.ChurpaySkeleton&&!host.firstChild) host.appendChild(ChurpaySkeleton.cards(3));
    load(); timer=window.setInterval(load,5*60*1000);
    // the moment the overview cards are put into the panel, Today goes back above them, before the screen is drawn
    // (founder 2026-10-16: 'today comes then goes down then comes up again' — timers at 0.8 s, 2.5 s and 6 s moved it late)
    if(window.MutationObserver&&host.parentElement) new MutationObserver(place).observe(host.parentElement,{childList:true});
    else [800,2500,6000].forEach(function(ms){ window.setTimeout(place,ms); });
    // back on Pulse after doing something elsewhere: the list is fresh
    document.addEventListener('click',function(ev){ var b=ev.target.closest&&ev.target.closest('#nav button[data-tab="pulse"]'); if(b) window.setTimeout(load,200); }); }
  window.ChurpayToday={mount:mount,reload:load};
})();
