/* Money › Card giving (Growth until the owner clean-up 2026-11-10) (founder 2026-11-06: "we going to do this today"). Switch card giving on for a church with its
   WAPPoint merchant number, so ushers can link WAPPoint devices and phones; see devices and recorded card gifts; switch
   it off again. Every WAPPoint payment notice must come from the stored merchant number. LockUI only; forms and toasts
   are the CRM's (sales-crm.js), as on Kids bands. Owner only. */
(function(){
  'use strict';
  var API='/api/super', TOKEN_KEY='churpay.super.token';
  function C(){ return window.SalesCrm; }
  function L(){ return window.LockUI; }
  function token(){ try{ return localStorage.getItem(TOKEN_KEY)||''; }catch(_e){ return ''; } }
  function request(path, opts){
    opts=opts||{}; var headers={Authorization:'Bearer '+token()}; if(typeof opts.body!=='undefined') headers['Content-Type']='application/json';
    return fetch(API+path,{method:opts.method||'GET',headers:headers,credentials:'same-origin',body:typeof opts.body!=='undefined'?JSON.stringify(opts.body):undefined})
      .then(function(res){ return res.text().then(function(t){ var j=null; try{ j=t?JSON.parse(t):null; }catch(_e){} if(!res.ok) throw new Error((j&&j.error)||('HTTP '+res.status)); return j; }); });
  }
  function num(n){ return Number(n||0).toLocaleString('en-ZA').replace(/[  ,]/g,' '); }
  function rand(n){ return 'R'+Number(n||0).toLocaleString('en-ZA',{maximumFractionDigits:0}).replace(/[  ,]/g,' '); }
  function fail(err){ if(C()) C().toast((err&&err.message)||'Could not complete that'); }
  function btn(label, iconName, cls, onClick){ var b=L().make('button','btn '+(cls||'ghost')); b.type='button'; if(iconName) b.appendChild(L().icon(iconName)); b.appendChild(document.createTextNode((iconName?' ':'')+label)); b.addEventListener('click',onClick); return b; }

  var state=null, host=null, issues=[];
  // Every card payment (founder 2026-11-10: "why the dashboard is not like wappoint for me to see what is happening?"):
  // the chosen days, church, status filter and search; payHost/listHost are redrawn without redrawing the whole page
  var pay={range:'today',churchId:'',filter:'all',q:'',data:null}, payHost=null, listHost=null;
  function paymentsPath(){ return '/card-giving/payments?range='+encodeURIComponent(pay.range)+(pay.churchId?'&churchId='+encodeURIComponent(pay.churchId):''); }
  // the nightly WAPPoint check's open items load with the page; a failure there never blocks the page
  function load(){ return Promise.all([request('/card-giving'), request('/card-giving/check-issues').catch(function(){ return {issues:[]}; }), request(paymentsPath()).catch(function(){ return null; })])
    .then(function(r){ state=r[0]; issues=(r[1]&&r[1].issues)||[]; pay.data=r[2]; render(); }).catch(function(err){ host.textContent=''; host.appendChild(L().fine(err.message||'Could not load card giving')); }); }
  function loadPayments(){ return request(paymentsPath()).then(function(d){ pay.data=d; if(kpiHost) renderKpis(); if(payHost) renderPayments(); }).catch(fail); }

  function save(churchId, enabled, merchantNo, done, haloMerchantId, wappointCkey){
    var body={enabled:enabled,merchantNo:merchantNo}; if(typeof haloMerchantId!=='undefined') body.haloMerchantId=haloMerchantId; if(typeof wappointCkey!=='undefined') body.wappointCkey=wappointCkey;
    return request('/card-giving/churches/'+encodeURIComponent(churchId),{method:'POST',body:body})
      .then(function(d){ C().toast(done(d)); return load(); });
  }
  function switchOn(ch){
    var options=(state.allChurches||[]).map(function(c){ return {value:c.id,label:c.name}; });
    var fields=[];
    if(!ch) fields.push({key:'churchId',label:'Church',type:'select',value:(options[0]&&options[0].value)||'',options:options});
    fields.push({key:'merchantNo',label:'PayCloud merchant number (from WAPPoint)',value:(ch&&ch.merchantNo)||'',placeholder:'e.g. 342600241881',inputmode:'numeric',required:true});
    fields.push({key:'haloMerchantId',label:'Halo merchant ID (Tap on Phone, optional)',value:(ch&&ch.haloMerchantId)||'',placeholder:'From the Halo merchant portal'});
    fields.push({key:'wappointCkey',label:'WAPPoint company key (CKEY, for the nightly check)',value:(ch&&ch.wappointCkey)||'',placeholder:'e.g. WH2642'});
    C().formPanel({title:ch?'Switch card giving on for '+ch.name:'Switch card giving on',detail:'Do this once WAPPoint has opened the church’s merchant account. The church can then make a card device login in its portal, and card gifts are recorded only from this PayCloud merchant number.',mode:'Card giving',submitText:'Switch on',fields:fields})
      .then(function(v){ if(!v) return; return save(ch?ch.id:v.churchId,true,v.merchantNo,function(d){ return 'Card giving is on for '+d.church; },v.haloMerchantId||'',v.wappointCkey||''); }).catch(fail);
  }
  function changeNumber(ch){
    C().formPanel({title:'Merchant numbers',detail:ch.name+'. Card gifts are recorded only from this PayCloud merchant number. The Halo merchant ID lets the church’s phones take cards with Tap on Phone.',mode:'Card giving',submitText:'Save',fields:[
      {key:'merchantNo',label:'PayCloud merchant number (from WAPPoint)',value:ch.merchantNo||'',inputmode:'numeric',required:true},
      {key:'haloMerchantId',label:'Halo merchant ID (Tap on Phone, optional)',value:ch.haloMerchantId||''},
      {key:'wappointCkey',label:'WAPPoint company key (CKEY, for the nightly check)',value:ch.wappointCkey||'',placeholder:'e.g. WH2642'}
    ]}).then(function(v){ if(!v) return; return save(ch.id,ch.enabled,v.merchantNo,function(){ return 'Merchant numbers saved for '+ch.name; },v.haloMerchantId||'',v.wappointCkey||''); }).catch(fail);
  }
  function switchOff(ch){
    C().formPanel({title:'Switch card giving off for '+ch.name+'?',detail:'Its devices stop taking gifts straight away. Gifts already recorded stay, and the merchant number is kept for switching on again.',mode:'Card giving',submitText:'Switch off',danger:true,fields:[]})
      .then(function(v){ if(!v) return; return save(ch.id,false,ch.merchantNo,function(){ return 'Card giving is off for '+ch.name; }); }).catch(fail);
  }

  function render(){
    var U=L(); host.textContent='';
    host.appendChild(U.head('Card giving','Churches that take card gifts on WAPPoint card machines and phones. Each church needs its own PayCloud merchant number from WAPPoint.',[btn('Switch a church on','plus','primary',function(){ switchOn(null); })]));
    kpiHost=U.make('div'); host.appendChild(kpiHost); renderKpis();
    var pc=U.card('Every card payment','Each card gift on every church’s machines and phones as it happens, approved or not. Updates by itself.'); host.appendChild(pc);
    payHost=U.make('div','cg-pay'); pc.appendChild(payHost); renderPayments();
    // full width: a church row carries its number, counts and two buttons, which a half-width card squeezed to "D…"
    var cc=U.card('Churches','Card gifts are recorded only from each church’s PayCloud merchant number'); host.appendChild(cc);
    U.list(cc,state.churches,function(ch){ return {illo:'ob-coins',title:ch.name,
      meta:'Merchant '+(ch.merchantNo||'not set')+(ch.haloMerchantId?' · Tap on Phone '+ch.haloMerchantId:'')+(ch.wappointCkey?' · CKEY '+ch.wappointCkey:'')+' · '+num(ch.devices)+(ch.devices===1?' device':' devices')+' · '+num(ch.gifts)+(ch.gifts===1?' gift':' gifts')+' · '+rand(ch.total),
      kind:ch.enabled?'ok':'off',word:ch.enabled?'On':'Off',
      actions:[ch.enabled?{label:'Switch off',onClick:function(){ switchOff(ch); }}:{label:'Switch on',onClick:function(){ switchOn(ch); }},{label:'Merchant numbers',onClick:function(){ changeNumber(ch); }}]}; },'No church takes card gifts yet. Switch a church on once WAPPoint has opened its merchant account.');

    // Card giving by month: the churches' money, paid to them by WAPPoint. A growth measure, never Churpay income.
    var tc=U.card('Card giving by month','All churches, Demo Church left out · churches’ money, not Churpay income'); host.appendChild(tc);
    var chart=U.make('canvas','cg-chart'); chart.style.cssText='display:block;width:100%;height:150px;margin:6px 0 10px'; chart.setAttribute('role','img');
    chart.setAttribute('aria-label','Card giving by month, last six months'); tc.appendChild(chart);
    U.list(tc,state.totals||[],function(t,i){ return {illo:'ob-cal',title:monthName(t.month)+(i===0?' (so far)':''),
      meta:rand(t.total)+' · '+num(t.gifts)+(t.gifts===1?' gift':' gifts')+' · '+num(t.churches)+(t.churches===1?' church':' churches'),
      kind:t.total>0?'ok':'off',word:t.total>0?rand(t.total):'None'}; },'No card gifts yet.');

    var vc=U.card('Each church this month','WAPPoint’s rate band and free rentals, judged on last month (this month until a church has a full month)'); host.appendChild(vc);
    U.list(vc,(state.churches||[]).filter(function(ch){ return ch.volume&&(ch.volume.thisMonth.gifts||ch.volume.lastMonth.gifts); }),function(ch){
      var v=ch.volume, free=(v.free||[]).filter(function(f){ return f.free; }).map(function(f){ return f.label; });
      return {illo:'ob-coins',title:ch.name+(ch.isDemo?' (demo)':''),
        meta:'This month '+rand(v.thisMonth.total)+' ('+num(v.thisMonth.gifts)+') · Last month '+rand(v.lastMonth.total)+' ('+num(v.lastMonth.gifts)+') · '
          +(v.band.credit===v.band.debit?v.band.credit+'%':v.band.credit+'% credit / '+v.band.debit+'% debit')
          +' · '+(free.length?'Free: '+free.join(', '):'No rental free yet'),
        kind:free.length?'ok':'wait',word:free.length?'Free rental':'Paying rental'}; },'Card gifts show here per church once they start.');

    renderCheck(U);
    drawMonths(chart,(state.totals||[]).slice().reverse());
  }

  // the four numbers at the top: Demo Church never counts in money (its gifts still list, marked demo)
  var kpiHost=null;
  function renderKpis(){
    var U=L(), sm=(pay.data&&pay.data.summary)||null, ck=(state&&state.check)||{}; kpiHost.textContent='';
    if(!sm) return;
    var on=ck.enabled&&ck.hasToken;
    kpiHost.appendChild(U.kpis([
      {label:'Today',value:rand2(sm.today.total),note:num(sm.today.gifts)+(sm.today.gifts===1?' gift':' gifts')+' · '+num(sm.today.churches)+(sm.today.churches===1?' church':' churches')+(sm.today.demo?' · Demo Church '+rand2(sm.today.demo):'')},
      {label:'This month',value:rand2(sm.month.total),note:num(sm.month.gifts)+(sm.month.gifts===1?' gift':' gifts')+' · '+num(sm.month.churches)+(sm.month.churches===1?' church':' churches')},
      {label:'Waiting or unclear',value:num(sm.waiting.count),tone:sm.waiting.unclear?'bad':'',note:sm.waiting.count?(rand2(sm.waiting.total)+(sm.waiting.unclear?' · '+num(sm.waiting.unclear)+' unclear, don’t take the card again':' · waiting for an answer')):'Nothing waiting'},
      {label:'Paid out to churches this month',value:on?rand2(sm.paidOut.total):'–',note:on?(sm.paidOut.lastOn?'last on '+dayShort(sm.paidOut.lastOn):'none yet'):'Shows once the WAPPoint check is on'}
    ],''));
  }

  var STATE_KIND={approved:'ok',waiting:'wait',unclear:'late',noanswer:'late',declined:'off',cancelled:'off',refunded:'off',notin:'late',setaside:'off'};
  var FILTERS=[
    {key:'all',label:'All',test:function(){ return true; }},
    {key:'approved',label:'Approved',test:function(p){ return p.state==='approved'; }},
    {key:'declined',label:'Declined',test:function(p){ return p.state==='declined'||p.state==='cancelled'; }},
    {key:'waiting',label:'Waiting or unclear',test:function(p){ return p.state==='waiting'||p.state==='unclear'||p.state==='noanswer'; }},
    {key:'notin',label:'Not in Churpay',test:function(p){ return p.state==='notin'; }},
    {key:'notpaid',label:'Not paid out',check:true,test:function(p){ return p.state==='approved'&&!p.paidOutOn; }}
  ];
  var RANGES=[['today','Today'],['yesterday','Yesterday'],['7days','7 days'],['month','This month'],['lastmonth','Last month']];
  function chip(label, on, onClick){ var b=L().make('button','chip'+(on?' dark':''),label); b.type='button'; b.setAttribute('aria-pressed',on?'true':'false'); b.addEventListener('click',onClick); return b; }
  function chipRow(){ var d=L().make('div','cg-chips'); d.style.cssText='display:flex;flex-wrap:wrap;gap:6px;margin:4px 0 8px'; return d; }
  function renderPayments(){
    var U=L(); payHost.textContent='';
    var r1=chipRow(); RANGES.forEach(function(x){ r1.appendChild(chip(x[1],pay.range===x[0],function(){ if(pay.range===x[0]) return; pay.range=x[0]; loadPayments(); })); }); payHost.appendChild(r1);
    if(!pay.data){ payHost.appendChild(U.fine('Could not load the payments. They come back on the next change.')); return; }
    var rows=pay.data.payments||[], on=state.check&&state.check.enabled&&state.check.hasToken;
    var r2=chipRow(); FILTERS.forEach(function(f){ if(f.check&&!on) return; var n=rows.filter(f.test).length; if(f.key!=='all'&&f.key!==pay.filter&&!n) return;
      r2.appendChild(chip(f.label+' '+num(n),pay.filter===f.key,function(){ pay.filter=f.key; renderPayments(); })); }); payHost.appendChild(r2);
    var tools=U.make('div','beta-tools'); tools.setAttribute('aria-label','Payment filters');
    var on2=(state.churches||[]).filter(function(ch){ return ch.enabled||ch.gifts; });
    if(on2.length>1){ var lc=U.make('label','field'); lc.appendChild(U.make('span','','Church')); var sel=U.make('select'); var o0=U.make('option','','All churches'); o0.value=''; sel.appendChild(o0);
      on2.forEach(function(ch){ var o=U.make('option','',ch.name+(ch.isDemo?' (demo)':'')); o.value=ch.id; if(String(ch.id)===pay.churchId) o.selected=true; sel.appendChild(o); });
      sel.addEventListener('change',function(){ pay.churchId=sel.value; loadPayments(); }); lc.appendChild(sel); tools.appendChild(lc); }
    var ls=U.make('label','field field-wide'); ls.appendChild(U.make('span','','Search')); var q=U.make('input'); q.type='search'; q.placeholder='Name, card or number'; q.value=pay.q;
    q.addEventListener('input',function(){ pay.q=q.value; drawList(); }); ls.appendChild(q); tools.appendChild(ls);
    tools.appendChild(btn('Download CSV','download','ghost',downloadCsv));
    payHost.appendChild(tools);
    listHost=U.make('div'); payHost.appendChild(listHost); drawList();
    if(!on) payHost.appendChild(U.fine('Sales taken only in WAPPoint’s own app, and payout dates, show here once the nightly WAPPoint check is on.'));
  }
  function shown(){
    var f=FILTERS.filter(function(x){ return x.key===pay.filter; })[0]||FILTERS[0], words=String(pay.q||'').toLowerCase().split(/\s+/).filter(Boolean);
    return ((pay.data&&pay.data.payments)||[]).filter(f.test).filter(function(p){ if(!words.length) return true;
      var hay=[p.giver,p.fund,p.usher,p.device,p.churchName,p.cardLast4,p.reference,p.word].join(' ').toLowerCase(); return words.every(function(w){ return hay.indexOf(w)>=0; }); });
  }
  function drawList(){
    var U=L(); listHost.textContent=''; var oneDay=pay.data&&pay.data.from===pay.data.to;
    U.list(listHost,shown(),function(p){
      var where=p.route==='phone'?'Tap on Phone':p.route==='wappoint'?'WAPPoint’s own app':(p.device||'Card machine');
      var meta=[oneDay?timeOnly(p.at):when(p.at),p.churchName+(p.isDemo?' (demo)':''),p.usher?'usher '+p.usher:'',where,p.cardLast4?'card ••'+p.cardLast4:'',
        p.paidOutOn?'paid out '+dayShort(p.paidOutOn):'',(p.state!=='approved'&&p.detail)?p.detail:'',p.reference||''].filter(Boolean).join(' · ');
      return {illo:'ob-coins',title:p.giver+(p.visitor?' (visitor)':'')+(p.fund?' · '+p.fund:''),meta:meta,amount:rand2(p.amount),
        amountCls:(p.state==='declined'||p.state==='cancelled')?'neg':'',kind:STATE_KIND[p.state]||'off',word:p.word};
    },pay.q?'Nothing matches that search.':(pay.filter==='all'?'No card payments '+rangeWords()+'.':'None '+rangeWords()+'.'));
  }
  function rangeWords(){ return {today:'today',yesterday:'yesterday','7days':'in the last 7 days',month:'this month',lastmonth:'last month'}[pay.range]||'today'; }
  function csvCell(v){ var t=String(v==null?'':v); return /[",\n]/.test(t)?'"'+t.replace(/"/g,'""')+'"':t; }
  function downloadCsv(){
    var rows=shown(); if(!rows.length){ C().toast('No payments to download'); return; }
    var head=['Date','Time','Church','Giver','Fund','Amount','Card','Status','Usher','Taken on','Reference','Paid out on'];
    var lines=[head.join(',')].concat(rows.map(function(p){ var d=new Date(p.at);
      var date=isNaN(d)?'':d.toLocaleDateString('en-CA',{timeZone:'Africa/Johannesburg'}), time=isNaN(d)?'':d.toLocaleTimeString('en-ZA',{hour:'2-digit',minute:'2-digit',timeZone:'Africa/Johannesburg'});
      return [date,time,p.churchName+(p.isDemo?' (demo)':''),p.giver,p.fund||'',Number(p.amount||0).toFixed(2),p.cardLast4?'••'+p.cardLast4:'',p.word,p.usher||'',
        p.route==='phone'?'Tap on Phone':p.route==='wappoint'?'WAPPoint app':(p.device||'Card machine'),p.reference||'',p.paidOutOn||''].map(csvCell).join(','); }));
    var blob=new Blob(['\ufeff'+lines.join('\r\n')],{type:'text/csv;charset=utf-8'}), a=document.createElement('a');
    a.href=URL.createObjectURL(blob); a.download='card-payments-'+(pay.data.from===pay.data.to?pay.data.from:pay.data.from+'-to-'+pay.data.to)+'.csv';
    document.body.appendChild(a); a.click(); setTimeout(function(){ URL.revokeObjectURL(a.href); a.remove(); },500);
  }
  // six months of card giving as bars, oldest on the left (like WAPPoint's Sales overview)
  function drawMonths(canvas, months){
    if(!canvas||!months.length) return; var W=canvas.clientWidth||600, H=150, g=canvas.getContext('2d'); canvas.width=W*2; canvas.height=H*2; g.scale(2,2);
    var max=Math.max.apply(null,months.map(function(m){ return Number(m.total)||0; }).concat([1])), n=months.length, slot=W/n, bw=Math.min(46,slot*0.56), top=18, base=H-22;
    g.font='11px system-ui, sans-serif'; g.textAlign='center';
    months.forEach(function(m,i){ var v=Number(m.total)||0, h=v?Math.max(3,(base-top)*v/max):2, x=slot*i+(slot-bw)/2;
      g.fillStyle=v?'#1D9E75':'#E4E7EA'; g.fillRect(x,base-h,bw,h);
      g.fillStyle='#6B7480'; g.fillText(monthShort(m.month),x+bw/2,H-6);
      if(v){ g.fillStyle='#141B22'; g.fillText(rand(v),x+bw/2,base-h-5); } });
  }

  // Checked with WAPPoint: each night our server reads every church's WAPPoint sales and payouts and ticks off the card
  // gifts. What is left here needs the owner: nothing is recorded or removed on its own.
  function renderCheck(U){
    var ck=state.check||{}, on=ck.enabled&&ck.hasToken;
    var sub=on?'Each night at 02:15, every church with a CKEY: WAPPoint’s sales and payouts against Churpay’s card gifts'
      :'Off until the WAPPoint token is on the servers. Add each church’s CKEY now and it starts on its own.';
    var cc=U.card('Checked with WAPPoint',sub,on?{icon:'refresh',label:'Check now',onClick:checkNow}:null);
    host.appendChild(cc);
    var withKey=(state.churches||[]).filter(function(ch){ return ch.wappointCkey; });
    U.list(cc,withKey,function(ch){ var c=ch.check||{};
      return {illo:'ob-cert',title:ch.name,
        meta:'CKEY '+ch.wappointCkey+' · '+num(c.confirmed)+' confirmed · '+num(c.paidOut)+' paid out'+(c.lastRunAt?' · checked '+when(c.lastRunAt):' · not checked yet')+(c.lastError?' · '+c.lastError:''),
        kind:c.lastError?'late':(c.lastRunAt?'ok':'off'),word:c.lastError?'Check failed':(c.lastRunAt?'Checked':'Waiting')}; },'Add a church’s WAPPoint company key (Merchant numbers) to check it each night.');
    var ic=U.card('To look at','Sales and gifts that do not agree. Nothing changes until you press a button.'); host.appendChild(ic);
    U.list(ic,issues,function(it){
      var acts=[];
      if(it.kind==='approved-not-recorded') acts.push({label:'Record it',onClick:function(){ recordIt(it); }});
      acts.push({label:'Set aside',onClick:function(){ setAside(it); }});
      return {illo:it.kind==='not-at-wappoint'?'ob-coins':'ob-cert',title:it.churchName+' · '+rand2(it.amount),
        meta:it.detail+' · '+when(it.at)+(it.cardLast4?' · card '+it.cardLast4:'')+(it.reference?' · '+it.reference:''),
        kind:it.kind==='approved-not-recorded'?'late':'wait',word:it.kind==='approved-not-recorded'?'Not recorded':(it.kind==='not-at-wappoint'?'Not at WAPPoint':'Not in Churpay'),actions:acts}; },'Everything agrees with WAPPoint.');
  }
  function checkNow(){ C().toast('Checking with WAPPoint…'); request('/card-giving/check/run',{method:'POST',body:{}}).then(function(d){
      var n=(d.companies||[]).reduce(function(t,c){ return t+(c.matched||0); },0), bad=(d.companies||[]).filter(function(c){ return c.error; }).length;
      C().toast(bad?('Checked, '+bad+(bad===1?' church':' churches')+' could not be read'):('Checked · '+num(n)+(n===1?' gift':' gifts')+' ticked off')); return load(); }).catch(fail); }
  function recordIt(it){
    C().formPanel({title:'Record this card gift?',detail:it.churchName+' · '+rand2(it.amount)+'. WAPPoint approved this sale, but Churpay never got the payment notice, so the gift is still waiting. Recording it gives the church the gift and the giver their 18A.',mode:'WAPPoint check',submitText:'Record it',fields:[]})
      .then(function(v){ if(!v) return; return request('/card-giving/check-issues/'+encodeURIComponent(it.id)+'/record',{method:'POST',body:{}}).then(function(){ C().toast('Gift recorded for '+it.churchName); return load(); }); }).catch(fail);
  }
  function setAside(it){
    C().formPanel({title:'Set this aside?',detail:it.churchName+' · '+rand2(it.amount)+'. '+it.detail+'. It leaves this list and Alerts; nothing else changes.',mode:'WAPPoint check',submitText:'Set aside',fields:[{key:'note',label:'Why (optional)',value:''}]})
      .then(function(v){ if(!v) return; var kind=it.kind==='not-at-wappoint'?'gift':'sale';
        return request('/card-giving/check-issues/'+kind+'/'+encodeURIComponent(it.id)+'/dismiss',{method:'POST',body:{note:v.note||''}}).then(function(){ C().toast('Set aside'); return load(); }); }).catch(fail);
  }
  function rand2(n){ return 'R'+Number(n||0).toLocaleString('en-ZA',{minimumFractionDigits:2,maximumFractionDigits:2}).replace(/[\u00a0\u202f ]/g,' '); }
  function when(v){ var d=new Date(v); return isNaN(d)?'':d.toLocaleString('en-ZA',{day:'numeric',month:'short',hour:'2-digit',minute:'2-digit',timeZone:'Africa/Johannesburg'}).replace(/,/g,''); }
  function timeOnly(v){ var d=new Date(v); return isNaN(d)?'':d.toLocaleTimeString('en-ZA',{hour:'2-digit',minute:'2-digit',timeZone:'Africa/Johannesburg'}); }
  function dayShort(v){ var d=new Date(String(v).slice(0,10)+'T12:00:00Z'); return isNaN(d)?'':d.toLocaleDateString('en-ZA',{day:'numeric',month:'short',timeZone:'UTC'}); }
  function monthShort(ym){ var p=String(ym||'').split('-'); var d=new Date(Date.UTC(Number(p[0]),Number(p[1])-1,15)); return isNaN(d)?ym:d.toLocaleDateString('en-ZA',{month:'short',timeZone:'UTC'}); }
  function monthName(ym){ var p=String(ym||'').split('-'); var d=new Date(Date.UTC(Number(p[0]),Number(p[1])-1,15)); return isNaN(d)?ym:d.toLocaleDateString('en-ZA',{month:'long',year:'numeric',timeZone:'UTC'}); }

  function mount(){ host=document.getElementById('suGrowthCardGiving'); if(!host||!window.LockUI||!window.SalesCrm||host.getAttribute('data-done')) return; host.setAttribute('data-done','1'); host.appendChild(L().fine('Loading card giving…')); listen(); load(); }
  document.addEventListener('click',function(ev){ var b=ev.target.closest&&ev.target.closest('.panel[data-panel="money"] .section-tabs button'); if(b&&/Card giving/.test(b.textContent)) setTimeout(mount,0); });
  // live: a card gift or a WAPPoint sale changed somewhere; refetch the payments (and the numbers) while the page is open
  // (hooked on first open: live.js loads after this file)
  var listening=false;
  function listen(){ if(listening||!window.ChurpayLive) return; listening=true;
    var again=window.ChurpayLive.debounce(function(){ if(host&&host.isConnected&&payHost&&payHost.isConnected) loadPayments(); },1200,3000);
    window.ChurpayLive.on(function(ev){ if(ev&&(ev.t==='payment_intents'||ev.t==='wappoint_transactions'||ev.t==='resync')) again(); }); }
  window.ChurpayCardGiving={mount:mount,reload:function(){ if(host) load(); }};
})();
