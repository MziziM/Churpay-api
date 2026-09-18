/* Growth › CRM. One module, two homes: the owner's Growth tab (super/beta.html) and the rep's own workspace
   (super/sales-beta.html). Tables come from BetaTables; forms and the lead page use the portal's full-panel shell. */
(function(){
  'use strict';
  var TOKEN_KEY='churpay.super.token';
  var API='/api/super/sales';
  var VIEWS=[['week','This week'],['booked','Booked'],['followup','Follow up'],['won','Won · 30d'],['lost','Lost']];
  var STAGES=[['NEW','New'],['CONTACTED','Contacted'],['DEMO','Demo'],['ONBOARDING','Onboarding'],['TRIAL','Trial'],['WON','Won'],['LOST','Lost']];
  var SOURCES=[['REP_LINK','Signup link'],['REFERRAL','Referral'],['NETWORK','Pastors’ network'],['CONFERENCE','Conference'],['WALK_IN','Visit'],['WEBSITE','Website'],['BOOK_DEMO','Demo booking'],['APP_STORE','App store'],['OTHER','Other']];
  var INTERESTS=[['UNSURE','Not sure yet'],['STARTER','Starter'],['GROWTH','Growth'],['CHURCH_PLUS','Church+']];
  var SIZES=[['','Not known'],['SMALL','Under 100 members'],['MEDIUM','100 – 499 members'],['LARGE','500+ members']];
  var KINDS={CALL:['phone','Call'],WHATSAPP:['brand-whatsapp','WhatsApp'],VISIT:['map-pin','Visit'],DEMO:['presentation','Demo'],EMAIL:['mail','Email'],NOTE:['note','Note'],STAGE:['arrows-right','Update']};
  var TONE_ICON={new:'sparkles',wait:'clock',late:'alert-circle',ok:'circle-check',off:'circle-x'};
  var ZONE='Africa/Johannesburg';
  var SIGN_IN_URL=window.location.host+'/super/login/?for=sales';
  var SIGNUP_BASE='https://churpay.com/onboarding?rep=';
  var KIND_LABEL={GROWTH_MONTHLY:'Growth · monthly',CHURCH_PLUS_MONTHLY:'Church+ · monthly',ANNUAL:'Annual plan'};

  function make(tag, cls, text){ var n=document.createElement(tag); if(cls) n.className=cls; if(typeof text!=='undefined'&&text!==null) n.textContent=String(text); return n; }
  function icon(name){ var i=make('i','ti ti-'+name); i.setAttribute('aria-hidden','true'); return i; }
  function clear(node){ while(node&&node.firstChild) node.removeChild(node.firstChild); }
  function labelOf(list, value){ for(var i=0;i<list.length;i++){ if(list[i][0]===value) return list[i][1]; } return value||'-'; }
  function options(list){ return list.map(function(p){ return {value:p[0],label:p[1]}; }); }
  function token(){ try{ return window.localStorage.getItem(TOKEN_KEY)||''; }catch(_e){ return ''; } }

  function request(path, opts){
    opts=opts||{};
    var headers={Authorization:'Bearer '+token()};
    if(typeof opts.body!=='undefined') headers['Content-Type']='application/json';
    return fetch(API+path,{method:opts.method||'GET',headers:headers,credentials:'same-origin',body:typeof opts.body!=='undefined'?JSON.stringify(opts.body):undefined})
      .then(function(res){ return res.text().then(function(t){ var json=null; try{ json=t?JSON.parse(t):null; }catch(_e){}
        if(!res.ok){ var err=new Error((json&&json.error)||('HTTP '+res.status)); err.status=res.status; throw err; }
        return json; }); });
  }
  function toast(msg){
    var t=make('div','',msg); t.setAttribute('role','status');
    t.style.cssText='position:fixed;left:50%;bottom:24px;transform:translateX(-50%);background:var(--ink);color:var(--on-dark);padding:10px 16px;border-radius:12px;font-size:13px;z-index:9999';
    document.body.appendChild(t); window.setTimeout(function(){ if(t.parentNode) t.parentNode.removeChild(t); },2800);
  }

  /* ---- dates: everything a rep reads is church time (SAST) ---- */
  function dayKey(d){ return d.toLocaleDateString('en-CA',{timeZone:ZONE}); }
  function whenLabel(value){
    if(!value) return '';
    var d=new Date(value); if(isNaN(d)) return '';
    var today=new Date(), tomorrow=new Date(Date.now()+864e5), yesterday=new Date(Date.now()-864e5);
    var time=d.toLocaleTimeString('en-ZA',{timeZone:ZONE,hour:'2-digit',minute:'2-digit',hour12:false});
    var day;
    if(dayKey(d)===dayKey(today)) day='Today'; else if(dayKey(d)===dayKey(tomorrow)) day='Tomorrow'; else if(dayKey(d)===dayKey(yesterday)) day='Yesterday';
    else if(Math.abs(d-today)<6*864e5) day=d.toLocaleDateString('en-ZA',{timeZone:ZONE,weekday:'short'});
    else day=d.toLocaleDateString('en-ZA',{timeZone:ZONE,day:'numeric',month:'short'});
    return time==='00:00' ? day : day+' '+time;
  }
  function nextStepText(lead){ var w=whenLabel(lead.nextStepAt); return [lead.nextStep||'',w].filter(Boolean).join(' · ')||'-'; }
  // <input type="datetime-local"> speaks local wall-clock; the portal is used in South Africa, so treat it as SAST.
  function toLocalInput(value){ if(!value) return ''; var d=new Date(value); if(isNaN(d)) return ''; var p=d.toLocaleString('sv-SE',{timeZone:ZONE}).slice(0,16); return p.replace(' ','T'); }
  function fromLocalInput(value){ return value ? value+':00+02:00' : null; }

  // a row in the portal's card language: illustration, title, quiet second line, optional word on the right
  var SVGNS='http://www.w3.org/2000/svg';
  var KIND_ILLO={CALL:'ob-bell',WHATSAPP:'ob-people',VISIT:'ob-house',DEMO:'ob-laptop',EMAIL:'ob-statement',NOTE:'ob-cert',STAGE:'ob-cal'};
  function illoRow(illo,title,meta,right){
    var d=make('div'); var svg=document.createElementNS(SVGNS,'svg'); svg.setAttribute('viewBox','0 0 64 60'); svg.setAttribute('aria-hidden','true');
    var use=document.createElementNS(SVGNS,'use'); use.setAttribute('href','#'+illo); svg.appendChild(use); d.appendChild(svg);
    var sp=make('span'); sp.appendChild(make('b','',title)); if(meta) sp.appendChild(make('small','',meta)); d.appendChild(sp);
    if(right) d.appendChild(right); return d;
  }
  function rands(cents){ var n=Math.round(Number(cents||0))/100; var whole=Math.floor(Math.abs(n)).toString().replace(/\B(?=(\d{3})+(?!\d))/g,' '); var c=Math.round((Math.abs(n)%1)*100); return (n<0?'−':'')+'R'+whole+(c?','+String(c).padStart(2,'0'):''); }
  function monthLabel(ym){ var d=new Date(ym+'-01T12:00:00'); return isNaN(d)?ym:d.toLocaleDateString('en-ZA',{month:'long',year:'numeric'}); }
  function thisMonth(){ return new Date().toLocaleDateString('en-CA',{timeZone:ZONE}).slice(0,7); }
  function copyText(value, done){ if(navigator.clipboard&&navigator.clipboard.writeText){ navigator.clipboard.writeText(value).then(function(){ toast(done||'Copied'); },function(){ window.prompt('Copy this',value); }); } else window.prompt('Copy this',value); }
  function cardEl(title, sub){ var c=make('section','card'); c.appendChild(make('h3','',title)); if(sub) c.appendChild(make('div','sub',sub)); return c; }
  function bigEl(value, note){ var d=make('div','close-num'); d.appendChild(make('b','num',value)); d.appendChild(make('span','',note||'')); return d; }

  /* ---- commission: one month for one person. The owner can mark an ended month paid; the rep only reads. ---- */
  /* The statement on paper, in the language of the bank statement (routes.payments.js): wordmark, letter avatar,
     the total as the hero, then the churches. Opened in a new window and printed from there. */
  function statementHtml(data){
    function e(v){ return String(v==null?'':v).replace(/[&<>"]/g,function(c){ return {'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;'}[c]; }); }
    function day(v){ return v?new Date(v).toLocaleDateString('en-ZA',{timeZone:ZONE,day:'numeric',month:'short',year:'numeric'}):''; }
    var name=data.rep.fullName||'Sales rep'; var initial=name.trim().charAt(0).toUpperCase()||'S';
    var rows=data.rows.map(function(r){ return '<tr><td>'+e(r.churchName)+'</td><td>'+e(KIND_LABEL[r.kind]||r.kind)+'</td><td>'+e(day(r.earnedAt))+'</td><td class="num">'+e(rands(r.amountCents))+'</td><td class="st">'+(r.status==='PAID'?'Paid':'Earned')+'</td></tr>'; }).join('');
    var paidLine=data.paid?'Paid '+day(data.paid.paidAt)+(data.paid.note?' · '+data.paid.note:''):'Not yet paid';
    return '<!doctype html><html lang="en"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1"><title>Commission · '+e(name)+' · '+e(monthLabel(data.month))+'</title><style>'+
      '@font-face{font-family:"Figtree";src:url("/assets/fonts/Figtree-Variable.woff2") format("woff2"),url("/assets/fonts/Figtree-Regular.ttf") format("truetype");font-weight:300 800;font-display:swap}'+
      ':root{--page:#F1F2F3;--card:#FFFFFF;--line:#E7ECEA;--ink:#141B22;--muted:#6B7580;--faint:#9AA3AD;--tint:#EEF1F4;--action:#1B2430;--art-dark:#A84B34;--art-pale:#F6DCC8;--art-pale2:#FBF0E6;--teal-deep:#087F73;--r:20px}'+
      'html,body{margin:0;background:var(--page);color:var(--ink);font-family:"Figtree",system-ui,-apple-system,"Segoe UI",Roboto,sans-serif;font-size:13px;line-height:1.4;-webkit-font-smoothing:antialiased}'+
      '.num{font-variant-numeric:tabular-nums}.sheet{max-width:960px;margin:0 auto;padding:22px 20px 36px;display:grid;gap:12px}'+
      '.card{background:var(--card);border-radius:var(--r);padding:18px 20px;box-shadow:0 2px 10px rgba(16,24,40,.04)}'+
      '.hd{display:flex;align-items:center;justify-content:space-between;gap:16px}.hd .who{display:flex;align-items:center;gap:12px;min-width:0}'+
      '.hd .logo{width:44px;height:44px;border-radius:50%;flex:none;display:grid;place-items:center;background:var(--action);color:#fff;font-size:16px;font-weight:500}'+
      '.hd h1{margin:0;font-size:18px;letter-spacing:-.01em;line-height:1.2}.hd .sub{margin:3px 0 0;font-size:12px;color:var(--muted)}'+
      '.hd .brand{text-align:right;flex:none}.hd .brand img{height:22px;width:auto;display:block;margin-left:auto}.hd .brand span{display:block;margin-top:6px;font-size:10.5px;color:var(--faint)}'+
      '.hero{background:var(--art-pale2);display:grid;grid-template-columns:1.1fr 2fr;gap:18px;align-items:end;box-shadow:none}'+
      '.hero .lead span{font-size:12px;color:var(--muted)}.hero .lead b{display:block;font-size:44px;font-weight:600;letter-spacing:-.03em;line-height:1;margin-top:6px}.hero .lead small{display:block;margin-top:8px;font-size:11px;color:var(--art-dark)}'+
      '.two-num{display:grid;grid-template-columns:1fr 1fr 1fr;gap:10px}.two-num div{background:rgba(255,255,255,.6);border-radius:14px;padding:10px 12px}.two-num span{display:block;font-size:11.5px;color:var(--muted)}.two-num b{display:block;font-size:18px;font-weight:500;margin-top:2px}'+
      'h3{margin:0;font-size:15px;font-weight:500}.sub2{margin:2px 0 10px;font-size:12px;color:var(--muted)}'+
      'table{width:100%;border-collapse:collapse}th{font-size:10.5px;font-weight:500;color:var(--faint);text-align:left;padding:8px 8px 8px 0;border-bottom:1px solid var(--line)}td{padding:9px 8px 9px 0;border-top:1px solid var(--line);font-size:12.5px}th.num,td.num{text-align:right;white-space:nowrap}td.st{color:var(--teal-deep);font-weight:500;text-align:right}'+
      'tfoot td{border-top:0;font-weight:500}tfoot tr:last-child td{font-size:15px;font-weight:600;border-top:1px solid var(--ink);padding-top:12px}'+
      '.ft{font-size:11px;color:var(--faint);padding:0 4px}'+
      '@media (max-width:640px){.hero{grid-template-columns:1fr}.two-num{grid-template-columns:1fr 1fr}.hd{flex-direction:column;align-items:flex-start}.hd .brand{text-align:left}.hd .brand img{margin-left:0}.card{overflow-x:auto}}'+
      '@media print{html,body{background:#fff}.sheet{max-width:none;padding:0;gap:10px}.card{box-shadow:none;border:1px solid var(--line);break-inside:avoid}.hero{-webkit-print-color-adjust:exact;print-color-adjust:exact}}'+
      '</style></head><body><main class="sheet">'+
      '<header class="card hd"><div class="who"><div class="logo">'+e(initial)+'</div><div><h1>'+e(name)+'</h1><p class="sub">Commission statement · '+e(monthLabel(data.month))+'</p></div></div>'+
      '<div class="brand"><img src="/assets/brand/churpay-wordmark.png?v=20260912sunset1" alt="Churpay" /><span>Generated '+e(day(new Date()))+'</span></div></header>'+
      '<section class="card hero"><div class="lead"><span>Total for '+e(monthLabel(data.month))+'</span><b class="num">'+e(rands(data.totalCents))+'</b><small>'+e(paidLine)+'</small></div>'+
      '<div class="two-num"><div><span>Paid churches</span><b class="num">'+e(String(data.churches))+'</b></div><div><span>Commission</span><b class="num">'+e(rands(data.commissionCents))+'</b></div><div><span>Target bonus · '+e(String(data.bonus.target))+' churches</span><b class="num">'+e(rands(data.bonus.cents))+'</b></div></div></section>'+
      '<section class="card"><h3>Churches</h3><p class="sub2">Each church earns once, when its first paid invoice clears</p><table><thead><tr><th>Church</th><th>Plan</th><th>First invoice cleared</th><th class="num">Commission</th><th class="num">Status</th></tr></thead><tbody>'+(rows||'<tr><td colspan="5" style="color:var(--muted)">Nothing earned in '+e(monthLabel(data.month))+'</td></tr>')+'</tbody>'+
      '<tfoot><tr><td colspan="3">Commission · '+e(String(data.churches))+' church'+(data.churches===1?'':'es')+'</td><td class="num">'+e(rands(data.commissionCents))+'</td><td></td></tr><tr><td colspan="3">Target bonus</td><td class="num">'+e(rands(data.bonus.cents))+'</td><td></td></tr><tr><td colspan="3">Total</td><td class="num">'+e(rands(data.totalCents))+'</td><td></td></tr></tfoot></table></section>'+
      '<p class="ft">Churpay (Pty) Ltd · Commission is earned per church when its first paid subscription payment clears, on the terms agreed with the rep.</p>'+
      '</main></body></html>';
  }
  function printStatement(data){
    var w=window.open('','_blank'); if(!w){ toast('Allow pop-ups to print the statement'); return; }
    w.document.write(statementHtml(data)); w.document.close(); w.focus(); window.setTimeout(function(){ w.print(); },400);
  }
  function renderCommission(container, state){
    // state: { repEmail (owner only), month, canPay }
    clear(container); container.classList.add('sunset-overview'); container.appendChild(make('p','table-count-note','Loading commission'));
    var qs='?month='+encodeURIComponent(state.month||thisMonth())+(state.repEmail?'&rep='+encodeURIComponent(state.repEmail):'');
    return request('/commission'+qs).then(function(data){
      clear(container); state.month=data.month;
      var ended=data.month<thisMonth();
      var grid=make('div','nv-grid hy');
      var total=cardEl(monthLabel(data.month), data.rep.fullName+' · earned when a church’s first paid invoice clears');
      total.appendChild(bigEl(rands(data.totalCents), data.churches+' paid church'+(data.churches===1?'':'es')+(data.bonus.cents?' · bonus included':'')));
      var rows=make('div','rows');
      rows.appendChild(illoRow('ob-coins','Commission',rands(data.commissionCents)+' · '+data.churches+' church'+(data.churches===1?'':'es'),make('em','stw '+(data.churches?'ok':'off'),data.churches?'Earned':'Nothing yet')));
      rows.appendChild(illoRow('ob-gift','Target bonus · '+data.bonus.target+' churches in the month', data.bonus.reached?rands(data.bonus.cents)+' reached':(ended?'Not reached':data.bonus.toGo+' to go · worth '+rands(data.rep.bonusCents)), make('em','stw '+(data.bonus.reached?'ok':(ended?'off':'wait')), data.bonus.reached?'Reached':(ended?'Missed':'Open'))));
      rows.appendChild(illoRow('ob-cal', data.paid?'Paid '+whenLabel(data.paid.paidAt):(ended?'Ready to pay':'Pays after the month ends'), data.paid?(data.paid.note||'Marked paid by '+data.paid.paidBy):(ended?'The month is closed; nothing more can land in it':'So a payment that clears on the last day is not missed'), make('em','stw '+(data.paid?'ok':(ended?'new':'wait')), data.paid?'Paid':(ended?'Due':'Open'))));
      total.appendChild(rows);
      var actions=make('div','sales-crm-quick');
      if(state.canPay&&ended&&!data.paid&&data.rows.length){ var pay=make('button','btn primary'); pay.type='button'; pay.appendChild(icon('check')); pay.appendChild(document.createTextNode(' Mark '+monthLabel(data.month).split(' ')[0]+' paid')); pay.addEventListener('click',function(){
        formPanel({title:'Mark '+monthLabel(data.month)+' paid',detail:data.rep.fullName+' · '+rands(data.totalCents)+'. This freezes the month at these figures.',mode:'Commission',submitText:'Mark paid',fields:[{key:'note',label:'Payment reference',placeholder:'EFT 1 Oct',wide:true}]}).then(function(v){ if(!v) return; return request('/commission/pay',{method:'POST',body:{repEmail:data.rep.email,month:data.month,note:v.note}}).then(function(){ toast('Marked paid'); return renderCommission(container,state); }); }).catch(function(err){ toast(err.message||'Could not mark it paid'); }); }); actions.appendChild(pay); }
      var print=make('button','btn ghost'); print.type='button'; print.appendChild(icon('printer')); print.appendChild(document.createTextNode(' Print statement')); print.addEventListener('click',function(){ printStatement(data); }); actions.appendChild(print);
      total.appendChild(actions); grid.appendChild(total);

      var terms=cardEl('Your terms','Per church, once');
      if(state.canPay) terms.querySelector('h3').textContent='Terms';
      var tr=make('div','rows');
      tr.appendChild(illoRow('ob-church','Growth · monthly',rands(data.rep.growthCents)+' per church'));
      tr.appendChild(illoRow('ob-church','Church+ · monthly',rands(data.rep.churchPlusCents)+' per church'));
      tr.appendChild(illoRow('ob-cert','Any annual plan',rands(data.rep.annualCents)+' per church · paid upfront'));
      tr.appendChild(illoRow('ob-more','Starter','No commission until the church moves to a paid plan'));
      terms.appendChild(tr); grid.appendChild(terms);

      var past=cardEl('Months','Newest first'); var pr=make('div','rows');
      var months=data.history.slice(); if(!months.some(function(h){ return h.month===thisMonth(); })) months.unshift({month:thisMonth(),churches:0,commissionCents:0,paid:false});
      months.forEach(function(h){ var r=illoRow('ob-statement',monthLabel(h.month),h.churches+' church'+(h.churches===1?'':'es')+' · '+rands(h.commissionCents),make('em','stw '+(h.churches&&h.paid?'ok':(h.month===data.month?'new':'off')),h.churches&&h.paid?'Paid':(h.month===data.month?'Showing':'Open'))); r.className='act'; r.setAttribute('role','button'); r.setAttribute('tabindex','0'); r.addEventListener('click',function(){ state.month=h.month; renderCommission(container,state); }); r.addEventListener('keydown',function(ev){ if(ev.key==='Enter'){ r.click(); } }); pr.appendChild(r); });
      past.appendChild(pr); grid.appendChild(past); container.appendChild(grid);

      var list=make('section','card'); list.style.marginTop='14px'; list.appendChild(make('h3','','Churches')); list.appendChild(make('div','sub','Each church earns once, when its first paid invoice clears'));
      var wrap=make('div'); wrap.style.overflowX='auto'; var table=make('table','tbl full'); var thead=make('thead'); var hr=make('tr'); [['Church',''],['Plan',''],['First invoice cleared',''],['Commission','r'],['Status','r']].forEach(function(h){ var th=make('th',h[1],h[0]); hr.appendChild(th); }); thead.appendChild(hr); table.appendChild(thead);
      var tb=make('tbody'); if(!data.rows.length){ var er=make('tr'); var ed=make('td','', 'Nothing earned in '+monthLabel(data.month)+' yet'); ed.colSpan=5; ed.style.color='var(--muted)'; ed.style.padding='16px 0'; er.appendChild(ed); tb.appendChild(er); }
      data.rows.forEach(function(r){ var row=make('tr'); row.appendChild(make('td','',r.churchName)); row.appendChild(make('td','',KIND_LABEL[r.kind]||r.kind)); row.appendChild(make('td','',whenLabel(r.earnedAt))); row.appendChild(make('td','r',rands(r.amountCents))); var st=make('td','r'); var em=make('em','stw '+(r.status==='PAID'?'ok':'wait')); em.appendChild(icon(r.status==='PAID'?'circle-check-filled':'clock')); em.appendChild(document.createTextNode(r.status==='PAID'?'Paid':'Earned')); st.appendChild(em); row.appendChild(st); tb.appendChild(row); });
      table.appendChild(tb); wrap.appendChild(table); list.appendChild(wrap); container.appendChild(list);
      return data;
    }).catch(function(err){ clear(container); container.appendChild(make('p','table-count-note',"Couldn't load commission. "+(err.message||''))); });
  }

  function statusNode(status){
    status=status||{}; var em=make('em','stw '+(status.tone||'wait')); em.appendChild(icon(TONE_ICON[status.tone]||'clock')); em.appendChild(document.createTextNode(status.label||'-')); return em;
  }
  function waLink(phone){ var digits=String(phone||'').replace(/\D/g,''); if(digits.length<9) return ''; if(digits.charAt(0)==='0') digits='27'+digits.slice(1); return 'https://wa.me/'+digits; }

  /* ---- full-panel form, same shell and classes as the portal's own formModal ---- */
  var panelStack=[], formSeq=0;
  function trapDialog(panel, onEscape){
    var previous=document.activeElement; panel.setAttribute('tabindex','-1'); panelStack.push(panel);
    function focusables(){ return Array.prototype.slice.call(panel.querySelectorAll('a[href],button:not([disabled]),input:not([disabled]),select:not([disabled]),textarea:not([disabled])')); }
    function key(ev){
      if(panelStack[panelStack.length-1]!==panel) return; // a form opened over the lead page owns the keyboard
      if(ev.key==='Escape'){ ev.preventDefault(); ev.stopImmediatePropagation(); onEscape(); return; }
      if(ev.key!=='Tab') return; var n=focusables(); if(!n.length){ ev.preventDefault(); return; }
      if(ev.shiftKey&&document.activeElement===n[0]){ ev.preventDefault(); n[n.length-1].focus(); }
      else if(!ev.shiftKey&&document.activeElement===n[n.length-1]){ ev.preventDefault(); n[0].focus(); }
    }
    document.addEventListener('keydown',key,true); (focusables()[1]||focusables()[0]||panel).focus();
    return function(){ document.removeEventListener('keydown',key,true); var at=panelStack.indexOf(panel); if(at>=0) panelStack.splice(at,1); if(previous&&previous.focus) try{ previous.focus(); }catch(_e){} };
  }
  /* The portal's centred modal (admin/beta-app.js openActionModal): backdrop, sheet, head with a close cross, cards
     inside, actions bottom-right. Modals can stack (a form over the lead page); the top one owns the keyboard. */
  function openPanel(titleText, detailText, pillText){
    var backdrop=make('div','beta-modal-backdrop beta-form-backdrop open sales-crm-modal-backdrop'); backdrop.style.zIndex=String(1000+panelStack.length);
    var panel=make('div','beta-modal beta-form-modal sales-crm-modal'); panel.setAttribute('role','dialog'); panel.setAttribute('aria-modal','true');
    var head=make('div','beta-form-modal__head'), titleWrap=make('div');
    var title=make('h3','',titleText); title.id='salesCrmPanelTitle'+Date.now(); panel.setAttribute('aria-labelledby',title.id);
    var detail=make('p','',detailText||''); titleWrap.appendChild(title); titleWrap.appendChild(detail); head.appendChild(titleWrap);
    var actions=make('div','sales-crm-modal-actions'); if(pillText) actions.appendChild(make('span','page-pill',pillText));
    var closeBtn=make('button','beta-form-modal__close'); closeBtn.type='button'; closeBtn.setAttribute('aria-label','Close'); closeBtn.appendChild(icon('x')); actions.appendChild(closeBtn); head.appendChild(actions);
    var shell=make('div','sales-crm-modal-body'); panel.appendChild(head); panel.appendChild(shell); backdrop.appendChild(panel);
    document.body.appendChild(backdrop); document.body.classList.add('beta-form-modal-open');
    var api={panel:panel,shell:shell,title:title,detail:detail,actions:actions,closeBtn:closeBtn,onClose:null,closed:false};
    var release=null;
    api.close=function(value){ if(api.closed) return; api.closed=true; if(backdrop.parentNode) backdrop.parentNode.removeChild(backdrop); if(release) release(); if(!document.querySelector('.sales-crm-modal-backdrop')) document.body.classList.remove('beta-form-modal-open'); if(api.onClose) api.onClose(value); };
    api.focus=function(){ release=trapDialog(panel,function(){ api.close(null); }); };
    closeBtn.addEventListener('click',function(){ api.close(null); });
    backdrop.addEventListener('click',function(ev){ if(ev.target===backdrop) api.close(null); });
    return api;
  }
  function formPanel(opts){
    return new Promise(function(resolve){
      var p=openPanel(opts.title,opts.detail,opts.mode||''); p.onClose=resolve;
      var card=make('div','inline-action-card beta-form-modal__body'), form=make('form','drawer-form inline-action-form beta-action-form'), controls=[];
      (opts.fields||[]).forEach(function(f){
        if(f.type==='section'){ form.appendChild(make('h3','beta-form-section-title',f.label)); if(f.help) form.appendChild(make('p','beta-form-help',f.help)); return; }
        if(f.type==='help'){ form.appendChild(make('p','beta-form-help',f.label)); return; }
        var label=make('label','field'+(f.wide?' field-wide':'')); label.appendChild(make('span','',f.label));
        var input;
        if(f.type==='textarea'){ input=document.createElement('textarea'); input.rows=f.rows||3; }
        else if(f.type==='select'){ input=document.createElement('select'); (f.options||[]).forEach(function(o){ var op=document.createElement('option'); op.value=String(o.value); op.textContent=o.label; input.appendChild(op); }); }
        else { input=document.createElement('input'); input.type=f.type||'text'; if(f.inputmode) input.setAttribute('inputmode',f.inputmode); if(f.autocomplete) input.setAttribute('autocomplete',f.autocomplete); }
        input.name=f.key; if(f.placeholder) input.placeholder=f.placeholder; if(f.required) input.required=true;
        if(typeof f.value!=='undefined'&&f.value!==null) input.value=String(f.value);
        label.appendChild(input); if(f.help) label.appendChild(make('small','',f.help));
        controls.push({f:f,input:input}); form.appendChild(label);
      });
      var actions=make('div','inline-page-actions'); var cancel=make('button','btn ghost','Cancel'); cancel.type='button';
      var submit=make('button','btn '+(opts.danger?'danger':'primary'),opts.submitText||'Save'); submit.type='submit'; form.id='salesCrmForm'+(++formSeq);
      actions.appendChild(cancel); actions.appendChild(submit); form.appendChild(actions); card.appendChild(form); p.shell.appendChild(card); p.focus();
      cancel.addEventListener('click',function(){ p.close(null); });
      form.addEventListener('submit',function(ev){
        ev.preventDefault(); var payload={};
        for(var i=0;i<controls.length;i++){ var c=controls[i], v=String(c.input.value||'').trim();
          if(c.f.required&&!v){ c.input.focus(); c.input.style.borderColor='var(--bad)'; return; }
          payload[c.f.key]=v; }
        p.close(payload);
      });
    });
  }

  function leadFields(lead, state){
    lead=lead||{};
    var fields=[
      {type:'section',label:'The church'},
      {key:'churchName',label:'Church name',required:true,value:lead.churchName,placeholder:'Rhema Tembisa',wide:true},
      {key:'area',label:'Area',value:lead.area,placeholder:'Tembisa'},
      {key:'sizeBand',label:'Size',type:'select',options:options(SIZES),value:lead.sizeBand||''},
      {type:'section',label:'Who you speak to'},
      {key:'contactName',label:'Name',value:lead.contactName,placeholder:'Pastor N. Mahlangu',autocomplete:'off'},
      {key:'contactRole',label:'Role',value:lead.contactRole,placeholder:'Senior pastor'},
      {key:'phone',label:'Phone / WhatsApp',type:'tel',inputmode:'tel',value:lead.phone,placeholder:'082 123 4567',autocomplete:'off'},
      {key:'email',label:'Email',type:'email',value:lead.email,autocomplete:'off',help:'The same email or phone they sign up with is how this lead follows them into onboarding.'},
      {type:'section',label:'The opportunity'},
      {key:'source',label:'Where it came from',type:'select',options:options(SOURCES),value:lead.source||'REFERRAL'},
      {key:'sourceDetail',label:'Detail',value:lead.sourceDetail,placeholder:'Referred by Grace Family'},
      {key:'interest',label:'Plan interest',type:'select',options:options(INTERESTS),value:lead.interest||'UNSURE'},
      {key:'nextStep',label:'Next step',value:lead.nextStep,placeholder:'Call to book a demo'},
      {key:'nextStepAt',label:'When',type:'datetime-local',value:toLocalInput(lead.nextStepAt)}
    ];
    if(state.role==='OWNER'){
      fields.push({key:'ownerEmail',label:'Owner',type:'select',value:lead.id?(lead.ownerEmail||''):state.me.email,
        options:[{value:'',label:'Nobody yet'}].concat(state.reps.filter(function(r){ return r.active||r.email===lead.ownerEmail; }).map(function(r){ return {value:r.email,label:r.fullName}; }))});
    }
    if(!lead.id) fields.push({key:'note',label:'First note',type:'textarea',wide:true,placeholder:'How you met, what they use today, who decides'});
    return fields;
  }
  function leadPayload(values){ var out={}; Object.keys(values).forEach(function(k){ out[k]=values[k]; }); if('nextStepAt' in out) out.nextStepAt=fromLocalInput(out.nextStepAt); return out; }

  function mount(host, opts){
    opts=opts||{};
    var state={role:'',me:{},reps:[],view:'week',search:'',owner:'',counts:{},leads:[],loading:false};
    clear(host); host.classList.add('sales-crm','section-page-generated');
    var tabs=make('div','page-pills sales-crm-views'); tabs.setAttribute('role','tablist'); tabs.setAttribute('aria-label','Pipeline');
    var card=make('section','card sales-crm-card'); card.setAttribute('data-sunset-record','1');
    // the portal's record-page anatomy: a page head on the page, then white blocks for the filters and the table
    var head=make('div','page-head'); var headText=make('div');
    headText.appendChild(make('h3','','Demo bookings and leads')); var sub=make('p','','From the website, the app store and referrals'); headText.appendChild(sub);
    var headActions=make('div','page-head-actions');
    var teamBtn=make('button','btn ghost'); teamBtn.type='button'; teamBtn.appendChild(icon('users')); teamBtn.appendChild(document.createTextNode(' Sales team')); teamBtn.hidden=true;
    var assignBtn=make('button','btn ghost'); assignBtn.type='button'; assignBtn.appendChild(icon('user-check')); assignBtn.appendChild(document.createTextNode(' Assign leads')); assignBtn.hidden=true;
    var addBtn=make('button','btn primary'); addBtn.type='button'; addBtn.appendChild(icon('plus')); addBtn.appendChild(document.createTextNode(' Add lead'));
    headActions.appendChild(teamBtn); headActions.appendChild(assignBtn); headActions.appendChild(addBtn); head.appendChild(headText); head.appendChild(headActions);
    var tools=make('div','beta-tools inline-action-card'); tools.setAttribute('aria-label','Lead filters');
    var searchField=make('label','field field-wide'); searchField.appendChild(make('span','','Search')); var searchInput=make('input'); searchInput.type='search'; searchInput.placeholder='Church, contact, area or phone'; searchField.appendChild(searchInput);
    var ownerField=make('label','field'); ownerField.appendChild(make('span','','Owner')); var ownerSelect=make('select'); ownerField.appendChild(ownerSelect); ownerField.hidden=true;
    tools.appendChild(searchField); tools.appendChild(ownerField);
    var meta=make('p','table-count-note','Loading leads'); var tableHost=make('div','beta-table-host'); tableHost.id=(host.id||'salesCrm')+'Table';
    // the white block the table lives in; flagged so the page's normaliser leaves it alone
    var records=make('section','card sunset sales-crm-records'); records.setAttribute('data-sunset-record','1');
    records.appendChild(tabs); records.appendChild(tableHost); records.appendChild(meta);
    card.appendChild(head); card.appendChild(tools); card.appendChild(records);
    host.appendChild(card);

    function columns(){
      var cols=[
        {label:'Church',render:function(l){ var w=make('div'); var b=make('button','sales-crm-open'); b.type='button'; b.setAttribute('data-lead-id',l.id); b.appendChild(make('strong','',l.churchName)); w.appendChild(b); if(l.area) w.appendChild(make('p','beta-muted-line',l.area)); return w; }},
        {label:'Contact',render:function(l){ return l.contactName||'-'; }},
        {label:'Source',render:function(l){ var s=labelOf(SOURCES,l.source); return l.sourceDetail&&l.sourceDetail!==s ? (l.source==='REFERRAL'?'Referral · '+l.sourceDetail.replace(/^referred by\s+/i,''):l.sourceDetail) : s; }},
        {label:'Interest',render:function(l){ return l.stage==='TRIAL'?'Trial':(l.interest==='UNSURE'?'-':labelOf(INTERESTS,l.interest)); }},
        {label:'Next step',render:nextStepText}
      ];
      if(state.role==='OWNER') cols.push({label:'Owner',render:function(l){ return l.ownerName?String(l.ownerName).split(' ')[0]:'Nobody yet'; }});
      cols.push({label:'Status',align:'right',status:false,render:function(l){ return statusNode(l.status); }});
      return cols;
    }
    function emptyNode(){
      var w=make('div','beta-table-empty'); w.appendChild(icon('inbox')); var t=make('div');
      t.appendChild(make('b','',state.search?'No lead matches that search':'Nothing in this list'));
      t.appendChild(make('span','',state.search?'Try the church name, the area or a phone number.':(state.view==='week'?'Add the churches you are speaking to and they will show here when a step is due.':'Leads move here as they progress.')));
      w.appendChild(t); return w;
    }
    function renderTabs(){
      clear(tabs);
      VIEWS.forEach(function(v){ var s=make('button','page-pill'+(state.view===v[0]&&!state.search?' on':'')); s.type='button'; s.setAttribute('role','tab'); s.setAttribute('aria-selected',state.view===v[0]?'true':'false'); s.setAttribute('data-view',v[0]); s.appendChild(document.createTextNode(v[1])); s.appendChild(make('b','',state.counts[v[0]]||0)); tabs.appendChild(s); });
    }
    function renderTable(){
      renderTabs();
      var n=state.leads.length;
      meta.textContent=state.search ? n+' lead'+(n===1?'':'s')+' match “'+state.search+'”' : (state.role==='OWNER'&&state.counts.unassigned ? state.counts.unassigned+' open lead'+(state.counts.unassigned===1?' has':'s have')+' no owner yet' : n+' lead'+(n===1?'':'s'));
      if(window.BetaTables) BetaTables.renderInto(tableHost, columns(), state.leads, emptyNode(), {ariaLabel:'Leads'});
      assignBtn.hidden=!(state.role==='OWNER'&&state.counts.unassigned>0);
      if(opts.onCounts) opts.onCounts(state.counts);
    }
    function load(){
      var qs='?view='+(state.search?'all':state.view); if(state.search) qs+='&search='+encodeURIComponent(state.search); if(state.owner) qs+='&owner='+encodeURIComponent(state.owner);
      return request('/leads'+qs).then(function(data){ state.counts=data.counts||{}; state.leads=data.leads||[]; renderTable(); })
        .catch(function(err){ meta.textContent="Couldn't load leads. "+(err.message||''); if(err.status===401&&opts.onSignedOut) opts.onSignedOut(); });
    }
    function loadReps(){
      if(state.role!=='OWNER') return Promise.resolve();
      return request('/reps').then(function(data){ state.reps=data.reps||[]; clear(ownerSelect);
        [['','Everyone'],['unassigned','Nobody yet']].concat(state.reps.map(function(r){ return [r.email,r.fullName]; })).forEach(function(p){ var o=document.createElement('option'); o.value=p[0]; o.textContent=p[1]; ownerSelect.appendChild(o); });
        ownerSelect.value=state.owner; });
    }

    function addLead(){
      formPanel({title:'Add a lead',detail:'A church you are speaking to. It stays yours until it is won or lost.',mode:'Growth · CRM',submitText:'Add lead',fields:leadFields(null,state)})
        .then(function(values){ if(!values) return; return request('/leads',{method:'POST',body:leadPayload(values)}).then(function(){ toast('Lead added'); return load(); }); })
        .catch(function(err){ toast(err.message||'Could not add the lead'); });
    }

    /* ---- hand leads nobody owns to one person, in one go (owner only) ---- */
    function openAssign(){
      var p=openPanel('Assign leads','Open leads nobody owns yet — demo bookings and website enquiries land here. Tick the ones to hand over.','Owner only'); p.focus(); p.onClose=function(){ load(); };
      var card=make('div','card sunset-overview'); card.appendChild(make('h3','','Leads with no owner')); var list=make('div','rows'); card.appendChild(list);
      var foot=make('div','beta-tools inline-action-card'); foot.style.marginTop='14px';
      var field=make('label','field'); field.appendChild(make('span','','Give them to')); var sel=make('select'); state.reps.filter(function(r){ return r.active; }).sort(function(a,b){ return (b.canSignIn?1:0)-(a.canSignIn?1:0); }).forEach(function(r){ var o=make('option','',r.fullName); o.value=r.email; sel.appendChild(o); }); // reps first: handing over is the usual reason to be here field.appendChild(sel);
      var go=make('button','btn primary'); go.type='button'; go.appendChild(icon('user-check')); go.appendChild(document.createTextNode(' Assign')); foot.appendChild(field); foot.appendChild(go); card.appendChild(foot); p.shell.appendChild(card);
      request('/leads?view=all&owner=unassigned').then(function(data){
        var open=(data.leads||[]).filter(function(l){ return l.stage!=='WON'&&l.stage!=='LOST'; });
        if(!open.length){ list.appendChild(illoRow('ob-people','Every open lead has an owner','New demo bookings land here')); go.disabled=true; return; }
        open.forEach(function(l){ var box=make('input'); box.type='checkbox'; box.checked=true; box.value=l.id; box.setAttribute('aria-label','Assign '+l.churchName); var r=illoRow(l.stage==='DEMO'?'ob-cal':'ob-church',l.churchName,[l.contactName,labelOf(SOURCES,l.source),nextStepText(l)].filter(function(x){ return x&&x!=='-'; }).join(' · '),box); var lab=make('label'); lab.className='sales-crm-pick'; while(r.firstChild) lab.appendChild(r.firstChild); list.appendChild(lab); });
      }).catch(function(err){ toast(err.message||'Could not load the leads'); });
      go.addEventListener('click',function(){ var ids=Array.prototype.slice.call(list.querySelectorAll('input:checked')).map(function(b){ return b.value; }); if(!ids.length){ toast('Tick at least one lead'); return; }
        request('/leads/assign',{method:'POST',body:{ownerEmail:sel.value,leadIds:ids}}).then(function(res){ toast(res.assigned+' lead'+(res.assigned===1?'':'s')+' assigned'); p.close(null); }).catch(function(err){ toast(err.message||'Could not assign'); }); });
    }

    /* ---- the lead page ---- */
    function openLead(leadId){
      var p=openPanel('Loading…','', ''); p.panel.classList.add('sales-crm-lead'); p.focus(); p.onClose=function(){ load(); };
      var body=make('div','sales-crm-lead-body sunset-overview'); p.shell.appendChild(body);
      function paint(data){
        var lead=data.lead, acts=data.activities||[]; clear(body);
        p.title.textContent=lead.churchName; p.detail.textContent=[lead.contactName,lead.contactRole,lead.area].filter(Boolean).join(' · ')||'No contact yet';
        var pill=p.actions.querySelector('.page-pill'); if(!pill){ pill=make('span','page-pill'); p.actions.insertBefore(pill,p.actions.firstChild); } pill.textContent=labelOf(STAGES,lead.stage);

        var reach=make('div','sales-crm-reach');
        var wa=waLink(lead.phone);
        if(wa){ var a=make('a','btn primary'); a.href=wa; a.target='_blank'; a.rel='noopener'; a.appendChild(icon('brand-whatsapp')); a.appendChild(document.createTextNode(' WhatsApp')); reach.appendChild(a); }
        if(lead.phone){ var c=make('a','btn ghost'); c.href='tel:'+String(lead.phone).replace(/[^\d+]/g,''); c.appendChild(icon('phone')); c.appendChild(document.createTextNode(' '+lead.phone)); reach.appendChild(c); }
        if(lead.email){ var m=make('a','btn ghost'); m.href='mailto:'+lead.email; m.appendChild(icon('mail')); m.appendChild(document.createTextNode(' Email')); reach.appendChild(m); }
        var edit=make('button','btn ghost'); edit.type='button'; edit.appendChild(icon('pencil')); edit.appendChild(document.createTextNode(' Edit')); reach.appendChild(edit);
        body.appendChild(reach);

        var grid=make('div','row c-2 sales-crm-lead-grid');
        var next=make('div','card'); next.appendChild(make('h3','','Next step'));
        var lead1=make('div','lead'); lead1.appendChild(make('b','',lead.nextStep||'Nothing planned')); next.appendChild(lead1);
        var when=make('div','sub'); when.appendChild(statusNode(lead.status)); if(lead.nextStepAt) when.appendChild(document.createTextNode('  '+whenLabel(lead.nextStepAt))); next.appendChild(when);
        next.appendChild(make('p','beta-form-help','Log what happened. It sets the next step in the same move.'));
        var quick=make('div','sales-crm-quick');
        [['CALL','REACHED','Spoke on a call','phone'],['CALL','NO_ANSWER','No answer','phone-off'],['WHATSAPP','REACHED','WhatsApp','brand-whatsapp'],['VISIT','','Visit','map-pin'],['DEMO','','Demo done','presentation'],['NOTE','','Note','note']].forEach(function(q){
          var b=make('button','btn ghost'); b.type='button'; b.appendChild(icon(q[3])); b.appendChild(document.createTextNode(' '+q[2])); b.addEventListener('click',function(){ logActivity(lead,q[0],q[1],q[2]); }); quick.appendChild(b); });
        next.appendChild(quick); grid.appendChild(next);

        var facts=make('div','card'); facts.appendChild(make('h3','','Lead')); var lst=make('div','rows');
        function fact(illo,title,value){ if(value) lst.appendChild(illoRow(illo,value,title)); }
        fact('ob-cert','Stage',labelOf(STAGES,lead.stage)+(lead.stage==='LOST'&&lead.lostReason?' · '+lead.lostReason:''));
        fact('ob-coins','Plan interest',labelOf(INTERESTS,lead.interest));
        fact('ob-people','Size',lead.sizeBand?labelOf(SIZES,lead.sizeBand):'');
        fact('ob-globe','Source',[labelOf(SOURCES,lead.source),lead.sourceDetail].filter(Boolean).join(' · '));
        fact('ob-profile','Owner',lead.ownerName||'Nobody yet');
        fact('ob-church','On Churpay',lead.churchId?'Church is live':(lead.onboardingRequestId?'Onboarding started':''));
        facts.appendChild(lst);
        var stageRow=make('div','sales-crm-quick');
        if(lead.stage!=='WON'&&lead.stage!=='LOST'){
          var stageBtn=make('button','btn ghost'); stageBtn.type='button'; stageBtn.appendChild(icon('arrows-right')); stageBtn.appendChild(document.createTextNode(' Move stage')); stageBtn.addEventListener('click',function(){ moveStage(lead); }); stageRow.appendChild(stageBtn);
          var lostBtn=make('button','btn ghost'); lostBtn.type='button'; lostBtn.appendChild(icon('circle-x')); lostBtn.appendChild(document.createTextNode(' Mark lost')); lostBtn.addEventListener('click',function(){ markLost(lead); }); stageRow.appendChild(lostBtn);
        } else {
          var reopen=make('button','btn ghost'); reopen.type='button'; reopen.appendChild(icon('rotate')); reopen.appendChild(document.createTextNode(' Reopen')); reopen.addEventListener('click',function(){ patch(lead.id,{stage:'CONTACTED',lostReason:''},'Lead reopened'); }); stageRow.appendChild(reopen);
        }
        facts.appendChild(stageRow); grid.appendChild(facts); body.appendChild(grid);

        var timeline=make('div','card'); timeline.appendChild(make('h3','','Timeline')); timeline.appendChild(make('div','sub',acts.length?acts.length+' entr'+(acts.length===1?'y':'ies')+', newest first':'Nothing logged yet'));
        var tl=make('div','rows');
        acts.forEach(function(a){ var k=KINDS[a.kind]||KINDS.NOTE; var noAnswer=a.outcome==='NO_ANSWER';
          tl.appendChild(illoRow(KIND_ILLO[a.kind]||'ob-cert', k[1]+(noAnswer?' · no answer':''), [a.note,a.actorName==='system'?'Churpay':a.actorName].filter(Boolean).join(' — '), make('em','stw '+(noAnswer?'late':'off'),whenLabel(a.createdAt)))); });
        if(!acts.length) tl.appendChild(illoRow('ob-bell','Nothing logged yet','Calls, visits, WhatsApps and notes land here'));
        timeline.appendChild(tl); body.appendChild(timeline);

        edit.addEventListener('click',function(){
          formPanel({title:'Edit lead',detail:lead.churchName,mode:'Growth · CRM',fields:leadFields(lead,state)}).then(function(values){ if(!values) return; return patch(lead.id,leadPayload(values),'Lead saved'); }).catch(function(err){ toast(err.message||'Could not save'); });
        });
      }
      function refresh(){ return request('/leads/'+leadId).then(paint).catch(function(err){ toast(err.message||'Could not open the lead'); p.close(null); }); }
      function patch(id, body, done){ return request('/leads/'+id,{method:'PATCH',body:body}).then(function(){ toast(done); return refresh(); }).catch(function(err){ toast(err.message||'Could not save'); }); }
      function logActivity(lead, kind, outcome, label){
        var noAnswer=outcome==='NO_ANSWER';
        formPanel({title:label,detail:lead.churchName,mode:'Log',submitText:'Log it',fields:[
          {key:'note',label:kind==='NOTE'?'Note':'What was said',type:'textarea',wide:true,required:kind==='NOTE',placeholder:noAnswer?'Optional':'What they use today, objections, who decides'},
          {type:'section',label:'Next step'},
          {key:'nextStep',label:'What happens next',value:noAnswer?'Call again':(lead.nextStep||''),placeholder:'Send onboarding link'},
          {key:'nextStepAt',label:'When',type:'datetime-local',value:''}
        ]}).then(function(values){ if(!values) return;
          var body={kind:kind,note:values.note}; if(outcome) body.outcome=outcome; if(kind!=='NOTE'||values.nextStep||values.nextStepAt){ body.nextStep=values.nextStep; body.nextStepAt=fromLocalInput(values.nextStepAt); }
          return request('/leads/'+lead.id+'/activities',{method:'POST',body:body}).then(function(){ toast('Logged'); return refresh(); });
        }).catch(function(err){ toast(err.message||'Could not log that'); });
      }
      function moveStage(lead){
        formPanel({title:'Move stage',detail:lead.churchName+' · Onboarding, Trial and Won also move by themselves when the church signs up.',mode:'Growth · CRM',fields:[
          {key:'stage',label:'Stage',type:'select',value:lead.stage,options:options(STAGES.filter(function(s){ return s[0]!=='LOST'; }))}
        ]}).then(function(values){ if(!values||values.stage===lead.stage) return; return patch(lead.id,{stage:values.stage},'Stage moved'); });
      }
      function markLost(lead){
        formPanel({title:'Mark lost',detail:lead.churchName,mode:'Growth · CRM',danger:true,submitText:'Mark lost',fields:[
          {key:'lostReason',label:'Why was it lost?',type:'textarea',wide:true,required:true,placeholder:'Staying with their bank’s speedpoint; revisit in January'}
        ]}).then(function(values){ if(!values) return; return patch(lead.id,{stage:'LOST',lostReason:values.lostReason},'Marked lost'); });
      }
      refresh();
    }

    /* ---- sales team (owner only) ---- */
    function openTeam(){
      var p=openPanel('Sales team','Who can own leads. A rep signs in at '+SIGN_IN_URL+' and sees only their own leads.','Owner only'); p.focus(); p.onClose=function(){ loadReps().then(load); };
      var card=make('div','card'); var top=make('div','sales-crm-head'); top.appendChild(make('h3','','People')); var add=make('button','btn primary'); add.type='button'; add.appendChild(icon('plus')); add.appendChild(document.createTextNode(' Add sales rep')); top.appendChild(add); card.appendChild(top);
      var teamHost=make('div','beta-table-host'); teamHost.id='salesCrmTeamTable'; card.appendChild(teamHost); p.shell.appendChild(card);
      function showPassword(rep, password){
        var note=make('div','card sales-crm-secret'); note.appendChild(make('h3','','Temporary password for '+rep.fullName));
        note.appendChild(make('p','beta-form-help','Shown once. Send it to them privately; they sign in at '+SIGN_IN_URL+' with '+rep.email+' and should change it under Account.'));
        var code=make('code','',password); note.appendChild(code);
        var copy=make('button','btn ghost'); copy.type='button'; copy.appendChild(icon('copy')); copy.appendChild(document.createTextNode(' Copy')); copy.addEventListener('click',function(){ if(navigator.clipboard) navigator.clipboard.writeText(password).then(function(){ toast('Copied'); }); });
        note.appendChild(copy); p.shell.insertBefore(note,card);
      }
      function paint(){
        BetaTables.renderInto(teamHost,[
          {label:'Name',render:function(r){ var w=make('div'); w.appendChild(make('strong','',r.fullName)); w.appendChild(make('p','beta-muted-line',r.email)); return w; }},
          {label:'Phone',render:function(r){ return r.phone||'-'; }},
          {label:'Open leads',align:'right',render:function(r){ return String(r.openLeads||0); }},
          {label:'Won · 30d',align:'right',render:function(r){ return String(r.won30d||0); }},
          {label:'Last activity',render:function(r){ return r.lastActivityAt?whenLabel(r.lastActivityAt):'-'; }},
          {label:'Status',render:function(r){ return !r.active?'Inactive':(r.canSignIn?'Active':'Owner'); }},
          {label:'Actions',render:function(r){ if(!r.canSignIn) return BetaTables.actionButtons([{label:'Edit',action:'edit',cls:'ghost',extra:{'rep-id':r.id}},{label:'Copy signup link',action:'link',cls:'ghost',more:true,extra:{'rep-id':r.id}}]);
            return BetaTables.actionButtons([{label:'Commission',action:'commission',cls:'ghost',extra:{'rep-id':r.id}},{label:'Edit',action:'edit',cls:'ghost',extra:{'rep-id':r.id}},{label:'Copy signup link',action:'link',cls:'ghost',more:true,extra:{'rep-id':r.id}},{label:'New password',action:'reset',cls:'ghost',more:true,extra:{'rep-id':r.id}},{label:r.active?'Deactivate':'Enable',action:'toggle',cls:r.active?'danger':'ghost',more:true,extra:{'rep-id':r.id}}]); }}
        ],state.reps,make('div','beta-table-empty','No one yet'),{ariaLabel:'Sales team',noPaging:true});
      }
      function reload(){ return loadReps().then(paint); }
      add.addEventListener('click',function(){
        formPanel({title:'Add sales rep',detail:'Creates their sign-in. You get a temporary password to pass on.',mode:'Owner only',submitText:'Add rep',fields:[
          {key:'fullName',label:'Full name',required:true,autocomplete:'off'},{key:'email',label:'Work email',type:'email',required:true,autocomplete:'off',help:'Their sign-in, and where the security code is sent.'},{key:'phone',label:'Phone / WhatsApp',type:'tel',inputmode:'tel',autocomplete:'off'}
        ]}).then(function(values){ if(!values) return; return request('/reps',{method:'POST',body:values}).then(function(data){ return reload().then(function(){ showPassword(data.rep,data.temporaryPassword); }); }); })
          .catch(function(err){ toast(err.message||'Could not add the rep'); });
      });
      teamHost.addEventListener('click',function(ev){
        var btn=ev.target.closest('[data-beta-row-action]'); if(!btn) return; var rep=state.reps.filter(function(r){ return r.id===btn.getAttribute('data-rep-id'); })[0]; if(!rep) return;
        var action=btn.getAttribute('data-beta-row-action');
        if(action==='edit'){ formPanel({title:'Edit '+rep.fullName,detail:rep.email,mode:'Owner only',fields:[{key:'fullName',label:'Full name',required:true,value:rep.fullName},{key:'phone',label:'Phone / WhatsApp',type:'tel',value:rep.phone||''}].concat(rep.earnsCommission?[
            {type:'section',label:'Commission terms',help:'Rands per church, earned once when its first paid invoice clears. Changes apply to commissions earned from now on.'},
            {key:'commissionGrowth',label:'Growth · monthly',type:'number',inputmode:'numeric',value:rep.commissionGrowthCents/100},{key:'commissionChurchPlus',label:'Church+ · monthly',type:'number',inputmode:'numeric',value:rep.commissionChurchPlusCents/100},
            {key:'commissionAnnual',label:'Any annual plan',type:'number',inputmode:'numeric',value:rep.commissionAnnualCents/100},{key:'bonusTarget',label:'Bonus target (paid churches in a month)',type:'number',inputmode:'numeric',value:rep.bonusTarget},{key:'bonus',label:'Bonus',type:'number',inputmode:'numeric',value:rep.bonusCents/100}]:[])}).then(function(v){ if(!v) return; return request('/reps/'+rep.id,{method:'PATCH',body:v}).then(reload); }).catch(function(err){ toast(err.message); }); }
        if(action==='link'){ copyText(SIGNUP_BASE+rep.referralCode,'Signup link copied'); }
        if(action==='commission'){ var cp=openPanel('Commission · '+rep.fullName,'What they have earned, month by month. A month can be marked paid once it has ended.','Owner only'); cp.focus(); var host=make('div'); cp.shell.appendChild(host); renderCommission(host,{repEmail:rep.email,month:thisMonth(),canPay:true}); }
        if(action==='reset'){ formPanel({title:'New password for '+rep.fullName,detail:'Their current password stops working at once.',mode:'Owner only',danger:true,submitText:'Make new password',fields:[]}).then(function(v){ if(!v) return; return request('/reps/'+rep.id,{method:'PATCH',body:{resetPassword:true}}).then(function(data){ showPassword(data.rep,data.temporaryPassword); }); }).catch(function(err){ toast(err.message); }); }
        if(action==='toggle'){ formPanel({title:(rep.active?'Deactivate ':'Enable ')+rep.fullName,detail:rep.active?'They are signed out at once and can no longer sign in. Their leads stay in their name until you reassign them.':'They can sign in again.',mode:'Owner only',danger:rep.active,submitText:rep.active?'Deactivate':'Enable',fields:[]}).then(function(v){ if(!v) return; return request('/reps/'+rep.id,{method:'PATCH',body:{active:!rep.active}}).then(reload); }).catch(function(err){ toast(err.message); }); }
      });
      reload();
    }

    tabs.addEventListener('click',function(ev){ var s=ev.target.closest('[data-view]'); if(!s) return; state.view=s.getAttribute('data-view'); state.search=''; searchInput.value=''; load(); });
    tabs.addEventListener('keydown',function(ev){ if(ev.key!=='Enter'&&ev.key!==' ') return; var s=ev.target.closest('[data-view]'); if(!s) return; ev.preventDefault(); s.click(); });
    var searchTimer=null; searchInput.addEventListener('input',function(){ window.clearTimeout(searchTimer); searchTimer=window.setTimeout(function(){ state.search=searchInput.value.trim(); load(); },280); });
    ownerSelect.addEventListener('change',function(){ state.owner=ownerSelect.value; load(); });
    addBtn.addEventListener('click',addLead); teamBtn.addEventListener('click',openTeam); assignBtn.addEventListener('click',openAssign);
    tableHost.addEventListener('click',function(ev){ var b=ev.target.closest('[data-lead-id]'); if(b){ openLead(b.getAttribute('data-lead-id')); return; } var tr=ev.target.closest('tbody tr'); if(tr&&!ev.target.closest('button,a')){ var o=tr.querySelector('[data-lead-id]'); if(o) openLead(o.getAttribute('data-lead-id')); } });

    renderTabs();
    var ready=request('/me').then(function(data){
      state.role=data.role; state.me=data.me||{};
      if(state.role==='OWNER'){ teamBtn.hidden=false; ownerField.hidden=false; }
      else { headText.querySelector('h3').textContent='Your leads'; sub.textContent='Every church you are speaking to. Demo bookings the owner hands you land here too.'; }
      if(opts.onReady) opts.onReady(state);
      return loadReps().then(load);
    }).catch(function(err){ meta.textContent=err.status===401||err.status===403?'Sign in again to see the pipeline.':"Couldn't load the pipeline."; if((err.status===401||err.status===403)&&opts.onSignedOut) opts.onSignedOut(); });
    return {reload:load,ready:ready,state:state};
  }

  window.SalesCrm={mount:mount,request:request,formPanel:formPanel,toast:toast,renderCommission:renderCommission,statementHtml:statementHtml,copyText:copyText,signupLink:function(code){ return code?SIGNUP_BASE+code:''; }};
})();
