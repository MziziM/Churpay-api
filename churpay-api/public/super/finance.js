/* Finance: the business's money in one owner tab (founder 2026-10-07: "a financial management tab in owner so that we
   can have all the financial happenings in the business and projections that we can show investors, without searching
   for spreadsheets all over"). Income comes from Churpay's own records, team pay from Team pay, every other cost is
   added once (monthly ones repeat) or imported from the bank statement CSV. Projections are the funding model behind
   the investor deck. The investor pack prints from the live numbers. Forms and toasts are the CRM's (sales-crm.js). */
(function(){
  'use strict';
  var ZONE='Africa/Johannesburg', API='/api/super', TOKEN_KEY='churpay.super.token';
  function C(){ return window.SalesCrm; }
  function make(tag, cls, text){ var n=document.createElement(tag); if(cls) n.className=cls; if(typeof text!=='undefined'&&text!==null) n.textContent=String(text); return n; }
  function icon(name){ var i=make('i','ti ti-'+name); i.setAttribute('aria-hidden','true'); return i; }
  function clear(node){ while(node&&node.firstChild) node.removeChild(node.firstChild); }
  function btn(label, iconName, cls){ var b=make('button','btn '+(cls||'ghost')); b.type='button'; if(iconName) b.appendChild(icon(iconName)); b.appendChild(document.createTextNode((iconName?' ':'')+label)); if(readOnly()&&!/^(Download|Open the|Print)/.test(label)) b.hidden=true; return b; }
  // the accountant's staff page reads Finance; only the owner adds, edits or deletes (founder 2026-10-08)
  function readOnly(){ return !!window.CHURPAY_FINANCE_READONLY; }
  function esc(v){ return String(v==null?'':v).replace(/[&<>"]/g,function(c){ return {'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;'}[c]; }); }
  function rands(c){ var n=Math.round(Number(c||0))/100; var neg=n<0; n=Math.abs(n); var whole=Math.floor(n).toString().replace(/\B(?=(\d{3})+(?!\d))/g,' '); var cc=Math.round((n%1)*100); return (neg?'−':'')+'R '+whole+(cc?','+String(cc).padStart(2,'0'):''); }
  function randsK(c){ var n=Number(c||0)/100; var a=Math.abs(n); var s=a>=1e6?(a/1e6).toFixed(1).replace('.',',')+'m':a>=1e4?Math.round(a/1e3)+'k':Math.round(a).toString().replace(/\B(?=(\d{3})+(?!\d))/g,' '); return (n<0?'−':'')+'R '+s; }
  function monthLabel(ym, short){ var d=new Date(ym+'-01T12:00:00'); return isNaN(d)?ym:d.toLocaleDateString('en-ZA',short?{month:'short'}:{month:'long',year:'numeric'}); }
  function monthShortYear(ym){ var d=new Date(ym+'-01T12:00:00'); return isNaN(d)?ym:d.toLocaleDateString('en-ZA',{month:'short',year:'2-digit'}).replace(/\s+/,' '); }
  function today(){ var d=new Date(new Date().toLocaleString('en-US',{timeZone:ZONE})); return d.getFullYear()+'-'+String(d.getMonth()+1).padStart(2,'0')+'-'+String(d.getDate()).padStart(2,'0'); }
  // money as South Africans type it, the same reader as the admin portal's readMoney: "1 500,50" is R1 500,50
  function readMoney(value){
    var raw=String(value==null?'':value).replace(/[R\s ']/gi,''); if(!raw) return NaN;
    var neg=/^-/.test(raw)||/^\(.*\)$/.test(raw); raw=raw.replace(/[()\-]/g,'');
    if(!/^[\d.,]+$/.test(raw)) return NaN;
    var lastComma=raw.lastIndexOf(','), lastDot=raw.lastIndexOf('.'), dec=-1;
    if(lastComma>=0&&lastDot>=0) dec=Math.max(lastComma,lastDot);
    else if(lastComma>=0||lastDot>=0){ var at=Math.max(lastComma,lastDot), sep=raw.charAt(at); var count=raw.split(sep).length-1, after=raw.length-at-1; dec=(count===1&&after!==3)?at:-1; }
    var whole=dec>=0?raw.slice(0,dec):raw, cents=dec>=0?raw.slice(dec+1):'';
    var n=Number(whole.replace(/[.,]/g,'')+(cents?'.'+cents.replace(/[.,]/g,''):''));
    return isFinite(n)?(neg?-n:n):NaN;
  }
  function moneyText(c){ return c?(Math.round(c)/100).toFixed(2).replace('.',','):''; }
  function request(path, opts){
    opts=opts||{}; var token=''; try{ token=localStorage.getItem(TOKEN_KEY)||''; }catch(_e){}
    var headers={Authorization:'Bearer '+token}; if(typeof opts.body!=='undefined') headers['Content-Type']='application/json';
    return fetch(API+path,{method:opts.method||'GET',headers:headers,credentials:'same-origin',body:typeof opts.body!=='undefined'?JSON.stringify(opts.body):undefined})
      .then(function(res){ return res.text().then(function(t){ var j=null; try{ j=t?JSON.parse(t):null; }catch(_e){} if(!res.ok) throw new Error((j&&j.error)||('HTTP '+res.status)); return j; }); });
  }
  var STREAMS=[['fees','Giving fees'],['subscriptions','Subscriptions'],['packs','Message packs'],['kit','Church kit']];
  var STREAM_ILLO={fees:'ob-gift',subscriptions:'ob-coins',packs:'ob-chat',kit:'ob-laptop'};
  var COST_ILLO={LOAN_INTEREST:'ob-bank',TECH:'ob-laptop',MESSAGING:'ob-chat',APPS:'ob-qr',MARKETING:'ob-speaker',TRAVEL:'ob-car',OFFICE:'ob-call',PROFESSIONAL:'ob-cert',HARDWARE:'ob-projector',BANK:'ob-bank',SALARIES_OTHER:'ob-people',OTHER:'ob-coins'};
  // open another pill of the Finance tab (the corner chip on a card)
  function goPill(label){ var panel=hosts.overview&&hosts.overview.closest('.panel'); var b=panel&&Array.prototype.filter.call(panel.querySelectorAll('.section-tabs button'),function(x){ return (x.querySelector('.qa-label')||x).textContent.trim()===label; })[0]; if(b) b.click(); }

  var data=null, loansData=null, hosts={}, mounted=false;
  function fail(err){ C().toast((err&&err.message)||'Something went wrong'); }
  function load(){ return Promise.all([request('/finance?months=12'),request('/finance/loans').catch(function(){ return {loans:[]}; })]).then(function(r){ data=r[0]; loansData=r[1]; renderAll(); }).catch(fail); }
  function months(){ return data?data.months:[]; }
  function cur(){ var m=months(); return m[m.length-1]; }
  function prev(){ var m=months(); return m[m.length-2]; }
  function costLines(){ // every cost line that has money in the window, in a fixed order
    var lines=[['team','Team pay (salaries and commission)'],['crmCommission','Commission paid in the CRM'],['kitStock','Church kit stock sold'],['cardFees','Paystack card fees (estimated)']];
    Object.keys(data.categories).forEach(function(k){ if(months().some(function(m){ return m.costs.byCategory[k]; })) lines.push(['cat:'+k,data.categories[k]]); });
    return lines.filter(function(l){ return months().some(function(m){ return costOf(m,l[0]); }); });
  }
  function costOf(m, key){ return key.indexOf('cat:')===0 ? Number(m.costs.byCategory[key.slice(4)]||0) : Number(m.costs[key]||0); }
  function planRow(ym){ return (data.plan.rows||[]).filter(function(r){ return r.month===ym; })[0]||null; }
  function card(title, sub){ return LockUI.card(title, sub); }
  function tableInto(host, cols, rows, empty, label){ var t=make('div','beta-table-host fin-table'); host.appendChild(t); if(window.BetaTables) BetaTables.renderInto(t, cols, rows, empty||'Nothing yet.', {ariaLabel:label||'Finance', noPaging:true}); return t; }
  function actionsBar(){ var bar=make('div','fin-actions');
    var add=btn('Add a cost','plus','primary'); add.setAttribute('data-fin','add'); add.addEventListener('click',function(){ editEntry(null,'COST'); });
    var fund=btn('Money in','building-bank'); fund.addEventListener('click',function(){ editEntry(null,'FUNDING'); });
    var imp=btn('Import bank statement','file-import'); imp.addEventListener('click',importBank);
    var bal=btn('Bank balance','coins'); bal.addEventListener('click',editBalance);
    var subs=btn('Our subscriptions','apps'); subs.addEventListener('click',ourSubscriptions);
    // CHUR AI answers from these figures (founder 2026-11-17: 'add ai on my finance'): the rail's own assistant, opened here
    var ask=btn('Ask AI','sparkles'); ask.setAttribute('data-fin','ask'); ask.addEventListener('click',function(){ var l=document.getElementById('churAiLauncher'); if(l) l.click(); else C().toast('CHUR AI is not on this page'); });
    [add,subs,fund,imp,bal,readOnly()?null:ask].forEach(function(b){ if(b) bar.appendChild(b); }); return bar; }
  // the services Churpay runs on, ready to fill in: an amount and how often, once (founder 2026-10-07: "cost is not
  // showing the subscriptions we are using")
  var SERVICES=[
    ['Google Cloud','Servers, database and the standby server','TECH','M'],['Google Workspace','churpay.com email','TECH','M'],
    ['Twilio','WhatsApp messages','MESSAGING','M'],['Resend','Emails Churpay sends','MESSAGING','M'],
    ['Expo (EAS)','App builds and updates','TECH','M'],['GitHub','Code and releases','TECH','M'],
    ['Claude (Anthropic)','AI: CHUR AI and building Churpay','TECH','M'],['Metricool','Social media posting','MARKETING','M'],
    ['Canva','Designs and social posts','MARKETING','M'],['Cellphone and data','Phones and data','OFFICE','M'],
    ['Apple Developer Program','The iPhone app, renewed every year','APPS','Y'],['churpay.com domain','Renewed every year','TECH','Y']
  ];
  function ourSubscriptions(){
    var have={}; (data.entries||[]).forEach(function(e){ if(e.recurring) have[String(e.description).toLowerCase()]=e; });
    var trial={}; (data.trials||[]).forEach(function(t){ trial[String(t.description).toLowerCase()]=t; });
    var first=(function(){ var d=new Date(new Date().toLocaleString('en-US',{timeZone:ZONE})); return d.getFullYear()+'-'+String(d.getMonth()+1).padStart(2,'0')+'-01'; })();
    var list=make('div','fin-subs'); var rows=[];
    SERVICES.forEach(function(sv){
      var row=make('div','fin-sub'); var name=make('div'); name.appendChild(make('strong','',sv[0])); name.appendChild(make('small','',sv[1])); row.appendChild(name);
      var got=have[sv[0].toLowerCase()], onTrial=trial[sv[0].toLowerCase()];
      if(onTrial){ row.appendChild(make('em','stw wait','Free trial until '+onTrial.endsOn+(got?' · then '+rands(got.amountCents)+(got.yearly?' a year':' a month'):''))); list.appendChild(row); return; }
      if(got){ row.appendChild(make('em','stw ok','Added · '+rands(got.amountCents)+(got.yearly?' a year':' a month'))); list.appendChild(row); return; }
      var amt=make('input'); amt.setAttribute('inputmode','decimal'); amt.placeholder='Amount (R)'; amt.setAttribute('aria-label','Amount for '+sv[0]);
      var often=make('select'); often.innerHTML='<option value="M">a month</option><option value="Y">a year</option><option value="T">free trial</option><option value="N">we don’t use it</option>'; often.value=sv[3]; often.setAttribute('aria-label','How often for '+sv[0]);
      var since=make('input'); since.type='date'; since.value=first; since.setAttribute('aria-label','Paid since for '+sv[0]); since.title='Paid since (a yearly one: the day it renews; a free trial: the day it ends)';
      often.addEventListener('change',function(){ var t=often.value==='T'; since.title=t?'The day the free trial ends':'Paid since (a yearly one: the day it renews)'; amt.placeholder=t?'Price after (R), if known':'Amount (R)'; });
      row.appendChild(amt); row.appendChild(often); row.appendChild(since); list.appendChild(row); rows.push({sv:sv,amt:amt,often:often,since:since});
    });
    list.read=function(){ var out=[], bad=null; rows.forEach(function(r){ var raw=String(r.amt.value||'').trim();
      if(r.often.value==='T'){ if(!r.since.value) throw new Error('Choose the day the free trial of '+r.sv[0]+' ends'); var after=raw?readMoney(raw):0; if(raw&&(!isFinite(after)||after<0)){ bad=r.sv[0]; return; }
        out.push({category:r.sv[2],description:r.sv[0],supplier:r.sv[1],trial:true,trialEndsOn:r.since.value,amountCents:Math.round((after||0)*100),yearly:false}); return; }
      if(!raw||r.often.value==='N') return; var a=readMoney(raw); if(!isFinite(a)||a<=0){ bad=r.sv[0]; return; }
      out.push({category:r.sv[2],description:r.sv[0],supplier:r.sv[1],amountCents:Math.round(a*100),spentOn:r.since.value||first,recurring:true,yearly:r.often.value==='Y'}); }); if(bad) throw new Error('Check the amount for '+bad+' — write it in rands, like 350,00'); return out; };
    C().formPanel({title:'Our subscriptions',detail:'The services Churpay runs on. Fill in what you pay (check your card or bank statement); each one then repeats by itself. Still on a free trial? Choose “free trial” and the day it ends — Today will remind you three days before. Leave a line empty if you don’t pay for it.',mode:'Finance',submitText:'Add these',fields:[{key:'subs',label:'Services',type:'custom',wide:true,build:function(){ return list; }}]})
      .then(function(v){ if(!v) return; var items; try{ items=list.read(); }catch(err){ fail(err); return; } if(!items.length){ C().toast('Nothing filled in'); return; }
        return request('/finance/entries/bulk',{method:'POST',body:{entries:items}}).then(function(r){ C().toast(r.added+' subscription'+(r.added===1?'':'s')+' added'+(r.trials?' ('+r.trials+' on free trial)':'')); return load(); }); }).catch(fail);
  }

  /* ---- Overview ---- */
  function renderOverview(host){
    clear(host); var m=cur(), p=prev(); if(!m) return;
    host.appendChild(actionsBar());
    var change=p&&p.income.total?Math.round((m.income.total-p.income.total)/p.income.total*100):null;
    var pr=planRow(m.month);
    // owner demo (Finance › Overview): four figures, then income by month; the bank check and what is owed follow
    void pr; void change;
    var fig=function(label,value,note){ var d=make('div','ov-tile'); d.appendChild(make('span','',label)); d.appendChild(make('b','num',value)); if(note) d.appendChild(make('small','',note)); return d; };
    var tiles=make('div','ov-tiles');
    tiles.appendChild(fig('Income this month',rands(m.income.total),change==null?'fees and subscriptions':(change>=0?'+':'−')+Math.abs(change)+'% on '+monthLabel(p.month,true)));
    tiles.appendChild(fig('Costs this month',rands(m.costs.total),m.costs.team?'team pay '+randsK(m.costs.team):'servers, WhatsApp, kit'));
    tiles.appendChild(fig('Cash in the bank',data.cash==null?'–':rands(data.cash),data.cash==null?'add a month-end balance':''));
    tiles.appendChild(fig('Runway',data.runway==null?(data.cash==null?'–':'Not burning'):data.runway+' month'+(data.runway===1?'':'s'),data.runway==null?'':'at this pace'));
    host.appendChild(tiles);
    var smart=LockUI.grid('two'); smart.appendChild(noticesCard()); smart.appendChild(aheadCard()); host.appendChild(smart);
    var chartCard=LockUI.card('Income by month','Last '+months().length+' months',{label:'Income',onClick:function(){ goPill('Income'); }}); var canvasWrap=make('div','fin-chart'); var canvas=make('canvas'); canvasWrap.appendChild(canvas); chartCard.appendChild(canvasWrap); host.appendChild(chartCard);
    var grid2=LockUI.grid('two');
    grid2.appendChild(bankCard()); grid2.appendChild(owedCard()); host.appendChild(grid2);
    drawChart(canvas);
  }
  /* ---- what Finance notices by itself (founder 2026-11-17: 'how smart is owner finance?' → 'build'): costs to look at,
     worked out on the server (src/finance-smart.js) from the costs entered one by one or imported from the bank ---- */
  var NOTICE_WORD={TWICE:'Charged twice',UP:'Went up',HIGH:'Higher than usual',LATE:'Not paid yet'};
  function dayShort(ymd){ var d=new Date(String(ymd).slice(0,10)+'T12:00:00'); return isNaN(d)?String(ymd||''):d.toLocaleDateString('en-ZA',{day:'numeric',month:'short'}).replace(/^0/,''); }
  function nth(n){ n=Number(n)||0; var t=n%100; return n+((t>10&&t<14)?'th':(['th','st','nd','rd'][n%10]||'th')); }
  function noticeLine(n){
    if(n.kind==='TWICE') return dayShort(n.days[0])+' and '+dayShort(n.days[1]);
    if(n.kind==='UP') return rands(n.wasCents)+' in '+monthLabel(n.wasMonth,true);
    if(n.kind==='HIGH') return rands(n.usualCents)+' in most months';
    return 'comes off around the '+nth(n.usualDay);
  }
  function noticesCard(){
    var list=data.notices||[]; var c=LockUI.card('Needs a look',list.length?list.length+' this month':'');
    LockUI.list(c, list, function(n){
      var open=function(){ var e=(data.entries||[]).filter(function(x){ return x.id===n.entryId; })[0]; if(e&&!readOnly()) editEntry(e,e.kind); else goPill('Costs'); };
      var acts=[{label:'Open',cls:'primary',onClick:open}];
      if(!readOnly()) acts.push({label:'It is fine',onClick:function(){ request('/finance/notices/done',{method:'POST',body:{key:n.id}}).then(function(){ return load(); }).catch(fail); }});
      return {illo:n.kind==='LATE'?'ob-cal':'ob-statement',title:n.name+' · '+rands(n.amountCents)+(n.kind==='TWICE'?' twice':''),meta:noticeLine(n),kind:'wait',word:NOTICE_WORD[n.kind]||'Look',actions:acts};
    }, 'Nothing needs a look');
    return c;
  }
  // cash at each month end: the two months behind, this month, and the next six worked out from the repeating costs,
  // the loan instalments and the average of the last three full months
  function aheadCard(){
    var a=data.ahead; var c=LockUI.card('Cash ahead',a?'Next '+a.points.filter(function(p){ return p.kind==='ahead'; }).length+' months':'');
    if(!a){ var r=LockUI.rows(); r.appendChild(LockUI.row({illo:'ob-bank',title:'No bank balance yet',kind:'wait',word:'Add',onClick:readOnly()?null:editBalance})); c.appendChild(r); return c; }
    var wrap=make('div','fin-chart'); var canvas=make('canvas'); wrap.appendChild(canvas); c.appendChild(wrap);
    c.appendChild(LockUI.kpis([{label:'Lowest · '+monthLabel(a.lowest.month,true),value:rands(Math.round(a.lowest.cashCents/100)*100)},{label:'Known costs a month',value:rands(Math.round(a.knownCents/100)*100)}],'half'));
    drawAhead(canvas,a.points);
    return c;
  }
  function drawAhead(canvas,points){
    if(!window.Chart) return;
    if(document.fonts&&document.fonts.status!=='loaded'&&!canvas.__fontWait){ canvas.__fontWait=1; document.fonts.ready.then(function(){ drawAhead(canvas,points); }); return; }
    var css=getComputedStyle(document.documentElement); var tok=function(n,f){ return (css.getPropertyValue(n)||'').trim()||f; }; var ink=tok('--muted','#5B6360'); var FONT={family:"Figtree, -apple-system, system-ui, sans-serif",size:11};
    var tone={past:tok('--chart-data-mid','#9ED9CF'),now:tok('--chart-data','#09A895'),ahead:tok('--chart-data-soft','#E3F4F1')};
    try{ new window.Chart(canvas,{type:'bar',data:{labels:points.map(function(p){ return monthLabel(p.month,true); }),datasets:[
      {label:'Cash',data:points.map(function(p){ return p.cashCents/100; }),backgroundColor:points.map(function(p){ return tone[p.kind]||tone.past; }),borderRadius:4,maxBarThickness:36}
    ]},options:{responsive:true,maintainAspectRatio:false,plugins:{legend:{display:false},tooltip:{callbacks:{label:function(c){ return (points[c.dataIndex].kind==='ahead'?'Expected':'Cash')+': R '+Math.round(c.parsed.y||0).toLocaleString('en-ZA'); }}}},
      scales:{x:{grid:{display:false},ticks:{color:ink,font:FONT}},y:{ticks:{color:ink,font:FONT,callback:function(v){ return (v<0?'−':'')+'R'+(Math.abs(v)>=1000?Math.round(Math.abs(v)/1000)+'k':Math.abs(v)); }},grid:{color:tok('--chart-fill','#F0F2F0')},border:{display:false}}}}}); }catch(_e){}
  }
  function bankCard(){
    var c=LockUI.card('Matches the bank','The balance at each month end, against the one before plus everything recorded in between');
    var checks=(data.checks||[]).slice().reverse(); var r=LockUI.rows();
    if(!data.balances||!data.balances.length) r.appendChild(LockUI.row({illo:'ob-bank',title:'No bank balance yet',meta:'Add last month-end’s balance from your statement',kind:'wait',word:'Add',onClick:readOnly()?null:editBalance}));
    else if(!checks.length){ var b0=data.balances[data.balances.length-1]; r.appendChild(LockUI.row({illo:'ob-bank',title:'Starting balance · '+String(b0.onDate).slice(0,10),meta:'Add next month-end’s balance to see the first check',amount:rands(b0.balanceCents)})); }
    checks.slice(0,4).forEach(function(k){ var off=Math.abs(k.differenceCents)<=10000; r.appendChild(LockUI.row({illo:'ob-statement',title:String(k.onDate).slice(0,10)+' · bank '+rands(k.balanceCents),meta:'Expected '+rands(k.expectedCents),kind:off?'ok':'late',word:off?'Matches':(k.differenceCents>0?'Bank has '+rands(k.differenceCents)+' more':'Bank has '+rands(-k.differenceCents)+' less')})); });
    c.appendChild(r);
    if(checks.some(function(k){ return Math.abs(k.differenceCents)>10000; })) c.appendChild(LockUI.fine('A gap means a cost, income or money in that is not recorded yet. Import that month’s bank statement to find it.'));
    var add=btn('Add month-end balance','building-bank'); add.addEventListener('click',editBalance); c.appendChild(LockUI.actions([add]));
    return c;
  }
  function owedCard(){
    var list=data.debtors||[]; var c=LockUI.card('Owed to Churpay',list.length?list.length+' unpaid invoice'+(list.length===1?'':'s')+' · '+rands(data.owedCents):'Every invoice is paid');
    LockUI.list(c, list.slice(0,6), function(d){ return {illo:'ob-statement',title:d.churchName,meta:(d.invoiceNumber||'Invoice')+(d.kind&&d.kind!=='PLAN'?' · message pack':'')+(d.dueAt?' · due '+String(d.dueAt).slice(0,10):''),amount:rands(d.amountCents),kind:d.daysOverdue>0?'late':'wait',word:d.daysOverdue>0?d.daysOverdue+' day'+(d.daysOverdue===1?'':'s')+' late':'Not due yet'}; }, 'Every invoice is paid');
    if(list.length>6) c.appendChild(LockUI.fine('and '+(list.length-6)+' more'));
    return c;
  }
  // one chart look across the owner portal (founder 2026-11-12: 'graphs are not consistent'): Figtree labels (with a
  // fallback, drawn once the font is ready, so they never come out in a serif), the chart tokens' colours
  function drawChart(canvas){
    if(!window.Chart) return;
    if(document.fonts&&document.fonts.status!=='loaded'&&!canvas.__fontWait){ canvas.__fontWait=1; document.fonts.ready.then(function(){ drawChart(canvas); }); return; }
    var ms=months(); var labels=ms.map(function(m){ return monthLabel(m.month,true); });
    var css=getComputedStyle(document.documentElement); var ink=(css.getPropertyValue('--muted')||'#5B6360').trim()||'#5B6360'; var tok=function(n,f){ return (css.getPropertyValue(n)||'').trim()||f; }; var FONT={family:"Figtree, -apple-system, system-ui, sans-serif",size:11};
    try{ new window.Chart(canvas,{type:'bar',data:{labels:labels,datasets:[
      {label:'Income',data:ms.map(function(m){ return m.income.total/100; }),backgroundColor:ms.map(function(_m,i){ return i===ms.length-1?tok('--chart-data','#09A895'):tok('--chart-data-mid','#9ED9CF'); }),borderRadius:4,maxBarThickness:36}
    ]},options:{responsive:true,maintainAspectRatio:false,plugins:{legend:{display:false},tooltip:{callbacks:{label:function(c){ return c.dataset.label+': R '+Math.round(c.parsed.y||0).toLocaleString('en-ZA'); }}}},
      scales:{x:{grid:{display:false},ticks:{color:ink,font:FONT}},y:{ticks:{color:ink,font:FONT,callback:function(v){ return 'R'+(Math.abs(v)>=1000?Math.round(v/1000)+'k':v); }},grid:{color:tok('--chart-fill','#F0F2F0')},border:{display:false}}}}}); }catch(_e){}
  }

  /* ---- Income ---- */
  function renderIncome(host){
    clear(host); var c=card('Income by month','From Churpay’s own records: giving fees, subscriptions and invoices, message packs and church kit. Demo churches are left out.');
    var ms=months().slice().reverse();
    tableInto(c,[{label:'Month',render:function(m){ return monthLabel(m.month); }}].concat(STREAMS.map(function(s){ return {label:s[1],align:'right',render:function(m){ return rands(m.income[s[0]]); }}; })).concat([
      {label:'Total',align:'right',render:function(m){ return make('strong','num',rands(m.income.total)); }},
      {label:'Churches giving online',align:'right',render:function(m){ return String(m.liveChurches); }}
    ]), ms, '', 'Income by month');
    host.appendChild(c);
    var grid=LockUI.grid();
    // what is given away and what was lost (founder 2026-10-09: "not to lose money")
    var ga=data.givenAway||[]; var g=LockUI.card('Given away',ga.length?rands(data.givenAwayPerMonthCents)+' a month in free months and cut prices, on '+ga.length+' church'+(ga.length===1?'':'es'):'Free months and cut prices running now');
    LockUI.list(g, ga, function(x){ return {illo:'ob-gift',title:x.churchName,meta:[String(x.planCode||'').replace(/_/g,' ').toLowerCase(),x.why,'by '+(x.repEmail||'you'),x.until?'until '+new Date(x.until).toLocaleDateString('en-ZA',{timeZone:ZONE,day:'numeric',month:'short',year:'numeric'}):'no end set'].filter(Boolean).join(' · '),amount:rands(x.perMonthCents)+' a month'}; }, 'No free months or cut prices running');
    grid.appendChild(g);
    var lo=data.lost||{n:0,perMonthCents:0}; var l=LockUI.card('Lost','Paying churches that stopped in the last 12 months');
    var lr=LockUI.rows(); lr.appendChild(LockUI.row({illo:'ob-church',title:lo.n?lo.n+' paying church'+(lo.n===1?'':'es')+' stopped':'No paying church stopped',meta:lo.n?rands(lo.perMonthCents)+' a month gone':'In the last 12 months',kind:lo.n?'late':'ok',word:lo.n?'Lost':'None'})); l.appendChild(lr);
    l.appendChild(LockUI.fine('A church that stops paying gets a win-back call from its rep on day 1 and day 30; after 90 days unpaid the plan is cancelled by itself.'));
    grid.appendChild(l);
    var pc=data.paystackCheck||{gifts:0,checked:0,mismatched:0,shortCents:0}; var pk=LockUI.card('Paystack check','Every night at 03:30: Paystack’s fee and Churpay’s share on each gift, against what we booked');
    var pr=LockUI.rows(); pr.appendChild(LockUI.row({illo:'ob-qr',title:pc.checked?pc.checked+' of '+pc.gifts+' gifts checked':'No gifts checked yet',meta:pc.checked?(pc.mismatched?pc.mismatched+' where Churpay’s share differs · '+rands(pc.shortCents)+' short':'every share matches what we booked'):'The last 30 days of gifts',kind:pc.mismatched?'late':'ok',word:pc.mismatched?'Differs':'Matches'}));
    if(pc.lastCheckedAt) pr.appendChild(LockUI.row({illo:'ob-cal',title:'Last checked',meta:new Date(pc.lastCheckedAt).toLocaleString('en-ZA',{timeZone:ZONE,day:'numeric',month:'short',hour:'2-digit',minute:'2-digit'})}));
    pk.appendChild(pr); grid.appendChild(pk); host.appendChild(grid);
  }
  /* ---- Costs ---- */
  function renderCosts(host){
    clear(host); host.appendChild(actionsBar());
    var c=card('Costs by month');
    var lines=costLines(); var ms=months().slice();
    // the table starts at the first month that has a cost; the empty months before it are left out
    var firstCost=-1; ms.some(function(m,i){ if(m.costs.total>0){ firstCost=i; return true; } return false; }); if(firstCost>0) ms=ms.slice(firstCost); ms.reverse();
    tableInto(c,[{label:'Month',render:function(m){ return monthLabel(m.month); }}].concat(lines.map(function(l){ return {label:l[1],align:'right',render:function(m){ var v=costOf(m,l[0]); return v?rands(v):'–'; }}; })).concat([
      {label:'Total',align:'right',render:function(m){ return make('strong','num',rands(m.costs.total)); }}]), ms, '', 'Costs by month');
    var fs=data.settings||{}; var feeBtn=btn('Paystack fee rate · '+(Number(fs.cardFeeBp||290)/100).toString().replace('.',',')+'% + '+rands(fs.cardFeeFixedCents==null?100:fs.cardFeeFixedCents)+(fs.cardFeeVat!==false?' + VAT':''),'percentage'); feeBtn.addEventListener('click',editFee); c.appendChild(LockUI.actions([feeBtn]));
    host.appendChild(c);
    // what was added, sorted (founder 2026-11-18: 'these expense are just gonna be there? as a list?' → 'Yes, build it'):
    // search and kind, the repeating costs in their own card, then a card a month with its kinds as pills; earlier
    // months are one row each until opened. Every line keeps Edit and Delete.
    if(!(data.entries||[]).length){ var none=card('Costs'); LockUI.list(none, [], function(){ return {}; }, 'Nothing added yet. Add your monthly costs first: servers, WhatsApp, phones.'); host.appendChild(none); return; }
    var tools=make('div','beta-tools inline-action-card'); tools.style.marginBottom='12px'; tools.setAttribute('aria-label','Find a cost');
    var sf=make('label','field field-wide'); sf.appendChild(make('span','','Search')); var si=make('input'); si.type='search'; si.placeholder='Uber, Google, bank fee'; si.value=costView.q; sf.appendChild(si); tools.appendChild(sf);
    var kf=make('label','field'); kf.appendChild(make('span','','Kind')); var ks=make('select'); var kinds={}; data.entries.forEach(function(e){ kinds[kindKey(e)]=kindOf(e); });
    ks.innerHTML='<option value="">All kinds</option>'+Object.keys(kinds).sort(function(x,y){ return kinds[x].localeCompare(kinds[y]); }).map(function(k){ return '<option value="'+esc(k)+'">'+esc(kinds[k])+'</option>'; }).join(''); ks.value=costView.kind; if(ks.value!==costView.kind){ costView.kind=''; ks.value=''; }
    kf.appendChild(ks); tools.appendChild(kf); host.appendChild(tools);
    var body=make('div','fin-costs-body'); host.appendChild(body);
    si.addEventListener('input',function(){ costView.q=si.value; paintCosts(body); }); ks.addEventListener('change',function(){ costView.kind=ks.value; paintCosts(body); });
    paintCosts(body);
  }
  // the Costs list's view: what is searched, the kind chosen, the earlier months opened and each month's pill
  var costView={q:'',kind:'',open:{},kinds:{}};
  function entryName(e){ return e.name||e.description; }
  function kindKey(e){ return (e.kind==='FUNDING'?'F:':'C:')+e.category; }
  function kindOf(e){ return e.kind==='FUNDING'?(data.fundingCategories[e.category]||'Money in'):(data.categories[e.category]||e.category); }
  function entryActs(e){ return readOnly()?[]:[{label:'Edit',icon:'pencil',onClick:function(){ editEntry(e,e.kind); }},{label:'Delete',cls:'danger',onClick:function(){ C().formPanel({title:'Delete this entry?',detail:e.description+' · '+rands(e.amountCents),mode:'Finance',submitText:'Delete',danger:true,fields:[]}).then(function(v){ if(!v) return; return request('/finance/entries/'+e.id,{method:'DELETE'}).then(function(){ C().toast('Deleted'); return load(); }); }).catch(fail); }}]; }
  function entryRow(e, repeating){ var funding=e.kind==='FUNDING'; // under its kind's row, so the kind is not said again
    var meta=repeating?[e.replacedThisMonth?'from the bank this month':'',e.supplier,e.note,'from '+dayText(e.spentOn).replace(/^0/,''),e.endMonth?'until '+monthLabel(String(e.endMonth).slice(0,7)):'']:[dayShort(e.spentOn),e.supplier,e.source==='BANK'?'':e.note];
    return {illo:funding?'ob-bank':(COST_ILLO[e.category]||'ob-coins'),title:entryName(e),meta:meta.filter(Boolean).join(' · '),amount:(funding?'+ ':'')+rands(e.amountCents),amountCls:funding?'in':'',actions:entryActs(e)}; }
  // a month's or a search's total: its costs; when it holds only money in, that
  function totalText(list){ var costs=list.filter(function(e){ return e.kind!=='FUNDING'; }); return costs.length?rands(costsOnly(list)):'+ '+rands(list.reduce(function(t,e){ return t+Number(e.amountCents||0); },0)); }
  function costsOnly(list){ return list.filter(function(e){ return e.kind!=='FUNDING'; }).reduce(function(t,e){ return t+Number(e.amountCents||0); },0); }
  // one row a kind with its total; its lines show only when the kind is opened (founder 2026-11-18: 'why does have to
  // be long list?'). scope keeps what is open apart for each card; open says every kind is open (a search or a kind)
  function kindRows(c, list, scope, repeating, open){
    var groups={}, keys=[]; list.forEach(function(e){ var k=kindKey(e); if(!groups[k]){ groups[k]=[]; keys.push(k); } groups[k].push(e); });
    var sumOf=function(g){ return g.reduce(function(t,e){ return t+Number(e.amountCents||0); },0); };
    keys.sort(function(x,y){ return sumOf(groups[y])-sumOf(groups[x]); });
    keys.forEach(function(k){ var g=groups[k], funding=g[0].kind==='FUNDING', id=scope+'|'+k, isOpen=open||!!costView.kinds[id];
      var head=LockUI.rows(); var word=repeating?'cost':'line';
      var o={illo:funding?'ob-bank':(COST_ILLO[g[0].category]||'ob-coins'),title:kindOf(g[0]),meta:g.length+' '+word+(g.length===1?'':'s'),amount:(funding?'+ ':'')+rands(sumOf(g))+(repeating?(g[0].yearly?' a year':' a month'):''),amountCls:funding?'in':''};
      var toggle=function(){ if(costView.kinds[id]) delete costView.kinds[id]; else costView.kinds[id]=true; paintCosts(c.parentNode); };
      if(!open){ if(isOpen) o.actions=[{label:'Close',onClick:toggle}]; else o.onClick=toggle; }
      head.appendChild(LockUI.row(o)); c.appendChild(head);
      if(isOpen){ var sub=LockUI.rows('fin-sub'); g.forEach(function(e){ sub.appendChild(LockUI.row(entryRow(e,repeating))); }); c.appendChild(sub); } });
  }
  function paintCosts(body){
    clear(body);
    var q=costView.q.trim().toLowerCase(); var filtered=!!(q||costView.kind);
    var all=(data.entries||[]).filter(function(e){ if(costView.kind&&kindKey(e)!==costView.kind) return false;
      return !q||[entryName(e),e.description,e.supplier,e.note,kindOf(e)].join(' ').toLowerCase().indexOf(q)>=0; });
    if(!all.length){ var none=card(''); LockUI.list(none, [], function(){ return {}; }, 'Nothing matches'); body.appendChild(none); return; }
    // the repeating costs: every month, then every year
    [['Every month',false,' a month'],['Every year',true,' a year']].forEach(function(g){
      var list=all.filter(function(e){ return e.recurring&&!!e.yearly===g[1]; }); if(!list.length) return;
      var c=card(g[0],list.length+' cost'+(list.length===1?'':'s')+' · '+rands(costsOnly(list))+g[2]); body.appendChild(c);
      kindRows(c, list, g[0], true, filtered); });
    // the rest by month, newest first
    var byMonth={}, order=[];
    all.filter(function(e){ return !e.recurring; }).forEach(function(e){ var m=String(e.spentOn).slice(0,7); if(!byMonth[m]){ byMonth[m]=[]; order.push(m); } byMonth[m].push(e); });
    order.sort().reverse();
    var closed=[];
    order.forEach(function(m,i){
      var lines=byMonth[m]; var isOpen=filtered||i===0||costView.open[m];
      if(!isOpen){ closed.push(m); return; }
      var corner=(!filtered&&i>0)?{label:'Close',onClick:function(){ delete costView.open[m]; paintCosts(body); }}:null;
      var c=LockUI.card(monthLabel(m),lines.length+' line'+(lines.length===1?'':'s')+' · '+totalText(lines),corner); body.appendChild(c);
      kindRows(c, lines, m, false, filtered); });
    if(closed.length){ var older=card('Earlier months');
      LockUI.list(older, closed, function(m){ var lines=byMonth[m]; var names=[]; lines.forEach(function(e){ var k=kindOf(e); if(names.indexOf(k)<0) names.push(k); });
        return {illo:'ob-cal',title:monthLabel(m),meta:lines.length+' line'+(lines.length===1?'':'s')+' · '+names.join(', '),amount:totalText(lines),onClick:function(){ costView.open[m]=true; paintCosts(body); }}; });
      body.appendChild(older); }
  }
  /* ---- Loans (founder 2026-10-15: 'what happens if the equipment in the office is bought by loans' → 'yes build loan
     register'): what Churpay borrowed, what each repayment did and what is still owed. ---- */
  function pctText(bp){ return (Number(bp||0)/100).toFixed(2).replace(/0+$/,'').replace(/\.$/,'').replace('.',',')+'%'; }
  function dayText(ymd){ var d=new Date(String(ymd).slice(0,10)+'T12:00:00'); return isNaN(d)?String(ymd||''):d.toLocaleDateString('en-ZA',{day:'numeric',month:'short',year:'numeric'}); }
  function renderLoans(host){
    clear(host); var list=(loansData&&loansData.loans)||[]; var active=list.filter(function(l){ return l.status==='ACTIVE'; });
    var bar=make('div','fin-actions'); var add=btn('Add a loan','plus','primary'); add.addEventListener('click',function(){ editLoan(null); }); bar.appendChild(add); host.appendChild(bar);
    var owed=active.reduce(function(t,l){ return t+Number(l.balanceCents||0); },0), monthly=active.reduce(function(t,l){ return t+Number(l.instalmentCents||0); },0);
    var yearAgo=new Date(Date.now()-365*864e5).toISOString().slice(0,10), interest=0;
    list.forEach(function(l){ (l.payments||[]).forEach(function(p){ if(p.paidOn>=yearAgo) interest+=Number(p.interestCents||0); }); });
    var c=card('Loans',active.length?active.length+' loan'+(active.length===1?'':'s')+' being repaid':'Nothing borrowed right now');
    c.appendChild(LockUI.big(rands(owed),'still owed'));
    c.appendChild(LockUI.kpis([{label:'Repaid a month',value:rands(monthly)},{label:'Interest, last 12 months',value:rands(interest)}],'half'));
    c.appendChild(make('p','sub','A loan is money in, not income. Each repayment splits itself: the interest is a cost in Profit and loss, the rest pays the loan down and only lowers cash.'));
    host.appendChild(c);
    var lc=card('Every loan','What was borrowed, on what terms, and when it ends');
    LockUI.list(lc, list, function(l){
      var acts=readOnly()?[]:[{label:'Record a payment',icon:'cash',onClick:function(){ payLoan(l); }},{label:'Edit',icon:'pencil',onClick:function(){ editLoan(l); }},{label:'Delete',cls:'danger',onClick:function(){ deleteLoan(l); }}];
      if(l.status!=='ACTIVE') acts=acts.slice(1);
      return {illo:'ob-bank',title:l.lender+(l.purpose?' · '+l.purpose:''),
        meta:[rands(l.principalCents)+' on '+dayText(l.receivedOn),l.rateBp?pctText(l.rateBp)+' a year':'No interest',l.instalmentCents?rands(l.instalmentCents)+' a month'+(l.autoPay?' by debit order':''):'',
          l.status==='ACTIVE'&&l.nextDueOn?'next '+dayText(l.nextDueOn):'',l.status==='ACTIVE'&&l.payoffOn?'paid off by '+monthLabel(l.payoffOn.slice(0,7)):'',
          l.paidTo==='SUPPLIER'?'paid to the seller':'',(l.assets||[]).length?'bought '+l.assets.map(function(a){ return a.name; }).join(', '):''].filter(Boolean).join(' · '),
        amount:rands(l.balanceCents),kind:l.status==='ACTIVE'?'wait':'ok',word:l.status==='ACTIVE'?'Owed':'Paid off',actions:acts};
    }, 'No loans yet. Add one when Churpay borrows money or buys equipment on credit.');
    host.appendChild(lc);
    var pays=[]; list.forEach(function(l){ (l.payments||[]).forEach(function(p){ pays.push({p:p,l:l}); }); });
    pays.sort(function(a,b){ return String(b.p.paidOn).localeCompare(String(a.p.paidOn)); });
    var pc=card('Repayments','Newest first · interest is a cost, capital pays the loan down');
    LockUI.list(pc, pays.slice(0,36), function(x){ var p=x.p, debit=p.source==='SCHEDULE';
      return {illo:'ob-coins',title:x.l.lender,meta:[dayText(p.paidOn),'interest '+rands(p.interestCents),'capital '+rands(p.capitalCents),p.note].filter(Boolean).join(' · '),amount:rands(p.amountCents),kind:'off',word:debit?'Debit order':'Paid',
        actions:readOnly()||debit?[]:[{label:'Delete',cls:'danger',onClick:function(){ deletePayment(x.l,p); }}]};
    }, 'No repayments yet. A loan on a debit order records each month’s repayment by itself on its date.');
    host.appendChild(pc);
  }
  function editLoan(l){
    l=l||{}; var isNew=!l.id; var cats=(loansData&&loansData.categories)||data.categories||{};
    C().formPanel({title:isNew?'Add a loan':'Edit the loan from '+l.lender,detail:'Money Churpay borrowed. It adds to cash, not to income, and what is still owed shows here, on the Board and in the investor pack.',mode:'Finance',submitText:isNew?'Add':'Save',fields:[
      {key:'lender',label:'Who lent it',required:true,value:l.lender||'',placeholder:'FNB, Vodacom, a family member'},
      {key:'purpose',label:'What it is for',value:l.purpose||'',placeholder:'Laptops for the Durban office'},
      {key:'principal',label:'Amount borrowed (R)',inputmode:'decimal',required:true,value:moneyText(l.principalCents),placeholder:'45 000,00'},
      {key:'rate',label:'Interest a year (%)',inputmode:'decimal',value:l.rateBp?String(l.rateBp/100).replace('.',','):'',placeholder:'11,75',help:'Leave empty when there is no interest'},
      {key:'term',label:'Term (months)',inputmode:'numeric',value:l.termMonths||'',placeholder:'24'},
      {key:'instalment',label:'Monthly repayment (R)',inputmode:'decimal',value:moneyText(l.instalmentCents),help:'Leave empty and Churpay works it out from the amount, the interest and the term'},
      {key:'receivedOn',label:'Date of the loan',type:'date',required:true,value:l.receivedOn||today()},
      {key:'firstPaymentOn',label:'First repayment',type:'date',value:l.firstPaymentOn||''},
      {key:'autoPay',label:'How it is repaid',type:'select',value:l.id&&!l.autoPay?'no':'yes',options:[{value:'yes',label:'Debit order: each repayment is recorded by itself'},{value:'no',label:'I record each payment'}]},
      {key:'paidTo',label:'Where the money went',type:'select',value:l.paidTo||'CHURPAY',options:[{value:'CHURPAY',label:'Into Churpay’s bank account'},{value:'SUPPLIER',label:'Straight to the seller (bought on credit)'}]},
      {key:'costCategory',label:'What it bought counts as',type:'select',value:l.id?(l.costCategory||''):'OFFICE',options:[{value:'',label:'It is already in Finance (do not count it again)'}].concat(Object.keys(cats).filter(function(k){ return k!=='LOAN_INTEREST'; }).map(function(k){ return {value:k,label:cats[k]}; })),help:'Only when the lender paid the seller: the purchase is a cost on the day, so cash only moves with the repayments'},
      {key:'note',label:'Note',type:'textarea',value:l.note||''}
    ]}).then(function(v){ if(!v) return;
      var principal=readMoney(v.principal); if(!isFinite(principal)||principal<=0){ fail(new Error('Write the amount borrowed, like 45 000,00')); return; }
      var rate=v.rate?readMoney(v.rate):0; if(!isFinite(rate)||rate<0){ fail(new Error('Write the interest as a percentage, like 11,75')); return; }
      var inst=v.instalment?readMoney(v.instalment):null; if(v.instalment&&(!isFinite(inst)||inst<=0)){ fail(new Error('Write the monthly repayment, like 2 150,00')); return; }
      var body={lender:v.lender,purpose:v.purpose,principalCents:Math.round(principal*100),rateBp:Math.round(rate*100),termMonths:v.term?Number(String(v.term).replace(/\D/g,'')):null,
        instalmentCents:inst==null?null:Math.round(inst*100),receivedOn:v.receivedOn,firstPaymentOn:v.firstPaymentOn||null,autoPay:v.autoPay==='yes',paidTo:v.paidTo,costCategory:v.paidTo==='SUPPLIER'?(v.costCategory||null):null,note:v.note};
      return request(isNew?'/finance/loans':'/finance/loans/'+l.id,{method:isNew?'POST':'PATCH',body:body}).then(function(){ C().toast(isNew?'Loan added':'Saved'); return load(); });
    }).catch(fail);
  }
  function payLoan(l){
    C().formPanel({title:'Payment to '+l.lender,detail:rands(l.balanceCents)+' still owed. '+(l.autoPay?'The debit order records itself: a payment here is an extra one, and all of it pays the loan down.':'This month’s interest comes off first; the rest pays the loan down.'),mode:'Finance',submitText:'Record',fields:[
      {key:'paidOn',label:'Date paid',type:'date',required:true,value:today()},
      {key:'amount',label:'Amount (R)',inputmode:'decimal',required:true,value:l.autoPay?'':moneyText(l.nextAmountCents||l.instalmentCents)},
      {key:'interest',label:'Of which interest (R)',inputmode:'decimal',value:'',help:l.autoPay?'Usually none on an extra payment':'Leave empty and Churpay works it out; fill it in from the statement to match the bank exactly'},
      {key:'note',label:'Note',type:'textarea',value:'',placeholder:l.autoPay?'An extra payment: the debit order records itself':''}
    ]}).then(function(v){ if(!v) return;
      var amount=readMoney(v.amount); if(!isFinite(amount)||amount<=0){ fail(new Error('Write the amount, like 2 150,00')); return; }
      var interest=v.interest?readMoney(v.interest):null; if(v.interest&&(!isFinite(interest)||interest<0)){ fail(new Error('Write the interest, like 412,50')); return; }
      return request('/finance/loans/'+l.id+'/payments',{method:'POST',body:{paidOn:v.paidOn,amountCents:Math.round(amount*100),interestCents:interest==null?null:Math.round(interest*100),note:v.note}})
        .then(function(r){ C().toast('Recorded · interest '+rands(r.interestCents)+' · capital '+rands(r.capitalCents)); return load(); });
    }).catch(fail);
  }
  function deleteLoan(l){
    C().formPanel({title:'Delete this loan?',detail:l.lender+' · '+rands(l.principalCents)+'. Its repayments go too, and the equipment it bought stays without a loan.',mode:'Finance',submitText:'Delete',danger:true,fields:[]})
      .then(function(v){ if(!v) return; return request('/finance/loans/'+l.id,{method:'DELETE'}).then(function(){ C().toast('Deleted'); return load(); }); }).catch(fail);
  }
  function deletePayment(l,p){
    C().formPanel({title:'Delete this payment?',detail:l.lender+' · '+dayText(p.paidOn)+' · '+rands(p.amountCents),mode:'Finance',submitText:'Delete',danger:true,fields:[]})
      .then(function(v){ if(!v) return; return request('/finance/loans/'+l.id+'/payments/'+p.id,{method:'DELETE'}).then(function(){ C().toast('Deleted'); return load(); }); }).catch(fail);
  }

  /* ---- Profit and loss ---- */
  function pnlRows(){
    var out=[]; var ms=months();
    function line(label, fn, kind){ out.push({label:label,kind:kind||'',values:ms.map(fn)}); }
    STREAMS.forEach(function(s){ line(s[1],function(m){ return m.income[s[0]]; }); });
    line('Income',function(m){ return m.income.total; },'total');
    costLines().forEach(function(l){ line(l[1],function(m){ return -costOf(m,l[0]); }); });
    line('Costs',function(m){ return -m.costs.total; },'total');
    line('Profit',function(m){ return m.profit; },'grand');
    line('Money in (investment, loans)',function(m){ return m.funding; });
    // a loan paid down is cash out but not a cost (2026-10-15)
    if(ms.some(function(m){ return m.loanRepaid; })) line('Loans repaid (capital)',function(m){ return -(m.loanRepaid||0); });
    return out;
  }
  function renderPnl(host){
    clear(host); var c=card('Profit and loss','Month by month · for your accountant and for investors');
    var ms=months(); var rows=pnlRows();
    var wrap=make('div','fin-pnl-wrap'); var t=make('table','fin-pnl'); var thead=make('thead'); var hr=make('tr'); hr.appendChild(make('th',''));
    ms.forEach(function(m){ hr.appendChild(make('th','num',monthShortYear(m.month))); }); hr.appendChild(make('th','num','12 months')); thead.appendChild(hr); t.appendChild(thead);
    var tb=make('tbody'); rows.forEach(function(r){ var tr=make('tr',r.kind); tr.appendChild(make('td','',r.label)); var sum=0; r.values.forEach(function(v){ sum+=v; tr.appendChild(make('td','num'+(v<0?' neg':''),v?randsK(v):'–')); }); tr.appendChild(make('td','num'+(sum<0?' neg':''),sum?randsK(sum):'–')); tb.appendChild(tr); });
    t.appendChild(tb); wrap.appendChild(t); c.appendChild(wrap);
    var bar=make('div','fin-actions'); var csv=btn('Download for my accountant (CSV)','download'); csv.addEventListener('click',function(){ downloadCsv(); }); bar.appendChild(csv); c.appendChild(bar);
    host.appendChild(c);
  }
  function downloadCsv(){
    var ms=months(); var q=function(v){ return '"'+String(v).replace(/"/g,'""')+'"'; };
    var lines=[['Line'].concat(ms.map(function(m){ return m.month; })).map(q).join(',')];
    pnlRows().forEach(function(r){ lines.push([q(r.label)].concat(r.values.map(function(v){ return (v/100).toFixed(2); })).join(',')); });
    var blob=new Blob([lines.join('\r\n')+'\r\n'],{type:'text/csv'}); var a=make('a'); a.href=URL.createObjectURL(blob); a.download='churpay-profit-and-loss-'+ms[ms.length-1].month+'.csv'; document.body.appendChild(a); a.click(); window.setTimeout(function(){ URL.revokeObjectURL(a.href); a.remove(); },1000);
  }

  /* ---- Plan vs actual ---- */
  function renderPlan(host){
    clear(host); var pl=data.plan;
    var c=card('Plan vs actual','The funding model behind the investor deck, month by month, against what really happened');
    var pick=make('div','fin-plan-pick');
    var pathSel=make('select'); Object.keys(pl.paths).forEach(function(k){ var o=make('option','',pl.paths[k]); o.value=k; if(k===pl.path) o.selected=true; pathSel.appendChild(o); });
    var rateSel=make('select'); pl.rates.forEach(function(r){ var o=make('option','',r+' paying churches per rep a month'); o.value=r; if(r===pl.rate) o.selected=true; rateSel.appendChild(o); });
    function save(){ request('/finance/settings',{method:'PATCH',body:{planPath:pathSel.value,planRate:rateSel.value}}).then(load).catch(fail); }
    pathSel.addEventListener('change',save); rateSel.addEventListener('change',save); if(readOnly()){ pathSel.disabled=true; rateSel.disabled=true; }
    var l1=make('label','field'); l1.appendChild(make('span','','Plan')); l1.appendChild(pathSel); var l2=make('label','field'); l2.appendChild(make('span','','Sales pace')); l2.appendChild(rateSel); pick.appendChild(l1); pick.appendChild(l2); c.appendChild(pick);
    var facts=make('div','fin-tiles small');
    function fact(label,value){ var d=make('div','fin-tile'); d.appendChild(make('span','',label)); d.appendChild(make('b','num',value)); facts.appendChild(d); }
    var last=pl.rows[pl.rows.length-1]||{};
    fact('Lowest cash in the plan', rands(pl.low*100)+(pl.lowMonth?' · '+monthShortYear(pl.lowMonth):''));
    fact('First month in profit', pl.firstProfit?monthLabel(pl.firstProfit):'Not in these 24 months');
    fact('Paying churches by '+monthShortYear(last.month||''), String(last.paying||0));
    fact('Monthly income by then', randsK((last.revenue||0)*100));
    c.appendChild(facts);
    var actual={}; months().forEach(function(m){ actual[m.month]=m; });
    tableInto(c,[
      {label:'Month',render:function(r){ return monthLabel(r.month); }},
      {label:'Churches (plan)',align:'right',render:function(r){ return String(r.churches); }},
      {label:'Giving online (actual)',align:'right',render:function(r){ var a=actual[r.month]; return a?String(a.liveChurches):'–'; }},
      {label:'Income (plan)',align:'right',render:function(r){ return randsK(r.revenue*100); }},
      {label:'Income (actual)',align:'right',render:function(r){ var a=actual[r.month]; return a?randsK(a.income.total):'–'; }},
      {label:'Costs (plan)',align:'right',render:function(r){ return randsK(r.cost*100); }},
      {label:'Costs (actual)',align:'right',render:function(r){ var a=actual[r.month]; return a?randsK(a.costs.total):'–'; }},
      {label:'Cash position (plan)',align:'right',render:function(r){ return randsK(r.cash*100); }}
    ], pl.rows, '', 'Plan vs actual');
    var sc=make('p','sub fin-scen','If sales are slower: '+data.scenarios.map(function(s){ return s.rate+' a rep → lowest cash '+randsK(s.low*100)+(s.firstProfit?', profit from '+monthShortYear(s.firstProfit):''); }).join(' · ')+'.'); c.appendChild(sc);
    c.appendChild(make('p','fine','Source: '+pl.source+'. Change the model there and the plan here follows with the next release.'));
    host.appendChild(c);
  }

  /* ---- By office: each office's income, costs and profit over 12 months ---- */
  function renderOffices(host){
    clear(host); var c=card('By office','The last 12 months for each office. Income: churches in the office’s province. Costs: its people, their claims and the costs given that office. Add offices in HR › Offices.');
    host.appendChild(c); var t=make('div'); c.appendChild(t); t.appendChild(make('p','sub','Loading…'));
    request('/finance/offices').then(function(r){ clear(t);
      LockUI.list(t, r.offices, function(o){ return {illo:'ob-house',title:o.name,meta:[[o.city,o.province].filter(Boolean).join(', '),o.people+' '+(o.people===1?'person':'people'),'income '+rands(o.incomeCents),'costs '+rands(o.costsCents)].filter(Boolean).join(' · '),amount:rands(o.profitCents),amountCls:o.profitCents<0?'neg':'in',kind:o.profitCents<0?'late':'ok',word:o.profitCents<0?'Loss':'Profit'}; }, 'No offices yet. Add them in HR › Offices.');
      t.appendChild(LockUI.fine('Company-wide, not split by office: Paystack card fees, church kit stock and commission paid in the CRM · '+rands(r.companyWideCostsCents)+' over the same 12 months.'));
    }).catch(fail);
  }
  /* ---- Investor measures: what investors ask first ---- */
  function measureTiles(ms, host, cls){
    var tiles=make('div','fin-tiles'+(cls?' '+cls:''));
    function tile(label, value, note){ var d=make('div','fin-tile'); d.appendChild(make('span','',label)); d.appendChild(make('b','num',value)); if(note) d.appendChild(make('small','',note)); tiles.appendChild(d); }
    tile('Monthly recurring income', rands(ms.runRateCents), 'Plans '+randsK(ms.subscriptionMrrCents)+' · giving fees '+randsK(ms.feesLastMonthCents));
    tile('A year at this pace', randsK(ms.arrCents), ms.incomeGrowthPct==null?'':(ms.incomeGrowthPct>=0?'▲ ':'▼ ')+Math.abs(ms.incomeGrowthPct)+'% income growth in '+monthLabel(ms.month,true));
    tile('Paying churches', String(ms.payingChurches), (ms.trialChurches?ms.trialChurches+' on trial · ':'')+'income per paying church '+(ms.incomePerPayingChurchCents==null?'–':rands(ms.incomePerPayingChurchCents)));
    tile('Churches lost', String(ms.lostLastMonth)+' in '+monthLabel(ms.month,true), ms.churnPct==null?'':ms.churnPct.toString().replace('.',',')+'% of paying churches');
    tile('Cost to win a church', ms.costToWinCents==null?'Not yet':rands(ms.costToWinCents), ms.costToWinCents==null?'Needs reps’ pay or commission and a newly paying church':'Reps’ pay, commission and marketing, last 3 months');
    tile('Months to earn it back', ms.paybackMonths==null?'–':ms.paybackMonths.toString().replace('.',','), 'Cost to win ÷ income per paying church');
    tile('Gross margin', ms.grossMarginPct==null?'–':ms.grossMarginPct+'%', 'Income left after card fees and kit stock');
    host.appendChild(tiles);
  }
  function renderMeasures(host){
    clear(host); var ms=data.measures; if(!ms) return;
    var c=card('Investor measures','The numbers investors ask first, from '+monthLabel(ms.month)+' (the last whole month) and live records');
    measureTiles(ms, c, 'four');
    tableInto(c,[
      {label:'Month',render:function(r){ return monthLabel(r.month); }},
      {label:'Income',align:'right',render:function(r){ return rands(r.income); }},
      {label:'New paying churches',align:'right',render:function(r){ return String(r.newPaying); }},
      {label:'Churches lost',align:'right',render:function(r){ return String(r.lostPaying); }},
      {label:'Giving online',align:'right',render:function(r){ return String(r.liveChurches); }},
      {label:'Sales and marketing cost',align:'right',render:function(r){ return r.salesCost?rands(r.salesCost):'–'; }}
    ], ms.series.slice().reverse(), '', 'Investor measures by month');
    c.appendChild(make('p','fine','Monthly recurring income: every paying church’s plan a month (annual plans ÷ 12) plus last month’s giving fees and message packs. Paying: a church whose current plan is active and paid. Lost: a paying church whose plan was cancelled or suspended. Cost to win: reps’ pay (Team pay), commission and marketing over the churches that paid their first plan, last 3 months; the founder’s own time is not counted. Demo and switched-off churches are left out.'));
    host.appendChild(c);
  }

  /* ---- Investor pack ---- */
  function renderPack(host){
    clear(host); var c=card('Investor pack','One page from today’s numbers: what Churpay earns, what it costs, cash and runway, and the plan. Print it or save it as a PDF and send it to whoever you choose.');
    var r=LockUI.rows(); r.appendChild(LockUI.row({illo:'ob-cert',title:'Investor pack',meta:'Live figures · '+new Date().toLocaleDateString('en-ZA',{day:'numeric',month:'long',year:'numeric'}),kind:'ok',word:'Open',onClick:openPack})); c.appendChild(r);
    host.appendChild(c);
  }
  function packHtml(){
    var ms=months(), m=cur(), pl=data.plan; var max=Math.max.apply(null,ms.map(function(x){ return Math.max(x.income.total,x.costs.total,1); }));
    var bars=ms.map(function(x,i){ var h1=Math.round(x.income.total/max*120), h2=Math.round(x.costs.total/max*120); var xpos=i*44+10;
      return '<rect x="'+xpos+'" y="'+(130-h1)+'" width="14" height="'+h1+'" rx="2" fill="#1D9E75"/><rect x="'+(xpos+16)+'" y="'+(130-h2)+'" width="14" height="'+h2+'" rx="2" fill="#C9CDD2"/><text x="'+(xpos+15)+'" y="146" font-size="9" text-anchor="middle" fill="#6B7580">'+esc(monthLabel(x.month,true))+'</text>'; }).join('');
    var y12=ms.reduce(function(a,x){ return a+x.income.total; },0), c12=ms.reduce(function(a,x){ return a+x.costs.total; },0);
    var last=pl.rows[pl.rows.length-1]||{};
    var planRows=pl.rows.filter(function(r,i){ return i%3===2; }).map(function(r){ return '<tr><td>'+esc(monthShortYear(r.month))+'</td><td class="n">'+r.paying+'</td><td class="n">'+esc(randsK(r.revenue*100))+'</td><td class="n">'+esc(randsK(r.cost*100))+'</td><td class="n">'+esc(randsK(r.cash*100))+'</td></tr>'; }).join('');
    var css='@font-face{font-family:"Figtree";src:url("/assets/fonts/Figtree-Variable.woff2") format("woff2");font-weight:300 800}html,body{margin:0;background:#F1F2F3;color:#141B22;font-family:"Figtree",system-ui,sans-serif;font-size:13px;line-height:1.45}'+
      '.p{max-width:860px;margin:18px auto;background:#fff;border-radius:20px;padding:26px 28px;display:grid;gap:18px}.hd{display:flex;justify-content:space-between;align-items:flex-start;gap:16px}.hd h1{margin:0;font-size:22px;letter-spacing:-.01em}.hd p{margin:4px 0 0;color:#6B7580}.hd img{height:24px}'+
      '.k{display:grid;grid-template-columns:repeat(4,1fr);gap:10px}.k div{background:#FBF0E6;border-radius:14px;padding:12px 14px}.k span{display:block;font-size:11px;color:#6B7580}.k b{font-size:19px;font-weight:600;font-variant-numeric:tabular-nums}'+
      'h3{margin:0 0 6px;font-size:14px}table{width:100%;border-collapse:collapse;font-variant-numeric:tabular-nums}th{font-size:11px;color:#9AA3AD;font-weight:500;text-align:left;padding:6px 0;border-bottom:1px solid #E7ECEA}th.n,td.n{text-align:right}td{padding:7px 0;border-top:1px solid #E7ECEA}'+
      '.two{display:grid;grid-template-columns:1.2fr 1fr;gap:18px}.fine{font-size:11px;color:#9AA3AD}@media print{html,body{background:#fff}.p{margin:0;max-width:none;border-radius:0;padding:6px}}';
    var streams=STREAMS.map(function(s){ return '<tr><td>'+esc(s[1])+'</td><td class="n">'+esc(rands(ms.reduce(function(a,x){ return a+x.income[s[0]]; },0)))+'</td></tr>'; }).join('');
    return '<!doctype html><html lang="en"><head><meta charset="utf-8"><title>Churpay · investor pack</title><style>'+css+'</style></head><body><main class="p">'+
      '<div class="hd"><div><h1>Churpay · how the business is doing</h1><p>Live figures from Churpay’s records · '+esc(new Date().toLocaleDateString('en-ZA',{day:'numeric',month:'long',year:'numeric'}))+'</p></div><img src="/assets/brand/churpay-wordmark.png?v=20260912sunset1" alt="Churpay"></div>'+
      '<div class="k"><div><span>Income, last 12 months</span><b>'+esc(randsK(y12))+'</b></div><div><span>Churches giving online · '+esc(monthLabel(m.month,true))+'</span><b>'+m.liveChurches+'</b></div><div><span>Costs, last 12 months</span><b>'+esc(randsK(c12))+'</b></div><div><span>'+(data.cash==null?'Cash':'Cash · runway')+'</span><b>'+(data.cash==null?'—':esc(randsK(data.cash)))+'</b>'+(data.runway!=null?'<span>'+data.runway+' months at this pace</span>':'')+(data.loans&&data.loans.count?'<span>'+esc(randsK(data.loans.balanceCents))+' owed on loans</span>':'')+'</div></div>'+
      measuresPackHtml()+
      '<div class="two"><div><h3>Income and costs by month</h3><svg viewBox="0 0 '+(ms.length*44+12)+' 152" width="100%" role="img" aria-label="Income and costs by month">'+bars+'</svg><p class="fine">Teal: income. Grey: costs.</p></div>'+
      '<div><h3>Where income comes from (12 months)</h3><table>'+streams+'</table></div></div>'+
      '<div><h3>The plan · '+esc(pl.paths[pl.path])+' · '+esc(pl.rate)+' paying churches per rep a month</h3><table><thead><tr><th>Quarter end</th><th class="n">Paying churches</th><th class="n">Monthly income</th><th class="n">Monthly costs</th><th class="n">Cash position</th></tr></thead><tbody>'+planRows+'</tbody></table>'+
      '<p class="fine">Lowest cash '+esc(randsK(pl.low*100))+(pl.lowMonth?' ('+esc(monthShortYear(pl.lowMonth))+')':'')+' · first month in profit '+esc(pl.firstProfit?monthLabel(pl.firstProfit):'later')+' · '+esc(String(last.paying||0))+' paying churches by '+esc(monthShortYear(last.month||''))+'. Slower sales: '+data.scenarios.map(function(s){ return s.rate+' a rep → lowest cash '+randsK(s.low*100); }).join(', ')+'.</p></div>'+
      '<p class="fine">Income: platform fees on online giving, church subscriptions and invoices, message packs and church kit, demo churches left out. Costs: team pay, commission, kit stock and every cost Churpay recorded. Churpay (Pty) Ltd is not VAT-registered; amounts are as paid.</p>'+
      '</main></body></html>';
  }
  function measuresPackHtml(){
    var ms=data.measures; if(!ms) return '';
    function cell(label, value, note){ return '<div><span>'+esc(label)+'</span><b>'+esc(value)+'</b>'+(note?'<span>'+esc(note)+'</span>':'')+'</div>'; }
    return '<div class="k">'+
      cell('Monthly recurring income', rands(ms.runRateCents), 'a year at this pace '+randsK(ms.arrCents))+
      cell('Paying churches', String(ms.payingChurches), ms.incomePerPayingChurchCents==null?'':rands(ms.incomePerPayingChurchCents)+' each a month')+
      cell('Churches lost · '+monthLabel(ms.month,true), String(ms.lostLastMonth), ms.churnPct==null?'':ms.churnPct.toString().replace('.',',')+'%')+
      cell('Cost to win a church', ms.costToWinCents==null?'Not yet measured':rands(ms.costToWinCents), ms.paybackMonths==null?'':'earned back in '+ms.paybackMonths.toString().replace('.',',')+' months')+
      '</div>';
  }
  function openPack(){ viewer('Investor pack', packHtml()); }

  /* ---- CP Bank plan (founder 2026-10-10): the business plan behind the bank, kept with the rest of the finances ---- */
  var BANK_STEPS=[
    ['Now','The giving data moat','Platform and agent only, no licence. 12+ months of giving per church is underwriting no bank has.'],
    ['2027','Church advances','3 to 12 months, repaid from the payout, capped at 30% of giving. Churches only, as a registered credit provider.'],
    ['2027','Build Fund savings','A partner bank holds the deposit under our brand. We hold the target and the relationship.'],
    ['2028','Congregation co-operatives','Common bond = the church. Light rules under the Co-operative Banks Development Agency; Churpay runs the books for hundreds.'],
    ['2028','Burial societies and pastor benefits','We keep the ledger and collect; a partner insurer or retirement fund carries the risk. Refer, never advise.'],
    ['Later','Mutual bank','Only once the loan book and deposit base earn it. R10m capital, not R250m.']
  ];
  function renderBank(host){
    clear(host); var c=card('CP Bank plan','A bank for everyone, built through the church: loans priced on real giving records, church building finance repaid from the payout, and a path to a licence in stages. Draft 2, 10 October 2026. It stays in this portal and is never a public link.');
    var ILLO=['ob-statement','ob-coins','ob-bank','ob-people','ob-cert','ob-church'];
    var r=LockUI.rows(); r.appendChild(LockUI.row({illo:'ob-cert',title:'Open the CP Bank plan',meta:'Read it here, print it or save it as a PDF',kind:'ok',word:'Open',onClick:openBankPlan}));
    BANK_STEPS.forEach(function(s,i){ r.appendChild(LockUI.row({illo:ILLO[i],title:(i+1)+' · '+s[1],meta:s[2],kind:i===0?'ok':'wait',word:s[0]})); }); c.appendChild(r);
    c.appendChild(LockUI.fine('"Bank" is a protected word: the public name stays Churpay until the Prudential Authority licenses CP Bank. The plan is read-only here; ask for a change and it is updated with the next release.'));
    host.appendChild(c);
  }
  function openBankPlan(){ request('/finance/cp-bank-plan').then(function(d){ viewer('CP Bank plan', d.html||''); }).catch(fail); }
  function viewer(title, html){
    var backdrop=make('div','beta-modal-backdrop beta-form-backdrop open sales-crm-modal-backdrop'); backdrop.style.zIndex='1200';
    var panel=make('div','beta-modal beta-form-modal sales-crm-modal team-pay-viewer'); panel.setAttribute('role','dialog'); panel.setAttribute('aria-modal','true'); panel.setAttribute('aria-label',title);
    var head=make('div','beta-form-modal__head'); var tw=make('div'); tw.appendChild(make('h3','',title)); tw.appendChild(make('p','','Print, or choose Save as PDF in the print window')); head.appendChild(tw);
    var hb=make('div','sales-crm-modal-actions'); var pr=btn('Print','printer','primary'); var x=make('button','beta-form-modal__close'); x.type='button'; x.setAttribute('aria-label','Close'); x.appendChild(icon('x')); hb.appendChild(pr); hb.appendChild(x); head.appendChild(hb);
    var frame=make('iframe','team-pay-frame'); frame.setAttribute('title',title); frame.srcdoc=html;
    panel.appendChild(head); panel.appendChild(frame); backdrop.appendChild(panel); document.body.appendChild(backdrop); document.body.classList.add('beta-form-modal-open');
    function close(){ backdrop.remove(); document.removeEventListener('keydown',onKey,true); if(!document.querySelector('.sales-crm-modal-backdrop')) document.body.classList.remove('beta-form-modal-open'); }
    function onKey(ev){ if(ev.key==='Escape'){ ev.preventDefault(); close(); } }
    document.addEventListener('keydown',onKey,true); x.addEventListener('click',close);
    pr.addEventListener('click',function(){ try{ frame.contentWindow.focus(); frame.contentWindow.print(); }catch(_e){ C().toast('Could not print here'); } }); pr.focus();
  }

  /* ---- forms ---- */
  function editEntry(e, kind){
    var funding=kind==='FUNDING'; var cats=funding?data.fundingCategories:data.categories;
    // loans have their own register with repayments (Finance › Loans, 2026-10-15); an old loan entry keeps its kind
    if(funding&&!(e&&e.category==='LOAN')){ cats=Object.assign({},cats); delete cats.LOAN; }
    C().formPanel({title:e?'Edit '+e.description:(funding?'Money in':'Add a cost'),detail:funding?'Investment, a grant or money you put in. It adds to cash, not to income. A loan goes in Loans, with its repayments.':'A cost Churpay paid. Monthly ones repeat by themselves.',mode:'Finance',submitText:e?'Save':'Add',fields:[
      {key:'description',label:funding?'What it is':'What it was for',required:true,value:e?e.description:'',placeholder:funding?'Seed investment':'Google Cloud servers'},
      {key:'category',label:'Kind',type:'select',value:e?e.category:(funding?'OWNER':'TECH'),options:Object.keys(cats).map(function(k){ return {value:k,label:cats[k]}; })},
      {key:'amount',label:'Amount (R)',inputmode:'decimal',required:true,value:e?moneyText(e.amountCents):'',placeholder:'3 500,00'},
      {key:'spentOn',label:funding?'Date received':'Date paid',type:'date',required:true,value:e?String(e.spentOn).slice(0,10):today()},
      {key:'supplier',label:funding?'From':'Paid to',value:e?(e.supplier||''):''}
    ].concat(funding?[]:[
      {key:'recurring',label:'Repeats',type:'select',value:e&&e.recurring?(e.yearly?'year':'yes'):'no',options:[{value:'no',label:'No, once'},{value:'yes',label:'Every month'},{value:'year',label:'Every year (same month)'}]},
      {key:'endMonth',label:'Last month (when it stopped)',type:'month',value:e&&e.endMonth?String(e.endMonth).slice(0,7):'',help:'Leave empty while you still pay it'}
    ]).concat([{key:'note',label:'Note',type:'textarea',value:e?(e.note||''):''}])}).then(function(v){ if(!v) return;
      var amount=readMoney(v.amount); if(!isFinite(amount)||amount<=0){ fail(new Error('Write the amount, like 3 500,00')); return; }
      var body={kind:funding?'FUNDING':'COST',category:v.category,description:v.description,amountCents:Math.round(amount*100),spentOn:v.spentOn,supplier:v.supplier,recurring:v.recurring==='yes'||v.recurring==='year',yearly:v.recurring==='year',endMonth:v.endMonth||null,note:v.note};
      return request(e?'/finance/entries/'+e.id:'/finance/entries',{method:e?'PATCH':'POST',body:body}).then(function(){ C().toast(e?'Saved':'Added'); return load(); });
    }).catch(fail);
  }
  function lastMonthEnd(){ var d=new Date(new Date().toLocaleString('en-US',{timeZone:ZONE})); d.setDate(0); return d.getFullYear()+'-'+String(d.getMonth()+1).padStart(2,'0')+'-'+String(d.getDate()).padStart(2,'0'); }
  function editBalance(){
    C().formPanel({title:'Month-end bank balance',detail:'From Churpay’s bank statement: the balance at the end of a month. Church gifts never pass through this account, so it is all Churpay’s money.',mode:'Finance',submitText:'Save',fields:[
      {key:'amount',label:'Balance (R)',inputmode:'decimal',required:true,placeholder:'250 000,00'},
      {key:'date',label:'At the end of',type:'date',required:true,value:lastMonthEnd(),help:'The last day of a month works best'},
      {key:'note',label:'Note',value:''}
    ]}).then(function(v){ if(!v) return; var a=readMoney(v.amount); if(!isFinite(a)){ fail(new Error('Write the balance, like 250 000,00')); return; }
      return request('/finance/bank-balances',{method:'POST',body:{balanceCents:Math.round(a*100),onDate:v.date,note:v.note}}).then(function(){ C().toast('Saved'); return load(); });
    }).catch(fail);
  }
  function editFee(){
    var s=data.settings||{};
    C().formPanel({title:'Paystack fee rate',detail:'Churpay pays this on money churches pay it by card (subscriptions, message packs). Check it against a Paystack settlement report.',mode:'Finance',submitText:'Save',fields:[
      {key:'pct',label:'Percentage',inputmode:'decimal',value:(Number(s.cardFeeBp==null?290:s.cardFeeBp)/100).toString().replace('.',','),help:'Paystack local cards: 2,9'},
      {key:'fixed',label:'Fixed fee per payment (R)',inputmode:'decimal',value:moneyText(s.cardFeeFixedCents==null?100:s.cardFeeFixedCents)||'0,00'},
      {key:'vat',label:'Plus VAT',type:'select',value:s.cardFeeVat===false?'no':'yes',options:[{value:'yes',label:'Yes (Churpay is not VAT-registered, so it pays the VAT)'},{value:'no',label:'No'}]}
    ]}).then(function(v){ if(!v) return; var pct=readMoney(v.pct), fx=readMoney(v.fixed||'0'); if(!isFinite(pct)||!isFinite(fx)){ fail(new Error('Write the rate like 2,9 and the fee like 1,00')); return; }
      return request('/finance/settings',{method:'PATCH',body:{cardFeeBp:Math.round(pct*100),cardFeeFixedCents:Math.round(fx*100),cardFeeVat:v.vat==='yes'}}).then(function(){ C().toast('Saved'); return load(); });
    }).catch(fail);
  }

  /* ---- bank statement import: the CSV is read here, each line gets a kind, and only chosen lines are saved ---- */
  var GUESS=[[/google|gcp|cloud|aws|github|expo|hosting|domain|cloudflare|resend|metricool|canva|openai|anthropic|claude/i,'TECH'],[/twilio|whatsapp|meta|bulksms|smsportal/i,'MESSAGING'],[/apple|play console|app store/i,'APPS'],
    [/engen|shell|sasol|caltex|total|bp |fuel|uber|bolt|toll|flysafair|airlink|lift|avis|gautrain/i,'TRAVEL'],[/vodacom|mtn|telkom|cell c|rain|airtime|data|afrihost/i,'OFFICE'],[/fee|charge|commission|monthly account|service fee/i,'BANK'],[/accountant|cipc|sars|attorney|legal|audit/i,'PROFESSIONAL'],[/facebook ads|google ads|print|banner|marketing/i,'MARKETING']];
  function guess(desc){ for(var i=0;i<GUESS.length;i++){ if(GUESS[i][0].test(desc)) return GUESS[i][1]; } return 'OTHER'; }
  function importBank(){
    var input=make('input'); input.type='file'; input.accept='.csv,.pdf,text/csv,application/pdf';
    input.addEventListener('change',function(){ var f=input.files&&input.files[0]; if(!f) return; var r=new FileReader();
      if(/\.pdf$/i.test(f.name)||f.type==='application/pdf'){
        // the bank sent a PDF (founder 2026-10-09): the server reads it with the church portal's statement parser
        C().toast('Reading the PDF…');
        r.onload=function(){ request('/finance/import/pdf',{method:'POST',body:{fileBase64:String(r.result||'')}}).then(function(d){ previewLines(d.lines||[]); }).catch(fail); };
        r.readAsDataURL(f); return;
      }
      r.onload=function(){ previewImport(String(r.result||'')); }; r.readAsText(f); });
    input.click();
  }
  // CSV statements are read by the church portal's own reader (admin/statement-csv.js, founder 2026-10-16): the same
  // bank layouts, Dr/Cr columns, separators and balance columns as churches get; money in is +, money out is −
  function previewImport(raw){
    if(!window.ChurpayStatementCsv){ fail(new Error('The statement reader did not load. Refresh the page and try again.')); return; }
    var parsed; try{ parsed=ChurpayStatementCsv.parse(raw); }catch(err){ fail(err); return; }
    var lines=[];
    (parsed.rows||[]).forEach(function(r){ var cents=Math.round((Number(r.incomeAmount||0)-Number(r.expenseAmount||0))*100); if(!cents) return;
      lines.push({date:r.date,description:String(r.description||r.reference||'Bank line').trim().slice(0,200),cents:cents,balanceCents:r.balance==null||!isFinite(r.balance)?null:Math.round(Number(r.balance)*100)}); });
    if(!lines.length){ fail(new Error('No dated lines with an amount were found')); return; }
    previewLines(lines);
  }
  function previewLines(lines){
    if(!lines.length){ fail(new Error('No dated lines with an amount were found')); return; }
    // sorted before it opens (founder 2026-11-17): a payee sorted before gets the same kind; a cost never seen is
    // sorted by CHUR AI when it is on, else by the words in the line. If sorting fails the lines open as they used to.
    C().toast('Sorting the lines…');
    request('/finance/import/sort',{method:'POST',body:{lines:lines.map(function(l){ return {description:l.description,cents:l.cents,date:l.date,balanceCents:l.balanceCents==null?null:l.balanceCents}; })}})
      .then(function(r){ return r||{}; }).catch(function(){ return {}; }).then(function(r){ showImport(lines,r.lines||[],r.balances||[]); });
  }
  var IMPORT_WORD={same:'Same as last time',counted:'Already counted','new':'New'};
  function showImport(lines,sorted,balances){
    // the month-end bank balance the statement shows, ticked to be saved with the import (founder 2026-11-18: Books and
    // cash wait for it); a month that already has a balance is not offered
    var bal=make('div','fin-import-balances'); var ticks=[];
    (balances||[]).forEach(function(x){ var row=make('label','sales-crm-keep-row'); var cb=make('input'); cb.type='checkbox'; cb.checked=true; row.appendChild(cb); row.appendChild(make('span','',dayText(x.onDate).replace(/^0/,'')+' · '+rands(x.balanceCents))); bal.appendChild(row); ticks.push([cb,x]); });
    bal.read=function(){ return ticks.filter(function(t){ return t[0].checked; }).map(function(t){ return t[1]; }); };
    var list=make('div','fin-import');
    var opts='<option value="SKIP">Skip</option>'+Object.keys(data.categories).map(function(k){ return '<option value="C:'+k+'">Cost · '+esc(data.categories[k])+'</option>'; }).join('')+Object.keys(data.fundingCategories).map(function(k){ return '<option value="F:'+k+'">Money in · '+esc(data.fundingCategories[k])+'</option>'; }).join('');
    var selects=[], done=0;
    lines.forEach(function(l,i){ var sr=sorted[i]||null; var why=sr?sr.why:''; if(why==='same'||why==='counted') done++;
      var row=make('div','fin-import-row'); row.appendChild(make('span','num',l.date));
      var dd=make('span'); dd.title=l.description; if(IMPORT_WORD[why]){ dd.appendChild(make('em',why==='new'?'need':'',IMPORT_WORD[why])); dd.appendChild(document.createTextNode(' · ')); } dd.appendChild(document.createTextNode(l.description)); row.appendChild(dd);
      row.appendChild(make('b','num'+(l.cents<0?'':' in'),(l.cents<0?'':'+ ')+rands(Math.abs(l.cents))));
      var sel=make('select'); sel.innerHTML=opts; sel.setAttribute('aria-label','Kind for '+l.description);
      // money out: what it was last time, else our best guess of the cost; money in: skipped unless it was sorted before
      // (Paystack settlements are income Churpay already counts)
      sel.value=sr&&sr.choice?sr.choice:(l.cents<0?'C:'+guess(l.description):'SKIP'); if(!sel.value) sel.value=l.cents<0?'C:OTHER':'SKIP';
      row.appendChild(sel); selects.push(sel); list.appendChild(row); });
    list.read=function(){ return lines.map(function(l,i){ var v=selects[i].value; if(v==='SKIP') return null; return {kind:v[0]==='F'?'FUNDING':'COST',category:v.slice(2),description:l.description,amountCents:Math.abs(l.cents),spentOn:l.date}; }).filter(Boolean); };
    C().formPanel({title:'Import bank statement',detail:lines.length+' line'+(lines.length===1?'':'s')+(done?' · '+done+' sorted for you':''),mode:'Finance',submitText:'Import',fields:(ticks.length?[{key:'balances',label:'Month-end bank balance',type:'custom',wide:true,build:function(){ return bal; }}]:[]).concat([{key:'lines',label:'Lines',type:'custom',wide:true,build:function(){ return list; }}])})
      .then(function(v){ if(!v) return; var chosen=v.lines||[], keep=v.balances||[]; if(!chosen.length&&!keep.length){ C().toast('Nothing chosen'); return; }
        var saveBalances=function(){ return keep.reduce(function(p,x){ return p.then(function(){ return request('/finance/bank-balances',{method:'POST',body:{balanceCents:x.balanceCents,onDate:x.onDate,note:'From the bank statement'}}); }); },Promise.resolve()); };
        var said=function(r){ var bits=[]; if(r) bits.push(r.added+' added'+(r.skipped?' · '+r.skipped+' were already there':'')); if(keep.length) bits.push(keep.length===1?'bank balance saved':keep.length+' bank balances saved'); C().toast(bits.join(' · ')); return load(); };
        return (chosen.length?request('/finance/import',{method:'POST',body:{lines:chosen}}):Promise.resolve(null)).then(function(r){ return saveBalances().then(function(){ return said(r); }); }); }).catch(fail);
  }

  // what CHUR AI may read about the company's money (super/portal-tools.js adds it to its snapshot): figures in rands,
  // short lists, nothing a person could be identified by
  function snapshot(){
    if(!data) return null; var R=function(c){ return c==null?null:Math.round(Number(c))/100; };
    var cat=function(k){ return data.categories[k]||k; };
    return {
      months:months().slice(-6).map(function(m){ var by={}; Object.keys(m.costs.byCategory||{}).forEach(function(k){ by[cat(k)]=R(m.costs.byCategory[k]); });
        return {month:m.month,income:R(m.income.total),givingFees:R(m.income.fees),subscriptions:R(m.income.subscriptions),messagePacks:R(m.income.packs),kit:R(m.income.kit),costs:R(m.costs.total),teamPay:R(m.costs.team),commission:R(m.costs.crmCommission),cardFees:R(m.costs.cardFees),otherCosts:by,profit:R(m.profit),moneyIn:R(m.funding),loanRepaid:R(m.loanRepaid),churchesGiving:m.liveChurches}; }),
      monthInProgress:(cur()||{}).month, cashInBank:R(data.cash), runwayMonths:data.runway, owedToChurpay:R(data.owedCents), unpaidInvoices:(data.debtors||[]).length,
      loans:data.loans?{count:data.loans.count,owed:R(data.loans.balanceCents),repaidAMonth:R(data.loans.monthlyCents)}:null,
      measures:data.measures?{payingChurches:data.measures.payingChurches,onTrial:data.measures.trialChurches,recurringAMonth:R(data.measures.runRateCents),costToWinAChurch:R(data.measures.costToWinCents),paybackMonths:data.measures.paybackMonths,grossMarginPct:data.measures.grossMarginPct,churnPct:data.measures.churnPct}:null,
      needsALook:(data.notices||[]).map(function(n){ return {what:NOTICE_WORD[n.kind],payee:n.name,amount:R(n.amountCents),detail:noticeLine(n)}; }),
      cashAhead:data.ahead?{monthEnds:data.ahead.points.map(function(p){ return {month:p.month,cash:R(p.cashCents),expected:p.kind==='ahead'}; }),lowest:{month:data.ahead.lowest.month,cash:R(data.ahead.lowest.cashCents)},knownCostsAMonth:R(data.ahead.knownCents),runsOut:data.ahead.runsOutMonth}:null,
      repeatingCosts:(data.entries||[]).filter(function(e){ return e.kind==='COST'&&e.recurring; }).slice(0,30).map(function(e){ return {what:e.description,kind:cat(e.category),amount:R(e.amountCents),every:e.yearly?'year':'month'}; }),
      recentCosts:(data.entries||[]).filter(function(e){ return e.kind==='COST'&&!e.recurring; }).slice(0,30).map(function(e){ return {on:String(e.spentOn).slice(0,10),what:e.name||e.description,kind:cat(e.category),amount:R(e.amountCents)}; })
    };
  }

  /* ---- Books (founder 2026-11-18: 'what sage has does owner finances has and will investors and account be able to
     read the whole finances' → 'Yes, build it'): Finance's own months as an accountant reads them (src/finance-books.js).
     What we own, owe and have left is the balance sheet; the ledger, the trial balance and the statements are for the
     accountant. The owner and the accountant read it; only the owner changes the account codes. ---- */
  var booksView={period:'year',data:null,yearFrom:null,loading:false};
  var BOOK_ILLO={BANK:'ob-bank',SUSPENSE:'ob-statement',LOANS:'ob-bank','F:LOAN':'ob-bank',OPENING:'ob-cal',RETAINED:'ob-statement',PROFIT:'ob-statement'};
  function addMonth(ym,n){ var d=new Date(Number(ym.slice(0,4)),Number(ym.slice(5,7))-1+n,1); return d.getFullYear()+'-'+String(d.getMonth()+1).padStart(2,'0'); }
  function monthLast(ym){ return ym+'-'+String(new Date(Number(ym.slice(0,4)),Number(ym.slice(5,7)),0).getDate()).padStart(2,'0'); }
  function booksRange(period){ var now=today().slice(0,7); var b=booksView.data||{}; var yf=booksView.yearFrom;
    if(period==='month') return [now,now];
    if(period==='all'&&b.openedOn) return [String(b.openedOn).slice(0,7),now];
    if(period==='lastyear'&&yf) return [addMonth(yf,-12),addMonth(yf,-1)];
    return yf?[yf,now]:null; }
  function rangeText(r){ if(!r) return ''; var end=r[1]===today().slice(0,7)?today():monthLast(r[1]); var b=booksView.data||{};
    // the books' first day is the day of the first bank balance, not the first of that month
    var start=b.openedOn&&String(b.openedOn).slice(0,7)===r[0]?String(b.openedOn).slice(0,10):r[0]+'-01';
    return dayText(start).replace(/^0/,'')+' – '+dayText(end).replace(/^0/,''); }
  function loadBooks(host){
    if(booksView.loading) return; booksView.loading=true; var r=booksView.period==='year'?null:booksRange(booksView.period);
    request('/finance/books'+(r?'?from='+r[0]+'&to='+r[1]:'')).then(function(d){ booksView.data=d; if(d.ready&&booksView.period==='year') booksView.yearFrom=d.from; })
      .catch(fail).then(function(){ booksView.loading=false; if(!booksView.data) booksView.data={ready:false,failed:true}; renderBooks(host); });
  }
  function renderBooks(host, fresh){
    if(fresh) booksView.data=null;
    clear(host);
    if(!booksView.data){ host.appendChild(make('p','sub','Loading…')); loadBooks(host); return; }
    var b=booksView.data;
    if(!b.ready){ var c0=card('Books'); var r0=LockUI.rows(); r0.appendChild(LockUI.row(b.failed?{illo:'ob-statement',title:'The books could not be read',kind:'wait',word:'Try',onClick:function(){ renderBooks(host,true); }}:{illo:'ob-bank',title:'No bank balance yet',kind:'wait',word:'Add',onClick:readOnly()?null:editBalance})); c0.appendChild(r0); host.appendChild(c0); return; }
    // the period
    var tools=make('div','beta-tools inline-action-card'); tools.style.marginBottom='12px'; tools.setAttribute('aria-label','Period');
    var pf=make('label','field field-wide'); pf.appendChild(make('span','','Period')); var ps=make('select');
    var opened=String(b.openedOn).slice(0,7);
    [['year','This financial year'],['lastyear','Last financial year'],['month','This month'],['all','Since the books started']].forEach(function(o){ var r=o[0]==='year'&&booksView.yearFrom?[booksView.yearFrom,today().slice(0,7)]:booksRange(o[0]);
      if(!r||r[1]<opened) return; var op=make('option','',o[1]+' · '+rangeText(r)); op.value=o[0]; ps.appendChild(op); });
    ps.value=booksView.period; pf.appendChild(ps); tools.appendChild(pf); host.appendChild(tools);
    ps.addEventListener('change',function(){ booksView.period=ps.value; renderBooks(host,true); });
    // the balance sheet in three cards
    var asAt=dayText(b.to===today().slice(0,7)?today():monthLast(b.to)).replace(/^0/,'');
    var grid=LockUI.grid();
    [['What we own',b.ownCents,b.own],['What we owe',b.oweCents,b.owe],['What is left',b.leftCents,b.left]].forEach(function(x){
      var c=card(x[0],asAt); c.appendChild(LockUI.big(rands(Math.round(x[1]/100)*100),''));
      LockUI.list(c, x[2], function(l){ return {illo:BOOK_ILLO[l.key]||'ob-coins',title:l.name,amount:rands(l.cents)}; }, 'Nothing');
      grid.appendChild(c); });
    host.appendChild(grid);
    // for the accountant
    var range=[b.from,b.to]; var ac=card('For the accountant'); var rows=LockUI.rows();
    var ledger=function(target){ return {label:target==='plain'?'CSV':(target==='sage'?'Sage':'Xero'),onClick:function(){ request('/finance/books/ledger?target='+target+'&from='+range[0]+'&to='+range[1]).then(function(d){ saveText(d.csv,d.filename); }).catch(fail); }}; };
    rows.appendChild(LockUI.row({illo:'ob-statement',title:'Ledger',meta:b.entries+' entr'+(b.entries===1?'y':'ies')+' with account codes',actions:[ledger('sage'),ledger('xero'),ledger('plain')]}));
    rows.appendChild(LockUI.row({illo:'ob-checklist',title:'Trial balance',meta:b.trial.rows.length+' account'+(b.trial.rows.length===1?'':'s')+' · debits and credits '+rands(b.trial.debit),actions:[
      {label:'Open',onClick:function(){ viewer('Trial balance', booksDoc('Trial balance', rangeText(range), trialHtml(b))); }},
      {label:'Download',onClick:function(){ var q=function(v){ return '"'+String(v).replace(/"/g,'""')+'"'; }; var m=function(c){ return c?(c/100).toFixed(2):''; };
        var out=[['Code','Account','Debit','Credit'].map(q).join(',')].concat(b.trial.rows.map(function(r){ return [q(r.code),q(r.name),m(r.debit),m(r.credit)].join(','); })).concat([[q(''),q('Total'),m(b.trial.debit),m(b.trial.credit)].join(',')]);
        saveText('﻿'+out.join('\r\n')+'\r\n','churpay-trial-balance-'+b.from+'-to-'+b.to+'.csv'); }}]}));
    rows.appendChild(LockUI.row({illo:'ob-cert',title:'Balance sheet and profit and loss',meta:'One PDF to print or send',actions:[{label:'Open',onClick:function(){ viewer('Balance sheet and profit and loss', booksDoc('Balance sheet and profit and loss', rangeText(range), statementsHtml(b, asAt))); }}]}));
    if(!readOnly()) rows.appendChild(LockUI.row({illo:'ob-checklist',title:'Account codes',meta:b.accounts.length+' accounts',actions:[{label:'Change',onClick:function(){ editCodes(host); }}]}));
    ac.appendChild(rows); host.appendChild(ac);
  }
  function saveText(text, name){ var blob=new Blob([text],{type:'text/csv'}); var a=make('a'); a.href=URL.createObjectURL(blob); a.download=name; document.body.appendChild(a); a.click(); window.setTimeout(function(){ URL.revokeObjectURL(a.href); a.remove(); },1000); }
  // the accountant's own code for each account; an empty box goes back to Churpay's
  function editCodes(host){ var b=booksView.data;
    C().formPanel({title:'Account codes',mode:'Finance',submitText:'Save',fields:b.accounts.map(function(a){ return {key:a.key,label:a.name,value:a.code}; })})
      .then(function(v){ if(!v) return; var codes={}; b.accounts.forEach(function(a){ codes[a.key]=String(v[a.key]==null?'':v[a.key]).trim(); });
        return request('/finance/books/codes',{method:'PUT',body:{codes:codes}}).then(function(){ C().toast('Saved'); renderBooks(host,true); }); }).catch(fail); }
  function booksDoc(title, sub, body){
    var css='@font-face{font-family:"Figtree";src:url("/assets/fonts/Figtree-Variable.woff2") format("woff2");font-weight:300 800}html,body{margin:0;background:#F4F5F3;color:#121514;font-family:"Figtree",system-ui,sans-serif;font-size:13px;line-height:1.45}'+
      '.p{max-width:760px;margin:18px auto;background:#fff;border-radius:20px;padding:26px 28px}.hd{margin-bottom:18px}.hd h1{margin:0;font-size:22px;font-weight:600;letter-spacing:-.01em}.hd p{margin:4px 0 0;color:#5B6360}'+
      'h3{margin:22px 0 4px;font-size:14px;font-weight:600}table{width:100%;border-collapse:collapse;font-variant-numeric:tabular-nums}th{font-size:11px;color:#5B6360;font-weight:500;text-align:left;padding:6px 0;border-bottom:1px solid #E1E4E1;text-transform:uppercase;letter-spacing:.04em}th.n,td.n{text-align:right}td{padding:7px 0;border-top:1px solid #E1E4E1}tr.t td{font-weight:600;border-top:1.5px solid #121514}td.c{width:70px;color:#5B6360}'+
      '@media print{html,body{background:#fff}.p{margin:0;max-width:none;border-radius:0;padding:6px}}';
    return '<!doctype html><html lang="en"><head><meta charset="utf-8"><title>'+esc(title)+'</title><style>'+css+'</style></head><body><div class="p"><div class="hd"><h1>Churpay · '+esc(title)+'</h1><p>'+esc(sub)+'</p></div>'+body+'</div></body></html>';
  }
  function trialHtml(b){
    return '<table><thead><tr><th>Code</th><th>Account</th><th class="n">Debit</th><th class="n">Credit</th></tr></thead><tbody>'+
      b.trial.rows.map(function(r){ return '<tr><td class="c">'+esc(r.code)+'</td><td>'+esc(r.name)+'</td><td class="n">'+(r.debit?esc(rands(r.debit)):'–')+'</td><td class="n">'+(r.credit?esc(rands(r.credit)):'–')+'</td></tr>'; }).join('')+
      '<tr class="t"><td></td><td>Total</td><td class="n">'+esc(rands(b.trial.debit))+'</td><td class="n">'+esc(rands(b.trial.credit))+'</td></tr></tbody></table>';
  }
  function statementsHtml(b, asAt){
    var block=function(title,list,total,totalLabel){ return '<h3>'+esc(title)+'</h3><table><tbody>'+list.map(function(l){ return '<tr><td class="c">'+esc(l.code||'')+'</td><td>'+esc(l.name)+'</td><td class="n">'+esc(rands(l.cents))+'</td></tr>'; }).join('')+
      '<tr class="t"><td></td><td>'+esc(totalLabel)+'</td><td class="n">'+esc(rands(total))+'</td></tr></tbody></table>'; };
    return '<h3 style="font-size:16px;margin-top:0">Balance sheet at '+esc(asAt)+'</h3>'+block('What we own',b.own,b.ownCents,'Total owned')+block('What we owe',b.owe,b.oweCents,'Total owed')+block('What is left',b.left,b.leftCents,'Total left')+
      '<h3 style="font-size:16px;margin-top:30px">Profit and loss</h3>'+block('Income',b.income,b.incomeCents,'Total income')+block('Costs',b.costs,b.costsCents,'Total costs')+
      '<table><tbody><tr class="t"><td class="c"></td><td>'+(b.profitCents<0?'Loss':'Profit')+'</td><td class="n">'+esc(rands(b.profitCents))+'</td></tr></tbody></table>';
  }

  function renderAll(){
    if(hosts.overview) renderOverview(hosts.overview);
    if(hosts.income) renderIncome(hosts.income);
    if(hosts.costs) renderCosts(hosts.costs);
    if(hosts.loans) renderLoans(hosts.loans);
    if(hosts.pnl) renderPnl(hosts.pnl);
    if(hosts.plan) renderPlan(hosts.plan);
    if(hosts.measures) renderMeasures(hosts.measures);
    if(hosts.offices) renderOffices(hosts.offices);
    if(hosts.books) renderBooks(hosts.books,true);
    if(hosts.pack) renderPack(hosts.pack);
    if(hosts.bank) renderBank(hosts.bank);
  }
  function mount(map){
    if(mounted) return; mounted=true; hosts=map||{};
    Object.keys(hosts).forEach(function(k){ if(hosts[k]){ hosts[k].classList.add('sales-crm','section-page-generated','finance','lock'); hosts[k].appendChild(make('p','sub','Loading…')); } });
    load();
  }
  window.ChurpayFinance={mount:mount,reload:load,snapshot:snapshot};
})();
