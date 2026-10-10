/* The owner's Board (founder 2026-10-10): the measurement layer — scorecard with targets, cohorts, unit economics,
   forecast, the monthly investor update, risks and decisions. Reads /api/super/board/*; uses LockUI, BetaTables and
   SalesCrm.formPanel like Finance does. */
(function(){
  'use strict';
  var API='/api/super', TOKEN_KEY='churpay.super.token', ZONE='Africa/Johannesburg';
  function C(){ return window.SalesCrm; }
  function make(tag, cls, text){ var n=document.createElement(tag); if(cls) n.className=cls; if(typeof text!=='undefined'&&text!==null) n.textContent=String(text); return n; }
  function icon(name){ var i=make('i','ti ti-'+name); i.setAttribute('aria-hidden','true'); return i; }
  function clear(node){ while(node&&node.firstChild) node.removeChild(node.firstChild); }
  function btn(label, iconName, cls){ var b=make('button','btn '+(cls||'ghost')); b.type='button'; if(iconName) b.appendChild(icon(iconName)); b.appendChild(document.createTextNode((iconName?' ':'')+label)); return b; }
  function token(){ try{ return localStorage.getItem(TOKEN_KEY)||''; }catch(_e){ return ''; } }
  function request(path, opts){
    opts=opts||{}; var headers={Authorization:'Bearer '+token()}; if(typeof opts.body!=='undefined') headers['Content-Type']='application/json';
    return fetch(API+path,{method:opts.method||'GET',headers:headers,credentials:'same-origin',body:typeof opts.body!=='undefined'?JSON.stringify(opts.body):undefined})
      .then(function(res){ return res.text().then(function(t){ var j=null; try{ j=t?JSON.parse(t):null; }catch(_e){} if(!res.ok) throw new Error((j&&j.error)||('HTTP '+res.status)); return j; }); });
  }
  function fail(err){ C().toast((err&&err.message)||'Something went wrong'); }
  function rands(c){ var n=Math.round(Number(c||0))/100; var neg=n<0; n=Math.abs(n); var s=Math.floor(n).toString().replace(/\B(?=(\d{3})+(?!\d))/g,' '); return (neg?'−':'')+'R'+s; }
  function randsK(c){ var n=Number(c||0)/100, a=Math.abs(n); var s=a>=1e6?(a/1e6).toFixed(1).replace('.',',')+'m':a>=1e3?Math.round(a/1e3)+'k':Math.round(a).toString(); return (n<0?'−':'')+'R'+s; }
  function monthLabel(ym, short){ var d=new Date(ym+'-01T12:00:00'); return isNaN(d)?ym:d.toLocaleDateString('en-ZA',{month:short?'short':'long',year:short?'2-digit':'numeric'}); }
  function pctText(v){ return v==null?'–':String(v).replace('.',',')+'%'; }
  function card(title, sub, corner){ return LockUI.card(title, sub, corner); }
  function tableInto(host, cols, rows, empty, label){ var t=make('div','beta-table-host fin-table'); host.appendChild(t); if(window.BetaTables) BetaTables.renderInto(t, cols, rows, empty||'Nothing yet.', {ariaLabel:label||''}); return t; }
  // a small bar sparkline: the last months of one measure, the current month lighter (it is not over)
  function spark(values, cls){
    var w=120, h=34, max=Math.max.apply(null, values.map(function(v){ return Math.abs(Number(v)||0); }).concat([1]));
    var svg=document.createElementNS('http://www.w3.org/2000/svg','svg'); svg.setAttribute('viewBox','0 0 '+w+' '+h); svg.setAttribute('class','bd-spark'+(cls?' '+cls:'')); svg.setAttribute('aria-hidden','true');
    var n=values.length, bw=Math.max(3,(w-(n-1)*3)/n);
    values.forEach(function(v,i){ var hh=Math.max(2, Math.round(Math.abs(Number(v)||0)/max*(h-2))); var r=document.createElementNS('http://www.w3.org/2000/svg','rect'); r.setAttribute('x',String(i*(bw+3))); r.setAttribute('y',String(h-hh)); r.setAttribute('width',String(bw)); r.setAttribute('height',String(hh)); r.setAttribute('rx','1.5'); if(i===n-1) r.setAttribute('opacity','0.45'); svg.appendChild(r); });
    return svg;
  }

  var hosts={}, data={};

  /* ---- Scorecard ---- */
  var MEASURES=[
    {key:'mrrCents',label:'Monthly recurring revenue',fmt:rands,note:function(s){ return 'a year at this pace '+randsK(s.arrCents); },target:true},
    {key:'payingChurches',label:'Paying churches',fmt:String,note:function(s){ return s.newPaying+' new · '+s.lostPaying+' lost'; },target:true},
    {key:'gpvCents',label:'Giving processed',fmt:rands,note:function(s){ return s.gifts+' gifts · '+s.liveChurches+' churches'; },target:true},
    {key:'takeRatePct',label:'Take rate',fmt:pctText,note:function(s){ return 'fees '+rands(s.feesCents)+' on the giving'; }},
    {key:'membersGiving',label:'Members giving online',fmt:String,note:function(){ return 'distinct givers in the month'; },target:true},
    {key:'churnPct',label:'Churn',fmt:pctText,note:function(s){ return s.nrrPct==null?'net revenue retention: not a year in yet':'net revenue retention '+s.nrrPct+'%'; },target:true,lowerBetter:true},
    {key:'cacCents',label:'Cost to win a church',fmt:function(v){ return v==null?'Not yet':rands(v); },note:function(s){ return s.paybackMonths==null?'reps’ pay, commission and marketing ÷ churches won, 3 months':'paid back in '+String(s.paybackMonths).replace('.',',')+' months'; },target:true,lowerBetter:true},
    {key:'ltvCents',label:'Lifetime value of a church',fmt:function(v){ return v==null?'–':rands(v); },note:function(s){ return s.ltvCac==null?'income per church × margin × months kept':'LTV : CAC = '+String(s.ltvCac).replace('.',',')+' : 1'; }},
    {key:'grossMarginPct',label:'Gross margin',fmt:pctText,note:function(){ return 'income left after card fees and kit stock'; },target:true},
    {key:'incomeCents',label:'Income',fmt:rands,note:function(s){ return 'costs '+rands(s.costsCents)+' · '+(s.profitCents>=0?'profit ':'loss ')+rands(Math.abs(s.profitCents)); }}
  ];
  function renderScorecard(host){
    clear(host); var sc=data.scorecard; if(!sc) return;
    var whole=sc.series.slice(0,-1), last=whole[whole.length-1]||sc.series[sc.series.length-1];
    var top=card('Scorecard','The numbers a CEO watches and an investor asks for, month by month. '+monthLabel(last.month)+' is the last whole month; the month in progress is the lighter bar.',{icon:'printer',label:'Investor update',onClick:function(){ goPill('Investor update'); }});
    var tiles=make('div','fin-tiles bd-tiles');
    MEASURES.forEach(function(m){
      var d=make('div','fin-tile bd-tile'); d.appendChild(make('span','',m.label));
      var v=last[m.key]; var b=make('b','num',m.fmt(v)); d.appendChild(b);
      var tgt=last.targets&&last.targets[m.key]; var plan=m.key==='payingChurches'&&last.plan?last.plan.paying:(m.key==='incomeCents'&&last.plan?last.plan.revenueCents:null);
      var goal=tgt!=null?tgt:plan;
      if(goal!=null&&v!=null){ var good=m.lowerBetter?Number(v)<=Number(goal):Number(v)>=Number(goal); var st=LockUI.stw(good?'ok':'late',(good?'On target':'Behind')+' · '+m.fmt(goal)); d.appendChild(st); }
      d.appendChild(spark(sc.series.map(function(s){ return s[m.key]; })));
      d.appendChild(make('small','',m.note(last)));
      if(m.target){ var set=make('button','bd-set','Set target'); set.type='button'; set.addEventListener('click',function(){ setTarget(m, last.month); }); d.appendChild(set); }
      tiles.appendChild(d);
    });
    top.appendChild(tiles);
    var runway=make('div','rows'); runway.appendChild(LockUI.row({illo:'ob-bank',title:'Cash and runway',meta:sc.now.cashCents==null?'Add a month-end bank balance in Finance to see the runway':rands(sc.now.cashCents)+' in the bank · '+(sc.now.runwayMonths==null?'not losing money at this pace':sc.now.runwayMonths+' months at this pace'),kind:sc.now.runwayMonths!=null&&sc.now.runwayMonths<6?'late':'ok',word:sc.now.runwayMonths!=null&&sc.now.runwayMonths<6?'Short':'OK'}));
    top.appendChild(runway); host.appendChild(top);
    var tbl=card('Month by month','Whole months. Targets you set show in brackets.');
    tableInto(tbl,[
      {label:'Month',render:function(r){ return monthLabel(r.month,true); }},
      {label:'MRR',align:'right',render:function(r){ return rands(r.mrrCents); }},
      {label:'Paying',align:'right',render:function(r){ return String(r.payingChurches)+(r.targets.payingChurches!=null?' ('+r.targets.payingChurches+')':r.plan?' (plan '+r.plan.paying+')':''); }},
      {label:'New / lost',align:'right',render:function(r){ return r.newPaying+' / '+r.lostPaying; }},
      {label:'Giving processed',align:'right',render:function(r){ return rands(r.gpvCents); }},
      {label:'Take rate',align:'right',render:function(r){ return pctText(r.takeRatePct); }},
      {label:'Income',align:'right',render:function(r){ return rands(r.incomeCents); }},
      {label:'Costs',align:'right',render:function(r){ return rands(r.costsCents); }},
      {label:'Churn',align:'right',render:function(r){ return pctText(r.churnPct); }},
      {label:'CAC',align:'right',render:function(r){ return r.cacCents==null?'–':rands(r.cacCents); }},
      {label:'Margin',align:'right',render:function(r){ return pctText(r.grossMarginPct); }}
    ], sc.series.slice().reverse(), '', 'Scorecard by month');
    tbl.appendChild(LockUI.fine('MRR: every paying church’s plan a month (annual ÷ 12) at month end. Paying: first plan payment made and not cancelled or suspended. Take rate: Churpay’s fees over the giving processed. Churn: churches lost in the month over those paying at its start. CAC: reps’ commission, sales and marketing costs over churches won, trailing three months. LTV: income per paying church × gross margin × months a church stays (1 ÷ churn, capped at five years; three years when no churn has been seen). Demo and switched-off churches are left out.'));
    host.appendChild(tbl);
  }
  function setTarget(m, month){
    var months=data.scorecard.months.slice(); var next=[]; var d=new Date(months[months.length-1]+'-01T12:00:00'); for(var i=1;i<=12;i++){ var x=new Date(d.getFullYear(), d.getMonth()+i, 1); next.push(x.getFullYear()+'-'+String(x.getMonth()+1).padStart(2,'0')); }
    var all=months.concat(next);
    C().formPanel({title:'Target · '+m.label,detail:'What this measure should be in a month. The scorecard shows On target or Behind against it.',mode:'Owner only',submitText:'Save target',fields:[
      {key:'month',label:'Month',type:'select',value:next[0],options:all.map(function(ym){ return {value:ym,label:monthLabel(ym)}; })},
      {key:'value',label:/Cents$/.test(m.key)?'Target (R)':/Pct$/.test(m.key)?'Target (%)':'Target',value:'',placeholder:/Cents$/.test(m.key)?'e.g. 25 000':'e.g. 20'},
      {key:'note',label:'Why this number (optional)',value:''}
    ]}).then(function(v){ if(!v) return; var raw=String(v.value||'').replace(/[R\s%]/g,'').replace(',','.'); var num=Number(raw); if(!isFinite(num)){ fail(new Error('Write the target as a number')); return; }
      if(/Cents$/.test(m.key)) num=Math.round(num*100);
      return request('/board/targets',{method:'PUT',body:{metric:m.key,month:v.month,value:num,note:v.note}}).then(function(){ C().toast('Target saved'); return load(); }); }).catch(fail);
  }

  /* ---- Cohorts ---- */
  function renderCohorts(host){
    clear(host); var d=data.cohorts; if(!d) return;
    var c=card('Cohorts','Churches by the month they signed up: how many ever paid, still pay, and still give online. A business keeps its cohorts; a pipeline loses them.');
    tableInto(c,[
      {label:'Signed up',render:function(r){ return monthLabel(r.month); }},
      {label:'Churches',align:'right',render:function(r){ return String(r.churches); }},
      {label:'Ever paid',align:'right',render:function(r){ return r.everPaid+' ('+Math.round(r.everPaid/Math.max(r.churches,1)*100)+'%)'; }},
      {label:'Paying now',align:'right',render:function(r){ return r.payingNow+' ('+Math.round(r.payingNow/Math.max(r.churches,1)*100)+'%)'; }},
      {label:'Giving online, last 30 days',align:'right',render:function(r){ return r.givingNow+' ('+Math.round(r.givingNow/Math.max(r.churches,1)*100)+'%)'; }},
      {label:'Giving processed, 90 days',align:'right',render:function(r){ return rands(r.gpv90Cents); }}
    ], d.cohorts.slice().reverse(), 'No churches yet.', 'Cohorts');
    var grid=make('div','bd-heat'); d.cohorts.forEach(function(r){ var cell=make('div','bd-cell'); var p=r.churches?r.payingNow/r.churches:0; cell.style.setProperty('--p',String(p)); cell.appendChild(make('b','',monthLabel(r.month,true))); cell.appendChild(make('span','',Math.round(p*100)+'% paying')); grid.appendChild(cell); });
    c.appendChild(grid); host.appendChild(c);
  }

  /* ---- Unit economics ---- */
  function renderUnit(host){
    clear(host); var d=data.unit; if(!d) return;
    var t=d.totals;
    var c=card('Unit economics','Every live church over the last '+d.days+' days: what it pays Churpay (plan and giving fees) against what it costs to serve (WhatsApp, CHUR AI, card fees on what it pays us, support time).');
    c.appendChild(LockUI.kpis([
      {label:'Revenue per church',value:rands(t.perChurchRevenueCents),note:'last '+d.days+' days'},
      {label:'Cost to serve per church',value:rands(t.perChurchCostCents),note:'messages, AI, card fees, support'},
      {label:'Contribution margin',value:pctText(t.marginPct),note:rands(t.marginCents)+' across '+d.churches.length+' churches',tone:t.marginPct!=null&&t.marginPct<50?'bad':''}
    ],'three'));
    tableInto(c,[
      {label:'Church',render:function(r){ var w=make('div'); w.appendChild(make('strong','',r.name)); w.appendChild(make('small','',(r.plan||'No plan').replace(/_/g,' ').toLowerCase()+' · '+r.members+' members')); return w; }},
      {label:'Plan paid',align:'right',render:function(r){ return rands(r.subsCents); }},
      {label:'Giving fees',align:'right',render:function(r){ return rands(r.feesCents); }},
      {label:'Giving processed',align:'right',render:function(r){ return rands(r.gpvCents); }},
      {label:'Cost to serve',align:'right',render:function(r){ var w=make('div'); w.appendChild(make('span','',rands(r.costCents))); w.appendChild(make('small','','msg '+randsK(r.messageCents)+' · AI '+randsK(r.aiCents)+' · '+r.tickets+' tickets')); return w; }},
      {label:'Margin',align:'right',render:function(r){ return make('em','stw '+(r.marginCents>=0?'ok':'late'),rands(r.marginCents)+(r.marginPct==null?'':' · '+r.marginPct+'%')); }}
    ], d.churches, 'No churches yet.', 'Unit economics');
    c.appendChild(LockUI.fine('CHUR AI is costed at '+(d.aiCentsPer1k/100).toFixed(2).replace('.',',')+' cents per thousand tokens; a support ticket at R25 of someone’s time. Paystack’s fee on gifts is paid by the church, not Churpay, so it is not a cost here.'));
    host.appendChild(c);
  }

  /* ---- Forecast ---- */
  function renderForecast(host){
    clear(host); var d=data.forecast; if(!d) return; var a=d.assumptions;
    var c=card('Forecast · the next twelve months','Three ways it can go. Pace: new paying churches keep coming at the last three months’ rate. Target: the reps hit their monthly target. Raise: the funding model behind the investor deck ('+d.raiseLabel+').');
    c.appendChild(LockUI.kpis([
      {label:'Paying churches now',value:String(a.payingNow),note:'plan a month '+rands(a.arpuCents)+' each'},
      {label:'New a month · pace',value:String(a.newPerMonthPace).replace('.',','),note:'last three months'},
      {label:'New a month · target',value:String(a.newPerMonthTarget),note:a.reps+' rep'+(a.reps===1?'':'s')},
      {label:'Churn',value:pctText(a.churnPct),note:'a month, last three months'}
    ],'four'));
    var canvas=make('canvas'); canvas.className='bd-chart'; c.appendChild(canvas);
    var legend=make('p','fine','Cash month by month: teal = pace, dark = target, grey = raise plan. Starting cash '+(a.cashCents?rands(a.cashCents):'R0 (add a bank balance in Finance)')+'; costs stay at '+rands(a.monthlyCostCents)+' a month plus R300 commission a church.'); c.appendChild(legend);
    var rows=d.pace.map(function(p,i){ return {month:p.month,pace:p,target:d.target[i],raise:d.raise[i]}; });
    tableInto(c,[
      {label:'Month',render:function(r){ return monthLabel(r.month,true); }},
      {label:'Pace · paying',align:'right',render:function(r){ return String(r.pace.paying); }},
      {label:'Pace · cash',align:'right',render:function(r){ return make('em','stw '+(r.pace.cashCents<0?'late':'ok'),rands(r.pace.cashCents)); }},
      {label:'Target · paying',align:'right',render:function(r){ return String(r.target.paying); }},
      {label:'Target · cash',align:'right',render:function(r){ return make('em','stw '+(r.target.cashCents<0?'late':'ok'),rands(r.target.cashCents)); }},
      {label:'Raise · paying',align:'right',render:function(r){ return r.raise?String(r.raise.paying):'–'; }},
      {label:'Raise · cash',align:'right',render:function(r){ return r.raise?make('em','stw '+(r.raise.cashCents<0?'late':'ok'),rands(r.raise.cashCents)):'–'; }}
    ], rows, '', 'Forecast');
    host.appendChild(c);
    drawForecast(canvas, d);
  }
  function drawForecast(canvas, d){
    var W=canvas.clientWidth||900, H=220; canvas.width=W*2; canvas.height=H*2; var g=canvas.getContext('2d'); g.scale(2,2);
    var series=[{rows:d.pace,color:'#1D9E75'},{rows:d.target,color:'#141B22'},{rows:d.raise,color:'#9AA3AB'}];
    var all=[]; series.forEach(function(s){ s.rows.forEach(function(r){ all.push(r.cashCents); }); }); var max=Math.max.apply(null,all.concat([1])), min=Math.min.apply(null,all.concat([0]));
    var pad=10, y=function(v){ return pad+(max-v)/(max-min||1)*(H-2*pad); }, x=function(i,n){ return pad+i/(Math.max(n-1,1))*(W-2*pad); };
    g.strokeStyle='#E4E7EA'; g.lineWidth=1; g.beginPath(); g.moveTo(pad,y(0)); g.lineTo(W-pad,y(0)); g.stroke();
    series.forEach(function(s){ if(!s.rows.length) return; g.strokeStyle=s.color; g.lineWidth=2; g.beginPath(); s.rows.forEach(function(r,i){ var px=x(i,s.rows.length), py=y(r.cashCents); if(i===0) g.moveTo(px,py); else g.lineTo(px,py); }); g.stroke(); });
  }

  /* ---- Investor update ---- */
  function renderUpdate(host){
    clear(host); var u=data.update; if(!u) return; var m=u.metrics;
    var c=card('Investor update · '+monthLabel(u.month),'One page a month, from the scorecard, with your words. Investors fund founders who report before they are asked.',{icon:'printer',label:'Open the page',onClick:function(){ window.open(API+'/board/update/html?month='+u.month+'&token='+encodeURIComponent(token()),'_blank'); }});
    var pick=make('div','fin-actions'); var sel=make('select'); sel.setAttribute('aria-label','Month'); data.scorecard.series.slice(0,-1).slice().reverse().forEach(function(s){ var o=document.createElement('option'); o.value=s.month; o.textContent=monthLabel(s.month); sel.appendChild(o); }); sel.value=u.month;
    sel.addEventListener('change',function(){ request('/board/update?month='+sel.value).then(function(d){ data.update=d; renderUpdate(host); }).catch(fail); });
    pick.appendChild(sel);
    var openBtn=btn('Open the one-pager','printer'); openBtn.addEventListener('click',function(){ openUpdatePage(u.month); }); pick.appendChild(openBtn);
    c.appendChild(pick);
    c.appendChild(LockUI.kpis([
      {label:'MRR',value:rands(m.mrrCents),note:'ARR '+randsK(m.arrCents)},
      {label:'Paying churches',value:String(m.payingChurches),note:m.newPaying+' new · '+m.lostPaying+' lost'},
      {label:'Giving processed',value:rands(m.gpvCents),note:m.membersGiving+' givers'},
      {label:m.profitCents>=0?'Profit':'Loss',value:rands(Math.abs(m.profitCents)),note:'income '+randsK(m.incomeCents)+' · costs '+randsK(m.costsCents),tone:m.profitCents<0?'bad':''}
    ],'four'));
    var hl=make('ul','bd-highlights'); u.highlights.forEach(function(h){ hl.appendChild(make('li','',h)); }); c.appendChild(hl);
    var form=make('div','bd-words');
    var l1=make('label','field'); l1.appendChild(make('span','','From the founder — what happened, what you learned, what is next')); var ta=make('textarea'); ta.rows=7; ta.value=u.narrative||''; l1.appendChild(ta); form.appendChild(l1);
    var l2=make('label','field'); l2.appendChild(make('span','','Where investors can help this month (introductions, hires, advice)')); var ta2=make('textarea'); ta2.rows=3; ta2.value=u.asks||''; l2.appendChild(ta2); form.appendChild(l2);
    var acts=make('div','fin-actions'); var save=btn('Save draft','device-floppy'); var pub=btn(u.publishedAt?'Update the published page':'Publish','send','primary');
    function put(publish){ return request('/board/update',{method:'PUT',body:{month:u.month,narrative:ta.value,asks:ta2.value,publish:publish}}).then(function(d){ data.update=d; C().toast(publish?'Published · open the page and send it':'Draft saved'); renderUpdate(host); }).catch(fail); }
    save.addEventListener('click',function(){ put(false); }); pub.addEventListener('click',function(){ put(true); });
    acts.appendChild(save); acts.appendChild(pub); if(u.publishedAt) acts.appendChild(make('span','fine','Published '+new Date(u.publishedAt).toLocaleDateString('en-ZA',{timeZone:ZONE,day:'numeric',month:'short'}))); form.appendChild(acts);
    c.appendChild(form); host.appendChild(c);
  }
  function openUpdatePage(month){
    fetch(API+'/board/update/html?month='+month,{headers:{Authorization:'Bearer '+token()}}).then(function(r){ return r.text(); }).then(function(html){ var w=window.open('','_blank'); if(!w){ fail(new Error('Allow pop-ups to open the page')); return; } w.document.open(); w.document.write(html); w.document.close(); }).catch(fail);
  }

  /* ---- Risks and decisions ---- */
  function renderRisks(host){
    clear(host); var r=data.risks||[], dec=data.decisions||[];
    var c=card('Risk register','What could hurt Churpay, how likely, how bad, and what is done about it. Review the open ones monthly.',{icon:'plus',label:'Add a risk',onClick:function(){ editRisk(null); }});
    var open=r.filter(function(x){ return x.status!=='CLOSED'; });
    c.appendChild(LockUI.kpis([
      {label:'Open risks',value:String(open.length),note:open.filter(function(x){ return x.likelihood*x.impact>=15; }).length+' high (likelihood × impact ≥ 15)',tone:open.some(function(x){ return x.likelihood*x.impact>=20; })?'bad':''},
      {label:'Watching',value:String(r.filter(function(x){ return x.status==='WATCH'; }).length),note:'low now, could grow'},
      {label:'Closed',value:String(r.filter(function(x){ return x.status==='CLOSED'; }).length),note:'dealt with'}
    ],'three'));
    tableInto(c,[
      {label:'Risk',render:function(x){ var w=make('div'); w.appendChild(make('strong','',x.title)); if(x.detail) w.appendChild(make('small','',x.detail)); return w; }},
      {label:'Owner',render:function(x){ return x.owner||'–'; }},
      {label:'Score',align:'right',render:function(x){ var s=x.likelihood*x.impact; return make('em','stw '+(s>=15?'late':s>=8?'wait':'ok'),s+' · L'+x.likelihood+' × I'+x.impact); }},
      {label:'Mitigation',render:function(x){ return x.mitigation||'–'; }},
      {label:'Status',render:function(x){ return make('em','stw '+(x.status==='CLOSED'?'off':x.status==='WATCH'?'wait':'late'),x.status==='CLOSED'?'Closed':x.status==='WATCH'?'Watching':'Open'); }},
      {label:'Actions',render:function(x){ var w=make('div','sales-crm-row-btns'); var e=btn('Edit','pencil'); e.addEventListener('click',function(){ editRisk(x); }); w.appendChild(e); return w; }}
    ], r, 'No risks recorded.', 'Risk register');
    host.appendChild(c);
    var d=card('Decision log','The calls you made and why, so the reasoning survives the month. Investors and a future board read this.',{icon:'plus',label:'Record a decision',onClick:function(){ addDecision(); }});
    LockUI.list(d, dec, function(x){ return {illo:'ob-cert',title:x.decision,meta:x.decidedOn+(x.owner?' · '+x.owner:'')+(x.why?' · '+x.why:'')+(x.revisitOn?' · revisit '+x.revisitOn:''),kind:'ok',word:'Logged'}; }, 'No decisions logged yet. Start with the ones from this week.');
    host.appendChild(d);
  }
  function editRisk(x){
    C().formPanel({title:x?'Edit risk':'Add a risk',detail:'Likelihood and impact from 1 (low) to 5 (high).',mode:'Owner only',submitText:x?'Save':'Add risk',fields:[
      {key:'title',label:'Risk',value:x?x.title:'',required:true},
      {key:'detail',label:'What it is',value:x?x.detail||'':'',type:'textarea'},
      {key:'owner',label:'Owner',value:x?x.owner||'':'Founder'},
      {key:'likelihood',label:'Likelihood (1–5)',type:'select',value:String(x?x.likelihood:3),options:['1','2','3','4','5'].map(function(v){ return {value:v,label:v}; })},
      {key:'impact',label:'Impact (1–5)',type:'select',value:String(x?x.impact:3),options:['1','2','3','4','5'].map(function(v){ return {value:v,label:v}; })},
      {key:'mitigation',label:'What is done about it',value:x?x.mitigation||'':'',type:'textarea'},
      {key:'status',label:'Status',type:'select',value:x?x.status:'OPEN',options:[{value:'OPEN',label:'Open'},{value:'WATCH',label:'Watching'},{value:'CLOSED',label:'Closed'}]},
      {key:'reviewOn',label:'Review on',value:x?x.reviewOn||'':'',inputType:'date'}
    ]}).then(function(v){ if(!v) return; return request(x?'/board/risks/'+x.id:'/board/risks',{method:x?'PATCH':'POST',body:v}).then(function(){ C().toast('Saved'); return load(); }); }).catch(fail);
  }
  function addDecision(){
    C().formPanel({title:'Record a decision',detail:'One line for the decision, a line for why.',mode:'Owner only',submitText:'Log it',fields:[
      {key:'decision',label:'Decision',value:'',required:true},
      {key:'why',label:'Why',value:'',type:'textarea'},
      {key:'owner',label:'Who owns it',value:'Founder'},
      {key:'decidedOn',label:'Decided on',value:new Date().toISOString().slice(0,10),inputType:'date'},
      {key:'revisitOn',label:'Revisit on (optional)',value:'',inputType:'date'}
    ]}).then(function(v){ if(!v) return; return request('/board/decisions',{method:'POST',body:v}).then(function(){ C().toast('Logged'); return load(); }); }).catch(fail);
  }

  /* ---- mount ---- */
  function goPill(label){ var bar=document.querySelector('.panel[data-panel="board"] .section-tabs'); if(!bar) return; var b=Array.prototype.slice.call(bar.querySelectorAll('button')).filter(function(x){ return (x.querySelector('.qa-label')||x).textContent.trim()===label; })[0]; if(b) b.click(); }
  function renderAll(){
    if(hosts.scorecard) renderScorecard(hosts.scorecard);
    if(hosts.cohorts) renderCohorts(hosts.cohorts);
    if(hosts.unit) renderUnit(hosts.unit);
    if(hosts.forecast) renderForecast(hosts.forecast);
    if(hosts.update) renderUpdate(hosts.update);
    if(hosts.risks) renderRisks(hosts.risks);
  }
  function load(){
    return Promise.all([
      request('/board/scorecard?months=12'), request('/board/cohorts'), request('/board/unit-economics'), request('/board/forecast'),
      request('/board/update'), request('/board/risks'), request('/board/decisions')
    ]).then(function(r){ data={scorecard:r[0],cohorts:r[1],unit:r[2],forecast:r[3],update:r[4],risks:r[5].risks,decisions:r[6].decisions}; renderAll(); }).catch(fail);
  }
  var mounted=false;
  function mount(map){ hosts=map||{}; if(mounted){ renderAll(); return; } mounted=true; Object.keys(hosts).forEach(function(k){ if(hosts[k]){ hosts[k].classList.add('sales-crm','section-page-generated','finance','lock'); if(!hosts[k].firstChild) hosts[k].appendChild(make('p','sub','Loading…')); } }); load(); }
  window.ChurpayBoard={mount:mount,reload:load};
})();
