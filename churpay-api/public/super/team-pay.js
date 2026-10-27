/* Team pay: Churpay's own payroll in the owner portal, Admin › Team pay (founder 2026-10-07: "paying my team, I can't
   use Sage Payroll, I need my team in my portal"). One run a month: each person's salary, and for reps the CRM
   commission and target bonus for the month before. PAYE and UIF come from the church payroll's calculator once
   Churpay is registered with SARS; until then they stay at R0 and the screen says so. Uses the CRM's request, forms
   and toast (sales-crm.js), so it looks and behaves like the CRM. */
(function(){
  // "Sales rep" only for a Sales login, and never twice (founder 2026-10-21: the CEO, linked to the CRM for his own
  // churches, was shown as a sales rep; a rep titled "Sales rep" read "Sales rep · Sales rep")
  function roleLine(title,who){ var t=String(title||'').trim(); var rep=who&&who.repEmail&&String(who.repRole||'').toUpperCase()==='SALES'&&!/sales rep/i.test(t); return [t,rep?'Sales rep':''].filter(Boolean).join(' · '); }
  'use strict';
  var ZONE='Africa/Johannesburg';
  function C(){ return window.SalesCrm; }
  function make(tag, cls, text){ var n=document.createElement(tag); if(cls) n.className=cls; if(typeof text!=='undefined'&&text!==null) n.textContent=String(text); return n; }
  function icon(name){ var i=make('i','ti ti-'+name); i.setAttribute('aria-hidden','true'); return i; }
  function clear(node){ while(node&&node.firstChild) node.removeChild(node.firstChild); }
  function btn(label, iconName, cls){ var b=make('button','btn '+(cls||'ghost')); b.type='button'; if(iconName) b.appendChild(icon(iconName)); b.appendChild(document.createTextNode((iconName?' ':'')+label));
    // the HR person prepares the run; approving, paying, reopening and the employer details stay the owner's (2026-10-08)
    if(window.CHURPAY_PAY_HR&&/^(Approve |Mark paid|Reopen|Delete draft|Employer and SARS)/.test(label)) b.hidden=true;
    return b; }
  function rands(cents){ var n=Math.round(Number(cents||0))/100; var whole=Math.floor(Math.abs(n)).toString().replace(/\B(?=(\d{3})+(?!\d))/g,' '); var c=Math.round((Math.abs(n)%1)*100); return (n<0?'-':'')+'R '+whole+(c?','+String(c).padStart(2,'0'):''); }
  function monthLabel(ym){ var d=new Date(ym+'-01T12:00:00'); return isNaN(d)?ym:d.toLocaleDateString('en-ZA',{month:'long',year:'numeric'}); }
  function day(v){ if(!v) return ''; var d=new Date(String(v).length===10?v+'T12:00:00':v); return isNaN(d)?'':d.toLocaleDateString('en-ZA',{timeZone:ZONE,day:'numeric',month:'short',year:'numeric'}); }
  function esc(v){ return String(v==null?'':v).replace(/[&<>"]/g,function(c){ return {'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;'}[c]; }); }
  // money as South Africans type it, the same reader as the admin portal's readMoney: "1 500,50" is R1 500,50
  function readMoney(value){
    var raw=String(value==null?'':value).replace(/[R\s ']/gi,''); if(!raw) return 0;
    if(!/^[\d.,]+$/.test(raw)) return NaN;
    var lastComma=raw.lastIndexOf(','), lastDot=raw.lastIndexOf('.'), dec=-1;
    if(lastComma>=0&&lastDot>=0) dec=Math.max(lastComma,lastDot);
    else if(lastComma>=0||lastDot>=0){ var at=Math.max(lastComma,lastDot), sep=raw.charAt(at); var count=raw.split(sep).length-1, after=raw.length-at-1; dec=(count===1&&after!==3)?at:-1; }
    var whole=dec>=0?raw.slice(0,dec):raw, cents=dec>=0?raw.slice(dec+1):'';
    var n=Number(whole.replace(/[.,]/g,'')+(cents?'.'+cents.replace(/[.,]/g,''):''));
    return isFinite(n)?n:NaN;
  }
  function toCents(text){ var n=readMoney(text); return isFinite(n)&&n>=0?Math.round(n*100):NaN; }
  function moneyText(cents){ return cents?(Math.round(cents)/100).toFixed(2).replace('.',','):''; }
  function nextMonth(){ var d=new Date(); var y=d.getFullYear(), m=d.getMonth()+1; return y+'-'+String(m).padStart(2,'0'); }
  var STATUS={DRAFT:['wait','Draft · not approved'],APPROVED:['new','Approved · ready to pay'],PAID:['ok','Paid']};
  function chip(status){ var s=STATUS[status]||['off',status]; return make('em','stw '+s[0],s[1]); }

  // mount(host) puts everything on one page; mount({team, pay}) splits it over the HR tab's two pills (founder
  // 2026-10-07: "team pay should be moved out of admin to HR, that is where the team of the company will be")
  function mount(target){
    var state={data:null,run:null};
    var split=!(target instanceof Element), teamHost=split?target.team:target, payHost=split?target.pay:target;
    [teamHost,payHost].forEach(function(h){ clear(h); h.classList.add('sales-crm','section-page-generated','team-pay','lock'); });
    function pageHead(title, subText, buttons){ if(window.LockUI) return LockUI.head(title, subText, buttons); var hd=make('div','page-head'); var t=make('div'); t.appendChild(make('h3','',title)); t.appendChild(make('p','',subText)); hd.appendChild(t); var a=make('div','page-head-actions'); buttons.forEach(function(b){ a.appendChild(b); }); hd.appendChild(a); return hd; }
    var empBtn=btn('Employer and SARS','building'); var addBtn=btn('Add team member','user-plus'+(split?'':''),split?'primary':'ghost'); addBtn.setAttribute('data-tp','add'); var runBtn=btn('Start a pay run','calendar-plus','primary');
    var sarsNote=make('p','team-pay-note'); sarsNote.hidden=true;
    var runCard=make('section','card sunset lock-card team-pay-run'); runCard.setAttribute('data-sunset-record','1');
    var teamCard=make('section','card sunset lock-card'); teamCard.setAttribute('data-sunset-record','1');
    var pastCard=make('section','card sunset lock-card'); pastCard.setAttribute('data-sunset-record','1');
    var blocks=make('div');
    if(split){
      teamHost.appendChild(pageHead('Team','Everyone Churpay pays: role, salary, SARS details and bank account',[addBtn]));
      teamHost.appendChild(blocks); teamHost.appendChild(teamCard);
      payHost.appendChild(pageHead('Pay','Monthly pay runs: salaries, with reps’ CRM commission and bonus added',[empBtn,runBtn]));
      payHost.appendChild(sarsNote); payHost.appendChild(runCard); payHost.appendChild(pastCard);
    } else {
      payHost.appendChild(pageHead('Team pay','Your team’s monthly pay: salaries, with reps’ CRM commission and bonus added',[empBtn,addBtn,runBtn]));
      payHost.appendChild(sarsNote); payHost.appendChild(runCard); payHost.appendChild(teamCard); payHost.appendChild(pastCard);
    }

    function fail(err){ C().toast((err&&err.message)||'Something went wrong'); }
    function load(openRunId){
      return C().request('/team-pay').then(function(d){
        state.data=d; renderSars(); renderTeam(); renderPast();
        var id=openRunId||(state.run&&state.run.id)||(d.runs[0]&&d.runs[0].id);
        if(id) return openRun(id); state.run=null; renderRun();
      }).catch(fail);
    }
    function openRun(id){ return C().request('/team-pay/runs/'+id).then(function(r){ state.run=r.run; renderRun(); renderPast(); renderBlocks(); }).catch(fail); }
    function act(path, opts, done){ return C().request(path,opts||{method:'POST'}).then(function(r){ if(r&&r.run){ state.run=r.run; } if(done) C().toast(done); return load(r&&r.run?r.run.id:null); }).catch(fail); }

    function renderSars(){
      var s=state.data.settings; clear(sarsNote); sarsNote.hidden=false;
      sarsNote.className='team-pay-note'+(s.sarsRegistered?' ok':'');
      sarsNote.appendChild(icon(s.sarsRegistered?'circle-check':'info-circle'));
      sarsNote.appendChild(document.createTextNode(s.sarsRegistered
        ? ' PAYE and UIF are worked out on every payslip'+(s.sdlEnabled?', with SDL':'')+' (PAYE ref '+(s.payeReference||'not added')+').'
        : ' SARS deductions are off: Churpay is not registered as an employer yet, so PAYE and UIF stay at R0. Once you register, add the reference numbers under Employer and SARS and they switch on.'));
      // the payslip header needs these (founder 2026-10-14: 'churpay address and contact details wont show on payslip')
      if(!s.employerAddress||!(s.employerEmail||s.employerPhone)){ sarsNote.appendChild(document.createElement('br')); sarsNote.appendChild(document.createTextNode(' Add Churpay’s '+[!s.employerAddress?'address':'',!(s.employerEmail||s.employerPhone)?'payroll email or phone':''].filter(Boolean).join(' and ')+' under Employer and SARS: they print at the top of every payslip.')); }
    }

    function renderRun(){
      clear(runCard); var run=state.run;
      if(!run){ runCard.appendChild(make('h3','','No pay runs yet')); runCard.appendChild(make('p','sub','Add your team, then start '+monthLabel(nextMonth().slice(0,7))+'’s pay run.')); return; }
      var top=make('div','team-pay-top'); var t=make('div'); t.appendChild(make('h3','',monthLabel(run.month)+' pay run'));
      t.appendChild(make('p','sub','Pay day '+day(run.payDate)+' · reps’ commission and bonus for '+monthLabel(run.commissionMonth)+(run.sarsApplied?'':' · no SARS deductions')));
      top.appendChild(t); top.appendChild(chip(run.status)); runCard.appendChild(top);
      var figs=make('div','team-pay-figs'); [['Gross pay',run.totals.grossCents],['PAYE',run.totals.payeCents],['UIF (staff + Churpay)',run.totals.uifCents],['Net to pay',run.totals.netCents]].forEach(function(f){ var d=make('div'); d.appendChild(make('span','',f[0])); d.appendChild(make('b','num',rands(f[1]))); figs.appendChild(d); });
      runCard.appendChild(figs);
      var draft=run.status==='DRAFT';
      var cols=[
        {label:'Team member',render:function(i){ var w=make('div','sales-crm-cell'); w.appendChild(make('strong','',i.employeeName)); var subl=roleLine(i.roleTitle,i); if(subl) w.appendChild(make('span','sales-crm-line muted',subl)); return w; }},
        {label:'Salary',align:'right',render:function(i){ return rands(i.salaryCents); }},
        {label:'Commission',align:'right',render:function(i){ if(!i.repEmail) return '–'; var w=make('div','team-pay-cm'); w.appendChild(make('span','',rands(i.commissionCents))); w.appendChild(make('small','',i.commissionNote||(i.commissionChurches+' church'+(i.commissionChurches===1?'':'es')))); return w; }},
        {label:'Bonus and kit',align:'right',render:function(i){ var v=Number(i.bonusCents)+Number(i.kitCents); return v?rands(v):'–'; }},
        {label:'Other',align:'right',render:function(i){ var p=Number(i.otherEarningsCents), m=Number(i.otherDeductionsCents), r=Number(i.reimbursementCents||0), o=Number(i.overtimeCents||0); if(!p&&!m&&!r&&!o) return '–'; var w=document.createElement('span'); w.textContent=[o?'overtime '+rands(o):'',p?'+'+rands(p):'',m?'−'+rands(m):'',r?'claims '+rands(r):''].filter(Boolean).join(' '); if(i.overtimeNote) w.title=i.overtimeNote; return w; }},
        {label:'PAYE',align:'right',render:function(i){ return rands(i.payeCents); }},
        {label:'UIF',align:'right',render:function(i){ return rands(i.uifEmployeeCents); }},
        {label:'Net pay',align:'right',status:false,render:function(i){ return make('strong','num',rands(i.netCents)); }},
        {label:'Actions',render:function(i){ var w=make('div','sales-crm-row-btns'); var ps=btn('Payslip','file-text'); ps.addEventListener('click',function(){ printSlips([i]); }); w.appendChild(ps);
          if(run.items.length){ var me=btn(i.payslipEmailedAt?'Emailed '+day(i.payslipEmailedAt):'Email','mail'); me.title=i.payslipEmailedTo?'Sent to '+i.payslipEmailedTo+'. Send again':'Email this payslip'; me.addEventListener('click',function(){ emailSlips(run,[i]); }); w.appendChild(me); }
          if(draft){ var ad=btn('Adjust','adjustments'); ad.addEventListener('click',function(){ adjust(i); }); w.appendChild(ad); } return w; }}
      ];
      var tbl=make('div','beta-table-host'); runCard.appendChild(tbl);
      if(window.BetaTables) BetaTables.renderInto(tbl, cols, run.items, 'Nobody to pay: add your team, then refresh the run.', {ariaLabel:'Pay run', noPaging:true});
      var bar=make('div','team-pay-actions');
      if(draft){ var rf=btn('Refresh from team and CRM','refresh'); rf.addEventListener('click',function(){ act('/team-pay/runs/'+run.id+'/refresh',null,'Updated'); }); bar.appendChild(rf);
        var ap=btn('Approve '+monthLabel(run.month).split(' ')[0],'check','primary'); ap.addEventListener('click',function(){ confirmStep('Approve this pay run?','Net '+rands(run.totals.netCents)+' to '+run.items.length+' people. You can reopen it until it is marked paid.','Approve').then(function(ok){ if(ok) act('/team-pay/runs/'+run.id+'/approve',null,'Approved'); }); }); bar.appendChild(ap);
        var del=btn('Delete draft','trash'); del.addEventListener('click',function(){ confirmStep('Delete this draft?','The '+monthLabel(run.month)+' run goes; your team list stays.','Delete',true).then(function(ok){ if(ok) C().request('/team-pay/runs/'+run.id,{method:'DELETE'}).then(function(){ state.run=null; C().toast('Draft deleted'); load(); }).catch(fail); }); }); bar.appendChild(del); }
      if(run.status==='APPROVED'){ var bk=btn('Bank upload file','file-spreadsheet','primary'); bk.addEventListener('click',function(){ bankFile(run); }); bar.appendChild(bk);
        var pd=btn('Mark paid','circle-check'); pd.addEventListener('click',function(){ confirmStep('Mark '+monthLabel(run.month)+' paid?','Do this once the money has left the bank. Reps’ '+monthLabel(run.commissionMonth)+' commission is marked paid in the CRM too, so it is never paid twice.','Mark paid').then(function(ok){ if(ok) act('/team-pay/runs/'+run.id+'/paid',null,'Marked paid'); }); }); bar.appendChild(pd);
        var ro=btn('Reopen','arrow-back-up'); ro.addEventListener('click',function(){ act('/team-pay/runs/'+run.id+'/reopen',null,'Reopened'); }); bar.appendChild(ro); }
      if(run.status==='PAID'){ var bk2=btn('Bank upload file','file-spreadsheet'); bk2.addEventListener('click',function(){ bankFile(run); }); bar.appendChild(bk2); }
      if(run.items.length){ var all=btn('All payslips','printer'); all.addEventListener('click',function(){ printSlips(run.items); }); bar.appendChild(all); }
      if(run.items.length){ var ea=btn('Email all payslips','mail'); ea.addEventListener('click',function(){ emailSlips(run, run.items); }); bar.appendChild(ea); }
      var emp=btn('EMP201 for SARS','receipt-tax'); emp.addEventListener('click',function(){ emp201(run); }); bar.appendChild(emp);
      runCard.appendChild(bar);
    }

    // the lock's three blocks above the list: the team in numbers, this month's pay, and what HR is waiting for
    function renderBlocks(){
      if(!split||!state.data) return; clear(blocks); var list=state.data.employees||[]; var active=list.filter(function(e){ return e.status==='ACTIVE'; }); var s=state.data.settings||{};
      var grid=LockUI.grid();
      var tc=LockUI.card('Your team','Everyone on the payroll',{label:'Pay',onClick:function(){ LockUI.go('hr','Pay'); }});
      tc.appendChild(LockUI.big(String(active.length),active.length===1?'person on the payroll':'people on the payroll'));
      var owners=state.data.owners||[]; var reps=active.filter(function(e){ return e.repEmail&&owners.indexOf(String(e.repEmail).toLowerCase())<0; }).length; var salaries=active.reduce(function(t,e){ return t+Number(e.baseSalaryCents||0); },0);
      tc.appendChild(LockUI.kpis([{label:'Salaries a month',value:rands(salaries)},{label:'Sales reps',value:String(reps)}],'half'));
      var noBank=active.filter(function(e){ return !(e.bankAccountNumber&&e.bankBranchCode); }), noPay=active.filter(function(e){ return !Number(e.baseSalaryCents)&&!e.repEmail; });
      var tr=LockUI.rows();
      if(noBank.length) tr.appendChild(LockUI.row({illo:'ob-bank',title:noBank.length+' without bank details',meta:noBank.map(function(e){ return e.fullName.split(' ')[0]; }).join(', ')+' · needed for the bank upload file',kind:'late',word:'Needs you'}));
      if(noPay.length) tr.appendChild(LockUI.row({illo:'ob-coins',title:noPay.length+' without a salary',meta:noPay.map(function(e){ return e.fullName.split(' ')[0]; }).join(', '),kind:'wait',word:'Set salary'}));
      if(!noBank.length&&!noPay.length) tr.appendChild(LockUI.row({illo:'ob-cert',title:'Everyone is set up',meta:'Salary, SARS details and bank account on file',kind:'ok',word:'Complete'}));
      tc.appendChild(tr); grid.appendChild(tc);
      var run=state.run; var pc=LockUI.card('Pay',run?monthLabel(run.month)+' pay run':'Monthly pay runs',{label:'Pay',onClick:function(){ LockUI.go('hr','Pay'); }});
      pc.appendChild(LockUI.big(run?rands(run.totals.netCents):'—',run?'net to pay · '+run.items.length+' people':'no pay run yet'));
      var prow=LockUI.rows(); var st=run?(STATUS[run.status]||['off',run.status]):['off','Not started'];
      prow.appendChild(LockUI.row({illo:'ob-coins',title:run?monthLabel(run.month)+' run':'Start a pay run',meta:run?'pay day '+day(run.payDate)+' · commission for '+monthLabel(run.commissionMonth):'Salaries, with reps’ CRM commission and bonus added',kind:st[0],word:st[1],onClick:function(){ LockUI.go('hr','Pay'); }}));
      prow.appendChild(LockUI.row({illo:'ob-cal',title:'Pay day',meta:'The '+(s.payDay||25)+'th of every month',kind:'ok',word:'Set'}));
      prow.appendChild(LockUI.row({illo:'ob-statement',title:'SARS deductions',meta:s.sarsRegistered?'PAYE and UIF on every payslip'+(s.payeReference?' · PAYE '+s.payeReference:''):'Off until Churpay is registered as an employer',kind:s.sarsRegistered?'ok':'wait',word:s.sarsRegistered?'On':'Off'}));
      pc.appendChild(prow); grid.appendChild(pc);
      var hs=window.ChurpayHr&&window.ChurpayHr.summary?window.ChurpayHr.summary():null; var needs=[];
      if(hs){
        if(hs.claims) needs.push({illo:'ob-plate',title:hs.claims+' claim'+(hs.claims===1?'':'s')+' to approve',meta:'Money the team spent for Churpay',kind:'late',word:'Approve',onClick:function(){ LockUI.go('hr','Claims'); }});
        if(hs.leave) needs.push({illo:'ob-tent',title:hs.leave+' leave request'+(hs.leave===1?'':'s'),meta:'Waiting for your answer',kind:'late',word:'Answer',onClick:function(){ LockUI.go('hr','Leave'); }});
        hs.late.slice(0,2).forEach(function(d){ needs.push({illo:'ob-cal',title:d.title,meta:'was due '+day(d.dueOn),kind:'late',word:'Late',onClick:function(){ LockUI.go('hr','Deadlines'); }}); });
        hs.soon.slice(0,2).forEach(function(d){ needs.push({illo:'ob-cal',title:d.title,meta:'due '+day(d.dueOn),kind:'wait',word:'Due soon',onClick:function(){ LockUI.go('hr','Deadlines'); }}); });
        if(hs.repair) needs.push({illo:'ob-tools',title:hs.repair+' item'+(hs.repair===1?'':'s')+' in repair or lost',meta:'Equipment Churpay owns',kind:'wait',word:'Check',onClick:function(){ LockUI.go('hr','Equipment'); }});
      }
      var nc=LockUI.card('Needs you','Claims, leave and deadlines waiting',{label:'Deadlines',onClick:function(){ LockUI.go('hr','Deadlines'); }});
      nc.appendChild(LockUI.big(hs?String(needs.length):'…',needs.length===1?'thing waiting':'things waiting'));
      var nr=LockUI.rows(); if(needs.length) needs.slice(0,4).forEach(function(n){ nr.appendChild(LockUI.row(n)); }); else nr.appendChild(LockUI.row({illo:'ob-cert',title:hs?'Nothing waiting':'Loading…',meta:hs?'No claims, leave or deadlines need you today':'',kind:'ok',word:hs?'Clear':''}));
      nc.appendChild(nr); grid.appendChild(nc);
      blocks.appendChild(grid);
    }
    function renderTeam(){
      renderBlocks();
      clear(teamCard); var list=state.data.employees; var offices=state.data.offices||[];
      teamCard.appendChild(make('h3','','Your team')); teamCard.appendChild(make('div','sub',list.filter(function(e){ return e.status==='ACTIVE'; }).length+' on the payroll · sales reps join by themselves from the CRM, with their commission on their payslip; open Edit to set salary, SARS and bank details'));
      LockUI.list(teamCard, list, function(e){ var o=offices.filter(function(x){ return x.id===e.officeId; })[0]||offices[0];
        var acts=[{label:'Edit',icon:'pencil',onClick:function(){ editEmployee(e); }}];
        if(window.ChurpayHr){ acts.push({label:'Documents',icon:'folder',onClick:function(){ window.ChurpayHr.openDocuments(e); }});
          // a regular check-in, and the one step when someone leaves (2026-10-08)
          if(window.ChurpayHr.openReviews&&e.roleTitle!=='CEO') acts.push({label:'Reviews',icon:'messages',onClick:function(){ window.ChurpayHr.openReviews(e); }});
          if(window.ChurpayHr.offboard&&e.status==='ACTIVE'&&e.roleTitle!=='CEO') acts.push({label:'Leaving',icon:'door-exit',cls:'danger',onClick:function(){ window.ChurpayHr.offboard(e, function(){ load(); }); }}); }
        return {avatar:e.fullName,title:e.fullName,meta:[roleLine(e.roleTitle,e)||'—',o?o.name:'',e.bankName?e.bankName+' ····'+String(e.bankAccountNumber||'').slice(-4):'bank not added'].filter(Boolean).join(' · '),amount:Number(e.baseSalaryCents)>0?rands(e.baseSalaryCents)+' a month':(e.repEmail?'Commission only':'Set salary'),kind:e.status==='ACTIVE'?'ok':'off',word:e.status==='ACTIVE'?'On payroll':'Left',actions:acts}; }, 'Nobody yet. Add your first team member.');
    }
    function renderPast(){
      clear(pastCard); var runs=state.data?state.data.runs:[];
      pastCard.appendChild(make('h3','','Pay runs')); pastCard.appendChild(make('div','sub','Open a month to see its payslips'));
      LockUI.list(pastCard, runs, function(r){ var st=STATUS[r.status]||['off',r.status]; return {illo:'ob-coins',title:monthLabel(r.month),meta:r.people+' people · net '+rands(r.netCents),kind:st[0],word:st[1],cls:state.run&&state.run.id===r.id?'on':'',onClick:function(){ openRun(r.id); }}; }, 'None yet.');
    }
    function confirmStep(title, detail, label, danger){ return C().formPanel({title:title,detail:detail,mode:'Team pay',submitText:label,danger:!!danger,fields:[]}).then(function(v){ return !!v; }); }

    function employeeFields(e){
      e=e||{}; var reps=(state.data&&state.data.reps)||[];
      return [
        {key:'fullName',label:'Full name',required:true,value:e.fullName||''},
        {key:'roleTitle',label:'Role',value:e.roleTitle||'',placeholder:'Sales rep · Gauteng'},
        {key:'repEmail',label:'Sales rep in the CRM',type:'select',value:e.repEmail||'',options:[{value:'',label:'Not a sales rep'}].concat(reps.map(function(r){ return {value:r.email,label:r.fullName+' · '+r.email}; })),help:'Their CRM commission and target bonus are added to their payslip.'},
        {key:'baseSalary',label:'Salary a month (R)',inputmode:'decimal',value:moneyText(e.baseSalaryCents),placeholder:'8 000,00',help:'Before tax. Leave empty for commission only.'},
        {key:'email',label:'Email',type:'email',value:e.email||''},
        {key:'phone',label:'Phone',type:'tel',value:e.phone||''},
        {key:'address',label:'Home address',type:'textarea',rows:2,value:e.address||'',placeholder:'Street, suburb, city, postal code',help:'Printed on their payslip'},
        {key:'officeId',label:'Office',type:'select',value:e.officeId||'',options:((state.data&&state.data.offices)||[]).map(function(o){ return {value:o.id,label:o.name}; })},
        {key:'annualLeaveDays',label:'Annual leave days a year',type:'number',value:e.annualLeaveDays==null?15:e.annualLeaveDays,help:'At least 15 working days (Basic Conditions of Employment Act)'},
        {type:'section',label:'For SARS',help:'Used for PAYE once Churpay is registered.'},
        {key:'idNumber',label:'SA ID number',value:e.idNumber||''},
        {key:'dateOfBirth',label:'Date of birth',type:'date',value:e.dateOfBirth?String(e.dateOfBirth).slice(0,10):''},
        {key:'taxNumber',label:'Income tax number',value:e.taxNumber||''},
        {key:'medicalDependants',label:'People on their medical aid (incl. them)',type:'number',value:e.medicalDependants||0},
        {type:'section',label:'Bank account',help:'Where their pay goes. Used in the bank upload file.'},
        {key:'bankName',label:'Bank',value:e.bankName||'',placeholder:'Capitec'},
        {key:'bankAccountHolder',label:'Account holder',value:e.bankAccountHolder||''},
        {key:'bankAccountNumber',label:'Account number',inputmode:'numeric',value:e.bankAccountNumber||''},
        {key:'bankBranchCode',label:'Branch code',inputmode:'numeric',value:e.bankBranchCode||''},
        {key:'bankAccountType',label:'Account type',type:'select',value:e.bankAccountType||'Savings',options:[{value:'Savings',label:'Savings'},{value:'Current',label:'Current / cheque'},{value:'Transmission',label:'Transmission'}]},
        {type:'section',label:'Dates'},
        {key:'startDate',label:'Started',type:'date',value:e.startDate?String(e.startDate).slice(0,10):''},
        {key:'endDate',label:'Last day (if they left)',type:'date',value:e.endDate?String(e.endDate).slice(0,10):''},
        {key:'status',label:'On the payroll',type:'select',value:e.status||'ACTIVE',options:[{value:'ACTIVE',label:'Yes'},{value:'LEFT',label:'No, they left'}]}
      ];
    }
    function employeeBody(v){ var c=toCents(v.baseSalary); if(!isFinite(c)) throw new Error('Write the salary as an amount, like 8 000,00'); var b={}; Object.keys(v).forEach(function(k){ b[k]=v[k]; }); delete b.baseSalary; b.baseSalaryCents=c; return b; }
    function editEmployee(e){
      C().formPanel({title:e?'Edit '+e.fullName:'Add team member',detail:'Churpay’s own team, paid from Team pay',mode:'Team pay',submitText:e?'Save changes':'Add',fields:employeeFields(e)}).then(function(v){ if(!v) return;
        var body; try{ body=employeeBody(v); }catch(err){ fail(err); return; }
        return C().request(e?'/team-pay/employees/'+e.id:'/team-pay/employees',{method:e?'PATCH':'POST',body:body}).then(function(r){ C().toast((e?'Saved':'Added')+(r&&r.draftsUpdated?'. The draft pay run is updated.':'')); return load(state.run&&state.run.id); });
      }).catch(fail);
    }
    function adjust(i){
      C().formPanel({title:'Adjust '+i.employeeName,detail:'Only this month. Salary, commission and bonus come from the team list and the CRM.',mode:'Team pay',submitText:'Save',fields:[
        {key:'otherEarnings',label:'Extra pay (R)',inputmode:'decimal',value:moneyText(i.otherEarningsCents),placeholder:'0,00',help:'Overtime, a once-off bonus, travel'},
        {key:'otherDeductions',label:'Deduct (R)',inputmode:'decimal',value:moneyText(i.otherDeductionsCents),placeholder:'0,00',help:'An advance being paid back, unpaid leave'},
        {key:'note',label:'Note on the payslip',type:'textarea',value:i.note||''}
      ]}).then(function(v){ if(!v) return; var plus=toCents(v.otherEarnings), minus=toCents(v.otherDeductions); if(!isFinite(plus)||!isFinite(minus)){ fail(new Error('Write amounts like 500,00')); return; }
        return act('/team-pay/items/'+i.id,{method:'PATCH',body:{otherEarningsCents:plus,otherDeductionsCents:minus,note:v.note}},'Saved');
      }).catch(fail);
    }
    function editEmployer(){
      var s=state.data.settings;
      C().formPanel({title:'Employer and SARS',detail:'Shown on every payslip',mode:'Team pay',submitText:'Save',fields:[
        {key:'employerName',label:'Employer name',required:true,value:s.employerName},
        {key:'employerAddress',label:'Address',type:'textarea',rows:2,value:s.employerAddress||'',placeholder:'Street, suburb, city, postal code'},
        {key:'employerEmail',label:'Payroll email',type:'email',value:s.employerEmail||'',placeholder:'payroll@churpay.com',help:'Printed on every payslip for questions about pay'},
        {key:'employerPhone',label:'Phone',value:s.employerPhone||''},
        {key:'registrationNumber',label:'Company registration number',value:s.registrationNumber||'',help:'From Company › CIPC registration unless you type another'},
        {key:'payDay',label:'Pay day (day of the month)',type:'number',value:s.payDay},
        {type:'section',label:'SARS',help:'Switch on once Churpay has its PAYE reference (starts with 7). PAYE and UIF are then worked out on every new or refreshed run.'},
        {key:'sarsRegistered',label:'Registered with SARS as an employer',type:'select',value:s.sarsRegistered?'yes':'no',options:[{value:'no',label:'Not yet'},{value:'yes',label:'Yes'}]},
        {key:'payeReference',label:'PAYE reference',value:s.payeReference||'',placeholder:'7xxxxxxxxx'},
        {key:'uifReference',label:'UIF reference',value:s.uifReference||''},
        {key:'sdlReference',label:'SDL reference',value:s.sdlReference||''},
        {key:'sdlEnabled',label:'Pay SDL (only when the yearly payroll is over R500 000)',type:'select',value:s.sdlEnabled?'yes':'no',options:[{value:'no',label:'No'},{value:'yes',label:'Yes'}]}
      ]}).then(function(v){ if(!v) return;
        if(v.sarsRegistered==='yes'&&!v.payeReference){ fail(new Error('Add the PAYE reference before switching SARS on')); return; }
        return C().request('/team-pay/settings',{method:'PATCH',body:{employerName:v.employerName,employerAddress:v.employerAddress,employerEmail:v.employerEmail,employerPhone:v.employerPhone,registrationNumber:v.registrationNumber,payDay:Number(v.payDay)||25,sarsRegistered:v.sarsRegistered==='yes',payeReference:v.payeReference,uifReference:v.uifReference,sdlReference:v.sdlReference,sdlEnabled:v.sdlEnabled==='yes'}})
          .then(function(r){ C().toast('Saved'+(r&&r.draftsUpdated?'. The draft pay run is updated.':'')); return load(state.run&&state.run.id); });
      }).catch(fail);
    }
    function startRun(){
      var taken=(state.data.runs||[]).map(function(r){ return r.month; }); var m=nextMonth(); var d=new Date(); var cur=d.getFullYear()+'-'+String(d.getMonth()+1).padStart(2,'0');
      var opts=[]; for(var k=-2;k<=1;k++){ var x=new Date(d.getFullYear(), d.getMonth()+k, 1); var ym=x.getFullYear()+'-'+String(x.getMonth()+1).padStart(2,'0'); if(taken.indexOf(ym)<0) opts.push({value:ym,label:monthLabel(ym)}); }
      if(!opts.length){ fail(new Error('Every recent month already has a run')); return; }
      var pick=opts.some(function(o){ return o.value===cur; })?cur:opts[0].value;
      C().formPanel({title:'Start a pay run',detail:'Everyone on the payroll, with reps’ CRM commission and bonus for the month before',mode:'Team pay',submitText:'Start',fields:[
        {key:'month',label:'Month',type:'select',value:pick,options:opts}
      ]}).then(function(v){ if(!v) return; return C().request('/team-pay/runs',{method:'POST',body:{month:v.month}}).then(function(r){ state.run=r.run; C().toast('Pay run started'); return load(r.run.id); }); }).catch(fail);
    }

    // payslips are a PDF made on the server (founder 2026-10-14: 'payslip format is not professional and we want to send
    // them via email also'): the same file is shown here, downloaded, printed and attached to each person's email
    function payslipPath(run, items){ return '/team-pay/runs/'+run.id+'/payslips.pdf'+(items&&items.length&&items.length<run.items.length?'?items='+items.map(function(i){ return i.id; }).join(','):''); }
    function emailSlips(run, items){
      var names=items.map(function(i){ return i.employeeName; });
      var resent=items.some(function(i){ return i.payslipEmailedAt; });
      var draft=run.status==='DRAFT';
      // a draft's figures can still change, so its payslips go out only once it is approved: one step does both
      var title=draft?'Approve '+monthLabel(run.month)+' and email '+(items.length===1?names[0]+' their payslip?':items.length+' payslips?'):(items.length===1?'Email '+names[0]+' their payslip?':'Email '+items.length+' payslips?');
      var detail=(draft?'Payslips go out only once the run is approved, so nobody gets figures that may still change. This approves '+monthLabel(run.month)+' (net '+rands(run.totals.netCents)+' to '+run.items.length+' people; you can reopen it until it is marked paid), then sends. ':'')+
        (items.length===1?'It goes to the email on their team record':'Each person gets only their own payslip')+', as a PDF.'+(resent?' Some were emailed before; they get it again.':'');
      return confirmStep(title, detail, draft?'Approve and email':'Send').then(function(ok){
        if(!ok) return;
        var ready=draft?C().request('/team-pay/runs/'+run.id+'/approve',{method:'POST'}):Promise.resolve();
        return ready.then(function(){ return C().request('/team-pay/runs/'+run.id+'/email-payslips',{method:'POST',body:{itemIds:items.map(function(i){ return i.id; })}}); }).then(function(r){
          state.run=r.run; load(r.run.id);
          var msg=(r.sent.length?r.sent.length+' payslip'+(r.sent.length===1?'':'s')+' emailed':'Nothing was sent');
          if(r.skipped&&r.skipped.length) msg+=' · not sent: '+r.skipped.map(function(x){ return x.name+' ('+x.reason+')'; }).join(', ');
          C().toast(msg);
        });
      }).catch(fail);
    }
    // the PDF in a viewer inside the portal (a pop-up blocker cannot stop it), with Download, Print and Email
    function printSlips(items){
      var run=state.run;
      var backdrop=make('div','beta-modal-backdrop beta-form-backdrop open sales-crm-modal-backdrop'); backdrop.style.zIndex='1200';
      var panel=make('div','beta-modal beta-form-modal sales-crm-modal team-pay-viewer'); panel.setAttribute('role','dialog'); panel.setAttribute('aria-modal','true'); panel.setAttribute('aria-label','Payslips');
      var headEl=make('div','beta-form-modal__head'); var tw=make('div'); tw.appendChild(make('h3','',items.length===1?'Payslip · '+items[0].employeeName:'Payslips · '+items.length+' people')); tw.appendChild(make('p','',monthLabel(run.month)+(items.length===1&&items[0].payslipEmailedAt?' · emailed '+day(items[0].payslipEmailedAt):''))); headEl.appendChild(tw);
      var hb=make('div','sales-crm-modal-actions');
      var dl=btn('Download','download'); var pr=btn('Print','printer'); var em=btn(items.length===1?'Email it':'Email them','mail','primary');
      var x=make('button','beta-form-modal__close'); x.type='button'; x.setAttribute('aria-label','Close'); x.appendChild(icon('x'));
      hb.appendChild(dl); hb.appendChild(pr); if(em) hb.appendChild(em); hb.appendChild(x); headEl.appendChild(hb);
      var frame=make('iframe','team-pay-frame'); frame.setAttribute('title','Payslip');
      var url=null;
      panel.appendChild(headEl); panel.appendChild(frame); backdrop.appendChild(panel); document.body.appendChild(backdrop); document.body.classList.add('beta-form-modal-open');
      C().fileBlob(payslipPath(run, items)).then(function(blob){ url=URL.createObjectURL(blob); frame.src=url; }).catch(function(err){ fail(err); close(); });
      function close(){ backdrop.remove(); document.removeEventListener('keydown',onKey,true); if(url) window.setTimeout(function(){ URL.revokeObjectURL(url); },2000); if(!document.querySelector('.sales-crm-modal-backdrop')) document.body.classList.remove('beta-form-modal-open'); }
      function onKey(ev){ if(ev.key==='Escape'){ ev.preventDefault(); close(); } }
      document.addEventListener('keydown',onKey,true); x.addEventListener('click',close);
      dl.addEventListener('click',function(){ if(!url) return; var a=make('a'); a.href=url; a.download=items.length===1?('Payslip-'+run.month+'-'+String(items[0].employeeName||'').replace(/[^A-Za-z0-9]+/g,'-')+'.pdf'):('Payslips-'+run.month+'.pdf'); document.body.appendChild(a); a.click(); a.remove(); });
      pr.addEventListener('click',function(){ try{ frame.contentWindow.focus(); frame.contentWindow.print(); }catch(_e){ C().toast('Use Download, then print the PDF'); } });
      if(em) em.addEventListener('click',function(){ close(); emailSlips(run, items); });
      dl.focus();
    }
    // a CSV most South African banks' bulk-payment import reads; check the columns against your bank once
    function bankFile(run){
      var byId={}; (state.data.employees||[]).forEach(function(e){ byId[e.id]=e; });
      var missing=run.items.filter(function(i){ var e=byId[i.employeeId]||{}; return Number(i.netCents)>0&&!(e.bankAccountNumber&&e.bankBranchCode); });
      if(missing.length){ fail(new Error('Add bank details for '+missing.map(function(i){ return i.employeeName; }).join(', ')+' first')); return; }
      var q=function(v){ return '"'+String(v==null?'':v).replace(/"/g,'""')+'"'; };
      var ref='Churpay pay '+monthLabel(run.month);
      var lines=[['Name','Bank','Branch code','Account number','Account type','Amount','Reference'].map(q).join(',')];
      run.items.filter(function(i){ return Number(i.netCents)>0; }).forEach(function(i){ var e=byId[i.employeeId]||{}; lines.push([e.bankAccountHolder||i.employeeName,e.bankName,e.bankBranchCode,e.bankAccountNumber,e.bankAccountType||'Savings',(Number(i.netCents)/100).toFixed(2),ref.slice(0,20)].map(q).join(',')); });
      var blob=new Blob([lines.join('\r\n')+'\r\n'],{type:'text/csv'}); var a=make('a'); a.href=URL.createObjectURL(blob); a.download='churpay-pay-'+run.month+'.csv'; document.body.appendChild(a); a.click(); window.setTimeout(function(){ URL.revokeObjectURL(a.href); a.remove(); },1000);
      C().toast('Bank file saved: upload it in your bank’s bulk payments');
    }
    function emp201(run){
      var p=C().formPanel; var s=state.data.settings; var t=run.totals; var d=new Date(run.month+'-01T12:00:00'); d.setMonth(d.getMonth()+1); d.setDate(7);
      var detail=run.sarsApplied
        ? 'PAYE '+rands(t.payeCents)+' · UIF '+rands(t.uifCents)+(t.sdlCents?' · SDL '+rands(t.sdlCents):'')+' · total '+rands(t.payeCents+t.uifCents+t.sdlCents)+'. Submit and pay on SARS eFiling by '+day(d.toISOString().slice(0,10))+(s.payeReference?' (PAYE ref '+s.payeReference+')':'')+'.'
        : 'Nothing to declare for '+monthLabel(run.month)+': Churpay was not registered with SARS as an employer, so no PAYE or UIF was deducted.';
      p({title:'EMP201 · '+monthLabel(run.month),detail:detail,mode:'SARS',submitText:'Done',fields:[]});
    }

    empBtn.addEventListener('click',editEmployer);
    addBtn.addEventListener('click',function(){ editEmployee(null); });
    runBtn.addEventListener('click',startRun);
    window.TeamPayView={rerender:renderBlocks};
    load();
    return {reload:load};
  }

  window.TeamPay={mount:mount};
})();
