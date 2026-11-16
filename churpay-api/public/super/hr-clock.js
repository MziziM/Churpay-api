/* Clock in and hours (founder 2026-10-19: 'can you clock in system for sales rep and if the work extra hours we able to
   tell'). Three parts, all in the lock's look (LockUI):
   - card(host): the rep's Today clock at the top of their pipeline: Clock in, Clock out, and a nudge when they logged a
     call before clocking in
   - mine(host): the rep's Hours tab: their week, extra hours asked for, time off owed
   - owner(host): HR › Hours: every person's week, requests to approve, and fixing a forgotten clock-out
   GET /api/super/hr/clock (own), GET /api/super/hr/hours (owner). */
(function(){
  'use strict';
  var API='/api/super', TOKEN_KEY='churpay.super.token', ZONE='Africa/Johannesburg';
  function C(){ return window.SalesCrm; }
  function L(){ return window.LockUI; }
  function make(tag, cls, text){ var n=document.createElement(tag); if(cls) n.className=cls; if(typeof text!=='undefined'&&text!==null) n.textContent=String(text); return n; }
  function icon(name){ var i=make('i','ti ti-'+name); i.setAttribute('aria-hidden','true'); return i; }
  function clear(node){ while(node&&node.firstChild) node.removeChild(node.firstChild); }
  function btn(label, iconName, cls){ var b=make('button','btn '+(cls||'ghost')); b.type='button'; if(iconName) b.appendChild(icon(iconName)); b.appendChild(document.createTextNode((iconName?' ':'')+label)); return b; }
  function request(path, opts){
    opts=opts||{}; var t=''; try{ t=localStorage.getItem(TOKEN_KEY)||''; }catch(_e){}
    var headers={Authorization:'Bearer '+t}; if(typeof opts.body!=='undefined') headers['Content-Type']='application/json';
    return fetch(API+path,{method:opts.method||'GET',headers:headers,credentials:'same-origin',body:typeof opts.body!=='undefined'?JSON.stringify(opts.body):undefined})
      .then(function(res){ return res.text().then(function(x){ var j=null; try{ j=x?JSON.parse(x):null; }catch(_e){} if(!res.ok) throw new Error((j&&j.error)||('HTTP '+res.status)); return j; }); });
  }
  function fail(err){ if(C()) C().toast((err&&err.message)||'Something went wrong'); }
  function hrs(min){ var m=Math.max(0,Math.round(Number(min)||0)); var h=Math.floor(m/60), r=m%60; return !h&&r?(r+' min'):r?(h+' h '+r+' min'):(h+' h'); }
  function dayLabel(d){ return new Date(d+'T12:00:00Z').toLocaleDateString('en-ZA',{weekday:'short',day:'numeric',month:'short',timeZone:'UTC'}); }
  function timeOf(v){ return v?new Date(v).toLocaleTimeString('en-ZA',{timeZone:ZONE,hour:'2-digit',minute:'2-digit',hour12:false}):''; }
  function today(){ var d=new Date(new Date().toLocaleString('en-US',{timeZone:ZONE})); return d.getFullYear()+'-'+String(d.getMonth()+1).padStart(2,'0')+'-'+String(d.getDate()).padStart(2,'0'); }
  function addDays(s,n){ var d=new Date(s+'T12:00:00Z'); d.setUTCDate(d.getUTCDate()+n); return d.toISOString().slice(0,10); }
  // South Africa has no daylight saving: a time typed in the form is +02:00
  function toLocalInput(iso){ if(!iso) return ''; var d=new Date(new Date(iso).getTime()+2*3600e3); return d.toISOString().slice(0,16); }
  function fromLocalInput(v){ return v?new Date(v+':00+02:00').toISOString():null; }
  var FLAG={NO_CLOCK_OUT:['late','No clock-out'],NOT_CLOCKED:['late','Not clocked in'],LATE:['wait','Late start'],SHORT:['wait','Short day'],UNAPPROVED_EXTRA:['wait','Extra not approved'],NOT_YET:['off','Not yet']};
  var REQ={REQUESTED:['wait','Waiting'],APPROVED:['ok','Approved'],DECLINED:['off','Declined']};
  function scheduleWords(s){ var names=['','Mon','Tue','Wed','Thu','Fri','Sat','Sun']; var days=(s.days||[]).slice().sort(); var run=days.length===5&&days[0]===1&&days[4]===5?'Mon–Fri':days.map(function(d){ return names[d]; }).join(', ');
    return run+' '+s.start+'–'+s.end+(s.lunch?(s.lunchStart?', lunch '+s.lunchStart+'–'+s.lunchEnd:' with a '+(s.lunch===60?'1-hour':s.lunch+'-minute')+' lunch'):''); }
  // where they are, at clock-in and clock-out only; a phone that says no still clocks in
  function where(){ return new Promise(function(resolve){ if(!navigator.geolocation){ resolve({}); return; } var done=false; var t=setTimeout(function(){ if(!done){ done=true; resolve({}); } },8000);
    navigator.geolocation.getCurrentPosition(function(p){ if(done) return; done=true; clearTimeout(t); resolve({lat:p.coords.latitude,lng:p.coords.longitude}); },function(){ if(done) return; done=true; clearTimeout(t); resolve({}); },{enableHighAccuracy:false,timeout:7000,maximumAge:120000}); }); }
  function dayMeta(d){
    if(d.leave) return 'On leave';
    if(d.holiday&&!d.workedMinutes) return d.holiday;
    if(d.swappedOff) return 'Day off for a Sunday worked';
    var bits=[];
    if(d.firstIn) bits.push(d.firstIn+' – '+(d.open?'now':(d.lastOut||'?')));
    if(d.workedMinutes) bits.push(hrs(d.workedMinutes)+(d.lunchMinutes?' after lunch':''));
    if(d.extraMinutes) bits.push(hrs(d.extraMinutes)+' extra'+(d.paidExtraMinutes?' ('+hrs(d.paidExtraMinutes)+' approved'+(d.payout==='TIME_OFF'?', time off':', paid at '+d.multiplier+'×')+')':''));
    if(!bits.length) bits.push(d.scheduled?'Working day':'Day off');
    if(d.swappedIn) bits.push('Sunday swapped in');
    if(d.holiday) bits.push(d.holiday);
    return bits.join(' · ');
  }
  function dayWord(d){ var f=(d.flags||[])[0]; if(f) return FLAG[f]||['wait',f]; if(d.leave) return ['off','Leave']; if(!d.scheduled&&!d.workedMinutes) return ['off','Off']; if(d.workedMinutes) return ['ok','OK']; return ['off','—']; }
  function weekNav(monday, onPick){
    var w=make('div','fin-actions'); var prev=btn('Earlier','chevron-left'); var cur=btn('This week'); var next=btn('Later','chevron-right');
    prev.addEventListener('click',function(){ onPick(addDays(monday,-7)); }); next.addEventListener('click',function(){ onPick(addDays(monday,7)); }); cur.addEventListener('click',function(){ onPick(null); });
    var label=make('b','',dayLabel(monday)+' – '+dayLabel(addDays(monday,6))); label.style.alignSelf='center';
    [prev,cur,next,label].forEach(function(n){ w.appendChild(n); }); return w;
  }
  function weekKpis(week, timeOff){
    var items=[{label:'Worked',value:hrs(week.workedMinutes)},{label:'Your hours',value:hrs(week.expectedMinutes)},{label:'Extra',value:hrs(week.extraMinutes),tone:week.extraMinutes>week.paidExtraMinutes?'wait':''}];
    if(timeOff) items.push({label:'Time off owed',value:hrs(Math.max(0,timeOff.balanceMinutes))});
    return L().kpis(items.map(function(i){ return {label:i.label,value:i.value,tone:i.tone}; }));
  }

  /* ---- the rep's Today clock ---------------------------------------------------------------------------------- */
  function card(host){
    if(!host||!L()) return;
    function paint(d){
      clear(host); if(!d||!d.employee){ host.hidden=true; return; } host.hidden=false;
      var t=d.week.days.filter(function(x){ return x.day===d.today; })[0]||{};
      var c=L().card('Today',scheduleWords(d.schedule)); var r=L().rows();
      var title, meta, act, word;
      if(d.open){ title='Clocked in since '+timeOf(d.open.in); meta=hrs(t.workedMinutes||0)+' today · your day ends '+d.schedule.end; act={label:'Clock out',icon:'logout',cls:'btn ghost',onClick:function(){ go('out'); }}; word=['ok','Working']; }
      else {
        title=t.workedMinutes?'Clocked out':'Not clocked in';
        meta=d.holiday?'Public holiday: '+d.holiday:(t.workedMinutes?hrs(t.workedMinutes)+' today':(t.scheduled?'Your day starts '+d.schedule.start:'Not a working day for you'));
        // a call logged before clocking in: say so, so the hours count
        if(!t.workedMinutes&&d.firstActivityToday) meta='You logged work at '+timeOf(d.firstActivityToday)+'. Clock in so your hours count.';
        act={label:'Clock in',icon:'login',cls:'btn primary',onClick:function(){ go('in'); }}; word=d.firstActivityToday&&!t.workedMinutes?['late','Not clocked in']:['off',t.workedMinutes?'Done':'Not in'];
      }
      r.appendChild(L().row({illo:'ob-clock',title:title,meta:meta,kind:word[0],word:word[1],actions:[act]}));
      c.appendChild(r); host.appendChild(c);
    }
    function go(which){
      return where().then(function(p){ return request('/hr/clock/'+which,{method:'POST',body:{lat:p.lat,lng:p.lng}}); })
        .then(function(){ C().toast(which==='in'?'Clocked in':'Clocked out'); return load(); }).catch(fail);
    }
    function load(){ return request('/hr/clock').then(paint).catch(function(){ host.hidden=true; }); }
    load(); return {reload:load};
  }

  /* ---- the rep's Hours tab -------------------------------------------------------------------------------------- */
  function mine(host){
    if(!host||!L()) return; host.classList.add('sales-crm','finance','hr','lock');
    var week=null;
    function load(){ return request('/hr/clock'+(week?'?week='+week:'')).then(paint).catch(fail); }
    function paint(d){
      clear(host);
      if(!d.employee){ host.appendChild(make('p','sub','You are not on Churpay’s team list yet. Ask the owner to add you in HR, then your hours open here.')); return; }
      var ask=btn('Ask for extra hours','clock-plus','primary'); ask.addEventListener('click',function(){ extraForm(); });
      var swap=btn('Swap a Sunday','calendar-repeat'); swap.addEventListener('click',function(){ swapForm(d); });
      var off=btn('Take time off','beach'); off.addEventListener('click',function(){ timeOffForm(d); });
      host.appendChild(L().head('My hours','Your hours: '+scheduleWords(d.schedule)+'. Extra time is paid or taken as time off once the owner approves it beforehand.',[ask,swap,off]));
      host.appendChild(weekNav(d.week.monday,function(m){ week=m; load(); }));
      host.appendChild(weekKpis(d.week,d.timeOff));
      var grid=L().grid('two');
      var days=L().card('The week','Clock in when you start, clock out when you finish, also on a visit day');
      L().list(days,d.week.days,function(x){ var w=dayWord(x); return {illo:x.scheduled||x.holiday?'ob-cal':'ob-more',title:dayLabel(x.day),meta:dayMeta(x),kind:w[0],word:w[1]}; });
      grid.appendChild(days);
      var reqs=L().card('Extra hours and Sunday swaps','Ask beforehand; the owner approves or declines');
      L().list(reqs,d.requests,function(x){ var st=REQ[x.status]||['off',x.status];
        var title=x.kind==='SUNDAY_SWAP'?'Work '+dayLabel(x.workDate)+', off '+dayLabel(x.offDate):hrs(x.minutes)+' extra on '+dayLabel(x.workDate);
        var meta=[x.reason,x.kind==='EXTRA'?(x.payout==='TIME_OFF'?'as time off':'paid'):'',x.declineReason?'Why not: '+x.declineReason:'',x.paidRunId?'paid':''].filter(Boolean).join(' · ');
        return {illo:x.kind==='SUNDAY_SWAP'?'ob-church':'ob-coins',title:title,meta:meta,kind:st[0],word:st[1]}; },'Nothing asked yet');
      grid.appendChild(reqs); host.appendChild(grid);
    }
    function extraForm(){
      C().formPanel({title:'Ask for extra hours',detail:'Ask before you work them. Paid at 1.5× your hourly rate (2× on a Sunday or public holiday), or taken later as time off.',mode:'Hours',submitText:'Send',fields:[
        {key:'workDate',label:'Which day',type:'date',required:true,value:today()},
        {key:'hours',label:'How many extra hours',inputmode:'decimal',required:true,placeholder:'2,5'},
        {key:'payout',label:'Paid or time off',type:'select',value:'PAY',options:[{value:'PAY',label:'Paid with my salary'},{value:'TIME_OFF',label:'Time off later'}]},
        {key:'reason',label:'What for',type:'textarea',required:true,placeholder:'Saturday visits to churches in Tembisa'}
      ]}).then(function(v){ if(!v) return; var h=Number(String(v.hours||'').replace(',','.')); if(!isFinite(h)||h<=0){ fail(new Error('Write the hours, like 2,5')); return; }
        return request('/hr/extra-hours',{method:'POST',body:{kind:'EXTRA',workDate:v.workDate,hours:h,payout:v.payout,reason:v.reason}}).then(function(){ C().toast('Sent to the owner'); load(); }); }).catch(fail);
    }
    function swapForm(){
      var sun=today(); while(new Date(sun+'T12:00:00Z').getUTCDay()!==0) sun=addDays(sun,1);
      C().formPanel({title:'Swap a Sunday',detail:'Work a Sunday as a normal day and take a weekday off in the same week, so your week stays the same.',mode:'Hours',submitText:'Send',fields:[
        {key:'workDate',label:'The Sunday you work',type:'date',required:true,value:sun},
        {key:'offDate',label:'The weekday you take off',type:'date',required:true,value:addDays(sun,1)},
        {key:'reason',label:'What for',type:'textarea',required:true,placeholder:'Sunday services at three churches in Soweto'}
      ]}).then(function(v){ if(!v) return; return request('/hr/extra-hours',{method:'POST',body:{kind:'SUNDAY_SWAP',workDate:v.workDate,offDate:v.offDate,reason:v.reason}}).then(function(){ C().toast('Sent to the owner'); load(); }); }).catch(fail);
    }
    function timeOffForm(d){
      var owed=Math.max(0,(d.timeOff&&d.timeOff.balanceMinutes)||0);
      C().formPanel({title:'Take time off',detail:'You have '+hrs(owed)+' of time off owed for extra hours. A day is '+hrs(d.schedule.dayMinutes)+'. The owner approves it.',mode:'Hours',submitText:'Send',fields:[
        {key:'fromDate',label:'First day',type:'date',required:true,value:today()},
        {key:'toDate',label:'Last day',type:'date',required:true,value:today()},
        {key:'half',label:'Half a day',type:'select',value:'no',options:[{value:'no',label:'No'},{value:'yes',label:'Yes (one day only)'}]},
        {key:'note',label:'Note',type:'textarea'}
      ]}).then(function(v){ if(!v) return; return request('/hr/leave',{method:'POST',body:{kind:'TIME_OFF',fromDate:v.fromDate,toDate:v.toDate,halfDay:v.half==='yes',note:v.note}}).then(function(){ C().toast('Sent to the owner'); load(); }); }).catch(fail);
    }
    load(); return {reload:load};
  }

  /* ---- the owner's HR › Hours ----------------------------------------------------------------------------------- */
  function owner(host){
    if(!host||!L()) return; host.classList.add('sales-crm','finance','hr','lock');
    var week=null;
    function load(){ clear(host); host.appendChild(make('p','sub','Loading…')); return request('/hr/hours'+(week?'?week='+week:'')).then(paint).catch(fail); }
    function decide(x, approve){
      if(approve) return request('/hr/extra-hours/'+x.id+'/approve',{method:'POST',body:{}}).then(function(){ C().toast('Approved'); load(); }).catch(fail);
      C().formPanel({title:'Decline',detail:x.employeeName+' sees why',mode:'Hours',danger:true,submitText:'Decline',fields:[{key:'reason',label:'Why (optional)',type:'textarea'}]})
        .then(function(v){ if(!v) return; return request('/hr/extra-hours/'+x.id+'/decline',{method:'POST',body:{reason:v.reason}}).then(function(){ C().toast('Declined'); load(); }); }).catch(fail);
    }
    function fix(person, d, entry){
      var start=d.day+'T'+person.schedule.start, end=d.day+'T'+person.schedule.end;
      C().formPanel({title:'Fix '+dayLabel(d.day)+' · '+person.fullName,detail:entry?'Correct the times. The reason is kept with the day.':'Add the day by hand. The reason is kept with the day.',mode:'Hours',submitText:'Save',fields:[
        {key:'in',label:'Clocked in',type:'datetime-local',required:true,value:entry?toLocalInput(entry.in):start},
        {key:'out',label:'Clocked out',type:'datetime-local',required:true,value:entry&&entry.out&&entry.editedBy!=='system'?toLocalInput(entry.out):end},
        {key:'reason',label:'Why',required:true,placeholder:'Forgot to clock out; finished at 17:00 by WhatsApp'}
      ]}).then(function(v){ if(!v) return;
        var body={in:fromLocalInput(v.in),out:fromLocalInput(v.out),reason:v.reason};
        var call=entry?request('/hr/time-entries/'+entry.id,{method:'PATCH',body:body}):request('/hr/time-entries',{method:'POST',body:Object.assign({employeeId:person.id},body)});
        return call.then(function(){ C().toast('Saved'); load(); }); }).catch(fail);
    }
    // a person's hours (founder 2026-10-19: 'sine takes break at 11 -12')
    function hoursForm(p){
      var s=p.schedule||{}; var names=[[1,'Monday'],[2,'Tuesday'],[3,'Wednesday'],[4,'Thursday'],[5,'Friday'],[6,'Saturday'],[7,'Sunday']];
      C().formPanel({title:'Hours · '+p.fullName,detail:'Extra time, late starts and short days are measured against these.',mode:'Hours',submitText:'Save',fields:[
        {key:'days',label:'Working days',type:'select',value:(s.days||[1,2,3,4,5]).join(',')==='1,2,3,4,5'?'1,2,3,4,5':(s.days||[]).join(','),options:[{value:'1,2,3,4,5',label:'Monday to Friday'},{value:'1,2,3,4,5,6',label:'Monday to Saturday'},{value:'2,3,4,5,6',label:'Tuesday to Saturday'},{value:'1,2,3,4',label:'Monday to Thursday'}].concat((s.days||[]).join(',')&&['1,2,3,4,5','1,2,3,4,5,6','2,3,4,5,6','1,2,3,4'].indexOf((s.days||[]).join(','))<0?[{value:(s.days||[]).join(','),label:(s.days||[]).map(function(d){ return names[d-1][1].slice(0,3); }).join(', ')}]:[])},
        {key:'start',label:'Starts',type:'time',required:true,value:s.start||'08:00'},
        {key:'end',label:'Finishes',type:'time',required:true,value:s.end||'17:00'},
        {key:'lunchStart',label:'Lunch starts',type:'time',value:s.lunchStart||'',help:'Leave empty for no set lunch time.'},
        {key:'lunch',label:'Lunch (minutes)',inputmode:'numeric',required:true,value:String(s.lunch==null?60:s.lunch)}
      ]}).then(function(v){ if(!v) return;
        return request('/hr/employees/'+p.id+'/hours',{method:'PATCH',body:{workDays:String(v.days).split(',').map(Number),workStart:v.start,workEnd:v.end,lunchStart:v.lunchStart||null,lunchMinutes:Number(v.lunch)}})
          .then(function(){ C().toast('Hours saved'); load(); }); }).catch(fail);
    }
    function paint(d){
      clear(host);
      host.appendChild(L().head('Hours','Clock-ins, extra hours and Sunday swaps for everyone on the sales team. Extra time is paid only when you approved it beforehand: 1.5× the hourly rate, 2× on a Sunday or public holiday, or banked as time off. Paid extra hours go on the next pay run.',[]));
      host.appendChild(weekNav(d.monday,function(m){ week=m; load(); }));
      if(L().blocks) host.appendChild(L().blocks([
        {title:'Waiting for your answer',big:d.pending.length,note:d.pending.length===1?'request':'requests'},
        {title:'Clocked in now',big:d.people.filter(function(p){ return !!p.open; }).length,note:'of '+d.people.length+(d.people.length===1?' person':' people')},
        {title:'Sales team',big:d.people.length,note:d.people.length===1?'person':'people'}]));
      var pend=L().card('Waiting for your answer',d.pending.length?d.pending.length+' request'+(d.pending.length===1?'':'s'):'Requests from the sales app wait here');
      L().list(pend,d.pending,function(x){
        var title=x.employeeName+' · '+(x.kind==='SUNDAY_SWAP'?'work '+dayLabel(x.workDate)+', off '+dayLabel(x.offDate):hrs(x.minutes)+' extra on '+dayLabel(x.workDate));
        return {illo:x.kind==='SUNDAY_SWAP'?'ob-church':'ob-coins',title:title,meta:[x.reason,x.kind==='EXTRA'?(x.payout==='TIME_OFF'?'as time off':'paid'):''].filter(Boolean).join(' · '),
          actions:[{label:'Approve',icon:'check',onClick:function(){ decide(x,true); }},{label:'Decline',cls:'danger',onClick:function(){ decide(x,false); }}]}; },'Nothing waiting');
      host.appendChild(pend);
      if(!d.people.length){ host.appendChild(L().fine('No one on the sales team is on the HR team list yet.')); return; }
      d.people.forEach(function(p){
        var w=p.week; var c=L().card(p.fullName,scheduleWords(p.schedule)+(p.hourlyCents?' · R'+(p.hourlyCents/100).toFixed(2).replace('.',',')+' an hour':'')+(p.open?' · clocked in since '+timeOf(p.open.in):''));
        c.appendChild(weekKpis(w,p.timeOff));
        var eh=btn('Edit hours','clock-edit'); eh.addEventListener('click',function(){ hoursForm(p); }); c.appendChild(L().actions([eh]));
        var r=L().rows();
        w.days.forEach(function(x){ var word=dayWord(x); var entry=(w.entries||[]).filter(function(e){ return e.day===x.day; })[0]||null;
          var needs=(x.flags||[]).some(function(f){ return f==='NO_CLOCK_OUT'||f==='NOT_CLOCKED'; });
          var acts=(entry||needs)&&x.day<=today()?[{label:needs?'Fix':'Edit',icon:'pencil',onClick:function(){ fix(p,x,entry); }}]:[];
          r.appendChild(L().row({illo:x.scheduled||x.holiday?'ob-cal':'ob-more',title:dayLabel(x.day),meta:dayMeta(x),kind:word[0],word:word[1],actions:acts})); });
        c.appendChild(r); host.appendChild(c);
      });
    }
    load(); return {reload:load};
  }

  window.ChurpayClock={card:card,mine:mine,owner:owner};
})();
