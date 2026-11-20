/* Admin › Staff access (founder 2026-10-08): Churpay's own staff beyond the reps. An accountant reads Finance, an HR
   person runs HR (the owner still approves and pays the pay run), a standby person watches Today and the alerts.
   The owner adds them (a temporary password shown once), changes what they see, or switches them off. */
(function(){
  var API='/api/super', TOKEN_KEY='churpay.super.token';
  var host=null, data=null;
  function C(){ return window.SalesCrm; }
  function make(tag, cls, text){ var n=document.createElement(tag); if(cls) n.className=cls; if(typeof text!=='undefined'&&text!==null) n.textContent=String(text); return n; }
  function icon(name){ var i=make('i','ti ti-'+name); i.setAttribute('aria-hidden','true'); return i; }
  function btn(label, iconName, cls){ var b=make('button','btn '+(cls||'ghost')); b.type='button'; if(iconName) b.appendChild(icon(iconName)); b.appendChild(document.createTextNode((iconName?' ':'')+label)); return b; }
  function clear(node){ while(node&&node.firstChild) node.removeChild(node.firstChild); }
  function fail(err){ if(C()) C().toast(err&&err.message?err.message:'Something went wrong'); }
  // What's new (2026-10-09) was written against helpers this file never had, so the pill opened empty (founder
  // 2026-10-12, screenshot): the same card, status chip and date as At risk and Message churches use
  function card(title, sub){ var c=make('section','card sunset sales-crm-records'); c.setAttribute('data-sunset-record','1'); c.appendChild(make('h3','',title)); if(sub) c.appendChild(make('div','sub',sub)); return c; }
  function chip(kind, text){ return make('em','stw '+kind,text); }
  function day(at){ return at?new Date(at).toLocaleDateString('en-ZA',{day:'numeric',month:'short',year:'numeric'}):''; }
  function request(path, opts){
    opts=opts||{}; var token=''; try{ token=localStorage.getItem(TOKEN_KEY)||''; }catch(_e){}
    var headers={Authorization:'Bearer '+token}; if(typeof opts.body!=='undefined') headers['Content-Type']='application/json';
    return fetch(API+path,{method:opts.method||'GET',headers:headers,credentials:'same-origin',body:typeof opts.body!=='undefined'?JSON.stringify(opts.body):undefined})
      .then(function(res){ return res.text().then(function(t){ var j=null; try{ j=t?JSON.parse(t):null; }catch(_e){} if(!res.ok) throw new Error((j&&j.error)||('HTTP '+res.status)); return j; }); });
  }
  function roleOptions(){ var r=(data&&data.roles)||{}; return Object.keys(r).map(function(k){ return {value:k,label:r[k]}; }); }
  function load(){ if(!host) return; return request('/staff').then(function(d){ data=d; render(); }).catch(fail); }

  function render(){
    clear(host);
    var c=make('section','card sunset sales-crm-records'); c.setAttribute('data-sunset-record','1');
    c.appendChild(make('h3','','Staff access'));
    c.appendChild(make('div','sub','People who help run Churpay and see only their part. They sign in at churpay.com/super/login with their email, a password and the code sent to their email. Reps are added in HR › Team.'));
    var bar=make('div','fin-actions'); var add=btn('Add a person','plus','primary'); add.addEventListener('click',addPerson); bar.appendChild(add); c.appendChild(bar);
    var t=make('div','beta-table-host'); c.appendChild(t); host.appendChild(c);
    var roles=(data&&data.roles)||{};
    var cols=[
      {label:'Name',render:function(s){ var w=make('div'); w.style.display='grid'; w.style.gap='2px'; w.appendChild(make('strong','',s.fullName)); w.appendChild(make('small','',s.email+(s.phone?' · '+s.phone:''))); return w; }},
      {label:'Sees',render:function(s){ var w=make('div'); w.appendChild(make('span','',roles[s.role]||s.role)); if(Number(s.approveLimitCents)>0) w.appendChild(make('small','muted',' · approves up to R '+(Number(s.approveLimitCents)/100).toLocaleString('en-ZA',{minimumFractionDigits:2}))); return w; }},
      {label:'Status',render:function(s){ return make('em','stw '+(s.active?'ok':'late'),s.active?'Can sign in':'Switched off'); }},
      {label:'Actions',render:function(s){ var w=make('div','sales-crm-row-btns');
        var ch=btn('Change','pencil'); ch.addEventListener('click',function(){ changeRole(s); }); w.appendChild(ch);
        var tg=btn(s.active?'Switch off':'Switch on',s.active?'lock':'lock-open'); tg.addEventListener('click',function(){ toggle(s); }); w.appendChild(tg);
        return w; }}
    ];
    if(window.ChurpayPasskeys){ var pk=make('div','pk-host'); host.appendChild(pk); ChurpayPasskeys.mount(pk,{token:function(){ try{ return localStorage.getItem(TOKEN_KEY)||''; }catch(_e){ return ''; } }}); }
    if(window.BetaTables) BetaTables.renderInto(t, cols, (data&&data.staff)||[], 'No staff yet. Add your accountant, an HR person or the person on standby.', {ariaLabel:'Staff access', noPaging:true});
  }
  function addPerson(){
    C().formPanel({title:'Add a person',detail:'They get a temporary password, shown once here. Send it to them yourself; they replace it in Account.',mode:'Staff access',submitText:'Add',fields:[
      {key:'fullName',label:'Name',required:true},
      {key:'email',label:'Email',type:'email',required:true,placeholder:'name@churpay.com'},
      {key:'phone',label:'Phone',placeholder:'Optional'},
      {key:'role',label:'What they may see',type:'select',required:true,options:roleOptions()},
      {key:'approveLimitRands',label:'May approve money actions up to (R)',inputmode:'decimal',value:'0',help:'0 = none. Within this, they may mark an invoice paid, write one off, or pay a rep’s commission month, each one on your Today.'}
    ]}).then(function(v){ if(!v) return;
      return request('/staff',{method:'POST',body:{fullName:v.fullName,email:v.email,phone:v.phone,role:v.role,approveLimitRands:v.approveLimitRands}}).then(function(r){
        load(); showPassword(r.staff, r.temporaryPassword);
      });
    }).catch(fail);
  }
  function showPassword(person, password){
    var link=location.origin+'/super/login/';
    C().formPanel({title:'Temporary password for '+person.fullName,detail:'Shown once. Send the link, their email and this password to them. They will be asked for a code sent to '+person.email+'.',mode:'Staff access',submitText:'Copy the sign-in details',fields:[
      {key:'p',label:'Temporary password',value:password,readonly:true},
      {key:'l',label:'Sign in at',value:link,readonly:true}
    ]}).then(function(v){ if(!v) return; C().copyText('Churpay sign-in: '+link+'\nEmail: '+person.email+'\nTemporary password: '+password,'Copied'); }).catch(fail);
  }
  function changeRole(s){
    C().formPanel({title:'Change what '+s.fullName+' sees',detail:'They are signed out and sign in again to see the change.',mode:'Staff access',submitText:'Save',fields:[
      {key:'role',label:'What they may see',type:'select',required:true,value:s.role,options:roleOptions()},
      {key:'approveLimitRands',label:'May approve money actions up to (R)',inputmode:'decimal',value:((s.approveLimitCents||0)/100).toFixed(2).replace('.',','),help:'0 = none. Within this, they may mark an invoice paid, write one off, or pay a rep’s commission month, each one on your Today.'}
    ]}).then(function(v){ if(!v) return; return request('/staff/'+s.id,{method:'PATCH',body:{role:v.role,approveLimitRands:v.approveLimitRands}}).then(function(){ C().toast('Changed'); return load(); }); }).catch(fail);
  }
  function toggle(s){
    var off=s.active;
    C().formPanel({title:(off?'Switch off ':'Switch on ')+s.fullName+'?',detail:off?'They are signed out at once and cannot sign in until you switch them on again.':'They can sign in again with their password.',mode:'Staff access',submitText:off?'Switch off':'Switch on',danger:off,fields:[]})
      .then(function(v){ if(!v) return; return request('/staff/'+s.id,{method:'PATCH',body:{active:!off}}).then(function(){ C().toast(off?'Switched off':'Switched on'); return load(); }); }).catch(fail);
  }
  function mount(el){ if(!el) return; host=el; host.classList.add('sales-crm','finance'); if(!host.firstChild) host.appendChild(make('p','sub','Loading…')); load(); }
  // Churches › At risk: churches going quiet, worst first, with who to call
  function atRisk(el){
    if(!el) return; el.classList.add('sales-crm','finance'); clear(el);
    var c=make('section','card sunset sales-crm-records'); c.setAttribute('data-sunset-record','1');
    c.appendChild(make('h3','','Churches going quiet'));
    c.appendChild(make('div','sub','Giving or check-ins stopped, giving halved, or an invoice is over 7 days late. A call this week keeps a church; an email after it cancels does not.'));
    var t=make('div','beta-table-host'); t.appendChild(make('p','sub','Loading…')); c.appendChild(t); el.appendChild(c);
    request('/drifting-churches').then(function(d){
      clear(t);
      var cols=[
        {label:'Church',render:function(r){ var w=make('div'); w.style.display='grid'; w.style.gap='2px'; w.appendChild(make('strong','',r.name)); w.appendChild(make('small','',[r.adminName,r.adminPhone].filter(Boolean).join(' · ')||'No admin on file')); return w; }},
        {label:'What changed',render:function(r){ var w=make('div'); w.style.display='grid'; w.style.gap='4px'; r.signals.forEach(function(sg){ w.appendChild(make('span','',sg.text)); }); return w; }},
        {label:'Rep',render:function(r){ return make('span','',r.repEmail||'None: call them yourself'); }},
        {label:'',render:function(r){ return make('em','stw '+(r.signals.length>1?'late':'wait'),r.signals.length>1?'Call now':'Watch'); }}
      ];
      if(window.BetaTables) BetaTables.renderInto(t, cols, (d&&d.churches)||[], 'No church is going quiet. Giving and check-ins are steady everywhere.', {ariaLabel:'Churches going quiet'});
    }).catch(function(err){ clear(t); t.appendChild(make('p','sub',err.message||'Could not load')); });
  }
  // Churches › Message churches: one email to every church's admin, a test to yourself first, then Send
  function broadcasts(el){
    if(!el) return; if(el.__history){ el.__history(); return; } // a draft survives switching pills
    el.classList.add('sales-crm','finance'); clear(el);
    var c=make('section','card sunset sales-crm-records'); c.setAttribute('data-sunset-record','1');
    c.appendChild(make('h3','','Message churches'));
    c.appendChild(make('div','sub','One email to each church\u2019s admin, from Churpay. Replies come to you. Demo churches and addresses that bounced are left out.'));
    var form=make('div','bc-form'); form.style.display='grid'; form.style.gap='10px'; form.style.marginTop='12px';
    function field(label, input){ var l=make('label','field'); l.appendChild(make('span','',label)); l.appendChild(input); form.appendChild(l); return input; }
    var plan=make('select'); [['ALL','Every church'],['PAYING','Churches on Growth or Church+'],['STARTER','Churches on Starter']].forEach(function(o){ var op=make('option','',o[1]); op.value=o[0]; plan.appendChild(op); });
    var two=make('div','bc-two'); form.appendChild(two); var holder=form; form=two; field('Who gets it', plan);
    var prov=make('select'); ['','Gauteng','KwaZulu-Natal','Western Cape','Eastern Cape','Free State','Limpopo','Mpumalanga','North West','Northern Cape'].forEach(function(v){ var op=make('option','',v||'Every province'); op.value=v; prov.appendChild(op); });
    field('Province', prov); form=holder;
    var subj=make('input'); subj.maxLength=150; subj.placeholder='Easter giving: what to set up this week'; field('Subject', subj);
    var body=make('textarea'); body.rows=9; body.maxLength=8000; body.placeholder='Write as you would to a pastor. Leave an empty line between paragraphs.'; field('Message', body);
    var reach=make('p','sub','Counting…'); form.appendChild(reach);
    var bar=make('div','fin-actions'); var test=btn('Send me a test','mail'); var send=btn('Send','send','primary'); bar.appendChild(test); bar.appendChild(send); form.appendChild(bar);
    c.appendChild(form); el.appendChild(c);
    var count=0;
    function audience(){ return {plan:plan.value,province:prov.value}; }
    function recount(){ reach.textContent='Counting…'; request('/broadcasts/audience',{method:'POST',body:audience()}).then(function(r){ count=r.count; reach.textContent=r.count?('Reaches '+r.count+' church'+(r.count===1?'':'es')+': '+r.sample.join(', ')+(r.count>r.sample.length?' and '+(r.count-r.sample.length)+' more':'')):'No church admin matches this choice.'; send.textContent=''; send.appendChild(icon('send')); send.appendChild(document.createTextNode(' Send to '+r.count+' church'+(r.count===1?'':'es'))); send.disabled=!r.count; }).catch(fail); }
    plan.addEventListener('change',recount); prov.addEventListener('change',recount); recount();
    function ready(){ if(!subj.value.trim()||!body.value.trim()){ C().toast('Write a subject and the message'); return false; } return true; }
    test.addEventListener('click',function(){ if(!ready()) return; test.disabled=true; request('/broadcasts/test',{method:'POST',body:{subject:subj.value,body:body.value}}).then(function(r){ C().toast('Test sent to '+r.to); }).catch(fail).then(function(){ test.disabled=false; }); });
    send.addEventListener('click',function(){
      if(!ready()||!count) return;
      C().formPanel({title:'Send to '+count+' church'+(count===1?'':'es')+'?',detail:'\u201c'+subj.value.trim()+'\u201d goes to each admin now. It cannot be taken back.',mode:'Message churches',submitText:'Send now',fields:[]})
        .then(function(v){ if(!v) return; send.disabled=true; return request('/broadcasts',{method:'POST',body:{subject:subj.value,body:body.value,plan:plan.value,province:prov.value,confirm:true}}).then(function(r){ C().toast('Sending to '+r.recipients+' churches'); subj.value=''; body.value=''; window.setTimeout(history,1500); }); })
        .catch(fail).then(function(){ send.disabled=!count; });
    });
    var past=make('section','card sunset sales-crm-records'); past.setAttribute('data-sunset-record','1'); past.style.marginTop='16px';
    past.appendChild(make('h3','','Sent')); past.appendChild(make('div','sub','Opened is counted when the email\u2019s pictures load, so the real number is a little higher.'));
    var t=make('div','beta-table-host'); past.appendChild(t); el.appendChild(past);
    function history(){ request('/broadcasts').then(function(d){ clear(t);
      var cols=[
        {label:'Message',render:function(b){ var w=make('div'); w.style.display='grid'; w.style.gap='2px'; w.appendChild(make('strong','',b.subject)); w.appendChild(make('small','',new Date(b.createdAt).toLocaleString('en-ZA',{timeZone:'Africa/Johannesburg',day:'numeric',month:'short',year:'numeric',hour:'2-digit',minute:'2-digit'})+' · '+(((d.plans||{})[(b.audience||{}).plan])||'Every church')+((b.audience||{}).province?' · '+b.audience.province:''))); return w; }},
        {label:'Sent',render:function(b){ return make('span','num',b.sent+' of '+b.recipients+(b.failed?' · '+b.failed+' failed':'')); }},
        {label:'Opened',render:function(b){ return make('span','num',b.opened+(b.sent?' ('+Math.round(b.opened/b.sent*100)+'%)':'')); }},
        {label:'',render:function(b){ var w=make('div','sales-crm-row-btns'); var o=btn('Who opened','eye'); o.addEventListener('click',function(){ openOne(b.id); }); w.appendChild(o); if(b.status==='SENDING') w.appendChild(make('em','stw wait','Sending')); return w; }}
      ];
      if(window.BetaTables) BetaTables.renderInto(t, cols, d.broadcasts||[], 'Nothing sent yet.', {ariaLabel:'Messages sent'});
    }).catch(fail); }
    function openOne(id){ request('/broadcasts/'+id).then(function(d){
      var lines=d.recipients.map(function(r){ return {type:'help',label:(r.openedAt?'Opened · ':r.error?'Failed · ':r.sentAt?'Not opened · ':'Waiting · ')+(r.churchName||'')+' · '+r.email}; });
      C().formPanel({title:d.broadcast.subject,detail:d.broadcast.sent+' sent, '+d.recipients.filter(function(r){ return r.openedAt; }).length+' opened',mode:'Message churches',submitText:'Close',fields:lines});
    }).catch(fail); }
    el.__history=history; history();
  }
  (function style(){ var st=document.createElement('style'); st.textContent=
    '.bc-form{max-width:760px}.bc-form label.field{display:grid;gap:6px;margin:0}'+
    '.bc-form label.field>span{font-size:12px;font-weight:700;color:var(--muted)}'+
    '.bc-form input,.bc-form select,.bc-form textarea{width:100%;box-sizing:border-box;font:inherit;font-size:14px;padding:10px 12px;border:1px solid var(--line);border-radius:12px;background:var(--card);color:var(--ink)}'+
    '.bc-form textarea{min-height:200px;line-height:1.5;resize:vertical}.bc-form .bc-two{display:grid;grid-template-columns:1fr 1fr;gap:10px}'+
    '@media (max-width:640px){.bc-form .bc-two{grid-template-columns:1fr}}';
    document.head.appendChild(st); })();
  // Churches › What's new: short notes churches see on their portal's Home each time something ships
  function whatsNew(el){
    if(!el) return; el.classList.add('sales-crm','finance'); clear(el);
    var c=card('What’s new for churches','A short note each time something ships. Published notes show on every church admin’s Home, newest first. Keep it to what it does for them, in plain words.');
    var bar=make('div','fin-actions'); var add=btn('Write an update','plus','primary'); add.addEventListener('click',function(){ updateForm(null); }); bar.appendChild(add); c.appendChild(bar);
    var t=make('div','beta-table-host'); c.appendChild(t); el.appendChild(c);
    function AUD(a){ return {ALL:'Every church',PAYING:'Growth and Church+',STARTER:'Starter'}[a]||a; }
    request('/updates').then(function(d){ clear(t);
      var cols=[
        {label:'Update',render:function(u){ var w=make('div'); w.style.display='grid'; w.style.gap='2px'; w.appendChild(make('strong','',u.title)); w.appendChild(make('small','',String(u.body||'').replace(/\s+/g,' ').slice(0,110)+(u.body&&u.body.length>110?'…':''))); return w; }},
        {label:'Who sees it',render:function(u){ return make('span','',AUD(u.audience)); }},
        {label:'Status',status:false,render:function(u){ return u.publishedAt?chip('ok','Published '+day(u.publishedAt)):chip('wait','Draft'); }},
        {label:'Actions',render:function(u){ var w=make('div','sales-crm-row-btns'); var ed=btn('Edit','pencil'); ed.addEventListener('click',function(){ updateForm(u); }); w.appendChild(ed);
          var pb=btn(u.publishedAt?'Unpublish':'Publish',u.publishedAt?'eye-off':'send'); pb.addEventListener('click',function(){ request('/updates/'+u.id,{method:'PATCH',body:{title:u.title,body:u.body,audience:u.audience,link:u.link,publish:!u.publishedAt}}).then(function(){ C().toast(u.publishedAt?'Taken down':'Published: churches see it on Home'); whatsNew(el); }).catch(fail); }); w.appendChild(pb);
          return w; }}
      ];
      if(window.BetaTables) BetaTables.renderInto(t, cols, d.updates||[], 'Nothing written yet. Start with the last three things that shipped.', {ariaLabel:'What’s new', noPaging:true});
    }).catch(fail);
    function updateForm(u){
      u=u||{}; var isNew=!u.id;
      C().formPanel({title:isNew?'Write an update':u.title,detail:'What it does for the church, in two or three sentences. Churches read it on Home.',mode:'What’s new',submitText:'Save',fields:[
        {key:'title',label:'Title',required:true,value:u.title||'',placeholder:'Members can now pledge towards a fund'},
        {key:'body',label:'What it does for you',type:'textarea',rows:6,wide:true,value:u.body||'',placeholder:'Open Finance › Funds, set a target, and members see “Pledge” in the app under their Profile…'},
        {key:'audience',label:'Who sees it',type:'select',value:u.audience||'ALL',options:[{value:'ALL',label:'Every church'},{value:'PAYING',label:'Growth and Church+ only'},{value:'STARTER',label:'Starter only'}]},
        {key:'link',label:'Link (optional)',value:u.link||'',placeholder:'https://churpay.com/…',wide:true},
        {key:'publish',label:'When',type:'select',value:u.publishedAt?'keep':'draft',options:[{value:'draft',label:'Save as a draft'},{value:'publish',label:'Publish now'}].concat(u.publishedAt?[{value:'keep',label:'Keep as published'}]:[])}
      ].concat(isNew?[]:[{key:'remove',label:'Delete this update',type:'select',value:'no',options:[{value:'no',label:'Keep'},{value:'yes',label:'Delete'}]}])}).then(function(v){ if(!v) return;
        if(v.remove==='yes') return request('/updates/'+u.id,{method:'DELETE'}).then(function(){ C().toast('Deleted'); whatsNew(el); });
        var body={title:v.title,body:v.body,audience:v.audience,link:v.link}; if(v.publish==='publish') body.publish=true; if(v.publish==='draft'&&u.publishedAt) body.publish=false;
        return request(isNew?'/updates':'/updates/'+u.id,{method:isNew?'POST':'PATCH',body:body}).then(function(){ C().toast(v.publish==='publish'?'Published: churches see it on Home':'Saved'); whatsNew(el); });
      }).catch(fail);
    }
  }
  window.ChurpayStaff={mount:mount,reload:load,atRisk:atRisk,broadcasts:broadcasts,whatsNew:whatsNew};
})();
