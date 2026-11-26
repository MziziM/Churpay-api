// The door tablet and the kids desk in the new look: the live kiosk's flows (src/kiosk/ChurchLifeKioskRedesign.js),
// drawn at the tablet's real size. Example church: Demo Church. Status is a word; teal shows what you chose;
// black is the button that does it; pop-ups sit in the middle and never close on a tap outside.
(function(){
  var A={'ob-heart':'heart','ob-phone':'phone','ob-cash':'cash','ob-machine':'machine','ob-env':'envelope','ob-calendar':'calendar'};
  var D=function(k){return A[k]?objSvg(A[k]):objAllSvg(k);};
  var E=function(s){return String(s==null?'':s).replace(/[&<>"]/g,function(c){return {'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;'}[c];});};
  function readMoney(t){t=String(t||'').replace(/\s| /g,'').replace(/^R/i,'');var m=t.match(/^(\d*)(?:[.,](\d{0,2}))?$/);if(!m)return NaN;return Number(m[1]||0)+(m[2]?Number((m[2]+'0').slice(0,2))/100:0);}
  function money(n){var p=n.toFixed(2).split('.');return 'R'+Number(p[0]).toLocaleString('en-ZA').replace(/[, ]/g,' ')+','+p[1];}

  // ===== example church =====
  var CH={name:'Demo Church',logo:'DC',welcome:'Welcome home. Sit anywhere you like.'};
  var SERVICES=[['s1','09:00 Celebration'],['s2','11:00 Family']];
  var PEOPLE=[
    {id:'p1',n:'Thabo Mokoena',kind:'Member',ph:'4410',last:'last Sunday',adults:['Lindiwe'],kids:['Amahle','Sipho','Zinhle'],serve:'Usher · Welcome team'},
    {id:'p2',n:'Thabiso Mabaso',kind:'Member',ph:'1043',last:'24 Oct',adults:[],kids:[]},
    {id:'p3',n:'Thabang Nkosi',kind:'Visitor',ph:'7721',last:'first time 1 Nov',adults:[],kids:[]},
    {id:'p4',n:'Lerato Khumalo',kind:'Member',ph:'4567',last:'last Sunday',adults:['Sipho'],kids:['Kamo']},
    {id:'p5',n:'Naledi Dlamini',kind:'Member',ph:'0203',last:'1 Nov',adults:[],kids:[]},
    {id:'p6',n:'Palesa Mokoena',kind:'Member',ph:'1188',last:'last Sunday',adults:[],kids:[]}
  ];
  var KIDS={Amahle:['8 yrs','Sunbeams · Room 2','Peanut allergy',0],Sipho:['6 yrs','Trailblazers · Room 3','',0],Zinhle:['13 yrs','Youth · checks in at the door','',1],Kamo:['4 yrs','Little Lambs · Room 1','',0]};
  var FUNDS=['Tithe','Offering','Building fund'];
  var COUNTERS=['Lerato Khumalo','Sipho Dube','Naledi Dlamini'];

  // ===== state =====
  var st={mode:'DOOR',port:false,cover:true,bands:false,service:'s1',count:184,kidsIn:44,
    q:'',pick:null,with:{},env:false,envFund:'Tithe',envAmt:'',
    vMode:'new',vName:'',vPhone:'',vMore:false,vWa:true,vApp:true,vErr:'',dPick:null,
    kq:'',kFam:null,kSel:{},kBy:'Usher',walk:null,
    code:'',coll:null,bandsDone:{},
    cRec:null,cWit:null,cEnv:{e1:true,e2:false,e3:true},cCash:{Tithe:'',Offering:'','Building fund':''},pinFor:null,pin:'',
    ok:null};

  // ===== pieces =====
  var svcName=function(){for(var i=0;i<SERVICES.length;i++)if(SERVICES[i][0]===st.service)return SERVICES[i][1];};
  var ic=function(k,big){return '<span class="kic'+(big?' big':'')+'">'+D(k)+'</span>';};
  var row=function(k,t,word,need,sub,right,attr,on){return '<div class="krow'+(attr?' tap':'')+(on?' on':'')+'"'+(attr||'')+'>'+ic(k)+'<div class="kt"><b>'+E(t)+'</b><span>'+(word?'<em class="'+(need?'need':'')+'">'+E(word)+'</em>'+(sub?' · ':''):'')+E(sub)+'</span></div>'+(right||'')+'</div>';};
  var pill=function(t,attr,solid){return '<button class="kb'+(solid?' s':'')+'"'+(attr||'')+'>'+E(t)+'</button>';};
  var cta=function(t,attr,ghost,off){return '<button class="kcta'+(ghost?' g':'')+'"'+(attr||'')+(off?' disabled':'')+'>'+E(t)+'</button>';};
  var chips=function(items,attr){return '<div class="kchips">'+items.map(function(x){return '<button class="kchip'+(x[1]?' on':'')+'" aria-pressed="'+!!x[1]+'" '+attr+'="'+E(x[2]||x[0])+'">'+E(x[0])+'</button>';}).join('')+'</div>';};
  var sw=function(on,title,sub,attr){return '<button class="ksw" role="switch" aria-checked="'+on+'" '+attr+'><span class="kt"><b>'+E(title)+'</b><span>'+E(sub)+'</span></span><i class="tog"></i></button>';};
  var lab=function(t){return '<p class="klab">'+E(t)+'</p>';};
  var link=function(q,a,attr){return '<p class="klink">'+E(q)+' <button'+attr+'>'+E(a)+'</button></p>';};
  var steps=function(n){return '<div class="ksteps">'+['Parent','Children','Done'].map(function(s,i){return '<span class="'+(i+1<n?'done':i+1===n?'on':'')+'">'+(i+1<n?'✓ ':'')+s+'</span>';}).join('')+'</div>';};
  var hd=function(k,t,sub,right){return '<div class="khd">'+ic(k,1)+'<div class="kt"><h1>'+E(t)+'</h1>'+(sub?'<span>'+E(sub)+'</span>':'')+'</div>'+(right||'')+'</div>';};
  function bar(kids){return '<div class="kbar"><span class="kbrand"><svg viewBox="0 0 24 24" aria-hidden="true"><rect x="2" y="2.5" width="20" height="5.6" rx="1.8" fill="#09A895"/><rect x="2" y="9.2" width="6.4" height="5.6" rx="1.8" fill="#09A895"/><rect x="2" y="15.9" width="20" height="5.6" rx="1.8" fill="#09A895"/></svg>churpay</span><span class="kch">'+E(CH.name)+'</span><span class="kmut">'+(kids?'Kids church · '+svcName():svcName())+'</span><span class="sp"></span><span class="kmut"><b>'+(kids?st.kidsIn+' kids in':st.count+' checked in')+'</b></span>'+pill('Start',' data-go="idle"')+'</div>';}
  function page(inner,kids,cls){return '<div class="ks'+(st.port?' port':'')+(cls?' '+cls:'')+'">'+bar(kids)+'<div class="kbody">'+inner+'</div></div>';}
  function split(main,side){return '<div class="ksplit"><div class="kmain">'+main+'</div><div class="kside">'+side+'</div></div>';}

  // ===== 1. the start screen: the church card (A: cover and logo · B: name and a drawing), then four big tiles =====
  function churchCard(){
    var top=st.cover?'<div class="cov" style="background-image:url(img/cover.jpg)"></div><span class="logo">'+CH.logo+'</span>':'<div class="cov b">'+D('ob-church')+'</div>';
    return '<section class="kcard church'+(st.cover?'':' nocov')+'">'+top+'<div class="cin"><p class="kmut">'+E(CH.name)+'</p><h1>Welcome home.</h1><p class="kmut lg">Tap what you’re here for.</p>'+
      '<div class="kchips">'+SERVICES.map(function(s){return '<button class="kchip'+(s[0]===st.service?' on':'')+'" aria-pressed="'+(s[0]===st.service)+'" data-svc="'+s[0]+'">'+E(s[1])+'</button>';}).join('')+'</div></div></section>';}
  function idle(){
    var T=st.mode==='KIDS'?[['ob-child','Kids church','Drop off and pick up','kidsfind',1],['ob-qr','Pickup','Release to a guardian','pickup'],['il-greeter','I’m new here','Visitor, or a decision today','visitor'],['ob-people','Check in','Members and families','door']]
      :[['ob-people','Check in','Members and families','door',1],['ob-child','Kids church','Drop off and pick up','kidsfind'],['il-greeter','I’m new here','Visitor, or a decision today','visitor'],['ob-coins','Count offering','Staff, after the service','count',0,1]];
    return '<div class="ks idle'+(st.port?' port':'')+'"><div class="kidle">'+churchCard()+'<div class="ktiles">'+T.map(function(t){return '<button class="ktile'+(t[4]?' first':'')+(t[5]?' soft':'')+'" data-go="'+t[3]+'">'+D(t[0])+'<b>'+E(t[1])+'</b><span>'+E(t[2])+'</span></button>';}).join('')+'</div></div>'+
      '<div class="kfoot"><span class="kbrand sm"><svg viewBox="0 0 24 24" aria-hidden="true"><rect x="2" y="2.5" width="20" height="5.6" rx="1.8" fill="#09A895"/><rect x="2" y="9.2" width="6.4" height="5.6" rx="1.8" fill="#09A895"/><rect x="2" y="15.9" width="20" height="5.6" rx="1.8" fill="#09A895"/></svg>churpay</span><span class="kmut">'+(st.mode==='KIDS'?'Kids desk tablet':'Door tablet')+' · '+(st.mode==='KIDS'?st.kidsIn+' kids in':st.count+' checked in')+'</span></div></div>';}

  // ===== 2. the door: find the person, who's with them, an envelope, check in =====
  function door(){
    var q=st.q.toLowerCase().trim();var list=q?PEOPLE.filter(function(p){return (p.n+' '+p.ph).toLowerCase().indexOf(q)>=0;}):[];
    var res=!q?'<p class="kmut lg pad">Type a name. Phone or surname works too.</p>':list.length?'<div class="kcard list">'+list.slice(0,4).map(function(p){var fam=1+p.adults.length+p.kids.length;
      return row(p.kind==='Visitor'?'il-greeter':fam>1?'ob-house':'ob-profile',p.n,fam>1?'Family of '+fam:'',0,[p.kind,'phone ends '+p.ph,p.last].join(' · '),pill(st.pick===p.id?'Chosen':'Choose',' data-person="'+p.id+'"',st.pick!==p.id),' data-person="'+p.id+'"',st.pick===p.id);}).join('')+'</div>'+(list.length>4?'<p class="kmut pad">More people match. Keep typing: add the surname or the phone number.</p>':'')
      :'<div class="kcard list"><p class="kmut lg pad">No one by that name yet.</p>'+row('ob-phone','Ask them on their phone','',0,'If this number is on Churpay, they’ll get a message to say yes','',' data-toast="Sent them a message to say yes"')+'</div>';
    var main=hd('ob-people','Who’s checking in?',svcName())+'<label class="ksearch">'+D('ob-profile')+'<input id="kq" value="'+E(st.q)+'" placeholder="Name" autocomplete="off" aria-label="Name or phone"></label>'+res+
      '<div class="klinks">'+link('Have the Churpay app?','Scan their pass',' data-modal="pass"')+link('Can’t find them?','Register a new person',' data-go="visitor"')+link('Long queue?','Show the check-in QR',' data-modal="qr"')+'</div>';
    var p=null;PEOPLE.forEach(function(x){if(x.id===st.pick)p=x;});
    var n=p?1+p.adults.filter(function(a){return st.with['a:'+a];}).length+p.kids.filter(function(k){return st.with['k:'+k];}).length:0;
    var envOk=!st.env||readMoney(st.envAmt)>0;
    var side=p?row(p.adults.length+p.kids.length?'ob-house':'ob-profile',p.n,'Checking in',0,svcName())+
      (p.adults.length+p.kids.length?lab('Who’s with you today?')+'<div class="kchips"><button class="kchip on" aria-pressed="true" disabled>'+E(p.n.split(' ')[0])+'</button>'+p.adults.map(function(a){return '<button class="kchip'+(st.with['a:'+a]?' on':'')+'" aria-pressed="'+!!st.with['a:'+a]+'" data-with="a:'+a+'">'+E(a)+'</button>';}).join('')+p.kids.map(function(k){return '<button class="kchip'+(st.with['k:'+k]?' on':'')+'" aria-pressed="'+!!st.with['k:'+k]+'" data-with="k:'+k+'">'+E(k)+' · kids</button>';}).join('')+'</div>':'')+
      sw(st.env,'Brought an envelope?','Note it for the count. Nothing is booked here.','data-env')+
      (st.env?'<div class="kenv">'+chips(FUNDS.map(function(f){return [f,f===st.envFund];}),'data-fund')+'<label class="kmoney"><span>R</span><input id="kamt" inputmode="decimal" placeholder="0,00" value="'+E(st.envAmt)+'" aria-label="Envelope amount"></label><p class="kmut sm">A comma for cents: 500,00</p></div>':'')+
      '<div class="sp"></div>'+cta(n===1?'Check in 1 person':'Check in '+n+' people',' data-checkin',0,!envOk)
      :'<div class="kempty">'+D('ob-people')+'<b>Choose someone</b><span class="kmut">Their family shows here, so everyone checks in with one tap.</span></div>';
    return page(split(main,side));}
  function doorOk(){var p=null;PEOPLE.forEach(function(x){if(x.id===st.pick)p=x;});var adults=p.adults.filter(function(a){return st.with['a:'+a];});var kids=p.kids.filter(function(k){return st.with['k:'+k]&&!KIDS[k][3];});
    var names=[p.n.split(' ')[0]].concat(adults);var minis=[];
    if(p.serve)minis.push(row('ob-greeter',p.serve.split(' · ')[0],'',0,p.serve.split(' · ')[1]+' · serving today'));
    if(adults.length)minis.push(row('ob-people',adults.join(' and '),'',0,'Checked in with you'));
    if(kids.length)minis.push(row('ob-child',kids.join(' and '),'',0,'Kids church opens at 08:50 · '+kids.map(function(k){return KIDS[k][1].split(' · ')[1];}).join(' and ')));
    minis.push(row('ob-calendar','Men’s breakfast','',0,'Sat 21 Nov · 12 places left'));
    return okScreen('ob-heart','Welcome, '+names.join(' and ')+'.',['Checked in to '+svcName(),'08:42'].concat(st.env?['envelope noted']:[]).join(' · '),minis,'door');}
  function okScreen(art,title,line,minis,back){return page('<div class="kok">'+D(art)+'<h1>'+E(title)+'</h1><p class="kmut lg">'+E(line)+'</p>'+(minis.length?'<div class="kminis">'+minis.join('')+'</div>':'')+'<p class="kmut" data-count>Next person in 8…</p>'+cta('Done',' data-go="'+(back||'idle')+'" data-reset',1)+'</div>',back&&/^k|pickup/.test(back));}

  // ===== 3. visitors and decisions =====
  function visitor(){
    var dec=st.vMode==='decision';
    var mode=chips([['New here',!dec,'new'],['Made a decision today',dec,'decision']],'data-vmode');
    var form=lab('Their details')+'<div class="kf'+(st.vErr?' bad':'')+'"><label for="vn">Name and surname</label><input class="kin" id="vn" value="'+E(st.vName)+'" placeholder="Full name" autocomplete="off">'+(st.vErr?'<small class="err">'+E(st.vErr)+'</small>':'')+'</div>'+
      '<div class="kf"><label for="vp">Phone</label><input class="kin" id="vp" inputmode="tel" value="'+E(st.vPhone)+'" placeholder="082 123 4567"></div>'+
      (st.vMore?'<div class="kf2"><div class="kf"><label for="ve">Email · optional</label><input class="kin" id="ve"></div><div class="kf"><label for="vb">Birthday · optional</label><input class="kin" id="vb" placeholder="12 March"></div></div><div class="kf"><label for="va">Address · optional</label><input class="kin" id="va" placeholder="Street and suburb"></div>':'')+
      '<button class="klinkb" data-vmore>'+(st.vMore?'Fewer details':'More details · email, birthday, address')+'</button>'+
      '<div class="kf"><label for="vc">Came with · optional</label><input class="kin" id="vc" placeholder="A member’s name"></div>';
    var decPick=dec&&!st.dPick?lab('Who made a decision?')+'<div class="kcard list">'+PEOPLE.slice(2,5).map(function(p){return row(p.kind==='Visitor'?'il-greeter':'ob-profile',p.n,'',0,p.kind+' · '+p.last,pill('Choose',' data-dpick="'+p.id+'"',1));}).join('')+'</div><p class="klink">Not on the list? <button data-dpick="new">Fill in their details</button></p>':'';
    var main=hd(dec?'ob-heart':'il-greeter',dec?'Who made a decision?':'Welcome. Tell us who you are.',dec?'Recorded as a first-time decision today':'It takes a minute. An usher can help.')+mode+(dec&&!st.dPick?decPick:dec&&st.dPick!=='new'?row('ob-profile',(PEOPLE.filter(function(p){return p.id===st.dPick;})[0]||{}).n,'Chosen',0,'Recorded as a first-time decision today',pill('Change',' data-dpick=""')):form)+
      (dec?'':sw(st.vWa,'May '+CH.name+' stay in touch on WhatsApp?','A thank-you, service times and events. Reply STOP any time.','data-vwa')+sw(st.vApp,'And send me the Churpay app link','To give and check in from your phone','data-vapp'));
    var side=lab('What happens next')+(dec?row('ob-phone','A call this week','',0,'The new-converts team follows up')+row('ob-people','A welcome from the pastor’s team','',0,'From the pastor’s team')
      :row('ob-env','A thank-you tomorrow','',0,st.vWa?'On WhatsApp, from '+CH.name:'Only if they say yes to WhatsApp')+row('ob-calendar','An invite before next Sunday','',0,st.vWa?'On WhatsApp, on Friday':'Only if they say yes to WhatsApp')+row('ob-phone','The Churpay app','',0,st.vApp?'We’ll send a link now, with a thank-you':'Not sent')+row('ob-heart','No pressure to give','',0,'Today you’re our guest'))+
      '<div class="sp"></div>'+cta(dec?'Save their decision':'Save and check in',' data-vsave',0,dec&&!st.dPick);
    return page(split(main,side));}
  function visitorOk(){var dec=st.vMode==='decision';var nm=dec&&st.dPick&&st.dPick!=='new'?(PEOPLE.filter(function(p){return p.id===st.dPick;})[0]||{}).n:st.vName;var first=String(nm||'friend').split(' ')[0];
    if(dec)return okScreen('ob-heart','Welcome to the family, '+first+'.','First-time decision recorded · the new-converts team will call this week',[row('ob-phone','A call this week','',0,'The new-converts team follows up')],'visitor');
    return okScreen('il-greeter','Welcome, '+first+'.','You’re checked in · '+svcName()+(st.vApp&&st.vPhone?' · app link sent to '+st.vPhone:''),[row('ob-chair','Sit anywhere you like','',0,'An usher will walk you in'),row('ob-heart','No pressure to give','',0,'Today you’re our guest')].concat(st.vWa?[row('ob-env','A thank-you tomorrow','',0,'On WhatsApp, from '+CH.name)]:[]),'visitor');}
  function visiting(){return page(split(hd('ob-qr','Visiting from Raise Tabernacle','Their Churpay pass, scanned just now')+
      '<div class="kcard list">'+row('ob-house','Kgomotso Moloi','On Churpay',0,'Member at Raise Tabernacle, Soweto · phone ends 3392')+'</div>'+lab('Who’s with you today?')+chips([['Kgomotso',1],['Tumi',1],['Lesedi · kids',0]],'data-tg')+
      '<p class="kmut pad">They check in here as visitors. Their own church still sees their gifts.</p>',
      row('ob-church','Demo Church','Visiting',0,svcName())+'<div class="sp"></div>'+cta('Check in 2 people',' data-go="visitingok"')+cta('Cancel',' data-go="door"',1)));}
  function visitingOk(){return okScreen('ob-heart','Welcome, Kgomotso and Tumi.','Visiting from Raise Tabernacle · '+svcName()+' · 08:47',[row('ob-chair','Sit anywhere you like','',0,'An usher will walk you in')],'door');}

  // ===== 4. counting the offering: two approved counters, envelopes ticked, loose cash per fund, both PINs =====
  var ENV=[['e1','Thabo Mokoena','Tithe',500,'noted at the door'],['e2','Palesa Mokoena','Building fund',200,'recorded in the app'],['e3','Kagiso Mokoena','Tithe',150,'noted at the door']];
  function countTotals(){var e=0,n=0;ENV.forEach(function(x){if(st.cEnv[x[0]]){e+=x[3];n++;}});var l=0;FUNDS.forEach(function(f){var v=readMoney(st.cCash[f]);if(v>0)l+=v;});return {env:e,n:n,loose:l,all:e+l};}
  function count(){var t=countTotals();var ready=st.cRec&&st.cWit&&t.all>0;
    var main=hd('ob-coins','Count today’s offering',svcName()+' · count')+
      lab('Counted by')+'<div class="kf2"><div>'+'<p class="kmut sm">Recorder</p>'+chips(COUNTERS.map(function(c){return [c,st.cRec===c];}),'data-rec')+'</div><div><p class="kmut sm">Witness</p>'+chips(COUNTERS.filter(function(c){return c!==st.cRec;}).map(function(c){return [c,st.cWit===c];}),'data-wit')+'</div></div>'+
      lab('Envelopes members recorded · tick each one you find')+'<div class="kcard list">'+ENV.map(function(x){var on=!!st.cEnv[x[0]];return '<button class="krow tap tick'+(on?' on':'')+'" data-envt="'+x[0]+'" aria-pressed="'+on+'">'+ic('ob-env')+'<div class="kt"><b>'+E(x[1])+'</b><span><em class="'+(on?'':'need')+'">'+(on?'Found':'Not found yet')+'</em> · '+E(x[2])+' · '+E(x[4])+'</span></div><b class="num">'+money(x[3])+'</b></button>';}).join('')+'</div>'+
      lab('Loose cash per fund · everything not in a ticked envelope')+'<div class="kfunds">'+FUNDS.map(function(f){return '<div class="kf"><label for="cf'+f.length+'">'+E(f)+'</label><label class="kmoney sm"><span>R</span><input id="cf'+f.length+'" data-cash="'+E(f)+'" inputmode="decimal" placeholder="0,00" value="'+E(st.cCash[f])+'"></label></div>';}).join('')+'</div><p class="kmut sm">A comma for cents: 2 340,50</p>';
    var side=lab('Total counted')+'<p class="ktotal num" data-total>'+money(t.all)+'</p>'+
      '<div class="ksum"><div><span>Envelopes</span><b class="num" data-tenv>'+t.n+' of '+ENV.length+' found · '+money(t.env)+'</b></div><div><span>Loose cash</span><b class="num" data-tloose>'+money(t.loose)+'</b></div><div><span>Recorder</span><b>'+E(st.cRec||'Choose')+'</b></div><div><span>Witness</span><b>'+E(st.cWit||'Choose')+'</b></div></div>'+
      '<p class="kmut sm">Both counters confirm with their own PIN. The count goes to the admin confirm queue. Nothing is booked from this tablet.</p><div class="sp"></div>'+cta('Submit count · both PINs',' data-csubmit',0,!ready);
    return page(split(main,side));}
  function countOk(){var t=countTotals();return okScreen('ob-coins','Count saved.','On its way to the Money tab for approval · '+money(t.all),[row('ob-people',st.cRec+' and '+st.cWit,'',0,'Recorded and witnessed · 10:52'),row('ob-env',t.n+' of '+ENV.length+' envelopes found','',0,ENV.length-t.n?'An envelope not ticked stays with the church to check':'Every envelope found')],'idle');}

  // ===== 5. kids church: find the parent, choose the children, labels or bands, the pickup code =====
  var FAM=[['f1','Mokoena family','Lindiwe and Thabo · phone ends 8890',['Amahle','Sipho','Zinhle'],'Lindiwe Mokoena','Parent · 072 ••• 8890'],['f2','Khumalo family','Lerato and Sipho · phone ends 4567',['Kamo'],'Lerato Khumalo','Parent · 082 ••• 4567']];
  function kidsFind(){var q=st.kq.toLowerCase().trim();var m=q?FAM.filter(function(f){return (f[1]+' '+f[2]+' '+f[3].join(' ')).toLowerCase().indexOf(q)>=0;}):[];
    var main=steps(1)+hd('ob-child',m.length?'Which family?':'Find the parent','Kids church · '+svcName())+'<label class="ksearch">'+D('ob-profile')+'<input id="kkq" value="'+E(st.kq)+'" placeholder="Parent’s name or phone" autocomplete="off" aria-label="Parent’s name or phone"></label>'+
      (q?(m.length?'<div class="kcard list">'+m.map(function(f){return row('ob-house',f[1],'',0,f[2]+' · '+f[3].join(', '),pill('Choose',' data-fam="'+f[0]+'"',1),' data-fam="'+f[0]+'"');}).join('')+'</div>':'<p class="kmut lg pad">Nobody by that name yet.</p>'):'<p class="kmut lg pad">Try “Mokoena” or “8890”.</p>')+
      '<button class="ktile dashed wide" data-walk>'+D('ob-child')+'<b>Visiting family?</b><span>Check in a child who isn’t on Churpay</span></button>';
    var side='<div class="kempty">'+D('ob-child')+'<b>Find the parent first</b><span class="kmut">Their children show here, with rooms and allergies.</span></div>'+link('Collecting instead?','Pickup and release',' data-go="pickup"');
    return page(split(main,side),1);}
  function kids(){var f=FAM.filter(function(x){return x[0]===st.kFam;})[0];var sel=f[3].filter(function(k){return st.kSel[k];});
    var main=steps(2)+hd('ob-child','Who’s staying with us today?','Tap each child staying today.')+'<div class="kkids">'+f[3].map(function(k){var c=KIDS[k];var on=!!st.kSel[k];
      return '<button class="kkid'+(on?' on':'')+(c[3]?' off':'')+'" aria-pressed="'+on+'" '+(c[3]?'disabled':'data-kid="'+k+'"')+'>'+D('ob-child')+'<b>'+E(k)+'</b><span>'+E(c[0])+' · '+E(c[1])+'</span>'+(c[2]?'<em>'+E(c[2])+'</em>':'')+'</button>';}).join('')+
      '<button class="kkid dashed" data-walk><span class="plus">+</span><b>Add a child</b><span>Walk-in, not on this list</span></button></div>';
    var side=row('ob-house',f[4],'',0,f[5])+link('Not them?','Change parent',' data-go="kidsfind"')+lab('Rooms')+(sel.length?sel.map(function(k){return row('ob-chair',KIDS[k][1].split(' · ')[1]||'Room',KIDS[k][1].split(' · ')[0],0,k+(KIDS[k][2]?' · '+KIDS[k][2]:''));}).join(''):'<p class="kmut">Tap each child staying today.</p>')+
      lab('Checked in by')+chips([['Usher',st.kBy==='Usher'],['Teacher',st.kBy==='Teacher']],'data-by')+'<div class="sp"></div>'+cta(sel.length===1?'Check in 1 child':sel.length?'Check in '+sel.length+' children':'Check in children',' data-kcheck',0,!sel.length)+link('Collecting instead?','Pickup and release',' data-go="pickup"');
    return page(split(main,side),1);}
  function kidsDone(){var f=FAM.filter(function(x){return x[0]===st.kFam;})[0]||FAM[0];var sel=f[3].filter(function(k){return st.kSel[k];});if(!sel.length)sel=['Amahle','Sipho'];var left=sel.filter(function(k){return !st.bandsDone[k];}).length;
    var codeCard='<div class="kcode-card"><p class="kmut">Pickup code · '+E(f[1].replace(' family',''))+' family</p><p class="kbigcode num">4821</p><p class="kmut">Show it at pickup, or the usher scans it. It’s also in the parent’s Churpay app.</p></div>';
    var main=steps(3)+hd('ob-qr','Checked in','Kids church · '+svcName())+codeCard+
      (st.bands?'<p class="kstate">'+(left?'<b>Put a band on each child and scan it. Give the parent the stubs.</b>':'Every child has a band. Give the parent the stubs.')+'</p>':'<p class="kstate">'+sel.length+(sel.length===1?' label printing':' labels printing')+' on the Brother QL-820</p>');
    var side=(st.bands?lab('A band on each child')+sel.map(function(k){var d=st.bandsDone[k];return row('ob-child',k,d?'Band on':'No band yet',!d,d?'Band '+d:KIDS[k][1],d?'':pill('Scan the band',' data-band="'+k+'"',1));}).join('')
      :lab('What prints')+sel.map(function(k){return '<div class="klabel"><b>'+E(k)+' Mokoena</b><span>'+E(KIDS[k][1])+'</span><span>Parent Lindiwe · 072 ••• 8890'+(KIDS[k][2]?' · <strong>'+E(KIDS[k][2])+'</strong>':'')+'</span><i class="num">4821</i></div>';}).join(''))+
      '<div class="sp"></div><div class="kbtns">'+cta('Next family',' data-go="kidsfind" data-reset',0)+cta(st.bands?'Print labels instead':'Reprint labels',' data-toast="'+(st.bands?'Labels printing':'Labels printing again')+'"',1)+'</div>';
    return page(split(main,side),1);}

  // pickup: the code, then who may collect; never release on a name alone
  function pickup(){var full=st.code.length===4;var match=st.code==='4821';
    var keys='<div class="kpad">'+['1','2','3','4','5','6','7','8','9','','0','⌫'].map(function(k){return k?'<button class="kkey" data-key="'+k+'">'+k+'</button>':'<span></span>';}).join('')+'</div>';
    var main=hd('ob-qr','Enter the pickup code','On the label, the band stub or the parent’s app')+'<div class="kcodein'+(full&&!match?' bad':'')+'">'+[0,1,2,3].map(function(i){return '<span class="'+(i===st.code.length?'cur':'')+'">'+E(st.code[i]||'')+'</span>';}).join('')+'</div>'+
      (full&&!match?'<p class="kstate"><b>No child has this code.</b> Check it with the parent, or scan the band.</p>':'')+keys+cta(st.bands?'Or scan the band or the parent’s app':'Or scan the label or the parent’s app',' data-toast="Opens the camera"',1);
    var C=[['Lindiwe Mokoena','Registered guardian · 072 ••• 8890'],['Thabo Mokoena','Parent · 082 ••• 4410'],['Gogo Martha Mokoena','May collect · added by Lindiwe']];
    var side=match?lab('The children')+row('ob-child','Amahle Mokoena','Here',0,'Sunbeams · Room 2 · in since 08:51')+row('ob-child','Sipho Mokoena','Here',0,'Trailblazers · Room 3 · same code')+lab('Tap who is collecting')+
        C.map(function(c){var on=st.coll===c[0];return '<button class="krow tap'+(on?' on':'')+'" data-coll="'+E(c[0])+'" aria-pressed="'+on+'">'+ic('ob-profile')+'<div class="kt"><b>'+E(c[0])+'</b><span>'+E(c[1])+'</span></div></button>';}).join('')+
        '<div class="kwarn"><b>Wrong guardian?</b><span>Call the kids lead. Never release on a name alone.</span></div><div class="sp"></div>'+cta(st.coll?'Release Amahle and Sipho to '+st.coll.split(' ')[0]:'Tap who is collecting',' data-release',0,!st.coll)
      :'<div class="kempty">'+D('ob-child')+'<b>Pickup and release</b><span class="kmut">The children and their registered guardian show here once the code matches.</span><span class="kmut sm">Try 4821.</span></div>';
    return page(split(main,side),1);}
  function pickupOk(){return okScreen('ob-heart','Released to '+(st.coll||'Lindiwe').split(' ')[0]+'.','Amahle and Sipho · 10:41 · '+st.kidsIn+' kids still in',[row('ob-child','Amahle and Sipho','Gone home',0,'Lindiwe gets a WhatsApp: “Collected at 10:41”')],'pickup');}

  var S={
    idle:['Start screen','Door tablet',idle],door:['Check in','Door tablet',door],doorok:['Welcome','Door tablet',doorOk],
    visitor:['I’m new here','Visitors',visitor],visitorok:['Visitor welcome','Visitors',visitorOk],visiting:['Visiting family','Visitors',visiting],visitingok:['Visiting welcome','Visitors',visitingOk],
    count:['Count offering','Offering count',count],countok:['Count saved','Offering count',countOk],
    kidsfind:['Find the parent','Kids church',kidsFind],kids:['Choose children','Kids church',kids],kidsdone:['Pickup code','Kids church',kidsDone],
    pickup:['Enter the code','Pickup',pickup],pickupok:['Released','Pickup',pickupOk]
  };

  // ===== modals (inside the tablet, in the middle) =====
  function modal(html){return '<div class="kback" role="presentation"><div class="kmodal" role="dialog" aria-modal="true">'+html+'</div></div>';}
  var M={
    qr:function(){var q='',fin=function(x,y){if(!((x<7||x>13)&&(y<7||y>13))||(x>13&&y>13))return null;var a=x>13?x-14:x,b=y>13?y-14:y;return a===0||a===6||b===0||b===6||(a>=2&&a<=4&&b>=2&&b<=4);};
      for(var y=0;y<21;y++)for(var x=0;x<21;x++){var f=fin(x,y);var on=f===null?((x*31+y*17+x*y)%5<2):f;if(on)q+='<rect x="'+x+'" y="'+y+'" width="1" height="1"/>';}
      return modal('<div class="kmc"><svg class="kqr" viewBox="-1 -1 23 23" aria-label="Check-in QR">'+q+'</svg><h2>'+E(CH.name)+'</h2><p class="kmut lg">'+E(svcName())+' · scan with your phone to check in</p></div><div class="kmf">'+cta('Done',' data-close',1)+'</div>');},
    pass:function(){return modal('<div class="kmh">'+ic('ob-qr',1)+'<div class="kt"><h2>Scan their pass</h2><span>Hold the Churpay app’s pass up to the camera</span></div><button class="kx" data-close aria-label="Close">✕</button></div><div class="kcam">'+D('ob-qr')+'<span>Camera</span></div><div class="kmf">'+cta('Cancel',' data-close',1)+cta('Use the example pass',' data-go="visiting" data-close')+'</div>');},
    walk:function(){return modal('<div class="kmh">'+ic('ob-child',1)+'<div class="kt"><h2>Add a child</h2><span>Walk-in, not on Churpay</span></div><button class="kx" data-close aria-label="Close">✕</button></div><div class="kmb">'+
      '<div class="kf"><label for="w1">Child’s full name</label><input class="kin" id="w1" placeholder="Name" autocomplete="off"></div><div class="kf"><label for="w2">Guardian name</label><input class="kin" id="w2" placeholder="Name"></div><div class="kf"><label for="w3">Guardian phone</label><input class="kin" id="w3" inputmode="tel" placeholder="082 000 0000"></div><p class="kmut sm" data-werr></p></div>'+
      '<div class="kmf">'+cta('Cancel',' data-close',1)+cta('Check in this child',' data-wsave')+'</div>');},
    band:function(k){return modal('<div class="kmh">'+ic('ob-qr',1)+'<div class="kt"><h2>Scan the band on '+E(k)+'</h2><span>Hold the band’s QR code up to the camera.</span></div><button class="kx" data-close aria-label="Close">✕</button></div><div class="kcam">'+D('ob-qr')+'<span>Camera</span></div><div class="kmb"><div class="kf"><label for="bn">Or type the band number</label><input class="kin num" id="bn" maxlength="7" placeholder="0000000" inputmode="numeric"></div></div><div class="kmf">'+cta('Cancel',' data-close',1)+cta('Save the band',' data-bsave="'+E(k)+'"')+'</div>');},
    pin:function(){var who=st.pinFor==='rec'?st.cRec:st.cWit;return modal('<div class="kmh">'+ic('il-keys',1)+'<div class="kt"><h2>'+E(who)+'’s PIN</h2><span>'+(st.pinFor==='rec'?'Recorder · step 1 of 2':'Witness · step 2 of 2')+'</span></div><button class="kx" data-close aria-label="Close">✕</button></div><div class="kmb"><div class="kdots">'+[0,1,2,3].map(function(i){return '<i class="'+(i<st.pin.length?'on':'')+'"></i>';}).join('')+'</div><div class="kpad sm">'+['1','2','3','4','5','6','7','8','9','','0','⌫'].map(function(k){return k?'<button class="kkey" data-pk="'+k+'">'+k+'</button>':'<span></span>';}).join('')+'</div><p class="kmut sm" style="text-align:center">Any four numbers work in this demo.</p></div>');}
  };

  window.KIOSK={S:S,D:D,st:st,M:M,money:money,readMoney:readMoney,FAM:FAM,KIDS:KIDS};
})();
