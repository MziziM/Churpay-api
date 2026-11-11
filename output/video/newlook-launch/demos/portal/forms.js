// Forms and modals in the new look. Rules kept from the live product:
// - a modal sits in the middle, with one Sunday objects drawing at the top;
// - it never closes on an outside click (only ×, Cancel, saving or Esc);
// - money takes a comma for cents ("1 500,50") and is read with readMoney, never by stripping commas;
// - status is a word, actions are pill buttons, red only for removing.
(function(){
  var css=`
.fm-back{position:fixed;inset:0;z-index:50;background:rgba(18,21,20,.38);backdrop-filter:blur(2px);display:grid;place-items:center;padding:max(16px,env(safe-area-inset-top,0px)) max(16px,env(safe-area-inset-right,0px)) max(16px,env(safe-area-inset-bottom,0px)) max(16px,env(safe-area-inset-left,0px));opacity:0;transition:opacity .2s cubic-bezier(.2,.7,.2,1)}
.fm-back.on{opacity:1}
.fm{width:100%;max-width:560px;max-height:calc(100vh - 32px);overflow:auto;background:var(--white);border-radius:24px;box-shadow:0 30px 80px rgba(18,21,20,.22);transform:scale(.98) translateY(6px);transition:transform .25s cubic-bezier(.2,.7,.2,1)}
.fm-back.on .fm{transform:none}
.fm.sm{max-width:420px}
.fm-hd{display:flex;align-items:center;gap:14px;padding:20px 22px 16px;border-bottom:1px solid var(--line)}
.fm-hd .art svg{width:52px;height:52px}
.fm-hd h2{flex:1;font-size:22px;font-weight:600;letter-spacing:-.02em;margin:0}
.fm-hd p{color:var(--muted);font-size:14px;margin-top:2px}
.fm-x{all:unset;cursor:pointer;width:38px;height:38px;border-radius:50%;border:1px solid var(--line);display:grid;place-items:center;font-size:15px;flex:none}
.fm-x:hover{border-color:var(--ink)}
.fm-bd{padding:20px 22px;display:flex;flex-direction:column;gap:16px}
.fm-ft{display:flex;justify-content:flex-end;gap:8px;padding:14px 22px 20px;border-top:1px solid var(--line)}
.fm-ft .left{margin-right:auto}
.fm-c{text-align:center;padding:28px 26px 8px;display:flex;flex-direction:column;align-items:center;gap:6px}
.fm-c .art svg{width:96px;height:96px;margin-bottom:6px}
.fm-c h2{font-size:24px;font-weight:600;letter-spacing:-.02em;margin:0}
.fm-c p{color:var(--muted);font-size:15px;max-width:34ch}
.fm-c + .fm-ft{border-top:0;justify-content:center;padding-top:16px}
/* fields */
.f{display:flex;flex-direction:column;gap:6px;min-width:0}
.f > label,.f > .lb{font-size:13.5px;font-weight:500}
.f small{font-size:12.5px;color:var(--muted)}
.f small.err{color:#B3261E;font-weight:500}
.f2{display:grid;grid-template-columns:1fr 1fr;gap:14px}
@media (max-width:520px){.f2{grid-template-columns:1fr}}
.in{height:46px;border:1px solid var(--line);border-radius:12px;background:var(--white);padding:0 14px;font:15px var(--sans);color:var(--ink);width:100%;box-sizing:border-box;transition:border-color .2s,box-shadow .2s}
.in:hover{border-color:#C9CEC9}
.in:focus{outline:none;border-color:var(--ink);box-shadow:0 0 0 3px var(--teal-pale)}
.in.bad{border-color:#B3261E;box-shadow:0 0 0 3px #FBE9E7}
textarea.in{height:auto;min-height:92px;padding:12px 14px;resize:vertical;line-height:1.45}
select.in{appearance:none;background-image:linear-gradient(45deg,transparent 50%,var(--ink) 50%),linear-gradient(135deg,var(--ink) 50%,transparent 50%);background-position:calc(100% - 20px) 20px,calc(100% - 15px) 20px;background-size:5px 5px;background-repeat:no-repeat;padding-right:36px}
.money{display:flex;align-items:center;height:56px;border:1px solid var(--line);border-radius:12px;padding:0 14px;gap:6px;transition:border-color .2s,box-shadow .2s}
.money:focus-within{border-color:var(--ink);box-shadow:0 0 0 3px var(--teal-pale)}
.money.bad{border-color:#B3261E;box-shadow:0 0 0 3px #FBE9E7}
.money span{font-size:18px;color:var(--muted);font-weight:500}
.money input{all:unset;flex:1;font:300 28px var(--sans);letter-spacing:-.02em;font-variant-numeric:tabular-nums;min-width:0}
.choice{display:flex;gap:6px;flex-wrap:wrap}
.choice button{all:unset;cursor:pointer;height:36px;padding:0 14px;border-radius:999px;border:1px solid var(--line);font-size:14px;display:inline-flex;align-items:center;transition:background .2s,border-color .2s,color .2s}
.choice button:hover{border-color:var(--ink)}
.choice button[aria-pressed="true"]{background:var(--teal-pale);color:var(--teal-ink);border-color:var(--teal);font-weight:600}
.tilesf{display:grid;grid-template-columns:repeat(3,1fr);gap:8px}
.tilesf button{all:unset;cursor:pointer;border:1.5px solid var(--line);border-bottom-width:3px;border-radius:14px;padding:12px;display:flex;flex-direction:column;align-items:center;gap:4px;font-size:13.5px;font-weight:500;text-align:center;transition:border-color .2s,background .2s}
.tilesf button svg{width:40px;height:40px}
.tilesf button[aria-pressed="true"]{border-color:var(--teal);background:var(--teal-pale)}
.tilesf button[aria-pressed="true"] svg.o .paper{fill:var(--teal-pale)}
.sw{display:flex;align-items:center;justify-content:space-between;gap:12px;padding:12px 14px;border:1px solid var(--line);border-radius:12px}
.sw b{display:block;font-weight:500;font-size:14.5px}.sw span{font-size:12.5px;color:var(--muted)}
.tog{all:unset;cursor:pointer;width:44px;height:26px;border-radius:999px;background:#D7DBD8;position:relative;flex:none;transition:background .2s}
.tog::after{content:"";position:absolute;top:3px;left:3px;width:20px;height:20px;border-radius:50%;background:#fff;box-shadow:0 1px 2px rgba(0,0,0,.2);transition:transform .2s cubic-bezier(.2,.7,.2,1)}
.tog[aria-checked="true"]{background:var(--ink)}
.tog[aria-checked="true"]::after{transform:translateX(18px)}
.drop{border:1.5px dashed #C9CEC9;border-radius:14px;padding:18px;display:flex;align-items:center;gap:14px;cursor:pointer;transition:border-color .2s,background .2s}
.drop:hover{border-color:var(--ink);background:var(--soft)}
.drop svg{width:44px;height:44px}
.drop b{display:block;font-size:14.5px;font-weight:500}.drop span{font-size:12.5px;color:var(--muted)}
.pick{border:1px solid var(--line);border-radius:12px;overflow:hidden}
.pick .in{border:0;border-bottom:1px solid var(--line);border-radius:0;box-shadow:none}
.pick ul{list-style:none;margin:0;padding:4px;max-height:168px;overflow:auto}
.pick li{display:flex;align-items:center;gap:10px;padding:8px 10px;border-radius:10px;cursor:pointer;font-size:14.5px}
.pick li:hover,.pick li.on{background:var(--soft)}
.pick li .av{margin:0}
.pick li small{margin-left:auto;font:12px var(--mono);color:var(--muted)}
.steps3{display:flex;gap:6px}.steps3 i{flex:1;height:4px;border-radius:999px;background:var(--soft)}.steps3 i.on{background:var(--ink)}
.rbtn.danger,.btn.danger{background:#B3261E;color:#fff;border-color:#B3261E}
.check{display:flex;gap:10px;align-items:flex-start;font-size:14px;cursor:pointer}
.check input{width:18px;height:18px;accent-color:#121514;margin-top:1px}
.fm-toast{position:fixed;left:50%;bottom:max(24px,env(safe-area-inset-bottom,0px));transform:translate(-50%,20px);background:var(--ink);color:var(--white);padding:10px 18px;border-radius:999px;font-size:14px;opacity:0;transition:opacity .2s,transform .25s cubic-bezier(.2,.7,.2,1);z-index:60;pointer-events:none}
.fm-toast.on{opacity:1;transform:translate(-50%,0)}
@media (prefers-reduced-motion:reduce){.fm-back,.fm,.tog::after{transition:none}}
`;
  var st=document.createElement('style'); st.textContent=css; document.head.appendChild(st);
  var E=function(s){return String(s).replace(/[&<>"]/g,function(c){return {'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;'}[c];});};
  function draw(k){var A={'ob-heart':'heart','ob-phone':'phone','ob-cash':'cash'};return A[k]&&window.objSvg?objSvg(A[k]):(window.objAllSvg?objAllSvg(k):'');}
  // South African money: a comma (or point) followed by 1–2 digits is the cents; spaces group thousands
  function readMoney(t){t=String(t||'').replace(/\s| /g,'').replace(/^R/i,'');var m=t.match(/^(\d*)(?:[.,](\d{0,2}))?$/);if(!m)return NaN;return Number(m[1]||0)+(m[2]?Number((m[2]+'0').slice(0,2))/100:0);}
  function showMoney(n){var p=n.toFixed(2).split('.');return Number(p[0]).toLocaleString('en-ZA').replace(/[, ]/g,' ')+','+p[1];}
  window.readMoney=readMoney;

  var open=null,lastFocus=null;
  function close(){if(!open)return;var b=open;open=null;b.classList.remove('on');setTimeout(function(){b.remove();},200);document.removeEventListener('keydown',onKey);if(lastFocus&&lastFocus.focus)lastFocus.focus();}
  function onKey(e){if(e.key==='Escape')close();}
  function modal(html,size){
    if(open)close();
    lastFocus=document.activeElement;
    var b=document.createElement('div');b.className='fm-back';b.setAttribute('role','presentation');
    b.innerHTML='<div class="fm'+(size?' '+size:'')+'" role="dialog" aria-modal="true">'+html+'</div>';
    document.body.appendChild(b);open=b;
    // an outside click never closes it: only ×, Cancel, saving or Esc
    b.querySelectorAll('[data-close]').forEach(function(x){x.addEventListener('click',close);});
    document.addEventListener('keydown',onKey);
    requestAnimationFrame(function(){b.classList.add('on');var f=b.querySelector('input,textarea,select,button.tog,.choice button');if(f)f.focus();});
    wire(b);return b;
  }
  function hd(art,title,sub){return '<div class="fm-hd"><span class="art">'+draw(art)+'</span><div style="flex:1"><h2>'+E(title)+'</h2>'+(sub?'<p>'+E(sub)+'</p>':'')+'</div><button class="fm-x" data-close aria-label="Close">✕</button></div>';}
  function ft(primary,opts){opts=opts||{};return '<div class="fm-ft">'+(opts.left||'')+'<button class="btn ghost" data-close>Cancel</button><button class="btn '+(opts.danger?'danger':'solid')+'" data-save>'+E(primary)+'</button></div>';}
  function toast(m){var t=document.querySelector('.fm-toast');if(!t){t=document.createElement('div');t.className='fm-toast';t.setAttribute('role','status');document.body.appendChild(t);}t.textContent=m;t.classList.add('on');clearTimeout(t._t);t._t=setTimeout(function(){t.classList.remove('on');},1900);}
  function notice(art,title,text,btn){modal('<div class="fm-c"><span class="art">'+draw(art)+'</span><h2>'+E(title)+'</h2><p>'+E(text)+'</p></div><div class="fm-ft"><button class="btn solid" data-close>'+E(btn||'Done')+'</button></div>','sm');}

  // behaviour shared by every form: pills, tiles, toggles, money, member picker, required fields
  function wire(root){
    root.querySelectorAll('.choice,.tilesf').forEach(function(g){g.querySelectorAll('button').forEach(function(x){x.addEventListener('click',function(e){e.preventDefault();g.querySelectorAll('button').forEach(function(y){y.setAttribute('aria-pressed',y===x?'true':'false');});});});});
    root.querySelectorAll('.tog').forEach(function(t){t.addEventListener('click',function(e){e.preventDefault();t.setAttribute('aria-checked',t.getAttribute('aria-checked')==='true'?'false':'true');});});
    root.querySelectorAll('.money input').forEach(function(i){i.addEventListener('blur',function(){var n=readMoney(i.value);if(i.value&&!isNaN(n))i.value=showMoney(n);});});
    root.querySelectorAll('.pick').forEach(function(p){var q=p.querySelector('input'),li=[].slice.call(p.querySelectorAll('li'));q.addEventListener('input',function(){var v=q.value.toLowerCase();li.forEach(function(x){x.hidden=v&&x.textContent.toLowerCase().indexOf(v)<0;});});li.forEach(function(x){x.addEventListener('click',function(){li.forEach(function(y){y.classList.toggle('on',y===x);});q.value=x.getAttribute('data-name');});});});
    root.querySelectorAll('.drop').forEach(function(d){d.addEventListener('click',function(){d.querySelector('b').textContent='slip-electricity-oct.jpg';d.querySelector('span').textContent='Added · 240 KB';});});
    var save=root.querySelector('[data-save]');
    if(save)save.addEventListener('click',function(){
      var bad=null;
      root.querySelectorAll('[data-req]').forEach(function(f){var inp=f.querySelector('input,select,textarea');var v=inp?inp.value.trim():'';var isMoney=!!f.querySelector('.money');var ok=v&&(!isMoney||readMoney(v)>0);var msg=f.querySelector('small.err');
        if(!ok){if(!msg){msg=document.createElement('small');msg.className='err';f.appendChild(msg);}msg.textContent=f.getAttribute('data-req');(inp.closest('.money')||inp).classList.add('bad');bad=bad||inp;}
        else{if(msg)msg.remove();(inp.closest('.money')||inp).classList.remove('bad');}});
      if(bad){bad.focus();return;}
      var done=root.querySelector('.fm').getAttribute('data-done')||'';var d=done.split('|');
      close();setTimeout(function(){if(d[0]==='toast')toast(d[1]);else notice(d[0],d[1],d[2]);},220);
    });
  }

  var MEMBERS=[['Lerato Khumalo','LK','082 ••• 4567'],['Sipho Khumalo','SK','083 ••• 0203'],['Palesa Mokoena','PM','071 ••• 1188'],['Thabo Ndlovu','TN','060 ••• 7721'],['Kagiso Mokoena','KM','072 ••• 9034']];
  var picker=function(ph){return '<div class="pick"><input class="in" placeholder="'+E(ph)+'" aria-label="'+E(ph)+'"><ul>'+MEMBERS.map(function(m){return '<li data-name="'+E(m[0])+'"><span class="av">'+m[1]+'</span>'+E(m[0])+'<small>'+m[2]+'</small></li>';}).join('')+'</ul></div>';};

  var FORMS={
    expense:function(){var b=modal(hd('ob-statement','Add expense','What the church paid, with its slip')+
      '<div class="fm-bd"><div class="f" data-req="Type what it was for."><label for="fx1">What was it for?</label><input class="in" id="fx1" placeholder="Electricity for October"></div>'+
      '<div class="f" data-req="Type the amount, for example 2 840,00."><label for="fx2">Amount</label><div class="money"><span>R</span><input id="fx2" inputmode="decimal" placeholder="0,00"></div><small>A comma for cents: 1 500,50</small></div>'+
      '<div class="f2"><div class="f"><label for="fx3">Fund</label><select class="in" id="fx3"><option>General</option><option>Building fund</option><option>Feeding scheme</option><option>Missions</option></select></div><div class="f"><label for="fx4">Date paid</label><input class="in" id="fx4" type="date" value="2026-10-09"></div></div>'+
      '<div class="f"><span class="lb">Paid by</span><div class="choice"><button aria-pressed="true">EFT</button><button aria-pressed="false">Card</button><button aria-pressed="false">Cash</button></div></div>'+
      '<div class="f"><span class="lb">Slip</span><div class="drop">'+draw('ob-camera')+'<div><b>Add a photo or PDF of the slip</b><span>Tap to choose · up to 10 MB</span></div></div></div>'+
      '<div class="sw"><div><b>Needs approval</b><span>Pastor S. Mokoena approves before it is paid</span></div><button class="tog" role="switch" aria-checked="true" aria-label="Needs approval"></button></div></div>'+
      ft('Add expense'));b.querySelector('.fm').setAttribute('data-done','ob-statement|Expense added|Pastor S. Mokoena will see it under Needs approval.');},
    member:function(){var b=modal(hd('ob-people','Add member','Step 1 of 2 · who they are')+
      '<div class="fm-bd"><div class="steps3"><i class="on"></i><i></i></div><div class="f2"><div class="f" data-req="Type a first name."><label for="fm1">First name</label><input class="in" id="fm1" autocomplete="off"></div><div class="f" data-req="Type a surname."><label for="fm2">Surname</label><input class="in" id="fm2" autocomplete="off"></div></div>'+
      '<div class="f"><label for="fm3">Cellphone</label><input class="in" id="fm3" inputmode="tel" placeholder="082 123 4567"><small>For WhatsApp receipts and the app</small></div>'+
      '<div class="f"><span class="lb">They are</span><div class="tilesf"><button aria-pressed="true">'+draw('ob-profile')+'Member</button><button aria-pressed="false">'+draw('ob-child')+'Child</button><button aria-pressed="false">'+draw('il-greeter')+'Visitor</button></div></div>'+
      '<div class="f"><span class="lb">Household</span><div class="choice"><button aria-pressed="false">New household</button><button aria-pressed="true">Join Khumalo</button><button aria-pressed="false">Choose…</button></div></div>'+
      '<label class="check"><input type="checkbox" checked> Send them the app link on WhatsApp</label></div>'+
      ft('Next: groups and serving'));b.querySelector('.fm').setAttribute('data-done','ob-people|Member added|They are in the Khumalo household and will get the app link on WhatsApp.');},
    witness:function(){var b=modal(hd('ob-cash','Witness the cash count','Sun 11 Oct · 07:30 service')+
      '<div class="fm-bd"><div class="sw"><div><b>Counted</b><span>by Lerato Khumalo at 07:46</span></div><b class="num" style="font-size:20px">R2 340,00</b></div>'+
      '<div class="f" data-req="Choose who is witnessing."><span class="lb">Who is witnessing?</span>'+picker('Search a name')+'</div>'+
      '<div class="f"><label for="fw2">Your count</label><div class="money"><span>R</span><input id="fw2" inputmode="decimal" value="2 340,00"></div><small>Must match the first count to approve</small></div></div>'+
      ft('Approve count'));b.querySelector('.fm').setAttribute('data-done','ob-cash|Count approved|R2 340,00 is ready to bank. The deposit slip goes under Cash giving.');},
    look:function(){var b=modal(hd('ob-camera','Change the look','What members see on Home')+
      '<div class="fm-bd"><div class="f"><span class="lb">Cover photo</span><div class="drop">'+draw('ob-camera')+'<div><b>Choose a new cover</b><span>Wide photo of your building or your people</span></div></div></div>'+
      '<div class="f"><label for="fl2">Welcome line</label><textarea class="in" id="fl2" maxlength="140">Welcome home. Sunday service at 07:30.</textarea><small>Up to 140 characters</small></div>'+
      '<div class="f"><span class="lb">Picture colour</span><div class="choice"><button aria-pressed="true">Churpay teal</button><button aria-pressed="false">Soweto sunset</button><button aria-pressed="false">Highveld</button><button aria-pressed="false">Grey only</button></div></div></div>'+
      ft('Save the look'));b.querySelector('.fm').setAttribute('data-done','toast|Saved. Members see the new look on Home.');},
    roster:function(){var b=modal(hd('ob-chair','Add roster','Sun 18 Oct · 07:30 first service')+
      '<div class="fm-bd"><div class="f"><span class="lb">Team</span><div class="choice"><button aria-pressed="true">Ushers</button><button aria-pressed="false">Worship</button><button aria-pressed="false">Media</button><button aria-pressed="false">Kids church</button></div></div>'+
      '<div class="f" data-req="Choose at least one person."><span class="lb">Who serves</span>'+picker('Search the team')+'</div>'+
      '<label class="check"><input type="checkbox" checked> Remind them on WhatsApp the day before</label></div>'+
      ft('Save roster'));b.querySelector('.fm').setAttribute('data-done','ob-greeter|Roster saved|The team gets a reminder on Saturday.');},
    remove:function(){var b=modal('<div class="fm-c"><span class="art">'+draw('ob-statement')+'</span><h2>Remove this expense?</h2><p>Sound repairs, R850,00 on 6 Oct. It goes to Removed for 30 days, then it is gone.</p></div><div class="fm-ft"><button class="btn ghost" data-close>Keep it</button><button class="btn danger" data-save>Remove</button></div>','sm');b.querySelector('.fm').setAttribute('data-done','toast|Removed. Undo it under Removed for 30 days.');},
    notice:function(){notice('ob-heart','Gift recorded','R500,00 to the tithe from Lerato Khumalo. Her WhatsApp receipt is on its way.','Done');},
    toast:function(){toast('Saved');}
  };
  window.FM={open:function(k){if(FORMS[k])FORMS[k]();},toast:toast,notice:notice,FORMS:FORMS,wire:wire,picker:picker,draw:draw};
})();
