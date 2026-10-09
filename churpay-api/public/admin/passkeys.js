/* Passkeys for the portals (founder 2026-10-09): Face ID, Touch ID or Windows Hello instead of a password and a code.
   Shared by the admin portal and the owner, sales and staff portals. Talks to /api/passkeys.

   ChurpayPasskeys.supported()                      → true when this browser can do passkeys
   ChurpayPasskeys.signIn(portal)                   → the sign-in payload ({token, profile, ...}) or throws
   ChurpayPasskeys.add({token, label})              → registers this device for the signed-in person
   ChurpayPasskeys.list({token}) / remove({token,id})
   ChurpayPasskeys.mount(host, {token, compact})    → a "Passkeys" card: the devices, Add this device, Remove */
(function(){
  'use strict';
  var API='/api/passkeys';

  function b64uToBuf(s){ s=String(s||'').replace(/-/g,'+').replace(/_/g,'/'); while(s.length%4) s+='='; var bin=atob(s), out=new Uint8Array(bin.length); for(var i=0;i<bin.length;i++) out[i]=bin.charCodeAt(i); return out.buffer; }
  function bufToB64u(buf){ var bytes=new Uint8Array(buf), bin=''; for(var i=0;i<bytes.length;i++) bin+=String.fromCharCode(bytes[i]); return btoa(bin).replace(/\+/g,'-').replace(/\//g,'_').replace(/=+$/,''); }

  function supported(){
    try { return !!(window.PublicKeyCredential && navigator.credentials && window.isSecureContext); } catch(_e){ return false; }
  }
  function request(path, opts){
    opts=opts||{}; var headers={}; if(opts.token) headers.Authorization='Bearer '+opts.token; if(typeof opts.body!=='undefined') headers['Content-Type']='application/json';
    return fetch(API+path,{method:opts.method||'GET',headers:headers,credentials:'same-origin',body:typeof opts.body!=='undefined'?JSON.stringify(opts.body):undefined})
      .then(function(res){ return res.text().then(function(t){ var j=null; try{ j=t?JSON.parse(t):null; }catch(_e){} if(!res.ok) throw new Error((j&&j.error)||('HTTP '+res.status)); return j; }); });
  }

  // the server speaks JSON (base64url strings); older browsers need real buffers
  function creationOptions(o){
    if(window.PublicKeyCredential && PublicKeyCredential.parseCreationOptionsFromJSON) return PublicKeyCredential.parseCreationOptionsFromJSON(o);
    var out=Object.assign({},o); out.challenge=b64uToBuf(o.challenge); out.user=Object.assign({},o.user,{id:b64uToBuf(o.user.id)});
    out.excludeCredentials=(o.excludeCredentials||[]).map(function(c){ return Object.assign({},c,{id:b64uToBuf(c.id)}); }); return out;
  }
  function requestOptions(o){
    if(window.PublicKeyCredential && PublicKeyCredential.parseRequestOptionsFromJSON) return PublicKeyCredential.parseRequestOptionsFromJSON(o);
    var out=Object.assign({},o); out.challenge=b64uToBuf(o.challenge);
    out.allowCredentials=(o.allowCredentials||[]).map(function(c){ return Object.assign({},c,{id:b64uToBuf(c.id)}); }); return out;
  }
  function credentialJson(cred){
    if(cred && typeof cred.toJSON==='function') return cred.toJSON();
    var r=cred.response, out={id:cred.id,rawId:bufToB64u(cred.rawId),type:cred.type,authenticatorAttachment:cred.authenticatorAttachment||undefined,clientExtensionResults:cred.getClientExtensionResults?cred.getClientExtensionResults():{},response:{clientDataJSON:bufToB64u(r.clientDataJSON)}};
    if(r.attestationObject){ out.response.attestationObject=bufToB64u(r.attestationObject); if(r.getTransports) out.response.transports=r.getTransports(); }
    if(r.authenticatorData){ out.response.authenticatorData=bufToB64u(r.authenticatorData); out.response.signature=bufToB64u(r.signature); if(r.userHandle) out.response.userHandle=bufToB64u(r.userHandle); }
    return out;
  }
  function friendly(err){
    var n=String(err&&err.name||''), m=String(err&&err.message||'');
    if(n==='NotAllowedError') return new Error('The passkey was cancelled or timed out.');
    if(n==='InvalidStateError') return new Error('This device already has a passkey for this sign-in.');
    if(n==='SecurityError') return new Error('Passkeys only work on the portal’s own address over https.');
    return new Error(m||'The passkey did not work.');
  }

  function signIn(portal){
    if(!supported()) return Promise.reject(new Error('This browser cannot use passkeys.'));
    var challengeId;
    return request('/login/options',{method:'POST',body:{portal:portal==='super'?'super':'admin'}}).then(function(d){
      challengeId=d.challengeId;
      return navigator.credentials.get({publicKey:requestOptions(d.options)}).catch(function(e){
        // the usual reason on a first try: this device has no passkey for Churpay yet (founder 2026-10-09)
        if(String(e&&e.name)==='NotAllowedError') throw new Error('No passkey on this device yet, or the prompt was closed. Sign in with your password once, then add this device under '+(portal==='super'?'Account (owner: Admin › Staff access)':'Admin › Access')+' › Passkeys.');
        throw friendly(e); });
    }).then(function(cred){
      if(!cred) throw new Error('No passkey was chosen.');
      return request('/login/verify',{method:'POST',body:{challengeId:challengeId,response:credentialJson(cred)}});
    });
  }
  function add(o){
    o=o||{}; if(!supported()) return Promise.reject(new Error('This browser cannot use passkeys.'));
    var challengeId;
    return request('/register/options',{method:'POST',token:o.token,body:{}}).then(function(d){
      challengeId=d.challengeId;
      return navigator.credentials.create({publicKey:creationOptions(d.options)}).catch(function(e){ throw friendly(e); });
    }).then(function(cred){
      if(!cred) throw new Error('No passkey was made.');
      return request('/register/verify',{method:'POST',token:o.token,body:{challengeId:challengeId,label:o.label||deviceLabel(),response:credentialJson(cred)}});
    });
  }
  function list(o){ return request('/',{token:o.token}).then(function(d){ return (d&&d.passkeys)||[]; }); }
  function remove(o){ return request('/'+encodeURIComponent(o.id),{method:'DELETE',token:o.token}); }
  function deviceLabel(){
    var ua=navigator.userAgent||'';
    if(/iPhone/.test(ua)) return 'iPhone'; if(/iPad/.test(ua)) return 'iPad'; if(/Android/.test(ua)) return 'Android phone';
    if(/Macintosh/.test(ua)) return 'Mac'; if(/Windows/.test(ua)) return 'Windows PC'; return 'This device';
  }
  function when(v){ var d=new Date(v); return isNaN(d)?'':d.toLocaleDateString('en-ZA',{timeZone:'Africa/Johannesburg',day:'numeric',month:'short',year:'numeric'}); }

  /* the card on each person's own account page */
  function make(tag, cls, text){ var n=document.createElement(tag); if(cls) n.className=cls; if(typeof text!=='undefined'&&text!==null) n.textContent=String(text); return n; }
  function mount(host, o){
    if(!host) return; o=o||{}; var token=typeof o.token==='function'?o.token():o.token;
    while(host.firstChild) host.removeChild(host.firstChild);
    var card=make('section','card pk-card'); card.appendChild(make('h3','','Passkeys'));
    card.appendChild(make('div','sub','Sign in with your face, finger or device PIN instead of a password and a code. Add each phone or computer you use.'));
    var rows=make('div','rows pk-rows'); card.appendChild(rows);
    var note=make('p','fine pk-note'); card.appendChild(note);
    var bar=make('div','pk-actions'); var addBtn=make('button','btn primary'); addBtn.type='button'; addBtn.textContent='Add this device'; bar.appendChild(addBtn); card.appendChild(bar);
    host.appendChild(card);
    if(!supported()){ addBtn.disabled=true; note.textContent='This browser cannot make passkeys. Use Safari, Chrome or Edge on a phone or computer with a screen lock.'; }
    function say(t, bad){ note.textContent=t||''; note.style.color=bad?'var(--bad,#b42318)':''; }
    function draw(items){
      while(rows.firstChild) rows.removeChild(rows.firstChild);
      if(!items.length){ rows.appendChild(make('p','sub','No passkeys yet. Add this device to sign in without a password next time.')); return; }
      items.forEach(function(p){
        var r=make('div','pk-row'); var span=make('span'); span.appendChild(make('b','',p.label||'Device')); span.appendChild(make('small','','Added '+when(p.createdAt)+(p.lastUsedAt?' · last used '+when(p.lastUsedAt):'')+(p.backedUp?' · synced':''))); r.appendChild(span);
        var rm=make('button','btn ghost'); rm.type='button'; rm.textContent='Remove'; rm.addEventListener('click',function(){
          if(!window.confirm('Remove this passkey? That device will need the password again.')) return;
          rm.disabled=true; remove({token:token,id:p.id}).then(load).catch(function(e){ rm.disabled=false; say(e.message,true); });
        }); r.appendChild(rm); rows.appendChild(r);
      });
    }
    function load(){ return list({token:token}).then(draw).catch(function(e){ say(e.message,true); }); }
    addBtn.addEventListener('click',function(){
      var label=window.prompt('What should this device be called?', deviceLabel()); if(label===null) return;
      addBtn.disabled=true; say('Follow your device’s prompt…');
      add({token:token,label:label}).then(function(){ say('Passkey added. Next time choose “Sign in with a passkey”.'); return load(); })
        .catch(function(e){ say(e.message,true); }).then(function(){ addBtn.disabled=!supported(); });
    });
    load();
  }

  window.ChurpayPasskeys={supported:supported,signIn:signIn,add:add,list:list,remove:remove,mount:mount,deviceLabel:deviceLabel};
})();
