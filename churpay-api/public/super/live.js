/* Live updates for the owner portal, the sales app and the staff page (founder 2026-10-08: "can we make crm and owner
   to be in real time"). One stream per open page: GET /api/super/stream, read with fetch so the sign-in travels in a
   header (never in the address). Each message says which table changed and which ids; pages listen with
   ChurpayLive.on(fn) and refetch what they show. After a dropped connection a {t:'resync'} tells every page to refresh
   once, so nothing missed while offline stays stale. */
(function(){
  'use strict';
  var TOKEN_KEY='churpay.super.token', listeners=[], backoff=1000, ctrl=null, wasDown=false, stopped=false, gen=0, timer=null;
  function token(){ try{ return localStorage.getItem(TOKEN_KEY)||''; }catch(_e){ return ''; } }
  function emit(ev){ listeners.slice().forEach(function(fn){ try{ fn(ev); }catch(_e){} }); }
  function setUp(up){ window.ChurpayLive.connected=up; document.documentElement.classList.toggle('live-on',up); }
  function handle(block){
    var data=block.split('\n').filter(function(l){ return l.indexOf('data:')===0; }).map(function(l){ return l.slice(5).trim(); }).join('');
    if(!data) return; var ev; try{ ev=JSON.parse(data); }catch(_e){ return; }
    if(ev.t==='hello'){ if(wasDown){ wasDown=false; emit({t:'resync'}); } return; }
    emit(ev);
  }
  function retry(){ setUp(false); wasDown=true; if(stopped||timer) return; timer=window.setTimeout(function(){ timer=null; connect(); }, backoff); backoff=Math.min(backoff*2,30000); }
  function connect(){
    if(stopped||!token()||!window.fetch||!window.TextDecoder) return;
    var mine=++gen; if(ctrl) try{ ctrl.abort(); }catch(_e){}
    ctrl=window.AbortController?new AbortController():null;
    fetch('/api/super/stream',{headers:{Authorization:'Bearer '+token(),Accept:'text/event-stream'},cache:'no-store',credentials:'same-origin',signal:ctrl?ctrl.signal:undefined})
      .then(function(res){
        if(res.status===401||res.status===403){ stopped=true; setUp(false); return; } // signed out: the page itself sends them to sign in
        if(!res.ok||!res.body) throw new Error('stream');
        backoff=1000; setUp(true);
        var reader=res.body.getReader(), dec=new TextDecoder(), buf='';
        function pump(){ return reader.read().then(function(r){ if(r.done) throw new Error('closed'); buf+=dec.decode(r.value,{stream:true}).replace(/\r/g,''); var parts=buf.split('\n\n'); buf=parts.pop(); parts.forEach(handle); return pump(); }); }
        return pump();
      })
      .catch(function(){ if(mine===gen) retry(); }); // an older connection that was replaced stays quiet
  }
  window.ChurpayLive={ on:function(fn){ if(typeof fn==='function') listeners.push(fn); }, connected:false };
  // a debounced refresh: many changes in a burst become one reload, and never more often than minGap
  window.ChurpayLive.debounce=function(fn, wait, minGap){ var t=null, last=0; return function(){ if(t) return; var delay=Math.max(wait||1500,(last+(minGap||0))-Date.now()); t=window.setTimeout(function(){ t=null; last=Date.now(); fn(); },delay); }; };
  // a phone that slept comes back: reconnect at once rather than waiting out the backoff
  document.addEventListener('visibilitychange',function(){ if(document.visibilityState==='visible'&&!window.ChurpayLive.connected&&!stopped){ backoff=1000; if(timer){ window.clearTimeout(timer); timer=null; } connect(); } });
  if(document.readyState==='loading') document.addEventListener('DOMContentLoaded',connect); else connect();
})();
