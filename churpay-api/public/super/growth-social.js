/* Growth › Social: the #NeverMiss campaign plan (founder 2026-10-25: 'remove old social and add nevermiss campaign';
   it replaced the 90-day social plan of 2026-10-19), as a portal page on the pill. Owner only. */
(function(){
  function render(){ var host=document.getElementById('suGrowthSocial'); if(!host||!window.LockUI||host.getAttribute('data-done')) return; host.setAttribute('data-done','1');
    LockUI.planPage(host,{path:'/growth/social-plan',title:'#NeverMiss'}); }
  if(document.readyState==='loading') document.addEventListener('DOMContentLoaded',render); else render();
  window.addEventListener('load',render);
})();
