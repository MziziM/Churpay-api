/* Growth › Social (founder 2026-10-19: 'add on growth'): the 90-day social plan, with its scripts, as a portal page
   on the pill (founder: 'i dont like the way share raise, launch and social open is not our ui/ux'). Owner only. */
(function(){
  function render(){ var host=document.getElementById('suGrowthSocial'); if(!host||!window.LockUI||host.getAttribute('data-done')) return; host.setAttribute('data-done','1');
    LockUI.planPage(host,{path:'/growth/social-plan',title:'Social · 90 days'}); }
  if(document.readyState==='loading') document.addEventListener('DOMContentLoaded',render); else render();
  window.addEventListener('load',render);
})();
