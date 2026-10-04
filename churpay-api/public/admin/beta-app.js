/* Churpay admin beta — the portal app. Served as /admin/beta-app.js?v=<content hash> (see src/index.js betaShell); beta.html stays tiny. */
(function(){
  function cssToken(name, fallback){
    var value='';
    try{ value=getComputedStyle(document.documentElement).getPropertyValue(name).trim(); }catch(_e){}
    return value || fallback;
  }
  var chartTeal=cssToken('--chart-data','teal'), chartTealDark=cssToken('--chart-data-dark','darkcyan'), chartTealMid=cssToken('--chart-data-mid','mediumaquamarine'), chartTealSoft=cssToken('--chart-data-soft','aquamarine'), chartCoral=cssToken('--coral','coral'), chartAmber=cssToken('--amber','peru');
  var chartMuted=cssToken('--muted','slategray'), chartFaint=cssToken('--faint','lightslategray'), chartInk=cssToken('--ink','black'), chartGrid=cssToken('--line2','gainsboro'), chartFill=cssToken('--chart-fill','honeydew'), chartLabel=cssToken('--icon','slategray'), chartCard=cssToken('--card','white');
  function installChartFallback(){
    if(window.Chart) return;
    function prepareCanvas(canvas){
      var rect = canvas.getBoundingClientRect();
      var parent = canvas.parentElement || {};
      var w = Math.max(220, Math.round(rect.width || parent.clientWidth || 320));
      var h = Math.max(120, Math.round(rect.height || parent.clientHeight || 170));
      var dpr = window.devicePixelRatio || 1;
      canvas.width = Math.round(w * dpr);
      canvas.height = Math.round(h * dpr);
      canvas.style.width = w + 'px';
      canvas.style.height = h + 'px';
      var ctx = canvas.getContext('2d');
      ctx.setTransform(dpr,0,0,dpr,0,0);
      ctx.clearRect(0,0,w,h);
      return { ctx:ctx, w:w, h:h };
    }
    function valuesFrom(config){
      var datasets = config && config.data && Array.isArray(config.data.datasets) ? config.data.datasets : [];
      return datasets.map(function(ds){ return Array.isArray(ds.data) ? ds.data : []; });
    }
    function roundedRect(ctx,x,y,w,h,r){
      r=Math.max(0, Math.min(r || 0, Math.abs(w)/2, Math.abs(h)/2));
      ctx.beginPath();
      ctx.moveTo(x+r,y);
      ctx.lineTo(x+w-r,y);
      ctx.quadraticCurveTo(x+w,y,x+w,y+r);
      ctx.lineTo(x+w,y+h-r);
      ctx.quadraticCurveTo(x+w,y+h,x+w-r,y+h);
      ctx.lineTo(x+r,y+h);
      ctx.quadraticCurveTo(x,y+h,x,y+h-r);
      ctx.lineTo(x,y+r);
      ctx.quadraticCurveTo(x,y,x+r,y);
      ctx.closePath();
    }
    function drawLine(canvas,config){
      var p=prepareCanvas(canvas),ctx=p.ctx,w=p.w,h=p.h,data=valuesFrom(config)[0] || [];
      if(!data.length) return;
      var min=Math.min(0,Math.min.apply(null,data)),max=Math.max(1,Math.max.apply(null,data)),span=Math.max(1,max-min),pad=18;
      ctx.strokeStyle=chartGrid;ctx.lineWidth=1;
      for(var i=0;i<4;i++){var y=pad+(h-pad*2)*(i/3);ctx.beginPath();ctx.moveTo(pad,y);ctx.lineTo(w-pad,y);ctx.stroke();}
      ctx.beginPath();ctx.lineWidth=3;ctx.lineCap='round';ctx.lineJoin='round';ctx.strokeStyle=config.data.datasets[0].borderColor || chartTeal;
      data.forEach(function(v,i){var x=pad+(w-pad*2)*(i/Math.max(1,data.length-1));var y=h-pad-((v-min)/span)*(h-pad*2);if(i)ctx.lineTo(x,y);else ctx.moveTo(x,y);});
      ctx.stroke();
      ctx.lineTo(w-pad,h-pad);ctx.lineTo(pad,h-pad);ctx.closePath();ctx.fillStyle=chartFill;ctx.fill();
    }
    function drawBar(canvas,config){
      var p=prepareCanvas(canvas),ctx=p.ctx,w=p.w,h=p.h,sets=valuesFrom(config),labels=(config && config.data && config.data.labels) || [],horizontal=config && config.options && config.options.indexAxis==='y';
      if(!sets.length || !sets[0].length) return;
      var allValues=sets.reduce(function(acc,set){ return acc.concat(set); },[]);
      var max=Math.max.apply(null,allValues),pad=18;
      ctx.font="600 11px 'Codec Pro',sans-serif";ctx.fillStyle=chartMuted;
      if(horizontal){
        var labelW=72,row=(h-pad*2)/sets[0].length;
        sets[0].forEach(function(v,i){var y=pad+row*i+row*.5,barW=(w-labelW-pad*2)*(v/Math.max(1,max));ctx.fillText(labels[i] || '',pad,y+4);ctx.fillStyle=chartTeal;roundedRect(ctx,labelW+pad,y-7,barW,14,999);ctx.fill();ctx.fillStyle=chartMuted;});
      }else{
        var groups=sets[0].length,groupW=(w-pad*2)/groups,barW=Math.min(18,groupW/(sets.length+1));
        sets.forEach(function(data,si){ctx.fillStyle=si?chartTeal:chartTealSoft;data.forEach(function(v,i){var x=pad+i*groupW+si*(barW+4)+groupW*.24,y=h-pad-(v/Math.max(1,max))*(h-pad*2);roundedRect(ctx,x,y,barW,h-pad-y,8);ctx.fill();});});
      }
    }
    function drawDonut(canvas,config){
      var dataset = config && config.data && config.data.datasets && config.data.datasets[0] ? config.data.datasets[0] : {};
      var p=prepareCanvas(canvas),ctx=p.ctx,w=p.w,h=p.h,data=valuesFrom(config)[0] || [],colors=dataset.backgroundColor || [chartTeal,chartTealSoft];
      if(!data.length) return;
      var total=data.reduce(function(a,b){return a+b;},0) || 1,cx=w/2,cy=h/2,r=Math.min(w,h)*.42,start=-Math.PI/2;
      data.forEach(function(v,i){var end=start+(v/total)*Math.PI*2;ctx.beginPath();ctx.lineWidth=Math.max(14,r*.28);ctx.lineCap='round';ctx.strokeStyle=colors[i%colors.length];ctx.arc(cx,cy,r,start,end);ctx.stroke();start=end;});
    }
    window.Chart = function(canvas,config){
      if(config.type==='doughnut') drawDonut(canvas,config);
      else if(config.type==='bar') drawBar(canvas,config);
      else drawLine(canvas,config);
      return { destroy:function(){} };
    };
    window.Chart.defaults = { font:{}, color:chartFaint };
  }
  function whenReady(fn){
    if(!window.Chart) installChartFallback();
    fn();
  }
  whenReady(function(){
    Chart.defaults.font = Chart.defaults.font || {};
    Chart.defaults.font.family = "'Codec Pro',-apple-system,system-ui,sans-serif";
    Chart.defaults.font.size = 11; Chart.defaults.color = chartFaint;
    var TOKEN_KEY = 'churpay.admin.token';
    var LAST_ACTIVITY_KEY = 'churpay.admin.lastActivityAt';
    var INACTIVITY_TIMEOUT_MS = 30 * 60 * 1000;
    var ACTIVITY_EVENTS = ['pointerdown','click','keydown','touchstart','input','wheel'];
    var REQUEST_TIMEOUT_MS = 12000;
    var CHURCH_TIME_ZONE = 'Africa/Johannesburg';
    var PROJECT_IMAGE_MAX_COUNT = 6;
    var PROJECT_IMAGE_SOURCE_MAX_BYTES = 2 * 1024 * 1024;
    var PROJECT_IMAGE_DATA_URL_MAX_LENGTH = 650000;
    var PROJECT_IMAGE_TOTAL_DATA_URL_MAX_LENGTH = 2200000;
    var built = {};
    var chartRefs = {};
    var inactivityTimerId = 0;
    var inactivityWatchdogId = 0;
    var inactivityListening = false;
    var lastActivityAt = 0;
    var T=chartTeal, T7=chartTealDark, T3=chartTealMid, T1=chartTealSoft, CO=chartCoral, AM=chartAmber;
    function refreshChartTokens(){
      chartTeal=cssToken('--chart-data', chartTeal || 'teal');
      chartTealDark=cssToken('--chart-data-dark', chartTealDark || 'darkcyan');
      chartTealMid=cssToken('--chart-data-mid', chartTealMid || 'mediumaquamarine');
      chartTealSoft=cssToken('--chart-data-soft', chartTealSoft || 'aquamarine');
      chartCoral=cssToken('--coral', chartCoral || 'coral');
      chartAmber=cssToken('--amber', chartAmber || 'peru');
      chartMuted=cssToken('--muted', chartMuted || 'slategray');
      chartFaint=cssToken('--faint', chartFaint || 'lightslategray');
      chartInk=cssToken('--ink', chartInk || 'black');
      chartGrid=cssToken('--line2', chartGrid || 'gainsboro');
      chartFill=cssToken('--chart-fill', chartFill || 'honeydew');
      chartLabel=cssToken('--icon', chartLabel || 'slategray');
      chartCard=cssToken('--card', chartCard || 'white');
      T=chartTeal; T7=chartTealDark; T3=chartTealMid; T1=chartTealSoft; CO=chartCoral; AM=chartAmber;
      if(window.Chart && Chart.defaults) Chart.defaults.color = chartFaint;
    }
    var live = {
      token:'',
      loaded:false,
      signedOut:false,
      profile:null,
      church:null,
      totals:[],
      totalsSummary:{},
      paymentAlerts:{ enabled:false, severity:'OK', summary:{} },
      reliability:{ severity:'OK', webhookInbox:{}, reconciliation:{}, alerts:{} },
      funds:[],
      recent:[],
      recentMeta:{},
      transactionExplorer:{ rows:[], meta:{}, limit:20, offset:0, search:'', status:'', from:'', to:'', loaded:false, loading:false },
      donors:{ donors:[], meta:{} },
      givingLinks:{ givingLinks:[], links:[], meta:{} },
      statementSummary:{ summary:{}, expenses:{ summary:{} } },
      growth:null,
      profiles:[],
      peopleMeta:{},
      attendance:{ rows:[], summary:{} },
      insights:{ overview:{}, weeklyTrend:[], atRiskMembers:[] },
      services:[],
      groups:[],
      events:[],
      followups:[],
      autoPreview:{},
      apologies:[],
      prayerRequests:[],
      prayerAssignments:[],
      broadcasts:[],
      broadcastAudiences:[],
      broadcastTemplates:[],
      messagingUsage:{ usage:{}, summary:{} },
      whatsappSettings:{ settings:{} },
      whatsappTemplates:{ templates:[] },
      childrenCheckins:{ checkIns:[], summary:{} },
      childrenHousehold:{ children:[], meta:{} },
      childrenMessageDelivery:{ rows:[], summary:{} },
      liveCheckins:{ service:null, rows:[], summary:{} },
      operationsOverview:{ attention:{}, snapshot:{}, trend:{ weeks:[] } },
      ministries:[],
      ministryRoles:[],
      volunteerMemberOptions:[],
      volunteerTerms:[],
      volunteerAttention:{ summary:{}, overloadMembers:[] },
      volunteerReviewsDue:{ volunteerTerms:[] },
      schedules:[],
      payroll:{ employees:[], runs:[], summary:{} },
      payrollMemberOptions:[],
      payouts:{ payouts:[], summary:{} },
      payoutEstimate:{},
      expenses:{ expenses:[], summary:{} },
      assets:{ assets:[], summary:{} },
      liabilities:{ liabilities:[], summary:{} },
      budgets:{ rows:[], summary:{} },
      cashGivings:{ cashGivings:[], meta:{} },
      cashDeposits:{ deposits:[], meta:{} },
      cashCountCandidates:{ cashCounts:[], meta:{} },
      recurringGivings:{ recurringGivings:[], meta:{} },
      pledges:{ pledges:[], summary:{}, meta:{} },
      financeReports:{ filters:{}, financePack:null, accountingWorkbook:null, loading:false, loaded:false, error:'' },
      section18a:{ enabled:false, donors:[], summary:{} },
      section18aSettings:{},
      portalSettings:{},
      portalAccess:{ allowedTabs:[], loaded:false, platformFee:{}, platformTier:{}, churchOperations:{} },
      deviceAccounts:{ accounts:[] },
      cashCounters:[],
      pushTokens:{ tokens:[], meta:{} },
      paystackStatus:{ connected:null, bankAccountCandidates:[] }, // null = not asked yet; only a real answer says false
      whatsappConsent:{ consent:{} },
      campuses:[],
      subscription:{},
      auditLogs:[],
      expenseAuditLogs:{ logs:[], meta:{} },
      reliabilityWebhookInbox:{ summary:{}, rows:[] },
      reliabilityReconciliationIncidents:{ summary:{}, incidents:[] },
      reliabilityAlerts:{ summary:{}, incidents:[] },
      notificationReliability:{ outbox:{}, deliveryEvents:{}, pushHealth:{}, alerts:[] },
      notificationOutbox:{ summary:{}, rows:[] },
      notificationDeliveryEvents:{ summary:{}, rows:[] },
      notifications:{ notifications:[], meta:{}, unreadCount:0, unavailable:false },
      forms:{ forms:[], submissions:[], payments:[], organizers:[] },
      projects:[],
      jobs:[],
      jobApplications:[],
      errors:[]
    };
    // Locked admin portal (admin/nexa/*-sunset.html): beta-sunset.js reads the live data to draw the sunset overview cards.
    window.betaLive = live;
    document.addEventListener('beta:live-rendered', function(){ window.setTimeout(betaRestoreRoute, 60); });
    // The sunset layer saves per-admin Home preferences through here so data calls stay in one place.
    window.betaSavePortalPreferences = function(prefs){
      return apiRequest('/api/admin/me/portal-preferences', { method:'PATCH', body:prefs }).then(function(data){
        live.portalPreferences = (data && data.preferences) || prefs;
        return live.portalPreferences;
      });
    };
    var currentDrawerAction = '';
    var activeBetaModalFinish = null;
    var commandPaletteState = { items:[], visible:[], activeIndex:0 };
    var churAiState = { messages:[], loading:false, lastFocus:null };
    function churchDateOptions(options){
      var out = {};
      Object.keys(options || {}).forEach(function(key){ out[key] = options[key]; });
      out.timeZone = CHURCH_TIME_ZONE;
      return out;
    }
    function grad(cv){refreshChartTokens();var c=cv.getContext('2d'),g=c.createLinearGradient(0,0,0,172);g.addColorStop(0,T1);g.addColorStop(1,chartCard);return g;}
    function destroyChart(id){try{if(chartRefs[id] && chartRefs[id].destroy) chartRefs[id].destroy();}catch(_err){} chartRefs[id]=null;}
    function chartHasPositiveData(data){ return Array.isArray(data) && data.some(function(value){ return Number(value) > 0; }); }
    function setChartEmpty(id, options){
      var e=document.getElementById(id), wrap=e && e.parentElement;
      if(!wrap) return;
      var existing=wrap.querySelector(':scope > .chart-empty');
      if(existing) existing.remove();
      if(!options) return;
      var empty=make('div','chart-empty');
      empty.appendChild(make('b','',options.message || 'No data yet'));
      if(options.cta){
        var btn=make('button','load-retry',options.cta);
        btn.type='button';
        if(options.action) btn.setAttribute('data-chart-action',options.action);
        else btn.setAttribute('data-retry-live','1');
        empty.appendChild(btn);
      }
      wrap.appendChild(empty);
    }
    function line(id,labels,data,fmt,emptyOptions){
      refreshChartTokens();
      var e=document.getElementById(id);if(!e)return;
      var empty=!chartHasPositiveData(data);
      var chartLabels=empty?['','','','','','']:(labels && labels.length ? labels : ['']);
      var chartData=empty?[0,0,0,0,0,0]:(data || []);
      setChartEmpty(id, empty ? emptyOptions : null);
      destroyChart(id);
      chartRefs[id]=new Chart(e,{type:'line',data:{labels:chartLabels,datasets:[{data:chartData,borderColor:empty?chartGrid:T,backgroundColor:empty?chartFill:grad(e),fill:true,tension:0.4,borderWidth:empty?1.5:2.5,pointRadius:0,pointHoverRadius:empty?0:5}]},options:{responsive:true,maintainAspectRatio:false,plugins:{legend:{display:false},tooltip:{enabled:!empty,backgroundColor:chartInk,padding:8,displayColors:false,callbacks:{label:function(c){return fmt(c.parsed.y);}}}},scales:{x:{grid:{display:false},border:{display:false}},y:{min:0,suggestedMax:empty?1:undefined,grid:{color:chartGrid},border:{display:false},ticks:{maxTicksLimit:5,callback:empty?function(v){ return Number(v) === 0 ? '0' : ''; }:fmt}}}}});
    }
    function hbar(id,labels,data,fmt){refreshChartTokens();var e=document.getElementById(id);if(!e)return;fmt=fmt||function(v){return 'R'+Math.round(v/1000)+'k';};
      destroyChart(id);
      chartRefs[id]=new Chart(e,{type:'bar',data:{labels:labels,datasets:[{data:data,backgroundColor:T,borderRadius:999,borderSkipped:false,barThickness:13}]},
      options:{indexAxis:'y',responsive:true,maintainAspectRatio:false,layout:{padding:{right:52}},
        plugins:{legend:{display:false},tooltip:{backgroundColor:chartInk,padding:8,displayColors:false,callbacks:{label:function(c){ var horizontal = c.chart && c.chart.config && c.chart.config.options && c.chart.config.options.indexAxis === 'y'; return fmt(horizontal ? c.parsed.x : c.parsed.y); }}}},
        scales:{x:{display:false,grace:'14%'},y:{grid:{display:false},border:{display:false},ticks:{color:chartMuted,font:{size:11.5}}}}},
      plugins:[{id:'bl'+id,afterDatasetsDraw:function(ch){var ctx=ch.ctx,m=ch.getDatasetMeta(0);ctx.save();ctx.font="600 11px 'Codec Pro',sans-serif";ctx.fillStyle=chartLabel;ctx.textBaseline='middle';m.data.forEach(function(bar,i){ctx.fillText(fmt(ch.data.datasets[0].data[i]),bar.x+9,bar.y);});ctx.restore();}}]});}
    function vbar(id,labels,data){refreshChartTokens();var e=document.getElementById(id);if(!e)return;destroyChart(id);chartRefs[id]=new Chart(e,{type:'bar',data:{labels:labels,datasets:[{label:'Budget',data:data[0],backgroundColor:T1,borderRadius:10,borderSkipped:false,barThickness:12},{label:'Actual',data:data[1],backgroundColor:T,borderRadius:10,borderSkipped:false,barThickness:12}]},options:{responsive:true,maintainAspectRatio:false,plugins:{legend:{display:true,position:'bottom',labels:{boxWidth:8,boxHeight:8,usePointStyle:true,pointStyle:'rectRounded',padding:14,font:{size:11}}},tooltip:{backgroundColor:chartInk,padding:8}},scales:{x:{grid:{display:false},border:{display:false}},y:{grid:{color:chartGrid},border:{display:false},ticks:{maxTicksLimit:5,callback:function(v){return 'R'+(v/1000)+'k';}}}}}});}
    function donut(id,data,colors){refreshChartTokens();var e=document.getElementById(id);if(!e)return;destroyChart(id);chartRefs[id]=new Chart(e,{type:'doughnut',data:{labels:[''],datasets:[{data:data,backgroundColor:colors,borderWidth:0,borderRadius:10,spacing:4,cutout:'72%'}]},options:{responsive:true,maintainAspectRatio:false,plugins:{legend:{display:false},tooltip:{backgroundColor:chartInk,padding:8}}}});}

    function $(id){ return document.getElementById(id); }
    function setText(id,value){ var node=$(id); if(node) node.textContent=String(value); }
    function make(tag, cls, text){
      var node=document.createElement(tag);
      if(cls) node.className=cls;
      if(typeof text !== 'undefined') node.textContent=String(text);
      return node;
    }
    function clear(node){ if(!node) return; while(node.firstChild) node.removeChild(node.firstChild); }
    function numberOrNull(value){
      if(value === null || typeof value === 'undefined' || value === '') return null;
      var n = Number(value);
      return isFinite(n) ? n : null;
    }
    function firstNumber(list, fallback){
      for(var i=0;i<list.length;i++){ var n=numberOrNull(list[i]); if(n !== null) return n; }
      return typeof fallback === 'number' ? fallback : 0;
    }
    function firstNumberOrNull(list){
      for(var i=0;i<list.length;i++){ var n=numberOrNull(list[i]); if(n !== null) return n; }
      return null;
    }
    function attendanceRowDate(row){
      return row && (row.serviceDate || row.service_date || row.date || row.createdAt || row.created_at);
    }
    function attendanceRowName(row){
      return (row && (row.serviceName || row.service_name || row.name || row.title)) || 'Service';
    }
    function attendanceRowTotal(row){
      if(!row) return null;
      var candidates = [
        row.totalAttendance,
        row.total_attendance,
        row.attendanceTotal,
        row.attendance_total,
        row.totalCheckInsCount,
        row.total_check_ins_count,
        row.checkInsCount,
        row.check_ins_count,
        row.total,
        row.count
      ].map(numberOrNull).filter(function(value){ return value !== null; });
      if(candidates.length) return Math.max.apply(Math, candidates);
      var parts = [
        firstNumberOrNull([row.adultsCount, row.adults_count]),
        firstNumberOrNull([row.youthCount, row.youth_count]),
        firstNumberOrNull([row.childrenCount, row.children_count])
      ];
      if(parts.some(function(value){ return value !== null; })){
        return parts.reduce(function(sum, value){ return sum + (value || 0); }, 0);
      }
      return null;
    }
    function attendanceRowChildren(row){
      if(!row) return 0;
      var candidates = [
        row.attendanceChildrenCount,
        row.attendance_children_count,
        row.childrenCount,
        row.children_count,
        row.childrenCheckInsCount,
        row.children_check_ins_count,
        row.childrenCheckinsCount,
        row.children_checkins_count
      ].map(numberOrNull).filter(function(value){ return value !== null; });
      return candidates.length ? Math.max.apply(Math, candidates) : 0;
    }
    function attendanceRowYouth(row){
      if(!row) return 0;
      var candidates = [
        row.attendanceYouthCount,
        row.attendance_youth_count,
        row.youthCount,
        row.youth_count
      ].map(numberOrNull).filter(function(value){ return value !== null; });
      return candidates.length ? Math.max.apply(Math, candidates) : 0;
    }
    function attendanceRowAdults(row){
      if(!row) return 0;
      var directCandidates = [
        row.attendanceAdultsCount,
        row.attendance_adults_count,
        row.adultsCount,
        row.adults_count
      ].map(numberOrNull).filter(function(value){ return value !== null; });
      var direct = directCandidates.length ? Math.max.apply(Math, directCandidates) : null;
      if(direct !== null && direct > 0) return direct;
      var total = attendanceRowTotal(row);
      if(total === null) return firstNumber([row.checkInsCount, row.check_ins_count], 0);
      return Math.max(total - attendanceRowChildren(row) - attendanceRowYouth(row), 0);
    }
    function attendanceFirstTime(row){
      return firstNumber([
        row && row.firstTimeGuests,
        row && row.first_time_guests,
        row && row.guests,
        row && row.visitors
      ], 0);
    }
    function formatCount(value){
      var n=numberOrNull(value); if(n === null) n=0;
      return Math.round(n).toString().replace(/\B(?=(\d{3})+(?!\d))/g, ',');
    }
    function formatMoney(value){
      var n=numberOrNull(value); if(n === null) n=0;
      var sign=n<0?'-':''; n=Math.abs(n);
      var parts=n.toFixed(2).split('.');
      parts[0]=parts[0].replace(/\B(?=(\d{3})+(?!\d))/g, ',');
      return sign+'R '+parts[0]+'.'+parts[1];
    }
    function formatShortMoney(value){
      var n=numberOrNull(value); if(n === null) n=0;
      var abs=Math.abs(n), sign=n<0?'-':'';
      if(abs >= 1000000) return sign+'R'+(abs/1000000).toFixed(abs >= 10000000 ? 0 : 1)+'m';
      if(abs >= 1000) return sign+'R'+Math.round(abs/1000)+'k';
      return sign+'R'+Math.round(abs);
    }
    function formatPercent(value){
      var n=numberOrNull(value);
      if(n === null) return 'live';
      return (n >= 0 ? '▲ ' : '▼ ') + Math.abs(n).toFixed(1) + '%';
    }
    function formatDateShort(value){
      if(!value) return '-';
      var date = new Date(value);
      if(String(date) === 'Invalid Date') return String(value);
      return date.toLocaleDateString('en-ZA', churchDateOptions({ day:'2-digit', month:'short' }));
    }
    function formatMonth(value){
      var date = new Date(value || Date.now());
      if(String(date) === 'Invalid Date') return 'Month';
      return date.toLocaleDateString('en-ZA', churchDateOptions({ month:'short', year:'numeric' }));
    }
    function formatMonthShort(value){
      var date = new Date(value || Date.now());
      if(String(date) === 'Invalid Date') return 'M';
      return date.toLocaleDateString('en-ZA', churchDateOptions({ month:'short' }));
    }
    function localDateFromIsoDate(value){
      var match = String(value || '').trim().match(/^(\d{4})-(\d{2})-(\d{2})(?:$|T00:00:00(?:\.000)?(?:Z|[+-]\d{2}:\d{2})?$)/);
      if(!match) return null;
      return new Date(Number(match[1]), Number(match[2]) - 1, Number(match[3]));
    }
    function formatDateOnly(value){
      if(!value) return '-';
      var date = localDateFromIsoDate(value) || new Date(value);
      if(String(date) === 'Invalid Date') return String(value);
      return date.toLocaleDateString('en-ZA', churchDateOptions({ day:'2-digit', month:'short', year:'numeric' }));
    }
    function formatDateTime(value){
      if(!value) return '-';
      var date = localDateFromIsoDate(value) || new Date(value);
      if(String(date) === 'Invalid Date') return String(value);
      return date.toLocaleString('en-ZA', churchDateOptions({ day:'2-digit', month:'short', year:'numeric', hour:'2-digit', minute:'2-digit' }));
    }
    function payoutDateValue(row){
      return row && (row.settlementDate || row.settlement_date || row.settledAt || row.settled_at || row.payoutDate || row.payout_date || row.initiatedAt || row.initiated_at || row.createdAt || row.created_at);
    }
    function payoutDateLabel(row){
      return formatDateOnly(payoutDateValue(row));
    }
    function payoutGrossAmount(row){
      return firstNumber([
        row && row.grossProcessedAmount, row && row.gross_processed_amount,
        row && row.grossAmount, row && row.gross_amount, row && row.gross,
        row && row.amountGross, row && row.amount_gross,
        row && row.amountZar, row && row.amount_zar,
        row && row.netToChurchAmount, row && row.net_to_church_amount,
        row && row.netAmount, row && row.net_amount
      ], 0);
    }
    function payoutNetAmount(row){
      return firstNumber([
        row && row.netToChurchAmount, row && row.net_to_church_amount,
        row && row.netToChurch, row && row.net_to_church,
        row && row.netAmount, row && row.net_amount,
        row && row.amountNet, row && row.amount_net,
        row && row.net,
        row && row.amountZar, row && row.amount_zar,
        row && row.grossProcessedAmount, row && row.gross_processed_amount
      ], 0);
    }
    function payoutFeeAmount(row){
      var total = firstNumberOrNull([
        row && row.totalFeeAmount, row && row.total_fee_amount,
        row && row.feeAmount, row && row.fee_amount,
        row && row.fees
      ]);
      if(total !== null) return total;
      return firstNumber([row && row.providerFeeAmount, row && row.provider_fee_amount], 0) + firstNumber([row && row.platformFeeAmount, row && row.platform_fee_amount], 0) + firstNumber([row && row.unallocatedFeeAmount, row && row.unallocated_fee_amount], 0);
    }
    function payoutBankLabel(row){
      var last4 = row && (row.bankAccountLast4 || row.bank_account_last4 || row.accountLast4 || row.account_last4);
      return [
        row && (row.bankLabel || row.bank_label || row.bankName || row.bank_name || row.bankAccountName || row.bank_account_name),
        last4 ? '•••• ' + last4 : ''
      ].filter(Boolean).join(' · ') || '-';
    }
    function isoTodayLocal(){
      var now = new Date();
      var y = now.getFullYear();
      var m = String(now.getMonth() + 1).padStart(2, '0');
      var d = String(now.getDate()).padStart(2, '0');
      return y + '-' + m + '-' + d;
    }
    function defaultBudgetMonth(){
      var now = new Date();
      return now.getFullYear() + '-' + String(now.getMonth() + 1).padStart(2, '0');
    }
    function buildIsoDateTime(dateValue, timeValue){
      var date = String(dateValue || '').trim();
      var time = String(timeValue || '').trim();
      if(!date) return null;
      if(!time) return date + 'T00:00:00';
      return date + 'T' + time + ':00';
    }
    // Money as South Africans type it (founder 2026-10-02 "yes fix the comma"): the number pad's comma is cents,
    // so "1 500,50" is R1 500,50 — it used to read R150 050. A comma or point followed by exactly three digits groups
    // thousands ("50,000", "1.500.000"); when both appear, the last one is the decimal ("1,500.50", "1.500,50").
    function readMoney(value){
      var raw = String(value == null ? '' : value).replace(/[R\s\u00a0']/gi, '');
      if(!raw) return NaN;
      var negative = /^-/.test(raw) || /^\(.*\)$/.test(raw);
      raw = raw.replace(/[()\-]/g, '');
      if(!/^[\d.,]+$/.test(raw)) return NaN;
      var lastComma = raw.lastIndexOf(','), lastDot = raw.lastIndexOf('.');
      var dec = -1;
      if(lastComma >= 0 && lastDot >= 0) dec = Math.max(lastComma, lastDot);
      else if(lastComma >= 0 || lastDot >= 0){
        var at = Math.max(lastComma, lastDot), sep = raw.charAt(at);
        var count = raw.split(sep).length - 1, after = raw.length - at - 1;
        dec = (count === 1 && after !== 3) ? at : -1;
      }
      var whole = dec >= 0 ? raw.slice(0, dec) : raw, cents = dec >= 0 ? raw.slice(dec + 1) : '';
      var n = Number(whole.replace(/[.,]/g, '') + (cents ? '.' + cents.replace(/[.,]/g, '') : ''));
      if(!isFinite(n)) return NaN;
      return negative ? -n : n;
    }
    window.betaReadMoney = readMoney;
    function parseMoneyInput(value){
      var n = readMoney(value);
      return isFinite(n) ? n : 0;
    }
    function pluralWord(count, singular, plural){
      return Number(count) === 1 ? singular : plural;
    }
    function labelize(value, fallback){
      var text = String(value || fallback || '').trim();
      if(!text) return '';
      return text.replace(/[_-]+/g,' ').toLowerCase().replace(/\b\w/g,function(ch){return ch.toUpperCase();});
    }
    function arrayOf(value){ return Array.isArray(value) ? value : []; }
    function buildQuery(params){
      var parts=[];
      Object.keys(params || {}).forEach(function(key){
        var value=params[key];
        if(value === null || typeof value === 'undefined' || value === '') return;
        parts.push(encodeURIComponent(key)+'='+encodeURIComponent(String(value)));
      });
      return parts.length ? '?' + parts.join('&') : '';
    }
    function softEmpty(message){
      var m = String(message || 'Nothing here').replace(/\blive\s+/ig,'').replace(/\s+returned\b/ig,'').trim().replace(/\.$/,'');
      if(!/yet$/i.test(m) && !/^sign in/i.test(m)) m += ' yet';
      return m.charAt(0).toUpperCase() + m.slice(1);
    }
    function feedNameFromPath(path){
      var p=String(path || '').toLowerCase();
      if(p.indexOf('payout')>=0) return 'payouts';
      if(p.indexOf('attendance')>=0 || p.indexOf('operations/insights')>=0 || p.indexOf('services')>=0) return 'attendance';
      if(p.indexOf('transaction')>=0 || p.indexOf('giving')>=0 || p.indexOf('funds')>=0 || p.indexOf('donors')>=0) return 'giving';
      if(p.indexOf('member')>=0 || p.indexOf('profile')>=0) return 'people';
      if(p.indexOf('expense')>=0 || p.indexOf('payroll')>=0 || p.indexOf('budget')>=0 || p.indexOf('statement')>=0 || p.indexOf('section18a')>=0) return 'finance';
      if(p.indexOf('church-life')>=0 || p.indexOf('events')>=0 || p.indexOf('groups')>=0 || p.indexOf('prayer')>=0) return 'church life';
      if(p.indexOf('auth')>=0 || p.indexOf('church/me')>=0) return 'profile';
      return 'data';
    }
    function hasLoadFailures(){ return !live.signedOut && live.errors && live.errors.length; }
    function isCoreHomeFailure(row){
      var p=String((row && row.path) || '').toLowerCase();
      return p.indexOf('/api/auth/me')>=0 ||
        p.indexOf('/api/auth/church/me')>=0 ||
        p.indexOf('/api/admin/dashboard/totals')>=0 ||
        p.indexOf('/api/admin/dashboard/transactions/recent')>=0 ||
        p.indexOf('/api/admin/reports/digital-growth')>=0 ||
        p.indexOf('/api/admin/church-life/member-profiles')>=0 ||
        p.indexOf('/api/admin/members')>=0 ||
        p.indexOf('/api/admin/operations/attendance')>=0 ||
        p.indexOf('/api/admin/operations/insights')>=0 ||
        p.indexOf('/api/funds')>=0 ||
        p.indexOf('/api/admin/portal-settings')>=0;
    }
    function hasCoreHomeFailures(){ return !live.signedOut && live.errors && live.errors.some(isCoreHomeFailure); }
    function failedFeedNames(){
      var seen={}, names=[];
      (live.errors || []).forEach(function(row){
        var name = row.feed || feedNameFromPath(row.path);
        if(!seen[name]){ seen[name]=true; names.push(name); }
      });
      return names;
    }
    function feedSummary(limit){
      var names=failedFeedNames();
      limit=limit || 3;
      if(!names.length) return 'Some data';
      if(names.length<=limit) return names.join(', ');
      return names.slice(0,limit).join(', ') + ' and ' + (names.length-limit) + ' more';
    }
    function loadFailureText(){
      return feedSummary(3) + (failedFeedNames().length === 1 ? ' feed could not load' : ' feeds could not load');
    }
    function appendRetryAction(node){
      if(!node || !hasLoadFailures()) return;
      var retry=make('button','load-retry','↻ Retry');
      retry.type='button';
      retry.setAttribute('data-retry-live','1');
      node.appendChild(retry);
    }
    function emptyCue(){
      if(hasLoadFailures()) return 'Loaded data is still accurate';
      return live.signedOut ? 'Sign in on admin to load' : 'Nothing recorded yet.';
    }
    function showEmptyTable(body, message, columns){
      if(!body) return;
      clear(body);
      var tr=document.createElement('tr');
      var td=document.createElement('td');
      td.colSpan = columns || 1;
      var wrap=make('div','empty-state');
      wrap.appendChild(make('i','ti ti-inbox'));
      var text=make('div');
      text.appendChild(make('b','', hasLoadFailures() ? "Couldn't load" : softEmpty(message)));
      text.appendChild(make('span','', emptyCue()));
      appendRetryAction(text);
      wrap.appendChild(text);
      td.appendChild(wrap);
      tr.appendChild(td);
      body.appendChild(tr);
    }
    function emptyList(id, message){
      var node=$(id); if(!node) return;
      clear(node);
      var wrap=make('div','empty-state');
      wrap.appendChild(make('i','ti ti-inbox'));
      var text=make('div');
      text.appendChild(make('b','', hasLoadFailures() ? "Couldn't load" : softEmpty(message)));
      text.appendChild(make('span','', emptyCue()));
      appendRetryAction(text);
      wrap.appendChild(text);
      node.appendChild(wrap);
    }
    function applyLoadFailureUi(){
      var failed=!!hasLoadFailures();
      var coreFailed=!!hasCoreHomeFailures();
      document.body.classList.toggle('has-live-errors', failed);
      document.querySelectorAll('.is-error').forEach(function(node){ node.classList.remove('is-error'); });
      document.querySelectorAll('.load-muted').forEach(function(node){ node.classList.remove('load-muted'); });
      if(!failed) return;
      if(coreFailed){
        [
          'betaHomeSnapshotGiving',
          'betaHomeSnapshotAttendance',
          'betaHomeSnapshotPeople',
          'betaHomeSnapshotCare',
          'betaHomeSnapshotNewConverts',
          'betaGivingTotal',
          'betaPeopleAttendanceTotal',
          'betaLifeAttendanceTotal',
          'betaAdminBudgetTotal'
        ].forEach(function(id){
          var node=$(id);
          if(node){
            node.textContent="Couldn't load";
            node.classList.add('load-muted');
            var card=node.closest('.card');
            if(card) card.classList.add('is-error');
          }
        });
        [
          'betaHomeSnapshotGivingTrend',
          'betaHomeSnapshotAttendanceTrend',
          'betaHomeSnapshotPeopleMeta',
          'betaHomeSnapshotCareMeta',
          'betaHomeSnapshotNewConvertsMeta',
          'betaGivingTrend',
          'betaPeopleAttendanceTrend',
          'betaLifeAttendanceTrend',
          'betaAdminBudgetTrend'
        ].forEach(function(id){
          var node=$(id);
          if(node){ node.textContent=''; node.classList.add('load-muted'); }
        });
        document.querySelectorAll('.up').forEach(function(node){
          if(/\b(live|clear|connected)\b/i.test(node.textContent || '')){
            node.textContent='';
            node.classList.add('load-muted');
          }
        });
      }
      liveStatus('Admin portal · ' + loadFailureText() + '. Retry.');
      if(window.console && console.warn) console.warn('Admin beta load failures', live.errors);
    }
    function renderMini(id, rows){
      var node=$(id); if(!node) return;
      clear(node);
      rows.forEach(function(row){
        var item=make('div','m');
        item.appendChild(make('span','l',row[0]));
        item.appendChild(make('span','v',row[1]));
        if(row[2] === 'new-converts'){
          item.classList.add('is-action');
          item.setAttribute('data-new-converts-jump','');
          item.setAttribute('role','button');
          item.setAttribute('tabindex','0');
          item.setAttribute('aria-label','Open New Converts care queue');
        }
        node.appendChild(item);
      });
    }
    function profileIsVisitor(row){
      var type=String(row && (row.profileType || row.profile_type || row.memberProfileType || row.householdRole) || '').toUpperCase();
      if(type.indexOf('VISITOR') >= 0 || type === 'GUEST') return true;
      if(row && row.isVisitor === true) return true;
      var role=String(row && row.role || '').toLowerCase();
      var notes=String(row && (row.notes || row.profileNotes || '') || '').toLowerCase();
      return role === 'visitor' || notes.indexOf('visitor profile') >= 0;
    }
    function profileIsNewConvert(row){
      return personProfileTags(row).some(function(tag){
        return String(tag || '').trim().toLowerCase().replace(/[\s-]+/g,'_') === 'new_convert';
      });
    }
    function followupIsNewConvert(row){
      return String(row && (row.followupType || row.followup_type || row.type) || '').trim().toUpperCase() === 'NEW_CONVERTS';
    }
    function newConvertDecisionDate(row){
      var direct = row && (row.decisionDate || row.decision_date || row.conversionDate || row.convertedAt);
      if(direct) return direct;
      var details = String(row && (row.details || row.notes) || '');
      var recorded = details.match(/First-time decision recorded on\s+(\d{4}-\d{2}-\d{2})/i);
      if(recorded) return recorded[1];
      if(row && row.dueAt){
        var due = new Date(row.dueAt);
        if(!isNaN(due.getTime())){
          due.setDate(due.getDate() - 1);
          return due;
        }
      }
      return row && (row.createdAt || row.created_at || row.updatedAt || row.updated_at);
    }
    function newConvertMetrics(){
      var rows=arrayOf(live.followups).filter(followupIsNewConvert).filter(function(row){
        return String(row.status || '').trim().toUpperCase() !== 'CANCELLED';
      });
      var now=new Date();
      var monthStart=new Date(now.getFullYear(),now.getMonth(),1);
      var nextMonthStart=new Date(now.getFullYear(),now.getMonth()+1,1);
      var thisMonth=rows.filter(function(row){
        var decisionValue=newConvertDecisionDate(row);
        var decision=decisionValue ? new Date(decisionValue) : null;
        return decision && !isNaN(decision.getTime()) && decision >= monthStart && decision < nextMonthStart;
      });
      var open=rows.filter(function(row){
        return ['CLOSED','CANCELLED'].indexOf(String(row.status || 'OPEN').trim().toUpperCase()) < 0;
      });
      return {
        rows:rows,
        thisMonth:thisMonth,
        open:open,
        profiles:arrayOf(live.profiles).filter(profileIsNewConvert)
      };
    }
    function personName(row){
      return String(row && (row.personName || row.fullName || row.name || row.visitorName || row.memberName || row.memberEmail || row.memberPhone || row.email || row.phone) || 'Unnamed person').trim() || 'Unnamed person';
    }
    function personKey(row){
      return String(row && (row.memberPk || row.member_pk || row.id || '') || '').trim();
    }
    function personProfileTags(row){
      return arrayOf(row && (row.ministryTags || row.ministry_tags)).map(function(tag){ return String(tag || '').trim(); }).filter(Boolean);
    }
    // ministry_tags also carries the system's own labels (member, visitors, new_convert) that decide a person's type.
    // They are never ministries: hide them wherever ministries are shown or picked, and always save them back as-is.
    var SYSTEM_PROFILE_TAGS = { member:1, members:1, visitor:1, visitors:1, new_convert:1, 'new convert':1, 'new-convert':1 };
    function isSystemProfileTag(tag){ return !!SYSTEM_PROFILE_TAGS[String(tag || '').trim().toLowerCase()]; }
    function personMinistryTags(row){ return personProfileTags(row).filter(function(t){ return !isSystemProfileTag(t); }); }
    function personProfileTagsForType(row, profileType){
      var targetType = String(profileType || 'MEMBER').trim().toUpperCase();
      var seen = {};
      var out = [];
      function add(tag){
        var value = String(tag || '').trim();
        var key = value.toLowerCase();
        if(!value || seen[key]) return;
        seen[key] = true;
        out.push(value);
      }
      if(targetType === 'VISITOR'){
        personProfileTags(row).filter(function(tag){ return tag.toLowerCase() !== 'member'; }).forEach(add);
        if(!out.some(function(tag){ return tag.toLowerCase() === 'visitor' || tag.toLowerCase() === 'visitors'; })) add('visitors');
        return out;
      }
      add('member');
      personProfileTags(row).filter(function(tag){
        var key = tag.toLowerCase();
        return key !== 'visitor' && key !== 'visitors' && key !== 'member';
      }).forEach(add);
      return out;
    }
    function renderPersonActionButtons(row){
      // Built through actionButtons() so a person row gets the same sunset treatment as every other table:
      // one primary pill (Details) and the rest behind "More", instead of four full buttons forced to stack in
      // a one-percent-wide cell. The clicks still go to handleBetaPersonAction, which owns the confirm dialogs,
      // so the buttons are re-tagged with the person attributes and the generic row attributes removed.
      var key = personKey(row);
      if(!key) return make('div','page-table-actions beta-row-actions');
      var visitor = profileIsVisitor(row), convert = profileIsNewConvert(row);
      var wrap = actionButtons([
        {label:'Details', action:'details', id:key},
        {label:'Edit', action:'edit', id:key, cls:'ghost', more:true},
        {label:visitor ? 'Mark member' : 'Mark visitor', action:visitor ? 'mark-member' : 'mark-visitor', id:key, cls:'ghost', more:true},
        {label:convert ? 'Delete convert' : 'Delete', action:'delete', id:key, cls:'danger', more:true}
      ]);
      wrap.querySelectorAll('[data-beta-row-action]').forEach(function(btn){
        btn.setAttribute('data-person-action', btn.getAttribute('data-beta-row-action'));
        btn.setAttribute('data-person-id', key);
        btn.removeAttribute('data-beta-row-action');
        btn.removeAttribute('data-id');
      });
      return wrap;
    }
    function setTrend(id,value){
      var node=$(id); if(!node) return;
      var n=numberOrNull(value);
      node.textContent = formatPercent(value);
      node.style.color = n !== null && n < 0 ? 'var(--bad)' : 'var(--ok)';
    }
    function statusKind(tx){
      var raw=String((tx && (tx.status || tx.refundStatus || tx.refund_status)) || '').toLowerCase();
      var channel=String((tx && (tx.channel || tx.paymentSource || tx.payment_source)) || '').toLowerCase();
      if(raw.indexOf('fail') >= 0 || raw.indexOf('cancel') >= 0 || raw.indexOf('refund') >= 0) return {label:'Abandoned', cls:'bad'};
      if(raw.indexOf('pending') >= 0 || raw.indexOf('created') >= 0 || raw.indexOf('process') >= 0) return {label:'Pending', cls:'warn'};
      if(channel.indexOf('cash') >= 0 && tx && tx.cashVerifiedByAdmin === false) return {label:'Needs approval', cls:'bad'};
      if(channel.indexOf('cash') >= 0 && tx && !tx.cashVerifiedAt && !tx.cash_verified_at) return {label:'Needs approval', cls:'bad'};
      return {label:'Cleared', cls:'ok'};
    }
    /* shared: admin/beta-tables.js */
    function statusNode(info){ return BetaTables.statusNode(info); }
    function cell(content, cls){
      var td=document.createElement('td');
      if(cls) td.className=cls;
      if(typeof content === 'string' || typeof content === 'number') td.textContent=String(content);
      else if(content) td.appendChild(content);
      return td;
    }
    function firstNumericField(row, keys){
      for(var i=0;i<keys.length;i+=1){
        var n = numberOrNull(row && row[keys[i]]);
        if(n !== null) return n;
      }
      return null;
    }
    function formatProgressTargetAmount(value){
      return formatShortMoney(value).replace(/^(-?)R/, '$1R ');
    }
    function renderMoneyProgress(currentValue, targetValue){
      var target = numberOrNull(targetValue);
      if(target === null || target <= 0) return '-';
      var current = Math.max(0, numberOrNull(currentValue) || 0);
      var percent = target > 0 ? (current / target) * 100 : 0;
      var barPercent = Math.max(0, Math.min(100, percent));
      var wrap = make('div','money-progress');
      var bar = make('div','money-progress__bar');
      var fill = make('span');
      fill.style.width = barPercent.toFixed(2) + '%';
      bar.appendChild(fill);
      wrap.appendChild(bar);
      wrap.appendChild(make('div','money-progress__label', Math.round(percent) + '% of ' + formatProgressTargetAmount(target)));
      return wrap;
    }
    function renderProgressFromFields(row, currentKeys, targetKeys){
      return renderMoneyProgress(firstNumericField(row, currentKeys), firstNumericField(row, targetKeys));
    }
    function projectImageUrls(row){
      var imageFields = [row && row.coverImageUrl, row && row.imageUrl, row && row.thumbnailUrl, row && row.photoUrl];
      return normalizeProjectImageUrls(imageFields.concat(row ? arrayOf(row.imageUrls) : []));
    }
    function renderProjectThumbnail(row){
      var urls = projectImageUrls(row);
      if(urls[0]){
        var thumb = make('div','project-thumb');
        var img = make('img');
        img.src = urls[0];
        img.alt = (row && row.title ? row.title : 'Project') + ' photo';
        thumb.appendChild(img);
        return thumb;
      }
      var missing = make('div','project-thumb is-missing');
      var icon = make('i','ti ti-photo-off');
      icon.setAttribute('aria-hidden','true');
      missing.appendChild(icon);
      missing.appendChild(make('span','', 'No photo'));
      return missing;
    }
    function payerName(tx){
      return String((tx && (tx.onBehalfOfMemberName || tx.memberName || tx.payerName || tx.memberEmail || tx.memberPhone)) || 'Anonymous').trim() || 'Anonymous';
    }
    function fundName(tx){
      return String((tx && (tx.fundName || tx.fundCode || tx.fund || tx.type)) || 'General').trim() || 'General';
    }
    function methodName(tx){
      var method = String((tx && (tx.channel || tx.provider || tx.paymentSource || tx.payment_source)) || 'Giving').trim();
      if(!method) method = 'Giving';
      return method.charAt(0).toUpperCase() + method.slice(1).replace(/_/g,' ');
    }
    function txFeeAmount(tx){ return firstNumber([tx && tx.platformFeeAmount, tx && tx.platform_fee_amount],0) + firstNumber([tx && tx.payfastFeeAmount, tx && tx.providerFeeAmount, tx && tx.payfast_fee_amount],0); }
    function txAmount(tx){
      return firstNumber([tx && tx.amount, tx && tx.donationAmount, tx && tx.donation_amount, tx && tx.amountGross, tx && tx.amount_gross], 0);
    }
    function parseJsonSafe(text){ try{return text ? JSON.parse(text) : null;}catch(_err){return null;} }
    // Opening beta undoes a Classic choice, so the next sign-in lands here again (app.js defaultBetaUrl).
    try{ window.localStorage.removeItem('churpay.admin.portal'); }catch(_err){}
    function getStoredToken(){
      try{return window.localStorage.getItem(TOKEN_KEY) || '';}catch(_err){return '';}
    }
    function betaLoginUrl(){
      var target = window.location.pathname + window.location.search + window.location.hash;
      return '/admin/?returnTo=beta&betaTarget=' + encodeURIComponent(target);
    }
    function redirectToAdminLogin(){
      stopBetaInactivityWatch();
      live.token = '';
      try{
        window.localStorage.removeItem(TOKEN_KEY);
        window.localStorage.removeItem(LAST_ACTIVITY_KEY);
      }catch(_err){}
      window.location.replace(betaLoginUrl());
    }
    function readBetaLastActivity(){
      var shared = 0;
      try{ shared = Number(window.localStorage.getItem(LAST_ACTIVITY_KEY) || 0); }catch(_err){}
      if(Number.isFinite(shared) && shared > lastActivityAt) lastActivityAt = shared;
      return lastActivityAt;
    }
    function writeBetaLastActivity(timestamp){
      lastActivityAt = Number(timestamp || Date.now());
      try{ window.localStorage.setItem(LAST_ACTIVITY_KEY,String(lastActivityAt)); }catch(_err){}
    }
    function clearBetaInactivityTimer(){
      if(!inactivityTimerId) return;
      window.clearTimeout(inactivityTimerId);
      inactivityTimerId = 0;
    }
    function clearBetaInactivityWatchdog(){
      if(!inactivityWatchdogId) return;
      window.clearInterval(inactivityWatchdogId);
      inactivityWatchdogId = 0;
    }
    function stopBetaInactivityWatch(){
      clearBetaInactivityTimer();
      clearBetaInactivityWatchdog();
      if(!inactivityListening) return;
      ACTIVITY_EVENTS.forEach(function(eventName){ window.removeEventListener(eventName,onBetaUserActivity); });
      document.removeEventListener('visibilitychange',onBetaVisibilityChange);
      window.removeEventListener('focus',onBetaVisibilityChange);
      window.removeEventListener('storage',onBetaStorageActivity);
      inactivityListening = false;
    }
    function expireBetaSession(){
      if(!live.token && !getStoredToken()) return;
      redirectToAdminLogin();
    }
    function scheduleBetaInactivityTimer(){
      clearBetaInactivityTimer();
      if(!live.token) return false;
      var activityAt = readBetaLastActivity();
      var elapsed = activityAt > 0 ? Date.now() - activityAt : 0;
      var remaining = INACTIVITY_TIMEOUT_MS - elapsed;
      if(activityAt > 0 && remaining <= 0){
        expireBetaSession();
        return false;
      }
      inactivityTimerId = window.setTimeout(expireBetaSession,Math.max(100,remaining));
      return true;
    }
    function onBetaUserActivity(){
      if(!live.token) return;
      var activityAt = readBetaLastActivity();
      if(activityAt > 0 && Date.now() - activityAt >= INACTIVITY_TIMEOUT_MS){
        expireBetaSession();
        return;
      }
      writeBetaLastActivity(Date.now());
      scheduleBetaInactivityTimer();
    }
    function onBetaVisibilityChange(){
      if(!live.token || document.hidden) return;
      scheduleBetaInactivityTimer();
    }
    function onBetaStorageActivity(event){
      if(!event || !live.token) return;
      if(event.key === TOKEN_KEY && !event.newValue){
        expireBetaSession();
        return;
      }
      if(event.key !== LAST_ACTIVITY_KEY) return;
      var shared = Number(event.newValue || 0);
      if(Number.isFinite(shared) && shared > 0) lastActivityAt = Math.max(lastActivityAt,shared);
      scheduleBetaInactivityTimer();
    }
    function startBetaInactivityWatch(){
      if(!live.token) return false;
      var activityAt = readBetaLastActivity();
      if(!activityAt){
        writeBetaLastActivity(Date.now());
      }else if(Date.now() - activityAt >= INACTIVITY_TIMEOUT_MS){
        expireBetaSession();
        return false;
      }
      if(!inactivityListening){
        ACTIVITY_EVENTS.forEach(function(eventName){ window.addEventListener(eventName,onBetaUserActivity,{ passive:true }); });
        document.addEventListener('visibilitychange',onBetaVisibilityChange);
        window.addEventListener('focus',onBetaVisibilityChange,{ passive:true });
        window.addEventListener('storage',onBetaStorageActivity);
        inactivityListening = true;
      }
      if(!scheduleBetaInactivityTimer()) return false;
      clearBetaInactivityWatchdog();
      inactivityWatchdogId = window.setInterval(function(){
        if(!live.token) return;
        var last = readBetaLastActivity();
        if(last > 0 && Date.now() - last >= INACTIVITY_TIMEOUT_MS) expireBetaSession();
      },5000);
      return true;
    }
    var apiCooldowns = {};
    function apiRequest(path, options){
      options = options || {};
      var coolKey = String(path || '').split('?')[0];
      if((apiCooldowns[coolKey] || 0) > Date.now()){
        var coolErr = new Error('Too many requests. Please wait ' + Math.ceil((apiCooldowns[coolKey] - Date.now()) / 1000) + 's and try again.');
        coolErr.status = 429; coolErr.path = path;
        return Promise.reject(coolErr);
      }
      // A page that renders before the stored sign-in is read would only get a 401 (People › Members did, on every
      // load); read it here instead of sending the call without it.
      if(!live.token) live.token = getStoredToken();
      var headers = {};
      if(options.headers){ Object.keys(options.headers).forEach(function(key){ headers[key]=options.headers[key]; }); }
      if(live.token) headers.Authorization = 'Bearer ' + live.token;
      var body;
      if(typeof options.body !== 'undefined'){
        headers['Content-Type'] = 'application/json';
        body = JSON.stringify(options.body);
      }
      var controller = typeof AbortController !== 'undefined' ? new AbortController() : null;
      var requestTimeoutMs = Math.max(1000, Number(options.timeoutMs || REQUEST_TIMEOUT_MS));
      var timeout = controller ? window.setTimeout(function(){ controller.abort(); }, requestTimeoutMs) : null;
      return fetch(path, { method:options.method || 'GET', headers:headers, body:body, credentials:'same-origin', signal:controller ? controller.signal : undefined })
        .then(function(res){
          if(timeout) window.clearTimeout(timeout);
          return res.text().then(function(text){
            var json=parseJsonSafe(text);
            if(!res.ok){
              var err=new Error((json && (json.error || json.message)) || text || ('HTTP '+res.status));
              err.status=res.status;
              err.path=path;
              if(json && json.code) err.code=json.code;
              if(res.status === 429){
                var retryAfter = Number(res.headers && res.headers.get && res.headers.get('Retry-After')) || 15;
                apiCooldowns[coolKey] = Date.now() + Math.min(30, Math.max(5, retryAfter)) * 1000;
              }
              throw err;
            }
            return json;
          });
        })
        .catch(function(err){
          if(timeout) window.clearTimeout(timeout);
          if(err && err.name === 'AbortError'){
            var timeoutErr = new Error('Request timed out.');
            timeoutErr.status = 408;
            timeoutErr.path = path;
            throw timeoutErr;
          }
          throw err;
        });
    }
    // A 403 that says the tool needs a bigger plan is not a broken feed: the page shows the plan message instead.
    function betaRecordPlanGate(path, err){
      if(!err || Number(err.status) !== 403) return false;
      var text = String(err.message || '');
      if(!/plan/i.test(text)) return false;
      live.planGates = live.planGates || {};
      live.planGates[String(path || '').split('?')[0]] = text;
      return true;
    }
    function betaPlanGate(pathPrefix){
      var gates = live.planGates || {};
      var keys = Object.keys(gates);
      for(var i = 0; i < keys.length; i++){ if(keys[i].indexOf(pathPrefix) === 0) return gates[keys[i]]; }
      return '';
    }
    function safeRequest(path, fallback){
      return apiRequest(path).catch(function(err){
        if(betaRecordPlanGate(path, err)) return fallback;
        // A feed this role may not read (a pastor and the children's rooms or cash) is not a failure to retry; it put
        // "feeds could not load. Retry." on every People and Church Life page for pastors.
        if(Number(err && err.status) === 403){ if(window.console && console.info) console.info('Admin beta feed not for this role', path); return fallback; }
        live.errors.push({ path:path, feed:feedNameFromPath(path), error:err });
        return fallback;
      });
    }
    function safeOptionalRequest(path, fallback){
      return apiRequest(path).catch(function(err){
        var status = Number(err && err.status || 0);
        if(status >= 500 || status === 0 || status === 408){
          live.errors.push({ path:path, feed:feedNameFromPath(path), error:err });
        } else if(window.console && console.info){
          console.info('Admin beta optional feed unavailable', path, status || (err && err.message));
        }
        return fallback;
      });
    }
    function churAiRecordSummary(row){
      row = row || {};
      return {
        label:String(row.title || row.name || row.serviceName || row.type || row.category || '').slice(0,120),
        status:String(row.status || row.state || '').slice(0,40),
        date:row.date || row.startsAt || row.startAt || row.scheduledAt || row.dueAt || row.createdAt || null,
        amount:firstNumber([row.amount,row.total,row.value],0) || undefined,
        fund:String(row.fundName || row.fundCode || '').slice(0,80) || undefined
      };
    }
    function buildChurAiContext(){
      var activePanel = document.querySelector('.panel.active');
      var panelName = activePanel ? activePanel.getAttribute('data-panel') : 'home';
      var activeSection = activePanel ? activePanel.getAttribute('data-active-section') : 'overview';
      return {
        generatedAt:new Date().toISOString(),
        church:{ name:String(live.church && live.church.name || 'Church workspace').slice(0,120) },
        currentWorkspace:{ panel:panelName || 'home', section:activeSection || 'overview' },
        finance:{
          totalsSummary:live.totalsSummary || {},
          totals:arrayOf(live.totals).slice(0,18).map(churAiRecordSummary),
          statementSummary:live.statementSummary && live.statementSummary.summary || {},
          expensesSummary:live.expenses && live.expenses.summary || {},
          payoutSummary:live.payouts && live.payouts.summary || {},
          budgetSummary:live.budgets && live.budgets.summary || {},
          activeFunds:arrayOf(live.funds).filter(function(row){ return row && row.active !== false && row.isActive !== false; }).length,
          recentTransactions:arrayOf(live.recent).slice(0,20).map(churAiRecordSummary)
        },
        people:{
          totalMembers:arrayOf(live.profiles).length,
          peopleMeta:live.peopleMeta || {},
          insights:live.insights && live.insights.overview || {},
          atRiskCount:arrayOf(live.insights && live.insights.atRiskMembers).length,
          followups:arrayOf(live.followups).slice(0,16).map(churAiRecordSummary),
          prayerRequestCount:arrayOf(live.prayerRequests).length
        },
        churchLife:{
          attendance:live.attendance && live.attendance.summary || {},
          operations:live.operationsOverview && live.operationsOverview.snapshot || {},
          attention:live.operationsOverview && live.operationsOverview.attention || {},
          services:arrayOf(live.services).slice(0,12).map(churAiRecordSummary),
          liveCheckins:live.liveCheckins && live.liveCheckins.summary || {},
          groups:arrayOf(live.groups).length,
          upcomingEvents:arrayOf(live.events).slice(0,10).map(churAiRecordSummary)
        },
        communications:{
          broadcasts:arrayOf(live.broadcasts).slice(0,10).map(churAiRecordSummary),
          messagingUsage:live.messagingUsage && (live.messagingUsage.summary || live.messagingUsage.usage) || {}
        },
        forms:{
          forms:arrayOf(live.forms && live.forms.forms).length,
          submissions:arrayOf(live.forms && live.forms.submissions).length,
          payments:arrayOf(live.forms && live.forms.payments).length
        }
      };
    }
    function scrollChurAiThread(){
      var thread = document.getElementById('churAiThread');
      if(thread) thread.scrollTop = thread.scrollHeight;
    }
    function appendChurAiMessage(role, text, meta){
      var list = document.getElementById('churAiMessages');
      if(!list) return null;
      var item = make('div','chur-ai-message ' + (role === 'user' ? 'user' : 'assistant'));
      item.appendChild(make('span','chur-ai-message__label',role === 'user' ? 'You' : 'CHUR AI'));
      item.appendChild(make('div','chur-ai-message__body',String(text || '')));
      if(meta) item.appendChild(make('span','chur-ai-message__meta',meta));
      list.appendChild(item);
      scrollChurAiThread();
      return item;
    }
    function appendChurAiThinking(){
      var list = document.getElementById('churAiMessages');
      if(!list) return null;
      var item = make('div','chur-ai-message assistant');
      item.id = 'churAiThinking';
      item.appendChild(make('span','chur-ai-message__label','CHUR AI'));
      var body = make('div','chur-ai-message__body');
      var dots = make('span','chur-ai-thinking');
      dots.setAttribute('aria-label','CHUR AI is thinking');
      dots.appendChild(document.createElement('i')); dots.appendChild(document.createElement('i')); dots.appendChild(document.createElement('i'));
      body.appendChild(dots); item.appendChild(body); list.appendChild(item); scrollChurAiThread();
      return item;
    }
    function openChurAi(){
      var drawer = document.getElementById('churAiDrawer');
      var backdrop = document.getElementById('churAiBackdrop');
      if(!drawer || !backdrop) return;
      closeTransientUi();
      churAiState.lastFocus = document.activeElement;
      drawer.classList.add('open'); drawer.setAttribute('aria-hidden','false');
      backdrop.classList.add('open'); backdrop.setAttribute('aria-hidden','false');
      window.setTimeout(function(){ var input=document.getElementById('churAiInput'); if(input) input.focus(); },180);
    }
    function closeChurAi(){
      var drawer = document.getElementById('churAiDrawer');
      var backdrop = document.getElementById('churAiBackdrop');
      if(drawer){ drawer.classList.remove('open'); drawer.setAttribute('aria-hidden','true'); }
      if(backdrop){ backdrop.classList.remove('open'); backdrop.setAttribute('aria-hidden','true'); }
      if(churAiState.lastFocus && churAiState.lastFocus.focus) churAiState.lastFocus.focus();
    }
    function askChurAi(question){
      question = String(question || '').trim().slice(0,800);
      if(question.length < 2 || churAiState.loading) return;
      var history = churAiState.messages.slice(-6);
      churAiState.messages.push({ role:'user', text:question });
      appendChurAiMessage('user',question);
      var input = document.getElementById('churAiInput');
      var send = document.getElementById('churAiSend');
      var prompts = document.getElementById('churAiPrompts');
      if(input){ input.value=''; input.style.height=''; }
      if(prompts) prompts.hidden = true;
      churAiState.loading = true;
      if(send) send.disabled = true;
      var thinking = appendChurAiThinking();
      apiRequest('/api/admin/ai/ask', { method:'POST', body:{ question:question, history:history, context:buildChurAiContext() }, timeoutMs:35000 })
        .then(function(result){
          if(thinking) thinking.remove();
          var answer = String(result && result.answer || '').trim() || 'I could not produce an answer from the available portal data.';
          churAiState.messages.push({ role:'assistant', text:answer });
          // the church's monthly CHUR AI answers (plan allowance, 2026-10-01) instead of model tokens
          var allow = result && result.allowance;
          appendChurAiMessage('assistant',answer,allow && allow.limit ? allow.used + ' of ' + allow.limit + ' answers this month' : 'CHUR AI');
        })
        .catch(function(err){
          if(thinking) thinking.remove();
          appendChurAiMessage('assistant',(err && err.message) || 'CHUR AI could not answer right now.',err && err.code === 'CHUR_AI_MONTHLY_LIMIT' ? 'Monthly answers used' : 'Not sent');
        })
        .finally(function(){
          churAiState.loading = false;
          if(send) send.disabled = false;
          if(input) input.focus();
        });
    }
    function liveStatus(message){ setText('betaLiveStatus', message); }
    function renderIdentity(){
      var church = live.church || {};
      var churchName = String(church.name || church.organizationName || 'Church workspace').trim() || 'Church workspace';
      setText('betaChurchName', churchName);
      var churchNode = $('betaChurchName');
      if(churchNode) churchNode.title = churchName;
      if(church.name) document.title = 'Churpay beta - ' + church.name;
    }
    function monthlyTrendData(){
      var rows = live.growth && Array.isArray(live.growth.monthlyTrend) ? live.growth.monthlyTrend.slice() : [];
      if(rows.length){
        rows.sort(function(a,b){ return new Date(a.monthStart || a.month_start || 0) - new Date(b.monthStart || b.month_start || 0); });
        rows = rows.slice(-12);
        return {
          labels: rows.map(function(row){ return formatMonthShort(row.monthStart || row.month_start); }),
          data: rows.map(function(row){ return firstNumber([row.income, row.amount, row.total], 0); })
        };
      }
      return { labels:['No data'], data:[0] };
    }
    function weeklyTrendData(){
      var rows = live.growth && Array.isArray(live.growth.weeklyTrend) ? live.growth.weeklyTrend.slice() : [];
      if(rows.length){
        rows.sort(function(a,b){ return new Date(a.weekStart || a.week_start || 0) - new Date(b.weekStart || b.week_start || 0); });
        rows = rows.slice(-12);
        return {
          labels: rows.map(function(row){ return formatDateShort(row.weekStart || row.week_start); }),
          data: rows.map(function(row){ return firstNumber([row.amount, row.income, row.total], 0); })
        };
      }
      return { labels:['No data'], data:[0] };
    }
    function fundTotals(){
      var rows = Array.isArray(live.totals) ? live.totals.slice() : [];
      rows = rows.filter(function(row){ return firstNumber([row.total], 0) > 0; });
      rows.sort(function(a,b){ return firstNumber([b.total],0) - firstNumber([a.total],0); });
      return rows.slice(0,4);
    }
    function activeFunds(){
      return arrayOf(live.funds).filter(function(row){ return row && row.id && row.active !== false; });
    }
    function helpAssigneeOptions(){
      // live.profiles is the People directory the portal already loads; personKey/personName are its accessors
      var people = arrayOf(live.profiles).concat(arrayOf(live.volunteerMemberOptions));
      var seen = {}; var options = [];
      people.forEach(function(m){
        if(!m) return;
        var pk = personKey(m);
        var name = personName(m);
        if(!pk || !name || name === 'Unnamed person' || seen[pk]) return;
        seen[pk] = 1;
        options.push({ label:name, value:pk });
      });
      options.sort(function(a, b){ return a.label.localeCompare(b.label); });
      return options.length ? options : [{ label:'No members loaded', value:'' }];
    }
    function fundSelectOptions(){
      var rows = activeFunds();
      if(!rows.length) return [{ label:'No active funds loaded', value:'' }];
      return rows.map(function(row){
        return { label:String(row.name || row.code || 'Fund'), value:String(row.id) };
      });
    }
    function section18aDonorOptions(){
      var rows = arrayOf(live.section18a && live.section18a.donors).filter(function(row){
        return row && (row.donorKey || row.key || row.email || row.phone);
      });
      if(!rows.length) return [{ label:'No donors ready', value:'' }];
      return rows.map(function(row){
        var key = String(row.donorKey || row.key || row.email || row.phone || '').trim();
        var label = String(row.donorName || row.name || row.email || row.phone || key).trim();
        return { label:label, value:key };
      });
    }
    function approvalPayrollRunOptions(){
      var rows = arrayOf(live.payroll && live.payroll.runs).filter(function(row){
        return row && row.id && String(row.status || '').toUpperCase() === 'DRAFT';
      });
      if(!rows.length) return [{ label:'No payroll runs awaiting approval', value:'' }];
      return rows.map(function(row){
        return { label:String(row.periodLabel || row.monthLabel || row.runLabel || row.id).trim(), value:String(row.id) };
      });
    }
    function approvedPayrollRunOptions(){
      var rows = arrayOf(live.payroll && live.payroll.runs).filter(function(row){
        return row && row.id && String(row.status || '').toUpperCase() === 'APPROVED';
      });
      if(!rows.length) return [{ label:'No approved payroll runs', value:'' }];
      return rows.map(function(row){
        return { label:String(row.title || row.periodLabel || row.monthLabel || row.id).trim(), value:String(row.id) };
      });
    }
    function payrollRunOptions(){
      var rows = arrayOf(live.payroll && live.payroll.runs).filter(function(row){ return row && row.id; });
      if(!rows.length) return [{ label:'No payroll runs loaded', value:'' }];
      return rows.map(function(row){
        return { label:[row.title || row.periodLabel || row.id, labelize(row.status || '')].filter(Boolean).join(' · '), value:String(row.id) };
      });
    }
    function paidPayrollRunOptions(){
      var rows = arrayOf(live.payroll && live.payroll.runs).filter(function(row){
        return row && row.id && ['PAID','APPROVED'].indexOf(String(row.status || '').toUpperCase()) >= 0;
      });
      if(!rows.length) return [{ label:'No approved or paid payroll runs', value:'' }];
      return rows.map(function(row){
        return { label:[row.title || row.periodLabel || row.id, labelize(row.status || '')].filter(Boolean).join(' · '), value:String(row.id) };
      });
    }
    function serviceSelectOptions(){
      var rows = arrayOf(live.services).filter(function(row){ return row && row.id; });
      if(!rows.length) return [{ label:'No services loaded', value:'' }];
      return rows.map(function(row){
        return { label:[row.serviceName || row.name || 'Service', formatDateOnly(row.serviceDate || row.startsAt)].filter(Boolean).join(' · '), value:String(row.id) };
      });
    }
    function eventSelectOptions(){
      var rows = arrayOf(live.events).filter(function(row){ return row && row.id; });
      if(!rows.length) return [{ label:'No events loaded', value:'' }];
      return rows.map(function(row){
        return { label:[row.title || 'Event', formatDateOnly(row.startsAt || row.createdAt)].filter(Boolean).join(' · '), value:String(row.id) };
      });
    }
    function projectSelectOptions(){
      var rows = arrayOf(live.projects).filter(function(row){ return row && row.id; });
      if(!rows.length) return [{ label:'No projects loaded', value:'' }];
      return rows.map(function(row){ return { label:String(row.title || row.slug || row.id), value:String(row.id) }; });
    }
    function jobSelectOptions(){
      var rows = arrayOf(live.jobs).filter(function(row){ return row && row.id; });
      if(!rows.length) return [{ label:'No jobs loaded', value:'' }];
      return rows.map(function(row){ return { label:String(row.title || row.slug || row.id), value:String(row.id) }; });
    }
    function groupSelectOptions(){
      var rows = arrayOf(live.groups).filter(function(row){ return row && row.id; });
      if(!rows.length) return [{ label:'No groups loaded', value:'' }];
      return rows.map(function(row){ return { label:String(row.name || row.code || row.id), value:String(row.id) }; });
    }
    function memberSelectOptions(){
      var rows = arrayOf(live.volunteerMemberOptions).length ? arrayOf(live.volunteerMemberOptions) : arrayOf(live.profiles);
      rows = rows.filter(function(row){ return row && (row.id || row.memberPk) && !profileIsVisitor(row); });
      if(!rows.length) return [{ label:'No members loaded', value:'' }];
      return rows.map(function(row){
        return { label:[personName(row), row.memberId || row.member_id || row.phone || row.email].filter(Boolean).join(' · '), value:String(row.id || row.memberPk) };
      });
    }
    function payrollMemberSelectOptions(){
      var linked = new Set(firstArrayValue(live.payroll, ['employees']).map(function(row){ return String(row.memberId || ''); }).filter(Boolean));
      var rows = arrayOf(live.payrollMemberOptions).filter(function(row){ return row && row.id && !linked.has(String(row.id)); });
      if(!rows.length) return [{ label:'No unlinked church members', value:'' }];
      return [{ label:'Select a church member', value:'' }].concat(rows.map(function(row){
        return {
          label:[row.fullName || 'Member', row.memberId || row.email || row.phone, row.volunteerRoles].filter(Boolean).join(' · '),
          value:String(row.id)
        };
      }));
    }
    function peopleSelectOptions(){
      var rows = arrayOf(live.profiles).filter(function(row){ return row && (row.id || row.memberPk); });
      if(!rows.length) return [{ label:'No people loaded', value:'' }];
      return rows.map(function(row){
        return {
          label:[personName(row), profileIsVisitor(row) ? 'Visitor' : 'Member', row.memberId || row.member_id || row.phone || row.email].filter(Boolean).join(' · '),
          value:String(row.id || row.memberPk)
        };
      });
    }
    function ministrySelectOptions(){
      var rows = arrayOf(live.ministries).filter(function(row){ return row && row.id && row.active !== false; });
      if(!rows.length) return [{ label:'No volunteer teams loaded', value:'' }];
      return rows.map(function(row){ return { label:String(row.name || row.code || row.id), value:String(row.id) }; });
    }
    function ministryRoleSelectOptions(){
      var rows = arrayOf(live.ministryRoles).filter(function(row){ return row && row.id && row.active !== false; });
      if(!rows.length) return [{ label:'No volunteer roles loaded', value:'' }];
      return rows.map(function(row){
        return { label:[row.ministryName || row.ministry_name || 'Team', row.roleName || row.role_name || 'Member'].filter(Boolean).join(' · '), value:String(row.id) };
      });
    }
    /* A schedule belongs to one team, so its assignment can only take that team's roles; blank = no particular role. */
    function scheduleRoleSelectOptions(scheduleId){
      var schedule = arrayOf(live.schedules).filter(function(row){ return row && String(row.id) === String(scheduleId || ''); })[0];
      var ministryId = schedule && (schedule.ministryId || schedule.ministry_id);
      var rows = arrayOf(live.ministryRoles).filter(function(row){ return row && row.id && row.active !== false && (!ministryId || String(row.ministryId || row.ministry_id || '') === String(ministryId)); });
      return [{ label:'No particular role', value:'' }].concat(rows.map(function(row){
        return { label:ministryId ? String(row.roleName || row.role_name || 'Member') : [row.ministryName || row.ministry_name || 'Team', row.roleName || row.role_name || 'Member'].join(' · '), value:String(row.id) };
      }));
    }
    function scheduleSelectOptions(){
      var rows = arrayOf(live.schedules).filter(function(row){ return row && row.id; });
      if(!rows.length) return [{ label:'No schedules loaded', value:'' }];
      return rows.map(function(row){ return { label:[row.title || row.ministryName || 'Schedule', formatDateOnly(row.scheduleDate)].filter(Boolean).join(' · '), value:String(row.id) }; });
    }
    function childOpenCheckinOptions(){
      var rows = arrayOf(live.childrenCheckins && live.childrenCheckins.checkIns).filter(function(row){
        return row && row.id && !(row.checkedOutAt || row.checked_out_at);
      });
      if(!rows.length) return [{ label:'No open child check-ins loaded', value:'' }];
      return rows.map(function(row){
        return {
          label:[row.childName || row.childMemberName || 'Child', row.serviceName || row.service_name || '', formatDateTime(row.checkedInAt || row.checked_in_at || row.createdAt)].filter(Boolean).join(' · '),
          value:String(row.id)
        };
      });
    }
    function followupSelectOptions(){
      var rows = arrayOf(live.followups).filter(function(row){ return row && row.id && String(row.status || '').toUpperCase() !== 'CLOSED'; });
      if(!rows.length) return [{ label:'No open follow-ups', value:'' }];
      return rows.map(function(row){
        return { label:[row.title || personName(row), row.visitorName || row.memberName || row.assignedToName || 'Care'].filter(Boolean).join(' · '), value:String(row.id) };
      });
    }
    function mergeRowsById(){
      var map = {};
      var out = [];
      Array.prototype.forEach.call(arguments, function(rows){
        arrayOf(rows).forEach(function(row){
          var id = String(row && row.id || '').trim();
          if(!id) return;
          if(!map[id]){
            map[id] = row;
            out.push(row);
          }else{
            Object.assign(map[id], row);
          }
        });
      });
      return out;
    }
    function accountantAccessValue(){
      var tabs = arrayOf(live.portalSettings && live.portalSettings.accountantTabs);
      return tabs.length ? tabs.join(',') : 'dashboard,transactions,statements,funds,members';
    }
    function renderLegend(id, rows, colors, total){
      var node=$(id); if(!node) return;
      clear(node);
      rows.forEach(function(row, i){
        var item=make('span');
        var dot=make('i');
        dot.style.background = colors[i % colors.length];
        item.appendChild(dot);
        item.appendChild(document.createTextNode(row.label + ' '));
        item.appendChild(make('b','', row.value));
        node.appendChild(item);
      });
      if(!rows.length){
        var empty=make('span');
        var emptyDot=make('i'); emptyDot.style.background='var(--line2)';
        empty.appendChild(emptyDot);
        empty.appendChild(document.createTextNode(total || 'No live rows yet'));
        node.appendChild(empty);
      }
    }
    function renderRecentGiving(){
      var body=$('homeRecentGivingBody');
      if(!body) return;
      clear(body);
      var rows = live.recent.slice(0,5);
      if(!rows.length){
        var empty=document.createElement('tr');
        empty.appendChild(cell('No recent giving yet.', '', 6));
        empty.firstChild.colSpan = 6;
        body.appendChild(empty);
        return;
      }
      rows.forEach(function(tx){
        var tr=document.createElement('tr');
        tr.appendChild(cell(make('span','ck')));
        tr.appendChild(cell(payerName(tx)));
        tr.appendChild(cell(fundName(tx)));
        tr.appendChild(cell(methodName(tx)));
        var amount=make('b','', formatMoney(txAmount(tx)));
        tr.appendChild(cell(amount,'r'));
        tr.appendChild(cell(statusNode(statusKind(tx)),'r'));
        body.appendChild(tr);
      });
    }
    function homeDateValue(value){
      if(!value) return 0;
      var date = localDateFromIsoDate(value) || new Date(value);
      var time = date.getTime();
      return isFinite(time) ? time : 0;
    }
    function homeFirstDate(row, fields){
      for(var i=0;i<fields.length;i++){
        var value = row && row[fields[i]];
        if(value) return value;
      }
      return null;
    }
    function homeCommandContext(){
      var profiles=arrayOf(live.profiles);
      var meta=live.peopleMeta || {};
      var counts=meta.counts || {};
      var visitorCount=firstNumber([counts.visitors, counts.visitorCount], profiles.filter(profileIsVisitor).length);
      var memberCount=firstNumber([counts.members, counts.memberCount], profiles.filter(function(row){ return !profileIsVisitor(row); }).length);
      var totalPeople=firstNumber([counts.all, counts.allCount, meta.count], memberCount + visitorCount);
      var attendanceRows=arrayOf(live.attendance.rows).slice().sort(function(a,b){
        return homeDateValue(attendanceRowDate(a)) - homeDateValue(attendanceRowDate(b));
      }).filter(function(row){ return attendanceRowTotal(row) !== null; });
      var serviceRows=arrayOf(live.services).slice().sort(function(a,b){
        return homeDateValue(a && (a.serviceDate || a.startsAt || a.startAt || a.date)) - homeDateValue(b && (b.serviceDate || b.startsAt || b.startAt || b.date));
      });
      var serviceAttendanceRows=serviceRows.filter(function(row){ return attendanceRowTotal(row) !== null; });
      var chartRows=attendanceRows.length ? attendanceRows : serviceAttendanceRows;
      var latestAttendance=chartRows.length ? chartRows[chartRows.length - 1] : null;
      var todayStart = new Date(new Date().toDateString()).getTime();
      var nextService=serviceRows.filter(function(row){
        return homeDateValue(row && (row.serviceDate || row.startsAt || row.startAt || row.date)) >= todayStart;
      })[0] || serviceRows[serviceRows.length - 1] || null;
      var firstTime=arrayOf(live.autoPreview.firstTimeVisitors);
      var openFollowups=arrayOf(live.followups).filter(function(row){ return String(row.status || row.followupStatus || '').toUpperCase() !== 'CLOSED'; });
      var newConverts=newConvertMetrics();
      var activeGroups=arrayOf(live.groups).filter(function(row){ return row.active !== false; });
      var childrenSummary = live.childrenCheckins.summary || {};
      var childrenCount=firstNumber([childrenSummary.open, childrenSummary.count, childrenSummary.total, arrayOf(live.childrenCheckins.checkIns).length], 0);
      var firstTimeCount=firstNumber([firstTime.length, attendanceFirstTime(latestAttendance)], 0);
      return {
        profiles:profiles,
        memberCount:memberCount,
        visitorCount:visitorCount,
        totalPeople:totalPeople,
        latestAttendance:latestAttendance,
        latestAttendanceTotal:attendanceRowTotal(latestAttendance),
        nextService:nextService,
        firstTime:firstTime,
        firstTimeCount:firstTimeCount,
        openFollowups:openFollowups,
        newConverts:newConverts,
        activeGroups:activeGroups,
        childrenCount:childrenCount,
        events:arrayOf(live.events),
        broadcasts:arrayOf(live.broadcasts)
      };
    }
    function boolish(value){
      if(typeof value === 'boolean') return value;
      if(typeof value === 'number') return value !== 0;
      if(typeof value === 'string'){
        var text = value.trim().toLowerCase();
        if(['true','yes','y','1','connected','enabled','active','ready','complete','completed'].indexOf(text) >= 0) return true;
        if(['false','no','n','0','disconnected','disabled','inactive','pending','missing','incomplete'].indexOf(text) >= 0) return false;
      }
      return null;
    }
    function paymentSetupConnected(){
      var settings = live.portalSettings || {};
      var church = live.church || {};
      var candidates = [
        settings.paystackConnected,
        settings.paymentsConnected,
        settings.paymentProviderConnected,
        settings.paymentSetupComplete,
        settings.paystack && settings.paystack.connected,
        settings.paystack && settings.paystack.enabled,
        church.paystackConnected,
        church.paystackEnabled,
        church.paymentsConnected,
        church.paymentProviderConnected
      ];
      for(var i=0;i<candidates.length;i++){
        var parsed = boolish(candidates[i]);
        if(parsed !== null) return parsed;
      }
      if(church.paystackSubaccountCode || church.paystackSubaccountId || church.paystackRecipientCode || church.paystackSubaccount || settings.paystackSubaccountCode) return true;
      if(live.recent.length || firstArrayValue(live.payouts, ['payouts']).length || firstArrayValue(live.givingLinks, ['givingLinks','links','rows','data']).length) return true;
      return false;
    }
    function cashToVerifySummary(){
      var overview = (live.growth && live.growth.overview) || {};
      var pendingCash = overview.pendingCash || {};
      var cashRows = firstArrayValue(live.cashGivings, ['cashGivings','rows','data']);
      var pendingRows = cashRows.filter(function(row){
        if(typeof cashGivingNeedsApproval === 'function') return cashGivingNeedsApproval(row);
        var status = String(row.status || row.reviewStatus || '').toUpperCase();
        return !status || ['PENDING','PENDING_APPROVAL','AWAITING_REVIEW'].indexOf(status) >= 0;
      });
      var pendingAmount = pendingRows.reduce(function(sum,row){
        return sum + firstNumber([row.amount, row.amountGross, row.grossAmount, row.netAmount],0);
      },0);
      // Kiosk counts waiting for approval are one record each; their fund lines are counted through the count, not the queue.
      firstArrayValue(live.cashCounts, ['cashCounts']).forEach(function(row){
        if(String(row.status || 'PENDING').toUpperCase() !== 'PENDING') return;
        if(pendingRows.some(function(cashRow){ return String(cashRow.cashCountId || '') === String(row.id || ''); })) return;
        pendingRows.push(row);
        pendingAmount += Number(row.totalAmountCents || 0) / 100;
      });
      var deposits = firstArrayValue(live.cashDeposits, ['deposits','rows','data']);
      var unexplained = deposits.reduce(function(sum,row){
        return sum + Math.abs(cashDepositDifference(row));
      },0);
      return {
        count:firstNumber([pendingCash.count, pendingRows.length], 0),
        amount:firstNumber([pendingCash.amount, pendingAmount], 0),
        unexplained:unexplained,
        rows:pendingRows
      };
    }
    function toggleHomeDashboard(visible){
      var panel = document.querySelector('.panel[data-panel="home"]');
      if(!panel) return;
      Array.prototype.slice.call(panel.querySelectorAll(':scope > .grp, :scope > .row')).forEach(function(block){
        block.hidden = !visible;
        block.style.display = visible ? '' : 'none';
      });
    }
    function renderHomeActivationJourney(){
      var node = $('homeActivationJourney');
      if(!live.loaded || live.homeSetupUnavailable){
        // Never show the activation checklist before live data has answered —
        // unavailable setup data must not be interpreted as an unconfigured church.
        if(node){ node.hidden = true; clear(node); }
        toggleHomeDashboard(true);
        return true;
      }
      var paymentConnected = paymentSetupConnected();
      var fundsReady = activeFunds().length > 0;
      var profileReady = !!(live.church && live.church.name);
      var linkReady = firstArrayValue(live.givingLinks, ['givingLinks','links','rows','data']).length > 0 || (paymentConnected && fundsReady);
      var activated = paymentConnected && fundsReady;
      toggleHomeDashboard(activated);
      if(!node) return activated;
      node.hidden = activated;
      clear(node);
      if(activated) return true;
      var card = make('div','card setup-journey-card');
      card.appendChild(make('h3','', 'Finish church activation'));
      card.appendChild(make('p','', 'Turn the live admin workspace on by completing payments, funds, and a shareable giving route.'));
      var steps = make('div','setup-journey-list');
      [
        { icon:'ti ti-building', title:'Profile', detail:profileReady ? 'Church profile is available.' : 'Confirm the church profile.', done:profileReady, tab:'admin', sub:'Church profile' },
        { icon:'ti ti-plug-connected', title:'Connect Paystack', detail:paymentConnected ? 'Payments look connected.' : 'Connect the settlement account.', done:paymentConnected, tab:'admin', sub:'Payments', action:'connectPaystack' },
        { icon:'ti ti-tags', title:'Create fund', detail:fundsReady ? activeFunds().length + ' active fund(s).' : 'Create at least one giving fund.', done:fundsReady, tab:'giving', sub:'Funds', action:'createFund' },
        { icon:'ti ti-qrcode', title:'Share link / QR', detail:linkReady ? 'Ready to share with donors.' : 'Generate a QR or giving link.', done:linkReady, tab:'giving', sub:'Funds', action:'generateQr' }
      ].forEach(function(step){
        var item = make('button','setup-step ' + (step.done ? 'is-done' : 'is-active'));
        item.type = 'button';
        item.setAttribute('data-home-tab', step.tab);
        item.setAttribute('data-home-sub', step.sub);
        if(step.action) item.setAttribute('data-home-action', step.action);
        item.appendChild(make('i', step.icon));
        item.appendChild(make('b','', step.title));
        item.appendChild(make('span','', step.detail));
        steps.appendChild(item);
      });
      card.appendChild(steps);
      var actions = make('div','setup-journey-actions');
      var primary = make('button','btn primary', paymentConnected ? 'Create fund' : 'Connect Paystack');
      primary.type = 'button';
      primary.setAttribute('data-home-tab', paymentConnected ? 'giving' : 'admin');
      primary.setAttribute('data-home-sub', paymentConnected ? 'Funds' : 'Payments');
      primary.setAttribute('data-home-action', paymentConnected ? 'createFund' : 'connectPaystack');
      actions.appendChild(primary);
      var refresh = make('button','btn ghost','Refresh status');
      refresh.type = 'button';
      refresh.setAttribute('data-home-refresh','true');
      actions.appendChild(refresh);
      card.appendChild(actions);
      node.appendChild(card);
      return false;
    }
    function serviceDateValue(row){
      return row && (row.startsAt || row.startAt || row.serviceDate || row.date || row.meetingDate);
    }
    function serviceForToday(ctx){
      if(live.errors.length) return null;
      var today = isoTodayLocal();
      return arrayOf(ctx && ctx.services || live.services).find(function(row){
        return dateInputValue(serviceDateValue(row)) === today;
      }) || null;
    }
    function renderHomeSundayMode(ctx){
      var node = $('homeSundayMode');
      if(!node) return;
      var service = serviceForToday(ctx);
      node.hidden = !service;
      clear(node);
      if(!service) return;
      var cash = cashToVerifySummary();
      var name = service.serviceName || service.name || 'Today service';
      var time = timeInputValue(serviceDateValue(service));
      var card = make('div','card home-sunday-card');
      var top = make('div','home-sunday-top');
      var copy = make('div');
      copy.appendChild(make('h3','', 'Sunday mode'));
      copy.appendChild(make('p','', name + (time ? ' · ' + time : '') + ' is on today.'));
      top.appendChild(copy);
      var actions = make('div','home-sunday-actions');
      [
        { label:'Record cash count', tab:'giving', sub:'Cash giving', action:'cashDeposit', cls:'primary' },
        { label:'Capture attendance', tab:'life', sub:'Attendance', action:'recordAttendance', cls:'ghost' },
        { label:'Open check-in', tab:'life', sub:'Check-in', cls:'ghost' }
      ].forEach(function(item){
        var btn = make('button','btn ' + item.cls, item.label);
        btn.type = 'button';
        btn.setAttribute('data-home-tab', item.tab);
        btn.setAttribute('data-home-sub', item.sub);
        if(item.action) btn.setAttribute('data-home-action', item.action);
        actions.appendChild(btn);
      });
      top.appendChild(actions);
      card.appendChild(top);
      var stats = make('div','home-sunday-stats');
      [
        ['Latest attendance', ctx.latestAttendance ? formatCount(ctx.latestAttendanceTotal || 0) : '-'],
        ['Cash to verify', cash.count ? formatCount(cash.count) + ' · ' + formatMoney(cash.amount) : 'Clear'],
        ['Children checked in', formatCount(ctx.childrenCount)]
      ].forEach(function(row){
        var stat = make('div','home-sunday-stat');
        stat.appendChild(make('span','', row[0]));
        stat.appendChild(make('b','', row[1]));
        stats.appendChild(stat);
      });
      card.appendChild(stats);
      node.appendChild(card);
    }
    function setHomeMeta(id, text, good){
      var node=$(id);
      if(!node) return;
      node.textContent=String(text);
      node.style.color = good === false ? 'var(--warn)' : 'var(--ok)';
    }
    function renderHomeSnapshot(amount, overview, ctx){
      setText('betaHomeSnapshotGiving', formatMoney(amount));
      setText('betaHomeSnapshotGivingSub', (live.growth && live.growth.labels && live.growth.labels.thisMonth) || 'This month');
      setTrend('betaHomeSnapshotGivingTrend', overview.amountChangePct);
      var cash = cashToVerifySummary();
      setText('betaHomeSnapshotAttendance', formatCount(cash.count));
      setText('betaHomeSnapshotAttendanceSub', cash.count ? formatMoney(cash.amount) + ' pending approval' : (cash.unexplained ? formatMoney(cash.unexplained) + ' still to explain' : 'Cash giving clear'));
      setHomeMeta('betaHomeSnapshotAttendanceTrend', cash.count || cash.unexplained ? 'Review' : 'Clear', !(cash.count || cash.unexplained));
      setText('betaHomeSnapshotPeople', formatCount(ctx.totalPeople));
      setText('betaHomeSnapshotPeopleSub', formatCount(ctx.memberCount) + ' members · ' + formatCount(ctx.visitorCount) + ' visitors');
      setHomeMeta('betaHomeSnapshotPeopleMeta', 'Live', true);
      setText('betaHomeSnapshotCare', formatCount(ctx.openFollowups.length));
      setText('betaHomeSnapshotCareSub', ctx.firstTimeCount ? formatCount(ctx.firstTimeCount) + ' first-time visitor(s)' : 'Care queue');
      setHomeMeta('betaHomeSnapshotCareMeta', ctx.openFollowups.length ? 'Due' : 'Clear', !ctx.openFollowups.length);
      setText('betaHomeSnapshotNewConverts', formatCount(ctx.newConverts.thisMonth.length));
      setHomeMeta(
        'betaHomeSnapshotNewConvertsMeta',
        ctx.newConverts.open.length ? formatCount(ctx.newConverts.open.length) + ' open' : 'Clear',
        !ctx.newConverts.open.length
      );
    }
    function appendHomeListItem(node, icon, title, detail, meta){
      if(!node) return;
      var item=make('div','it');
      var iconWrap=make('span','ic'); iconWrap.appendChild(make('i', icon));
      var text=make('div','tx');
      text.appendChild(make('b','', title));
      text.appendChild(make('span','', detail || 'Live'));
      item.appendChild(iconWrap);
      item.appendChild(text);
      item.appendChild(make('span','meta', meta || '-'));
      node.appendChild(item);
    }
    function renderHomeChurchLife(ctx){
      var next=ctx.nextService;
      var nextDate=next && (next.startsAt || next.startAt || next.serviceDate || next.date);
      var latest=ctx.latestAttendance;
      var latestLabel=latest ? formatCount(ctx.latestAttendanceTotal || 0) + ' · ' + formatDateOnly(attendanceRowDate(latest)) : '-';
      renderMini('homeChurchLifeStats', [
        ['Next service', next ? ((next.serviceName || next.name || 'Service') + ' · ' + formatDateOnly(nextDate)) : '-'],
        ['Latest attendance', latestLabel],
        ['Children checked in', formatCount(ctx.childrenCount)],
        ['Check-in', next ? (next.published === false || next.status === 'closed' ? 'Closed' : 'Ready') : 'No service']
      ]);
    }
    function renderHomePeopleCare(ctx){
      var node=$('homePeopleCareList');
      if(!node) return;
      clear(node);
      appendHomeListItem(node, 'ti ti-user-check', 'Follow-ups due', ctx.openFollowups.length ? 'people waiting for care contact' : 'no open follow-ups', formatCount(ctx.openFollowups.length));
      appendHomeListItem(node, 'ti ti-user-heart', 'First-time visitors', ctx.firstTimeCount ? 'from the latest visitor flow' : 'no first-time visitor rows', formatCount(ctx.firstTimeCount));
      appendHomeListItem(node, 'ti ti-users-group', 'Active groups', ctx.activeGroups.length ? 'groups available for care' : 'no groups loaded', formatCount(ctx.activeGroups.length));
      appendHomeListItem(node, 'ti ti-address-book', 'Visitor directory', ctx.visitorCount ? 'profiles marked as visitors' : 'no visitors loaded', formatCount(ctx.visitorCount));
    }
    function renderHomeRecentActivity(ctx){
      var node=$('homeRecentActivityList');
      if(!node) return;
      clear(node);
      var activity=[];
      live.recent.slice(0,3).forEach(function(tx){
        activity.push({
          time:homeDateValue(homeFirstDate(tx, ['createdAt','created_at','paidAt','paid_at','transactionDate','date'])),
          icon:'ti ti-wallet',
          title:payerName(tx),
          detail:fundName(tx) + ' · ' + formatMoney(txAmount(tx)),
          meta:statusKind(tx).label
        });
      });
      ctx.profiles.slice().sort(function(a,b){
        return homeDateValue(homeFirstDate(b, ['joinedAt','memberSince','createdAt','created_at','firstSeenAt'])) - homeDateValue(homeFirstDate(a, ['joinedAt','memberSince','createdAt','created_at','firstSeenAt']));
      }).slice(0,1).forEach(function(row){
        activity.push({
          time:homeDateValue(homeFirstDate(row, ['joinedAt','memberSince','createdAt','created_at','firstSeenAt'])),
          icon:profileIsVisitor(row) ? 'ti ti-user-heart' : 'ti ti-user-plus',
          title:personName(row),
          detail:profileIsVisitor(row) ? 'visitor profile added' : 'member profile added',
          meta:formatDateOnly(homeFirstDate(row, ['joinedAt','memberSince','createdAt','created_at','firstSeenAt']))
        });
      });
      if(ctx.latestAttendance){
        activity.push({
          time:homeDateValue(attendanceRowDate(ctx.latestAttendance)),
          icon:'ti ti-calendar-check',
          title:attendanceRowName(ctx.latestAttendance),
          detail:'attendance captured',
          meta:formatCount(ctx.latestAttendanceTotal || 0)
        });
      }
      ctx.broadcasts.slice(0,1).forEach(function(row){
        activity.push({
          time:homeDateValue(row.sentAt || row.createdAt || row.created_at),
          icon:'ti ti-send',
          title:row.title || row.subject || 'Broadcast',
          detail:labelize(row.status || 'sent'),
          meta:formatCount(firstNumber([row.recipientCount, row.sentCount, row.totalRecipients],0))
        });
      });
      activity.sort(function(a,b){ return b.time - a.time; });
      if(!activity.length){
        emptyList('homeRecentActivityList', 'No recent activity loaded');
        return;
      }
      activity.slice(0,5).forEach(function(row){
        appendHomeListItem(node, row.icon, row.title, row.detail, row.meta);
      });
    }
    function renderHomeUpcoming(ctx){
      var node=$('homeUpcomingList');
      if(!node) return;
      clear(node);
      var rows=[];
      if(ctx.nextService){
        rows.push({
          icon:'ti ti-building-church',
          title:ctx.nextService.serviceName || ctx.nextService.name || 'Next service',
          detail:formatDateOnly(ctx.nextService.startsAt || ctx.nextService.startAt || ctx.nextService.serviceDate || ctx.nextService.date),
          meta:ctx.nextService.published === false ? 'Closed' : 'Ready'
        });
      }
      ctx.events.slice(0,2).forEach(function(row){
        rows.push({
          icon:'ti ti-calendar-event',
          title:row.title || 'Event',
          detail:[formatDateOnly(row.startsAt || row.startAt || row.eventDate), row.venue || row.campusName || ''].filter(Boolean).join(' · '),
          meta:formatCount(firstNumber([row.totalRegistrationCount, row.registrationCount],0))
        });
      });
      ctx.broadcasts.slice(0,1).forEach(function(row){
        rows.push({
          icon:'ti ti-send',
          title:row.title || row.subject || 'Broadcast',
          detail:labelize(row.status || 'draft'),
          meta:formatDateOnly(row.scheduledFor || row.createdAt || row.sentAt)
        });
      });
      if(!rows.length){
        emptyList('homeUpcomingList', 'No upcoming work loaded');
        return;
      }
      rows.slice(0,5).forEach(function(row){
        appendHomeListItem(node, row.icon, row.title, row.detail, row.meta);
      });
    }
    function renderAttention(){
      var node=$('homeAttentionList'); if(!node) return;
      refreshChartTokens();
      if(typeof hasLoadFailures === 'function' && hasLoadFailures()){
        clear(node);
        var failItem=make('div','a is-error-row');
        var failPip=make('span','pip'); failPip.style.background='var(--bad)';
        var failText=make('div');
        failText.appendChild(make('b','',"Couldn't load what needs attention"));
        failText.appendChild(make('span','', loadFailureText() + '. Nothing here is a verdict on your data.'));
        appendRetryAction(failText);
        failItem.appendChild(failPip); failItem.appendChild(failText); node.appendChild(failItem);
        return;
      }
      var overview=(live.growth && live.growth.overview) || {};
      var pendingCash=overview.pendingCash || {};
      var pendingCount=firstNumber([pendingCash.count], 0);
      var pendingAmount=firstNumber([pendingCash.amount], 0);
      var warnRows=live.recent.filter(function(tx){ return statusKind(tx).cls !== 'ok'; }).length;
      var ctx=homeCommandContext();
      var alertSummary=live.paymentAlerts && live.paymentAlerts.summary || {};
      var openPaymentAlerts=firstNumber([
        alertSummary.alerts && alertSummary.alerts.open,
        alertSummary.reconciliation && alertSummary.reconciliation.open,
        live.reliability && live.reliability.alerts && live.reliability.alerts.open
      ], 0);
      var donors=firstNumber([overview.thisMonthDonors], null);
      var txs=firstNumber([overview.thisMonthTransactions], live.recent.length);
      clear(node);
      var rows=[
        {color: pendingCount ? 'var(--bad)' : 'var(--ok)', title: pendingCount ? pendingCount + ' cash gifts need confirmation' : 'Cash giving is clear', detail: pendingCount ? formatMoney(pendingAmount) + ' waiting in finance' : 'no pending cash reported'},
        {color: ctx.openFollowups.length ? 'var(--warn)' : 'var(--ok)', title: ctx.openFollowups.length ? ctx.openFollowups.length + ' follow-up(s) due' : 'Care follow-ups are clear', detail:ctx.firstTimeCount ? ctx.firstTimeCount + ' first-time visitor(s) in view' : 'no open visitor queue'},
        {color: warnRows ? 'var(--warn)' : 'var(--ok)', title: warnRows ? warnRows + ' recent giving rows need review' : 'Recent giving is reconciled', detail: live.recent.length ? live.recent.length + ' live rows checked' : 'waiting for recent giving rows'},
        {color:T, title:txs + ' ' + pluralWord(txs, 'gift', 'gifts') + ' this month', detail:donors !== null ? donors + ' ' + pluralWord(donors, 'donor', 'donors') + ' captured' : 'live finance activity'},
        {color:openPaymentAlerts ? 'var(--warn)' : 'var(--ok)', title:openPaymentAlerts ? openPaymentAlerts + ' payment alert(s) open' : 'Payment reliability is clear', detail:labelize((live.reliability && live.reliability.severity) || (live.paymentAlerts && live.paymentAlerts.severity) || 'OK')}
      ];
      rows.forEach(function(row){
        var item=make('div','a');
        var pip=make('span','pip'); pip.style.background=row.color;
        var text=make('div');
        text.appendChild(make('b','', row.title));
        text.appendChild(make('span','', row.detail));
        item.appendChild(pip); item.appendChild(text); node.appendChild(item);
      });
    }
    function renderRecon(){
      refreshChartTokens();
      var ok=0, pending=0, bad=0;
      live.recent.forEach(function(tx){
        var cls=statusKind(tx).cls;
        if(cls === 'ok') ok += 1;
        else if(cls === 'warn') pending += 1;
        else bad += 1;
      });
      var total=ok+pending+bad;
      if(!total){
        setText('betaHomeReconPct','0%');
        setText('betaHomeReconLabel','loaded');
        donut('cpHomeRecon',[1],[chartGrid]);
        renderLegend('betaHomeReconLegend',[],null,'No recent giving rows');
        return;
      }
      var okPct=Math.round((ok/total)*100);
      var pendingPct=Math.round((pending/total)*100);
      var badPct=Math.max(0,100-okPct-pendingPct);
      setText('betaHomeReconPct',okPct+'%');
      setText('betaHomeReconLabel','reconciled');
      donut('cpHomeRecon',[ok,pending,bad],[T,T1,CO]);
      renderLegend('betaHomeReconLegend',[
        {label:'Reconciled', value:okPct+'%'},
        {label:'Pending', value:pendingPct+'%'},
        {label:'Abandoned', value:badPct+'%'}
      ],[T,T1,CO]);
    }
    function renderLiveHome(){
      var overview=(live.growth && live.growth.overview) || {};
      var amount=firstNumber([overview.thisMonthAmount, live.totalsSummary.currentMonthTotal], 0);
      var ctx=homeCommandContext();
      var activated = renderHomeActivationJourney();
      if(!activated){
        var sunday = $('homeSundayMode');
        if(sunday) sunday.hidden = true;
        return;
      }
      renderHomeSundayMode(ctx);
      renderHomeSnapshot(amount, overview, ctx);
      setText('betaHomeGivingSub', (live.growth && live.growth.labels && live.growth.labels.thisMonth) || formatMonth(new Date()));
      var trend=monthlyTrendData();
      line('cpHomeArea',trend.labels,trend.data,formatShortMoney,{message:'No gifts recorded yet this month',cta:'Record first gift',action:'recordGiving'});
      var funds=fundTotals();
      hbar(
        'cpHomeFunds',
        funds.length ? funds.map(function(row){return row.name || row.code || 'Fund';}) : ['No funds'],
        funds.length ? funds.map(function(row){return firstNumber([row.total],0);}) : [0],
        formatShortMoney
      );
      renderAttention();
      renderRecentGiving();
      renderRecon();
      renderHomeChurchLife(ctx);
      renderHomePeopleCare(ctx);
      renderHomeRecentActivity(ctx);
      renderHomeUpcoming(ctx);
      try { document.dispatchEvent(new CustomEvent('beta:live-rendered', { detail: { panel: 'home' } })); } catch (e) {}
    }
    function methodBreakdown(){
      var overview=(live.growth && live.growth.overview) || {};
      var rows = Array.isArray(overview.providerBreakdown) ? overview.providerBreakdown.slice() : [];
      if(rows.length){
        return rows.map(function(row){ return { label:labelize(String(row.provider || row.channel || 'Other')), amount:firstNumber([row.amount],0), count:firstNumber([row.count],0) }; });
      }
      var byMethod={};
      live.recent.forEach(function(tx){
        var key=methodName(tx);
        if(!byMethod[key]) byMethod[key]={ label:key, amount:0, count:0 };
        byMethod[key].amount += txAmount(tx);
        byMethod[key].count += 1;
      });
      return Object.keys(byMethod).map(function(key){return byMethod[key];}).sort(function(a,b){return b.amount-a.amount;}).slice(0,4);
    }
    function renderGivingMonthStats(){
      var node=$('betaGivingMonthStats'); if(!node) return;
      var overview=(live.growth && live.growth.overview) || {};
      var pendingCash=overview.pendingCash || {};
      var rows=[
        ['Net this month', formatMoney(firstNumber([overview.thisMonthNet, overview.thisMonthAmount, live.totalsSummary.currentMonthTotal],0))],
        ['Pending cash', formatMoney(firstNumber([pendingCash.amount],0)) + ' · ' + firstNumber([pendingCash.count],0)],
        ['Recurring active', String(firstNumber([overview.activeRecurringCount, overview.configuredRecurringCount],0))]
      ];
      renderBetaStatGridInto(node, rows, { compact:true });
    }
    function renderGivingLinks(){
      var body=$('betaGivingLinksBody'); if(!body) return;
      clear(body);
      var links=firstArrayValue(live.givingLinks, ['givingLinks','links','rows','data']).slice(0,5);
      if(!links.length){
        var empty=document.createElement('tr');
        var td=cell('No live giving links yet.'); td.colSpan=4; empty.appendChild(td); body.appendChild(empty);
        return;
      }
      links.forEach(function(link){
        var tr=document.createElement('tr');
        tr.appendChild(cell(link.title || link.name || link.shortCode || 'Giving link'));
        tr.appendChild(cell(labelize(link.channel || link.amountType || 'Link')));
        var amount=make('b','', formatMoney(firstNumber([link.raisedAmount, link.totalRaised, link.amountFixed],0)));
        tr.appendChild(cell(amount,'r'));
        tr.appendChild(cell(statusNode({label:labelize(link.status || (link.active === false ? 'Ended' : 'Live')),cls:link.active === false ? 'warn' : 'ok'}),'r'));
        body.appendChild(tr);
      });
    }
    function renderTopGivers(){
      var node=$('betaTopGiversList'); if(!node) return;
      var byName={};
      live.recent.forEach(function(tx){
        var name=payerName(tx);
        if(!byName[name]) byName[name]={ name:name, amount:0, count:0, fund:fundName(tx) };
        byName[name].amount += txAmount(tx);
        byName[name].count += 1;
      });
      var rows=Object.keys(byName).map(function(key){return byName[key];}).sort(function(a,b){return b.amount-a.amount;}).slice(0,4);
      clear(node);
      if(!rows.length){
        node.appendChild(make('div','it','No recent givers yet.'));
        return;
      }
      rows.forEach(function(row){
        var item=make('div','it');
        var icon=make('span','ic'); icon.appendChild(make('i','ti ti-user'));
        var text=make('div','tx');
        text.appendChild(make('b','',row.name));
        text.appendChild(make('span','',row.count + ' gift(s) · ' + row.fund));
        item.appendChild(icon);
        item.appendChild(text);
        item.appendChild(make('span','meta',formatMoney(row.amount)));
        node.appendChild(item);
      });
    }
    function renderLiveGiving(){
      refreshChartTokens();
      var overview=(live.growth && live.growth.overview) || {};
      var amount=firstNumber([overview.thisMonthAmount, live.totalsSummary.currentMonthTotal], 0);
      setText('betaGivingTotal', formatMoney(amount));
      setText('betaGivingSub', 'last 12 weeks');
      setTrend('betaGivingTrend', overview.amountChangePct);
      var trend=weeklyTrendData();
      line('cpGivTrend',trend.labels,trend.data,formatShortMoney,{message:'No gifts recorded yet this month',cta:'Record first gift',action:'recordGiving'});
      var methods=methodBreakdown();
      var colors=[T,T7,T3,T1,CO];
      var methodData=methods.length ? methods.map(function(row){return row.amount || row.count || 1;}) : [0];
      var total=methodData.reduce(function(sum,value){return sum+value;},0) || 1;
      donut('cpGivMethod',methodData,colors);
      var methodGiftCount = firstNumber([overview.thisMonthTransactions], live.recent.length);
      setText('betaGivingMethodCount', methodGiftCount);
      setText('betaGivingMethodLabel', pluralWord(methodGiftCount, 'gift', 'gifts'));
      renderLegend('betaGivingMethodLegend', methods.map(function(row){
        var value=row.amount || row.count || 0;
        return { label:row.label, value:Math.round((value/total)*100)+'%' };
      }), colors);
      renderGivingMonthStats();
      renderGivingLinks();
      renderTopGivers();
    }
    function renderLivePeople(){
      refreshChartTokens();
      var profiles=arrayOf(live.profiles);
      var meta=live.peopleMeta || {};
      var counts=meta.counts || {};
      var visitorCount=firstNumber([counts.visitors, counts.visitorCount], profiles.filter(profileIsVisitor).length);
      var memberCount=firstNumber([counts.members, counts.memberCount], profiles.filter(function(row){return !profileIsVisitor(row);}).length);
      var totalPeople=firstNumber([counts.all, counts.allCount, meta.count], memberCount + visitorCount);
      var attendanceRows=arrayOf(live.attendance.rows).slice().sort(function(a,b){ return new Date(attendanceRowDate(a) || 0) - new Date(attendanceRowDate(b) || 0); }).slice(-10);
      var serviceAttendanceRows=arrayOf(live.services).slice().sort(function(a,b){ return new Date(attendanceRowDate(a) || 0) - new Date(attendanceRowDate(b) || 0); }).filter(function(row){ return attendanceRowTotal(row) !== null; }).slice(-10);
      var chartRows=attendanceRows.filter(function(row){ return attendanceRowTotal(row) !== null; });
      if(!chartRows.length) chartRows = serviceAttendanceRows;
      var latestAttendance=chartRows.length ? chartRows[chartRows.length - 1] : null;
      var previousAttendance=chartRows.length > 1 ? chartRows[chartRows.length - 2] : null;
      var latestTotal=attendanceRowTotal(latestAttendance);
      var previousTotal=attendanceRowTotal(previousAttendance);
      var growthBuckets={};
      profiles.forEach(function(p){ var d=p.joinedAt||p.memberSince||p.createdAt||p.created_at||p.firstSeenAt; if(!d) return; var k=String(d).slice(0,7); growthBuckets[k]=(growthBuckets[k]||0)+1; });
      var gKeys=Object.keys(growthBuckets).sort().slice(-6);
      var newThisMonth=gKeys.length ? growthBuckets[gKeys[gKeys.length-1]] : 0;
      setText('betaPeopleAttendanceTotal', formatCount(memberCount));
      setText('betaPeopleAttendanceSub', 'live member directory');
      setText('betaPeopleAttendanceTrend', newThisMonth ? ('▲ ' + newThisMonth + ' new') : 'Live');
      if($('betaPeopleAttendanceTrend')) $('betaPeopleAttendanceTrend').style.color='var(--ok)';
      line(
        'cpPplAttend',
        chartRows.length ? chartRows.map(function(row){ return formatDateShort(attendanceRowDate(row)); }) : ['No data'],
        chartRows.length ? chartRows.map(function(row){ return attendanceRowTotal(row); }) : [0],
        function(v){ return formatCount(v); },
        {message:'No attendance recorded yet',cta:'Record attendance',action:'recordAttendance'}
      );
      setText('betaPeopleTotal', formatCount(totalPeople));
      donut('cpPplType', [memberCount, visitorCount], [T,T1]);
      var totalForPct=Math.max(1, memberCount + visitorCount);
      renderLegend('betaPeopleTypeLegend', [
        { label:'Members', value:Math.round((memberCount/totalForPct)*100)+'%' },
        { label:'Visitors', value:Math.round((visitorCount/totalForPct)*100)+'%' }
      ], [T,T1]);
      var firstTime=arrayOf(live.autoPreview.firstTimeVisitors);
      var openFollowups=arrayOf(live.followups).filter(function(row){ return String(row.status || '').toUpperCase() !== 'CLOSED'; });
      var converts=newConvertMetrics();
      renderMini('betaPeopleMonthStats', [
        ['First-time visitors', formatCount(firstTime.length || attendanceFirstTime(latestAttendance))],
        ['Follow-ups due', formatCount(openFollowups.length)],
        ['Active groups', formatCount(arrayOf(live.groups).filter(function(row){return row.active !== false;}).length)],
        ['New converts', formatCount(converts.profiles.length), 'new-converts']
      ]);
      var followBody=$('betaPeopleFollowupsBody');
      var followRows=openFollowups.slice(0,6);
      if(!followRows.length && firstTime.length){
        followRows = firstTime.slice(0,6).map(function(row){ return { visitorName:personName(row), dueAt:row.lastSeenAt || row.firstSeenAt || row.serviceDate, assignedToName:'Care team', status:'NEW' }; });
      }
      if(!followRows.length){
        showEmptyTable(followBody, live.signedOut ? 'Sign in to load follow-ups.' : 'No live follow-ups returned.', 5);
      }else{
        clear(followBody);
        followRows.forEach(function(row){
          var tr=document.createElement('tr');
          tr.appendChild(cell(make('span','ck')));
          tr.appendChild(cell(personName(row)));
          tr.appendChild(cell(formatDateOnly(row.dueAt || row.lastSeenAt || row.firstSeenAt || row.createdAt)));
          tr.appendChild(cell(row.assignedToName || row.assignedMemberName || row.ownerName || 'Care team'));
          tr.appendChild(cell(statusNode({ label:labelize(row.status || row.followupStatus || 'Open'), cls:String(row.status || '').toUpperCase()==='CLOSED'?'ok':'warn' }),'r'));
          followBody.appendChild(tr);
        });
      }
      renderGroupList('betaPeopleGroupsList', arrayOf(live.groups).slice(0,4));
    }
    function renderGroupList(id, rows){
      var node=$(id); if(!node) return;
      clear(node);
      rows = arrayOf(rows);
      if(!rows.length){ emptyList(id, 'No live groups returned'); return; }
      rows.forEach(function(row){
        var item=make('div','it');
        var icon=make('span','ic'); icon.appendChild(make('i','ti ti-users-group'));
        var text=make('div','tx');
        text.appendChild(make('b','', row.name || row.code || 'Group'));
        text.appendChild(make('span','', [row.leaderName ? 'Lead: '+row.leaderName : '', row.groupType ? labelize(row.groupType) : ''].filter(Boolean).join(' · ') || 'Live group'));
        item.appendChild(icon); item.appendChild(text);
        item.appendChild(make('span','meta', formatCount(firstNumber([row.memberCount],0))));
        node.appendChild(item);
      });
    }
    function renderLiveLife(){
      var services=arrayOf(live.services).slice();
      services.sort(function(a,b){ return new Date(a.serviceDate || 0) - new Date(b.serviceDate || 0); });
      var serviceRows=services.slice(-6);
      var latest=serviceRows.length ? serviceRows[serviceRows.length - 1] : null;
      var serviceTotal=attendanceRowTotal(latest);
      setText('betaLifeAttendanceTotal', formatCount(serviceTotal));
      setText('betaLifeAttendanceSub', latest ? ((latest.serviceName || 'Service') + ' · ' + formatDateOnly(latest.serviceDate)) : 'No service rows returned');
      setText('betaLifeAttendanceTrend', 'Live');
      hbar('cpLifeAttend', serviceRows.length ? serviceRows.map(function(row){ return formatDateShort(row.serviceDate); }) : ['No data'], serviceRows.length ? serviceRows.map(function(row){ return attendanceRowTotal(row) || 0; }) : [0], function(v){return formatCount(v);});
      var eventsNode=$('betaLifeEventsList');
      clear(eventsNode);
      var eventsTodayStart = new Date(new Date().toDateString()).getTime();
      var events=arrayOf(live.events).filter(function(row){
        var status = String(row.status || '').toUpperCase();
        if(status === 'CANCELLED' || status === 'DRAFT') return false;
        var starts = new Date(row.startsAt || row.startDate || 0).getTime();
        return starts >= eventsTodayStart;
      }).sort(function(a,b){ return new Date(a.startsAt || a.startDate || 0) - new Date(b.startsAt || b.startDate || 0); }).slice(0,4);
      if(!events.length){ emptyList('betaLifeEventsList','No upcoming events scheduled'); }
      events.forEach(function(row){
        var item=make('div','it');
        var icon=make('span','ic'); icon.appendChild(make('i','ti ti-calendar-event'));
        var text=make('div','tx');
        text.appendChild(make('b','', row.title || 'Event'));
        text.appendChild(make('span','', [formatDateOnly(row.startsAt), row.venue || row.campusName || ''].filter(Boolean).join(' · ')));
        item.appendChild(icon); item.appendChild(text);
        item.appendChild(make('span','meta', formatCount(firstNumber([row.totalRegistrationCount, row.registrationCount],0))));
        eventsNode.appendChild(item);
      });
      var upcomingService = services.filter(function(row){ return new Date(row.serviceDate || 0) >= new Date(new Date().toDateString()); })[0] || null;
      var lastService = upcomingService ? null : (services[services.length - 1] || null);
      var childrenSummary = live.childrenCheckins.summary || {};
      renderMini('betaLifeSundayStats', [
        upcomingService
          ? ['Next service', formatDateOnly(upcomingService.serviceDate || upcomingService.startsAt)]
          : ['Last service', lastService ? formatDateOnly(lastService.serviceDate || lastService.startsAt) : '-'],
        ['Children checked in', formatCount(firstNumber([childrenSummary.open, childrenSummary.count, arrayOf(live.childrenCheckins.checkIns).length],0))],
        ['Check-in', (upcomingService || lastService) ? ((upcomingService || lastService).published === false ? 'Closed' : 'Ready') : 'No service'],
        ['New converts', formatCount(newConvertMetrics().thisMonth.length), 'new-converts']
      ]);
      renderGroupList('betaLifeGroupsList', arrayOf(live.groups).slice(0,4));
      var broadcastNode=$('betaLifeBroadcastsList');
      clear(broadcastNode);
      var broadcasts=arrayOf(live.broadcasts).slice(0,4);
      if(!broadcasts.length){ emptyList('betaLifeBroadcastsList','No recent broadcasts returned'); }
      broadcasts.forEach(function(row){
        var item=make('div','it');
        var icon=make('span','ic'); icon.appendChild(make('i','ti ti-send'));
        var text=make('div','tx');
        text.appendChild(make('b','', row.title || row.subject || 'Broadcast'));
        text.appendChild(make('span','', [labelize(row.status || 'sent'), formatDateOnly(row.createdAt || row.sentAt)].filter(Boolean).join(' · ')));
        item.appendChild(icon); item.appendChild(text);
        item.appendChild(make('span','meta', formatCount(firstNumber([row.recipientCount, row.sentCount, row.totalRecipients],0))));
        broadcastNode.appendChild(item);
      });
    }
    function renderLiveAdmin(){
      var payrollSummary=(live.payroll && live.payroll.summary) || {};
      var expenses=arrayOf(live.expenses.expenses);
      var expenseTotal=expenses.reduce(function(sum,row){ return sum + firstNumber([row.amount],0); },0);
      var payoutSummary=(live.payouts && live.payouts.summary) || {};
      var sectionSummary=(live.section18a && live.section18a.summary) || {};
      var payrollNet=firstNumber([payrollSummary.netThisMonth, payrollSummary.grossThisMonth],0);
      var payoutPending=firstNumber([live.payoutEstimate.estimateZar, payoutSummary.pending && payoutSummary.pending.totalZar],0);
      setText('betaAdminBudgetTotal', formatMoney(payrollNet + expenseTotal + payoutPending));
      setText('betaAdminBudgetSub', 'live payroll, expenses, payouts, and certificates');
      setText('betaAdminBudgetTrend', 'Actual');
      if($('betaAdminBudgetTrend')) $('betaAdminBudgetTrend').style.color = 'var(--muted)';
      hbar('cpAdmBudget', ['Payroll','Expenses','Payouts','18A'], [payrollNet, expenseTotal, payoutPending, firstNumber([sectionSummary.totalAmount],0)], formatShortMoney);
      var compliance=$('betaAdminComplianceList');
      clear(compliance);
      [
        { color: live.church && live.church.active === false ? 'var(--bad)' : 'var(--ok)', title: live.church && live.church.active === false ? 'Church profile paused' : 'Church profile active', detail: live.church && live.church.name ? live.church.name : 'current organization' },
        { color: live.token ? 'var(--ok)' : 'var(--warn)', title: 'Workspace active', detail: live.token ? 'you can switch to the previous portal anytime' : 'sign in required' },
        { color: live.errors.length ? 'var(--line2)' : 'var(--ok)', title: live.errors.length ? loadFailureText() : 'Live data connected', detail: live.errors.length ? feedSummary(3) + '. Retry.' : 'home, finance, people, and church life loaded' }
      ].forEach(function(row){
        var item=make('div','a');
        var pip=make('span','pip'); pip.style.background=row.color;
        var text=make('div'); text.appendChild(make('b','',row.title)); text.appendChild(make('span','',row.detail));
        item.appendChild(pip); item.appendChild(text); compliance.appendChild(item);
      });
      var profile = live.profile || {};
      renderMini('betaAdminAccessStats', [
        ['Signed in as', profile.name || profile.fullName || profile.email || 'Admin'],
        ['Church role', labelize(profile.role || profile.adminRole || 'Admin')],
        ['Workspace', live.token ? 'Active' : 'Signed out']
      ]);
      renderMini('betaAdminSetupStats', [
        ['Profile', live.church && live.church.name ? 'Active' : 'Needs review'],
        ['Permissions', 'Ready'],
        ['Theme', 'Current portal']
      ]);
      renderMini('betaAdminMonthStats', [
        ['Payroll net', formatMoney(payrollNet)],
        ['Expenses loaded', formatMoney(expenseTotal)],
        ['18A pending', formatCount(firstNumber([sectionSummary.unissuedCount],0))]
      ]);
      var activityNode=$('betaAdminActivityList');
      var auditRows=arrayOf(live.auditLogs).slice(0,4);
      if(!auditRows.length){ emptyList('betaAdminActivityList', live.signedOut ? 'Sign in to load activity.' : 'No recent activity returned'); }
      else if(activityNode){
        clear(activityNode);
        auditRows.forEach(function(row){
          var item=make('div','it');
          var icon=make('span','ic'); icon.appendChild(make('i','ti ti-history'));
          var text=make('div','tx');
          text.appendChild(make('b','', labelize(row.action || row.event || 'Activity')));
          text.appendChild(make('span','', [row.actorName || row.actor || 'Admin', row.reason || ''].filter(Boolean).join(' · ')));
          item.appendChild(icon); item.appendChild(text);
          item.appendChild(make('span','meta', formatDateOnly(row.createdAt)));
          activityNode.appendChild(item);
        });
      }
      var sub=live.subscription || {};
      renderMini('betaAdminSubStats', [
        ['Plan', labelize(sub.planName || sub.plan || sub.tier || 'Church')],
        ['Status', labelize(sub.status || sub.state || (sub.active === false ? 'Inactive' : 'Active'))],
        ['Renews', (sub.renewsAt || sub.currentPeriodEnd) ? formatDateOnly(sub.renewsAt || sub.currentPeriodEnd) : '—']
      ]);
      var payrollBody=$('betaAdminPayrollBody');
      var runs=arrayOf(live.payroll.runs).slice(0,5);
      if(!runs.length){
        showEmptyTable(payrollBody, live.signedOut ? 'Sign in to load payroll.' : 'No payroll runs returned.', 5);
      }else if(payrollBody){
        clear(payrollBody);
        runs.forEach(function(row){
          var tr=document.createElement('tr');
          tr.appendChild(cell(make('span','ck')));
          tr.appendChild(cell(row.title || 'Payroll run'));
          tr.appendChild(cell([formatDateOnly(row.periodStart), formatDateOnly(row.periodEnd)].join(' - ')));
          tr.appendChild(cell(make('b','',formatMoney(firstNumber([row.netTotal],0))),'r'));
          tr.appendChild(cell(statusNode({ label:labelize(row.status || 'Pending'), cls:String(row.status || '').toUpperCase()==='PAID'?'ok':String(row.status || '').toUpperCase()==='APPROVED'?'ok':'warn' }),'r'));
          payrollBody.appendChild(tr);
        });
      }
      var certNode=$('betaAdminCertList');
      clear(certNode);
      var donors=arrayOf(live.section18a.donors).slice(0,4);
      if(!donors.length){ emptyList('betaAdminCertList','No Section 18A donor rows returned'); }
      if(certNode) donors.forEach(function(row){
        var item=make('div','it');
        var icon=make('span','ic'); icon.appendChild(make('i','ti ti-certificate'));
        var text=make('div','tx');
        text.appendChild(make('b','', 'Section 18A · ' + (row.donorName || 'Donor')));
        text.appendChild(make('span','', [live.section18a.taxYear || new Date().getFullYear(), formatMoney(firstNumber([row.totalAmount],0)) + ' given'].join(' · ')));
        item.appendChild(icon); item.appendChild(text);
        item.appendChild(make('span','meta', row.certificateId ? 'Issued' : 'Issue'));
        certNode.appendChild(item);
      });
    }
    function renderLiveForms(){
      if(!live.forms) live.forms = { forms:[], submissions:[], payments:[], organizers:[] };
    }
	    function renderSignedOut(){
	      redirectToAdminLogin();
	    }
	    function safeUiCall(label, fn){
	      try{
	        return fn();
	      }catch(err){
	        console.error('[beta]', label, err);
	        closeTransientUi();
	        showToast((label || 'Beta') + ' needs refresh');
	        return null;
	      }
	    }
	    function renderAllLive(){
	      safeUiCall('Identity', renderIdentity);
	      safeUiCall('Home', renderLiveHome);
	      safeUiCall('Finance', renderLiveGiving);
	      safeUiCall('People', renderLivePeople);
	      safeUiCall('Church Life', renderLiveLife);
	      safeUiCall('Forms', renderLiveForms);
	      safeUiCall('Admin', renderLiveAdmin);
	      safeUiCall('Active page', refreshActiveSectionPage);
	      safeUiCall('Utility surfaces', renderUtilitySurfaces);
	      try { document.dispatchEvent(new CustomEvent('beta:live-rendered', { detail: { panel: 'all' } })); } catch (e) {}
	    }
    var workspaceLoadGeneration = 0;
    var workspaceFeedCache = new Map();
    // A feed fetched in the last minute is reused when the user only switches tabs; explicit refreshes
    // (after an action, the Refresh buttons) pass { fresh:true } and always go to the network.
    var WORKSPACE_FRESH_MS = 60000;
    var workspaceFeedFetchedAt = new Map();
    var workspaceForceFresh = true;
    var workspaceRequestsInFlight = 0;
    var workspaceRequestWaiters = [];
    function workspaceFeedNeeded(path){
      var area=activePanelName();
      if(/\/auth\/|portal-settings|church-operations\/subscription|\/notifications|messaging\/packs|finance\/branches|staff-branches|admin\/networks|people\/duplicates/.test(path)) return true;
      // Home combines finance, people, care and Sunday summaries. Fetch its
      // dependencies on every load; a cold session must not rely on another tab's cache.
      if(area==='home') return [

        '/api/admin/dashboard/totals',
        '/api/admin/dashboard/transactions/recent',
        '/api/admin/dashboard/payment-alerts',
        '/api/admin/reports/digital-growth',
        '/api/admin/church-life/member-profiles',
        '/api/admin/members',
        '/api/admin/operations/attendance',
        '/api/admin/operations/insights',
        '/api/admin/church-life/services',
        '/api/admin/church-life/groups',
        '/api/admin/church-life/events',
        '/api/admin/church-life/followups',
        '/api/admin/church-life/auto-followups/preview',
        '/api/admin/church-life/broadcasts',
        '/api/admin/church-life/children-check-ins',
        '/api/funds',
        '/api/admin/payouts',
        '/api/admin/cash-givings',
        '/api/admin/cash-deposits',
        '/api/admin/cash-deposits/count-candidates',
        '/api/admin/church-life/help-requests',
        '/api/admin/church-life/cash-counts',
        '/api/admin/me/portal-preferences',
        '/api/admin/operations/reliability/summary',
        // Home warns when the church cannot receive gifts, so it must ask; without this it read the placeholder below
        // and told connected churches they were not connected (founder 2026-09-29).
        '/api/churches/paystack/status'
      ].indexOf(path.split('?')[0]) !== -1;
      if(area==='giving') return !/church-life\/(groups|events|followups|prayer|ministr|volunteer|schedules|broadcast|children|whatsapp|audit-logs|apologies|help-requests)|\/forms\/|\/jobs|\/projects|device-accounts|push-tokens|reliability\/(webhook-inbox|reconciliation-incidents|alerts|notifications)|messaging\/usage|operations\/(overview|insights|attendance)/.test(path);
      // People > Congregation reads children and volunteers, so the People tab has to fetch them. It did not:
      // neither 'children-household' nor 'volunteer-terms' matches member|followup|group|ministr|campuses,
      // so the card read empty feeds and showed 0 for a church with 17 households and 15 children.
      if(area==='people') return /member|followup|group|ministr|campuses|children-household|volunteer-terms/.test(path);
      if(area==='life') return /church-life|operations\/(attendance|insights)|member|campuses|\/funds/.test(path);
      if(area==='forms') return /\/forms\//.test(path);
      if(area==='admin') return /device|projects|jobs|whatsapp|campuses|section18a\/settings|cash-counters|counter-members|portal-settings|audit|subscription|reliability|paystack/.test(path);
      return false;
    }
    function workspaceRequest(path,fallback){
      var feedPath = path; // which tab needs a feed is decided on its plain address
      if(typeof withBranchFilter === 'function') path = withBranchFilter(path);
      var cacheKey=live.token+':'+path;
      if(!workspaceFeedNeeded(feedPath)) return Promise.resolve(workspaceFeedCache.get(cacheKey)||fallback);
      var fetchedAt=workspaceFeedFetchedAt.get(cacheKey);
      if(!workspaceForceFresh && fetchedAt && (Date.now()-fetchedAt)<WORKSPACE_FRESH_MS && workspaceFeedCache.has(cacheKey)) return Promise.resolve(workspaceFeedCache.get(cacheKey));
      return new Promise(function(resolve){
        function run(){
          workspaceRequestsInFlight++;
          safeRequest(path,fallback).then(function(data){workspaceFeedCache.set(cacheKey,data);workspaceFeedFetchedAt.set(cacheKey,Date.now());resolve(data);}).finally(function(){workspaceRequestsInFlight--;var next=workspaceRequestWaiters.shift();if(next)next();});
        }
        if(workspaceRequestsInFlight<6)run();else workspaceRequestWaiters.push(run);
      });
    }
    function loadLiveData(options){
      var loadGeneration=++workspaceLoadGeneration;
      workspaceForceFresh = !(options && options.fresh === false);
      live.token = getStoredToken();
      if(!live.token){ renderSignedOut(); return; }
      if(!startBetaInactivityWatch()) return;
      live.loaded = false;
      live.signedOut = false;
      live.errors = [];
      live.planGates = {};
      liveStatus('Admin beta · connecting to live Churpay data...');
      var year = new Date().getFullYear();
      Promise.all([
        workspaceRequest('/api/auth/me', {}),
        workspaceRequest('/api/auth/church/me', {}),
        workspaceRequest('/api/admin/dashboard/totals', { totals:[], summary:{} }),
        workspaceRequest('/api/admin/dashboard/transactions/recent?limit=30&offset=0', { transactions:[] }),
        workspaceRequest('/api/admin/reports/digital-growth?weeks=12', { overview:{}, labels:{}, weeklyTrend:[], monthlyTrend:[] }),
        workspaceRequest('/api/admin/church-life/member-profiles' + buildQuery({ limit:120, offset:0 }), { profiles:[], meta:{} }),
        workspaceRequest('/api/admin/members' + buildQuery({ limit:120, offset:0 }), { members:[], meta:{} }),
        workspaceRequest('/api/admin/operations/attendance' + buildQuery({ limit:24 }), { rows:[], summary:{} }),
        workspaceRequest('/api/admin/operations/insights' + buildQuery({ weeks:12, serviceLimit:20 }), { overview:{}, weeklyTrend:[], atRiskMembers:[] }),
        workspaceRequest('/api/admin/church-life/services' + buildQuery({ limit:40 }), { services:[] }),
        workspaceRequest('/api/admin/church-life/groups' + buildQuery({ limit:40 }), { groups:[] }),
        workspaceRequest('/api/admin/church-life/events' + buildQuery({ status:'PUBLISHED', timeScope:'UPCOMING', limit:12 }), { events:[] }),
        workspaceRequest('/api/admin/church-life/followups' + buildQuery({ limit:80 }), { followups:[] }),
        workspaceRequest('/api/admin/church-life/auto-followups/preview' + buildQuery({ sampleLimit:24 }), { firstTimeVisitors:[], missedThreeWeeks:[], atRiskPredicted:[], meta:{} }),
        workspaceRequest('/api/admin/church-life/prayer-requests' + buildQuery({ limit:40 }), { prayerRequests:[] }),
        workspaceRequest('/api/admin/church-life/prayer-assignments', { assignments:[] }),
        workspaceRequest('/api/admin/church-life/ministries' + buildQuery({ limit:40 }), { ministries:[] }),
        workspaceRequest('/api/admin/church-life/volunteer-terms/attention', { summary:{}, overloadMembers:[] }),
        workspaceRequest('/api/admin/church-life/volunteer-terms' + buildQuery({ limit:60 }), { volunteerTerms:[] }),
        workspaceRequest('/api/admin/church-life/volunteer-terms/reviews-due' + buildQuery({ limit:40 }), { volunteerTerms:[] }),
        workspaceRequest('/api/admin/church-life/schedules' + buildQuery({ limit:60 }), { schedules:[] }),
        workspaceRequest('/api/admin/church-life/broadcasts' + buildQuery({ limit:12 }), { broadcasts:[] }),
        workspaceRequest('/api/admin/church-life/children-check-ins' + buildQuery({ status:'all', limit:80 }), { checkIns:[], summary:{} }),
        workspaceRequest('/api/admin/payroll', { employees:[], runs:[], summary:{} }),
        workspaceRequest('/api/admin/payouts' + buildQuery({ limit:20, offset:0 }), { payouts:[], summary:{} }),
        workspaceRequest('/api/admin/payouts/next-estimate', {}),
        workspaceRequest('/api/admin/expenses' + buildQuery({ limit:50, offset:0 }), { expenses:[], summary:{} }),
        workspaceRequest('/api/admin/section18a/certificates' + buildQuery({ taxYear:year }), { enabled:false, donors:[], summary:{}, taxYear:year }),
        workspaceRequest('/api/funds' + buildQuery({ includeInactive:1, churchId:'me' }), { funds:[], unavailable:true }),
        workspaceRequest('/api/admin/budgets' + buildQuery({ month:defaultBudgetMonth() }), { budgets:[], summary:{} }),
        workspaceRequest('/api/admin/cash-givings' + buildQuery({ limit:50, offset:0 }), { cashGivings:[], meta:{} }),
        workspaceRequest('/api/admin/cash-deposits' + buildQuery({ limit:20, offset:0 }), { deposits:[], meta:{} }),
        workspaceRequest('/api/admin/recurring-givings' + buildQuery({ limit:50, offset:0 }), { recurringGivings:[], meta:{} }),
        workspaceRequest('/api/admin/section18a/settings', { settings:{} }),
        workspaceRequest('/api/admin/portal-settings', { settings:{} }),
        workspaceRequest('/api/admin/device-accounts', { accounts:[] }),
        workspaceRequest('/api/admin/projects', { projects:[] }),
        workspaceRequest('/api/admin/jobs', { jobs:[] }),
        workspaceRequest('/api/admin/jobs/applications' + buildQuery({ limit:50 }), { applications:[] }),
        workspaceRequest('/api/admin/church-life/events' + buildQuery({ status:'DRAFT', timeScope:'ALL', limit:40 }), { events:[] }),
        workspaceRequest('/api/admin/church-life/events' + buildQuery({ status:'CANCELLED', timeScope:'ALL', limit:40 }), { events:[] }),
        workspaceRequest('/api/admin/church-life/ministry-roles' + buildQuery({ limit:500 }), { ministryRoles:[] }),
        workspaceRequest('/api/admin/church-life/volunteer-member-options' + buildQuery({ limit:500 }), { members:[] }),
        workspaceRequest('/api/admin/dashboard/payment-alerts', { enabled:false, severity:'OK', summary:{} }),
        workspaceRequest('/api/admin/operations/reliability/summary', { severity:'OK', webhookInbox:{}, reconciliation:{}, alerts:{} }),
        workspaceRequest('/api/admin/statements/summary', { summary:{}, expenses:{ summary:{} } }),
        workspaceRequest('/api/admin/donors' + buildQuery({ limit:40, offset:0 }), { donors:[], meta:{} }),
        workspaceRequest('/api/admin/giving-links' + buildQuery({ limit:40, offset:0 }), { givingLinks:[], links:[], meta:{} }),
        workspaceRequest('/api/admin/expense-audit-logs' + buildQuery({ limit:30, offset:0 }), { logs:[], meta:{} }),
        workspaceRequest('/api/admin/church-life/apologies' + buildQuery({ limit:40 }), { apologies:[] }),
        workspaceRequest('/api/admin/church-life/broadcast-audiences' + buildQuery({ limit:40 }), { audiences:[] }),
        workspaceRequest('/api/admin/church-life/broadcast-templates' + buildQuery({ limit:40 }), { templates:[] }),
        workspaceRequest('/api/admin/messaging/usage', { usage:{}, summary:{} }),
        workspaceRequest('/api/notifications/whatsapp-consent', { consent:{} }),
        workspaceRequest('/api/admin/campuses', { campuses:[] }),
        workspaceRequest('/api/admin/church-operations/subscription', {}),
        workspaceRequest('/api/admin/church-life/audit-logs' + buildQuery({ limit:40 }), { auditLogs:[], logs:[] }),
        workspaceRequest('/api/admin/church-life/whatsapp/settings', { settings:{} }),
        workspaceRequest('/api/admin/church-life/whatsapp/templates', { templates:[] }),
        workspaceRequest('/api/admin/operations/reliability/webhook-inbox' + buildQuery({ limit:40 }), { summary:{}, rows:[] }),
        workspaceRequest('/api/admin/operations/reliability/reconciliation-incidents' + buildQuery({ limit:40 }), { summary:{}, incidents:[] }),
        workspaceRequest('/api/admin/operations/reliability/alerts' + buildQuery({ limit:40 }), { summary:{}, incidents:[] }),
        workspaceRequest('/api/admin/operations/reliability/notifications/summary', { outbox:{}, deliveryEvents:{}, pushHealth:{}, alerts:[] }),
        workspaceRequest('/api/admin/operations/reliability/notifications/outbox' + buildQuery({ limit:40 }), { summary:{}, rows:[] }),
        workspaceRequest('/api/admin/operations/reliability/notifications/delivery-events' + buildQuery({ limit:40 }), { summary:{}, rows:[] }),
        workspaceRequest('/api/admin/forms/workspace', { forms:[], submissions:[], payments:[], organizers:[], loaded:false, error:'unavailable' }),
        workspaceRequest('/api/admin/assets' + buildQuery({ limit:250, offset:0 }), { assets:[], summary:{ count:0, activeCount:0, maintenanceCount:0, activeValue:0, totalValue:0 }, meta:{} }),
        workspaceRequest('/api/admin/liabilities' + buildQuery({ limit:250, offset:0 }), { liabilities:[], summary:{ count:0, openCount:0, overdueCount:0, outstandingTotal:0, originalTotal:0 }, meta:{} }),
        workspaceRequest('/api/notifications/unread-count', { count:0, unavailable:true }),
        workspaceRequest('/api/notifications' + buildQuery({ limit:20, offset:0 }), { notifications:[], meta:{ count:0, returned:0, limit:20, offset:0 }, unavailable:true }),
        workspaceRequest('/api/admin/pledges' + buildQuery({ limit:100, offset:0 }), { pledges:[], summary:{ active:0, pledged:0, received:0, remaining:0 }, meta:{} }),
        workspaceRequest('/api/admin/church-life/children-household' + buildQuery({ includeAll:1, limit:300 }), { children:[], meta:{} }),
        workspaceRequest('/api/admin/operations/overview', { attention:{}, snapshot:{}, trend:{ weeks:[] } }),
        workspaceRequest('/api/admin/church-life/check-ins/live' + buildQuery({ limit:120 }), { service:null, rows:[], summary:{} }),
        workspaceRequest('/api/admin/cash-deposits/count-candidates' + buildQuery({ limit:50 }), { cashCounts:[], meta:{} }),
        workspaceRequest('/api/admin/payroll/member-options' + buildQuery({ limit:500 }), { members:[], meta:{} }),
        workspaceRequest('/api/admin/church-life/children-message-delivery' + buildQuery({ limit:30 }), { rows:[], summary:{} }),
        workspaceRequest('/api/push-tokens/me', { tokens:[], meta:{ activeTokenCount:0 } }),
        workspaceRequest('/api/admin/counter-members', { counters:[] }),
        workspaceRequest('/api/churches/paystack/status', { connected:null, bankAccountCandidates:[], unavailable:true }),
        workspaceRequest('/api/admin/church-life/cash-counts' + buildQuery({ status:'ALL', limit:50 }), { cashCounts:[], meta:{} }),
        workspaceRequest('/api/admin/me/portal-preferences', { preferences:{} }),
        workspaceRequest('/api/admin/church-life/help-requests' + buildQuery({ open:1 }), { requests:[], counts:{} }),
        workspaceRequest('/api/admin/church-operations/subscription/invoices', { invoicingReady:false, invoices:[] }),
        workspaceRequest('/api/admin/messaging/packs', { packs:[], topups:[] }),
        workspaceRequest('/api/admin/finance/branches', { branches:[], rows:[] }),
        workspaceRequest('/api/admin/staff-branches', { staff:[] }),
        workspaceRequest('/api/admin/networks', { headOf:null, memberOf:[], invites:[] }),
        workspaceRequest('/api/admin/people/duplicates', { groups:[] })
      ]).then(function(results){
        if(loadGeneration!==workspaceLoadGeneration)return;
        var profileData=results[0] || {};
        var churchData=results[1] || {};
        var totalsData=results[2] || {};
        var recentData=results[3] || {};
        var growthData=results[4] || {};
        var profileListData=results[5] || {};
        var membersData=results[6] || {};
        var attendanceData=results[7] || {};
        var insightsData=results[8] || {};
        var servicesData=results[9] || {};
        var groupsData=results[10] || {};
        var eventsData=results[11] || {};
        var followupsData=results[12] || {};
        var autoPreviewData=results[13] || {};
        var prayerData=results[14] || {};
        var prayerAssignmentsData=results[15] || {};
        var ministriesData=results[16] || {};
        var volunteerAttentionData=results[17] || {};
        var volunteerTermsData=results[18] || {};
        var volunteerReviewsData=results[19] || {};
        var schedulesData=results[20] || {};
        var broadcastsData=results[21] || {};
        var childrenData=results[22] || {};
        var payrollData=results[23] || {};
        var payoutsData=results[24] || {};
        var payoutEstimateData=results[25] || {};
        var expensesData=results[26] || {};
        var section18aData=results[27] || {};
        var fundsData=results[28] || {};
        var budgetsData=results[29] || {};
        var cashGivingsData=results[30] || {};
        var cashDepositsData=results[31] || {};
        var recurringData=results[32] || {};
        var section18aSettingsData=results[33] || {};
        var portalSettingsData=results[34] || {};
        var deviceAccountsData=results[35] || {};
        var projectsData=results[36] || {};
        var jobsData=results[37] || {};
        var jobApplicationsData=results[38] || {};
        var draftEventsData=results[39] || {};
        var cancelledEventsData=results[40] || {};
        var ministryRolesData=results[41] || {};
        var volunteerMemberOptionsData=results[42] || {};
        var paymentAlertsData=results[43] || {};
        var reliabilityData=results[44] || {};
        var statementSummaryData=results[45] || {};
        var donorsData=results[46] || {};
        var givingLinksData=results[47] || {};
        var expenseAuditLogsData=results[48] || {};
        var apologiesData=results[49] || {};
        var broadcastAudiencesData=results[50] || {};
        var broadcastTemplatesData=results[51] || {};
        var messagingUsageData=results[52] || {};
        var whatsappConsentData=results[53] || {};
        var campusesData=results[54] || {};
        var subscriptionData=results[55] || {};
        var auditLogsData=results[56] || {};
        var whatsappSettingsData=results[57] || {};
        var whatsappTemplatesData=results[58] || {};
        var reliabilityWebhookInboxData=results[59] || {};
        var reliabilityReconciliationIncidentsData=results[60] || {};
        var reliabilityAlertsData=results[61] || {};
        var notificationReliabilityData=results[62] || {};
        var notificationOutboxData=results[63] || {};
        var notificationDeliveryEventsData=results[64] || {};
        var formsData=results[65] || {};
        var assetsData=results[66] || {};
        var liabilitiesData=results[67] || {};
        var notificationCountData=results[68] || {};
        var notificationsData=results[69] || {};
        var pledgesData=results[70] || {};
        var childrenHouseholdData=results[71] || {};
        var operationsOverviewData=results[72] || {};
        var liveCheckinsData=results[73] || {};
        var cashCountCandidatesData=results[74] || {};
        var payrollMemberOptionsData=results[75] || {};
        var childrenMessageDeliveryData=results[76] || {};
        var pushTokensData=results[77] || {};
        var cashCountersData=results[78] || {};
        var paystackStatusData=results[79] || {};
        var cashCountsData=results[80] || {};
        var portalPreferencesData=results[81] || {};
        var helpRequestsData=results[82] || {};
        var unauthorized = live.errors.some(function(row){ return row.error && row.error.status === 401; });
        if(unauthorized){
          redirectToAdminLogin();
          return;
        }
        live.profile = profileData.profile || profileData.member || null;
        live.church = churchData.church || churchData.organization || null;
        live.totals = Array.isArray(totalsData.totals) ? totalsData.totals : [];
        live.totalsSummary = totalsData.summary || {};
        live.recent = Array.isArray(recentData.transactions) ? recentData.transactions : [];
        live.recentMeta = recentData.meta || {};
        live.transactionExplorer.rows = live.recent.slice(0, live.transactionExplorer.limit);
        live.transactionExplorer.meta = live.recentMeta || {};
        live.transactionExplorer.offset = 0;
        live.transactionExplorer.loaded = false;
        live.transactionExplorer.loading = false;
        live.growth = growthData || null;
        live.profiles = arrayOf(profileListData.profiles);
        live.peopleMeta = profileListData.meta || {};
        if(!live.profiles.length && Array.isArray(membersData.members)){
          live.profiles = membersData.members;
          live.peopleMeta = membersData.meta || {};
        }
        live.attendance = { rows:arrayOf(attendanceData.rows), summary:attendanceData.summary || {} };
        live.insights = insightsData || { overview:{}, weeklyTrend:[], atRiskMembers:[] };
        live.services = arrayOf(servicesData.services);
        live.groups = arrayOf(groupsData.groups);
        live.events = mergeRowsById(eventsData.events, draftEventsData.events, cancelledEventsData.events);
        live.followups = arrayOf(followupsData.followups);
        live.autoPreview = autoPreviewData || {};
        live.prayerRequests = arrayOf(prayerData.prayerRequests);
        live.prayerAssignments = arrayOf(prayerAssignmentsData.assignments || prayerAssignmentsData.prayerAssignments);
        live.ministries = arrayOf(ministriesData.ministries);
        live.ministryRoles = arrayOf(ministryRolesData.ministryRoles);
        live.volunteerMemberOptions = arrayOf(volunteerMemberOptionsData.members);
        live.volunteerAttention = volunteerAttentionData || { summary:{}, overloadMembers:[] };
        live.volunteerTerms = arrayOf(volunteerTermsData.volunteerTerms);
        live.volunteerReviewsDue = arrayOf(volunteerReviewsData.volunteerTerms);
        live.schedules = arrayOf(schedulesData.schedules);
        live.broadcasts = arrayOf(broadcastsData.broadcasts);
        live.childrenCheckins = childrenData || { checkIns:[], summary:{} };
        live.payroll = payrollData || { employees:[], runs:[], summary:{} };
        live.payouts = payoutsData || { payouts:[], summary:{} };
        live.payoutEstimate = payoutEstimateData || {};
        live.expenses = expensesData || { expenses:[], summary:{} };
        live.budgets = budgetsData || { rows:[], summary:{} };
        live.cashGivings = cashGivingsData || { cashGivings:[], meta:{} };
        live.cashDeposits = cashDepositsData || { deposits:[], meta:{} };
        live.recurringGivings = recurringData || { recurringGivings:[], meta:{} };
        live.section18a = section18aData || { enabled:false, donors:[], summary:{}, taxYear:year };
        live.funds = arrayOf(fundsData.funds);
        live.homeSetupUnavailable = fundsData.unavailable === true || !Array.isArray(fundsData.funds) ||
          !(churchData.church || churchData.organization) || !portalSettingsData.settings;
        live.section18aSettings = section18aSettingsData.settings || {};
        live.portalSettings = portalSettingsData.settings || {};
        live.portalAccess = {
          allowedTabs:arrayOf(portalSettingsData.allowedTabs).map(function(tab){ return String(tab || '').trim().toLowerCase(); }).filter(Boolean),
          loaded:portalSettingsData.ok === true || Array.isArray(portalSettingsData.allowedTabs),
          platformFee:portalSettingsData.platformFee || {},
          platformTier:portalSettingsData.platformTier || {},
          churchOperations:portalSettingsData.churchOperations || {}
        };
        live.deviceAccounts = deviceAccountsData || { accounts:[] };
        live.projects = arrayOf(projectsData.projects);
        live.jobs = arrayOf(jobsData.jobs);
        live.jobApplications = arrayOf(jobApplicationsData.applications);
        live.paymentAlerts = paymentAlertsData || { enabled:false, severity:'OK', summary:{} };
        live.reliability = reliabilityData || { severity:'OK', webhookInbox:{}, reconciliation:{}, alerts:{} };
        live.statementSummary = statementSummaryData || { summary:{}, expenses:{ summary:{} } };
        live.donors = donorsData || { donors:[], meta:{} };
        live.givingLinks = givingLinksData || { givingLinks:[], links:[], meta:{} };
        live.expenseAuditLogs = expenseAuditLogsData || { logs:[], meta:{} };
        live.apologies = arrayOf(apologiesData.apologies);
        live.broadcastAudiences = arrayOf(broadcastAudiencesData.audiences || broadcastAudiencesData.broadcastAudiences);
        live.broadcastTemplates = arrayOf(broadcastTemplatesData.templates || broadcastTemplatesData.broadcastTemplates);
        live.messagingUsage = messagingUsageData || { usage:{}, summary:{} };
        live.whatsappConsent = whatsappConsentData || { consent:{} };
        live.campuses = arrayOf(campusesData.campuses);
        live.subscription = subscriptionData || {};
        live.auditLogs = arrayOf(auditLogsData.auditLogs || auditLogsData.logs);
        live.whatsappSettings = whatsappSettingsData || { settings:{} };
        live.whatsappTemplates = whatsappTemplatesData || { templates:[] };
        live.reliabilityWebhookInbox = reliabilityWebhookInboxData || { summary:{}, rows:[] };
        live.reliabilityReconciliationIncidents = reliabilityReconciliationIncidentsData || { summary:{}, incidents:[] };
        live.reliabilityAlerts = reliabilityAlertsData || { summary:{}, incidents:[] };
        live.notificationReliability = notificationReliabilityData || { outbox:{}, deliveryEvents:{}, pushHealth:{}, alerts:[] };
        live.notificationOutbox = notificationOutboxData || { summary:{}, rows:[] };
        live.notificationDeliveryEvents = notificationDeliveryEventsData || { summary:{}, rows:[] };
        live.forms = formsData || { forms:[], submissions:[], payments:[], organizers:[] };
        live.assets = assetsData || { assets:[], summary:{} };
        live.liabilities = liabilitiesData || { liabilities:[], summary:{} };
        live.notifications = {
          notifications:arrayOf(notificationsData.notifications),
          meta:notificationsData.meta || {},
          unreadCount:Math.max(0, Number(notificationCountData.count || 0)),
          unavailable:notificationCountData.unavailable === true || notificationsData.unavailable === true
        };
        live.pledges = pledgesData || { pledges:[], summary:{}, meta:{} };
        live.childrenHousehold = childrenHouseholdData || { children:[], meta:{} };
        live.operationsOverview = operationsOverviewData || { attention:{}, snapshot:{}, trend:{ weeks:[] } };
        live.liveCheckins = liveCheckinsData || { service:null, rows:[], summary:{} };
        live.cashCountCandidates = cashCountCandidatesData || { cashCounts:[], meta:{} };
        live.helpRequests = helpRequestsData || { requests:[], counts:{} };
        live.subscriptionInvoices = results[83] || { invoicingReady:false, invoices:[] };
        live.messagePacks = results[84] || { packs:[], topups:[] };
        live.financeBranches = results[85] || { branches:[], rows:[] };
        live.staffBranches = results[86] || { staff:[] };
        live.networks = results[87] || { headOf:null, memberOf:[], invites:[] };
        live.peopleDuplicates = results[88] || { groups:[] };
        live.cashCounts = cashCountsData || { cashCounts:[], meta:{} };
        live.portalPreferences = (portalPreferencesData && portalPreferencesData.preferences) || {};
        live.payrollMemberOptions = arrayOf(payrollMemberOptionsData.members);
        live.childrenMessageDelivery = childrenMessageDeliveryData || { rows:[], summary:{} };
        live.pushTokens = pushTokensData || { tokens:[], meta:{ activeTokenCount:0 } };
        live.cashCounters = arrayOf(cashCountersData.counters);
        live.paystackStatus = paystackStatusData || { connected:null, bankAccountCandidates:[] };
        if(typeof live.forms.loaded === 'undefined') live.forms.loaded = true;
        live.loaded = true;
        applyBetaAccessVisibility();
        renderAllLive();
        if(live.errors.length){
          applyLoadFailureUi();
        }else{
          applyLoadFailureUi();
          var churchName = live.church && live.church.name ? live.church.name : 'your church';
          liveStatus('Admin beta · live data from ' + churchName + '.');
        }
      }).catch(function(err){
        liveStatus('Admin beta · could not load live data: ' + (err && err.message ? err.message : 'unknown error'));
        showToast('Could not load portal data');
      });
      workspaceForceFresh = false;
    }

    var charts = {
      home:function(){
        renderLiveHome();
      },
      giving:function(){
        renderLiveGiving();
        renderLiveAdmin();
      },
      people:function(){
        renderLivePeople();
      },
      life:function(){ renderLiveLife(); },
      forms:function(){ renderLiveForms(); },
      admin:function(){ renderLiveAdmin(); }
    };
    var tabLabels = { home:'Search home...', giving:'Search finance...', people:'Search people...', life:'Search church life...', forms:'Search forms...', admin:'Search admin...' };
    /* New household: choosing the head fills the address from their profile, and the name from their surname. Only
       boxes that are empty (or that this filled earlier) change, so nothing typed is overwritten. */
    function fillHouseholdFromHead(memberPk, form){
      var p = arrayOf(live.profiles).find(function(row){ return String(row.memberPk || row.id || '') === String(memberPk || ''); });
      if(!p || !form) return;
      var fill = function(name, value){
        var el = form.elements[name]; if(!el) return;
        if(el.value && el.getAttribute('data-from-head') !== '1') return;
        el.value = value || '';
        if(value){ el.setAttribute('data-from-head', '1'); el.addEventListener('input', function(){ el.removeAttribute('data-from-head'); }, { once:true }); }
        else el.removeAttribute('data-from-head');
      };
      var surname = String(p.fullName || p.name || '').trim().split(/\s+/).pop();
      fill('name', surname ? surname + ' household' : '');
      fill('addressLine1', p.addressLine1);
      fill('suburb', p.suburb);
      fill('city', p.city);
      fill('postalCode', p.postalCode);
      if(!p.addressLine1 && !p.suburb) showToast((p.fullName || 'This member') + ' has no address on their profile yet. Type it here and it goes onto everyone in the household.');
    }
    var betaActionGuide = {
      recordGiving:{ title:'Record giving', detail:'Record a gift received in cash or EFT. It appears in finance immediately.', cta:'Record giving', mode:'Live posting', modeClass:'live', fields:[
        {label:'Fund', name:'fundId', type:'select', options:fundSelectOptions, required:true},
        {label:'Donor mode', name:'donorMode', type:'select', options:[{label:'Anonymous', value:'ANONYMOUS'}, {label:'Named donor', value:'NAMED'}, {label:'Unattributed', value:'UNATTRIBUTED'}], required:true},
        {label:'Donor name', name:'donorName', placeholder:'Required only for named donor'},
        {label:'Amount', name:'amount', placeholder:'R 0.00', inputmode:'decimal', required:true},
        {label:'Giving date', name:'donationDate', inputType:'date', value:isoTodayLocal, required:true},
        branchField(),
        {label:'Notes', name:'notes', type:'textarea', placeholder:'Optional finance note'}
      ] },
      shopAddItem:{ title:'Add shop item', detail:'Sell a fundraising item on the public project page. Sales fill the project target but never count as donations.', cta:'Add item', mode:'Live posting', modeClass:'live', fields:[
        {label:'Item name', name:'name', placeholder:'Church Hoodie', required:true},
        {label:'Selling price', name:'price', placeholder:'R 350.00', inputmode:'decimal', required:true},
        {label:'Cost per unit (optional)', name:'unitCost', placeholder:'R 205.00', inputmode:'decimal'},
        {label:'Sizes and stock', name:'variantsText', placeholder:'S x10, M x20, L x15 — leave empty for one size'},
        {label:'Fulfilment', name:'fulfilment', type:'select', options:[
          {label:'Collect at church', value:'COLLECT'},
          {label:'Collect or Paxi to a PEP store', value:'COLLECT,PAXI'},
          {label:'Collect, Paxi, or courier', value:'COLLECT,PAXI,COURIER'}
        ]},
        {label:'Who carries the fees?', name:'feeBearer', type:'select', options:[
          {label:'Baked into the price (recommended)', value:'BAKED'},
          {label:'Buyer pays fees on top at checkout', value:'BUYER'}
        ]},
        {label:'Collection note', name:'collectNote', placeholder:'Sundays after service at the merch table'},
        {label:'Impact note (optional)', name:'impactNote', placeholder:'= half a roof sheet'},
        {label:'Photo (optional)', name:'photo', type:'file', accept:'image/*'}
      ] },
      editShopItem:{ title:'Edit shop item', detail:'Update the item price, stock, and fulfilment options.', cta:'Save item', fields:[
        {label:'Item ID', name:'itemId', type:'hidden', required:true},
        {label:'Item name', name:'name', required:true},
        {label:'Selling price', name:'price', inputmode:'decimal', required:true},
        {label:'Cost per unit (optional)', name:'unitCost', inputmode:'decimal'},
        {label:'Sizes and stock', name:'variantsText', placeholder:'S x10, M x20, L x15'},
        {label:'Fulfilment', name:'fulfilment', type:'select', options:[{label:'Collect at church', value:'COLLECT'}, {label:'Collect or Paxi', value:'COLLECT,PAXI'}, {label:'Collect, Paxi, or courier', value:'COLLECT,PAXI,COURIER'}]},
        {label:'Collection note', name:'collectNote'},
        {label:'Impact note', name:'impactNote'}
      ] },
      saveBudget:{ title:'Save budget', detail:'Create or update a monthly budget line for finance reporting.', cta:'Save budget', mode:'Live posting', modeClass:'live', fields:[
        {label:'Month', name:'month', inputType:'month', value:defaultBudgetMonth, required:true},
        {label:'Category', name:'category', placeholder:'Utilities, payroll, missions...', required:true},
        {label:'Budget amount', name:'budgetAmount', placeholder:'R 0.00', inputmode:'decimal', required:true},
        {label:'Notes', name:'notes', type:'textarea', placeholder:'Optional budget note'}
      ] },
      budgetDocument:{ title:'Board budget details', detail:'Complete the income plan, reserves, governance reference, and assumptions used by the printable budget.', cta:'Save board details', mode:'Draft for approval', modeClass:'live', fields:[
        {label:'Month', name:'month', inputType:'month', value:defaultBudgetMonth, required:true},
        {label:'Expected income', name:'expectedIncome', inputmode:'decimal', value:function(){return live.budgets && live.budgets.document && live.budgets.document.expectedIncome || 0;}, required:true},
        {label:'Capital and projects', name:'capitalBudget', inputmode:'decimal', value:function(){return live.budgets && live.budgets.document && live.budgets.document.capitalBudget || 0;}, required:true},
        {label:'Reserve contribution', name:'reserveContribution', inputmode:'decimal', value:function(){return live.budgets && live.budgets.document && live.budgets.document.reserveContribution || 0;}, required:true},
        {label:'Opening bank balance', name:'openingBalance', inputmode:'decimal', value:function(){return live.budgets && live.budgets.document && live.budgets.document.openingBalance || 0;}, required:true},
        {label:'Minimum reserve', name:'minimumReserve', inputmode:'decimal', value:function(){return live.budgets && live.budgets.document && live.budgets.document.minimumReserve || 0;}, required:true},
        {label:'NPO / NPC registration number', name:'registrationNumber', value:function(){return live.budgets && live.budgets.document && live.budgets.document.registrationNumber || '';}},
        {label:'Board resolution reference', name:'resolutionReference', value:function(){return live.budgets && live.budgets.document && live.budgets.document.resolutionReference || '';}, placeholder:'FIN-2026-08'},
        {label:'Approval meeting date', name:'approvalMeetingDate', inputType:'date', value:function(){return String(live.budgets && live.budgets.document && live.budgets.document.approvalMeetingDate || '').slice(0,10);}},
        {label:'Assumptions and commitments', name:'assumptions', type:'textarea', value:function(){return live.budgets && live.budgets.document && live.budgets.document.assumptions || '';}, placeholder:'Income basis, known increases, restricted funds and material commitments'}
      ] },
      recordOtherIncome:{ title:'Record other income', detail:'Record non-giving income such as refunds, rentals, or bank interest.', cta:'Record income', mode:'Live posting', modeClass:'live', fields:[
        {label:'Category', name:'category', placeholder:'Rental income / Grant / Book sales', required:true},
        {label:'Payer', name:'payer', placeholder:'Optional payer'},
        {label:'Amount', name:'amount', placeholder:'R 0.00', inputmode:'decimal', required:true},
        {label:'Income date', name:'incomeDate', inputType:'date', value:isoTodayLocal, required:true},
        {label:'Reference', name:'reference', placeholder:'Optional reference'},
        branchField(),
        {label:'Description', name:'description', type:'textarea', placeholder:'Bank interest, refund, venue hire...', required:true}
      ] },
      recordExpense:{ title:'Record expense', detail:'Submit an expense for finance approval.', cta:'Record expense', mode:'Live posting', modeClass:'live', fields:[
        {label:'Payee', name:'payee', placeholder:'Supplier or person paid', required:true},
        {label:'Category', name:'category', type:'categoryPicker', required:true},
        {label:'Amount', name:'amount', placeholder:'R 0.00', inputmode:'decimal', required:true},
        {label:'VAT amount', name:'vatAmount', placeholder:'R 0.00', inputmode:'decimal'},
        branchField(),
        {label:'Description', name:'description', type:'textarea', placeholder:'April utilities payment'}
      ] },
      editExpense:{ title:'Edit expense', detail:'Update the expense and return it to the approval queue.', cta:'Save expense', fields:[
        {label:'Expense ID', name:'expenseId', type:'hidden', required:true},
        {label:'Version', name:'version', type:'hidden', required:true},
        {label:'Payee', name:'payee', placeholder:'Supplier or person paid'},
        {label:'Category', name:'category', type:'categoryPicker'},
        {label:'Amount', name:'amount', placeholder:'R 0.00', inputmode:'decimal', required:true},
        {label:'VAT amount', name:'vatAmount', placeholder:'R 0.00', inputmode:'decimal'},
        {label:'Expense date', name:'expenseDate', inputType:'date', required:true},
        {label:'Reference', name:'reference', placeholder:'Invoice or bank reference'},
        branchField(),
        {label:'Description', name:'description', type:'textarea', placeholder:'Expense description'},
        {label:'Notes', name:'notes', type:'textarea', placeholder:'Optional approval or receipt note'}
      ] },
      attachExpenseReceipt:{ title:'Attach receipt', detail:'Upload a PDF or image receipt to this expense.', cta:'Upload receipt', fields:[
        {label:'Expense ID', name:'expenseId', type:'hidden', required:true},
        {label:'Receipt file', name:'receiptFile', inputType:'file', accept:'.pdf,.png,.jpg,.jpeg,.webp,application/pdf,image/png,image/jpeg,image/webp', required:true}
      ] },
      registerAsset:{ title:'Add church asset', detail:'Track chairs, sound gear, instruments, furniture, laptops, vehicles, and other church-owned items.', cta:'Add asset', mode:'Live posting', modeClass:'live', fields:[
        {label:'Asset ID', name:'assetId', type:'hidden'},
        {label:'Asset name', name:'name', placeholder:'100 plastic chairs / Sound system', required:true},
        {label:'Category', name:'category', placeholder:'Furniture / Sound / Media / Instruments'},
        {label:'Quantity', name:'quantity', placeholder:'1', inputmode:'numeric', required:true},
        {label:'Unit value', name:'unitCost', placeholder:'R 0.00', inputmode:'decimal'},
        {label:'Location', name:'location', placeholder:'Main auditorium / Media room'},
        {label:'Condition', name:'condition', type:'select', options:[{label:'Good', value:'GOOD'}, {label:'New', value:'NEW'}, {label:'Fair', value:'FAIR'}, {label:'Poor', value:'POOR'}, {label:'Broken', value:'BROKEN'}, {label:'Unknown', value:'UNKNOWN'}]},
        {label:'Purchase date', name:'purchaseDate', inputType:'date'},
        {label:'Useful life in years (optional)', name:'usefulLifeYears', placeholder:'5', inputmode:'decimal'},
        {label:'Value left at the end of its life (optional)', name:'salvageValue', placeholder:'R 0.00', inputmode:'decimal'},
        {label:'Depreciation', name:'depreciationMethod', type:'select', options:[{label:'Straight line', value:'STRAIGHT_LINE'}, {label:'None', value:'NONE'}]},
        {label:'Notes', name:'notes', type:'textarea', placeholder:'Serial number, supplier, insurance, warranty...'}
      ] },
      registerLiability:{ title:'Add church liability', detail:'Track loans, unpaid bills, supplier balances, payroll obligations, deposits held, and other money owed.', cta:'Add liability', mode:'Live posting', modeClass:'live', fields:[
        {label:'Liability ID', name:'liabilityId', type:'hidden'},
        {label:'Liability name', name:'name', placeholder:'Unpaid rent / Supplier invoice / Sound system loan', required:true},
        {label:'Creditor', name:'creditorName', placeholder:'Supplier / Landlord / SARS / Staff member'},
        {label:'Category', name:'category', placeholder:'Rent / Supplier / Payroll / Tax / Loan'},
        {label:'Type', name:'liabilityType', type:'select', options:[{label:'Unpaid bill', value:'UNPAID_BILL'}, {label:'Supplier', value:'SUPPLIER'}, {label:'Loan', value:'LOAN'}, {label:'Hire purchase', value:'HIRE_PURCHASE'}, {label:'Payroll', value:'PAYROLL'}, {label:'Tax', value:'TAX'}, {label:'Deposit held', value:'DEPOSIT_HELD'}, {label:'Other', value:'OTHER'}]},
        {label:'Original amount', name:'originalAmount', placeholder:'R 0.00', inputmode:'decimal', required:true},
        {label:'Outstanding amount', name:'outstandingAmount', placeholder:'R 0.00', inputmode:'decimal', required:true},
        {label:'Due date', name:'dueDate', inputType:'date'},
        {label:'Reference', name:'reference', placeholder:'Invoice, account, or loan reference'},
        {label:'Notes', name:'notes', type:'textarea', placeholder:'Payment terms, agreement details, board approval note...'}
      ] },
      confirmCashGivings:{ title:'Approve pending cash', detail:'Approve all pending cash giving records awaiting finance review.', cta:'Approve pending cash', mode:'Live posting', modeClass:'live', fields:[
        {label:'Confirmation', name:'confirm', type:'select', options:[{label:'Approve all currently pending cash records', value:'yes'}, {label:'Cancel', value:'no'}], required:true}
      ] },
      rejectCashGivings:{ title:'Reject pending cash', detail:'Reject all pending cash giving records with a saved reason.', cta:'Reject pending cash', mode:'Live posting', modeClass:'live', fields:[
        {label:'Reason', name:'note', placeholder:'Duplicate batch, test records, wrong amount...', required:true}
      ] },
      cashDeposit:{ title:'Cash deposit', detail:'Create a live cash-deposit reconciliation record and auto-match approved cash by date.', cta:'Create deposit', mode:'Live posting', modeClass:'live', fields:[
        {label:'Cash count IDs', name:'cashCountIds', type:'hidden'},
        {label:'Deposit amount', name:'amount', placeholder:'R 0.00', inputmode:'decimal', required:true},
        {label:'Deposit date', name:'depositDate', inputType:'date', value:isoTodayLocal, required:true},
        {label:'Cash coverage start', name:'coverageStart', inputType:'date', value:isoTodayLocal, required:true},
        {label:'Cash coverage end', name:'coverageEnd', inputType:'date', value:isoTodayLocal, required:true},
        {label:'Bank reference', name:'bankReference', placeholder:'Optional bank reference'},
        {label:'Source account', name:'sourceAccountName', placeholder:'Optional account name'}
      ] },
      // A banked deposit rarely equals the counted cash to the cent. This explains the difference so the
      // deposit can balance and be reconciled, which the API refuses while anything is left unexplained.
      cashDepositExplain:{ title:'Explain the difference', detail:'Say what the rest of this bank deposit was, so it balances against the counted cash and can be reconciled.', cta:'Save explanation', mode:'Live posting', modeClass:'live', fields:[
        {label:'Deposit', name:'depositId', type:'hidden'},
        {label:'What was it', name:'allocationType', type:'select', options:[
          {label:'Cash that was never counted in', value:'UNRECORDED_CASH'},
          {label:'A gift from a named giver', value:'DONOR_GIVING'},
          {label:'Other giving', value:'OTHER_GIVING'},
          {label:'Adjustment (bank fee, short count, rounding)', value:'ADJUSTMENT'}
        ], required:true},
        {label:'Amount (negative for an adjustment)', name:'amount', placeholder:'R 0.00', inputmode:'decimal', required:true},
        {label:'Fund (not needed for an adjustment)', name:'fundId', type:'select', options:fundSelectOptions},
        {label:'Giver name', name:'donorName', placeholder:'Only for a named gift'},
        {label:'Giving date', name:'donationDate', inputType:'date', value:isoTodayLocal},
        {label:'Note', name:'description', placeholder:'What this was, in a few words'}
      ] },
      assignHelp:{ title:'Send someone', detail:'Choose who goes. They see the address and how to find it; nobody else does.', cta:'Assign', mode:'Live posting', modeClass:'live', fields:[
        {label:'Request', name:'helpId', type:'hidden'},
        {label:'Who goes', name:'assignedMemberPk', type:'select', options:helpAssigneeOptions, required:true}
      ] },
      createFund:{ title:'Create fund', detail:'Add a giving fund to the live church finance setup.', cta:'Create fund', mode:'Live posting', modeClass:'live', fields:[
        {label:'Fund ID', name:'fundId', type:'hidden'},
        {label:'Fund name', name:'name', placeholder:'Building Project', required:true},
        {label:'Code', name:'code', placeholder:'BLDG'},
        {label:'Status', name:'active', type:'select', options:[{label:'Active', value:'true'}, {label:'Inactive', value:'false'}], required:true},
        {label:'Monthly target', name:'monthlyTarget', placeholder:'R 0.00 · leave empty for no target', inputmode:'decimal'},
        {label:'Picture', name:'illo', type:'illo', kind:'fund', autoFrom:'name', extraFrom:'code'}
      ] },
      generateQr:{ title:'Generate QR', detail:'Generate a live donation QR/web link for a selected fund.', cta:'Generate QR', mode:'Live data', modeClass:'live', fields:[
        {label:'Fund', name:'fundId', type:'select', options:fundSelectOptions, required:true},
        {label:'Branch', name:'campusId', type:'select', options:function(){ return [{label:'Whole church (no branch)', value:''}].concat(branchSelectOptions()); }, when:hasBranches},
        {label:'Amount', name:'amount', placeholder:'Optional fixed amount', inputmode:'decimal'}
      ] },
      serviceCheckInQr:{ title:'Service check-in QR', detail:'Generate, copy, open, or download the QR for one service check-in.', cta:'Run QR action', mode:'Live data', modeClass:'live', fields:[
        {label:'Service', name:'serviceId', type:'select', options:serviceSelectOptions, required:true},
        {label:'Action', name:'qrAction', type:'select', options:[{label:'Copy check-in link', value:'COPY'}, {label:'Open check-in page', value:'OPEN'}, {label:'Download QR PNG', value:'DOWNLOAD'}], required:true}
      ] },
      permanentCheckInQr:{ title:'Permanent church QR', detail:'Generate, copy, open, or download the permanent church check-in QR.', cta:'Run QR action', mode:'Live data', modeClass:'live', fields:[
        {label:'Action', name:'qrAction', type:'select', options:[{label:'Copy permanent link', value:'COPY'}, {label:'Open check-in page', value:'OPEN'}, {label:'Download QR PNG', value:'DOWNLOAD'}], required:true}
      ] },
      verifyPaystackAccount:{ title:'Verify Paystack bank account', detail:'Resolve the settlement bank account before connecting the church subaccount.', cta:'Verify account', mode:'Live posting', modeClass:'live', fields:[
        {label:'Bank code', name:'bankCode', placeholder:'Paystack bank code', required:true},
        {label:'Account number', name:'accountNumber', placeholder:'Settlement account number', required:true}
      ] },
      testSms:{ title:'Send test SMS', detail:'One welcome SMS through the connected SMS gateway (BulkSMS or Twilio) to prove the link works.', cta:'Send test SMS', mode:'Live posting', modeClass:'live', fields:[
        {label:'Mobile number', name:'phone', placeholder:'082 555 1234', inputmode:'tel', required:true}
      ] },
      connectPaystack:{ title:'Connect Paystack subaccount', detail:'Connect or refresh this church Paystack settlement subaccount.', cta:'Connect Paystack', mode:'Live posting', modeClass:'live', fields:[
        {label:'Bank code', name:'bankCode', placeholder:'Optional if saved in church setup'},
        {label:'Account number', name:'accountNumber', placeholder:'Optional if saved in church setup'},
        {label:'Business name', name:'businessName', value:function(){ return live.church && live.church.name || ''; }}
      ] },
      disconnectPaystack:{ title:'Disconnect Paystack', detail:'Stop this church from using its Paystack subaccount until it is reconnected.', cta:'Disconnect Paystack', mode:'Live posting', modeClass:'live', fields:[
        {label:'Confirmation', name:'confirm', type:'select', options:[{label:'Keep Paystack connected', value:'no'}, {label:'Disconnect Paystack', value:'yes'}], required:true}
      ] },
      startRecurring:{ title:'Start recurring giving', detail:'Set up a recurring gift for a selected fund.', cta:'Start recurring setup', mode:'Live posting', modeClass:'live', fields:[
        {label:'Fund', name:'fundId', type:'select', options:fundSelectOptions, required:true},
        {label:'Amount', name:'amount', placeholder:'R 0.00', inputmode:'decimal', required:true},
        {label:'Frequency', name:'frequency', type:'select', options:[{label:'Monthly', value:'monthly'}, {label:'Weekly', value:'weekly'}, {label:'Quarterly', value:'quarterly'}, {label:'Yearly', value:'yearly'}], required:true},
        {label:'Billing date', name:'billingDate', inputType:'date', value:isoTodayLocal, required:true},
        {label:'Cycles', name:'cycles', inputType:'number', value:'0'},
        {label:'Notes', name:'notes', type:'textarea', placeholder:'Optional recurring note'}
      ] },
      savePayrollEmployee:{ title:'Save payroll employee', detail:'Add a payroll employee for future pay runs.', cta:'Save employee', mode:'Live posting', modeClass:'live', fields:[
        {label:'Employee ID', name:'employeeId', type:'hidden'},
        {label:'Church member', name:'memberId', type:'select', options:payrollMemberSelectOptions},
        {label:'Employee number', name:'employeeNumber', placeholder:'Optional payroll number'},
        {label:'Full name', name:'fullName', placeholder:'Employee full name', required:true},
        {label:'Role title', name:'roleTitle', placeholder:'Pastor, Administrator, Kids team...'},
        branchField('Paid by branch'),
        {label:'Base salary', name:'baseSalary', placeholder:'R 0.00', inputmode:'decimal', required:true},
        {label:'Pay type', name:'payType', type:'select', options:[{label:'Monthly', value:'MONTHLY'}, {label:'Hourly', value:'HOURLY'}, {label:'Stipend', value:'STIPEND'}, {label:'Honorarium', value:'HONORARIUM'}], required:true},
        {label:'Email', name:'email', inputType:'email', placeholder:'name@example.com'},
        {label:'Phone', name:'phone', placeholder:'0710000000'},
        {label:'ID number', name:'idNumber', placeholder:'Optional SA ID'},
        {label:'Date of birth', name:'dateOfBirth', inputType:'date'},
        {label:'Tax number', name:'taxNumber', placeholder:'Optional'},
        {label:'UIF number', name:'uifNumber', placeholder:'Optional'},
        {label:'Bank name', name:'bankName', placeholder:'Bank'},
        {label:'Account holder', name:'bankAccountHolder', placeholder:'Account holder'},
        {label:'Account number', name:'bankAccountNumber', placeholder:'Account number'},
        {label:'Branch code', name:'bankBranchCode', placeholder:'Branch code'},
        {label:'PAYE exempt', name:'payeExempt', inputType:'checkbox', value:false},
        {label:'UIF exempt', name:'uifExempt', inputType:'checkbox', value:false},
        {label:'SDL exempt', name:'sdlExempt', inputType:'checkbox', value:false},
        {label:'Status', name:'status', type:'select', options:[{label:'Active', value:'ACTIVE'}, {label:'Inactive', value:'INACTIVE'}]}
      ] },
      createPayrollRun:{ title:'Create draft payroll run', detail:'Create a draft pay run from active payroll employees.', cta:'Create draft run', mode:'Live posting', modeClass:'live', fields:[
        {label:'Title', name:'title', value:function(){ return defaultBudgetMonth() + ' payroll'; }},
        {label:'Period start', name:'periodStart', inputType:'date', value:function(){ return defaultBudgetMonth() + '-01'; }, required:true},
        {label:'Period end', name:'periodEnd', inputType:'date', value:isoTodayLocal, required:true},
        {label:'Pay date', name:'payDate', inputType:'date', value:isoTodayLocal, required:true},
        {label:'SDL enabled', name:'sdlEnabled', inputType:'checkbox', value:true},
        {label:'Notes', name:'notes', type:'textarea', placeholder:'Optional payroll note'}
      ] },
      markPayrollPaid:{ title:'Mark payroll paid', detail:'Mark an approved payroll run as paid after bank payment is complete.', cta:'Mark paid', mode:'Live posting', modeClass:'live', fields:[
        {label:'Approved payroll run', name:'runId', type:'select', options:approvedPayrollRunOptions, required:true}
      ] },
      exportPayrollBankBatch:{ title:'Export payroll bank batch', detail:'Download the bank batch CSV for an approved or paid payroll run.', cta:'Download bank batch', mode:'Live export', modeClass:'live', fields:[
        {label:'Payroll run', name:'runId', type:'select', options:paidPayrollRunOptions, required:true}
      ] },
      generateEmp201:{ title:'Generate EMP201', detail:'Generate monthly EMP201 totals from paid payroll runs and optionally download the CSV.', cta:'Generate EMP201', mode:'Live posting', modeClass:'live', fields:[
        {label:'Payroll month', name:'month', inputType:'month', value:defaultBudgetMonth, required:true},
        {label:'Notes', name:'notes', type:'textarea', placeholder:'Optional EMP201 note'},
        {label:'Download CSV after generating', name:'downloadCsv', inputType:'checkbox', value:true}
      ] },
      importStatement:{ title:'Import bank statement', detail:'Upload a CSV or bank PDF, review the parsed totals, then post clear rows into Finance.', cta:'Review statement', mode:'Live import', modeClass:'live', fields:[
        {label:'Statement file', name:'statementFile', inputType:'file', accept:'.pdf,.csv,application/pdf,text/csv,text/plain', required:true}
      ] },
      loadStatement:{ title:'Load statement', detail:'Load live statement totals for a date range.', cta:'Load statement', mode:'Live data', modeClass:'live', fields:[
        {label:'From', name:'from', inputType:'date', value:function(){ var d=new Date(); return d.getFullYear()+'-'+String(d.getMonth()+1).padStart(2,'0')+'-01'; }, required:true},
        {label:'To', name:'to', inputType:'date', value:isoTodayLocal, required:true},
        {label:'Statuses', name:'allStatuses', type:'select', options:[{label:'Finalized only', value:'false'}, {label:'All statuses', value:'true'}]}
      ] },
      exportStatement:{ title:'Export statement', detail:'Download a live statement CSV for a date range.', cta:'Download CSV', mode:'Live export', modeClass:'live', fields:[
        {label:'From', name:'from', inputType:'date', value:function(){ var d=new Date(); return d.getFullYear()+'-'+String(d.getMonth()+1).padStart(2,'0')+'-01'; }, required:true},
        {label:'To', name:'to', inputType:'date', value:isoTodayLocal, required:true},
        {label:'Statuses', name:'allStatuses', type:'select', options:[{label:'Finalized only', value:'false'}, {label:'All statuses', value:'true'}]}
      ] },
      viewStatement:{ title:'View statement', detail:'See the statement on screen for a date range, then print it or download the PDF.', cta:'View statement', mode:'Live report', modeClass:'live', fields:[
        {label:'From', name:'from', inputType:'date', value:function(){ var d=new Date(); return d.getFullYear()+'-'+String(d.getMonth()+1).padStart(2,'0')+'-01'; }, required:true},
        {label:'To', name:'to', inputType:'date', value:isoTodayLocal, required:true},
        {label:'Statuses', name:'allStatuses', type:'select', options:[{label:'Finalized only', value:'false'}, {label:'All statuses', value:'true'}]}
      ] },
      statementPdf:{ title:'Statement PDF', detail:'Download the live finance statement PDF for a date range.', cta:'Download PDF', mode:'Live export', modeClass:'live', fields:[
        {label:'From', name:'from', inputType:'date', value:function(){ var d=new Date(); return d.getFullYear()+'-'+String(d.getMonth()+1).padStart(2,'0')+'-01'; }, required:true},
        {label:'To', name:'to', inputType:'date', value:isoTodayLocal, required:true},
        {label:'Statuses', name:'allStatuses', type:'select', options:[{label:'Finalized only', value:'false'}, {label:'All statuses', value:'true'}]}
      ] },
      statementPrint:{ title:'Print statement', detail:'Open the statement on screen and send it straight to the printer.', cta:'Print statement', mode:'Live report', modeClass:'live', fields:[
        {label:'From', name:'from', inputType:'date', value:function(){ var d=new Date(); return d.getFullYear()+'-'+String(d.getMonth()+1).padStart(2,'0')+'-01'; }, required:true},
        {label:'To', name:'to', inputType:'date', value:isoTodayLocal, required:true},
        {label:'Statuses', name:'allStatuses', type:'select', options:[{label:'Finalized only', value:'false'}, {label:'All statuses', value:'true'}]}
      ] },
      certs:{ title:'18A certificates', detail:'Issue a Section 18A certificate for an eligible donor.', cta:'Issue certificate', mode:'Live posting', modeClass:'live', fields:[
        {label:'Donor', name:'donorKey', type:'select', options:section18aDonorOptions, required:true},
        {label:'Tax year', name:'taxYear', inputType:'number', value:function(){ return String((live.section18a && live.section18a.taxYear) || new Date().getFullYear()); }, required:true}
      ] },
      recordPledge:{ title:'Record pledge', detail:'Capture a donor commitment against a fund and track giving received toward it.', cta:'Save pledge', fields:[
        {label:'Fund', name:'fundId', type:'select', options:fundSelectOptions, required:true},
        {label:'Find the member', name:'memberId', type:'personSearch', fills:{ name:'donorName', email:'donorEmail', phone:'donorPhone' }},
        {label:'Donor name', name:'donorName', placeholder:'Filled in when you pick a member · or type a visitor or company', required:true},
        {label:'Donor email', name:'donorEmail', inputType:'email', placeholder:'name@example.com'},
        {label:'Donor phone', name:'donorPhone', placeholder:'0820000000'},
        {label:'Pledge amount', name:'pledgedAmount', placeholder:'R 0.00', inputmode:'decimal', required:true},
        {label:'Start date', name:'startDate', inputType:'date', value:isoTodayLocal, required:true},
        {label:'Target date', name:'targetDate', inputType:'date'},
        {label:'Notes', name:'notes', type:'textarea', placeholder:'Campaign commitment notes'}
      ] },
      exportIt3d:{ title:'Export IT3(d) draft', detail:'Download a SARS IT3(d) preparation CSV from issued Section 18A certificates.', cta:'Download IT3(d)', mode:'Live export', modeClass:'live', fields:[
        {label:'Tax year', name:'taxYear', inputType:'number', value:function(){ return String((live.section18a && live.section18a.taxYear) || new Date().getFullYear()); }, required:true}
      ] },
      exportIt3dBrs:{ title:'Export IT3(d) BRS file', detail:'Download the pipe-separated SARS preparation file for the selected tax year.', cta:'Download BRS file', fields:[
        {label:'Tax year', name:'taxYear', inputType:'number', value:function(){ return String((live.section18a && live.section18a.taxYear) || new Date().getFullYear()); }, required:true}
      ] },
      annualSummary:{ title:'Annual finance summary', detail:'Load income, expenses, and net totals for a selected year.', cta:'Load annual summary', fields:[
        {label:'Year', name:'year', inputType:'number', value:function(){ return String(new Date().getFullYear()); }, required:true}
      ] },
      updateIt3dDonor:{ title:'Save 18A donor tax details', detail:'Capture the tax reference, ID or registration number, and address used by the IT3(d) export.', cta:'Save tax details', mode:'Live posting', modeClass:'live', fields:[
        {label:'Donor', name:'donorKey', type:'select', options:section18aDonorOptions, required:true},
        {label:'Tax year', name:'taxYear', inputType:'number', value:function(){ return String((live.section18a && live.section18a.taxYear) || new Date().getFullYear()); }, required:true},
        {label:'Tax reference', name:'taxReference', placeholder:'Donor tax number'},
        {label:'ID / registration number', name:'identificationNumber', placeholder:'SA ID, passport, or entity registration'},
        {label:'Address line 1', name:'addressLine1', placeholder:'Street address'},
        {label:'Address line 2', name:'addressLine2', placeholder:'Building, unit, or care of'},
        {label:'Suburb', name:'suburb', placeholder:'Suburb'},
        {label:'City', name:'city', placeholder:'City'},
        {label:'Province', name:'province', placeholder:'Province'},
        {label:'Postal code', name:'postalCode', placeholder:'Postal code'},
        {label:'Country', name:'country', value:'South Africa'}
      ] },
      broadcast:{ title:'Broadcast', detail:'Send an in-app broadcast without leaving this portal.', cta:'Send broadcast', mode:'Live posting', modeClass:'live', fields:[
        {label:'Audience', name:'segmentKey', type:'select', options:[{label:'All members', value:'ALL_MEMBERS'}, {label:'First-time visitors', value:'FIRST_TIME_VISITORS'}, {label:'Missed 3 weeks', value:'MISSED_3_WEEKS'}, {label:'At-risk predicted high', value:'AT_RISK_PREDICTED_HIGH'}], required:true},
        {label:'Title', name:'title', placeholder:'Message title', required:true},
        {label:'Message', name:'body', type:'textarea', placeholder:'Write the message here', required:true}
      ] },
      createBroadcastAudience:{ title:'Create broadcast audience', detail:'Save a reusable broadcast audience for Church Life messages.', cta:'Save audience', mode:'Live posting', modeClass:'live', fields:[
        {label:'Name', name:'name', placeholder:'Youth parents, leaders, visitors...', required:true},
        {label:'Segment', name:'segmentKey', type:'select', options:[{label:'All members', value:'ALL_MEMBERS'}, {label:'First-time visitors', value:'FIRST_TIME_VISITORS'}, {label:'Missed 3 weeks', value:'MISSED_3_WEEKS'}, {label:'At-risk predicted high', value:'AT_RISK_PREDICTED_HIGH'}, {label:'Tag', value:'TAG'}], required:true},
        {label:'Tag', name:'segmentTag', placeholder:'Required only for Tag'},
        {label:'Description', name:'description', type:'textarea', placeholder:'Optional audience description'}
      ] },
      createBroadcastTemplate:{ title:'Create broadcast template', detail:'Save a reusable message template for broadcasts.', cta:'Save template', mode:'Live posting', modeClass:'live', fields:[
        {label:'Name', name:'name', placeholder:'Sunday reminder', required:true},
        {label:'Title', name:'title', placeholder:'Message title', required:true},
        {label:'Message', name:'body', type:'textarea', placeholder:'Template body', required:true},
        {label:'Default audience', name:'defaultSegmentKey', type:'select', options:[{label:'All members', value:'ALL_MEMBERS'}, {label:'First-time visitors', value:'FIRST_TIME_VISITORS'}, {label:'Missed 3 weeks', value:'MISSED_3_WEEKS'}, {label:'At-risk predicted high', value:'AT_RISK_PREDICTED_HIGH'}, {label:'Tag', value:'TAG'}]},
        {label:'Default tag', name:'defaultSegmentTag', placeholder:'Optional tag'}
      ] },
      createHousehold:{ title:'New household', detail:'Group people who live together. The address goes onto every member’s profile.', cta:'Save household', mode:'Live posting', modeClass:'live', fields:[
        {label:'Household name', name:'name', placeholder:'Dlamini household'},
        {label:'Head of household', name:'headMemberPk', type:'select', onChange:fillHouseholdFromHead, options:function(){ return [{label:'Choose a member', value:''}].concat(arrayOf(live.profiles).slice(0, 400).map(function(p){ return { label:(p.fullName || p.name || 'Member') + (p.phone ? ' · ' + p.phone : ''), value:String(p.memberPk || p.id || '') }; })); }},
        {label:'Also in the household (names or phones, one per line)', name:'members', type:'textarea', placeholder:'Nomsa Dlamini\n083 111 0003'},
        {label:'Street address', name:'addressLine1', placeholder:'12 Vilakazi Street'},
        {label:'Suburb', name:'suburb', placeholder:'Orlando West'},
        {label:'City', name:'city', placeholder:'Johannesburg'},
        {label:'Postal code', name:'postalCode', placeholder:'1804', inputmode:'numeric'}
      ] },
      addMember:{ title:'Add member', detail:'Create or update a member profile.', cta:'Register member', mode:'Live posting', modeClass:'live', fields:[
        {label:'Full name', name:'fullName', placeholder:'Full name', required:true},
        {label:'Phone', name:'phone', placeholder:'0710000000', inputmode:'tel'},
        {label:'WhatsApp number', name:'whatsappNumber', placeholder:'Same as phone if empty', inputmode:'tel'},
        {label:'Email', name:'email', placeholder:'name@example.com', inputType:'email'},
        {label:'Date of birth', name:'dateOfBirth', inputType:'date', required:true},
        {label:'Country', name:'country', value:'South Africa', required:true},
        {label:'Tax reference', name:'taxReference', placeholder:'Optional donor tax number'},
        {label:'ID / registration number', name:'identificationNumber', placeholder:'Optional SA ID, passport, or entity registration'},
        {label:'Occupation', name:'occupation', placeholder:'Occupation or student', required:true},
        {label:'Emergency contact', name:'emergencyContactName', placeholder:'Full name', required:true},
        {label:'Emergency phone', name:'emergencyContactPhone', placeholder:'0710000000', inputmode:'tel', required:true},
        {label:'Emergency relation', name:'emergencyContactRelation', placeholder:'Parent, spouse, friend...', required:true},
        {label:'Baptism', name:'baptismStatus', type:'select', options:[{label:'Unknown', value:'UNKNOWN'}, {label:'Yes', value:'YES'}, {label:'No', value:'NO'}]},
        {label:'WhatsApp opt-in captured', name:'whatsappOptIn', inputType:'checkbox', value:false},
        {label:'Contact consent captured', name:'consentContact', inputType:'checkbox', value:false},
        {label:'Data consent captured', name:'consentData', inputType:'checkbox', value:false}
      ] },
      editMemberProfile:{ title:'Edit member profile', detail:'Update the full member or visitor record.', cta:'Save profile', mode:'Live posting', modeClass:'live', fields:[
        {label:'Person', name:'memberPk', type:'select', options:peopleSelectOptions, required:true},
        {label:'Full name', name:'fullName', placeholder:'Full name', required:true},
        {label:'Phone', name:'phone', placeholder:'0710000000', inputmode:'tel'},
        {label:'Email', name:'email', placeholder:'name@example.com', inputType:'email'},
        {label:'Other phone', name:'alternatePhone', placeholder:'A second number · also signs in', inputmode:'tel'},
        {label:'Other email', name:'alternateEmail', placeholder:'A second email · also signs in', inputType:'email'},
        {label:'Join date', name:'joinDate', inputType:'date'},
        {label:'Household name', name:'householdName', placeholder:'Household'},
        {label:'Household role', name:'householdRole', placeholder:'HEAD, CHILD, SPOUSE...'},
        {label:'Address line 1', name:'addressLine1', placeholder:'Address'},
        {label:'Suburb', name:'suburb', placeholder:'Suburb'},
        {label:'City', name:'city', placeholder:'City'},
        {label:'Province', name:'province', placeholder:'Province'},
        {label:'Postal code', name:'postalCode', placeholder:'Postal code'},
        {label:'Country', name:'country', value:'South Africa'},
        {label:'Tax reference', name:'taxReference', placeholder:'Donor tax number'},
        {label:'ID / registration number', name:'identificationNumber', placeholder:'SA ID, passport, or entity registration'},
        {label:'WhatsApp number', name:'whatsappNumber', placeholder:'0710000000', inputmode:'tel'},
        {label:'WhatsApp opt-in captured', name:'whatsappOptIn', inputType:'checkbox', value:false},
        {label:'Contact consent', name:'consentContact', inputType:'checkbox', value:false},
        {label:'Data consent', name:'consentData', inputType:'checkbox', value:false},
        {label:'Occupation', name:'occupation', placeholder:'Occupation'},
        {label:'Emergency contact', name:'emergencyContactName', placeholder:'Full name'},
        {label:'Emergency phone', name:'emergencyContactPhone', placeholder:'0710000000', inputmode:'tel'},
        {label:'Emergency relation', name:'emergencyContactRelation', placeholder:'Parent, spouse, friend...'},
        {label:'Baptism', name:'baptismStatus', type:'select', options:[{label:'Unknown', value:'UNKNOWN'}, {label:'Yes', value:'YES'}, {label:'No', value:'NO'}]},
        {label:'Ministries', name:'ministryTags', type:'ministryPicker'},
        {label:'Notes', name:'notes', type:'textarea', placeholder:'Member notes or pastoral context'}
      ] },
      createGivingLink:{ title:'New giving link', detail:'Create a shareable giving link for a fund.', cta:'Create link', mode:'Live posting', modeClass:'live', fields:[
        {label:'Fund', name:'fundId', type:'select', options:fundSelectOptions, required:true},
        {label:'Amount type', name:'amountType', type:'select', options:[{label:'Fixed amount', value:'FIXED'}, {label:'Open amount', value:'OPEN'}], required:true},
        {label:'Fixed amount', name:'amountFixed', placeholder:'R 0.00', inputmode:'decimal'},
        {label:'Expires in hours', name:'expiresInHours', inputType:'number', value:'48', required:true},
        {label:'Max uses', name:'maxUses', inputType:'number', value:'1', required:true},
        {label:'Message', name:'message', type:'textarea', placeholder:'Optional message shown with the link'}
      ] },
      recordDecision:{ title:'Record a first-time decision', detail:'For someone already on Churpay (for example registered at the door this morning). New people: register them at the kiosk under I\'m new here, Made a decision today.', cta:'Record decision', mode:'Live posting', modeClass:'live', fields:[
        {label:'Who', name:'memberRef', placeholder:'Phone, email, member ID or full name', required:true}
      ] },
      createFollowup:{ title:'Create care follow-up', detail:'Create a live care case for a member or visitor.', cta:'Create follow-up', mode:'Live posting', modeClass:'live', fields:[
        {label:'Title', name:'title', placeholder:'Call Rebecca after Sunday visit', required:true},
        {label:'Member ref', name:'memberRef', placeholder:'Phone, email, or member ID'},
        {label:'Visitor name', name:'visitorName', placeholder:'Use if not linked to a member'},
        {label:'Due date', name:'dueAt', inputType:'date'},
        {label:'Details', name:'details', type:'textarea', placeholder:'Context for the care team'}
      ] },
      runAutoFollowups:{ title:'Run auto follow-ups', detail:'Generate follow-ups for first-time visitors, missed-three-weeks, and at-risk members.', cta:'Run follow-ups', mode:'Live posting', modeClass:'live', fields:[
        {label:'Limit per rule', name:'limitPerRule', inputType:'number', value:'100', required:true}
      ] },
      approvePayroll:{ title:'Approve payroll', detail:'Approve a live payroll run that is currently awaiting approval.', cta:'Approve run', mode:'Live posting', modeClass:'live', fields:[
        {label:'Payroll run', name:'runId', type:'select', options:approvalPayrollRunOptions, required:true}
      ] },
      createService:{ title:'Create service', detail:'Create a Church Life service for attendance and check-in.', cta:'Create service', mode:'Live posting', modeClass:'live', fields:[
        {label:'Service name', name:'serviceName', placeholder:'Sunday Main Service', required:true},
        {label:'Service date', name:'serviceDate', inputType:'date', value:isoTodayLocal, required:true},
        {label:'Start time', name:'startsAtTime', inputType:'time'},
        {label:'End time', name:'endsAtTime', inputType:'time'},
        {label:'Location', name:'location', placeholder:'Main auditorium'},
        {label:'Published', name:'published', inputType:'checkbox', value:true},
        {label:'Picture', name:'illo', type:'illo', kind:'service', autoFrom:'serviceName'}
      ] },
      recordAttendance:{ title:'Record attendance', detail:'Add manual headcount totals for a selected service without naming each person.', cta:'Save attendance', mode:'Live posting', modeClass:'live', fields:[
        {label:'Service', name:'serviceId', type:'select', options:serviceSelectOptions, required:true},
        {label:'Adults', name:'adultsCount', inputType:'number', value:'0', required:true},
        {label:'Youth', name:'youthCount', inputType:'number', value:'0'},
        {label:'Children', name:'childrenCount', inputType:'number', value:'0', required:true},
        {label:'First-time guests', name:'firstTimeGuests', inputType:'number', value:'0'},
        {label:'Notes', name:'notes', type:'textarea', placeholder:'Optional attendance note'}
      ] },
      checkInMember:{ title:'Member check-in', detail:'Check a known member into the selected live service.', cta:'Check in member', mode:'Live posting', modeClass:'live', fields:[
        {label:'Service', name:'serviceId', type:'select', options:serviceSelectOptions, required:true},
        {label:'Phone, email, or member ID', name:'memberRef', placeholder:'0710000000 or TGCC...', required:true},
        {label:'Notes', name:'notes', placeholder:'Optional usher note'}
      ] },
      checkInVisitor:{ title:'Visitor check-in', detail:'Capture a visitor and check them into the selected service.', cta:'Check in visitor', mode:'Live posting', modeClass:'live', fields:[
        {label:'Service', name:'serviceId', type:'select', options:serviceSelectOptions, required:true},
        {label:'Full name', name:'fullName', placeholder:'Visitor full name', required:true},
        {label:'Phone', name:'phone', placeholder:'0710000000'},
        {label:'Email', name:'email', inputType:'email', placeholder:'name@example.com'},
        {label:'Date of birth', name:'visitorDateOfBirth', inputType:'date'},
        {label:'Address', name:'visitorAddress', placeholder:'Home address'},
        {label:'Came with', name:'visitorCameWith', placeholder:'Person they came with'},
        {label:'Heard about us', name:'visitorHeardAbout', placeholder:'Friend, social media, outreach...'},
        {label:'Notes', name:'notes', placeholder:'Optional usher note'}
      ] },
      importCheckinsCsv:{ title:'Import check-ins CSV', detail:'Bulk import member check-ins for a selected service. CSV columns can be member/email/phone, method, notes, checkedInAt.', cta:'Import check-ins', mode:'Live import', modeClass:'live', fields:[
        {label:'Service', name:'serviceId', type:'select', options:serviceSelectOptions, required:true},
        {label:'Default method', name:'defaultMethod', type:'select', options:[{label:'Usher', value:'USHER'}, {label:'Tap', value:'TAP'}, {label:'QR', value:'QR'}], required:true},
        {label:'CSV file', name:'checkinsCsvFile', inputType:'file', accept:'.csv,text/csv', required:true}
      ] },
      eventCheckIn:{ title:'Event check-in', detail:'Check in an event registration or ticket reference.', cta:'Check in event guest', mode:'Live posting', modeClass:'live', fields:[
        {label:'Event', name:'eventId', type:'select', options:eventSelectOptions, required:true},
        {label:'Ticket or registration reference', name:'ticketReference', placeholder:'Ticket code, phone, email...', required:true}
      ] },
      childCheckIn:{ title:'Child check-in', detail:'Check a child into the selected service from the children desk.', cta:'Check in child', mode:'Live posting', modeClass:'live', fields:[
        {label:'Service', name:'serviceId', type:'select', options:serviceSelectOptions, required:true},
        {label:'Child name', name:'childName', placeholder:'Child full name', required:true},
        {label:'Parent reference', name:'parentRef', placeholder:'Parent phone, email, or member ID', required:true},
        {label:'Pickup code', name:'pickupCode', placeholder:'Optional pickup code'},
        {label:'Notes', name:'notes', placeholder:'Allergies or handover notes'}
      ] },
      childPickup:{ title:'Child pickup', detail:'Record pickup for an open children check-in.', cta:'Record pickup', mode:'Live posting', modeClass:'live', fields:[
        {label:'Open child check-in', name:'checkInId', type:'select', options:childOpenCheckinOptions, required:true},
        {label:'Checkout method', name:'checkoutMethod', type:'select', options:[{label:'Parent', value:'PARENT'}, {label:'Usher', value:'USHER'}, {label:'Teacher', value:'TEACHER'}, {label:'Kiosk', value:'KIOSK'}], required:true},
        {label:'Notes', name:'checkoutNotes', placeholder:'Optional pickup note'}
      ] },
      addChildProfile:{ title:'Add child profile', detail:'Link a saved child profile to an existing parent or guardian member.', cta:'Save child profile', mode:'Live posting', modeClass:'live', fields:[
        {label:'Parent lookup', name:'parentRef', placeholder:'Parent phone, email, or member ID', required:true},
        {label:'Child name', name:'childName', placeholder:'Child full name', required:true},
        {label:'Date of birth', name:'dateOfBirth', inputType:'date'},
        {label:'Relationship', name:'relationship', type:'select', options:[{label:'Child', value:'CHILD'}, {label:'Step child', value:'STEP_CHILD'}]},
        {label:'School grade', name:'schoolGrade', placeholder:'Grade 4'},
        {label:'Share parent address', name:'shareAddress', inputType:'checkbox', value:true}
      ] },
      editChildProfile:{ title:'Edit child profile', detail:'Update a saved household or returning walk-in child record.', cta:'Save changes', fields:[
        {label:'Source', name:'source', type:'hidden', required:true},
        {label:'Child ID', name:'childId', type:'hidden'},
        {label:'Parent member', name:'parentMemberPk', type:'hidden'},
        {label:'Selection key', name:'selectionKey', type:'hidden'},
        {label:'Child name', name:'childName', required:true},
        {label:'Date of birth', name:'dateOfBirth', inputType:'date'},
        {label:'Relationship', name:'relationship', type:'select', options:[{label:'Child', value:'CHILD'}, {label:'Step child', value:'STEP_CHILD'}, {label:'Other', value:'OTHER'}]},
        {label:'School grade', name:'schoolGrade'},
        {label:'Parent name (walk-in)', name:'parentName'},
        {label:'Parent phone (walk-in)', name:'parentPhone'},
        {label:'Parent email (walk-in)', name:'parentEmail', inputType:'email'}
      ] },
      importChildrenCsv:{ title:'Import children CSV', detail:'Bulk add child profiles by matching each row to a parent phone, email, or member ID.', cta:'Import children', mode:'Live import', modeClass:'live', fields:[
        {label:'CSV file', name:'childrenCsvFile', inputType:'file', accept:'.csv,text/csv,text/plain', required:true}
      ] },
      createEvent:{ title:'Create event', detail:'Create a Church Life event with optional tickets and public registration.', cta:'Create event', mode:'Live posting', modeClass:'live', fields:[
        {label:'Title', name:'title', placeholder:'Youth Night', required:true},
        {label:'Start date', name:'startDate', inputType:'date', value:isoTodayLocal, required:true},
        {label:'Start time', name:'startTime', inputType:'time', required:true},
        {label:'End date', name:'endDate', inputType:'date'},
        {label:'End time', name:'endTime', inputType:'time'},
        {label:'Venue', name:'venue', placeholder:'Church hall'},
        {label:'Poster URL', name:'posterUrl', inputType:'url', placeholder:'https://...'},
        {label:'Poster image file', name:'posterFile', inputType:'file', accept:'image/png,image/jpeg,image/webp'},
        {label:'Status', name:'status', type:'select', options:[{label:'Draft', value:'DRAFT'}, {label:'Published', value:'PUBLISHED'}]},
        {label:'Capacity', name:'capacity', inputType:'number', placeholder:'Optional'},
        {label:'Ticketed', name:'isTicketed', inputType:'checkbox', value:false},
        {label:'Ticket price', name:'price', placeholder:'R 0.00', inputmode:'decimal'},
        {label:'Seating mode', name:'seatingMode', type:'select', options:[{label:'General admission', value:'GENERAL'}, {label:'Assigned seating', value:'ASSIGNED'}]},
        {label:'Seat section', name:'seatingSectionName', placeholder:'General'},
        {label:'Seat rows', name:'seatingRows', inputType:'number', placeholder:'Rows'},
        {label:'Seats per row', name:'seatingSeatsPerRow', inputType:'number', placeholder:'Seats'},
        {label:'Auto assign seats', name:'seatingAutoAssign', inputType:'checkbox', value:true},
        {label:'Description', name:'description', type:'textarea', placeholder:'Event description'},
        {label:'Picture', name:'illo', type:'illo', kind:'event', autoFrom:'title'}
      ] },
      createChurchForm:{ title:'Create church form', detail:'Build a form connected to this church, then share it with members or visitors.', cta:'Save form', mode:'Live builder', modeClass:'live', fields:[
        {label:'Form ID', name:'formId', type:'hidden'},
        {label:'Template', name:'template', type:'select', options:[{label:'Event registration', value:'event-registration'}, {label:'Trip or camp registration', value:'trip-camp'}, {label:'Volunteer sign-up', value:'volunteer-signup'}, {label:'Visitor card', value:'visitor-card'}, {label:'Project pledge', value:'project-pledge'}, {label:'Custom form', value:'custom'}], required:true},
        {label:'Form title', name:'title', placeholder:'Youth camp registration', required:true},
        {label:'Connect to', name:'connectedTo', type:'select', options:[{label:'No connection', value:''}, {label:'Church Life event', value:'event'}, {label:'Fund or project', value:'project'}, {label:'Group', value:'group'}, {label:'People care', value:'care'}]},
        {label:'Payment mode', name:'paymentMode', type:'select', options:[{label:'No payment', value:'none'}, {label:'Full fee through Churpay', value:'full'}, {label:'Deposit first', value:'deposit'}, {label:'Proof of payment upload', value:'pop'}]},
        {label:'Fee amount', name:'feeAmount', placeholder:'R 650.00', inputmode:'decimal'},
        {label:'Deposit percent', name:'depositPercent', inputType:'number', placeholder:'50'},
        {label:'Closes on (optional)', name:'closesAt', inputType:'date'},
        {label:'Answers can be edited after submitting', name:'allowEdit', type:'select', options:[{label:'Yes, from the link in their receipt', value:'yes'}, {label:'No', value:'no'}]},
        {label:'Status', name:'status', type:'select', options:[{label:'Draft · not shared yet', value:'DRAFT'}, {label:'Published · link and QR live', value:'PUBLISHED'}, {label:'Paused · link stops taking answers', value:'PAUSED'}], value:'DRAFT'},
        {label:'Questions', name:'fields', type:'formFields'}
      ] },
      createOrganizerForm:{ title:'Create organizer form', detail:'Create a standalone event form request for a host that does not have a church workspace.', cta:'Request organizer access', mode:'Verification gated', modeClass:'live', fields:[
        {label:'Organizer name', name:'organizerName', placeholder:'Raising Giant Eagles', required:true},
        {label:'Event title', name:'title', placeholder:'Prophetic Camp 2026', required:true},
        {label:'Template', name:'template', type:'select', options:[{label:'Camp registration', value:'camp-registration'}, {label:'Conference registration', value:'conference-registration'}, {label:'Trip registration', value:'trip-registration'}, {label:'Workshop application', value:'workshop-application'}, {label:'Custom form', value:'custom'}], required:true},
        {label:'Contact phone', name:'contactPhone', placeholder:'071 000 0000', required:true},
        {label:'Payment mode', name:'paymentMode', type:'select', options:[{label:'No payment', value:'none'}, {label:'Full fee through Churpay', value:'full'}, {label:'Deposit first', value:'deposit'}, {label:'Proof of payment upload', value:'pop'}]},
        {label:'Fee amount', name:'feeAmount', placeholder:'R 650.00', inputmode:'decimal'},
        {label:'Deposit percent', name:'depositPercent', inputType:'number', placeholder:'50'},
        {label:'Bank account holder', name:'bankAccountHolder', placeholder:'Legal account holder for verification'},
        {label:'Notes', name:'notes', type:'textarea', placeholder:'Venue, age group, transport, refund policy, or documents needed'}
      ] },
      createGroup:{ title:'Create group', detail:'Create a connect group or ministry group.', cta:'Create group', mode:'Live posting', modeClass:'live', fields:[
        {label:'Group name', name:'name', placeholder:'Young Adults', required:true},
        {label:'Type', name:'groupType', type:'select', options:[{label:'Small group', value:'SMALL_GROUP'}, {label:'Ministry team', value:'MINISTRY_TEAM'}, {label:'Class', value:'CLASS'}, {label:'Prayer group', value:'PRAYER_GROUP'}]},
        {label:'Location', name:'defaultLocation', placeholder:'Home / church / online'},
        {label:'Meeting day', name:'meetingDayOfWeek', type:'select', options:[{label:'No weekly day', value:''},{label:'Sunday', value:'0'}, {label:'Monday', value:'1'}, {label:'Tuesday', value:'2'}, {label:'Wednesday', value:'3'}, {label:'Thursday', value:'4'}, {label:'Friday', value:'5'}, {label:'Saturday', value:'6'}]},
        {label:'Meeting time', name:'meetingStartTime', inputType:'time'},
        {label:'Duration minutes', name:'meetingDurationMinutes', inputType:'number', value:'90'},
        {label:'Description', name:'description', type:'textarea', placeholder:'Optional group notes'}
      ] },
      createProject:{ title:'Create project', detail:'Create a project your members can give to.', cta:'Publish project', mode:'Live posting', modeClass:'live', fields:[
        {label:'Project setup', type:'projectSetup'}
      ] },
      createJob:{ title:'Create church job', detail:'Publish a church job advert for members to view.', cta:'Create job', mode:'Live posting', modeClass:'live', fields:[
        {label:'Job title', name:'title', placeholder:'Youth coordinator', required:true},
        {label:'Employment type', name:'employmentType', type:'select', options:[{label:'Full-time', value:'FULL_TIME'}, {label:'Part-time', value:'PART_TIME'}, {label:'Contract', value:'CONTRACT'}, {label:'Internship', value:'INTERNSHIP'}, {label:'Volunteer', value:'VOLUNTEER'}]},
        {label:'Location', name:'location', placeholder:'South Africa'},
        {label:'Department', name:'department', placeholder:'Operations, youth, worship...'},
        {label:'Application email', name:'applicationEmail', inputType:'email', value:function(){ return live.profile && live.profile.email || ''; }},
        {label:'Application link', name:'applicationUrl', placeholder:'Optional https:// link'},
        {label:'Closing date', name:'expiresAt', inputType:'date'},
        {label:'Summary', name:'summary', type:'textarea', placeholder:'Short role summary'},
        {label:'Description', name:'description', type:'textarea', placeholder:'Full job description', required:true},
        {label:'Requirements', name:'requirements', type:'textarea', placeholder:'Optional requirements'}
      ] },
      saveChurchProfile:{ title:'Save church profile', detail:'Update the church profile members see.', cta:'Save church profile', mode:'Live posting', modeClass:'live', fields:[
        {label:'Church name', name:'name', value:function(){ return (live.church && live.church.name) || ''; }, required:true},
        {label:'Join code', name:'joinCode', value:function(){ return (live.church && live.church.joinCode) || ''; }},
        {label:'Logo URL', name:'logoUrl', placeholder:'https://example.com/church-logo.png', value:function(){ return (live.church && live.church.logoUrl) || ''; }},
        {label:'Upload logo image', name:'logoFile', inputType:'file', accept:'image/png,image/jpeg,image/webp'},
        {label:'Address line 1', name:'addressLine1', value:function(){ return (live.church && live.church.addressLine1) || ''; }},
        {label:'City', name:'city', value:function(){ return (live.church && live.church.city) || ''; }},
        {label:'Province', name:'province', value:function(){ return (live.church && live.church.province) || ''; }},
        {label:'Country', name:'country', value:function(){ return (live.church && live.church.country) || 'South Africa'; }},
        {label:'Weekly service times', type:'serviceSchedule'},
        {label:'Contact name', name:'contactName', value:function(){ return (live.church && live.church.contactName) || ''; }},
        {label:'Contact phone', name:'contactPhone', value:function(){ return (live.church && live.church.contactPhone) || ''; }},
        {label:'Contact email', name:'contactEmail', inputType:'email', value:function(){ return (live.church && live.church.contactEmail) || ''; }},
        {label:'Pastor full name', name:'pastorFullName', value:function(){ return (live.church && live.church.pastorFullName) || ''; }},
        {label:'Pastor phone', name:'pastorPhone', value:function(){ return (live.church && live.church.pastorPhone) || ''; }},
        {label:'Pastor email', name:'pastorEmail', inputType:'email', value:function(){ return (live.church && live.church.pastorEmail) || ''; }}
      ] },
      saveSection18aSettings:{ title:'Save Section 18A settings', detail:'Enable and update the church Section 18A compliance details.', cta:'Save 18A settings', mode:'Live posting', modeClass:'live', fields:[
        {label:'Enabled', name:'section18aEnabled', inputType:'checkbox', value:function(){ return live.section18aSettings.section18aEnabled === true; }},
        {label:'Legal name', name:'legalName', value:function(){ return live.section18aSettings.legalName || ''; }},
        {label:'PBO number', name:'pboNumber', value:function(){ return live.section18aSettings.pboNumber || ''; }},
        {label:'Tax reference', name:'taxReference', value:function(){ return live.section18aSettings.taxReference || ''; }},
        {label:'Receipt prefix', name:'receiptPrefix', value:function(){ return live.section18aSettings.receiptPrefix || ''; }},
        {label:'Signatory name', name:'signatoryName', value:function(){ return live.section18aSettings.signatoryName || ''; }},
        {label:'Signatory title', name:'signatoryTitle', value:function(){ return live.section18aSettings.signatoryTitle || ''; }},
        {label:'Registered address', name:'registeredAddress', type:'textarea', value:function(){ return live.section18aSettings.registeredAddress || ''; }},
        {label:'Notes', name:'notes', type:'textarea', value:function(){ return live.section18aSettings.notes || ''; }}
      ] },
      saveDeviceAccount:{ title:'Create kiosk or children access', detail:'Create a restricted username and PIN without a separate member account.', cta:'Create access', mode:'Live posting', modeClass:'live', fields:[
        {label:'Access type', name:'deviceMode', type:'select', options:[{label:'Church kiosk', value:'DOOR'}, {label:"Children's desk", value:'KIDS'}, {label:'Visitor desk', value:'VISITOR'}], required:true},
        {label:'Display name', name:'fullName', placeholder:'Main entrance kiosk', required:true},
        {label:'Username', name:'username', placeholder:'main.kiosk', required:true},
        {label:'PIN', name:'pin', inputType:'password', placeholder:'4-6 digits', required:true}
      ] },
      saveWhatsAppConsent:{ title:'Save WhatsApp consent', detail:'Update the signed-in admin WhatsApp messaging consent.', cta:'Save consent', mode:'Live posting', modeClass:'live', fields:[
        {label:'WhatsApp opt-in', name:'whatsappOptIn', inputType:'checkbox', value:true},
        {label:'Contact consent', name:'consentContact', inputType:'checkbox', value:true},
        {label:'Data consent', name:'consentData', inputType:'checkbox', value:true}
      ] },
      saveWhatsAppSettings:{ title:'Save WhatsApp settings', detail:'Enable or pause WhatsApp delivery and set the sender profile used by Church Life messaging.', cta:'Save WhatsApp settings', mode:'Live posting', modeClass:'live', fields:[
        {label:'Enabled', name:'enabled', inputType:'checkbox', value:function(){ return live.whatsappSettings && live.whatsappSettings.settings && live.whatsappSettings.settings.enabled === true; }},
        {label:'Provider', name:'provider', type:'select', options:[{label:'Log only', value:'LOG'}, {label:'WhatsApp Cloud', value:'WHATSAPP_CLOUD'}, {label:'Twilio', value:'TWILIO'}]},
        {label:'Sender name', name:'senderName', value:function(){ return live.whatsappSettings && live.whatsappSettings.settings && live.whatsappSettings.settings.senderName || ''; }},
        {label:'Fallback to in-app', name:'fallbackToInApp', inputType:'checkbox', value:function(){ var s=live.whatsappSettings && live.whatsappSettings.settings || {}; return s.fallbackToInApp !== false; }}
      ] },
      saveWhatsAppTemplate:{ title:'Save WhatsApp template', detail:'Create or update a provider template mapping for WhatsApp delivery.', cta:'Save template', mode:'Live posting', modeClass:'live', fields:[
        {label:'Template key', name:'templateKey', placeholder:'PICKUP_READY, BROADCAST_NOTICE...', required:true},
        {label:'Provider template name', name:'providerTemplateName', placeholder:'approved_provider_template', required:true},
        {label:'Locale', name:'locale', value:'en_ZA', required:true},
        {label:'Status', name:'status', type:'select', options:[{label:'Pending', value:'PENDING'}, {label:'Approved', value:'APPROVED'}, {label:'Rejected', value:'REJECTED'}, {label:'Paused', value:'PAUSED'}]},
        {label:'Required fields', name:'requiredFields', placeholder:'name, service, pickupCode'},
        {label:'Active', name:'active', inputType:'checkbox', value:true}
      ] },
      requestSubscription:{ title:'Pay by card', detail:'Opens the Paystack checkout for the plan you choose. It renews by itself and you can cancel any time.', cta:'Open checkout', mode:'Live posting', modeClass:'live', fields:[
        {label:'Plan', name:'planCode', type:'select', options:[{label:'Church+ monthly', value:'CHURCH_PLUS_MONTHLY'}, {label:'Church+ annual', value:'CHURCH_PLUS_ANNUAL'}, {label:'Growth monthly', value:'GROWTH_MONTHLY'}, {label:'Growth annual', value:'GROWTH_ANNUAL'}], required:true}
      ] },
      buyMessages:{ title:'Buy extra messages', detail:'Extra WhatsApp and SMS messages for when this month\'s plan messages run out. They are used only after the plan\'s messages, and they never expire. A WhatsApp uses one message; an SMS uses four (it costs about four times as much), and an SMS only goes when WhatsApp cannot reach the person. Card: added as soon as Paystack confirms. EFT: you get an invoice, and the messages are added when Churpay confirms the money arrived.', cta:'Buy messages', mode:'Live posting', modeClass:'live', fields:[
        {label:'Pack', name:'packCode', type:'select', value:'MESSAGES_100', options:function(){ var packs = arrayOf(live.messagePacks && live.messagePacks.packs); return packs.length ? packs.map(function(p){ return { label:p.label + ' · ' + p.priceLabel, value:p.code }; }) : [{label:'100 extra messages · R69', value:'MESSAGES_100'}, {label:'500 extra messages · R299', value:'MESSAGES_500'}]; }, required:true},
        // the card already on the Churpay subscription comes first, so nobody types a card again (founder 2026-09-27)
        {label:'Pay', name:'method', type:'select', value:function(){ return live.messagePacks && live.messagePacks.savedCard ? 'SAVED' : 'CARD'; }, options:function(){ var c = live.messagePacks && live.messagePacks.savedCard; return (c ? [{label:'With ' + c.brand + ' ending ' + c.last4 + ' (your subscription card)', value:'SAVED'}] : []).concat([{label:(c ? 'With another card' : 'By card now') + ' (Paystack)', value:'CARD'}, {label:'By EFT (get an invoice)', value:'EFT'}]); }, required:true}
      ] },
      requestSubscriptionInvoice:{ title:'Get an invoice', detail:'For churches that pay by EFT. You get a PDF invoice with Churpay\'s bank details; use the invoice number as the payment reference. The plan is extended when Churpay confirms the money arrived, usually within one working day.', cta:'Create the invoice', mode:'Live posting', modeClass:'live', fields:[
        {label:'Plan', name:'planCode', type:'select', value:function(){ var s = live.subscription && (live.subscription.subscription || live.subscription) || {}; return String(s.planCode || 'GROWTH_MONTHLY'); }, options:[{label:'Growth monthly · R499', value:'GROWTH_MONTHLY'}, {label:'Growth annual · R4 999', value:'GROWTH_ANNUAL'}, {label:'Church+ monthly · R1 499', value:'CHURCH_PLUS_MONTHLY'}, {label:'Church+ annual · R14 999', value:'CHURCH_PLUS_ANNUAL'}], required:true}
      ] },
      cancelSubscription:{ title:'Cancel Church+', detail:'Cancel the live Church+ renewal for this church.', cta:'Cancel subscription', mode:'Live posting', modeClass:'live', fields:[
        {label:'Confirmation', name:'confirm', type:'select', options:[{label:'Cancel the subscription', value:'yes'}, {label:'Do not cancel', value:'no'}], required:true}
      ] },
      updateMyAccount:{ title:'Your account', detail:'Your name, phone and email, and a new password if you want one.', cta:'Update my account', mode:'Live posting', modeClass:'live', fields:[
        {label:'Full name', name:'fullName', value:function(){ return live.profile && live.profile.fullName || ''; }, required:true},
        {label:'Phone', name:'phone', value:function(){ return live.profile && live.profile.phone || ''; }, placeholder:'0710000000'},
        {label:'Email', name:'email', inputType:'email', value:function(){ return live.profile && live.profile.email || ''; }, required:true},
        {label:'New password (optional)', name:'password', inputType:'password', value:'', placeholder:'Leave blank to keep the current one'},
        {label:'Confirm new password', name:'passwordConfirm', inputType:'password', value:'', placeholder:'Repeat the new password'}
      ] },
      saveAccountantAccess:{ title:'Save accountant access', detail:'Choose which finance areas accountant users may access.', cta:'Save access', mode:'Live posting', modeClass:'live', fields:[
        {label:'Allowed tabs', name:'accountantTabs', value:accountantAccessValue, placeholder:'dashboard,transactions,statements,funds,members', required:true}
      ] },
      saveGivingSettings:{ title:'Giving options', detail:'What members see when they give: quick amounts, guest giving and the anonymous option.', cta:'Save giving options', mode:'Live posting', modeClass:'live', fields:[
        {label:'Quick amounts (rand, comma separated)', name:'quickAmounts', value:function(){ return arrayOf(live.portalSettings && live.portalSettings.quickAmounts).join(',') || '50,100,200,500'; }, placeholder:'50,100,200,500', required:true},
        {label:'Guest giving (give without signing in)', name:'guestGiving', inputType:'checkbox', value:function(){ return !(live.portalSettings && live.portalSettings.guestGiving === false); }},
        {label:'Anonymous option on the Give screen', name:'anonymousGiving', inputType:'checkbox', value:function(){ return !(live.portalSettings && live.portalSettings.anonymousGiving === false); }}
      ] },
      saveBranding:{ title:'Edit branding', detail:'The illustration palette and the login shortcuts members see in the app.', cta:'Save branding', mode:'Live posting', modeClass:'live', fields:[
        {label:'Illustration palette', name:'illustrationPalette', type:'select', options:[{label:'Soweto sunset', value:'soweto-sunset'}, {label:'Highveld', value:'highveld'}, {label:'Jozi market', value:'jozi-market'}, {label:'Black and white', value:'black-white'}], value:function(){ return (live.portalSettings && live.portalSettings.illustrationPalette) || 'soweto-sunset'; }, required:true},
        {label:'Login shortcuts (comma separated: give, scan, apologies, checkin, prayer, events)', name:'loginShortcuts', value:function(){ return arrayOf(live.portalSettings && live.portalSettings.loginShortcuts).join(',') || 'give,scan,apologies,checkin,prayer'; }, placeholder:'give,scan,apologies,checkin,prayer', required:true}
      ] },
      saveKioskLanguage:{ title:'Kiosk language', detail:'The language your door and kids tablets show. The tablets change the next time they load; members still choose their own language in the app.', cta:'Save kiosk language', mode:'Live posting', modeClass:'live', fields:[
        {label:'Kiosk language', name:'kioskLanguage', type:'select', options:[{label:'English', value:'en'}, {label:'isiZulu', value:'zu'}, {label:'Sesotho', value:'st'}], value:function(){ return (live.portalSettings && live.portalSettings.kioskLanguage) || 'en'; }}
      ] },
      createNetwork:{ title:'Start a network', detail:'Your church becomes head office. Invite assemblies by their join code; each one accepts before head office sees anything, and only its totals are shared (giving, members, last Sunday), never member details. Set a levy to 0% if you do not use one.', cta:'Start the network', mode:'Live posting', modeClass:'live', when:function(){ return !(live.networks && live.networks.headOf); }, fields:[
        {label:'Network name', name:'name', placeholder:'e.g. Grace Fellowship of Churches', required:true},
        {label:'Levy (% a month)', name:'levyPct', placeholder:'0', inputmode:'decimal', value:'0'},
        {label:'Levy is worked out from', name:'levyBasis', type:'select', options:[{label:'Tithes and offerings', value:'TITHES_OFFERINGS'}, {label:'All giving', value:'ALL_GIVING'}], value:'TITHES_OFFERINGS'}
      ] },
      editNetwork:{ when:function(){ return !!(live.networks && live.networks.headOf); }, title:'Network settings', detail:'Change the name or the levy. New levies use the new rate; levies already worked out keep theirs until you work them out again.', cta:'Save settings', mode:'Live posting', modeClass:'live', fields:[
        {label:'Network name', name:'name', value:function(){ return live.networks && live.networks.headOf && live.networks.headOf.name || ''; }, required:true},
        {label:'Levy (% a month)', name:'levyPct', inputmode:'decimal', value:function(){ return String(live.networks && live.networks.headOf ? live.networks.headOf.levyPct : 0); }},
        {label:'Levy is worked out from', name:'levyBasis', type:'select', options:[{label:'Tithes and offerings', value:'TITHES_OFFERINGS'}, {label:'All giving', value:'ALL_GIVING'}], value:function(){ return live.networks && live.networks.headOf ? live.networks.headOf.levyBasis : 'TITHES_OFFERINGS'; }}
      ] },
      inviteAssembly:{ when:function(){ return !!(live.networks && live.networks.headOf); }, title:'Invite an assembly', detail:'Ask the assembly for the join code on its Church profile. Its admins get an email and accept or decline in their portal.', cta:'Send the invitation', mode:'Live posting', modeClass:'live', fields:[
        {label:'Join code', name:'joinCode', placeholder:'e.g. GFC-00002', required:true}
      ] },
      generateLevies:{ when:function(){ return !!(live.networks && live.networks.headOf && Number(live.networks.headOf.levyPct) > 0); }, title:'Work out levies', detail:'Works out each assembly\'s levy for the month from its giving in Churpay. Levies already marked paid or waived are not changed.', cta:'Work out levies', mode:'Live posting', modeClass:'live', fields:[
        {label:'Month', name:'month', inputType:'month', value:function(){ return new Date().toISOString().slice(0, 7); }, required:true}
      ] },
      sendLevyStatements:{ when:function(){ return !!(live.networks && live.networks.headOf && Number(live.networks.headOf.levyPct) > 0); }, title:'Email levy statements', detail:'Emails each assembly that still owes its statement for the month: what it received, the rate and what is due.', cta:'Email statements', mode:'Live posting', modeClass:'live', fields:[
        {label:'Month', name:'month', inputType:'month', value:function(){ return new Date().toISOString().slice(0, 7); }, required:true}
      ] },
      connectBranchBank:{ title:'Branch bank account', detail:'For a branch that banks separately. Gifts to this branch then settle into this account; payouts and reconciliation show per branch. Paystack checks the account, and the account holder must be the church (not a person). Other branches keep the church account.', cta:'Connect the account', mode:'Live posting', modeClass:'live', fields:[
        {label:'Branch', name:'campusId', type:'hidden', required:true},
        {label:'Bank', name:'bankCode', type:'select', options:function(){ return [{label:'Choose the bank', value:''}].concat(arrayOf(live.paystackBanks).map(function(b){ return { label:b.name, value:b.code }; })); }, required:true},
        {label:'Account type', name:'accountType', type:'select', options:[{label:'Current / cheque', value:'current'}, {label:'Savings', value:'savings'}], value:'current'},
        {label:'Account number', name:'accountNumber', placeholder:'Branch account number', inputmode:'numeric', required:true},
        {label:'Account holder', name:'accountName', value:function(){ return live.church && live.church.name || ''; }, required:true},
        {label:'Church registration number (NPO or company)', name:'documentNumber', placeholder:'e.g. 123-456 NPO or 2015/123456/08', required:true}
      ] },
      setStaffBranches:{ title:'Branch access', detail:'Pick the branches this person works in. They then see and act on those branches only: their people, services, giving, spending and cash counts. Pick none to give them the whole church again. Payroll and the church bank account stay with admins who are not limited.', cta:'Save branch access', mode:'Live posting', modeClass:'live', fields:[
        {label:'Person', name:'memberId', type:'hidden', required:true},
        {label:'Branches', name:'campusIds', type:'branchPicker'}
      ] },
      saveCampus:{ title:'Add campus', detail:'A campus is a second site with its own services and check-in.', cta:'Save campus', mode:'Live posting', modeClass:'live', fields:[
        {label:'Campus id', name:'campusId', type:'hidden'},
        {label:'Campus name', name:'name', placeholder:'e.g. Soweto campus', required:true},
        {label:'Code', name:'code', placeholder:'SOWETO'},
        {label:'Status', name:'status', type:'select', options:[{label:'Active', value:'ACTIVE'}, {label:'Inactive', value:'INACTIVE'}], value:'ACTIVE'},
        {label:'Main branch (money without a branch counts here)', name:'isMain', inputType:'checkbox', value:false}
      ] },
      exportTransactions:{ title:'Export transactions', detail:'Download live finance transaction rows as CSV.', cta:'Download transactions', mode:'Live export', modeClass:'live', fields:[
        {label:'Scope', name:'scope', type:'select', options:[{label:'Current live export', value:'current'}]}
      ] },
      exportMembers:{ title:'Export people', detail:'Download the current people list as CSV.', cta:'Download people CSV', mode:'Live export', modeClass:'live', fields:[
        {label:'People', name:'profileType', type:'select', options:[{label:'All people', value:'ALL'}, {label:'Members', value:'MEMBER'}, {label:'Visitors', value:'VISITOR'}], required:true}
      ] },
      importMembersPreview:{ title:'Preview member import', detail:'Upload your members as an Excel (.xlsx) or CSV file and see what will be created, updated or skipped before anything is saved. A full name column, or separate first name and surname columns, is needed; phone, email, date of birth and address are picked up by their column names.', cta:'Preview import', mode:'Live import', modeClass:'live', fields:[
        {label:'Duplicate handling', name:'duplicateMode', type:'select', options:[{label:'Update matching people', value:'UPDATE'}, {label:'Skip matching people', value:'SKIP'}, {label:'Create only', value:'CREATE_ONLY'}], required:true},
        {label:'Sheet name', name:'sheetName', placeholder:'Optional spreadsheet sheet name'},
        {label:'Member file', name:'memberImportFile', inputType:'file', accept:'.csv,.xlsx,text/csv,application/vnd.openxmlformats-officedocument.spreadsheetml.sheet', required:true}
      ] },
      importMembersExecute:{ title:'Import members', detail:'Run the live member import using Churpay’s parser and duplicate handling.', cta:'Import members', mode:'Live posting', modeClass:'live', fields:[
        {label:'Duplicate handling', name:'duplicateMode', type:'select', options:[{label:'Update matching people', value:'UPDATE'}, {label:'Skip matching people', value:'SKIP'}, {label:'Create only', value:'CREATE_ONLY'}], required:true},
        {label:'Sheet name', name:'sheetName', placeholder:'Optional spreadsheet sheet name'},
        {label:'Member file', name:'memberImportFile', inputType:'file', accept:'.csv,.xlsx,text/csv,application/vnd.openxmlformats-officedocument.spreadsheetml.sheet', required:true}
      ] },
      exportPayrollTaxCsv:{ title:'Export payroll tax certificates', detail:'Download payroll tax certificate CSV for a selected tax year.', cta:'Download CSV', mode:'Live export', modeClass:'live', fields:[
        {label:'Tax year', name:'taxYear', inputType:'number', value:function(){ return String(new Date().getFullYear()); }, required:true}
      ] },
      generatePayrollTaxCertificates:{ title:'Generate payroll tax certificates', detail:'Build IRP5/IT3(a) certificate drafts from paid payroll runs for a SARS tax year.', cta:'Generate certificates', fields:[
        {label:'Tax year', name:'taxYear', inputType:'number', value:function(){ return String(new Date().getFullYear()); }, required:true}
      ] },
      editService:{ title:'Edit service', detail:'Update an existing Church Life service.', cta:'Save service', mode:'Live posting', modeClass:'live', fields:[
        hiddenField('serviceId',''),
        {label:'Service name', name:'serviceName', placeholder:'Sunday Main Service', required:true},
        {label:'Service date', name:'serviceDate', inputType:'date', value:isoTodayLocal, required:true},
        {label:'Start time', name:'startsAtTime', inputType:'time'},
        {label:'End time', name:'endsAtTime', inputType:'time'},
        {label:'Location', name:'location', placeholder:'Main auditorium'},
        {label:'Notes', name:'notes', type:'textarea', placeholder:'Optional service note'},
        {label:'Published', name:'published', inputType:'checkbox', value:true},
        {label:'Picture', name:'illo', type:'illo', kind:'service', autoFrom:'serviceName'}
      ] },
      editEvent:{ title:'Edit event', detail:'Update event details, tickets, capacity, and publish status.', cta:'Save event', mode:'Live posting', modeClass:'live', fields:[
        hiddenField('eventId',''),
        {label:'Title', name:'title', placeholder:'Event title', required:true},
        {label:'Start date', name:'startDate', inputType:'date', value:isoTodayLocal, required:true},
        {label:'Start time', name:'startTime', inputType:'time', required:true},
        {label:'End date', name:'endDate', inputType:'date'},
        {label:'End time', name:'endTime', inputType:'time'},
        {label:'Venue', name:'venue', placeholder:'Venue'},
        {label:'Poster URL', name:'posterUrl', inputType:'url', placeholder:'https://...'},
        {label:'Poster image file', name:'posterFile', inputType:'file', accept:'image/png,image/jpeg,image/webp'},
        {label:'Status', name:'status', type:'select', options:[{label:'Draft', value:'DRAFT'}, {label:'Published', value:'PUBLISHED'}, {label:'Cancelled', value:'CANCELLED'}]},
        {label:'Capacity', name:'capacity', inputType:'number', placeholder:'Optional'},
        {label:'Ticketed', name:'isTicketed', inputType:'checkbox', value:false},
        {label:'Ticket price', name:'price', placeholder:'R 0.00', inputmode:'decimal'},
        {label:'Seating mode', name:'seatingMode', type:'select', options:[{label:'General admission', value:'GENERAL'}, {label:'Assigned seating', value:'ASSIGNED'}]},
        {label:'Seat section', name:'seatingSectionName', placeholder:'General'},
        {label:'Seat rows', name:'seatingRows', inputType:'number', placeholder:'Rows'},
        {label:'Seats per row', name:'seatingSeatsPerRow', inputType:'number', placeholder:'Seats'},
        {label:'Auto assign seats', name:'seatingAutoAssign', inputType:'checkbox', value:true},
        {label:'Description', name:'description', type:'textarea', placeholder:'Event description'},
        {label:'Picture', name:'illo', type:'illo', kind:'event', autoFrom:'title'}
      ] },
      editProject:{ title:'Edit project', detail:'Update a project that is not already approved or archived.', cta:'Save project', mode:'Live posting', modeClass:'live', fields:[
        hiddenField('projectId',''),
        {label:'Project setup', type:'projectSetup'}
      ] },
      editJob:{ title:'Edit church job', detail:'Update a job advert and send it back to draft for review.', cta:'Save job', mode:'Live posting', modeClass:'live', fields:[
        hiddenField('jobId',''),
        {label:'Job title', name:'title', placeholder:'Youth coordinator', required:true},
        {label:'Employment type', name:'employmentType', type:'select', options:[{label:'Full-time', value:'FULL_TIME'}, {label:'Part-time', value:'PART_TIME'}, {label:'Contract', value:'CONTRACT'}, {label:'Internship', value:'INTERNSHIP'}, {label:'Volunteer', value:'VOLUNTEER'}]},
        {label:'Location', name:'location', placeholder:'South Africa'},
        {label:'Department', name:'department', placeholder:'Operations, youth, worship...'},
        {label:'Application email', name:'applicationEmail', inputType:'email', value:function(){ return live.profile && live.profile.email || ''; }},
        {label:'Application link', name:'applicationUrl', placeholder:'Optional https:// link'},
        {label:'Closing date', name:'expiresAt', inputType:'date'},
        {label:'Summary', name:'summary', type:'textarea', placeholder:'Short role summary'},
        {label:'Description', name:'description', type:'textarea', placeholder:'Full job description', required:true},
        {label:'Requirements', name:'requirements', type:'textarea', placeholder:'Optional requirements'}
      ] },
      replyPrayer:{ title:'Reply to prayer request', detail:'Send a pastoral reply and optionally close the prayer request.', cta:'Send reply', mode:'Live posting', modeClass:'live', fields:[
        hiddenField('requestId',''),
        {label:'Status after reply', name:'status', type:'select', options:[{label:'In progress', value:'IN_PROGRESS'}, {label:'Closed', value:'CLOSED'}], required:true},
        {label:'Message', name:'message', type:'textarea', placeholder:'Write the pastoral reply', required:true}
      ] },
      updatePrayer:{ title:'Update prayer request', detail:'Assign or change the status of a prayer request.', cta:'Update request', mode:'Live posting', modeClass:'live', fields:[
        hiddenField('requestId',''),
        {label:'Status', name:'status', type:'select', options:[{label:'New', value:'NEW'}, {label:'Assigned', value:'ASSIGNED'}, {label:'In progress', value:'IN_PROGRESS'}, {label:'Closed', value:'CLOSED'}], required:true},
        {label:'Team', name:'assignedTeam', type:'select', options:[{label:'No team', value:''}, {label:'Pastoral', value:'PASTORAL'}, {label:'Prayer', value:'PRAYER'}, {label:'Care', value:'CARE'}]},
        {label:'Visibility', name:'visibility', type:'select', options:[{label:'Private', value:'PRIVATE'}, {label:'Prayer team', value:'PRAYER_TEAM'}, {label:'Pastoral only', value:'PASTORAL_ONLY'}]}
      ] },
      editGroup:{ title:'Edit group', detail:'Update a connect group or ministry group.', cta:'Save group', mode:'Live posting', modeClass:'live', fields:[
        hiddenField('groupId',''),
        {label:'Group name', name:'name', placeholder:'Young Adults', required:true},
        {label:'Type', name:'groupType', type:'select', options:[{label:'Small group', value:'SMALL_GROUP'}, {label:'Ministry team', value:'MINISTRY_TEAM'}, {label:'Class', value:'CLASS'}, {label:'Prayer group', value:'PRAYER_GROUP'}]},
        {label:'Location', name:'defaultLocation', placeholder:'Home / church / online'},
        {label:'Meeting day', name:'meetingDayOfWeek', type:'select', options:[{label:'No weekly day', value:''},{label:'Sunday', value:'0'}, {label:'Monday', value:'1'}, {label:'Tuesday', value:'2'}, {label:'Wednesday', value:'3'}, {label:'Thursday', value:'4'}, {label:'Friday', value:'5'}, {label:'Saturday', value:'6'}]},
        {label:'Meeting time', name:'meetingStartTime', inputType:'time'},
        {label:'Duration minutes', name:'meetingDurationMinutes', inputType:'number', value:'90'},
        {label:'Active', name:'active', inputType:'checkbox', value:true},
        {label:'Description', name:'description', type:'textarea', placeholder:'Optional group notes'}
      ] },
      addGroupMember:{ title:'Add group member', detail:'Safely append one member to the selected group without replacing existing members.', cta:'Add member', mode:'Live posting', modeClass:'live', fields:[
        {label:'Group', name:'groupId', type:'select', options:groupSelectOptions, required:true},
        {label:'Member', name:'memberPk', type:'select', options:memberSelectOptions, required:true},
        {label:'Group role', name:'memberRole', type:'select', options:[{label:'Member', value:'MEMBER'}, {label:'Leader', value:'LEADER'}, {label:'Deputy', value:'DEPUTY'}, {label:'Coach', value:'COACH'}]},
        {label:'Joined on', name:'joinedOn', inputType:'date', value:isoTodayLocal},
        {label:'Notes', name:'notes', placeholder:'Optional group note'}
      ] },
      createGroupMeeting:{ title:'Create group meeting', detail:'Create a group meeting and linked service record when appropriate.', cta:'Create meeting', mode:'Live posting', modeClass:'live', fields:[
        {label:'Group', name:'groupId', type:'select', options:groupSelectOptions, required:true},
        {label:'Meeting date', name:'meetingDate', inputType:'date', value:isoTodayLocal, required:true},
        {label:'Start time', name:'startsAtTime', inputType:'time'},
        {label:'End time', name:'endsAtTime', inputType:'time'},
        {label:'Location', name:'location', placeholder:'Meeting location'},
        {label:'Status', name:'status', type:'select', options:[{label:'Scheduled', value:'SCHEDULED'}, {label:'Completed', value:'COMPLETED'}, {label:'Cancelled', value:'CANCELLED'}]},
        {label:'Notes', name:'notes', type:'textarea', placeholder:'Optional meeting notes'}
      ] },
      createVolunteerTeam:{ title:'Create volunteer team', detail:'Create a ministry team and its first role.', cta:'Create team', mode:'Live posting', modeClass:'live', fields:[
        {label:'Team name', name:'name', placeholder:'Welcome Team', required:true},
        {label:'Code', name:'code', placeholder:'WELCOME'},
        {label:'Description', name:'description', type:'textarea', placeholder:'What this team carries'},
        {label:'First role name', name:'roleName', placeholder:'Volunteer', value:'Volunteer', required:true},
        {label:'Default term months', name:'defaultTermMonths', inputType:'number', value:'12', required:true},
        {label:'Active', name:'active', inputType:'checkbox', value:true}
      ] },
      editMinistry:{ title:'Edit volunteer team', detail:'Update a ministry team name, code, description, and status.', cta:'Save team', mode:'Live posting', modeClass:'live', fields:[
        hiddenField('ministryId',''),
        {label:'Team name', name:'name', placeholder:'Welcome Team', required:true},
        {label:'Code', name:'code', placeholder:'WELCOME'},
        {label:'Description', name:'description', type:'textarea', placeholder:'What this team carries'},
        {label:'Active', name:'active', inputType:'checkbox', value:true}
      ] },
      assignVolunteer:{ title:'Assign volunteer', detail:'Assign a member to a ministry role term.', cta:'Assign volunteer', mode:'Live posting', modeClass:'live', fields:[
        {label:'Member', name:'memberPk', type:'select', options:memberSelectOptions, required:true},
        {label:'Role', name:'ministryRoleId', type:'select', options:ministryRoleSelectOptions, required:true},
        {label:'Role type', name:'roleType', type:'select', options:[{label:'Member', value:'MEMBER'}, {label:'Leader', value:'LEADER'}, {label:'Deputy', value:'DEPUTY'}]},
        {label:'Start date', name:'startDate', inputType:'date', value:isoTodayLocal, required:true},
        {label:'Term months', name:'termLengthMonths', inputType:'number', value:'12', required:true},
        {label:'Training completed', name:'trainingCompleted', inputType:'checkbox', value:false},
        {label:'Notes', name:'performanceNotes', type:'textarea', placeholder:'Optional review note'}
      ] },
      endVolunteerTerm:{ title:'End volunteer term', detail:'End an active volunteer term with a saved reason.', cta:'End term', mode:'Live posting', modeClass:'live', fields:[
        hiddenField('termId',''),
        {label:'End date', name:'endDate', inputType:'date', value:isoTodayLocal, required:true},
        {label:'End reason', name:'endReason', type:'select', options:[{label:'Completed', value:'COMPLETED'}, {label:'Stepped down', value:'STEPPED_DOWN'}, {label:'Promoted', value:'PROMOTED'}, {label:'Paused', value:'PAUSED'}, {label:'Other', value:'OTHER'}], required:true},
        {label:'Notes', name:'performanceNotes', type:'textarea', placeholder:'Optional note'}
      ] },
      createSchedule:{ title:'Create volunteer schedule', detail:'Create a ministry service schedule.', cta:'Create schedule', mode:'Live posting', modeClass:'live', fields:[
        {label:'Team', name:'ministryId', type:'select', options:ministrySelectOptions, required:true},
        {label:'Service', name:'serviceId', type:'select', options:serviceSelectOptions},
        {label:'Schedule date', name:'scheduleDate', inputType:'date', value:isoTodayLocal, required:true},
        {label:'Title', name:'title', placeholder:'Sunday welcome team'},
        {label:'Status', name:'status', type:'select', options:[{label:'Draft', value:'DRAFT'}, {label:'Published', value:'PUBLISHED'}, {label:'Completed', value:'COMPLETED'}]},
        {label:'Notes', name:'notes', type:'textarea', placeholder:'Optional schedule notes'}
      ] },
      assignSchedule:{ title:'Assign schedule volunteer', detail:'Assign a member to a volunteer schedule.', cta:'Assign schedule', mode:'Live posting', modeClass:'live', fields:[
        {label:'Schedule', name:'scheduleId', type:'select', options:scheduleSelectOptions, required:true},
        {label:'Member', name:'memberPk', type:'select', options:memberSelectOptions, required:true},
        {label:'Role', name:'ministryRoleId', type:'select', options:function(){ return scheduleRoleSelectOptions(''); }},
        {label:'Status', name:'status', type:'select', options:[{label:'Assigned', value:'ASSIGNED'}, {label:'Confirmed', value:'CONFIRMED'}, {label:'Served', value:'SERVED'}, {label:'Declined', value:'DECLINED'}, {label:'No show', value:'NO_SHOW'}]},
        {label:'Notes', name:'notes', placeholder:'Optional assignment note'}
      ] },
      settings:{ title:'Portal settings', detail:'Review church settings and setup status.', cta:'Close', mode:'Live read', modeClass:'live', fields:[
        {label:'Area', name:'area', type:'select', options:['Church profile','Payments','Permissions','Theme','Growth']}
      ] },
      notifications:{ title:'Notifications', detail:'Refresh alerts and dashboard signals.', cta:'Refresh alerts', mode:'Live data', modeClass:'live', fields:[
        {label:'View', name:'view', type:'select', options:['All alerts','Finance','People','Admin']}
      ] },
      filters:{ title:'Filters', detail:'Narrow the current workspace without adding more tabs.', cta:'Apply filters', mode:'Live view', modeClass:'live', fields:[
        {label:'Search term', name:'search', placeholder:'Name, amount, service, group...'},
        {label:'Status', name:'status', type:'select', options:['Any status','Live','Pending','Needs review','Completed']},
        {label:'Date range', name:'dateRange', type:'select', options:['Today','This week','This month','This quarter','Custom']}
      ] }
    };
    var betaPanelActions = {
      home:{ title:'Review dashboard item', detail:'Use search or refresh to inspect the current data.', cta:'Close' },
      giving:{ title:'Review finance row', detail:'Use the finance subtabs for payroll, bank imports, payouts, and certificates.', cta:'Close' },
      people:{ title:'Review person', detail:'Open the profile actions to update this person.', cta:'Close' },
      life:{ title:'Review church life item', detail:'Open the related action to manage this service, group, event, or care item.', cta:'Close' },
      forms:{ title:'Review form', detail:'Use Forms to collect registrations, consent, trip details, and payment proof.', cta:'Close' },
      admin:{ title:'Review admin item', detail:'Use the admin actions to manage setup and settings.', cta:'Close' }
    };
    // Static dashboard blocks appear ONLY on each tab's landing key; every other subtab shows just its generated page (no repeated tiles).
    var sectionBlockMap = {
      giving:[['overview'], ['overview']],
      people:[['members'], ['members']],
      life:[['attendance'], ['attendance']],
      forms:[['overview'], ['overview']],
      admin:[['church-profile'], ['church-profile']]
    };
    var sectionPageDetails = {
      giving:{
        overview:{ title:'Finance overview', detail:'Live totals, trends, giving methods, and month checks stay together here.' },
        transactions:{ title:'Transactions', detail:'Live giving transactions, recent rows, and cash approvals that need finance review.', render:renderGivingPage, actions:['recordGiving','recordOtherIncome','exportTransactions'] },
        expenses:{ title:'Expenses', detail:'Live expenses, approvals, and audit logs from Finance.', render:renderExpensesPage, actions:['recordExpense'] },
        assets:{ title:'Assets', detail:'Track chairs, sound equipment, instruments, furniture, laptops, vehicles, and other church-owned items.', render:renderAssetsPage, actions:['registerAsset'] },
        liabilities:{ title:'Liabilities', detail:'Track loans, unpaid bills, payroll obligations, deposits held, and supplier balances.', render:renderLiabilitiesPage, actions:['registerLiability'] },
        payroll:{ title:'Payroll', detail:'Live employees, pay runs, approvals, paid runs, EMP201, bank batches, payslips, and payroll tax exports.', render:renderPayrollPage, actions:['savePayrollEmployee','createPayrollRun','approvePayroll','markPayrollPaid','generateEmp201','exportPayrollBankBatch','generatePayrollTaxCertificates','exportPayrollTaxCsv'] },
        'bank-imports':{ title:'Bank statements', detail:'Bank statement imports: totals, load CSV or PDF, review and reconcile against the register.', render:renderStatementsPage, actions:['viewStatement','importStatement','loadStatement','exportStatement','statementPdf','statementPrint'] },
        reports:{ title:'Reports', detail:'Board and accountant reporting with finance pack, cashbook, trial balance, fund balances, ledger lines, reconciliation, and exports.', render:renderFinanceReportsPage, action:'annualSummary' },
        payouts:{ title:'Payouts', detail:'Live payout rows and next payout estimate from Finance.', render:renderPayoutsPage },
        '18a':{ title:'18A certificates', detail:'Live Section 18A donors, issue controls, IT3(d) draft export, settings, and payroll tax exports.', render:renderSection18aPage, actions:['certs','updateIt3dDonor','exportIt3d','exportIt3dBrs','saveSection18aSettings','exportPayrollTaxCsv'] },
        pledges:{ title:'Pledges', detail:'Track donor commitments, received giving, remaining balances, and fulfilment.', render:renderPledgesPage, action:'recordPledge' },
        'cash-giving':{ title:'Cash giving', detail:'Live cash giving rows, cash confirmations, deposit creation, and deposit reconciliation.', render:renderCashGivingPage, actions:['confirmCashGivings','rejectCashGivings','cashDeposit'] },
        budget:{ title:'Budget', detail:'Board-ready income, expenditure, reserves, assumptions, approval and live variance reporting.', render:renderBudgetPage, actions:['budgetDocument','saveBudget'] },
        funds:{ title:'Funds', detail:'Live funds, QR generation, giving links, and campaign readiness.', render:renderFundsPage, actions:['createFund','generateQr'] },
        recurring:{ title:'Recurring', detail:'Live recurring giving rows and cancellation controls.', render:renderRecurringPage, action:'startRecurring' }
      },
      people:{
        migration:{title:'Migration',detail:'Preview, resume, reconcile and undo imports.',render:function(card){(window.ChurpaySunsetMigration||window.ChurpayMigrations).render(card,{request:apiRequest});}},
        members:{ title:'Members', detail:'Add members, import a CSV, or edit any profile.', render:renderMembersPage, actions:['addMember','editMemberProfile','exportMembers','importMembersPreview','importMembersExecute'] },
        visitors:{ title:'Visitors', detail:'Review visitors, capture their details, and mark returning visitors as members.', render:renderVisitorsPage, actions:['editMemberProfile','exportMembers'] },
        'follow-ups':{ title:'Follow-ups', detail:'Live visitor/member follow-ups plus auto follow-up generation.', render:renderFollowupsPage, actions:['createFollowup','runAutoFollowups'] },
        groups:{ title:'Groups', detail:'Review active groups and manage group membership/meetings.', render:renderGroupsPage, actions:['createGroup','addGroupMember','createGroupMeeting'] },
        households:{ title:'Households', detail:'Homes found from addresses, suggestions to confirm, and who the kiosk lets collect the kids.', render:renderHouseholdsPage, actions:['createHousehold'] },
        'add-member':{ title:'Add member', detail:'Capture a full member profile in People.', action:'addMember' }
      },
      life:{
        safety:{title:'Child safety',detail:'Medical alerts, rooms, collectors and pickup exceptions.',render:function(card){(window.ChurpaySunsetChildSafety||window.ChurpayChildSafety).render(card,{request:apiRequest,profile:live.profile});}},
        testimonies:{title:'Testimonies',detail:'What members want to share, and on which Sunday.',render:function(card){ if(window.ChurpayTestimonies) window.ChurpayTestimonies.render(card); }},
        'pastor-diary':{title:'Pastor diaries',detail:'Each pastor\u2019s engagements, public or private.',render:function(card){window.ChurpayPastorDiary.render(card,{request:apiRequest,profile:live.profile});}},
        planning:{title:'Service plans',detail:'The running order for each service, songs and templates.',render:function(card){window.ChurpaySunsetPlans.render(card,{request:apiRequest,profile:live.profile,live:live});}},
        committees:{title:'Committees and boards',detail:'Church board, youth committee, elders: offices, members and terms.',render:function(card){ if(window.ChurpaySunsetServing) window.ChurpaySunsetServing.render(card,{mode:'LEADERSHIP'}); }},
        availability:{title:'Volunteer coordination',detail:'Availability, conflicts and replacement requests.',render:function(card){if(window.ChurpaySunsetCoordination) window.ChurpaySunsetCoordination.render(card,{request:apiRequest,profile:live.profile}); else window.ChurpayPlanning.render(card,'volunteers',{request:apiRequest,profile:live.profile});}},
        facilities:{title:'Rooms and equipment',detail:'Request bookings and resolve conflicts before Sunday.',render:function(card){if(window.ChurpaySunsetFacilities) window.ChurpaySunsetFacilities.render(card,{request:apiRequest,profile:live.profile}); else window.ChurpayPlanning.render(card,'resources',{request:apiRequest,profile:live.profile});}},
        attendance:{ title:'Attendance', detail:'Review attendance records and live Sunday signals.', render:renderAttendancePage, actions:['recordAttendance'] },
        insights:{ title:'Follow-ups', detail:'Ministry growth, engagement trend, and members at risk of drifting.', render:renderInsightsPage },
        services:{ title:'Services', detail:'Create, edit, stream, record attendance, share QR links, and remove services.', render:renderServicesPage, actions:['createService','recordAttendance','serviceCheckInQr','permanentCheckInQr'] },
        'check-in':{ title:'Check-in', detail:'Live service check-in rows plus member, visitor, event, child, CSV import, manual headcount, and QR controls.', render:renderCheckinPage, actions:['checkInMember','checkInVisitor','addMember','recordAttendance','importCheckinsCsv','eventCheckIn','childCheckIn','serviceCheckInQr','permanentCheckInQr'] },
        events:{ title:'Events', detail:'Create, edit, share, and export event registrations.', render:renderEventsPage, actions:['createEvent'] },
        children:{ title:'Children', detail:'Child desk: individual child profiles, check-ins, and pickups. Sunday headcounts (including children) live under Check-in.', render:renderChildrenPage, actions:['addChildProfile','importChildrenCsv','childCheckIn','childPickup'] },
        care:{ title:'Care', detail:'Live care follow-ups and apologies plus care creation controls.', render:renderCarePage, actions:['createFollowup','runAutoFollowups'] },
        'new-converts':{ title:'New Converts', detail:'People who made a first-time decision, their care status, and linked member profiles.', render:renderNewConvertsPage, actions:['recordDecision','createFollowup'] },
        prayer:{ title:'Prayer', detail:'Review prayer requests, assignments, and pastoral prayer work.', render:renderPrayerPage },
        groups:{ title:'Groups', detail:'Create connect groups, manage members, and create meetings.', render:renderGroupsPage, actions:['createGroup','addGroupMember','createGroupMeeting'] },
        volunteers:{ title:'Serving', detail:'Teams, who is on them, and how Sunday is going.', render:function(card){ if(window.ChurpaySunsetServing) window.ChurpaySunsetServing.render(card,{mode:'SERVING'}); else renderVolunteersPage(card); } },
        broadcasts:{ title:'Broadcasts', detail:'Live broadcasts, audiences, templates, and message usage.', render:renderBroadcastsPage, actions:['broadcast','createBroadcastAudience','createBroadcastTemplate'] }
      },
      forms:{
        overview:{ title:'Forms overview', detail:'Collect registrations, waivers, consent, enquiries, and payment proof in one Churpay flow.', render:renderFormsOverviewPage, actions:['createChurchForm','createOrganizerForm'] },
        builder:{ title:'Form builder', detail:'Start from a church or organiser template, add fields, and choose whether payment is required.', render:renderFormsBuilderPage, actions:['createChurchForm','createOrganizerForm'] },
        'church-forms':{ title:'Church forms', detail:'Forms connected to the signed-in church, its members, events, groups, or projects.', render:renderChurchFormsPage, actions:['createChurchForm'] },
        'organizer-forms':{ title:'Organizer forms', detail:'Standalone camp, trip, and conference forms for verified hosts without a church admin portal.', render:renderOrganizerFormsPage, actions:['createOrganizerForm'] },
        submissions:{ title:'Submissions', detail:'Review registrations, missing fields, payment notes, and pastoral follow-up signals.', render:renderFormSubmissionsPage },
        payments:{ title:'Form payments', detail:'Track fees, deposits, POP uploads, and reconciliation for form-based events.', render:renderFormPaymentsPage }
      },
      admin:{
        'church-profile':{ title:'Church profile', detail:'Church details, weekly service times and campuses.', render:renderChurchProfilePage, actions:['saveChurchProfile','saveCampus'] },
        users:{ title:'Access', detail:'Who can sign in and what they may do: staff roles, kiosk and children logins, offering counters and accountant access.', render:renderAccessPage, actions:['saveDeviceAccount','saveKioskLanguage','saveAccountantAccess','updateMyAccount'] },
        branding:{ title:'Branding', detail:'The logo, illustration palette and login shortcuts members see.', render:renderBrandingPage, actions:['saveBranding'] },
        integrations:{ title:'Payments', detail:'Paystack settlement, what members see when they give, and Section 18A certificates.', render:renderPaymentsPage, actions:['connectPaystack','verifyPaystackAccount','saveGivingSettings','saveSection18aSettings'] },
        messaging:{ title:'Messaging', detail:'WhatsApp and SMS: delivery settings, your consent, templates, usage and extra messages.', render:renderMessagingPage, actions:['buyMessages','saveWhatsAppSettings','saveWhatsAppConsent','saveWhatsAppTemplate','testSms'] },
        subscription:{ title:'Subscription', detail:'Your plan, what each gift costs, and the Church+ upgrade.', render:renderSubscriptionPage, actions:['requestSubscription','requestSubscriptionInvoice','cancelSubscription'] },
        projects:{ title:'Projects', detail:'Create and manage projects your members can give to.', render:renderProjectsPage, actions:['createProject'] },
        'church-jobs':{ title:'Church Jobs', detail:'Review church jobs, applications, and publish a new advert.', render:renderJobsPage, actions:['createJob'] },
        network:{ title:'Network', detail:'Churches that work together under one head office: invitations, each assembly\'s totals (never member details) and the monthly levy.', render:renderNetworkPage, actions:['createNetwork','editNetwork','inviteAssembly','generateLevies','sendLevyStatements'] },
        support:{ title:'Support', detail:'Talk to Churpay support, record readiness reviews, and see the audit log and what happened under the hood.', render:renderSupportPage }
      }
    };
    var betaFinanceAccessTabs = ['finance','transactions','statements','funds','payouts','budget','payroll','qr'];
    var betaSectionAccessMap = {
      giving:{
        overview:['finance','transactions','statements'],
        transactions:['finance','transactions'],
        'cash-giving':['finance','transactions','statements'],
        recurring:['finance','transactions','statements'],
        funds:['finance','funds'],
        pledges:['finance','transactions','statements'],
        '18a':['finance','transactions','statements'],
        payouts:['finance','transactions','statements'],
        expenses:['finance','transactions','statements'],
        assets:['finance','transactions','statements'],
        liabilities:['finance','transactions','statements'],
        payroll:['payroll'],
        budget:['finance','transactions','statements'],
        'bank-imports':['statements'],
        reports:['finance','transactions','statements']
      },
      people:{
        migration:['settings'],
        members:['members'],
        households:['members','operations'],
        visitors:['members'],
        'add-member':['members'],
        'follow-ups':['operations'],
        groups:['operations']
      },
      life:{
        planning:['operations'],'pastor-diary':['operations'],testimonies:['operations'],availability:['operations'],committees:['operations'],facilities:['operations'],safety:['operations'],
        broadcasts:['communications'],
        attendance:['operations'],
        calendar:['operations'],
        insights:['operations'],
        services:['operations'],
        'check-in':['operations'],
        events:['operations'],
        children:['operations'],
        care:['operations'],
        'new-converts':['operations'],
        prayer:['operations'],
        groups:['operations'],
        volunteers:['operations']
      },
      forms:{
        overview:['forms'],
        builder:['forms'],
        'church-forms':['forms'],
        'organizer-forms':['forms'],
        submissions:['forms'],
        payments:['forms']
      },
      admin:{
        support:['settings'],
        network:['settings'],
        projects:['projects'],
        'church-jobs':['jobs'],
        forms:['forms'],
        more:['settings','projects','jobs','forms'],
        'church-profile':['settings'],
        users:['settings'],
        branding:['settings'],
        integrations:['settings'],
        messaging:['settings'],
        subscription:['settings']
      }
    };
    function betaAllowedTabs(){
      return arrayOf(live.portalAccess && live.portalAccess.allowedTabs);
    }
    function betaHasPortalAccess(requiredTabs){
      if(!live.portalAccess || !live.portalAccess.loaded) return true;
      var allowed = betaAllowedTabs();
      if(!allowed.length) return false;
      return arrayOf(requiredTabs).some(function(tab){ return allowed.indexOf(tab) >= 0; });
    }
    function betaPlatformTierCode(){
      return String(
        live.portalAccess && live.portalAccess.platformFee && live.portalAccess.platformFee.tierCode ||
        live.portalAccess && live.portalAccess.platformTier && (live.portalAccess.platformTier.code || live.portalAccess.platformTier.tierCode) ||
        'STARTER'
      ).trim().toUpperCase();
    }
    function betaSectionTierAllowed(panelName, sectionKey){
      if(panelName !== 'giving') return true;
      var tier = betaPlatformTierCode();
      var advanced = ['GROWTH','CHURCH_PLUS','ENTERPRISE'].indexOf(tier) >= 0;
      if(['cash-giving','expenses','assets','liabilities','reports','budget'].indexOf(sectionKey) >= 0) return advanced;
      // Section 18A and pledges are on every plan since 2026-10-01 (churpay.com promised 18A on every plan)
      return true;
    }
    function betaSectionAllowed(panelName, sectionKey){
      var panelMap = betaSectionAccessMap[panelName] || {};
      var required = panelMap[sectionKey] || [];
      return betaHasPortalAccess(required) && betaSectionTierAllowed(panelName, sectionKey);
    }
    // The Secretary is the church office: Church Life's calendar and the pastors' diaries, nothing else.
    function betaIsSecretary(){ return String((live.profile && live.profile.role) || '').toLowerCase() === 'secretary'; }
    function betaSectionVisible(panelName, sectionKey){
      if(betaIsSecretary()) return panelName === 'life' && (sectionKey === 'calendar' || sectionKey === 'pastor-diary');
      if(betaSectionAllowed(panelName, sectionKey)) return true;
      return panelName === 'giving' && sectionKey === 'pledges' && betaHasPortalAccess(['finance','transactions','statements']);
    }
    function betaMainPanelAllowed(panelName){
      if(betaIsSecretary()) return panelName === 'life';
      if(panelName === 'home') return betaHasPortalAccess(['dashboard']);
      if(panelName === 'giving') return betaHasPortalAccess(betaFinanceAccessTabs);
      if(panelName === 'people') return betaHasPortalAccess(['members','operations']);
      if(panelName === 'life') return betaHasPortalAccess(['operations','communications']);
      if(panelName === 'forms') return betaHasPortalAccess(['forms']);
      if(panelName === 'admin') return betaHasPortalAccess(['settings','projects','jobs','forms']);
      return false;
    }
    function betaActionAllowed(action){
      if(!action || !live.portalAccess || !live.portalAccess.loaded) return true;
      var allowed = false;
      Object.keys(sectionPageDetails).forEach(function(panelName){
        Object.keys(sectionPageDetails[panelName] || {}).forEach(function(sectionKey){
          var details = sectionPageDetails[panelName][sectionKey] || {};
          var actions = details.action ? [details.action] : arrayOf(details.actions);
          if(actions.indexOf(action) >= 0 && betaSectionAllowed(panelName, sectionKey)) allowed = true;
        });
      });
      return allowed;
    }
    // A pastor who also holds the Admin role keeps full access but sees a lighter Admin: Church profile, Access,
    // Subscription, Projects and Forms up front; Branding, Payments, Messaging, Church Jobs and Support sit behind
    // "More settings". Pastor-admin = Admin role whose name, email or phone is the pastor's in the church profile,
    // or whose staff title says pastor.
    function betaIsPastorAdmin(){
      var me = live.profile || {}, church = live.church || {};
      if(String(me.role || '').toLowerCase() !== 'admin') return false;
      if(/pastor/i.test(String(me.staffTitle || ''))) return true;
      var norm = function(v){ return String(v || '').trim().toLowerCase(); };
      var digits = function(v){ var d = String(v || '').replace(/\D/g,''); return d.length >= 9 ? d.slice(-9) : ''; };
      if(norm(me.email) && norm(me.email) === norm(church.pastorEmail)) return true;
      if(digits(me.phone) && digits(me.phone) === digits(church.pastorPhone)) return true;
      if(norm(me.fullName) && norm(me.fullName) === norm(church.pastorFullName)) return true;
      return false;
    }
    function applyAdminLite(){
      var panel = document.querySelector('.panel[data-panel="admin"]'); if(!panel) return;
      panel.classList.toggle('admin-lite', betaIsPastorAdmin());
    }
    function applyBetaAccessVisibility(){
      applyAdminLite();
      var nav = document.getElementById('nav');
      if(nav){
        nav.querySelectorAll('button[data-tab]').forEach(function(button){
          var panelName = button.getAttribute('data-tab');
          button.hidden = !betaMainPanelAllowed(panelName);
        });
      }
      document.querySelectorAll('.panel[data-panel]').forEach(function(panel){
        var panelName = panel.getAttribute('data-panel');
        panel.querySelectorAll('.section-tabs button').forEach(function(button){
          var sectionKey = button.getAttribute('data-section') || sectionKeyFromLabel(button.textContent);
          button.hidden = !betaSectionVisible(panelName, sectionKey);
        });
        panel.querySelectorAll('.section-tab-group').forEach(function(group){
          group.hidden = !group.querySelector('button:not([hidden])');
        });
      });
      var activeNav = nav && nav.querySelector('button.active:not([hidden])');
      if(!activeNav && nav){
        var firstNav = nav.querySelector('button:not([hidden])');
        if(firstNav) setActiveTab(firstNav.getAttribute('data-tab'), firstNav);
      }
      document.querySelectorAll('.panel[data-panel]').forEach(function(panel){
        var tabs = panel.querySelector('.section-tabs');
        if(!tabs) return;
        var active = tabs.querySelector('button.active:not([hidden])');
        if(active) return;
        var first = tabs.querySelector('button:not([hidden])');
        if(first) activateSectionTabButton(first);
      });
    }
    var BETA_PAGE_SIZES = BetaTables.PAGE_SIZES;
    /* shared: admin/beta-tables.js */
    function betaTablePageSize(){ return BetaTables.betaTablePageSize(); }
    var betaTablePages = BetaTables.pages;
    /* shared: admin/beta-tables.js */
    function betaTableKey(card, columns){ return BetaTables.betaTableKey(card, columns); }
    /* shared: admin/beta-tables.js */
    function appendGeneratedTable(card, columns, rows, emptyMessage, options){ return BetaTables.appendGeneratedTable(card, columns, rows, emptyMessage, options); }
    function formPublicBase(){
      var host = window.location && window.location.hostname || '';
      if(host.indexOf('churpay.com') >= 0) return 'https://api.churpay.com';
      return publicBase();
    }
    function formSafeSlug(value, fallback){
      var raw = String(value || fallback || 'form').trim().toLowerCase();
      var slug = raw.replace(/[^a-z0-9]+/g, '-').replace(/^-+|-+$/g, '');
      return slug || 'form';
    }
    function formChipList(values){
      var wrap = make('div','forms-chip-list');
      arrayOf(values).forEach(function(value){
        wrap.appendChild(make('span','', value));
      });
      return wrap;
    }
    function betaFormRows(){
      var churchName = live.church && live.church.name || 'Current church';
      var joinCode = live.church && live.church.joinCode || 'CHURCH';
      var rows = arrayOf(live.forms && live.forms.forms);
      if(live.forms && live.forms.loaded && !live.forms.error) return rows;
      // never sample rows: a church whose forms did not load saw made-up forms and submissions as its own
      return rows;
    }
    function betaFormById(id){
      return rowById(betaFormRows(), id);
    }
    function betaFormPublicLink(row){
      if(!row) return '';
      var base = formPublicBase();
      var slug = formSafeSlug(row.slug || row.title, row.id);
      if(String(row.ownerType || '').toUpperCase() === 'ORGANIZER'){
        return base + '/forms/o/' + encodeURIComponent(formSafeSlug(row.ownerSlug || row.ownerName, 'organizer')) + '/' + encodeURIComponent(slug);
      }
      var joinCode = row.joinCode || live.church && live.church.joinCode || 'CHURCH';
      return base + '/forms/' + encodeURIComponent(joinCode) + '/' + encodeURIComponent(slug);
    }
    function betaFormTemplates(){
      return [
        { name:'Trip or camp registration', owner:'Church or organizer', fields:['Personal details','Emergency contact','Consent','Payment option'], payment:'Fee, deposit, or POP' },
        { name:'Event registration', owner:'Church', fields:['Member/visitor details','Ticket type','Attendance notes'], payment:'Free or paid' },
        { name:'Volunteer sign-up', owner:'Church', fields:['Serving area','Availability','Experience'], payment:'None' },
        { name:'Visitor card', owner:'Church', fields:['Contact details','Family','Prayer request'], payment:'None' },
        { name:'Project pledge', owner:'Church', fields:['Pledge amount','Serve interest','Follow-up notes'], payment:'Optional giving link' },
        { name:'Conference application', owner:'Organizer', fields:['Delegate details','Church/ministry','Ticket type','POP upload'], payment:'Checkout or POP' }
      ];
    }
    function betaFormSubmissions(){
      var rows = arrayOf(live.forms && live.forms.submissions);
      if(live.forms && live.forms.loaded && !live.forms.error) return rows;
      // never sample rows: a church whose forms did not load saw made-up forms and submissions as its own
      return rows;
    }
    function betaFormSubmissionById(id){
      return rowById(betaFormSubmissions(), id);
    }
    function betaFormPaymentById(id){
      return rowById(betaFormPayments(), id);
    }
    function betaFormSubmissionActions(row){
      var actions = [{ label:'View', action:'form-view-submission', id:row.id }, { label:'Review', action:'form-review-submission', id:row.id }];
      if(row && row.proofDownloadUrl) actions.unshift({ label:'Proof', action:'form-download-proof', id:row.id });
      return actionButtons(actions);
    }
    function betaFormPaymentActions(row){
      if(!row || !row.proofDownloadUrl) return '';
      return actionButtons([{ label:'Proof', action:'form-download-proof', id:row.id }]);
    }
    function betaFormStatusCode(row){
      var raw = String(row && (row.statusCode || row.status) || 'DRAFT').trim().toUpperCase();
      if(raw === 'READY') return 'PUBLISHED';
      return ['DRAFT','PUBLISHED','PAUSED','ARCHIVED'].indexOf(raw) >= 0 ? raw : 'DRAFT';
    }
    function betaSavedChurchForm(row){
      return row && String(row.ownerType || '').toUpperCase() !== 'ORGANIZER' && /^[0-9a-f-]{36}$/i.test(String(row.id || ''));
    }
    function betaFormFieldLabels(row){
      var fields = arrayOf(row && row.rawFields).length ? arrayOf(row && row.rawFields) : arrayOf(row && row.fields);
      return fields.map(function(field){ return typeof field === 'string' ? field : field && (field.label || field.name); })
        .map(function(value){ return String(value || '').trim(); })
        .filter(function(value){ return value && ['name','phone'].indexOf(value.toLowerCase()) < 0; });
    }
    function betaFormUpdatePayload(row, status){
      var paymentMode = formPaymentModeCode(row && (row.paymentModeCode || row.paymentMode));
      return {
        title:row && row.title || 'Church form',
        slug:row && row.slug || undefined,
        formType:formTypeCode(row && (row.formType || row.template)),
        status:status || betaFormStatusCode(row),
        connectedTo:row && row.connectedTo === 'Church workspace' ? undefined : row && row.connectedTo || undefined,
        paymentMode:paymentMode,
        amount:firstNumber([row && row.fee], 0),
        depositPercent:firstNumber([row && row.depositPercent], 0),
        requirePaymentProof:!!(row && row.requirePaymentProof) || paymentMode === 'POP' || paymentMode === 'DEPOSIT',
        description:row && row.description || undefined,
        fields:betaFormFieldRows(row),
        closesAt:row && row.closesAt ? String(row.closesAt).slice(0, 10) : '',
        allowEdit:!(row && row.allowEdit === false),
        currency:row && row.currency || 'ZAR',
        visibility:row && row.visibility || 'PUBLIC'
      };
    }
    function betaFormRowActions(row){
      var actions = [{label:'Copy link', action:'form-copy-link', id:row.id}, {label:'Preview', action:'form-open-preview', id:row.id}];
      if(betaSavedChurchForm(row)){
        actions.push({ label:'Edit', action:'form-edit', id:row.id });
        var published = betaFormStatusCode(row) === 'PUBLISHED';
        actions.push({ label:published ? 'Pause' : 'Publish', action:published ? 'form-pause' : 'form-publish', id:row.id });
      }
      return actionButtons(actions);
    }
    function betaDownloadFormSubmissionProof(id){
      var row = betaFormSubmissionById(id) || betaFormPaymentById(id);
      if(!row) throw new Error('No form submission found.');
      var path = row.proofDownloadUrl || ('/api/admin/forms/submissions/' + encodeURIComponent(id) + '/proof');
      var baseName = String(row.name || row.payer || 'form-submission').replace(/[^a-z0-9-]+/gi, '-').replace(/^-+|-+$/g, '').toLowerCase() || 'form-submission';
      return downloadAuthenticatedFile(path, baseName + '-proof').then(function(){
        return { message:'Proof downloaded.', refresh:false };
      });
    }
    function betaReviewFormSubmission(id){
      var row = betaFormSubmissionById(id) || betaFormPaymentById(id);
      if(!row) throw new Error('No form submission found.');
      return betaPrompt('Type CONFIRM, REJECT, or REVIEW:', {
        title:'Review form submission',
        confirmText:'Continue',
        placeholder:'CONFIRM'
      }).then(function(choice){
        var actionChoice = String(choice || '').trim().toUpperCase();
        if(!actionChoice) return { message:'Review cancelled.', refresh:false };
        if(['CONFIRM','REJECT','REVIEW'].indexOf(actionChoice) < 0) throw new Error('Use CONFIRM, REJECT, or REVIEW.');
        var noteStep = actionChoice === 'REJECT'
          ? betaPrompt('Reason for rejection:', { title:'Reject form submission', confirmText:'Reject', placeholder:'Required note' })
          : Promise.resolve('');
        return noteStep.then(function(note){
          if(actionChoice === 'REJECT' && !String(note || '').trim()) throw new Error('A rejection reason is required.');
          return apiRequest('/api/admin/forms/submissions/' + encodeURIComponent(id) + '/review', {
            method:'PATCH',
            body:{ action:actionChoice, note:String(note || '').trim() }
          }).then(function(data){
            return { message:(data && data.message) || 'Form submission reviewed.', refresh:true };
          });
        });
      });
    }
    function betaFormPayments(){
      var rows = arrayOf(live.forms && live.forms.payments);
      if(live.forms && live.forms.loaded && !live.forms.error) return rows;
      // never sample rows: a church whose forms did not load saw made-up forms and submissions as its own
      return rows;
    }
    function formOwnerLabel(row){
      return String(row && row.ownerType || '').toUpperCase() === 'ORGANIZER' ? 'Organizer' : 'Church';
    }
    function formPaymentLabel(row){
      var amount = firstNumber([row && row.fee], 0);
      var mode = row && row.paymentMode || 'No payment';
      if(!amount) return mode;
      var deposit = firstNumber([row && row.depositPercent], 0);
      return formatMoney(amount) + (deposit ? ' / ' + deposit + '% deposit' : '') + ' - ' + mode;
    }
    function formStatusNode(row){
      var raw = String(row && (row.status || row.paymentStatus) || '').toLowerCase();
      var cls = raw.indexOf('required') >= 0 || raw.indexOf('review') >= 0 || raw.indexOf('incomplete') >= 0 ? 'warn' : raw.indexOf('draft') >= 0 ? 'warn' : 'ok';
      return statusNode({ label:row && row.status || 'Ready', cls:cls });
    }
    function openFormPreviewPanel(row){
      if(!row) throw new Error('No form found.');
      var page = activeGeneratedCard();
      if(!page) return false;
      var existing = page.querySelector('.row-action-panel');
      if(existing) existing.remove();
      var block = make('div','inline-action-card row-action-panel');
      block.appendChild(make('h4','', row.title || 'Form preview'));
      block.appendChild(make('p','', formOwnerLabel(row) + ' form for ' + (row.ownerName || 'current workspace') + '. Public links, saved submissions, and payment review are connected to Churpay Forms.'));
      renderMiniCard(block, [
        ['Template', row.template || 'Custom'],
        ['Connected to', row.connectedTo || 'Standalone'],
        ['Payment', formPaymentLabel(row)],
        ['Share link', betaFormPublicLink(row)]
      ]);
      block.appendChild(formChipList(row.fields || []));
      var actions = make('div','inline-page-actions');
      actions.appendChild(actionButtons([{label:'Copy link', action:'form-copy-link', id:row.id}]));
      block.appendChild(actions);
      page.appendChild(block);
      block.scrollIntoView({ behavior:'smooth', block:'nearest' });
      return true;
    }
    function renderFormsOverviewPage(card){
      var rows = betaFormRows();
      renderMiniCard(card, [
        ['Form modes', 'Church + organizer'],
        ['Templates', formatCount(betaFormTemplates().length)],
        ['Payment types', 'Free, fee, deposit, POP'],
        ['Beta status', 'Live forms API']
      ]);
      appendGeneratedTable(card, [
        {label:'Mode', render:function(row){ return row.mode; }},
        {label:'Best for', render:function(row){ return row.bestFor; }},
        {label:'Controls', render:function(row){ return row.controls; }},
        {label:'Money flow', render:function(row){ return row.money; }}
      ], [
        {mode:'Church forms', bestFor:'Members, visitors, camps, events, groups, projects', controls:'Uses church staff, roles, audit trail, and Churpay funds', money:'Settles through the church account when payments are enabled'},
        {mode:'Organizer forms', bestFor:'Trips, camps, conferences, and ministry hosts without a church portal', controls:'Host verification, account holder checks, payout review, and event policy fields', money:'Payments stay gated until organiser verification is complete'}
      ], 'No form modes configured yet.');
      appendPageSubhead(card, 'Active forms', 'Church forms save to Churpay, while standalone organizer forms stay verification gated.');
      appendGeneratedTable(card, [
        {label:'Form', render:function(row){ return row.title; }},
        {label:'Owner', render:function(row){ return formOwnerLabel(row) + ' - ' + row.ownerName; }},
        {label:'Template', render:function(row){ return row.template; }},
        {label:'Submissions', align:'right', render:function(row){ return formatCount(row.submissions); }},
        {label:'Payment', render:formPaymentLabel},
        {label:'Status', render:formStatusNode},
        {label:'Link', render:function(row){ return make('span','forms-link', betaFormPublicLink(row)); }},
        {label:'Actions', render:betaFormRowActions}
      ], rows, 'No forms prepared yet.');
    }
    function renderFormsBuilderPage(card){
      renderMiniCard(card, [
        ['Fields', 'Text, select, dates, files'],
        ['Payments', 'Optional per form'],
        ['Sharing', 'Link + QR ready'],
        ['Review', 'Staff queue live']
      ]);
      appendGeneratedTable(card, [
        {label:'Template', render:function(row){ return row.name; }},
        {label:'Owner', render:function(row){ return row.owner; }},
        {label:'Typical fields', render:function(row){ return formChipList(row.fields); }},
        {label:'Payment', render:function(row){ return row.payment; }}
      ], betaFormTemplates(), 'No form templates available yet.');
    }
    function renderChurchFormsPage(card){
      var rows = betaFormRows().filter(function(row){ return String(row.ownerType || '').toUpperCase() !== 'ORGANIZER'; });
      appendGeneratedTable(card, [
        {label:'Form', render:function(row){ return row.title; }},
        {label:'Template', render:function(row){ return row.template; }},
        {label:'Connected to', render:function(row){ return row.connectedTo; }},
        {label:'Fields', render:function(row){ return formChipList(row.fields); }},
        {label:'Submissions', align:'right', render:function(row){ return formatCount(row.submissions); }},
        {label:'Payments', render:formPaymentLabel},
        {label:'Status', render:formStatusNode},
        {label:'Actions', render:betaFormRowActions}
      ], rows, 'No church forms yet.');
    }
    function renderOrganizerFormsPage(card){
      var rows = betaFormRows().filter(function(row){ return String(row.ownerType || '').toUpperCase() === 'ORGANIZER'; });
      appendGeneratedTable(card, [
        {label:'Organizer', render:function(row){ return row.ownerName; }},
        {label:'Form', render:function(row){ return row.title; }},
        {label:'Template', render:function(row){ return row.template; }},
        {label:'Fields', render:function(row){ return formChipList(row.fields); }},
        {label:'Payment', render:formPaymentLabel},
        {label:'Verification', render:function(row){ return row.status === 'Verification required' ? 'Host + bank account holder' : 'Before payout'; }},
        {label:'Actions', render:betaFormRowActions}
      ], rows, 'No organizer forms yet.');
    }
    function betaFormAnswersSummary(row){
      var answers = arrayOf(row && row.answers).filter(function(entry){ return entry && entry.value; });
      if(!answers.length) return row && row.note || '-';
      var text = answers.slice(0, 2).map(function(entry){ return entry.label + ': ' + entry.value; }).join(' · ');
      if(answers.length > 2) text += ' · +' + (answers.length - 2) + ' more';
      return text.length > 90 ? text.slice(0, 87) + '…' : text;
    }
    function betaViewFormSubmission(id){
      var row = betaFormSubmissionById(id);
      if(!row) throw new Error('No form submission found.');
      var form = betaFormById(row.formId);
      var dialog = betaDialog({ title:row.name || 'Submission', message:'', confirmText:'Export CSV', cancelText:'Close' });
      var message = document.getElementById('betaModalMessage');
      if(message){
        var sheet = make('div','beta-submission-sheet');
        var base = [['Form', form && form.title || row.formTitle || '-'], ['Submitted', formatDateTime(row.submittedAt)], ['Email', row.email || '-'], ['Phone', row.phone || '-'], ['Payment', row.payment || '-'], ['Status', row.status || '-'], ['Reference', row.note || '-']];
        var answers = arrayOf(row.answers).map(function(entry){ return [entry.label, entry.value || '—', entry.file || null]; });
        base.concat(answers.length ? [['__head','Answers']].concat(answers) : []).forEach(function(pair){
          if(pair[0] === '__head'){ sheet.appendChild(make('h4','', pair[1])); return; }
          var line = make('div','beta-submission-sheet__row');
          line.appendChild(make('span','', pair[0]));
          if(pair[2] && pair[2].fileUrl){
            var link = make('button','beta-submission-sheet__file', pair[1] + ' · download');
            link.type = 'button';
            link.addEventListener('click', function(){ downloadAuthenticatedFile(pair[2].fileUrl, pair[2].filename).catch(function(err){ showToast(err && err.message || 'Download failed.'); }); });
            line.appendChild(link);
          }else{
            line.appendChild(make('strong','', pair[1]));
          }
          sheet.appendChild(line);
        });
        message.appendChild(sheet);
      }
      return dialog.then(function(value){
        if(value !== null) return betaExportFormSubmissions(row.formId);
        return { message:'', refresh:false };
      });
    }
    function betaExportFormSubmissions(formId){
      var path = '/api/admin/forms/submissions/export' + (formId ? '?formId=' + encodeURIComponent(formId) : '');
      return downloadAuthenticatedFile(path).then(function(){ return { message:'CSV downloaded.', refresh:false }; });
    }
    function renderFormSubmissionsPage(card){
      var toolbar = make('div','beta-page-toolbar');
      var exportAll = make('button','btn ghost','Export CSV');
      exportAll.type = 'button';
      exportAll.addEventListener('click', function(){
        betaExportFormSubmissions('').catch(function(err){ showToast(err && err.message || 'Export failed.'); });
      });
      toolbar.appendChild(make('p','', 'Every answer stays with its question. Export the sheet or open a row to read it in full.'));
      toolbar.appendChild(exportAll);
      card.appendChild(toolbar);
      appendGeneratedTable(card, [
        {label:'Name', render:function(row){ return row.name; }},
        {label:'Form', render:function(row){ var form=betaFormById(row.formId); return form && form.title || row.formId; }},
        {label:'Phone', render:function(row){ return row.phone || row.memberPhone || '-'; }},
        {label:'Answers', render:betaFormAnswersSummary},
        {label:'Note', render:function(row){ var text = String(row.note || row.notes || '').trim(); if(!text) return '-'; var node = make('span','beta-clamp', text); node.title = text; return node; }},
        {label:'Submitted', render:function(row){ return formatDateTime(row.submittedAt); }},
        {label:'Payment', render:function(row){ return row.payment; }},
        {label:'Status', render:function(row){ return statusNode({ label:row.status || 'New', cls:String(row.status || '').toLowerCase().indexOf('confirmed') >= 0 ? 'ok' : 'warn' }); }},
        {label:'Actions', render:betaFormSubmissionActions}
      ], betaFormSubmissions(), 'No form submissions yet.');
    }
    function renderFormPaymentsPage(card){
      appendGeneratedTable(card, [
        {label:'Payer', render:function(row){ return row.payer; }},
        {label:'Form', render:function(row){ var form=betaFormById(row.formId); return form && form.title || row.formId; }},
        {label:'Amount', align:'right', render:function(row){ return formatMoney(row.amount); }},
        {label:'Method', render:function(row){ return row.method; }},
        {label:'Reference', render:function(row){ return row.reference; }},
        {label:'Received', render:function(row){ return formatDateTime(row.receivedAt); }},
        {label:'Status', render:function(row){ return statusNode({ label:row.status || 'Pending', cls:String(row.status || '').toLowerCase().indexOf('clear') >= 0 ? 'ok' : 'warn' }); }},
        {label:'Actions', render:betaFormPaymentActions}
      ], betaFormPayments(), 'No form payments yet.');
    }
    function renderFinanceOverviewPage(card){
      var overview=(live.growth && live.growth.overview) || {};
      renderMiniCard(card, [
        ['This month giving', formatMoney(firstNumber([overview.thisMonthAmount, live.totalsSummary.currentMonthTotal],0))],
        ['Pending cash records', formatCount(firstNumber([live.cashGivings && live.cashGivings.meta && live.cashGivings.meta.count, arrayOf(live.cashGivings.cashGivings).length],0))],
        ['Active funds', formatCount(activeFunds().length)],
        ['Transactions', formatCount(arrayOf(live.recent).length)]
      ]);
      appendGeneratedTable(card, [
        {label:'Giver', render:payerName},
        {label:'Fund', render:fundName},
        {label:'Method', render:methodName},
        {label:'Amount', align:'right', render:function(row){ return formatMoney(txAmount(row)); }},
        {label:'Status', render:function(row){ return statusKind(row).label; }},
        {label:'Date', render:function(row){ return formatDateTime(row.createdAt || row.created_at || row.paidAt || row.paid_at); }}
      ], arrayOf(live.recent).slice(0,8), 'No recent transactions yet.');
      appendGeneratedTable(card, [
        {label:'Fund', render:function(row){ return row.name || row.code || 'Fund'; }},
        {label:'Code', render:function(row){ return row.code || '-'; }},
        {label:'Status', render:function(row){ return row.active === false ? 'Inactive' : 'Active'; }}
      ], arrayOf(live.funds).slice(0,12), 'No funds yet.');
    }
    /* shared: admin/beta-tables.js */
    function appendBetaStatValue(node, value){ return BetaTables.appendBetaStatValue(node, value); }
    /* shared: admin/beta-tables.js */
    function betaStatValueText(value){ return BetaTables.betaStatValueText(value); }
    /* shared: admin/beta-tables.js */
    function buildBetaStatCard(row){ return BetaTables.buildBetaStatCard(row); }
    /* shared: admin/beta-tables.js */
    function buildBetaStatGrid(rows, options){ return BetaTables.buildBetaStatGrid(rows, options); }
    function renderBetaStatGridInto(node, rows, options){
      clear(node);
      node.classList.remove('mini');
      node.classList.add('beta-stat-grid');
      if(options && options.compact) node.classList.add('beta-stat-grid-compact');
      else node.classList.remove('beta-stat-grid-compact');
      arrayOf(rows).forEach(function(row){
        node.appendChild(buildBetaStatCard(row));
      });
    }
    /* shared: admin/beta-tables.js */
    function renderMiniCard(card, rows){ return BetaTables.renderMiniCard(card, rows); }
    function firstArrayValue(source, keys){
      if(Array.isArray(source)) return source;
      for(var i=0;i<keys.length;i++){
        var value = source && source[keys[i]];
        if(Array.isArray(value)) return value;
      }
      return [];
    }
    function shortJson(value){
      if(value == null || value === '') return '-';
      if(typeof value === 'string') return value.length > 120 ? value.slice(0, 117) + '...' : value;
      try{
        var text = JSON.stringify(value);
        return text.length > 120 ? text.slice(0, 117) + '...' : text;
      }catch(_err){
        return String(value);
      }
    }
    function cashGivingRowId(row){
      return row && (row.paymentIntentId || row.payment_intent_id || row.cashGivingId || row.cash_giving_id || row.id);
    }
    function cashGivingClosed(row){
      var status = String((row && (row.status || row.reviewStatus || row.cashStatus)) || '').toUpperCase();
      return ['APPROVED','ACCEPTED','CONFIRMED','REJECTED','DEPOSITED','RECONCILED','CLEARED'].indexOf(status) >= 0 || !!(row && (row.confirmedAt || row.rejectedAt));
    }
    function cashGivingNeedsApproval(row){
      return !!cashGivingRowId(row) && !cashGivingClosed(row);
    }
    function cashDepositAmount(row){
      return firstNumber([row && row.amount, row && row.depositAmount, row && row.summary && row.summary.depositAmount], 0);
    }
    function cashDepositRecordedAmount(row){
      return firstNumber([row && row.matchedCashAmount, row && row.recordedCashAmount, row && row.summary && row.summary.matchedCashAmount], 0);
    }
    function cashDepositExplainedAmount(row){
      return firstNumber([row && row.allocationAmount, row && row.explainedCashAmount, row && row.summary && row.summary.allocationAmount], 0);
    }
    function cashDepositDifference(row){
      if(row && row.differenceAmount != null) return firstNumber([row.differenceAmount], 0);
      if(row && row.summary && row.summary.differenceAmount != null) return firstNumber([row.summary.differenceAmount], 0);
      return cashDepositAmount(row) - cashDepositRecordedAmount(row) - cashDepositExplainedAmount(row);
    }
    function cashDepositBalanceNode(row){
      var deposit = cashDepositAmount(row);
      var recorded = cashDepositRecordedAmount(row);
      var explained = cashDepositExplainedAmount(row);
      var diff = cashDepositDifference(row);
      var node = make('div','cash-balance-lines');
      node.appendChild(make('b','', formatMoney(Math.abs(diff))));
      node.appendChild(make('span','', Math.abs(diff) < 0.005 ? 'Deposit fully explained' : diff > 0 ? 'Deposit higher than recorded cash' : 'Recorded cash higher than deposit'));
      node.appendChild(make('span','', formatMoney(deposit) + ' deposit - ' + formatMoney(recorded) + ' recorded - ' + formatMoney(explained) + ' explained'));
      return node;
    }
    // A typed expense needs a second person: not whoever recorded or last prepared it. One the bank statement brought in
    // or confirmed does not (founder 2026-10-02), so the portal only offers Approve where it can succeed.
    function expenseNeedsOther(row){
      var me = String(((live.profile || {}).id) || '');
      if(!me || !row || row.fromBank) return false;
      if(live.expenses && live.expenses.soleApprover) return false; // the church's only approver approves their own
      return String(row.createdBy || '') === me || String(row.preparedBy || '') === me;
    }
    window.betaExpenseNeedsOther = expenseNeedsOther;
    function expenseRowsAll(){ return firstArrayValue(live.expenses, ['expenses']).concat(arrayOf(live.expenses && live.expenses.pending)); }
    function transactionExplorerState(){
      if(!live.transactionExplorer) live.transactionExplorer = { rows:[], meta:{}, limit:betaTablePageSize(), offset:0, search:'', status:'', fundId:'', from:'', to:'', loaded:false, loading:false };
      if(!live.transactionExplorer.limit) live.transactionExplorer.limit = 25;
      return live.transactionExplorer;
    }
    function transactionExplorerQuery(offset){
      var state = transactionExplorerState();
      return buildQuery({
        limit:state.limit,
        offset:Math.max(0, Number(offset || 0) || 0),
        search:String(state.search || '').trim(),
        status:String(state.status || '').trim(),
        fundId:String(state.fundId || '').trim(),
        from:String(state.from || '').trim(),
        to:String(state.to || '').trim()
      });
    }
    var transactionExplorerCalls = [];
    function loadTransactionExplorer(offset){
      var state = transactionExplorerState();
      var now = Date.now();
      transactionExplorerCalls = transactionExplorerCalls.filter(function(t){ return now - t < 5000; });
      transactionExplorerCalls.push(now);
      if(transactionExplorerCalls.length > 4){
        var stack = String(new Error('transaction explorer burst').stack || '').split('\n').slice(1, 6).join(' | ');
        if(window.console) console.error('[beta] transaction explorer called ' + transactionExplorerCalls.length + ' times in 5s; stopping', stack);
        try{ fetch('/api/admin/client-log', { method:'POST', headers:{ 'Content-Type':'application/json', Authorization:'Bearer ' + live.token }, body:JSON.stringify({ level:'error', message:'transaction explorer loop stopped after ' + transactionExplorerCalls.length + ' calls in 5s', detail:stack + ' | ua=' + navigator.userAgent.slice(0, 80) + ' | section=' + ((document.querySelector('.panel.active .section-tabs button.active') || {}).textContent || '').trim() }) }); }catch(_e){}
        state.loading = false;
        state.error = 'Transactions stopped reloading in a loop. Reload the page; if it happens again tell Mzwakhe: ' + stack.slice(0, 240);
        showToast('Transactions kept reloading in a loop and were stopped.');
        return Promise.resolve();
      }
      if(state.loading) return Promise.resolve();
      state.error = '';
      state.offset = Math.max(0, Number(offset || 0) || 0);
      state.loading = true;
      refreshActiveSectionPage();
      return apiRequest('/api/admin/dashboard/transactions/recent' + transactionExplorerQuery(state.offset))
        .then(function(data){
          state.rows = arrayOf(data && data.transactions);
          state.meta = data && data.meta ? data.meta : {};
          state.offset = Number(state.meta.offset || state.offset || 0) || 0;
          state.loaded = true;
          state.loading = false;
          refreshActiveSectionPage();
        })
        .catch(function(err){
          state.loading = false;
          state.error = err && err.message ? err.message : 'Could not load transactions';
          refreshActiveSectionPage();
          showToast(state.error);
        });
    }
    function transactionExplorerActions(row){
      var wrap = make('div','page-table-actions');
      var refund = make('button','btn ghost','Refund');
      refund.type = 'button';
      refund.title = 'Submit a refund through the payment provider when supported.';
      refund.setAttribute('data-beta-row-action','transaction-refund');
      if(row && (row.id || row.paymentIntentId)) refund.setAttribute('data-id', String(row.id || row.paymentIntentId));
      else refund.disabled = true;
      wrap.appendChild(refund);
      return wrap;
    }
    function appendTransactionExplorerControls(card, rows){
      var state = transactionExplorerState();
      var meta = state.meta || {};
      var count = Number(meta.count || 0) || 0;
      if(!state.loaded && !count) count = Number((live.recentMeta && live.recentMeta.count) || rows.length || 0) || 0;
      var end = rows.length ? state.offset + rows.length : state.offset;
      var block = make('div','inline-action-card');
      block.appendChild(make('h4','','Transaction filters'));
      if(state.error) block.appendChild(make('p','finance-report-note is-error', state.error));
      block.appendChild(make('p','', state.loading ? 'Loading the current transaction page.' : (rows.length ? 'Showing ' + formatCount(state.offset + 1) + '-' + formatCount(end) + (count ? ' of ' + formatCount(count) : '') + '.' : 'No transactions match these filters.')));
      var form = make('form','drawer-form inline-action-form');
      form.setAttribute('aria-label','Transaction filters');
      form.setAttribute('data-inline-search','1');
      var searchLabel = make('label','field field-wide');
      searchLabel.appendChild(make('span','','Search'));
      var search = document.createElement('input');
      search.type = 'search';
      search.value = state.search || '';
      search.placeholder = 'Giver, phone, email, reference or fund';
      searchLabel.appendChild(search);
      var statusLabel = make('label','field');
      statusLabel.appendChild(make('span','','Status'));
      var status = document.createElement('select');
      [
        ['','All statuses'],
        ['PAID','Paid'],
        ['CONFIRMED','Confirmed'],
        ['PENDING','Pending'],
        ['RECORDED','Recorded'],
        ['FAILED','Failed'],
        ['REJECTED','Rejected']
      ].forEach(function(option){
        var opt = document.createElement('option');
        opt.value = option[0];
        opt.textContent = option[1];
        status.appendChild(opt);
      });
      status.value = state.status || '';
      statusLabel.appendChild(status);
      // founder 2026-10-02: "transactions we can't search using fund"
      var fundLabel = make('label','field');
      fundLabel.appendChild(make('span','','Fund'));
      var fund = document.createElement('select');
      var allFunds = document.createElement('option'); allFunds.value = ''; allFunds.textContent = 'All funds'; fund.appendChild(allFunds);
      arrayOf(live.funds).filter(function(row){ return row && row.id; }).sort(function(a,b){ return String(a.name || '').localeCompare(String(b.name || '')); }).forEach(function(row){
        var opt = document.createElement('option'); opt.value = String(row.id); opt.textContent = String(row.name || row.code || 'Fund') + (row.active === false ? ' (closed)' : ''); fund.appendChild(opt);
      });
      fund.value = state.fundId || '';
      fundLabel.appendChild(fund);
      var fromLabel = make('label','field');
      fromLabel.appendChild(make('span','','From'));
      var from = document.createElement('input');
      from.type = 'date';
      from.value = state.from || '';
      fromLabel.appendChild(from);
      var toLabel = make('label','field');
      toLabel.appendChild(make('span','','To'));
      var to = document.createElement('input');
      to.type = 'date';
      to.value = state.to || '';
      toLabel.appendChild(to);
      [searchLabel,statusLabel,fundLabel,fromLabel,toLabel].forEach(function(node){ form.appendChild(node); });
      var actions = make('div','inline-page-actions');
      var apply = make('button','btn primary','Apply');
      apply.type = 'submit';
      var clearFilters = make('button','btn ghost','Clear');
      clearFilters.type = 'button';
      var previous = make('button','btn ghost','Previous');
      previous.type = 'button';
      var next = make('button','btn ghost','Next');
      next.type = 'button';
      var rowsLabel = make('label','beta-table-size');
      rowsLabel.appendChild(make('span','','Rows'));
      var rowsSel = document.createElement('select');
      BETA_PAGE_SIZES.forEach(function(n){ var o = document.createElement('option'); o.value = String(n); o.textContent = String(n); if(n === state.limit) o.selected = true; rowsSel.appendChild(o); });
      rowsSel.setAttribute('data-table-size','true');
      rowsLabel.appendChild(rowsSel);
      actions.appendChild(rowsLabel);
      previous.disabled = state.loading || state.offset <= 0;
      next.disabled = state.loading || (count ? state.offset + rows.length >= count : rows.length < state.limit);
      actions.appendChild(apply);
      actions.appendChild(clearFilters);
      actions.appendChild(previous);
      actions.appendChild(next);
      form.appendChild(actions);
      block.appendChild(form);
      card.appendChild(block);
      function applyFilters(){
        state.search = String(search.value || '').trim();
        state.status = String(status.value || '').trim();
        state.fundId = String(fund.value || '').trim();
        state.from = String(from.value || '').trim();
        state.to = String(to.value || '').trim();
        loadTransactionExplorer(0);
      }
      form.addEventListener('submit',function(ev){ ev.preventDefault(); applyFilters(); });
      search.addEventListener('keydown',function(ev){ if(ev.key === 'Enter'){ ev.preventDefault(); applyFilters(); } });
      clearFilters.addEventListener('click',function(){
        state.search = '';
        state.status = '';
        state.fundId = '';
        state.from = '';
        state.to = '';
        loadTransactionExplorer(0);
      });
      previous.addEventListener('click',function(){ loadTransactionExplorer(Math.max(0, state.offset - state.limit)); });
      next.addEventListener('click',function(){ loadTransactionExplorer(state.offset + state.limit); });
    }
    /* shared: admin/beta-tables.js */
    function appendPageSubhead(card, title, detail){ return BetaTables.appendPageSubhead(card, title, detail); }
    function renderGivingPage(card){
      var allRows = arrayOf(live.recent);
      var txState = transactionExplorerState();
      // Load the full list on first open; the recent feed only stands in until the first page arrives.
      if(!txState.loaded && !txState.loading && !txState.error) window.setTimeout(function(){ loadTransactionExplorer(0); }, 0);
      var rows = txState.loaded || txState.loading ? arrayOf(txState.rows) : allRows.slice(0, txState.limit);
      var donors = firstArrayValue(live.donors, ['donors']);
      var linkRows = firstArrayValue(live.givingLinks, ['givingLinks','links','rows','data']);
      var cashRows = firstArrayValue(live.cashGivings, ['cashGivings']);
      var pendingCashRows = cashRows.filter(cashGivingNeedsApproval).slice(0,8);
      renderMiniCard(card, [
        ['Transactions', formatCount(firstNumber([live.recentMeta && live.recentMeta.count, allRows.length],0))],
        ['This month', formatMoney(firstNumber([live.growth && live.growth.overview && live.growth.overview.thisMonthAmount, live.totalsSummary.currentMonthTotal],0))],
        ['Cash needing approval', formatCount(pendingCashRows.length)],
        ['Giving links', formatCount(linkRows.length)]
      ]);
      appendPageSubhead(card, 'Cash needing approval', 'Approve or reject pending cash giving before it becomes cleared finance.');
      appendGeneratedTable(card, [
        {label:'Giver', render:function(row){ return row.donorName || row.memberName || row.payerName || 'Cash giver'; }},
        {label:'Fund', render:function(row){ return row.fundName || row.fundCode || '-'; }},
        {label:'Amount', align:'right', render:function(row){ return formatMoney(firstNumber([row.amount, row.amountGross],0)); }},
        {label:'Received', render:function(row){ return formatDateTime(row.createdAt || row.receivedAt); }},
        {label:'Actions', render:function(row){ return actionButtons([
          {label:'Approve', action:'cash-confirm', id:cashGivingRowId(row)},
          {label:'Reject', action:'cash-reject', id:cashGivingRowId(row), cls:'danger'}
        ]); }}
      ], pendingCashRows, 'No cash giving needs approval.');
      appendTransactionExplorerControls(card, rows);
      appendPageSubhead(card, 'Transactions', 'Filter and page through giving records for this church.');
      appendGeneratedTable(card, [
        {label:'Giver', render:payerName},
        {label:'Reference', render:function(row){ return row.reference || row.providerPaymentId || '-'; }},
        {label:'Fund', render:fundName},
        {label:'Amount', align:'right', render:function(row){ return formatMoney(txAmount(row)); }},
        {label:'Gross charged', align:'right', render:function(row){ return formatMoney(firstNumber([row.amountGross, row.amount_gross], txAmount(row))); }},
        {label:'Fees', align:'right', render:function(row){ return formatMoney(txFeeAmount(row)); }},
        {label:'Net to church', align:'right', render:function(row){ return formatMoney(firstNumber([row.churchNetAmount, row.church_net_amount], txAmount(row))); }},
        {label:'Method', render:methodName},
        {label:'Channel', render:function(row){ return labelize(row.channel || row.paymentSource || '-'); }},
        {label:'Status', render:function(row){ return statusKind(row).label; }},
        {label:'Date', render:function(row){ return formatDateTime(row.createdAt || row.created_at || row.paidAt || row.paid_at); }},
        {label:'Actions', render:transactionExplorerActions}
      ], rows, txState.loading ? 'Loading transactions…' : 'No transactions match these filters.');
      /* Classic's "Church donors": who gives, how much, last gift. */
      appendPageSubhead(card, 'Church donors', 'Every giver with what they have given in total, how many gifts, and when they last gave.');
      appendGeneratedTable(card, [
        {label:'Donor', render:function(row){ return row.fullName || row.name || row.email || row.phone || 'Donor'; }},
        {label:'Total given', align:'right', render:function(row){ return formatMoney(firstNumber([row.totalGivenAmount, row.totalGiven, row.total],0)); }},
        {label:'Gifts', align:'right', render:function(row){ return formatCount(firstNumber([row.givingCount, row.count],0)); }},
        {label:'Last source', render:function(row){ return labelize(row.lastSource || '-'); }},
        {label:'Last given', render:function(row){ return formatDateOnly(row.lastGivenAt || row.updatedAt); }}
      ], donors.slice(0,100), 'No donors recorded yet.');
    }
    /* What an audit entry changed, field by field (Classic's createAuditChangeNode). */
    function expenseAuditChangeNode(row){
      var action = String(row && row.action || '').trim().toUpperCase();
      var before = row && row.beforeData || {}, after = row && row.afterData || {};
      var node = make('div','beta-audit-change');
      function line(text){ node.appendChild(make('span','', text)); }
      function val(data, keys){ for(var i = 0; i < keys.length; i++){ var v = data && data[keys[i]]; if(v !== undefined && v !== null && String(v).trim() !== '') return v; } return ''; }
      function fmt(label, v){ if(v === '' || v === null || typeof v === 'undefined') return '—'; if(label === 'Amount') return formatMoney(firstNumber([v],0)); if(label === 'Date') return formatDateOnly(v); if(label === 'Status' || label === 'Source') return labelize(String(v)); return String(v); }
      if(action === 'RECEIPT_UPLOAD'){ line('Attached ' + (val(after, ['filename']) || 'receipt')); return node; }
      if(action === 'RECEIPT_DELETE'){ line('Removed ' + (val(before, ['filename']) || 'receipt')); return node; }
      if(action === 'CREATE'){ line('Created record'); return node; }
      if(action === 'VOID'){ line('Status Active → Voided'); return node; }
      if(action === 'APPROVE'){ line('Status → Approved'); return node; }
      if(action === 'REJECT'){ line('Status → Rejected'); return node; }
      [['Amount',['amount']],['Category',['category']],['Payee',['payee']],['Description',['description']],['Reference',['reference']],['Date',['expenseDate','expense_date']],['Source',['source']],['Status',['status']]].forEach(function(field){
        var oldValue = val(before, field[1]), newValue = val(after, field[1]);
        if(String(oldValue) !== String(newValue)) line(field[0] + ': ' + fmt(field[0], oldValue) + ' → ' + fmt(field[0], newValue));
      });
      if(!node.children.length) line('No visible field changes');
      return node;
    }
    function renderExpensesPage(card){
      var rows = firstArrayValue(live.expenses, ['expenses']).slice(0,60);
      var gateAudit = betaPlanGate('/api/admin/expense-audit-logs');
      var logs = firstArrayValue(live.expenseAuditLogs, ['logs']).slice(0,30);
      var expenseSummary = (live.expenses && live.expenses.summary) || {};
      renderMiniCard(card, [
        ['All expenses', formatCount(firstNumber([expenseSummary.totalCount], rows.length))],
        ['Total amount', formatMoney(firstNumber([expenseSummary.totalAmount], rows.reduce(function(sum,row){ return sum + firstNumber([row.amount],0); },0)))],
        ['Awaiting review', formatCount(firstNumber([expenseSummary.pendingCount], rows.filter(function(row){ return ['PENDING','SUBMITTED'].indexOf(String(row.status || '').toUpperCase()) >= 0; }).length))],
        ['Awaiting review total', formatMoney(firstNumber([expenseSummary.pendingTotal], 0))]
      ]);
      // every expense still waiting (the server sends them all, not only those among the newest 50), so the next ones
      // come up by themselves as the first page is approved
      var pendingRows = Array.isArray(live.expenses && live.expenses.pending) ? live.expenses.pending.slice() : rows.filter(function(row){ return ['PENDING','SUBMITTED'].indexOf(String(row.status || '').toUpperCase()) >= 0; });
      if(pendingRows.length){
        appendPageSubhead(card, 'Awaiting review', 'Bank-confirmed and submitted expenses that still need approval. They already count in money out.');
        appendGeneratedTable(card, [
          {label:'Payee', render:function(row){ return row.payee || row.vendor || '-'; }},
          {label:'Category', render:function(row){ return row.category || '-'; }},
          {label:'Amount', align:'right', render:function(row){ return formatMoney(firstNumber([row.amount],0)); }},
          {label:'Date', render:function(row){ return formatDateOnly(row.expenseDate || row.createdAt); }},
          {label:'Actions', render:function(row){ var other = expenseNeedsOther(row); return actionButtons([
            {label:'Approve', action:'expense-approve', id:row.id, hidden:other},
            {label:'Needs another person', action:'expense-needs-other', id:row.id, hidden:!other},
            {label:'Reject', action:'expense-reject', id:row.id, cls:'danger'}
          ]); }}
        ], pendingRows, 'Nothing waiting for review.');
      }
      appendGeneratedTable(card, [
        {label:'Payee', render:function(row){ return row.payee || row.vendor || '-'; }},
        {label:'Category', render:function(row){ return row.category || '-'; }},
        {label:'Amount', align:'right', render:function(row){ return formatMoney(firstNumber([row.amount],0)); }},
        {label:'VAT', align:'right', render:function(row){ return firstNumber([row.vatAmount],0) > 0 ? formatMoney(row.vatAmount) : '-'; }},
        {label:'Source', render:function(row){ return labelize(row.source || 'MANUAL'); }},
        {label:'Status', render:function(row){ return labelize(row.status || 'Submitted'); }},
        {label:'Date', render:function(row){ return formatDateOnly(row.expenseDate || row.createdAt); }},
        {label:'Actions', render:function(row){ return actionButtons([
          {label:'Edit', action:'expense-edit', id:row.id, hidden:['VOIDED','REJECTED'].indexOf(String(row.status || '').toUpperCase()) >= 0},
          {label:'Approve', action:'expense-approve', id:row.id, hidden:String(row.status || '').toUpperCase() === 'APPROVED' || expenseNeedsOther(row)},
          {label:'Needs another person', action:'expense-needs-other', id:row.id, hidden:String(row.status || '').toUpperCase() === 'APPROVED' || !expenseNeedsOther(row)},
          {label:'Reject', action:'expense-reject', id:row.id, cls:'danger', hidden:String(row.status || '').toUpperCase() === 'REJECTED'},
          {label:'Attach receipt', action:'expense-receipt', id:row.id},
          {label:'Download receipt', action:'expense-open-receipt', id:row.id, extra:{ receipt:row.latestReceiptId }, hidden:!row.latestReceiptId},
          {label:'Void', action:'expense-void', id:row.id, cls:'danger', hidden:String(row.status || '').toUpperCase() === 'VOIDED'}
        ]); }}
      ], rows, 'No expenses yet.');
      appendPageSubhead(card, 'Expense change history', 'Every edit, approval, receipt and void, with what changed.');
      appendGeneratedTable(card, [
        {label:'Action', render:function(row){ return labelize(row.action || '-'); }},
        {label:'By', render:function(row){ return row.actorName || row.actorEmail || 'System'; }},
        {label:'Expense', render:function(row){ var src = row.afterData || row.beforeData || {}; var amt = firstNumber([row.amount, src.amount],0); return [row.payee || src.payee || row.category || src.category || 'Expense', amt ? formatMoney(amt) : ''].filter(Boolean).join(' · '); }},
        {label:'Change', render:function(row){ return expenseAuditChangeNode(row); }},
        {label:'Reason', render:function(row){ return row.reason || '-'; }},
        {label:'Date', render:function(row){ return formatDateOnly(row.createdAt); }}
      ], logs, gateAudit || 'No expense changes yet.');
      if(window.ChurpayEventRefunds){
        var refunds = make('section','inline-action-card');
        card.appendChild(refunds);
        window.ChurpayEventRefunds.render(refunds,{request:apiRequest});
      }
    }
    function renderAssetsPage(card){
      var rows = firstArrayValue(live.assets, ['assets']).slice(0,120);
      var summary = live.assets && live.assets.summary || {};
      renderMiniCard(card, [
        ['Value today', formatMoney(firstNumber([summary.activeCurrentValue, summary.activeValue],0))],
        ['Cost', formatMoney(firstNumber([summary.activeCost, summary.activeValue],0))],
        ['Active items', formatCount(firstNumber([summary.activeCount, rows.length],0))],
        ['Maintenance', formatCount(firstNumber([summary.maintenanceCount],0))],
        ['Total records', formatCount(firstNumber([summary.count, rows.length],0))]
      ]);
      appendGeneratedTable(card, [
        {label:'Item', render:function(row){
          var title = row.name || 'Asset';
          var note = [row.category, row.assetTag ? 'Tag: ' + row.assetTag : '', row.serialNumber ? 'Serial: ' + row.serialNumber : ''].filter(Boolean).join(' · ');
          return title + (note ? ' · ' + note : '');
        }},
        {label:'Qty', align:'right', render:function(row){ return formatCount(firstNumber([row.quantity],0)); }},
        {label:'Cost', align:'right', render:function(row){ return formatMoney(firstNumber([row.cost, row.bookValue],0)); }},
        {label:'Depreciation', align:'right', render:function(row){ return row.depreciates ? '− ' + formatMoney(firstNumber([row.accumulatedDepreciation],0)) : '-'; }},
        {label:'Value today', align:'right', render:function(row){ return formatMoney(firstNumber([row.currentValue, row.bookValue],0)); }},
        {label:'Fully written off', render:function(row){ return row.depreciates && row.fullyDepreciatedOn ? formatDateOnly(row.fullyDepreciatedOn) : '-'; }},
        {label:'Location', render:function(row){ return row.location || '-'; }},
        {label:'Condition', render:function(row){ return labelize(row.condition || 'Good'); }},
        {label:'Status', render:function(row){ return labelize(row.status || 'Active'); }},
        {label:'Actions', render:function(row){ return actionButtons([
          {label:'Edit', action:'asset-edit', id:row.id, hidden:['RETIRED','DISPOSED','LOST'].indexOf(String(row.status || '').toUpperCase()) >= 0},
          {label:'Retire', action:'asset-retire', id:row.id, cls:'danger', hidden:['RETIRED','DISPOSED','LOST'].indexOf(String(row.status || '').toUpperCase()) >= 0}
        ]); }}
      ], rows, 'No assets recorded yet. Add chairs, sound equipment, instruments, laptops, and furniture here.');
    }
    function renderLiabilitiesPage(card){
      var rows = firstArrayValue(live.liabilities, ['liabilities']).slice(0,120);
      var summary = live.liabilities && live.liabilities.summary || {};
      renderMiniCard(card, [
        ['Outstanding', formatMoney(firstNumber([summary.outstandingTotal],0))],
        ['Open items', formatCount(firstNumber([summary.openCount, rows.length],0))],
        ['Overdue', formatCount(firstNumber([summary.overdueCount],0))],
        ['Total records', formatCount(firstNumber([summary.count, rows.length],0))]
      ]);
      appendGeneratedTable(card, [
        {label:'Obligation', render:function(row){
          var title = row.name || 'Liability';
          var note = [row.category, row.reference ? 'Ref: ' + row.reference : '', row.description].filter(Boolean).join(' · ');
          return title + (note ? ' · ' + note : '');
        }},
        {label:'Creditor', render:function(row){ return row.creditorName || '-'; }},
        {label:'Outstanding', align:'right', render:function(row){ return formatMoney(firstNumber([row.outstandingAmount],0)); }},
        {label:'Due', render:function(row){ return row.dueDate ? formatDateOnly(row.dueDate) : '-'; }},
        {label:'Type', render:function(row){ return labelize(row.liabilityType || 'Other'); }},
        {label:'Status', render:function(row){ return row.isOverdue ? 'Overdue' : labelize(row.status || 'Open'); }},
        {label:'Actions', render:function(row){ return actionButtons([
          {label:'Edit', action:'liability-edit', id:row.id, hidden:['PAID','SETTLED','WRITTEN_OFF'].indexOf(String(row.status || '').toUpperCase()) >= 0},
          {label:'Settle', action:'liability-settle', id:row.id, hidden:['PAID','SETTLED','WRITTEN_OFF'].indexOf(String(row.status || '').toUpperCase()) >= 0},
          {label:'Write off', action:'liability-write-off', id:row.id, cls:'danger', hidden:['PAID','SETTLED','WRITTEN_OFF'].indexOf(String(row.status || '').toUpperCase()) >= 0}
        ]); }}
      ], rows, 'No liabilities recorded yet. Add unpaid bills, loans, supplier balances, payroll obligations, and other money owed here.');
    }
    function renderPayrollPage(card){
      var employees = firstArrayValue(live.payroll, ['employees']).slice(0,40);
      var runs = firstArrayValue(live.payroll, ['runs']).slice(0,40);
      var summary = live.payroll && live.payroll.summary || {};
      var paidRuns = runs.filter(function(row){ return String(row.status || '').toUpperCase() === 'PAID'; });
      renderMiniCard(card, [
        ['Employees', formatCount(employees.length)],
        ['Runs', formatCount(runs.length)],
        ['Draft runs', formatCount(firstNumber([summary.draftRuns, runs.filter(function(row){ return String(row.status || '').toUpperCase() === 'DRAFT'; }).length],0))],
        ['Paid runs', formatCount(paidRuns.length)],
        ['Net this month', formatMoney(firstNumber([summary.netThisMonth, summary.grossThisMonth],0))]
      ]);
      appendGeneratedTable(card, [
        {label:'Run', render:function(row){ return row.title || row.periodLabel || row.id || '-'; }},
        {label:'Period', render:function(row){ return [formatDateOnly(row.periodStart), formatDateOnly(row.periodEnd)].join(' - ') + (row.payDate ? ' · pay ' + formatDateOnly(row.payDate) : ''); }},
        {label:'Gross', align:'right', render:function(row){ return formatMoney(firstNumber([row.grossTotal],0)); }},
        {label:'Deductions', align:'right', render:function(row){ return formatMoney(firstNumber([row.deductionTotal, row.deductionsTotal],0)); }},
        {label:'Net', align:'right', render:function(row){ return formatMoney(firstNumber([row.netTotal, row.netAmount],0)); }},
        {label:'Status', render:function(row){ return labelize(row.status || 'Draft') + (row.selfApproved ? ' · self-approved' : ''); }},
        {label:'Actions', render:function(row){
          return actionButtons([
          {label:'Approve', action:'payroll-approve', id:row.id, hidden:String(row.status || '').toUpperCase() !== 'DRAFT'},
          {label:'Mark paid', action:'payroll-paid', id:row.id, hidden:String(row.status || '').toUpperCase() !== 'APPROVED'},
          {label:'Payslips', action:'payroll-payslip', id:row.id},
          {label:'Print payslips', action:'payroll-payslip-print', id:row.id},
          {label:'Bank CSV', action:'payroll-bank-batch', id:row.id, hidden:['APPROVED','PAID'].indexOf(String(row.status || '').toUpperCase()) < 0}
        ]); }}
      ], runs, 'No payroll runs yet.');
      appendGeneratedTable(card, [
        {label:'Payroll report', render:function(row){ return row.label; }},
        {label:'Status', render:function(row){ return row.value; }}
      ], [
        {label:'EMP201 source', value:paidRuns.length ? formatCount(paidRuns.length) + ' paid run(s) available' : 'No paid runs for EMP201 yet'},
        {label:'Bank batch source', value:runs.filter(function(row){ return ['APPROVED','PAID'].indexOf(String(row.status || '').toUpperCase()) >= 0; }).length ? 'Approved or paid runs available' : 'No bank batch-ready runs'},
        {label:'Payslips', value:runs.length ? 'Open a run to view, print or download each person’s payslip, or all of them' : 'No runs loaded'},
        {label:'Tax certificates', value:'CSV export available from actions'}
      ], 'No payroll reports available yet.');
      appendGeneratedTable(card, [
        {label:'Employee', render:function(row){ return row.fullName || row.name || '-'; }},
        {label:'Employee no.', render:function(row){ return row.employeeNumber || '-'; }},
        {label:'Role', render:function(row){ return row.roleTitle || row.role || '-'; }},
        {label:'Pay type', render:function(row){ return labelize(row.payType || '-'); }},
        {label:'Base salary', align:'right', render:function(row){ return formatMoney(firstNumber([row.baseSalary],0)); }},
        {label:'Status', render:function(row){ return row.active === false || String(row.status || '').toUpperCase() === 'INACTIVE' ? 'Inactive' : 'Active'; }},
        {label:'Contact', render:function(row){ return [row.email, row.phone].filter(Boolean).join(' · ') || '-'; }},
        {label:'Actions', render:function(row){ return actionButtons([{label:'Edit', action:'payroll-employee-edit', id:row.id}]); }}
      ], employees, 'No payroll employees yet.');
      var linkedMembers = new Set(employees.map(function(row){ return String(row.memberId || ''); }).filter(Boolean));
      var availableMembers = arrayOf(live.payrollMemberOptions).filter(function(row){ return row && row.id && !linkedMembers.has(String(row.id)); }).slice(0,80);
      appendPageSubhead(card, 'Add from church members', 'Link an existing member so contact and identity details stay connected to payroll.');
      appendGeneratedTable(card, [
        {label:'Member', render:function(row){ return row.fullName || '-'; }},
        {label:'Member ID', render:function(row){ return row.memberId || '-'; }},
        {label:'Contact', render:function(row){ return [row.email, row.phone].filter(Boolean).join(' · ') || '-'; }},
        {label:'Church role', render:function(row){ return row.volunteerRoles || labelize(row.role || 'Member'); }},
        {label:'Actions', render:function(row){ return actionButtons([{label:'Add to payroll', action:'payroll-member-add', id:row.id}]); }}
      ], availableMembers, 'Every available church member is already linked to payroll.');
    }
    function renderStatementsPage(card){
      loadBankInbox(false); // the Bank inbox cards above this page read it
      var summary = live.statementSummary && live.statementSummary.summary || {};
      var expenseSummary = live.statementSummary && live.statementSummary.expenses && live.statementSummary.expenses.summary || {};
      var importsBlock = live.statementSummary && live.statementSummary.statementImports || {};
      var importHistory = firstArrayValue(importsBlock, ['history']).slice(0,24);
      var importRows = firstArrayValue(importsBlock, ['rows']).slice(0,120);
      renderMiniCard(card, [
        ['Net received (this month)', formatMoney(firstNumber([summary.netReceivedTotal, summary.netTotal],0))],
        ['Income (this month)', formatMoney(firstNumber([summary.incomeTotal, summary.receivedTotal],0))],
        ['Expenses (this month)', formatMoney(firstNumber([expenseSummary.expenseTotal, expenseSummary.total],0))],
        ['Rows (this month)', formatCount(firstNumber([summary.rowCount, summary.count],0))],
        ['Imports (all time)', formatCount(importHistory.length)]
      ]);
      appendGeneratedTable(card, [
        {label:'Metric', render:function(row){ return row.label; }},
        {label:'Value', align:'right', render:function(row){ return row.value; }}
      ], [
        {label:'Statement status', value:labelize(summary.status || 'Loaded')},
        {label:'Pending cash', value:formatMoney(firstNumber([summary.pendingCashAmount],0))},
        {label:'Matched rows', value:formatCount(firstNumber([summary.matchedCount],0))},
        {label:'Unmatched rows', value:formatCount(firstNumber([summary.unmatchedCount],0))}
      ], 'No statement summary yet.');
      var breakdown = live.statementSummary && live.statementSummary.breakdown || {};
      var byFund = arrayOf(breakdown.byFund), byMethod = arrayOf(breakdown.byMethod);
      function providerFeeOf(row){ return firstNumber([row.providerFeeTotal, row.paystackFeeTotal, row.gatewayFeeTotal, row.paymentProviderFeeTotal, row.payfastFeeTotal],0); }
      var statementCols = function(first){ return [
        first,
        {label:'Gross giving', align:'right', render:function(row){ return formatMoney(firstNumber([row.donationTotal],0)); }},
        {label:'ChurPay fee', align:'right', render:function(row){ return formatMoney(firstNumber([row.feeTotal],0)); }},
        {label:'Paystack fee', align:'right', render:function(row){ return formatMoney(providerFeeOf(row)); }},
        {label:'Net to church', align:'right', render:function(row){ return formatMoney(firstNumber([row.netReceivedTotal],0)); }},
        {label:'Member paid', align:'right', render:function(row){ return formatMoney(firstNumber([row.totalCharged],0)); }},
        {label:'Gifts', align:'right', render:function(row){ return formatCount(firstNumber([row.transactionCount],0)); }}
      ]; };
      var ticketsRow = byFund.filter(function(row){ return /^tickets$/i.test(String(row.fundCode || '').trim()) || /^tickets$/i.test(String(row.fundName || '').trim()); })[0];
      if(ticketsRow){
        appendPageSubhead(card, 'Tickets breakdown', formatCount(ticketsRow.transactionCount || 0) + ' ticket payment(s) in this statement range.');
        renderMiniCard(card, [
          ['Ticket giving', formatMoney(firstNumber([ticketsRow.donationTotal],0))],
          ['ChurPay fee', formatMoney(firstNumber([ticketsRow.feeTotal],0))],
          ['Paystack fee', formatMoney(providerFeeOf(ticketsRow))],
          ['Net to church', formatMoney(firstNumber([ticketsRow.netReceivedTotal],0))],
          ['Members paid', formatMoney(firstNumber([ticketsRow.totalCharged],0))]
        ]);
      }
      appendPageSubhead(card, 'By fund', 'Gross giving, each fee, net to church and what members actually paid, per fund.');
      appendGeneratedTable(card, statementCols({label:'Fund', render:function(row){ return row.fundName || row.fundCode || '-'; }}), byFund, 'No statement records for this period.');
      appendPageSubhead(card, 'By method', 'The same split per payment method.');
      appendGeneratedTable(card, statementCols({label:'Method', render:function(row){ return String(row.provider || '-').toUpperCase(); }}), byMethod, 'No statement records for this period.');
      appendPageSubhead(card, 'Import history', 'Every statement import for this church, newest first.');
      appendGeneratedTable(card, [
        {label:'Import', render:function(row){ return row.fileName || 'Statement import'; }},
        {label:'Covers', render:function(row){ return [formatDateOnly(row.firstDate), formatDateOnly(row.lastDate)].filter(Boolean).join(' – ') || '-'; }},
        {label:'Rows', align:'right', render:function(row){ return formatCount(firstNumber([row.rowCount],0)); }},
        {label:'Imported', align:'right', render:function(row){ return formatCount(firstNumber([row.importedCount],0)); }},
        {label:'Needs review', align:'right', render:function(row){ return formatCount(firstNumber([row.matchPendingCount],0)); }},
        {label:'Skipped', align:'right', render:function(row){ return formatCount(firstNumber([row.skippedCount],0)); }},
        {label:'Last activity', render:function(row){ return formatDateTime(row.importedAt); }}
      ], importHistory, 'No statement imports yet.');
      appendPageSubhead(card, 'Reconciliation rows', 'Review imported lines and clear rows matched to an existing finance record.');
      appendGeneratedTable(card, [
        {label:'Date', render:function(row){ return formatDateOnly(row.statementDate || row.transactionDate || row.date); }},
        {label:'Reference / statement text', render:function(row){ return [row.reference, row.description].filter(Boolean).join(' · ') || '-'; }},
        {label:'Money in', align:'right', render:function(row){ return Number(row.incomeAmount || 0) > 0 ? formatMoney(row.incomeAmount) : '-'; }},
        {label:'Money out', align:'right', render:function(row){ return Number(row.expenseAmount || 0) > 0 ? formatMoney(row.expenseAmount) : '-'; }},
        {label:'Status', render:function(row){ return statementImportStatusMeta(row).label; }},
        {label:'Review note', render:function(row){ return statementImportStatusMeta(row).note; }},
        {label:'Posted / allocation', render:function(row){ return statementImportPostedLabel(row) || [row.fundName, row.incomeCategory, row.expenseCategory].filter(Boolean).join(' · ') || 'No allocation'; }},
        {label:'Action', render:function(row){ return actionButtons([
          {label:'Clear match', action:'statement-clear', id:row.id, hidden:String(row.importStatus || '').toUpperCase() !== 'MATCH_PENDING'}
        ]); }}
      ], importRows, 'No imported statement rows saved for this period.');
    }
    function startOfMonthIsoLocal(){
      var now = new Date();
      return now.getFullYear() + '-' + String(now.getMonth() + 1).padStart(2, '0') + '-01';
    }
    function betaReadFinanceReportPeriodPrefs(){
      try{
        var raw = window.localStorage && window.localStorage.getItem('churpay.financeReports.period');
        var parsed = raw ? JSON.parse(raw) : {};
        var periodType = ['MONTH','QUARTER','FINANCIAL_YEAR','CUSTOM'].indexOf(parsed.periodType) >= 0 ? parsed.periodType : 'MONTH';
        var financialYearStartMonth = Math.min(12, Math.max(1, Number(parsed.financialYearStartMonth || 1) || 1));
        return { periodType:periodType, financialYearStartMonth:financialYearStartMonth };
      }catch(_err){
        return { periodType:'MONTH', financialYearStartMonth:1 };
      }
    }
    function betaSaveFinanceReportPeriodPrefs(filters){
      try{
        var periodType = ['MONTH','QUARTER','FINANCIAL_YEAR','CUSTOM'].indexOf(filters && filters.periodType) >= 0 ? filters.periodType : 'MONTH';
        var financialYearStartMonth = Math.min(12, Math.max(1, Number(filters && filters.financialYearStartMonth || 1) || 1));
        window.localStorage && window.localStorage.setItem('churpay.financeReports.period', JSON.stringify({ periodType:periodType, financialYearStartMonth:financialYearStartMonth }));
      }catch(_err){}
    }
    function betaIsoDateFromParts(year, monthIndex, day){
      return year + '-' + String(monthIndex + 1).padStart(2, '0') + '-' + String(day).padStart(2, '0');
    }
    function betaLastDayOfMonth(year, monthIndex){
      return new Date(year, monthIndex + 1, 0).getDate();
    }
    function betaFinanceReportPresetRange(periodType, financialYearStartMonth){
      var now = new Date();
      var monthIndex = now.getMonth();
      var year = now.getFullYear();
      var startMonthIndex = Math.min(12, Math.max(1, Number(financialYearStartMonth || 1) || 1)) - 1;
      if(periodType === 'FINANCIAL_YEAR'){
        var startYear = monthIndex >= startMonthIndex ? year : year - 1;
        var endMonthIndex = (startMonthIndex + 11) % 12;
        var endYear = startMonthIndex === 0 ? startYear : startYear + 1;
        return {
          from:betaIsoDateFromParts(startYear, startMonthIndex, 1),
          to:betaIsoDateFromParts(endYear, endMonthIndex, betaLastDayOfMonth(endYear, endMonthIndex))
        };
      }
      if(periodType === 'QUARTER'){
        var monthsSinceFyStart = (monthIndex - startMonthIndex + 12) % 12;
        var quarterStartMonthIndex = (startMonthIndex + Math.floor(monthsSinceFyStart / 3) * 3) % 12;
        var quarterStartYear = quarterStartMonthIndex <= monthIndex ? year : year - 1;
        var quarterEndMonthIndex = (quarterStartMonthIndex + 2) % 12;
        var quarterEndYear = quarterEndMonthIndex >= quarterStartMonthIndex ? quarterStartYear : quarterStartYear + 1;
        return {
          from:betaIsoDateFromParts(quarterStartYear, quarterStartMonthIndex, 1),
          to:betaIsoDateFromParts(quarterEndYear, quarterEndMonthIndex, betaLastDayOfMonth(quarterEndYear, quarterEndMonthIndex))
        };
      }
      return {
        from:startOfMonthIsoLocal(),
        to:betaIsoDateFromParts(year, monthIndex, betaLastDayOfMonth(year, monthIndex))
      };
    }
    function betaApplyFinanceReportPeriodPreset(filters){
      var next = {};
      Object.keys(filters || {}).forEach(function(key){ next[key] = filters[key]; });
      next.periodType = ['MONTH','QUARTER','FINANCIAL_YEAR','CUSTOM'].indexOf(next.periodType) >= 0 ? next.periodType : 'MONTH';
      next.financialYearStartMonth = Math.min(12, Math.max(1, Number(next.financialYearStartMonth || 1) || 1));
      if(next.periodType !== 'CUSTOM'){
        var range = betaFinanceReportPresetRange(next.periodType, next.financialYearStartMonth);
        next.from = range.from;
        next.to = range.to;
      }
      return next;
    }
    function defaultFinanceReportFilters(){
      var saved = betaReadFinanceReportPeriodPrefs();
      return { from:startOfMonthIsoLocal(), to:isoTodayLocal(), fundId:'', status:'FINALIZED', periodType:saved.periodType || 'MONTH', financialYearStartMonth:saved.financialYearStartMonth || 1 };
    }
    function financeReportsState(){
      if(!live.financeReports){
        live.financeReports = { filters:{}, financePack:null, accountingWorkbook:null, loading:false, loaded:false, error:'' };
      }
      if(!live.financeReports.filters) live.financeReports.filters = {};
      var defaults = defaultFinanceReportFilters();
      Object.keys(defaults).forEach(function(key){
        if(typeof live.financeReports.filters[key] === 'undefined') live.financeReports.filters[key] = defaults[key];
      });
      live.financeReports.filters = betaApplyFinanceReportPeriodPreset(live.financeReports.filters);
      return live.financeReports;
    }
    function financeReportQuery(){
      var state = financeReportsState();
      var filters = state.filters || {};
      return {
        from:String(filters.from || '').trim() || startOfMonthIsoLocal(),
        to:String(filters.to || '').trim() || isoTodayLocal(),
        fundId:String(filters.fundId || '').trim(),
        status:String(filters.status || 'FINALIZED').trim() || 'FINALIZED'
      };
    }
    function betaFinancePackRows(pack, key){
      return Array.isArray(pack && pack[key]) ? pack[key] : [];
    }
    function betaFinanceSourceLabel(row){
      var source = String(row && (row.paymentSource || row.source || '') || '').trim();
      if(!source) source = 'Payment';
      return labelize(source, 'Payment');
    }
    function betaReportStatusTone(value){
      var raw = String(value || '').toLowerCase();
      if(raw.indexOf('fail') >= 0 || raw.indexOf('reject') >= 0 || raw.indexOf('unmatch') >= 0 || raw.indexOf('variance') >= 0) return 'bad';
      if(raw.indexOf('cleared') >= 0 || raw.indexOf('match') >= 0 || raw.indexOf('paid') >= 0 || raw.indexOf('confirm') >= 0 || raw.indexOf('balanced') >= 0 || raw.indexOf('complete') >= 0) return 'ok';
      return 'warn';
    }
    function readFinanceReportFiltersFromForm(form){
      var state = financeReportsState();
      if(!form) return financeReportQuery();
      state.filters = {
        from:String((form.querySelector('[name="from"]') || {}).value || '').trim() || startOfMonthIsoLocal(),
        to:String((form.querySelector('[name="to"]') || {}).value || '').trim() || isoTodayLocal(),
        periodType:String((form.querySelector('[name="periodType"]') || {}).value || 'MONTH').trim() || 'MONTH',
        financialYearStartMonth:Number((form.querySelector('[name="financialYearStartMonth"]') || {}).value || 1) || 1,
        fundId:String((form.querySelector('[name="fundId"]') || {}).value || '').trim(),
        status:String((form.querySelector('[name="status"]') || {}).value || 'FINALIZED').trim() || 'FINALIZED'
      };
      state.filters = betaApplyFinanceReportPeriodPreset(state.filters);
      betaSaveFinanceReportPeriodPrefs(state.filters);
      state.loaded = false;
      return financeReportQuery();
    }
    function loadBetaFinanceReports(){
      var state = financeReportsState();
      var query = financeReportQuery();
      state.loading = true;
      state.error = '';
      refreshActiveSectionPage();
      var queryString = buildQuery(query);
      var errors = [];
      function catchReport(label){
        return function(err){
          errors.push(label + ': ' + ((err && err.message) || 'unavailable'));
          return null;
        };
      }
      var annualYear = Number(String(query.from || query.to || '').slice(0,4)) || new Date().getFullYear();
      return Promise.all([
        apiRequest('/api/admin/reports/finance-pack' + queryString).catch(catchReport('Finance pack')),
        apiRequest('/api/admin/reports/accounting-workbook' + queryString).catch(catchReport('Accounting workbook')),
        apiRequest('/api/admin/reports/annual-summary' + buildQuery({ year:annualYear })).catch(function(err){ return { unavailable:true, error:(err && err.message) || 'unavailable', year:annualYear, months:[], summary:{} }; })
      ]).then(function(results){
        if(results[0]) state.financePack = results[0];
        if(results[1]) state.accountingWorkbook = results[1];
        if(results[2]) state.annualSummary = results[2];
        state.loading = false;
        state.loaded = true;
        state.error = errors.join(' ');
        refreshActiveSectionPage();
        return state;
      });
    }
    function financeReportActionWithBusy(button, busyText, fn){
      var original = button.textContent;
      button.disabled = true;
      button.textContent = busyText;
      return Promise.resolve().then(fn).then(function(result){
        button.disabled = false;
        button.textContent = original;
        return result;
      }, function(err){
        button.disabled = false;
        button.textContent = original;
        showToast((err && err.message) || 'Report action failed.');
      });
    }
    function renderFinanceReportFilters(card, state){
      var panel = make('details','finance-report-filter-panel');
      var summary = make('summary','', 'Change period');
      panel.appendChild(summary);
      var form = make('form','finance-report-filters');
      var filters = financeReportQuery();
      var savedFilters = financeReportsState().filters || {};
      function field(label, name, input){
        var wrap = make('label','field');
        wrap.appendChild(make('span','', label));
        input.name = name;
        wrap.appendChild(input);
        form.appendChild(wrap);
        return input;
      }
      var period = make('select');
      [
        { label:'Monthly', value:'MONTH' },
        { label:'Quarterly', value:'QUARTER' },
        { label:'Financial year', value:'FINANCIAL_YEAR' },
        { label:'Custom period', value:'CUSTOM' }
      ].forEach(function(option){
        var opt = make('option','', option.label);
        opt.value = option.value;
        if(String(option.value) === String(savedFilters.periodType || 'MONTH')) opt.selected = true;
        period.appendChild(opt);
      });
      field('Period', 'periodType', period);
      var fyStart = make('select');
      [
        ['January','1'],
        ['February','2'],
        ['March','3'],
        ['April','4'],
        ['May','5'],
        ['June','6'],
        ['July','7'],
        ['August','8'],
        ['September','9'],
        ['October','10'],
        ['November','11'],
        ['December','12']
      ].forEach(function(option){
        var opt = make('option','', option[0]);
        opt.value = option[1];
        if(String(option[1]) === String(savedFilters.financialYearStartMonth || 1)) opt.selected = true;
        fyStart.appendChild(opt);
      });
      field('Year starts', 'financialYearStartMonth', fyStart);
      var from = make('input');
      from.type = 'date';
      from.value = filters.from;
      field('From', 'from', from);
      var to = make('input');
      to.type = 'date';
      to.value = filters.to;
      field('To', 'to', to);
      var fund = make('select');
      [{ label:'All funds', value:'' }].concat(fundSelectOptions()).forEach(function(option){
        var opt = make('option','', option.label);
        opt.value = option.value;
        if(String(option.value) === String(filters.fundId || '')) opt.selected = true;
        fund.appendChild(opt);
      });
      field('Fund', 'fundId', fund);
      var status = make('select');
      [
        { label:'Paid and confirmed', value:'FINALIZED' },
        { label:'All statuses', value:'ALL' },
        { label:'Paid', value:'PAID' },
        { label:'Confirmed', value:'CONFIRMED' },
        { label:'Pending', value:'PENDING' },
        { label:'Prepared', value:'PREPARED' },
        { label:'Rejected', value:'REJECTED' },
        { label:'Refunded', value:'REFUNDED' }
      ].forEach(function(option){
        var opt = make('option','', option.label);
        opt.value = option.value;
        if(String(option.value) === String(filters.status || 'FINALIZED')) opt.selected = true;
        status.appendChild(opt);
      });
      field('Status', 'status', status);
      var actions = make('div','finance-report-actions');
      var apply = make('button','btn primary', state.loading ? 'Applying...' : 'Apply');
      apply.type = 'submit';
      apply.disabled = !!state.loading;
      actions.appendChild(apply);
      form.appendChild(actions);
      form.addEventListener('submit', function(ev){
        ev.preventDefault();
        readFinanceReportFiltersFromForm(form);
        loadBetaFinanceReports();
      });
      function syncPeriodPreset(){
        var current = financeReportsState();
        current.filters = betaApplyFinanceReportPeriodPreset({
          from:String(from.value || '').trim(),
          to:String(to.value || '').trim(),
          periodType:String(period.value || 'MONTH').trim() || 'MONTH',
          financialYearStartMonth:Number(fyStart.value || 1) || 1,
          fundId:String(fund.value || '').trim(),
          status:String(status.value || 'FINALIZED').trim() || 'FINALIZED'
        });
        betaSaveFinanceReportPeriodPrefs(current.filters);
        from.value = current.filters.from || '';
        to.value = current.filters.to || '';
        period.value = current.filters.periodType || 'MONTH';
        fyStart.value = String(current.filters.financialYearStartMonth || 1);
      }
      period.addEventListener('change', syncPeriodPreset);
      fyStart.addEventListener('change', syncPeriodPreset);
      [from, to].forEach(function(input){
        input.addEventListener('change', function(){
          period.value = 'CUSTOM';
          var current = financeReportsState();
          current.filters = {
            from:String(from.value || '').trim() || startOfMonthIsoLocal(),
            to:String(to.value || '').trim() || isoTodayLocal(),
            periodType:'CUSTOM',
            financialYearStartMonth:Number(fyStart.value || 1) || 1,
            fundId:String(fund.value || '').trim(),
            status:String(status.value || 'FINALIZED').trim() || 'FINALIZED'
          };
          betaSaveFinanceReportPeriodPrefs(current.filters);
        });
      });
      panel.appendChild(form);
      card.appendChild(panel);
    }
    function exportBetaAccountingWorkbookCsv(){
      var query = financeReportQuery();
      var from = query.from || 'from';
      var to = query.to || 'to';
      query.format = 'csv';
      query.limit = '50000';
      return downloadAuthenticatedText('/api/admin/reports/accounting-workbook' + buildQuery(query), 'accounting-workbook-' + from + '-to-' + to + '.csv', 'text/csv;charset=utf-8').then(function(){
        showToast('Accounting workbook CSV downloaded.');
      });
    }
    function betaFinancePackCsvEscape(value){
      var raw = String(value == null ? '' : value);
      var text = (typeof value === 'string' && /^[\s]*[=+\-@]/.test(raw)) ? "'" + raw : raw;
      return /[",\n\r]/.test(text) ? '"' + text.replace(/"/g, '""') + '"' : text;
    }
    function betaFinancePackCsvText(pack){
      pack = pack || {};
      var lines = [];
      function addSection(title, headers, rows, mapper){
        lines.push([title].map(betaFinancePackCsvEscape).join(','));
        lines.push(headers.map(betaFinancePackCsvEscape).join(','));
        arrayOf(rows).forEach(function(row){ lines.push(mapper(row).map(betaFinancePackCsvEscape).join(',')); });
        lines.push('');
      }
      var summary = pack.summary || {};
      var fees = Number(summary.platformFees || 0) + Number(summary.providerFees || 0);
      addSection('Summary', ['Metric','Value'], [
        ['Gross giving', summary.grossGiving || 0],
        ['Net to church', summary.netToChurch || 0],
        ['Fees', fees],
        ['Expenses', summary.expenseTotal || 0],
        ['Active asset value', summary.assetBookValue || 0],
        ['Liability outstanding', summary.liabilityOutstanding || 0],
        ['Surplus / deficit', summary.surplus || 0],
        ['Forms outstanding', summary.formOutstanding || 0]
      ], function(row){ return row; });
      addSection('Funds', ['Fund','Gross','Fees','Net','Count'], betaFinancePackRows(pack, 'byFund'), function(row){ return [row.fundName || row.fundCode || 'Fund', row.gross, row.fees, row.net, row.count]; });
      addSection('Methods', ['Source','Gross','Fees','Net','Count'], betaFinancePackRows(pack, 'bySource'), function(row){ return [betaFinanceSourceLabel(row), row.gross, row.fees, row.net, row.count]; });
      addSection('Projects', ['Project','Raised','Target','Remaining','Count'], betaFinancePackRows(pack, 'projects'), function(row){ return [row.title || 'Project', row.gross, row.targetAmount == null ? '' : row.targetAmount, row.remaining == null ? '' : row.remaining, row.count]; });
      addSection('Forms', ['Form','Due','Paid','Outstanding','Submissions'], betaFinancePackRows(pack, 'forms'), function(row){ return [row.title || 'Form', row.amountDue, row.paidAmount, row.outstanding, row.submissions]; });
      addSection('Expenses', ['Category','Amount','Rows'], betaFinancePackRows(pack, 'expensesByCategory'), function(row){ return [row.category || 'Uncategorised', row.amount, row.count]; });
      addSection('Assets', ['Asset','Category','Quantity','Unit value','Book value','Location','Condition','Status'], betaFinancePackRows(pack, 'assets'), function(row){ return [row.name || 'Asset', row.category || '', row.quantity || 0, row.unitCost || 0, row.bookValue || 0, row.location || '', row.condition || '', row.status || '']; });
      addSection('Liabilities', ['Name','Category','Creditor','Original','Outstanding','Due','Type','Status'], betaFinancePackRows(pack, 'liabilities'), function(row){ return [row.name || 'Liability', row.category || '', row.creditorName || '', row.originalAmount || 0, row.outstandingAmount || 0, row.dueDate || '', row.liabilityType || '', row.isOverdue ? 'OVERDUE' : row.status || '']; });
      addSection('Recent giving', ['Reference','Giver','Fund','Gross','Net','Status'], betaFinancePackRows(pack, 'recentRows'), function(row){ return [row.reference, row.payerName, row.fundName, row.amountGross || row.amount, row.churchNetAmount || row.amount, row.status]; });
      return lines.join('\n');
    }
    function exportBetaFinancePackCsv(){
      return loadBetaFinanceReports().then(function(state){
        if(!state.financePack) throw new Error('Finance pack is still loading.');
        downloadTextFile('church-finance-pack-' + isoTodayLocal() + '.csv', betaFinancePackCsvText(state.financePack), 'text/csv;charset=utf-8');
        showToast('Finance pack export downloaded.');
      });
    }
    function htmlEscape(value){
      return String(value == null ? '' : value).replace(/[&<>"']/g, function(ch){
        return ({ '&':'&amp;', '<':'&lt;', '>':'&gt;', '"':'&quot;', "'":'&#39;' })[ch];
      });
    }
    function betaPrintTable(title, headers, rows, mapper){
      var body = arrayOf(rows).map(function(row){
        return '<tr>' + mapper(row).map(function(value){ return '<td>' + htmlEscape(value) + '</td>'; }).join('') + '</tr>';
      }).join('');
      if(!body) body = '<tr><td colspan="' + headers.length + '">Nothing listed for this period.</td></tr>';
      return '<section><h2>' + htmlEscape(title) + '</h2><table><thead><tr>' + headers.map(function(head){ return '<th>' + htmlEscape(head) + '</th>'; }).join('') + '</tr></thead><tbody>' + body + '</tbody></table></section>';
    }
    function betaStatementAmountCell(value){
      return formatMoney(firstNumber([value], 0));
    }
    function betaWorkbookTrialRows(workbook){
      return betaFinancePackRows(workbook, 'trialBalance');
    }
    function betaTrialRowAmount(row){
      return firstNumber([row && row.balance], 0);
    }
    function betaTrialExact(workbook, accountCode){
      return betaWorkbookTrialRows(workbook).filter(function(row){
        return String(row.accountCode || '') === String(accountCode || '');
      }).reduce(function(sum, row){ return sum + betaTrialRowAmount(row); }, 0);
    }
    function betaTrialCreditMovement(workbook, accountCode){
      var balance = betaTrialExact(workbook, accountCode);
      return Math.max(0, -balance);
    }
    function betaTrialDebitMovement(workbook, accountCode){
      var balance = betaTrialExact(workbook, accountCode);
      return Math.max(0, balance);
    }
    function betaStatementRowsSum(rows){
      return arrayOf(rows).reduce(function(sum, row){ return sum + firstNumber([row && row.amount], 0); }, 0);
    }
    function buildBetaFinancialStatementData(pack, workbook){
      pack = pack || {};
      workbook = workbook || {};
      var packSummary = pack.summary || {};
      var accountingSummary = workbook.summary || {};
      var feesFallback = Number(packSummary.platformFees || 0) + Number(packSummary.providerFees || 0);
      var givingIncome = betaTrialCreditMovement(workbook, '4000') || firstNumber([packSummary.grossGiving], 0);
      var otherIncome = betaTrialCreditMovement(workbook, '4100');
      var refundReversals = betaTrialDebitMovement(workbook, '4200');
      var churchExpenses = betaTrialDebitMovement(workbook, '5000') || firstNumber([packSummary.expenseTotal], 0);
      var providerFees = betaTrialDebitMovement(workbook, '6100') || feesFallback;
      var totalIncome = givingIncome + otherIncome;
      var totalExpenditure = refundReversals + churchExpenses + providerFees;
      var surplus = totalIncome - totalExpenditure;
      var bankBook = firstNumber([accountingSummary.closingBookBalance], 0);
      var bankAsset = Math.max(0, bankBook);
      var bankOverdraft = Math.max(0, -bankBook);
      var clearing = betaTrialExact(workbook, '1100');
      var clearingAsset = Math.max(0, clearing);
      var clearingLiability = Math.max(0, -clearing);
      var liabilityRows = betaWorkbookTrialRows(workbook).filter(function(row){
        return /^2/.test(String(row.accountCode || ''));
      }).map(function(row){
        var amount = Math.max(0, -betaTrialRowAmount(row));
        return { label:[row.accountCode, row.accountName || 'Liability'].filter(Boolean).join(' '), amount:amount };
      }).filter(function(row){ return row.amount > 0; });
      var registeredLiabilityRows = betaFinancePackRows(pack, 'liabilities').map(function(row){
        return {
          label:[row.category, row.name || 'Registered liability', row.creditorName ? '(' + row.creditorName + ')' : ''].filter(Boolean).join(' '),
          amount:firstNumber([row.outstandingAmount], 0)
        };
      }).filter(function(row){ return row.amount > 0; });
      if(bankOverdraft > 0) liabilityRows.unshift({ label:'Bank overdraft / negative bank book balance', amount:bankOverdraft });
      if(clearingLiability > 0) liabilityRows.unshift({ label:'Paystack clearing payable / negative clearing', amount:clearingLiability });
      var statementLiabilityRows = registeredLiabilityRows.concat(liabilityRows);
      var capturedLiabilities = betaStatementRowsSum(statementLiabilityRows);
      var assets = [
        { label:'Church bank account - book balance', amount:bankAsset },
        { label:'Paystack clearing - funds awaiting payout', amount:clearingAsset }
      ].concat(betaFinancePackRows(pack, 'assets').map(function(row){
        return {
          label:[row.category, row.name || 'Church asset', row.location ? '(' + row.location + ')' : ''].filter(Boolean).join(' '),
          amount:firstNumber([row.bookValue], 0)
        };
      }));
      var totalAssets = betaStatementRowsSum(assets);
      var totalLiabilities = capturedLiabilities;
      var netAssets = totalAssets - totalLiabilities;
      var fundRows = betaFinancePackRows(workbook, 'fundBalances').map(function(row){
        return { label:row.fundName || row.fundCode || 'Fund', amount:firstNumber([row.closing], 0) };
      });
      var restrictedFunds = betaStatementRowsSum(fundRows);
      var generalReserve = netAssets - restrictedFunds;
      if(Math.abs(generalReserve) >= 0.01 || !fundRows.length){
        fundRows.push({ label:'General reserve / unrestricted net assets', amount:generalReserve });
      }
      return {
        incomeRows:[
          { label:'Giving income', amount:givingIncome },
          { label:'Other income', amount:otherIncome },
          { label:'Total income', amount:totalIncome, total:true },
          { label:'Giving refunds and reversals', amount:refundReversals },
          { label:'Payment provider fees', amount:providerFees },
          { label:'Church expenses', amount:churchExpenses },
          { label:'Total expenditure', amount:totalExpenditure, total:true },
          { label:'Surplus / deficit for the period', amount:surplus, total:true }
        ],
        assetRows:assets.concat([{ label:'Total assets', amount:totalAssets, total:true }]),
        liabilityRows:(statementLiabilityRows.length ? statementLiabilityRows : [{ label:'Captured liabilities', amount:0 }]).concat([{ label:'Total liabilities', amount:totalLiabilities, total:true }]),
        netAssetRows:[
          { label:'Total assets', amount:totalAssets },
          { label:'Less total liabilities', amount:totalLiabilities },
          { label:'Net assets', amount:netAssets, total:true }
        ],
        fundRows:fundRows.concat([{ label:'Total fund balances / net assets', amount:netAssets, total:true }]),
        cashRows:[
          { label:'Opening bank book balance', amount:firstNumber([accountingSummary.openingBalance], 0) },
          { label:'Money in', amount:firstNumber([accountingSummary.moneyIn], 0) },
          { label:'Money out', amount:firstNumber([accountingSummary.moneyOut], 0) },
          { label:'Closing bank book balance', amount:bankBook, total:true },
          { label:'Latest imported statement balance', amount:accountingSummary.statementBalance == null ? null : accountingSummary.statementBalance },
          { label:'Bank variance', amount:accountingSummary.bankVariance == null ? null : accountingSummary.bankVariance }
        ],
        totals:{ totalIncome:totalIncome, totalExpenditure:totalExpenditure, surplus:surplus, totalAssets:totalAssets, totalLiabilities:totalLiabilities, netAssets:netAssets },
        notes:[
          'Assets include bank book balance, positive Paystack clearing, and active items captured in the church asset register.',
          'Liabilities include open items captured in the church liability register plus 2xxx liability accounts and negative bank or Paystack clearing balances.',
          'Loans, unpaid bills, PAYE/UIF/VAT, staff accruals, deposits held, supplier balances, and other obligations should be captured in the liability register for a complete statement of financial position.',
          'This pack is management accounts for church leadership and accountant review, not audited or statutory financial statements by itself.'
        ]
      };
    }
    function betaStatementTable(title, rows){
      return betaPrintTable(title, ['Line', 'Amount'], rows, function(row){
        return [row.label || '-', row.amount == null ? '-' : betaStatementAmountCell(row.amount)];
      });
    }
    function writeBetaPrintPlaceholder(popup, title, message){
      if(!popup) return;
      try{
        popup.document.open();
        popup.document.write('<!doctype html><html><head><meta charset="utf-8"><title>' + htmlEscape(title) + '</title><style>body{font-family:Arial,sans-serif;background:#fff;color:#111827;margin:32px}main{max-width:620px;margin:0 auto;padding-top:18vh}h1{font-size:24px;margin:0 0 8px}p{color:#667085;line-height:1.5}.btn{display:inline-flex;margin-top:16px;border:1px solid #d0d5dd;border-radius:999px;background:#fff;color:#111827;padding:10px 16px;font-weight:700;cursor:pointer}</style></head><body><main><h1>' + htmlEscape(title) + '</h1><p>' + htmlEscape(message) + '</p><button class="btn" onclick="window.close()">Close</button></main></body></html>');
        popup.document.close();
        popup.focus();
      }catch(_err){}
    }
    function printBetaFinancePack(popup){
      return loadBetaFinanceReports().then(function(state){
        var pack = state.financePack || null;
        if(!pack) throw new Error('Finance pack is still loading.');
        var summary = pack.summary || {};
        var query = financeReportQuery();
        var churchName = live.church && live.church.name || 'Church';
        var fees = Number(summary.platformFees || 0) + Number(summary.providerFees || 0);
        var metrics = [
          ['Gross giving', formatMoney(summary.grossGiving || 0)],
          ['Net to church', formatMoney(summary.netToChurch || 0)],
          ['Fees', formatMoney(fees)],
          ['Expenses', formatMoney(summary.expenseTotal || 0)],
          ['Active assets', formatMoney(summary.assetBookValue || 0)],
          ['Liabilities', formatMoney(summary.liabilityOutstanding || 0)],
          ['Surplus / deficit', formatMoney(summary.surplus || 0)],
          ['Forms outstanding', formatMoney(summary.formOutstanding || 0)]
        ].map(function(row){ return '<div><span>' + htmlEscape(row[0]) + '</span><strong>' + htmlEscape(row[1]) + '</strong></div>'; }).join('');
        var sections = [
          betaPrintTable('Funds', ['Fund','Gross','Fees','Net','Count'], betaFinancePackRows(pack, 'byFund'), function(row){ return [row.fundName || row.fundCode || 'Fund', formatMoney(row.gross), formatMoney(row.fees), formatMoney(row.net), formatCount(row.count || 0)]; }),
          betaPrintTable('Methods', ['Source','Gross','Fees','Net','Count'], betaFinancePackRows(pack, 'bySource'), function(row){ return [betaFinanceSourceLabel(row), formatMoney(row.gross), formatMoney(row.fees), formatMoney(row.net), formatCount(row.count || 0)]; }),
          betaPrintTable('Projects', ['Project','Raised','Target','Remaining','Count'], betaFinancePackRows(pack, 'projects'), function(row){ return [row.title || 'Project', formatMoney(row.gross), row.targetAmount == null ? '-' : formatMoney(row.targetAmount), row.remaining == null ? '-' : formatMoney(row.remaining), formatCount(row.count || 0)]; }),
          betaPrintTable('Forms and events', ['Form','Due','Paid','Outstanding','Submissions'], betaFinancePackRows(pack, 'forms'), function(row){ return [row.title || 'Form', formatMoney(row.amountDue), formatMoney(row.paidAmount), formatMoney(row.outstanding), formatCount(row.submissions || 0)]; }),
          betaPrintTable('Expense categories', ['Category','Amount','Rows'], betaFinancePackRows(pack, 'expensesByCategory'), function(row){ return [row.category || 'Uncategorised', formatMoney(row.amount), formatCount(row.count || 0)]; }),
          betaPrintTable('Church assets', ['Asset','Category','Qty','Book value','Location','Condition'], betaFinancePackRows(pack, 'assets'), function(row){ return [row.name || 'Asset', row.category || '-', formatCount(row.quantity || 0), formatMoney(row.bookValue || 0), row.location || '-', labelize(row.condition || 'Good')]; }),
          betaPrintTable('Church liabilities', ['Name','Creditor','Outstanding','Due','Type','Status'], betaFinancePackRows(pack, 'liabilities'), function(row){ return [row.name || 'Liability', row.creditorName || '-', formatMoney(row.outstandingAmount || 0), row.dueDate ? formatDateOnly(row.dueDate) : '-', labelize(row.liabilityType || 'Other'), row.isOverdue ? 'Overdue' : labelize(row.status || 'Open')]; })
        ].join('');
        popup = popup || window.open('', '_blank');
        if(!popup) throw new Error('Allow popups to print the finance pack.');
        var html = '<!doctype html><html><head><meta charset="utf-8"><title>Churpay finance pack</title><style>body{font-family:Arial,sans-serif;background:#fff;color:#111827;margin:32px}.print-bar{display:flex;align-items:center;justify-content:space-between;gap:12px;margin:0 0 18px;padding:12px 14px;border:1px solid #e5e7eb;border-radius:12px;background:#f9fafb}.print-bar span{color:#667085;font-size:12px}.print-bar button{border:0;border-radius:999px;background:#09a895;color:#fff;padding:10px 16px;font-weight:800;cursor:pointer}h1{font-size:26px;margin:0 0 4px}p{color:#667085;margin:0 0 18px}.metrics{display:grid;grid-template-columns:repeat(3,1fr);gap:10px;margin:20px 0}.metrics div{border:1px solid #e5e7eb;border-radius:10px;padding:12px}.metrics span{display:block;color:#667085;font-size:11px;text-transform:uppercase;font-weight:700}.metrics strong{display:block;font-size:18px;margin-top:4px}section{break-inside:avoid;margin-top:24px}h2{font-size:16px;margin:0 0 8px}table{width:100%;border-collapse:collapse;font-size:12px}th,td{border-bottom:1px solid #e5e7eb;text-align:left;padding:8px 6px}th{color:#667085;font-size:10px;text-transform:uppercase}.note{margin-top:20px;font-size:11px;color:#667085}@media print{body{margin:18mm}.print-bar{display:none}.metrics{grid-template-columns:repeat(3,1fr)}}@media(max-width:760px){.metrics{grid-template-columns:1fr}}</style></head><body><div class="print-bar"><span>Finance pack is ready.</span><button onclick="window.print()">Print</button></div><h1>' + htmlEscape(churchName) + ' finance pack</h1><p>' + htmlEscape(query.from) + ' to ' + htmlEscape(query.to) + ' · Generated ' + htmlEscape(formatDateTime(new Date().toISOString())) + '</p><div class="metrics">' + metrics + '</div>' + sections + '<p class="note">Churpay report for board and accountant review. This is not statutory financial-statement sign-off by itself.</p></body></html>';
        popup.document.open();
        popup.document.write(html);
        popup.document.close();
        popup.focus();
        window.setTimeout(function(){ try{ popup.print(); }catch(_err){} }, 300);
        showToast('Finance pack print view opened.');
      });
    }
    function printBetaFinancialStatements(popup){
      return loadBetaFinanceReports().then(function(state){
        var pack = state.financePack || {};
        var workbook = state.accountingWorkbook || {};
        var statements = buildBetaFinancialStatementData(pack, workbook);
        var query = financeReportQuery();
        var churchName = live.church && live.church.name || 'Church';
        popup = popup || window.open('', '_blank');
        if(!popup) throw new Error('Allow popups to open the financial statements.');
        var metrics = [
          ['Surplus / deficit', formatMoney(statements.totals.surplus)],
          ['Total assets', formatMoney(statements.totals.totalAssets)],
          ['Total liabilities', formatMoney(statements.totals.totalLiabilities)],
          ['Net assets', formatMoney(statements.totals.netAssets)]
        ].map(function(row){ return '<div><span>' + htmlEscape(row[0]) + '</span><strong>' + htmlEscape(row[1]) + '</strong></div>'; }).join('');
        var sections = [
          betaStatementTable('Statement of income and expenditure', statements.incomeRows),
          betaStatementTable('Statement of financial position - assets', statements.assetRows),
          betaStatementTable('Statement of financial position - liabilities', statements.liabilityRows),
          betaStatementTable('Net assets', statements.netAssetRows),
          betaStatementTable('Fund movement and reserves', statements.fundRows),
          betaStatementTable('Cash flow / cashbook summary', statements.cashRows),
          betaPrintTable('Notes', ['Note'], statements.notes.map(function(note){ return { note:note }; }), function(row){ return [row.note]; })
        ].join('');
        var html = '<!doctype html><html><head><meta charset="utf-8"><title>Churpay financial statements</title><style>body{font-family:Arial,sans-serif;background:#fff;color:#111827;margin:32px}.print-bar{display:flex;align-items:center;justify-content:space-between;gap:12px;margin:0 0 18px;padding:12px 14px;border:1px solid #e5e7eb;border-radius:12px;background:#f9fafb}.print-bar span{color:#667085;font-size:12px}.print-bar button{border:0;border-radius:999px;background:#09a895;color:#fff;padding:10px 16px;font-weight:800;cursor:pointer}.eyebrow{font-size:11px;font-weight:800;text-transform:uppercase;letter-spacing:.08em;color:#09a895;margin:0 0 6px}h1{font-size:28px;margin:0 0 4px}p{color:#667085;margin:0 0 18px}.metrics{display:grid;grid-template-columns:repeat(4,1fr);gap:10px;margin:20px 0}.metrics div{border:1px solid #e5e7eb;border-radius:10px;padding:12px}.metrics span{display:block;color:#667085;font-size:11px;text-transform:uppercase;font-weight:700}.metrics strong{display:block;font-size:18px;margin-top:4px}section{break-inside:avoid;margin-top:24px}h2{font-size:16px;margin:0 0 8px}table{width:100%;border-collapse:collapse;font-size:12px}th,td{border-bottom:1px solid #e5e7eb;text-align:left;padding:8px 6px}td:last-child{text-align:right;font-weight:700}section:last-child td:last-child{text-align:left;font-weight:400}th{color:#667085;font-size:10px;text-transform:uppercase}.note{margin-top:20px;font-size:11px;color:#667085}@media print{body{margin:18mm}.print-bar{display:none}.metrics{grid-template-columns:repeat(4,1fr)}}@media(max-width:760px){.metrics{grid-template-columns:1fr 1fr}}</style></head><body><div class="print-bar"><span>Financial statements are ready.</span><button onclick="window.print()">Print / Save PDF</button></div><p class="eyebrow">Management financial statements</p><h1>' + htmlEscape(churchName) + '</h1><p>' + htmlEscape(query.from) + ' to ' + htmlEscape(query.to) + ' - Generated ' + htmlEscape(formatDateTime(new Date().toISOString())) + '</p><div class="metrics">' + metrics + '</div>' + sections + '<p class="note">Generated from Churpay Finance Reports. Accountant review is still required before statutory use.</p></body></html>';
        popup.document.open();
        popup.document.write(html);
        popup.document.close();
        popup.focus();
        window.setTimeout(function(){ try{ popup.print(); }catch(_err){} }, 300);
        showToast('Financial statements opened.');
      });
    }
    function renderFinanceReportWarnings(card, warnings, metadata){
      var realWarnings = arrayOf(warnings).filter(function(warning){
        var text = String(warning || '').toLowerCase();
        return text && text.indexOf('available') < 0 && !(text.indexOf('row') >= 0 && text.indexOf('limit') >= 0) && text.indexOf('export') < 0;
      });
      if(!realWarnings.length) return;
      card.appendChild(make('p','finance-report-note is-error', realWarnings[0]));
    }
    function renderFinanceReportStatusRow(card, workbook){
      var summary = workbook && workbook.summary || {};
      var row = make('div','finance-report-status-row');
      var difference = firstNumber([summary.ledgerBalanceDifference], 0);
      var hasLedgerSummary = Object.prototype.hasOwnProperty.call(summary, 'ledgerBalanced') || Object.prototype.hasOwnProperty.call(summary, 'ledgerBalanceDifference');
      var ledgerBalanced = hasLedgerSummary && summary.ledgerBalanced !== false && Math.abs(difference) < 0.01;
      var suspense = firstNumber([summary.suspenseTotal], 0);
      if(hasLedgerSummary && !ledgerBalanced) row.appendChild(statusNode({ label:'Entry difference ' + formatMoney(difference), cls:'bad' }));
      if(suspense) row.appendChild(statusNode({ label:formatMoney(Math.abs(suspense)) + ' to review', cls:'warn' }));
      if(summary.periodClosed) row.appendChild(statusNode({ label:'Period closed', cls:'ok' }));
      if(!row.children.length) return;
      card.appendChild(row);
    }
    function betaReportRowsLabel(rows){
      var count = arrayOf(rows).length;
      return count ? formatCount(count) + ' entries' : 'Nothing listed';
    }
    function appendBetaReportGuide(card, items){
      var guide = make('div','finance-report-guide');
      items.forEach(function(item){
        var button = make('button');
        button.type = 'button';
        button.setAttribute('data-report-target', item.target);
        button.appendChild(make('strong','', item.title));
        button.appendChild(make('span','', item.detail));
        guide.appendChild(button);
      });
      guide.addEventListener('click', function(ev){
        var button = ev.target.closest('[data-report-target]');
        if(!button) return;
        var target = document.getElementById(button.getAttribute('data-report-target'));
        if(target){
          target.open = true;
          target.scrollIntoView({ behavior:'smooth', block:'start' });
        }
      });
      card.appendChild(guide);
    }
    function appendBetaReportSection(list, id, title, detail, rows, renderTable){
      var details = document.createElement('details');
      details.id = id;
      details.className = 'finance-report-section';
      var summary = document.createElement('summary');
      var text = make('span');
      text.appendChild(make('b','', title));
      text.appendChild(make('span','', detail));
      summary.appendChild(text);
      summary.appendChild(make('em','', betaReportRowsLabel(rows)));
      details.appendChild(summary);
      renderTable(details);
      list.appendChild(details);
      return details;
    }
    function betaReportPeriodTitle(){
      var filters = financeReportsState().filters || {};
      var type = String(filters.periodType || 'MONTH');
      var from = filters.from || financeReportQuery().from;
      var to = filters.to || financeReportQuery().to;
      if(type === 'MONTH') return formatMonth(new Date((from || isoTodayLocal()) + 'T00:00:00'));
      if(type === 'QUARTER') return 'Quarter ending ' + formatDateOnly(to);
      if(type === 'FINANCIAL_YEAR') return 'Financial year ending ' + formatDateOnly(to);
      return formatDateOnly(from) + ' to ' + formatDateOnly(to);
    }
    function betaReportMetaText(){
      var query = financeReportQuery();
      var fundId = String(query.fundId || '');
      var fund = fundId ? arrayOf(live.funds).filter(function(row){ return String(row.id) === fundId || String(row.code) === fundId; })[0] : null;
      var fundText = fund ? (fund.name || fund.code || 'Selected fund') : 'All funds';
      var statusText = String(query.status || 'FINALIZED') === 'FINALIZED' ? 'Paid and confirmed' : labelize(query.status || 'All statuses');
      return formatDateOnly(query.from) + ' to ' + formatDateOnly(query.to) + ' · ' + fundText + ' · ' + statusText;
    }
    function betaReportMoneyOrDash(value, options){
      var amount = firstNumber([value], 0);
      if(options && options.hideZero && Math.abs(amount) < 0.005) return '—';
      return formatMoney(amount);
    }
    function betaReportCallout(workbook){
      var summary = workbook && workbook.summary || {};
      var difference = firstNumber([summary.ledgerBalanceDifference], 0);
      var hasLedgerSummary = Object.prototype.hasOwnProperty.call(summary, 'ledgerBalanced') || Object.prototype.hasOwnProperty.call(summary, 'ledgerBalanceDifference');
      var ledgerUnbalanced = hasLedgerSummary && (summary.ledgerBalanced === false || Math.abs(difference) >= 0.01);
      var suspense = firstNumber([summary.suspenseTotal], 0);
      var variance = summary.bankVariance;
      var hasStatement = variance !== null && typeof variance !== 'undefined';
      var varianceAmount = firstNumber([variance], 0);
      if(suspense){
        return { cls:'is-warn', text:formatMoney(Math.abs(suspense)) + ' is sitting in suspense — ', label:'open Trial balance', schedule:'07' };
      }
      if(ledgerUnbalanced){
        return { cls:'is-warn', text:'The ledger is out by ' + formatMoney(Math.abs(difference)) + ' — ', label:'open Trial balance', schedule:'07' };
      }
      if(hasStatement && Math.abs(varianceAmount) >= 0.01){
        var side = varianceAmount < 0 ? 'less' : 'more';
        return { cls:'is-warn', text:'Bank shows ' + formatMoney(Math.abs(varianceAmount)) + ' ' + side + ' than the books — ', label:'open Bank reconciliation', schedule:'09' };
      }
      if(!hasStatement){
        return { cls:'', text:'No bank statement imported for this period. ', label:'Open Bank imports', schedule:'09' };
      }
      return { cls:'is-ok', text:'Books match the bank.', label:'', schedule:'' };
    }
    function appendBetaReportCallout(node, workbook){
      var callout = betaReportCallout(workbook);
      var box = make('div','finance-report-callout ' + callout.cls);
      box.appendChild(document.createTextNode(callout.text));
      if(callout.label && callout.schedule){
        var button = make('button','', callout.label + ' →');
        button.type = 'button';
        button.setAttribute('data-beta-report-schedule', callout.schedule);
        box.appendChild(button);
      }
      node.appendChild(box);
    }
    function betaCashbookUnclearedCount(workbook){
      return betaFinancePackRows(workbook, 'cashbookRows').filter(function(row){ return !row.cleared; }).length;
    }
    function betaFundBalanceTotal(workbook){
      return betaFinancePackRows(workbook, 'fundBalances').reduce(function(sum,row){ return sum + firstNumber([row.closing],0); },0);
    }
    function betaScheduleFigure(scheduleId, pack, workbook){
      var packSummary = pack && pack.summary || {};
      var workbookSummary = workbook && workbook.summary || {};
      if(scheduleId === '10'){ var annual = financeReportsState().annualSummary; var annualNet = annual && annual.summary && annual.summary.net; return { text:annual ? (annual.unavailable ? 'Not available' : betaReportMoneyOrDash(annualNet)) : 'Loading', tone:annual && !annual.unavailable ? '' : 'is-muted' }; }
      if(scheduleId === '11'){ var recentCount = betaFinancePackRows(pack, 'recentRows').length; return { text:recentCount ? formatCount(recentCount) + ' row' + (recentCount === 1 ? '' : 's') : 'Nothing this period', tone:recentCount ? '' : 'is-muted' }; }
      if(scheduleId === '01') return { text:betaReportMoneyOrDash(packSummary.netToChurch), tone:'' };
      if(scheduleId === '02'){
        var funds = betaFinancePackRows(pack, 'byFund').length;
        return { text:funds ? formatCount(funds) + ' fund' + (funds === 1 ? '' : 's') : 'Nothing this period', tone:funds ? '' : 'is-muted' };
      }
      if(scheduleId === '03'){
        var methods = betaFinancePackRows(pack, 'bySource').length;
        return { text:methods ? formatCount(methods) + ' method' + (methods === 1 ? '' : 's') : 'Nothing this period', tone:methods ? '' : 'is-muted' };
      }
      if(scheduleId === '04') return { text:betaReportMoneyOrDash(packSummary.formOutstanding, { hideZero:true }), tone:Math.abs(firstNumber([packSummary.formOutstanding],0)) ? '' : 'is-muted' };
      if(scheduleId === '05') return { text:betaReportMoneyOrDash(packSummary.expenseTotal, { hideZero:true }), tone:Math.abs(firstNumber([packSummary.expenseTotal],0)) ? '' : 'is-muted' };
      if(scheduleId === '06'){
        var uncleared = betaCashbookUnclearedCount(workbook);
        return { text:uncleared ? formatCount(uncleared) + ' uncleared' : 'Clear', tone:uncleared ? 'is-warn' : '' };
      }
      if(scheduleId === '07'){
        var difference = firstNumber([workbookSummary.ledgerBalanceDifference], 0);
        var suspense = firstNumber([workbookSummary.suspenseTotal], 0);
        if(suspense) return { text:formatMoney(Math.abs(suspense)) + ' to review', tone:'is-warn' };
        if(Math.abs(difference) >= 0.01) return { text:formatMoney(Math.abs(difference)) + ' difference', tone:'is-warn' };
        return { text:'Balanced', tone:'' };
      }
      if(scheduleId === '08') return { text:betaReportMoneyOrDash(betaFundBalanceTotal(workbook), { hideZero:true }), tone:Math.abs(betaFundBalanceTotal(workbook)) ? '' : 'is-muted' };
      if(scheduleId === '09'){
        if(workbookSummary.bankVariance === null || typeof workbookSummary.bankVariance === 'undefined') return { text:'No statement', tone:'is-muted' };
        var variance = firstNumber([workbookSummary.bankVariance], 0);
        return { text:Math.abs(variance) >= 0.01 ? formatMoney(variance) : 'Clear', tone:Math.abs(variance) >= 0.01 ? 'is-warn' : '' };
      }
      return { text:'—', tone:'is-muted' };
    }
    function betaReportSchedules(pack, workbook){
      return [
        { id:'01', group:'board', title:'Giving summary', detail:'Gross giving, fees, net to church, and surplus.', figure:betaScheduleFigure('01', pack, workbook) },
        { id:'02', group:'board', title:'Giving by fund', detail:'Fund totals for board review.', figure:betaScheduleFigure('02', pack, workbook) },
        { id:'03', group:'board', title:'Giving by method', detail:'Provider and source totals.', figure:betaScheduleFigure('03', pack, workbook) },
        { id:'04', group:'board', title:'Projects & form payments', detail:'Project giving plus form and event balances.', figure:betaScheduleFigure('04', pack, workbook) },
        { id:'05', group:'board', title:'Expenses by category', detail:'Approved expenses, and ones the bank shows as paid, by category.', figure:betaScheduleFigure('05', pack, workbook) },
        { id:'06', group:'accountant', title:'Cashbook', detail:'Money in, money out, and running book balance.', figure:betaScheduleFigure('06', pack, workbook) },
        { id:'07', group:'accountant', title:'Trial balance & ledger', detail:'Account movement and double-entry lines.', figure:betaScheduleFigure('07', pack, workbook) },
        { id:'08', group:'accountant', title:'Fund balances', detail:'Restricted fund opening, movement, and closing balances.', figure:betaScheduleFigure('08', pack, workbook) },
        { id:'09', group:'accountant', title:'Bank reconciliation', detail:'Imported statement match status.', figure:betaScheduleFigure('09', pack, workbook) },
        { id:'10', group:'board', title:'Annual summary', detail:'Net to church, expenses and net after expenses, month by month.', figure:betaScheduleFigure('10', pack, workbook) },
        { id:'11', group:'accountant', title:'Recent rows', detail:'The latest giving records behind the pack.', figure:betaScheduleFigure('11', pack, workbook) }
      ];
    }
    function appendBetaContentsGroup(node, title, schedules){
      var group = make('div','finance-report-contents__group');
      group.appendChild(make('h4','', title));
      schedules.forEach(function(schedule){
        var button = make('button','finance-report-line');
        button.type = 'button';
        button.setAttribute('data-beta-report-schedule', schedule.id);
        button.appendChild(make('span','finance-report-line__num', schedule.id));
        button.appendChild(make('span','finance-report-line__title', schedule.title));
        button.appendChild(make('span','finance-report-line__dots'));
        button.appendChild(make('span','finance-report-line__figure ' + (schedule.figure.tone || ''), schedule.figure.text));
        group.appendChild(button);
      });
      node.appendChild(group);
    }
    function renderBetaReportCover(card, pack, workbook){
      var cover = make('div','finance-report-cover');
      var left = make('div');
      left.appendChild(make('p','finance-report-cover__eyebrow','Finance pack'));
      left.appendChild(make('h4','finance-report-cover__title', betaReportPeriodTitle()));
      left.appendChild(make('p','finance-report-cover__meta', betaReportMetaText()));
      var summary = workbook && workbook.summary || {};
      var story = make('div','finance-report-story');
      [
        ['Opened with', formatMoney(firstNumber([summary.openingBalance],0))],
        ['Money in', formatMoney(firstNumber([summary.moneyIn],0))],
        ['Money out', formatMoney(firstNumber([summary.moneyOut],0))]
      ].forEach(function(row){
        var line = make('div','finance-report-story__line');
        line.appendChild(make('span','', row[0]));
        line.appendChild(make('strong','', row[1]));
        story.appendChild(line);
      });
      var closing = make('div','finance-report-story__line is-closing');
      closing.appendChild(make('span','', 'Closing books'));
      closing.appendChild(make('strong','', formatMoney(firstNumber([summary.closingBookBalance],0))));
      story.appendChild(closing);
      left.appendChild(story);
      appendBetaReportCallout(left, workbook);
      cover.appendChild(left);
      var right = make('div','finance-report-contents');
      var schedules = betaReportSchedules(pack, workbook);
      appendBetaContentsGroup(right, 'Schedules — for the board', schedules.filter(function(row){ return row.group === 'board'; }));
      appendBetaContentsGroup(right, 'Working papers — for the accountant', schedules.filter(function(row){ return row.group === 'accountant'; }));
      cover.appendChild(right);
      card.appendChild(cover);
    }
    function betaSetReportSchedule(scheduleId){
      var state = financeReportsState();
      state.openSchedule = scheduleId || '';
      refreshActiveSectionPage();
    }
    function appendBetaReportActionRow(card, includeWorkbook){
      var actions = make('div','finance-report-actions-main');
      if(includeWorkbook){
        var workbook = make('button','btn ghost','Export workbook');
        workbook.type = 'button';
        workbook.addEventListener('click', function(){ financeReportActionWithBusy(workbook, 'Exporting...', exportBetaAccountingWorkbookCsv); });
        actions.appendChild(workbook);
      }
      var exportPack = make('button','btn ghost','Export pack');
      exportPack.type = 'button';
      exportPack.addEventListener('click', function(){ financeReportActionWithBusy(exportPack, 'Exporting...', exportBetaFinancePackCsv); });
      var printPack = make('button','btn primary','Print for the board');
      printPack.type = 'button';
      printPack.addEventListener('click', function(){
        var popup = window.open('', '_blank');
        if(!popup){
          showToast('Allow popups to print the finance pack.');
          return;
        }
        writeBetaPrintPlaceholder(popup, 'Preparing finance pack', 'Loading reports and building the print view...');
        financeReportActionWithBusy(printPack, 'Preparing...', function(){
          return printBetaFinancePack(popup).catch(function(err){
            writeBetaPrintPlaceholder(popup, 'Could not prepare finance pack', (err && err.message) || 'Report failed to load.');
            throw err;
          });
        });
      });
      actions.appendChild(exportPack);
      actions.appendChild(printPack);
      card.appendChild(actions);
    }
    function renderFinanceReportsPage(card){
      var state = financeReportsState();
      if(!state.loaded && !state.loading && !state.error){
        window.setTimeout(loadBetaFinanceReports, 0);
      }
      renderFinanceReportFilters(card, state);
      if(state.loading) card.appendChild(make('p','finance-report-note','Loading finance pack and accounting workbook...'));
      if(state.error) card.appendChild(make('p','finance-report-note is-error', state.error));
      var pack = state.financePack || {};
      var packSummary = pack.summary || {};
      var packFees = Number(packSummary.platformFees || 0) + Number(packSummary.providerFees || 0);
      var workbook = state.accountingWorkbook || {};
      var accountingSummary = workbook.summary || {};
      var metadata = workbook.metadata || {};
      var openSchedule = state.openSchedule || '';
      appendBetaReportActionRow(card, ['06','07','08','09'].indexOf(openSchedule) >= 0);
      if(!openSchedule){
        renderBetaReportCover(card, pack, workbook);
      }else{
        var schedule = betaReportSchedules(pack, workbook).filter(function(row){ return row.id === openSchedule; })[0];
        var head = make('div','finance-report-schedule-head');
        var back = make('button','finance-report-back','← Back to pack');
        back.type = 'button';
        back.addEventListener('click', function(){ betaSetReportSchedule(''); });
        head.appendChild(back);
        head.appendChild(make('h4','', 'Schedule ' + openSchedule + ' · ' + (schedule ? schedule.title : 'Report')));
        head.appendChild(make('p','', (schedule && schedule.detail ? schedule.detail + ' · ' : '') + betaReportMetaText()));
        card.appendChild(head);
        if(openSchedule === '01'){
          appendGeneratedTable(card, [
            {label:'Line', render:function(row){ return row.label; }},
            {label:'Amount', align:'right', render:function(row){ return row.value; }}
          ], [
            {label:'Gross giving', value:formatMoney(packSummary.grossGiving || 0)},
            {label:'Fees', value:formatMoney(packFees)},
            {label:'Net to church', value:formatMoney(packSummary.netToChurch || 0)},
            {label:'Surplus / deficit', value:formatMoney(packSummary.surplus || 0)}
          ], 'Nothing this period.');
        }else if(openSchedule === '02'){
          appendGeneratedTable(card, [
            {label:'Fund', render:function(row){ return row.fundName || row.fundCode || 'Fund'; }},
            {label:'Gross', align:'right', render:function(row){ return formatMoney(row.gross || 0); }},
            {label:'ChurPay fee', align:'right', render:function(row){ return formatMoney(firstNumber([row.platformFees],0)); }},
            {label:'Paystack fee', align:'right', render:function(row){ return formatMoney(firstNumber([row.providerFees],0)); }},
            {label:'Net', align:'right', render:function(row){ return formatMoney(row.net || 0); }},
            {label:'Member paid', align:'right', render:function(row){ return formatMoney(firstNumber([row.memberPaid],0)); }},
            {label:'Gifts', align:'right', render:function(row){ return formatCount(row.count || 0); }}
          ], betaFinancePackRows(pack, 'byFund'), 'Nothing this period.');
        }else if(openSchedule === '03'){
          appendGeneratedTable(card, [
            {label:'Source', render:betaFinanceSourceLabel},
            {label:'Gross', align:'right', render:function(row){ return formatMoney(row.gross || 0); }},
            {label:'ChurPay fee', align:'right', render:function(row){ return formatMoney(firstNumber([row.platformFees],0)); }},
            {label:'Paystack fee', align:'right', render:function(row){ return formatMoney(firstNumber([row.providerFees],0)); }},
            {label:'Net', align:'right', render:function(row){ return formatMoney(row.net || 0); }},
            {label:'Member paid', align:'right', render:function(row){ return formatMoney(firstNumber([row.memberPaid],0)); }},
            {label:'Gifts', align:'right', render:function(row){ return formatCount(row.count || 0); }}
          ], betaFinancePackRows(pack, 'bySource'), 'Nothing this period.');
        }else if(openSchedule === '04'){
          appendPageSubhead(card, 'Projects', 'Giving raised against project targets.');
          appendGeneratedTable(card, [
            {label:'Project', render:function(row){ return row.title || 'Project'; }},
            {label:'Raised', align:'right', render:function(row){ return formatMoney(row.gross || 0); }},
            {label:'Target', align:'right', render:function(row){ return row.targetAmount == null ? '-' : formatMoney(row.targetAmount); }},
            {label:'Remaining', align:'right', render:function(row){ return row.remaining == null ? '-' : formatMoney(row.remaining); }},
            {label:'Gifts', align:'right', render:function(row){ return formatCount(row.count || 0); }}
          ], betaFinancePackRows(pack, 'projects'), 'Nothing this period.');
          appendPageSubhead(card, 'Forms and events', 'Registration payments and outstanding balances.');
          appendGeneratedTable(card, [
            {label:'Form', render:function(row){ return row.title || 'Form'; }},
            {label:'Due', align:'right', render:function(row){ return formatMoney(row.amountDue || 0); }},
            {label:'Paid', align:'right', render:function(row){ return formatMoney(row.paidAmount || 0); }},
            {label:'Outstanding', align:'right', render:function(row){ return formatMoney(row.outstanding || 0); }},
            {label:'Submissions', align:'right', render:function(row){ return formatCount(row.submissions || 0); }}
          ], betaFinancePackRows(pack, 'forms'), 'Nothing this period.');
        }else if(openSchedule === '05'){
          appendGeneratedTable(card, [
            {label:'Expense category', render:function(row){ return row.category || 'Uncategorised'; }},
            {label:'Amount', align:'right', render:function(row){ return formatMoney(row.amount || 0); }},
            {label:'Items', align:'right', render:function(row){ return formatCount(row.count || 0); }}
          ], betaFinancePackRows(pack, 'expensesByCategory'), 'Nothing this period.');
        }else if(openSchedule === '06'){
          appendGeneratedTable(card, [
            {label:'Date', render:function(row){ return formatDateOnly(row.entryDate); }},
            {label:'Detail', render:function(row){ return [row.description || labelize(row.sourceType, 'Movement'), row.accountName || '', row.reference ? 'Ref ' + row.reference : '', row.fundName || ''].filter(Boolean).join(' · '); }},
            {label:'In', align:'right', render:function(row){ return formatMoney(row.moneyIn || 0); }},
            {label:'Out', align:'right', render:function(row){ return formatMoney(row.moneyOut || 0); }},
            {label:'Balance', align:'right', render:function(row){ return formatMoney(row.bookBalance || 0); }},
            {label:'Status', render:function(row){ return statusNode({ label:row.cleared ? 'Cleared' : 'Uncleared', cls:row.cleared ? 'ok' : 'warn' }); }}
          ], betaFinancePackRows(workbook, 'cashbookRows').slice(0,50), 'Nothing this period.');
        }else if(openSchedule === '07'){
          appendPageSubhead(card, 'Trial balance', 'Account movement and balance checks.');
          appendGeneratedTable(card, [
            {label:'Account', render:function(row){ return [row.accountCode, row.accountName || 'Account'].filter(Boolean).join(' '); }},
            {label:'Type', render:function(row){ return row.accountType || '-'; }},
            {label:'Debit', align:'right', render:function(row){ return formatMoney(row.debit || 0); }},
            {label:'Credit', align:'right', render:function(row){ return formatMoney(row.credit || 0); }},
            {label:'Balance', align:'right', render:function(row){ return formatMoney(row.balance || 0); }}
          ], betaFinancePackRows(workbook, 'trialBalance'), 'Nothing this period.');
          appendPageSubhead(card, 'Ledger detail', 'Double-entry lines for accountant review.');
          appendGeneratedTable(card, [
            {label:'Date', render:function(row){ return formatDateOnly(row.entryDate); }},
            {label:'Account', render:function(row){ return [row.accountCode, row.accountName || 'Account'].filter(Boolean).join(' '); }},
            {label:'Debit', align:'right', render:function(row){ return formatMoney(row.debit || 0); }},
            {label:'Credit', align:'right', render:function(row){ return formatMoney(row.credit || 0); }},
            {label:'Source', render:function(row){ return labelize(row.sourceType, 'Record'); }}
          ], betaFinancePackRows(workbook, 'ledgerEntries').slice(0,50), 'Nothing this period.');
        }else if(openSchedule === '08'){
          appendGeneratedTable(card, [
            {label:'Fund', render:function(row){ return row.fundName || row.fundCode || 'Fund'; }},
            {label:'Opening', align:'right', render:function(row){ return formatMoney(row.opening || 0); }},
            {label:'In', align:'right', render:function(row){ return formatMoney(row.income || 0); }},
            {label:'Out', align:'right', render:function(row){ return formatMoney(row.expenses || 0); }},
            {label:'Closing', align:'right', render:function(row){ return formatMoney(row.closing || 0); }}
          ], betaFinancePackRows(workbook, 'fundBalances'), 'No restricted fund movement yet.');
        }else if(openSchedule === '09'){
          appendGeneratedTable(card, [
            {label:'Status', render:function(row){ return statusNode({ label:labelize(row.status, 'Status'), cls:betaReportStatusTone(row.status) }); }},
            {label:'Items', align:'right', render:function(row){ return formatCount(row.count || 0); }},
            {label:'Money in', align:'right', render:function(row){ return formatMoney(row.moneyIn || 0); }},
            {label:'Money out', align:'right', render:function(row){ return formatMoney(row.moneyOut || 0); }}
          ], betaFinancePackRows(workbook, 'reconciliation'), 'No bank statement imported for this period.');
        }else if(openSchedule === '10'){
          var annual = state.annualSummary || {}; var months = arrayOf(annual.months); var annualSum = annual.summary || {};
          appendPageSubhead(card, 'Annual summary · ' + (annual.year || new Date().getFullYear()), annual.unavailable ? (annual.error || 'Annual summary is not available for this plan.') : 'Net to church after fees, approved expenses, and what is left, month by month.');
          if(!annual.unavailable) renderMiniCard(card, [
            ['Net to church', formatMoney(firstNumber([annualSum.income],0))],
            ['Expenses', formatMoney(firstNumber([annualSum.expenses],0))],
            ['Net after expenses', formatMoney(firstNumber([annualSum.net],0))]
          ]);
          appendGeneratedTable(card, [
            {label:'Month', render:function(row){ return row.label || formatDateOnly(row.monthStart); }},
            {label:'Net to church', align:'right', render:function(row){ return formatMoney(firstNumber([row.income],0)); }},
            {label:'Expenses', align:'right', render:function(row){ return formatMoney(firstNumber([row.expenses],0)); }},
            {label:'Net after expenses', align:'right', render:function(row){ return formatMoney(firstNumber([row.net],0)); }}
          ], months, annual.unavailable ? 'Annual summary unavailable.' : 'No months with activity yet this year.');
        }else if(openSchedule === '11'){
          appendPageSubhead(card, 'Recent rows', 'The giving records this pack was built from, newest first.');
          appendGeneratedTable(card, [
            {label:'Reference', render:function(row){ return row.reference || '-'; }},
            {label:'Giver', render:function(row){ return row.payerName || row.memberName || 'Anonymous donor'; }},
            {label:'Fund', render:function(row){ return row.fundName || row.fundCode || 'Fund'; }},
            {label:'Gross', align:'right', render:function(row){ return formatMoney(firstNumber([row.amountGross, row.amount],0)); }},
            {label:'Net', align:'right', render:function(row){ return formatMoney(firstNumber([row.churchNetAmount, row.amount],0)); }},
            {label:'Status', render:function(row){ return labelize(row.status || '-'); }}
          ], betaFinancePackRows(pack, 'recentRows'), 'Nothing this period.');
        }
        if(metadata.scope) card.appendChild(make('p','finance-report-note', 'Current-period movement from Churpay registers. Accountant review is still required before statutory use.'));
      }
      card.addEventListener('click', function(ev){
        var button = ev.target.closest('[data-beta-report-schedule]');
        if(button) betaSetReportSchedule(button.getAttribute('data-beta-report-schedule'));
      });
    }
    function renderPayoutsPage(card){
      var rows = firstArrayValue(live.payouts, ['payouts']).slice(0,50);
      var summary = live.payouts && live.payouts.summary || {};
      var thisMonth = summary.thisMonth || {};
      var pendingSummary = live.payoutEstimate && live.payoutEstimate.pendingSummary || summary.pending || {};
      renderMiniCard(card, [
        ['Payout rows', formatCount(rows.length)],
        ['This month paid', formatMoney(firstNumber([thisMonth.totalZar],0))],
        ['Pending estimate', formatMoney(firstNumber([live.payoutEstimate.estimateZar, pendingSummary.totalZar, 0],0))],
        ['Pending count', formatCount(firstNumber([pendingSummary.count, live.payoutEstimate.pendingCount],0))]
      ]);
      appendGeneratedTable(card, [
        {label:'Date', render:payoutDateLabel},
        {label:'Gross', align:'right', render:function(row){ return formatMoney(payoutGrossAmount(row)); }},
        {label:'Net to church', align:'right', render:function(row){ return formatMoney(payoutNetAmount(row)); }},
        {label:'Fees', align:'right', render:function(row){ return row.feeBreakdownPending ? 'Pending' : formatMoney(payoutFeeAmount(row)); }},
        {label:'Bank', render:payoutBankLabel},
        {label:'Reference', render:function(row){ return row.paystackTransferCode || '-'; }},
        {label:'Status', render:function(row){ return labelize(row.status || '-'); }},
        {label:'Actions', render:function(row){ return actionButtons([{label:'Details', action:'payout-details', id:row.id}]); }}
      ], rows, 'No payout rows yet.');
    }
    function renderSection18aPage(card){
      var gate18a = betaPlanGate('/api/admin/section18a');
      if(gate18a){
        appendPageSubhead(card, 'Section 18A', gate18a);
        return;
      }
      var rows = firstArrayValue(live.section18a, ['donors']).slice(0,60);
      var summary = live.section18a && live.section18a.summary || {};
      if(live.loaded && live.section18a && live.section18a.enabled === false){
        appendPageSubhead(card, 'Section 18A is not enabled', 'Turn on Section 18A in the settings below to issue donation certificates and IT3(d) exports for donors.');
        return;
      }
      renderMiniCard(card, [
        ['Section 18A', live.section18a && live.section18a.enabled ? 'Enabled' : 'Not enabled'],
        ['Donor rows', formatCount(rows.length)],
        ['Unissued', formatCount(firstNumber([summary.unissuedCount],0))],
        ['IT3(d) ready', formatCount(firstNumber([summary.it3dReadyCount], rows.filter(function(row){ return row.it3dReady === true; }).length))],
        ['Needs details', formatCount(firstNumber([summary.it3dNeedsReviewCount], rows.filter(function(row){ return row.it3dValidationStatus === 'NEEDS_REVIEW' || row.it3dReady === false; }).length))],
        ['Total giving', formatMoney(firstNumber([summary.totalAmount],0))]
      ]);
      appendGeneratedTable(card, [
        {label:'Donor', render:function(row){ return row.donorName || row.name || row.email || row.phone || 'Donor'; }},
        {label:'Tax year', render:function(row){ return row.taxYear || live.section18a.taxYear || new Date().getFullYear(); }},
        {label:'Total', align:'right', render:function(row){ return formatMoney(firstNumber([row.totalAmount],0)); }},
        {label:'Gifts', align:'right', render:function(row){ return formatCount(firstNumber([row.givingCount, row.count],0)); }},
        {label:'Last given', render:function(row){ return formatDateOnly(row.lastGivenAt) || '-'; }},
        {label:'IT3(d)', render:function(row){
          if(row.it3dReady === true) return 'Ready';
          if(row.it3dValidationStatus === 'NEEDS_REVIEW') return 'Needs details';
          var hasAddress = !!(row.addressLine1 || row.city || row.postalCode || row.country);
          return row.taxReference && row.identificationNumber && hasAddress ? 'Ready' : 'Needs details';
        }},
        {label:'Certificate', render:function(row){ return row.certificateId ? 'Issued' : 'Ready'; }},
        {label:'Actions', render:function(row){ return actionButtons([
          {label:'Tax details', action:'section18a-tax-details', id:row.donorKey || row.key || row.email || row.phone},
          {label:'Issue', action:'certificate-issue', id:row.donorKey || row.key || row.email || row.phone, hidden:!!row.certificateId},
          {label:'PDF', action:'certificate-pdf', id:row.certificateId, hidden:!row.certificateId},
          {label:'Email', action:'certificate-email', id:row.certificateId, hidden:!row.certificateId},
          {label:'Reissue', action:'certificate-reissue', id:row.certificateId, hidden:!row.certificateId},
          {label:'Void', action:'certificate-void', id:row.certificateId, cls:'danger', hidden:!row.certificateId}
        ]); }}
      ], rows, 'No Section 18A donor rows yet.');
    }
    function renderPledgesPage(card){
      if(betaPlanGate('/api/admin/pledges')){
        renderMiniCard(card, [
          ['Current plan', betaPlatformTierCode().replace(/_/g,' ')],
          ['Required plan', 'CHURCH+']
        ]);
        appendPageSubhead(card, 'Pledges are a Church+ finance feature', 'Upgrade this church to Church+ to record commitments, track received giving, and manage remaining pledge balances.');
        return;
      }
      var rows = firstArrayValue(live.pledges, ['pledges']).slice(0,100);
      var summary = live.pledges && live.pledges.summary || {};
      renderMiniCard(card, [
        ['Active pledges', formatCount(firstNumber([summary.active],0))],
        ['Pledged', formatMoney(firstNumber([summary.pledged],0))],
        ['Received', formatMoney(firstNumber([summary.received],0))],
        ['Remaining', formatMoney(firstNumber([summary.remaining],0))]
      ]);
      appendGeneratedTable(card, [
        {label:'Donor', render:function(row){ return row.donorName || row.donorEmail || row.donorPhone || 'Donor'; }},
        {label:'Fund', render:function(row){ return row.fundName || row.fundCode || '-'; }},
        {label:'Pledged', align:'right', render:function(row){ return formatMoney(firstNumber([row.pledgedAmount],0)); }},
        {label:'Received', align:'right', render:function(row){ return formatMoney(firstNumber([row.receivedAmount],0)); }},
        {label:'Remaining', align:'right', render:function(row){ return formatMoney(firstNumber([row.remainingAmount],0)); }},
        {label:'Target', render:function(row){ return row.targetDate ? formatDateOnly(row.targetDate) : '-'; }},
        {label:'Status', render:function(row){ return labelize(row.status || 'Active'); }},
        {label:'Actions', render:function(row){ return actionButtons([
          {label:'Fulfil', action:'pledge-fulfil', id:row.id, hidden:String(row.status || '').toUpperCase() !== 'ACTIVE'},
          {label:'Cancel', action:'pledge-cancel', id:row.id, cls:'danger', hidden:String(row.status || '').toUpperCase() !== 'ACTIVE'}
        ]); }}
      ], rows, 'No pledge commitments recorded yet.');
    }
    function renderCashGivingPage(card){
      var cashRows = firstArrayValue(live.cashGivings, ['cashGivings']);
      var deposits = firstArrayValue(live.cashDeposits, ['deposits']);
      var countCandidates = firstArrayValue(live.cashCountCandidates, ['cashCounts']);
      var pendingCashRows = cashRows.filter(cashGivingNeedsApproval);
      renderMiniCard(card, [
        ['Cash rows', formatCount(cashRows.length)],
        ['Pending approval', formatCount(pendingCashRows.length)],
        ['Deposits', formatCount(deposits.length)],
        ['Deposit total', formatMoney(deposits.reduce(function(sum,row){ return sum + cashDepositAmount(row); },0))],
        ['Still to explain', formatMoney(deposits.reduce(function(sum,row){ return sum + Math.abs(cashDepositDifference(row)); },0))]
      ]);
      appendPageSubhead(card, 'Cash approval queue', 'Approve or reject individual pending cash records.');
      appendGeneratedTable(card, [
        {label:'Giver', render:function(row){ return row.donorName || row.memberName || row.payerName || 'Cash giver'; }},
        {label:'Fund', render:function(row){ return row.fundName || row.fundCode || '-'; }},
        {label:'Amount', align:'right', render:function(row){ return formatMoney(firstNumber([row.amount, row.amountGross],0)); }},
        {label:'Status', render:function(row){ return labelize(row.status || row.reviewStatus || 'Pending'); }},
        {label:'Received', render:function(row){ return formatDateTime(row.createdAt || row.receivedAt); }},
        {label:'Actions', render:function(row){
          var cashId = cashGivingRowId(row);
          var closed = cashGivingClosed(row);
          return actionButtons([
            {label:'Approve', action:'cash-confirm', id:cashId, hidden:!cashId || closed},
            {label:'Reject', action:'cash-reject', id:cashId, cls:'danger', hidden:!cashId || closed}
          ]);
        }}
      ], cashRows.slice(0,20), 'No cash giving rows yet.');
      var kioskCounts = firstArrayValue(live.cashCounts, ['cashCounts']);
      var pendingKioskCounts = kioskCounts.filter(function(row){ return String(row.status || 'PENDING').toUpperCase() === 'PENDING'; });
      appendPageSubhead(card, 'Kiosk counts to approve', 'Counted after the service by a recorder and a witness on the door tablet. Approving accepts every fund line in the count.');
      appendGeneratedTable(card, [
        {label:'Service', render:function(row){ return [row.serviceName || 'Service', formatDateOnly(row.serviceDate)].filter(Boolean).join(' · '); }},
        {label:'Counted', render:function(row){ return formatDateTime(row.submittedAt); }},
        {label:'Recorder', render:function(row){ return row.recorderName || '-'; }},
        {label:'Witness', render:function(row){ return row.witnessName || '-'; }},
        {label:'Device', render:function(row){ return row.deviceLabel || '-'; }},
        {label:'Funds', align:'right', render:function(row){ return formatCount(row.entryCount || 0); }},
        {label:'Count total', align:'right', render:function(row){ return formatMoney(Number(row.totalAmountCents || 0) / 100); }},
        {label:'Actions', render:function(row){ return actionButtons([
          {label:'Approve count', action:'cash-count-confirm', id:row.id, hidden:!row.id},
          {label:'Reject', action:'cash-count-reject', id:row.id, cls:'danger', hidden:!row.id}
        ]); }}
      ], pendingKioskCounts, 'No kiosk counts are waiting for approval.');
      appendPageSubhead(card, 'Approved service counts ready to deposit', 'Tick the counts that went to the bank together and create one deposit, or deposit a single count from its row.');
      var pickBar = make('div','inline-page-actions cash-pick-bar');
      pickBar.appendChild(actionButtons([{label:'Deposit selected counts', action:'cash-counts-deposit-selected', id:'selected'}]));
      var pickNote = make('span','cash-pick-note','Nothing picked yet.'); pickNote.setAttribute('data-cash-pick-note','true'); pickBar.appendChild(pickNote);
      var pickBtn = pickBar.querySelector('[data-beta-row-action="cash-counts-deposit-selected"]'); if(pickBtn) pickBtn.disabled = !selectedCashCounts().length;
      card.appendChild(pickBar);
      appendGeneratedTable(card, [
        {label:'Pick', render:function(row){
          if(String(row.reconciliationStatus || '').toUpperCase() !== 'READY_TO_DEPOSIT') return '-';
          var box = make('input'); box.type = 'checkbox'; box.className = 'cash-pick';
          box.setAttribute('data-cash-count-pick', String(row.id || '')); box.setAttribute('aria-label','Include this count in one deposit');
          box.checked = selectedCashCountIds.has(String(row.id || ''));
          return box;
        }},
        {label:'Service', render:function(row){ return [row.serviceName || 'Service', formatDateOnly(row.serviceDate)].filter(Boolean).join(' · '); }},
        {label:'Recorder', render:function(row){ return row.recorderName || '-'; }},
        {label:'Witness', render:function(row){ return row.witnessName || '-'; }},
        {label:'Entries', align:'right', render:function(row){ return formatCount(row.entryCount || 0); }},
        {label:'Count total', align:'right', render:function(row){ return formatMoney(firstNumber([Number(row.totalAmountCents || 0) / 100],0)); }},
        {label:'Status', render:function(row){ return labelize(row.reconciliationStatus || 'Ready to deposit'); }},
        {label:'Actions', render:function(row){ return actionButtons([
          {label:'Create deposit', action:'cash-count-deposit', id:row.id, hidden:String(row.reconciliationStatus || '').toUpperCase() !== 'READY_TO_DEPOSIT'}
        ]); }}
      ], countCandidates, 'No approved service counts are waiting for a deposit.');
      window.setTimeout(updateCashPickNote, 0);
      appendPageSubhead(card, 'Cash deposits vs recorded cash', 'Bank deposit minus accepted cash records and saved explanations. Use Finance to explain any remaining balance.');
      appendGeneratedTable(card, [
        {label:'Deposit date', render:function(row){ return formatDateOnly(row.depositDate || row.createdAt); }},
        {label:'Reference', render:function(row){ return row.bankReference || row.reference || '-'; }},
        {label:'Deposit', align:'right', render:function(row){ return formatMoney(cashDepositAmount(row)); }},
        {label:'Recorded cash', align:'right', render:function(row){ return formatMoney(cashDepositRecordedAmount(row)); }},
        {label:'Explained cash', align:'right', render:function(row){ return formatMoney(cashDepositExplainedAmount(row)); }},
        {label:'Still to explain', align:'right', render:function(row){ return cashDepositBalanceNode(row); }},
        {label:'Status', render:function(row){ return labelize(row.status || (row.summary && row.summary.reconciled ? 'Reconciled' : 'Open')); }},
        {label:'Actions', render:function(row){
          var status = String(row.status || '').toUpperCase();
          var balanced = Math.abs(cashDepositDifference(row)) < 0.005;
          return actionButtons([
            {label:'Explain the difference', action:'cash-deposit-explain', id:row.id, hidden:!row.id || balanced || status === 'RECONCILED'},
            {label:'Reconcile', action:'cash-deposit-reconcile', id:row.id, hidden:!row.id || status === 'RECONCILED' || !balanced}
          ]);
        }}
      ], deposits.slice(0,12), 'No cash deposits yet.');
    }
    function printBetaBudget(){
      var rows = firstArrayValue(live.budgets, ['rows','budgets']).slice(0,100);
      var summary = live.budgets && live.budgets.summary || {};
      var documentData = live.budgets && live.budgets.document || {};
      var churchData = live.budgets && live.budgets.church || live.church || {};
      var churchName = churchData.name || live.profile && live.profile.churchName || 'Church';
      var month = live.budgets && live.budgets.month || defaultBudgetMonth();
      var monthDate = new Date(month + '-01T12:00:00');
      var monthLabel = String(monthDate) === 'Invalid Date' ? month : monthDate.toLocaleDateString('en-ZA', churchDateOptions({month:'long',year:'numeric'}));
      var address = [churchData.addressLine1,churchData.addressLine2,churchData.city,churchData.province,churchData.postalCode,churchData.country].filter(Boolean).join(', ');
      var status = Number(summary.draftCount || 0) > 0 ? 'Draft - review required' : summary.approvalStatus === 'APPROVED' ? 'Approved' : 'No approved budget';
      var body = rows.length ? rows.map(function(row){
        var rowStatus = row.status === 'DRAFT' ? 'Draft' : row.status === 'APPROVED' ? 'Approved' : 'Actual only';
        var budget = firstNumber([row.budgetAmount],0);
        var actual = firstNumber([row.actualAmount],0);
        var used = budget > 0 ? Math.round((actual / budget) * 100) + '%' : actual > 0 ? 'Unbudgeted' : '0%';
        return '<tr><td>' + htmlEscape(row.category || 'Uncategorised') + '</td><td>' + htmlEscape(formatMoney(budget)) + '</td><td>' + htmlEscape(formatMoney(actual)) + '</td><td>' + htmlEscape(formatMoney(firstNumber([row.remaining], budget - actual))) + '</td><td>' + htmlEscape(used) + '</td><td>' + htmlEscape(rowStatus) + '</td></tr>';
      }).join('') : '<tr><td colspan="6">No budget lines or expenses for this month.</td></tr>';
      var popup = window.open('about:blank','_blank');
      if(!popup){ showToast('Allow popups to print the monthly budget.'); return; }
      var registration = documentData.registrationNumber ? 'Registration: ' + htmlEscape(documentData.registrationNumber) + '<br>' : '';
      var churchReference = churchData.joinCode ? 'Church reference: ' + htmlEscape(churchData.joinCode) + '<br>' : '';
      var html = '<!doctype html><html><head><meta charset="utf-8"><title>' + htmlEscape(churchName) + ' budget — ' + htmlEscape(monthLabel) + '</title><style>@page{size:A4;margin:12mm}*{box-sizing:border-box;-webkit-print-color-adjust:exact;print-color-adjust:exact}html,body{margin:0;background:#fff!important;color:#111827!important;color-scheme:light}body{font-family:Inter,Arial,sans-serif;padding:28px}h1{margin:0;font-size:24px}h2{font-size:15px;margin:24px 0 8px}p{margin:6px 0;color:#64748b}.identity{display:flex;justify-content:space-between;gap:24px}.identity-meta{text-align:right;font-size:11px;color:#64748b}.metrics{display:grid;grid-template-columns:repeat(3,1fr);gap:10px;margin:18px 0}.metrics div{border:1px solid #e5e7eb;border-radius:10px;padding:12px}.metrics span{display:block;color:#64748b;font-size:10px;text-transform:uppercase;font-weight:800}.metrics strong{display:block;margin-top:5px;font-size:17px}table{width:100%;border-collapse:collapse;font-size:11px}th,td{border-bottom:1px solid #e5e7eb;text-align:left;padding:8px}th{color:#64748b;font-size:9px;text-transform:uppercase;background:#f8fafc}.notes{border:1px solid #e5e7eb;border-radius:10px;padding:12px;font-size:11px;white-space:pre-wrap}.approval{margin-top:22px;border:1px solid #cbd5e1;border-radius:12px;padding:14px}.signatures{display:grid;grid-template-columns:1fr 1fr;gap:30px;margin-top:34px}.signature{border-top:1px solid #111827;padding-top:6px;font-size:10px}.legal{font-size:10px;color:#64748b;margin-top:18px}footer{margin-top:28px;padding-top:12px;border-top:1px solid #e5e7eb;color:#64748b;font-size:10px}.print-bar{margin-bottom:18px}.print-bar button{border:1px solid #d1d5db;border-radius:999px;background:#fff;color:#111827;padding:9px 14px;font-weight:800}@media print{body{padding:0}.print-bar{display:none!important}}</style></head><body><div class="print-bar"><button onclick="window.print()">Print / Save PDF</button></div><div class="identity"><div><h1>' + htmlEscape(churchName) + ' monthly budget</h1><p>' + htmlEscape(monthLabel) + ' · ' + htmlEscape(status) + '</p></div><div class="identity-meta">' + registration + churchReference + htmlEscape(address) + '</div></div><div class="metrics"><div><span>Expected income</span><strong>' + htmlEscape(formatMoney(summary.expectedIncome || 0)) + '</strong></div><div><span>Planned outflows</span><strong>' + htmlEscape(formatMoney(summary.plannedOutflows || 0)) + '</strong></div><div><span>Expected surplus / deficit</span><strong>' + htmlEscape(formatMoney(summary.expectedSurplus || 0)) + '</strong></div><div><span>Actual income</span><strong>' + htmlEscape(formatMoney(summary.actualIncome || 0)) + '</strong></div><div><span>Actual expenses</span><strong>' + htmlEscape(formatMoney(summary.totalActual || 0)) + '</strong></div><div><span>Actual net</span><strong>' + htmlEscape(formatMoney(summary.actualNet || 0)) + '</strong></div></div><h2>Income and allocation plan</h2><table><thead><tr><th>Plan item</th><th>Amount</th></tr></thead><tbody><tr><td>Expected income</td><td>' + htmlEscape(formatMoney(summary.expectedIncome || 0)) + '</td></tr><tr><td>Operating expenditure</td><td>' + htmlEscape(formatMoney(summary.totalBudget || 0)) + '</td></tr><tr><td>Capital and project expenditure</td><td>' + htmlEscape(formatMoney(documentData.capitalBudget || 0)) + '</td></tr><tr><td>Reserve contribution</td><td>' + htmlEscape(formatMoney(documentData.reserveContribution || 0)) + '</td></tr><tr><td><strong>Expected surplus / deficit</strong></td><td><strong>' + htmlEscape(formatMoney(summary.expectedSurplus || 0)) + '</strong></td></tr></tbody></table><h2>Operating expenditure: budget versus actual</h2><table><thead><tr><th>Category</th><th>Budget</th><th>Actual</th><th>Remaining</th><th>Used</th><th>Status</th></tr></thead><tbody>' + body + '</tbody></table><h2>Cash and reserves</h2><table><tbody><tr><td>Opening bank balance</td><td>' + htmlEscape(formatMoney(documentData.openingBalance || 0)) + '</td></tr><tr><td>Minimum operating reserve</td><td>' + htmlEscape(formatMoney(documentData.minimumReserve || 0)) + '</td></tr><tr><td>Planned reserve contribution</td><td>' + htmlEscape(formatMoney(documentData.reserveContribution || 0)) + '</td></tr></tbody></table><h2>Assumptions and material commitments</h2><div class="notes">' + htmlEscape(documentData.assumptions || 'No assumptions recorded.') + '</div><div class="approval"><strong>Governing-body approval</strong><p>The governing body approves this budget as the authorised financial plan for the stated period. Material changes and unbudgeted expenditure remain subject to the church\'s approval policy and founding document.</p><p>Resolution: ' + htmlEscape(documentData.resolutionReference || '________________') + ' · Meeting date: ' + htmlEscape(documentData.approvalMeetingDate ? formatDateOnly(documentData.approvalMeetingDate) : '________________') + '</p><div class="signatures"><div class="signature">Chairperson / Pastor' + (documentData.approvedByName ? ' · ' + htmlEscape(documentData.approvedByName) : '') + '</div><div class="signature">Treasurer / Board representative</div></div></div><p class="legal">This management budget supports internal governance and does not replace annual financial statements or an accounting officer\'s report.</p><footer>Prepared by ' + htmlEscape(documentData.preparedByName || 'church finance team') + ' · Printed ' + htmlEscape(new Date().toLocaleString()) + ' · Automatic suggestions use previous approved budgets and recent recorded finance data.</footer></body></html>';
      popup.document.open(); popup.document.write(html); popup.document.close(); popup.opener = null;
      window.setTimeout(function(){ try{ popup.focus(); popup.print(); }catch(_err){} },300);
    }
    function renderBudgetPage(card){
      var prepare=make('button','btn','Prepare this month’s draft');prepare.type='button';
      prepare.onclick=function(){prepare.disabled=true;apiRequest('/api/admin/budgets/prepare',{method:'POST',body:{month:defaultBudgetMonth()}}).then(function(){loadLiveData();}).catch(function(err){showToast(err.message);prepare.disabled=false;});};
      card.appendChild(prepare);
      var rows = firstArrayValue(live.budgets, ['rows','budgets']).slice(0,50);
      var summary = live.budgets && live.budgets.summary || {};
      renderMiniCard(card, [
        ['Budget total', formatMoney(firstNumber([summary.totalBudget], rows.reduce(function(sum,row){ return sum + firstNumber([row.budgetAmount],0); },0)))],
        ['Expected income', formatMoney(firstNumber([summary.expectedIncome],0))],
        ['Actual expenses', formatMoney(firstNumber([summary.totalActual],0))],
        ['Remaining', formatMoney(firstNumber([summary.remaining],0))],
        ['Planned outflows', formatMoney(firstNumber([summary.plannedOutflows],0))],
        ['Expected surplus / deficit', formatMoney(firstNumber([summary.expectedSurplus],0))]
      ]);
      var actions = make('div','hero-actions');
      var approve = make('button','btn primary', Number(summary.draftCount || 0) > 0 ? 'Approve draft (' + formatCount(summary.draftCount) + ')' : 'Budget approved');
      approve.type = 'button'; approve.disabled = Number(summary.draftCount || 0) <= 0;
      approve.addEventListener('click',function(){
        approve.disabled=true; approve.textContent='Approving...';
        apiRequest('/api/admin/budgets/approve',{method:'POST',body:{month:live.budgets && live.budgets.month || defaultBudgetMonth()}})
          .then(function(data){ showToast(data.approvedCount ? formatCount(data.approvedCount) + ' budget lines approved.' : 'No draft budget lines to approve.'); loadLiveData(); })
          .catch(function(err){ approve.disabled=false; approve.textContent='Approve draft'; showToast(err.message || 'Could not approve budget.'); });
      });
      var print = make('button','btn ghost','Print budget'); print.type='button'; print.addEventListener('click',printBetaBudget);
      actions.appendChild(approve); actions.appendChild(print); card.appendChild(actions);
      appendGeneratedTable(card, [
        {label:'Month', render:function(row){ return row.month || row.budgetMonth || '-'; }},
        {label:'Category', render:function(row){ return row.category || '-'; }},
        {label:'Budget', align:'right', render:function(row){ return formatMoney(firstNumber([row.budgetAmount],0)); }},
        {label:'Actual', align:'right', render:function(row){ return formatMoney(firstNumber([row.actualAmount],0)); }},
        {label:'Progress', render:function(row){ return renderMoneyProgress(firstNumber([row.actualAmount],0), firstNumber([row.budgetAmount],0)); }},
        {label:'Status', render:function(row){ return row.status ? labelize(row.status) : 'Actual only'; }},
        {label:'Notes', render:function(row){ return row.notes || (row.source === 'AUTO_AVERAGE' ? 'Suggested from 3-month average' : row.source === 'AUTO_ROLLOVER' ? 'Carried forward' : '-'); }}
      ], rows, 'No budget rows yet.');
    }
    function renderFundsPage(card){
      var rows = arrayOf(live.funds).slice(0,60);
      renderMiniCard(card, [
        ['Funds', formatCount(rows.length)],
        ['Active', formatCount(rows.filter(function(row){ return row.active !== false; }).length)],
        ['Inactive', formatCount(rows.filter(function(row){ return row.active === false; }).length)],
        ['QR ready', formatCount(rows.filter(function(row){ return row.id; }).length)]
      ]);
      appendGeneratedTable(card, [
        {label:'Fund', render:function(row){ return row.name || '-'; }},
        {label:'Code', render:function(row){ return row.code || '-'; }},
        {label:'Status', render:function(row){ return row.active === false ? 'Inactive' : 'Active'; }},
        {label:'Progress', render:function(row){ return renderProgressFromFields(row, ['raisedAmount','totalRaised','currentAmount','balance','amount','receivedAmount'], ['targetAmount','goalAmount','campaignTarget','monthlyTarget','budgetAmount']); }},
        {label:'Actions', render:function(row){ return actionButtons([
          {label:'Edit', action:'fund-edit', id:row.id},
          {label:'Generate QR', action:'fund-qr', id:row.id},
          {label:'Add link', action:'fund-link', id:row.id}
        ]); }}
      ], rows, 'No funds yet.');
    }
    function recurringFrequencyLabel(frequency){
      var raw = String(frequency == null ? '' : frequency).trim();
      if(!raw) return '-';
      var byCode = { '1':'Daily', '2':'Weekly', '3':'Monthly', '4':'Quarterly', '5':'Every 6 months', '6':'Yearly' };
      if(byCode[raw]) return byCode[raw];
      return labelize(raw);
    }
    function renderRecurringPage(card){
      var rows = firstArrayValue(live.recurringGivings, ['recurringGivings','rows']).slice(0,60);
      renderMiniCard(card, [
        ['Recurring rows', formatCount(rows.length)],
        ['Active', formatCount(rows.filter(function(row){ return String(row.status || '').toUpperCase() === 'ACTIVE'; }).length)],
        ['Monthly total', formatMoney(rows.reduce(function(sum,row){ return sum + firstNumber([row.amount],0); },0))],
        ['Funds', formatCount(new Set(rows.map(function(row){ return row.fundId || row.fundName || ''; }).filter(Boolean)).size)]
      ]);
      appendGeneratedTable(card, [
        {label:'Giver', render:function(row){ return row.memberName || row.donorName || row.customerName || 'Recurring giver'; }},
        {label:'Fund', render:function(row){ return row.fundName || row.fundCode || '-'; }},
        {label:'Amount', align:'right', render:function(row){ var amt = firstNumber([row.amount, row.donationAmount],0); return amt ? formatMoney(amt) : '-'; }},
        {label:'Frequency', render:function(row){ return recurringFrequencyLabel(row.frequency); }},
        {label:'Next billing', render:function(row){ return formatDateOnly(row.nextBillingDate || row.nextBillingAt || row.billingDate || row.nextChargeAt) || '-'; }},
        {label:'Status', render:function(row){ return labelize(row.status || '-'); }},
        {label:'Actions', render:function(row){ return actionButtons([
          {label:'Cancel', action:'recurring-cancel', id:row.id, cls:'danger', hidden:String(row.status || '').toUpperCase() === 'CANCELLED'}
        ]); }}
      ], rows, 'No recurring giving rows yet.');
    }
    // Ministries in the Members/Visitors table: the cell shows what the person serves in and opens a dropdown of the
    // church's volunteer teams (plus tags typed before a team existed). Each tick saves on its own — a PUT of
    // ministryTags alone, which the API applies without touching the rest of the profile. The menu is fixed to the
    // viewport because the table scrolls inside .beta-app-list and would clip it.
    var openMinistryMenu = null;
    function closeMinistryMenu(){ if(openMinistryMenu){ openMinistryMenu.menu.remove(); openMinistryMenu.button.classList.remove('on'); openMinistryMenu.button.setAttribute('aria-expanded','false'); openMinistryMenu = null; } }
    document.addEventListener('click', function(ev){ if(openMinistryMenu && !openMinistryMenu.menu.contains(ev.target) && !openMinistryMenu.button.contains(ev.target)) closeMinistryMenu(); });
    window.addEventListener('resize', closeMinistryMenu);
    document.addEventListener('scroll', function(ev){ if(openMinistryMenu && !openMinistryMenu.menu.contains(ev.target)) closeMinistryMenu(); }, true);
    document.addEventListener('keydown', function(ev){ if(ev.key === 'Escape') closeMinistryMenu(); });
    function renderMinistryCell(row){
      var key = personKey(row);
      var wrap = make('div','min-pick');
      var button = make('button','min-btn'); button.type = 'button'; button.setAttribute('aria-haspopup','true'); button.setAttribute('aria-expanded','false');
      function paint(){
        var tags = personMinistryTags(row); button.replaceChildren();
        var list = make('span','tags');
        if(tags.length){ tags.slice(0,2).forEach(function(t){ list.appendChild(make('span','', t)); }); if(tags.length > 2) list.appendChild(make('span','', '+' + (tags.length - 2))); }
        else list.appendChild(make('span','none','Choose'));
        button.appendChild(list); button.appendChild(make('i','ti ti-chevron-down'));
        button.title = tags.length ? tags.join(', ') : 'Choose ministries';
      }
      function choices(){
        var names = arrayOf(live.ministries).filter(function(m){ return m && m.active !== false && (m.name || m.code); }).map(function(m){ return String(m.name || m.code).trim(); });
        personMinistryTags(row).forEach(function(t){ if(!names.some(function(n){ return n.toLowerCase() === t.toLowerCase(); })) names.push(t); });
        return names;
      }
      function has(name){ return personMinistryTags(row).some(function(t){ return t.toLowerCase() === name.toLowerCase(); }); }
      function fillMenu(menu, saving){
        menu.replaceChildren();
        var names = choices();
        if(!names.length){ menu.appendChild(make('p','fine','No volunteer teams yet. Add them in Church Life \u203a Volunteers.')); return; }
        names.forEach(function(name){
          var on = has(name); var item = make('button',''); item.type = 'button'; item.disabled = !!saving;
          item.setAttribute('aria-pressed', on ? 'true' : 'false');
          item.appendChild(make('i','ti ' + (on ? 'ti-square-check-filled' : 'ti-square'))); item.appendChild(document.createTextNode(name));
          item.addEventListener('click', function(ev){
            ev.stopPropagation();
            var before = personProfileTags(row);
            var next = has(name) ? before.filter(function(t){ return t.toLowerCase() !== name.toLowerCase(); }) : before.concat([name]);
            row.ministryTags = next; paint(); fillMenu(menu, true);
            apiRequest('/api/admin/church-life/member-profiles/' + encodeURIComponent(key), { method:'PUT', body:{ ministryTags:next } })
              .then(function(res){ arrayOf(live.profiles).forEach(function(p){ if(personKey(p) === key) p.ministryTags = next.slice(); }); var vs = res && res.volunteerSync; if(vs && arrayOf(vs.joined).length) showToast('Added to the ' + vs.joined.join(', ') + ' team.'); else if(vs && arrayOf(vs.ended).length) showToast('Removed from the ' + vs.ended.join(', ') + ' team.'); })
              .catch(function(err){ row.ministryTags = before; paint(); showToast(err && err.message ? err.message : 'Could not save the ministry.'); })
              .then(function(){ if(openMinistryMenu && openMinistryMenu.menu === menu) fillMenu(menu, false); });
          });
          menu.appendChild(item);
        });
      }
      button.addEventListener('click', function(ev){
        ev.preventDefault(); ev.stopPropagation();
        if(openMinistryMenu && openMinistryMenu.button === button){ closeMinistryMenu(); return; }
        closeMinistryMenu();
        var menu = make('div','min-menu is-floating'); menu.setAttribute('role','menu');
        fillMenu(menu, false); document.body.appendChild(menu);
        var r = button.getBoundingClientRect(); var h = menu.offsetHeight; var w = menu.offsetWidth;
        var top = r.bottom + 4; if(top + h > window.innerHeight - 8 && r.top - h - 4 > 8) top = r.top - h - 4;
        menu.style.top = Math.max(8, top) + 'px'; menu.style.left = Math.max(8, Math.min(r.left, window.innerWidth - w - 8)) + 'px';
        button.classList.add('on'); button.setAttribute('aria-expanded','true');
        openMinistryMenu = { menu:menu, button:button };
      });
      paint(); wrap.appendChild(button);
      return wrap;
    }
    function renderPeopleTable(card, rows, emptyMessage, options){
      appendGeneratedTable(card, [
        {label:'Name', render:function(row){ var nm = personName(row); var cell = make('span','beta-person'); var av = make('span','av', String(nm || '').trim().split(/\s+/).filter(Boolean).slice(0,2).map(function(w){ return w[0]; }).join('').toUpperCase() || '·'); cell.appendChild(av); cell.appendChild(make('span','name', nm)); return cell; }},
        {label:'Type', render:function(row){ return profileIsNewConvert(row) ? 'New convert' : profileIsVisitor(row) ? 'Visitor' : (row.staffTitle || labelize(row.role || row.profileType || 'Member')); }},
        {label:'Ministries', render:renderMinistryCell},
        {label:'Phone', render:function(row){ return row.phone || row.mobile || '-'; }},
        {label:'Email', render:function(row){ return row.email || '-'; }},
        {label:'ID', render:function(row){ return row.memberId || row.member_id || row.id || '-'; }},
        {label:'Joined', render:function(row){ return formatDateOnly(row.joinDate || row.memberCreatedAt || row.createdAt || row.created_at || row.joinedAt); }},
        {label:'Actions', render:renderPersonActionButtons}
      ], rows, emptyMessage, options);
    }
    // Admin › Access › Staff access: one table, the role picked and saved on the person's own row.
    var STAFF_ROLE_CHOICES = [['member','Member · no portal'],['admin','Admin · full access'],['finance','Finance · accountant'],['pastor','Pastor'],['associate_pastor','Associate pastor'],['kids_team','Kids team'],['connect_group_leader','Connect group leader'],['comms','Communications'],['volunteer','Volunteer'],['usher','Usher'],['teacher','Teacher'],['prayer_team_lead','Prayer team lead'],['secretary','Secretary · pastors\u2019 diaries']];
    function staffRoleValue(row){ var r = String(row.role || 'member').toLowerCase(); if(r === 'accountant') return 'finance'; if(r === 'pastor' && /associate pastor/i.test(String(row.staffTitle || ''))) return 'associate_pastor'; return r; }
    function renderStaffRoleTable(host, rows){
      var me = String(live.profile && live.profile.id || '');
      appendGeneratedTable(host, [
        {label:'Name', render:function(row){ var nm = personName(row); var cell = make('span','beta-person'); cell.appendChild(make('span','av', String(nm || '').trim().split(/\s+/).filter(Boolean).slice(0,2).map(function(w){ return w[0]; }).join('').toUpperCase() || '·')); cell.appendChild(make('span','name', nm)); return cell; }},
        {label:'Type', render:function(row){ return profileIsNewConvert(row) ? 'New convert' : profileIsVisitor(row) ? 'Visitor' : 'Member'; }},
        {label:'Role', render:function(row){
          var wrap = make('div','role-cell');
          var select = make('select',''); select.setAttribute('aria-label','Role for ' + personName(row));
          STAFF_ROLE_CHOICES.forEach(function(c){ var o = make('option','', c[1]); o.value = c[0]; select.appendChild(o); });
          var saved = staffRoleValue(row); select.value = saved;
          var save = make('button','btn','Save'); save.type = 'button'; save.hidden = true;
          var self = String(row.memberPk) === me;
          if(self){ select.disabled = true; select.title = 'You cannot change your own role'; }
          select.addEventListener('change', function(){ save.hidden = select.value === saved; });
          save.addEventListener('click', function(){
            save.disabled = true; save.textContent = 'Saving';
            apiRequest('/api/admin/members/' + encodeURIComponent(row.memberPk) + '/role', { method:'PATCH', body:{ role:select.value } })
              .then(function(res){ var m = (res && res.member) || {}; row.role = m.role || row.role; row.staffTitle = m.staffTitle || null; saved = staffRoleValue(row); select.value = saved; save.hidden = true; showToast(personName(row) + ' is now ' + (STAFF_ROLE_CHOICES.filter(function(c){ return c[0] === saved; })[0] || [0,'updated'])[1].split(' · ')[0] + '. Their old sessions have ended.'); })
              .catch(function(err){ showToast(err && err.message ? err.message : 'Could not save the role.'); })
              .finally(function(){ save.disabled = false; save.textContent = 'Save'; });
          });
          wrap.appendChild(select); wrap.appendChild(save);
          return wrap;
        }},
        {label:'Phone', render:function(row){ return row.phone || row.mobile || '-'; }},
        {label:'Email', render:function(row){ return row.email || '-'; }}
      ], rows, 'No matching people. Try another name or identifier.', {noPaging:true});
    }
    // Each directory query runs against the whole church; results are not a dashboard snapshot.
    function renderDirectoryPage(card, profileType, manageRoles){
      var owner = String(live.profile && live.profile.id || '') + ':' + String(live.church && live.church.id || '');
      var storageKey = 'churpay.directory:' + owner + ':' + (profileType || 'ALL');
      var saved = {};
      try { saved = JSON.parse(sessionStorage.getItem(storageKey) || '{}'); } catch(_err) {}
      var pageSize = (window.BetaTables && typeof BetaTables.betaTablePageSize === 'function') ? BetaTables.betaTablePageSize() : 20;
      var state = { search:saved.search || '', offset:Math.max(0,Number(saved.offset)||0), limit:pageSize };
      var form = make('form','drawer-form directory-search');
      form.setAttribute('role','search');
      form.setAttribute('aria-label','Search people');
      var label = make('label','');
      label.appendChild(make('span','','Search people'));
      var input = make('input',''); input.type='search'; input.value=state.search; input.placeholder='Name, member ID, phone or email'; label.appendChild(input);
      var searchButton=make('button','btn','Search');searchButton.type='submit';
      // Possible duplicates (same name, phone or email) above the list; a merge reloads it (founder 2026-09-29).
      var dupHost=make('div','');card.appendChild(dupHost);
      form.appendChild(label);form.appendChild(searchButton);card.appendChild(form);
      var status=make('p','sub','Loading people…');status.setAttribute('role','status');
      var table=make('div','');card.appendChild(table);
      var paging=make('div','page-actions directory-pager');card.appendChild(paging);
      paging.appendChild(status);
      var previous=make('button','btn','Previous'), next=make('button','btn','Next');
      previous.type=next.type='button';previous.setAttribute('aria-label','Previous page');next.setAttribute('aria-label','Next page');paging.appendChild(previous);paging.appendChild(next);
      var generation=0;
      function load(){
        var requestGeneration=++generation;
        searchButton.disabled=previous.disabled=next.disabled=true;status.textContent='Loading people…';
        try { sessionStorage.setItem(storageKey,JSON.stringify(state)); } catch(_err) {}
        return apiRequest('/api/admin/church-life/member-profiles'+buildQuery({search:state.search,profileType:profileType||'',limit:state.limit,offset:state.offset})).then(function(data){
          if(requestGeneration!==generation || !card.isConnected) return;
          var rows=arrayOf(data.profiles), count=Number(data.meta && data.meta.count || 0);
          if(!rows.length && state.offset>0 && count>0){state.offset=Math.max(0,Math.floor((count-1)/state.limit)*state.limit);return load();}
          var byId=new Map(arrayOf(live.profiles).map(function(row){return [row.memberPk,row];}));rows.forEach(function(row){byId.set(row.memberPk,row);});live.profiles=Array.from(byId.values());
          table.replaceChildren();
          status.textContent=count ? 'Showing '+(state.offset+1)+' to '+(state.offset+rows.length)+' of '+count.toLocaleString('en-ZA').replace(/,/g,' ')+(state.search?' matching your search':'') : 'Nobody matches these filters.';
          if(manageRoles) renderStaffRoleTable(table, rows); else renderPeopleTable(table,rows,'No matching people. Try another name or identifier.',{noPaging:true});
          previous.disabled=state.offset===0;next.disabled=state.offset+rows.length>=count;
        }).catch(function(err){if(requestGeneration!==generation)return;table.replaceChildren();status.textContent='People could not be loaded: '+err.message+'. Select Search to retry.';}).finally(function(){if(requestGeneration===generation)searchButton.disabled=false;});
      }
      form.onsubmit=function(event){event.preventDefault();window.clearTimeout(typingTimer);state.search=input.value.trim();state.offset=0;load();};
      // Results follow the typing (founder 2026-09-29): a short pause after each key searches, one word or several.
      var typingTimer=null;
      input.addEventListener('input',function(){
        window.clearTimeout(typingTimer);
        typingTimer=window.setTimeout(function(){
          var q=input.value.trim(); if(q===state.search) return;
          if(q.length===1) return;
          state.search=q;state.offset=0;load();
        },300);
      });
      previous.onclick=function(){state.offset=Math.max(0,state.offset-state.limit);load();};
      next.onclick=function(){state.offset+=state.limit;load();};
      if(!manageRoles && window.ChurpayDuplicates) window.ChurpayDuplicates.render(dupHost,{toast:showToast,onMerged:function(){load();}});
      load();
    }
    function householdReason(reason){
      return { address:'Same address', surname:'Same address and surname', kids:'Parent of a child on record', invited:'Invited from the app', import:'From the old household field', admin:'Added by the office', member:'Created in the app' }[String(reason || '')] || labelize(reason || 'Suggested');
    }
    function householdMemberWord(m){
      return statusNode({ label:m.status === 'CONFIRMED' ? labelize(m.role || 'Member') : 'Suggested', cls:m.status === 'CONFIRMED' ? 'ok' : 'warn' });
    }
    function loadHouseholdsWorkspace(force){
      if(live.households && !force) return Promise.resolve(live.households);
      return apiRequest('/api/admin/households/workspace' + (force ? '?reconcile=1' : '')).then(function(data){ live.households = data || { households:[], suggestions:[], meta:{} }; return live.households; });
    }
    function renderHouseholdsPage(card){
      if(!live.households){
        var loading = make('p','beta-page-note','Looking at addresses…');
        card.appendChild(loading);
        loadHouseholdsWorkspace(false).then(function(){ loading.remove(); paintHouseholdsPage(card); }).catch(function(err){ loading.textContent = err && err.message || 'Households could not be loaded.'; });
        return;
      }
      paintHouseholdsPage(card);
    }
    function paintHouseholdsPage(card){
      var data = live.households || { households:[], suggestions:[], meta:{} };
      var households = arrayOf(data.households);
      var suggestions = arrayOf(data.suggestions);
      var placed = households.reduce(function(n, h){ return n + Number(h.confirmedCount || 0); }, 0);
      renderMiniCard(card, [
        ['Households', formatCount(households.filter(function(h){ return h.status === 'CONFIRMED'; }).length)],
        ['People placed', formatCount(placed)],
        ['Suggestions', formatCount(suggestions.length)],
        ['Found from addresses', formatCount(households.filter(function(h){ return h.source === 'AUTO'; }).length)]
      ]);
      var toolbar = make('div','beta-page-toolbar');
      toolbar.appendChild(make('p','', 'Same address and surname join automatically. A different surname at the same address waits here until someone confirms.'));
      var again = make('button','btn ghost','Look at addresses again');
      again.type = 'button';
      again.addEventListener('click', function(){
        again.disabled = true;
        loadHouseholdsWorkspace(true).then(function(){ showToast('Addresses checked.'); refreshSectionPageNow(); }).catch(function(err){ showToast(err && err.message || 'Could not check addresses.'); }).then(function(){ again.disabled = false; });
      });
      toolbar.appendChild(again);
      card.appendChild(toolbar);
      if(suggestions.length){
        appendPageSubhead(card, 'Waiting for a yes', 'Confirm family, or say they only share the address.');
        appendGeneratedTable(card, [
          {label:'Person', render:function(row){ return row.name; }},
          {label:'Household', render:function(row){ return row.householdName; }},
          {label:'Why', render:function(row){ return householdReason(row.reason); }},
          {label:'Phone', render:function(row){ return row.phone || '-'; }},
          {label:'Actions', render:function(row){ return actionButtons([
            {label:'Confirm', action:'household-confirm', id:row.householdId + ':' + row.memberPk},
            {label:'Not family', action:'household-dismiss', id:row.householdId + ':' + row.memberPk, cls:'ghost'}
          ]); }}
        ], suggestions, 'Nobody waiting.');
      }
      appendPageSubhead(card, 'Households', 'Open one to change roles, the head, or who belongs.');
      appendGeneratedTable(card, [
        {label:'Household', render:function(row){ return row.name; }},
        {label:'Address', render:function(row){ return row.address || '-'; }},
        {label:'People', render:function(row){ return row.members.filter(function(m){ return m.status === 'CONFIRMED'; }).map(function(m){ return m.name.split(' ')[0]; }).join(', ') + (row.suggestedCount ? ' · +' + row.suggestedCount + ' suggested' : ''); }},
        {label:'Found', render:function(row){ return { AUTO:'From addresses', MEMBER:'In the app', ADMIN:'By the office', IMPORT:'Old household field' }[row.source] || labelize(row.source); }},
        {label:'Status', render:function(row){ return statusNode({ label:row.suggestedCount ? 'Needs a look' : 'All confirmed', cls:row.suggestedCount ? 'warn' : 'ok' }); }},
        {label:'Actions', render:function(row){ return actionButtons([
          {label:'Open', action:'household-open', id:row.id},
          {label:'Merge into…', action:'household-merge', id:row.id, cls:'ghost'},
          {label:'Remove', action:'household-remove', id:row.id, cls:'danger'}
        ]); }}
      ], households, 'No households yet. Add addresses to member profiles, or create one.');
    }
    function refreshSectionPageNow(){
      var panel = document.querySelector('.panel.active');
      var active = panel && panel.querySelector('.section-tabs button.active');
      if(active) active.click();
    }
    function betaHouseholdRequest(path, options){
      live.households = null;
      return apiRequest(path, options).then(function(data){ if(data && data.households) live.households = data; return { message:data && data.message || 'Done.', refresh:false, rerender:true }; });
    }
    function betaOpenHousehold(id){
      var data = live.households || {};
      var row = arrayOf(data.households).find(function(h){ return h.id === id; });
      if(!row) throw new Error('Household not found.');
      var dialog = betaDialog({ title:row.name, message:'', confirmText:'Close', cancelText:'Rename' });
      var message = document.getElementById('betaModalMessage');
      if(message){
        var sheet = make('div','beta-submission-sheet');
        var addr = make('div','beta-submission-sheet__row'); addr.appendChild(make('span','','Address')); addr.appendChild(make('strong','', row.address || 'No address yet')); sheet.appendChild(addr);
        var found = make('div','beta-submission-sheet__row'); found.appendChild(make('span','','Found')); found.appendChild(make('strong','', { AUTO:'From addresses', MEMBER:'In the app', ADMIN:'By the office', IMPORT:'Old household field' }[row.source] || labelize(row.source))); sheet.appendChild(found);
        sheet.appendChild(make('h4','','People'));
        row.members.forEach(function(m){
          var line = make('div','beta-submission-sheet__row beta-household-line');
          line.appendChild(make('span','', m.name + (m.phone ? ' · ' + m.phone : '')));
          var right = make('div','beta-household-line__tools');
          var role = make('select');
          ['HEAD','SPOUSE','PARENT','CHILD','RELATIVE','LODGER','MEMBER'].forEach(function(r){ var o = make('option','', labelize(r)); o.value = r; role.appendChild(o); });
          role.value = m.role || 'MEMBER';
          role.addEventListener('change', function(){ betaHouseholdRequest('/api/admin/households/' + encodeURIComponent(row.id) + '/members/' + encodeURIComponent(m.memberPk), { method:'PATCH', body:{ role:role.value } }).then(function(r){ showToast(r.message); }).catch(function(err){ showToast(err.message || 'Could not update.'); }); });
          right.appendChild(role);
          if(m.status !== 'CONFIRMED'){
            var ok = make('button','btn primary','Confirm'); ok.type = 'button';
            ok.addEventListener('click', function(){ betaHouseholdRequest('/api/admin/households/' + encodeURIComponent(row.id) + '/members', { method:'POST', body:{ memberPk:m.memberPk, role:role.value } }).then(function(r){ showToast(r.message); line.classList.add('is-ok'); ok.remove(); }).catch(function(err){ showToast(err.message || 'Could not confirm.'); }); });
            right.appendChild(ok);
            right.appendChild(make('em','beta-household-line__why', householdReason(m.reason)));
          }
          var rm = make('button','btn ghost','Remove'); rm.type = 'button';
          rm.addEventListener('click', function(){ betaHouseholdRequest('/api/admin/households/' + encodeURIComponent(row.id) + '/members/' + encodeURIComponent(m.memberPk), { method:'DELETE' }).then(function(r){ showToast(r.message); line.remove(); }).catch(function(err){ showToast(err.message || 'Could not remove.'); }); });
          right.appendChild(rm);
          line.appendChild(right);
          sheet.appendChild(line);
        });

        // Put anyone in the church into this household by name, member number or phone. The office already
        // holds the directory, so this searches the whole roll rather than only what the address engine guessed.
        sheet.appendChild(make('h4','','Add someone'));
        var addWrap = make('div','beta-household-add');
        var addField = make('div','beta-household-add__field');
        var addInput = make('input'); addInput.type = 'search'; addInput.placeholder = 'Search a name, member number or phone'; addInput.setAttribute('aria-label','Search people to add to this household');
        addField.appendChild(addInput);
        var addResults = make('div','beta-household-add__results');
        addWrap.appendChild(addField); addWrap.appendChild(addResults); sheet.appendChild(addWrap);

        var addTimer = 0, addSeq = 0;
        function renderAddResults(people){
          addResults.replaceChildren();
          if(!people.length){ addResults.appendChild(make('em','beta-household-line__why','No one matches that yet.')); return; }
          people.forEach(function(p){
            if(row.members.some(function(m){ return m.memberPk === p.memberPk; })) return;
            var hit = make('div','beta-submission-sheet__row beta-household-line');
            hit.appendChild(make('span','', p.name + (p.memberId ? ' · ' + p.memberId : '') + (p.where ? ' · ' + p.where : '')));
            var tools = make('div','beta-household-line__tools');
            if(p.householdId && p.householdId !== row.id) tools.appendChild(make('em','beta-household-line__why','In ' + p.householdName));
            var addRole = make('select');
            ['MEMBER','HEAD','SPOUSE','PARENT','CHILD','RELATIVE','LODGER'].forEach(function(r){ var o = make('option','', labelize(r)); o.value = r; addRole.appendChild(o); });
            var addBtn = make('button','btn primary', p.householdId && p.householdId !== row.id ? 'Move here' : 'Add'); addBtn.type = 'button';
            addBtn.addEventListener('click', function(){
              addBtn.disabled = true;
              betaHouseholdRequest('/api/admin/households/' + encodeURIComponent(row.id) + '/members', { method:'POST', body:{ memberPk:p.memberPk, role:addRole.value } })
                .then(function(r){ showToast(r.message); hit.remove(); })
                .catch(function(err){ addBtn.disabled = false; showToast(err.message || 'Could not add them.'); });
            });
            tools.appendChild(addRole); tools.appendChild(addBtn);
            hit.appendChild(tools); addResults.appendChild(hit);
          });
        }
        addInput.addEventListener('input', function(){
          window.clearTimeout(addTimer);
          var q = addInput.value.trim();
          if(q.length < 2){ addResults.replaceChildren(); return; }
          var seq = ++addSeq;
          addTimer = window.setTimeout(function(){
            apiRequest('/api/admin/households/people?q=' + encodeURIComponent(q))
              .then(function(data){ if(seq === addSeq) renderAddResults(arrayOf(data && data.people)); })
              .catch(function(){ if(seq === addSeq) addResults.replaceChildren(make('em','beta-household-line__why','Could not search right now.')); });
          }, 280);
        });

        message.appendChild(sheet);
      }
      return dialog.then(function(value){
        refreshSectionPageNow();
        if(value === null) return betaPrompt('New name for this household:', { title:'Rename household', defaultValue:row.name, confirmText:'Save' }).then(function(name){
          if(!name) return { message:'', refresh:false };
          return betaHouseholdRequest('/api/admin/households/' + encodeURIComponent(row.id), { method:'PATCH', body:{ name:name } }).then(function(r){ refreshSectionPageNow(); return r; });
        });
        return { message:'', refresh:false };
      });
    }
    function betaMergeHousehold(id){
      var data = live.households || {};
      var row = arrayOf(data.households).find(function(h){ return h.id === id; });
      if(!row) throw new Error('Household not found.');
      var others = arrayOf(data.households).filter(function(h){ return h.id !== id; });
      if(!others.length) throw new Error('There is no other household to merge into.');
      return betaPrompt('Type the name of the household to keep. ' + row.name + ' will be folded into it:', { title:'Merge households', placeholder:others[0].name, confirmText:'Merge' }).then(function(name){
        if(!name) return { message:'', refresh:false };
        var target = others.find(function(h){ return h.name.toLowerCase() === String(name).trim().toLowerCase(); }) || others.find(function(h){ return h.name.toLowerCase().indexOf(String(name).trim().toLowerCase()) >= 0; });
        if(!target) throw new Error('No household called "' + name + '".');
        return betaHouseholdRequest('/api/admin/households/merge', { method:'POST', body:{ sourceId:id, targetId:target.id } }).then(function(r){ refreshSectionPageNow(); return r; });
      });
    }
    function renderMembersPage(card){ renderDirectoryPage(card,'MEMBER',false); }
    function renderVisitorsPage(card){ renderDirectoryPage(card,'VISITOR',false); }
    function renderNewConvertsPage(card){
      var metrics = newConvertMetrics();
      var rows = metrics.rows.slice().sort(function(a,b){
        return new Date(b.createdAt || 0) - new Date(a.createdAt || 0);
      }).slice(0,80);
      renderMiniCard(card, [
        ['This month', formatCount(metrics.thisMonth.length)],
        ['Need follow-up', formatCount(metrics.open.length)],
        ['Convert profiles', formatCount(metrics.profiles.length)]
      ]);
      appendPageSubhead(card, 'New Converts care queue', 'Follow up, close completed care, or open the member record.');
      appendGeneratedTable(card, [
        {label:'Person', render:function(row){ return row.personName || row.memberName || row.visitorName || personName(row); }},
        {label:'Decision recorded', render:function(row){ return formatDateOnly(row.createdAt); }},
        {label:'Due', render:function(row){ return formatDateOnly(row.dueAt); }},
        {label:'Assigned to', render:function(row){ return row.assignedMemberName || row.assignedToName || 'Care team'; }},
        {label:'Status', render:function(row){ return labelize(row.status || 'Open'); }},
        {label:'Actions', render:function(row){ return actionButtons([
          {label:'Close', action:'followup-close', id:row.id, hidden:['CLOSED','CANCELLED'].indexOf(String(row.status || '').toUpperCase()) >= 0}
        ]); }}
      ], rows, 'No follow-ups open for new converts.');
      appendPageSubhead(card, 'New Convert members', 'Test entries can be deleted here without searching through the full member directory.');
      renderPeopleTable(card, metrics.profiles.slice(0,80), 'No New Convert member profiles are linked.');
    }
    function renderFollowupsPage(card){
      var rows = arrayOf(live.followups).slice(0,60);
      var firstTime = arrayOf(live.autoPreview && live.autoPreview.firstTimeVisitors).slice(0,30);
      renderMiniCard(card, [
        ['Open follow-ups', formatCount(rows.filter(function(row){ return String(row.status || '').toUpperCase() !== 'CLOSED'; }).length)],
        ['First-time queue', formatCount(firstTime.length)],
        ['Missed three weeks', formatCount(arrayOf(live.autoPreview && live.autoPreview.missedThreeWeeks).length)],
        ['At-risk predicted', formatCount(arrayOf(live.autoPreview && live.autoPreview.atRiskPredicted).length)]
      ]);
      appendGeneratedTable(card, [
        {label:'Title', render:function(row){ return row.title || row.visitorName || row.memberName || 'Follow-up'; }},
        {label:'Person', render:function(row){ return row.memberName || row.visitorName || personName(row); }},
        {label:'Due', render:function(row){ return formatDateOnly(row.dueAt || row.createdAt); }},
        {label:'Assigned to', render:function(row){ return row.assignedToName || row.assignedMemberName || row.ownerName || 'Care team'; }},
        {label:'Status', render:function(row){ return labelize(row.status || 'Open'); }},
        {label:'Actions', render:function(row){ return actionButtons([
          {label:'Close', action:'followup-close', id:row.id, cls:'danger', hidden:String(row.status || '').toUpperCase() === 'CLOSED'}
        ]); }}
      ], rows, 'No follow-ups yet.');
      appendGeneratedTable(card, [
        {label:'Visitor', render:function(row){ return personName(row); }},
        {label:'First seen', render:function(row){ return formatDateOnly(row.firstSeenAt || row.serviceDate || row.lastSeenAt); }},
        {label:'Contact', render:function(row){ return [row.phone, row.email].filter(Boolean).join(' | ') || '-'; }},
        {label:'Source', render:function(row){ return labelize(row.rule || row.reason || 'First-time'); }}
      ], firstTime, 'No first-time visitor suggestions yet.');
    }
    function renderAttendancePage(card){
      var rows = arrayOf(live.attendance && live.attendance.rows).slice(0,30);
      if(!rows.length){
        rows = arrayOf(live.services).filter(function(row){ return attendanceRowTotal(row) !== null; }).slice(0,30);
      }
      appendGeneratedTable(card, [
        {label:'Service', render:function(row){ return attendanceRowName(row); }},
        {label:'Date', render:function(row){ return formatDateOnly(attendanceRowDate(row)); }},
        {label:'Total', align:'right', render:function(row){ return formatCount(attendanceRowTotal(row)); }},
        {label:'Guests', align:'right', render:function(row){ return formatCount(attendanceFirstTime(row)); }}
      ], rows, 'No attendance records yet.');
    }
    function renderCheckinPage(card){
      var services = sortServicesNearestFirst(live.services).slice(0,20);
      var childRows = firstArrayValue(live.childrenCheckins, ['checkIns']).slice(0,12);
      var liveRows = firstArrayValue(live.liveCheckins, ['rows']).slice(0,120);
      var liveSummary = live.liveCheckins && live.liveCheckins.summary || {};
      var liveService = live.liveCheckins && live.liveCheckins.service || null;
      renderMiniCard(card, [
        ['Services', formatCount(services.length)],
        ['Open services', formatCount(services.filter(function(row){ return row.published !== false; }).length)],
        ['Live check-ins', formatCount(firstNumber([liveSummary.checkedInPeopleTotal, liveSummary.total, liveRows.length],0))],
        ['Online', formatCount(firstNumber([liveSummary.streamTotal, liveSummary.onlineCount],0))],
        ['Children open', formatCount(childRows.filter(function(row){ return !(row.checkedOutAt || row.checked_out_at); }).length)]
      ]);
      appendPageSubhead(card, 'Live desk roster', liveService ? [liveService.serviceName || liveService.name, formatDateOnly(liveService.serviceDate || liveService.startsAt)].filter(Boolean).join(' · ') : 'The latest published service roster.');
      appendGeneratedTable(card, [
        {label:'Person', render:function(row){ return row.personName || row.memberName || row.fullName || '-'; }},
        {label:'Type', render:function(row){ return labelize(row.personType || (row.isVisitorProfile ? 'Visitor' : 'Member')); }},
        {label:'Method', render:function(row){ return labelize(row.checkInSource || row.method || '-'); }},
        {label:'Contact', render:function(row){ return [row.personPhone || row.memberPhone, row.personEmail || row.memberEmail].filter(Boolean).join(' · ') || '-'; }},
        {label:'Checked in', render:function(row){ return formatDateTime(row.checkedInAt || row.createdAt); }}
      ], liveRows, 'No live check-ins for the latest service yet.');
      appendGeneratedTable(card, [
        {label:'Service', render:function(row){ return row.serviceName || row.name || '-'; }},
        {label:'Date', render:function(row){ return formatDateOnly(row.serviceDate || row.startsAt); }},
        {label:'Total', align:'right', render:function(row){ return formatCount(attendanceRowTotal(row)); }},
        {label:'Children', align:'right', render:function(row){ return formatCount(attendanceRowChildren(row)); }},
        {label:'Actions', render:function(row){ return actionButtons([
          {label:'Member check-in', action:'service-use', id:row.id},
          {label:'Visitor check-in', action:'service-visitor', id:row.id},
          {label:'Child check-in', action:'service-child', id:row.id},
          {label:'Attendance', action:'service-attendance', id:row.id}
        ]); }}
      ], services, 'No service check-in rows yet.');
    }
    function parentDeliveryReason(row){
      var err = String(row.providerError || '').trim();
      if(!err) return row.providerMessageId ? 'Delivered to the provider' : (/sent|delivered|read/i.test(String(row.status || '')) ? 'Delivered' : '-');
      if(/credential|unauthori|auth|token|api key/i.test(err)) return 'Messaging not connected yet · set up WhatsApp or SMS under Admin › Integrations';
      if(/NO_CHANNEL|no channel|no phone|no push/i.test(err)) return 'No phone or app channel for this parent';
      if(/opt.?out|consent|blocked/i.test(err)) return 'Parent has not opted in';
      if(/quota|limit|budget/i.test(err)) return 'Message allowance used up';
      return err.length > 90 ? err.slice(0, 87) + '…' : err;
    }
    function renderChildrenPage(card){
      var rows = firstArrayValue(live.childrenCheckins, ['checkIns']).slice(0,60);
      var profiles = firstArrayValue(live.childrenHousehold, ['children']).slice(0,120);
      var openRows = rows.filter(function(row){ return !(row.checkedOutAt || row.checked_out_at); });
      renderMiniCard(card, [
        ['Child profiles', formatCount(profiles.length)],
        ['Open pickups', formatCount(openRows.length)],
        ['Picked up', formatCount(rows.length - openRows.length)],
        ['Services', formatCount(new Set(rows.map(function(row){ return row.serviceId || row.serviceName || ''; }).filter(Boolean)).size)]
      ]);
      appendPageSubhead(card, 'Child profiles', 'Saved household children and returning walk-ins.');
      appendGeneratedTable(card, [
        {label:'Child', render:function(row){ return row.childName || row.childMemberName || 'Child'; }},
        {label:'Parent', render:function(row){ return row.parentMemberName || row.parentName || '-'; }},
        {label:'Contact', render:function(row){ return [row.parentPhone, row.parentEmail].filter(Boolean).join(' · ') || '-'; }},
        {label:'Source', render:function(row){ return labelize(row.source || 'Household'); }},
        {label:'Grade', render:function(row){ return row.schoolGrade || '-'; }},
        {label:'Last seen', render:function(row){ return formatDateOnly(row.lastSeenAt || row.updatedAt); }},
        {label:'Actions', render:function(row){ return actionButtons([
          {label:'Edit', action:'child-profile-edit', id:row.selectionKey || row.id}
        ]); }}
      ], profiles, 'No household or walk-in child records yet.');
      appendPageSubhead(card, 'Check-in history', 'Current and recent child check-ins and pickups.');
      appendGeneratedTable(card, [
        {label:'Child', render:function(row){ return row.childName || row.childMemberName || 'Child'; }},
        {label:'Parent', render:function(row){ return row.parentName || row.parentMemberName || row.guardianName || '-'; }},
        {label:'Service', render:function(row){ return row.serviceName || '-'; }},
        {label:'Checked in', render:function(row){ return formatDateTime(row.checkedInAt || row.createdAt); }},
        {label:'Picked up', render:function(row){ return row.checkedOutAt || row.checked_out_at ? formatDateTime(row.checkedOutAt || row.checked_out_at) : 'Open'; }},
        {label:'Actions', render:function(row){ return actionButtons([
          {label:'Record pickup', action:'child-pickup-row', id:row.id, hidden:!!(row.checkedOutAt || row.checked_out_at)}
        ]); }}
      ], rows, 'No children check-ins yet.');
      var delivery = live.childrenMessageDelivery || {};
      var deliveryRows = firstArrayValue(delivery, ['rows']).slice(0,30);
      appendPageSubhead(card, 'Parent message delivery', 'Recent check-in and pickup notifications sent to parents and guardians.');
      appendGeneratedTable(card, [
        {label:'Sent', render:function(row){ return formatDateTime(row.sentAt); }},
        {label:'Parent', render:function(row){ return row.memberName || row.memberId || row.toPhone || '-'; }},
        {label:'Channel', render:function(row){ return labelize(row.channel || '-'); }},
        {label:'Message', render:function(row){ return labelize(row.templateKey || 'Notification'); }},
        {label:'Status', render:function(row){ return labelize(row.status || '-'); }},
        {label:'Why', render:function(row){ return parentDeliveryReason(row); }}
      ], deliveryRows, 'No parent message attempts in the last 14 days.');
    }
    function renderCarePage(card){
      var apologies = arrayOf(live.apologies).slice(0,40);
      var followups = arrayOf(live.followups).slice(0,30);
      renderMiniCard(card, [
        ['Care follow-ups', formatCount(followups.length)],
        ['Apologies', formatCount(apologies.length)],
        ['Open follow-ups', formatCount(followups.filter(function(row){ return String(row.status || '').toUpperCase() !== 'CLOSED'; }).length)],
        ['Pending apologies', formatCount(apologies.filter(function(row){ return String(row.status || '').toUpperCase() !== 'ACKNOWLEDGED'; }).length)]
      ]);
      appendGeneratedTable(card, [
        {label:'Person', render:function(row){ return row.memberName || row.fullName || personName(row); }},
        {label:'Service', render:function(row){ return row.serviceName || '-'; }},
        {label:'Reason', render:function(row){ return row.reason || row.message || '-'; }},
        {label:'Status', render:function(row){ return labelize(row.status || 'New'); }},
        {label:'Received', render:function(row){ return formatDateTime(row.createdAt); }},
        {label:'Actions', render:function(row){ return actionButtons([
          {label:'Acknowledge', action:'apology-ack', id:row.id, hidden:String(row.status || '').toUpperCase() === 'ACKNOWLEDGED'}
        ]); }}
      ], apologies, 'No apologies yet.');
      appendGeneratedTable(card, [
        {label:'Follow-up', render:function(row){ return row.title || row.visitorName || row.memberName || 'Care case'; }},
        {label:'Person', render:function(row){ return row.memberName || row.visitorName || personName(row); }},
        {label:'Due', render:function(row){ return formatDateOnly(row.dueAt); }},
        {label:'Status', render:function(row){ return labelize(row.status || 'Open'); }}
      ], followups, 'No care follow-ups yet.');
      /* Classic's "Church members in follow-up": one row per person, however many cases they carry. */
      var byPerson = {};
      arrayOf(live.followups).forEach(function(row){
        var key = String(row.memberPk || row.memberId || row.personName || row.visitorName || '').trim(); if(!key) return;
        var open = String(row.status || 'OPEN').toUpperCase() !== 'CLOSED' && !row.completedAt;
        var entry = byPerson[key] || (byPerson[key] = { name:row.personName || row.memberName || row.visitorName || 'Person', contact:[row.memberPhone, row.memberEmail, row.visitorContact].filter(Boolean)[0] || '', open:0, total:0, nextDue:null, memberPk:row.memberPk || '' });
        entry.total += 1;
        if(open){ entry.open += 1; var due = row.dueAt ? new Date(row.dueAt) : null; if(due && !isNaN(due) && (!entry.nextDue || due < entry.nextDue)) entry.nextDue = due; }
      });
      var people = Object.keys(byPerson).map(function(k){ return byPerson[k]; }).filter(function(p){ return p.open > 0; }).sort(function(a,b){ return (a.nextDue || 0) - (b.nextDue || 0); });
      appendPageSubhead(card, 'Members in follow-up', 'Who is being cared for right now, and when the next step is due.');
      appendGeneratedTable(card, [
        {label:'Member', render:function(p){ return p.name; }},
        {label:'Contact', render:function(p){ return p.contact || '-'; }},
        {label:'Open follow-ups', align:'right', render:function(p){ return formatCount(p.open); }},
        {label:'Next due', render:function(p){ return p.nextDue ? formatDateOnly(p.nextDue.toISOString()) : '-'; }},
        {label:'Actions', render:function(p){ return p.memberPk ? actionButtons([{label:'Record', action:'person-record', id:p.memberPk, cls:'ghost'}]) : '-'; }}
      ], people, 'Nobody in follow-up right now.');
      /* Classic's "Care timeline": recent pastoral activity across follow-ups, prayer replies and apologies. */
      var timeline = [];
      arrayOf(live.followups).forEach(function(row){
        timeline.push({ at:row.completedAt || row.updatedAt || row.createdAt, who:row.personName || row.memberName || row.visitorName || 'Person', what:(row.completedAt ? 'Follow-up closed' : String(row.status || '').toUpperCase() === 'CLOSED' ? 'Follow-up closed' : 'Follow-up ' + (row.updatedAt && row.updatedAt !== row.createdAt ? 'updated' : 'opened')) + ' · ' + (row.title || labelize(row.followupType || 'Care')), by:row.assignedMemberName || '' });
      });
      arrayOf(live.prayerRequests).forEach(function(row){
        timeline.push({ at:row.createdAt, who:row.memberName || 'Member', what:'Prayer request · ' + (row.subject || labelize(row.category || 'Prayer')), by:'' });
        if(row.pastoralReply) timeline.push({ at:row.pastoralRepliedAt || row.updatedAt, who:row.memberName || 'Member', what:'Pastoral reply sent', by:row.pastoralRepliedBy || '' });
      });
      arrayOf(live.apologies && (live.apologies.apologies || live.apologies)).forEach(function(row){
        timeline.push({ at:row.createdAt || row.submittedAt, who:row.memberName || row.personName || 'Member', what:'Apology · ' + (row.serviceName || 'service') + (row.reason ? ' · ' + labelize(row.reason) : ''), by:'' });
      });
      timeline = timeline.filter(function(t){ return t.at; }).sort(function(a,b){ return new Date(b.at) - new Date(a.at); }).slice(0,30);
      appendPageSubhead(card, 'Care timeline', 'Recent pastoral activity, newest first.');
      appendGeneratedTable(card, [
        {label:'When', render:function(t){ return formatDateTime(t.at); }},
        {label:'Who', render:function(t){ return t.who; }},
        {label:'What happened', render:function(t){ return t.what; }},
        {label:'By', render:function(t){ return t.by || '-'; }}
      ], timeline, 'No pastoral activity yet.');

      // Needs a member spotted in the neighbourhood. The household is usually not in the church at all.
      // The street address is shown here because whoever is sent has to find it; it is never in the app
      // for anyone except the person who reported it and the person assigned.
      var helpRows = arrayOf(live.helpRequests && live.helpRequests.requests);
      var helpCounts = (live.helpRequests && live.helpRequests.counts) || {};
      appendPageSubhead(card, 'Someone needs help', 'Reported by members, about families who mostly do not come here yet.');
      renderMiniCard(card, [
        ['Waiting for you', formatCount(firstNumber([helpCounts['new']], 0))],
        ['Urgent', formatCount(firstNumber([helpCounts.urgent], 0))],
        ['Someone is going', formatCount(firstNumber([helpCounts.inHand], 0))],
        ['Helped', formatCount(firstNumber([helpCounts.helped], 0))]
      ]);
      appendGeneratedTable(card, [
        {label:'Need', render:function(row){ var b = make('button','table-link', row.title || labelize(row.needType)); b.type = 'button'; b.setAttribute('data-beta-row-action','help-open'); b.setAttribute('data-id', row.id); return b; }},
        {label:'Who', render:function(row){ return row.householdName || (row.forWhom === 'SELF' ? 'Themselves' : 'Not given'); }},
        {label:'Where', render:function(row){ return [row.addressLine1, row.suburb].filter(Boolean).join(', ') || row.area || '-'; }},
        {label:'How soon', render:function(row){ return labelize(row.urgency); }},
        {label:'Reported by', render:function(row){ return row.raisedByName || '-'; }},
        {label:'Assigned', render:function(row){ return row.assignedName || 'Nobody yet'; }},
        {label:'Status', render:function(row){ return labelize(row.status); }},
        {label:'Actions', render:function(row){ return actionButtons([
          {label:'Open', action:'help-open', id:row.id},
          {label:row.assignedMemberPk ? 'Reassign' : 'Assign', action:'help-assign', id:row.id},
          {label:'Helped', action:'help-helped', id:row.id, hidden:['HELPED','DECLINED','DUPLICATE'].indexOf(String(row.status || '').toUpperCase()) >= 0}
        ]); }}
      ], helpRows, 'Nothing reported yet. Members report needs from Church Life in the app.');
    }
    function renderBroadcastsPage(card){
      var broadcasts = arrayOf(live.broadcasts).slice(0,40);
      var audiences = arrayOf(live.broadcastAudiences).slice(0,30);
      var templates = arrayOf(live.broadcastTemplates).slice(0,30);
      var usage = live.messagingUsage && (live.messagingUsage.usage || live.messagingUsage.summary) || {};
      renderMiniCard(card, [
        ['Broadcasts', formatCount(broadcasts.length)],
        ['Audiences', formatCount(audiences.length)],
        ['Templates', formatCount(templates.length)],
        ['Messages used', formatCount(firstNumber([usage.used, usage.sent, usage.totalSent],0))]
      ]);
      appendGeneratedTable(card, [
        {label:'Broadcast', render:function(row){ return row.title || row.subject || '-'; }},
        {label:'Audience', render:function(row){ return labelize(row.segmentKey || row.audienceName || 'Members'); }},
        {label:'Recipients', align:'right', render:function(row){ return formatCount(firstNumber([row.recipientCount, row.sentCount, row.totalRecipients],0)); }},
        {label:'Status', render:function(row){ return labelize(row.status || 'Sent'); }},
        {label:'Sent', render:function(row){ return formatDateTime(row.sentAt || row.createdAt); }}
      ], broadcasts, 'No broadcasts yet.');
      appendGeneratedTable(card, [
        {label:'Audience', render:function(row){ return row.name || '-'; }},
        {label:'Segment', render:function(row){ return labelize(row.segmentKey || '-'); }},
        {label:'Description', render:function(row){ return row.description || '-'; }}
      ], audiences, 'No broadcast audiences yet.');
      appendGeneratedTable(card, [
        {label:'Template', render:function(row){ return row.name || row.title || '-'; }},
        {label:'Title', render:function(row){ return row.title || '-'; }},
        {label:'Default audience', render:function(row){ return labelize(row.defaultSegmentKey || '-'); }},
        {label:'Status', render:function(row){ return row.active === false ? 'Inactive' : 'Active'; }}
      ], templates, 'No broadcast templates yet.');
    }
    function sortServicesNearestFirst(rows){
      var today = new Date(new Date().toDateString()).getTime();
      return arrayOf(rows).slice().sort(function(a,b){
        var da = new Date(a.serviceDate || a.startsAt).getTime() || 0, db = new Date(b.serviceDate || b.startsAt).getTime() || 0;
        var fa = da >= today, fb = db >= today;
        if(fa !== fb) return fa ? -1 : 1;
        return fa ? da - db : db - da;
      });
    }
    function renderServicesPage(card){
      var rows = sortServicesNearestFirst(live.services).slice(0,60);
      renderMiniCard(card, [
        ['Services', formatCount(rows.length)],
        ['With attendance', formatCount(rows.filter(function(row){ return (attendanceRowTotal(row) || 0) > 0; }).length)],
        ['Adults', formatCount(rows.reduce(function(sum,row){ return sum + attendanceRowAdults(row); },0))],
        ['Children', formatCount(rows.reduce(function(sum,row){ return sum + attendanceRowChildren(row); },0))]
      ]);
      appendGeneratedTable(card, [
        {label:'Service', render:function(row){ return row.serviceName || row.name || '-'; }},
        {label:'Date', render:function(row){ return formatDateOnly(row.serviceDate || row.startsAt); }},
        {label:'Time', render:function(row){
          var start = timeInputValue(row.startsAt);
          var end = timeInputValue(row.endsAt);
          return [start, end].filter(Boolean).join(' - ') || '-';
        }},
        {label:'Adults', align:'right', render:function(row){ return formatCount(attendanceRowAdults(row)); }},
        {label:'Children', align:'right', render:function(row){ return formatCount(attendanceRowChildren(row)); }},
        {label:'Total', align:'right', render:function(row){ return formatCount(attendanceRowTotal(row)); }},
        {label:'Status', render:function(row){ return row.published === false ? 'Draft' : 'Published'; }},
        {label:'Actions', render:function(row){ return actionButtons([
          {label:'Check in member', action:'service-use', id:row.id},
          {label:'Attendance', action:'service-attendance', id:row.id},
          {label:'Edit', action:'service-edit', id:row.id, more:true},
          {label:'QR PNG', action:'service-qr', id:row.id, more:true},
          {label:'Stream link', action:'service-stream', id:row.id, more:true},
          {label:'Delete', action:'service-delete', id:row.id, cls:'danger', more:true}
        ]); }}
      ], rows, 'No services yet.');
    }
    function renderEventsPage(card){
      var households=make('button','btn','Open household registration and waitlist');households.type='button';households.onclick=function(){card.replaceChildren();window.ChurpayEventHouseholds.render(card,{request:apiRequest});};card.appendChild(households);

      var rows = arrayOf(live.events).slice(0,60);
      renderMiniCard(card, [
        ['Events', formatCount(rows.length)],
        ['Published', formatCount(rows.filter(function(row){ return String(row.status || '').toUpperCase() === 'PUBLISHED'; }).length)],
        ['Drafts', formatCount(rows.filter(function(row){ return String(row.status || '').toUpperCase() === 'DRAFT'; }).length)],
        ['Registrations', formatCount(rows.reduce(function(sum,row){ return sum + firstNumber([row.totalRegistrationsCount, row.totalRegistrationCount, row.registrationsCount, row.registrationCount],0); },0))]
      ]);
      appendGeneratedTable(card, [
        {label:'Event', render:function(row){ return row.title || '-'; }},
        {label:'Starts', render:function(row){ return formatDateOnly(row.startsAt); }},
        {label:'Venue', render:function(row){ return row.venue || '-'; }},
        {label:'Registrations', align:'right', render:function(row){ return formatCount(firstNumber([row.totalRegistrationsCount, row.totalRegistrationCount, row.registrationsCount, row.registrationCount],0)); }},
        {label:'Status', render:function(row){ return labelize(row.status || 'Draft'); }},
        {label:'Actions', render:function(row){ return actionButtons([
          {label:'Edit', action:'event-edit', id:row.id},
          {label:'Share link', action:'event-share', id:row.id},
          {label:'Registrations', action:'event-registrations', id:row.id},
          {label:'Export', action:'event-export', id:row.id}
        ]); }}
      ], rows, 'No events yet.');
    }
    function renderGroupsPage(card){
      var community=make('button','btn','Open group discussions and join requests');community.type='button';community.onclick=function(){card.replaceChildren();window.ChurpayGroupWorkspace.render(card,{request:apiRequest});};card.appendChild(community);
      var rows = arrayOf(live.groups).slice(0,60);
      renderMiniCard(card, [
        ['Groups', formatCount(rows.length)],
        ['Active', formatCount(rows.filter(function(row){ return row.active !== false; }).length)],
        ['Members', formatCount(rows.reduce(function(sum,row){ return sum + firstNumber([row.memberCount],0); },0))],
        ['Meetings', formatCount(rows.reduce(function(sum,row){ return sum + firstNumber([row.meetingCount],0); },0))]
      ]);
      appendGeneratedTable(card, [
        {label:'Group', render:function(row){ return row.name || '-'; }},
        {label:'Type', render:function(row){ return labelize(row.groupType || 'Group'); }},
        {label:'Leader', render:function(row){ return row.leaderName || '-'; }},
        {label:'Members', align:'right', render:function(row){ return formatCount(row.memberCount || 0); }},
        {label:'Meeting', render:function(row){ return [labelize(row.defaultLocation || ''), row.meetingStartTime || ''].filter(Boolean).join(' · ') || '-'; }},
        {label:'Check-ins', align:'right', render:function(row){ return row.lastAttendanceCount == null ? '-' : formatCount(row.lastAttendanceCount); }},
        {label:'Apologies', align:'right', render:function(row){ return row.lastExcusedCount == null ? '-' : formatCount(row.lastExcusedCount); }},
        {label:'Attendance', align:'right', render:function(row){ return row.averageAttendance == null ? '-' : formatCount(Math.round(Number(row.averageAttendance) || 0)) + ' avg'; }},
        {label:'Status', render:function(row){ return row.active === false ? 'Inactive' : 'Active'; }},
        {label:'Actions', render:function(row){ return actionButtons([
          {label:'Open', action:'group-open', id:row.id},
          {label:'Edit', action:'group-edit', id:row.id, cls:'ghost'},
          {label:'Add meeting', action:'group-meeting', id:row.id, cls:'ghost', more:true},
          {label:'Delete', action:'group-delete', id:row.id, cls:'danger', more:true}
        ]); }}
      ], rows, 'No groups yet.');
    }
    function renderInsightsPage(card){
      var overview = (live.insights && live.insights.overview) || {};
      var trend = arrayOf(live.insights && live.insights.weeklyTrend).slice(0,12);
      var atRisk = arrayOf(live.insights && live.insights.atRiskMembers).slice(0,20);
      var operationsSnapshot = live.operationsOverview && live.operationsOverview.snapshot || {};
      var operationsAttention = live.operationsOverview && live.operationsOverview.attention || {};
      renderMiniCard(card, [
        ['Attendance growth', formatPercent(overview.attendanceGrowthPct)],
        ['Retention', formatPercent(overview.retentionRatePct)],
        ['Avg attendance', formatCount(firstNumber([overview.averageAttendance, overview.avgAttendance],0))],
        ['First-time avg', formatCount(firstNumber([overview.averageFirstTime, overview.avgFirstTime],0))]
      ]);
      appendGeneratedTable(card, [
        {label:'Week', render:function(row){ return formatDateOnly(row.weekStart || row.week || row.serviceDate); }},
        {label:'Attendees', align:'right', render:function(row){ return formatCount(firstNumber([row.attendees, row.totalAttendance, row.total],0)); }},
        {label:'First-time', align:'right', render:function(row){ return formatCount(firstNumber([row.firstTimeVisitors, row.firstTime, row.guests],0)); }},
        {label:'Donors', align:'right', render:function(row){ return formatCount(firstNumber([row.donorCount, row.donors],0)); }},
        {label:'Giving', align:'right', render:function(row){ return formatMoney(firstNumber([row.givingAmount, row.giving],0)); }}
      ], trend, 'No insights trend yet.');
      appendGeneratedTable(card, [
        {label:'Name', render:function(row){ var nm = personName(row); var cell = make('span','beta-person'); var av = make('span','av', String(nm || '').trim().split(/\s+/).filter(Boolean).slice(0,2).map(function(w){ return w[0]; }).join('').toUpperCase() || '·'); cell.appendChild(av); cell.appendChild(make('span','name', nm)); return cell; }},
        {label:'Last seen', render:function(row){ return formatDateOnly(row.lastServiceDate || row.lastSeenAt || row.lastSeen || row.lastAttendanceDate || row.updatedAt || row.createdAt); }},
        {label:'Drop', align:'right', render:function(row){ return formatPercent(row.attendanceDropPct || row.attendanceDrop); }},
        {label:'Risk', render:function(row){ return labelize(row.riskLevel || row.risk || 'Review'); }}
      ], atRisk, 'No at-risk members returned.');
      /* Classic's "Visitor journey": the rules that flag a person, with who and why. */
      var journey = live.autoPreview || {};
      var journeyRows = [].concat(
        arrayOf(journey.firstTimeVisitors).map(function(r){ return { rule:'First-time visitor', row:r }; }),
        arrayOf(journey.missedThreeWeeks).map(function(r){ return { rule:'Missed three weeks', row:r }; }),
        arrayOf(journey.atRiskPredicted).map(function(r){ return { rule:'At risk', row:r }; })
      );
      appendPageSubhead(card, 'Visitor journey', 'Who the follow-up rules are pointing at right now. Run auto follow-ups to open cases for them.');
      appendGeneratedTable(card, [
        {label:'Rule', render:function(j){ return j.rule; }},
        {label:'Person', render:function(j){ var r = j.row; return r.personName || r.memberName || r.fullName || r.visitorName || personName(r) || '-'; }},
        {label:'Contact', render:function(j){ var r = j.row; return [r.memberPhone || r.phone, r.memberEmail || r.email, r.visitorContact].filter(Boolean)[0] || '-'; }},
        {label:'Signal', render:function(j){ var r = j.row; return r.signal || r.reason || r.detail || (r.lastServiceDate ? 'Last seen ' + formatDateOnly(r.lastServiceDate) : '') || (r.riskScore != null ? 'Risk score ' + r.riskScore : '') || (r.serviceDate ? 'Visited ' + formatDateOnly(r.serviceDate) : '-'); }}
      ], journeyRows, 'Nobody flagged by the follow-up rules right now.');
      var byService = arrayOf(live.insights && live.insights.byService);
      appendPageSubhead(card, 'Attendance by service', 'Each service with check-ins, apologies and the giving allocated to it.');
      appendGeneratedTable(card, [
        {label:'Service', render:function(r){ return [r.serviceName || 'Service', formatDateOnly(r.serviceDate)].filter(Boolean).join(' · '); }},
        {label:'Campus', render:function(r){ return r.campus || '-'; }},
        {label:'Check-ins', align:'right', render:function(r){ return formatCount(firstNumber([r.checkInsCount],0)); }},
        {label:'Attendance', align:'right', render:function(r){ return formatCount(firstNumber([r.attendanceCount],0)); }},
        {label:'Apologies', align:'right', render:function(r){ return formatCount(firstNumber([r.apologiesCount],0)); }},
        {label:'Giving', align:'right', render:function(r){ return formatMoney(firstNumber([r.allocatedGivingAmount],0)); }},
        {label:'Per attendee', align:'right', render:function(r){ return formatMoney(firstNumber([r.givingPerAttendee],0)); }}
      ], byService, 'No closed services in this period yet.');
      var byCampus = arrayOf(live.insights && live.insights.byCampus);
      if(byCampus.length > 1) appendGeneratedTable(card, [
        {label:'Campus', render:function(r){ return r.campus || '-'; }},
        {label:'Services', align:'right', render:function(r){ return formatCount(firstNumber([r.servicesCount],0)); }},
        {label:'Attendance', align:'right', render:function(r){ return formatCount(firstNumber([r.attendanceCount],0)); }},
        {label:'Giving', align:'right', render:function(r){ return formatMoney(firstNumber([r.allocatedGivingAmount],0)); }},
        {label:'Per attendee', align:'right', render:function(r){ return formatMoney(firstNumber([r.givingPerAttendee],0)); }}
      ], byCampus, '');
      var byFundInsight = arrayOf(live.insights && live.insights.byFund);
      appendPageSubhead(card, 'Giving by fund in this period', 'Share of giving and giving per attendee.');
      appendGeneratedTable(card, [
        {label:'Fund', render:function(r){ return r.fundName || r.fundCode || 'Fund'; }},
        {label:'Giving', align:'right', render:function(r){ return formatMoney(firstNumber([r.givingAmount],0)); }},
        {label:'Share', align:'right', render:function(r){ return formatPercent(firstNumber([r.sharePct],0)); }},
        {label:'Per attendee', align:'right', render:function(r){ return formatMoney(firstNumber([r.givingPerAttendee],0)); }}
      ], byFundInsight, 'No giving in this period.');
      appendPageSubhead(card, 'Operations attention', 'Classic operations signals that need an admin review.');
      appendGeneratedTable(card, [
        {label:'Signal', render:function(row){ return row.label; }},
        {label:'Current', align:'right', render:function(row){ return typeof row.value === 'number' ? formatCount(row.value) : String(row.value || '-'); }}
      ], Object.keys(operationsAttention).filter(function(key){
        return ['string','number','boolean'].indexOf(typeof operationsAttention[key]) >= 0;
      }).map(function(key){
        return { label:labelize(key), value:operationsAttention[key] };
      }).concat(Object.keys(operationsSnapshot).filter(function(key){
        return ['string','number','boolean'].indexOf(typeof operationsSnapshot[key]) >= 0;
      }).slice(0,8).map(function(key){
        return { label:labelize(key), value:operationsSnapshot[key] };
      })), 'No operations attention signals right now.');
    }
    function renderPrayerPage(card){
      var requests = arrayOf(live.prayerRequests).slice(0,50);
      var assignments = arrayOf(live.prayerAssignments).slice(0,20);
      renderMiniCard(card, [
        ['Open requests', formatCount(requests.filter(function(row){ return String(row.status || '').toUpperCase() !== 'CLOSED'; }).length)],
        ['Assigned', formatCount(requests.filter(function(row){ return row.assignedToUserName || row.assignedTeam; }).length)],
        ['Closed', formatCount(requests.filter(function(row){ return String(row.status || '').toUpperCase() === 'CLOSED'; }).length)],
        ['Teams', formatCount(assignments.length)]
      ]);
      appendGeneratedTable(card, [
        {label:'Member', render:function(row){ return row.memberName || personName(row); }},
        {label:'Subject', render:function(row){ return row.subject || row.category || 'Prayer request'; }},
        {label:'Prayer', render:function(row){ var text = String(row.message || row.request || row.body || row.details || '').trim(); if(!text) return '-'; var node = make('span','beta-clamp', text); node.title = text; return node; }},
        {label:'Last reply', render:function(row){ if(!row.pastoralReply) return '-'; var node = make('span','beta-clamp', row.pastoralReply); node.title = row.pastoralReply + (row.pastoralRepliedAt ? ' · ' + formatDateTime(row.pastoralRepliedAt) : ''); return node; }},
        {label:'Category', render:function(row){ return labelize(row.category || '-'); }},
        {label:'Assigned to', render:function(row){ return row.assignedToUserName || labelize(row.assignedTeam || 'Unassigned'); }},
        {label:'Status', render:function(row){ return labelize(row.status || 'New'); }},
        {label:'Created', render:function(row){ return formatDateOnly(row.createdAt); }},
        {label:'Actions', render:function(row){ return actionButtons([
          {label:'Reply', action:'prayer-reply', id:row.id},
          {label:'Assign/status', action:'prayer-update', id:row.id},
          {label:'Close', action:'prayer-close', id:row.id}
        ]); }}
      ], requests, 'No prayer requests yet.');
      appendGeneratedTable(card, [
        {label:'Team', render:function(row){ return labelize(row.team || row.assignedTeam || row.role || 'Prayer team'); }},
        {label:'Member', render:function(row){ return row.memberName || row.fullName || '-'; }},
        {label:'Scope', render:function(row){ return labelize(row.scope || row.assignmentScope || '-'); }}
      ], assignments, 'No prayer assignments yet.');
    }
    function renderVolunteersPage(card){
      var terms = arrayOf(live.volunteerTerms).slice(0,50);
      var reviews = arrayOf(live.volunteerReviewsDue).slice(0,20);
      var ministries = arrayOf(live.ministries).slice(0,30);
      var schedules = arrayOf(live.schedules).slice(0,30);
      var attention = live.volunteerAttention && live.volunteerAttention.summary || {};
      renderMiniCard(card, [
        ['Active terms', formatCount(firstNumber([attention.openTerms, terms.length],0))],
        ['Reviews due', formatCount(firstNumber([attention.reviewsDue, reviews.length],0))],
        ['High load', formatCount(firstNumber([attention.highLoadMembers],0))],
        ['Overload', formatCount(firstNumber([attention.overloadMembers],0))]
      ]);
      appendGeneratedTable(card, [
        {label:'Team', render:function(row){ return row.name || row.ministryName || '-'; }},
        {label:'Code', render:function(row){ return row.code || '-'; }},
        {label:'Status', render:function(row){ return row.active === false ? 'Inactive' : 'Active'; }},
        {label:'Actions', render:function(row){ return actionButtons([
          {label:'Edit team', action:'ministry-edit', id:row.id}
        ]); }}
      ], ministries, 'No ministry teams yet.');
      appendGeneratedTable(card, [
        {label:'Volunteer', render:function(row){ return row.memberName || personName(row); }},
        {label:'Team', render:function(row){ return row.ministryName || '-'; }},
        {label:'Role', render:function(row){ return row.ministryRoleName || labelize(row.roleType || 'Member'); }},
        {label:'Status', render:function(row){ return labelize(row.status || '-'); }},
        {label:'Review date', render:function(row){ return formatDateOnly(row.endDate); }},
        {label:'Actions', render:function(row){ return actionButtons([
          {label:'End term', action:'volunteer-end-term', id:row.id, hidden:String(row.status || '').toUpperCase() === 'ENDED'}
        ]); }}
      ], terms, 'No volunteer terms yet.');
      appendGeneratedTable(card, [
        {label:'Schedule', render:function(row){ return row.title || row.ministryName || '-'; }},
        {label:'Date', render:function(row){ return formatDateOnly(row.scheduleDate); }},
        {label:'Service', render:function(row){ return row.serviceName || '-'; }},
        {label:'Assigned', align:'right', render:function(row){ return formatCount(row.assignmentCount || 0); }},
        {label:'Confirmed', align:'right', render:function(row){ return formatCount(row.confirmedCount || 0); }},
        {label:'Actions', render:function(row){ return actionButtons([
          {label:'Assign', action:'schedule-assign', id:row.id}
        ]); }}
      ], schedules, 'No volunteer schedules yet.');
    }
    function formatJobEmploymentType(value){
      var key = String(value || '').trim().toUpperCase();
      var map = { FULL_TIME:'Full-time', PART_TIME:'Part-time', CONTRACT:'Contract', INTERNSHIP:'Internship', VOLUNTEER:'Volunteer' };
      return map[key] || labelize(key || 'Full-time');
    }
    var shopState = { projectId:null, projectTitle:'', data:null, orders:null, loading:false, error:'' };
    function betaShopStatusTone(status){
      var s = String(status || '').toUpperCase();
      if(s === 'PAID') return 'warn';
      if(s === 'READY' || s === 'SHIPPED') return 'info';
      if(s === 'COLLECTED' || s === 'DELIVERED') return 'ok';
      return 'bad';
    }
    function betaShopVariantsLabel(variants){
      var list = Array.isArray(variants) ? variants : [];
      if(!list.length) return 'One size';
      return list.map(function(v){
        return v.label + (v.stock === null || typeof v.stock === 'undefined' ? '' : ' ×' + v.stock);
      }).join(' · ');
    }
    function betaShopRefresh(){
      if(!shopState.projectId) return Promise.resolve();
      shopState.loading = true;
      renderShopPanel();
      return Promise.all([
        apiRequest('/api/admin/shop'),
        apiRequest('/api/admin/project-orders' + buildQuery({ projectId:shopState.projectId, limit:200 }))
      ]).then(function(results){
        // The API keeps one fundraising shop per church (as Classic does); items tagged with this project come
        // first, otherwise the whole shop is shown here.
        var shopData = results[0] || { items:[], summary:null };
        var allItems = arrayOf(shopData.items);
        var projectItems = allItems.filter(function(item){ return String(item.projectId || '') === String(shopState.projectId); });
        shopState.data = { items: projectItems.length ? projectItems : allItems, summary: shopData.summary || null, notReady: !!shopData.notReady };
        shopState.orders = (results[1] && results[1].orders) || [];
        shopState.loading = false;
        shopState.error = '';
        renderShopPanel();
      }).catch(function(err){
        shopState.loading = false;
        shopState.error = (err && err.message) || 'Could not load the shop.';
        renderShopPanel();
      });
    }
    function renderShopPanel(){
      var mount = document.getElementById('betaProjectShopMount');
      if(!mount) return;
      clear(mount);
      if(!shopState.projectId) return;
      var head = make('div','page-head');
      var titleWrap = make('div');
      titleWrap.appendChild(make('h3','', 'Shop · ' + (shopState.projectTitle || 'Project')));
      titleWrap.appendChild(make('p','', 'Fundraising items sold on the public project page. Sales fill the project target and are never counted as donations or 18A giving.'));
      head.appendChild(titleWrap);
      var headActions = make('div','page-head-actions');
      var addBtn = make('button','btn primary','Add item');
      addBtn.type = 'button';
      addBtn.addEventListener('click', function(){ openActionPage('shopAddItem'); });
      var closeBtn = make('button','btn ghost','Close shop view');
      closeBtn.type = 'button';
      closeBtn.addEventListener('click', function(){ shopState.projectId = null; renderShopPanel(); });
      headActions.appendChild(addBtn);
      headActions.appendChild(closeBtn);
      head.appendChild(headActions);
      mount.appendChild(head);
      if(shopState.loading){ mount.appendChild(make('p','sub','Loading shop...')); return; }
      if(shopState.error){ mount.appendChild(make('p','finance-report-note is-error', shopState.error)); return; }
      var data = shopState.data || {};
      if(data.notReady){ mount.appendChild(make('p','sub','Project shop is not available yet. Run migrations and retry.')); return; }
      var summary = data.summary || {};
      renderMiniCard(mount, [
        ['Sales total', formatMoney(firstNumber([summary.salesTotal],0))],
        ['To fulfil', formatCount(firstNumber([summary.toFulfil],0))],
        ['Ready', formatCount(firstNumber([summary.ready],0))],
        ['Shipped', formatCount(firstNumber([summary.shipped],0))],
        ['Done', formatCount(firstNumber([summary.fulfilled],0))]
      ]);
      appendPageSubhead(mount, 'Items for sale', 'What buyers see on the public project page.');
      appendGeneratedTable(mount, [
        {label:'Photo', render:function(row){
          var wrap = make('span','project-thumb' + (row.photoUrl ? '' : ' is-missing'));
          if(row.photoUrl){ var img = make('img'); img.src = row.photoUrl; img.alt = row.name || 'Item'; wrap.appendChild(img); }
          else { wrap.appendChild(make('span','','No photo')); }
          return wrap;
        }},
        {label:'Item', render:function(row){ return row.name || '-'; }},
        {label:'Price', align:'right', render:function(row){ return formatMoney(firstNumber([row.price],0)); }},
        {label:'Sizes / stock', render:function(row){ return betaShopVariantsLabel(row.variants); }},
        {label:'Fulfilment', render:function(row){ return (Array.isArray(row.fulfilment) ? row.fulfilment : ['COLLECT']).map(function(m){ return labelize(m); }).join(' · '); }},
        {label:'Sold', align:'right', render:function(row){ return formatCount(firstNumber([row.soldCount],0)); }},
        {label:'Sales', align:'right', render:function(row){ return formatMoney(firstNumber([row.soldTotal],0)); }},
        {label:'Actions', render:function(row){ return actionButtons([
          {label:'Edit', action:'shop-item-edit', id:row.id},
          {label:'Archive', action:'shop-item-archive', id:row.id, cls:'danger'}
        ]); }}
      ], arrayOf(data.items), 'No items yet. Add the first item to open the shop.');
      appendPageSubhead(mount, 'Orders', 'Paid orders move Ready → Shipped/Collected. Shipping asks for the Paxi or courier code.');
      appendGeneratedTable(mount, [
        {label:'Ref', render:function(row){ return row.orderRef || '-'; }},
        {label:'Buyer', render:function(row){ return row.buyerName || '-'; }},
        {label:'Item', render:function(row){ return [row.itemName, row.variantKey].filter(Boolean).join(' · ') + (row.quantity > 1 ? ' ×' + row.quantity : ''); }},
        {label:'Total', align:'right', render:function(row){ return formatMoney(firstNumber([row.totalDue],0)); }},
        {label:'Fulfilment', render:function(row){ return labelize(row.deliveryMethod || 'COLLECT') + (row.deliveryDestination ? ' · ' + row.deliveryDestination : ''); }},
        {label:'Status', render:function(row){ return statusNode({ label:labelize(row.status || '-'), cls:betaShopStatusTone(row.status) }); }},
        {label:'Actions', render:function(row){
          var s = String(row.status || '').toUpperCase();
          return actionButtons([
            {label:'Mark ready', action:'shop-order-ready', id:row.id, hidden:s !== 'PAID'},
            {label:'Ship', action:'shop-order-ship', id:row.id, hidden:['PAID','READY'].indexOf(s) < 0 || (row.deliveryMethod || 'COLLECT') === 'COLLECT'},
            {label:(row.deliveryMethod || 'COLLECT') === 'COLLECT' ? 'Collected' : 'Delivered', action:'shop-order-fulfil', id:row.id, hidden:['PAID','READY','SHIPPED'].indexOf(s) < 0}
          ]);
        }}
      ], arrayOf(shopState.orders), 'No orders yet. Share the project page to start selling.');
      enhanceResponsiveTables(mount);
    }
    function renderProjectsPage(card){
      var rows = arrayOf(live.projects);
      renderMiniCard(card, [
        ['Projects', formatCount(rows.length)],
        ['Pending review', formatCount(rows.filter(function(row){ return String(row.status || '').toUpperCase() === 'PENDING'; }).length)],
        ['Public', formatCount(rows.filter(function(row){ return String(row.visibility || '').toUpperCase() === 'PUBLIC'; }).length)],
        ['Target total', formatMoney(rows.reduce(function(sum,row){ return sum + firstNumber([row.targetAmount],0); },0))]
      ]);
      appendGeneratedTable(card, [
        {label:'Photo', render:renderProjectThumbnail},
        {label:'Project', render:function(row){ return row.title || '-'; }},
        {label:'Fund', render:function(row){ return row.fundName || row.fundCode || '-'; }},
        {label:'Target', align:'right', render:function(row){ return firstNumber([row.targetAmount],0) > 0 ? formatMoney(row.targetAmount) : 'Open-ended'; }},
        {label:'Raised', align:'right', render:function(row){ return formatMoney(firstNumber([row.raisedAmount],0)); }},
        {label:'Progress', render:function(row){ return renderMoneyProgress(firstNumber([row.raisedAmount],0), firstNumber([row.targetAmount],0)); }},
        {label:'Status', render:function(row){ return labelize(row.status || 'Pending'); }},
        {label:'Visibility', render:function(row){ return String(row.visibility || '').toUpperCase() === 'PUBLIC' ? 'Public' : 'Church'; }},
        {label:'Target date', render:function(row){ return row.endsAt ? formatDateOnly(row.endsAt) : '-'; }},
        {label:'Actions', render:function(row){ return actionButtons([
          {label:'Shop', action:'project-shop', id:row.id},
          {label:'Edit', action:'project-edit', id:row.id},
          {label:'Share link', action:'project-share', id:row.id},
          {label:'Preview', action:'project-preview', id:row.id},
          {label:'Archive', action:'project-archive', id:row.id, cls:'danger', hidden:String(row.status || '').toUpperCase() !== 'APPROVED'}
        ]); }}
      ], rows.slice(0,40), 'No projects submitted yet.');
      var shopMount = make('div');
      shopMount.id = 'betaProjectShopMount';
      card.appendChild(shopMount);
      if(shopState.projectId) renderShopPanel();
    }
    function renderJobsPage(card){
      var jobs = arrayOf(live.jobs);
      var applications = arrayOf(live.jobApplications);
      renderMiniCard(card, [
        ['Jobs', formatCount(jobs.length)],
        ['Published', formatCount(jobs.filter(function(row){ return String(row.status || '').toUpperCase() === 'PUBLISHED'; }).length)],
        ['Applications', formatCount(applications.length)],
        ['Closed', formatCount(jobs.filter(function(row){ return String(row.status || '').toUpperCase() === 'CLOSED'; }).length)]
      ]);
      appendGeneratedTable(card, [
        {label:'Job', render:function(row){ return row.title || '-'; }},
        {label:'Type', render:function(row){ return formatJobEmploymentType(row.employmentType); }},
        {label:'Status', render:function(row){ return labelize(row.status || 'Draft'); }},
        {label:'Location', render:function(row){ return row.location || '-'; }},
        {label:'Applications', align:'right', render:function(row){ return formatCount(row.applicationCount || 0); }},
        {label:'Closing date', render:function(row){ return row.expiresAt ? formatDateOnly(row.expiresAt) : '-'; }},
        {label:'Actions', render:function(row){ return actionButtons([
          {label:'Edit', action:'job-edit', id:row.id},
          {label:'Share link', action:'job-share', id:row.id},
          {label:'Close', action:'job-close', id:row.id, cls:'danger', hidden:String(row.status || '').toUpperCase() === 'CLOSED'}
        ]); }}
      ], jobs.slice(0,40), 'No church jobs submitted yet.');
      appendGeneratedTable(card, [
        {label:'Applicant', render:function(row){ return row.fullName || '-'; }},
        {label:'Job', render:function(row){ return row.jobTitle || '-'; }},
        {label:'Contact', render:function(row){ return [row.phone, row.email].filter(Boolean).join(' | ') || '-'; }},
        {label:'Message', render:function(row){ var text = String(row.message || row.coverLetter || '').trim(); if(!text) return '-'; var node = make('span','beta-clamp', text); node.title = text; return node; }},
        {label:'Received', render:function(row){ return formatDateOnly(row.createdAt); }},
        {label:'Actions', render:function(row){ return actionButtons([
          {label:'Download CV', action:'job-cv', id:row.id, hidden:!row.cvFilename}
        ]); }}
      ], applications.slice(0,20), 'No job applications yet.');
    }
    function logoDisplayValue(value){
      var raw = String(value || '').trim();
      if(!raw) return '-';
      if(/^data:image\//i.test(raw)) return 'Uploaded logo (stored image)';
      if(raw.length > 90) return raw.slice(0, 58) + '...' + raw.slice(-18);
      return raw;
    }
    function profileEditButton(label, cls){
      var btn = make('button','btn ' + (cls || 'primary'), label || 'Edit profile details');
      btn.type = 'button';
      btn.addEventListener('click', function(){
        openActionPage('saveChurchProfile', { panel:document.querySelector('.panel.active') });
      });
      return btn;
    }
    function appendProfileActions(card, primaryLabel){
      var row = make('div','profile-action-row');
      row.appendChild(profileEditButton(primaryLabel || 'Edit profile details'));
      card.appendChild(row);
      return row;
    }
    // the church's own app link (churpay.com/app?church=CODE): posted on its WhatsApp channel, groups or Facebook, it
    // shows the church, the store buttons and the code, and the app pastes the code at sign-up
    function churchAppLink(church){
      var code = String(church && church.joinCode || '').trim();
      return code ? 'https://churpay.com/app?church=' + encodeURIComponent(code) : '';
    }
    function churchAppInvite(church){
      var link = churchAppLink(church);
      if(!link) return '';
      return 'Our church is now on Churpay \u{1F4F1}\nGive, check in your children, see events and get church news, all in one app.\n\n' +
        '1. Download: ' + link + '\n2. Sign up with your phone number\n3. Our join code: ' + church.joinCode + '\n\nStuck? Ask at the welcome desk on Sunday.';
    }
    function appendChurchAppLink(card, church){
      var link = churchAppLink(church);
      if(!link) return;
      appendPageSubhead(card, 'Your app link', 'Post it on your WhatsApp channel, groups or Facebook. Members tap it, get the app and paste your join code at sign-up.');
      var row = make('div','profile-action-row');
      var shown = make('span','app-link-text', link.replace(/^https:\/\//, ''));
      var copyLink = make('button','btn', 'Copy link');
      copyLink.type = 'button';
      copyLink.addEventListener('click', function(){ copyText(link).then(function(){ showToast('App link copied.'); }).catch(function(){ showToast('Could not copy the link.'); }); });
      var copyInvite = make('button','btn primary', 'Copy WhatsApp message');
      copyInvite.type = 'button';
      copyInvite.addEventListener('click', function(){ copyText(churchAppInvite(church)).then(function(){ showToast('Message copied. Paste it in your WhatsApp channel or group.'); }).catch(function(){ showToast('Could not copy the message.'); }); });
      row.appendChild(shown);
      row.appendChild(copyLink);
      row.appendChild(copyInvite);
      card.appendChild(row);
    }
    function appendLogoPreview(card, church, actionLabel){
      var logoUrl = String(church.logoUrl || '').trim();
      var block = make('div','brand-preview-card');
      var preview = make('div','brand-logo-preview');
      if(logoUrl){
        var img = make('img');
        img.src = logoUrl;
        img.alt = (church.name || 'Church') + ' logo';
        img.addEventListener('error', function(){
          clear(preview);
          preview.appendChild(make('span','', 'Logo not loading'));
        });
        preview.appendChild(img);
      }else{
        preview.appendChild(make('span','', 'No logo'));
      }
      block.appendChild(preview);
      var copy = make('div','brand-preview-copy');
      copy.appendChild(make('h4','', church.name || 'Church branding'));
      copy.appendChild(make('p','', logoUrl ? 'Logo is saved. Use Change logo to paste a public image URL or upload a replacement.' : 'No logo is saved yet. Add one by pasting a public image URL or uploading an image.'));
      copy.appendChild(make('div','brand-url-short', logoDisplayValue(logoUrl)));
      var actions = make('div','profile-action-row');
      actions.appendChild(profileEditButton(actionLabel || 'Change logo', 'ghost'));
      copy.appendChild(actions);
      block.appendChild(copy);
      card.appendChild(block);
    }
    // Networks (branches stage 4): head office sees each assembly's totals and levies; an assembly sees its
    // invitations, the networks it is in and what it owes.
    function renderNetworkPage(card){
      var data = live.networks || {}; var head = data.headOf; var money = function(v){ return formatMoney(firstNumber([v], 0)); };
      var invites = arrayOf(data.invites); var memberOf = arrayOf(data.memberOf);
      if(invites.length){
        appendPageSubhead(card, 'Invitations', 'Head office sees your monthly totals only if you join, never member details. You can leave at any time.');
        appendGeneratedTable(card, [
          {label:'Network', render:function(row){ return row.name; }},
          {label:'Head office', render:function(row){ return row.headChurchName; }},
          {label:'Levy', render:function(row){ return Number(row.levyPct) ? row.levyPct + '% of ' + (row.levyBasis === 'ALL_GIVING' ? 'all giving' : 'tithes and offerings') : 'None'; }},
          {label:'Actions', render:function(row){ return actionButtons([{label:'Join', action:'network-accept', id:row.networkId}, {label:'Decline', action:'network-decline', id:row.networkId, cls:'danger'}]); }}
        ], invites, '');
      }
      if(head){
        var t = head.totals || {};
        renderMiniCard(card, [
          ['Network', head.name],
          ['Assemblies', formatCount(t.assemblies || 0)],
          ['Giving · ' + (data.monthLabel || 'this month'), money(t.giving)],
          ['Members', formatCount(t.members || 0)],
          ['Levy', Number(head.levyPct) ? head.levyPct + '% of ' + (head.levyBasis === 'ALL_GIVING' ? 'all giving' : 'tithes and offerings') : 'None'],
          ['Levy due / paid', money(t.levyDue) + ' / ' + money(t.levyPaid)]
        ]);
        appendPageSubhead(card, 'Assemblies', 'Totals for ' + (data.monthLabel || 'this month') + '. Head office never sees member details.');
        appendGeneratedTable(card, [
          {label:'Assembly', render:function(row){ return row.name + (row.isHead ? ' (head office)' : ''); }},
          {label:'Status', render:function(row){ return row.status === 'INVITED' ? 'Invited · waiting' : 'In the network'; }},
          {label:'Giving', align:'right', render:function(row){ return row.figures ? money(row.figures.giving) : '-'; }},
          {label:'Gifts', align:'right', render:function(row){ return row.figures ? formatCount(row.figures.gifts) : '-'; }},
          {label:'Members', align:'right', render:function(row){ return row.figures ? formatCount(row.figures.members) : '-'; }},
          {label:'Last Sunday', align:'right', render:function(row){ return row.figures ? formatCount(row.figures.lastSunday) : '-'; }},
          {label:'Levy', render:function(row){ var l = row.levy; return l ? money(l.levyAmount) + ' · ' + labelize(l.status) : (row.isHead ? '-' : 'Not worked out'); }},
          {label:'Actions', render:function(row){ var l = row.levy; return actionButtons([
            {label:'Mark paid', action:'levy-paid', id:l && l.id, hidden:!l || l.status !== 'DUE'},
            {label:'Waive', action:'levy-waive', id:l && l.id, hidden:!l || l.status !== 'DUE'},
            {label:'Set due', action:'levy-due', id:l && l.id, hidden:!l || l.status === 'DUE'},
            {label:'Remove', action:'network-remove', id:row.churchId, cls:'danger', hidden:row.isHead}
          ]); }}
        ], arrayOf(head.members), 'No assemblies yet. Use “Invite an assembly” above.');
      }
      if(memberOf.length){
        appendPageSubhead(card, 'Networks your church is in', 'Head office sees your monthly totals, never member details.');
        appendGeneratedTable(card, [
          {label:'Network', render:function(row){ return row.name; }},
          {label:'Head office', render:function(row){ return row.headChurchName; }},
          {label:'Latest levy', render:function(row){ var l = arrayOf(row.levies)[0]; return l ? formatDateOnly(l.periodMonth).replace(/^\d+\s/, '') + ' · ' + money(l.levyAmount) + ' · ' + labelize(l.status) : 'None yet'; }},
          {label:'Actions', render:function(row){ return actionButtons([{label:'Leave', action:'network-leave', id:row.networkId, cls:'danger'}]); }}
        ], memberOf, '');
      }
      if(!head && !memberOf.length && !invites.length){
        appendPageSubhead(card, 'Not in a network', 'Start one if your church is the head office of a group of churches, or wait for your head office to invite you: the invitation shows here and by email.');
      }
    }
    function renderChurchProfilePage(card){
      var church = live.church || {};
      var campuses = arrayOf(live.campuses).slice(0,30);
      var serviceSchedule = normalizeBetaServiceSchedule(church.serviceSchedule, false);
      renderMiniCard(card, [
        ['Church', church.name || 'Not loaded'],
        ['Join code', church.joinCode || '-'],
        ['Weekly services', formatCount(serviceSchedule.length)],
        ['Campuses', formatCount(campuses.length)],
        ['Status', church.active === false ? 'Paused' : 'Active']
      ]);
      appendProfileActions(card, 'Edit profile details');
      appendChurchAppLink(card, church);
      appendLogoPreview(card, church, 'Edit logo');
      appendGeneratedTable(card, [
        {label:'Field', render:function(row){ return row.label; }},
        {label:'Value', render:function(row){ return row.value || '-'; }}
      ], [
        {label:'Pastor', value:church.pastorFullName || church.contactName},
        {label:'Contact email', value:church.contactEmail || church.pastorEmail},
        {label:'Contact phone', value:church.contactPhone || church.pastorPhone},
        {label:'Address', value:[church.addressLine1, church.city, church.province, church.country].filter(Boolean).join(', ')},
        {label:'Logo', value:logoDisplayValue(church.logoUrl)}
      ], 'No church profile yet.');
      appendPageSubhead(card, 'Weekly service times', 'These times drive this church’s automated service records and reminders.');
      appendGeneratedTable(card, [
        {label:'Service', render:function(row){ return row.serviceName; }},
        {label:'Day', render:function(row){ return ['Sunday','Monday','Tuesday','Wednesday','Thursday','Friday','Saturday'][row.dayOfWeek] || '-'; }},
        {label:'Starts', render:function(row){ return row.startTime; }},
        {label:'Duration', render:function(row){ return row.durationMinutes + ' minutes'; }}
      ], serviceSchedule, 'No weekly service times have been added.');
      // branch pricing: what the plan includes and what extra branches cost (R149 a month each)
      var branchBilling = live.financeBranches && live.financeBranches.billing;
      if(branchBilling && campuses.length){
        var yearly = /_ANNUAL$/i.test(String((live.subscription && (live.subscription.subscription || live.subscription).planCode) || ''));
        appendPageSubhead(card, 'Branches', branchBilling.activeBranches + ' active · your plan includes ' + branchBilling.included + ' (the main one counts)' + (branchBilling.extra ? ' · ' + branchBilling.extra + ' extra × ' + formatMoney(branchBilling.unitCents / 100) + ' = ' + formatMoney(branchBilling.addonCents / 100) + ' a ' + (yearly ? 'year' : 'month') + ' on your Churpay bill' : ' · no extra charge'));
      }
      appendGeneratedTable(card, [
        {label:'Campus', render:function(row){ return row.name || '-'; }},
        {label:'Code', render:function(row){ return row.code || '-'; }},
        {label:'Status', render:function(row){ return labelize(row.status || (row.active === false ? 'Inactive' : 'Active')) + (row.isMain ? ' · main' : ''); }},
        {label:'Bank', render:function(row){ return row.bankConnected ? 'Own account' + (row.bankName ? ' · ' + row.bankName : '') + (row.bankAccountLast4 ? ' ••' + row.bankAccountLast4 : '') : 'Church account'; }},
        {label:'Actions', render:function(row){ return actionButtons([
          {label:'Edit', action:'campus-edit', id:row.id, hidden:!row.id},
          {label:row.bankConnected ? 'Change bank' : 'Own bank account', action:'campus-bank', id:row.id, hidden:!row.id || String(row.status || 'ACTIVE').toUpperCase() !== 'ACTIVE'},
          {label:'Use church account', action:'campus-bank-off', id:row.id, cls:'danger', hidden:!row.bankConnected}
        ]); }}
      ], campuses, 'No campuses yet.');
    }
    function staffRoleWord(role){
      var r = String(role || '').toLowerCase();
      return ({ admin:'Owner · all tabs', super:'Owner · all tabs', finance:'Finance', accountant:'Finance · accountant', pastor:'Pastor · pastors app', usher:'Usher lead · kiosk', teacher:'Kids lead · children’s desk', kids_team:'Kids team', comms:'Communications', connect_group_leader:'Group leader', prayer_team_lead:'Prayer team lead', volunteer:'Volunteer' })[r] || labelize(r || 'Member');
    }
    function renderAccessPage(card){
      var staff = arrayOf(live.profiles).filter(function(row){ return /admin|super|finance|accountant|pastor|usher|teacher|kids_team|comms|connect_group_leader|prayer_team_lead/i.test(String(row.role || '')); });
      var devices = firstArrayValue(live.deviceAccounts, ['accounts']).slice(0,50);
      var counters = arrayOf(live.cashCounters);
      var me = live.profile || {};
      var accountantTabs = arrayOf(live.portalSettings && live.portalSettings.accountantTabs);
      renderMiniCard(card, [
        ['Staff with a role', formatCount(staff.length)],
        ['Kiosk and children logins', formatCount(devices.length)],
        ['Offering counters', formatCount(counters.filter(function(row){ return row.hasCounterPin; }).length)],
        ['Accountant tabs', accountantTabs.length ? accountantTabs.map(labelize).join(', ') : 'Default']
      ]);
      appendPageSubhead(card, 'Your account', 'Signed in as ' + (me.fullName || me.email || 'you') + '. Use “Your account” above to change your name, phone, email or password.');
      appendGeneratedTable(card, [
        {label:'Field', render:function(row){ return row.label; }},
        {label:'Value', render:function(row){ return row.value || '-'; }}
      ], [
        {label:'Name', value:me.fullName},
        {label:'Email', value:me.email},
        {label:'Phone', value:me.phone},
        {label:'Role', value:staffRoleWord(me.role)}
      ], 'Your profile has not loaded yet.');
      appendPageSubhead(card, 'Staff access', 'Find a person and give them the role they need. Saving a changed role ends their existing sessions.');
      renderDirectoryPage(card, '', true);
      if(hasBranches()){
        var staffBranches = arrayOf(live.staffBranches && live.staffBranches.staff);
        appendPageSubhead(card, 'Branch access', 'Limit a pastor, treasurer or kiosk tablet to the branches they serve. They then see and act on those branches only. Nobody limited keeps the whole church, and the church always keeps one admin who is not limited.');
        appendGeneratedTable(card, [
          {label:'Person', render:function(row){ return row.fullName || '-'; }},
          {label:'Role', render:function(row){ return row.accountType === 'DEVICE' ? 'Kiosk tablet' + (row.deviceMode ? ' · ' + labelize(row.deviceMode) : '') : staffRoleWord(row.role); }},
          {label:'Branches', render:function(row){ var ids = arrayOf(row.campusIds); return ids.length ? ids.map(branchNameFor).filter(Boolean).join(', ') : 'Whole church'; }},
          {label:'Actions', render:function(row){ return actionButtons([{label:'Change', action:'staff-branches-edit', id:row.memberId}]); }}
        ], staffBranches, 'No staff, pastors or kiosk tablets yet.');
      }
      appendPageSubhead(card, 'Kiosk and children logins', 'Restricted usernames and PINs for the door, kids and visitor desks.');
      appendGeneratedTable(card, [
        {label:'Access', render:function(row){ return row.fullName || row.name || row.username || 'Desk access'; }},
        {label:'Mode', render:function(row){ return labelize(row.deviceMode || row.mode || '-'); }},
        {label:'Username', render:function(row){ return row.username || 'Legacy login'; }},
        {label:'Last active', render:function(row){ return formatDateTime(row.lastSeenAt || row.updatedAt || row.createdAt); }},
        {label:'Actions', render:function(row){ return actionButtons([
          {label:'Reset PIN', action:'device-reset', id:row.id || row.memberId},
          {label:'Delete', action:'device-delete', id:row.id || row.memberId, cls:'danger'}
        ]); }}
      ], devices, 'No kiosk or children access yet. Use “Create kiosk or children access” above.');
      appendPageSubhead(card, 'Offering counters', 'Give a trusted church member a personal four-digit recorder or witness PIN.');
      appendGeneratedTable(card, [
        {label:'Member', render:function(row){ return row.fullName || '-'; }},
        {label:'Member ID', render:function(row){ return row.memberId || '-'; }},
        {label:'Church role', render:function(row){ return labelize(row.role || 'Member'); }},
        {label:'Counter access', render:function(row){ return row.hasCounterPin ? 'Enabled' : 'Not enabled'; }},
        {label:'Actions', render:function(row){ return actionButtons([
          {label:row.hasCounterPin ? 'Reset PIN' : 'Set PIN', action:'counter-pin-set', id:row.id},
          {label:'Remove access', action:'counter-pin-remove', id:row.id, cls:'danger', hidden:!row.hasCounterPin}
        ]); }}
      ], counters.slice(0,120), 'No personal church members are available for counter access.');
    }
    function paletteWord(key){
      return ({ 'soweto-sunset':'Soweto sunset', highveld:'Highveld', 'jozi-market':'Jozi market', 'black-white':'Black and white' })[String(key || 'soweto-sunset').toLowerCase()] || 'Soweto sunset';
    }
    function renderBrandingPage(card){
      var church = live.church || {};
      var settings = live.portalSettings || {};
      var shortcuts = arrayOf(settings.loginShortcuts);
      renderMiniCard(card, [
        ['Logo', church.logoUrl ? 'Uploaded' : 'Missing'],
        ['Illustration palette', paletteWord(settings.illustrationPalette)],
        ['Login shortcuts', formatCount(shortcuts.length || 5)]
      ]);
      appendLogoPreview(card, church, 'Change logo');
      appendGeneratedTable(card, [
        {label:'Brand item', render:function(row){ return row.label; }},
        {label:'Value', render:function(row){ return row.value || '-'; }}
      ], [
        {label:'Church name', value:church.name},
        {label:'Logo', value:logoDisplayValue(church.logoUrl)},
        {label:'Illustration palette', value:paletteWord(settings.illustrationPalette)},
        {label:'Login shortcuts', value:(shortcuts.length ? shortcuts : ['give','scan','apologies','checkin','prayer']).map(labelize).join(', ')}
      ], 'No branding settings yet.');
    }
    function feePercentWord(fee){
      var pct = Number(fee.percent != null ? fee.percent : fee.pct);
      if(!isFinite(pct)) return '';
      if(pct > 0 && pct < 1) pct = pct * 100;
      return String(Math.round(pct * 100) / 100);
    }
    function renderPaymentsPage(card){
      var paystack = live.paystackStatus || {};
      var candidates = arrayOf(paystack.bankAccountCandidates);
      var settings = live.portalSettings || {};
      var s18 = live.section18aSettings || {};
      var fee = live.portalAccess && live.portalAccess.platformFee || {};
      var quick = arrayOf(settings.quickAmounts);
      var churchPlus = ['CHURCH_PLUS','ENTERPRISE'].indexOf(betaPlatformTierCode()) >= 0;
      renderMiniCard(card, [
        ['Paystack', paystack.connected ? 'Connected' : 'Not connected'],
        ['Settlement account', paystack.accountLast4 ? 'Ending ' + paystack.accountLast4 : '-'],
        ['Quick amounts', quick.length ? quick.map(function(v){ return 'R' + v; }).join(' · ') : 'R50 · R100 · R200 · R500'],
        ['Section 18A', s18.section18aEnabled ? 'Enabled' : 'Off']
      ]);
      appendPageSubhead(card, 'Paystack settlement', 'Connection, checkout capability and the saved settlement bank account.');
      appendGeneratedTable(card, [
        {label:'Setting', render:function(row){ return row.label; }},
        {label:'Value', render:function(row){ return row.value; }}
      ], [
        {label:'Connection', value:paystack.connected ? 'Connected' : 'Not connected'},
        {label:'Account name', value:paystack.accountName || '-'},
        {label:'Settlement account', value:paystack.accountLast4 ? 'Ending ' + paystack.accountLast4 : '-'},
        {label:'Settlement bank', value:paystack.settlementBank || '-'},
        {label:'Saved cards', value:paystack.capabilities && paystack.capabilities.savedCards ? 'Available' : 'Unavailable'},
        {label:'Recurring giving', value:paystack.capabilities && paystack.capabilities.recurringGiving ? 'Available' : 'Unavailable'},
        {label:'Platform fee per gift', value:(fee.fixed != null || fee.percent != null || fee.pct != null) ? formatMoney(fee.fixed || 0) + ' + ' + feePercentWord(fee) + '% · Paystack fees shown separately' : 'Set by your plan'}
      ], 'Paystack status is unavailable.');
      if(candidates.length){
        appendGeneratedTable(card, [
          {label:'Saved bank account', render:function(row){ return row.accountName || row.accountHolder || row.bankName || 'Bank account'; }},
          {label:'Bank', render:function(row){ return row.bankName || row.bankCode || '-'; }},
          {label:'Account', render:function(row){ return row.accountLast4 ? 'Ending ' + row.accountLast4 : '-'; }},
          {label:'Use', render:function(row){ return row.isPrimary ? 'Primary' : 'Candidate'; }}
        ], candidates, 'No saved onboarding bank-account candidates.');
      }
      if(paystack.connected){
        var bar = make('div','page-actions');
        bar.appendChild(actionButtons([{label:'Disconnect Paystack', action:'paystack-disconnect', id:'paystack', cls:'danger'}]));
        card.appendChild(bar);
      }
      appendPageSubhead(card, 'Giving options', 'What members see when they give.');
      appendGeneratedTable(card, [
        {label:'Option', render:function(row){ return row.label; }},
        {label:'Value', render:function(row){ return row.value; }}
      ], [
        {label:'Quick amounts', value:quick.length ? quick.map(function(v){ return 'R' + v; }).join(' · ') : 'R50 · R100 · R200 · R500'},
        {label:'Guest giving (give without signing in)', value:settings.guestGiving === false ? 'Off' : 'On'},
        {label:'Anonymous option on the Give screen', value:settings.anonymousGiving === false ? 'Off' : 'On'}
      ], 'No giving options yet.');
      appendPageSubhead(card, 'Section 18A', 'Tax certificates for donors, issued in February.');
      appendGeneratedTable(card, [
        {label:'Setting', render:function(row){ return row.label; }},
        {label:'Value', render:function(row){ return row.value || '-'; }}
      ], [
        {label:'Enabled', value:s18.section18aEnabled ? 'Yes' : 'No'},
        {label:'Legal name', value:s18.legalName},
        {label:'PBO number', value:s18.pboNumber},
        {label:'Tax reference', value:s18.taxReference},
        {label:'Receipt prefix', value:s18.receiptPrefix},
        {label:'Signatory', value:[s18.signatoryName, s18.signatoryTitle].filter(Boolean).join(', ')}
      ], 'Section 18A has not been set up.');
    }
    function renderMessagingPage(card){
      var consent = live.whatsappConsent && (live.whatsappConsent.consent || live.whatsappConsent) || {};
      var usage = live.messagingUsage && (live.messagingUsage.usage || live.messagingUsage.summary) || {};
      var wa = live.whatsappSettings && live.whatsappSettings.settings || {};
      var templates = firstArrayValue(live.whatsappTemplates, ['templates']).slice(0,40);
      var provider = String(wa.provider || 'LOG').toUpperCase();
      renderMiniCard(card, [
        ['WhatsApp', wa.enabled ? 'Enabled' : consent.whatsappOptIn ? 'Consent only' : 'Not opted in'],
        ['Provider', provider === 'WHATSAPP_CLOUD' ? 'WhatsApp Business' : provider === 'TWILIO' ? 'Twilio' : provider === 'LOG' ? 'Log only' : labelize(provider)],
        ['Templates', formatCount(templates.length)],
        ['Messages used', formatCount(firstNumber([usage.used, usage.sent, usage.totalSent],0))]
      ]);
      appendPageSubhead(card, 'WhatsApp delivery', 'How the church talks to members. ' + ((live.whatsappSettings && live.whatsappSettings.smsEnabled) ? 'SMS is the fallback for members without WhatsApp; in-app notices are the last resort.' : 'Members without WhatsApp get app notifications. SMS is off for now.'));
      appendGeneratedTable(card, [
        {label:'Setting', render:function(row){ return row.label; }},
        {label:'Value', render:function(row){ return row.value; }}
      ], [
        {label:'Delivery enabled', value:wa.enabled ? 'Enabled' : 'Disabled'},
        {label:'Provider', value:provider === 'LOG' ? 'Log only · messages are not sent' : labelize(provider)},
        {label:'Sender name', value:wa.senderName || '-'},
        {label:'Fallback to in-app', value:wa.fallbackToInApp === false ? 'Disabled' : 'Enabled'},
        {label:'Your WhatsApp consent', value:consent.whatsappOptIn ? 'Given' : 'Not given'},
        {label:'Messages used this period', value:formatCount(firstNumber([usage.used, usage.sent, usage.totalSent],0)) + (usage.limit || usage.included ? ' of ' + formatCount(usage.limit || usage.included) : '')}
      ], 'No WhatsApp settings yet.');
      appendPageSubhead(card, 'Templates', 'Provider templates approved for this church.');
      appendGeneratedTable(card, [
        {label:'Template key', render:function(row){ return row.templateKey || '-'; }},
        {label:'Provider template', render:function(row){ return row.providerTemplateName || '-'; }},
        {label:'Locale', render:function(row){ return row.locale || '-'; }},
        {label:'Status', render:function(row){ return labelize(row.status || '-'); }},
        {label:'Active', render:function(row){ return row.active === false ? 'Inactive' : 'Active'; }},
        {label:'Fields', render:function(row){ return arrayOf(row.requiredFields).join(', ') || '-'; }}
      ], templates, 'No WhatsApp templates yet.');
    }
    function renderSubscriptionPage(card){
      var data = live.subscription || {};
      var sub = data.subscription || data || {};
      var tier = live.portalAccess && live.portalAccess.platformTier || {};
      var fee = live.portalAccess && live.portalAccess.platformFee || {};
      var price = firstNumber([Number(sub.priceCents) > 0 ? Number(sub.priceCents) / 100 : null, sub.amount, sub.price, sub.monthlyAmount, tier.price], 0);
      var plan = sub.planName || sub.plan || sub.planCode || sub.operationsSubscriptionPlan || tier.name || tier.label || 'Growth';
      var churchPlus = ['CHURCH_PLUS','ENTERPRISE'].indexOf(betaPlatformTierCode()) >= 0;
      renderMiniCard(card, [
        ['Plan', labelize(plan)],
        ['Status', labelize(sub.status || sub.operationsSubscriptionStatus || data.nextAction || 'Active')],
        ['Price', price ? formatMoney(price) + (/ANNUAL/i.test(String(sub.planCode || '')) ? ' a year' : ' a month') : 'Not on file'],
        ['Per gift', (fee.fixed != null || fee.percent != null || fee.pct != null) ? formatMoney(fee.fixed || 0) + ' + ' + feePercentWord(fee) + '%' : 'Platform fee']
      ]);
      appendGeneratedTable(card, [
        {label:'Setting', render:function(row){ return row.label; }},
        {label:'Value', render:function(row){ return row.value; }}
      ], [
        {label:'Plan', value:labelize(plan)},
        {label:'Status', value:labelize(sub.status || sub.operationsSubscriptionStatus || 'Active')},
        {label:'Next action', value:labelize(data.nextAction || '-')},
        {label:'Trial days left', value:data.trialDaysRemaining == null ? '-' : formatCount(data.trialDaysRemaining)},
        {label:'Grace days left', value:data.graceDaysRemaining == null ? '-' : formatCount(data.graceDaysRemaining)},
        {label:'Renews', value:formatDateTime(sub.renewsAt || sub.nextBillingAt || sub.currentPeriodEnd)},
        {label:'Members allowed', value:tier.memberLimit && tier.memberLimit.max ? formatCount(tier.memberLimit.max) : 'No limit on file'},
        {label:'Section 18A certificates', value:'Included on every plan'}
      ], 'No subscription details yet.');
      var invoiceData = live.subscriptionInvoices || {};
      var invoices = arrayOf(invoiceData.invoices);
      card.appendChild(make('h4','','Invoice history'));
      card.appendChild(make('p','sub','Every payment for your Churpay plan, by card or by EFT, with its invoice. Newest first.'));
      appendGeneratedTable(card, [
        {label:'Invoice', render:function(row){ return row.invoiceNumber; }},
        {label:'Plan', render:function(row){ return String(row.planLabel || '').replace('Churpay ', ''); }},
        {label:'Covers', render:function(row){ return formatDateOnly(row.periodStart) + ' to ' + formatDateOnly(row.periodEnd); }},
        {label:'Amount', render:function(row){ return formatMoney(row.amount); }},
        {label:'Due', render:function(row){ return formatDateOnly(row.dueAt); }},
        {label:'Status', render:function(row){ return row.status === 'PAID' ? 'Paid ' + formatDateOnly(row.paidAt) + (row.paidMethod === 'CARD' ? ' · card' : row.paidMethod === 'EFT' ? ' · EFT' : '') : row.overdue ? 'Overdue' : 'Waiting for payment'; }},
        {label:'', render:function(row){ var b = make('button','btn ghost','PDF'); b.type = 'button'; b.addEventListener('click', function(){ downloadAuthenticatedFile('/api/admin/church-operations/subscription/invoices/' + encodeURIComponent(row.id) + '/pdf', 'churpay-invoice-' + row.invoiceNumber + '.pdf').catch(function(err){ showToast(err && err.message || 'Could not open the invoice'); }); }); return b; }}
      ], invoices, invoiceData.invoicingReady ? 'No invoices yet. Each payment for your plan appears here with its invoice. To pay by EFT, choose Get an invoice.' : 'No invoices yet. To pay by EFT, ask Churpay support for an invoice; card payment is open above.');
      card.appendChild(make('p','sub', churchPlus ? 'You are on Church+: the lowest fee per gift and the full operations workspace.' : 'Church+ adds the lowest fee per gift (1%), expense audit and governance tools, and higher limits. Use “Activate Church+” above to open checkout.'));
    }
    function renderSupportPage(card){
      // support requests and readiness reviews in the lock language (beta-support.js); Classic keeps support-continuity.js
      var supportHost = make('div','');
      card.appendChild(supportHost);
      if(window.ChurpaySunsetSupport) window.ChurpaySunsetSupport.render(supportHost, { request:apiRequest, profile:live.profile });
      else if(window.ChurpaySupportContinuity){ window.ChurpaySupportContinuity.render(supportHost, 'support', { request:apiRequest, profile:live.profile }); var activationHost = make('div',''); card.appendChild(activationHost); window.ChurpaySupportContinuity.render(activationHost, 'activation', { request:apiRequest, profile:live.profile }); }
      var auditRows = arrayOf(live.auditLogs).slice(0,40);
      appendPageSubhead(card, 'Audit log', 'Every owner and staff action, newest first.');
      appendGeneratedTable(card, [
        {label:'Action', render:function(row){ return labelize(row.action || row.event || '-'); }},
        {label:'Actor', render:function(row){ return row.actorName || row.actorEmail || row.userName || '-'; }},
        {label:'Target', render:function(row){ return row.targetType || row.entityType || row.subject || '-'; }},
        {label:'Created', render:function(row){ return formatDateTime(row.createdAt); }}
      ], auditRows, 'No audit log rows yet.');
      var alerts = live.paymentAlerts || {};
      var webhookRows = firstArrayValue(live.reliabilityWebhookInbox, ['rows']).slice(0,30);
      var reconciliationRows = firstArrayValue(live.reliabilityReconciliationIncidents, ['incidents']).slice(0,30);
      var alertRows = firstArrayValue(live.reliabilityAlerts, ['incidents']).slice(0,30);
      var outboxRows = firstArrayValue(live.notificationOutbox, ['rows']).slice(0,30);
      var deliveryRows = firstArrayValue(live.notificationDeliveryEvents, ['rows']).slice(0,30);
      var pushRows = firstArrayValue(live.pushTokens, ['tokens']).slice(0,25);
      appendPageSubhead(card, 'Under the hood', 'Payment webhooks, reconciliation, message delivery and this account’s push devices. Quiet is good; anything open shows below.');
      renderMiniCard(card, [
        ['Payments', labelize((live.reliability && live.reliability.severity) || alerts.severity || 'OK')],
        ['Webhook rows', formatCount(webhookRows.length)],
        ['Open incidents', formatCount(reconciliationRows.concat(alertRows).filter(function(row){ return String(row.status || '').toUpperCase() === 'OPEN'; }).length)],
        ['Messages queued', formatCount(outboxRows.length)],
        ['Push devices', formatCount(pushRows.length)]
      ]);
      var quiet = [];
      function underTheHood(name, columns, rows, empty){
        if(!rows.length){ quiet.push(name); return; }
        appendGeneratedTable(card, columns, rows, empty);
      }
      underTheHood('webhook inbox', [
        {label:'Webhook event', render:function(row){ return row.eventType || row.type || row.providerEventId || row.id || '-'; }},
        {label:'Status', render:function(row){ return labelize(row.status || '-'); }},
        {label:'Attempts', align:'right', render:function(row){ return formatCount(firstNumber([row.attempts, row.attemptCount],0)); }},
        {label:'Last error', render:function(row){ return row.lastError || row.errorMessage || '-'; }},
        {label:'Updated', render:function(row){ return formatDateTime(row.updatedAt || row.createdAt); }},
        {label:'Actions', render:function(row){ return actionButtons([
          {label:'Retry', action:'webhook-retry', id:row.id, hidden:['PROCESSED'].indexOf(String(row.status || '').toUpperCase()) >= 0}
        ]); }}
      ], webhookRows, 'No webhook inbox rows yet.');
      underTheHood('reconciliation incidents', [
        {label:'Reconciliation incident', render:function(row){ return row.issueCode || row.intentId || row.id || '-'; }},
        {label:'Severity', render:function(row){ return labelize(row.severity || '-'); }},
        {label:'Status', render:function(row){ return labelize(row.status || '-'); }},
        {label:'Details', render:function(row){ return shortJson(row.details); }},
        {label:'Actions', render:function(row){ return actionButtons([
          {label:'Resolve', action:'reconciliation-resolve', id:row.id, hidden:String(row.status || '').toUpperCase() !== 'OPEN'},
          {label:'Ignore', action:'reconciliation-ignore', id:row.id, hidden:String(row.status || '').toUpperCase() !== 'OPEN'}
        ]); }}
      ], reconciliationRows, 'No reconciliation incidents yet.');
      underTheHood('webhook alerts', [
        {label:'Webhook alert', render:function(row){ return row.issueCode || row.scopeKey || row.id || '-'; }},
        {label:'Severity', render:function(row){ return labelize(row.severity || '-'); }},
        {label:'Status', render:function(row){ return labelize(row.status || '-'); }},
        {label:'Details', render:function(row){ return shortJson(row.details); }},
        {label:'Actions', render:function(row){ return actionButtons([
          {label:'Resolve', action:'alert-resolve', id:row.id, hidden:String(row.status || '').toUpperCase() !== 'OPEN'},
          {label:'Ignore', action:'alert-ignore', id:row.id, hidden:String(row.status || '').toUpperCase() !== 'OPEN'}
        ]); }}
      ], alertRows, 'No webhook alert incidents yet.');
      underTheHood('message outbox', [
        {label:'Outbox', render:function(row){ return row.subject || row.title || row.id || '-'; }},
        {label:'Channel', render:function(row){ return labelize(row.channel || '-'); }},
        {label:'Status', render:function(row){ return labelize(row.status || '-'); }},
        {label:'Recipient', render:function(row){ return row.recipientName || row.recipient || row.to || '-'; }},
        {label:'Updated', render:function(row){ return formatDateTime(row.updatedAt || row.createdAt); }}
      ], outboxRows, 'No notification outbox rows yet.');
      underTheHood('delivery events', [
        {label:'Delivery event', render:function(row){ return row.eventType || row.messageType || row.id || '-'; }},
        {label:'Channel', render:function(row){ return labelize(row.channel || '-'); }},
        {label:'Status', render:function(row){ return labelize(row.status || '-'); }},
        {label:'Error', render:function(row){ return row.errorMessage || row.reason || '-'; }},
        {label:'Created', render:function(row){ return formatDateTime(row.createdAt); }}
      ], deliveryRows, 'No notification delivery events yet.');
      underTheHood('push devices', [
        {label:'Push device', render:function(row){ return labelize(row.platform || 'Device'); }},
        {label:'Device', render:function(row){ return row.deviceId || row.tokenMasked || '-'; }},
        {label:'Token', render:function(row){ return row.tokenMasked || '-'; }},
        {label:'Last seen', render:function(row){ return formatDateTime(row.lastSeenAt || row.createdAt); }}
      ], pushRows, 'No linked mobile push devices found.');
      if(quiet.length) card.appendChild(make('p','sub','Nothing to show for ' + quiet.join(', ') + '.'));
    }
    function sectionKeyFromLabel(label){
      return String(label || '').trim().toLowerCase().replace(/&/g,'and').replace(/[^a-z0-9]+/g,'-').replace(/^-+|-+$/g,'') || 'overview';
    }
    function getSectionBlocks(panel){
      // The sunset layer's sub-view cards (.sunset-subview) manage their own visibility; never hide them here.
      return Array.prototype.filter.call(panel ? panel.children : [], function(child){
        return !child.classList.contains('section-tabs') && !child.classList.contains('section-page-generated') && !child.classList.contains('sunset-subview');
      });
    }
    function ensureSectionPage(panel){
      var page = panel.querySelector(':scope > .section-page-generated');
      if(page) return page;
      page = make('div','row c-1 section-page-generated');
      var tabs = panel.querySelector(':scope > .section-tabs');
      panel.insertBefore(page, tabs && tabs.nextSibling ? tabs.nextSibling : panel.firstChild);
      return page;
    }
    function placeSectionPage(panel, page, visibleBlocks){
      if(!panel || !page) return;
      var tabs = panel.querySelector(':scope > .section-tabs');
      if(visibleBlocks){
        var visible = getSectionBlocks(panel).filter(function(block){ return !block.hidden; });
        var last = visible[visible.length - 1];
        if(last && last.nextSibling !== page) panel.insertBefore(page, last.nextSibling);
        return;
      }
      var target = tabs && tabs.nextSibling ? tabs.nextSibling : panel.firstChild;
      if(target !== page) panel.insertBefore(page, target);
    }
    function appendActionForm(container, action){
      if(action === 'importStatement') return appendStatementImportLauncher(container);
      var cfg = betaActionConfig(action);
      var block = make('div','inline-action-card');
      block.appendChild(make('h4','', cfg.title || 'Beta action'));
      block.appendChild(make('p','', cfg.detail || 'Complete this action without leaving the portal.'));
      var form = make('form','drawer-form inline-action-form');
      form.setAttribute('data-inline-action', action);
      renderDrawerForm(form, cfg.fields || []);
      var actions = make('div','inline-page-actions');
      var submit = make('button','btn primary', cfg.cta || 'Submit');
      submit.type = 'submit';
      actions.appendChild(submit);
      form.appendChild(actions);
      block.appendChild(form);
      container.appendChild(block);
      return block;
    }
    /* shared: admin/beta-tables.js */
    function actionButtons(items){ return BetaTables.actionButtons(items); }
    function activeGeneratedCard(){
      return document.querySelector('.panel.active .section-page-generated .card');
    }
    function revealInlineAction(action){
      openActionPage(action);
      return true;
    }
    function openInlineActionCard(action, title, detail, fields){
      var page = activeGeneratedCard();
      // a row action pressed on an overview card (no table page open) used to do nothing; it opens as the sheet
      if(!page) return openActionModal(action, { title:title, detail:detail, fields:fields || betaActionConfig(action).fields || [] });
      var existing = page.querySelector('.row-action-panel');
      if(existing) existing.remove();
      var block = make('div','inline-action-card row-action-panel');
      block.appendChild(make('h4','', title || (betaActionConfig(action).title || 'Action')));
      block.appendChild(make('p','', detail || (betaActionConfig(action).detail || 'Complete this action in this portal.')));
      var form = make('form','drawer-form inline-action-form');
      form.setAttribute('data-inline-action', action);
      renderDrawerForm(form, fields || (betaActionConfig(action).fields || []));
      var actions = make('div','inline-page-actions');
      var cancel = make('button','btn ghost','Cancel');
      cancel.type = 'button';
      cancel.addEventListener('click', function(){ block.remove(); });
      actions.appendChild(cancel);
      var submit = make('button','btn primary', betaActionConfig(action).cta || 'Save');
      submit.type = 'submit';
      actions.appendChild(submit);
      form.appendChild(actions);
      block.appendChild(form);
      page.appendChild(block);
      block.scrollIntoView({ behavior:'smooth', block:'nearest' });
      return block;
    }
    function restorePanelPage(panel){
      if(!panel) panel = document.querySelector('.panel.active');
      if(!panel) return;
      var tabs = panel.querySelector(':scope > .section-tabs');
      var page = panel.querySelector(':scope > .section-page-generated');
      if(page){
        page.removeAttribute('data-action-page');
        clear(page);
        page.hidden = true;
      }
      if(tabs){
        var activeButton = tabs.querySelector('button.active') || tabs.querySelector('button');
        if(activeButton){
          showSectionPage(panel, activeButton.getAttribute('data-section') || sectionKeyFromLabel(activeButton.textContent), { silent:true });
          return;
        }
      }
      getSectionBlocks(panel).forEach(function(block){ block.hidden = false; });
    }
    function betaHasUnsavedWork(){
      return !!document.querySelector('.section-page-generated[data-action-page="true"] form[data-dirty="1"], .inline-action-card form[data-dirty="1"], #actionDrawer form[data-dirty="1"]');
    }
    function betaConfirmLeave(){
      if(!betaHasUnsavedWork()) return true;
      var leave = window.confirm('You have unsaved changes on this form. Leave without saving?');
      if(leave) document.querySelectorAll('form[data-dirty="1"]').forEach(function(f){ f.removeAttribute('data-dirty'); });
      return leave;
    }
    function closeActionPage(){
      document.querySelectorAll('.section-page-generated[data-action-page="true"]').forEach(function(page){
        restorePanelPage(page.closest('.panel'));
      });
    }
    /* Big forms open as a centred modal over the page, the way the lock's modals do. */
    var MODAL_ACTIONS = { createProject:true, editProject:true };
    var MODAL_SIMPLE_FIELD_TYPES = { select:true, textarea:true, text:true, checkbox:true, number:true, radio:true, hidden:true, date:true, time:true, email:true, tel:true, password:true };
    function betaActionPrefersModal(action, cfg){
      if(MODAL_ACTIONS[action]) return true;
      if(!cfg || !Array.isArray(cfg.fields) || !cfg.fields.length || cfg.fields.length > 14) return false;
      if(cfg.render || cfg.inlineOnly || cfg.mode === 'Live read') return false;
      return cfg.fields.every(function(f){ return !!MODAL_SIMPLE_FIELD_TYPES[String(f && f.type || 'text')]; });
    }
    function closeActionModal(){
      var backdrop = document.getElementById('betaFormModal');
      if(backdrop) backdrop.remove();
      document.body.classList.remove('beta-form-modal-open');
    }
    function openActionModal(action, options){
      options = options || {};
      // A row action arrives with its own fields and was already gated by its page; page pills are gated here.
      if(!options.fields && !betaActionAllowed(action)){
        showToast('This action is not available for your role or plan.');
        return null;
      }
      var cfg = betaActionConfig(action);
      closeActionModal();
      closeSearchFilters();
      closeDrawer();
      closeBetaModal();
      var backdrop = make('div','beta-modal-backdrop beta-form-backdrop open');
      backdrop.id = 'betaFormModal';
      var modal = make('div','beta-modal beta-form-modal');
      modal.setAttribute('role','dialog');
      modal.setAttribute('aria-modal','true');
      var head = make('div','beta-form-modal__head');
      var titleWrap = make('div');
      titleWrap.appendChild(make('h3','', options.title || cfg.title || 'Action'));
      titleWrap.appendChild(make('p','', options.detail || cfg.detail || ''));
      head.appendChild(titleWrap);
      var close = make('button','beta-form-modal__close');
      close.type = 'button';
      close.setAttribute('aria-label','Close');
      close.appendChild(make('i','ti ti-x'));
      close.addEventListener('click', closeActionModal);
      head.appendChild(close);
      modal.appendChild(head);
      var block = make('div','inline-action-card beta-form-modal__body');
      var form = make('form','drawer-form inline-action-form beta-action-form');
      form.setAttribute('data-inline-action', action);
      renderDrawerForm(form, options.fields || cfg.fields || []);
      var actions = make('div','inline-page-actions');
      var cancel = make('button','btn ghost','Cancel');
      cancel.type = 'button';
      cancel.addEventListener('click', closeActionModal);
      actions.appendChild(cancel);
      var submit = make('button','btn primary', cfg.cta || 'Save');
      submit.type = 'submit';
      actions.appendChild(submit);
      form.appendChild(actions);
      block.appendChild(form);
      modal.appendChild(block);
      backdrop.appendChild(modal);
      // founder 2026-09-27: a click outside a form no longer closes it (what was typed was lost); ×, Cancel, save or Esc do
      document.body.appendChild(backdrop);
      document.body.classList.add('beta-form-modal-open');
      var first = form.querySelector('input:not([type="hidden"]):not([type="file"]),textarea,select');
      if(first) window.setTimeout(function(){ try{ first.focus(); }catch(_e){} }, 30);
      return block;
    }
    document.addEventListener('keydown', function(ev){
      if(ev.key === 'Escape' && document.getElementById('betaFormModal')){ ev.preventDefault(); closeActionModal(); }
    }, true);
    function openActionPage(action, options){
      options = options || {};
      if(!betaActionAllowed(action)){
        showToast('This action is not available for your role or plan.');
        return;
      }
      var cfg = betaActionConfig(action);
      // Plain forms open as the lock's centred modal; flows that grow their own page (previews, tables,
      // schedules) keep the inline page.
      if(betaActionPrefersModal(action, cfg)) return openActionModal(action, options);
      var panel = options.panel || document.querySelector('.panel.active');
      if(!panel) return;
      currentDrawerAction = action || 'betaAction';
      closeSearchFilters();
      closeDrawer();
      closeBetaModal();
      getSectionBlocks(panel).forEach(function(block){ block.hidden = true; });
      var page = ensureSectionPage(panel);
      page.hidden = false;
      page.setAttribute('data-action-page','true');
      clear(page);
      var card = make('div','card beta-action-page-card');
      var head = make('div','page-head');
      var titleWrap = make('div');
      titleWrap.appendChild(make('h3','', cfg.title || 'Beta action'));
      titleWrap.appendChild(make('p','', cfg.detail || 'Complete this action inside this portal.'));
      head.appendChild(titleWrap);
      var headActions = make('div','page-head-actions');
      var back = make('button','btn ghost','Back');
      back.type = 'button';
      back.addEventListener('click', function(){ restorePanelPage(panel); });
      headActions.appendChild(back);
      head.appendChild(headActions);
      card.appendChild(head);
      if(action === 'importStatement'){
        /* Classic goes straight to the file picker; no form step in between. */
        appendStatementImportLauncher(card, { bare:true, onDone:function(){ restorePanelPage(panel); } });
        page.appendChild(card);
        window.scrollTo({ top:0, behavior:'smooth' });
        return;
      }
      var form = make('form','drawer-form inline-action-form beta-action-form');
      form.setAttribute('data-inline-action', action || 'betaAction');
      renderDrawerForm(form, cfg.fields || []);
      var actions = make('div','inline-page-actions');
      var cancel = make('button','btn ghost','Cancel');
      cancel.type = 'button';
      cancel.addEventListener('click', function(){ restorePanelPage(panel); });
      var submit = make('button','btn primary', cfg.cta || 'Submit');
      submit.type = 'submit';
      actions.appendChild(cancel);
      actions.appendChild(submit);
      form.appendChild(actions);
      card.appendChild(form);
      page.appendChild(card);
      window.scrollTo({ top:0, behavior:'smooth' });
      var first = form.querySelector('select,input:not([type="hidden"]),textarea');
      if(first && first.focus) setTimeout(function(){ first.focus(); }, 120);
    }
    /* A read-only record page: same frame as an action page (title, Back), but the body is built by the caller. */
    /* Record pages in the lock's language: cards (sunset kit) carry the figures, tables carry the records. */
    function recordSum(K, pairs){
      var rows = pairs.filter(function(p){ return p[1] != null && String(p[1]).trim() !== '' && String(p[1]).trim() !== '-'; });
      return rows.length ? '<div class="sum">' + rows.map(function(p){ return '<div><span>' + K.esc(p[0]) + '</span><b>' + K.esc(String(p[1])) + '</b></div>'; }).join('') + '</div>' : '';
    }
    function recordFine(K, text){ return '<p class="fine">' + K.esc(text) + '</p>'; }
    function recordGrid(body, first, second){
      body.insertAdjacentHTML('beforeend', '<div class="sunset-overview sunset-record"><div class="nv-grid hy">' + first.join('') + '</div>' + (second && second.length ? '<div class="nv-grid hy2">' + second.join('') + '</div>' : '') + '</div>');
    }
    function openBetaDetailPage(title, detail, build){
      var panel = document.querySelector('.panel.active'); if(!panel) return null;
      closeSearchFilters(); closeDrawer(); closeBetaModal();
      getSectionBlocks(panel).forEach(function(block){ block.hidden = true; });
      var page = ensureSectionPage(panel);
      page.hidden = false; page.setAttribute('data-action-page','true');
      clear(page);
      var card = make('div','card beta-action-page-card beta-detail-page');
      var head = make('div','page-head');
      var titleWrap = make('div');
      titleWrap.appendChild(make('h3','', title || 'Details'));
      if(detail) titleWrap.appendChild(make('p','', detail));
      head.appendChild(titleWrap);
      var headActions = make('div','page-head-actions');
      var back = make('button','btn ghost','Back'); back.type = 'button';
      back.addEventListener('click', function(){ restorePanelPage(panel); });
      headActions.appendChild(back); head.appendChild(headActions);
      card.appendChild(head);
      var body = make('div','beta-detail-body');
      card.appendChild(body);
      page.appendChild(card);
      window.scrollTo({ top:0, behavior:'smooth' });
      if(typeof build === 'function') build(body, card);
      return body;
    }
    /* Payout details, everything Classic shows: the six figures, where the money went, and every gift with its fees. */
    function showBetaPayoutDetail(id){
      var row = firstArrayValue(live.payouts, ['payouts']).find(function(p){ return String(p.id || '') === String(id); }) || {};
      var body = openBetaDetailPage('Payout' + (row.paystackTransferCode ? ' · ' + row.paystackTransferCode : ''), 'Loading payout details…');
      if(!body) return;
      body.appendChild(make('p','sub','Loading payout details…'));
      return apiRequest('/api/admin/payouts/' + encodeURIComponent(id)).then(function(data){
        var payout = data && data.payout || {};
        var transactions = arrayOf(data && data.transactions);
        var paid = /success|paid|completed|settled/i.test(String(payout.status || ''));
        var pendingFees = payout.feeBreakdownPending === true;
        clear(body);
        var card = body.closest('.beta-detail-page');
        var detailLine = card && card.querySelector('.page-head p');
        if(detailLine) detailLine.textContent = [
          payoutDateLabel(payout),
          payout.bankName || '',
          payout.bankAccountLast4 ? 'account ending ' + payout.bankAccountLast4 : '',
          payout.recipientName || '',
          payout.paystackTransferCode || ''
        ].filter(Boolean).join(' · ') || 'Payout details';
        var K = window.BetaSunsetKit;
        if(K){
          var gross = firstNumber([payout.grossProcessedAmount, payout.amountZar],0), net = payout.netToChurchAmount == null ? null : firstNumber([payout.netToChurchAmount],0);
          var statusWord = paid ? 'Received' : /fail|revers|cancel/i.test(String(payout.status || '')) ? "Didn't go through" : 'On its way';
          var settlementCard = K.card('sunset', 'Settlement', [statusWord, payoutDateLabel(payout)].filter(Boolean).join(' · '),
            '<div class="close-num"><b class="num">' + (net == null ? '—' : K.money2(net)) + '</b><span>' + (paid ? 'paid to the church' : 'expected to the church') + '</span></div>' +
            recordSum(K, [['Gross processed', K.money2(gross)], ['Paystack fees', pendingFees ? 'Pending' : K.money2(firstNumber([payout.providerFeeAmount],0))], ['ChurPay fees', pendingFees ? 'Pending' : K.money2(firstNumber([payout.platformFeeAmount],0))], ['Transactions', formatCount(transactions.length || payout.transactionCount || 0)]]) +
            (payout.failureReason ? recordFine(K, 'Paystack reported: ' + payout.failureReason) : '') +
            (pendingFees ? recordFine(K, 'Paystack has not sent the fee breakdown yet; fees show once the settlement report arrives.') : ''));
          var bankCard = K.card('sunset', 'Bank', payout.bankName || 'Bank details',
            recordSum(K, [['Bank', payout.bankName], ['Account', payout.bankAccountLast4 ? 'ending ' + payout.bankAccountLast4 : ''], ['Recipient', payout.recipientName], ['Transfer code', payout.paystackTransferCode], ['Reference', payout.reference || payout.paystackReference], ['Status', labelize(payout.status || 'Unknown')]]) || recordFine(K, 'Paystack has not shared the bank details for this payout.'));
          var byFund = {}; transactions.forEach(function(tx){ var f = tx.fundName || tx.fundCode || 'Giving'; byFund[f] = (byFund[f] || 0) + firstNumber([tx.amount, tx.amountGross],0); });
          var funds = Object.keys(byFund).sort(function(a, b){ return byFund[b] - byFund[a]; });
          var giftsCard = K.card('sunset', 'Gifts', transactions.length ? formatCount(transactions.length) + ' gift' + (transactions.length === 1 ? '' : 's') + ' settled' : 'No gifts linked yet',
            '<div class="close-num"><b class="num">' + K.money(gross) + '</b><span>across ' + funds.length + ' fund' + (funds.length === 1 ? '' : 's') + '</span></div>' +
            (funds.length ? '<div class="rows">' + funds.slice(0,4).map(function(f){ return K.row('ob-coins', f, gross ? Math.round(byFund[f] / gross * 100) + '% of this payout' : '', 'ok', K.money(byFund[f])); }).join('') + '</div>' : recordFine(K, 'Paystack has not linked gifts to this payout yet.')));
          recordGrid(body, [settlementCard, bankCard, giftsCard]);
        } else {
          renderMiniCard(body, [
            ['Status', labelize(payout.status || 'Unknown')],
            ['Gross processed', formatMoney(firstNumber([payout.grossProcessedAmount, payout.amountZar],0))],
            ['Paystack fees', pendingFees ? 'Pending' : formatMoney(firstNumber([payout.providerFeeAmount],0))],
            ['ChurPay fees', pendingFees ? 'Pending' : formatMoney(firstNumber([payout.platformFeeAmount],0))],
            [paid ? 'Net paid' : 'Expected net', payout.netToChurchAmount == null ? '-' : formatMoney(firstNumber([payout.netToChurchAmount],0))],
            ['Transactions', formatCount(transactions.length || payout.transactionCount || 0)]
          ]);
          if(payout.failureReason) body.appendChild(make('p','beta-detail-warning','Paystack reported: ' + payout.failureReason));
          if(pendingFees) body.appendChild(make('p','sub','Paystack has not sent the fee breakdown for this payout yet; fees show once the settlement report arrives.'));
        }
        appendPageSubhead(body, 'Gifts in this payout', transactions.length ? 'Every gift Paystack settled in this payout, with the fee taken on each.' : 'Paystack has not linked gifts to this payout yet.');
        appendGeneratedTable(body, [
          {label:'Date', render:function(tx){ return formatDateOnly(tx.paidAt || tx.createdAt); }},
          {label:'Donor', render:function(tx){ return tx.donorName || tx.payerName || tx.memberName || 'Anonymous'; }},
          {label:'Fund', render:function(tx){ return tx.fundName || tx.fundCode || 'Giving'; }},
          {label:'Amount', align:'right', render:function(tx){ return formatMoney(firstNumber([tx.amount, tx.amountGross],0)); }},
          {label:'ChurPay fee', align:'right', render:function(tx){ return formatMoney(firstNumber([tx.platformFee, tx.platformFeeAmount],0)); }},
          {label:'Paystack fee', align:'right', render:function(tx){ return formatMoney(firstNumber([tx.providerFee, tx.providerFeeAmount],0)); }},
          {label:'Net', align:'right', render:function(tx){ return formatMoney(firstNumber([tx.netToChurch, tx.churchNetAmount, tx.amount],0)); }}
        ], transactions, 'No transactions are linked to this payout yet.');
        enhanceResponsiveTables(body);
      }).catch(function(err){
        clear(body);
        body.appendChild(make('p','beta-detail-warning', err && err.message ? err.message : 'Could not load payout details.'));
      });
    }
    function hiddenField(name, value){
      return { label:name, name:name, inputType:'hidden', value:value || '' };
    }
    function rowById(rows, id){
      id = String(id || '').trim();
      return arrayOf(rows).find(function(row){ return String(row && row.id || '').trim() === id; }) || null;
    }
    function dateInputValue(value){
      if(!value) return '';
      var raw = String(value || '').trim();
      var match = raw.match(/^(\d{4}-\d{2}-\d{2})/);
      if(match) return match[1];
      var date = new Date(value);
      if(String(date) === 'Invalid Date') return /^\d{4}-\d{2}-\d{2}/.test(String(value)) ? String(value).slice(0,10) : '';
      return date.toISOString().slice(0,10);
    }
    function timeInputValue(value){
      if(!value) return '';
      var raw = String(value || '').trim();
      var rawMatch = raw.match(/T(\d{2}:\d{2})/);
      if(rawMatch && !/(?:Z|[+-]\d{2}:?\d{2})$/i.test(raw)) return rawMatch[1];
      var date = new Date(value);
      if(String(date) === 'Invalid Date'){
        var match = String(value).match(/T?(\d{2}:\d{2})/);
        return match ? match[1] : '';
      }
      return String(date.getHours()).padStart(2,'0') + ':' + String(date.getMinutes()).padStart(2,'0');
    }
    function csvEscapeValue(value){
      var raw = String(value == null ? '' : value);
      var text = (typeof value === 'string' && /^[\s]*[=+\-@]/.test(raw)) ? "'" + raw : raw;
      return '"' + text.replace(/"/g,'""') + '"';
    }
    function downloadTextFile(filename, text, mimeType){
      var blob = new Blob([text], { type:mimeType || 'text/plain;charset=utf-8' });
      var url = URL.createObjectURL(blob);
      var a = document.createElement('a');
      a.href = url;
      a.download = filename;
      document.body.appendChild(a);
      a.click();
      a.remove();
      URL.revokeObjectURL(url);
    }
    function copyText(value){
      var text = String(value || '').trim();
      if(!text) throw new Error('No link is available yet.');
      function legacyCopy(){
        var input = make('textarea');
        input.value = text;
        input.setAttribute('readonly', '');
        input.style.position = 'fixed';
        input.style.opacity = '0';
        document.body.appendChild(input);
        input.select();
        var ok = false;
        try{ ok = document.execCommand('copy'); }catch(_err){ ok = false; }
        input.remove();
        if(!ok) throw new Error('Could not copy. Select the text and copy it yourself.');
        return true;
      }
      // a browser can refuse the clipboard (not focused, permission); the old copy command still works there
      if(navigator.clipboard && navigator.clipboard.writeText){
        return navigator.clipboard.writeText(text).then(function(){ return true; }, legacyCopy);
      }
      try{ return Promise.resolve(legacyCopy()); }catch(err){ return Promise.reject(err); }
    }
    function ensureBetaModal(){
      var backdrop = document.getElementById('betaModalBackdrop');
      if(backdrop) return backdrop;
      backdrop = make('div','beta-modal-backdrop');
      backdrop.id = 'betaModalBackdrop';
      backdrop.hidden = true;
      var modal = make('div','beta-modal');
      modal.setAttribute('role','dialog');
      modal.setAttribute('aria-modal','true');
      modal.setAttribute('aria-labelledby','betaModalTitle');
      modal.innerHTML = '<h2 id="betaModalTitle"></h2><p id="betaModalMessage"></p><textarea id="betaModalInput"></textarea><label class="beta-modal-ack" id="betaModalAck" hidden><input type="checkbox" id="betaModalAckBox"><span></span></label><div class="beta-modal-actions"><button class="btn ghost" type="button" data-beta-modal-cancel>Cancel</button><button class="btn primary" type="button" data-beta-modal-confirm>Continue</button></div>';
      backdrop.appendChild(modal);
      document.body.appendChild(backdrop);
      return backdrop;
    }
	    function betaDialog(options){
	      options = options || {};
	      var backdrop = ensureBetaModal();
      var title = backdrop.querySelector('#betaModalTitle');
      var message = backdrop.querySelector('#betaModalMessage');
      var input = backdrop.querySelector('#betaModalInput');
      var cancel = backdrop.querySelector('[data-beta-modal-cancel]');
      var confirm = backdrop.querySelector('[data-beta-modal-confirm]');
      title.textContent = options.title || 'Confirm action';
      message.textContent = options.message || '';
      input.hidden = !options.prompt;
      input.value = options.defaultValue || '';
      input.placeholder = options.placeholder || '';
      confirm.textContent = options.confirmText || 'Continue';
      cancel.textContent = options.cancelText || 'Cancel';
      confirm.className = 'btn ' + (options.danger ? 'danger' : 'primary');
      // a tick the person must give before Continue works (e.g. approving their own pay run)
      var ack = backdrop.querySelector('#betaModalAck');
      var ackBox = backdrop.querySelector('#betaModalAckBox');
      if(ack && ackBox){
        ack.hidden = !options.acknowledge;
        ack.querySelector('span').textContent = options.acknowledge || '';
        ackBox.checked = false;
        confirm.disabled = !!options.acknowledge;
        ackBox.onchange = function(){ confirm.disabled = !!options.acknowledge && !ackBox.checked; };
      }
      backdrop.hidden = false;
      backdrop.classList.add('open');
	      return new Promise(function(resolve){
	        var settled = false;
	        function finish(value){
	          if(settled) return;
	          settled = true;
	          if(activeBetaModalFinish === finish) activeBetaModalFinish = null;
	          backdrop.hidden = true;
	          backdrop.classList.remove('open');
	          backdrop.onclick = null;
          cancel.onclick = null;
          confirm.onclick = null;
          confirm.disabled = false;
          input.onkeydown = null;
          resolve(value);
        }
	        activeBetaModalFinish = finish;
	        backdrop.onclick = null; // founder 2026-09-27: a click outside a form no longer closes it (what was typed was lost); ×, Cancel, save or Esc do
        cancel.onclick = function(){ finish(null); };
        confirm.onclick = function(){
          if(options.prompt){
            var value = String(input.value || '').trim();
            if(options.required && !value){
              showToast(options.requiredMessage || 'This field is required.');
              input.focus();
              return;
            }
            finish(value);
            return;
          }
          finish(true);
        };
        input.onkeydown = function(event){
          if(event.key === 'Escape') finish(null);
        };
        setTimeout(function(){
          if(options.prompt) input.focus();
          else confirm.focus();
        }, 30);
      });
    }
    function betaConfirm(message, options){
      options = options || {};
      options.message = message;
      return betaDialog(options).then(function(value){ return !!value; });
    }
    // other portal modules (duplicates, testimonies) ask with the portal's own sheet, never the browser's pop-up
    window.betaConfirm = betaConfirm;
    function betaPrompt(message, options){
      options = options || {};
      options.message = message;
      options.prompt = true;
      return betaDialog(options);
    }
    function downloadAuthenticatedFile(path, filename){
      return fetch(path, {
        headers: live.token ? { Authorization:'Bearer ' + live.token } : {},
        credentials:'same-origin'
      }).then(function(res){
        if(!res.ok){
          return res.text().then(function(text){
            var json = parseJsonSafe(text);
            throw new Error((json && (json.error || json.message)) || text || ('HTTP ' + res.status));
          });
        }
        var header = res.headers.get('Content-Disposition') || '';
        var match = header.match(/filename=\"?([^\";]+)\"?/i);
        var finalName = filename || (match && match[1]) || 'download';
        return res.blob().then(function(blob){
          var url = URL.createObjectURL(blob);
          var a = document.createElement('a');
          a.href = url;
          a.download = finalName;
          document.body.appendChild(a);
          a.click();
          a.remove();
          URL.revokeObjectURL(url);
          return true;
        });
      });
    }
    function ensureStatementViewer(){
      var backdrop = document.getElementById('betaDocViewer');
      if(backdrop) return backdrop;
      backdrop = make('div','beta-modal-backdrop beta-doc-backdrop');
      backdrop.id = 'betaDocViewer';
      backdrop.hidden = true;
      var modal = make('div','beta-modal beta-doc-viewer');
      modal.setAttribute('role','dialog');
      modal.setAttribute('aria-modal','true');
      modal.setAttribute('aria-labelledby','betaDocViewerTitle');
      modal.innerHTML = '<div class="beta-doc-head"><div><h2 id="betaDocViewerTitle">Statement</h2><p id="betaDocViewerMeta"></p></div><div class="beta-doc-actions"><select id="betaDocPicker" class="beta-doc-picker" hidden aria-label="Choose which document"></select><button class="btn ghost" type="button" data-doc-print><i class="ti ti-printer"></i>Print</button><button class="btn ghost" type="button" data-doc-pdf><i class="ti ti-download"></i>Download PDF</button><button class="btn primary" type="button" data-doc-close>Close</button></div></div><iframe id="betaDocFrame" title="Statement"></iframe>';
      backdrop.appendChild(modal);
      document.body.appendChild(backdrop);
      return backdrop;
    }
    // The statement is shown inside the portal (the same document that prints and the PDF follow), never a blob tab
    // that some browsers download instead of opening.
    function fetchAuthenticatedText(path){
      return fetch(path, {
        headers: live.token ? { Authorization:'Bearer ' + live.token } : {},
        credentials:'same-origin'
      }).then(function(res){
        if(!res.ok){
          return res.text().then(function(text){
            var json = parseJsonSafe(text);
            throw new Error((json && (json.error || json.message)) || text || ('HTTP ' + res.status));
          });
        }
        return res.text();
      });
    }
    /* Documents are shown inside the portal and printed from there: statements, payslips. A new tab opened after a
       fetch is blocked as a pop-up, and window.open(…, 'noopener') always reports no tab, so the old payslip button
       downloaded an .html file instead of printing (founder 2026-09-24: "can't even print a payslip").
       options: title, meta, value, choices [{value,label}], load(value) -> html, pdf(value) -> Promise, printNow */
    function openDocumentViewer(options){
      options = options || {};
      var backdrop = ensureStatementViewer();
      var frame = backdrop.querySelector('#betaDocFrame');
      var picker = backdrop.querySelector('#betaDocPicker');
      var pdfButton = backdrop.querySelector('[data-doc-pdf]');
      backdrop.querySelector('#betaDocViewerTitle').textContent = options.title || 'Document';
      backdrop.querySelector('#betaDocViewerMeta').textContent = options.meta || '';
      frame.title = options.title || 'Document';
      var current = options.value;
      function close(){
        backdrop.hidden = true;
        backdrop.classList.remove('open');
        document.removeEventListener('keydown', onKey);
        frame.removeAttribute('srcdoc');
      }
      function onKey(event){ if(event.key === 'Escape') close(); }
      function printFrame(){
        try{ frame.contentWindow.focus(); frame.contentWindow.print(); }
        catch(_err){ showToast('Print is not available in this browser. Download the PDF instead.'); }
      }
      function load(value){
        current = value;
        return Promise.resolve(options.load(value)).then(function(html){ frame.srcdoc = html; });
      }
      var choices = arrayOf(options.choices);
      picker.innerHTML = '';
      picker.hidden = choices.length < 2;
      choices.forEach(function(choice){ var o = make('option', '', choice.label); o.value = choice.value; picker.appendChild(o); });
      picker.value = current;
      picker.onchange = function(){ load(picker.value).catch(function(err){ showToast(err && err.message || 'Could not open that document.'); }); };
      pdfButton.hidden = typeof options.pdf !== 'function';
      pdfButton.onclick = function(){
        Promise.resolve(options.pdf(current)).then(function(){ showToast('PDF downloaded.'); })
          .catch(function(err){ showToast(err && err.message || 'Could not download the PDF.'); });
      };
      document.addEventListener('keydown', onKey);
      backdrop.onclick = function(event){ if(event.target === backdrop) close(); };
      backdrop.querySelector('[data-doc-close]').onclick = close;
      backdrop.querySelector('[data-doc-print]').onclick = printFrame;
      return load(current).then(function(){
        if(options.printNow){
          frame.addEventListener('load', function once(){
            frame.removeEventListener('load', once);
            setTimeout(printFrame, 350);
          });
        }
        backdrop.hidden = false;
        backdrop.classList.add('open');
        return true;
      });
    }
    function openStatementViewer(payload, printNow){
      payload = payload || {};
      var from = String(payload.from || '').trim();
      var to = String(payload.to || '').trim();
      var query = statementQuery(payload);
      return openDocumentViewer({
        title:'Statement',
        meta:(from && to) ? (from + ' to ' + to) : 'This month',
        value:'statement',
        load:function(){ return fetchAuthenticatedText('/api/admin/statements/print' + query); },
        pdf:function(){ return downloadAuthenticatedFile('/api/admin/statements/pdf' + query, 'statement-' + (from || 'from') + '-to-' + (to || 'to') + '.pdf'); },
        printNow:printNow
      });
    }
    /* Several print documents as one, each on its own page: the first one's styles, every body. */
    function combinePrintDocuments(htmls){
      var parser = new DOMParser();
      var docs = htmls.map(function(html){ return parser.parseFromString(html, 'text/html'); });
      var head = docs[0] ? docs[0].head.innerHTML : '';
      var pages = docs.map(function(doc, index){ return '<div class="print-page"' + (index ? ' style="break-before:page;page-break-before:always"' : '') + '>' + doc.body.innerHTML + '</div>'; });
      return '<!doctype html><html><head>' + head + '</head><body>' + pages.join('') + '</body></html>';
    }
    function payslipItemName(item){ return String(item && (item.employeeName || item.fullName || item.employee_name) || 'Employee').trim(); }
    /* A pay run's payslips: pick the person, or all of them at once for the monthly print. */
    function openPayslipViewer(runId, itemId, printNow){
      return apiRequest('/api/admin/payroll/runs/' + encodeURIComponent(runId)).then(function(data){
        var run = data && (data.run || data) || {};
        var items = firstArrayValue(run, ['items','payslips','lineItems']).filter(function(row){ return row && row.id; });
        if(!items.length) throw new Error('This pay run has no payslips yet.');
        var base = '/api/admin/payroll/runs/' + encodeURIComponent(runId) + '/payslips/';
        var choices = items.map(function(item){ return { value:item.id, label:payslipItemName(item) }; });
        if(items.length > 1) choices.push({ value:'ALL', label:'All ' + items.length + ' payslips' });
        var start = itemId && items.some(function(item){ return item.id === itemId; }) ? itemId : (printNow && items.length > 1 ? 'ALL' : items[0].id);
        return openDocumentViewer({
          title:'Payslips',
          meta:[run.title || 'Pay run', run.payDate ? 'pay date ' + formatDateOnly(run.payDate) : '', labelize(run.status || '')].filter(Boolean).join(' · '),
          value:start,
          choices:choices,
          load:function(value){
            if(value === 'ALL') return Promise.all(items.map(function(item){ return fetchAuthenticatedText(base + encodeURIComponent(item.id) + '/print'); })).then(combinePrintDocuments);
            return fetchAuthenticatedText(base + encodeURIComponent(value) + '/print');
          },
          pdf:function(value){
            var list = value === 'ALL' ? items : items.filter(function(item){ return item.id === value; });
            return list.reduce(function(chain, item){
              return chain.then(function(){ return downloadAuthenticatedFile(base + encodeURIComponent(item.id) + '/pdf', 'payslip-' + payslipItemName(item).replace(/[^a-z0-9]+/gi, '-').toLowerCase() + '.pdf'); });
            }, Promise.resolve());
          },
          printNow:printNow
        });
      });
    }
    function publicBase(){
      return window.location.origin || '';
    }
    function eventPublicLink(row){
      var id = row && row.id ? String(row.id) : '';
      return id ? publicBase() + '/church-life/events/' + encodeURIComponent(id) : '';
    }
    function projectPublicLink(row){
      row = row || {};
      var joinCode = String((row.joinCode || row.join_code || live.church && (live.church.joinCode || live.church.join_code)) || '').trim();
      var slug = String(row && (row.slug || row.id) || '').trim();
      if(!joinCode || !slug) return '';
      var params = new URLSearchParams();
      var fundCode = String(row.fundCode || row.fund_code || '').trim();
      if(fundCode) params.set('fund', fundCode);
      params.set('project', slug);
      params.set('story', '1');
      return publicBase() + '/g/' + encodeURIComponent(joinCode) + '?' + params.toString();
    }
    function projectActionResult(data, message){
      var project = data && data.project ? data.project : data;
      return {
        message:message || 'Project saved.',
        refresh:false,
        project:project || null,
        projectLink:projectPublicLink(project)
      };
    }
    function showProjectLinkResult(form, result){
      if(!form || !result || !result.project) return false;
      var link = String(result.projectLink || projectPublicLink(result.project) || '').trim();
      if(!link) return false;
      var existing = form.querySelector('.project-link-success');
      if(existing) existing.remove();
      var panel = make('div','project-link-success');
      panel.appendChild(make('h4','', 'Project link is ready'));
      panel.appendChild(make('p','', 'Use this link to preview the refreshed public project page or share it with the church.'));
      var url = make('span','project-link-success__url', link);
      url.title = link;
      panel.appendChild(url);
      var actions = make('div','project-link-success__actions');
      var copy = make('button','btn primary','Copy link');
      copy.type = 'button';
      copy.addEventListener('click', function(){
        copyText(link).then(function(){ showToast('Project link copied.'); }).catch(function(err){ showToast(err && err.message ? err.message : 'Could not copy link.'); });
      });
      var open = make('a','btn ghost','Open public page');
      open.href = link;
      open.target = '_blank';
      open.rel = 'noopener noreferrer';
      actions.appendChild(copy);
      actions.appendChild(open);
      panel.appendChild(actions);
      form.appendChild(panel);
      panel.scrollIntoView({ behavior:'smooth', block:'nearest' });
      return true;
    }
    function jobPublicLink(row){
      var slug = String(row && (row.slug || row.id) || '').trim();
      return slug ? publicBase() + '/jobs/' + encodeURIComponent(slug) : '';
    }
    function exportPeopleCsv(rows, filename){
      var header = ['Name','Profile type','Member ID','Phone','Email','Role','Joined'];
      var lines = [header.map(csvEscapeValue).join(',')];
      arrayOf(rows).forEach(function(row){
        lines.push([
          personName(row),
          profileIsVisitor(row) ? 'Visitor' : 'Member',
          row.memberId || row.member_id || '',
          row.phone || row.mobile || '',
          row.email || '',
          row.role || row.profileType || '',
          formatDateOnly(row.createdAt || row.created_at || row.joinedAt)
        ].map(csvEscapeValue).join(','));
      });
      downloadTextFile(filename || ('people-' + isoTodayLocal() + '.csv'), lines.join('\n'), 'text/csv;charset=utf-8');
    }
    function renderInlineActionPage(panel, key, visibleBlocks){
      var panelName = panel.getAttribute('data-panel');
      var details = (sectionPageDetails[panelName] && sectionPageDetails[panelName][key]) || {};
      var action = details.action || '';
      var actions = arrayOf(details.actions);
      var page = ensureSectionPage(panel);
      page.removeAttribute('data-action-page');
      clear(page);
      if(!action && !actions.length && !details.render && visibleBlocks){
        page.hidden = true;
        return;
      }
      page.hidden = false;
      var card = make('div','card');
      var head = make('div','page-head');
      var titleWrap = make('div');
      titleWrap.appendChild(make('h3','', details.title || 'Beta page'));
      titleWrap.appendChild(make('p','', details.detail || 'This section opens as a full page.'));
      head.appendChild(titleWrap);
      card.appendChild(head);
      // an action can say when it applies (e.g. "Start a network" only before there is one)
      var actionList = (action ? [action] : actions).filter(function(name){ var c = betaActionConfig(name); return typeof c.when !== 'function' || c.when(); });
      if(actionList.length){
        var bar = make('div','page-actions');
        actionList.forEach(function(actionName, i){
          var cfg = betaActionConfig(actionName);
          var btn = make('button','btn' + (i===0?' primary':''), cfg.title || 'Action');
          btn.type = 'button';
          btn.addEventListener('click', function(){ openActionPage(actionName, { panel:panel }); });
          bar.appendChild(btn);
        });
        card.appendChild(bar);
      }
      if(details.render){
        details.render(card, key, panelName);
      }
      if(!actionList.length && !details.render){
        card.appendChild(make('p','sub','This page is live-read for the selected admin area.'));
      }
      page.appendChild(card);
      enhanceResponsiveTables(page);
      var search = document.getElementById('portalSearch');
      if(search && search.value) filterCurrentPanel(search.value);
    }
    function showSectionPage(panel, key, options){
      if(!panel) return;
      key = key || 'overview';
      var panelName = panel.getAttribute('data-panel') || '';
      if(!betaSectionAllowed(panelName, key)){
        showToast('This section is not available for your role or plan.');
        return;
      }
      panel.setAttribute('data-active-section', key);
      var blocks = getSectionBlocks(panel);
      var visibleBlocks = 0;
      blocks.forEach(function(block){
        var pages = String(block.getAttribute('data-section-page') || 'overview').split(/\s+/);
        var show = pages.indexOf(key) !== -1;
        block.hidden = !show;
        block.style.display = show ? '' : 'none';
        if(show) visibleBlocks += 1;
      });
      placeSectionPage(panel, ensureSectionPage(panel), visibleBlocks);
      renderInlineActionPage(panel, key, visibleBlocks);
      enhanceResponsiveTables(panel);
      if(!options || !options.silent){ closeDrawer(); betaRememberRoute(panelName, key); }
    }
    // The address bar follows the workspace and section (#giving/transactions) so refresh, a bookmark and the
    // sign-in return land on the same screen. Only the route is kept, never form contents.
    var betaRouteRestored = false;
    function betaRememberRoute(tab, key){
      try{ var next = '#' + tab + (key ? '/' + key : ''); if(window.location.hash !== next) window.history.replaceState(null, '', next); }catch(_err){}
    }
    function betaRestoreRoute(){
      if(betaRouteRestored) return; betaRouteRestored = true;
      var m = /^#([a-z]+)(?:\/([a-z0-9-]+))?$/.exec(window.location.hash || ''); if(!m) return;
      var navBtn = document.querySelector('#nav button[data-tab="' + m[1] + '"]'); if(!navBtn || navBtn.hidden) return;
      if(!navBtn.classList.contains('active')) setActiveTab(m[1], navBtn);
      if(m[2]){
        var panel = document.querySelector('.panel[data-panel="' + m[1] + '"]');
        var btn = panel && Array.prototype.find.call(panel.querySelectorAll('.section-tabs button'), function(b){ return (b.getAttribute('data-section') || sectionKeyFromLabel((b.querySelector('.qa-label') || b).textContent)) === m[2]; });
        if(btn && !btn.hidden) btn.click();
      }
    }
    function refreshActiveSectionPage(){
      var panel = document.querySelector('.panel.active');
      if(!panel) return;
      var activeButton = panel.querySelector('.section-tabs button.active');
      if(activeButton) showSectionPage(panel, activeButton.getAttribute('data-section') || sectionKeyFromLabel(activeButton.textContent), { silent:true });
    }
    function prepareSectionPages(){
      // Admin pills are in the markup (Support carries readiness reviews and support requests).
      var peopleTabs=document.querySelector('.panel[data-panel="people"] .section-tabs');
      if(peopleTabs&&!peopleTabs.querySelector('[data-section="migration"]')){var migration=make('button','','Migration');migration.type='button';migration.setAttribute('data-section','migration');peopleTabs.appendChild(migration);}

      var lifeTabs=document.querySelector('.panel[data-panel="life"] .section-tabs');
      if(lifeTabs && !lifeTabs.querySelector('[data-section="planning"]')){
        [
          ['planning','Service plans','ti-list-check'],
          ['pastor-diary','Pastor diaries','ti-notebook'],
          ['testimonies','Testimonies','ti-microphone'],
          ['availability','Volunteer coordination','ti-users'],
          ['committees','Committees and boards','ti-briefcase'],
          ['facilities','Rooms and equipment','ti-building-warehouse'],
          ['safety','Child safety','ti-shield-check']
        ].forEach(function(item){
          var btn=make('button');
          btn.type='button';
          btn.setAttribute('data-section',item[0]);
          var circle=make('span','ci');
          var icon=make('i','ti '+item[2]);
          icon.setAttribute('aria-hidden','true');
          circle.appendChild(icon);
          btn.appendChild(circle);
          btn.appendChild(make('span','qa-label',item[1]));
          var group=lifeTabs.querySelector('.section-tab-group');
          (group || lifeTabs).appendChild(btn);
        });
      }
      document.querySelectorAll('.section-tabs').forEach(function(tabs){
        tabs.querySelectorAll('button').forEach(function(button){
          var key = button.getAttribute('data-section') || sectionKeyFromLabel(button.textContent);
          button.setAttribute('data-section', key);
          button.setAttribute('aria-pressed', button.classList.contains('active') ? 'true' : 'false');
        });
      });
      Object.keys(sectionBlockMap).forEach(function(panelName){
        var panel = document.querySelector('.panel[data-panel="' + panelName + '"]');
        if(!panel) return;
        var blocks = getSectionBlocks(panel);
        sectionBlockMap[panelName].forEach(function(keys, index){
          if(blocks[index]) blocks[index].setAttribute('data-section-page', keys.join(' '));
        });
        var activeButton = panel.querySelector('.section-tabs button.active') || panel.querySelector('.section-tabs button');
        if(activeButton) showSectionPage(panel, activeButton.getAttribute('data-section'), { silent:true });
      });
    }
    function activePanelName(){
      var panel = document.querySelector('.panel.active');
      return panel ? panel.getAttribute('data-panel') || 'home' : 'home';
    }
    function betaActionConfig(action){
      var guided = betaActionGuide[action];
      if(guided) return guided;
      if(action === 'tableAction'){
        var panelName = activePanelName();
        var panelCopy = betaPanelActions[panelName] || betaPanelActions.home;
        return { title:panelCopy.title, detail:panelCopy.detail, cta:panelCopy.cta, mode:'Live read', modeClass:'live', fields:[
          {label:'View', name:'view', type:'select', options:['Current live row']}
        ] };
      }
      return { title:'Portal action', detail:'This control is read-only until the matching live action is available here.', cta:'Close', mode:'Live read', modeClass:'live', fields:[
        {label:'Status', name:'status', type:'select', options:['Read-only in beta']}
      ] };
    }
    function showToast(message){
      var toast = document.getElementById('portalToast');
      if(!toast) return;
      toast.textContent = message;
      toast.classList.add('show');
      clearTimeout(showToast.t);
      showToast.t = setTimeout(function(){ toast.classList.remove('show'); }, 1800);
    }
    function showActionReceipt(receipt){
      var stack = document.getElementById('actionReceiptStack');
      if(!stack || !receipt) return false;
      var amount = firstNumber([receipt.amount], null);
      var card = make('div','receipt-card');
      var close = make('button','receipt-card__close','×');
      close.type = 'button';
      close.setAttribute('aria-label','Close receipt');
      close.setAttribute('data-receipt-close','true');
      card.appendChild(close);
      card.appendChild(make('h3','', receipt.title || 'Action complete'));
      card.appendChild(make('p','', [
        amount !== null ? formatMoney(amount) : '',
        receipt.fund ? 'to ' + receipt.fund : '',
        receipt.donor ? 'from ' + receipt.donor : '',
        receipt.date ? 'on ' + formatDateOnly(receipt.date) : ''
      ].filter(Boolean).join(' ')));
      if(receipt.reference) card.appendChild(make('p','', 'Reference ' + receipt.reference));
      var actions = make('div','receipt-card__actions');
      var view = make('button','btn primary','View statement');
      view.type = 'button';
      view.setAttribute('data-receipt-view','statement');
      view.setAttribute('data-receipt-search', receipt.search || receipt.donor || receipt.fund || '');
      actions.appendChild(view);
      var another = make('button','btn ghost','Record another');
      another.type = 'button';
      another.setAttribute('data-receipt-action','recordGiving');
      actions.appendChild(another);
      card.appendChild(actions);
      stack.appendChild(card);
      while(stack.children.length > 3) stack.removeChild(stack.firstElementChild);
      clearTimeout(card._receiptTimer);
      // The receipt stays until the admin closes it or records another gift; nothing disappears on a timer.
      return true;
    }
    function handleActionResult(result){
      var message = typeof result === 'string' ? result : result && result.message ? result.message : 'Done.';
      var shouldRefresh = !(result && result.refresh === false);
      if(!(result && result.receipt && showActionReceipt(result.receipt))) showToast(message);
      if(shouldRefresh) loadLiveData();
    }

	    function setActiveTab(tab, button){
	      if(!betaMainPanelAllowed(tab)){
	        showToast('This workspace is not available for your role or plan.');
	        return;
	      }
	      if(!betaConfirmLeave()) return;
	      closeTransientUi();
	      betaRememberRoute(tab, '');
	      document.querySelectorAll('#nav button').forEach(function(x){x.classList.toggle('active',x===button);});
	      // Forms lives under Admin (its pill sits after Church Jobs): the Forms tab stays the active one, Admin lights up.
	      document.querySelectorAll('#nav button[data-tab="admin"]').forEach(function(x){x.classList.toggle('is-parent',tab==='forms');});
	      document.querySelectorAll('.panel').forEach(function(p){p.classList.toggle('active',p.getAttribute('data-panel')===tab);});
      var search = document.getElementById('portalSearch');
      if(search){
        search.value='';
        search.placeholder = tabLabels[tab] || tabLabels.home;
        resetSearchFilters();
        filterCurrentPanel('');
      }
	      safeUiCall((button ? button.textContent.trim() : tab) + ' render', function(){
	        build(tab);
	        refreshActiveSectionPage();
	      });
          loadLiveData({ fresh:false });
	      showToast((button ? button.textContent.trim() : tab) + ' workspace');
	      window.setTimeout(syncAllTabA11y,0);
	    }

    function activateMainNavButton(button){
      if(!button) return;
      var tab = button.getAttribute('data-tab');
      if(!tab) return;
      if(!betaMainPanelAllowed(tab)){
        showToast('This workspace is not available for your role or plan.');
        return;
      }
      setActiveTab(tab, button);
    }

    function activateSectionTabButton(button){
      if(!button) return;
      var tabs = button.closest('.section-tabs');
      var panel = tabs ? tabs.closest('.panel') : null;
      if(!tabs || !panel) return;
      var panelName = panel.getAttribute('data-panel') || '';
      var requestedKey = button.getAttribute('data-section') || sectionKeyFromLabel(button.textContent);
      if(!betaSectionVisible(panelName, requestedKey)){
        showToast('This section is not available for your role or plan.');
        return;
      }
      closeTransientUi();
      tabs.querySelectorAll('button').forEach(function(item){
        var active = item === button;
        item.classList.toggle('active', active);
        item.setAttribute('aria-pressed', active ? 'true' : 'false');
      });
      var label = button.textContent.trim();
      var key = button.getAttribute('data-section') || sectionKeyFromLabel(label);
      if(!button.getAttribute('data-section')) button.setAttribute('data-section', key);
      safeUiCall(label + ' page', function(){
        showSectionPage(panel, key);
      });
      showToast(label + ' page');
      window.setTimeout(syncAllTabA11y,0);
    }

    function setupTabListA11y(list, buttons, panelForButton, prefix){
      if(!list || !buttons || !buttons.length) return;
      list.setAttribute('role','tablist');
      buttons.forEach(function(btn, idx){
        var tabId = btn.id || prefix + '-tab-' + idx;
        btn.id = tabId;
        btn.setAttribute('role','tab');
        var panel = panelForButton ? panelForButton(btn, idx) : null;
        if(panel){
          var panelId = panel.id || prefix + '-panel-' + idx;
          panel.id = panelId;
          panel.setAttribute('role','tabpanel');
          panel.setAttribute('aria-labelledby', tabId);
          btn.setAttribute('aria-controls', panelId);
        }
        btn.addEventListener('click',function(){ window.setTimeout(syncAllTabA11y,0); });
      });
      list.addEventListener('keydown',function(ev){
        var key = ev.key;
        if(['ArrowRight','ArrowDown','ArrowLeft','ArrowUp','Home','End','Enter',' '].indexOf(key) < 0) return;
        var current = buttons.indexOf(document.activeElement);
        if(current < 0) current = buttons.findIndex(function(btn){ return btn.classList.contains('active'); });
        if(current < 0) current = 0;
        var next = current;
        if(key === 'ArrowRight' || key === 'ArrowDown') next = (current + 1) % buttons.length;
        else if(key === 'ArrowLeft' || key === 'ArrowUp') next = (current - 1 + buttons.length) % buttons.length;
        else if(key === 'Home') next = 0;
        else if(key === 'End') next = buttons.length - 1;
        else { buttons[current].click(); window.setTimeout(syncAllTabA11y,0); return; }
        ev.preventDefault();
        buttons[next].focus();
        buttons[next].click();
      });
    }
    function syncAllTabA11y(){
      document.querySelectorAll('[role="tablist"]').forEach(function(list){
        var tabs = Array.prototype.slice.call(list.querySelectorAll('[role="tab"]'));
        tabs.forEach(function(tab){
          var active = tab.classList.contains('active');
          tab.setAttribute('aria-selected', active ? 'true' : 'false');
          tab.setAttribute('tabindex', active ? '0' : '-1');
          var panelId = tab.getAttribute('aria-controls');
          var panel = panelId ? document.getElementById(panelId) : null;
          if(panel){
            panel.setAttribute('tabindex','0');
            var activeController = tabs.find(function(candidate){ return candidate.getAttribute('aria-controls') === panelId && candidate.classList.contains('active'); });
            panel.setAttribute('aria-hidden', activeController ? 'false' : 'true');
            if(activeController) panel.setAttribute('aria-labelledby', activeController.id);
          }
        });
      });
    }
    function setupAllTabA11y(){
      var nav = document.getElementById('nav');
      if(nav){
        var navButtons = Array.prototype.slice.call(nav.querySelectorAll('button[data-tab]'));
        setupTabListA11y(nav, navButtons, function(btn){
          return document.querySelector('.panel[data-panel="' + btn.getAttribute('data-tab') + '"]');
        }, 'admin-main');
      }
      document.querySelectorAll('.section-tabs').forEach(function(tabs, idx){
        var panel = tabs.closest('.panel');
        var buttons = Array.prototype.slice.call(tabs.querySelectorAll('button'));
        setupTabListA11y(tabs, buttons, function(){
          return panel ? ensureSectionPage(panel) : null;
        }, 'admin-section-' + idx);
      });
      syncAllTabA11y();
    }

    function openDrawer(action){
      openActionPage(action);
      return;
      var cfg = betaActionConfig(action);
      currentDrawerAction = action || 'betaAction';
      var drawer = document.getElementById('actionDrawer');
      var backdrop = document.getElementById('drawerBackdrop');
      var form = document.getElementById('drawerForm');
      document.getElementById('drawerTitle').textContent = cfg.title;
      document.getElementById('drawerCopy').textContent = cfg.detail;
      var save = document.getElementById('drawerSave');
      save.textContent = cfg.cta;
      renderDrawerForm(form, cfg.fields || []);
      drawer.classList.add('open');
      backdrop.classList.add('open');
      drawer.setAttribute('aria-hidden','false');
      backdrop.setAttribute('aria-hidden','false');
    }

    function normalizeBetaServiceSchedule(value, useDefault){
      var rows = value;
      if(typeof rows === 'string'){
        try{ rows = JSON.parse(rows); }catch(_error){ rows = []; }
      }
      rows = Array.isArray(rows) ? rows : [];
      var normalized = [];
      var seen = {};
      rows.slice(0, 12).forEach(function(row){
        if(!row || typeof row !== 'object') return;
        var dayOfWeek = Number(row.dayOfWeek);
        var startTime = String(row.startTime || '').trim().slice(0,5);
        if(!Number.isInteger(dayOfWeek) || dayOfWeek < 0 || dayOfWeek > 6 || !/^([01]\d|2[0-3]):[0-5]\d$/.test(startTime)) return;
        var serviceName = String(row.serviceName || 'Main service').trim().slice(0,120) || 'Main service';
        var durationMinutes = Math.max(15, Math.min(360, Math.round(Number(row.durationMinutes) || 120)));
        var key = dayOfWeek + '|' + startTime + '|' + serviceName.toLowerCase();
        if(seen[key]) return;
        seen[key] = true;
        normalized.push({
          serviceName:serviceName,
          dayOfWeek:dayOfWeek,
          startTime:startTime,
          durationMinutes:durationMinutes,
          timezone:String(row.timezone || CHURCH_TIME_ZONE).trim() || CHURCH_TIME_ZONE,
          active:row.active !== false,
          autoCreate:row.autoCreate !== false
        });
      });
      if(!normalized.length && useDefault){
        normalized.push({
          serviceName:'Sunday Main Service',
          dayOfWeek:0,
          startTime:'09:00',
          durationMinutes:120,
          timezone:CHURCH_TIME_ZONE,
          active:true,
          autoCreate:true
        });
      }
      return normalized;
    }

    function renderBetaServiceScheduleField(form){
      var wrapper = make('section','beta-service-schedule');
      var head = make('div','beta-service-schedule__head');
      var copy = make('div');
      copy.appendChild(make('h3','', 'Weekly service times'));
      copy.appendChild(make('p','', 'Add this church’s own services. Automated service records and reminders will use these times.'));
      head.appendChild(copy);
      var addButton = make('button','beta-service-schedule__add','+ Add service');
      addButton.type = 'button';
      head.appendChild(addButton);
      wrapper.appendChild(head);

      var list = make('div','beta-service-schedule__list');
      wrapper.appendChild(list);
      var hidden = make('input');
      hidden.type = 'hidden';
      hidden.name = 'serviceSchedule';
      wrapper.appendChild(hidden);

      var dayOptions = ['Sunday','Monday','Tuesday','Wednesday','Thursday','Friday','Saturday'];
      var durationOptions = [60,90,120,150,180,240];

      function sync(){
        var rows = Array.prototype.map.call(list.querySelectorAll('[data-beta-service-row]'), function(row){
          return {
            serviceName:String(row.querySelector('[data-service-name]').value || '').trim(),
            dayOfWeek:Number(row.querySelector('[data-service-day]').value),
            startTime:String(row.querySelector('[data-service-time]').value || '').trim(),
            durationMinutes:Number(row.querySelector('[data-service-duration]').value || 120),
            timezone:CHURCH_TIME_ZONE,
            active:true,
            autoCreate:true
          };
        });
        hidden.value = JSON.stringify(rows);
        var removeButtons = list.querySelectorAll('.beta-service-schedule__remove');
        Array.prototype.forEach.call(removeButtons, function(button){ button.disabled = removeButtons.length <= 1; });
        addButton.disabled = rows.length >= 12;
      }

      function addRow(service){
        if(list.children.length >= 12) return;
        var row = make('div','beta-service-schedule__row');
        row.setAttribute('data-beta-service-row','');

        var nameLabel = make('label');
        nameLabel.appendChild(document.createTextNode('Service name'));
        var nameInput = make('input');
        nameInput.type = 'text';
        nameInput.maxLength = 120;
        nameInput.required = true;
        nameInput.placeholder = 'Sunday Main Service';
        nameInput.value = service.serviceName || '';
        nameInput.setAttribute('data-service-name','');
        nameLabel.appendChild(nameInput);
        row.appendChild(nameLabel);

        var dayLabel = make('label');
        dayLabel.appendChild(document.createTextNode('Day'));
        var daySelect = make('select');
        daySelect.setAttribute('data-service-day','');
        dayOptions.forEach(function(label, value){
          var option = make('option','',label);
          option.value = String(value);
          if(value === Number(service.dayOfWeek)) option.selected = true;
          daySelect.appendChild(option);
        });
        dayLabel.appendChild(daySelect);
        row.appendChild(dayLabel);

        var timeLabel = make('label');
        timeLabel.appendChild(document.createTextNode('Start time'));
        var timeInput = make('input');
        timeInput.type = 'time';
        timeInput.required = true;
        timeInput.value = service.startTime || '09:00';
        timeInput.setAttribute('data-service-time','');
        timeLabel.appendChild(timeInput);
        row.appendChild(timeLabel);

        var durationLabel = make('label');
        durationLabel.appendChild(document.createTextNode('Duration'));
        var durationSelect = make('select');
        durationSelect.setAttribute('data-service-duration','');
        durationOptions.forEach(function(minutes){
          var option = make('option','', minutes + ' minutes');
          option.value = String(minutes);
          if(minutes === Number(service.durationMinutes || 120)) option.selected = true;
          durationSelect.appendChild(option);
        });
        durationLabel.appendChild(durationSelect);
        row.appendChild(durationLabel);

        var removeButton = make('button','beta-service-schedule__remove','Remove');
        removeButton.type = 'button';
        removeButton.addEventListener('click', function(){
          if(list.children.length <= 1) return;
          row.remove();
          sync();
        });
        row.appendChild(removeButton);
        Array.prototype.forEach.call(row.querySelectorAll('input,select'), function(input){
          input.addEventListener('input', sync);
          input.addEventListener('change', sync);
        });
        list.appendChild(row);
        sync();
      }

      normalizeBetaServiceSchedule(live.church && live.church.serviceSchedule, true).forEach(addRow);
      addButton.addEventListener('click', function(){
        addRow({
          serviceName:'Additional service',
          dayOfWeek:0,
          startTime:'11:00',
          durationMinutes:120
        });
      });
      form.appendChild(wrapper);
    }

    // Ministries a person serves in: the church's volunteer teams as tick-on chips, several at once. Tags typed
    // before the teams existed stay on as chips of their own, so saving never drops them. Saves the same
    // comma list the old text box did.
    function renderMinistryPickerField(form, field){
      var current = String(typeof field.value === 'function' ? field.value() : field.value || '').split(',').map(function(t){ return t.trim(); }).filter(Boolean);
      var systemTags = current.filter(isSystemProfileTag); current = current.filter(function(t){ return !isSystemProfileTag(t); });
      var names = arrayOf(live.ministries).filter(function(row){ return row && row.active !== false && (row.name || row.code); }).map(function(row){ return String(row.name || row.code).trim(); });
      var key = function(t){ return t.toLowerCase(); };
      current.forEach(function(t){ if(!names.some(function(n){ return key(n) === key(t); })) names.push(t); });
      var picked = {}; current.forEach(function(t){ picked[key(t)] = true; });
      var label = make('div'); label.className = 'field field-wide';
      label.appendChild(document.createTextNode((field.label || 'Ministries') + ' '));
      var hidden = make('input'); hidden.type = 'hidden'; hidden.name = field.name || 'ministryTags';
      var list = make('div'); list.className = 'fopts'; list.setAttribute('data-ministry-picker','true');
      function sync(){ hidden.value = systemTags.concat(names.filter(function(n){ return picked[key(n)]; })).join(', '); }
      names.forEach(function(n){
        var chip = make('button','chip' + (picked[key(n)] ? ' on' : ''), n); chip.type = 'button';
        chip.setAttribute('aria-pressed', picked[key(n)] ? 'true' : 'false');
        chip.addEventListener('click', function(){
          picked[key(n)] = !picked[key(n)];
          chip.classList.toggle('on', picked[key(n)]); chip.setAttribute('aria-pressed', picked[key(n)] ? 'true' : 'false');
          sync(); form.setAttribute('data-dirty','1');
        });
        list.appendChild(chip);
      });
      if(!names.length) list.appendChild(make('span','', 'No volunteer teams yet. Add them in Church Life › Volunteers.'));
      sync();
      label.appendChild(list); label.appendChild(hidden);
      form.appendChild(label);
    }

    // Chips for the church's branches; the hidden value is their ids, comma-separated (none = whole church).
    function renderBranchPickerField(form, field){
      var picked = {}; String(typeof field.value === 'function' ? field.value() : field.value || '').split(',').forEach(function(v){ v = v.trim(); if(v) picked[v] = true; });
      var label = make('div'); label.className = 'field field-wide';
      label.appendChild(document.createTextNode((field.label || 'Branches') + ' '));
      var hidden = make('input'); hidden.type = 'hidden'; hidden.name = field.name || 'campusIds';
      var list = make('div'); list.className = 'fopts';
      var note = make('small','', '');
      function sync(){
        var ids = betaBranches().filter(function(b){ return picked[b.id]; }).map(function(b){ return b.id; });
        hidden.value = ids.join(',');
        note.textContent = ids.length ? 'Limited to ' + ids.length + ' branch' + (ids.length === 1 ? '' : 'es') + '.' : 'Nothing picked: the whole church.';
      }
      betaBranches().forEach(function(b){
        var chip = make('button','chip' + (picked[b.id] ? ' on' : ''), b.name + (b.isMain ? ' (main)' : '')); chip.type = 'button';
        chip.setAttribute('aria-pressed', picked[b.id] ? 'true' : 'false');
        chip.addEventListener('click', function(){ picked[b.id] = !picked[b.id]; chip.classList.toggle('on', !!picked[b.id]); chip.setAttribute('aria-pressed', picked[b.id] ? 'true' : 'false'); sync(); form.setAttribute('data-dirty','1'); });
        list.appendChild(chip);
      });
      sync();
      label.appendChild(list); label.appendChild(note); label.appendChild(hidden);
      form.appendChild(label);
    }
    // Branches on money (stage 1): the church's branches come with the branch figures; the Branch field shows only
    // when a church has two or more, and starts on the main branch.
    function betaBranches(){ var fb = live.financeBranches || {}; return arrayOf(fb.branches).filter(function(b){ return b && String(b.status || 'ACTIVE').toUpperCase() === 'ACTIVE'; }); }
    function hasBranches(){ return betaBranches().length >= 2; }
    function branchSelectOptions(){ return betaBranches().map(function(b){ return { label:b.name + (b.isMain ? ' (main)' : ''), value:b.id }; }); }
    function mainBranchId(){ var main = betaBranches().filter(function(b){ return b.isMain; })[0]; return main ? main.id : ''; }
    function branchNameFor(id){ var b = betaBranches().filter(function(x){ return x.id === id; })[0]; return b ? b.name : ''; }
    function branchField(label){ return {label:label || 'Branch', name:'campusId', type:'select', options:branchSelectOptions, value:function(){ return currentBranchFilter() || mainBranchId(); }, when:hasBranches}; }
    // The top-bar branch switcher (stage 2): one branch's figures and lists, remembered in this browser.
    var BRANCH_FILTER_KEY = 'churpay.admin.branchFilter';
    function currentBranchFilter(){
      var id = ''; try{ id = window.localStorage.getItem(BRANCH_FILTER_KEY) || ''; }catch(_err){}
      return id && betaBranches().some(function(b){ return b.id === id; }) ? id : '';
    }
    function setBranchFilter(id){
      try{ if(id) window.localStorage.setItem(BRANCH_FILTER_KEY, id); else window.localStorage.removeItem(BRANCH_FILTER_KEY); }catch(_err){}
      showToast(id ? 'Showing ' + branchNameFor(id) + ' only.' : 'Showing every branch.');
      loadLiveData();
    }
    function branchLimited(){ var fb = live.financeBranches || {}; return Array.isArray(fb.scope) && fb.scope.length > 0; }
    // lists and figures that understand ?campusId= (their totals follow the switcher)
    var BRANCH_AWARE_PATH = /^\/api\/admin\/(dashboard\/transactions\/recent|dashboard\/transactions\/export|dashboard\/totals|expenses(\?|$)|members(\?|$)|church-life\/member-profiles|church-life\/cash-counts(\?|$)|church-life\/services(\?|$)|statements\/|operations\/attendance|operations\/insights|church-life\/followups(\?|$)|church-life\/events(\?|$)|cash-givings(\?|$)|payouts(\?|$)|church-life\/prayer-requests(\?|$)|church-life\/apologies(\?|$))/;
    function withBranchFilter(path){
      var id = currentBranchFilter();
      if(!id || !BRANCH_AWARE_PATH.test(String(path || '')) || /[?&]campusId=/.test(path)) return path;
      return path + (path.indexOf('?') >= 0 ? '&' : '?') + 'campusId=' + encodeURIComponent(id);
    }
    window.betaSignOut = redirectToAdminLogin;
    window.betaBranchHelpers = { list:betaBranches, has:hasBranches, nameFor:branchNameFor, current:currentBranchFilter, set:setBranchFilter, limited:branchLimited };
    // Find a member from the church's own records (founder 2026-10-02: pledges "should allow us to get names and details
    // of members from our data than to write them"). Picking one sets the hidden member id and fills the name, email and
    // phone fields named in field.fills; typing again clears the link, so a visitor or company can still be typed in.
    function renderPersonSearchField(form, field){
      var wrap = make('label'); wrap.className = 'field-wide';
      wrap.appendChild(document.createTextNode(field.label + ' '));
      var hidden = make('input'); hidden.type = 'hidden'; hidden.name = field.name || 'memberId';
      var input = make('input'); input.type = 'search'; input.placeholder = 'Type a name, phone number or member number'; input.autocomplete = 'off';
      var list = make('div'); list.style.cssText = 'display:flex;flex-wrap:wrap;gap:6px;margin-top:8px';
      var note = make('small','', 'Not a member? Leave this empty and type the name below.'); note.style.cssText = 'display:block;margin-top:6px;color:var(--muted)';
      var fills = field.fills || {}; var timer = null; var asked = '';
      var set = function(name, value){ var el = name && form.elements ? form.elements[name] : null; if(el) el.value = value || ''; };
      input.addEventListener('input', function(){
        hidden.value = '';
        var q = input.value.trim();
        window.clearTimeout(timer);
        if(q.length < 2){ list.innerHTML = ''; return; }
        timer = window.setTimeout(function(){
          asked = q;
          apiRequest('/api/admin/church-life/member-profiles?limit=8&search=' + encodeURIComponent(q)).then(function(d){
            if(asked !== q) return;
            var rows = arrayOf(d && d.profiles);
            list.innerHTML = '';
            if(!rows.length){ list.appendChild(make('small','', 'No member found · type the name below')); return; }
            rows.forEach(function(r){
              var b = make('button','chip', [r.fullName || 'Member', r.phone || r.email || r.memberId].filter(Boolean).join(' · '));
              b.type = 'button';
              b.addEventListener('click', function(){
                hidden.value = String(r.memberPk || r.id || '');
                input.value = r.fullName || '';
                set(fills.name, r.fullName); set(fills.email, r.email); set(fills.phone, r.phone);
                list.innerHTML = '';
                note.textContent = 'Linked to ' + (r.fullName || 'this member') + ' · gifts they make to this fund count toward the pledge';
              });
              list.appendChild(b);
            });
          }).catch(function(){ list.innerHTML = ''; });
        }, 250);
      });
      wrap.appendChild(input); wrap.appendChild(list); wrap.appendChild(note);
      form.appendChild(hidden); form.appendChild(wrap);
    }
    function renderDrawerForm(form, fields){
      if(!form) return;
      clear(form);
      form.hidden = false;
      fields.forEach(function(field){
        if(typeof field.when === 'function' && !field.when()) return;
        if(field.type === 'serviceSchedule'){
          renderBetaServiceScheduleField(form);
          return;
        }
        if(field.type === 'projectSetup'){
          renderProjectSetupField(form, field);
          return;
        }
        if(field.type === 'projectImages'){
          renderProjectImagesField(form, field);
          return;
        }
        if(field.type === 'formFields'){
          renderBetaFormFieldsEditor(form, field);
          return;
        }
        if(field.type === 'branchPicker'){
          renderBranchPickerField(form, field);
          return;
        }
        if(field.type === 'personSearch'){
          renderPersonSearchField(form, field);
          return;
        }
        if(field.type === 'ministryPicker'){
          renderMinistryPickerField(form, field);
          return;
        }
        if(field.type === 'categoryPicker'){
          // Was a text box with suggestions: on Edit the browser only suggested categories matching the current
          // one, so no other category could be picked (founder 2026-09-27).
          var wrapLabel = make('label'); wrapLabel.appendChild(document.createTextNode(field.label + ' '));
          var pick = make('select'); pick.name = field.name || 'category'; if(field.required) pick.required = true;
          var custom = make('input'); custom.name = (field.name || 'category') + 'New'; custom.placeholder = 'New category name'; custom.maxLength = 80; custom.style.display = 'none'; custom.style.marginTop = '6px';
          var current = String(typeof field.value === 'function' ? field.value() : field.value || '').trim();
          var fill = function(){
            var keep = pick.value || current; pick.innerHTML = '';
            var list = expenseCategorySuggestions(); if(current && list.map(function(c){ return c.toLowerCase(); }).indexOf(current.toLowerCase()) < 0) list.unshift(current);
            var blank = make('option','', 'Choose a category'); blank.value = ''; pick.appendChild(blank);
            list.forEach(function(c){ var o = make('option','', c); o.value = c; pick.appendChild(o); });
            var add = make('option','', 'New category…'); add.value = '__new'; pick.appendChild(add);
            pick.value = keep || '';
          };
          fill();
          if(!bankInbox().loaded) loadBankInbox().then(fill).catch(function(){});
          pick.addEventListener('change', function(){ var isNew = pick.value === '__new'; custom.style.display = isNew ? '' : 'none'; custom.required = isNew; if(isNew) custom.focus(); });
          wrapLabel.appendChild(pick); wrapLabel.appendChild(custom); form.appendChild(wrapLabel);
          return;
        }
        if(field.type === 'illo'){
          if(!window.ChurpayIllos) return;
          var holder = make('div'); holder.className = 'field-wide';
          holder.innerHTML = window.ChurpayIllos.picker({ name:field.name || 'illo', value:typeof field.value === 'function' ? field.value() : field.value, kind:field.kind, autoFrom:field.autoFrom, extraFrom:field.extraFrom });
          form.appendChild(holder.firstChild);
          window.setTimeout(function(){ var f = form.querySelector('.illo-field'); if(f) window.ChurpayIllos.refresh(f); }, 0);
          return;
        }
        if(field.inputType === 'hidden' || field.type === 'hidden'){
          var hidden = make('input');
          hidden.type = 'hidden';
          hidden.name = field.name || field.label;
          hidden.value = String(typeof field.value === 'function' ? field.value() : field.value || '');
          form.appendChild(hidden);
          return;
        }
        var label = make('label');
        if(field.type === 'textarea' || field.inputType === 'file') label.className = 'field-wide';
        label.appendChild(document.createTextNode(field.label + ' '));
        var input;
        if(field.type === 'select'){
          input = make('select');
          var options = typeof field.options === 'function' ? field.options() : (field.options || []);
          options.forEach(function(option){
            var isObject = option && typeof option === 'object';
            var opt = make('option','', isObject ? option.label : option);
            opt.value = isObject ? option.value : option;
            input.appendChild(opt);
          });
        }else if(field.type === 'textarea'){
          input = make('textarea');
          input.placeholder = field.placeholder || '';
        }else{
          input = make('input');
          input.type = field.inputType || 'text';
          input.placeholder = field.placeholder || '';
          if(field.inputmode) input.inputMode = field.inputmode;
          if(field.accept) input.accept = field.accept;
        }
        input.name = field.name || field.label;
        var suggestions = input.tagName === 'INPUT' ? (typeof field.suggestions === 'function' ? field.suggestions() : field.suggestions) : null;
        if(suggestions && suggestions.length){
          var listId = 'beta-suggest-' + String(field.name || field.label || 'field').replace(/[^a-z0-9]+/gi,'-') + '-' + Math.random().toString(36).slice(2,7);
          var datalist = make('datalist'); datalist.id = listId;
          arrayOf(suggestions).forEach(function(option){ var o = make('option'); o.value = String(option); datalist.appendChild(o); });
          input.setAttribute('list', listId);
          label.appendChild(datalist);
        }
        if(field.required) input.required = true;
        if(typeof field.value !== 'undefined'){
          var nextValue = typeof field.value === 'function' ? field.value() : field.value;
          if(input.type === 'checkbox') input.checked = nextValue === true || String(nextValue) === 'true';
          else input.value = String(nextValue);
        }
        label.appendChild(input);
        // money boxes say what Churpay read as you type, so a comma or a space is never a surprise (2026-10-02)
        if(input.tagName === 'INPUT' && field.inputmode === 'decimal' && !/%|percent|pct|rate|years/i.test(String(field.label || '') + ' ' + String(field.placeholder || '') + ' ' + String(field.name || ''))){
          var readsAs = make('small','money-reads'); readsAs.style.cssText = 'display:block;margin-top:4px;font-size:11.5px;color:var(--muted)';
          var showRead = function(){
            var n = readMoney(input.value);
            readsAs.textContent = String(input.value || '').trim() === '' ? '' : (isFinite(n) ? 'Reads as R ' + n.toLocaleString('en-ZA', { minimumFractionDigits:2, maximumFractionDigits:2 }) : 'Not an amount yet · type it like 1 500,00');
          };
          input.addEventListener('input', showRead); showRead();
          label.appendChild(readsAs);
        }
        form.appendChild(label);
        // a field may fill others when it changes (the household head fills the address)
        if(typeof field.onChange === 'function') input.addEventListener('change', function(){ try{ field.onChange(input.value, form); }catch(_err){} });
      });
    }

    function collectFormPayload(form){
      var payload = {};
      if(form){
        Array.prototype.forEach.call(form.elements, function(field){
          if(!field.name) return;
          if(field.type === 'file'){
            payload[field.name] = field.files && field.files.length ? field.files[0] : null;
          }else if(field.type === 'checkbox'){
            payload[field.name] = field.checked === true;
          }else{
            payload[field.name] = field.value || '';
          }
        });
      }
      return payload;
    }
    function collectDrawerPayload(){
      return collectFormPayload(document.getElementById('drawerForm'));
    }
    document.addEventListener('change', function(ev){
      var sizeSel = ev.target && ev.target.closest ? ev.target.closest('[data-table-size]') : null;
      if(!sizeSel) return;
      try{ window.localStorage.setItem('churpay.beta.pageSize', String(sizeSel.value)); }catch(_err){}
      Object.keys(betaTablePages).forEach(function(k){ betaTablePages[k] = 0; });
      var tx = transactionExplorerState(); tx.limit = Number(sizeSel.value) || 20; if(tx.loaded) loadTransactionExplorer(0);
      refreshActiveSectionPage();
    });
    document.addEventListener('input', function(ev){
      var form = ev.target && ev.target.closest ? ev.target.closest('.section-page-generated[data-action-page="true"] form, .inline-action-card form, #actionDrawer form') : null;
      if(form && !form.hasAttribute('data-inline-search')) form.setAttribute('data-dirty','1');
    });
    document.addEventListener('submit', function(ev){ var f = ev.target; if(f && f.removeAttribute) f.removeAttribute('data-dirty'); }, true);

    function requirePayload(payload, name, label){
      var value = String(payload[name] || '').trim();
      if(!value) throw new Error((label || name) + ' is required.');
      return value;
    }

    function refreshLiveResult(message){
      return { message:message, refresh:true };
    }
    function downloadAuthenticatedText(path, filename, mimeType){
      return fetch(path, {
        headers: live.token ? { Authorization:'Bearer ' + live.token } : {},
        credentials:'same-origin'
      }).then(function(res){
        return res.text().then(function(text){
          var json=parseJsonSafe(text);
          if(!res.ok) throw new Error((json && (json.error || json.message)) || text || ('HTTP ' + res.status));
          var blob = new Blob([text], { type:mimeType || 'text/plain;charset=utf-8' });
          var url = URL.createObjectURL(blob);
          var a = document.createElement('a');
          a.href = url;
          a.download = filename;
          document.body.appendChild(a);
          a.click();
          a.remove();
          URL.revokeObjectURL(url);
          return true;
        });
      });
    }
    function readFileAsDataUrl(file, maxBytes){
      return new Promise(function(resolve, reject){
        if(!file) return reject(new Error('Choose a file first.'));
        if(maxBytes && file.size > maxBytes) return reject(new Error('File is too large.'));
        var reader = new FileReader();
        reader.onerror = function(){ reject(new Error('Could not read the file.')); };
        reader.onload = function(){ resolve(String(reader.result || '')); };
        reader.readAsDataURL(file);
      });
    }
    function formatProjectFileSize(bytes){
      var n = Number(bytes || 0);
      if(n >= 1024 * 1024) return (n / (1024 * 1024)).toFixed(1).replace(/\.0$/, '') + 'MB';
      return Math.max(1, Math.round(n / 1024)) + 'KB';
    }
    function readProjectImageFileDataUrl(file){
      if(!file) return Promise.reject(new Error('Choose a project image first.'));
      if(!/^image\/(png|jpe?g|webp)$/i.test(String(file.type || ''))){
        return Promise.reject(new Error(file.name + ' is not a supported image. Use PNG, JPG, or WebP.'));
      }
      if(file.size > PROJECT_IMAGE_SOURCE_MAX_BYTES){
        return Promise.reject(new Error(file.name + ' is ' + formatProjectFileSize(file.size) + '. Use an image smaller than 2MB or paste a public image URL.'));
      }
      return readFileAsDataUrl(file, PROJECT_IMAGE_SOURCE_MAX_BYTES);
    }
    function loadProjectImageFromDataUrl(dataUrl){
      return new Promise(function(resolve, reject){
        var img = new Image();
        img.onload = function(){ resolve(img); };
        img.onerror = function(){ reject(new Error('Could not prepare that project image.')); };
        img.src = dataUrl;
      });
    }
    function compressProjectImageFile(file){
      return readProjectImageFileDataUrl(file).then(function(source){
        if(source.length <= PROJECT_IMAGE_DATA_URL_MAX_LENGTH) return source;
        return loadProjectImageFromDataUrl(source).then(function(img){
          var canvas = document.createElement('canvas');
          var ctx = canvas.getContext('2d');
          if(!ctx) throw new Error('Could not optimize that image in this browser.');
          var width = img.naturalWidth || img.width || 1;
          var height = img.naturalHeight || img.height || 1;
          var longest = Math.max(width, height);
          var sizes = [1600, 1280, 960, 720];
          var qualities = [0.82, 0.74, 0.66, 0.58];
          var best = source;
          for(var s=0;s<sizes.length;s+=1){
            var maxSide = sizes[s];
            var ratio = longest > maxSide ? maxSide / longest : 1;
            canvas.width = Math.max(1, Math.round(width * ratio));
            canvas.height = Math.max(1, Math.round(height * ratio));
            ctx.clearRect(0,0,canvas.width,canvas.height);
            ctx.drawImage(img,0,0,canvas.width,canvas.height);
            for(var q=0;q<qualities.length;q+=1){
              var next = canvas.toDataURL('image/jpeg', qualities[q]);
              if(!best || next.length < best.length) best = next;
              if(next.length <= PROJECT_IMAGE_DATA_URL_MAX_LENGTH) return next;
            }
          }
          if(best && best.length <= PROJECT_IMAGE_DATA_URL_MAX_LENGTH) return best;
          throw new Error(file.name + ' could not be optimized enough. Use a smaller image or paste a public image URL.');
        });
      });
    }
    function projectImagePayloadLength(urls){
      var list = Array.isArray(urls) ? urls : normalizeProjectImageUrls(urls);
      return list.reduce(function(total, item){ return total + String(item || '').length; }, 0);
    }
    function assertProjectImagePayloadFits(urls){
      if(projectImagePayloadLength(urls) > PROJECT_IMAGE_TOTAL_DATA_URL_MAX_LENGTH){
        throw new Error('Those project pictures are too large together. Remove one image or use public image URLs.');
      }
    }
    function normalizeProjectImageUrls(urls){
      var seen = {};
      // Split on newlines first; a data: URI carries a comma after "base64" and must stay whole.
      return (Array.isArray(urls) ? urls.join('\n') : String(urls || ''))
        .split(/\r?\n/)
        .reduce(function(list, line){ line = String(line || '').trim(); if(!line) return list; return list.concat(/^data:/i.test(line) ? [line] : line.split(',')); }, [])
        .map(function(item){ return String(item || '').trim(); })
        .filter(function(item){
          if(!item || seen[item]) return false;
          seen[item] = true;
          return true;
        })
        .slice(0, PROJECT_IMAGE_MAX_COUNT);
    }
    function getProjectImageWidgetUrls(wrapper){
      var hidden = wrapper && wrapper.querySelector('input[data-project-images]');
      return normalizeProjectImageUrls(hidden ? hidden.value : '');
    }
    function setProjectImageWidgetUrls(wrapper, urls){
      if(!wrapper) return;
      var next = normalizeProjectImageUrls(urls);
      assertProjectImagePayloadFits(next);
      var hidden = wrapper.querySelector('input[data-project-images]');
      var count = wrapper.querySelector('[data-project-image-count]');
      var textarea = wrapper.querySelector('[data-project-image-url-textarea]');
      if(hidden) hidden.value = next.join('\n');
      if(count) count.textContent = next.length + '/' + PROJECT_IMAGE_MAX_COUNT;
      if(textarea) textarea.value = next.filter(function(url){ return url.indexOf('data:image/') !== 0; }).join('\n');
      renderProjectImageWidgetPreview(wrapper, next);
    }
    function renderProjectImageWidgetPreview(wrapper, urls){
      var grid = wrapper && wrapper.querySelector('[data-project-image-preview]');
      if(!grid) return;
      var list = normalizeProjectImageUrls(urls);
      clear(grid);
      list.forEach(function(url, idx){
        var tile = make('div','project-image-preview-tile');
        var img = make('img');
        img.src = url;
        img.alt = idx === 0 ? 'Project cover preview' : 'Project image preview';
        tile.appendChild(img);
        if(idx === 0) tile.appendChild(make('b','', 'Cover'));
        var remove = make('button','', 'x');
        remove.type = 'button';
        remove.setAttribute('aria-label', 'Remove project image');
        remove.addEventListener('click', function(){
          var current = getProjectImageWidgetUrls(wrapper);
          current.splice(idx, 1);
          setProjectImageWidgetUrls(wrapper, current);
        });
        tile.appendChild(remove);
        grid.appendChild(tile);
      });
    }
    function renderProjectImagesField(form, field){
      var wrapper = make('div','project-image-uploader field-wide');
      var initial = typeof field.value === 'function' ? field.value() : field.value;
      var top = make('div','project-image-uploader__top');
      top.appendChild(make('b','', field.label || 'Project pictures'));
      var count = make('span','', '0/' + PROJECT_IMAGE_MAX_COUNT);
      count.setAttribute('data-project-image-count','true');
      top.appendChild(count);
      wrapper.appendChild(top);

      var hidden = make('input');
      hidden.type = 'hidden';
      hidden.name = field.name || 'imageUrls';
      hidden.setAttribute('data-project-images','true');
      wrapper.appendChild(hidden);

      var file = make('input');
      file.type = 'file';
      file.accept = 'image/png,image/jpeg,image/webp';
      file.multiple = true;
      wrapper.appendChild(file);

      var help = make('p','project-image-help', 'Add up to 6 PNG, JPG, or WebP images. Churpay optimizes uploads before publishing.');
      wrapper.appendChild(help);

      var grid = make('div','project-image-preview-grid');
      grid.setAttribute('data-project-image-preview','true');
      wrapper.appendChild(grid);

      var details = make('details','project-image-url-details');
      details.appendChild(make('summary','', 'Add image by URL'));
      var textarea = make('textarea');
      textarea.placeholder = 'https://example.com/project-photo.jpg';
      textarea.setAttribute('data-project-image-url-textarea','true');
      details.appendChild(textarea);
      wrapper.appendChild(details);

      textarea.addEventListener('input', function(){
        var dataUrls = getProjectImageWidgetUrls(wrapper).filter(function(url){ return url.indexOf('data:image/') === 0; });
        try{
          setProjectImageWidgetUrls(wrapper, dataUrls.concat(splitImageUrlText(textarea.value)));
          help.textContent = 'Image URLs will be saved with this project.';
        }catch(err){
          help.textContent = err.message || 'Those image URLs could not be saved.';
        }
      });
      file.addEventListener('change', function(){
        var files = Array.prototype.slice.call(file.files || []);
        var current = getProjectImageWidgetUrls(wrapper);
        var room = PROJECT_IMAGE_MAX_COUNT - current.length;
        if(files.length > room) files = files.slice(0, Math.max(0, room));
        if(!files.length){
          help.textContent = 'You can save up to 6 project pictures. Remove one before adding another.';
          file.value = '';
          return;
        }
        help.textContent = 'Preparing ' + files.length + ' image' + (files.length === 1 ? '' : 's') + '...';
        files.reduce(function(chain, nextFile){
          return chain.then(function(){
            return compressProjectImageFile(nextFile).then(function(dataUrl){
              var next = current.concat([dataUrl]);
              assertProjectImagePayloadFits(next);
              current = next;
              setProjectImageWidgetUrls(wrapper, current);
            });
          });
        }, Promise.resolve()).then(function(){
          help.textContent = 'Pictures ready. The first image is used as the cover.';
          showToast('Project pictures ready.');
        }).catch(function(err){
          help.textContent = err.message || 'Could not prepare that image.';
        }).then(function(){
          file.value = '';
        });
      });

      form.appendChild(wrapper);
      setProjectImageWidgetUrls(wrapper, initial || '');
    }
    function projectSetupInitials(name){
      var words = String(name || 'Church').trim().split(/\s+/).filter(Boolean);
      return (words[0] && words[0][0] || 'C') + (words[1] && words[1][0] || '');
    }
    function projectSetupMoneyInput(value){
      var n = Math.round(parseMoneyInput(value)); // was digits only: "2 500 000,00" read as R250 000 000
      return isFinite(n) && n > 0 ? n.toLocaleString('en-ZA').replace(/,/g, ' ') : '';
    }
    function projectSetupMoneyLabel(value){
      var n = Number(value || 0);
      return 'R ' + Math.max(0, n || 0).toLocaleString('en-ZA').replace(/,/g, ' ');
    }
    function projectSetupDaysLeft(value){
      if(!value) return '';
      var date = new Date(value);
      if(String(date) === 'Invalid Date') return '';
      var today = new Date();
      today.setHours(0,0,0,0);
      date.setHours(0,0,0,0);
      var days = Math.ceil((date - today) / 86400000);
      return days > 0 ? days + ' days left' : '';
    }
    function projectSetupInput(labelText, name, options){
      options = options || {};
      var label = make('label');
      label.appendChild(document.createTextNode(labelText));
      var input;
      if(options.type === 'textarea'){
        input = make('textarea');
        input.rows = options.rows || 2;
      }else if(options.type === 'select'){
        input = make('select');
        arrayOf(typeof options.options === 'function' ? options.options() : options.options).forEach(function(option){
          var isObject = option && typeof option === 'object';
          var opt = make('option','', isObject ? option.label : option);
          opt.value = isObject ? option.value : option;
          input.appendChild(opt);
        });
        if(!options.value && !Array.prototype.some.call(input.options, function(o){ return o.value === ''; })){
          var pick = make('option','', options.placeholder || (labelText ? 'Choose a ' + String(labelText).toLowerCase() : 'Choose one'));
          pick.value = '';
          input.insertBefore(pick, input.firstChild);
        }
      }else{
        input = make('input');
        input.type = options.inputType || 'text';
      }
      input.name = name;
      if(options.placeholder) input.placeholder = options.placeholder;
      if(options.maxLength) input.maxLength = options.maxLength;
      if(options.required) input.required = true;
      if(options.value != null) input.value = String(options.value);
      label.appendChild(input);
      return { label:label, input:input };
    }
    function renderProjectSetupField(form, field){
      var values = (field && field.value && typeof field.value === 'object') ? field.value : {};
      var wrapper = make('div','project-setup');
      var images = normalizeProjectImageUrls(values.imageUrls || '');
      var churchName = live.church && live.church.name || 'Your church';

      var main = make('div','project-setup__main');
      var media = make('section','project-setup__panel');
      media.appendChild(make('p','project-setup__title','Photos'));
      media.appendChild(make('p','project-setup__copy','The first photo is your cover. It is what members see when the project is shared.'));
      var drop = make('div','project-setup-drop');
      drop.tabIndex = 0;
      drop.innerHTML = '<i class="ti ti-photo-up" aria-hidden="true"></i><b>Drag photos here, or browse</b><span>Up to 6 photos · PNG, JPG, or WebP · optimized before publishing</span>';
      var gallery = make('div','project-setup-gallery');
      var file = make('input');
      file.type = 'file';
      file.accept = 'image/png,image/jpeg,image/webp';
      file.multiple = true;
      file.hidden = true;
      var hiddenImages = make('input');
      hiddenImages.type = 'hidden';
      hiddenImages.name = 'imageUrls';
      var mediaFoot = make('div','project-setup-media-foot');
      var mediaCount = make('span','', 'No photos yet');
      var urlToggle = make('button','', 'Add from a link instead');
      urlToggle.type = 'button';
      mediaFoot.appendChild(mediaCount);
      mediaFoot.appendChild(urlToggle);
      var urlRow = make('div','project-setup-url');
      var urlInput = make('input');
      urlInput.type = 'url';
      urlInput.placeholder = 'https://example.com/project-photo.jpg';
      var urlAdd = make('button','btn ghost','Add');
      urlAdd.type = 'button';
      urlRow.appendChild(urlInput);
      urlRow.appendChild(urlAdd);
      media.appendChild(drop);
      media.appendChild(gallery);
      media.appendChild(file);
      media.appendChild(hiddenImages);
      media.appendChild(mediaFoot);
      media.appendChild(urlRow);
      main.appendChild(media);

      var details = make('section','project-setup__panel project-setup__details');
      details.appendChild(make('p','project-setup__title','Details'));
      details.appendChild(make('p','project-setup__copy','Keep the title short and the summary specific enough to fit the project card.'));
      var titleField = projectSetupInput('Project title', 'title', { placeholder:'New auditorium chairs', maxLength:60, required:true, value:values.title || '' });
      titleField.input.className = 'project-setup-title-input';
      details.appendChild(titleField.label);
      var rowOne = make('div','project-setup__row');
      var fundField = projectSetupInput('Fund', 'fundId', { type:'select', options:fundSelectOptions, required:true, value:values.fundId || '' });
      var amountWrap = make('div');
      var amountLabel = make('label');
      amountLabel.appendChild(document.createTextNode('Target amount'));
      var amountBox = make('div','project-setup__amount');
      amountBox.appendChild(make('span','', 'R'));
      var amountInput = make('input');
      amountInput.name = 'targetAmount';
      amountInput.inputMode = 'numeric';
      amountInput.placeholder = '50 000';
      amountInput.value = projectSetupMoneyInput(values.targetAmount || '');
      amountBox.appendChild(amountInput);
      amountLabel.appendChild(amountBox);
      var chips = make('div','project-setup__chips');
      [
        ['25000','R25k'],
        ['50000','R50k'],
        ['100000','R100k'],
        ['250000','R250k']
      ].forEach(function(pair){
        var chip = make('button','', pair[1]);
        chip.type = 'button';
        chip.setAttribute('data-project-amount-chip', pair[0]);
        chips.appendChild(chip);
      });
      amountWrap.appendChild(amountLabel);
      amountWrap.appendChild(chips);
      rowOne.appendChild(fundField.label);
      rowOne.appendChild(amountWrap);
      details.appendChild(rowOne);

      var rowTwo = make('div','project-setup__row');
      var dateField = projectSetupInput('Target date', 'endsAt', { inputType:'date', value:values.endsAt || '' });
      dateField.label.appendChild(make('div','project-setup__hint','Adds a days-left countdown members respond to.'));
      var visWrap = make('div');
      var visLabel = make('label');
      visLabel.appendChild(document.createTextNode('Who can see it'));
      var visibilityInput = make('input');
      visibilityInput.type = 'hidden';
      visibilityInput.name = 'visibility';
      visibilityInput.value = String(values.visibility || 'PUBLIC').toUpperCase() === 'CHURCH' ? 'CHURCH' : 'PUBLIC';
      var seg = make('div','project-setup-segment');
      var publicBtn = make('button','', 'Public');
      publicBtn.type = 'button';
      publicBtn.setAttribute('data-project-visibility','PUBLIC');
      var churchBtn = make('button','', 'Members only');
      churchBtn.type = 'button';
      churchBtn.setAttribute('data-project-visibility','CHURCH');
      seg.appendChild(publicBtn);
      seg.appendChild(churchBtn);
      var visHelp = make('div','project-setup__hint');
      visLabel.appendChild(seg);
      visWrap.appendChild(visLabel);
      visWrap.appendChild(visibilityInput);
      visWrap.appendChild(visHelp);
      rowTwo.appendChild(dateField.label);
      rowTwo.appendChild(visWrap);
      details.appendChild(rowTwo);

      var summaryField = projectSetupInput('Short summary', 'summary', { type:'textarea', rows:2, placeholder:'One or two sentences members will see on the project card.', maxLength:140, required:true, value:values.summary || '' });
      var summaryCount = make('span','project-setup__count','0 / 140');
      summaryField.label.firstChild.textContent = 'Short summary ';
      summaryField.label.insertBefore(summaryCount, summaryField.input);
      details.appendChild(summaryField.label);
      var storyField = projectSetupInput('The full story', 'story', { type:'textarea', rows:5, placeholder:'Why this project matters, the timeline, and what support unlocks.', value:values.story || '' });
      details.appendChild(storyField.label);
      main.appendChild(details);

      var side = make('aside','project-setup__side');
      var sideTitle = make('p','project-setup__title','How members will see it');
      side.appendChild(sideTitle);
      var preview = make('div','project-setup-preview');
      var hero = make('div','project-setup-preview__hero','Your cover photo appears here');
      var heroCount = make('span','project-setup-preview__count');
      hero.appendChild(heroCount);
      var body = make('div','project-setup-preview__body');
      var church = make('div','project-setup-preview__church');
      church.appendChild(make('span','project-setup-preview__avatar', projectSetupInitials(churchName).toUpperCase()));
      church.appendChild(make('span','', churchName));
      var previewTitle = make('h4','', 'New auditorium chairs');
      var previewSummary = make('div','project-setup-preview__summary','One or two sentences members will see on the project card.');
      var bar = make('div','project-setup-preview__bar');
      bar.appendChild(make('i'));
      var meta = make('div','project-setup-preview__meta');
      var targetLabel = make('span');
      var days = make('span','project-setup-preview__days');
      meta.appendChild(targetLabel);
      meta.appendChild(days);
      body.appendChild(church);
      body.appendChild(previewTitle);
      body.appendChild(previewSummary);
      body.appendChild(bar);
      body.appendChild(meta);
      body.appendChild(make('div','project-setup-preview__give','Give to this project'));
      preview.appendChild(hero);
      preview.appendChild(body);
      side.appendChild(preview);
      var ready = make('div','project-setup-ready');
      ready.appendChild(make('b','', 'Ready to publish?'));
      [
        ['photo','ti-photo','Add at least one photo'],
        ['title','ti-abc','Give it a title'],
        ['amount','ti-target-arrow','Set a target amount'],
        ['summary','ti-align-left','Write a short summary']
      ].forEach(function(item){
        var row = make('div','project-setup-ready__item');
        row.setAttribute('data-project-check', item[0]);
        var dot = make('span','project-setup-ready__dot');
        dot.innerHTML = '<i class="ti ' + item[1] + '" aria-hidden="true"></i>';
        row.appendChild(dot);
        row.appendChild(document.createTextNode(item[2]));
        ready.appendChild(row);
      });
      side.appendChild(ready);
      wrapper.appendChild(main);
      wrapper.appendChild(side);
      form.appendChild(wrapper);

      function syncVisibility(){
        var isChurch = visibilityInput.value === 'CHURCH';
        publicBtn.classList.toggle('on', !isChurch);
        churchBtn.classList.toggle('on', isChurch);
        visHelp.textContent = isChurch ? 'Only signed-in members of your church can see it.' : 'Anyone with the link can view and give.';
      }
      function syncAmountChips(){
        var amount = String(amountInput.value || '').replace(/[^\d]/g, '');
        Array.prototype.forEach.call(chips.querySelectorAll('[data-project-amount-chip]'), function(chip){
          chip.classList.toggle('on', chip.getAttribute('data-project-amount-chip') === amount);
        });
      }
      function renderImages(){
        images = normalizeProjectImageUrls(images);
        hiddenImages.value = images.join('\n');
        clear(gallery);
        gallery.classList.toggle('has', !!images.length);
        drop.style.display = images.length ? 'none' : 'flex';
        images.forEach(function(url, index){
          var tile = make('div','project-setup-tile' + (index === images.length - 1 && url.indexOf('data:image/') === 0 ? ' is-optimising' : ''));
          var img = make('img');
          img.src = url;
          img.alt = index === 0 ? 'Project cover photo' : 'Project photo ' + (index + 1);
          tile.appendChild(img);
          if(index === 0) tile.appendChild(make('span','project-setup-cover','Cover'));
          var remove = make('button','project-setup-remove','x');
          remove.type = 'button';
          remove.setAttribute('data-project-remove-image', String(index));
          tile.appendChild(remove);
          if(index > 0){
            var cover = make('button','project-setup-make-cover','Make cover');
            cover.type = 'button';
            cover.setAttribute('data-project-cover-image', String(index));
            tile.appendChild(cover);
          }
          gallery.appendChild(tile);
        });
        if(images.length && images.length < PROJECT_IMAGE_MAX_COUNT){
          var add = make('button','project-setup-add');
          add.type = 'button';
          add.innerHTML = '<i class="ti ti-plus" aria-hidden="true"></i>Add photo';
          add.addEventListener('click', function(){ file.click(); });
          gallery.appendChild(add);
        }
        mediaCount.textContent = images.length ? images.length + ' of 6 photos' : 'No photos yet';
        syncPreview();
        if(images.length){
          window.setTimeout(function(){
            Array.prototype.forEach.call(gallery.querySelectorAll('.is-optimising'), function(tile){ tile.classList.remove('is-optimising'); });
          }, 700);
        }
      }
      function addImageUrls(nextUrls){
        var next = normalizeProjectImageUrls(images.concat(nextUrls));
        assertProjectImagePayloadFits(next);
        images = next;
        renderImages();
      }
      function addFiles(files){
        var list = Array.prototype.slice.call(files || []).filter(function(file){ return file instanceof File; });
        var room = PROJECT_IMAGE_MAX_COUNT - images.length;
        list = list.slice(0, Math.max(0, room));
        if(!list.length){
          showToast('Remove a photo before adding another.');
          return;
        }
        list.reduce(function(chain, nextFile){
          return chain.then(function(){
            return compressProjectImageFile(nextFile).then(function(dataUrl){
              addImageUrls([dataUrl]);
            });
          });
        }, Promise.resolve()).catch(function(err){
          showToast(err && err.message ? err.message : 'Could not prepare that photo.');
        }).then(function(){ file.value = ''; });
      }
      function setCheck(name, ok){
        var item = ready.querySelector('[data-project-check="' + name + '"]');
        if(!item) return;
        item.classList.toggle('ok', !!ok);
        var dot = item.querySelector('.project-setup-ready__dot');
        if(dot) dot.innerHTML = ok ? '<i class="ti ti-check" aria-hidden="true"></i>' : '<i class="ti ti-circle" aria-hidden="true"></i>';
      }
      function syncPreview(){
        var title = String(titleField.input.value || '').trim();
        var summary = String(summaryField.input.value || '').trim();
        var amount = parseMoneyInput(amountInput.value);
        previewTitle.textContent = title || 'New auditorium chairs';
        previewSummary.textContent = summary || 'One or two sentences members will see on the project card.';
        summaryCount.textContent = summaryField.input.value.length + ' / 140';
        targetLabel.innerHTML = '<b>R 0</b>&nbsp;raised of <b>' + projectSetupMoneyLabel(amount || 50000) + '</b>';
        days.textContent = projectSetupDaysLeft(dateField.input.value);
        Array.prototype.slice.call(hero.querySelectorAll('img')).forEach(function(img){ img.remove(); });
        if(images.length){
          var coverImg = make('img');
          coverImg.src = images[0];
          coverImg.alt = '';
          hero.insertBefore(coverImg, hero.firstChild);
          heroCount.style.display = images.length > 1 ? 'block' : 'none';
          heroCount.textContent = '1 / ' + images.length;
        }else{
          heroCount.style.display = 'none';
        }
        setCheck('photo', images.length > 0);
        setCheck('title', !!title);
        setCheck('amount', amount > 0);
        setCheck('summary', !!summary);
        var readyToPublish = images.length > 0 && !!title && amount > 0 && !!summary;
        window.setTimeout(function(){
          var submit = form.querySelector('button[type="submit"]');
          if(submit) submit.disabled = !readyToPublish;
        }, 0);
      }

      drop.addEventListener('click', function(){ file.click(); });
      drop.addEventListener('keydown', function(ev){ if(ev.key === 'Enter' || ev.key === ' '){ ev.preventDefault(); file.click(); } });
      ['dragover','dragenter'].forEach(function(type){
        drop.addEventListener(type, function(ev){ ev.preventDefault(); drop.classList.add('dragover'); });
      });
      ['dragleave','drop'].forEach(function(type){
        drop.addEventListener(type, function(ev){ ev.preventDefault(); drop.classList.remove('dragover'); });
      });
      drop.addEventListener('drop', function(ev){ if(ev.dataTransfer) addFiles(ev.dataTransfer.files); });
      wrapper.addEventListener('paste', function(ev){ if(ev.clipboardData && ev.clipboardData.files && ev.clipboardData.files.length) addFiles(ev.clipboardData.files); });
      file.addEventListener('change', function(){ addFiles(file.files); });
      gallery.addEventListener('click', function(ev){
        var remove = ev.target.closest('[data-project-remove-image]');
        var cover = ev.target.closest('[data-project-cover-image]');
        if(remove){
          images.splice(Number(remove.getAttribute('data-project-remove-image')), 1);
          renderImages();
        }else if(cover){
          var index = Number(cover.getAttribute('data-project-cover-image'));
          if(index > 0 && index < images.length){
            images.unshift(images.splice(index, 1)[0]);
            renderImages();
          }
        }
      });
      urlToggle.addEventListener('click', function(){ urlRow.classList.toggle('open'); });
      urlAdd.addEventListener('click', function(){
        var value = String(urlInput.value || '').trim();
        if(value){
          addImageUrls([value]);
          urlInput.value = '';
          urlRow.classList.remove('open');
        }
      });
      chips.addEventListener('click', function(ev){
        var chip = ev.target.closest('[data-project-amount-chip]');
        if(!chip) return;
        amountInput.value = projectSetupMoneyInput(chip.getAttribute('data-project-amount-chip'));
        syncAmountChips();
        syncPreview();
      });
      amountInput.addEventListener('input', function(){
        amountInput.value = projectSetupMoneyInput(amountInput.value);
        syncAmountChips();
        syncPreview();
      });
      [titleField.input, fundField.input, dateField.input, summaryField.input, storyField.input].forEach(function(input){
        input.addEventListener('input', syncPreview);
        input.addEventListener('change', syncPreview);
      });
      seg.addEventListener('click', function(ev){
        var button = ev.target.closest('[data-project-visibility]');
        if(!button) return;
        visibilityInput.value = button.getAttribute('data-project-visibility');
        syncVisibility();
      });
      syncVisibility();
      syncAmountChips();
      renderImages();
    }
    function readFileAsText(file, maxBytes){
      return new Promise(function(resolve, reject){
        if(!file) return reject(new Error('Choose a file first.'));
        if(maxBytes && file.size > maxBytes) return reject(new Error('File is too large.'));
        var reader = new FileReader();
        reader.onerror = function(){ reject(new Error('Could not read the statement file.')); };
        reader.onload = function(){ resolve(String(reader.result || '')); };
        reader.readAsText(file);
      });
    }
    function parseCsvLine(line, delimiter){
      delimiter = delimiter || ',';
      var cells = [];
      var current = '';
      var inQuotes = false;
      for(var i=0;i<String(line || '').length;i+=1){
        var ch = line[i];
        var next = line[i + 1];
        if(ch === '"'){
          if(inQuotes && next === '"'){
            current += '"';
            i += 1;
            continue;
          }
          inQuotes = !inQuotes;
          continue;
        }
        if(ch === delimiter && !inQuotes){
          cells.push(current);
          current = '';
          continue;
        }
        current += ch;
      }
      cells.push(current);
      return cells.map(function(cell){ return String(cell || '').trim(); });
    }
    function normalizeStatementHeader(value){
      return String(value || '').trim().toLowerCase().replace(/[^a-z0-9]+/g,' ').trim();
    }
    var STATEMENT_HEADER_ALIASES = {
      date:['date','transaction date','trans date','txn date','posted date','posting date','post date','value date','effective date','entry date','processed date','booking date'],
      description:['description','details','detail','narration','narrative','transaction details','transaction description','statement description','memo','remarks','particulars','beneficiary','merchant','type'],
      reference:['reference','ref','transaction reference','transaction ref','reference number','ref number','transaction id','payment id','id','cheque number','our reference','your reference'],
      debit:['debit','debits','withdrawal','withdrawals','money out','paid out','payment','payments','outflow','debit amount','withdrawal amount','charges','fee','fees'],
      credit:['credit','credits','deposit','deposits','money in','paid in','receipt','receipts','inflow','credit amount','deposit amount'],
      amount:['amount','transaction amount','value','net amount','movement','signed amount','amt'],
      direction:['type','transaction type','entry type','dr cr','debit credit','debit or credit','sign','indicator','direction']
    };
    var STATEMENT_BALANCE_HEADERS = ['balance','running balance','available balance','closing balance','ledger balance'];
    function statementHeaderMatches(header, aliases){
      return aliases.map(normalizeStatementHeader).filter(Boolean).some(function(alias){
        return header === alias || header.indexOf(alias) >= 0;
      });
    }
    function findStatementColumnIndex(headers, aliases, options){
      options = options || {};
      var excludes = arrayOf(options.exclude).map(normalizeStatementHeader).filter(Boolean);
      return headers.findIndex(function(header){
        if(!header) return false;
        if(excludes.some(function(label){ return header === label || header.indexOf(label) >= 0; })) return false;
        return statementHeaderMatches(header, aliases);
      });
    }
    function detectCsvDelimiter(line){
      return [',',';','\t','|'].map(function(delimiter){
        return { delimiter:delimiter, count:parseCsvLine(line, delimiter).length };
      }).sort(function(a,b){ return b.count - a.count; })[0].delimiter || ',';
    }
    function findStatementHeaderRow(lines){
      var maxRows = Math.min(lines.length, 30);
      var best = null;
      for(var i=0;i<maxRows;i+=1){
        var delimiter = detectCsvDelimiter(lines[i]);
        var headers = parseCsvLine(lines[i], delimiter).map(normalizeStatementHeader);
        var dateIdx = findStatementColumnIndex(headers, STATEMENT_HEADER_ALIASES.date);
        var debitIdx = findStatementColumnIndex(headers, STATEMENT_HEADER_ALIASES.debit, { exclude:STATEMENT_BALANCE_HEADERS });
        var creditIdx = findStatementColumnIndex(headers, STATEMENT_HEADER_ALIASES.credit, { exclude:STATEMENT_BALANCE_HEADERS });
        var amountIdx = findStatementColumnIndex(headers, STATEMENT_HEADER_ALIASES.amount, { exclude:STATEMENT_BALANCE_HEADERS });
        var descriptionIdx = findStatementColumnIndex(headers, STATEMENT_HEADER_ALIASES.description);
        var referenceIdx = findStatementColumnIndex(headers, STATEMENT_HEADER_ALIASES.reference);
        var score = 0;
        if(dateIdx >= 0) score += 4;
        if(debitIdx >= 0 || creditIdx >= 0 || amountIdx >= 0) score += 4;
        if(debitIdx >= 0 && creditIdx >= 0) score += 2;
        if(descriptionIdx >= 0) score += 1;
        if(referenceIdx >= 0) score += 1;
        if(headers.length > 2) score += 1;
        if(!best || score > best.score) best = { index:i, delimiter:delimiter, headers:headers, score:score };
      }
      return best && best.score >= 8 ? best : null;
    }
    function parseStatementDate(value){
      var raw = String(value || '').trim();
      var match;
      if(!raw) return '';
      if(/^\d{4}-\d{2}-\d{2}$/.test(raw)) return raw;
      match = raw.match(/^(\d{1,2})[\/-](\d{1,2})[\/-](\d{4})$/);
      if(match) return match[3] + '-' + String(match[2]).padStart(2,'0') + '-' + String(match[1]).padStart(2,'0');
      match = raw.match(/^(\d{4})[\/-](\d{1,2})[\/-](\d{1,2})$/);
      if(match) return match[1] + '-' + String(match[2]).padStart(2,'0') + '-' + String(match[3]).padStart(2,'0');
      var parsed = new Date(raw);
      return Number.isNaN(parsed.getTime()) ? '' : parsed.toISOString().slice(0,10);
    }
    function parseStatementAmount(value){
      var raw = String(value || '').trim();
      if(!raw) return 0;
      var negative = /^\(.*\)$/.test(raw) || raw.indexOf('-') >= 0 || /\bdr\b/i.test(raw);
      var sanitized = raw.replace(/[()]/g,'').replace(/[^\d.,-]/g,'');
      if(sanitized.indexOf(',') >= 0 && sanitized.indexOf('.') < 0){
        var parts = sanitized.split(',');
        var last = parts[parts.length - 1] || '';
        sanitized = last.length === 2 ? parts.slice(0, -1).join('') + '.' + last : parts.join('');
      }else{
        sanitized = sanitized.replace(/,/g,'');
      }
      var n = Number(sanitized);
      if(!isFinite(n)) return 0;
      return negative ? -Math.abs(n) : n;
    }
    function resolveStatementDirection(){
      var raw = Array.prototype.slice.call(arguments).map(function(value){ return String(value || '').trim().toLowerCase(); }).filter(Boolean).join(' ');
      if(!raw) return '';
      if(/\b(cr|credit|deposit|receipt|receipts|paid in|money in|inflow)\b/.test(raw) || raw.indexOf('+') >= 0) return 'credit';
      if(/\b(dr|debit|withdrawal|withdrawals|payment|payments|paid out|money out|outflow|charge|charges|fee|fees)\b/.test(raw) || raw.indexOf('-') >= 0 || /^\(.*\)$/.test(raw)) return 'debit';
      return '';
    }
    function parseStatementCsv(text){
      var lines = String(text || '').replace(/\r\n/g,'\n').replace(/\r/g,'\n').split('\n').filter(function(line){ return line.trim(); });
      if(lines.length < 2) throw new Error('The CSV needs a header row and at least one statement row.');
      var headerRow = findStatementHeaderRow(lines);
      if(!headerRow) throw new Error("We couldn't recognise this statement format. Use a CSV with date plus debit/credit or amount columns.");
      var headers = headerRow.headers;
      var delimiter = headerRow.delimiter;
      var dateIdx = findStatementColumnIndex(headers, STATEMENT_HEADER_ALIASES.date);
      var descriptionIdx = findStatementColumnIndex(headers, STATEMENT_HEADER_ALIASES.description);
      var referenceIdx = findStatementColumnIndex(headers, STATEMENT_HEADER_ALIASES.reference);
      var debitIdx = findStatementColumnIndex(headers, STATEMENT_HEADER_ALIASES.debit, { exclude:STATEMENT_BALANCE_HEADERS });
      var creditIdx = findStatementColumnIndex(headers, STATEMENT_HEADER_ALIASES.credit, { exclude:STATEMENT_BALANCE_HEADERS });
      var amountIdx = findStatementColumnIndex(headers, STATEMENT_HEADER_ALIASES.amount, { exclude:STATEMENT_BALANCE_HEADERS });
      var balanceIdx = findStatementColumnIndex(headers, STATEMENT_BALANCE_HEADERS);
      var directionIdx = findStatementColumnIndex(headers, STATEMENT_HEADER_ALIASES.direction);
      var rows = [];
      var closingBalance = null;
      if(dateIdx < 0 || (debitIdx < 0 && creditIdx < 0 && amountIdx < 0)) {
        throw new Error("We couldn't recognise this statement format. Use a CSV with date plus debit/credit or amount columns.");
      }
      for(var i=headerRow.index + 1;i<lines.length;i+=1){
        var cols = parseCsvLine(lines[i], delimiter);
        var date = parseStatementDate(cols[dateIdx]);
        if(!date) continue;
        var description = descriptionIdx >= 0 ? String(cols[descriptionIdx] || '').trim() : '';
        var reference = referenceIdx >= 0 ? String(cols[referenceIdx] || '').trim() : '';
        var debit = debitIdx >= 0 ? Math.abs(parseStatementAmount(cols[debitIdx])) : 0;
        var credit = creditIdx >= 0 ? Math.abs(parseStatementAmount(cols[creditIdx])) : 0;
        var incomeAmount = 0;
        var expenseAmount = 0;
        if(balanceIdx >= 0 && String(cols[balanceIdx] || '').trim()) closingBalance = parseStatementAmount(cols[balanceIdx]);
        if(credit > 0 || debit > 0){
          incomeAmount = credit;
          expenseAmount = debit;
        }else if(amountIdx >= 0){
          var amount = parseStatementAmount(cols[amountIdx]);
          var direction = resolveStatementDirection(cols[directionIdx], cols[amountIdx]);
          if(direction === 'credit') incomeAmount = Math.abs(amount);
          else if(direction === 'debit') expenseAmount = Math.abs(amount);
          else if(amount > 0) incomeAmount = amount;
          else if(amount < 0) expenseAmount = Math.abs(amount);
        }
        if(!incomeAmount && !expenseAmount) continue;
        rows.push({
          date:date,
          description:description || reference,
          reference:reference,
          incomeAmount:incomeAmount,
          expenseAmount:expenseAmount,
          sourceLine:lines[i]
        });
      }
      return { rows:rows, closingBalance:closingBalance };
    }
    function normalizeStatementMatchText(value){
      return String(value || '').trim().toLowerCase().replace(/[^a-z0-9]+/g,' ').replace(/\s+/g,' ').trim();
    }
    function betaStatementFundFromText(row){
      var text = normalizeStatementMatchText([row && row.reference, row && row.description, row && row.sourceLine].filter(Boolean).join(' '));
      if(!text) return null;
      return activeFunds().filter(function(fund){
        var name = normalizeStatementMatchText(fund.name);
        var code = normalizeStatementMatchText(fund.code);
        return (name.length >= 4 && text.indexOf(name) >= 0) || (code.length >= 4 && text.indexOf(code) >= 0);
      })[0] || null;
    }
    function betaStatementIsPaystackSettlement(row){
      var text = normalizeStatementMatchText([row && row.description, row && row.reference].filter(Boolean).join(' '));
      return !!text && /\b(paystack|pay stack|settlement|churpay pty ltd|churpay pty|churpay)\b|(?:^|\b)pstk[\s_-]*\d+/i.test(text);
    }
    function betaStatementIncomeCategory(row){
      var text = normalizeStatementMatchText([row && row.description, row && row.reference].filter(Boolean).join(' '));
      if(/\b(refund|reversal|reversed|chargeback)\b/.test(text)) return 'Refund received';
      if(/\b(interest|int credit)\b/.test(text)) return 'Interest';
      if(/\b(rent|rental|lease)\b/.test(text)) return 'Rental income';
      if(/\bgrant\b/.test(text)) return 'Grant';
      if(/\b(sponsor|sponsorship)\b/.test(text)) return 'Sponsorship';
      if(/\b(project|building|campaign)\b/.test(text)) return 'Project income';
      if(/\b(transfer|eft|inter account|internal)\b/.test(text)) return 'Transfers';
      if(/\b(deposit|cash deposit|credit)\b/.test(text)) return 'Bank deposit';
      return 'Other income';
    }
    var STATEMENT_EXPENSE_CATEGORY_OPTIONS = ['Bank fees','Utilities','Rent','Payroll','Refunds','Subscriptions','Supplies','Transport','Fuel','Airtime','Repairs','Other expense'];
    var STATEMENT_INCOME_CATEGORY_OPTIONS = ['Other income','Bank deposit','Grant','Rental income','Refund received','Interest','Project income','Sponsorship','Transfers'];
    /* Same key and scope as Classic (app.js), so a category taught in either portal is remembered in both. */
    var STATEMENT_IMPORT_RULES_KEY = 'churpay.admin.statementImportRules.v1';
    // "New category…" from the picker: use the typed name, and add it to the church's list so it is there next time
    function resolveExpenseCategory(payload){
      if(String(payload.category || '') !== '__new') return;
      var name = String(payload.categoryNew || '').trim();
      if(!name) throw new Error('Type the new category name.');
      payload.category = name;
      var known = arrayOf(bankInbox().categories).some(function(c){ return String(c && c.name || '').toLowerCase() === name.toLowerCase(); });
      if(!known) apiRequest('/api/admin/finance-categories', { method:'POST', body:{ kind:'EXPENSE', group:'Ministry', name:name } })
        .then(function(){ loadBankInbox(true); }).catch(function(){});
    }
    function expenseCategorySuggestions(){
      var seen = {}; var out = [];
      function add(value){ var c = String(value || '').trim(); if(c && !seen[c.toLowerCase()]){ seen[c.toLowerCase()] = true; out.push(c); } }
      arrayOf(bankInbox().categories).filter(function(c){ return c && c.active !== false && String(c.kind || '').toUpperCase() === 'EXPENSE'; }).forEach(function(c){ add(c.name); });
      arrayOf(live.expenses && live.expenses.expenses).forEach(function(row){ add(row && row.category); });
      STATEMENT_EXPENSE_CATEGORY_OPTIONS.forEach(add);
      return out;
    }
    function statementImportRulesScope(){
      var church = live.church || {}; var profile = live.profile || {};
      return String(church.id || church.churchId || profile.churchId || profile.church_id || church.name || 'default').trim().toLowerCase().replace(/[^a-z0-9-]+/g,'-').slice(0,80);
    }
    function loadStatementImportRules(){
      try{ var raw = window.localStorage.getItem(STATEMENT_IMPORT_RULES_KEY + '.' + statementImportRulesScope()); var parsed = raw ? JSON.parse(raw) : {}; return parsed && typeof parsed === 'object' && !Array.isArray(parsed) ? parsed : {}; }catch(_err){ return {}; }
    }
    function saveStatementImportRules(rules){
      try{ window.localStorage.setItem(STATEMENT_IMPORT_RULES_KEY + '.' + statementImportRulesScope(), JSON.stringify(rules || {})); }catch(_err){}
    }
    function statementImportRuleKeys(row){
      var keys = [];
      function addKey(value){ var key = String(value || '').replace(/\b\d{6,}\b/g,'').replace(/\s+/g,' ').trim().slice(0,140); if(key.length >= 4 && keys.indexOf(key) < 0) keys.push(key); }
      addKey(normalizeStatementMatchText(row && row.reference));
      addKey(normalizeStatementMatchText(row && row.description));
      return keys;
    }
    function applyStatementManualRule(row, rule){
      if(!row || !rule) return row;
      var income = Number(row.incomeAmount || 0), expense = Number(row.expenseAmount || 0);
      if(rule.kind === 'income' && income > 0 && expense <= 0){
        var incomeCategory = String(rule.incomeCategory || '').trim(); var fundId = String(rule.fundId || '').trim();
        return Object.assign({}, row, {
          fundId:fundId || '', fundName:fundId ? (rule.fundName || row.fundName) : '',
          incomeCategory:incomeCategory || row.incomeCategory || betaStatementIncomeCategory(row),
          importType:fundId ? 'GIVING_INCOME' : (incomeCategory ? 'OTHER_INCOME' : row.importType),
          reviewStatus:fundId || incomeCategory ? 'READY' : row.reviewStatus,
          skipImport:fundId || incomeCategory ? false : row.skipImport,
          skipReason:fundId || incomeCategory ? '' : row.skipReason
        });
      }
      if(rule.kind === 'expense' && expense > 0 && income <= 0){
        var category = String(rule.expenseCategory || '').trim();
        return Object.assign({}, row, {
          expenseCategory:category || row.expenseCategory,
          importType:category ? 'EXPENSE' : row.importType,
          reviewStatus:category ? 'READY' : row.reviewStatus,
          skipImport:category ? false : row.skipImport,
          skipReason:category ? '' : row.skipReason
        });
      }
      return row;
    }
    function applySavedStatementImportRules(rows){
      var rules = loadStatementImportRules();
      return arrayOf(rows).map(function(row){ var rule = statementImportRuleKeys(row).map(function(key){ return rules[key]; }).filter(Boolean)[0]; return rule ? applyStatementManualRule(row, rule) : row; });
    }
    function statementImportSkipLabel(reason){
      var key = String(reason || '').trim().toUpperCase();
      if(key === 'PAYSTACK_SETTLEMENT') return 'Paystack settlement already recorded';
      if(key === 'ALREADY_POSTED' || key === 'DUPLICATE') return 'Already posted';
      if(key === 'TRANSFER') return 'Transfer skipped';
      if(key === 'UNMATCHED_INCOME') return 'Needs income category';
      if(key === 'GENERIC_EXPENSE') return 'Needs expense review';
      if(key === 'MIXED_AMOUNTS') return 'Mixed row needs review';
      if(key === 'NO_AMOUNT') return 'No amount on this line';
      return 'Skipped';
    }
    function isProtectedStatementSkip(row){
      var key = String(row && (row.skipReason || row.importType) || '').trim().toUpperCase();
      return key === 'PAYSTACK_SETTLEMENT' || key === 'ALREADY_POSTED' || key === 'DUPLICATE';
    }
    function summarizeAnnotatedStatementRows(rows){
      var summary = { readyIncomeCount:0, readyIncomeTotal:0, readyExpenseCount:0, readyExpenseTotal:0, skippedCount:0, protectedCount:0, protectedIncomeTotal:0, protectedExpenseTotal:0, needsActionCount:0, needsActionIncomeTotal:0, needsActionExpenseTotal:0, reasons:{} };
      arrayOf(rows).forEach(function(row){
        var income = Number(row && row.incomeAmount || 0), expense = Number(row && row.expenseAmount || 0);
        var ready = row && row.reviewStatus === 'READY' && !row.skipImport;
        if(ready && (row.importType === 'GIVING_INCOME' || row.importType === 'OTHER_INCOME')){ summary.readyIncomeCount += 1; summary.readyIncomeTotal += income; return; }
        if(ready && row.importType === 'EXPENSE'){ summary.readyExpenseCount += 1; summary.readyExpenseTotal += expense; return; }
        summary.skippedCount += 1;
        var reason = String(row && (row.skipReason || row.importType) || 'SKIPPED').toUpperCase();
        var bucket = isProtectedStatementSkip(row) ? 'protected' : 'needsAction';
        summary[bucket + 'Count'] += 1; summary[bucket + 'IncomeTotal'] += income; summary[bucket + 'ExpenseTotal'] += expense;
        if(!summary.reasons[reason]) summary.reasons[reason] = { count:0, incomeTotal:0, expenseTotal:0 };
        summary.reasons[reason].count += 1; summary.reasons[reason].incomeTotal += income; summary.reasons[reason].expenseTotal += expense;
      });
      return summary;
    }
    function statementImportStatusMeta(row){
      var status = String(row && row.importStatus || 'SKIPPED').trim().toUpperCase();
      if(status === 'POSTED') return { label:'Posted', note:'Posted to the books' };
      if(status === 'MATCH_PENDING') return { label:'Match pending', note:'Confirm to clear existing record' };
      if(status === 'CLEARED') return { label:'Cleared', note:'Cleared against an existing record' };
      if(status === 'DUPLICATE') return { label:'Duplicate', note:'Already in the books' };
      if(status === 'SKIPPED' && isProtectedStatementSkip(row)) return { label:'Protected', note:statementImportSkipLabel(row.skipReason) };
      if(status === 'SKIPPED') return { label:'Needs action', note:row && row.skipReason ? statementImportSkipLabel(row.skipReason) : 'Record it manually if it belongs in the books' };
      return { label:labelize(status), note:'-' };
    }
    function statementImportPostedLabel(row){
      row = row || {};
      var txRef = row.matchedTransactionReference || row.matchedTransactionId;
      if(txRef || row.matchedTransactionPayer) return ['Matched giving', row.matchedTransactionPayer || '', txRef ? 'Ref ' + txRef : ''].filter(Boolean).join(' · ');
      var depRef = row.matchedCashDepositReference || row.matchedCashDepositId;
      if(depRef || row.matchedCashDepositDate) return ['Matched cash deposit', depRef ? 'Ref ' + depRef : '', row.matchedCashDepositDate ? formatDateOnly(row.matchedCashDepositDate) : ''].filter(Boolean).join(' · ');
      var expRef = row.matchedExpenseReference || row.matchedExpenseId;
      if(expRef || row.matchedExpensePayee || row.matchedExpenseCategory) return ['Matched expense', row.matchedExpensePayee || row.matchedExpenseCategory || '', expRef ? 'Ref ' + expRef : ''].filter(Boolean).join(' · ');
      var payRef = row.postedPaymentReference || row.postedPaymentIntentId;
      if(payRef) return 'Giving transaction · ' + payRef;
      var postedExp = row.postedExpenseReference || row.postedExpenseId;
      if(postedExp || row.postedExpensePayee || row.postedExpenseCategory) return ['Expense', row.postedExpensePayee || row.postedExpenseCategory || '', postedExp ? 'Ref ' + postedExp : ''].filter(Boolean).join(' · ');
      var incRef = row.postedIncomeReference || row.postedIncomeId;
      if(incRef || row.postedIncomePayer || row.postedIncomeCategory) return ['Other income', row.postedIncomePayer || row.postedIncomeCategory || '', incRef ? 'Ref ' + incRef : ''].filter(Boolean).join(' · ');
      return '';
    }
    function statementReviewRowKey(row){
      return [row && row.date, row && row.reference, row && row.description, Number(row && row.incomeAmount || 0).toFixed(2), Number(row && row.expenseAmount || 0).toFixed(2)].map(function(part){ return String(part || '').trim(); }).join('|').slice(0,500);
    }
    function statementReviewChip(label, tone){ return make('span','beta-statement-review__chip ' + (tone || 'neutral'), label); }
    function statementReviewSelect(options, value, placeholder){
      var select = make('select');
      var first = make('option','', placeholder || 'Choose...'); first.value = ''; select.appendChild(first);
      arrayOf(options).forEach(function(option){ var isObject = option && typeof option === 'object'; var item = make('option','', isObject ? option.label : option); item.value = isObject ? option.value : option; select.appendChild(item); });
      select.value = value || '';
      return select;
    }
    function statementReviewCategoryInput(value, options, placeholder){
      var wrapper = make('div','beta-statement-review__category');
      var input = make('input'); input.type = 'text'; input.placeholder = placeholder || 'Type or choose category';
      input.value = value && value !== 'Bank statement' ? value : '';
      var suggestions = make('div','beta-statement-review__suggestions');
      arrayOf(options).forEach(function(category){
        var button = make('button','beta-statement-review__option', category); button.type = 'button';
        button.addEventListener('click', function(){ input.value = category; input.dispatchEvent(new Event('change', { bubbles:true })); });
        suggestions.appendChild(button);
      });
      wrapper.appendChild(input); wrapper.appendChild(suggestions);
      return { wrapper:wrapper, input:input };
    }
    function defaultStatementIncomeFund(){
      var funds = activeFunds();
      function norm(v){ return normalizeStatementMatchText(v); }
      return funds.filter(function(f){ return norm(f.name) === 'general offering'; })[0] || funds.filter(function(f){ return norm(f.code) === 'general'; })[0] || funds.filter(function(f){ return norm(f.name).indexOf('offering') >= 0; })[0] || funds.filter(function(f){ return norm(f.name).indexOf('tithe') >= 0; })[0] || funds[0] || null;
    }
    function betaStatementExpenseCategory(row){
      var text = normalizeStatementMatchText([row && row.description, row && row.reference].filter(Boolean).join(' '));
      if(/\b(bank charge|bank fee|service fee|service charge|monthly fee|account fee|ledger fee|admin fee|transaction fee|commission|fees|charges)\b/.test(text)) return 'Bank fees';
      if(/\b(electricity|water|municipal|municipality|utility|utilities|rates)\b/.test(text)) return 'Utilities';
      if(/\b(rent|lease|property)\b/.test(text)) return 'Rent';
      if(/\b(salary|wage|payroll|stipend|honorarium)\b/.test(text)) return 'Payroll';
      if(/\b(refund|reversal|reversed|chargeback)\b/.test(text)) return 'Refunds';
      if(/\b(transfer|eft|inter account|internal)\b/.test(text)) return 'Transfers';
      if(/\b(subscription|software|domain|hosting|license|licence)\b/.test(text)) return 'Subscriptions';
      if(/\b(grocery|supplies|stationery|cleaning|equipment)\b/.test(text)) return 'Supplies';
      if(/\b(fuel|petrol|diesel|engen|shell|bp|caltex|total)\b/.test(text)) return 'Fuel';
      if(/\b(uber|bolt|transport|taxi|bus|parking)\b/.test(text)) return 'Transport';
      if(/\b(airtime|data|mobile|vodacom|mtn|telkom|cell c)\b/.test(text)) return 'Airtime';
      if(/\b(repair|maintenance|service)\b/.test(text)) return 'Repairs';
      return 'Other expense';
    }
    function annotateBetaStatementRows(rows){
      return applySavedStatementImportRules(arrayOf(rows).map(function(row){
        var income = parseMoneyInput(row && row.incomeAmount);
        var expense = parseMoneyInput(row && row.expenseAmount);
        var base = {
          date:row.date,
          description:row.description,
          reference:row.reference,
          incomeAmount:income,
          expenseAmount:expense,
          sourceLine:row.sourceLine
        };
        if(income > 0 && expense > 0) return Object.assign(base, { importType:'NEEDS_REVIEW', reviewStatus:'SKIPPED', skipImport:true, skipReason:'MIXED_AMOUNTS' });
        if(income > 0 && betaStatementIsPaystackSettlement(row)) return Object.assign(base, { importType:'PAYSTACK_SETTLEMENT', reviewStatus:'SKIPPED', skipImport:true, skipReason:'PAYSTACK_SETTLEMENT' });
        if(income > 0){
          var fund = betaStatementFundFromText(row);
          if(fund && fund.id) return Object.assign(base, { importType:'GIVING_INCOME', reviewStatus:'READY', skipImport:false, fundId:fund.id, fundName:fund.name || fund.code || 'Fund', incomeCategory:'Giving income' });
          return Object.assign(base, { importType:'OTHER_INCOME', reviewStatus:'READY', skipImport:false, incomeCategory:betaStatementIncomeCategory(row) });
        }
        if(expense > 0) return Object.assign(base, { importType:'EXPENSE', reviewStatus:'READY', skipImport:false, expenseCategory:betaStatementExpenseCategory(row) });
        return Object.assign(base, { importType:'IGNORE', reviewStatus:'SKIPPED', skipImport:true, skipReason:'NO_AMOUNT' });
      }));
    }
    function importOneStatementFile(file){
      var fileName = String(file.name || 'statement.pdf');
      var mimeType = String(file.type || 'application/pdf');
      var isPdf = /\.pdf$/i.test(fileName) || mimeType === 'application/pdf';
      var isCsv = /\.csv$/i.test(fileName) || /csv|text\/plain/i.test(mimeType);
      if(!isPdf && !isCsv) throw new Error(fileName + ' is not supported yet. Upload a bank statement as CSV or PDF.');
      if(!activeFunds().length) throw new Error('Create a fund first before importing statement income.');
      var parsePromise = isPdf
        ? readFileAsDataUrl(file, 12 * 1024 * 1024).then(function(fileBase64){
          return apiRequest('/api/admin/statement-imports/parse-file', { method:'POST', body:{ fileName:fileName, mimeType:mimeType, fileBase64:fileBase64 } });
        })
        : readFileAsText(file, 12 * 1024 * 1024).then(parseStatementCsv);
      return parsePromise.then(function(parsed){
        var rows = annotateBetaStatementRows(parsed && parsed.rows);
        if(!rows.length) throw new Error('No usable income or expense rows were found in ' + (isPdf ? 'that PDF' : 'that CSV') + '.');
        var skipped = parsed && parsed.summary && parsed.summary.skipped || {};
        if(Number(skipped.unclearDirection || 0) > 0) showToast(fileName + ': ' + formatCount(Number(skipped.unclearDirection)) + ' PDF row(s) were skipped because debit/credit direction was not clear.');
        // the lines wait in the Bank inbox until someone sorts them; nothing is posted from the upload itself
        return apiRequest('/api/admin/statement-inbox', {
          method:'POST',
          body:{ fileName:fileName, rows:rows.map(function(row){ return { date:row.date, description:row.description, reference:row.reference, incomeAmount:row.incomeAmount, expenseAmount:row.expenseAmount }; }) }
        }).then(function(result){
          loadBankInbox(true);
          var added = Number(result && result.added || 0), known = Number(result && result.alreadyKnown || 0);
          return { message:fileName + ': ' + formatCount(added) + ' new line' + (added === 1 ? '' : 's') + ' in the Bank inbox' + (known ? ' · ' + formatCount(known) + ' seen before' : '') + '.', refresh:false };
        });
      });
    }
    /* ===== Bank inbox (founder 2026-09-24; approved mockup admin/nexa/finance-bank-inbox-sunset.html) =====
       Uploaded statement lines wait on the server until sorted. A line is SURE when the church answered it before (a
       saved rule) or it needs nothing (a Paystack settlement); otherwise Churpay only guessed and it NEEDS YOUR EYE.
       Sending posts through /admin/statement-imports as before: expenses land for a second person to approve (the
       creator can never approve their own), and the server marks each inbox line done. */
    var BANK_INBOX_GUESS_MAP = { 'Utilities':'Rent & utilities', 'Rent':'Rent & utilities', 'Payroll':'Staff salaries', 'Fuel':'Transport & fuel', 'Transport':'Transport & fuel', 'Airtime':'Airtime & data', 'Repairs':'Maintenance & repairs', 'Subscriptions':'Software & subscriptions', 'Bank fees':'Bank fees', 'Refunds':'Refunds' };
    var BANK_INBOX_KEYWORDS = [
      [/\b(makro|checkers|shoprite|pick n pay|pnp|spar|woolworths|food lover|boxer|usave|bakery|catering|kfc|nando)\b/, 'Food & hospitality'],
      [/\b(musica|music|sound|guitar|keyboard|drum|microphone|mic|speaker|audio)\b/, 'Worship & sound'],
      [/\b(eskom|city of|municipal|water|electricity|prepaid elec)\b/, 'Rent & utilities'],
      [/\b(adt|fidelity|security|armed response)\b/, 'Security'],
      [/\b(insurance|sanlam|old mutual|outsurance|hollard|santam|discovery)\b/, 'Insurance'],
      [/\b(print|stationery|cna|paper|toner|ink)\b/, 'Printing & stationery'],
      [/\b(clean|cleaning|hygiene|detergent)\b/, 'Cleaning'],
      [/\b(conference|airline|flysafair|airlink|lift|hotel|lodge|guest house)\b/, 'Conferences & travel']
    ];
    function bankInbox(){
      if(!live.bankInbox) live.bankInbox = { loaded:false, loading:false, rows:[], categories:[], rules:[], picks:{}, always:{}, branchPicks:{}, busy:false, error:'' };
      if(!live.bankInbox.branchPicks) live.bankInbox.branchPicks = {};
      return live.bankInbox;
    }
    function bankInboxNotify(){ try{ document.dispatchEvent(new CustomEvent('beta:live-rendered', { detail:{ panel:'giving' } })); }catch(_e){} }
    function loadBankInbox(force){
      var st = bankInbox();
      if(st.loading || (st.loaded && !force)) return Promise.resolve(st);
      st.loading = true;
      return apiRequest('/api/admin/statement-inbox').then(function(data){
        st.rows = arrayOf(data && data.rows); st.categories = arrayOf(data && data.categories); st.rules = arrayOf(data && data.rules);
        st.error = '';
        var keep = {}; st.rows.forEach(function(r){ if(st.picks[r.id]) keep[r.id] = st.picks[r.id]; }); st.picks = keep;
      }).catch(function(err){ st.error = err && err.message ? err.message : 'The Bank inbox could not load.'; })
        .then(function(){ st.loaded = true; st.loading = false; bankInboxNotify(); return st; });
    }
    function bankInboxRuleKey(text){ return String(text || '').toLowerCase().replace(/[^a-z0-9& ]+/g,' ').replace(/\b\d{6,}\b/g,' ').replace(/\s+/g,' ').trim().slice(0,140); }
    function bankInboxRuleFor(row){
      var keys = [bankInboxRuleKey(row.description), bankInboxRuleKey(row.reference)].filter(function(k){ return k.length >= 3; });
      var rules = bankInbox().rules;
      // the saved text exactly, else a saved text the line starts with ("makro woodmead" still matches "MAKRO WOODMEAD 12/10")
      return rules.filter(function(r){ return keys.indexOf(r.matchKey) >= 0; })[0]
        || rules.filter(function(r){ return r.matchKey && keys.some(function(k){ return k.indexOf(r.matchKey + ' ') === 0; }); })[0] || null;
    }
    function bankInboxCategoryNames(kind){
      var names = bankInbox().categories.filter(function(c){ return c.active !== false && c.kind === kind; }).map(function(c){ return c.name; });
      if(!names.length) names = kind === 'INCOME' ? STATEMENT_INCOME_CATEGORY_OPTIONS.slice() : STATEMENT_EXPENSE_CATEGORY_OPTIONS.slice();
      return names;
    }
    function bankInboxGuessExpense(row, legacy){
      var names = bankInboxCategoryNames('EXPENSE');
      var text = normalizeStatementMatchText([row.description, row.reference].filter(Boolean).join(' '));
      for(var i = 0; i < BANK_INBOX_KEYWORDS.length; i++){ if(BANK_INBOX_KEYWORDS[i][0].test(text) && names.indexOf(BANK_INBOX_KEYWORDS[i][1]) >= 0) return BANK_INBOX_KEYWORDS[i][1]; }
      var mapped = BANK_INBOX_GUESS_MAP[legacy] || legacy;
      if(mapped && mapped !== 'Other expense' && names.indexOf(mapped) >= 0) return mapped;
      return '';
    }
    function bankInboxFrequentExpenses(){
      var counts = {};
      arrayOf(live.expenses && live.expenses.expenses).forEach(function(e){ var c = String(e && e.category || '').trim(); if(c) counts[c] = (counts[c] || 0) + 1; });
      return Object.keys(counts).sort(function(a, b){ return counts[b] - counts[a]; });
    }
    function bankInboxLine(row){
      var st = bankInbox();
      var income = Number(row.incomeAmount || 0), expense = Number(row.expenseAmount || 0);
      var base = annotateBetaStatementRows([{ date:row.date, description:row.description, reference:row.reference, incomeAmount:income, expenseAmount:expense }])[0] || {};
      var line = { id:row.id, row:row, income:income, expense:expense, kind:income > 0 ? 'INCOME' : 'EXPENSE', sure:false, why:'', category:'', fundId:'', skipOnly:false, mixed:income > 0 && expense > 0 };
      var rule = line.mixed ? null : bankInboxRuleFor(row);
      if(base.skipReason === 'PAYSTACK_SETTLEMENT'){ line.sure = true; line.skipOnly = true; line.why = 'Paystack payout · already in your giving'; }
      else if(rule){ line.sure = true; line.category = rule.category || ''; line.fundId = rule.fundId || ''; line.why = 'Remembered ' + (rule.label ? '“' + rule.label + '”' : 'from an earlier answer'); }
      else if(line.kind === 'INCOME'){ line.fundId = base.fundId || ''; line.why = base.fundId ? 'Looks like giving to ' + (base.fundName || 'a fund') : 'Money in · choose a fund or a category'; }
      else { line.category = bankInboxGuessExpense(row, base.expenseCategory); line.why = line.category ? 'Churpay’s guess' : 'Churpay is not sure'; }
      var pick = st.picks[row.id];
      if(pick){ line.category = pick.category || ''; line.fundId = pick.fundId || ''; line.picked = true; }
      line.always = !!st.always[row.id];
      line.campusId = st.branchPicks[row.id] || mainBranchId();
      line.ready = line.skipOnly || (!line.mixed && (line.kind === 'INCOME' ? !!(line.fundId || line.category) : !!line.category));
      // three buttons: the guess, then what this church uses most, then sensible church defaults
      var guesses = [];
      function add(value){ if(value && guesses.indexOf(value) < 0 && guesses.length < 3) guesses.push(value); }
      if(line.kind === 'INCOME'){
        if(line.fundId) add('fund:' + line.fundId);
        activeFunds().forEach(function(f){ add('fund:' + f.id); });
        add('cat:Other income');
      } else {
        if(line.category) add('cat:' + line.category);
        var names = bankInboxCategoryNames('EXPENSE');
        bankInboxFrequentExpenses().forEach(function(c){ if(names.indexOf(c) >= 0) add('cat:' + c); });
        ['Food & hospitality', 'Outreach', 'Maintenance & repairs', 'Bank fees'].forEach(function(c){ if(names.indexOf(c) >= 0) add('cat:' + c); });
      }
      line.guesses = guesses;
      return line;
    }
    function bankInboxFundName(fundId){ var f = activeFunds().filter(function(x){ return String(x.id) === String(fundId); })[0]; return f ? (f.name || f.code || 'Fund') : 'Fund'; }
    function bankInboxLabel(value){ value = String(value || ''); return value.indexOf('fund:') === 0 ? bankInboxFundName(value.slice(5)) : value.replace(/^cat:/, ''); }
    function bankInboxView(){
      var st = bankInbox();
      var lines = st.rows.map(bankInboxLine);
      var grouped = { EXPENSE:[], INCOME:[] };
      ['EXPENSE', 'INCOME'].forEach(function(kind){
        var groups = {};
        st.categories.filter(function(c){ return c.kind === kind && c.active !== false; }).forEach(function(c){ (groups[c.group] = groups[c.group] || []).push(c.name); });
        grouped[kind] = Object.keys(groups).map(function(g){ return { group:g, names:groups[g] }; });
      });
      return {
        loaded:st.loaded, loading:st.loading, busy:st.busy, error:st.error,
        lines:lines, sure:lines.filter(function(l){ return l.sure; }), unsure:lines.filter(function(l){ return !l.sure; }),
        categories:grouped, expenseNames:bankInboxCategoryNames('EXPENSE'), incomeNames:bankInboxCategoryNames('INCOME'),
        funds:activeFunds().map(function(f){ return { id:f.id, name:f.name || f.code || 'Fund' }; }),
        branches:hasBranches() ? betaBranches().map(function(b){ return { id:b.id, name:b.name, isMain:b.isMain }; }) : [],
        label:bankInboxLabel
      };
    }
    window.betaBankInbox = { view:bankInboxView, load:loadBankInbox };
    function bankInboxPostRow(line){
      var r = line.row;
      var base = { date:r.date, description:r.description || '', reference:r.reference || '', incomeAmount:line.income, expenseAmount:line.expense, campusId:line.campusId || undefined };
      if(line.skipOnly) return Object.assign(base, { importType:'PAYSTACK_SETTLEMENT', reviewStatus:'SKIPPED', skipImport:true, skipReason:'PAYSTACK_SETTLEMENT' });
      if(line.kind === 'INCOME'){
        if(line.fundId) return Object.assign(base, { importType:'GIVING_INCOME', reviewStatus:'READY', skipImport:false, fundId:line.fundId, fundName:bankInboxFundName(line.fundId), incomeCategory:'Giving income' });
        return Object.assign(base, { importType:'OTHER_INCOME', reviewStatus:'READY', skipImport:false, incomeCategory:line.category || 'Other income' });
      }
      return Object.assign(base, { importType:'EXPENSE', reviewStatus:'READY', skipImport:false, expenseCategory:line.category });
    }
    function bankInboxSend(lines){
      var st = bankInbox();
      if(st.busy) return Promise.resolve();
      var ready = lines.filter(function(l){ return l.ready; });
      if(!ready.length){ showToast('Choose a category for each line first.'); return Promise.resolve(); }
      st.busy = true; bankInboxNotify();
      var remember = ready.filter(function(l){ return l.always && !l.skipOnly; });
      var fund = defaultStatementIncomeFund() || activeFunds()[0] || {};
      return Promise.all(remember.map(function(l){
        var body = { matchText:l.row.description || l.row.reference, kind:l.kind, category:l.fundId ? '' : l.category, fundId:l.fundId || '', label:String(l.row.description || l.row.reference || '').slice(0, 80) };
        // Classic keeps its rules in this browser: write there too, so both portals remember the answer
        var local = loadStatementImportRules();
        statementImportRuleKeys(l.row).forEach(function(key){ local[key] = l.kind === 'INCOME' ? { kind:'income', fundId:l.fundId || '', fundName:l.fundId ? bankInboxFundName(l.fundId) : '', incomeCategory:l.fundId ? '' : l.category } : { kind:'expense', expenseCategory:l.category }; });
        saveStatementImportRules(local);
        return apiRequest('/api/admin/statement-rules', { method:'PUT', body:body }).catch(function(){ return null; });
      })).then(function(){
        return apiRequest('/api/admin/statement-imports', { method:'POST', body:{ fundId:fund.id, donationMode:'UNATTRIBUTED', fileName:'Bank inbox', rows:ready.map(bankInboxPostRow) } });
      }).then(function(result){
        var s = result && result.summary || {};
        var expenses = firstNumber([s.importedExpenseCount], 0), income = firstNumber([s.importedIncomeCount], 0) + firstNumber([s.importedOtherIncomeCount], 0), matched = firstNumber([s.matchedCount], 0);
        ready.forEach(function(l){ delete st.picks[l.id]; delete st.always[l.id]; });
        handleActionResult({ message:[expenses ? formatCount(expenses) + ' expense' + (expenses === 1 ? '' : 's') + ' sent for approval' : '', income ? formatCount(income) + ' money-in line' + (income === 1 ? '' : 's') + ' recorded' : '', matched ? formatCount(matched) + ' matched to records already in the books' : ''].filter(Boolean).join(' · ') || 'Lines sorted.' });
        return loadBankInbox(true);
      }).catch(function(err){ showToast(err && err.message ? err.message : 'The lines could not be sent.'); })
        .then(function(){ st.busy = false; bankInboxNotify(); });
    }
    function bankInboxPick(id, value){
      var st = bankInbox(); value = String(value || '');
      if(!value) { delete st.picks[id]; }
      else st.picks[id] = value.indexOf('fund:') === 0 ? { fundId:value.slice(5), category:'' } : { category:value.replace(/^cat:/, ''), fundId:'' };
      bankInboxNotify();
    }
    function bankInboxAction(action, id, button){
      var st = bankInbox(); var view = bankInboxView();
      if(action === 'inbox-pick') return bankInboxPick(id, button.getAttribute('data-value'));
      if(action === 'inbox-always'){ st.always[id] = !st.always[id]; return bankInboxNotify(); }
      if(action === 'inbox-send-unsure') return bankInboxSend(view.unsure.filter(function(l){ return l.picked || l.ready; }));
      if(action === 'inbox-send-sure') return bankInboxSend(view.sure);
      if(action === 'inbox-send-one') return bankInboxSend(view.lines.filter(function(l){ return l.id === id; }));
      if(action === 'inbox-skip'){
        return betaConfirm('Leave this line out of the books? It will not come back when the same statement is uploaded again.', { title:'Leave out this line', confirmText:'Leave out' }).then(function(ok){
          if(!ok) return;
          return apiRequest('/api/admin/statement-inbox/dismiss', { method:'POST', body:{ ids:[id] } }).then(function(){ showToast('Line left out.'); return loadBankInbox(true); });
        }).catch(function(err){ showToast(err && err.message ? err.message : 'Could not leave the line out.'); });
      }
      if(action === 'inbox-add-category'){
        return betaPrompt('Name the new category. It is added to your church’s list for every admin.', { title:'Add a category', confirmText:'Add category', placeholder:'e.g. Men’s breakfast' }).then(function(name){
          name = String(name || '').trim(); if(!name) return;
          var kind = button.getAttribute('data-value') === 'INCOME' ? 'INCOME' : 'EXPENSE';
          return apiRequest('/api/admin/finance-categories', { method:'POST', body:{ kind:kind, group:kind === 'INCOME' ? 'Money in' : 'Ministry', name:name } }).then(function(){ showToast(name + ' added to your categories.'); return loadBankInbox(true); });
        }).catch(function(err){ showToast(err && err.message ? err.message : 'Could not add the category.'); });
      }
      if(action === 'inbox-upload') return openActionPage('importStatement', { panel:document.querySelector('.panel[data-panel="giving"]') });
    }
    // "More…" selects and "Always" ticks inside the inbox cards
    document.addEventListener('change', function(ev){
      var more = ev.target && ev.target.closest ? ev.target.closest('select[data-inbox-more]') : null;
      if(more){ bankInboxPick(more.getAttribute('data-inbox-more'), more.value); return; }
      var branch = ev.target && ev.target.closest ? ev.target.closest('select[data-inbox-branch]') : null;
      if(branch){ bankInbox().branchPicks[branch.getAttribute('data-inbox-branch')] = branch.value; bankInboxNotify(); return; }
    });
    /* Classic opens the file picker straight from the button; the beta pill does the same. */
    function appendStatementImportLauncher(container, options){
      options = options || {};
      var cfg = betaActionConfig('importStatement');
      var block = make('div', (options.bare ? 'beta-statement-launch' : 'inline-action-card beta-statement-launch'));
      if(!options.bare) block.appendChild(make('h4','', cfg.title || 'Import bank statement'));
      block.appendChild(make('p','sub', 'Choose one or more CSV or PDF statements. You review every row, pick the fund or category, and only ready rows are posted.'));
      var input = make('input'); input.type = 'file'; input.multiple = true; input.accept = '.pdf,.csv,application/pdf,text/csv,text/plain'; input.hidden = true; input.setAttribute('data-statement-files','true');
      var actions = make('div','inline-page-actions');
      var choose = make('button','btn primary','Choose statement files'); choose.type = 'button';
      choose.addEventListener('click', function(){ input.value = ''; input.click(); });
      input.addEventListener('change', function(){
        var files = Array.prototype.slice.call(input.files || []);
        if(!files.length) return;
        choose.disabled = true; choose.textContent = 'Importing...';
        Promise.resolve().then(function(){ return liveActionHandlers.importStatement({ statementFiles:files }); })
          .then(function(result){ handleActionResult(result); if(typeof options.onDone === 'function' && !(result && result.refresh === false)) options.onDone(); })
          .catch(function(err){ showToast(err && err.message ? err.message : 'Statement import failed.'); })
          .then(function(){ choose.disabled = false; choose.textContent = 'Choose statement files'; });
      });
      actions.appendChild(choose);
      block.appendChild(input); block.appendChild(actions);
      container.appendChild(block);
      try{ input.click(); }catch(_err){}
      return block;
    }
    function statementQuery(payload){
      return buildQuery({
        from:String(payload.from || '').trim(),
        to:String(payload.to || '').trim(),
        allStatuses:String(payload.allStatuses || '').trim() === 'true' ? 1 : ''
      });
    }
    function memberImportPayload(payload){
      var file = payload.memberImportFile;
      if(!file) throw new Error('Member import file is required.');
      var fileName = String(file.name || 'members.csv');
      var mimeType = String(file.type || '').trim() || (/\.(xlsx|xls)$/i.test(fileName) ? 'application/vnd.openxmlformats-officedocument.spreadsheetml.sheet' : 'text/csv');
      return readFileAsDataUrl(file, 12 * 1024 * 1024).then(function(fileBase64){
        return {
          fileName:fileName,
          mimeType:mimeType,
          fileBase64:fileBase64,
          sheetName:String(payload.sheetName || '').trim() || undefined,
          duplicateMode:String(payload.duplicateMode || 'UPDATE').trim().toUpperCase()
        };
      });
    }
    function checkinsImportPayload(payload){
      var file = payload.checkinsCsvFile;
      if(!file) throw new Error('Check-ins CSV file is required.');
      return readFileAsText(file, 2 * 1024 * 1024).then(function(csvText){
        return {
          serviceId:requirePayload(payload, 'serviceId', 'Service'),
          defaultMethod:String(payload.defaultMethod || 'USHER').trim().toUpperCase(),
          csvText:String(csvText || '').trim()
        };
      });
    }

    function betaSafeFilenamePart(value, fallback){
      var cleaned = String(value || '').trim().toLowerCase().replace(/[^a-z0-9]+/g, '-').replace(/^-+|-+$/g, '');
      return cleaned || fallback || 'download';
    }
    function betaQrParts(data, fallbackName){
      var checkIn = data && data.checkIn || {};
      var qr = data && data.qr || {};
      var service = data && data.service || {};
      var webLink = String(checkIn.webLink || checkIn.link || qr.value || '').trim();
      var appLink = String(checkIn.appLink || '').trim();
      var qrImageUrl = String(checkIn.qrImageUrl || qr.imageUrl || '').trim();
      var serviceName = String(service.serviceName || service.name || fallbackName || 'Church check-in').trim() || 'Church check-in';
      return { webLink:webLink, appLink:appLink, qrImageUrl:qrImageUrl, serviceName:serviceName };
    }
    function runCheckInQrAction(data, action){
      var parts = betaQrParts(data, 'Church check-in');
      if(!parts.webLink) throw new Error('Check-in QR link is not available.');
      var mode = String(action || 'COPY').trim().toUpperCase();
      if(mode === 'OPEN'){
        window.open(parts.webLink, '_blank', 'noopener,noreferrer');
        return copyText(parts.webLink).then(function(){ return { message:'Check-in page opened and link copied.', refresh:false }; });
      }
      if(mode === 'DOWNLOAD'){
        var filename = 'churpay-' + betaSafeFilenamePart(parts.serviceName, 'check-in') + '-qr.png';
        var path = '/api/admin/church-life/check-in-qr-download' + buildQuery({ value:parts.webLink, filename:filename });
        return downloadAuthenticatedFile(path, filename).then(function(){
          return copyText(parts.webLink).catch(function(){}).then(function(){ return { message:'QR PNG downloaded and link copied.', refresh:false }; });
        });
      }
      return copyText(parts.webLink).then(function(){ return { message:'Check-in link copied.', refresh:false }; });
    }
    function splitImageUrlText(value){
      return String(value || '')
        .split(/\r?\n|,/)
        .map(function(item){ return String(item || '').trim(); })
        .filter(Boolean)
        .slice(0,6);
    }
    function eventPayloadFromBeta(payload){
      var startDate = requirePayload(payload, 'startDate', 'Start date');
      var startTime = requirePayload(payload, 'startTime', 'Start time');
      var endDate = String(payload.endDate || '').trim() || startDate;
      var endTime = String(payload.endTime || '').trim();
      var isTicketed = payload.isTicketed === true;
      var price = parseMoneyInput(payload.price);
      if(isTicketed && (!price || price <= 0)) throw new Error('Ticket price is required when ticketed is enabled.');
      var seatingMode = String(payload.seatingMode || 'GENERAL').trim().toUpperCase() === 'ASSIGNED' ? 'ASSIGNED' : 'GENERAL';
      var seatingRows = String(payload.seatingRows || '').trim() ? Number(payload.seatingRows) : null;
      var seatingSeatsPerRow = String(payload.seatingSeatsPerRow || '').trim() ? Number(payload.seatingSeatsPerRow) : null;
      if(seatingMode === 'ASSIGNED'){
        if(!Number.isInteger(seatingRows) || seatingRows <= 0) throw new Error('Assigned seating needs a whole number of rows.');
        if(!Number.isInteger(seatingSeatsPerRow) || seatingSeatsPerRow <= 0) throw new Error('Assigned seating needs seats per row.');
      }
      var body = {
        title:requirePayload(payload, 'title', 'Title'),
        illo:String(payload.illo || '').trim() || null,
        description:String(payload.description || '').trim() || null,
        startsAt:buildIsoDateTime(startDate, startTime),
        endsAt:endTime ? buildIsoDateTime(endDate, endTime) : null,
        venue:String(payload.venue || '').trim() || null,
        posterUrl:String(payload.posterUrl || '').trim() || null,
        status:String(payload.status || 'DRAFT').trim().toUpperCase(),
        notifyOnPublish:true,
        capacity:String(payload.capacity || '').trim() ? Number(payload.capacity) : null,
        isTicketed:isTicketed,
        price:isTicketed ? price : null,
        seatingMode:seatingMode,
        seatingSectionName:seatingMode === 'ASSIGNED' ? String(payload.seatingSectionName || '').trim() || 'General' : null,
        seatingRows:seatingMode === 'ASSIGNED' ? seatingRows : null,
        seatingSeatsPerRow:seatingMode === 'ASSIGNED' ? seatingSeatsPerRow : null,
        seatingAutoAssign:payload.seatingAutoAssign !== false
      };
      var posterFile = payload.posterFile;
      if(posterFile){
        return readFileAsDataUrl(posterFile, 8 * 1024 * 1024).then(function(dataUrl){
          body.posterDataUrl = dataUrl;
          return body;
        });
      }
      return Promise.resolve(body);
    }
    function projectPayloadFromBeta(payload){
      var imageUrls = normalizeProjectImageUrls(payload.imageUrls);
      var coverImageUrl = String(payload.coverImageUrl || '').trim();
      if(coverImageUrl && imageUrls.indexOf(coverImageUrl) < 0) imageUrls.unshift(coverImageUrl);
      imageUrls = normalizeProjectImageUrls(imageUrls).slice(0, PROJECT_IMAGE_MAX_COUNT);
      assertProjectImagePayloadFits(imageUrls);
      return {
        title:requirePayload(payload, 'title', 'Project title'),
        fundId:requirePayload(payload, 'fundId', 'Fund'),
        summary:requirePayload(payload, 'summary', 'Summary'),
        story:String(payload.story || '').trim() || undefined,
        targetAmount:parseMoneyInput(payload.targetAmount),
        visibility:String(payload.visibility || 'PUBLIC').trim().toUpperCase(),
        endsAt:String(payload.endsAt || '').trim() || null,
        coverImageUrl:imageUrls[0] || coverImageUrl || undefined,
        imageUrls:imageUrls
      };
    }
    function resolveBetaParentMember(parentRef){
      var lookup = requirePayload({ parentRef:parentRef }, 'parentRef', 'Parent lookup');
      var query = buildQuery({ parentRef:lookup, limit:1 });
      return apiRequest('/api/admin/church-life/children-household' + query)
        .catch(function(err){
          if(err && (err.status === 404 || err.status === 405)) return apiRequest('/api/admin/church-life/household/children' + query);
          throw err;
        })
        .then(function(data){
          var parent = data && data.parent || null;
          if(parent && parent.memberPk) return parent;
          throw new Error('Parent was not found. Use phone, email, or member ID.');
        });
    }
    function normalizeChildrenImportHeader(value){
      return String(value || '').trim().toLowerCase().replace(/[^a-z0-9]+/g, ' ').trim();
    }
    function childrenImportColumn(headers, aliases){
      var normalized = aliases.map(normalizeChildrenImportHeader);
      for(var i=0;i<headers.length;i++) if(normalized.indexOf(headers[i]) >= 0) return i;
      return -1;
    }
    function parseChildrenImportCsv(text){
      var lines = String(text || '').replace(/\r\n/g, '\n').replace(/\r/g, '\n').split('\n').filter(function(line){ return String(line || '').trim(); });
      if(lines.length < 2) return [];
      var delimiter = [',',';','\t'].map(function(candidate){ return { candidate:candidate, count:parseCsvLine(lines[0], candidate).length }; }).sort(function(a,b){ return b.count - a.count; })[0].candidate;
      var headers = parseCsvLine(lines[0], delimiter).map(normalizeChildrenImportHeader);
      var cols = {
        parentRef:childrenImportColumn(headers, ['parent ref','parent','parent lookup','parent phone','parent email','parent member id','guardian','guardian phone','guardian email','phone','email']),
        childName:childrenImportColumn(headers, ['child name','child full name','children name','name of child','learner name','kid name','full name']),
        dateOfBirth:childrenImportColumn(headers, ['date of birth','dob','birth date','child date of birth','birthday']),
        schoolGrade:childrenImportColumn(headers, ['school grade','grade','class','child grade','age group'])
      };
      if(cols.parentRef < 0 || cols.childName < 0) throw new Error('CSV must include parent_ref or parent phone/email, and child_name.');
      return lines.slice(1).map(function(line, index){
        var cells = parseCsvLine(line, delimiter);
        return {
          rowNumber:index + 2,
          parentRef:String(cells[cols.parentRef] || '').trim(),
          childName:String(cells[cols.childName] || '').trim(),
          dateOfBirth:cols.dateOfBirth >= 0 ? String(cells[cols.dateOfBirth] || '').trim() : '',
          schoolGrade:cols.schoolGrade >= 0 ? String(cells[cols.schoolGrade] || '').trim() : ''
        };
      }).filter(function(row){ return row.parentRef || row.childName; });
    }

    function formPaymentModeCode(value){
      var mode = String(value || 'none').trim().toUpperCase();
      if(mode === 'FULL' || mode === 'CHECKOUT') return 'PAYSTACK';
      if(['PAYSTACK','POP','DEPOSIT','MANUAL','NONE'].indexOf(mode) >= 0) return mode;
      return 'NONE';
    }
    function formTypeCode(value){
      return String(value || 'custom').trim().toUpperCase().replace(/[^A-Z0-9]+/g, '_').replace(/^_+|_+$/g, '') || 'CUSTOM';
    }
    function betaFormFieldsPayload(value){
      var text = String(value || '').trim();
      if(text.charAt(0) === '['){
        try{
          var rows = JSON.parse(text);
          if(Array.isArray(rows)){
            return rows.map(function(row){
              if(!row || typeof row !== 'object') return null;
              var label = String(row.label || '').trim();
              if(!label) return null;
              var type = String(row.type || 'text').trim().toLowerCase();
              var options = arrayOf(row.options).map(function(option){ return String(option || '').trim(); }).filter(Boolean);
              var out = { label:label, type:type, required:!!row.required, options:BETA_FORM_CHOICE_TYPES.indexOf(type) >= 0 ? options : [] };
              if(type === 'grid') out.rows = arrayOf(row.rows).map(function(item){ return String(item || '').trim(); }).filter(Boolean);
              if(type === 'scale') out.max = Number(row.max) === 10 ? 10 : 5;
              if(row.showIf && String(row.showIf.field || '').trim() && String(row.showIf.value || '').trim()) out.showIf = { field:String(row.showIf.field).trim(), value:String(row.showIf.value).trim() };
              if(String(row.placeholder || '').trim()) out.placeholder = String(row.placeholder).trim();
              if(String(row.help || '').trim()) out.help = String(row.help).trim();
              return out;
            }).filter(Boolean);
          }
        }catch(_error){}
      }
      return text
        .split(/[\n,]+/)
        .map(function(item){ return item.trim(); })
        .filter(Boolean);
    }
    var BETA_FORM_FIELD_TYPES = [['text','Short answer'],['textarea','Paragraph'],['radio','Multiple choice'],['checkboxes','Checkboxes'],['select','Dropdown'],['grid','Grid'],['scale','Linear scale'],['date','Date'],['number','Number'],['email','Email'],['phone','Phone'],['file','File upload'],['checkbox','Consent']];
    var BETA_FORM_CHOICE_TYPES = ['select','radio','checkboxes','grid'];
    var BETA_FORM_TEMPLATE_FIELDS = {
      'event-registration':[{label:'Number attending',type:'number',required:true},{label:'Dietary needs',type:'text'},{label:'Emergency contact',type:'text',required:true}],
      'trip-camp':[{label:'Camper name',type:'text',required:true},{label:'Date of birth',type:'date',required:true},{label:'T-shirt size',type:'radio',options:['S','M','L','XL']},{label:'Medical notes',type:'textarea'},{label:'Emergency contact',type:'text',required:true},{label:'Transport needed',type:'checkbox'},{label:'I consent to the camp rules',type:'checkbox',required:true}],
      'volunteer-signup':[{label:'Where would you like to serve?',type:'select',options:['Ushering','Kids church','Worship','Media','Hospitality']},{label:'Availability',type:'text'},{label:'Notes',type:'textarea'}],
      'visitor-card':[{label:'How did you hear about us?',type:'text'},{label:'Prayer request',type:'textarea'},{label:'I would like a visit or a call',type:'checkbox'}],
      'project-pledge':[{label:'Amount pledged',type:'number',required:true},{label:'Pledge frequency',type:'select',options:['Once','Monthly']},{label:'Notes',type:'textarea'}],
      'custom':[]
    };
    function betaFormFieldRows(row){
      var raw = arrayOf(row && row.rawFields);
      if(raw.length){
        return raw.map(function(field){
          return { label:field.label || field.name, type:field.type || 'text', required:!!field.required, options:arrayOf(field.options), rows:arrayOf(field.rows), max:field.max || 5, placeholder:field.placeholder || '', help:field.help || '', showIf:field.showIf && field.showIf.field ? { field:field.showIf.field, value:field.showIf.value } : null };
        });
      }
      return betaFormFieldLabels(row).map(function(label){ return { label:label, type:'text', required:false, options:[] }; });
    }
    var BETA_FORM_FIELD_ICONS = { text:'ob-more', textarea:'ob-more', select:'ob-more', radio:'ob-more', checkboxes:'ob-more', grid:'ob-cal', scale:'ob-coins', file:'ob-cert', checkbox:'ob-cert', number:'ob-coins', date:'ob-cal', email:'ob-people', phone:'ob-people' };
    function betaFormFieldIcon(type){ return '<svg viewBox="0 0 64 60" aria-hidden="true"><use href="#' + (BETA_FORM_FIELD_ICONS[type] || 'ob-more') + '"/></svg>'; }
    function renderBetaFormFieldsEditor(form, field){
      var wrapper = make('section','beta-form-fields');
      var head = make('div','beta-form-fields__head');
      var copy = make('div');
      copy.appendChild(make('h3','', 'Questions'));
      copy.appendChild(make('p','', 'Name, email and phone are always asked. Tap a type to add a question, in the order people should answer.'));
      head.appendChild(copy);
      wrapper.appendChild(head);
      var palette = make('div','beta-form-fields__palette');
      BETA_FORM_FIELD_TYPES.forEach(function(type){
        var chip = make('button','beta-form-fields__type');
        chip.type = 'button';
        chip.setAttribute('data-add-type', type[0]);
        chip.innerHTML = betaFormFieldIcon(type[0]) + '<b>' + type[1] + '</b>';
        palette.appendChild(chip);
      });
      wrapper.appendChild(palette);
      var list = make('div','beta-form-fields__list rows');
      wrapper.appendChild(list);
      var empty = make('p','beta-form-fields__empty','No questions yet. Pick a template above or tap a type to add your first question.');
      wrapper.appendChild(empty);
      var hidden = make('input');
      hidden.type = 'hidden';
      hidden.name = field.name || 'fields';
      wrapper.appendChild(hidden);
      var fromTemplate = false;
      function rows(){ return Array.prototype.slice.call(list.querySelectorAll('[data-beta-field-row]')); }
      function sync(){
        var data = rows().map(function(row){
          var type = row.querySelector('[data-field-type]').value;
          var list = function(sel){ return String((row.querySelector(sel) || {}).value || '').split(/[\n,]+/).map(function(option){ return option.trim(); }).filter(Boolean); };
          return {
            label:String(row.querySelector('[data-field-label]').value || '').trim(),
            type:type,
            required:row.getAttribute('data-required') === '1',
            options:BETA_FORM_CHOICE_TYPES.indexOf(type) >= 0 ? list('[data-field-options]') : [],
            rows:type === 'grid' ? list('[data-field-rows]') : [],
            max:Number(row.querySelector('[data-field-max]').value) === 10 ? 10 : 5,
            placeholder:String(row.querySelector('[data-field-placeholder]').value || '').trim(),
            showIf:{ field:String(row.querySelector('[data-field-show-field]').value || '').trim(), value:String(row.querySelector('[data-field-show-value]').value || '').trim() }
          };
        });
        hidden.value = JSON.stringify(data);
        var labels = data.map(function(entry){ return entry.label; });
        rows().forEach(function(row, index){
          var type = row.querySelector('[data-field-type]').value;
          var required = row.getAttribute('data-required') === '1';
          var choice = BETA_FORM_CHOICE_TYPES.indexOf(type) >= 0;
          row.querySelector('[data-field-options]').hidden = !choice;
          row.querySelector('[data-field-options]').placeholder = type === 'grid' ? 'Columns, comma separated' : 'Choices, comma separated';
          row.querySelector('[data-field-rows]').hidden = type !== 'grid';
          row.querySelector('[data-field-max]').hidden = type !== 'scale';
          row.querySelector('[data-field-placeholder]').hidden = ['file','checkbox','grid','scale','radio','checkboxes','select'].indexOf(type) >= 0;
          var showField = row.querySelector('[data-field-show-field]');
          var current = String(showField.getAttribute('data-current') || showField.value || '');
          var slug = function(v){ return String(v || '').toLowerCase().replace(/[^a-z0-9]+/g,'-').replace(/^-+|-+$/g,''); };
          showField.innerHTML = '<option value="">Always shown</option>' + labels.map(function(label, i){ return i === index || !label ? '' : '<option value="' + label.replace(/"/g,'&quot;') + '"' + (slug(label) === slug(current) ? ' selected' : '') + '>Show when “' + label + '” is…</option>'; }).join('');
          showField.setAttribute('data-current', showField.value);
          row.querySelector('[data-field-show-value]').hidden = !showField.value;
          row.querySelector('.beta-form-fields__icon').innerHTML = betaFormFieldIcon(type);
          var pill = row.querySelector('[data-field-required]');
          pill.className = 'stw ' + (required ? 'ok' : 'off');
          pill.innerHTML = '<i class="ti ' + (required ? 'ti-circle-check' : 'ti-circle') + '"></i>' + (required ? 'Required' : 'Optional');
          row.querySelector('[data-field-up]').disabled = index === 0;
          row.querySelector('[data-field-down]').disabled = index === data.length - 1;
        });
        empty.hidden = data.length > 0;
      }
      function addRow(def){
        def = def || {};
        if(rows().length >= 30) return;
        var row = make('div','beta-form-fields__row');
        row.setAttribute('data-beta-field-row','');
        row.setAttribute('data-required', def.required ? '1' : '0');
        row.innerHTML = '<span class="beta-form-fields__icon"></span>'
          + '<span class="beta-form-fields__main"><input data-field-label class="beta-form-fields__label" placeholder="Question, e.g. Emergency contact" />'
          + '<small><select data-field-type aria-label="Answer type">' + BETA_FORM_FIELD_TYPES.map(function(type){ return '<option value="' + type[0] + '">' + type[1] + '</option>'; }).join('') + '</select>'
          + '<input data-field-options placeholder="Choices, comma separated" aria-label="Choices" hidden />'
          + '<input data-field-rows placeholder="Rows, comma separated" aria-label="Rows" hidden />'
          + '<select data-field-max aria-label="Scale" hidden><option value="5">1 to 5</option><option value="10">1 to 10</option></select>'
          + '<input data-field-placeholder placeholder="Hint (optional)" aria-label="Hint" />'
          + '<select data-field-show-field aria-label="Show when"></select><input data-field-show-value placeholder="…this answer" aria-label="Show when value" hidden /></small></span>'
          + '<button type="button" class="stw off" data-field-required aria-label="Toggle required">Optional</button>'
          + '<span class="beta-form-fields__tools"><button type="button" data-field-up aria-label="Move up"><i class="ti ti-arrow-up"></i></button><button type="button" data-field-down aria-label="Move down"><i class="ti ti-arrow-down"></i></button><button type="button" data-field-remove aria-label="Remove"><i class="ti ti-x"></i></button></span>';
        row.querySelector('[data-field-label]').value = def.label || '';
        row.querySelector('[data-field-type]').value = BETA_FORM_FIELD_TYPES.some(function(type){ return type[0] === def.type; }) ? def.type : 'text';
        row.querySelector('[data-field-options]').value = arrayOf(def.options).join(', ');
        row.querySelector('[data-field-rows]').value = arrayOf(def.rows).join(', ');
        row.querySelector('[data-field-max]').value = Number(def.max) === 10 ? '10' : '5';
        row.querySelector('[data-field-placeholder]').value = def.placeholder || '';
        row.querySelector('[data-field-show-field]').setAttribute('data-current', def.showIf && def.showIf.field ? def.showIf.field : '');
        row.querySelector('[data-field-show-value]').value = def.showIf && def.showIf.value ? def.showIf.value : '';
        list.appendChild(row);
        sync();
        if(def.focus) row.querySelector('[data-field-label]').focus();
      }
      wrapper.addEventListener('input', function(event){ if(event.target.closest('[data-beta-field-row]')) fromTemplate = false; sync(); });
      wrapper.addEventListener('change', sync);
      wrapper.addEventListener('click', function(event){
        var add = event.target.closest('[data-add-type]');
        if(add){ fromTemplate = false; addRow({ type:add.getAttribute('data-add-type'), label:'', focus:true }); return; }
        var row = event.target.closest('[data-beta-field-row]');
        if(!row) return;
        if(event.target.closest('[data-field-required]')){ row.setAttribute('data-required', row.getAttribute('data-required') === '1' ? '0' : '1'); fromTemplate = false; sync(); }
        else if(event.target.closest('[data-field-remove]')){ row.remove(); fromTemplate = false; sync(); }
        else if(event.target.closest('[data-field-up]') && row.previousElementSibling){ list.insertBefore(row, row.previousElementSibling); sync(); }
        else if(event.target.closest('[data-field-down]') && row.nextElementSibling){ list.insertBefore(row.nextElementSibling, row); sync(); }
      });
      var initial = typeof field.value === 'function' ? field.value() : field.value;
      if(typeof initial === 'string'){
        try{ initial = JSON.parse(initial); }
        catch(_error){ initial = String(initial).split(/[\n,]+/).map(function(label){ return { label:label.trim() }; }).filter(function(row){ return row.label; }); }
      }
      arrayOf(initial).forEach(addRow);
      sync();
      form.appendChild(wrapper);
      var templateSelect = form.querySelector('select[name="template"]');
      if(templateSelect){
        var fillFromTemplate = function(){
          if(rows().length && !fromTemplate) return;
          list.innerHTML = '';
          arrayOf(BETA_FORM_TEMPLATE_FIELDS[templateSelect.value]).forEach(addRow);
          fromTemplate = true;
          sync();
        };
        templateSelect.addEventListener('change', fillFromTemplate);
        if(!arrayOf(initial).length) fillFromTemplate();
      }
    }

    var liveActionHandlers = {
      recordGiving:function(payload){
        var fundId = requirePayload(payload, 'fundId', 'Fund');
        var donorMode = String(payload.donorMode || 'ANONYMOUS').trim().toUpperCase();
        var amount = parseMoneyInput(payload.amount);
        if(!amount || amount <= 0) throw new Error('Amount must be greater than zero.');
        var selectedFund = arrayOf(live.funds).find(function(row){
          return String(row.id || row.fundId || '').trim() === String(fundId);
        }) || null;
        var body = {
          fundId:fundId,
          amount:amount,
          donorMode:donorMode,
          donationDate:String(payload.donationDate || isoTodayLocal()).trim(),
          campusId:String(payload.campusId || '').trim() || undefined,
          notes:String(payload.notes || '').trim() || undefined
        };
        if(donorMode === 'NAMED'){
          body.donorName = requirePayload(payload, 'donorName', 'Donor name');
        }
        return apiRequest('/api/admin/manual-donations', { method:'POST', body:body }).then(function(data){
          var donorName = body.donorName || (donorMode === 'UNATTRIBUTED' ? 'Unattributed donation' : 'Anonymous donor');
          var fundLabel = selectedFund && (selectedFund.name || selectedFund.fundName || selectedFund.code) || 'selected fund';
          return {
            message:'Giving recorded.',
            refresh:true,
            receipt:{
              title:'Giving recorded',
              amount:amount,
              donor:donorName,
              fund:fundLabel,
              date:body.donationDate,
              search:(data && (data.reference || data.transaction && data.transaction.reference)) || (donorMode === 'NAMED' ? donorName : fundLabel),
              reference:data && (data.reference || data.transaction && data.transaction.reference || data.donation && data.donation.reference)
            }
          };
        });
      },
      createChurchForm:function(payload){
        var title = requirePayload(payload, 'title', 'Form title');
        var paymentMode = formPaymentModeCode(payload.paymentMode);
        var formId = String(payload.formId || '').trim();
        return apiRequest(formId ? ('/api/admin/forms/' + encodeURIComponent(formId)) : '/api/admin/forms', {
          method:formId ? 'PATCH' : 'POST',
          body:{
            title:title,
            formType:formTypeCode(payload.template),
            status:String(payload.status || 'DRAFT').trim().toUpperCase(),
            connectedTo:String(payload.connectedTo || '').trim() || undefined,
            paymentMode:paymentMode,
            amount:parseMoneyInput(payload.feeAmount),
            depositPercent:parseMoneyInput(payload.depositPercent),
            requirePaymentProof:paymentMode === 'POP' || paymentMode === 'DEPOSIT',
            fields:betaFormFieldsPayload(payload.fields),
            closesAt:String(payload.closesAt || '').trim() || '',
            allowEdit:String(payload.allowEdit || 'yes') !== 'no',
            currency:'ZAR',
            visibility:'PUBLIC'
          }
        }).then(function(data){
          var form = data && data.form;
          return {
            message:'Church form "' + (form && form.title || title) + '" ' + (formId ? 'updated' : 'saved') + (String(payload.status || 'DRAFT').toUpperCase() === 'PUBLISHED' ? ' · live, copy its link from the forms list.' : String(payload.status || 'DRAFT').toUpperCase() === 'PAUSED' ? ' · paused.' : ' as a draft · Publish it from the forms list when it is ready.'),
            refresh:true
          };
        });
      },
      createOrganizerForm:function(payload){
        var title = requirePayload(payload, 'title', 'Event title');
        var organizerName = requirePayload(payload, 'organizerName', 'Organizer name');
        var contactPhone = requirePayload(payload, 'contactPhone', 'Contact phone');
        var profile = live.profile || {};
        return apiRequest('/api/public/forms/organizer-requests', {
          method:'POST',
          body:{
            organizerName:organizerName,
            contactName:profile.fullName || profile.full_name || profile.name || organizerName,
            contactEmail:profile.email || undefined,
            contactPhone:contactPhone,
            organizationType:'MINISTRY',
            country:'South Africa',
            eventTitle:title,
            notes:[
              payload.template ? 'Template: ' + payload.template : '',
              payload.paymentMode ? 'Payment mode: ' + payload.paymentMode : '',
              payload.feeAmount ? 'Fee amount: ' + payload.feeAmount : '',
              payload.depositPercent ? 'Deposit percent: ' + payload.depositPercent : '',
              payload.bankAccountHolder ? 'Bank holder: ' + payload.bankAccountHolder : '',
              payload.notes || ''
            ].filter(Boolean).join('\n')
          }
        }).then(function(data){
          var accessUrl = data && data.data && data.data.accessUrl;
          return {
            message:'Organizer request saved for ' + organizerName + '. ' + (accessUrl ? 'Access link: ' + accessUrl : 'Verification is required before payments.'),
            refresh:true
          };
        });
      },
      shopAddItem:function(payload){
        if(!shopState.projectId) throw new Error('Open a project shop first (Projects → Shop).');
        var price = parseMoneyInput(requirePayload(payload, 'price', 'Selling price'));
        if(!(price > 0)) throw new Error('Selling price must be more than zero.');
        var unitCostRaw = String(payload.unitCost || '').trim();
        var variants = String(payload.variantsText || '').split(',').map(function(part){
          var bits = part.trim().split(/\s*x\s*/i);
          if(!bits[0]) return null;
          return { key:bits[0].trim(), label:bits[0].trim(), stock:bits[1] ? Number(bits[1]) : null };
        }).filter(Boolean);
        var photoPromise = payload.photo
          ? readFileAsDataUrl(payload.photo, 800 * 1024).catch(function(){ throw new Error('Photo must be an image under 800KB.'); })
          : Promise.resolve('');
        return photoPromise.then(function(photoUrl){
          var shopProject = arrayOf(live.projects).filter(function(row){ return String(row.id) === String(shopState.projectId); })[0] || null;
          var activeFund = arrayOf(live.funds).filter(function(fund){ return fund && fund.active !== false; })[0] || null;
          var salesFundId = String(payload.fundId || (shopProject && shopProject.fundId) || (activeFund && activeFund.id) || '').trim();
          if(!salesFundId) throw new Error('Create an active fund first, then add shop items.');
          return apiRequest('/api/admin/shop/items', {
            method:'POST',
            body:{
              fundId:salesFundId,
              projectId:shopState.projectId,
              name:requirePayload(payload, 'name', 'Item name'),
              price:price,
              unitCost:unitCostRaw ? parseMoneyInput(unitCostRaw) : null,
              variants:variants,
              fulfilment:String(payload.fulfilment || 'COLLECT').split(','),
              feeBearer:payload.feeBearer || 'BAKED',
              collectNote:String(payload.collectNote || '').trim(),
              impactNote:String(payload.impactNote || '').trim(),
              photoUrl:photoUrl || ''
            }
          });
        }).then(function(){
          betaShopRefresh();
          return 'Item added to the project shop.';
        });
      },
      editShopItem:function(payload){
        var itemId = requirePayload(payload, 'itemId', 'Shop item');
        var price = parseMoneyInput(requirePayload(payload, 'price', 'Selling price'));
        if(!(price > 0)) throw new Error('Selling price must be more than zero.');
        var unitCostRaw = String(payload.unitCost || '').trim();
        var variants = String(payload.variantsText || '').split(',').map(function(part){
          var bits = part.trim().split(/\s*x\s*/i);
          if(!bits[0]) return null;
          return { key:bits[0].trim(), label:bits[0].trim(), stock:bits[1] ? Number(bits[1]) : null };
        }).filter(Boolean);
        return apiRequest('/api/admin/project-items/' + encodeURIComponent(itemId), {
          method:'PATCH',
          body:{
            name:requirePayload(payload, 'name', 'Item name'),
            price:price,
            unitCost:unitCostRaw ? parseMoneyInput(unitCostRaw) : null,
            variants:variants,
            fulfilment:String(payload.fulfilment || 'COLLECT').split(','),
            collectNote:String(payload.collectNote || '').trim(),
            impactNote:String(payload.impactNote || '').trim()
          }
        }).then(function(){
          betaShopRefresh();
          return 'Shop item updated.';
        });
      },
      saveBudget:function(payload){
        var budgetAmount = parseMoneyInput(payload.budgetAmount);
        if(budgetAmount < 0) throw new Error('Budget amount must be zero or more.');
        return apiRequest('/api/admin/budgets', {
          method:'POST',
          body:{
            month:requirePayload(payload, 'month', 'Month'),
            category:requirePayload(payload, 'category', 'Category'),
            budgetAmount:budgetAmount,
            notes:String(payload.notes || '').trim()
          }
        }).then(function(){ return 'Budget saved as a draft for approval.'; });
      },
      budgetDocument:function(payload){
        function amount(name){ var value=parseMoneyInput(payload[name]); if(!isFinite(value)) throw new Error(name + ' must be a valid amount.'); return value; }
        var body={
          month:requirePayload(payload,'month','Month'), expectedIncome:amount('expectedIncome'), capitalBudget:amount('capitalBudget'),
          reserveContribution:amount('reserveContribution'), openingBalance:amount('openingBalance'), minimumReserve:amount('minimumReserve'),
          registrationNumber:String(payload.registrationNumber || '').trim(), resolutionReference:String(payload.resolutionReference || '').trim(),
          approvalMeetingDate:String(payload.approvalMeetingDate || '').trim(), assumptions:String(payload.assumptions || '').trim()
        };
        return apiRequest('/api/admin/budgets/document',{method:'PUT',body:body}).then(function(){ return 'Board budget details saved as a draft for approval.'; });
      },
      recordOtherIncome:function(payload){
        var amount = parseMoneyInput(payload.amount);
        if(!amount || amount <= 0) throw new Error('Income amount must be greater than zero.');
        return apiRequest('/api/admin/other-income', {
          method:'POST',
          body:{
            category:requirePayload(payload, 'category', 'Category'),
            payer:String(payload.payer || '').trim(),
            amount:amount,
            incomeDate:requirePayload(payload, 'incomeDate', 'Income date'),
            description:requirePayload(payload, 'description', 'Description'),
            reference:String(payload.reference || '').trim(),
            campusId:String(payload.campusId || '').trim() || undefined,
            source:'MANUAL'
          }
        }).then(function(){ return 'Income recorded.'; });
      },
      createGivingLink:function(payload){
        var fundId = requirePayload(payload, 'fundId', 'Fund');
        var amountType = String(payload.amountType || 'FIXED').trim().toUpperCase() === 'OPEN' ? 'OPEN' : 'FIXED';
        var body = {
          fundId:fundId,
          amountType:amountType,
          expiresInHours:Number(payload.expiresInHours || 48),
          maxUses:Number(payload.maxUses || 1),
          message:String(payload.message || '').trim() || undefined
        };
        if(amountType !== 'OPEN'){
          var amountFixed = parseMoneyInput(payload.amountFixed);
          if(!amountFixed || amountFixed <= 0) throw new Error('Fixed links need an amount greater than zero.');
          body.amountFixed = amountFixed;
        }
        return apiRequest('/api/giving-links', { method:'POST', body:body }).then(function(data){
          var shareUrl = data && data.data && data.data.shareUrl ? data.data.shareUrl : data && data.shareUrl;
          if(shareUrl && navigator.clipboard && navigator.clipboard.writeText){
            navigator.clipboard.writeText(shareUrl).catch(function(){});
          }
          return shareUrl ? 'Giving link created and copied.' : 'Giving link created.';
        });
      },
      recordExpense:function(payload){
        resolveExpenseCategory(payload);
        var amount = parseMoneyInput(payload.amount);
        var vatAmount = parseMoneyInput(payload.vatAmount);
        if(!amount || amount <= 0) throw new Error('Expense amount must be greater than zero.');
        if(vatAmount < 0 || vatAmount > amount) throw new Error('VAT amount must be zero or less than the expense amount.');
        return apiRequest('/api/admin/expenses', {
          method:'POST',
          body:{
            payee:requirePayload(payload, 'payee', 'Payee'),
            category:requirePayload(payload, 'category', 'Category'),
            amount:amount,
            vatAmount:vatAmount || 0,
            campusId:String(payload.campusId || '').trim() || undefined,
            description:String(payload.description || '').trim()
          }
        }).then(function(){ return 'Expense submitted for approval.'; });
      },
      editExpense:function(payload){
        resolveExpenseCategory(payload);
        var expenseId = requirePayload(payload, 'expenseId', 'Expense');
        var amount = parseMoneyInput(payload.amount);
        var vatAmount = parseMoneyInput(payload.vatAmount);
        if(!amount || amount <= 0) throw new Error('Expense amount must be greater than zero.');
        if(vatAmount < 0 || vatAmount > amount) throw new Error('VAT amount must be zero or less than the expense amount.');
        return apiRequest('/api/admin/expenses/' + encodeURIComponent(expenseId), {
          method:'PATCH',
          body:{
            version:Number(payload.version),
            payee:String(payload.payee || '').trim(),
            category:String(payload.category || '').trim(),
            amount:amount,
            vatAmount:vatAmount || 0,
            expenseDate:requirePayload(payload, 'expenseDate', 'Expense date'),
            reference:String(payload.reference || '').trim(),
            description:String(payload.description || '').trim(),
            notes:String(payload.notes || '').trim(),
            campusId:String(payload.campusId || '').trim() || undefined,
            source:'MANUAL'
          }
        }).then(function(){ return 'Expense updated and returned for approval.'; });
      },
      attachExpenseReceipt:function(payload){
        var expenseId = requirePayload(payload, 'expenseId', 'Expense');
        var file = payload.receiptFile;
        if(!file) throw new Error('Receipt file is required.');
        var fileName = String(file.name || 'expense-receipt');
        var mimeType = String(file.type || 'application/octet-stream');
        if(!/^(application\/pdf|image\/png|image\/jpeg|image\/webp)$/i.test(mimeType) && !/\.(pdf|png|jpe?g|webp)$/i.test(fileName)){
          throw new Error('Upload a PDF, PNG, JPG, or WebP receipt.');
        }
        return readFileAsDataUrl(file, 8 * 1024 * 1024).then(function(fileBase64){
          return apiRequest('/api/admin/expenses/' + encodeURIComponent(expenseId) + '/receipts', {
            method:'POST',
            body:{ fileName:fileName, mimeType:mimeType, fileBase64:fileBase64 }
          });
        }).then(function(){ return 'Receipt attached.'; });
      },
      registerAsset:function(payload){
        var quantity = Math.max(1, Math.floor(Number(payload.quantity || 1) || 1));
        var unitCost = parseMoneyInput(payload.unitCost);
        var assetId = String(payload.assetId || '').trim();
        if(unitCost < 0) throw new Error('Unit value must be zero or more.');
        var lifeYears = Number(String(payload.usefulLifeYears || '').replace(',', '.').trim() || 0);
        if(!isFinite(lifeYears) || lifeYears < 0) throw new Error('Useful life must be a number of years.');
        var usefulLifeMonths = lifeYears > 0 ? Math.max(1, Math.round(lifeYears * 12)) : null;
        var salvageValue = String(payload.salvageValue || '').trim() ? parseMoneyInput(payload.salvageValue) : 0;
        if(salvageValue < 0) throw new Error('The value left at the end must be zero or more.');
        if(salvageValue > unitCost * quantity) throw new Error('The value left at the end cannot be more than the asset cost.');
        return apiRequest(assetId ? ('/api/admin/assets/' + encodeURIComponent(assetId)) : '/api/admin/assets', {
          method:assetId ? 'PATCH' : 'POST',
          body:{
            name:requirePayload(payload, 'name', 'Asset name'),
            category:String(payload.category || '').trim(),
            quantity:quantity,
            unitCost:unitCost,
            location:String(payload.location || '').trim(),
            condition:String(payload.condition || 'GOOD').trim().toUpperCase(),
            purchaseDate:String(payload.purchaseDate || '').trim() || null,
            usefulLifeMonths:usefulLifeMonths,
            salvageValue:salvageValue,
            depreciationMethod:String(payload.depreciationMethod || 'STRAIGHT_LINE').trim().toUpperCase(),
            notes:String(payload.notes || '').trim()
          }
        }).then(function(){ return assetId ? 'Asset updated.' : 'Asset added.'; });
      },
      registerLiability:function(payload){
        var originalAmount = parseMoneyInput(payload.originalAmount);
        var outstandingAmount = parseMoneyInput(payload.outstandingAmount);
        var liabilityId = String(payload.liabilityId || '').trim();
        if(originalAmount < 0) throw new Error('Original amount must be zero or more.');
        if(outstandingAmount < 0) throw new Error('Outstanding amount must be zero or more.');
        if(originalAmount > 0 && outstandingAmount > originalAmount) throw new Error('Outstanding amount cannot exceed original amount.');
        return apiRequest(liabilityId ? ('/api/admin/liabilities/' + encodeURIComponent(liabilityId)) : '/api/admin/liabilities', {
          method:liabilityId ? 'PATCH' : 'POST',
          body:{
            name:requirePayload(payload, 'name', 'Liability name'),
            creditorName:String(payload.creditorName || '').trim(),
            category:String(payload.category || '').trim(),
            liabilityType:String(payload.liabilityType || 'OTHER').trim().toUpperCase(),
            originalAmount:originalAmount,
            outstandingAmount:outstandingAmount,
            dueDate:String(payload.dueDate || '').trim() || null,
            reference:String(payload.reference || '').trim(),
            description:String(payload.notes || '').trim(),
            notes:String(payload.notes || '').trim(),
            status:outstandingAmount > 0 ? 'OPEN' : 'SETTLED'
          }
        }).then(function(){ return liabilityId ? 'Liability updated.' : 'Liability added.'; });
      },
      confirmCashGivings:function(payload){
        if(String(payload.confirm || '').trim() !== 'yes') throw new Error('Choose the confirmation option to continue.');
        return apiRequest('/api/admin/cash-givings/bulk/confirm', { method:'POST', body:{} }).then(function(data){
          var count = Number(data && data.count || 0);
          return count ? formatCount(count) + ' cash record(s) approved.' : 'No pending cash records needed approval.';
        });
      },
      rejectCashGivings:function(payload){
        var note = requirePayload(payload, 'note', 'Reason');
        return apiRequest('/api/admin/cash-givings/bulk/reject', { method:'POST', body:{ note:note } }).then(function(data){
          var count = Number(data && data.count || 0);
          return count ? formatCount(count) + ' cash record(s) rejected.' : 'No pending cash records needed rejecting.';
        });
      },
      cashDeposit:function(payload){
        var amount = parseMoneyInput(payload.amount);
        if(!amount || amount <= 0) throw new Error('Deposit amount must be greater than zero.');
        var cashCountIds = String(payload.cashCountIds || '').split(',').map(function(value){ return value.trim(); }).filter(Boolean);
        return apiRequest('/api/admin/cash-deposits', {
          method:'POST',
          body:{
            amount:amount,
            depositDate:requirePayload(payload, 'depositDate', 'Deposit date'),
            coverageStart:requirePayload(payload, 'coverageStart', 'Cash coverage start'),
            coverageEnd:requirePayload(payload, 'coverageEnd', 'Cash coverage end'),
            bankReference:String(payload.bankReference || '').trim() || undefined,
            sourceAccountName:String(payload.sourceAccountName || '').trim() || undefined,
            cashCountIds:cashCountIds,
            // only auto-match when no counts were hand-picked, otherwise the picked ones get overridden
            autoMatch:cashCountIds.length === 0
          }
        }).then(function(){
          selectedCashCountIds.clear();
          return cashCountIds.length ? 'Cash deposit created from ' + formatCount(cashCountIds.length) + ' approved count' + (cashCountIds.length === 1 ? '' : 's') + '.' : 'Cash deposit created. Recorded cash for the dates was subtracted automatically.';
        });
      },
      assignHelp:function(payload){
        var helpId = String(payload.helpId || '').trim();
        var who = String(payload.assignedMemberPk || '').trim();
        if(!helpId) throw new Error('Open this from a request row.');
        if(!who) throw new Error('Choose who goes.');
        return apiRequest('/api/admin/church-life/help-requests/' + encodeURIComponent(helpId), { method:'PATCH', body:{ assignedMemberPk:who } })
          .then(function(out){ return (out && out.message) || 'Assigned.'; });
      },
      cashDepositExplain:function(payload){
        var depositId = String(payload.depositId || '').trim();
        if(!depositId) throw new Error('Open this from a deposit row.');
        var allocationType = String(payload.allocationType || 'UNRECORDED_CASH').trim().toUpperCase();
        var amount = parseMoneyInput(payload.amount);
        if(!Number.isFinite(amount) || (allocationType === 'ADJUSTMENT' ? amount === 0 : amount <= 0)){
          throw new Error(allocationType === 'ADJUSTMENT' ? 'Enter an amount, positive or negative.' : 'Enter an amount greater than zero.');
        }
        var fundId = String(payload.fundId || '').trim();
        if(allocationType !== 'ADJUSTMENT' && !fundId) throw new Error('Choose the fund this giving belongs to.');
        var body = { allocationType:allocationType, amount:amount, description:String(payload.description || '').trim() };
        if(allocationType !== 'ADJUSTMENT'){
          body.fundId = fundId;
          var donationDate = String(payload.donationDate || '').trim();
          if(donationDate) body.donationDate = donationDate;
          var donorName = String(payload.donorName || '').trim();
          if(donorName) body.donorName = donorName;
        }
        return apiRequest('/api/admin/cash-deposits/' + encodeURIComponent(depositId) + '/allocations', { method:'POST', body:body })
          .then(function(){ return 'Explanation saved. If the deposit now balances, Reconcile appears on the row.'; });
      },
      createFund:function(payload){
        var fundId = String(payload.fundId || '').trim();
        return apiRequest(fundId ? ('/api/funds/' + encodeURIComponent(fundId)) : '/api/funds', {
          method:fundId ? 'PATCH' : 'POST',
          body:{
            name:requirePayload(payload, 'name', 'Fund name'),
            code:String(payload.code || '').trim() || undefined,
            active:String(payload.active || 'true') === 'true',
            illo:String(payload.illo || '').trim() || null,
            monthlyTarget:String(payload.monthlyTarget || '').trim() ? (parseMoneyInput(payload.monthlyTarget) || String(payload.monthlyTarget).trim()) : null
          }
        }).then(function(){ return fundId ? 'Fund updated.' : 'Fund created.'; });
      },
      generateQr:function(payload){
        var query = buildQuery({
          fundId:requirePayload(payload, 'fundId', 'Fund'),
          campusId:String(payload.campusId || '').trim(),
          amount:parseMoneyInput(payload.amount) || ''
        });
        return apiRequest('/api/churches/me/qr' + query).then(function(data){
          var link = String(data && (data.webLink || data.deepLink || data.qr && data.qr.value) || '').trim();
          if(link && navigator.clipboard && navigator.clipboard.writeText){
            navigator.clipboard.writeText(link).catch(function(){});
          }
          return link ? 'QR link generated and copied.' : 'QR generated.';
        });
      },
      serviceCheckInQr:function(payload){
        var serviceId = requirePayload(payload, 'serviceId', 'Service');
        return apiRequest('/api/admin/church-life/services/' + encodeURIComponent(serviceId) + '/check-in-link')
          .then(function(data){ return runCheckInQrAction(data, payload.qrAction); });
      },
      permanentCheckInQr:function(payload){
        return apiRequest('/api/admin/church-life/check-in-link')
          .then(function(data){ return runCheckInQrAction(data, payload.qrAction); });
      },
      verifyPaystackAccount:function(payload){
        var body = {
          bankCode:requirePayload(payload, 'bankCode', 'Bank code'),
          accountNumber:requirePayload(payload, 'accountNumber', 'Account number')
        };
        return apiRequest('/api/churches/paystack/resolve-account', { method:'POST', body:body }).then(function(data){
          var account = data && (data.account || {});
          var accountName = account.accountName || data && data.accountName || '';
          return accountName ? 'Verified: ' + accountName : 'Paystack account verified.';
        });
      },
      testSms:function(payload){
        var phone = requirePayload(payload, 'phone', 'Mobile number');
        return apiRequest('/api/admin/messaging/test-sms', { method:'POST', body:{ phone:phone } }).then(function(data){
          if(!(data && data.ok)) throw new Error((data && data.error) || 'The SMS was not accepted.');
          return { message:'Test SMS sent through ' + String(data.provider || 'the gateway') + (data.providerMessageId ? ' · reference ' + data.providerMessageId : '') + '.', refresh:false };
        });
      },
      connectPaystack:function(payload){
        var bankCode = String(payload.bankCode || '').trim();
        var accountNumber = String(payload.accountNumber || '').trim();
        var body = bankCode && accountNumber ? { settlementBank:bankCode, accountNumber:accountNumber } : {};
        var businessName = String(payload.businessName || '').trim();
        if(businessName) body.businessName = businessName;
        return apiRequest('/api/churches/paystack/connect', { method:'POST', body:body }).then(function(data){
          var subaccountCode = data && (data.subaccountCode || data.subaccount && data.subaccount.subaccountCode) || '';
          return subaccountCode ? 'Paystack connected: ' + subaccountCode : 'Paystack connected.';
        });
      },
      disconnectPaystack:function(payload){
        if(String(payload.confirm || '').trim() !== 'yes') return { message:'Paystack left connected.', refresh:false };
        return betaConfirm('Disconnect Paystack for this church?', { title:'Disconnect Paystack', confirmText:'Disconnect', danger:true }).then(function(ok){
          if(!ok) return { message:'Cancelled.', refresh:false };
          return apiRequest('/api/churches/paystack/disconnect', { method:'POST', body:{} }).then(function(){
            return 'Paystack disconnected.';
          });
        });
      },
      startRecurring:function(payload){
        var amount = parseMoneyInput(payload.amount);
        var cycles = Number(payload.cycles || 0);
        if(!amount || amount <= 0) throw new Error('Recurring amount must be greater than zero.');
        if(!Number.isInteger(cycles) || cycles < 0) throw new Error('Cycles must be zero or greater.');
        return apiRequest('/api/recurring-givings', {
          method:'POST',
          body:{
            fundId:requirePayload(payload, 'fundId', 'Fund'),
            amount:amount,
            frequency:requirePayload(payload, 'frequency', 'Frequency'),
            billingDate:requirePayload(payload, 'billingDate', 'Billing date'),
            cycles:cycles,
            notes:String(payload.notes || '').trim() || undefined
          }
        }).then(function(data){
          var checkoutUrl = String(data && (data.checkoutUrl || data.redirectUrl || data.url || data.data && (data.data.checkoutUrl || data.data.redirectUrl)) || '').trim();
          if(checkoutUrl) window.open(checkoutUrl, '_blank', 'noopener,noreferrer');
          return checkoutUrl ? 'Recurring setup opened.' : 'Recurring setup started.';
        });
      },
      savePayrollEmployee:function(payload){
        var fullName = requirePayload(payload, 'fullName', 'Full name');
        var baseSalary = parseMoneyInput(payload.baseSalary);
        var employeeId = String(payload.employeeId || '').trim();
        if(baseSalary < 0) throw new Error('Enter a valid salary.');
        var body = {
            memberId:String(payload.memberId || '').trim(),
            campusId:String(payload.campusId || '').trim() || undefined,
            employeeNumber:String(payload.employeeNumber || '').trim(),
            fullName:fullName,
            roleTitle:String(payload.roleTitle || '').trim(),
            baseSalary:baseSalary,
            payType:String(payload.payType || 'MONTHLY').trim().toUpperCase(),
            idNumber:String(payload.idNumber || '').trim(),
            dateOfBirth:String(payload.dateOfBirth || '').trim(),
            taxNumber:String(payload.taxNumber || '').trim(),
            uifNumber:String(payload.uifNumber || '').trim(),
            medicalDependants:Number(payload.medicalDependants || 0),
            retirementEmployee:parseMoneyInput(payload.retirementEmployee),
            email:String(payload.email || '').trim(),
            phone:String(payload.phone || '').trim(),
            bankName:String(payload.bankName || '').trim(),
            bankAccountHolder:String(payload.bankAccountHolder || '').trim(),
            bankAccountNumber:String(payload.bankAccountNumber || '').trim(),
            bankBranchCode:String(payload.bankBranchCode || '').trim(),
            payeExempt:payload.payeExempt === true,
            uifExempt:payload.uifExempt === true,
            sdlExempt:payload.sdlExempt === true,
            status:String(payload.status || 'ACTIVE').trim().toUpperCase()
        };
        var send = function(){ return apiRequest(employeeId ? ('/api/admin/payroll/employees/' + encodeURIComponent(employeeId)) : '/api/admin/payroll/employees', { method:employeeId ? 'PATCH' : 'POST', body:body }); };
        // staff beyond the plan's cost R25 a month each: say so and save only on a yes
        return send().catch(function(err){
          if(!err || err.code !== 'PAYROLL_CHARGE_CONFIRM') throw err;
          return betaConfirm(err.message, { title:'An extra payroll employee', confirmText:'Add them · R25 a month' }).then(function(ok){
            if(!ok) throw new Error('Employee not added.');
            body.acceptPayrollCharge = true;
            return send();
          });
        }).then(function(){ return employeeId ? 'Payroll employee updated.' : 'Payroll employee saved.'; });
      },
      createPayrollRun:function(payload){
        return apiRequest('/api/admin/payroll/runs', {
          method:'POST',
          body:{
            title:String(payload.title || '').trim(),
            periodStart:requirePayload(payload, 'periodStart', 'Period start'),
            periodEnd:requirePayload(payload, 'periodEnd', 'Period end'),
            payDate:requirePayload(payload, 'payDate', 'Pay date'),
            notes:String(payload.notes || '').trim(),
            sdlEnabled:payload.sdlEnabled === true
          }
        }).then(function(){ return 'Draft payroll run created.'; });
      },
      markPayrollPaid:function(payload){
        var runId = requirePayload(payload, 'runId', 'Approved payroll run');
        return apiRequest('/api/admin/payroll/runs/' + encodeURIComponent(runId) + '/mark-paid', { method:'PATCH', body:{} }).then(function(){
          return 'Payroll run marked paid.';
        });
      },
      exportPayrollBankBatch:function(payload){
        var runId = requirePayload(payload, 'runId', 'Payroll run');
        return downloadAuthenticatedText('/api/admin/payroll/runs/' + encodeURIComponent(runId) + '/bank-batch.csv', 'payroll-bank-batch-' + runId + '.csv', 'text/csv;charset=utf-8').then(function(){
          return { message:'Payroll bank batch CSV downloaded.', refresh:false };
        });
      },
      generateEmp201:function(payload){
        var month = requirePayload(payload, 'month', 'Payroll month');
        return apiRequest('/api/admin/payroll/emp201', {
          method:'POST',
          body:{ month:month + '-01', notes:String(payload.notes || '').trim() || undefined }
        }).then(function(data){
          var emp201 = data && data.emp201 || {};
          var emp201Id = String(emp201.id || '').trim();
          if(payload.downloadCsv === true && emp201Id){
            return downloadAuthenticatedText('/api/admin/payroll/emp201/' + encodeURIComponent(emp201Id) + '/export.csv', 'emp201-' + month + '.csv', 'text/csv;charset=utf-8').then(function(){
              return { message:'EMP201 generated and CSV downloaded.', refresh:true };
            });
          }
          return 'EMP201 generated.';
        });
      },
      importStatement:function(payload){
        var files = arrayOf(payload.statementFiles).filter(Boolean);
        if(!files.length && payload.statementFile) files = [payload.statementFile];
        if(!files.length) throw new Error('Statement file is required.');
        var messages = [];
        return files.reduce(function(chain, file){
          return chain.then(function(){ return importOneStatementFile(file); }).then(function(outcome){ if(outcome && outcome.message) messages.push(outcome.message); });
        }, Promise.resolve()).then(function(){
          if(!messages.length) return { message:'Statement import cancelled.', refresh:false };
          return messages.join(' ');
        });
      },
      loadStatement:function(payload){
        return apiRequest('/api/admin/statements/summary' + statementQuery(payload)).then(function(data){
          var summary = data && data.summary || {};
          var expenses = data && data.expenses && data.expenses.summary || {};
          return 'Statement loaded: ' + formatMoney(firstNumber([summary.netReceivedTotal], 0)) + ' net, ' + formatMoney(firstNumber([expenses.expenseTotal], 0)) + ' expenses.';
        });
      },
      exportStatement:function(payload){
        var from = String(payload.from || 'from').trim() || 'from';
        var to = String(payload.to || 'to').trim() || 'to';
        return downloadAuthenticatedText('/api/admin/statements/export' + statementQuery(payload), 'statement-' + from + '-to-' + to + '.csv', 'text/csv;charset=utf-8').then(function(){
          return { message:'Statement CSV downloaded.', refresh:false };
        });
      },
      statementPdf:function(payload){
        var from = String(payload.from || 'from').trim() || 'from';
        var to = String(payload.to || 'to').trim() || 'to';
        return downloadAuthenticatedFile('/api/admin/statements/pdf' + statementQuery(payload), 'statement-' + from + '-to-' + to + '.pdf').then(function(){
          return { message:'Statement PDF downloaded.', refresh:false };
        });
      },
      viewStatement:function(payload){
        return openStatementViewer(payload, false).then(function(){
          return { message:'Statement opened.', refresh:false };
        });
      },
      statementPrint:function(payload){
        return openStatementViewer(payload, true).then(function(){
          return { message:'Statement opened for printing.', refresh:false };
        });
      },
      exportTransactions:function(){
        return downloadAuthenticatedText('/api/admin/dashboard/transactions/export' + buildQuery({ limit:5000 }), 'transactions-' + isoTodayLocal() + '.csv', 'text/csv;charset=utf-8').then(function(){
          return { message:'Transactions CSV downloaded.', refresh:false };
        });
      },
      exportMembers:function(payload){
        var type = String(payload.profileType || 'ALL').trim().toUpperCase();
        var rows = arrayOf(live.profiles).filter(function(row){
          if(type === 'MEMBER') return !profileIsVisitor(row);
          if(type === 'VISITOR') return profileIsVisitor(row);
          return true;
        });
        exportPeopleCsv(rows, (type === 'VISITOR' ? 'visitors' : type === 'MEMBER' ? 'members' : 'people') + '-' + isoTodayLocal() + '.csv');
        return { message:'People CSV downloaded.', refresh:false };
      },
      importMembersPreview:function(payload){
        return memberImportPayload(payload).then(function(body){
          return apiRequest('/api/admin/church-life/member-profiles/import/preview', { method:'POST', body:body });
        }).then(function(data){
          var summary = data && data.summary || {};
          return 'Preview ready: ' + formatCount(firstNumber([summary.willCreate, summary.create],0)) + ' create, ' + formatCount(firstNumber([summary.willUpdate, summary.update],0)) + ' update, ' + formatCount(firstNumber([summary.skipped, summary.willSkip],0)) + ' skip.';
        });
      },
      importMembersExecute:function(payload){
        return memberImportPayload(payload).then(function(body){
          return apiRequest('/api/admin/church-life/member-profiles/import/execute', { method:'POST', body:body });
        }).then(function(data){
          var summary = data && data.summary || {};
          return 'Import complete: ' + formatCount(firstNumber([summary.created],0)) + ' created, ' + formatCount(firstNumber([summary.updated],0)) + ' updated, ' + formatCount(firstNumber([summary.failed],0)) + ' failed.';
        });
      },
      exportPayrollTaxCsv:function(payload){
        var taxYear = Number(requirePayload(payload, 'taxYear', 'Tax year'));
        return downloadAuthenticatedText('/api/admin/payroll/tax-certificates/export.csv' + buildQuery({ taxYear:taxYear }), 'payroll-tax-certificates-' + taxYear + '.csv', 'text/csv;charset=utf-8').then(function(){
          return { message:'Payroll tax certificate CSV downloaded.', refresh:false };
        });
      },
      generatePayrollTaxCertificates:function(payload){
        var taxYear = Number(requirePayload(payload, 'taxYear', 'Tax year'));
        return apiRequest('/api/admin/payroll/tax-certificates/generate', {
          method:'POST',
          body:{ taxYear:taxYear }
        }).then(function(data){
          var certificates = arrayOf(data && data.certificates);
          return formatCount(certificates.length) + ' payroll tax certificate(s) generated.';
        });
      },
      exportIt3d:function(payload){
        var taxYear = Number(requirePayload(payload, 'taxYear', 'Tax year'));
        return downloadAuthenticatedText('/api/admin/section18a/it3d/export.csv' + buildQuery({ taxYear:taxYear }), 'section18a-it3d-draft-' + taxYear + '.csv', 'text/csv;charset=utf-8').then(function(){
          return { message:'IT3(d) draft export downloaded.', refresh:false };
        });
      },
      exportIt3dBrs:function(payload){
        var taxYear = Number(requirePayload(payload, 'taxYear', 'Tax year'));
        return downloadAuthenticatedText('/api/admin/section18a/it3d/export.psv' + buildQuery({ taxYear:taxYear }), 'section18a-it3d-brs-' + taxYear + '.psv', 'text/plain;charset=utf-8').then(function(){
          return { message:'IT3(d) BRS file downloaded.', refresh:false };
        });
      },
      annualSummary:function(payload){
        var year = Number(requirePayload(payload, 'year', 'Year'));
        return apiRequest('/api/admin/reports/annual-summary' + buildQuery({ year:year })).then(function(data){
          var summary = data && data.summary || {};
          return String(year) + ': ' + formatMoney(firstNumber([summary.income],0)) + ' income, ' + formatMoney(firstNumber([summary.expenses],0)) + ' expenses, ' + formatMoney(firstNumber([summary.net],0)) + ' net.';
        });
      },
      updateIt3dDonor:function(payload){
        var donorKey = requirePayload(payload, 'donorKey', 'Donor');
        var taxYear = Number(requirePayload(payload, 'taxYear', 'Tax year'));
        return apiRequest('/api/admin/section18a/donors/' + encodeURIComponent(donorKey), {
          method:'PATCH',
          body:{
            taxYear:taxYear,
            taxReference:String(payload.taxReference || '').trim() || null,
            identificationNumber:String(payload.identificationNumber || '').trim() || null,
            addressLine1:String(payload.addressLine1 || '').trim() || null,
            addressLine2:String(payload.addressLine2 || '').trim() || null,
            suburb:String(payload.suburb || '').trim() || null,
            city:String(payload.city || '').trim() || null,
            province:String(payload.province || '').trim() || null,
            postalCode:String(payload.postalCode || '').trim() || null,
            country:String(payload.country || '').trim() || null
          }
        }).then(function(){ return { message:'18A donor tax details saved.', refresh:true }; });
      },
      createHousehold:function(payload){
        var profiles = arrayOf(live.profiles);
        var digits = function(v){ return String(v || '').replace(/\D/g, ''); };
        var picks = String(payload.members || '').split(/\n+/).map(function(line){ return line.trim(); }).filter(Boolean).map(function(line){
          var d = digits(line);
          var hit = profiles.find(function(p){ return d.length >= 9 && digits(p.phone).slice(-9) === d.slice(-9); }) || profiles.find(function(p){ return String(p.fullName || p.name || '').trim().toLowerCase() === line.toLowerCase(); });
          if(!hit) throw new Error('No member matches "' + line + '". Use the name exactly as it appears in People, or their phone number.');
          return String(hit.memberPk || hit.id);
        });
        var head = String(payload.headMemberPk || '').trim();
        var memberPks = (head ? [head] : []).concat(picks).filter(function(v, i, a){ return v && a.indexOf(v) === i; });
        if(!memberPks.length) throw new Error('Pick the head of the household or list at least one member.');
        live.households = null;
        return apiRequest('/api/admin/households', { method:'POST', body:{ name:payload.name, headMemberPk:head || memberPks[0], memberPks:memberPks, addressLine1:payload.addressLine1, suburb:payload.suburb, city:payload.city, postalCode:payload.postalCode } }).then(function(data){
          live.households = data;
          return { message:data.message || 'Household saved.', refresh:true };
        });
      },
      addMember:function(payload){
        var phone = String(payload.phone || '').trim();
        var email = String(payload.email || '').trim();
        if(!phone && !email) throw new Error('Phone or email is required.');
        var memberBody = {
          fullName:requirePayload(payload, 'fullName', 'Full name'),
          phone:phone || null,
          email:email || null,
          dateOfBirth:requirePayload(payload, 'dateOfBirth', 'Date of birth'),
          country:requirePayload(payload, 'country', 'Country'),
          taxReference:String(payload.taxReference || '').trim() || null,
          identificationNumber:String(payload.identificationNumber || '').trim() || null,
          occupation:requirePayload(payload, 'occupation', 'Occupation'),
          emergencyContactName:requirePayload(payload, 'emergencyContactName', 'Emergency contact'),
          emergencyContactPhone:requirePayload(payload, 'emergencyContactPhone', 'Emergency phone'),
          emergencyContactRelation:requirePayload(payload, 'emergencyContactRelation', 'Emergency relation'),
          whatsappNumber:String(payload.whatsappNumber || '').trim() || phone || null,
          baptismStatus:String(payload.baptismStatus || 'UNKNOWN').trim().toUpperCase()
        };
        if(payload.whatsappOptIn === true) memberBody.whatsappOptIn = true;
        if(payload.consentContact === true) memberBody.consentContact = true;
        if(payload.consentData === true) memberBody.consentData = true;
        var sendMember = function(){ return apiRequest('/api/admin/church-life/check-ins/register-member', { method:'POST', body:memberBody }); };
        // one person, one record: someone with this name is already here, so ask before making a second record
        return sendMember().catch(function(err){
          if(!err || err.code !== 'SAME_NAME_EXISTS') throw err;
          return betaConfirm(err.message, { title:'Already in the church?', confirmText:'Add as a different person' }).then(function(ok){
            if(!ok) throw new Error('Not added. Open People and add the number or email to their record.');
            memberBody.createAnyway = true;
            return sendMember();
          });
        }).then(function(data){
          return data && data.existing ? 'Member updated.' : 'Member registered.';
        });
      },
      editMemberProfile:function(payload){
        var memberPk = requirePayload(payload, 'memberPk', 'Person');
        var ministryTags = String(payload.ministryTags || '').split(',').map(function(item){ return item.trim(); }).filter(Boolean);
        return apiRequest('/api/admin/church-life/member-profiles/' + encodeURIComponent(memberPk), {
          method:'PUT',
          body:{
            fullName:requirePayload(payload, 'fullName', 'Full name'),
            phone:String(payload.phone || '').trim() || null,
            email:String(payload.email || '').trim() || null,
            alternatePhone:String(payload.alternatePhone || '').trim() || null,
            alternateEmail:String(payload.alternateEmail || '').trim() || null,
            joinDate:String(payload.joinDate || '').trim() || null,
            householdName:String(payload.householdName || '').trim() || null,
            householdRole:String(payload.householdRole || '').trim() || null,
            addressLine1:String(payload.addressLine1 || '').trim() || null,
            suburb:String(payload.suburb || '').trim() || null,
            city:String(payload.city || '').trim() || null,
            province:String(payload.province || '').trim() || null,
            postalCode:String(payload.postalCode || '').trim() || null,
            country:String(payload.country || '').trim() || null,
            taxReference:String(payload.taxReference || '').trim() || null,
            identificationNumber:String(payload.identificationNumber || '').trim() || null,
            whatsappNumber:String(payload.whatsappNumber || '').trim() || null,
            whatsappOptIn:payload.whatsappOptIn === true,
            consentContact:payload.consentContact === true,
            consentData:payload.consentData === true,
            occupation:String(payload.occupation || '').trim() || null,
            emergencyContactName:String(payload.emergencyContactName || '').trim() || null,
            emergencyContactPhone:String(payload.emergencyContactPhone || '').trim() || null,
            emergencyContactRelation:String(payload.emergencyContactRelation || '').trim() || null,
            baptismStatus:String(payload.baptismStatus || 'UNKNOWN').trim().toUpperCase(),
            ministryTags:ministryTags,
            notes:String(payload.notes || '').trim() || null
          }
        }).then(function(res){ var vs = (res && res.volunteerSync) || {}; var msg = 'Member profile saved.'; if(arrayOf(vs.joined).length) msg += ' Added to the ' + vs.joined.join(', ') + ' team.'; if(arrayOf(vs.ended).length) msg += ' Removed from the ' + vs.ended.join(', ') + ' team.'; return msg; });
      },
      certs:function(payload){
        return apiRequest('/api/admin/section18a/certificates', {
          method:'POST',
          body:{
            donorKey:requirePayload(payload, 'donorKey', 'Donor'),
            taxYear:Number(requirePayload(payload, 'taxYear', 'Tax year'))
          }
        }).then(function(){ return 'Section 18A certificate issued.'; });
      },
      recordPledge:function(payload){
        var pledgedAmount = parseMoneyInput(payload.pledgedAmount);
        if(!pledgedAmount || pledgedAmount <= 0) throw new Error('Pledge amount must be greater than zero.');
        return apiRequest('/api/admin/pledges', {
          method:'POST',
          body:{
            fundId:requirePayload(payload, 'fundId', 'Fund'),
            memberId:String(payload.memberId || '').trim() || undefined,
            donorName:requirePayload(payload, 'donorName', 'Donor name'),
            donorEmail:String(payload.donorEmail || '').trim(),
            donorPhone:String(payload.donorPhone || '').trim(),
            pledgedAmount:pledgedAmount,
            startDate:String(payload.startDate || '').trim() || isoTodayLocal(),
            targetDate:String(payload.targetDate || '').trim() || null,
            notes:String(payload.notes || '').trim()
          }
        }).then(function(){ return 'Pledge recorded.'; });
      },
      broadcast:function(payload){
        return apiRequest('/api/admin/church-life/broadcasts', {
          method:'POST',
          body:{
            title:requirePayload(payload, 'title', 'Title'),
            body:requirePayload(payload, 'body', 'Message'),
            segmentKey:String(payload.segmentKey || 'ALL_MEMBERS').trim().toUpperCase(),
            channels:['IN_APP'],
            idempotencyKey:String(Date.now()) + '-' + Math.random().toString(16).slice(2)
          }
        }).then(function(){ return 'Broadcast sent.'; });
      },
      createBroadcastAudience:function(payload){
        var segmentKey = String(payload.segmentKey || 'ALL_MEMBERS').trim().toUpperCase();
        var body = {
          name:requirePayload(payload, 'name', 'Name'),
          description:String(payload.description || '').trim() || undefined,
          segmentKey:segmentKey
        };
        if(segmentKey === 'TAG') body.segmentTag = requirePayload(payload, 'segmentTag', 'Tag');
        return apiRequest('/api/admin/church-life/broadcast-audiences', { method:'POST', body:body }).then(function(){
          return 'Broadcast audience saved.';
        });
      },
      createBroadcastTemplate:function(payload){
        var defaultSegmentKey = String(payload.defaultSegmentKey || 'ALL_MEMBERS').trim().toUpperCase();
        var body = {
          name:requirePayload(payload, 'name', 'Name'),
          title:requirePayload(payload, 'title', 'Title'),
          body:requirePayload(payload, 'body', 'Message'),
          defaultSegmentKey:defaultSegmentKey
        };
        if(defaultSegmentKey === 'TAG') body.defaultSegmentTag = requirePayload(payload, 'defaultSegmentTag', 'Default tag');
        return apiRequest('/api/admin/church-life/broadcast-templates', { method:'POST', body:body }).then(function(){
          return 'Broadcast template saved.';
        });
      },
      recordDecision:function(payload){
        return apiRequest('/api/admin/church-life/new-converts/decision', {
          method:'POST',
          body:{ memberRef:requirePayload(payload, 'memberRef', 'Who') }
        }).then(function(data){
          var who = data && data.member && data.member.fullName || 'them';
          return data && data.newConvert && data.newConvert.alreadyRecorded ? who + ' was already recorded.' : 'Decision recorded for ' + who + '.';
        });
      },
      createFollowup:function(payload){
        var memberRef = String(payload.memberRef || '').trim();
        var visitorName = String(payload.visitorName || '').trim();
        if(!memberRef && !visitorName) throw new Error('Add a member ref or visitor name.');
        return apiRequest('/api/admin/church-life/followups', {
          method:'POST',
          body:{
            title:requirePayload(payload, 'title', 'Title'),
            followupType:'CARE',
            memberRef:memberRef || null,
            visitorName:memberRef ? null : visitorName || null,
            dueAt:String(payload.dueAt || '').trim() || null,
            details:String(payload.details || '').trim() || null
          }
        }).then(function(){ return 'Care follow-up created.'; });
      },
      runAutoFollowups:function(payload){
        var limitPerRule = Math.max(1, Math.min(500, Number(payload.limitPerRule || 100)));
        return apiRequest('/api/admin/church-life/auto-followups/run', {
          method:'POST',
          body:{ limitPerRule:limitPerRule }
        }).then(function(){ return 'Auto follow-ups generated.'; });
      },
      createService:function(payload){
        var serviceDate = requirePayload(payload, 'serviceDate', 'Service date');
        var startsAt = String(payload.startsAtTime || '').trim() ? buildIsoDateTime(serviceDate, payload.startsAtTime) : null;
        var endsAt = String(payload.endsAtTime || '').trim() ? buildIsoDateTime(serviceDate, payload.endsAtTime) : null;
        if(endsAt && !startsAt) throw new Error('Add a start time before the end time.');
        if(startsAt && endsAt && new Date(endsAt).getTime() < new Date(startsAt).getTime()) throw new Error('End time must be after start time.');
        return apiRequest('/api/admin/church-life/services', {
          method:'POST',
          body:{
            serviceName:requirePayload(payload, 'serviceName', 'Service name'),
            serviceDate:serviceDate,
            startsAt:startsAt,
            endsAt:endsAt,
            location:String(payload.location || '').trim() || null,
            published:payload.published === true,
            illo:String(payload.illo || '').trim() || null
          }
        }).then(function(){ return 'Service created.'; });
      },
      recordAttendance:function(payload){
        var adultsCount = Math.max(0, Math.trunc(Number(payload.adultsCount || 0)));
        var youthCount = Math.max(0, Math.trunc(Number(payload.youthCount || 0)));
        var childrenCount = Math.max(0, Math.trunc(Number(payload.childrenCount || 0)));
        var firstTimeGuests = Math.max(0, Math.trunc(Number(payload.firstTimeGuests || 0)));
        if(![adultsCount, youthCount, childrenCount, firstTimeGuests].every(function(value){ return Number.isFinite(value); })){
          throw new Error('Attendance numbers must be zero or greater.');
        }
        if(adultsCount + youthCount + childrenCount <= 0){
          throw new Error('Add at least one adult, youth, or child.');
        }
        return apiRequest('/api/admin/operations/attendance', {
          method:'POST',
          body:{
            serviceId:requirePayload(payload, 'serviceId', 'Service'),
            adultsCount:adultsCount,
            youthCount:youthCount,
            childrenCount:childrenCount,
            firstTimeGuests:firstTimeGuests,
            notes:String(payload.notes || '').trim() || undefined
          }
        }).then(function(data){
          var row = data && data.row || {};
          return 'Attendance saved: ' + formatCount(firstNumber([row.totalAttendance, adultsCount + youthCount + childrenCount], 0)) + ' total.';
        });
      },
      checkInMember:function(payload){
        return apiRequest('/api/admin/church-life/check-ins/usher', {
          method:'POST',
          body:{
            serviceId:requirePayload(payload, 'serviceId', 'Service'),
            memberRef:requirePayload(payload, 'memberRef', 'Phone, email, or member ID'),
            notes:String(payload.notes || '').trim() || undefined
          }
        }).then(function(data){
          return data && data.idempotent ? 'Member was already checked in.' : 'Member checked in.';
        });
      },
      checkInVisitor:function(payload){
        var body = {
          serviceId:requirePayload(payload, 'serviceId', 'Service'),
          checkInSubject:'VISITOR',
          visitorName:requirePayload(payload, 'fullName', 'Full name'),
          visitorPhone:String(payload.phone || '').trim() || null,
          visitorEmail:String(payload.email || '').trim() || null,
          visitorDateOfBirth:String(payload.visitorDateOfBirth || '').trim() || null,
          visitorAddress:String(payload.visitorAddress || '').trim() || null,
          visitorCameWith:String(payload.visitorCameWith || '').trim() || null,
          visitorHeardAbout:String(payload.visitorHeardAbout || '').trim() || null,
          notes:String(payload.notes || '').trim() || undefined
        };
        return apiRequest('/api/admin/church-life/check-ins/usher', {
          method:'POST',
          body:body
        }).then(function(data){
          if(data && data.matchedMember && data.matchedMember.name) return 'Checked in and matched existing member: ' + data.matchedMember.name + '.';
          return data && data.idempotent ? 'Visitor was already checked in.' : 'Visitor checked in.';
        });
      },
      importCheckinsCsv:function(payload){
        return checkinsImportPayload(payload).then(function(body){
          if(!body.csvText) throw new Error('The CSV file is empty.');
          return apiRequest('/api/admin/church-life/check-ins/import-csv', { method:'POST', body:body });
        }).then(function(data){
          return 'Check-ins imported: ' + formatCount(firstNumber([data && data.importedCount],0)) + ' imported, ' + formatCount(firstNumber([data && data.skippedCount],0)) + ' skipped, ' + formatCount(firstNumber([data && data.errorCount],0)) + ' error(s).';
        });
      },
      eventCheckIn:function(payload){
        var eventId = requirePayload(payload, 'eventId', 'Event');
        var reference = requirePayload(payload, 'ticketReference', 'Ticket or registration reference');
        var isUuid = /^[0-9a-f]{8}-[0-9a-f]{4}-[1-5][0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$/i.test(reference);
        var body = isUuid ? { registrationId:reference } : { ticketToken:reference };
        return apiRequest('/api/admin/church-life/events/' + encodeURIComponent(eventId) + '/check-in', {
          method:'POST',
          body:body
        }).then(function(data){
          return data && data.idempotent ? 'Event attendee was already checked in.' : 'Event attendee checked in.';
        });
      },
      childCheckIn:function(payload){
        var parentRef = String(payload.parentRef || '').trim();
        var body = {
          serviceId:requirePayload(payload, 'serviceId', 'Service'),
          childName:requirePayload(payload, 'childName', 'Child name'),
          checkInMethod:'TEACHER',
          checkInNotes:String(payload.notes || '').trim() || undefined
        };
        if(parentRef){
          if(parentRef.indexOf('@') >= 0) body.parentEmail = parentRef;
          else if(/\d/.test(parentRef)) body.parentPhone = parentRef;
          else body.parentName = parentRef;
        }
        return apiRequest('/api/admin/church-life/children-check-ins', { method:'POST', body:body }).then(function(){
          return 'Child checked in.';
        });
      },
      childPickup:function(payload){
        var checkInId = requirePayload(payload, 'checkInId', 'Open child check-in');
        return apiRequest('/api/admin/church-life/children-check-ins/' + encodeURIComponent(checkInId) + '/pickup', {
          method:'POST',
          body:{
            checkoutMethod:requirePayload(payload, 'checkoutMethod', 'Checkout method'),
            checkoutNotes:String(payload.checkoutNotes || '').trim() || undefined
          }
        }).then(function(){ return 'Child pickup recorded.'; });
      },
      addChildProfile:function(payload){
        return resolveBetaParentMember(payload.parentRef).then(function(parent){
          return apiRequest('/api/admin/church-life/member-profiles/' + encodeURIComponent(parent.memberPk) + '/children', {
            method:'POST',
            body:{
              childName:requirePayload(payload, 'childName', 'Child name'),
              dateOfBirth:String(payload.dateOfBirth || '').trim() || null,
              relationship:String(payload.relationship || 'CHILD').trim().toUpperCase(),
              schoolGrade:String(payload.schoolGrade || '').trim() || null,
              shareAddress:payload.shareAddress !== false
            }
          });
        }).then(function(){ return 'Child profile added.'; });
      },
      editChildProfile:function(payload){
        var source = String(payload.source || 'HOUSEHOLD').trim().toUpperCase();
        var body = {
          childName:requirePayload(payload, 'childName', 'Child name'),
          dateOfBirth:String(payload.dateOfBirth || '').trim() || null,
          relationship:String(payload.relationship || 'CHILD').trim().toUpperCase(),
          schoolGrade:String(payload.schoolGrade || '').trim() || null
        };
        if(source === 'WALK_IN'){
          return apiRequest('/api/admin/church-life/children-household/walk-ins/' + encodeURIComponent(requirePayload(payload, 'selectionKey', 'Walk-in child')), {
            method:'PATCH',
            body:{ childName:body.childName, parentName:String(payload.parentName || '').trim() || null, parentPhone:String(payload.parentPhone || '').trim() || null, parentEmail:String(payload.parentEmail || '').trim() || null }
          }).then(function(){ return 'Walk-in child updated.'; });
        }
        return apiRequest('/api/admin/church-life/member-profiles/' + encodeURIComponent(requirePayload(payload, 'parentMemberPk', 'Parent')) + '/children/' + encodeURIComponent(requirePayload(payload, 'childId', 'Child')), {
          method:'PATCH',
          body:body
        }).then(function(){ return 'Child profile updated.'; });
      },
      importChildrenCsv:function(payload){
        var file = payload.childrenCsvFile;
        if(!file) throw new Error('Children CSV file is required.');
        return readFileAsText(file, 2 * 1024 * 1024).then(function(text){
          var rows = parseChildrenImportCsv(text);
          if(!rows.length) throw new Error('No child rows found in the CSV.');
          return betaConfirm('Import ' + formatCount(rows.length) + ' child profile(s)?', { title:'Import children', confirmText:'Import children' }).then(function(ok){
            if(!ok) return { message:'Cancelled.', refresh:false };
            var imported = 0;
            var skipped = 0;
            return rows.reduce(function(chain, row){
              return chain.then(function(){
                if(!row.parentRef || !row.childName){ skipped += 1; return null; }
                return resolveBetaParentMember(row.parentRef)
                  .then(function(parent){
                    return apiRequest('/api/admin/church-life/member-profiles/' + encodeURIComponent(parent.memberPk) + '/children', {
                      method:'POST',
                      body:{
                        childName:row.childName,
                        dateOfBirth:row.dateOfBirth || null,
                        relationship:'CHILD',
                        schoolGrade:row.schoolGrade || null,
                        shareAddress:true
                      }
                    });
                  })
                  .then(function(){ imported += 1; })
                  .catch(function(err){
                    skipped += 1;
                    console.warn('[beta-children-import] row ' + row.rowNumber, err && err.message ? err.message : err);
                  });
              });
            }, Promise.resolve()).then(function(){
              return 'Children import complete: ' + formatCount(imported) + ' imported' + (skipped ? ', ' + formatCount(skipped) + ' skipped.' : '.');
            });
          });
        });
      },
      createEvent:function(payload){
        return eventPayloadFromBeta(payload).then(function(body){
          return apiRequest('/api/admin/church-life/events', { method:'POST', body:body });
        }).then(function(){ return 'Event created.'; });
      },
      createGroup:function(payload){
        var dayValue = String(payload.meetingDayOfWeek || '').trim();
        var meetingStartTime = String(payload.meetingStartTime || '').trim();
        if((dayValue || meetingStartTime) && (!dayValue || !meetingStartTime)) throw new Error('Choose both weekly day and meeting time.');
        return apiRequest('/api/admin/church-life/groups', {
          method:'POST',
          body:{
            name:requirePayload(payload, 'name', 'Group name'),
            groupType:String(payload.groupType || 'SMALL_GROUP').trim().toUpperCase(),
            defaultLocation:String(payload.defaultLocation || '').trim() || null,
            description:String(payload.description || '').trim() || null,
            meetingDayOfWeek:dayValue === '' ? null : Number(dayValue),
            meetingStartTime:meetingStartTime || null,
            meetingDurationMinutes:Number(payload.meetingDurationMinutes || 90),
            autoCreateMeetings:!!dayValue && !!meetingStartTime,
            autoCreateWeeksAhead:8,
            active:true,
            members:[]
          }
        }).then(function(){ return 'Group created.'; });
      },
      editService:function(payload){
        var serviceId = requirePayload(payload, 'serviceId', 'Service');
        var serviceDate = requirePayload(payload, 'serviceDate', 'Service date');
        var startsAt = String(payload.startsAtTime || '').trim() ? buildIsoDateTime(serviceDate, payload.startsAtTime) : null;
        var endsAt = String(payload.endsAtTime || '').trim() ? buildIsoDateTime(serviceDate, payload.endsAtTime) : null;
        if(endsAt && !startsAt) throw new Error('Add a start time before the end time.');
        if(startsAt && endsAt && new Date(endsAt).getTime() < new Date(startsAt).getTime()) throw new Error('End time must be after start time.');
        return apiRequest('/api/admin/church-life/services/' + encodeURIComponent(serviceId), {
          method:'PATCH',
          body:{
            serviceName:requirePayload(payload, 'serviceName', 'Service name'),
            serviceDate:serviceDate,
            startsAt:startsAt,
            endsAt:endsAt,
            location:String(payload.location || '').trim() || null,
            notes:String(payload.notes || '').trim() || null,
            published:payload.published === true,
            illo:String(payload.illo || '').trim() || null
          }
        }).then(function(){ return 'Service updated.'; });
      },
      editEvent:function(payload){
        var eventId = requirePayload(payload, 'eventId', 'Event');
        return eventPayloadFromBeta(payload).then(function(body){
          return apiRequest('/api/admin/church-life/events/' + encodeURIComponent(eventId), { method:'PATCH', body:body });
        }).then(function(){ return 'Event updated.'; });
      },
      editGroup:function(payload){
        var groupId = requirePayload(payload, 'groupId', 'Group');
        var dayValue = String(payload.meetingDayOfWeek || '').trim();
        var meetingStartTime = String(payload.meetingStartTime || '').trim();
        var autoCreate = !!dayValue && !!meetingStartTime;
        if((dayValue || meetingStartTime) && (!dayValue || !meetingStartTime)) throw new Error('Choose both weekly day and meeting time.');
        return apiRequest('/api/admin/church-life/groups/' + encodeURIComponent(groupId), {
          method:'PATCH',
          body:{
            name:requirePayload(payload, 'name', 'Group name'),
            groupType:String(payload.groupType || 'SMALL_GROUP').trim().toUpperCase(),
            defaultLocation:String(payload.defaultLocation || '').trim() || null,
            description:String(payload.description || '').trim() || null,
            meetingDayOfWeek:dayValue === '' ? null : Number(dayValue),
            meetingStartTime:meetingStartTime || null,
            meetingDurationMinutes:Number(payload.meetingDurationMinutes || 90),
            autoCreateMeetings:autoCreate,
            autoCreateWeeksAhead:8,
            active:payload.active === true
          }
        }).then(function(){ return 'Group updated.'; });
      },
      addGroupMember:function(payload){
        var groupId = requirePayload(payload, 'groupId', 'Group');
        var memberPk = requirePayload(payload, 'memberPk', 'Member');
        return apiRequest('/api/admin/church-life/groups/' + encodeURIComponent(groupId) + '/members')
          .then(function(data){
            var members = arrayOf(data && data.members).map(function(row){
              return {
                memberPk:String(row.memberPk || row.id || '').trim(),
                memberRole:String(row.memberRole || row.role || 'MEMBER').trim().toUpperCase(),
                joinedOn:dateInputValue(row.joinedOn || row.createdAt) || null,
                active:row.active !== false,
                notes:String(row.notes || '').trim() || null
              };
            }).filter(function(row){ return row.memberPk; });
            var existing = members.find(function(row){ return row.memberPk === memberPk; });
            if(existing){
              existing.memberRole = String(payload.memberRole || existing.memberRole || 'MEMBER').trim().toUpperCase();
              existing.active = true;
              existing.notes = String(payload.notes || existing.notes || '').trim() || null;
              if(payload.joinedOn) existing.joinedOn = String(payload.joinedOn);
            }else{
              members.push({
                memberPk:memberPk,
                memberRole:String(payload.memberRole || 'MEMBER').trim().toUpperCase(),
                joinedOn:String(payload.joinedOn || '').trim() || null,
                active:true,
                notes:String(payload.notes || '').trim() || null
              });
            }
            return apiRequest('/api/admin/church-life/groups/' + encodeURIComponent(groupId) + '/members', {
              method:'PUT',
              body:{ members:members }
            });
          }).then(function(){ return 'Group member saved.'; });
      },
      createGroupMeeting:function(payload){
        var groupId = requirePayload(payload, 'groupId', 'Group');
        var meetingDate = requirePayload(payload, 'meetingDate', 'Meeting date');
        var startsAt = String(payload.startsAtTime || '').trim() ? buildIsoDateTime(meetingDate, payload.startsAtTime) : null;
        var endsAt = String(payload.endsAtTime || '').trim() ? buildIsoDateTime(meetingDate, payload.endsAtTime) : null;
        if(endsAt && !startsAt) throw new Error('Add a start time before the end time.');
        return apiRequest('/api/admin/church-life/groups/' + encodeURIComponent(groupId) + '/meetings', {
          method:'POST',
          body:{
            meetingDate:meetingDate,
            startsAt:startsAt,
            endsAt:endsAt,
            location:String(payload.location || '').trim() || null,
            status:String(payload.status || 'SCHEDULED').trim().toUpperCase(),
            notes:String(payload.notes || '').trim() || null
          }
        }).then(function(){ return 'Group meeting created.'; });
      },
      createVolunteerTeam:function(payload){
        var ministryPayload = {
          name:requirePayload(payload, 'name', 'Team name'),
          code:String(payload.code || '').trim() || undefined,
          description:String(payload.description || '').trim() || undefined,
          active:payload.active === true
        };
        return apiRequest('/api/admin/church-life/ministries', { method:'POST', body:ministryPayload })
          .then(function(data){
            var ministryId = data && data.ministry && data.ministry.id;
            if(!ministryId) return 'Volunteer team created.';
            return apiRequest('/api/admin/church-life/ministry-roles', {
              method:'POST',
              body:{
                ministryId:ministryId,
                roleName:requirePayload(payload, 'roleName', 'First role name'),
                defaultTermMonths:Number(payload.defaultTermMonths || 12),
                active:payload.active === true
              }
            }).then(function(){ return 'Volunteer team and first role created.'; });
          });
      },
      editMinistry:function(payload){
        var ministryId = requirePayload(payload, 'ministryId', 'Team');
        return apiRequest('/api/admin/church-life/ministries/' + encodeURIComponent(ministryId), {
          method:'PATCH',
          body:{
            name:requirePayload(payload, 'name', 'Team name'),
            code:String(payload.code || '').trim() || undefined,
            description:String(payload.description || '').trim() || undefined,
            active:payload.active === true
          }
        }).then(function(){ return 'Volunteer team updated.'; });
      },
      assignVolunteer:function(payload){
        return apiRequest('/api/admin/church-life/volunteer-terms', {
          method:'POST',
          body:{
            memberPk:requirePayload(payload, 'memberPk', 'Member'),
            ministryRoleId:requirePayload(payload, 'ministryRoleId', 'Role'),
            roleType:String(payload.roleType || 'MEMBER').trim().toUpperCase(),
            startDate:requirePayload(payload, 'startDate', 'Start date'),
            termLengthMonths:Number(payload.termLengthMonths || 12),
            status:'ACTIVE',
            trainingCompleted:payload.trainingCompleted === true,
            performanceNotes:String(payload.performanceNotes || '').trim() || null
          }
        }).then(function(){ return 'Volunteer assigned.'; });
      },
      endVolunteerTerm:function(payload){
        var termId = requirePayload(payload, 'termId', 'Volunteer term');
        return apiRequest('/api/admin/church-life/volunteer-terms/' + encodeURIComponent(termId), {
          method:'PATCH',
          body:{
            status:'ENDED',
            endDate:requirePayload(payload, 'endDate', 'End date'),
            endReason:requirePayload(payload, 'endReason', 'End reason'),
            performanceNotes:String(payload.performanceNotes || '').trim() || null
          }
        }).then(function(){ return 'Volunteer term ended.'; });
      },
      createSchedule:function(payload){
        return apiRequest('/api/admin/church-life/schedules', {
          method:'POST',
          body:{
            ministryId:requirePayload(payload, 'ministryId', 'Team'),
            serviceId:String(payload.serviceId || '').trim() || null,
            scheduleDate:requirePayload(payload, 'scheduleDate', 'Schedule date'),
            title:String(payload.title || '').trim() || undefined,
            status:String(payload.status || 'DRAFT').trim().toUpperCase(),
            notes:String(payload.notes || '').trim() || null
          }
        }).then(function(){ return 'Volunteer schedule created.'; });
      },
      assignSchedule:function(payload){
        var scheduleId = requirePayload(payload, 'scheduleId', 'Schedule');
        return apiRequest('/api/admin/church-life/schedules/' + encodeURIComponent(scheduleId) + '/assignments', {
          method:'POST',
          body:{
            memberPk:requirePayload(payload, 'memberPk', 'Member'),
            ministryRoleId:String(payload.ministryRoleId || '').trim() || null,
            status:String(payload.status || 'ASSIGNED').trim().toUpperCase(),
            notes:String(payload.notes || '').trim() || null
          }
        }).then(function(){ return 'Schedule assignment saved.'; });
      },
      createProject:function(payload){
        return apiRequest('/api/admin/projects', {
          method:'POST',
          body:projectPayloadFromBeta(payload)
        }).then(function(data){
          var project = data && data.project;
          if(project){
            live.projects = [project].concat(arrayOf(live.projects).filter(function(row){ return String(row && row.id || '') !== String(project.id || ''); }));
          }
          return projectActionResult(data, 'Project submitted.');
        });
      },
      createJob:function(payload){
        var applicationEmail = String(payload.applicationEmail || '').trim();
        var applicationUrl = String(payload.applicationUrl || '').trim();
        if(!applicationEmail && !applicationUrl) throw new Error('Add an application email or link.');
        return apiRequest('/api/admin/jobs', {
          method:'POST',
          body:{
            title:requirePayload(payload, 'title', 'Job title'),
            employmentType:String(payload.employmentType || 'FULL_TIME').trim().toUpperCase(),
            location:String(payload.location || '').trim() || 'South Africa',
            department:String(payload.department || '').trim() || undefined,
            applicationEmail:applicationEmail || undefined,
            applicationUrl:applicationUrl || undefined,
            expiresAt:String(payload.expiresAt || '').trim() || null,
            summary:String(payload.summary || '').trim() || undefined,
            description:requirePayload(payload, 'description', 'Description'),
            requirements:String(payload.requirements || '').trim() || undefined
          }
        }).then(function(){ return 'Church job submitted.'; });
      },
      editProject:function(payload){
        return apiRequest('/api/admin/projects/' + encodeURIComponent(requirePayload(payload, 'projectId', 'Project')), {
          method:'PATCH',
          body:projectPayloadFromBeta(payload)
        }).then(function(data){
          var project = data && data.project;
          if(project){
            var updated = false;
            live.projects = arrayOf(live.projects).map(function(row){
              if(String(row && row.id || '') === String(project.id || '')){
                updated = true;
                return project;
              }
              return row;
            });
            if(!updated) live.projects = [project].concat(arrayOf(live.projects));
          }
          return projectActionResult(data, 'Project updated.');
        });
      },
      editJob:function(payload){
        var applicationEmail = String(payload.applicationEmail || '').trim();
        var applicationUrl = String(payload.applicationUrl || '').trim();
        if(!applicationEmail && !applicationUrl) throw new Error('Add an application email or link.');
        return apiRequest('/api/admin/jobs/' + encodeURIComponent(requirePayload(payload, 'jobId', 'Job')), {
          method:'PATCH',
          body:{
            title:requirePayload(payload, 'title', 'Job title'),
            employmentType:String(payload.employmentType || 'FULL_TIME').trim().toUpperCase(),
            location:String(payload.location || '').trim() || 'South Africa',
            department:String(payload.department || '').trim() || undefined,
            applicationEmail:applicationEmail || undefined,
            applicationUrl:applicationUrl || undefined,
            expiresAt:String(payload.expiresAt || '').trim() || null,
            summary:String(payload.summary || '').trim() || undefined,
            description:requirePayload(payload, 'description', 'Description'),
            requirements:String(payload.requirements || '').trim() || undefined
          }
        }).then(function(){ return 'Church job updated.'; });
      },
      replyPrayer:function(payload){
        var requestId = requirePayload(payload, 'requestId', 'Prayer request');
        return apiRequest('/api/admin/church-life/prayer-requests/' + encodeURIComponent(requestId) + '/reply', {
          method:'POST',
          body:{
            message:requirePayload(payload, 'message', 'Message'),
            status:String(payload.status || 'IN_PROGRESS').trim().toUpperCase()
          }
        }).then(function(){ return 'Prayer reply sent.'; });
      },
      updatePrayer:function(payload){
        var requestId = requirePayload(payload, 'requestId', 'Prayer request');
        return apiRequest('/api/admin/church-life/prayer-requests/' + encodeURIComponent(requestId), {
          method:'PATCH',
          body:{
            status:String(payload.status || 'ASSIGNED').trim().toUpperCase(),
            assignedTeam:String(payload.assignedTeam || '').trim() || null,
            visibility:String(payload.visibility || '').trim() || undefined
          }
        }).then(function(){ return 'Prayer request updated.'; });
      },
      saveChurchProfile:function(payload){
        var serviceSchedule = normalizeBetaServiceSchedule(payload.serviceSchedule, false);
        if(!serviceSchedule.length) throw new Error('Add at least one weekly service time.');
        var body = {
          name:requirePayload(payload, 'name', 'Church name'),
          addressLine1:String(payload.addressLine1 || '').trim(),
          city:String(payload.city || '').trim(),
          province:String(payload.province || '').trim(),
          country:String(payload.country || '').trim(),
          contactName:String(payload.contactName || '').trim(),
          contactPhone:String(payload.contactPhone || '').trim(),
          contactEmail:String(payload.contactEmail || '').trim(),
          pastorFullName:String(payload.pastorFullName || '').trim(),
          pastorPhone:String(payload.pastorPhone || '').trim(),
          pastorEmail:String(payload.pastorEmail || '').trim(),
          serviceSchedule:serviceSchedule
        };
        var joinCode = String(payload.joinCode || '').trim().toUpperCase();
        if(joinCode) body.joinCode = joinCode;
        var logoFile = payload.logoFile;
        var logoPromise = logoFile ? readFileAsDataUrl(logoFile, 4 * 1024 * 1024) : Promise.resolve(String(payload.logoUrl || '').trim());
        return logoPromise.then(function(logoUrl){
          body.logoUrl = logoUrl;
          return apiRequest('/api/auth/church/me', { method:(live.church && live.church.id) ? 'PATCH' : 'POST', body:body });
        }).then(function(){
          return 'Church profile saved.';
        });
      },
      saveSection18aSettings:function(payload){
        return apiRequest('/api/admin/section18a/settings', {
          method:'PATCH',
          body:{
            section18aEnabled:payload.section18aEnabled === true,
            legalName:String(payload.legalName || '').trim(),
            pboNumber:String(payload.pboNumber || '').trim(),
            taxReference:String(payload.taxReference || '').trim(),
            receiptPrefix:String(payload.receiptPrefix || '').trim(),
            signatoryName:String(payload.signatoryName || '').trim(),
            signatoryTitle:String(payload.signatoryTitle || '').trim(),
            registeredAddress:String(payload.registeredAddress || '').trim(),
            notes:String(payload.notes || '').trim()
          }
        }).then(function(){ return 'Section 18A settings saved.'; });
      },
      saveDeviceAccount:function(payload){
        return apiRequest('/api/admin/device-accounts', {
          method:'POST',
          body:{
            deviceMode:requirePayload(payload, 'deviceMode', 'Mode'),
            fullName:requirePayload(payload, 'fullName', 'Full name'),
            username:String(requirePayload(payload, 'username', 'Username')).trim().toLowerCase(),
            pin:requirePayload(payload, 'pin', 'PIN')
          }
        }).then(function(data){
          return data && data.created ? 'Device account created.' : 'Device account updated.';
        });
      },
      saveWhatsAppConsent:function(payload){
        return apiRequest('/api/notifications/whatsapp-consent', {
          method:'PUT',
          body:{
            whatsappOptIn:payload.whatsappOptIn === true,
            consentContact:payload.consentContact === true,
            consentData:payload.consentData === true,
            consentSource:'admin_beta'
          }
        }).then(function(){ return 'WhatsApp consent saved.'; });
      },
      saveWhatsAppSettings:function(payload){
        return apiRequest('/api/admin/church-life/whatsapp/settings', {
          method:'PATCH',
          body:{
            enabled:payload.enabled === true,
            provider:String(payload.provider || 'LOG').trim().toUpperCase(),
            senderName:String(payload.senderName || '').trim(),
            fallbackToInApp:payload.fallbackToInApp !== false
          }
        }).then(function(){ return 'WhatsApp settings saved.'; });
      },
      saveWhatsAppTemplate:function(payload){
        return apiRequest('/api/admin/church-life/whatsapp/templates', {
          method:'POST',
          body:{
            templateKey:requirePayload(payload, 'templateKey', 'Template key'),
            providerTemplateName:requirePayload(payload, 'providerTemplateName', 'Provider template name'),
            locale:String(payload.locale || 'en_ZA').trim(),
            status:String(payload.status || 'PENDING').trim().toUpperCase(),
            requiredFields:String(payload.requiredFields || '').split(',').map(function(part){ return part.trim(); }).filter(Boolean),
            active:payload.active !== false
          }
        }).then(function(){ return 'WhatsApp template saved.'; });
      },
      requestSubscription:function(payload){
        return apiRequest('/api/admin/church-operations/subscription/request', {
          method:'POST',
          body:{ planCode:requirePayload(payload, 'planCode', 'Plan') }
        }).then(function(data){
          var checkoutUrl = String(data && data.checkoutUrl || '').trim();
          if(checkoutUrl) window.open(checkoutUrl, '_blank', 'noopener,noreferrer');
          return checkoutUrl ? 'Subscription checkout opened.' : (data && data.alreadyActive ? 'Subscription is already active.' : 'Subscription request saved.');
        });
      },
      buyMessages:function(payload){
        var packCode = requirePayload(payload, 'packCode', 'Pack');
        var asked = String(payload.method || 'CARD').toUpperCase();
        var method = asked === 'EFT' ? 'EFT' : asked === 'SAVED' ? 'SAVED' : 'CARD';
        return apiRequest('/api/admin/messaging/packs', { method:'POST', body:{ packCode:packCode, method:method } }).then(function(data){
          if(method === 'SAVED'){
            var card = data && data.card || {};
            var cardName = card.brand ? card.brand + ' ending ' + card.last4 : 'your subscription card';
            live.messagePacks = null;
            if(data && data.status === 'PAID') return refreshLiveResult('Messages added. Charged to ' + cardName + '.');
            return refreshLiveResult('Your bank is confirming the payment on ' + cardName + '. The messages are added as soon as it clears.');
          }
          if(method === 'CARD'){
            var url = String(data && data.checkoutUrl || '').trim();
            if(!url) throw new Error('Paystack did not open a checkout. Try again, or pay by EFT.');
            // Paystack brings the admin back here (?msgpack=...), where the payment is checked and the messages added
            window.location.assign(url);
            return 'Opening the card checkout.';
          }
          var invoice = data && data.invoice || {};
          var done = function(){ return refreshLiveResult('Invoice ' + (invoice.invoiceNumber || '') + ' is ready. Pay by EFT with the invoice number as the reference; the messages are added when Churpay confirms the money arrived.'); };
          if(!invoice.id) return done();
          return downloadAuthenticatedFile('/api/admin/church-operations/subscription/invoices/' + encodeURIComponent(invoice.id) + '/pdf', 'churpay-invoice-' + invoice.invoiceNumber + '.pdf').then(done, done);
        });
      },
      requestSubscriptionInvoice:function(payload){
        return apiRequest('/api/admin/church-operations/subscription/invoices', { method:'POST', body:{ planCode:requirePayload(payload, 'planCode', 'Plan') } }).then(function(data){
          var invoice = data && data.invoice || {};
          var done = function(){ return refreshLiveResult('Invoice ' + (invoice.invoiceNumber || '') + ' is ready. Pay by EFT with the invoice number as the reference.'); };
          if(!invoice.id) return done();
          return downloadAuthenticatedFile('/api/admin/church-operations/subscription/invoices/' + encodeURIComponent(invoice.id) + '/pdf', 'churpay-invoice-' + invoice.invoiceNumber + '.pdf').then(done, done);
        });
      },
      cancelSubscription:function(payload){
        if(String(payload.confirm || '').trim() !== 'yes') throw new Error('Choose the cancel confirmation option to continue.');
        return apiRequest('/api/admin/church-operations/subscription/cancel', { method:'POST', body:{} }).then(function(){
          return 'Subscription cancelled.';
        });
      },
      saveGivingSettings:function(payload){
        return apiRequest('/api/admin/portal-settings', { method:'PATCH', body:{ quickAmounts:String(payload.quickAmounts || ''), guestGiving:payload.guestGiving === true, anonymousGiving:payload.anonymousGiving === true } })
          .then(function(){ return refreshLiveResult('Giving options saved.'); });
      },
      saveBranding:function(payload){
        return apiRequest('/api/admin/portal-settings', { method:'PATCH', body:{ illustrationPalette:String(payload.illustrationPalette || 'soweto-sunset'), loginShortcuts:String(payload.loginShortcuts || '') } })
          .then(function(){ return refreshLiveResult('Branding saved.'); });
      },
      saveKioskLanguage:function(payload){
        return apiRequest('/api/admin/portal-settings', { method:'PATCH', body:{ kioskLanguage:String(payload.kioskLanguage || 'en') } })
          .then(function(){ return refreshLiveResult('Kiosk language saved. The tablets change the next time they load.'); });
      },
      createNetwork:function(payload){
        return apiRequest('/api/admin/networks', { method:'POST', body:{ name:requirePayload(payload, 'name', 'Network name'), levyPct:parseFloat(payload.levyPct || '0') || 0, levyBasis:String(payload.levyBasis || 'TITHES_OFFERINGS') } })
          .then(function(){ return refreshLiveResult('Network started. Invite your assemblies by their join code.'); });
      },
      editNetwork:function(payload){
        var net = live.networks && live.networks.headOf; if(!net) throw new Error('Start a network first.');
        return apiRequest('/api/admin/networks/' + encodeURIComponent(net.id), { method:'PATCH', body:{ name:requirePayload(payload, 'name', 'Network name'), levyPct:parseFloat(payload.levyPct || '0') || 0, levyBasis:String(payload.levyBasis || 'TITHES_OFFERINGS') } })
          .then(function(){ return refreshLiveResult('Network settings saved.'); });
      },
      inviteAssembly:function(payload){
        var net = live.networks && live.networks.headOf; if(!net) throw new Error('Start a network first.');
        return apiRequest('/api/admin/networks/' + encodeURIComponent(net.id) + '/invites', { method:'POST', body:{ joinCode:requirePayload(payload, 'joinCode', 'Join code') } })
          .then(function(data){ return refreshLiveResult('Invitation sent to ' + (data && data.church && data.church.name || 'the assembly') + '.'); });
      },
      generateLevies:function(payload){
        var net = live.networks && live.networks.headOf; if(!net) throw new Error('Start a network first.');
        return apiRequest('/api/admin/networks/' + encodeURIComponent(net.id) + '/levies/generate', { method:'POST', body:{ month:requirePayload(payload, 'month', 'Month') } })
          .then(function(data){ return refreshLiveResult((data && data.levies ? data.levies : 0) + ' levies worked out.'); });
      },
      sendLevyStatements:function(payload){
        var net = live.networks && live.networks.headOf; if(!net) throw new Error('Start a network first.');
        return apiRequest('/api/admin/networks/' + encodeURIComponent(net.id) + '/levies/send', { method:'POST', body:{ month:requirePayload(payload, 'month', 'Month') } })
          .then(function(data){ return refreshLiveResult((data && data.sent ? data.sent : 0) + ' statements emailed.'); });
      },
      connectBranchBank:function(payload){
        var campusId = requirePayload(payload, 'campusId', 'Branch');
        return apiRequest('/api/admin/campuses/' + encodeURIComponent(campusId) + '/bank', { method:'POST', body:{
          bankCode:requirePayload(payload, 'bankCode', 'Bank'),
          accountType:String(payload.accountType || 'current'),
          accountNumber:requirePayload(payload, 'accountNumber', 'Account number'),
          accountName:requirePayload(payload, 'accountName', 'Account holder'),
          documentType:'businessRegistrationNumber',
          documentNumber:requirePayload(payload, 'documentNumber', 'Registration number')
        } }).then(function(){ return refreshLiveResult(branchNameFor(campusId) + ' now has its own bank account. New gifts to it settle there.'); });
      },
      setStaffBranches:function(payload){
        var memberId = requirePayload(payload, 'memberId', 'Person');
        var ids = String(payload.campusIds || '').split(',').map(function(v){ return v.trim(); }).filter(Boolean);
        return apiRequest('/api/admin/staff-branches/' + encodeURIComponent(memberId), { method:'PUT', body:{ campusIds:ids } })
          .then(function(){ return refreshLiveResult(ids.length ? 'Branch access saved.' : 'Whole church access restored.'); });
      },
      saveCampus:function(payload){
        var campusId = String(payload.campusId || '').trim();
        var body = { name:requirePayload(payload, 'name', 'Campus name'), status:String(payload.status || 'ACTIVE') };
        if(String(payload.code || '').trim()) body.code = String(payload.code).trim();
        if(payload.isMain === true || payload.isMain === 'true' || payload.isMain === 'on') body.isMain = true;
        var send = function(){ return apiRequest(campusId ? '/api/admin/campuses/' + encodeURIComponent(campusId) : '/api/admin/campuses', { method:campusId ? 'PATCH' : 'POST', body:body }); };
        // a branch beyond the plan's costs R149 a month: say so and add it only on a yes
        return send().catch(function(err){
          if(!err || err.code !== 'BRANCH_CHARGE_CONFIRM') throw err;
          return betaConfirm(err.message, { title:'An extra branch', confirmText:'Add it · R149 a month' }).then(function(ok){
            if(!ok) throw new Error('Branch not added.');
            body.acceptBranchCharge = true;
            return send();
          });
        }).then(function(){ return refreshLiveResult(campusId ? 'Campus updated.' : 'Campus added.'); });
      },
      updateMyAccount:function(payload){
        var body = { fullName:String(payload.fullName || '').trim(), phone:String(payload.phone || '').trim(), email:String(payload.email || '').trim() };
        var password = String(payload.password || '').trim(), confirm = String(payload.passwordConfirm || '').trim();
        if(password){
          if(password !== confirm) throw new Error('The two passwords do not match.');
          body.password = password;
        }
        Object.keys(body).forEach(function(key){ if(body[key] === '') delete body[key]; });
        if(!Object.keys(body).length) throw new Error('Nothing to change.');
        return apiRequest('/api/auth/profile/me', { method:'PATCH', body:body })
          .then(function(){ return refreshLiveResult('Your account is updated.'); });
      },
      saveAccountantAccess:function(payload){
        var selectedTabs = String(payload.accountantTabs || '')
          .split(',')
          .map(function(tab){ return tab.trim(); })
          .filter(Boolean);
        if(!selectedTabs.length) throw new Error('Add at least one tab.');
        return apiRequest('/api/admin/portal-settings', {
          method:'PATCH',
          body:{ accountantTabs:selectedTabs }
        }).then(function(){ return 'Accountant access saved.'; });
      },
      approvePayroll:function(payload){
        var runId = requirePayload(payload, 'runId', 'Payroll run');
        return apiRequest('/api/admin/payroll/runs/' + encodeURIComponent(runId) + '/approve', { method:'PATCH', body:payload.selfApprove === true ? { selfApprove:true } : {} }).then(function(){
          return payload.selfApprove === true ? 'Payroll run approved. It is marked self-approved.' : 'Payroll run approved.';
        });
      },
      filters:function(payload){
        var search = document.getElementById('portalSearch');
        var status = document.getElementById('portalStatusFilter');
        var date = document.getElementById('portalDateFilter');
        if(search){
          search.value = String(payload.search || '').trim();
        }
        if(status) status.value = String(payload.status || '').trim().toLowerCase().replace('any status','');
        if(date) date.value = String(payload.dateRange || '').trim().toLowerCase().replace('this ','').replace('any date','');
        filterCurrentPanel(search ? search.value : '');
        return { message:'Filters applied.', refresh:false };
      },
      settings:function(){ return refreshLiveResult('Settings refreshed.'); },
      notifications:function(){ return refreshLiveResult('Alerts refreshed.'); }
    };

    function betaPersonByKey(key){
      key = String(key || '').trim();
      return arrayOf(live.profiles).find(function(row){ return personKey(row) === key; }) || null;
    }
    /* The member record, everything Classic's record shows: contact, household and address, family, roles,
       attendance, giving, and care — from /api/admin/people/:pk/record. Falls back to the profile row. */
    function showBetaPersonDetail(key){
      var row = betaPersonByKey(key) || {};
      var body = openBetaDetailPage(personName(row) || 'Member record', 'Loading record…');
      if(!body) return;
      body.appendChild(make('p','sub','Loading record…'));
      var pk = String(row.memberPk || row.member_pk || row.id || key || '').trim();
      return apiRequest('/api/admin/people/' + encodeURIComponent(pk) + '/record').catch(function(){ return null; }).then(function(data){
        var record = data && data.record || {};
        var member = record.member || {}; var profile = record.profile || row || {}; var family = record.family || {};
        var roles = record.roles || {}; var giving = record.giving || {}; var gsum = giving.summary || {};
        var followups = arrayOf(record.followups); var attendance = arrayOf(record.attendance);
        var name = member.fullName || profile.fullName || personName(row) || 'Member';
        var isVisitor = String(roles.profileType || (profileIsVisitor(row) ? 'VISITOR' : 'MEMBER')).toUpperCase() === 'VISITOR';
        clear(body);
        var card = body.closest('.beta-detail-page'); var head = card && card.querySelector('.page-head p');
        if(head) head.textContent = [isVisitor ? 'Visitor profile' : 'Member profile', member.memberId || profile.memberId || '', labelize(roles.churchRole || member.role || profile.role || 'member'), profile.ageGroup && String(profile.ageGroup).toUpperCase() !== 'UNKNOWN' ? labelize(profile.ageGroup) + (profile.age ? ' · ' + profile.age : '') : ''].filter(Boolean).join(' · ');
        var actions = make('div','inline-page-actions');
        actions.appendChild(actionButtons([
          {label:'Edit profile', action:'edit', id:key},
          {label:isVisitor ? 'Mark as member' : 'Mark as visitor', action:isVisitor ? 'mark-member' : 'mark-visitor', id:key, cls:'ghost'},
          {label:'Merge with another record', action:'merge', id:key, cls:'ghost'},
          {label:'New follow-up', action:'person-followup', id:key, cls:'ghost', more:true},
          {label:'Record first-time decision', action:'record-decision', id:key, cls:'ghost', more:true},
          {label:'Delete', action:'delete', id:key, cls:'danger', more:true}
        ]));
        actions.querySelectorAll('[data-beta-row-action]').forEach(function(btn){ if(btn.getAttribute('data-beta-row-action') === 'person-followup') return; btn.setAttribute('data-person-action', btn.getAttribute('data-beta-row-action')); btn.setAttribute('data-person-id', key); btn.removeAttribute('data-beta-row-action'); btn.removeAttribute('data-id'); });
        body.appendChild(actions);
        var K = window.BetaSunsetKit;
        var children = arrayOf(family.children), relationships = arrayOf(family.relationships);
        var tags = arrayOf(roles.ministryTags).concat(personProfileTags(row)).filter(function(t, i, arr){ return t && arr.indexOf(t) === i; });
        var terms = arrayOf(roles.volunteerTerms);
        var openFollowups = followups.filter(function(f){ return String(f.status || 'OPEN').toUpperCase() !== 'CLOSED' && !f.completedAt; });
        var joinedOn = formatDateOnly(profile.joinDate || member.createdAt || profile.memberCreatedAt || row.createdAt) || '';
        var lastCheck = profile.lastCheckInAt || (attendance[0] && attendance[0].checkedInAt) || '';
        var addressLine = [profile.addressLine1, profile.addressLine2, profile.suburb, profile.city, profile.province, profile.postalCode, profile.country].filter(Boolean).join(', ');
        var emergency = [profile.emergencyContactName, profile.emergencyContactRelation ? '(' + profile.emergencyContactRelation + ')' : '', profile.emergencyContactPhone].filter(Boolean).join(' ');
        var consent = [profile.consentContact ? 'contact' : '', profile.consentData ? 'data' : ''].filter(Boolean).join(' · ') || 'None recorded';
        if(K){
          // The record page in the lock's language: head, actions, then cards that carry every figure
          // (Contact / Giving / Care, then Household / Family / Serving) with the record tables beneath.
          var sum = function(pairs){ return recordSum(K, pairs); };
          var fine = function(t){ return recordFine(K, t); };
          var tx = arrayOf(giving.transactions); var total = firstNumber([gsum.totalAmount],0); var gifts = firstNumber([gsum.transactionCount],0);
          var now = new Date();
          var contactCard = K.card('sunset', 'Contact', [isVisitor ? 'Visitor' : labelize(roles.profileType || 'Member'), joinedOn ? 'joined ' + joinedOn : ''].filter(Boolean).join(' · '),
            sum([['Phone', member.phone || profile.phone], ['Other phone', profile.alternatePhone], ['Other email', profile.alternateEmail], ['WhatsApp', profile.whatsappNumber ? profile.whatsappNumber + (profile.whatsappOptIn ? ' · opted in' : ' · not opted in') : ''], ['Email', member.email || profile.email], ['Date of birth', profile.dateOfBirth ? formatDateOnly(profile.dateOfBirth) : ''], ['Emergency contact', emergency], ['Consent', consent]]) || fine('No contact details on this record.'));
          var givingCard = K.card('sunset', 'Giving', gsum.lastGiftAt ? 'Last gift ' + formatDateOnly(gsum.lastGiftAt) : 'No gifts yet',
            '<div class="close-num"><b class="num">' + K.money(total) + '</b><span>' + formatCount(gifts) + ' gift' + (gifts === 1 ? '' : 's') + ' in total</span></div>' +
            (tx.length ? '<div class="rows">' + tx.slice(0,3).map(function(t){ var st = String(t.status || '').toLowerCase(); var ok = /paid|success|settled|complete|confirm/.test(st); return K.row('ob-coins', t.fundName || t.fundCode || 'Giving', [formatDateOnly(t.paidAt || t.createdAt), labelize(t.provider || t.channel || '')].filter(Boolean).join(' · '), ok ? 'ok' : 'wait', K.money2(firstNumber([t.amount],0))); }).join('') + '</div>' : fine('Gifts through the app or recorded here will show up in this card.')));
          var careRows = openFollowups.slice(0,3).map(function(f){ var due = f.dueAt ? new Date(f.dueAt) : null; var late = due && due < now; return K.row('ob-people', f.title || labelize(f.followupType || 'Care'), [f.assignedMemberName || 'Unassigned', due ? 'due ' + formatDateOnly(f.dueAt) : ''].filter(Boolean).join(' · '), late ? 'late' : 'wait', late ? 'Overdue' : 'Open'); }).join('');
          var checkRow = K.row('ob-cal', 'Last check-in', lastCheck ? formatDateTime(lastCheck) + (attendance[0] && attendance[0].serviceName ? ' · ' + attendance[0].serviceName : '') : 'No check-in recorded yet', lastCheck ? 'ok' : 'off', lastCheck ? K.dayShort(K.dt(lastCheck)) : 'None');
          var careCard = K.card('sunset', 'Care', followups.length ? formatCount(followups.length) + ' follow-up' + (followups.length === 1 ? '' : 's') + ' on record' : 'No follow-ups yet',
            '<div class="close-num"><b class="num">' + openFollowups.length + '</b><span>open follow-up' + (openFollowups.length === 1 ? '' : 's') + '</span></div><div class="rows">' + careRows + checkRow + '</div>');
          var householdCard = K.card('sunset', 'Household and address', profile.householdName ? 'Part of the ' + profile.householdName + ' household' : 'Not linked to a household yet',
            sum([['Household', profile.householdName], ['Role in household', labelize(profile.householdRole || '')], ['Address', addressLine], ['ID / passport', profile.identificationNumber], ['Tax reference', profile.taxReference], ['Baptism', labelize(profile.baptismStatus || '')], ['Occupation', profile.occupation], ['Notes', profile.notes]]) || fine('No household or address details yet.'));
          var familyRows = children.slice(0,4).map(function(c){ var allergy = c.allergyStatus && c.allergyStatus !== 'UNKNOWN' && c.allergyStatus !== 'NONE'; return K.row('ob-child', c.childName || c.childMemberName || 'Child', [c.age != null ? c.age + ' yrs' : (c.dateOfBirth ? formatDateOnly(c.dateOfBirth) : ''), c.ageGroup ? labelize(c.ageGroup) : '', c.schoolGrade ? 'Grade ' + c.schoolGrade : ''].filter(Boolean).join(' · '), allergy ? 'late' : 'ok', allergy ? labelize(c.allergyStatus) : 'No allergies'); }).concat(relationships.slice(0,3).map(function(r){ return K.row('ob-people', r.fullName || r.memberName || r.name || 'Related', labelize(r.relationship || r.type || 'Related'), 'off', ''); })).join('');
          var familyCard = K.card('sunset', 'Family', children.length ? formatCount(children.length) + ' child' + (children.length === 1 ? '' : 'ren') + ' on record' : 'No children on record',
            familyRows ? '<div class="rows">' + familyRows + '</div>' : fine('Children checked in under this person show here.'));
          var servingRows = terms.slice(0,4).map(function(t){ var ended = !!(t.endedAt || t.endDate) || /ended|inactive|closed/i.test(String(t.status || '')); return K.row('ob-church', t.ministryName || t.teamName || t.ministry || 'Team', [t.roleTitle || t.role || '', formatDateOnly(t.startDate || t.startsOn || t.createdAt) ? 'since ' + formatDateOnly(t.startDate || t.startsOn || t.createdAt) : ''].filter(Boolean).join(' · '), ended ? 'off' : 'ok', ended ? 'Ended' : 'Active'); }).join('');
          var servingCard = K.card('sunset', 'Roles and serving', [labelize(roles.churchRole || member.role || 'member'), tags.length ? tags.map(function(t){ return labelize(t); }).join(', ') : ''].filter(Boolean).join(' · '),
            servingRows ? '<div class="rows">' + servingRows + '</div>' : fine('Not serving on a team yet.'));
          recordGrid(body, [contactCard, givingCard, careCard], [householdCard, familyCard, servingCard]);
        } else {
          renderMiniCard(body, [
            ['Type', isVisitor ? 'Visitor' : labelize(roles.profileType || 'Member')],
            ['Joined', formatDateOnly(profile.joinDate || member.createdAt || profile.memberCreatedAt || row.createdAt) || '-'],
            ['Last check-in', formatDateOnly(profile.lastCheckInAt || (attendance[0] && attendance[0].checkedInAt)) || 'Never'],
            ['Total given', formatMoney(firstNumber([gsum.totalAmount],0))],
            ['Gifts', formatCount(firstNumber([gsum.transactionCount],0))],
            ['Open follow-ups', formatCount(followups.filter(function(f){ return String(f.status || 'OPEN').toUpperCase() !== 'CLOSED' && !f.completedAt; }).length)]
          ]);
          function kv(pairs){ return pairs.filter(function(p){ return p[1] !== null && typeof p[1] !== 'undefined' && String(p[1]).trim() !== ''; }).map(function(p){ return { label:p[0], value:String(p[1]) }; }); }
          var kvCols = [{label:'Field', render:function(r){ return r.label; }},{label:'Value', render:function(r){ return r.value; }}];
          appendPageSubhead(body, 'Contact', 'How to reach ' + name.split(' ')[0] + '.');
          appendGeneratedTable(body, kvCols, kv([
            ['Phone', member.phone || profile.phone], ['Other phone', profile.alternatePhone], ['Other email', profile.alternateEmail], ['WhatsApp', profile.whatsappNumber ? profile.whatsappNumber + (profile.whatsappOptIn ? ' · opted in' : ' · not opted in') : ''],
            ['Email', member.email || profile.email], ['Date of birth', profile.dateOfBirth ? formatDateOnly(profile.dateOfBirth) : ''],
            ['Emergency contact', [profile.emergencyContactName, profile.emergencyContactRelation ? '(' + profile.emergencyContactRelation + ')' : '', profile.emergencyContactPhone].filter(Boolean).join(' ')],
            ['Consent', [profile.consentContact ? 'contact' : '', profile.consentData ? 'data' : ''].filter(Boolean).join(' · ') || 'None recorded']
          ]), 'No contact details on this record.');
          appendPageSubhead(body, 'Household and address', profile.householdName ? 'Part of the ' + profile.householdName + ' household.' : 'Not linked to a household yet.');
          appendGeneratedTable(body, kvCols, kv([
            ['Household', profile.householdName], ['Role in household', labelize(profile.householdRole || '')],
            ['Address', [profile.addressLine1, profile.addressLine2, profile.suburb, profile.city, profile.province, profile.postalCode, profile.country].filter(Boolean).join(', ')],
            ['ID / passport', profile.identificationNumber], ['Tax reference', profile.taxReference], ['Baptism', labelize(profile.baptismStatus || '')], ['Occupation', profile.occupation], ['Notes', profile.notes]
          ]), 'No household or address details yet.');
          var children = arrayOf(family.children), relationships = arrayOf(family.relationships);
          appendPageSubhead(body, 'Family', children.length ? formatCount(children.length) + ' child' + (children.length === 1 ? '' : 'ren') + ' on record.' : 'No children on record.');
          appendGeneratedTable(body, [
            {label:'Child', render:function(c){ return c.childName || c.childMemberName || 'Child'; }},
            {label:'Age', render:function(c){ return c.age != null ? c.age + (c.ageGroup ? ' · ' + labelize(c.ageGroup) : '') : (c.dateOfBirth ? formatDateOnly(c.dateOfBirth) : '-'); }},
            {label:'Grade', render:function(c){ return c.schoolGrade || '-'; }},
            {label:'Allergies', render:function(c){ return c.allergyStatus && c.allergyStatus !== 'UNKNOWN' ? labelize(c.allergyStatus) + (c.allergyNotes ? ' · ' + c.allergyNotes : '') : '-'; }},
            {label:'Status', render:function(c){ return c.active === false ? 'Inactive' : 'Active'; }}
          ], children, 'No children linked.');
          if(relationships.length) appendGeneratedTable(body, [
            {label:'Relationship', render:function(r){ return labelize(r.relationship || r.type || 'Related'); }},
            {label:'Person', render:function(r){ return r.fullName || r.memberName || r.name || '-'; }}
          ], relationships, '');
          var tags = arrayOf(roles.ministryTags).concat(personProfileTags(row)).filter(function(t, i, arr){ return t && arr.indexOf(t) === i; });
          var terms = arrayOf(roles.volunteerTerms);
          appendPageSubhead(body, 'Roles and serving', [labelize(roles.churchRole || member.role || 'member'), tags.length ? tags.join(', ') : 'no ministry tags', firstNumber([roles.activeVolunteerTerms],0) + ' active volunteer term' + (firstNumber([roles.activeVolunteerTerms],0) === 1 ? '' : 's')].join(' · '));
          appendGeneratedTable(body, [
            {label:'Team', render:function(t){ return t.ministryName || t.teamName || t.ministry || 'Team'; }},
            {label:'Role', render:function(t){ return t.roleTitle || t.role || '-'; }},
            {label:'From', render:function(t){ return formatDateOnly(t.startDate || t.startsOn || t.createdAt) || '-'; }},
            {label:'Status', render:function(t){ return labelize(t.status || (t.endedAt || t.endDate ? 'Ended' : 'Active')); }}
          ], terms, 'Not serving on a team yet.');
        }
        appendPageSubhead(body, 'Attendance', attendance.length ? 'Recent services, check-ins and apologies.' : 'No attendance recorded yet.');
        appendGeneratedTable(body, [
          {label:'Service', render:function(a){ return [a.serviceName || 'Service', formatDateOnly(a.serviceDate || a.serviceStartsAt)].filter(Boolean).join(' · '); }},
          {label:'Checked in', render:function(a){ return a.checkedInAt ? formatDateTime(a.checkedInAt) + (a.checkInMethod ? ' · ' + labelize(a.checkInMethod) : '') : '-'; }},
          {label:'Apology', render:function(a){ return a.apologyStatus ? labelize(a.apologyStatus) + (a.apologyPastoralReply ? ' · replied' : '') : '-'; }}
        ], attendance.slice(0,40), 'No attendance recorded yet.');
        appendPageSubhead(body, 'Giving', gsum.lastGiftAt ? formatMoney(firstNumber([gsum.totalAmount],0)) + ' over ' + formatCount(firstNumber([gsum.transactionCount],0)) + ' gift' + (firstNumber([gsum.transactionCount],0) === 1 ? '' : 's') + ' · last ' + formatDateOnly(gsum.lastGiftAt) : 'No gifts recorded.');
        appendGeneratedTable(body, [
          {label:'Date', render:function(t){ return formatDateOnly(t.paidAt || t.createdAt); }},
          {label:'Reference', render:function(t){ return t.reference || '-'; }},
          {label:'Fund', render:function(t){ return t.fundName || t.fundCode || 'Giving'; }},
          {label:'Amount', align:'right', render:function(t){ return formatMoney(firstNumber([t.amount],0)); }},
          {label:'Net to church', align:'right', render:function(t){ return formatMoney(firstNumber([t.churchNetAmount, t.amount],0)); }},
          {label:'Method', render:function(t){ return labelize(t.provider || t.channel || '-'); }},
          {label:'Status', render:function(t){ return labelize(t.status || '-'); }}
        ], arrayOf(giving.transactions).slice(0,60), 'No gifts recorded.');
        appendPageSubhead(body, 'Care', followups.length ? 'Follow-ups for this person, newest first.' : 'No follow-ups for this person.');
        appendGeneratedTable(body, [
          {label:'Follow-up', render:function(f){ return f.title || labelize(f.followupType || 'Care'); }},
          {label:'Type', render:function(f){ return labelize(f.followupType || 'Care'); }},
          {label:'Assigned', render:function(f){ return f.assignedMemberName || '-'; }},
          {label:'Due', render:function(f){ return formatDateOnly(f.dueAt) || '-'; }},
          {label:'Status', render:function(f){ return labelize(f.status || 'Open'); }},
          {label:'Actions', render:function(f){ return actionButtons([{label:'Close', action:'followup-close', id:f.id, cls:'ghost', hidden:String(f.status || '').toUpperCase() === 'CLOSED' || !!f.completedAt}]); }}
        ], followups, 'No follow-ups for this person.');
        enhanceResponsiveTables(body);
      });
    }
    // First-time decision recorded after the altar call or from a decision card (founder 2026-09-27): tags the person
    // as a new convert and opens their new-convert follow-up. Same endpoint as the kiosk and the pastors app.
    async function recordBetaFirstTimeDecision(key, triggerButton){
      var row = betaPersonByKey(key);
      var label = row ? personName(row) : 'this person';
      var ok = await betaConfirm('Record that ' + label + ' made a first-time decision today? The new-converts team gets a follow-up.', {
        title:'First-time decision',
        confirmText:'Record decision'
      });
      if(!ok) return { message:'Cancelled.', refresh:false };
      if(triggerButton) triggerButton.disabled = true;
      return apiRequest('/api/admin/church-life/new-converts/decision', { method:'POST', body:{ memberPk:key } })
        .then(function(data){ return loadLiveData().then(function(){ return data; }); })
        .then(function(data){
          if(triggerButton) triggerButton.disabled = false;
          return { message:data && data.newConvert && data.newConvert.alreadyRecorded ? label + ' was already recorded. Their follow-up is up to date.' : 'Decision recorded for ' + label + '.' };
        }, function(err){ if(triggerButton) triggerButton.disabled = false; throw err; });
    }

    async function updateBetaPersonType(key, profileType, triggerButton){
      var row = betaPersonByKey(key);
      if(!row) throw new Error('Could not find that person. Refresh and try again.');
      var targetType = String(profileType || '').trim().toUpperCase();
      if(targetType !== 'MEMBER' && targetType !== 'VISITOR') throw new Error('Invalid profile type.');
      var label = personName(row);
      var ok = await betaConfirm((targetType === 'MEMBER' ? 'Mark ' : 'Move ') + label + (targetType === 'MEMBER' ? ' as a member?' : ' to visitors?'), {
        title:targetType === 'MEMBER' ? 'Mark as member' : 'Move to visitors',
        confirmText:targetType === 'MEMBER' ? 'Mark member' : 'Move visitor'
      });
      if(!ok) return { message:'Cancelled.', refresh:false };
      if(triggerButton) triggerButton.disabled = true;
      return apiRequest('/api/admin/church-life/member-profiles/' + encodeURIComponent(key), {
        method:'PUT',
        body:{
          profileType:targetType,
          ministryTags:personProfileTagsForType(row, targetType)
        }
      }).then(function(){
        return loadLiveData();
      }).then(function(){
        return { message:label + ' marked as ' + (targetType === 'MEMBER' ? 'member.' : 'visitor.'), refresh:false };
      }).finally(function(){
        if(triggerButton) triggerButton.disabled = false;
      });
    }
    async function deleteBetaPerson(key, triggerButton){
      var row = betaPersonByKey(key);
      if(!row) throw new Error('Could not find that person. Refresh and try again.');
      var label = personName(row);
      var newConvert = profileIsNewConvert(row);
      var ok = await betaConfirm(
        newConvert
          ? 'Delete test convert ' + label + '? This removes their member profile and linked New Converts care record.'
          : 'Delete ' + label + ' from this church? This clears their profile, group membership, contact details, and member ID.',
        {
        title:newConvert ? 'Delete new convert' : 'Delete person',
        confirmText:newConvert ? 'Delete convert' : 'Delete',
        danger:true
      });
      if(!ok) return { message:'Cancelled.', refresh:false };
      if(triggerButton) triggerButton.disabled = true;
      return apiRequest('/api/admin/church-life/member-profiles/' + encodeURIComponent(key), {
        method:'DELETE'
      }).then(function(){
        return loadLiveData();
      }).then(function(){
        return { message:label + (newConvert ? ' and the linked New Converts record were removed.' : ' removed from this church.'), refresh:false };
      }).finally(function(){
        if(triggerButton) triggerButton.disabled = false;
      });
    }
    function handleBetaPersonAction(button){
      var action = String(button.getAttribute('data-person-action') || '').trim();
      var key = String(button.getAttribute('data-person-id') || '').trim();
      if(!key) return;
      if(!live.token){
        redirectToAdminLogin();
        return;
      }
      if(action === 'details'){
        try { showBetaPersonDetail(key); } catch(err){ showToast(err && err.message ? err.message : 'Could not open details.'); }
        return;
      }
      // one person, one record: the records that look like this person, to merge onto this one
      if(action === 'merge'){
        if(window.ChurpayDuplicates && window.ChurpayDuplicates.reviewFor) window.ChurpayDuplicates.reviewFor(key, { onMerged:function(){ try { loadLiveData(); showBetaPersonDetail(key); } catch(_e) {} } });
        else showToast('Merging is loading. Try again in a moment.');
        return;
      }
      if(action === 'edit'){
        try {
          var row = betaPersonByKey(key);
          if(!row) throw new Error('Could not find that person. Refresh and try again.');
          openInlineActionCard('editMemberProfile', 'Edit profile', 'Update this person without leaving beta.', actionFields('editMemberProfile', {
            memberPk:key,
            fullName:personName(row),
            phone:row.phone || row.mobile || '',
            email:row.email || '',
            alternatePhone:row.alternatePhone || row.alternate_phone || '',
            alternateEmail:row.alternateEmail || row.alternate_email || '',
            joinDate:dateInputValue(row.joinDate || row.joinedAt || row.createdAt || row.created_at),
            householdName:row.householdName || row.household_name || '',
            householdRole:row.householdRole || row.household_role || '',
            addressLine1:row.addressLine1 || row.address_line1 || row.address || '',
            suburb:row.suburb || '',
            city:row.city || '',
            province:row.province || '',
            country:row.country || 'South Africa',
            whatsappNumber:row.whatsappNumber || row.whatsapp_number || row.phone || '',
            whatsappOptIn:row.whatsappOptIn === true || row.whatsapp_opt_in === true,
            consentContact:row.consentContact === true || row.consent_contact === true,
            consentData:row.consentData === true || row.consent_data === true,
            occupation:row.occupation || '',
            emergencyContactName:row.emergencyContactName || row.emergency_contact_name || '',
            emergencyContactPhone:row.emergencyContactPhone || row.emergency_contact_phone || '',
            emergencyContactRelation:row.emergencyContactRelation || row.emergency_contact_relation || '',
            baptismStatus:String(row.baptismStatus || row.baptism_status || 'UNKNOWN').toUpperCase(),
            ministryTags:personProfileTags(row).join(', '),
            notes:row.notes || ''
          }));
        } catch(err){
          showToast(err && err.message ? err.message : 'Could not open edit form.');
        }
        return;
      }
      Promise.resolve()
        .then(function(){
          if(action === 'mark-member') return updateBetaPersonType(key, 'MEMBER', button);
          if(action === 'mark-visitor') return updateBetaPersonType(key, 'VISITOR', button);
          if(action === 'delete') return deleteBetaPerson(key, button);
          if(action === 'record-decision') return recordBetaFirstTimeDecision(key, button);
          return { message:'Unknown person action.', refresh:false };
        })
        .then(function(result){
          if(result && result.message) showToast(result.message);
        })
        .catch(function(err){
          showToast(err && err.message ? err.message : 'Could not update person.');
        });
    }

    function actionFields(action, values){
      values = values || {};
      return arrayOf(betaActionConfig(action).fields).map(function(field){
        var next = Object.assign({}, field);
        if(next.type === 'projectSetup'){
          next.value = Object.assign({}, values);
          return next;
        }
        var name = next.name || next.label;
        if(Object.prototype.hasOwnProperty.call(values, name)) next.value = values[name];
        if(action === 'assignSchedule' && name === 'ministryRoleId' && values.scheduleId) next.options = function(){ return scheduleRoleSelectOptions(values.scheduleId); };
        return next;
      });
    }
    function showInlineRows(title, detail, columns, rows, emptyMessage){
      var page = activeGeneratedCard();
      if(!page) return null;
      var existing = page.querySelector('.row-action-panel');
      if(existing) existing.remove();
      var block = make('div','inline-action-card row-action-panel');
      block.appendChild(make('h4','', title || 'Details'));
      block.appendChild(make('p','', detail || 'Live rows loaded.'));
      appendGeneratedTable(block, columns, rows, emptyMessage || 'No rows returned.');
      page.appendChild(block);
      block.scrollIntoView({ behavior:'smooth', block:'nearest' });
      return block;
    }
    async function handleServiceDelete(serviceId){
      var row = rowById(live.services, serviceId);
      var label = row && (row.serviceName || row.name) || 'this service';
      var ok = await betaConfirm('Delete ' + label + '?', { title:'Delete service', confirmText:'Delete', danger:true });
      if(!ok) return { message:'Cancelled.', refresh:false };
      return apiRequest('/api/admin/church-life/services/' + encodeURIComponent(serviceId), { method:'DELETE' })
        .catch(async function(err){
          if(err && err.status === 409 && await betaConfirm('This service has attendance or check-in data. Delete it and its related rows?', { title:'Delete related service data', confirmText:'Delete all', danger:true })){
            return apiRequest('/api/admin/church-life/services/' + encodeURIComponent(serviceId) + '?force=1', { method:'DELETE' });
          }
          throw err;
        })
        .then(function(){ return 'Service deleted.'; });
    }
    async function handleGroupDelete(groupId){
      var row = rowById(live.groups, groupId);
      var label = row && row.name || 'this group';
      var ok = await betaConfirm('Delete ' + label + '?', { title:'Delete group', confirmText:'Delete', danger:true });
      if(!ok) return { message:'Cancelled.', refresh:false };
      return apiRequest('/api/admin/church-life/groups/' + encodeURIComponent(groupId), { method:'DELETE' })
        .catch(async function(err){
          if(err && err.status === 409 && await betaConfirm('This group has members, meetings, or attendance. Delete it and related rows?', { title:'Delete related group data', confirmText:'Delete all', danger:true })){
            return apiRequest('/api/admin/church-life/groups/' + encodeURIComponent(groupId) + '?force=1', { method:'DELETE' });
          }
          throw err;
        })
        .then(function(){ return 'Group deleted.'; });
    }
    /* Classic's "Selected group": members, recent meetings, and marking attendance for a meeting. */
    function showBetaGroupDetail(groupId){
      var group = rowById(live.groups, groupId) || {};
      var body = openBetaDetailPage(group.name || 'Group', [labelize(group.groupType || 'Group'), group.leaderName ? 'led by ' + group.leaderName : '', group.defaultLocation || '', group.meetingStartTime ? 'meets ' + row_meetingDay(group) + ' ' + group.meetingStartTime : ''].filter(Boolean).join(' · '));
      if(!body) return;
      body.appendChild(make('p','sub','Loading group…'));
      var base = '/api/admin/church-life/groups/' + encodeURIComponent(groupId);
      return Promise.all([
        apiRequest(base + '/members').catch(function(){ return { members:[] }; }),
        apiRequest(base + '/meetings' + buildQuery({ limit:24 })).catch(function(){ return { meetings:[] }; })
      ]).then(function(res){
        var members = arrayOf(res[0] && res[0].members), meetings = arrayOf(res[1] && res[1].meetings);
        clear(body);
        var actions = make('div','inline-page-actions');
        actions.appendChild(actionButtons([
          {label:'Add meeting', action:'group-meeting', id:groupId},
          {label:'Add member', action:'group-add-member', id:groupId, cls:'ghost'},
          {label:'Edit group', action:'group-edit', id:groupId, cls:'ghost'}
        ]));
        body.appendChild(actions);
        var K = window.BetaSunsetKit;
        if(K){
          var memberCount = members.length || group.memberCount || 0, lastAtt = group.lastAttendanceCount == null ? null : Number(group.lastAttendanceCount), avgAtt = group.averageAttendance == null ? null : Math.round(Number(group.averageAttendance) || 0);
          var meetsOn = [row_meetingDay(group), group.meetingStartTime ? String(group.meetingStartTime).slice(0,5) : ''].filter(Boolean).join(' · ');
          var groupCard = K.card('sunset', 'Group', [labelize(group.groupType || 'Group'), group.leaderName ? 'led by ' + group.leaderName : ''].filter(Boolean).join(' · '),
            '<div class="close-num"><b class="num">' + formatCount(memberCount) + '</b><span>in the group</span></div>' +
            recordSum(K, [['Meets', meetsOn], ['Where', group.defaultLocation], ['Leader', group.leaderName], ['Type', labelize(group.groupType || '')], ['Started', formatDateOnly(group.createdAt)]]));
          var attCard = K.card('sunset', 'Attendance', meetings.length ? formatCount(meetings.length || group.meetingCount || 0) + ' meeting' + (meetings.length === 1 ? '' : 's') + ' recorded' : 'No meetings recorded yet',
            '<div class="close-num"><b class="num">' + (lastAtt == null ? '—' : formatCount(lastAtt)) + '</b><span>at the last meeting' + (memberCount ? ' of ' + formatCount(memberCount) : '') + '</span></div>' +
            (memberCount && lastAtt != null ? K.bricks(K.pct(lastAtt, memberCount), 10) : '') +
            recordSum(K, [['Average attendance', avgAtt == null ? '' : formatCount(avgAtt)], ['Last meeting', meetings[0] ? formatDateOnly(meetings[0].meetingDate || meetings[0].startsAt) : '']]));
          var meetRows = meetings.slice(0,4).map(function(m){ var p = firstNumber([m.presentCount],0) + firstNumber([m.lateCount],0); var done = /done|held|complete|closed/i.test(String(m.status || '')) || !!m.attendanceCount; return K.row('ob-cal', formatDateOnly(m.meetingDate || m.startsAt) || 'Meeting', [m.location || group.defaultLocation || '', labelize(m.status || 'Scheduled')].filter(Boolean).join(' · '), done ? 'ok' : 'wait', m.attendanceCount ? p + ' of ' + formatCount(m.attendanceCount) : 'Not marked'); }).join('');
          var meetCard = K.card('sunset', 'Recent meetings', 'Newest first', meetRows ? '<div class="rows">' + meetRows + '</div>' : recordFine(K, 'The first meeting shows here once it is created.'));
          recordGrid(body, [groupCard, attCard, meetCard]);
        } else {
          renderMiniCard(body, [
            ['Members', formatCount(members.length || group.memberCount || 0)],
            ['Meetings', formatCount(meetings.length || group.meetingCount || 0)],
            ['Last attendance', group.lastAttendanceCount == null ? '-' : formatCount(group.lastAttendanceCount)],
            ['Average attendance', group.averageAttendance == null ? '-' : formatCount(Math.round(Number(group.averageAttendance) || 0))]
          ]);
        }
        appendPageSubhead(body, 'Members', 'Everyone in this group.');
        appendGeneratedTable(body, [
          {label:'Member', render:function(row){ return row.fullName || personName(row); }},
          {label:'Role', render:function(row){ return labelize(row.role || row.memberRole || 'Member'); }},
          {label:'Contact', render:function(row){ return [row.phone, row.email].filter(Boolean).join(' · ') || '-'; }},
          {label:'Joined', render:function(row){ return formatDateOnly(row.joinedOn || row.createdAt) || '-'; }}
        ], members, 'No members in this group yet.');
        appendPageSubhead(body, 'Recent meetings', 'Pick a meeting to mark who was there.');
        appendGeneratedTable(body, [
          {label:'Date', render:function(row){ return [formatDateOnly(row.meetingDate || row.startsAt), row.startsAt ? formatDateTime(row.startsAt).split(', ').pop() : ''].filter(Boolean).join(' · '); }},
          {label:'Location', render:function(row){ return row.location || group.defaultLocation || '-'; }},
          {label:'Status', render:function(row){ return labelize(row.status || 'Scheduled'); }},
          {label:'Attendance', align:'right', render:function(row){ var p = firstNumber([row.presentCount],0) + firstNumber([row.lateCount],0); return row.attendanceCount ? p + ' of ' + formatCount(row.attendanceCount) + ' marked' : 'Not marked'; }},
          {label:'Actions', render:function(row){ return actionButtons([{label:'Mark attendance', action:'group-meeting-attendance', id:row.id, extra:{ group:groupId }}]); }}
        ], meetings, 'No meetings yet. Create the first one above.');
        var host = make('div','beta-attendance-host'); host.setAttribute('data-attendance-host', groupId); body.appendChild(host);
      }).catch(function(err){ clear(body); body.appendChild(make('p','beta-detail-warning', err && err.message ? err.message : 'Could not load this group.')); });
    }
    function row_meetingDay(group){ var d = Number(group && group.meetingDayOfWeek); return Number.isFinite(d) && d >= 0 && d <= 6 ? ['Sunday','Monday','Tuesday','Wednesday','Thursday','Friday','Saturday'][d] : ''; }
    /* Attendance for one meeting: every member with Present / Late / Absent / Excused, saved in one go (Classic's "Meeting attendance"). */
    function showBetaMeetingAttendance(groupId, meetingId){
      var host = document.querySelector('[data-attendance-host="' + groupId + '"]'); if(!host) return;
      clear(host); host.appendChild(make('p','sub','Loading attendance…'));
      var url = '/api/admin/church-life/groups/' + encodeURIComponent(groupId) + '/meetings/' + encodeURIComponent(meetingId) + '/attendance';
      return apiRequest(url).then(function(data){
        var meeting = data && data.meeting || {}; var rows = arrayOf(data && data.attendance || data && data.rows || data && data.members);
        clear(host);
        appendPageSubhead(host, 'Meeting attendance · ' + (formatDateOnly(meeting.meetingDate || meeting.startsAt) || 'Meeting'), 'Mark each member, then save. Apologies sent in the app show as Excused.');
        var statuses = [['PRESENT','Present'],['LATE','Late'],['ABSENT','Absent'],['EXCUSED','Excused']];
        appendGeneratedTable(host, [
          {label:'Member', render:function(row){ return row.fullName || personName(row); }},
          {label:'Role', render:function(row){ return labelize(row.role || row.memberRole || 'Member'); }},
          {label:'Status', render:function(row){
            var sel = make('select'); sel.className = 'beta-attendance-status'; sel.setAttribute('data-member-pk', String(row.memberPk || row.memberId || ''));
            var none = make('option','','Not marked'); none.value = ''; sel.appendChild(none);
            statuses.forEach(function(st){ var o = make('option','', st[1]); o.value = st[0]; if(String(row.effectiveStatus || row.status || '').toUpperCase() === st[0]) o.selected = true; sel.appendChild(o); });
            return sel;
          }},
          {label:'Apology', render:function(row){ return row.apologyId ? [labelize(row.apologyReason || 'Apology'), row.apologyMessage || ''].filter(Boolean).join(' · ') : '-'; }}
        ], rows, 'No members to mark.');
        var bar = make('div','inline-page-actions');
        var save = make('button','btn primary','Save attendance'); save.type = 'button';
        save.addEventListener('click', function(){
          var attendance = Array.prototype.slice.call(host.querySelectorAll('.beta-attendance-status')).map(function(sel){ return { memberPk:sel.getAttribute('data-member-pk'), status:sel.value }; }).filter(function(item){ return item.memberPk && item.status; });
          save.disabled = true; save.textContent = 'Saving…';
          apiRequest(url, { method:'PUT', body:{ attendance:attendance } }).then(function(){
            showToast('Attendance saved for ' + formatCount(attendance.length) + ' member' + (attendance.length === 1 ? '' : 's') + '.');
            return loadLiveData();
          }).then(function(){ showBetaGroupDetail(groupId); }).catch(function(err){ showToast(err && err.message ? err.message : 'Could not save attendance.'); }).then(function(){ save.disabled = false; save.textContent = 'Save attendance'; });
        });
        bar.appendChild(save); host.appendChild(bar);
        host.scrollIntoView({ behavior:'smooth', block:'start' });
      }).catch(function(err){ clear(host); host.appendChild(make('p','beta-detail-warning', err && err.message ? err.message : 'Could not load attendance.')); });
    }
    function showGroupMembers(groupId){
      var group = rowById(live.groups, groupId);
      return apiRequest('/api/admin/church-life/groups/' + encodeURIComponent(groupId) + '/members').then(function(data){
        showInlineRows(
          (group && group.name || 'Group') + ' members',
          'Live group membership from Classic group management.',
          [
            {label:'Name', render:function(row){ return row.fullName || personName(row); }},
            {label:'Role', render:function(row){ return labelize(row.memberRole || row.role || 'Member'); }},
            {label:'Phone', render:function(row){ return row.phone || '-'; }},
            {label:'Email', render:function(row){ return row.email || '-'; }},
            {label:'Active', render:function(row){ return row.active === false ? 'No' : 'Yes'; }}
          ],
          arrayOf(data && data.members),
          'No members in this group yet.'
        );
        return { message:'Group members loaded.', refresh:false };
      });
    }
    function showEventRegistrations(eventId){
      var event = rowById(live.events, eventId);
      return apiRequest('/api/admin/church-life/events/' + encodeURIComponent(eventId) + '/registrations').then(function(data){
        var rows = arrayOf(data && data.registrations);
        showInlineRows(
          (event && event.title || 'Event') + ' registrations',
          'Live event registrations and check-in statuses.',
          [
            {label:'Name', render:function(row){ return row.memberName || row.fullName || row.name || '-'; }},
            {label:'Phone', render:function(row){ return row.memberPhone || row.phone || '-'; }},
            {label:'Email', render:function(row){ return row.memberEmail || row.email || '-'; }},
            {label:'Status', render:function(row){ return labelize(row.status || '-'); }},
            {label:'Checked in', render:function(row){ return row.checkedInAt ? formatDateOnly(row.checkedInAt) : '-'; }}
          ],
          rows,
          'No registrations for this event yet.'
        );
        return { message:'Event registrations loaded.', refresh:false };
      });
    }
    /* Several approved counts usually go to the bank as one deposit; the picks survive a page refresh until the
       deposit is created (or the page reloads). */
    var selectedCashCountIds = new Set();
    function selectedCashCounts(){
      return firstArrayValue(live.cashCountCandidates, ['cashCounts']).filter(function(row){ return selectedCashCountIds.has(String(row.id || '')) && String(row.reconciliationStatus || '').toUpperCase() === 'READY_TO_DEPOSIT'; });
    }
    function updateCashPickNote(){
      var picked = selectedCashCounts();
      var total = picked.reduce(function(t, row){ return t + Number(row.totalAmountCents || 0) / 100; }, 0);
      document.querySelectorAll('[data-cash-pick-note]').forEach(function(node){
        node.textContent = picked.length ? formatCount(picked.length) + ' count' + (picked.length === 1 ? '' : 's') + ' picked · ' + formatMoney(total) + ' in one deposit' : 'Nothing picked yet.';
      });
      document.querySelectorAll('[data-beta-row-action="cash-counts-deposit-selected"]').forEach(function(btn){ btn.disabled = !picked.length; });
    }
    document.addEventListener('change', function(ev){
      var pick = ev.target && ev.target.closest ? ev.target.closest('[data-cash-count-pick]') : null;
      if(!pick) return;
      var id = pick.getAttribute('data-cash-count-pick');
      if(pick.checked) selectedCashCountIds.add(id); else selectedCashCountIds.delete(id);
      updateCashPickNote();
    });
    /* One reported need, in full (founder 2026-10-04: "on admin portal we cant open the someone needs help, it only
       appears as text, no modal"). The portal's centred sheet; Assign and Helped are the row actions they always were. */
    function openHelpRequestSheet(row){
      if(!row) { showToast('That request is no longer open. Refresh the page.'); return; }
      closeActionModal();
      var status = String(row.status || 'NEW').toUpperCase();
      var closed = ['HELPED','DECLINED','DUPLICATE'].indexOf(status) >= 0;
      var backdrop = make('div','beta-modal-backdrop beta-form-backdrop open'); backdrop.id = 'betaFormModal';
      var modal = make('div','beta-modal beta-form-modal'); modal.setAttribute('role','dialog'); modal.setAttribute('aria-modal','true');
      var head = make('div','beta-form-modal__head'); var titleWrap = make('div');
      titleWrap.appendChild(make('h3','', row.title || labelize(row.needType) || 'Someone needs help'));
      titleWrap.appendChild(make('p','', [labelize(row.needType), row.urgency === 'URGENT' ? 'Urgent' : row.urgency === 'LOW' ? 'When there is time' : 'Soon', labelize(status)].filter(Boolean).join(' · ')));
      head.appendChild(titleWrap);
      var x = make('button','beta-form-modal__close'); x.type = 'button'; x.setAttribute('aria-label','Close'); x.appendChild(make('i','ti ti-x')); x.addEventListener('click', closeActionModal); head.appendChild(x);
      modal.appendChild(head);
      var body = make('div','inline-action-card beta-form-modal__body');
      var list = make('dl','help-sheet-facts');
      function fact(label, value, href){ if(!value) return; list.appendChild(make('dt','',label)); var dd = make('dd'); if(href){ var a = make('a','',value); a.href = href; dd.appendChild(a); } else dd.textContent = value; list.appendChild(dd); }
      fact('What they need', row.details || row.title);
      fact('Who', row.householdName || (row.forWhom === 'SELF' ? 'The member themselves' : row.forWhom === 'MEMBER' ? 'A member' : null));
      fact('Contact', row.contactName);
      fact('Phone', row.contactPhone, row.contactPhone ? 'tel:' + String(row.contactPhone).replace(/[^0-9+]/g,'') : null);
      fact('Address', [row.addressLine1, row.suburb, row.city, row.postalCode].filter(Boolean).join(', ') || row.area);
      fact('How to find it', row.directions);
      fact('Do they know?', row.householdKnows ? 'Yes, they asked for help' : 'No, the member noticed it. Start gently.');
      fact('Reported by', [row.raisedByName, row.createdAt ? formatDateShort(row.createdAt) : null].filter(Boolean).join(' · '));
      fact('Going', row.assignedName ? row.assignedName + (row.assignedAt ? ' · since ' + formatDateShort(row.assignedAt) : '') : 'Nobody yet');
      fact('What was done', row.resolutionNote);
      body.appendChild(list);
      var acts = make('div','inline-page-actions');
      var close = make('button','btn ghost','Close'); close.type = 'button'; close.addEventListener('click', closeActionModal); acts.appendChild(close);
      if(!closed){
        var assign = make('button','btn ghost', row.assignedMemberPk ? 'Send someone else' : 'Send someone'); assign.type = 'button'; assign.setAttribute('data-beta-row-action','help-assign'); assign.setAttribute('data-id', row.id); acts.appendChild(assign);
        var helped = make('button','btn primary','Helped'); helped.type = 'button'; helped.setAttribute('data-beta-row-action','help-helped'); helped.setAttribute('data-id', row.id); helped.addEventListener('click', closeActionModal); acts.appendChild(helped);
      }
      body.appendChild(acts);
      modal.appendChild(body); backdrop.appendChild(modal);
      document.body.appendChild(backdrop); document.body.classList.add('beta-form-modal-open');
      window.setTimeout(function(){ try{ close.focus(); }catch(_e){} }, 30);
    }
    async function handleBetaRowAction(button){
      var action = String(button.getAttribute('data-beta-row-action') || '').trim();
      var id = String(button.getAttribute('data-id') || '').trim();
      if(!action || !id) return;
      if(action.indexOf('inbox-') === 0){ bankInboxAction(action, id, button); return; }
      if(!live.token){
        redirectToAdminLogin();
        return;
      }
      var resultPromise;
      try{
        if(action === 'service-use'){
          openInlineActionCard('checkInMember', 'Use service', 'Check a member into the selected service.', actionFields('checkInMember', { serviceId:id }));
          return;
        }
        if(action === 'service-visitor'){
          openInlineActionCard('checkInVisitor', 'Visitor check-in', 'Capture and check a visitor into this service.', actionFields('checkInVisitor', { serviceId:id }));
          return;
        }
        if(action === 'service-child'){
          openInlineActionCard('childCheckIn', 'Child check-in', 'Check a child into this service.', actionFields('childCheckIn', { serviceId:id }));
          return;
        }
        if(action === 'service-attendance'){
          var attendanceService = rowById(live.services, id);
          openInlineActionCard('recordAttendance', 'Record attendance', 'Add manual headcount totals for this service.', actionFields('recordAttendance', {
            serviceId:id,
            adultsCount:'0',
            youthCount:'0',
            childrenCount:'0',
            firstTimeGuests:String(firstNumber([attendanceService && attendanceService.firstTimeGuests], 0))
          }));
          return;
        }
        if(action === 'service-edit'){
          var service = rowById(live.services, id);
          openInlineActionCard('editService', 'Edit service', 'Update this service in this portal.', actionFields('editService', {
            serviceId:id,
            serviceName:service && (service.serviceName || service.name) || '',
            serviceDate:dateInputValue(service && (service.serviceDate || service.startsAt)) || isoTodayLocal(),
            startsAtTime:timeInputValue(service && service.startsAt),
            endsAtTime:timeInputValue(service && service.endsAt),
            location:service && service.location || '',
            notes:service && service.notes || '',
            published:!service || service.published !== false,
            illo:service && service.illo || ''
          }));
          return;
        }
        if(action === 'service-stream'){
          resultPromise = apiRequest('/api/admin/church-life/services/' + encodeURIComponent(id) + '/stream-link').then(function(data){
            var link = data && data.stream && data.stream.link;
            return copyText(link).then(function(){ return { message:'Stream link copied.', refresh:false }; });
          });
        }else if(action === 'service-qr'){
          resultPromise = liveActionHandlers.serviceCheckInQr({ serviceId:id, qrAction:'DOWNLOAD' });
        }else if(action === 'service-delete'){
          resultPromise = handleServiceDelete(id);
        }else if(action === 'event-edit'){
          var event = rowById(live.events, id);
          openInlineActionCard('editEvent', 'Edit event', 'Update this event in this portal.', actionFields('editEvent', {
            eventId:id,
            title:event && event.title || '',
            startDate:dateInputValue(event && event.startsAt) || isoTodayLocal(),
            startTime:timeInputValue(event && event.startsAt),
            endDate:dateInputValue(event && event.endsAt),
            endTime:timeInputValue(event && event.endsAt),
            venue:event && event.venue || '',
            posterUrl:event && event.posterUrl || '',
            status:String(event && event.status || 'DRAFT').toUpperCase(),
            capacity:event && event.capacity || '',
            isTicketed:event && event.isTicketed === true,
            price:event && event.price || '',
            seatingMode:String(event && event.seatingMode || 'GENERAL').toUpperCase(),
            seatingSectionName:event && event.seatingSectionName || '',
            seatingRows:event && event.seatingRows || '',
            seatingSeatsPerRow:event && event.seatingSeatsPerRow || '',
            seatingAutoAssign:!event || event.seatingAutoAssign !== false,
            description:event && event.description || '',
            illo:event && event.illo || ''
          }));
          return;
        }else if(action === 'event-share'){
          resultPromise = copyText(eventPublicLink(rowById(live.events, id))).then(function(){ return { message:'Event link copied.', refresh:false }; });
        }else if(action === 'event-registrations'){
          resultPromise = showEventRegistrations(id);
        }else if(action === 'event-export'){
          resultPromise = downloadAuthenticatedText('/api/admin/church-life/events/' + encodeURIComponent(id) + '/registrations/export.csv', 'event-registrations-' + id + '.csv', 'text/csv;charset=utf-8').then(function(){ return { message:'Event registrations CSV downloaded.', refresh:false }; });
        }else if(action === 'group-edit'){
          var group = rowById(live.groups, id);
          openInlineActionCard('editGroup', 'Edit group', 'Update this group in this portal.', actionFields('editGroup', {
            groupId:id,
            name:group && group.name || '',
            groupType:String(group && group.groupType || 'SMALL_GROUP').toUpperCase(),
            defaultLocation:group && group.defaultLocation || '',
            meetingDayOfWeek:group && group.meetingDayOfWeek != null ? String(group.meetingDayOfWeek) : '',
            meetingStartTime:group && group.meetingStartTime || '',
            meetingDurationMinutes:group && group.meetingDurationMinutes || '90',
            active:!group || group.active !== false,
            description:group && group.description || ''
          }));
          return;
        }else if(action === 'group-open'){
          showBetaGroupDetail(id);
          return;
        }else if(action === 'person-record'){
          showBetaPersonDetail(id);
          return;
        }else if(action === 'person-followup'){
          var who = betaPersonByKey(id) || {};
          openInlineActionCard('createFollowup', 'New follow-up', 'Open a care follow-up for ' + (personName(who) || 'this person') + '.', actionFields('createFollowup', { memberRef:who.memberId || who.phone || who.email || id }));
          return;
        }else if(action === 'group-members'){
          resultPromise = showGroupMembers(id);
        }else if(action === 'group-meeting'){
          openInlineActionCard('createGroupMeeting', 'Create group meeting', 'Create the next meeting for this group.', actionFields('createGroupMeeting', { groupId:id }));
          return;
        }else if(action === 'group-meeting-attendance'){
          showBetaMeetingAttendance(String(button.getAttribute('data-group') || '').trim(), id);
          return;
        }else if(action === 'group-add-member'){
          openInlineActionCard('addGroupMember', 'Add group member', 'Add a member to this group.', actionFields('addGroupMember', { groupId:id }));
          return;
        }else if(action === 'group-delete'){
          resultPromise = handleGroupDelete(id);
        }else if(action === 'prayer-reply'){
          openInlineActionCard('replyPrayer', 'Reply to prayer request', 'Send a pastoral reply from this portal.', actionFields('replyPrayer', { requestId:id }));
          return;
        }else if(action === 'prayer-update'){
          var prayer = rowById(live.prayerRequests, id);
          openInlineActionCard('updatePrayer', 'Update prayer request', 'Assign or change the request status.', actionFields('updatePrayer', {
            requestId:id,
            status:String(prayer && prayer.status || 'ASSIGNED').toUpperCase(),
            assignedTeam:prayer && prayer.assignedTeam || '',
            visibility:prayer && prayer.visibility || ''
          }));
          return;
        }else if(action === 'prayer-close'){
          resultPromise = liveActionHandlers.updatePrayer({ requestId:id, status:'CLOSED' });
        }else if(action === 'ministry-edit'){
          var ministry = rowById(live.ministries, id);
          openInlineActionCard('editMinistry', 'Edit volunteer team', 'Update this ministry team.', actionFields('editMinistry', {
            ministryId:id,
            name:ministry && ministry.name || '',
            code:ministry && ministry.code || '',
            description:ministry && ministry.description || '',
            active:!ministry || ministry.active !== false
          }));
          return;
        }else if(action === 'volunteer-end-term'){
          openInlineActionCard('endVolunteerTerm', 'End volunteer term', 'End this volunteer term with a saved reason.', actionFields('endVolunteerTerm', { termId:id }));
          return;
        }else if(action === 'schedule-assign'){
          openInlineActionCard('assignSchedule', 'Assign schedule volunteer', 'Assign a member to this volunteer schedule.', actionFields('assignSchedule', { scheduleId:id }));
          return;
        }else if(action === 'project-edit'){
          var project = rowById(live.projects, id);
          openActionModal('editProject', { title:'Edit project', detail:'Update this project in this portal.', fields:actionFields('editProject', {
            projectId:id,
            title:project && project.title || '',
            fundId:project && project.fundId || '',
            targetAmount:project && project.targetAmount || '',
            visibility:String(project && project.visibility || 'PUBLIC').toUpperCase(),
            endsAt:dateInputValue(project && project.endsAt),
            summary:project && project.summary || '',
            story:project && project.story || '',
            imageUrls:normalizeProjectImageUrls([project && project.coverImageUrl].concat(project ? arrayOf(project.imageUrls) : [])).join('\n')
          }) });
          return;
        }else if(action === 'project-share'){
          resultPromise = copyText(projectPublicLink(rowById(live.projects, id))).then(function(){ return { message:'Project link copied.', refresh:false }; });
        }else if(action === 'project-preview'){
          var projectLink = projectPublicLink(rowById(live.projects, id));
          if(!projectLink) throw new Error('No project link available.');
          window.open(projectLink, '_blank', 'noopener,noreferrer');
          resultPromise = Promise.resolve({ message:'Project preview opened.', refresh:false });
        }else if(action === 'project-archive'){
          if(!await betaConfirm('Archive this project? It will stop appearing as an active public campaign.', { title:'Archive project', confirmText:'Archive', danger:true })) return;
          resultPromise = apiRequest('/api/admin/projects/' + encodeURIComponent(id), { method:'PATCH', body:{ action:'ARCHIVE' } }).then(function(){ return 'Project archived.'; });
        }else if(action === 'form-edit'){
          var editableForm = betaFormById(id) || {};
          openInlineActionCard('createChurchForm', 'Edit church form', 'Update fields, payment settings, and connections for this form.', actionFields('createChurchForm', {
            formId:id,
            template:editableForm.formType || editableForm.template || 'custom',
            title:editableForm.title || '',
            connectedTo:editableForm.connectedTo === 'Church workspace' ? '' : editableForm.connectedTo || '',
            paymentMode:editableForm.paymentModeCode || editableForm.paymentMode || 'none',
            feeAmount:String(firstNumber([editableForm.fee, editableForm.amount],0) || ''),
            depositPercent:String(firstNumber([editableForm.depositPercent],0) || ''),
            fields:JSON.stringify(betaFormFieldRows(editableForm)),
            closesAt:String(editableForm.closesAt || '').slice(0, 10),
            allowEdit:editableForm.allowEdit === false ? 'no' : 'yes',
            status:betaFormStatusCode(editableForm)
          }));
          return;
        }else if(action === 'form-copy-link'){
          resultPromise = copyText(betaFormPublicLink(betaFormById(id))).then(function(){ return { message:'Form link copied.', refresh:false }; });
        }else if(action === 'form-open-preview'){
          openFormPreviewPanel(betaFormById(id));
          showToast('Form preview opened.');
          return;
        }else if(action === 'form-publish' || action === 'form-pause'){
          var formRow = betaFormById(id);
          if(!betaSavedChurchForm(formRow)) throw new Error('Select a saved church form first.');
          var nextStatus = action === 'form-publish' ? 'PUBLISHED' : 'PAUSED';
          resultPromise = apiRequest('/api/admin/forms/' + encodeURIComponent(id), {
            method:'PATCH',
            body:betaFormUpdatePayload(formRow, nextStatus)
          }).then(function(){
            return { message:nextStatus === 'PUBLISHED' ? 'Form published.' : 'Form paused.', refresh:true };
          });
        }else if(action === 'form-download-proof'){
          resultPromise = betaDownloadFormSubmissionProof(id);
        }else if(action === 'form-view-submission'){
          resultPromise = betaViewFormSubmission(id);
        }else if(action === 'household-open'){
          resultPromise = betaOpenHousehold(id);
        }else if(action === 'household-merge'){
          resultPromise = betaMergeHousehold(id);
        }else if(action === 'household-remove'){
          resultPromise = betaConfirm('Remove this household? People keep their profiles and can be grouped again.', { title:'Remove household', confirmText:'Remove', danger:true }).then(function(yes){
            if(!yes) return { message:'', refresh:false };
            return betaHouseholdRequest('/api/admin/households/' + encodeURIComponent(id), { method:'DELETE' }).then(function(r){ refreshSectionPageNow(); return r; });
          });
        }else if(action === 'household-confirm' || action === 'household-dismiss'){
          var hhParts = String(id).split(':');
          resultPromise = (action === 'household-confirm'
            ? betaHouseholdRequest('/api/admin/households/' + encodeURIComponent(hhParts[0]) + '/members', { method:'POST', body:{ memberPk:hhParts[1] } })
            : betaHouseholdRequest('/api/admin/households/' + encodeURIComponent(hhParts[0]) + '/members/' + encodeURIComponent(hhParts[1]), { method:'DELETE' })
          ).then(function(r){ refreshSectionPageNow(); return r; });
        }else if(action === 'form-review-submission'){
          resultPromise = betaReviewFormSubmission(id);
        }else if(action === 'job-edit'){
          var job = rowById(live.jobs, id);
          openInlineActionCard('editJob', 'Edit church job', 'Update this job advert in this portal.', actionFields('editJob', {
            jobId:id,
            title:job && job.title || '',
            employmentType:String(job && job.employmentType || 'FULL_TIME').toUpperCase(),
            location:job && job.location || '',
            department:job && job.department || '',
            applicationEmail:job && job.applicationEmail || '',
            applicationUrl:job && job.applicationUrl || '',
            expiresAt:dateInputValue(job && job.expiresAt),
            summary:job && job.summary || '',
            description:job && job.description || '',
            requirements:job && job.requirements || ''
          }));
          return;
        }else if(action === 'job-share'){
          resultPromise = copyText(jobPublicLink(rowById(live.jobs, id))).then(function(){ return { message:'Job link copied.', refresh:false }; });
        }else if(action === 'job-close'){
          if(!await betaConfirm('Close this job advert?', { title:'Close job advert', confirmText:'Close', danger:true })) return;
          resultPromise = apiRequest('/api/admin/jobs/' + encodeURIComponent(id), { method:'PATCH', body:{ action:'CLOSE' } }).then(function(){ return 'Job closed.'; });
        }else if(action === 'job-cv'){
          resultPromise = downloadAuthenticatedFile('/api/admin/jobs/applications/' + encodeURIComponent(id) + '/cv').then(function(){ return { message:'CV downloaded.', refresh:false }; });
        }else if(action === 'transaction-refund'){
          var refundReason = await betaPrompt('Reason for refund:', { title:'Refund transaction', confirmText:'Submit refund', placeholder:'Giver requested refund', required:true, requiredMessage:'A refund reason is required.', danger:true });
          if(refundReason === null) return;
          refundReason = String(refundReason || '').trim();
          if(!refundReason) throw new Error('A refund reason is required.');
          resultPromise = apiRequest('/api/admin/dashboard/transactions/' + encodeURIComponent(id) + '/refund', { method:'POST', body:{ reason:refundReason } }).then(function(data){
            var refund = data && data.refund || {};
            if(data && data.manualFollowUp) return 'Refund needs manual follow-up with the payment provider.';
            if(refund && refund.skipped) return 'Refund already recorded for this transaction.';
            return 'Refund submitted.';
          });
        }else if(action === 'cash-confirm'){
          if(!await betaConfirm('Approve this cash giving record?', { title:'Approve cash giving', confirmText:'Approve' })) return;
          resultPromise = apiRequest('/api/admin/cash-givings/' + encodeURIComponent(id) + '/confirm', { method:'POST', body:{} }).then(function(){ return 'Cash giving approved.'; });
        }else if(action === 'cash-reject'){
          var cashReason = await betaPrompt('Reason for rejecting this cash giving record:', { title:'Reject cash giving', confirmText:'Reject', placeholder:'Enter rejection reason', required:true, requiredMessage:'A rejection reason is required.', danger:true });
          if(cashReason === null) return;
          cashReason = String(cashReason || '').trim();
          if(!cashReason) throw new Error('A rejection reason is required.');
          resultPromise = apiRequest('/api/admin/cash-givings/' + encodeURIComponent(id) + '/reject', { method:'POST', body:{ note:cashReason } }).then(function(){ return 'Cash giving rejected.'; });
        }else if(action === 'cash-count-confirm'){
          var pendingCount = firstArrayValue(live.cashCounts, ['cashCounts']).find(function(row){ return String(row.id || '') === id; }) || {};
          var countLabel = [pendingCount.serviceName || 'this service', formatMoney(Number(pendingCount.totalAmountCents || 0) / 100)].join(' · ');
          if(!await betaConfirm('Approve the kiosk cash count for ' + countLabel + '? Every fund line in the count is accepted.', { title:'Approve cash count', confirmText:'Approve' })) return;
          resultPromise = apiRequest('/api/admin/church-life/cash-counts/' + encodeURIComponent(id) + '/confirm', { method:'POST', body:{} }).then(function(){ return 'Cash count approved.'; });
        }else if(action === 'cash-count-reject'){
          var declineCount = firstArrayValue(live.cashCounts, ['cashCounts']).find(function(row){ return String(row.id || '') === id; }) || {};
          var declineReason = await betaPrompt('Why is this count rejected? The recorder and witness will need to count again.', { title:'Reject cash count · ' + [declineCount.serviceName || 'service', formatMoney(Number(declineCount.totalAmountCents || 0) / 100)].join(' · '), confirmText:'Decline', placeholder:'e.g. total does not match the envelopes', required:true, requiredMessage:'A reason is required.' });
          if(declineReason === null) return;
          declineReason = String(declineReason || '').trim();
          if(!declineReason) throw new Error('A reason is required.');
          resultPromise = apiRequest('/api/admin/church-life/cash-counts/' + encodeURIComponent(id) + '/reject', { method:'POST', body:{ note:declineReason } }).then(function(){ return 'Cash count declined.'; });
        }else if(action === 'cash-counts-deposit-selected'){
          var picked = selectedCashCounts();
          if(!picked.length){ showToast('Tick at least one approved count first.'); return; }
          var pickedDates = picked.map(function(row){ return dateInputValue(row.serviceDate || row.submittedAt) || isoTodayLocal(); }).sort();
          var pickedTotal = picked.reduce(function(t, row){ return t + Number(row.totalAmountCents || 0) / 100; }, 0);
          openInlineActionCard('cashDeposit', 'Deposit ' + formatCount(picked.length) + ' approved count' + (picked.length === 1 ? '' : 's'), 'One bank deposit for ' + picked.map(function(row){ return (row.serviceName || 'Service') + ' ' + formatDateOnly(row.serviceDate); }).join(', ') + ' · ' + formatMoney(pickedTotal) + ' counted.', actionFields('cashDeposit', {
            cashCountIds:picked.map(function(row){ return String(row.id); }).join(','),
            amount:String(pickedTotal),
            depositDate:isoTodayLocal(),
            coverageStart:pickedDates[0],
            coverageEnd:pickedDates[pickedDates.length - 1],
            bankReference:'',
            sourceAccountName:''
          }));
          return;
        }else if(action === 'cash-count-deposit'){
          var countRow = firstArrayValue(live.cashCountCandidates, ['cashCounts']).find(function(row){ return String(row.id || '') === id; }) || {};
          var countDate = dateInputValue(countRow.serviceDate || countRow.submittedAt) || isoTodayLocal();
          openInlineActionCard('cashDeposit', 'Deposit approved service count', 'Create a deposit linked to this recorder and witness count.', actionFields('cashDeposit', {
            cashCountIds:id,
            amount:String(Number(countRow.totalAmountCents || 0) / 100),
            depositDate:isoTodayLocal(),
            coverageStart:countDate,
            coverageEnd:countDate,
            bankReference:'',
            sourceAccountName:countRow.deviceLabel || ''
          }));
          return;
        }else if(action === 'help-open'){
          openHelpRequestSheet(arrayOf(live.helpRequests && live.helpRequests.requests).find(function(r){ return String(r.id) === id; }));
          return;
        }else if(action === 'help-assign'){
          // the people the pastor can send: the church's own members, by name
          var helpRow = arrayOf(live.helpRequests && live.helpRequests.requests).find(function(r){ return String(r.id) === id; }) || {};
          // always the centred sheet: it is also pressed from inside the request's own sheet
          openActionModal('assignHelp', { title:'Send someone to ' + (helpRow.householdName || 'this family'),
            detail:[helpRow.title, [helpRow.addressLine1, helpRow.suburb].filter(Boolean).join(', ')].filter(Boolean).join(' · '),
            fields:actionFields('assignHelp', { helpId:id, assignedMemberPk:helpRow.assignedMemberPk || '' }) });
          return;
        }else if(action === 'help-helped'){
          var note = await betaPrompt('What was done? This is kept with the record.', { title:'Mark as helped', confirmText:'Save' });
          if(note === null) return;
          resultPromise = apiRequest('/api/admin/church-life/help-requests/' + encodeURIComponent(id), { method:'PATCH', body:{ status:'HELPED', resolutionNote:String(note || '').trim() } })
            .then(function(){ refreshSectionPageNow(); return 'Marked as helped.'; });
        }else if(action === 'cash-deposit-explain'){
          var depositRow = firstArrayValue(live.cashDeposits, ['deposits']).find(function(row){ return String(row.id || '') === id; }) || {};
          var diff = Number(cashDepositDifference(depositRow) || 0);
          var outstanding = Math.abs(diff);
          // diff > 0: the bank took more than the counted cash, so name the extra giving.
          // diff < 0: the counted cash is more than was banked, and only a negative adjustment can close that.
          var detail = diff < 0
            ? 'Recorded cash is R ' + outstanding.toFixed(2) + ' more than this deposit. Use an adjustment of -' + outstanding.toFixed(2) + ' to close it.'
            : 'R ' + outstanding.toFixed(2) + ' of this deposit is still unexplained. Say what it was and the deposit can be reconciled.';
          openInlineActionCard('cashDepositExplain', 'Explain the difference', detail, actionFields('cashDepositExplain', {
            depositId:id,
            allocationType:diff < 0 ? 'ADJUSTMENT' : 'UNRECORDED_CASH',
            amount:outstanding ? String(diff < 0 ? -outstanding : outstanding) : '',
            fundId:'',
            donorName:'',
            donationDate:dateInputValue(depositRow.depositDate) || isoTodayLocal(),
            description:''
          }));
          return;
        }else if(action === 'cash-deposit-reconcile'){
          if(!await betaConfirm('Reconcile this cash deposit? This confirms the bank deposit is fully explained by recorded cash plus saved explanations.', { title:'Reconcile cash deposit', confirmText:'Reconcile' })) return;
          resultPromise = apiRequest('/api/admin/cash-deposits/' + encodeURIComponent(id) + '/reconcile', { method:'POST', body:{} }).then(function(){ return 'Cash deposit reconciled.'; });
        }else if(action === 'project-shop'){
          var shopProject = arrayOf(live.projects).filter(function(row){ return String(row.id) === String(id); })[0] || null;
          shopState.projectId = id;
          shopState.projectTitle = (shopProject && shopProject.title) || 'Project';
          shopState.data = null; shopState.orders = null; shopState.error = '';
          betaShopRefresh();
          var shopMountNode = document.getElementById('betaProjectShopMount');
          if(shopMountNode && shopMountNode.scrollIntoView) shopMountNode.scrollIntoView({ behavior:'smooth', block:'start' });
          return;
        }else if(action === 'shop-item-edit'){
          var shopItem = arrayOf(shopState.data && shopState.data.items).find(function(row){ return String(row.id || '') === id; }) || {};
          openInlineActionCard('editShopItem', 'Edit shop item', 'Update item price, stock, and fulfilment.', actionFields('editShopItem', {
            itemId:id,
            name:shopItem.name || '',
            price:String(firstNumber([shopItem.price],0) || ''),
            unitCost:String(firstNumber([shopItem.unitCost],0) || ''),
            variantsText:arrayOf(shopItem.variants).map(function(row){ return (row.label || row.key || 'Item') + (row.stock == null ? '' : ' x' + row.stock); }).join(', '),
            fulfilment:arrayOf(shopItem.fulfilment).join(',') || 'COLLECT',
            collectNote:shopItem.collectNote || '',
            impactNote:shopItem.impactNote || ''
          }));
          return;
        }else if(action === 'shop-item-archive'){
          if(!await betaConfirm('Archive this item? It disappears from the public page; past orders stay.', { title:'Archive shop item', confirmText:'Archive', danger:true })) return;
          resultPromise = apiRequest('/api/admin/project-items/' + encodeURIComponent(id), { method:'PATCH', body:{ status:'ARCHIVED' } }).then(function(){
            betaShopRefresh();
            return 'Item archived.';
          });
        }else if(action === 'shop-order-ready'){
          if(!await betaConfirm('Mark this order ready for collection?', { title:'Mark order ready', confirmText:'Mark ready' })) return;
          resultPromise = apiRequest('/api/admin/project-orders/' + encodeURIComponent(id) + '/status', { method:'POST', body:{ action:'READY' } }).then(function(){
            betaShopRefresh();
            return 'Order marked ready.';
          });
        }else if(action === 'shop-order-ship'){
          var shipCode = await betaPrompt('Paxi or courier tracking code (from the slip):', { title:'Ship order', confirmText:'Mark shipped', placeholder:'P84 3TX 91', required:true, requiredMessage:'The tracking code is required so the buyer can collect.' });
          if(shipCode === null) return;
          shipCode = String(shipCode || '').trim();
          if(!shipCode) throw new Error('The tracking code is required so the buyer can collect.');
          resultPromise = apiRequest('/api/admin/project-orders/' + encodeURIComponent(id) + '/status', { method:'POST', body:{ action:'SHIP', trackingCode:shipCode } }).then(function(){
            betaShopRefresh();
            return 'Order marked shipped.';
          });
        }else if(action === 'shop-order-fulfil'){
          if(!await betaConfirm('Mark this order as handed over?', { title:'Complete order', confirmText:'Complete' })) return;
          resultPromise = apiRequest('/api/admin/project-orders/' + encodeURIComponent(id) + '/status', { method:'POST', body:{ action:'FULFIL' } }).then(function(){
            betaShopRefresh();
            return 'Order completed.';
          });
        }else if(action === 'pledge-fulfil' || action === 'pledge-cancel'){
          var pledgeStatus = action === 'pledge-fulfil' ? 'FULFILLED' : 'CANCELLED';
          if(!await betaConfirm(action === 'pledge-fulfil' ? 'Mark this pledge fulfilled?' : 'Cancel this pledge?', {
            title:action === 'pledge-fulfil' ? 'Fulfil pledge' : 'Cancel pledge',
            confirmText:action === 'pledge-fulfil' ? 'Mark fulfilled' : 'Cancel pledge',
            danger:action === 'pledge-cancel'
          })) return;
          resultPromise = apiRequest('/api/admin/pledges/' + encodeURIComponent(id), { method:'PATCH', body:{ status:pledgeStatus } }).then(function(){
            return action === 'pledge-fulfil' ? 'Pledge marked fulfilled.' : 'Pledge cancelled.';
          });
        }else if(action === 'recurring-cancel'){
          if(!await betaConfirm('Cancel this recurring giving plan?', { title:'Cancel recurring giving', confirmText:'Cancel plan', danger:true })) return;
          resultPromise = apiRequest('/api/recurring-givings/' + encodeURIComponent(id) + '/cancel', { method:'POST', body:{} }).then(function(data){
            return data && data.alreadyCancelled ? 'Recurring plan was already cancelled.' : 'Recurring plan cancelled.';
          });
        }else if(action === 'statement-clear'){
          if(!await betaConfirm('Confirm that this bank statement line matches the linked finance record?', { title:'Clear statement match', confirmText:'Clear match' })) return;
          resultPromise = apiRequest('/api/admin/statement-imports/' + encodeURIComponent(id) + '/clear', { method:'POST', body:{} }).then(function(){
            return 'Statement match cleared.';
          });
        }else if(action === 'expense-edit'){
          var expenseRow = expenseRowsAll().find(function(row){ return String(row.id || '') === id; }) || {};
          openInlineActionCard('editExpense', 'Edit expense', 'Update this expense and return it to the approval queue.', actionFields('editExpense', {
            expenseId:id,
            version:String(expenseRow.version || ''),
            payee:expenseRow.payee || '',
            category:expenseRow.category || '',
            amount:String(firstNumber([expenseRow.amount],0) || ''),
            vatAmount:String(firstNumber([expenseRow.vatAmount],0) || ''),
            expenseDate:dateInputValue(expenseRow.expenseDate || expenseRow.createdAt),
            reference:expenseRow.reference || '',
            description:expenseRow.description || '',
            notes:expenseRow.notes || '',
            campusId:expenseRow.campusId || ''
          }));
          return;
        }else if(action === 'expense-receipt'){
          openInlineActionCard('attachExpenseReceipt', 'Attach receipt', 'Upload a PDF or image receipt to this expense.', actionFields('attachExpenseReceipt', { expenseId:id }));
          return;
        }else if(action === 'expense-open-receipt'){
          var receiptId = String(button.getAttribute('data-receipt') || '').trim();
          if(!receiptId) throw new Error('Receipt not found.');
          resultPromise = downloadAuthenticatedFile('/api/admin/expenses/' + encodeURIComponent(id) + '/receipts/' + encodeURIComponent(receiptId) + '/download?inline=1').then(function(){
            return { message:'Receipt opened.', refresh:false };
          });
        }else if(action === 'expense-needs-other'){
          showToast('You recorded this expense, so someone else approves it: another admin, a treasurer or finance staff. Add one in Admin › Access. Expenses from the bank statement you can approve yourself.');
          return;
        }else if(action === 'expense-approve'){
          var reviewedExpense = expenseRowsAll().find(function(row){ return String(row.id || '') === id; });
          if(!reviewedExpense) throw new Error('Refresh expenses and review this record again.');
          var reviewedExpenseVersion = reviewedExpense.version;
          var approveReason = await betaPrompt('Optional approval note:', { title:'Approve expense', confirmText:'Approve', placeholder:'Optional note' });
          if(approveReason === null) return;
          resultPromise = apiRequest('/api/admin/expenses/' + encodeURIComponent(id) + '/approve', { method:'POST', body:{ version:reviewedExpenseVersion, reason:String(approveReason || '').trim() } }).then(function(){ return 'Expense approved.'; });
        }else if(action === 'expense-reject'){
          var reviewedExpense = expenseRowsAll().find(function(row){ return String(row.id || '') === id; });
          if(!reviewedExpense) throw new Error('Refresh expenses and review this record again.');
          var reviewedExpenseVersion = reviewedExpense.version;
          var rejectReason = await betaPrompt('Reason for rejecting this expense:', { title:'Reject expense', confirmText:'Reject', placeholder:'Enter rejection reason', required:true, requiredMessage:'A rejection reason is required.', danger:true });
          if(rejectReason === null) return;
          rejectReason = String(rejectReason || '').trim();
          if(!rejectReason) throw new Error('A rejection reason is required.');
          resultPromise = apiRequest('/api/admin/expenses/' + encodeURIComponent(id) + '/reject', { method:'POST', body:{ version:reviewedExpenseVersion, reason:rejectReason } }).then(function(){ return 'Expense rejected.'; });
        }else if(action === 'expense-void'){
          var reviewedExpense = expenseRowsAll().find(function(row){ return String(row.id || '') === id; });
          if(!reviewedExpense) throw new Error('Refresh expenses and review this record again.');
          var reviewedExpenseVersion = reviewedExpense.version;
          var voidReason = await betaPrompt('Reason for voiding this expense:', { title:'Void expense', confirmText:'Void', placeholder:'Enter void reason', danger:true });
          if(voidReason === null) return;
          resultPromise = apiRequest('/api/admin/expenses/' + encodeURIComponent(id) + '/void', { method:'POST', body:{ version:reviewedExpenseVersion, reason:String(voidReason || '').trim() } }).then(function(){ return 'Expense voided.'; });
        }else if(action === 'asset-edit'){
          var assetRow = firstArrayValue(live.assets, ['assets']).find(function(row){ return String(row.id || '') === id; }) || {};
          openInlineActionCard('registerAsset', 'Edit church asset', 'Update this asset record.', actionFields('registerAsset', {
            assetId:id, name:assetRow.name || '', category:assetRow.category || '', quantity:String(assetRow.quantity || 1),
            unitCost:String(firstNumber([assetRow.unitCost],0) || ''), location:assetRow.location || '',
            condition:String(assetRow.condition || 'GOOD').toUpperCase(), purchaseDate:dateInputValue(assetRow.purchaseDate),
            usefulLifeYears:assetRow.usefulLifeMonths ? String(Math.round(Number(assetRow.usefulLifeMonths) / 12 * 100) / 100) : '', salvageValue:firstNumber([assetRow.salvageValue],0) ? String(firstNumber([assetRow.salvageValue],0)) : '',
            depreciationMethod:String(assetRow.depreciationMethod || 'STRAIGHT_LINE').toUpperCase(), notes:assetRow.notes || assetRow.description || ''
          }));
          return;
        }else if(action === 'asset-retire'){
          var assetReason = await betaPrompt('Reason for retiring this asset:', { title:'Retire asset', confirmText:'Retire', placeholder:'Broken, sold, donated, lost...', danger:true });
          if(assetReason === null) return;
          resultPromise = apiRequest('/api/admin/assets/' + encodeURIComponent(id) + '/retire', { method:'POST', body:{ reason:String(assetReason || '').trim(), status:'RETIRED' } }).then(function(){ return 'Asset retired.'; });
        }else if(action === 'liability-edit'){
          var liabilityRow = firstArrayValue(live.liabilities, ['liabilities']).find(function(row){ return String(row.id || '') === id; }) || {};
          openInlineActionCard('registerLiability', 'Edit church liability', 'Update this liability record.', actionFields('registerLiability', {
            liabilityId:id, name:liabilityRow.name || '', creditorName:liabilityRow.creditorName || '', category:liabilityRow.category || '',
            liabilityType:String(liabilityRow.liabilityType || 'OTHER').toUpperCase(), originalAmount:String(firstNumber([liabilityRow.originalAmount],0) || ''),
            outstandingAmount:String(firstNumber([liabilityRow.outstandingAmount],0) || ''), dueDate:dateInputValue(liabilityRow.dueDate),
            reference:liabilityRow.reference || '', notes:liabilityRow.notes || liabilityRow.description || ''
          }));
          return;
        }else if(action === 'liability-settle'){
          var settleReason = await betaPrompt('Reason for settling this liability:', { title:'Settle liability', confirmText:'Settle', placeholder:'Paid in full / settled by agreement' });
          if(settleReason === null) return;
          resultPromise = apiRequest('/api/admin/liabilities/' + encodeURIComponent(id) + '/settle', { method:'POST', body:{ reason:String(settleReason || '').trim(), status:'SETTLED' } }).then(function(){ return 'Liability settled.'; });
        }else if(action === 'liability-write-off'){
          var liabilityWriteOffReason = await betaPrompt('Reason for writing off this liability:', { title:'Write off liability', confirmText:'Write off', placeholder:'Board approved write-off / incorrect record', danger:true });
          if(liabilityWriteOffReason === null) return;
          resultPromise = apiRequest('/api/admin/liabilities/' + encodeURIComponent(id) + '/settle', { method:'POST', body:{ reason:String(liabilityWriteOffReason || '').trim(), status:'WRITTEN_OFF' } }).then(function(){ return 'Liability written off.'; });
        }else if(action === 'payroll-employee-edit'){
          var employeeRow = firstArrayValue(live.payroll, ['employees']).find(function(row){ return String(row.id || '') === id; }) || {};
          openInlineActionCard('savePayrollEmployee', 'Edit payroll employee', 'Update the employee payroll profile.', actionFields('savePayrollEmployee', {
            employeeId:id, memberId:employeeRow.memberId || '', employeeNumber:employeeRow.employeeNumber || '',
            fullName:employeeRow.fullName || '', roleTitle:employeeRow.roleTitle || employeeRow.role || '',
            baseSalary:String(firstNumber([employeeRow.baseSalary],0) || ''), payType:String(employeeRow.payType || 'MONTHLY').toUpperCase(),
            email:employeeRow.email || '', phone:employeeRow.phone || '', idNumber:employeeRow.idNumber || '', dateOfBirth:dateInputValue(employeeRow.dateOfBirth),
            taxNumber:employeeRow.taxNumber || '', uifNumber:employeeRow.uifNumber || '', bankName:employeeRow.bankName || '',
            bankAccountHolder:employeeRow.bankAccountHolder || '', bankAccountNumber:employeeRow.bankAccountNumber || '',
            bankBranchCode:employeeRow.bankBranchCode || '', payeExempt:employeeRow.payeExempt === true,
            uifExempt:employeeRow.uifExempt === true, sdlExempt:employeeRow.sdlExempt === true, status:String(employeeRow.status || 'ACTIVE').toUpperCase(),
            campusId:employeeRow.campusId || ''
          }));
          return;
        }else if(action === 'payroll-member-add'){
          var payrollMember = arrayOf(live.payrollMemberOptions).find(function(row){ return String(row.id || '') === id; }) || {};
          openInlineActionCard('savePayrollEmployee', 'Add member to payroll', 'Confirm the payroll details for this existing church member.', actionFields('savePayrollEmployee', {
            memberId:id,
            employeeNumber:payrollMember.memberId || '',
            fullName:payrollMember.fullName || '',
            roleTitle:payrollMember.volunteerRoles || labelize(payrollMember.role || ''),
            payType:'MONTHLY',
            baseSalary:'',
            email:payrollMember.email || '',
            phone:payrollMember.phone || '',
            dateOfBirth:dateInputValue(payrollMember.dateOfBirth),
            bankAccountHolder:payrollMember.fullName || '',
            status:'ACTIVE'
          }));
          return;
        }else if(action === 'payout-details'){
          showBetaPayoutDetail(id);
          return;
        }else if(action === 'payroll-approve'){
          // A church with one admin approves its own run after ticking that it knows; with two or more, the
          // person who prepared the run cannot approve it (the API says who else can).
          var selfPayrollApproval = function(message){
            return betaConfirm((message || 'You are the only person who can approve payroll. Approving your own run will be recorded.') + ' The run will show as self-approved, so a treasurer or auditor can see it. To keep two people on pay, give a treasurer or elder the Admin role.', {
              title:'Approve your own pay run',
              confirmText:'Approve my own run',
              acknowledge:'I checked this run and I am approving it myself.'
            });
          };
          var soleApprover = live.payroll && live.payroll.approval && Number(live.payroll.approval.approvers) === 1;
          if(soleApprover){
            if(!await selfPayrollApproval()) return;
            resultPromise = liveActionHandlers.approvePayroll({ runId:id, selfApprove:true });
          }else{
            if(!await betaConfirm('Approve this payroll run?', { title:'Approve payroll', confirmText:'Approve' })) return;
            resultPromise = liveActionHandlers.approvePayroll({ runId:id }).catch(function(err){
              if(!err || err.code !== 'PAYROLL_SELF_APPROVAL_CONFIRM') throw err;
              return selfPayrollApproval(err.message).then(function(ok){
                return ok ? liveActionHandlers.approvePayroll({ runId:id, selfApprove:true }) : { message:'Payroll run not approved.', refresh:false };
              });
            });
          }
        }else if(action === 'payroll-paid'){
          if(!await betaConfirm('Mark this payroll run as paid?', { title:'Mark payroll paid', confirmText:'Mark paid' })) return;
          resultPromise = liveActionHandlers.markPayrollPaid({ runId:id });
        }else if(action === 'payroll-payslip' || action === 'payroll-payslip-print'){
          // the run's payslips open inside the portal: pick the person or all of them, then Print or Download PDF
          resultPromise = openPayslipViewer(id, String(button.getAttribute('data-item') || '').trim(), action === 'payroll-payslip-print').then(function(){
            return { message:action === 'payroll-payslip-print' ? 'Payslips ready to print.' : 'Payslips open.', refresh:false };
          });
        }else if(action === 'payroll-bank-batch'){
          resultPromise = downloadAuthenticatedText('/api/admin/payroll/runs/' + encodeURIComponent(id) + '/bank-batch.csv', 'payroll-bank-batch-' + id + '.csv', 'text/csv;charset=utf-8').then(function(){ return { message:'Payroll bank batch CSV downloaded.', refresh:false }; });
        }else if(action === 'certificate-issue'){
          if(!await betaConfirm('Issue this Section 18A certificate?', { title:'Issue 18A certificate', confirmText:'Issue' })) return;
          resultPromise = liveActionHandlers.certs({ donorKey:id, taxYear:(live.section18a && live.section18a.taxYear) || new Date().getFullYear() });
        }else if(action === 'certificate-pdf'){
          resultPromise = downloadAuthenticatedFile('/api/admin/section18a/certificates/' + encodeURIComponent(id) + '/pdf').then(function(){ return { message:'Certificate PDF downloaded.', refresh:false }; });
        }else if(action === 'certificate-email'){
          if(!await betaConfirm('Email this Section 18A certificate to the donor?', { title:'Email 18A certificate', confirmText:'Send email' })) return;
          resultPromise = apiRequest('/api/admin/section18a/certificates/' + encodeURIComponent(id) + '/email', { method:'POST', body:{} }).then(function(){ return 'Certificate emailed.'; });
        }else if(action === 'certificate-reissue'){
          if(!await betaConfirm('Reissue this Section 18A certificate?', { title:'Reissue 18A certificate', confirmText:'Reissue' })) return;
          resultPromise = apiRequest('/api/admin/section18a/certificates/' + encodeURIComponent(id) + '/reissue', { method:'POST', body:{} }).then(function(){ return 'Certificate reissued.'; });
        }else if(action === 'certificate-void'){
          var certificateVoidReason = await betaPrompt('Reason for voiding this certificate:', { title:'Void 18A certificate', confirmText:'Void certificate', placeholder:'Incorrect donor details or amount', required:true, danger:true });
          if(certificateVoidReason === null) return;
          resultPromise = apiRequest('/api/admin/section18a/certificates/' + encodeURIComponent(id) + '/void', { method:'POST', body:{ reason:String(certificateVoidReason || '').trim() } }).then(function(){ return 'Certificate voided.'; });
        }else if(action === 'section18a-tax-details'){
          var donorRow = arrayOf(live.section18a && live.section18a.donors).find(function(row){
            return String(row.donorKey || row.key || row.email || row.phone || '').trim() === id;
          }) || {};
          openInlineActionCard('updateIt3dDonor', 'Save 18A donor tax details', 'Capture donor identity details used by the IT3(d) draft export.', [
            hiddenField('donorKey', id),
            {label:'Tax year', name:'taxYear', inputType:'number', value:String((live.section18a && live.section18a.taxYear) || new Date().getFullYear()), required:true},
            {label:'Tax reference', name:'taxReference', value:donorRow.taxReference || '', placeholder:'Donor tax number'},
            {label:'ID / registration number', name:'identificationNumber', value:donorRow.identificationNumber || '', placeholder:'SA ID, passport, or entity registration'},
            {label:'Address line 1', name:'addressLine1', value:donorRow.addressLine1 || '', placeholder:'Street address'},
            {label:'Address line 2', name:'addressLine2', value:donorRow.addressLine2 || '', placeholder:'Building, unit, or care of'},
            {label:'Suburb', name:'suburb', value:donorRow.suburb || '', placeholder:'Suburb'},
            {label:'City', name:'city', value:donorRow.city || '', placeholder:'City'},
            {label:'Province', name:'province', value:donorRow.province || '', placeholder:'Province'},
            {label:'Postal code', name:'postalCode', value:donorRow.postalCode || '', placeholder:'Postal code'},
            {label:'Country', name:'country', value:donorRow.country || 'South Africa'}
          ]);
          return;
        }else if(action === 'network-accept' || action === 'network-decline'){
          var accept = action === 'network-accept';
          if(!await betaConfirm(accept ? 'Head office will see this church\'s monthly totals (giving, members, last Sunday), never member details. You can leave at any time.' : 'Decline this invitation?', { title:accept ? 'Join the network' : 'Decline the invitation', confirmText:accept ? 'Join' : 'Decline' })) return;
          resultPromise = apiRequest('/api/admin/networks/' + encodeURIComponent(id) + '/respond', { method:'POST', body:{ accept:accept } }).then(function(){ return refreshLiveResult(accept ? 'Joined the network.' : 'Invitation declined.'); });
        }else if(action === 'network-leave'){
          if(!await betaConfirm('Head office stops seeing this church\'s totals. Levies already worked out stay on record.', { title:'Leave the network', confirmText:'Leave', danger:true })) return;
          resultPromise = apiRequest('/api/admin/networks/' + encodeURIComponent(id) + '/leave', { method:'POST', body:{} }).then(function(){ return refreshLiveResult('Left the network.'); });
        }else if(action === 'network-remove'){
          var net = live.networks && live.networks.headOf;
          if(!net || !await betaConfirm('Remove this assembly from the network? It can be invited again later.', { title:'Remove assembly', confirmText:'Remove', danger:true })) return;
          resultPromise = apiRequest('/api/admin/networks/' + encodeURIComponent(net.id) + '/members/' + encodeURIComponent(id), { method:'DELETE' }).then(function(){ return refreshLiveResult('Assembly removed.'); });
        }else if(action === 'levy-paid' || action === 'levy-waive' || action === 'levy-due'){
          var netL = live.networks && live.networks.headOf; if(!netL) return;
          var levyStatus = action === 'levy-paid' ? 'PAID' : action === 'levy-waive' ? 'WAIVED' : 'DUE';
          var reference = '';
          if(levyStatus === 'PAID'){ reference = await betaPrompt('The reference on head office\'s bank statement (optional).', { title:'Mark levy paid', confirmText:'Mark paid', placeholder:'e.g. GFC SOWETO SEPT' }); if(reference === null) return; }
          resultPromise = apiRequest('/api/admin/networks/' + encodeURIComponent(netL.id) + '/levies/' + encodeURIComponent(id), { method:'PATCH', body:{ status:levyStatus, reference:reference || '' } }).then(function(){ return refreshLiveResult(levyStatus === 'PAID' ? 'Levy marked paid.' : levyStatus === 'WAIVED' ? 'Levy waived.' : 'Levy set back to due.'); });
        }else if(action === 'campus-bank'){
          var bankBranch = rowById(live.campuses, id) || {};
          resultPromise = apiRequest('/api/churches/paystack/banks').then(function(data){
            live.paystackBanks = arrayOf(data && data.banks);
            openInlineActionCard('connectBranchBank', 'Bank account · ' + (bankBranch.name || 'Branch'), 'Gifts to ' + (bankBranch.name || 'this branch') + ' will settle into this account.', actionFields('connectBranchBank', { campusId:id }));
            return { message:'Enter the branch account.', refresh:false };
          });
        }else if(action === 'campus-bank-off'){
          var offBranch = rowById(live.campuses, id) || {};
          if(!await betaConfirm('New gifts to ' + (offBranch.name || 'this branch') + ' will settle into the church account again. Payouts already made are not affected.', { title:'Use the church account', confirmText:'Use church account', danger:true })) return;
          resultPromise = apiRequest('/api/admin/campuses/' + encodeURIComponent(id) + '/bank', { method:'DELETE' }).then(function(){ return refreshLiveResult((offBranch.name || 'The branch') + ' uses the church account again.'); });
        }else if(action === 'staff-branches-edit'){
          var staffRow = arrayOf(live.staffBranches && live.staffBranches.staff).find(function(row){ return String(row.memberId || '') === id; }) || {};
          openInlineActionCard('setStaffBranches', 'Branch access · ' + (staffRow.fullName || 'Person'), 'Pick the branches ' + (staffRow.fullName || 'this person') + ' works in. None = the whole church.', actionFields('setStaffBranches', {
            memberId:id, campusIds:arrayOf(staffRow.campusIds).join(',')
          }));
          return;
        }else if(action === 'campus-edit'){
          var campusRow = rowById(live.campuses, id) || {};
          openInlineActionCard('saveCampus', 'Edit campus', 'Update the campus name, code or status.', actionFields('saveCampus', {
            campusId:id, name:campusRow.name || '', code:campusRow.code || '', status:String(campusRow.status || (campusRow.active === false ? 'INACTIVE' : 'ACTIVE')).toUpperCase(),
            isMain:campusRow.isMain === true
          }));
          return;
        }else if(action === 'fund-edit'){
          var fundRow = rowById(live.funds, id) || {};
          openInlineActionCard('createFund', 'Edit fund', 'Update the fund name, code, status or monthly target.', actionFields('createFund', {
            fundId:id, name:fundRow.name || '', code:fundRow.code || '', active:fundRow.active === false ? 'false' : 'true', illo:fundRow.iconId || fundRow.illo || '',
            monthlyTarget:Number(fundRow.monthlyTarget) > 0 ? String(Number(fundRow.monthlyTarget)) : ''
          }));
          return;
        }else if(action === 'fund-qr'){
          resultPromise = liveActionHandlers.generateQr({ fundId:id, amount:'' });
        }else if(action === 'fund-link'){
          resultPromise = liveActionHandlers.createGivingLink({ fundId:id, amountType:'OPEN', expiresInHours:'48', maxUses:'1' });
        }else if(action === 'child-profile-edit'){
          var childProfile = firstArrayValue(live.childrenHousehold, ['children']).find(function(row){
            return String(row.selectionKey || row.id || '') === id;
          }) || {};
          openInlineActionCard('editChildProfile', 'Edit child profile', 'Update this household or returning walk-in child record.', actionFields('editChildProfile', {
            source:String(childProfile.source || 'HOUSEHOLD').toUpperCase(),
            childId:childProfile.id || '',
            parentMemberPk:childProfile.parentMemberPk || arrayOf(childProfile.parentMemberPks)[0] || '',
            selectionKey:childProfile.selectionKey || '',
            childName:childProfile.childName || childProfile.childMemberName || '',
            dateOfBirth:dateInputValue(childProfile.dateOfBirth),
            relationship:String(childProfile.relationship || 'CHILD').toUpperCase(),
            schoolGrade:childProfile.schoolGrade || '',
            parentName:childProfile.parentMemberName || childProfile.parentName || '',
            parentPhone:childProfile.parentPhone || '',
            parentEmail:childProfile.parentEmail || ''
          }));
          return;
        }else if(action === 'child-pickup-row'){
          openInlineActionCard('childPickup', 'Record child pickup', 'Record pickup for this open child check-in.', actionFields('childPickup', { checkInId:id }));
          return;
        }else if(action === 'followup-detail'){
          var followup = rowById(live.followups, id);
          openInlineActionCard('createFollowup', followup && followup.title || 'Follow-up detail', followup && (followup.details || followup.notes) || 'Review this follow-up in beta.', []);
          return;
        }else if(action === 'followup-close'){
          var follow = rowById(live.followups, id) || {};
          if(!await betaConfirm('Close this follow-up?', { title:'Close follow-up', confirmText:'Close' })) return;
          resultPromise = apiRequest('/api/admin/church-life/followups/' + encodeURIComponent(id), { method:'PATCH', body:{
            status:'CLOSED',
            title:follow.title || follow.visitorName || follow.memberName || 'Follow-up',
            followupType:follow.followupType || 'CARE',
            priority:follow.priority || 'NORMAL',
            details:follow.details || '',
            notes:follow.notes || ''
          } }).then(function(){ return 'Follow-up closed.'; });
        }else if(action === 'apology-ack'){
          var reply = await betaPrompt('Optional pastoral reply for this apology:', { title:'Acknowledge apology', confirmText:'Acknowledge', placeholder:'Optional reply' });
          if(reply === null) return;
          resultPromise = apiRequest('/api/admin/church-life/apologies/' + encodeURIComponent(id), { method:'PATCH', body:{ message:String(reply || '').trim() } }).then(function(){ return 'Apology acknowledged.'; });
        }else if(action === 'device-reset'){
          var pin = await betaPrompt('New 4-6 digit PIN:', { title:'Reset access PIN', confirmText:'Reset PIN', placeholder:'4-6 digits', required:true, requiredMessage:'PIN is required.' });
          if(pin === null) return;
          if(!/^\d{4,6}$/.test(String(pin).trim())) throw new Error('PIN must contain 4-6 digits.');
          resultPromise = apiRequest('/api/admin/device-accounts/' + encodeURIComponent(id) + '/reset-pin', { method:'POST', body:{ pin:String(pin).trim() } }).then(function(){ return 'Access PIN reset.'; });
        }else if(action === 'device-delete'){
          if(!await betaConfirm('Remove this access login?', { title:'Remove access', confirmText:'Remove', danger:true })) return;
          resultPromise = apiRequest('/api/admin/device-accounts/' + encodeURIComponent(id), { method:'DELETE' }).then(function(){ return 'Device account deleted.'; });
        }else if(action === 'counter-pin-set'){
          var counterPin = await betaPrompt('Set a personal four-digit counter PIN:', { title:'Offering counter PIN', confirmText:'Save PIN', placeholder:'4 digits', required:true, requiredMessage:'A four-digit PIN is required.' });
          if(counterPin === null) return;
          if(!/^\d{4}$/.test(String(counterPin).trim())) throw new Error('Counter PIN must contain exactly 4 digits.');
          resultPromise = apiRequest('/api/admin/members/' + encodeURIComponent(id) + '/counter-pin', { method:'POST', body:{ pin:String(counterPin).trim() } }).then(function(){ return 'Offering counter PIN saved.'; });
        }else if(action === 'counter-pin-remove'){
          if(!await betaConfirm('Remove this person’s offering counter access?', { title:'Remove counter access', confirmText:'Remove access', danger:true })) return;
          resultPromise = apiRequest('/api/admin/members/' + encodeURIComponent(id) + '/counter-pin', { method:'DELETE' }).then(function(){ return 'Offering counter access removed.'; });
        }else if(action === 'paystack-disconnect'){
          openActionPage('disconnectPaystack', { panel:document.querySelector('.panel[data-panel="admin"]') });
          return;
        }else if(action === 'webhook-retry'){
          if(!await betaConfirm('Retry this webhook inbox row?', { title:'Retry webhook row', confirmText:'Retry' })) return;
          resultPromise = apiRequest('/api/admin/operations/reliability/webhook-inbox/' + encodeURIComponent(id) + '/retry', { method:'POST', body:{ provider:'paystack' } }).then(function(data){
            return data && data.retried === false ? 'Webhook row could not be retried from this status.' : 'Webhook row queued for retry.';
          });
        }else if(action === 'reconciliation-resolve' || action === 'reconciliation-ignore'){
          var reconciliationNote = await betaPrompt('Resolution note:', { title:action === 'reconciliation-ignore' ? 'Ignore reconciliation incident' : 'Resolve reconciliation incident', confirmText:action === 'reconciliation-ignore' ? 'Ignore' : 'Resolve', placeholder:'Optional resolution note' });
          if(reconciliationNote === null) return;
          resultPromise = apiRequest('/api/admin/operations/reliability/reconciliation-incidents/' + encodeURIComponent(id) + '/resolve', {
            method:'POST',
            body:{ status:action === 'reconciliation-ignore' ? 'IGNORED' : 'RESOLVED', note:String(reconciliationNote || '').trim() }
          }).then(function(){ return action === 'reconciliation-ignore' ? 'Reconciliation incident ignored.' : 'Reconciliation incident resolved.'; });
        }else if(action === 'alert-resolve' || action === 'alert-ignore'){
          var alertNote = await betaPrompt('Resolution note:', { title:action === 'alert-ignore' ? 'Ignore webhook alert' : 'Resolve webhook alert', confirmText:action === 'alert-ignore' ? 'Ignore' : 'Resolve', placeholder:'Optional resolution note' });
          if(alertNote === null) return;
          resultPromise = apiRequest('/api/admin/operations/reliability/alerts/' + encodeURIComponent(id) + '/resolve', {
            method:'POST',
            body:{ provider:'paystack', includeGlobal:true, status:action === 'alert-ignore' ? 'IGNORED' : 'RESOLVED', note:String(alertNote || '').trim() }
          }).then(function(){ return action === 'alert-ignore' ? 'Webhook alert ignored.' : 'Webhook alert resolved.'; });
        }else{
          resultPromise = Promise.resolve({ message:'Action unavailable for this row.', refresh:false });
        }
      }catch(err){
        showToast(err && err.message ? err.message : 'Could not start row action.');
        return;
      }
      button.disabled = true;
      Promise.resolve(resultPromise)
        .then(function(result){
          handleActionResult(result);
        })
        .catch(function(err){
          showToast(err && err.message ? err.message : 'Action failed.');
        })
        .then(function(){ button.disabled = false; });
    }

    function submitInlineAction(form){
      var action = form && form.getAttribute('data-inline-action');
      var handler = liveActionHandlers[action];
      var save = form ? form.querySelector('button[type="submit"]') : null;
      if(!handler){
        showToast('This page is read-only.');
        return;
      }
      if(!live.token){
        redirectToAdminLogin();
        return;
      }
      var original = save ? save.textContent : '';
      if(save){
        save.disabled = true;
        save.textContent = 'Working...';
      }
      Promise.resolve()
        .then(function(){ return handler(collectFormPayload(form)); })
        .then(function(result){
          handleActionResult(result);
          if(action === 'createProject' || action === 'editProject') showProjectLinkResult(form, result);
          // A modal closes once its work is done; a freshly created project stays up to hand over its share link.
          var modalHost = form.closest('#betaFormModal');
          if(modalHost){
            if(action === 'createProject' && form.querySelector('.project-link-success')){
              var doneBtn = form.querySelector('.inline-page-actions .btn.ghost'); if(doneBtn) doneBtn.textContent = 'Done';
              var saveBtn = form.querySelector('.inline-page-actions button[type="submit"]'); if(saveBtn) saveBtn.hidden = true;
            }else{
              closeActionModal();
            }
          }
        })
        .catch(function(err){
          showToast(err && err.message ? err.message : 'Action failed.');
        })
        .then(function(){
          if(save){
            save.disabled = false;
            save.textContent = original;
          }
        });
    }

    function submitBetaAction(){
      var handler = liveActionHandlers[currentDrawerAction];
      var save = document.getElementById('drawerSave');
      if(!handler){
        closeDrawer();
        showToast('Closed.');
        return;
      }
      if(!live.token){
        redirectToAdminLogin();
        return;
      }
      var original = save.textContent;
      save.disabled = true;
      save.textContent = 'Working...';
      Promise.resolve()
        .then(function(){ return handler(collectDrawerPayload()); })
        .then(function(result){
          closeDrawer();
          handleActionResult(result);
        })
        .catch(function(err){
          showToast(err && err.message ? err.message : 'Action failed.');
        })
        .then(function(){
          save.disabled = false;
          save.textContent = original;
        });
    }

	    function closeDrawer(){
	      var drawer = document.getElementById('actionDrawer');
	      var backdrop = document.getElementById('drawerBackdrop');
	      if(!drawer || !backdrop) return;
	      drawer.classList.remove('open');
	      backdrop.classList.remove('open');
	      drawer.setAttribute('aria-hidden','true');
	      backdrop.setAttribute('aria-hidden','true');
	      drawer.setAttribute('inert','');
	      backdrop.setAttribute('inert','');
	      var save = document.getElementById('drawerSave');
	      if(save){
	        save.disabled = false;
	        save.textContent = (betaActionConfig(currentDrawerAction).cta || 'Submit');
	      }
	    }
	    function closeBetaModal(){
	      var backdrop = document.getElementById('betaModalBackdrop');
	      if(!backdrop) return;
	      if(activeBetaModalFinish){
	        var finish = activeBetaModalFinish;
	        activeBetaModalFinish = null;
	        finish(null);
	        return;
	      }
	      backdrop.hidden = true;
	      backdrop.classList.remove('open');
      backdrop.onclick = null;
      var cancel = backdrop.querySelector('[data-beta-modal-cancel]');
      var confirm = backdrop.querySelector('[data-beta-modal-confirm]');
      var input = backdrop.querySelector('#betaModalInput');
      if(cancel) cancel.onclick = null;
      if(confirm) confirm.onclick = null;
      if(input) input.onkeydown = null;
    }
		    function closeTransientUi(){
		      closeSearchFilters();
		      closeCommandPalette();
		      closeNotificationDigest();
		      closeActionPage();
		      closeDrawer();
		      closeBetaModal();
		    }
	    function repairTransientUiState(){
	      var drawer = document.getElementById('actionDrawer');
	      var drawerBackdrop = document.getElementById('drawerBackdrop');
	      if(drawerBackdrop && drawerBackdrop.classList.contains('open') && (!drawer || !drawer.classList.contains('open'))) closeDrawer();
	      var modalBackdrop = document.getElementById('betaModalBackdrop');
	      if(modalBackdrop && modalBackdrop.classList.contains('open') && modalBackdrop.hidden) closeBetaModal();
	    }

    function searchTargets(panel){
      return Array.prototype.slice.call(panel ? panel.querySelectorAll('.card, tbody tr, .lst .it, .attn .a, .mini .m, .beta-stat-card') : [])
        .filter(function(node){ return !node.closest('.section-tabs') && !node.classList.contains('search-empty'); });
    }
    function clearSearchHighlights(){
      document.querySelectorAll('.search-hit').forEach(function(node){ node.classList.remove('search-hit'); });
      var shell = document.getElementById('portalSearchShell');
      var input = document.getElementById('portalSearch');
      if(shell) shell.classList.toggle('search-has-query', !!(input && String(input.value || '').trim()));
    }
    function resetSearchFilters(){
      var status = document.getElementById('portalStatusFilter');
      var date = document.getElementById('portalDateFilter');
      if(status) status.value = '';
      if(date) date.value = '';
    }
    function closeSearchFilters(){
      var panel = document.getElementById('portalFilterPanel');
      var button = document.getElementById('portalFilterBtn');
      if(panel) panel.hidden = true;
      if(button) button.setAttribute('aria-expanded','false');
    }
    function toggleSearchFilters(){
      var panel = document.getElementById('portalFilterPanel');
      var button = document.getElementById('portalFilterBtn');
      if(!panel || !button) return;
      var open = panel.hidden;
      panel.hidden = !open;
      button.setAttribute('aria-expanded', open ? 'true' : 'false');
      if(open){
        var first = panel.querySelector('select');
        if(first) setTimeout(function(){ first.focus(); }, 30);
      }
    }
    function parseSearchDate(text){
      var value = String(text || '');
      var iso = value.match(/\b(20\d{2})-(\d{2})-(\d{2})\b/);
      if(iso) return new Date(Number(iso[1]), Number(iso[2]) - 1, Number(iso[3]));
      var named = value.match(/\b(\d{1,2})\s+([A-Za-z]{3,9})\s+(20\d{2})\b/);
      if(named){
        var months = {jan:0,january:0,feb:1,february:1,mar:2,march:2,apr:3,april:3,may:4,jun:5,june:5,jul:6,july:6,aug:7,august:7,sep:8,sept:8,september:8,oct:9,october:9,nov:10,november:10,dec:11,december:11};
        var month = months[String(named[2]).toLowerCase()];
        if(month != null) return new Date(Number(named[3]), month, Number(named[1]));
      }
      return null;
    }
    function matchesDateFilter(text, range){
      if(!range) return true;
      var date = parseSearchDate(text);
      if(!date) return false;
      var now = new Date();
      var start = new Date(now.getFullYear(), now.getMonth(), now.getDate());
      if(range === 'week'){
        var day = start.getDay() || 7;
        start.setDate(start.getDate() - day + 1);
      }else if(range === 'month'){
        start = new Date(now.getFullYear(), now.getMonth(), 1);
      }else if(range === 'quarter'){
        start = new Date(now.getFullYear(), Math.floor(now.getMonth() / 3) * 3, 1);
      }
      var end = new Date(now.getFullYear(), now.getMonth(), now.getDate() + 1);
      return date >= start && date < end;
    }
	    function filterCurrentPanel(term, options){
	      options = options || {};
	      var panel = document.querySelector('.panel.active');
	      if(!panel) return { matches:0, first:null };
      var q = String(term || '').trim().toLowerCase();
      var status = String((document.getElementById('portalStatusFilter') || {}).value || '').trim().toLowerCase();
      var dateRange = String((document.getElementById('portalDateFilter') || {}).value || '').trim().toLowerCase();
      var existing = panel.querySelector(':scope > .search-empty');
      if(existing) existing.remove();
      clearSearchHighlights();
      var matches = 0;
      var firstMatch = null;
      searchTargets(panel).forEach(function(node){
        var text = node.textContent.toLowerCase();
        var ok = (!q || text.includes(q)) && (!status || text.includes(status)) && matchesDateFilter(node.textContent, dateRange);
        node.hidden = !ok;
        if((q || status || dateRange) && ok){
          matches += 1;
          if(!firstMatch && !node.closest('[hidden]')) firstMatch = node;
        }
      });
      if(options.highlight && firstMatch){
        firstMatch.classList.add('search-hit');
      }
      if((q || status || dateRange) && !matches){
        var empty = make('div','card search-empty');
        empty.appendChild(make('h3','', 'No results'));
        empty.appendChild(make('p','sub', 'Nothing in this portal matches the current search or filters.'));
	        panel.appendChild(empty);
	      }
      return { matches:matches, first:firstMatch };
	    }
	    function applyPortalSearch(options){
	      options = options || {};
	      var search = document.getElementById('portalSearch');
	      var term = search ? search.value : '';
	      closeSearchFilters();
	      if(search){
	        search.focus();
	        if(options.select && search.select) search.select();
	      }
	      if(!String(term || '').trim()){
	        filterCurrentPanel('');
	        showToast('Type to search');
	        return;
	      }
	      var result = filterCurrentPanel(term, { highlight:true });
	      if(result.first && result.first.scrollIntoView){
	        result.first.scrollIntoView({ behavior:'smooth', block:'center' });
	      }
	      if(options.focus && search){
	        search.focus();
	      }
	      showToast(result.matches ? (result.matches + ' result' + (result.matches === 1 ? '' : 's')) : 'No results');
	    }
    function commandBaseItems(){
      return [
        { type:'Action', icon:'ti ti-heart-handshake', title:'Record giving', detail:'Create a gift in Finance', tab:'giving', sub:'Transactions', action:'recordGiving' },
        { type:'Action', icon:'ti ti-cash-banknote', title:'Record cash count', detail:'Create a cash deposit record', tab:'giving', sub:'Cash giving', action:'cashDeposit' },
        { type:'Action', icon:'ti ti-calendar-check', title:'Capture attendance', detail:'Record service attendance', tab:'life', sub:'Attendance', action:'recordAttendance' },
        { type:'Action', icon:'ti ti-tags', title:'Create fund', detail:'Add a giving fund', tab:'giving', sub:'Funds', action:'createFund' },
        { type:'Action', icon:'ti ti-qrcode', title:'Generate QR', detail:'Create a fund giving QR', tab:'giving', sub:'Funds', action:'generateQr' },
        { type:'Action', icon:'ti ti-file-import', title:'Import bank statement', detail:'Load CSV or PDF statement rows', tab:'giving', sub:'Bank imports', action:'importStatement' },
        { type:'Page', icon:'ti ti-cash', title:'Payouts', detail:'Review settlement rows', tab:'giving', sub:'Payouts' },
        { type:'Page', icon:'ti ti-report-analytics', title:'Reports', detail:'Open finance pack and statements', tab:'giving', sub:'Reports' },
        { type:'Action', icon:'ti ti-user-plus', title:'Add member', detail:'Capture a member profile', tab:'people', sub:'Add member', action:'addMember' },
        { type:'Action', icon:'ti ti-send', title:'Broadcast', detail:'Send a church message', tab:'life', sub:'Broadcasts', action:'broadcast' },
        { type:'Action', icon:'ti ti-plug-connected', title:'Connect Paystack', detail:'Open payment setup', tab:'admin', sub:'Payments', action:'connectPaystack' }
      ];
    }
    function buildCommandItems(){
      var items = commandBaseItems();
      homeCommandContext().profiles.slice(0,40).forEach(function(row){
        var name = personName(row);
        if(!name) return;
        items.push({
          type:profileIsVisitor(row) ? 'Visitor' : 'Person',
          icon:profileIsVisitor(row) ? 'ti ti-user-heart' : 'ti ti-user',
          title:name,
          detail:[row.phone, row.email].filter(Boolean).join(' · ') || (profileIsVisitor(row) ? 'Visitor profile' : 'Member profile'),
          tab:'people',
          sub:profileIsVisitor(row) ? 'Visitors' : 'Members',
          search:name
        });
      });
      live.recent.slice(0,40).forEach(function(tx){
        items.push({
          type:'Giving',
          icon:'ti ti-wallet',
          title:payerName(tx),
          detail:fundName(tx) + ' · ' + formatMoney(txAmount(tx)) + ' · ' + statusKind(tx).label,
          tab:'giving',
          sub:'Transactions',
          search:payerName(tx)
        });
      });
      arrayOf(live.services).slice(0,20).forEach(function(service){
        var title = service.serviceName || service.name || 'Service';
        items.push({
          type:'Service',
          icon:'ti ti-building-church',
          title:title,
          detail:formatDateOnly(serviceDateValue(service)),
          tab:'life',
          sub:'Services',
          search:title
        });
      });
      return items;
    }
    function commandMatches(item, query){
      if(!query) return true;
      var haystack = [item.type, item.title, item.detail, item.tab, item.sub, item.search].join(' ').toLowerCase();
      return haystack.indexOf(query) >= 0;
    }
    function renderCommandPaletteResults(query){
      var list = document.getElementById('commandPaletteList');
      if(!list) return;
      commandPaletteState.items = buildCommandItems();
      var q = String(query || '').trim().toLowerCase();
      commandPaletteState.visible = commandPaletteState.items.filter(function(item){ return commandMatches(item, q); }).slice(0,12);
      if(commandPaletteState.activeIndex >= commandPaletteState.visible.length) commandPaletteState.activeIndex = 0;
      clear(list);
      if(!commandPaletteState.visible.length){
        list.appendChild(make('div','command-empty','No command, person, or giving row matches.'));
        return;
      }
      commandPaletteState.visible.forEach(function(item, index){
        var row = make('button','command-result' + (index === commandPaletteState.activeIndex ? ' is-active' : ''));
        row.type = 'button';
        row.setAttribute('data-command-index', String(index));
        row.setAttribute('role','option');
        row.setAttribute('aria-selected', index === commandPaletteState.activeIndex ? 'true' : 'false');
        var icon = make('span','ic');
        icon.appendChild(make('i', item.icon || 'ti ti-search'));
        row.appendChild(icon);
        var text = make('div');
        text.appendChild(make('b','', item.title));
        text.appendChild(make('span','', item.detail || 'Open'));
        row.appendChild(text);
        row.appendChild(make('em','', item.type || 'Go'));
        list.appendChild(row);
      });
    }
    function openCommandPalette(seed){
      var backdrop = document.getElementById('commandPaletteBackdrop');
      var input = document.getElementById('commandPaletteInput');
      if(!backdrop || !input) return;
      var search = document.getElementById('portalSearch');
      var text = typeof seed === 'string' ? seed : (search && search.value || '');
      closeSearchFilters();
      backdrop.hidden = false;
      document.body.classList.add('command-palette-open');
      input.value = text;
      commandPaletteState.activeIndex = 0;
      renderCommandPaletteResults(text);
      setTimeout(function(){ input.focus(); if(input.select) input.select(); }, 30);
    }
    function closeCommandPalette(){
      var backdrop = document.getElementById('commandPaletteBackdrop');
      if(!backdrop) return;
      backdrop.hidden = true;
      document.body.classList.remove('command-palette-open');
    }
    function runCommandItem(item){
      if(!item) return;
      closeCommandPalette();
      if(item.refresh){
        showToast('Refreshing live data');
        loadLiveData();
        return;
      }
      if(item.tab) jumpToSection(item.tab, item.sub);
      window.setTimeout(function(){
        if(item.action) revealInlineAction(item.action);
        if(item.search){
          var search = document.getElementById('portalSearch');
          if(search) search.value = item.search;
          filterCurrentPanel(item.search, { highlight:true });
        }
      }, item.action ? 80 : 20);
    }
    function notificationDigestItems(){
      return arrayOf(live.notifications && live.notifications.notifications);
    }
    /** Where a notification should take you, when there is somewhere sensible to go. */
    function notificationDigestTarget(item){
      var type = String((item && item.type) || '').toUpperCase();
      if(type.indexOf('COMMUNITY_HELP') === 0) return { tab:'life', sub:'Care' };
      if(type.indexOf('PASTOR_DIARY') === 0) return { tab:'life', sub:'Pastor diaries' };
      if(type.indexOf('TESTIMONY_SUBMITTED') === 0) return { tab:'life', sub:'Testimonies' };
      return null;
    }
    function notificationDigestVisual(item){
      // The digest draws the same illustration the app's notification list draws for the same notification,
      // instead of a generic line icon. The sprite is injected by the sunset layer; if it has not arrived yet
      // the <use> simply renders nothing and the tinted circle still shows.
      var key = [item && item.type, item && item.title, item && item.body].filter(Boolean).join(' ').toUpperCase();
      if(/COMMUNITY_HELP/.test(key)) return { illo:'ob-house', tone:/URGENT/.test(key) ? 'is-danger' : 'is-pending' };
      if(/CALENDAR_ACTIVITY/.test(key)) return { illo:'ob-cal', tone:'' };
      if(/PASTOR_DIARY/.test(key)) return { illo:'ob-cal', tone:/SOON/.test(key) ? 'is-pending' : '' };
      if(/REJECT|FAILED|FAILURE|ERROR|ALERT/.test(key)) return { illo:'ob-bell', tone:'is-danger' };
      if(/RECURRING|RECEIPT|18A|CERTIFICATE|TAX|STATEMENT/.test(key)) return { illo:/STATEMENT|RECONCIL/.test(key) ? 'ob-statement' : 'ob-cert', tone:'' };
      if(/CASH/.test(key)) return { illo:'ob-coins', tone:/CONFIRM|APPROV|CLEARED/.test(key) ? '' : 'is-pending' };
      if(/PAYOUT|SETTLEMENT/.test(key)) return { illo:'ob-coins', tone:'' };
      if(/GIVING|DONATION|GIFT|TITHE|OFFERING|PAYMENT/.test(key)) return { illo:'ob-coins', tone:'' };
      if(/CHILD|PICKUP/.test(key)) return { illo:'ob-child', tone:'' };
      if(/HOUSEHOLD/.test(key)) return { illo:'ob-house', tone:'' };
      if(/PRAYER/.test(key)) return { illo:'ob-pray', tone:'' };
      if(/VOLUNTEER|USHER|ROSTER|SERVE/.test(key)) return { illo:'ob-people', tone:'' };
      if(/MEMBER|VISITOR|FOLLOW.?UP|CONVERT|GROUP/.test(key)) return { illo:'ob-people', tone:'' };
      if(/EVENT|TICKET|CAMP/.test(key)) return { illo:'ob-tent', tone:'' };
      if(/ATTEND|CHECK.?IN|SERVICE|APOLOG|SUNDAY|REMINDER/.test(key)) return { illo:'ob-church', tone:'' };
      if(/BROADCAST|MESSAGE|WHATSAPP|SMS/.test(key)) return { illo:'ob-more', tone:'' };
      return { illo:'ob-bell', tone:'is-neutral' };
    }
    function renderNotificationBadge(){
      var button = document.querySelector('.ic-btn[data-action="notifications"]');
      var dot = button ? button.querySelector('b') : null;
      if(!dot) return;
      var unread = Math.max(0, Number(live.notifications && live.notifications.unreadCount || 0));
      dot.hidden = unread <= 0;
      dot.textContent = '';
      button.setAttribute('aria-label', unread ? ('Notifications, ' + unread + ' unread') : 'Notifications');
    }
    function renderNotificationDigest(){
      var list = document.getElementById('notificationDigestList');
      if(!list) return;
      clear(list);
      var markAll = document.getElementById('notificationDigestMarkAll');
      var unread = Math.max(0, Number(live.notifications && live.notifications.unreadCount || 0));
      if(markAll) markAll.disabled = !unread || !!(live.notifications && live.notifications.unavailable);
      if(live.notifications && live.notifications.unavailable){
        var unavailable = make('div','notification-item');
        unavailable.appendChild(make('i','notification-item__icon is-neutral ti ti-bell-off'));
        var unavailableText = make('div');
        unavailableText.appendChild(make('b','','Notifications unavailable'));
        unavailableText.appendChild(make('span','','The notification service is not available on this deployment.'));
        unavailable.appendChild(unavailableText);
        list.appendChild(unavailable);
        return;
      }
      var items = notificationDigestItems();
      if(!items.length){
        var empty = make('div','notification-item');
        empty.appendChild(make('i','notification-item__icon ti ti-circle-check'));
        var emptyText = make('div');
        emptyText.appendChild(make('b','','No notifications yet'));
        emptyText.appendChild(make('span','','New account alerts will appear here.'));
        empty.appendChild(emptyText);
        list.appendChild(empty);
        return;
      }
      items.forEach(function(item){
        var isUnread = !item.readAt;
        var row = make('div','notification-item' + (isUnread ? ' unread' : ''));
        var visual = notificationDigestVisual(item);
        var iconWrap = make('i','notification-item__icon ' + visual.tone);
        iconWrap.innerHTML = '<svg viewBox="0 0 64 60" aria-hidden="true"><use href="#' + visual.illo + '"/></svg>';
        row.appendChild(iconWrap);
        var text = make('div');
        text.appendChild(make('b','', item.title || 'Notification'));
        text.appendChild(make('span','', item.body || 'No additional message.'));
        text.appendChild(make('span','', [labelize(item.type || 'Alert'), item.createdAt ? formatDateTime(item.createdAt) : ''].filter(Boolean).join(' · ')));
        if(isUnread && item.id){
          var btn = make('button','', 'Mark read');
          btn.type = 'button';
          btn.setAttribute('data-notification-id', item.id);
          text.appendChild(btn);
        }
        var target = notificationDigestTarget(item);
        if(target){
          row.classList.add('is-linked');
          row.setAttribute('role', 'button');
          row.setAttribute('tabindex', '0');
          var go = function(){ if(isUnread && item.id) markNotificationRead(item.id); closeNotificationDigest(); jumpToSection(target.tab, target.sub); };
          row.addEventListener('click', function(e){ if(e.target.closest('[data-notification-id]')) return; go(); });
          row.addEventListener('keydown', function(e){ if(e.key === 'Enter' || e.key === ' '){ e.preventDefault(); go(); } });
        }
        row.appendChild(text);
        list.appendChild(row);
      });
    }
    // The workspace keeps a minute-old copy of each feed; after a read, drop the notification ones so the next page
    // does not paint the alert unread again (founder 2026-09-29: "alerts in my portal is not working").
    function forgetNotificationFeeds(){
      Array.from(workspaceFeedCache.keys()).forEach(function(key){
        if(key.indexOf('/api/notifications') >= 0){ workspaceFeedCache.delete(key); workspaceFeedFetchedAt.delete(key); }
      });
    }
    function markNotificationRead(notificationId, button){
      var id = String(notificationId || '').trim();
      if(!id) return Promise.resolve();
      if(button){ button.disabled = true; button.textContent = 'Saving...'; }
      return apiRequest('/api/notifications/' + encodeURIComponent(id) + '/read', { method:'POST', body:{} }).then(function(data){
        var readAt = data && data.notification && data.notification.readAt || new Date().toISOString();
        live.notifications.notifications = notificationDigestItems().map(function(item){
          return String(item.id || '') === id ? Object.assign({}, item, { readAt:readAt }) : item;
        });
        live.notifications.unreadCount = Math.max(0, Number(live.notifications.unreadCount || 0) - 1);
        forgetNotificationFeeds();
        renderNotificationBadge();
        renderNotificationDigest();
      }).catch(function(err){
        showToast(err && err.message ? err.message : 'Could not mark notification read');
        if(button){ button.disabled = false; button.textContent = 'Mark read'; }
      });
    }
    function markAllNotificationsRead(){
      var button = document.getElementById('notificationDigestMarkAll');
      if(button){ button.disabled = true; button.textContent = 'Saving...'; }
      return apiRequest('/api/notifications/read-all', { method:'POST', body:{} }).then(function(){
        var readAt = new Date().toISOString();
        live.notifications.notifications = notificationDigestItems().map(function(item){ return Object.assign({}, item, { readAt:readAt }); });
        live.notifications.unreadCount = 0;
        forgetNotificationFeeds();
        renderNotificationBadge();
        renderNotificationDigest();
        showToast('All notifications marked read');
      }).catch(function(err){
        showToast(err && err.message ? err.message : 'Could not mark notifications read');
        if(button){ button.disabled = false; button.textContent = 'Mark all read'; }
      });
    }
    function openNotificationDigest(){
      var panel = document.getElementById('notificationDigest');
      if(!panel) return;
      renderNotificationDigest();
      panel.hidden = false;
      panel.classList.add('open');
      panel.setAttribute('aria-hidden','false');
    }
    function closeNotificationDigest(){
      var panel = document.getElementById('notificationDigest');
      if(!panel) return;
      panel.classList.remove('open');
      panel.setAttribute('aria-hidden','true');
      setTimeout(function(){ if(!panel.classList.contains('open')) panel.hidden = true; }, 170);
    }
    function toggleNotificationDigest(){
      var panel = document.getElementById('notificationDigest');
      if(panel && panel.classList.contains('open')) closeNotificationDigest();
      else openNotificationDigest();
    }
    /* shared: admin/beta-tables.js */
    function enhanceResponsiveTables(root){ return BetaTables.enhanceResponsiveTables(root); }
    function renderUtilitySurfaces(){
      renderNotificationBadge();
      enhanceResponsiveTables();
      if(document.getElementById('notificationDigest') && !document.getElementById('notificationDigest').hidden) renderNotificationDigest();
    }

		    function build(tab){
	      if(built[tab]) return;
	      if(charts[tab]) safeUiCall((tabLabels[tab] || tab) + ' data', charts[tab]);
	      built[tab]=true;
	    }
    prepareSectionPages();
    build('home');
    loadLiveData();
    checkMessagePackReturn();

    // Back from Paystack after buying extra messages (?msgpack=CPMSG-...): ask the server to check the payment now,
    // so the messages are added without waiting for Paystack's webhook, then drop the marker from the address.
    function checkMessagePackReturn(){
      var reference = '';
      try{ reference = String(new URLSearchParams(window.location.search).get('msgpack') || '').trim(); }catch(_err){}
      if(!reference || !live.token) return;
      try{
        var params = new URLSearchParams(window.location.search); params.delete('msgpack');
        var rest = params.toString();
        window.history.replaceState(null, '', window.location.pathname + (rest ? '?' + rest : '') + (window.location.hash || '#admin/messaging'));
      }catch(_err){}
      apiRequest('/api/admin/messaging/packs/verify', { method:'POST', body:{ reference:reference } }).then(function(data){
        var topup = data && data.topup || {};
        showToast(data && data.paid ? (topup.units ? topup.units + ' extra messages added.' : 'Extra messages added.') : 'Paystack has not confirmed the payment yet. The messages are added as soon as it does.');
        loadLiveData();
      }).catch(function(err){ showToast(err && err.message ? err.message : 'Could not check the payment.'); });
    }

    document.getElementById('nav').addEventListener('click',function(ev){
      var b = ev.target.closest('button[data-tab]'); if(!b) return;
      ev.preventDefault();
      ev.stopPropagation();
      activateMainNavButton(b);
    });

    var quickActions = document.querySelector('.qa');
    if(quickActions) quickActions.addEventListener('click',function(ev){
      var shortcut = ev.target.closest('[data-jump-tab]');
      if(shortcut){
        jumpToSection(shortcut.getAttribute('data-jump-tab'), shortcut.getAttribute('data-jump-sub'));
        var inlineAction = shortcut.getAttribute('data-jump-action');
        if(inlineAction){
          revealInlineAction(inlineAction);
        }
        showToast(shortcut.textContent.trim() + (inlineAction ? ' form' : ' page'));
        return;
      }
      var action = ev.target.closest('[data-action]');
      if(action){
        var actionName = action.getAttribute('data-action');
        if(actionName === 'notifications'){
          ev.preventDefault();
          ev.stopPropagation();
          toggleNotificationDigest();
          return;
        }
        openDrawer(actionName);
      }
    });

    document.querySelector('.topnav').addEventListener('click',function(ev){
      var action = ev.target.closest('[data-action]');
      if(action){
        ev.preventDefault();
        ev.stopPropagation();
        var actionName = action.getAttribute('data-action');
        if(actionName === 'notifications') toggleNotificationDigest();
        else openDrawer(actionName);
      }
    });

    document.getElementById('churAiLauncher').addEventListener('click',function(ev){
      ev.preventDefault();
      ev.stopPropagation();
      openChurAi();
    });
    document.getElementById('churAiClose').addEventListener('click',closeChurAi);
    document.getElementById('churAiBackdrop').addEventListener('click',closeChurAi);
    document.getElementById('churAiPrompts').addEventListener('click',function(ev){
      var prompt = ev.target.closest('[data-chur-ai-prompt]');
      if(!prompt) return;
      askChurAi(prompt.getAttribute('data-chur-ai-prompt'));
    });
    document.getElementById('churAiForm').addEventListener('submit',function(ev){
      ev.preventDefault();
      askChurAi(document.getElementById('churAiInput').value);
    });
    document.getElementById('churAiInput').addEventListener('input',function(ev){
      ev.target.style.height = '';
      ev.target.style.height = Math.min(ev.target.scrollHeight,118) + 'px';
    });
    document.getElementById('churAiInput').addEventListener('keydown',function(ev){
      if(ev.key === 'Enter' && !ev.shiftKey){
        ev.preventDefault();
        askChurAi(ev.target.value);
      }
    });

	    document.getElementById('portalSearchBtn').addEventListener('click',function(ev){
	      ev.preventDefault();
	      ev.stopPropagation();
	      openCommandPalette();
	    });
	    document.getElementById('portalSearchShell').addEventListener('click',function(ev){
	      if(ev.target.closest('button')) return;
	      var search = document.getElementById('portalSearch');
	      if(search) search.focus();
	    });
	    document.getElementById('portalFilterBtn').addEventListener('click',function(ev){
	      ev.preventDefault();
	      ev.stopPropagation();
	      toggleSearchFilters();
	    });
	    document.getElementById('portalSearch').addEventListener('focus',function(ev){
	      var target = ev.target;
	      setTimeout(function(){
	        if(document.activeElement === target) openCommandPalette(target.value);
	      }, 0);
	    });
	    document.getElementById('portalSearch').addEventListener('input',function(ev){
	      if(!document.body.classList.contains('command-palette-open')) filterCurrentPanel(ev.target.value);
	    });
	    document.getElementById('portalSearch').addEventListener('keydown',function(ev){
	      if((ev.metaKey || ev.ctrlKey) && String(ev.key || '').toLowerCase() === 'k'){
	        ev.preventDefault();
	        openCommandPalette(ev.target.value);
	        return;
	      }
	      if(ev.key !== 'Enter') return;
	      ev.preventDefault();
	      openCommandPalette(ev.target.value);
	    });
    document.getElementById('commandPaletteInput').addEventListener('input',function(ev){
      commandPaletteState.activeIndex = 0;
      renderCommandPaletteResults(ev.target.value);
    });
    document.getElementById('commandPaletteInput').addEventListener('keydown',function(ev){
      if(ev.key === 'Escape'){
        ev.preventDefault();
        closeCommandPalette();
        return;
      }
      if(ev.key === 'ArrowDown' || ev.key === 'ArrowUp'){
        ev.preventDefault();
        var max = commandPaletteState.visible.length;
        if(max){
          commandPaletteState.activeIndex = ev.key === 'ArrowDown'
            ? (commandPaletteState.activeIndex + 1) % max
            : (commandPaletteState.activeIndex - 1 + max) % max;
          renderCommandPaletteResults(ev.target.value);
        }
        return;
      }
      if(ev.key === 'Enter'){
        ev.preventDefault();
        runCommandItem(commandPaletteState.visible[commandPaletteState.activeIndex]);
      }
    });
    document.getElementById('commandPaletteList').addEventListener('click',function(ev){
      var row = ev.target.closest('[data-command-index]');
      if(!row) return;
      runCommandItem(commandPaletteState.visible[Number(row.getAttribute('data-command-index'))]);
    });
    document.getElementById('commandPaletteBackdrop').addEventListener('click',function(ev){
      if(ev.target.id === 'commandPaletteBackdrop') closeCommandPalette();
    });
    document.getElementById('notificationDigestClose').addEventListener('click',closeNotificationDigest);
    document.getElementById('notificationDigestMarkAll').addEventListener('click',markAllNotificationsRead);
    document.getElementById('portalStatusFilter').addEventListener('change',function(){
      filterCurrentPanel(document.getElementById('portalSearch').value);
    });
    document.getElementById('portalDateFilter').addEventListener('change',function(){
      filterCurrentPanel(document.getElementById('portalSearch').value);
    });
    document.getElementById('portalClearSearch').addEventListener('click',function(){
      var search = document.getElementById('portalSearch');
      if(search) search.value = '';
      resetSearchFilters();
      filterCurrentPanel('');
      closeSearchFilters();
      if(search) search.focus();
    });
    document.getElementById('drawerClose').addEventListener('click',closeDrawer);
    document.getElementById('drawerCancel').addEventListener('click',closeDrawer);
    // founder 2026-09-27: a click outside a form no longer closes it (what was typed was lost); ×, Cancel, save or Esc do
    document.getElementById('drawerSave').addEventListener('click',submitBetaAction);
    document.addEventListener('submit',function(ev){
      var form = ev.target && ev.target.closest ? ev.target.closest('form[data-inline-action]') : null;
      if(!form) return;
      ev.preventDefault();
      submitInlineAction(form);
    });
    document.addEventListener('click',function(ev){
      var homeCommand = ev.target && ev.target.closest ? ev.target.closest('[data-home-tab],[data-home-refresh]') : null;
      if(homeCommand){
        ev.preventDefault();
        ev.stopPropagation();
        if(homeCommand.getAttribute('data-home-refresh') === 'true'){
          showToast('Refreshing setup status');
          loadLiveData();
          return;
        }
        jumpToSection(homeCommand.getAttribute('data-home-tab'), homeCommand.getAttribute('data-home-sub'));
        var homeAction = homeCommand.getAttribute('data-home-action');
        if(homeAction) window.setTimeout(function(){ revealInlineAction(homeAction); }, 80);
        return;
      }
      var notificationButton = ev.target && ev.target.closest ? ev.target.closest('[data-notification-id]') : null;
      if(notificationButton){
        ev.preventDefault();
        ev.stopPropagation();
        markNotificationRead(notificationButton.getAttribute('data-notification-id'), notificationButton);
        return;
      }
      var receiptClose = ev.target && ev.target.closest ? ev.target.closest('[data-receipt-close]') : null;
      if(receiptClose){
        ev.preventDefault();
        var receipt = receiptClose.closest('.receipt-card');
        if(receipt) receipt.remove();
        return;
      }
      var receiptView = ev.target && ev.target.closest ? ev.target.closest('[data-receipt-view]') : null;
      if(receiptView){
        ev.preventDefault();
        ev.stopPropagation();
        var searchText = receiptView.getAttribute('data-receipt-search') || '';
        jumpToSection('giving','Transactions');
        var openExact = function(tries){
          var txState = transactionExplorerState();
          if(txState.loading && tries > 0){ window.setTimeout(function(){ openExact(tries - 1); }, 250); return; }
          txState.search = searchText; txState.status = ''; txState.from = ''; txState.to = '';
          loadTransactionExplorer(0);
        };
        window.setTimeout(function(){ openExact(20); }, 150);
        return;
      }
      var receiptAction = ev.target && ev.target.closest ? ev.target.closest('[data-receipt-action]') : null;
      if(receiptAction){
        ev.preventDefault();
        ev.stopPropagation();
        jumpToSection('giving','Transactions');
        window.setTimeout(function(){ revealInlineAction(receiptAction.getAttribute('data-receipt-action')); }, 80);
        return;
      }
      var retry = ev.target && ev.target.closest ? ev.target.closest('[data-retry-live]') : null;
      if(retry){
        ev.preventDefault();
        ev.stopPropagation();
        loadLiveData();
        return;
      }
      var chartAction = ev.target && ev.target.closest ? ev.target.closest('[data-chart-action]') : null;
      if(chartAction){
        ev.preventDefault();
        ev.stopPropagation();
        openDrawer(chartAction.getAttribute('data-chart-action'));
        return;
      }
      var newConvertJump = ev.target && ev.target.closest ? ev.target.closest('[data-new-converts-jump]') : null;
      if(newConvertJump){
        ev.preventDefault();
        ev.stopPropagation();
        jumpToSection('life','New Converts');
        return;
      }
      var shell = document.getElementById('portalSearchShell');
      if(shell && !shell.contains(ev.target)) closeSearchFilters();
      var tablePage = ev.target && ev.target.closest ? ev.target.closest('[data-table-page]') : null;
      if(tablePage){
        ev.preventDefault();
        var tk = tablePage.getAttribute('data-table-key');
        betaTablePages[tk] = Math.max(0, Number(betaTablePages[tk] || 0) + (tablePage.getAttribute('data-table-page') === 'next' ? 1 : -1));
        refreshActiveSectionPage();
        return;
      }
      var moreToggle = ev.target && ev.target.closest ? ev.target.closest('[data-row-more]') : null;
      if(moreToggle){
        ev.preventDefault();
        var group = moreToggle.closest('.beta-row-actions');
        var open = group.classList.toggle('show-more');
        moreToggle.setAttribute('aria-expanded', open ? 'true' : 'false');
        moreToggle.querySelector('span').textContent = open ? 'Less' : 'More';
        return;
      }
      var rowButton = ev.target && ev.target.closest ? ev.target.closest('[data-beta-row-action]') : null;
      if(rowButton){
        ev.preventDefault();
        ev.stopPropagation();
        handleBetaRowAction(rowButton);
        return;
      }
      var personButton = ev.target && ev.target.closest ? ev.target.closest('[data-person-action]') : null;
      if(!personButton) return;
      ev.preventDefault();
      ev.stopPropagation();
      handleBetaPersonAction(personButton);
    });
    document.addEventListener('keydown',function(ev){
      if(ev.key === 'Escape' && document.getElementById('churAiDrawer').classList.contains('open')){
        ev.preventDefault();
        closeChurAi();
        return;
      }
      if(ev.key !== 'Enter' && ev.key !== ' ') return;
      var newConvertJump = ev.target && ev.target.closest ? ev.target.closest('[data-new-converts-jump]') : null;
      if(!newConvertJump || newConvertJump.tagName === 'BUTTON') return;
      ev.preventDefault();
      jumpToSection('life','New Converts');
    });

    document.getElementById('betaRefreshBtn').addEventListener('click',function(){
      closeTransientUi();
      showToast('Refreshing live data');
      loadLiveData();
    });

	    document.addEventListener('click',function(ev){
	      var toolbar = ev.target && ev.target.closest ? ev.target.closest('.ctab') : null;
	      if(!toolbar) return;
	      var guidedAction = ev.target.closest('[data-action]');
	      var tab = ev.target.closest('.t');
	      var action = ev.target.closest('.s,.f');
	      if(guidedAction){
	        ev.preventDefault();
	        ev.stopPropagation();
	        openDrawer(guidedAction.getAttribute('data-action'));
	        return;
	      }
	      if(tab){
	        return;
	      }
	      if(action){
	        ev.preventDefault();
	        ev.stopPropagation();
	        if(action.classList.contains('s')){
	          applyPortalSearch({ focus:true, select:true });
	        }else{
	          toggleSearchFilters();
	        }
	      }
	    });

    document.querySelectorAll('.section-tabs').forEach(function(tabs){
      tabs.addEventListener('click',function(ev){
        var button = ev.target.closest('button');
        if(!button) return;
        ev.preventDefault();
        ev.stopPropagation();
        // A pill that opens another workspace (Admin › Forms): go there instead of opening a section page.
        if(button.hasAttribute('data-admin-more')){ var adminPanel = button.closest('.panel'); var open = adminPanel.classList.toggle('admin-more-open'); button.setAttribute('aria-expanded', open ? 'true' : 'false'); var lab = button.querySelector('.qa-label'); if(lab) lab.textContent = open ? 'Fewer settings' : 'More settings'; return; }
        var openPanel = button.getAttribute('data-open-panel');
        if(openPanel){ var target = document.querySelector('#nav button[data-tab="' + openPanel + '"]'); if(target) activateMainNavButton(target); return; }
        activateSectionTabButton(button);
	      });
	    });
    setupAllTabA11y();

    // ⊕ on cards: jump to the matching subtab, or refresh chart/stat tiles
    var EXP_MAP = {
      'home|attendance':{tab:'life',sub:'Attendance'},
      'home|people':{tab:'people',sub:'Members'},
      'home|follow-ups':{tab:'people',sub:'Follow-ups'},
      'home|giving trend':{tab:'giving',sub:'Overview'},
      'home|giving by fund':{tab:'giving',sub:'Funds'},
      'home|recent giving':{tab:'giving',sub:'Transactions'},
      'home|reconciliation':{tab:'giving',sub:'Bank imports'},
      'home|needs attention':{refresh:true},
      'home|church life':{tab:'life',sub:'Attendance'},
      'home|people care':{tab:'people',sub:'Follow-ups'},
      'home|recent activity':{refresh:true},
      'home|upcoming':{tab:'life',sub:'Events'},
      'giving|giving trend':{tab:'giving',sub:'Transactions'},
      'giving|by method':{tab:'giving',sub:'Transactions'},
      'giving|this month':{refresh:true},
      'giving|active giving links':{tab:'giving',sub:'Transactions'},
      'giving|top givers':{tab:'giving',sub:'Transactions'},
      'giving|budget vs actual':{tab:'giving',sub:'Budget'},
      'giving|payroll':{tab:'giving',sub:'Payroll'},
      'giving|tax certificates':{tab:'giving',sub:'18A'},
      'people|members':{tab:'people',sub:'Members'},
      'people|congregation':{tab:'people',sub:'Members'},
      'people|this month':{refresh:true},
      'people|visitor follow-up':{tab:'people',sub:'Follow-ups'},
      'people|groups':{tab:'people',sub:'Groups'},
      'life|attendance by service':{tab:'life',sub:'Attendance'},
      'life|upcoming events':{tab:'life',sub:'Events'},
      'life|sunday':{refresh:true},
      'life|groups':{tab:'life',sub:'Groups'},
      'life|recent broadcasts':{tab:'life',sub:'Broadcasts'},
      'admin|church setup':{tab:'admin',sub:'Church profile'},
      'admin|access':{tab:'admin',sub:'Access'},
      'admin|setup checklist':{tab:'admin',sub:'Support'},
      'admin|recent activity':{refresh:true},
      'admin|subscription':{tab:'admin',sub:'Subscription'}
    };
    function expConfig(exp){
      var card = exp.closest('.card'); var panel = exp.closest('.panel');
      var title = card && card.querySelector('h3') ? card.querySelector('h3').textContent.trim().toLowerCase() : '';
      var pkey = panel ? (panel.getAttribute('data-panel') || '').toLowerCase() : '';
      return EXP_MAP[pkey + '|' + title] || { refresh:true };
    }
    function jumpToSection(tabKey, subLabel){
      var navBtn = document.querySelector('#nav button[data-tab="' + tabKey + '"]');
      if(navBtn) setActiveTab(tabKey, navBtn);
      if(subLabel){
        var panel = document.querySelector('.panel[data-panel="' + tabKey + '"]');
        var btns = panel ? panel.querySelectorAll('.section-tabs button') : [];
        for(var i=0;i<btns.length;i++){
          var labelNode = btns[i].querySelector('.qa-label');
          var labelText = String((labelNode ? labelNode.textContent : btns[i].textContent) || '').replace(/\d+$/, '').trim().toLowerCase();
          if(labelText === subLabel.toLowerCase() || btns[i].getAttribute('data-section') === subLabel.toLowerCase()){ btns[i].click(); break; }
        }
      }
      window.scrollTo(0,0);
    }
    function upgradeExpButtons(){
      document.querySelectorAll('.exp').forEach(function(el){
        if(el.getAttribute('data-exp-ready')) return;
        el.setAttribute('data-exp-ready','1');
        var cfg = expConfig(el);
        var card = el.closest('.card'); var title = card && card.querySelector('h3') ? card.querySelector('h3').textContent.trim() : 'tile';
        el.classList.remove('ti-circle-plus','ti-arrow-up-right','ti-refresh');
        el.classList.add(cfg.refresh ? 'ti-refresh' : 'ti-arrow-up-right');
        el.setAttribute('role','button');
        el.setAttribute('tabindex','0');
        el.removeAttribute('aria-hidden');
        el.setAttribute('aria-label', cfg.refresh ? ('Refresh ' + title) : ('Open ' + title + ' in full view'));
        el.setAttribute('title', cfg.refresh ? 'Refresh' : 'Open full view');
        el.setAttribute('data-word', cfg.refresh ? 'Refresh' : 'Full view'); // shown beside the icon: no hover needed
      });
    }
    document.addEventListener('click',function(ev){
      var exp = ev.target && ev.target.closest ? ev.target.closest('.exp') : null;
      if(!exp) return;
      ev.preventDefault(); ev.stopPropagation();
      var cfg = expConfig(exp);
      if(cfg.refresh){ showToast('Refreshing'); loadLiveData(); }
      else { jumpToSection(cfg.tab, cfg.sub); }
    });
	    document.addEventListener('keydown',function(ev){
	      if((ev.metaKey || ev.ctrlKey) && String(ev.key || '').toLowerCase() === 'k'){
	        ev.preventDefault();
	        openCommandPalette();
	        return;
	      }
	      if(ev.key === 'Escape'){
	        closeTransientUi();
        return;
      }
      if(ev.key !== 'Enter' && ev.key !== ' ') return;
      var exp = ev.target && ev.target.closest ? ev.target.closest('.exp') : null;
      if(!exp) return;
      ev.preventDefault(); exp.click();
	    });
	    upgradeExpButtons();
	    closeTransientUi();
	    window.addEventListener('pageshow', closeTransientUi);
	    document.addEventListener('pointerdown', repairTransientUiState, true);
	    window.addEventListener('error', function(){
	      closeTransientUi();
	    });
	    window.addEventListener('unhandledrejection', function(){
	      closeTransientUi();
	    });
	    if('serviceWorker' in navigator){
	      window.addEventListener('load', function(){
	        var betaSwRefreshing = false;
	        navigator.serviceWorker.addEventListener('controllerchange', function(){
	          if(betaSwRefreshing) return;
	          betaSwRefreshing = true;
	          window.location.reload();
	        });
	        navigator.serviceWorker.register('/admin/sw.js', { scope:'/admin/', updateViaCache:'none' })
	          .then(function(registration){
	            if(registration.waiting) registration.waiting.postMessage({ type:'SKIP_WAITING' });
	            return registration.update();
	          })
	          .catch(function(){});
	      });
	    }

    document.querySelectorAll('tbody').forEach(function(body){
      body.addEventListener('click',function(ev){
        if(ev.target.closest('button,[data-person-action],a,input,select,textarea')) return;
        var row = ev.target.closest('tr');
        if(!row) return;
        row.classList.toggle('selected');
        var firstText = row.children[0] ? row.children[0].textContent.trim() : 'Row';
        showToast(firstText + (row.classList.contains('selected') ? ' selected' : ' cleared'));
      });
    });
  });
})();
