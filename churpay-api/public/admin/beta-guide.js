/* Guide blocks (founder 2026-10-10: "add the blocks that show new users what these functions are for").
   On every tab and section of the church admin portal a new admin sees one card under the pills: what this part is
   for, in plain words, and the first thing to do. "Got it" hides that one; "Hide all guides" hides them all; the
   account menu brings them back. What was dismissed follows the admin (portal preferences), with a copy in the
   browser so the block never flashes before the preferences arrive. */
(function(){
  'use strict';
  var KEY='churpay.admin.guidesSeen';
  // key: panel or panel/section · illo from the sunset sprite · title · what it is for · first thing to do
  var G={
    'home':{illo:'ob-church',title:'Home: your week at a glance',text:'What came in, who came, and what is waiting for you this week. Each card opens the part of the portal it comes from.',first:['Open Finance','giving','overview']},
    'giving/overview':{illo:'ob-coins',title:'Finance: every rand the church receives',text:'Gifts from the app, cards, EFT, cash and QR land here. Payouts to your bank, funds, pledges and 18A certificates are the pills above.',first:['See the transactions','giving','transactions']},
    'giving/transactions':{illo:'ob-statement',title:'Transactions: each gift, one line',text:'Who gave, how much, to which fund, and whether the money has reached your bank. Search a name, export a month, refund a mistake.',first:['Set up the funds','giving','funds']},
    'giving/cash-giving':{illo:'ob-plate',title:'Cash giving: count the plate without a spreadsheet',text:'The counters record Sunday’s cash on the kiosk or here; you approve the count and tick it off when it is deposited. Members’ envelopes are matched automatically.',first:['Record a count','giving','cash-giving']},
    'giving/recurring':{illo:'ob-cal',title:'Recurring: tithes that come by themselves',text:'Members set a monthly amount once in the app. Here you see who gives this way, what failed, and whom to nudge.',first:['See who gives monthly','giving','recurring']},
    'giving/funds':{illo:'ob-gift',title:'Funds: where a gift is meant to go',text:'Tithe, offering, building, missions — members choose a fund when they give. Give each fund a monthly target and the portal shows the pace.',first:['Add or edit a fund','giving','funds']},
    'giving/pledges':{illo:'ob-cert',title:'Pledges: promises you can follow',text:'A member promises an amount by a date; each gift to that fund counts toward it. Reminders go out before the date.',first:['Record a pledge','giving','pledges']},
    'giving/18a':{illo:'ob-cert',title:'18A: tax certificates in February',text:'If the church is approved for section 18A, Churpay builds each member’s certificate from the year’s gifts and sends them, plus the file SARS wants.',first:['Check the 18A settings','giving','18a']},
    'giving/payouts':{illo:'ob-bank',title:'Payouts: when the money reaches your bank',text:'Online gifts are paid out by Paystack to the church account. Each batch shows the gifts in it, the fees and the date it landed.',first:['See the last payout','giving','payouts']},
    'giving/expenses':{illo:'ob-tools',title:'Expenses: what the church spends',text:'Capture slips, approve them, and mark them paid. A second person approves so one person never does it all.',first:['Add an expense','giving','expenses']},
    'giving/assets':{illo:'ob-projector',title:'Assets: what the church owns',text:'Sound desk, chairs, the bus — each with a value, where it is and who looks after it. Insurance and service dates become reminders.',first:['Add an asset','giving','assets']},
    'giving/liabilities':{illo:'ob-statement',title:'Liabilities: what the church owes',text:'Loans, the building bond, suppliers on terms. Instalments show against the month so the budget tells the truth.',first:['Add a liability','giving','liabilities']},
    'giving/payroll':{illo:'ob-coins',title:'Payroll: paying pastors and staff',text:'Salaries, PAYE and UIF worked out for you, payslips sent, the EMP201 ready for SARS. Approve the run; it pays through the church account.',first:['Add an employee','giving','payroll']},
    'giving/budget':{illo:'ob-statement',title:'Budget: the year’s plan against what happened',text:'Set what each category may spend and expect to receive. Every month the portal shows where you are ahead or behind.',first:['Set this year’s budget','giving','budget']},
    'giving/bank-imports':{illo:'ob-bank',title:'Bank imports: the statement, read for you',text:'Upload the bank’s PDF or CSV; each line is matched to a gift, an expense or a payout, and the rest wait for you to say what they are.',first:['Import a statement','giving','bank-imports']},
    'giving/reports':{illo:'ob-statement',title:'Reports: the numbers the board asks for',text:'Giving by month, by fund, by member; statements for a member; the year for the auditor. Print or send as PDF.',first:['Open a report','giving','reports']},
    'people/members':{illo:'ob-people',title:'Members: one record per person',text:'Name, phone, household, groups, giving and attendance in one place. The app signs them in to their own record, so keep it to one record per person.',first:['Add a member','people','add-member']},
    'people/visitors':{illo:'ob-greeter',title:'Visitors: first-timers, welcomed properly',text:'Anyone the kiosk or an usher records as new shows here. A welcome call goes on a follow-up list; when they come back, you see it.',first:['See this month’s visitors','people','visitors']},
    'people/follow-ups':{illo:'ob-call',title:'Follow-ups: nobody slips through',text:'Visitors to welcome, members not seen for weeks, a prayer request to return. Give each to a person with a date; it leaves the list when done.',first:['Open the list','people','follow-ups']},
    'people/groups':{illo:'ob-people',title:'Groups: cells, ministries and teams',text:'Who is in which group, who leads it, and attendance per meeting. Leaders see their own group in the app.',first:['Create a group','people','groups']},
    'people/households':{illo:'ob-house',title:'Households: families together',text:'Parents, children and who may collect them. Children’s check-in, family giving and addresses all read from here.',first:['Add a household','people','households']},
    'people/add-member':{illo:'ob-profile',title:'Add a member',text:'Type the name; if someone with that name already exists you will be told, so one person never ends up twice.',first:null},
    'people/migration':{illo:'ob-laptop',title:'Migration: bring your list across',text:'Import members from Excel or CSV, map the columns once, and the portal splits names, fixes phone numbers and skips duplicates.',first:['Import a spreadsheet','people','migration']},
    'life/attendance':{illo:'ob-church',title:'Attendance: who came, service by service',text:'Head counts from the ushers and check-ins from the kiosk, per service. The trend shows which Sundays grow.',first:['Record last Sunday','life','attendance']},
    'life/services':{illo:'ob-cal',title:'Services: your weekly times',text:'Sunday 09:00, Wednesday prayer — set them once. Check-in, attendance, plans and reminders all hang off these.',first:['Add a service','life','services']},
    'life/check-in':{illo:'ob-qr',title:'Check-in: members scan in',text:'The kiosk or the app ticks a member in at the door. You see who is here now and who has missed three weeks.',first:['Open today’s check-in','life','check-in']},
    'life/children':{illo:'ob-child',title:'Children: drop-off and pickup, safely',text:'Parents drop children off at the kids desk; a label prints; only the people the family named may collect. Allergies and notes travel with the child.',first:['See who is checked in','life','children']},
    'life/calendar':{illo:'ob-cal',title:'Calendar: everything the church does',text:'Services, events and activities in one calendar. Members see it in the app and are reminded the day before.',first:['Add an activity','life','calendar']},
    'life/planning':{illo:'ob-hymnal',title:'Service plans: the order of service',text:'List the songs, readings and items, put the team on each, publish — the team sees their part in the app.',first:['Plan this Sunday','life','planning']},
    'life/pastor-diary':{illo:'ob-pray',title:'Pastor diaries: visits and counselling',text:'A pastor’s appointments with members, private to the pastor and the secretary, with reminders the day before.',first:['Open a diary','life','pastor-diary']},
    'life/testimonies':{illo:'ob-mic',title:'Testimonies: shared, then approved',text:'Members send a testimony from the app. You approve it and it goes on the service plan; nothing shows before you say so.',first:['Review testimonies','life','testimonies']},
    'life/availability':{illo:'ob-people',title:'Volunteer coordination: who can serve when',text:'Volunteers say when they are available; rosters are built from that and reminders go out two days before.',first:['See availability','life','availability']},
    'life/committees':{illo:'ob-chair',title:'Committees and boards: who sits where',text:'The board, the finance committee, the building committee — members, terms and minutes in one place.',first:['Add a committee','life','committees']},
    'life/facilities':{illo:'ob-roof',title:'Rooms and equipment: book, don’t clash',text:'Halls, rooms, the projector and the bus, booked per activity so two groups never want the same room.',first:['Add a room','life','facilities']},
    'life/safety':{illo:'ob-switch',title:'Child safety: checks and consent',text:'Who has been screened to work with children, consent forms per child, and incident records — kept the way the law expects.',first:['See the checks','life','safety']},
    'life/care':{illo:'ob-medical',title:'Care: hospital, bereavement, needs',text:'A member in hospital, a family that lost someone, a home that needs help. Assign a carer, record visits, close when it is done.',first:['Open care','life','care']},
    'life/new-converts':{illo:'ob-candle',title:'New converts: the first weeks',text:'Decisions recorded after the altar call start a follow-up path: welcome, foundations class, baptism, a group.',first:['See new converts','life','new-converts']},
    'life/prayer':{illo:'ob-pray',title:'Prayer: requests from members',text:'Requests come from the app and the kiosk. The prayer team sees them, prays, and marks them answered.',first:['Open prayer requests','life','prayer']},
    'life/groups':{illo:'ob-people',title:'Groups',text:'Cells, ministries and teams with their leaders and attendance.',first:['Create a group','life','groups']},
    'life/volunteers':{illo:'ob-stand',title:'Serving: teams and rosters',text:'Ushers, worship, kids, media — each a team. Put people on the roster; they confirm in the app and are rated by their leaders.',first:['Build a team','life','volunteers']},
    'life/insights':{illo:'ob-call',title:'Follow-ups',text:'The people who need a call this week, from visitors to members not seen for a while.',first:['Open the list','life','insights']},
    'life/events':{illo:'ob-tent',title:'Events: conferences, camps, dinners',text:'Registration, tickets or a free RSVP, payments and the attendance list — all from one event page members see in the app.',first:['Create an event','life','events']},
    'life/broadcasts':{illo:'ob-speaker',title:'Broadcasts: one message to many',text:'WhatsApp, app notification or email to everyone, a group or a list. Your plan sets how many messages a month; the counter is on the page.',first:['Send a broadcast','life','broadcasts']},
    'forms/overview':{illo:'ob-clothes',title:'Forms: ask anything, collect anything',text:'Registration, surveys, camp sign-ups, with or without payment. Answers link to the member who filled them in.',first:['Build a form','forms','builder']},
    'forms/builder':{illo:'ob-laptop',title:'Builder: make a form',text:'Add questions, choose answer types, add a payment if needed, and share the link or QR code.',first:null},
    'forms/church-forms':{illo:'ob-clothes',title:'Church forms',text:'Forms the church runs: each with its link, QR code and the responses so far.',first:['Build a form','forms','builder']},
    'forms/organizer-forms':{illo:'ob-tent',title:'Organiser forms',text:'Forms run by an outside organiser (a conference, a ministry) under your church, with their own payouts once verified.',first:null},
    'forms/submissions':{illo:'ob-statement',title:'Submissions: the answers',text:'Every response, who gave it and when; export to a spreadsheet or print.',first:null},
    'forms/payments':{illo:'ob-coins',title:'Form payments',text:'What was paid on each form, by card or proof of payment, and what is still owed.',first:null},
    'admin/church-profile':{illo:'ob-church',title:'Church profile: who you are',text:'Name, address, logo, service times, bank details and the setup checklist. The app, receipts and the giving page all read from here.',first:['Finish the setup checklist','admin','church-profile']},
    'admin/users':{illo:'ob-cert',title:'Access: who may do what',text:'Give staff a role — admin, finance, pastor, usher, kids team — and kiosks their own sign-in. Add a passkey so your phone or laptop signs you in with a fingerprint.',first:['Give someone a role','admin','users']},
    'admin/branding':{illo:'ob-lights',title:'Branding: your look in the app',text:'Pick the picture palette members see in the app and on your giving page.',first:['Choose a palette','admin','branding']},
    'admin/integrations':{illo:'ob-bank',title:'Payments: the account gifts are paid to',text:'Connect the church’s bank account through Paystack. Until this is done gifts cannot be paid out.',first:['Connect the bank','admin','integrations']},
    'admin/messaging':{illo:'ob-chat',title:'Messaging: WhatsApp and email',text:'Your WhatsApp sender, templates and the monthly message count on your plan. Reminders and broadcasts go out from here.',first:['Check the WhatsApp setup','admin','messaging']},
    'admin/subscription':{illo:'ob-coins',title:'Subscription: your plan with Churpay',text:'What your plan includes, the invoice each month, and the card or EFT it is paid with.',first:['See the plan','admin','subscription']},
    'admin/projects':{illo:'ob-tools',title:'Projects: raise money for one thing',text:'A roof, a van, a mission trip — a project page with a target, visible in the app and on your giving page.',first:['Start a project','admin','projects']},
    'admin/church-jobs':{illo:'ob-laptop',title:'Church Jobs: posts and applications',text:'Advertise a position; applicants apply through the app; you shortlist here.',first:['Post a job','admin','church-jobs']},
    'admin/network':{illo:'ob-globe',title:'Network: other Churpay churches',text:'Branches of your church and churches you work with — visiting members are recognised when they scan in.',first:['See your network','admin','network']},
    'admin/support':{illo:'ob-chat',title:'Support: ask Churpay',text:'A question, a problem or an idea goes to the Churpay team here; you get an answer in the portal and by email.',first:['Ask a question','admin','support']}
  };

  function seen(){ var fromLive=null; try{ fromLive=window.betaLive&&window.betaLive.portalPreferences&&window.betaLive.portalPreferences.guidesSeen; }catch(_e){} if(Array.isArray(fromLive)) return fromLive.slice(); try{ var raw=localStorage.getItem(KEY); var arr=raw?JSON.parse(raw):null; return Array.isArray(arr)?arr:[]; }catch(_e){ return []; } }
  function save(list){ try{ localStorage.setItem(KEY, JSON.stringify(list)); }catch(_e){} try{ if(window.betaLive&&window.betaLive.portalPreferences) window.betaLive.portalPreferences.guidesSeen=list; }catch(_e){} if(window.betaSavePortalPreferences) window.betaSavePortalPreferences({guidesSeen:list}).catch(function(){}); }
  function make(tag, cls, text){ var n=document.createElement(tag); if(cls) n.className=cls; if(typeof text!=='undefined'&&text!==null) n.textContent=String(text); return n; }
  function illo(id){ var svg=document.createElementNS('http://www.w3.org/2000/svg','svg'); svg.setAttribute('viewBox','0 0 64 60'); svg.setAttribute('aria-hidden','true'); var use=document.createElementNS('http://www.w3.org/2000/svg','use'); use.setAttribute('href','#'+id); svg.appendChild(use); return svg; }
  function goTo(tab, section){
    var nav=document.querySelector('#nav button[data-tab="'+tab+'"]'); if(nav&&!nav.classList.contains('active')) nav.click();
    window.setTimeout(function(){ if(!section) return; var pill=document.querySelector('.panel[data-panel="'+tab+'"] .section-tabs button[data-section="'+section+'"]'); if(pill) pill.click(); window.scrollTo({top:0,behavior:'smooth'}); },80);
  }
  function keyFor(panel, section){ var tab=panel&&panel.getAttribute('data-panel'); if(!tab) return null; if(tab==='home') return 'home'; return tab+'/'+(section||'overview'); }

  function show(panel, section){
    if(!panel) return;
    var key=keyFor(panel, section); var g=key&&G[key];
    var old=panel.querySelector(':scope > .beta-guide'); if(old) old.remove();
    if(!g) return;
    var list=seen(); if(list.indexOf('*')!==-1||list.indexOf(key)!==-1) return;
    var card=make('section','card beta-guide'); card.setAttribute('data-guide',key); card.setAttribute('aria-label','What this is for');
    card.appendChild(illo(g.illo||'ob-more'));
    var body=make('div','bg-body'); body.appendChild(make('b','',g.title)); body.appendChild(make('p','',g.text)); card.appendChild(body);
    var acts=make('div','bg-actions');
    if(g.first){ var go=make('button','btn primary',g.first[0]); go.type='button'; go.addEventListener('click',function(){ dismiss(key); goTo(g.first[1],g.first[2]); }); acts.appendChild(go); }
    var ok=make('button','btn ghost','Got it'); ok.type='button'; ok.addEventListener('click',function(){ dismiss(key); card.remove(); }); acts.appendChild(ok);
    var all=make('button','bg-hide','Hide all guides'); all.type='button'; all.addEventListener('click',function(){ save(['*']); document.querySelectorAll('.beta-guide').forEach(function(n){ n.remove(); }); }); acts.appendChild(all);
    card.appendChild(acts);
    // under the pills, above the page; on Home (no pills) under the hero, above the cards
    // new look: the sub-page pills belong to the header card, so the guide goes under them when a page has them
    var tabs=pillsEnd(panel);
    if(tabs) panel.insertBefore(card, tabs.nextSibling);
    else { var hero=panel.querySelector(':scope > .greet'); var after=hero?hero.nextSibling:panel.firstChild; panel.insertBefore(card, after); }
    hold(panel);
  }
  // Other code moves a panel's children about (the section page is re-placed on every render, the sunset layer moves
  // the pills): whatever happens, the guide goes straight back under the pills (on Home, under the hero).
  function pillsEnd(panel){
    var tabs=panel.querySelector(':scope > .section-tabs'); if(!tabs) return null;
    var end=tabs, next=tabs.nextElementSibling; while(next&&(next.classList.contains('page-pills')||next.classList.contains('crm-views-bar'))){ end=next; next=next.nextElementSibling; } return end;
  }
  function hold(panel){
    if(!panel||panel.__guideHeld) return; panel.__guideHeld=true;
    var pending=false;
    new MutationObserver(function(){ if(pending) return; pending=true; window.requestAnimationFrame(function(){ pending=false;
      var g=panel.querySelector(':scope > .beta-guide'); if(!g) return;
      var tabs=pillsEnd(panel), hero=panel.querySelector(':scope > .greet');
      var want=tabs?tabs.nextSibling:(hero?hero.nextSibling:panel.firstChild);
      if(want!==g&&g.nextSibling!==want){ if(tabs&&g.previousElementSibling===tabs) return; if(hero&&!tabs&&g.previousElementSibling===hero) return; panel.insertBefore(g, want); }
    }); }).observe(panel,{childList:true});
  }
  // Home is drawn by the sunset layer at sign-in and again when live data lands: show its guide then, not only on a click
  function showActive(){ var p=document.querySelector('.panel.active'); if(!p) return; if(p.getAttribute('data-panel')==='home') show(p,null); }
  document.addEventListener('beta:live-rendered', function(){ window.setTimeout(showActive, 120); });
  if(document.readyState==='loading') document.addEventListener('DOMContentLoaded', function(){ window.setTimeout(showActive, 900); }); else window.setTimeout(showActive, 900);
  function dismiss(key){ var list=seen(); if(list.indexOf(key)===-1) list.push(key); save(list); }
  function reset(){ save([]); var p=document.querySelector('.panel.active'); if(p) show(p, p.getAttribute('data-active-section')||null); }

  window.BetaGuide={show:show,dismiss:dismiss,reset:reset,guides:G};
})();
