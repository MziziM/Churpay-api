// The Churpay short videos (founder 2026-10-05: "give me videos as many you can with our illustrations as our
// standard; my wife will do voice over on CapCut"). One entry per video, rendered by short.html.
// Scene: { eyebrow, title, body, note, dur, visual: {kind, ...}, rings: [{from, to, text}], taps: [{at, text}] }
// Rings and taps find their button by its label on the captured screen (shots/boxes.js). Times are seconds into the scene.
const HOOK = (title, eyebrow, visual, dur = 3.2) => ({ eyebrow, title, visual: { kind: 'hook', ...visual }, dur });
const END = { visual: { kind: 'end' }, dur: 4.6 };
const COINS = [{ id: 'ob-coins', at: 0.5, x: 150, floor: 1240, size: 220 }, { id: 'ob-coins', at: 0.85, x: 560, floor: 1290, size: 180 }, { id: 'ob-coins', at: 1.15, x: 800, floor: 1320, size: 150 }];
const drops = (id, size = 200) => [{ id, at: 0.5, x: 150, floor: 1260, size }, { id, at: 0.9, x: 720, floor: 1300, size: size * 0.85 }];

window.SHORTS = {
  tithe: {
    title: 'Give your tithe in 10 seconds', audience: 'members',
    scenes: [
      HOOK('Give your tithe in 10 seconds', 'Giving with Churpay', { hero: 'il-hero', drops: COINS }),
      { eyebrow: 'Step 1', title: 'Open Churpay and tap Tithe', visual: { kind: 'phone', img: 'member-give' }, rings: [{ from: 0.9, to: 4.2, text: 'Tithe' }], taps: [{ at: 1.6, text: 'Tithe' }] },
      { eyebrow: 'Step 2', title: 'Choose your amount', body: 'Once, or every month.', visual: { kind: 'phone', img: 'member-give' }, rings: [{ from: 0.3, to: 2.1, text: '500' }, { from: 2.1, to: 4.0, text: 'Monthly' }], taps: [{ at: 2.6, text: 'Monthly' }] },
      { eyebrow: 'Step 3', title: 'Pay by card', body: 'You see the small fee before you pay.', visual: { kind: 'phone', img: 'member-confirm' }, rings: [{ from: 0.8, to: 4.1, text: 'Total charged R507,50' }] },
      { eyebrow: 'Done', title: 'Your receipt is in the app', visual: { kind: 'phone', img: 'member-success' }, bg: 'sky' },
      { eyebrow: 'Every February', title: 'Your gifts add up for your 18A certificate', note: 'Where your church is registered for Section 18A.', visual: { kind: 'phone', img: 'member-transactions' }, rings: [{ from: 0.8, to: 4.1, text: '18A in Feb' }] },
      END,
    ],
  },
  monthly: {
    title: 'Set your giving once, it goes every month', audience: 'members',
    scenes: [
      HOOK('Set your tithe once. It gives every month.', 'Monthly giving', { big: 'ob-cal', drops: COINS }),
      { eyebrow: 'Step 1', title: 'Choose Monthly', body: 'Pick the fund and the amount first.', visual: { kind: 'phone', img: 'member-give' }, rings: [{ from: 0.8, to: 4.1, text: 'Monthly' }], taps: [{ at: 1.5, text: 'Monthly' }] },
      { eyebrow: 'Step 2', title: 'Tap Set Up Monthly', body: 'It gives on the same day every month.', visual: { kind: 'phone', img: 'member-give' }, rings: [{ from: 0.6, to: 4.0, text: 'Set Up Monthly' }], taps: [{ at: 1.4, text: 'Set Up Monthly' }] },
      { eyebrow: 'In your control', title: 'Stop it any time', body: 'Profile, Recurring plans.', visual: { kind: 'phone', img: 'member-recurring' }, rings: [{ from: 0.6, to: 4.1, text: 'Stop' }] },
      { eyebrow: 'All in one place', title: 'Tithe, building, missions', body: 'Every plan with its next date. Add another any time.', visual: { kind: 'phone', img: 'member-recurring' }, rings: [{ from: 0.8, to: 4.0, text: 'Create new setup' }] },
      END,
    ],
  },
  guest: {
    title: 'Visiting a church? Give as a guest', audience: 'members and visitors',
    scenes: [
      HOOK('Visiting a church? Give as a guest', 'No account needed', { hero: 'il-sunday', drops: drops('ob-gift') }),
      { eyebrow: 'Step 1', title: 'Pick the fund and the amount', visual: { kind: 'phone', img: 'member-guest_give' }, rings: [{ from: 0.6, to: 2.2, text: 'Tithe' }, { from: 2.2, to: 4.1, text: 'Once' }] },
      { eyebrow: 'Step 2', title: 'Just your name and email', body: 'For your receipt. You can give anonymously too.', visual: { kind: 'phone', img: 'member-guest_details' }, rings: [{ from: 0.8, to: 4.1, text: 'Give anonymously' }] },
      { eyebrow: 'Done', title: 'Your receipt comes by email', body: 'Create an account later to keep your history.', visual: { kind: 'phone', img: 'member-guest_success' }, rings: [{ from: 0.8, to: 4.1, text: 'Create account' }], bg: 'sky' },
      END,
    ],
    endTitle: 'Give at your church with Churpay', endSmall: 'Find out more at', endLink: 'churpay.com',
  },
  projects: {
    title: 'Give to a project and watch it grow', audience: 'members',
    scenes: [
      HOOK('Give to the new roof and watch it grow', 'Church projects', { big: 'ob-roof', drops: COINS }),
      { eyebrow: 'Projects', title: 'See what your church is building', body: 'The new roof, youth camp, the feeding scheme.', visual: { kind: 'phone', img: 'member-projects' }, rings: [{ from: 0.8, to: 4.1, text: 'New sanctuary roof' }] },
      { eyebrow: 'Live', title: 'Watch every rand add up', body: 'What is raised, and what is still to go.', visual: { kind: 'phone', img: 'member-projects' }, rings: [{ from: 0.5, to: 2.2, text: 'R52 300 raised' }, { from: 2.2, to: 4.1, text: '44% there' }] },
      { eyebrow: 'One tap', title: 'Support a project', visual: { kind: 'phone', img: 'member-projects' }, rings: [{ from: 0.6, to: 4.0, text: 'Support a project' }], taps: [{ at: 1.3, text: 'Support a project' }] },
      END,
    ],
  },
  checkin: {
    title: 'Check your whole family in on Sunday', audience: 'members',
    scenes: [
      HOOK('Check your whole family in with one tap', 'Sunday', { hero: 'il-sunday', drops: drops('ob-people') }),
      { eyebrow: 'Step 1', title: 'Open Church Life and tap Check in', visual: { kind: 'phone', img: 'member-life' }, rings: [{ from: 0.8, to: 4.1, text: 'Check in' }], taps: [{ at: 1.5, text: 'Check in' }] },
      { eyebrow: 'Step 2', title: 'Tick who is here today', body: 'Your spouse, the kids, even Gogo.', visual: { kind: 'phone', img: 'member-checkin_family' }, rings: [{ from: 0.6, to: 4.0, text: 'Gogo Miriam' }] },
      { eyebrow: 'Step 3', title: 'Check everyone in at once', body: 'The kids get their pickup codes.', visual: { kind: 'phone', img: 'member-checkin_family' }, rings: [{ from: 0.5, to: 4.0, text: 'Check in 4 people' }], taps: [{ at: 1.3, text: 'Check in 4 people' }] },
      { eyebrow: 'Done', title: 'Welcome in', visual: { kind: 'phone', img: 'member-checkin_done' }, bg: 'sky' },
      END,
    ],
  },
  kids: {
    title: 'Sunday school pickup, made safe', audience: 'parents and churches',
    scenes: [
      HOOK('Sunday school pickup, made safe', 'Children', { big: 'ob-child', drops: drops('ob-cert', 170) }),
      { eyebrow: 'Check in', title: 'The children check in at the kids desk', body: 'Allergies show up for the teachers.', visual: { kind: 'tablet', img: 'kiosk-kids' }, rings: [{ from: 0.8, to: 4.1, text: 'Peanut allergy' }] },
      { eyebrow: 'Every family', title: 'Gets a pickup code and labels', visual: { kind: 'tablet', img: 'kiosk-kidsdone' }, rings: [{ from: 0.8, to: 4.1, text: '4829' }] },
      { eyebrow: 'After church', title: 'Collect with the code', body: 'Only an approved adult. Never on a name alone.', visual: { kind: 'tablet', img: 'kiosk-pickup' }, rings: [{ from: 0.8, to: 4.1, text: 'Registered guardian' }] },
      END,
    ],
    endTitle: 'Safer Sundays with Churpay', endSmall: 'For your church', endLink: 'churpay.com',
  },
  apologies: {
    title: "Can't make it on Sunday? Let your church know", audience: 'members',
    scenes: [
      HOOK("Can't make it on Sunday?", 'Let your church know', { big: 'ob-cal', drops: drops('ob-pray') }),
      { eyebrow: 'Step 1', title: 'Who, and which service', visual: { kind: 'phone', img: 'member-apologies' }, rings: [{ from: 0.6, to: 4.0, text: 'Sun 09:00' }] },
      { eyebrow: 'Step 2', title: 'Say why, if you want to', visual: { kind: 'phone', img: 'member-apologies' }, rings: [{ from: 0.6, to: 4.0, text: 'Away' }], taps: [{ at: 1.3, text: 'Away' }] },
      { eyebrow: 'Done', title: 'Your pastor knows', body: 'And you can still give while you are away.', visual: { kind: 'phone', img: 'member-apologies_done' }, rings: [{ from: 0.8, to: 4.1, text: 'Give now' }], bg: 'sky' },
      END,
    ],
  },
  churchlife: {
    title: 'Your church, in your pocket', audience: 'members',
    scenes: [
      HOOK('Your church, in your pocket', 'Church Life', { hero: 'il-hero', drops: drops('ob-bell', 170) }),
      { eyebrow: 'Church Life', title: 'Everything for Sunday', body: 'Check in, prayer, events, your family.', visual: { kind: 'phone', img: 'member-life' }, rings: [{ from: 0.6, to: 4.0, text: 'Prayer' }] },
      { eyebrow: 'Serving', title: 'Confirm your next roster', visual: { kind: 'phone', img: 'member-life' }, rings: [{ from: 0.6, to: 4.0, text: 'Confirm' }], taps: [{ at: 1.3, text: 'Confirm' }] },
      { eyebrow: 'Notifications', title: 'Never miss what is happening', body: 'Services, giving and rosters in one place.', visual: { kind: 'phone', img: 'member-notif' }, rings: [{ from: 0.6, to: 4.0, text: 'Sunday service' }] },
      END,
    ],
  },
  scan: {
    title: 'Scan to check in or give', audience: 'members',
    scenes: [
      HOOK("Scan your church's QR", 'At church', { big: 'ob-qr', drops: COINS }),
      { eyebrow: 'Scan', title: 'Point at the Churpay QR', visual: { kind: 'phone', img: 'member-scan' }, rings: [{ from: 0.6, to: 4.0, text: 'Point at a Churpay QR' }] },
      { eyebrow: 'Then', title: 'Check in, or give at the kiosk', visual: { kind: 'phone', img: 'member-scan' }, rings: [{ from: 0.4, to: 2.1, text: 'Church check-in' }, { from: 2.1, to: 4.0, text: 'Give at kiosk' }] },
      { eyebrow: 'Done', title: "You're checked in", visual: { kind: 'phone', img: 'member-checkin_done' }, bg: 'sky' },
      END,
    ],
  },
  visitor: {
    title: 'New at church? Welcomed in 30 seconds', audience: 'churches',
    scenes: [
      HOOK('Welcome every visitor by name', 'At the door', { big: 'il-greeter', wide: true, drops: drops('ob-people') }),
      { eyebrow: 'The door kiosk', title: 'Find a member, or welcome someone new', visual: { kind: 'tablet', img: 'kiosk-door' }, rings: [{ from: 0.6, to: 4.0, text: 'Register a new person' }] },
      { eyebrow: 'New here', title: 'Just a name and a phone', body: 'A first-time decision can be noted too.', visual: { kind: 'tablet', img: 'kiosk-visitor' }, rings: [{ from: 0.6, to: 4.0, text: 'Made a first-time decision today' }] },
      { eyebrow: 'Follow-up', title: 'A call from the pastor’s team this week', visual: { kind: 'tablet', img: 'kiosk-visitor' }, rings: [{ from: 0.6, to: 4.0, text: 'A call this week' }] },
      END,
    ],
    endTitle: 'Welcome every visitor with Churpay', endSmall: 'Book a demo for your church', endLink: 'churpay.com/book-demo', endIllo: 'ob-people',
  },
  cash: {
    title: 'Count the offering without the stress', audience: 'church admins',
    scenes: [
      HOOK('Count the offering without the stress', 'After the service', { big: 'il-counter', wide: true, drops: COINS }),
      { eyebrow: 'Two people', title: 'A recorder and a witness', body: 'Each confirms with their own PIN.', visual: { kind: 'tablet', img: 'kiosk-cashcount' }, rings: [{ from: 0.5, to: 2.2, text: 'Recorder' }, { from: 2.2, to: 4.0, text: 'Witness' }] },
      { eyebrow: 'Count', title: 'Each fund, then the total', visual: { kind: 'tablet', img: 'kiosk-cashcount' }, rings: [{ from: 0.6, to: 4.0, text: 'R9 570,00' }] },
      { eyebrow: 'Saved', title: 'Sent to the admin to approve', visual: { kind: 'tablet', img: 'kiosk-cashok' }, rings: [{ from: 0.6, to: 4.0, text: 'On its way to the Money tab for approval' }] },
      { eyebrow: 'Then', title: 'One bank deposit in the portal', visual: { kind: 'window', img: 'portal-cash', focus: { x: 40, y: 150, w: 1000 } } },
      END,
    ],
    endTitle: 'Cash, counted properly', endSmall: 'Book a demo for your church', endLink: 'churpay.com/book-demo', endIllo: 'ob-coins',
  },
  pastor: {
    title: 'Pastors: see who needs you this week', audience: 'pastors',
    scenes: [
      HOOK('Pastor, who needs you this week?', 'The pastor app', { big: 'ob-pray', drops: drops('ob-people') }),
      { eyebrow: 'Home', title: 'Your week on one screen', body: 'This Sunday, last Sunday, new converts.', visual: { kind: 'pair', imgs: ['pastor-home', 'pastor-services'] } },
      { eyebrow: 'Care', title: 'Who needs a visit or a call', body: 'Hospital visits, prayer requests, new converts.', visual: { kind: 'pair', imgs: ['pastor-care', 'pastor-home'] } },
      { eyebrow: 'Comms and giving', title: 'Message the church, see the month', visual: { kind: 'pair', imgs: ['pastor-comms', 'pastor-finance'] } },
      END,
    ],
    endTitle: 'For pastors, on Churpay', endSmall: 'Book a demo for your church', endLink: 'churpay.com/book-demo', endIllo: 'ob-pray',
  },
  money: {
    title: "Your church's money, at a glance", audience: 'church admins',
    scenes: [
      HOOK("Your church's money, at a glance", 'For the church office', { big: 'ob-bank', drops: COINS }),
      { eyebrow: 'Admin portal', title: 'Everything on one page', body: 'This Sunday, what needs you, the month.', visual: { kind: 'window', img: 'portal-home', focus: { x: 40, y: 40, w: 1000 } } },
      { eyebrow: 'Giving', title: 'Every gift, by fund', body: 'App, web and cash, and your regular givers.', visual: { kind: 'window', img: 'portal-transactions', focus: { x: 40, y: 150, w: 1000 } } },
      { eyebrow: 'Payouts', title: "Paid into your church's own account", visual: { kind: 'window', img: 'portal-payouts', focus: { x: 330, y: 120, w: 1000 } } },
      END,
    ],
    endTitle: 'Start free on Churpay', endSmall: 'Sign up your church at', endLink: 'churpay.com/onboarding', endIllo: 'ob-bank',
  },
  plan: {
    title: 'Plan Sunday and send it to the team', audience: 'pastors and church admins',
    scenes: [
      HOOK('Plan Sunday. Send it to the team.', 'Service plans', { hero: 'il-sunday', drops: [{ id: 'ob-mic', at: 0.5, x: 170, floor: 1250, size: 190 }, { id: 'ob-piano', at: 0.9, x: 700, floor: 1290, size: 190 }] }),
      { eyebrow: 'Running order', title: 'Songs, prayer, the Word, in order', visual: { kind: 'window', img: 'portal-plan', focus: { x: 40, y: 225, w: 1000 } } },
      { eyebrow: 'The team', title: 'Put the teams on the service', body: 'Worship, ushers, media, kids.', visual: { kind: 'window', img: 'portal-plan', focus: { x: 860, y: 500, w: 560 } } },
      { eyebrow: 'Published', title: 'Everyone sees it on their phone', visual: { kind: 'pair', imgs: ['pastor-services', 'member-life'] } },
      END,
    ],
    endTitle: 'Plan Sundays on Churpay', endSmall: 'Book a demo for your church', endLink: 'churpay.com/book-demo', endIllo: 'ob-mic',
  },
  what: {
    title: 'What is Churpay?', audience: 'everyone',
    scenes: [
      HOOK('What is Churpay?', 'In 30 seconds', { hero: 'il-hero', drops: COINS }),
      { eyebrow: 'For members', title: 'Give, check in, church life', visual: { kind: 'phone', img: 'member-give' } },
      { eyebrow: 'For Sundays', title: 'Door check-in, children, cash count', visual: { kind: 'tablet', img: 'kiosk-door' } },
      { eyebrow: 'For pastors', title: 'Who needs a visit, services, messages', visual: { kind: 'pair', imgs: ['pastor-home', 'pastor-care'] } },
      { eyebrow: 'For the office', title: 'Money, people and service plans', visual: { kind: 'window', img: 'portal-home', focus: { x: 40, y: 40, w: 1000 } } },
      END,
    ],
    endTitle: 'Start free', endSmall: 'Sign up your church at', endLink: 'churpay.com/onboarding',
  },
};
