// Churpay how-to videos for YouTube (founder 2026-10-05). Rendered by howto.html; `say` is the voiceover line for
// the wife's CapCut recording. Rings/taps find their button by label on the captured screen (shots/boxes.js).
const P = (img) => ({ kind: 'phone', img: 'member-' + img });
const T = (img) => ({ kind: 'tablet', img: 'kiosk-' + img });
const W = (img, focus) => ({ kind: 'window', img: 'portal-' + img, focus });
const S = (n, focus) => ({ kind: 'site', img: 'site-onboarding-' + n, focus });

window.HOWTOS = {
  join: {
    title: 'How to join your church on Churpay', audience: 'members',
    steps: [
      { title: 'Open the Churpay app', body: 'Get it free at churpay.com/app or from your church’s link. Tap Login; new to Churpay? Choose Create account.', visual: P('signin'), rings: [{ from: 1, to: 6.5, text: 'Login' }], say: 'Open the Churpay app. You can get it free at churpay dot com slash app, or from your church’s link. Tap Login, and if you are new, choose Create account.' },
      { title: 'Create your account', body: 'Your name, email, phone and a password. Or sign up with Google or Apple.', visual: P('register1'), rings: [{ from: 1, to: 3.6, text: 'Full name' }, { from: 3.6, to: 6.5, text: 'Continue' }], taps: [{ at: 4.3, text: 'Continue' }], say: 'Fill in your name, email, phone number and a password, or sign up with Google or Apple. Then tap Continue.' },
      { title: 'Find your church', body: 'Type its name, or enter the join code your church gave you.', visual: P('register2'), rings: [{ from: 1, to: 3.6, text: 'Demo Church' }, { from: 3.6, to: 6.5, text: 'Join code' }], say: 'Find your church. Start typing its name, or enter the join code your church gave you.' },
      { title: 'A few last details', body: 'Accept the terms, then create your account.', visual: P('register3'), rings: [{ from: 1, to: 6.5, text: 'Create account' }], taps: [{ at: 2.2, text: 'Create account' }], say: 'Add a few last details, accept the terms, and tap Create account.' },
      { title: 'Confirm your email', body: 'Type the code we sent to your email.', visual: P('verify'), rings: [{ from: 1, to: 6.5, text: 'Verify' }], say: 'We send a short code to your email. Type it in, and tap Verify.' },
      { title: 'You’re in', body: 'Your church is on your home screen, ready for Sunday.', visual: P('give'), rings: [{ from: 1, to: 6.5, text: 'Demo Church' }], say: 'And you are in. Your church is right there on your home screen, ready for Sunday.' },
    ],
    outroTitle: 'Ask your church for its join code',
  },
  give: {
    title: 'How to give a tithe or offering', audience: 'members',
    steps: [
      { title: 'Choose a fund', body: 'Tithe, offering, building or missions.', visual: P('give'), rings: [{ from: 1, to: 6.5, text: 'Tithe' }], taps: [{ at: 1.8, text: 'Tithe' }], say: 'On the home screen, choose what you are giving to: tithe, offering, building or missions.' },
      { title: 'More funds', body: 'See every fund your church has, like youth camp or the feeding scheme.', visual: P('fund_sheet'), rings: [{ from: 1, to: 6.5, text: 'All funds' }], say: 'Tap More to see every fund your church has, like youth camp or the feeding scheme.' },
      { title: 'Enter the amount', body: 'Type it, or tap a quick amount.', visual: P('give'), rings: [{ from: 1, to: 3.6, text: '500' }, { from: 3.6, to: 6.5, text: 'R200' }], say: 'Type the amount, or tap one of the quick amounts.' },
      { title: 'Once, or every month', body: 'Choose Once for a single gift.', visual: P('give'), rings: [{ from: 1, to: 6.5, text: 'Once' }], taps: [{ at: 1.8, text: 'Once' }], say: 'Choose Once for a single gift. We have a separate video on giving every month.' },
      { title: 'Check and confirm', body: 'The small fee is shown before you pay.', visual: P('confirm'), rings: [{ from: 1, to: 3.8, text: 'Total charged R507,50' }, { from: 3.8, to: 6.5, text: 'Confirm R507,50' }], taps: [{ at: 4.6, text: 'Confirm R507,50' }], say: 'Check the details. The small fee is shown before you pay. Then tap Confirm, and pay with your card.' },
      { title: 'Done', body: 'Your receipt is in the app.', visual: P('success'), rings: [{ from: 1, to: 6.5, text: 'Back home' }], say: 'Done. Your receipt is right there in the app.' },
    ],
  },
  monthly: {
    title: 'How to give every month, and stop it', audience: 'members',
    steps: [
      { title: 'Choose the fund and amount', body: 'Just like a one-off gift.', visual: P('give'), rings: [{ from: 1, to: 3.6, text: 'Tithe' }, { from: 3.6, to: 6.5, text: '500' }], say: 'Choose the fund and the amount, just like a one-off gift.' },
      { title: 'Choose Monthly', body: 'Or Weekly.', visual: P('give'), rings: [{ from: 1, to: 6.5, text: 'Monthly' }], taps: [{ at: 1.8, text: 'Monthly' }], say: 'Now choose Monthly, or Weekly if you prefer.' },
      { title: 'Set it up', body: 'It gives on the same day each month.', visual: P('give'), rings: [{ from: 1, to: 6.5, text: 'Set Up Monthly' }], taps: [{ at: 1.8, text: 'Set Up Monthly' }], say: 'Tap Set Up Monthly. Your gift goes on the same day every month.' },
      { title: 'Check the start date', body: 'See the date and that it keeps going until you stop it.', visual: P('confirm'), rings: [{ from: 1, to: 6.5, text: 'Start date' }], say: 'Check the start date. It keeps going until you stop it.' },
      { title: 'Stop it any time', body: 'Profile, Recurring plans, then Stop.', visual: P('recurring'), rings: [{ from: 1, to: 6.5, text: 'Stop' }], say: 'Want to stop a monthly gift? Open Profile, then Recurring plans, and tap Stop. Future charges stop straight away.' },
      { title: 'Add another plan', body: 'Create new setup, for building or missions.', visual: P('recurring'), rings: [{ from: 1, to: 6.5, text: 'Create new setup' }], say: 'To give monthly to another fund, like building or missions, tap Create new setup.' },
    ],
  },
  checkin: {
    title: 'How to check in your family on Sunday', audience: 'members',
    steps: [
      { title: 'Open Church Life', body: 'This Sunday’s service is at the top.', visual: P('life'), rings: [{ from: 1, to: 6.5, text: 'Check in' }], taps: [{ at: 2, text: 'Check in' }], say: 'On Sunday, open Church Life. This Sunday’s service is right at the top. Tap Check in.' },
      { title: 'Tick who is here', body: 'Your household is listed: spouse, children, family.', visual: P('checkin_family'), rings: [{ from: 1, to: 6.5, text: 'Gogo Miriam' }], say: 'Your household is listed. Tick everyone who is with you today.' },
      { title: 'Children get pickup codes', body: 'Kids checked in here get a code for collection.', visual: P('checkin_family'), rings: [{ from: 1, to: 6.5, text: 'Pickup code' }], say: 'Children you check in get a pickup code, so only you can collect them.' },
      { title: 'Check everyone in', body: 'One tap for the whole family.', visual: P('checkin_family'), rings: [{ from: 1, to: 6.5, text: 'Check in 4 people' }], taps: [{ at: 1.8, text: 'Check in 4 people' }], say: 'Then tap Check in, once, for the whole family.' },
      { title: 'You’re in', body: 'Welcome to church.', visual: P('checkin_done'), say: 'And you are in. Welcome.' },
      { title: 'Collecting the kids', body: 'Show your Kids QR or code at the kids desk.', visual: P('life'), rings: [{ from: 1, to: 6.5, text: 'Kids QR' }], say: 'After church, show your Kids QR or pickup code at the kids desk to collect your children.' },
    ],
  },
  history: {
    title: 'How to see your giving and your 18A certificate', audience: 'members',
    steps: [
      { title: 'Your year so far', body: 'On the home screen, see what you gave this year.', visual: P('give'), rings: [{ from: 1, to: 6.5, text: 'Given this year' }], say: 'On your home screen, you can see what you have given this year.' },
      { title: 'Every gift, listed', body: 'Tap it to open your transactions.', visual: P('transactions'), rings: [{ from: 1, to: 6.5, text: 'Tithe · R500,00' }], say: 'Tap it to see every gift, with the date and how you paid.' },
      { title: 'Filter by fund', body: 'Tithe, offering, building.', visual: P('transactions'), rings: [{ from: 1, to: 6.5, text: 'Offering' }], taps: [{ at: 1.8, text: 'Offering' }], say: 'Filter by fund to see just your tithe, or just your offering.' },
      { title: 'Check each gift arrived', body: 'Received means your church has it.', visual: P('transactions'), rings: [{ from: 1, to: 6.5, text: 'Received' }], say: 'Received means your church has your gift.' },
      { title: 'Your 18A certificate', body: 'Where your church is registered for Section 18A, it comes every February.', visual: P('transactions'), rings: [{ from: 1, to: 6.5, text: '18A in Feb' }], say: 'If your church is registered for Section 18A, your tax certificate comes every February, based on these gifts.' },
    ],
  },
  apologies: {
    title: 'How to send apologies when you can’t attend', audience: 'members',
    steps: [
      { title: 'Open Church Life', body: 'Tap Can’t attend.', visual: P('life'), rings: [{ from: 1, to: 6.5, text: 'Can’t attend' }], taps: [{ at: 1.8, text: 'Can’t attend' }], say: 'Can’t make it to church? Open Church Life and tap Can’t attend.' },
      { title: 'Who is away', body: 'Just you, or the whole family.', visual: P('apologies'), rings: [{ from: 1, to: 6.5, text: 'Sipho Khumalo' }], say: 'Choose who is away: just you, or the family too.' },
      { title: 'Which service', body: 'One service, or longer.', visual: P('apologies'), rings: [{ from: 1, to: 6.5, text: 'Sun 09:00' }], say: 'Pick the service, or choose Longer if you will be away for a while.' },
      { title: 'Say why, if you want to', body: 'Only the pastor and care team see this.', visual: P('apologies'), rings: [{ from: 1, to: 6.5, text: 'Away' }], say: 'Say why if you want to. Only the pastor and the care team see it.' },
      { title: 'Send it', body: 'Your church knows, and you can still give.', visual: P('apologies_done'), rings: [{ from: 1, to: 6.5, text: 'Give now' }], say: 'Send it, and your church knows. You can still give while you are away.' },
    ],
  },
  register: {
    title: 'How to register your church on Churpay', audience: 'churches',
    steps: [
      { title: 'Open the sign-up page', body: 'Go to churpay.com/onboarding. Five short steps; you can save and finish later.', visual: S(1, { x: 100, y: 0, w: 1040 }), rings: [{ from: 1, to: 6.5, text: 'Church name' }], say: 'Go to churpay dot com slash onboarding. There are five short steps, and you can save and finish later.' },
      { title: 'Your church', body: 'Name, country and size. We make your join code.', visual: S(1, { x: 100, y: 0, w: 1040 }), rings: [{ from: 1, to: 6.5, text: 'Continue' }], say: 'Start with your church’s name, country and size. We make your join code from the name.' },
      { title: 'The people', body: 'A contact person, the pastor, and the admin who runs the portal.', visual: S(2, { x: 100, y: 0, w: 1040 }), rings: [{ from: 1, to: 3.6, text: 'Contact name' }, { from: 3.6, to: 6.5, text: "Pastor's full name" }], say: 'Next, the people: a contact person, the pastor, and the admin who will run your church portal.' },
      { title: 'Address and bank account', body: 'Gifts are paid to the church’s own account.', visual: S(3, { x: 100, y: 0, w: 1040 }), rings: [{ from: 1, to: 3.6, text: 'Street address' }, { from: 3.6, to: 6.5, text: 'Branch code' }], say: 'Then the church’s address and bank account. Gifts are paid straight to the church’s own account.' },
      { title: 'Verify the church', body: 'Registration papers, an ID and a bank letter.', visual: S(4, { x: 100, y: 0, w: 1040 }), rings: [{ from: 1, to: 6.5, text: 'CIPC or NPO registration' }], say: 'Upload the registration papers, the representative’s ID, and a recent bank letter in the church’s name.' },
      { title: 'Choose a plan and send', body: 'Starter is free. We review within a day.', visual: S(5, { x: 100, y: 0, w: 1040 }), rings: [{ from: 1, to: 6.5, text: 'Send the application' }], say: 'Choose your plan. Starter is free. Send the application, and we review it within a day. You get an email with your church’s link for members.' },
    ],
    outroTitle: 'Register your church today', outroSmall: 'Start at', outroLink: 'churpay.com/onboarding',
  },
  door: {
    title: 'How to check people in at the door kiosk', audience: 'churches',
    steps: [
      { title: 'Open the door tablet', body: 'Choose the service, then Check in.', visual: T('idle'), rings: [{ from: 1, to: 6.5, text: 'Check in' }], say: 'On the door tablet, choose today’s service, then tap Check in.' },
      { title: 'Find the person', body: 'Search by name, surname or phone.', visual: T('door'), rings: [{ from: 1, to: 6.5, text: 'Phone or surname works too' }], say: 'Search for the person by name, surname or phone number.' },
      { title: 'Pick them, and their family', body: 'Tick who came with them today.', visual: T('door'), rings: [{ from: 1, to: 3.6, text: 'Thabo Mokoena' }, { from: 3.6, to: 6.5, text: 'Lindiwe' }], say: 'Pick them from the list, and tick the family members who came with them today.' },
      { title: 'Check them in', body: 'Envelopes can be noted at the same time.', visual: T('door'), rings: [{ from: 1, to: 6.5, text: 'Brought an envelope?' }], say: 'If they brought an envelope, note it, then check them in.' },
      { title: 'Welcome', body: 'The tablet greets them by name.', visual: T('doorok'), say: 'The tablet welcomes them by name, and is ready for the next person.' },
      { title: 'Someone new?', body: 'Tap I’m new here.', visual: T('idle'), rings: [{ from: 1, to: 6.5, text: 'I\'m new here' }], say: 'For someone new, tap I’m new here.' },
      { title: 'Just a name and a phone', body: 'A first-time decision can be noted too.', visual: T('visitor'), rings: [{ from: 1, to: 6.5, text: 'Save and check in' }], say: 'Just their name and phone number. A first-time decision can be noted too. The pastor’s team gets a reminder to call them this week.' },
    ],
    outroTitle: 'Every Sunday, everyone counted', outroSmall: 'Book a demo at', outroLink: 'churpay.com/book-demo', outroIllo: 'ob-people',
  },
  kids: {
    title: 'How to run children’s check-in and safe pickup', audience: 'churches',
    steps: [
      { title: 'Open the kids desk', body: 'Tap Kids church.', visual: T('idle'), rings: [{ from: 1, to: 6.5, text: 'Kids church' }], say: 'At the kids desk, tap Kids church.' },
      { title: 'Find the parent', body: 'Their children come up with them.', visual: T('kids'), rings: [{ from: 1, to: 6.5, text: 'Lerato Mokoena' }], say: 'Find the parent. Their children come up with them.' },
      { title: 'Tick who is staying', body: 'Allergies show up for the teachers.', visual: T('kids'), rings: [{ from: 1, to: 6.5, text: 'Peanut allergy' }], say: 'Tick the children staying today. Allergies show up for the teachers.' },
      { title: 'Check them in', body: 'Each child gets a room.', visual: T('kids'), rings: [{ from: 1, to: 6.5, text: 'Check in 2 children' }], taps: [{ at: 1.8, text: 'Check in 2 children' }], say: 'Check them in. Each child goes to their room.' },
      { title: 'The pickup code', body: 'The family gets a code; labels print for each child.', visual: T('kidsdone'), rings: [{ from: 1, to: 6.5, text: '4829' }], say: 'The family gets a pickup code, and labels print for each child.' },
      { title: 'Collecting', body: 'Enter the code. Only an approved adult.', visual: T('pickup'), rings: [{ from: 1, to: 6.5, text: 'Enter the pickup code' }], say: 'After church, enter the pickup code. Children are only released to an approved adult, never on a name alone.' },
      { title: 'Release', body: 'Check the guardian, then release.', visual: T('pickup'), rings: [{ from: 1, to: 6.5, text: 'Registered guardian' }], say: 'Check the guardian, then release the children.' },
    ],
    outroTitle: 'Safer Sundays for every family', outroSmall: 'Book a demo at', outroLink: 'churpay.com/book-demo', outroIllo: 'ob-child',
  },
  cash: {
    title: 'How to count cash after the service', audience: 'church admins and counters',
    steps: [
      { title: 'Open Count offering', body: 'On the door tablet, after the service.', visual: T('idle'), rings: [{ from: 1, to: 6.5, text: 'Count offering' }], say: 'After the service, open Count offering on the door tablet.' },
      { title: 'Two counters', body: 'A recorder and a witness, both approved.', visual: T('cashcount'), rings: [{ from: 1, to: 3.6, text: 'Recorder' }, { from: 3.6, to: 6.5, text: 'Witness' }], say: 'Two approved counters: a recorder and a witness.' },
      { title: 'Count each fund', body: 'Members’ envelopes are listed by name to tick off; type the rest per fund.', visual: T('cashcount'), rings: [{ from: 1, to: 6.5, text: 'Tithes and offerings' }], say: 'Members’ envelopes are listed by name, so tick each one you find. Then type the rest of the cash for each fund.' },
      { title: 'Both PINs', body: 'Each counter confirms with their own PIN.', visual: T('cashcount'), rings: [{ from: 1, to: 6.5, text: 'Submit count · both PINs' }], say: 'Each counter confirms with their own PIN, and the count is saved.' },
      { title: 'Sent for approval', body: 'Nothing is booked from the tablet.', visual: T('cashok'), say: 'The count goes to the admin to approve. Nothing is booked from the tablet.' },
      { title: 'Approve in the portal', body: 'Finance, Cash giving, Counts to approve.', visual: W('cash', { x: 40, y: 120, w: 1100 }), rings: [{ from: 1, to: 6.5, text: 'Approve' }], say: 'In the admin portal, open Finance, then Cash giving, and approve the count.' },
      { title: 'One bank deposit', body: 'Approved counts become one deposit.', visual: W('cash', { x: 40, y: 120, w: 1100 }), rings: [{ from: 1, to: 6.5, text: 'Cash deposit' }], say: 'When the cash goes to the bank, record it as one deposit, so the bank statement matches.' },
    ],
    outroTitle: 'Cash, counted properly', outroSmall: 'Book a demo at', outroLink: 'churpay.com/book-demo', outroIllo: 'ob-coins',
  },
  plan: {
    title: 'How to plan a service and send it to the team', audience: 'pastors and church admins',
    steps: [
      { title: 'Open Service plans', body: 'Church Life, Services, Service plans.', visual: W('planlist', { x: 40, y: 150, w: 1100 }), rings: [{ from: 1, to: 6.5, text: 'Coming up' }], say: 'In the admin portal, open Church Life, Services, then Service plans. Every upcoming service is listed.' },
      { title: 'Open a service', body: 'The running order, the team, then publish.', visual: W('plan', { x: 40, y: 150, w: 1100 }), rings: [{ from: 1, to: 6.5, text: '1 · Running order' }], say: 'Open a service. You build the running order, put the team on it, then publish.' },
      { title: 'Add to the running order', body: 'Songs, prayer, readings, the Word.', visual: W('plan-add', { x: 380, y: 0, w: 900 }), rings: [{ from: 1, to: 3.6, text: 'Name' }, { from: 3.6, to: 6.5, text: 'Song' }], say: 'Add each item: songs, prayer, readings, and the Word, with how long each takes.' },
      { title: 'Who leads it', body: 'Pick from the team on the service.', visual: W('plan-add', { x: 380, y: 0, w: 900 }), rings: [{ from: 1, to: 6.5, text: 'Leader' }], say: 'Choose who leads each item. Churpay suggests the people already on the service.' },
      { title: 'Put the teams on', body: 'Worship, ushers, media, kids.', visual: W('plan', { x: 600, y: 300, w: 840 }), rings: [{ from: 1, to: 6.5, text: '2 · Team' }], say: 'Put the teams on the service: worship, ushers, media and kids.' },
      { title: 'Publish to the team', body: 'Everyone gets it on their phone.', visual: W('plan', { x: 300, y: 150, w: 1140 }), rings: [{ from: 1, to: 6.5, text: 'Publish to the team' }], say: 'Publish, and everyone on the team gets it on their phone, and can say yes or no.' },
    ],
    outroTitle: 'Plan every Sunday on Churpay', outroSmall: 'Book a demo at', outroLink: 'churpay.com/book-demo', outroIllo: 'ob-mic',
  },
  money: {
    title: 'How to see giving and payouts in the admin portal', audience: 'church admins',
    steps: [
      { title: 'Start on Home', body: 'What needs you, and how the month is closing.', visual: W('home', { x: 40, y: 40, w: 1100 }), rings: [{ from: 1, to: 6.5, text: 'Awaiting you' }], say: 'Sign in to the admin portal. Home shows what needs you, and how the month is closing.' },
      { title: 'Every gift', body: 'Finance, Transactions.', visual: W('transactions', { x: 40, y: 150, w: 1100 }), rings: [{ from: 1, to: 6.5, text: 'Transactions 4 875' }], say: 'Open Finance, then Transactions, to see every gift: app, web and cash.' },
      { title: 'Record or export', body: 'Record cash or EFT gifts, and export for the books.', visual: W('transactions', { x: 40, y: 150, w: 1100 }), rings: [{ from: 1, to: 3.6, text: 'Record giving' }, { from: 3.6, to: 6.5, text: 'Export transactions' }], say: 'Record a gift that came in another way, or export everything for your bookkeeper.' },
      { title: 'Payouts', body: 'Card gifts are paid to your church’s bank account.', visual: W('payouts', { x: 40, y: 150, w: 1100 }), rings: [{ from: 1, to: 6.5, text: 'Payouts' }], say: 'Payouts shows each payment into your church’s bank account: what was given, the fees, and what arrived.' },
      { title: 'Cash giving', body: 'Counts to approve, and bank deposits.', visual: W('cash', { x: 40, y: 120, w: 1100 }), rings: [{ from: 1, to: 6.5, text: 'Counts to approve' }], say: 'And Cash giving shows the Sunday counts to approve, and the deposits to the bank.' },
    ],
    outroTitle: 'Your church’s money, in one place', outroSmall: 'Start free at', outroLink: 'churpay.com/onboarding', outroIllo: 'ob-bank',
  },
  pastor: {
    title: 'A tour of the pastor app', audience: 'pastors',
    steps: [
      { title: 'Home', body: 'This Sunday, last Sunday, new converts and visitors.', visual: { kind: 'pair', imgs: ['pastor-home', 'pastor-services'] }, say: 'The pastor app opens on your week: this Sunday, last Sunday, new converts and visitors.' },
      { title: 'Services', body: 'Every service, its plan and its team.', visual: { kind: 'pair', imgs: ['pastor-services', 'pastor-home'] }, say: 'Services shows every service, with its plan and who is serving.' },
      { title: 'Care', body: 'Who needs a visit or a call, prayer requests, new converts.', visual: { kind: 'pair', imgs: ['pastor-care', 'pastor-more'] }, say: 'Care shows who needs a visit or a call, every prayer request, and the new converts to follow up.' },
      { title: 'Comms', body: 'Message the whole church, or one group.', visual: { kind: 'pair', imgs: ['pastor-comms', 'pastor-finance'] }, say: 'Comms lets you message the whole church, or just one group.' },
      { title: 'Finance', body: 'This month’s giving at a glance.', visual: { kind: 'pair', imgs: ['pastor-finance', 'pastor-comms'] }, say: 'And Finance shows this month’s giving at a glance.' },
    ],
    outroTitle: 'For pastors, on Churpay', outroSmall: 'Book a demo at', outroLink: 'churpay.com/book-demo', outroIllo: 'ob-pray',
  },
};
