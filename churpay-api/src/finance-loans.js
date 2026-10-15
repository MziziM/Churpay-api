// The loans register's sums (founder 2026-10-15: 'yes build loan register'). Interest is the yearly rate over twelve
// on what is still owed; the rest of a repayment pays the loan down. A loan on a debit order records each month's
// repayment by itself on its date, the way the bank takes it.
export const monthlyRate = (rateBp) => Number(rateBp || 0) / 10000 / 12;

/** The fixed monthly repayment that clears the loan over its term (rounded up to the cent). */
export function instalmentFor({ principalCents, rateBp, termMonths }) {
  const p = Number(principalCents), n = Number(termMonths), i = monthlyRate(rateBp);
  if (!(p > 0) || !(n > 0)) return null;
  if (!i) return Math.ceil(p / n);
  return Math.ceil((p * i) / (1 - Math.pow(1 + i, -n)));
}

/** YYYY-MM-DD plus whole months, keeping the day (the 31st becomes the month's last day). */
export function addMonths(ymd, k) {
  const [y, m, d] = String(ymd).slice(0, 10).split("-").map(Number);
  const target = new Date(Date.UTC(y, m - 1 + k, 1));
  const last = new Date(Date.UTC(target.getUTCFullYear(), target.getUTCMonth() + 1, 0)).getUTCDate();
  target.setUTCDate(Math.min(d, last));
  return target.toISOString().slice(0, 10);
}

/** A repayment on what is owed: this month's interest first, the rest pays the loan down. */
export function splitPayment(balanceCents, rateBp, amountCents) {
  const interest = Math.min(Math.round(Math.max(0, balanceCents) * monthlyRate(rateBp)), amountCents);
  const capital = Math.min(amountCents - interest, Math.max(0, balanceCents));
  return { interestCents: interest, capitalCents: capital, extraCents: amountCents - interest - capital };
}

const owedOn = (loan, payments, ymd) => Number(loan.principalCents) - payments.filter((p) => p.paidOn <= ymd).reduce((t, p) => t + Number(p.capitalCents), 0);
const instalmentOf = (loan) => Number(loan.instalmentCents) || instalmentFor(loan);

/** The debit-order repayments that are due by today and not yet recorded, oldest first. */
export function duePayments(loan, payments, today) {
  const out = []; const done = new Set(payments.filter((p) => p.dueOn).map((p) => p.dueOn));
  const inst = instalmentOf(loan);
  if (loan.status !== "ACTIVE" || !loan.autoPay || !loan.firstPaymentOn || !inst) return out;
  const all = payments.slice();
  for (let k = 0; k < (Number(loan.termMonths) || 600); k += 1) {
    const due = addMonths(loan.firstPaymentOn, k);
    if (due > today) break;
    if (done.has(due)) continue;
    const owed = owedOn(loan, all, due);
    if (owed <= 0) break;
    const amount = Math.min(inst, owed + Math.round(owed * monthlyRate(loan.rateBp)));
    const split = splitPayment(owed, loan.rateBp, amount);
    const p = { dueOn: due, paidOn: due, amountCents: amount, interestCents: split.interestCents, capitalCents: split.capitalCents };
    out.push(p); all.push(p);
  }
  return out;
}

/** What each loan stands at: owed, paid, the next repayment and when it is paid off at this pace. */
export function loanSummary(loan, payments, today) {
  const paidCapital = payments.reduce((t, p) => t + Number(p.capitalCents), 0);
  const paidInterest = payments.reduce((t, p) => t + Number(p.interestCents), 0);
  const balance = Math.max(0, Number(loan.principalCents) - paidCapital);
  const inst = instalmentOf(loan);
  let nextDueOn = null, nextAmount = null, payoffOn = null;
  if (balance > 0 && inst) {
    const taken = new Set(payments.filter((p) => p.dueOn).map((p) => p.dueOn));
    const start = loan.firstPaymentOn || addMonths(loan.receivedOn, 1);
    let k = 0; while (k < 600 && (taken.has(addMonths(start, k)) || addMonths(start, k) <= today)) k += 1;
    nextDueOn = addMonths(start, k);
    // run the balance down at this repayment to see when it ends
    let owed = balance, j = 0;
    while (owed > 0 && j < 600) { const interest = Math.round(owed * monthlyRate(loan.rateBp)); if (inst <= interest) { j = 600; break; } owed -= inst - interest; j += 1; }
    if (j < 600) payoffOn = addMonths(nextDueOn, j - 1);
    nextAmount = Math.min(inst, balance + Math.round(balance * monthlyRate(loan.rateBp)));
  }
  return { balanceCents: balance, paidCapitalCents: paidCapital, paidInterestCents: paidInterest, instalmentCents: inst, nextDueOn, nextAmountCents: nextAmount, payoffOn, paymentsMade: payments.length };
}

export const LOAN_COLUMNS = `l.id, l.lender, l.purpose, l.principal_cents as "principalCents", l.rate_bp as "rateBp", l.term_months as "termMonths",
  l.instalment_cents as "instalmentCents", to_char(l.received_on, 'YYYY-MM-DD') as "receivedOn", to_char(l.first_payment_on, 'YYYY-MM-DD') as "firstPaymentOn",
  l.paid_to as "paidTo", l.cost_category as "costCategory", l.auto_pay as "autoPay", l.status, l.note, l.created_at as "createdAt"`;
export const PAYMENT_COLUMNS = `p.id, p.loan_id as "loanId", to_char(p.paid_on, 'YYYY-MM-DD') as "paidOn", to_char(p.due_on, 'YYYY-MM-DD') as "dueOn",
  p.amount_cents as "amountCents", p.interest_cents as "interestCents", p.capital_cents as "capitalCents", p.source, p.note`;

export function todayInSa(now = new Date()) { return new Date(now.getTime() + 2 * 3600 * 1000).toISOString().slice(0, 10); }

let lastCatchUp = 0;
/** Record the debit-order repayments that fell due; a loan that is paid off is marked so. At most every ten minutes. */
export async function catchUpLoans(db, { force = false, now = new Date() } = {}) {
  if (!force && Date.now() - lastCatchUp < 10 * 60 * 1000) return 0;
  lastCatchUp = Date.now();
  const today = todayInSa(now);
  const loans = await db.any(`select ${LOAN_COLUMNS} from finance_loans l where l.status = 'ACTIVE'`).catch(() => []);
  let added = 0;
  for (const loan of loans) {
    const payments = await db.any(`select ${PAYMENT_COLUMNS} from finance_loan_payments p where p.loan_id = $1 order by p.paid_on, p.created_at`, [loan.id]);
    for (const p of duePayments(loan, payments, today)) {
      const r = await db.result(
        `insert into finance_loan_payments (loan_id, paid_on, due_on, amount_cents, interest_cents, capital_cents, source, created_by)
         values ($1, $2, $3, $4, $5, $6, 'SCHEDULE', 'debit order') on conflict do nothing`,
        [loan.id, p.paidOn, p.dueOn, p.amountCents, p.interestCents, p.capitalCents]);
      added += r.rowCount || 0; payments.push(p);
    }
    if (loanSummary(loan, payments, today).balanceCents <= 0) await db.none(`update finance_loans set status = 'PAID_OFF', updated_at = now() where id = $1`, [loan.id]);
  }
  return added;
}


/** What is still owed on every loan being repaid (for the Board). */
export async function loansOwedCents(db) {
  const row = await db.oneOrNone(
    `select coalesce(sum(l.principal_cents - coalesce((select sum(p.capital_cents) from finance_loan_payments p where p.loan_id = l.id), 0)), 0)::bigint as owed
       from finance_loans l where l.status = 'ACTIVE'`).catch(() => null);
  return Math.max(0, Number(row?.owed || 0));
}
