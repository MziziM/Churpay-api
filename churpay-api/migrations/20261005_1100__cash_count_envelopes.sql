-- Cash count and members' own cash records, matched (founder 2026-10-05: "yes build it").
-- A member's envelope (recorded in the app, or noted at the door) that the counters find in the bag becomes a line of
-- that count: kind ENVELOPE, pointing at the member's own payment intent. The loose cash stays one LOOSE line per fund.
-- Everything that reads count lines (totals, approval, deposits) then includes the envelopes, and nothing is counted twice.
alter table church_cash_count_entries add column if not exists kind text not null default 'LOOSE';
alter table church_cash_count_entries drop constraint if exists church_cash_count_entries_kind_check;
alter table church_cash_count_entries add constraint church_cash_count_entries_kind_check check (kind in ('LOOSE', 'ENVELOPE'));
alter table church_cash_count_entries drop constraint if exists church_cash_count_entries_unique_fund;
create unique index if not exists ux_cash_count_entries_loose_fund on church_cash_count_entries (cash_count_id, fund_id) where kind = 'LOOSE';
create unique index if not exists ux_cash_count_entries_envelope on church_cash_count_entries (payment_intent_id) where kind = 'ENVELOPE';
