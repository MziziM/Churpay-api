-- Money guards (founder 2026-10-09, "build all by batches", the money batch):
-- 1. a commission is taken back when the church stops paying within the rep's clawback period (default 90 days);
-- 2. a church that stops paying gets a win-back step for its rep and is cancelled after 90 days unpaid (code, keyed in
--    church_subscription_audit_logs so each step happens once);
-- 3. a line on Today when the runway is short; 4. what is given away (free months, cut prices), by rep.
alter table sales_reps add column if not exists commission_clawback_days integer not null default 90 check (commission_clawback_days between 0 and 365);
