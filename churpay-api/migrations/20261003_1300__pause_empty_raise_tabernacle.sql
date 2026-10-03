-- A refused approval at 16:30 on 2026-10-03 committed a church row (Raise Tabernacle, RT-00002) before the bank check
-- refused it (fixed: refusals now roll back). It has no people, gifts, onboarding request or Paystack account; the real
-- church is RT-00003. Paused, not deleted, and only while it is still empty.
update churches c
set active = false
where c.id = '24dd5e29-a33c-4c76-82aa-b887aca35d8a'
  and not exists (select 1 from members m where m.church_id = c.id and m.deleted_at is null)
  and not exists (select 1 from transactions t where t.church_id = c.id)
  and not exists (select 1 from church_onboarding_requests o where o.approved_church_id = c.id)
  and c.paystack_subaccount_code is null;
