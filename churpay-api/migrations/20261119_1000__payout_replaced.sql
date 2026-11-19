-- A payout Paystack failed and then paid again arrives as a NEW settlement with the same amount, so the failed row
-- never changes (founder 2026-11-17: "THIS AMOUNT PAID BUT HERE STILL SAYS" failed; Raise Tabernacle R 95.37,
-- failed 20 Oct, paid 6 Nov). Such a row becomes REPLACED and points at the payout that paid it. Idempotent.
alter table church_payouts add column if not exists replaced_by_payout_id uuid references church_payouts(id) on delete set null;
alter table church_payouts drop constraint if exists church_payouts_status_valid;
alter table church_payouts add constraint church_payouts_status_valid
  check (status in ('PENDING','SUCCESS','FAILED','REVERSED','UNKNOWN','REPLACED'));

-- the ones already there: oldest failure first, each takes the first later paid payout of the same amount (45 days)
do $$
declare f record; s uuid;
begin
  for f in select * from church_payouts where status in ('FAILED','REVERSED') order by created_at asc loop
    select p.id into s from church_payouts p
      where p.church_id = f.church_id and p.status = 'SUCCESS' and p.id <> f.id
        and p.campus_id is not distinct from f.campus_id
        and p.net_to_church_amount = f.net_to_church_amount and p.net_to_church_amount > 0
        and p.created_at > f.created_at and p.created_at <= f.created_at + interval '45 days'
        and not exists (select 1 from church_payouts r where r.replaced_by_payout_id = p.id)
      order by p.created_at asc limit 1;
    if s is not null then
      update church_payouts set status = 'REPLACED', replaced_by_payout_id = s, updated_at = now() where id = f.id;
    end if;
  end loop;
end $$;
