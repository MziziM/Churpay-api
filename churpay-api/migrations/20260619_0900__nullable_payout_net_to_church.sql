-- Allow Paystack payout events to omit net-to-church until settlement details
-- or linked transaction shares can provide the actual net amount.

do $$
begin
  if to_regclass('public.church_payouts') is not null then
    alter table church_payouts
      alter column net_to_church_amount drop not null;
  end if;
end
$$;
