-- Allow ChurPay Growth subscription payment intents to use a dedicated source marker.

do $$
begin
  if exists (select 1 from pg_constraint where conname = 'payment_intents_source_check') then
    alter table payment_intents drop constraint payment_intents_source_check;
  end if;
exception
  when undefined_table then
    null;
end
$$;

do $$
begin
  if not exists (select 1 from pg_constraint where conname = 'payment_intents_source_check') then
    alter table payment_intents
      add constraint payment_intents_source_check
      check (
        source is null
        or source in (
          'DIRECT_APP',
          'PUBLIC_GIVE',
          'SHARE_LINK',
          'CASH',
          'RECURRING',
          'SAVED_CARD',
          'CHURPAY_GROWTH_SUBSCRIPTION'
        )
      );
  end if;
exception
  when undefined_table then
    null;
end
$$;
