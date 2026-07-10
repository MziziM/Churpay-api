-- Allow PROJECT_SHOP_SALE as a payment_intents source (fundraising merch orders).
do $$
begin
  if exists (select 1 from pg_constraint where conname = 'payment_intents_source_check') then
    alter table payment_intents drop constraint payment_intents_source_check;
  end if;
  alter table payment_intents
    add constraint payment_intents_source_check
      check (source is null or source in (
        'DIRECT_APP','PUBLIC_GIVE','SHARE_LINK','CASH','RECURRING','SAVED_CARD',
        'CHURPAY_GROWTH_SUBSCRIPTION','EXTERNAL_GIVE','EVENT_TICKET','ADMIN_MANUAL',
        'ADMIN_STATEMENT_IMPORT','FORM_PAYMENT','PROJECT_SHOP_SALE'
      ));
end $$;
