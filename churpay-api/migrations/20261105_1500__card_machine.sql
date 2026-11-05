-- Card machines (WAPPoint PrintPOS/MiniPOS running the Churpay card-machine app; founder 2026-11-05 "start building").
-- A machine signs in as a church DEVICE account in the new CARD mode. Each gift is a payment_intent with
-- provider 'wappoint', channel 'card_machine' and source 'CARD_MACHINE'. It stays PENDING until WAPPoint's signed
-- result notice arrives; only then does it become PAID and get its transaction, receipt and 18A record.
-- The money settles straight to the church's bank through WAPPoint, so Churpay never pays these gifts out.

do $$
begin
  if exists (select 1 from pg_constraint where conname = 'members_device_mode_valid') then
    alter table members drop constraint members_device_mode_valid;
  end if;
  alter table members
    add constraint members_device_mode_valid
      check (device_mode is null or device_mode in ('DOOR', 'KIDS', 'VISITOR', 'CARD'));
end $$;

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
        'ADMIN_STATEMENT_IMPORT','FORM_PAYMENT','PROJECT_SHOP_SALE','CARD_MACHINE'
      ));
end $$;

-- Card-machine gifts are looked up by service (the close-service summary) and by WAPPoint's order number.
create index if not exists idx_payment_intents_card_machine_service
  on payment_intents (church_id, (metadata->>'serviceId'))
  where channel = 'card_machine';
