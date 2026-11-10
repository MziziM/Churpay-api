-- Card giving live (founder 2026-11-10): the owner's Card giving page shows every card payment as it happens. Card
-- gifts (payment_intents on the card_machine channel) and the nightly WAPPoint check's sales announce themselves on
-- the churpay_live channel like the CRM's tables do (ids only, never data). Only card-machine rows fire, so online
-- giving pays nothing for this.
do $$
begin
  if to_regclass('payment_intents') is not null then
    execute 'drop trigger if exists churpay_live_card on payment_intents';
    execute 'create trigger churpay_live_card after insert or update on payment_intents for each row when (NEW.channel = ''card_machine'') execute function churpay_live_notify()';
  end if;
  if to_regclass('wappoint_transactions') is not null then
    execute 'drop trigger if exists churpay_live on wappoint_transactions';
    execute 'create trigger churpay_live after insert or update on wappoint_transactions for each row execute function churpay_live_notify()';
  end if;
end $$;
