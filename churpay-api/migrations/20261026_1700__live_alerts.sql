-- Fixed errors leave the owner's Alerts by themselves (founder 2026-10-26: 'why fixed errors not disappearing on super').
-- app_error_events announced only new errors, so one marked fixed elsewhere (another page, a script, the 3-day quiet
-- rule) stayed on an open portal until it was reloaded; bounced emails were not announced at all. Now both announce
-- when one is marked fixed or comes back (only a change to resolved_at, so an error repeating does not reload pages).
do $$
declare spec text[];
begin
  foreach spec slice 1 in array array[
    ['app_error_events', 'insert or update of resolved_at'],
    ['email_bounces', 'insert or update of resolved_at']
  ] loop
    if to_regclass(spec[1]) is not null then
      execute format('drop trigger if exists churpay_live on %I', spec[1]);
      execute format('create trigger churpay_live after %s on %I for each row execute function churpay_live_notify()', spec[2], spec[1]);
    end if;
  end loop;
end $$;
