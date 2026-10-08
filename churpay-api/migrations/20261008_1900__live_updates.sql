-- Live updates for the CRM and the owner portal (founder 2026-10-08: "can we make crm and owner to be in real time"):
-- every change to these tables announces itself on the churpay_live channel when its transaction commits, whichever
-- process made it (either API process or the background worker). The API passes the announcement to the portals that
-- are open, and each page refetches what changed through its normal, access-checked routes. The message carries ids
-- only, never data. A failure here can never break the write that caused it.
create or replace function churpay_live_notify() returns trigger language plpgsql as $$
declare
  rec record; lead uuid; o text; po text; r text;
begin
  begin
    if TG_OP = 'DELETE' then rec := OLD; else rec := NEW; end if;
    if TG_TABLE_NAME = 'sales_leads' then
      lead := rec.id; o := lower(rec.owner_email);
      if TG_OP = 'UPDATE' then po := lower(OLD.owner_email); end if;
    elsif TG_TABLE_NAME in ('sales_activities', 'sales_proposals') then
      lead := rec.lead_id; select lower(l.owner_email) into o from sales_leads l where l.id = lead;
    elsif TG_TABLE_NAME = 'sales_notifications' then
      lead := rec.lead_id; r := lower(rec.recipient_email);
    end if;
    perform pg_notify('churpay_live', json_build_object('t', TG_TABLE_NAME, 'op', left(TG_OP, 1), 'id', rec.id, 'lead', lead, 'o', o, 'po', po, 'r', r)::text);
  exception when others then null;
  end;
  return null;
end $$;

do $$
declare spec text[];
begin
  foreach spec slice 1 in array array[
    ['sales_leads', 'insert or update or delete'],
    ['sales_activities', 'insert or update or delete'],
    ['sales_proposals', 'insert or update'],
    ['sales_notifications', 'insert'],
    ['church_onboarding_requests', 'insert or update'],
    ['support_tickets', 'insert or update'],
    ['app_error_events', 'insert'],
    ['church_payouts', 'insert or update'],
    ['transactions', 'insert'],
    ['church_subscription_invoices', 'insert or update'],
    ['team_expense_claims', 'insert or update'],
    ['team_leave', 'insert or update'],
    ['company_incidents', 'insert or update']
  ] loop
    if to_regclass(spec[1]) is not null then
      execute format('drop trigger if exists churpay_live on %I', spec[1]);
      execute format('create trigger churpay_live after %s on %I for each row execute function churpay_live_notify()', spec[2], spec[1]);
    end if;
  end loop;
end $$;
