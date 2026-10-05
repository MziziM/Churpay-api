-- CRM (founder 2026-10-05: "church visited yesterday can't say overdue"). Before the Done buttons, logging a visit
-- kept "Visit church" as the next step with its old date, so a lead whose visit was logged showed Overdue.
-- A past next step that a later logged action already finished is cleared, with a line in the lead's timeline.
-- "Book …" steps are left alone: only booking finishes them.
with done as (
  select l.id, l.next_step, (select max(a.created_at) from sales_activities a
     where a.lead_id = l.id and a.created_at >= l.next_step_at - interval '1 day'
       and (
         (a.kind = 'VISIT' and l.next_step ~* '(visit|\mmeet|go to|pop in)')
         or (a.kind = 'DEMO' and l.next_step ~* '(demo|present)')
         or (a.kind = 'WHATSAPP' and a.outcome = 'REACHED' and l.next_step ~* '(whatsapp|message|\msms\M|\msend\M|\mlink\M)')
         or (a.kind = 'CALL' and a.outcome = 'REACHED' and l.next_step ~* '(\mcall|\mphone|\mring|follow ?up)')
       )) as done_at
  from sales_leads l
  where l.stage not in ('WON', 'LOST')
    and l.next_step is not null and l.next_step_at is not null and l.next_step_at < now()
    and l.next_step !~* '\mbook'
), cleared as (
  update sales_leads l set next_step = null, next_step_at = null, updated_at = now()
  from done d where d.id = l.id and d.done_at is not null
  returning l.id, d.next_step, d.done_at
)
insert into sales_activities (lead_id, kind, note, actor_email, created_at)
select id, 'STAGE', 'Next step "' || next_step || '" was done (logged ' || to_char(done_at at time zone 'Africa/Johannesburg', 'DD Mon') || '); it no longer shows as overdue', 'system', now()
from cleared;
