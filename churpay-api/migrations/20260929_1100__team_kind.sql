-- Founder 2026-09-29: "can we add managerial teams on our teams and board? or even youth committee?"
-- A team is SERVING (rostered on services, as before) or LEADERSHIP (board, committees, elders): same people, roles,
-- terms, reviews and ratings, but never offered on a service plan or counted in Sunday's roster.
alter table church_ministries add column if not exists kind text not null default 'SERVING';
do $$
begin
  if not exists (select 1 from pg_constraint where conname = 'church_ministries_kind_check') then
    alter table church_ministries add constraint church_ministries_kind_check check (kind in ('SERVING', 'LEADERSHIP'));
  end if;
end $$;
