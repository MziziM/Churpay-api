-- The owner's own list on Pulse (founder 2026-10-19: 'add it', after the owner-portal review): decisions and errands only
-- the owner can do, ticked off as they are done. What the system can count itself stays in Today.
create table if not exists owner_todos (
  id uuid primary key default gen_random_uuid(),
  title text not null,
  detail text,
  go_tab text,            -- where it is done: a portal tab and pill, e.g. company / Launch
  go_pill text,
  sort int not null default 100,
  done_at timestamptz,
  done_by text,
  created_by text not null default 'system',
  created_at timestamptz not null default now()
);
-- the first list, from the review of 19 Oct
insert into owner_todos (title, detail, go_tab, go_pill, sort, created_by)
select v.title, v.detail, v.go_tab, v.go_pill, v.sort, 'claude'
  from (values
    ('Tell Sine clock-in is live', 'And that her place is saved only when she clocks in and out (POPIA)', 'hr', 'Hours', 10),
    ('Put the hours rules in Sine''s contract', 'Mon–Fri 08:00–17:00, lunch 11:00–12:00, extra hours approved beforehand (1.5×, Sunday 2×, or time off), Sunday swaps', 'hr', 'Team', 20),
    ('Mark the March test demo bookings lost', '"Great Commission" and "The Great": no rep since March', 'crm', 'Pipeline', 30),
    ('Launch: make the six decisions', 'Date, speakers, host church, budget, launch offer, livestream', 'company', 'Launch', 40),
    ('Share raise: make the six decisions', 'Routes, how much and when, how much you keep, the starting value, the 50 people, the lawyer and accountant', 'company', 'Share raise', 50),
    ('Apply for Facebook''s page search (Meta)', 'Page Public Metadata Access, so Find churches can search Facebook', 'crm', 'Pipeline', 60)
  ) as v(title, detail, go_tab, go_pill, sort)
 where not exists (select 1 from owner_todos t where t.title = v.title);
