-- Founder 2026-09-29: volunteers are rated by their team leaders and by pastors, each rating with a comment, and the
-- history is kept (who rated, as what, when). The term's single review score stays in step with the latest rating so
-- everything that already reads it (portal Serving, the People profile) keeps working.
create table if not exists volunteer_term_ratings (
  id uuid primary key default gen_random_uuid(),
  church_id uuid not null references churches(id) on delete cascade,
  term_id uuid not null references volunteer_role_terms(id) on delete cascade,
  member_pk uuid not null references members(id) on delete cascade,
  rated_by uuid references members(id) on delete set null,
  rater_role text not null default 'ADMIN' check (rater_role in ('LEADER', 'PASTOR', 'ADMIN')),
  score smallint not null check (score between 1 and 5),
  comment text,
  created_at timestamptz not null default now()
);
create index if not exists idx_volunteer_term_ratings_term on volunteer_term_ratings (church_id, term_id, created_at desc);
create index if not exists idx_volunteer_term_ratings_member on volunteer_term_ratings (church_id, member_pk, created_at desc);

-- A review already given in the portal becomes the first entry in its history.
insert into volunteer_term_ratings (church_id, term_id, member_pk, rated_by, rater_role, score, comment, created_at)
select v.church_id, v.id, v.member_pk, v.reviewed_by, 'ADMIN',
       least(5, greatest(1, round(v.manual_review_score / 20.0)))::smallint,
       nullif(trim(coalesce(v.performance_notes, '')), ''),
       coalesce(v.reviewed_at, v.updated_at, now())
from volunteer_role_terms v
where v.manual_review_score is not null
  and not exists (select 1 from volunteer_term_ratings r where r.term_id = v.id);
