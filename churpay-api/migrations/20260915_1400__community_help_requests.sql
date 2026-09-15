-- A member sees a family that needs help and tells the church. The family does not have to be a member:
-- that is the point, it is how a church becomes useful to the street it stands on.
--
-- Deliberately NOT public. A need names a real household at a real address, often people who never asked to be
-- listed and may not know they were. It is visible to the person who raised it, to church staff, and to whoever
-- the pastor assigns. Nothing here is ever shown to the congregation at large.
create table if not exists church_help_requests (
  id uuid primary key default gen_random_uuid(),
  church_id uuid not null,
  organization_id uuid,

  raised_by_member_pk uuid not null,
  -- who the help is for. COMMUNITY is a household with no tie to the church, which is the common case.
  for_whom text not null default 'COMMUNITY',      -- COMMUNITY | MEMBER | SELF
  subject_member_pk uuid,                          -- set only when it is a member or the person themselves

  household_name text,                             -- "the Dlamini family", or a name if they gave one
  contact_name text,
  contact_phone text,

  -- where. Kept with the request because whoever is assigned has to find it; never returned to the congregation.
  address_line1 text,
  suburb text,
  city text,
  postal_code text,
  directions text,                                 -- "blue gate opposite the spaza"

  need_type text not null default 'OTHER',         -- FOOD | CLOTHES | REPAIRS | SCHOOL | MEDICAL | FUNERAL | OTHER
  title text not null,
  details text,
  urgency text not null default 'NORMAL',          -- LOW | NORMAL | URGENT

  -- Does the household know they were reported? It changes how the visit should start, and it is the
  -- difference between answering a request for help and turning up at a stranger's door unannounced.
  household_knows boolean not null default false,

  status text not null default 'NEW',              -- NEW | ASSIGNED | IN_PROGRESS | HELPED | DECLINED | DUPLICATE
  assigned_member_pk uuid,
  assigned_by uuid,
  assigned_at timestamptz,

  resolution_note text,
  closed_by uuid,
  closed_at timestamptz,

  created_at timestamptz not null default now(),
  updated_at timestamptz not null default now(),

  constraint church_help_requests_for_whom_check check (for_whom in ('COMMUNITY','MEMBER','SELF')),
  constraint church_help_requests_need_check check (need_type in ('FOOD','CLOTHES','REPAIRS','SCHOOL','MEDICAL','FUNERAL','OTHER')),
  constraint church_help_requests_urgency_check check (urgency in ('LOW','NORMAL','URGENT')),
  constraint church_help_requests_status_check check (status in ('NEW','ASSIGNED','IN_PROGRESS','HELPED','DECLINED','DUPLICATE'))
);

-- the church's working queue: open needs first, most urgent first
create index if not exists idx_church_help_requests_church_status
  on church_help_requests (church_id, status, urgency, created_at desc);
-- "what did I report" and "what am I meant to be doing"
create index if not exists idx_church_help_requests_raised_by
  on church_help_requests (raised_by_member_pk, created_at desc);
create index if not exists idx_church_help_requests_assigned
  on church_help_requests (assigned_member_pk, status, created_at desc)
  where assigned_member_pk is not null;
-- spotting two members reporting the same street before two teams are sent
create index if not exists idx_church_help_requests_where
  on church_help_requests (church_id, lower(coalesce(suburb, '')), lower(coalesce(address_line1, '')));
