alter table church_events
  add column household_registration_enabled boolean not null default false,
  add column household_waitlist_enabled boolean not null default true,
  add column registration_consent text not null default '',
  add column registration_version integer not null default 1;
alter table church_events add constraint household_registration_free_only
  check(not household_registration_enabled or not is_ticketed or coalesce(price,0)=0);

create function church_event_registration_options_version() returns trigger language plpgsql as $$
begin
  if (new.household_registration_enabled,new.household_waitlist_enabled,new.registration_consent)
     is distinct from (old.household_registration_enabled,old.household_waitlist_enabled,old.registration_consent) then
    new.registration_version=old.registration_version+1;
  else new.registration_version=old.registration_version;
  end if;
  return new;
end $$;
create trigger event_registration_options_version before update on church_events
for each row execute function church_event_registration_options_version();

create table church_event_household_bookings (
  id uuid primary key default gen_random_uuid(),
  church_id uuid not null references churches(id) on delete cascade,
  event_id uuid not null references church_events(id) on delete cascade,
  owner_id uuid not null references members(id),
  client_action_id uuid not null,
  fingerprint text not null,
  status text not null check(status in ('WAITLISTED','CONFIRMED','CANCELLED')),
  consent_version integer not null,
  consent_text text not null,
  consent_at timestamptz not null default now(),
  version integer not null default 1,
  created_at timestamptz not null default now(),
  updated_at timestamptz not null default now(),
  unique(church_id,owner_id,client_action_id)
);
create index household_event_queue on church_event_household_bookings(church_id,event_id,status,created_at,id);
create table church_event_household_attendees (
  booking_id uuid not null references church_event_household_bookings(id) on delete cascade,
  member_pk uuid not null references members(id),
  registration_id uuid references church_event_registrations(id) on delete set null,
  primary key(booking_id,member_pk)
);
create index household_event_attendee_member on church_event_household_attendees(member_pk);

-- Keep every attendee in a confirmed household together, including older clients.
create function church_event_household_registration_guard() returns trigger language plpgsql as $$
begin
  if tg_op='UPDATE' and old.status in ('REGISTERED','CHECKED_IN') and new.status='CANCELLED'
    and exists(select 1 from church_event_household_attendees a join church_event_household_bookings b on b.id=a.booking_id
      where a.registration_id=old.id and b.status='CONFIRMED') then
    raise exception 'Cancel this household booking together.' using errcode='23514';
  end if;
  if new.status in ('REGISTERED','CHECKED_IN') and (tg_op='INSERT' or old.status='CANCELLED')
    and exists(select 1 from church_events e where e.id=new.event_id and e.household_registration_enabled)
    and not exists(select 1 from church_event_household_attendees a join church_event_household_bookings b on b.id=a.booking_id
      where b.church_id=new.church_id and b.event_id=new.event_id and b.status='CONFIRMED' and a.member_pk=new.member_pk) then
    raise exception 'Use household registration for this event.' using errcode='23514';
  end if;
  return new;
end $$;
create trigger event_household_registration_guard before insert or update on church_event_registrations
for each row execute function church_event_household_registration_guard();
