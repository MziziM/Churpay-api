-- Add explicit check-in lifecycle support for external event registrations.

do $$
begin
  if to_regclass('public.church_event_external_registrations') is null then
    return;
  end if;

  alter table church_event_external_registrations
    add column if not exists checked_in_at timestamptz,
    add column if not exists checked_in_by_member_pk uuid references members(id) on delete set null,
    add column if not exists checked_in_by_role text;

  alter table church_event_external_registrations
    drop constraint if exists church_event_external_registrations_status_valid;

  alter table church_event_external_registrations
    add constraint church_event_external_registrations_status_valid
    check (status in ('PENDING_PAYMENT', 'REGISTERED', 'CHECKED_IN', 'CANCELLED'));

  create index if not exists idx_church_event_external_registrations_checked_in
    on church_event_external_registrations (church_id, event_id, checked_in_at desc);
end
$$;
