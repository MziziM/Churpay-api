-- Revoke existing sessions whenever credentials or account authority changes.
alter table members add column if not exists sessions_revoked_at timestamptz;

create or replace function revoke_changed_member_sessions()
returns trigger language plpgsql as $$
begin
  if (to_jsonb(new)->'password_hash') is distinct from (to_jsonb(old)->'password_hash')
    or (to_jsonb(new)->'pin_hash') is distinct from (to_jsonb(old)->'pin_hash')
    or (to_jsonb(new)->'role') is distinct from (to_jsonb(old)->'role')
    or (to_jsonb(new)->'church_id') is distinct from (to_jsonb(old)->'church_id')
    or (to_jsonb(new)->'organization_id') is distinct from (to_jsonb(old)->'organization_id')
    or (to_jsonb(new)->'account_type') is distinct from (to_jsonb(old)->'account_type')
    or (to_jsonb(new)->'device_mode') is distinct from (to_jsonb(old)->'device_mode')
    or (to_jsonb(new)->'deleted_at') is distinct from (to_jsonb(old)->'deleted_at') then
    new.sessions_revoked_at := clock_timestamp();
  end if;
  return new;
end;
$$;

drop trigger if exists members_revoke_changed_sessions on members;
create trigger members_revoke_changed_sessions before update on members
for each row execute function revoke_changed_member_sessions();
