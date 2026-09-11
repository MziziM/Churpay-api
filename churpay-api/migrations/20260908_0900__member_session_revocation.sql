-- Security changes revoke access and refresh tokens, including changes from any admin route.
alter table members add column if not exists session_version integer not null default 0;
create or replace function revoke_changed_member_sessions() returns trigger language plpgsql as $$
begin
  if new.password_hash is distinct from old.password_hash
     or new.role is distinct from old.role
     or new.church_id is distinct from old.church_id
     or (to_jsonb(new)->>'organization_id') is distinct from (to_jsonb(old)->>'organization_id')
     or (to_jsonb(new)->>'account_type') is distinct from (to_jsonb(old)->>'account_type')
     or (to_jsonb(new)->>'device_mode') is distinct from (to_jsonb(old)->>'device_mode')
     or (to_jsonb(new)->>'deleted_at') is distinct from (to_jsonb(old)->>'deleted_at') then
    new.session_version := old.session_version + 1;
  end if;
  return new;
end;
$$;
drop trigger if exists members_revoke_changed_sessions on members;
create trigger members_revoke_changed_sessions before update on members
for each row execute function revoke_changed_member_sessions();
