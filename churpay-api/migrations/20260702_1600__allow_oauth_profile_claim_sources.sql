-- Allow OAuth-based member claim sources used by Sign in with Apple.

do $$
begin
  if to_regclass('public.members') is null then
    return;
  end if;

  alter table members
    drop constraint if exists members_profile_claim_source_valid;

  alter table members
    add constraint members_profile_claim_source_valid
    check (
      profile_claim_source is null
      or profile_claim_source in (
        'LEGACY',
        'SELF_REGISTERED',
        'IMPORTED',
        'CLAIMED',
        'GOOGLE',
        'APPLE',
        'ACCOUNT_DELETED'
      )
    );

  alter table members
    validate constraint members_profile_claim_source_valid;
end $$;
