-- Member identity claim metadata to support "claim profile" onboarding.

alter table if exists members
  add column if not exists profile_claimed_at timestamptz;

alter table if exists members
  add column if not exists profile_claim_source text;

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
      or profile_claim_source in ('LEGACY', 'SELF_REGISTERED', 'IMPORTED', 'CLAIMED')
    );

  alter table members
    validate constraint members_profile_claim_source_valid;
end $$;

do $$
declare
  has_last_active boolean;
  has_terms_accepted boolean;
  has_cookie_consent boolean;
begin
  if to_regclass('public.members') is null then
    return;
  end if;

  select exists (
    select 1
    from information_schema.columns
    where table_schema = 'public'
      and table_name = 'members'
      and column_name = 'last_active_at'
  )
  into has_last_active;

  select exists (
    select 1
    from information_schema.columns
    where table_schema = 'public'
      and table_name = 'members'
      and column_name = 'terms_accepted_at'
  )
  into has_terms_accepted;

  select exists (
    select 1
    from information_schema.columns
    where table_schema = 'public'
      and table_name = 'members'
      and column_name = 'cookie_consent_at'
  )
  into has_cookie_consent;

  -- Non-member roles should always be treated as already claimed.
  update members
  set
    profile_claimed_at = coalesce(profile_claimed_at, now()),
    profile_claim_source = coalesce(profile_claim_source, 'LEGACY')
  where lower(coalesce(role, 'member')) <> 'member';

  if has_last_active then
    execute $sql$
      update members
      set
        profile_claimed_at = coalesce(profile_claimed_at, last_active_at, now()),
        profile_claim_source = coalesce(profile_claim_source, 'LEGACY')
      where lower(coalesce(role, 'member')) = 'member'
        and profile_claimed_at is null
        and last_active_at is not null
    $sql$;
  end if;

  if has_terms_accepted then
    execute $sql$
      update members
      set
        profile_claimed_at = coalesce(profile_claimed_at, terms_accepted_at, now()),
        profile_claim_source = coalesce(profile_claim_source, 'LEGACY')
      where lower(coalesce(role, 'member')) = 'member'
        and profile_claimed_at is null
        and terms_accepted_at is not null
    $sql$;
  end if;

  if has_cookie_consent then
    execute $sql$
      update members
      set
        profile_claimed_at = coalesce(profile_claimed_at, cookie_consent_at, now()),
        profile_claim_source = coalesce(profile_claim_source, 'LEGACY')
      where lower(coalesce(role, 'member')) = 'member'
        and profile_claimed_at is null
        and cookie_consent_at is not null
    $sql$;
  end if;

  -- Remaining member rows are treated as imported/unclaimed until claimed in app.
  update members
  set
    profile_claim_source = coalesce(profile_claim_source, 'IMPORTED')
  where lower(coalesce(role, 'member')) = 'member'
    and profile_claimed_at is null;

  -- Ensure claimed rows always carry a source value.
  update members
  set profile_claim_source = 'LEGACY'
  where profile_claimed_at is not null
    and profile_claim_source is null;
end $$;

create index if not exists idx_members_claimable_phone
  on members (church_id, phone)
  where profile_claimed_at is null and phone is not null;

create index if not exists idx_members_claimable_email
  on members (church_id, lower(email))
  where profile_claimed_at is null and email is not null;
