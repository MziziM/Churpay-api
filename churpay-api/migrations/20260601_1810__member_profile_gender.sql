alter table if exists church_member_profiles
  add column if not exists gender text;

alter table if exists church_member_profiles
  drop constraint if exists church_member_profiles_gender_valid;

alter table if exists church_member_profiles
  add constraint church_member_profiles_gender_valid
  check (
    gender is null
    or upper(gender) in ('MALE', 'FEMALE', 'OTHER', 'UNSPECIFIED')
  ) not valid;

alter table if exists church_member_profiles
  validate constraint church_member_profiles_gender_valid;
