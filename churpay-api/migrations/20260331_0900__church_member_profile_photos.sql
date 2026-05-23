alter table if exists church_member_profiles
  add column if not exists profile_photo_data_url text;
