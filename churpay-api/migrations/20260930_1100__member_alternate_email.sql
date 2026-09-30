-- One person, one record (founder 2026-09-30: a pastor registered two accounts with two phones and two emails while
-- setting up his church, and his check-ins and gifts split between them). A record keeps its other number
-- (alternate_phone, already there) and now its other email; either signs in to the same account.
alter table church_member_profiles add column if not exists alternate_email text;
create index if not exists idx_member_profiles_alt_email on church_member_profiles (lower(alternate_email)) where alternate_email is not null;
