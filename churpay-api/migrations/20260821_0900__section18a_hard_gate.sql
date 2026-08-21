-- Section 18A hard gate: verified church 18A number + Part II fund eligibility.
-- ChurPay is not an 18A issuer. The church is the approved organisation.

alter table if exists church_tax_settings
  add column if not exists section18a_number text,
  add column if not exists section18a_verified_at timestamptz,
  add column if not exists section18a_verified_by text;

comment on column church_tax_settings.section18a_number is
  'SARS section 18A approval number of the church. Enabling the toggle without verification does not unlock certificates.';
comment on column church_tax_settings.section18a_verified_at is
  'When a human recorded the church SARS 18A number in ChurPay. This is not a grant of SARS approval.';
comment on column church_tax_settings.section18a_verified_by is
  'Member id or super-admin email that recorded the 18A number verification.';

alter table if exists funds
  add column if not exists donation_type text,
  add column if not exists section18a_eligible boolean not null default false;

update funds
   set donation_type = 'TITHE',
       section18a_eligible = false
 where lower(coalesce(code, '')) = 'tithe';

update funds
   set donation_type = 'GENERAL_OFFERING',
       section18a_eligible = false
 where lower(coalesce(code, '')) = 'general';

update funds
   set donation_type = 'OTHER'
 where donation_type is null
   and lower(coalesce(code, '')) not in ('tithe', 'general');

alter table funds
  alter column donation_type set default 'OTHER';

alter table funds
  alter column donation_type set not null;

do $$
begin
  if not exists (
    select 1 from pg_constraint where conname = 'funds_donation_type_check'
  ) then
    alter table funds
      add constraint funds_donation_type_check
      check (donation_type in ('TITHE', 'GENERAL_OFFERING', 'PART_II_DONATION', 'OTHER'));
  end if;
end$$;

do $$
begin
  if not exists (
    select 1 from pg_constraint where conname = 'funds_18a_requires_part_ii'
  ) then
    alter table funds
      add constraint funds_18a_requires_part_ii
      check (section18a_eligible = false or donation_type = 'PART_II_DONATION');
  end if;
end$$;

do $$
begin
  if not exists (
    select 1 from pg_constraint where conname = 'funds_tithe_general_not_18a'
  ) then
    alter table funds
      add constraint funds_tithe_general_not_18a
      check (
        lower(code) not in ('tithe', 'general')
        or (
          section18a_eligible = false
          and donation_type in ('TITHE', 'GENERAL_OFFERING')
        )
      );
  end if;
end$$;

alter table if exists church_tax_certificates
  add column if not exists issued_under_hard_gate boolean not null default false;

comment on column church_tax_certificates.issued_under_hard_gate is
  'False for certificates issued before the verified-number + Part II hard gate. Do not silently rewrite those rows.';
