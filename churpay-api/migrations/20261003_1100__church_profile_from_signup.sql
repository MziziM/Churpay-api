-- Churches approved while the approval's copy step failed (it wrote a churches.updated_at that does not exist, fixed
-- 2026-10-03) have empty address, contact and pastor fields although the church gave them at sign-up. Fill only the
-- empty ones from the approved onboarding request; nothing a church or the owner already typed is touched.
update churches c
set
  address_line1 = coalesce(nullif(trim(c.address_line1), ''), nullif(trim(o.church_address_line1), '')),
  address_line2 = coalesce(nullif(trim(c.address_line2), ''), nullif(trim(o.church_address_line2), '')),
  city = coalesce(nullif(trim(c.city), ''), nullif(trim(o.church_city), '')),
  province = coalesce(nullif(trim(c.province), ''), nullif(trim(o.church_province), '')),
  postal_code = coalesce(nullif(trim(c.postal_code), ''), nullif(trim(o.church_postal_code), '')),
  country = coalesce(nullif(trim(c.country), ''), nullif(trim(o.church_country), '')),
  contact_name = coalesce(nullif(trim(c.contact_name), ''), nullif(trim(o.church_contact_name), '')),
  contact_phone = coalesce(nullif(trim(c.contact_phone), ''), nullif(trim(o.church_contact_phone), '')),
  contact_email = coalesce(nullif(trim(c.contact_email), ''), nullif(trim(o.church_contact_email), '')),
  pastor_full_name = coalesce(nullif(trim(c.pastor_full_name), ''), nullif(trim(o.pastor_full_name), '')),
  pastor_phone = coalesce(nullif(trim(c.pastor_phone), ''), nullif(trim(o.pastor_phone), '')),
  pastor_email = coalesce(nullif(trim(c.pastor_email), ''), nullif(trim(o.pastor_email), ''))
from (
  select distinct on (approved_church_id) *
  from church_onboarding_requests
  where approved_church_id is not null
  order by approved_church_id, verified_at desc nulls last, created_at desc
) o
where o.approved_church_id = c.id;
