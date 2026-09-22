-- church_household_children holds everyone attached to a member of a home and records which they are in
-- its `relationship` column. reconcileHouseholds() read the rows but not that column, so it wrote role
-- 'CHILD' for all of them: a spouse recorded there became a child of her own household. The engine now
-- reads the column; this repairs the rows it already wrote.
--
-- Only rows the engine itself created are touched (suggested_reason = 'kids') and only where the
-- relationship actually says something other than child, so a role an admin set by hand is left alone.

update church_household_members hm
set role = case
      when c.relationship ~* '^(spouse|wife|husband|partner|married|umkhwenyana|umfazi)' then 'SPOUSE'
      when c.relationship ~* '^(parent|mother|father|mom|mum|dad|gogo|mkhulu|grand)'      then 'PARENT'
      when c.relationship ~* '^(sibling|brother|sister|cousin|aunt|uncle|niece|nephew|relative|in[ _-]?law)' then 'RELATIVE'
      when c.relationship ~* '^(lodger|tenant|boarder)'                                    then 'LODGER'
      else hm.role
    end,
    updated_at = now()
from church_household_children c
where c.church_id = hm.church_id
  and c.child_member_pk = hm.member_pk
  and c.active = true
  and hm.role = 'CHILD'
  and coalesce(hm.suggested_reason, '') = 'kids'
  and c.relationship ~* '^(spouse|wife|husband|partner|married|umkhwenyana|umfazi|parent|mother|father|mom|mum|dad|gogo|mkhulu|grand|sibling|brother|sister|cousin|aunt|uncle|niece|nephew|relative|in[ _-]?law|lodger|tenant|boarder)';
