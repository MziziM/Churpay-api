-- Churpay's values are CARE (founder 2026-10-08, from a PathCare values board: "add CARE as our values because the
-- reason we have churpay is because we care"; the four words chosen with the founder): Church first, Accountability,
-- Respect, Ethics. The earlier drafts fold in. A line above the values says why; the values count as the founder's
-- own words from now, while the mission and vision stay drafts until he saves them.
alter table company_identity add column if not exists values_line text not null default '';
alter table company_identity add column if not exists values_approved_at timestamptz;

update company_identity set
  values = '[{"title":"Church first","text":"Every decision starts with what helps the church and its members. Churpay began as giving for churches, so we lead with giving, and a church counts when its members give through Churpay, not when a form is filled in.","icon":"building-church"},
             {"title":"Accountability","text":"We handle God''s money. We answer for every rand, keep every promise we make, and every conversation ends with a next step and a date.","icon":"scale"},
             {"title":"Respect","text":"Every church, every denomination and tradition, every member, and each other at Churpay.","icon":"heart-handshake"},
             {"title":"Ethics","text":"Honest in everything: we never touch a church''s money, never promise what the product does not do, and we protect members'' data.","icon":"shield-check"}]'::jsonb,
  values_line = 'Churpay exists because we care.',
  values_approved_at = now(),
  updated_at = now()
where id = 1 and approved_at is null and values_approved_at is null;
