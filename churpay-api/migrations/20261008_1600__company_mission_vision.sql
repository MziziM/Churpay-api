-- Churpay's mission and vision in the founder's words (2026-10-08: "vision is build kingdom financial institution and
-- mission to gather tithes and offering for greater purpose"; wording chosen with him). Saved as approved, so the Draft
-- label goes. Only replaces the drafts: words the founder already saved in the portal are kept.
update company_identity set
  mission = 'To gather the Church''s tithes and offerings, safely and simply, for a greater purpose.',
  vision = 'To build a Kingdom financial institution: owned by the Church, serving the Church.',
  approved_at = now(),
  updated_at = now()
where id = 1 and approved_at is null;
