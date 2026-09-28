-- Privacy policy: how to reach Churpay's POPIA Information Officer (founder 2026-09-28, wording theirs). Does what the
-- owner portal's Legal editor does on save (new version, so the change is noticed) and runs only once: skipped if
-- the policy already names an Information Officer.
update legal_documents
   set body = regexp_replace(rtrim(body, E' \n'), 'Last updated: [0-9]{1,2} [A-Za-z]+ [0-9]{4}', 'Last updated: 28 September 2026')
              || E'\n\nInformation Officer\n\nChurpay''s Information Officer under POPIA is reached through the Churpay Support Office at support@churpay.com. Write to this address for any request to access, correct, delete or object to the use of your personal information, or with any question about how it is handled.\n',
       version = version + 1,
       updated_by = 'founder (migration 20260928_0900)',
       updated_at = now()
 where doc_key = 'privacy'
   and body not ilike '%Information Officer%';
