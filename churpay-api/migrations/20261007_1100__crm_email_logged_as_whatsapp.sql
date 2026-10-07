-- CRM (founder 2026-10-07: "fix those sent as email but showing as WhatsApp"). Before "Email sent" was a log button,
-- reps logged emails as WhatsApp with a note like "Email Sent". Those entries become emails: the kind is Email and
-- the outcome is cleared. Only notes that mention email and do not mention WhatsApp are changed.
update sales_activities
   set kind = 'EMAIL',
       outcome = null
 where kind = 'WHATSAPP'
   and note ~* '(e-?mail)'
   and note !~* 'whats ?app';
