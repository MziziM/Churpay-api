-- CRM notifications said "answered" for a WhatsApp or email (founder 2026-10-16: 'notifications on crm says answerd to
-- email or whatsapp sent'). Only a call is answered: the ones already sent now say "sent", or "they replied" when the
-- church's message is in the logged chat.
update sales_notifications n
   set title = regexp_replace(n.title, ' · answered$',
         case when a.kind = 'WHATSAPP' and jsonb_typeof(a.chat) = 'array'
                   and exists (select 1 from jsonb_array_elements(a.chat) m where m->>'from' = 'CHURCH')
              then ' · they replied' else ' · sent' end)
  from sales_activities a
 where a.id = n.activity_id and a.kind <> 'CALL' and n.title like '% · answered';
