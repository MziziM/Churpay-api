-- Lost reasons as fixed choices, so they can be counted (founder 2026-10-17: 'can we get reports of where we need to
-- improve' → 'yes build'). The rep's own words stay in lost_reason. Existing lost leads are sorted by their words.
alter table sales_leads add column if not exists lost_category text;
update sales_leads set lost_category = case
    when lost_reason ~* '(system|already (use|have)|other (app|platform)|snapscan|zapper|givengain)' then 'HAS_SYSTEM'
    when lost_reason ~* '(small|few members|too little)' then 'TOO_SMALL'
    when lost_reason ~* '(no answer|not reach|unreachable|never pick|wrong number)' then 'NO_ANSWER'
    when lost_reason ~* '(revisit|later|next year|january|february|december|not now)' then 'LATER'
    when lost_reason ~* '(not interested|no thanks|declined|not big on|decline)' then 'NOT_INTERESTED'
    else 'OTHER' end
  where stage = 'LOST' and lost_category is null;
