-- Founder 2026-11-17, sorting a bank statement: "we need fees or bank fees and loans". Money out already had Bank fees;
-- this adds Loan repayment beside it, and Loan received and Bank fee refund to Money in, for every church that already
-- has its category list (new churches get them from DEFAULT_FINANCE_CATEGORIES). They sit next to Bank fees / Interest.
insert into church_finance_categories (church_id, kind, group_name, name, sort_order)
select a.church_id, a.kind, a.group_name, v.name, a.sort_order
  from (values ('INCOME', 'Interest', 'Loan received'),
               ('INCOME', 'Interest', 'Bank fee refund'),
               ('EXPENSE', 'Bank fees', 'Loan repayment')) as v(kind, anchor, name)
  join church_finance_categories a on a.kind = v.kind and lower(a.name) = lower(v.anchor)
on conflict do nothing;

-- a church that renamed or removed the neighbour still gets them, at the end of its list
insert into church_finance_categories (church_id, kind, group_name, name, sort_order)
select c.church_id, v.kind, v.group_name, v.name, c.next_order
  from (values ('INCOME', 'Money in', 'Loan received'),
               ('INCOME', 'Money in', 'Bank fee refund'),
               ('EXPENSE', 'Running', 'Loan repayment')) as v(kind, group_name, name)
  join (select church_id, max(sort_order) + 1 as next_order from church_finance_categories group by church_id) c on true
on conflict do nothing;
