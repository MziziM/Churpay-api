-- Invoices for card payments too, and a record of when an invoice was emailed.
--
-- Every paid church gets an invoice for its plan whether it pays by EFT or by card. A card payment is invoiced once
-- (its Paystack payment id is the reference), already marked PAID. emailed_at / emailed_to say who was sent the PDF.
alter table church_subscription_invoices
  add column if not exists emailed_at timestamptz,
  add column if not exists emailed_to text;

create unique index if not exists idx_church_subscription_invoices_card_payment
  on church_subscription_invoices (church_id, paid_reference)
  where status = 'PAID' and paid_method = 'CARD';
