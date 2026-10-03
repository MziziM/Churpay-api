-- Paystack no longer checks bank accounts (founder 2026-10-03). Results left by the paid check that could not run (an
-- empty Paystack balance, or no registration number to send) are not facts about the account: clear them so the review
-- asks for the owner's confirmation instead of showing a Paystack error. Confirmed accounts and name mismatches stay.
update church_onboarding_bank_accounts
set verification_status = 'pending', verification_error = null, updated_at = now()
where coalesce(verification_status, '') <> 'verified'
  and (verification_error ilike '%insufficient balance%' or verification_error ilike '%Paystack South Africa bank verification needs%');
