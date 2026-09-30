-- Wrong password-reset and email-verification codes are counted on the member; five spend the code and a new one must
-- be requested. The sign-in limiter counts per address, so guessing from many addresses was never stopped (security
-- review 2026-09-30). Two-step sign-in codes already stop at five (login_two_factor_challenges.max_attempts).
alter table members add column if not exists password_reset_attempts integer not null default 0;
alter table members add column if not exists email_verification_attempts integer not null default 0;
