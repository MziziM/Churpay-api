-- Refresh public legal policies to match the current Churpay product surface.

insert into legal_documents (doc_key, title, body, version, updated_by)
values
  (
    'terms',
    'Terms and Conditions',
    $body$
Last updated: 14 May 2026

Churpay (Pty) Ltd provides software for churches, church staff, members, and guests to manage giving, receipts, church operations, events, communications, check-ins, pastoral care, volunteer coordination, and related administration.

Churpay is not a bank, wallet, deposit-taking institution, or money remittance service. Payment processing, card authorization, bank verification, and settlement services are provided by third-party payment providers such as Paystack or PayFast, depending on the church configuration and enabled payment provider.

Accounts and access

Users must provide accurate account information and keep login details secure. Members may join a church with a church join code or by claiming a profile prepared by their church. Churches and staff are responsible for ensuring that staff access, roles, member records, child check-in workflows, pastoral-care workflows, and communication tools are used only for authorized church purposes.

Church onboarding and administration

Churches must provide accurate organization, administrator, settlement, subscription, and verification information. This can include church registration documents, bank account details, bank proof, church logo, admin contact details, selected subscription plan, and payment-provider setup information. Churpay may approve, reject, pause, or request more information before enabling or continuing payment collection, direct settlement, or Churpay Growth access.

Payments, giving, and receipts

Members and guests may give to church funds, event tickets, external giving links, recurring gifts, saved-card flows, cash records, or other supported giving flows. Before checkout, the app or website shows the amount, fund, and available payment options. Payment providers process the payment details. Churpay records payment intents, transactions, provider references, receipts, fund allocations, platform fees, provider-fee metadata where available, settlement status, and reconciliation data.

Where saved cards or recurring giving are enabled, the payment provider stores the card authorization. Churpay stores limited authorization metadata needed to identify and use the authorization, such as provider authorization code, authorization signature, card brand, card type, last four digits, expiry month/year, and revocation status. Churpay does not store full card numbers or CVV values.

Cash, manual, and statement-imported records are operational records and may require church staff review or confirmation. They are not proof that external cash was physically received unless confirmed by the church.

Fees and subscriptions

Churpay may charge platform fees, transaction fees, Churpay Growth subscription fees, or other disclosed fees. Payment providers may charge separate processing, settlement, payout, or banking fees. Fees can change when product, payment-provider, tax, or regulatory requirements change. Churches remain responsible for payment-provider fees, subscription fees, and their own accounting, tax, and governance obligations.

Communications and consent

Churpay supports in-app notifications, push notifications, broadcasts, and WhatsApp-ready consent records where enabled. Churches and staff are responsible for sending truthful, lawful, authorized communications and for respecting contact, data, and messaging consent settings. Users may manage supported notification and WhatsApp consent settings where the feature is available.

Acceptable use

Churpay may only be used for lawful church giving, church operations, membership administration, event payments, ministry communications, pastoral care, and related administration. Users must not use Churpay for fraud, deceptive fundraising, personal cash-out activity, stored-value wallets, gambling, prohibited goods or services, sanctions-related activity, harassment, unauthorized access, or any activity restricted by payment partners or applicable law.

Data, security, and records

Churpay uses role-based access controls, authentication controls, audit trails, technical safeguards, and operational controls to protect data. No system can be guaranteed completely secure. Users must report suspected unauthorized access, compromised credentials, incorrect records, or payment issues promptly.

Financial, tax, audit, legal, security, and payment-provider records may be retained even after an account is closed where retention is required or reasonably necessary. Donation history visibility can be limited or removed from a member account, but transaction records may remain for church finance, audit, reconciliation, regulatory, dispute, and support purposes.

Changes, suspension, and termination

Churpay may update these terms as the product, payment providers, legal requirements, or risk controls change. Churpay may suspend, limit, or terminate access, pause payment-provider setup, request supporting documents, or disable features where activity appears unauthorized, fraudulent, high risk, unlawful, inconsistent with these terms, or harmful to Churpay, churches, members, guests, or payment partners.

Support

Questions, disputes, privacy requests, and account deletion requests can be sent to support@churpay.com. Churches should also direct members to the appropriate church administrator for church-specific records, receipts, pastoral-care records, membership details, and finance queries.
$body$,
    1,
    'policy-refresh-20260514'
  ),
  (
    'privacy',
    'Privacy Policy',
    $body$
Last updated: 14 May 2026

Churpay respects personal information and processes it in line with applicable privacy laws, including POPIA in South Africa. This policy describes how Churpay processes information through the Churpay mobile app, churpay.com, the church admin and super-admin portals, public giving links, event registration flows, and related services.

Information we collect

Account and identity information: name, phone number, email address, password hash, Google sign-in identity details where used, date of birth, profile photo if added, church membership, member ID, role, staff permissions, and account activity.

Profile and church-life information: address, suburb, city, province, postal code, alternate phone, WhatsApp number, occupation, emergency contact details, household and family relationships, child names and check-in records, attendance, apologies, groups, ministry tags, volunteer terms, pastoral follow-ups, prayer requests, care notes, event registrations, tickets, broadcasts, and communication history.

Church and onboarding information: church name, join code, administrator details, registration or CIPC documents, bank account details, bank proof documents, logo files, selected subscription plan, payment-provider setup status, verification notes, approval status, terms acceptance, cookie/privacy consent, and related audit records.

Giving and payment information: selected church, fund, amount, currency, fees, payment method, payment provider, provider reference, payment intent, transaction record, receipt details, giving link data, event-ticket payment data, cash/manual giving records, statement-import records, recurring-giving settings, and saved-card authorization metadata. Payment providers process full card, bank, and payment instrument details. Churpay does not store full card numbers or CVV values.

Device, security, and usage information: session tokens, secure-storage preferences, biometric unlock preference, push tokens, platform, device identifier supplied for push-token management, notification read status, app settings, IP address, request metadata, server logs, error logs, rate-limit data, cookies, cookie consent choices, and website analytics where enabled and consented.

Files and permissions: the app may request camera access for QR or ticket scanning, photo-library access when a user adds a profile photo, notification permission for push notifications, and biometric permission for unlocking a saved session. The website may process uploaded documents for onboarding, job applications, church logos, and bank-proof review.

How we use information

We use information to create and secure accounts, connect members with churches, verify churches, process giving and event payments, issue receipts, support saved-card and recurring-giving flows, reconcile transactions and statements, manage funds and expenses, operate check-ins and children check-ins, manage events, support pastoral care and prayer workflows, send notifications and broadcasts, provide customer support, prevent fraud and abuse, maintain audit trails, improve reliability, and comply with legal, tax, financial, security, and payment-provider obligations.

How information is shared

Information may be shared with the church, its authorized administrators, pastors, finance users, volunteers, ushers, teachers, or other staff according to their role permissions. Some sensitive pastoral-care, prayer, consent, notes, finance, and child-check-in data is restricted by role where the product enforces role-based access.

Information may also be shared with service providers that help operate Churpay, including payment providers such as Paystack or PayFast, hosting and infrastructure providers, email and notification providers, Expo push notification services, analytics providers where cookies are accepted, Google for Google sign-in, and WhatsApp or messaging providers if WhatsApp messaging is enabled and consented. We may disclose information where required by law, regulation, court order, payment-provider rules, audit, fraud prevention, security investigation, or dispute handling.

Cookies and analytics

Churpay uses essential cookies and local storage for security, session, reliability, and consent choices. The website may use analytics cookies or similar technologies to understand usage and improve the service. Analytics storage is denied by default until the website cookie banner is accepted.

Retention

We keep information for as long as needed to provide the service, support churches, maintain security, resolve disputes, and meet legal, tax, finance, audit, regulatory, payment-provider, and operational obligations. Financial and transaction records, receipts, settlement records, audit logs, subscription records, and fraud-prevention records may be retained after an account is closed. Documents and operational records may be retained where needed for verification, compliance, support, or dispute handling.

Your choices and rights

Users can update supported profile details in the app or through their church administrator. Users may manage supported push notification and WhatsApp consent settings where available. Users may request access, correction, deletion, or limitation of personal information by contacting support@churpay.com. Some requests may need to be handled with the relevant church because churches control many church-specific records. Some records cannot be deleted immediately where retention is required for financial, tax, audit, legal, security, or payment-provider reasons.

Account deletion

Users may request account deletion by emailing support@churpay.com with their full name, registered email address, and phone number if applicable. Profile information, login credentials, donation-history visibility, and linked devices may be deleted or disabled. Transaction records required for financial compliance, receipts, reconciliation, audits, disputes, and church accounting may be retained.

Security

Churpay uses safeguards such as password hashing, secure session storage where supported, biometric unlock options, HTTPS transport, role-based access controls, admin verification workflows, audit logs, and operational monitoring. Users and churches must keep credentials secure and notify Churpay promptly about suspected unauthorized access or incorrect records.

Contact

For privacy requests or questions, contact support@churpay.com.
$body$,
    1,
    'policy-refresh-20260514'
  ),
  (
    'acceptable-use',
    'Acceptable Use Policy',
    $body$
Last updated: 14 May 2026

Churpay may only be used for lawful church giving, church administration, member and guest engagement, event payments, check-ins, pastoral care, communications, volunteer coordination, finance reporting, subscriptions, receipts, reconciliation, and related ministry operations.

Churches, administrators, staff, members, and guests must not use Churpay for:

- Illegal, fraudulent, deceptive, or unauthorized activity.
- Personal cash-out, stored-value wallets, money remittance, payday lending, investment schemes, or unapproved financial services.
- Gambling, adult services, weapons, controlled substances, counterfeit goods, sanctions-related activity, or any other activity prohibited by payment providers.
- Deceptive fundraising, misleading fund names, unauthorized campaigns, or collecting money for purposes not approved by the church.
- Harassment, hate, abuse, spam, phishing, impersonation, or unauthorized messaging.
- Uploading false, stolen, harmful, or unlawful documents, images, payment records, member records, child records, or job-application materials.
- Accessing, exporting, or sharing member, child, prayer, care, finance, or payment information without authorization.
- Attempting to bypass authentication, role permissions, payment-provider controls, rate limits, security controls, audit trails, or app-store platform rules.
- Interfering with Churpay systems, reverse engineering, scraping, automated abuse, malware, or denial-of-service activity.

Churches are responsible for ensuring that funds, events, giving links, broadcasts, pastoral-care workflows, check-ins, children check-ins, volunteer terms, and finance records are accurate, authorized, and connected to legitimate church operations.

Churpay may reject onboarding, suspend access, pause payment setup, disable features, remove content, request supporting documents, notify payment providers, or close accounts where activity appears unlawful, unauthorized, fraudulent, high risk, harmful, or inconsistent with this policy.

Questions or reports can be sent to support@churpay.com.
$body$,
    1,
    'policy-refresh-20260514'
  ),
  (
    'payfast_fees',
    'Payment provider fees and settlement disclosure',
    $body$
Last updated: 14 May 2026

Churpay can support different payment providers depending on church configuration and environment settings. The current default payment provider is Paystack where enabled. PayFast remains supported for churches or environments configured to use PayFast.

Payment provider fees are charged by the payment provider and may change over time. Provider fees can include card, EFT, bank transfer, settlement, payout, chargeback, refund, tax, or other provider charges. Churches should review the applicable provider fee schedule and their payment-provider configuration.

Churpay may charge its own disclosed platform fee or Churpay Growth subscription fee. The app and website show supported checkout options and fee information where the flow supports it. Provider fees are separate from Churpay fees unless the checkout or provider configuration says otherwise.

How this affects church reporting:
- Churpay records the donation amount, Churpay fee, provider fee metadata where available, net amount, total charged, fund allocation, provider reference, and settlement/reconciliation status.
- Paystack payments are processed by Paystack and can settle according to the church subaccount or provider configuration.
- PayFast payments are processed by PayFast and can settle according to the church merchant configuration.
- Cash, manual, and statement-imported records are operational records and normally do not carry a provider processing fee.
- Churches remain responsible for accounting, tax, audit, and reconciliation review.
$body$,
    1,
    'policy-refresh-20260514'
  )
on conflict (doc_key) do update
set
  title = excluded.title,
  body = excluded.body,
  version = legal_documents.version + 1,
  updated_by = excluded.updated_by,
  updated_at = now()
where
  legal_documents.title is distinct from excluded.title
  or legal_documents.body is distinct from excluded.body;
