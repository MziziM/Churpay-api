# Churpay competitive benchmark — Africa church SaaS (June 2026)

Deep-research synthesis (5 angles, 25 sources, 23/25 claims confirmed by 3-vote adversarial verification). Primary market: South Africa; growth lens: Nigeria, Kenya, Ghana.

## Verdict
Churpay = **feature-rich but rail-poor**. Equals/beats African incumbents on breadth; clearly behind on payment rails, offline reach, refunds, and pricing fit.

### Meets / exceeds the standard
- All-in-one ChMS + giving (broader than Asoriba / ChurchPad / ChurchPlus).
- SA compliance depth: Section 18A, FICA/KYB, EMP201 payroll.
- WhatsApp + SMS + email broadcasts (multi-channel comms is table-stakes — met).
- Cash giving + reconciliation, multi-campus, children check-in w/ pickup verification.

### Clearly lacking
- **No mobile money / M-PESA** — Paystack KE: M-PESA 1.5% vs cards 2.9%; dominant rail in East Africa. Blocks Kenya.
- **No USSD / feature-phone giving or check-in** — Asoriba ships USSD + NFC check-in.
- **Payment-rail breadth** — Paystack-cards-only; Ozow/Peach stubbed; no PayShap; EFT not optimized. (ZA: cards 2.9%+R1, EFT 2%, PayShap limit R50k since Oct 2024.)
- **Refunds not implemented** — table-stakes.
- **No freemium / low tier** — rivals free <50 members, ChurchPlus NGN3k–15k/mo (~$2–11) subscription (not transaction).
- **No voice broadcast** (ChurchPlus has it); **no front-end/mobile tests** (trust/reliability).
- **18A without IT3(d)** — mandatory SARS third-party donor-data submission (bi-annual 31 Oct, annual 31 May) not yet automated.

## Competitor pricing anchor
| Player | Markets | Pricing model |
|---|---|---|
| Tithe.ly | Global | $0 giving + 2.9%+$0.30 card / 1% ACH; ChMS $72–$119/mo |
| ChurchPlus | Nigeria | Free <50; NGN3k–15k/mo (~$2–11), **subscription** not transaction |
| Asoriba | GH/NG/SA/KE | Freemium, free under 50 members |
| ChurchPad | Multi (3,000+ claimed) | Membership-size tiers, 20% annual discount |
| Paystack | ZA / KE | ZA card 2.9%+R1, EFT 2% · KE M-PESA 1.5% |

## Prioritized fix list
**South Africa first**
1. Implement **refunds** (payments hygiene). 
2. Add **EFT + PayShap** rails (cheaper than cards; capture mid-value gifts).
3. Automate **IT3(d)** donor-data capture + SARS submission/export (compliance moat).
4. Introduce a **freemium / low entry tier** matching African willingness-to-pay.
5. Ship **front-end/mobile automated tests** + visible trust/security signals.

**Pan-African next**
6. **M-PESA / mobile-money** giving (Kenya/East Africa).
7. **USSD** giving + check-in (feature-phone reach).
8. **NDPA (Nigeria) / POPIA (SA) / Kenya DPA** — explicit consent, child-data (<18), 72-hr breach, DPO baked into multi-country rollout.

## Compliance notes
- **SARS 18A → IT3(d)**: required fields per donor — name, ID/reg, tax ref, contact, amount, date, nature, unique certificate number. eFiling for ≤50 certs; >50 needs third-party data-provider registration (HTTPS gateway). Null declarations required even with no receipts.
- **Nigeria NDPA 2023**: religion = sensitive data (heightened care); no implied consent / pre-ticked boxes; parental consent <18; 72-hr breach to NDPC; DPO if "major importance."

## Evidence gaps / open questions
- **No SA-native church-giving competitor was confirmed** — primary-market gap. Either the niche is open (opportunity) or rivals have thin web presence. Needs targeted follow-up.
- Traction numbers (Asoriba 1,100 churches is 2017; ChurchPad 3,000+; ChurchPlus "best in Nigeria") are vendor self-reported, not audited.
- POPIA & Kenya DPA referenced by analogy to NDPA, not independently researched.
- Real-world (vs list) pricing and freemium→paid conversion for rivals unknown.

## Key sources
Tithe.ly pricing · Asoriba.com · ChurchPlus & ChurchPad pricing · Paystack ZA/KE fees (support.paystack.com/articles/2130306) · SARS 18A/IT3(d) · FPF NDPA explainer · DataReportal/Statista (WhatsApp usage) · TechCentral (PayShap R50k).
