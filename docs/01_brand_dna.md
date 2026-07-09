# 01 - Brand DNA

Project: Project Oasis by ChurPay  
Document: Hardware Design Bible v1.0  
Status: Concept and MVP guidance

## Purpose

Project Oasis gives ChurPay a physical presence in the church. The hardware should make giving easier without making worship feel commercial. The device family must feel secure, respectful, modern, and unmistakably connected to ChurPay.

## Brand Principles

1. Trust before spectacle
   - The device should look secure and reliable before it looks futuristic.
   - Avoid gimmicks, excessive glow, loud animations, or toy-like shapes.

2. Familiar church moment, better record
   - oBasket should preserve the familiar offering flow.
   - The innovation is the connection to ChurPay, not a complicated user journey.

3. Calm physical design
   - Use matte black as the core hardware body.
   - Use teal as feedback, status, and brand accent.
   - Use white for readable display surfaces, instruction labels, and confirmation states.

4. Simple operator language
   - Use words like "Offering", "Tithe", "Cash counted", "Synced", "Offline", and "Ready".
   - Avoid technical language on user-facing screens.

5. Real-world church durability
   - Devices will be carried, dropped, locked away, charged in batches, and used by volunteers.
   - Design must support cleaning, rough handling, and quick troubleshooting.

## Color System

| Role | Color | Usage |
|---|---|---|
| Primary body | Matte black | Main enclosure, kiosk shell, cash box, mounting plates |
| Brand signal | Teal | LED feedback, accent line, active state, sync success, ChurPay mark |
| Surface contrast | White | Display backgrounds, QR plates, printed labels, high contrast variants |
| Secondary metal | Brushed or satin dark metal | Handle, locks, mounting hardware, internal bracketry |

Exact color values:

- Matte black: TBD after material sample approval
- Teal: ChurPay teal, target `#09A895` unless updated by brand tokens
- White: TBD, should be warm neutral white for plastic and display UI

## Materials Language

Recommended look and feel:

- Fine matte texture on plastic parts
- Soft radiused edges for hand contact
- Satin metal handle and lock hardware
- Recessed display and payment surfaces
- Teal LED line or small status points, not full decorative lighting

Avoid:

- Glossy black plastic on high-touch areas
- Chrome-heavy styling
- Aggressive gamer-style lighting
- Sharp edges near cash slots or handles
- Decorative panels that complicate cleaning

## Product Naming

| Product | Name Meaning | Tone |
|---|---|---|
| oBasket Lite | Portable smart offering basket | Simple, accessible, MVP-ready |
| oBasket Pro | Premium portable offering basket | Larger churches and stronger features |
| oStand | Self-service foyer giving kiosk | Stable, visible, public |
| oBox | Wall-mounted giving terminal | Compact, permanent, secure |
| oMini | Children's giving station | Safe, playful, parent-controlled |
| oDock | Charging and storage dock | Operational, fleet-ready |
| oCarry | Protective carry case | Transport, storage, field support |

## Industrial Design Rules

- All devices should share a matte black base with teal feedback.
- The ChurPay/oBasket mark should be visible but not oversized.
- Devices should be readable from 1 meter away in church lighting.
- Physical inputs must have obvious affordance: slot, tray, tap area, QR area, lock.
- Any cash-handling component must be physically distinct from user-facing payment controls.
- Screws should be hidden from the public side where practical, but service panels must remain accessible.

## Accessibility And Inclusion

- Touch targets should be large enough for elderly users and volunteers.
- Display contrast must be high in bright foyer light and dim sanctuary light.
- Sound feedback must be optional and low volume by default.
- LED feedback must not rely on color alone; display text should also confirm status.
- oMini must require parent or teacher controls for any real payment flow.

## Voice And UI Copy

Use:

- "Ready"
- "Tap or scan"
- "Cash accepted"
- "Synced"
- "Offline - will sync"
- "Battery low"
- "Drawer locked"
- "Tamper alert"

Avoid:

- "Transaction failed" without explanation
- "Error 402"
- "Payment stack unavailable"
- "Unreconciled exception"

## Non-Negotiables

- No fake certification claims.
- No open cash access without a lock and audit flow.
- No device should require a trained engineer to start a Sunday service session.
- Offline mode must be clear to the operator.
- Tamper events must be logged.
- Battery state must be visible.
- Cash attribution to a member must be explicit, not guessed.

