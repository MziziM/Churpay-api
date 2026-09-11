# Churpay illustration set · brief

Source reference: `brand/illustrations/churpay-illustrations.svg` (authored in teal source roles).
Palettes: `brand/illustration-palettes.json`. Default is Soweto sunset. Churches may pick another palette in Admin › Branding; interface colours never change.

## Style
- Flat vector, no gradients, no drop shadows, no outlines. Rounded geometry, two to three tones per object.
- Reference language: the flat street scene and characters in the Zevoa super-app case study. Not the 3D-rendered tiles.
- Every colour in the artwork is one of eleven roles plus three skin tones. Never a raw hex. One brand cameo per scene (the shop sign) stays Churpay teal.
- Characters have a face, posed limbs and one prop each. Skin tones vary across a scene. Hair is the ink role.

## Deliverables
| Item | Symbol id | Use |
|---|---|---|
| Street scene, Soweto | `il-hero` | sign-in hero, home |
| Sunday scene, church with people | `il-sunday` | Church Life today card, project gallery fallback |
| Camper with tent | `il-camper` | promo banner |
| Builder with roof frame | `il-builder` | promo banner |
| Usher with tablet | `il-usher` | join code, digest, empty states |
| Hands holding heart | `il-give` | give confirm hero, prayer |
| Coin stack | `ob-coins` | tithe, giving history |
| Gift box | `ob-gift` | offering |
| Church | `ob-church` | building fund, church results, services |
| Globe | `ob-globe` | missions, find church |
| Calendar | `ob-calendar` (`ob-cal`) | events, notifications |
| People | `ob-people` | groups, family, children |
| Phone with QR | `ob-qr` | check-in, scan, security |
| Four tiles | `ob-more` | more, my children |
| Tent | `ob-tent` | youth camp |
| Roof frame | `ob-roof` | building project |
| T-shirt | `ob-shirt` | shop, volunteer |
| Bowl of food | `ob-bowl` | feeding scheme |
| Certificate | `ob-cert` | 18A, receipts, suggested tithe |

Still to draw: Scan camera frame corners, empty-state figures for Give, Church Life, Projects and Notifications, a Pending clock, a Success tick.

## Sizes
- Tiles: 64×60 artboard, rendered 44 to 58 px.
- Products: 80×76, rendered 56 to 80 px.
- Characters: 150×104 or 160×150, rendered up to 200 px.
- Scenes: 392×190 and 392×150, full width, `preserveAspectRatio="xMidYMax slice"`.

## Packaging
1. `@churpay/illustrations` React Native package built on `react-native-svg`. Each symbol exports a component that takes `palette` (light or dark role map) and `size`. Colours resolve from roles at render time so a church palette swaps without new assets.
2. Same symbols as an SVG sprite for the hosted giving page and admin, with palettes applied by CSS custom properties per role.
3. Dark mode is the `dark` array per palette in the JSON, never a colour inversion.

## Acceptance
- Renders correctly in all four palettes and both modes with no colour outside the role set except skin and the cameo.
- Legible at 44 px for tiles; a member should name the object without the label.
- Files under 6 KB per object, 30 KB per scene.
