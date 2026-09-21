# Store screenshots — September 2026

New listing screenshots for the member app, made from the app as it stands on 2026-09-21.
Regenerate any time with `python3 app-store-assets/make-store-screenshots.py`.

## What to upload

**App Store Connect** → your app → the iOS version → Previews and Screenshots →
**iPhone 6.9" Display**, in this order:

| # | File | Says |
|---|------|------|
| 1 | `app-store-iphone-6.9/1-give.png` | Give in seconds. |
| 2 | `app-store-iphone-6.9/2-history.png` | Every gift gets a receipt. |
| 3 | `app-store-iphone-6.9/3-confirm.png` | Your church gets the whole gift. |
| 4 | `app-store-iphone-6.9/4-church-life.png` | Church life in one place. |
| 5 | `app-store-iphone-6.9/5-welcome.png` | No account? Still give. |

6.9" is the only iPhone size Apple asks for now; it scales the set down for smaller phones.
**iPad is not covered here.** The app ships with `supportsTablet: true`, so the listing also
carries iPad 13" screenshots. The old ones stay until they are replaced.

**Google Play Console** → Store listing → Phone screenshots: the five files in
`google-play-phone/` (same order). Feature graphic: `google-play-feature-graphic-1024x500.png`.
The app icon is unchanged (`app-store-assets/churpay-app-icon-1024.png`).

## How they were made

Raw captures in `raw/` come from the iPhone 17 Pro simulator running the local test API, with a
clean status bar:

```
xcrun simctl status_bar <udid> override --time 9:41 --batteryState charged --batteryLevel 100 --cellularBars 4 --wifiBars 3
xcrun simctl io <udid> screenshot raw/02-give.png
```

The frames are drawn by `app-store-assets/make-store-screenshots.py`: backgrounds are the real
brand colours from `brand/brand.js` (cream, teal, pale, sky, ink) and the type is Figtree, the
product typeface. Every slide puts the phone at the same height so the set reads as one carousel.

## The data in them is not real

Grace Family Church and Sipho Dlamini are the seeded test church and member in the local
`churpay_test` database. The giving history (R5 900 this year) and the project totals were written
there for these screenshots. No production data and no real member appears in any of them.
