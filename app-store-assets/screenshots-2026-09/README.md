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

Then **iPad 13" Display**, from `app-store-ipad-13/`:

| # | File | Says |
|---|------|------|
| 1 | `app-store-ipad-13/1-give.png` | Give in seconds. |
| 2 | `app-store-ipad-13/2-history.png` | Every gift gets a receipt. |
| 3 | `app-store-ipad-13/3-church-life.png` | Church life in one place. |
| 4 | `app-store-ipad-13/4-projects.png` | See what the giving builds. |

**If App Store Connect rejects a size, you are in the wrong slot.** Its box tells you what it wants, and each
size lives in its own folder here:

| The slot ASC shows | Folder | Pixels |
|---|---|---|
| iPhone 6.9" Display | `app-store-iphone-6.9/` | 1320 x 2868 |
| iPhone 6.5" Display | `app-store-iphone-6.5/` | 1242 x 2688 |
| iPad 13" Display | `app-store-ipad-13/` | 2064 x 2752 |
| iPad 12.9" Display | `app-store-ipad-12.9/` | 2048 x 2732 |

Same five (iPhone) or four (iPad) slides in each, same order. All RGB with no alpha channel, which Apple requires.

13" is the iPad size Apple asks for on a current listing. These show the two-column tablet layout the app got on
2026-09-21; before that the iPad ran a phone column centred on a half-empty screen.

**Google Play Console** → Store listing → Phone screenshots: the five files in
`google-play-phone/` (same order). Feature graphic: `google-play-feature-graphic-1024x500.png`.
The app icon is unchanged (`app-store-assets/churpay-app-icon-1024.png`).

## How they were made

Raw captures come from simulators running the local test API: `raw/` from an iPhone 17 Pro and
`raw-ipad/` from an iPad Pro 13-inch (M5), both with a clean status bar:

```
xcrun simctl status_bar <udid> override --time 9:41 --batteryState charged --batteryLevel 100 --cellularBars 4 --wifiBars 3
xcrun simctl io <udid> screenshot raw/02-give.png
```

Touch injection stopped working on the iPad simulator partway through, so the three screens behind
tabs were captured by temporarily pointing the first tab at each screen's component and reloading —
the tab bar still reads correctly because each screen passes its own `activeTab`. The dev LogBox
banner was silenced for the captures with a temporary `LogBox.ignoreAllLogs(true)`. Both changes
were reverted; only the captures were kept.

The frames are drawn by `app-store-assets/make-store-screenshots.py`: backgrounds are the real
brand colours from `brand/brand.js` (cream, teal, pale, sky, ink) and the type is Figtree, the
product typeface. Every slide puts the phone at the same height so the set reads as one carousel.

## The data in them is not real

Grace Family Church and Sipho Dlamini are the seeded test church and member in the local
`churpay_test` database. The giving history (R5 900 this year) and the project totals were written
there for these screenshots. No production data and no real member appears in any of them.
