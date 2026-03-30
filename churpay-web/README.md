# Churpay Public Website (`churpay-web`)

## Local run

```bash
cd /Users/mzizimzwakhe/Documents/Churpay-demo/churpay-web
npm ci
npm run dev
```

## Build

```bash
npm run build
npm run preview
```

## Environment variables

```bash
VITE_API_BASE_URL=https://api.churpay.com
VITE_IOS_APP_LINK=https://apps.apple.com/app/idYOUR_APP_ID
VITE_ANDROID_APP_LINK=https://play.google.com/store/apps/details?id=com.churgroup.churpaydemo
VITE_APP_LINK=
```

## Notes
- Contact form posts to `POST /api/public/contact` on API.
- Status page checks `GET /health` on API base.
- `VITE_IOS_APP_LINK` and `VITE_ANDROID_APP_LINK` control the App Store and Google Play buttons across the marketing site.
- `VITE_APP_LINK` is a legacy fallback only. If all app-link vars are blank, store buttons render disabled.
