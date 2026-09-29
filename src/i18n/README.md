# Languages

`en.json`, `zu.json` (isiZulu) and `st.json` (Sesotho) hold the app's strings. As of 2026-09-22 all three
carry **531 keys and nothing reads English** — every string the app asks for is answered in every language.

`t(key)` resolves to `TABLES[lang][key] || en[key] || key`. **A key that is missing everywhere silently
renders as the key itself** — which is English. That is the trap: the three tables can be perfectly in step
with each other and still leave the app English, because the code asks for keys none of them has. That is
how roughly 40% of the app was English while the tables looked complete.

    node scripts/i18n-scan.mjs        # what the app asks for, and what is missing (expect: 0 missing)

`UNTRANSLATED.txt` is the ratchet and is **empty**. `npm test` fails the moment the app asks for a string
no table answers, so new English cannot creep in. If a string genuinely cannot be translated yet, add it
there deliberately rather than letting the test go red.

Three things worth knowing before adding strings:

- The scanner reads source text, so it **decodes escapes** before comparing: `t("Notes · optional")`
  in the source is `Notes · optional` at runtime. Compare the decoded form or every escaped string looks
  permanently missing.
- Don't add a key under a new name when one already exists. `login.welcome` carried a good isiZulu greeting
  for months while the screen asked for `"Welcome back to your church."` and got English — two copies of
  one greeting, one translated and orphaned, one live and bare.
- These are family, money and church words. Almost all of the wording came from a native speaker; where a
  choice existed the chosen term is the one in the table (Household is **Umndeni**, not Ikhaya).
- Strings Claude composes from this vocabulary go to `REVIEW-NEEDED.csv` until the founder has read them.
  Every composed string so far (15, then 34, then 4 for My groups, then 11 for the project sheet, then 2 for project pictures) was approved on 2026-09-23, so the list is
  empty; delete a row once it has been checked.

## The pastors app (2026-09-28)

`src/screens/PastorScreens.js` translates with `tr()` (imported as `t`), which reads the language in use without a
hook, so helpers and lists built at render can translate too. Every component there still calls `useI18n()` so it
redraws when the language changes. Lists built once at load (tab names, plan item kinds, follow-up kinds, expense
categories) mark their words with `tk("...")`, which returns the key unchanged and is translated where it is shown;
the scanner counts `tk("...")` like `t("...")`. Values that are stored or compared (an expense's category, a care
item's status word) stay English and are translated only on screen. Dates stay in the South African English format,
as in the member app.

## Every app screen (2026-09-28)

The member screens that had no `t()` at all (My serving, Child safety, Event household, Group), the admin app
(`AdminWorkspaceScreens.js` and the Admin* screens in `App.js`, including the check-in desk) and the rest of the
member screens in `App.js` now translate. Text that is saved or sent as a record stays English on purpose: the prayer
"URGENT •" subject, visitor "Came with…" and desk "Captured at…" notes, Connect Group apology reasons, the door
terminal payment description, and the CSS injected into the checkout page. A file with no `t()` is invisible to the
coverage scan, so check new screens with `grep -c 't("'`. `churpay-api/tests/app-translator-scope.unit.test.mjs`
fails if any `t()` reaches something other than the translator. The kiosk (`src/kiosk/ChurchLifeKioskRedesign.js`) translates too (2026-09-28): a shared tablet has no language of its own, so it shows the church's **kiosk language** (portal Admin › Access › Kiosk devices › Kiosk language, stored as `kioskLanguage` with the church options and read through `/auth/church/me`); the check-in desk sets it when a kiosk device opens.
