# Languages

`en.json`, `zu.json` (isiZulu) and `st.json` (Sesotho) hold the app's strings.

`t(key)` resolves to `TABLES[lang][key] || en[key] || key`. **A key that is missing everywhere silently
renders as the key itself** — which is English. That is the trap: the three tables can be perfectly in
step with each other and still leave the app English, because the code asks for keys none of them has.

`UNTRANSLATED.txt` is the list of strings the app asks for that no table answers, captured on 2026-09-22
when it stood at 152. It is a **ratchet, not a target**: `npm test` fails if the list grows, so new English
can't creep in, and shrinks as strings are translated — remove a line once all three tables carry it.

    node scripts/i18n-scan.mjs        # what the app asks for, and what is missing

Two things worth knowing before translating:

- These are family, money and church words. `Umlingani` / `Molekane` for "Spouse" was chosen as the
  neutral, non-gendered option. **A native speaker should check the wording**, not just its presence.
- Don't add a key under a new name when one already exists. `login.welcome` carried a good isiZulu
  greeting for months while the screen asked for `"Welcome back to your church."` and got English — two
  copies of one greeting, one translated and orphaned, one live and bare.
