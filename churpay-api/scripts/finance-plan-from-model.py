#!/usr/bin/env python3
# Refresh the Finance tab's projections from the funding model (brand/documents/funding):
#   python3 brand/documents/funding/model.py   (writes out.json)
#   python3 churpay-api/scripts/finance-plan-from-model.py
# then release. Paths: S self-funded, F funded (R6m), P investor plan (R12m); rates: paying churches per rep a month.
import json, os
ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), "..", ".."))
d = json.load(open(os.path.join(ROOT, "brand/documents/funding/out.json")))
MON = {"Jan": 1, "Feb": 2, "Mar": 3, "Apr": 4, "May": 5, "Jun": 6, "Jul": 7, "Aug": 8, "Sep": 9, "Oct": 10, "Nov": 11, "Dec": 12}
def ym(lbl):
    m, y = lbl.split()
    return f"20{y}-{MON[m]:02d}"
out = {"source": "brand/documents/funding/model.py (out.json), the model behind the investor deck and business plan",
       "paths": {"S": "Self-funded", "F": "Funded · R6m raise", "P": "Investor plan · R12m raise"}, "rates": ["10", "7", "4", "2"], "plans": {}}
for rate in out["rates"]:
    for p in ["S", "F", "P"]:
        x = d[rate][p]
        out["plans"][f"{p}{rate}"] = {"low": x["low"], "lowMonth": ym(x["lowm"]) if x.get("lowm") else None,
            "firstProfit": ym(x["first_profit"]) if x.get("first_profit") else None,
            "rows": [{"month": ym(r["m"]), "reps": r["reps"], "paying": r["paying"], "churches": r["churches"],
                      "revenue": round(r["rev"]), "cost": round(r["cost"]), "cash": round(r["cash"])} for r in x["rows"]]}
json.dump(out, open(os.path.join(ROOT, "churpay-api/src/data/finance-plan.json"), "w"), separators=(",", ":"))
print("finance-plan.json written:", len(out["plans"]), "plans")
