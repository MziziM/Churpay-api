from fx import ex
TEXT = {
  "Display/Amount": ("Bold", 40, "-2%"), "Display/Amount L": ("Bold", 46, "-2%"),
  "Heading/L": ("Bold", 24, "0%"), "Heading/M": ("Bold", 19, "0%"), "Title/M": ("Bold", 15, "0%"),
  "Body/M": ("Medium", 14, "0%"), "Body/S": ("Medium", 12, "0%"),
  "Label/Caps": ("Bold", 11, "10%"), "Button/L": ("SemiBold", 16, "0%"), "Button/S": ("SemiBold", 13, "0%"),
  "Key": ("SemiBold", 20, "0%"),
}
if __name__ == "__main__":
    for name, (st, size, ls) in TEXT.items():
        t = ex("text.create", text=name, x=0, y=-600, props={"fontFamily": "Figtree", "fontStyle": st, "fontSize": size, "letterSpacing": ls,
                                                            **({"textCase": "upper"} if name == "Label/Caps" else {})})
        s = ex("style.create", type="text", name=name, **{"from": str(t["id"])}) if False else ex("style.create", type="text", name=name, **{"from": t["id"]})
        ex("edit.delete", ids=[t["id"]])
    print(ex("style.list", type="text"))
