# Components page: Chip, Key, Avatar, Church badge, Status bar, Header, Member row, Detail row, Fund total.
import json
from fx import ex
from lib import frame, text, component, prop, setp

C = {"Button": 31}
Y = 200

def hug(n): setp(n, sizingH="hug", sizingV="hug")

# Chip: State=On/Off
chips = []
for i, (state, bg, fg) in enumerate([("On", "Brand/Teal", "Text/On dark"), ("Off", "Surface/Chip", "Text/Ink")]):
    f = frame(name=f"State={state}", layout="horizontal", pad=[0, 14, 0, 14], fill=bg, radius="Radius/pill", h=32,
              main="center", cross="center", x=i * 140, y=Y)
    setp(f, sizingH="hug", sizingV="fixed", height=32)
    t = text(f, "Tithe", "Button/S", fg, name="Label")
    component(f); chips.append((f, t))
C["Chip"] = ex("component.combineVariants", ids=[f for f, _ in chips])["id"]
setp(C["Chip"], name="Fund chip")
ex("component.addProperty", id=C["Chip"], name="Label", type="text", default="Tithe", layer=chips[0][1])
ex("component.bindProperty", layer=chips[1][1], property="Label", field="characters")

# Key
k = frame(name="Key", layout="horizontal", fill="Surface/Card", stroke="Border/Line", radius="Radius/md", w=104, h=44,
          main="center", cross="center", x=320, y=Y)
kt = text(k, "1", "Key", "Text/Ink", name="Digit")
component(k); prop(k, "Digit", kt, default="1"); C["Key"] = k

# Avatar (member initials) and Church badge
a = frame(name="Avatar", layout="horizontal", fill="Surface/Cream", radius="Radius/pill", w=34, h=34, main="center", cross="center", x=460, y=Y)
at = text(a, "SM", "Button/S", "Brand/Coral", name="Initials")
component(a); prop(a, "Initials", at, default="SM"); C["Avatar"] = a
b = frame(name="Church badge", layout="horizontal", fill="Brand/Teal", radius="Radius/pill", w=30, h=30, main="center", cross="center", x=520, y=Y)
bt = text(b, "GC", "Button/S", "Text/On dark", name="Initials")
component(b); prop(b, "Initials", bt, default="GC"); C["Church badge"] = b

# Status bar
s = frame(name="Status bar", layout="horizontal", pad=[0, 12, 0, 12], fill="Device/Bezel", w=360, h=22, main="spaceBetween", cross="center", x=0, y=Y + 80)
text(s, "09:41", "Body/S", "Text/On dark", name="Time")
text(s, "4G  86%", "Body/S", "Text/On dark", name="Signal")
component(s); C["Status bar"] = s

# Header: church badge + title/subtitle
h = frame(name="Header", layout="horizontal", gap=12, pad=[12, 16, 12, 16], fill="Surface/Card", w=360, cross="center", x=0, y=Y + 130,
          strokeSides=[0, 0, 1, 0])
setp(h, stroke={"$var": "Border/Line"}, strokeWeight=1, strokeAlign="inside", sizingV="hug")
ex("instance.create", component=C["Church badge"], parent=h)
col = frame(h, "Text", layout="vertical", gap=2, sh="fill", sv="hug")
ht = text(col, "Sunday 09:00", "Title/M", "Text/Ink", name="Title")
hs = text(col, "Thabo · 12 gifts so far", "Body/S", "Text/Muted", name="Subtitle")
component(h); prop(h, "Title", ht, default="Sunday 09:00"); prop(h, "Subtitle", hs, default="Thabo · 12 gifts so far"); C["Header"] = h

# Member row: avatar + name/detail + optional Change chip
m = frame(name="Member row", layout="horizontal", gap=12, pad=[12, 14, 12, 14], fill="Surface/Card", stroke="Border/Line",
          radius="Radius/md", w=320, cross="center", x=400, y=Y + 130)
setp(m, sizingV="hug")
ex("instance.create", component=C["Avatar"], parent=m)
mc = frame(m, "Text", layout="vertical", gap=2, sh="fill", sv="hug")
mn = text(mc, "Sipho Mokoena", "Title/M", "Text/Ink", name="Name")
md = text(mc, "082 ••• 4471 · Mokoena family", "Body/S", "Text/Muted", name="Detail")
ch = ex("instance.create", component=C["Button"], parent=m)["id"]
ex("instance.setProperties", ids=[ch], properties={"Kind": "Chip", "Size": "S", "Label": "Change"})
setp(ch, name="Change")
component(m); prop(m, "Name", mn, default="Sipho Mokoena"); prop(m, "Detail", md, default="082 ••• 4471 · Mokoena family")
prop(m, "Show change", ch, kind="boolean", default=True); C["Member row"] = m

# Detail row: label left, value right
d = frame(name="Detail row", layout="horizontal", pad=[10, 0, 10, 0], w=284, main="spaceBetween", cross="center", x=760, y=Y + 130)
setp(d, sizingV="hug")
dl = text(d, "Card", "Body/M", "Text/Muted", name="Label")
dv = text(d, "Visa •• 2290", "Title/M", "Text/Ink", name="Value")
setp(dv, fontSize=13)
component(d); prop(d, "Label", dl, default="Card"); prop(d, "Value", dv, default="Visa •• 2290"); C["Detail row"] = d

# Fund total: name + amount, progress bar
ft = frame(name="Fund total", layout="vertical", gap=8, w=312, x=1080, y=Y + 130)
setp(ft, sizingV="hug")
top = frame(ft, "Top", layout="horizontal", main="spaceBetween", cross="center", sh="fill", sv="hug")
fn = text(top, "Tithe", "Body/M", "Text/Ink", name="Fund")
fa = text(top, "R 11 200,00", "Title/M", "Text/Ink", name="Amount")
setp(fa, fontSize=14)
track = frame(ft, "Track", layout="horizontal", fill="Surface/Chip", radius=3, h=6, sh="fill")
setp(track, sizingV="fixed", height=6)
bar = frame(track, "Bar", layout=None, fill="Brand/Teal", radius=3, w=190, h=6)
component(ft); prop(ft, "Fund", fn, default="Tithe"); prop(ft, "Amount", fa, default="R 11 200,00"); C["Fund total"] = ft

json.dump(C, open("comp_ids.json", "w"))
print(C)
