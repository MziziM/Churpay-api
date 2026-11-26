# Screens page: six 360x640 card-machine screens assembled from the components, plus prototype links.
import json
from fx import ex
from lib import frame, text, setp, V

C = json.load(open("comp_ids.json"))
ex("page.select", id=1)

def inst(comp, parent, name=None, fill_w=False, **props):
    i = ex("instance.create", component=C[comp], parent=parent)["id"]
    if props: ex("instance.setProperties", ids=[i], properties=props)
    if name: setp(i, name=name)
    if fill_w: setp(i, sizingH="fill")
    return i

def button(parent, label, kind="Teal", size="L", fill_w=True, name=None):
    return inst("Button", parent, name or label, fill_w, Kind=kind, Size=size, Label=label)

def wrap(nid): setp(nid, sizingH="fill", textAutoResize="height")
def spacer(parent): return frame(parent, "Spacer", layout="vertical", sh="fill", sv="fill")
def caps(parent, s): return text(parent, s, "Label/Caps", "Text/Faint")

def screen(i, name, bg):
    f = frame(name=name, layout="vertical", fill=bg, w=360, h=640, x=i * 420, y=0, clip=True)
    setp(f, sizingV="fixed", height=640)
    inst("Status bar", f, fill_w=True)
    return f

def body(parent, pad, gap, bg=None, cross=None):
    return frame(parent, "Body", layout="vertical", gap=gap, pad=pad, fill=bg, sh="fill", sv="fill", cross=cross)

def field(parent, title, sub, change=False):
    r = frame(parent, "Field", layout="horizontal", gap=12, pad=[12, 14, 12, 16], fill="Surface/Card", stroke="Border/Line",
              radius="Radius/md", sh="fill", sv="hug", cross="center")
    col = frame(r, "Text", layout="vertical", gap=2, sh="fill", sv="hug")
    text(col, title, "Title/M"); text(col, sub, "Body/S", "Text/Muted")
    if change: button(r, "Change", "Chip", "S", fill_w=False)
    return r

S = {}
# 1 Start ------------------------------------------------------------------
s = screen(0, "1 Start", "Surface/Card"); S["start"] = s
b = body(s, [28, 20, 24, 20], 14)
w = text(b, "churpay", "Heading/L", "Text/Ink", sh="fill", align="center"); setp(w, fontStyle="ExtraBold", fontSize=28)
card = frame(b, "Church", layout="vertical", gap=6, pad=[24, 20, 24, 20], fill="Surface/Cream", radius="Radius/lg", sh="fill", sv="hug", cross="center")
badge = inst("Church badge", card); setp(badge, width=60, height=60)
text(card, "Grace Chapel Soweto", "Heading/M")
text(card, "This machine is linked to your church", "Body/S", "Text/Muted")
caps(b, "Service"); field(b, "Sunday 09:00", "Main hall · today", change=True)
caps(b, "Usher"); field(b, "Thabo Nkosi", "Signed in with usher PIN")
spacer(b)
S["start_btn"] = button(b, "Start taking gifts", "Teal")

# 2 Amount -----------------------------------------------------------------
s = screen(1, "2 Amount and fund", "Surface/Page"); S["amount"] = s
inst("Header", s, fill_w=True, Title="Sunday 09:00", Subtitle="Thabo · 12 gifts so far")
b = body(s, [14, 20, 20, 20], 10)
lr = frame(b, "Label row", layout="horizontal", sh="fill", sv="hug", main="spaceBetween", cross="center")
caps(lr, "Who is giving?")
S["close_link"] = button(lr, "Close service", "Chip", "S", fill_w=False)
S["giver"] = inst("Member row", b, "Giver", True, Name="Sipho Mokoena", Detail="082 ••• 4471 · member")
amt = text(b, "R 500,00", "Display/Amount", "Text/Ink", sh="fill", align="center")
caps(b, "Fund")
chips = frame(b, "Funds", layout="horizontal", gap=6, sh="fill", sv="hug")
for i, f in enumerate(["Tithe", "Offering", "Building", "Missions"]):
    c = ex("instance.create", component=C["Chip"], parent=chips)["id"]
    ex("instance.setProperties", ids=[c], properties={"State": "On" if i == 0 else "Off", "Label": f})
pad = frame(b, "Keypad", layout="vertical", gap=8, sh="fill", sv="hug")
for row in [["1", "2", "3"], ["4", "5", "6"], ["7", "8", "9"], [",", "0", "⌫"]]:
    r = frame(pad, "Row", layout="horizontal", gap=8, sh="fill", sv="hug")
    for k in row: inst("Key", r, f"Key {k}", True, Digit=k)
spacer(b)
S["take"] = button(b, "Take R 500,00", "Dark")

# 3 Who is giving ----------------------------------------------------------
s = screen(2, "3 Who is giving", "Surface/Page"); S["find"] = s
inst("Header", s, fill_w=True, Title="Who is giving?", Subtitle="Search by phone or name")
b = body(s, [16, 20, 20, 20], 10)
sf = frame(b, "Search", layout="horizontal", gap=10, pad=[0, 18, 0, 18], fill="Surface/Card", radius="Radius/pill", h=48, sh="fill", cross="center")
setp(sf, stroke=V("Brand/Teal"), strokeWeight=2, strokeAlign="inside", sizingV="fixed", height=48)
ic = ex("node.create", type="vector", parent=sf, name="Search icon", path="M7 1a6 6 0 1 1 0 12A6 6 0 0 1 7 1z M11.5 11.5L16 16", props={"fill": "none", "stroke": V("Text/Muted"), "strokeWeight": 2, "strokeCap": "round"}, select=False)
text(sf, "082 44", "Title/M")
caret = frame(sf, "Caret", layout=None, fill="Brand/Teal", w=2, h=20)
rows = []
for n, d in [("Sipho Mokoena", "082 ••• 4471 · Mokoena family"), ("Lerato Mokoena", "082 ••• 4471 · Mokoena family"), ("Nomsa Dlamini", "082 ••• 4409 · Youth")]:
    rid = inst("Member row", b, n, True, Name=n, Detail=d, **{"Show change": False})
    rows.append(rid)
for rid, ini in zip(rows, ["SM", "LM", "ND"]):
    av = ex("node.find", root=rid, name="Avatar")["ids"][0]
    ex("instance.setProperties", ids=[av], properties={"Initials": ini})
S["pick"] = rows[0]
caps(b, "No name?")
nn = frame(b, "No name", layout="vertical", gap=4, pad=16, fill="Surface/Cream", radius="Radius/lg", sh="fill", sv="hug")
text(nn, "Visitor or prefers not to say", "Title/M")
t = text(nn, "Gift counts for the church. No receipt.", "Body/S", "Text/Muted"); wrap(t)
br = frame(nn, "Buttons", layout="horizontal", gap=8, sh="fill", sv="hug", paddingTop=8)
S["anon"] = button(br, "Give without a name", "Outline", "S", fill_w=False)
button(br, "Add a visitor", "Outline", "S", fill_w=False)
spacer(b)
t = text(b, "Phone numbers stay hidden: last 4 digits only", "Body/S", "Text/Faint", sh="fill", align="center")

# 4 Tap card ---------------------------------------------------------------
s = screen(3, "4 Tap the card", "Surface/Dark"); S["tap"] = s
b = body(s, [40, 24, 32, 24], 6, cross="center")
text(b, "Sipho Mokoena · Tithe", "Body/M", "Text/On dark muted")
text(b, "R 500,00", "Display/Amount L", "Text/On dark")
spacer(b)
o1 = frame(b, "Contactless", layout="horizontal", fill="Brand/Teal", radius="Radius/pill", w=184, h=184, main="center", cross="center", opacity=1)
setp(o1, fills=[{"type": "solid", "color": "#09A895", "opacity": 0.14}])
o2 = frame(o1, "Ring", layout="horizontal", radius="Radius/pill", w=128, h=128, main="center", cross="center")
setp(o2, fills=[{"type": "solid", "color": "#09A895", "opacity": 0.3}])
o3 = frame(o2, "Pad", layout="horizontal", fill="Brand/Teal", radius="Radius/pill", w=80, h=80, main="center", cross="center")
ex("node.create", type="vector", parent=o3, name="Contactless icon",
   path="M4 6a10 10 0 0 1 0 16 M11 2a16 16 0 0 1 0 24 M18 -2a22 22 0 0 1 0 32",
   props={"fill": "none", "stroke": V("Text/On dark"), "strokeWeight": 3.5, "strokeCap": "round"}, select=False)
spacer(b)
text(b, "Tap, insert or swipe", "Heading/M", "Text/On dark")
text(b, "Visa · Mastercard · Apple Pay · Google Pay", "Body/S", "Text/On dark muted")
gap = frame(b, "Gap", layout=None, w=10, h=24)
cancel = frame(b, "Cancel", layout="horizontal", pad=[0, 32, 0, 32], radius="Radius/pill", h=48, main="center", cross="center")
setp(cancel, stroke=V("Text/On dark"), strokeWeight=1.5, strokeAlign="inside", sizingH="hug", sizingV="fixed", height=48)
text(cancel, "Cancel", "Button/L", "Text/On dark"); S["cancel"] = cancel

# 5 Thank you --------------------------------------------------------------
s = screen(4, "5 Thank you", "Surface/Card"); S["done"] = s
b = body(s, [36, 20, 16, 20], 8, cross="center")
ck = frame(b, "Done", layout="horizontal", fill="Brand/Teal", radius="Radius/pill", w=92, h=92, main="center", cross="center")
ex("node.create", type="vector", parent=ck, name="Check", path="M0 14L13 27L40 0",
   props={"fill": "none", "stroke": V("Text/On dark"), "strokeWeight": 7, "strokeCap": "round", "strokeJoin": "round"}, select=False)
frame(b, "Gap", layout=None, w=10, h=8)
text(b, "Thank you, Sipho", "Heading/L")
text(b, "R 500,00 to Tithe", "Body/M", "Text/Muted")
dt = frame(b, "Details", layout="vertical", pad=[6, 18, 6, 18], fill="Surface/Page", radius="Radius/lg", sh="fill", sv="hug", paddingTop=6)
for l, v in [("Card", "Visa •• 2290"), ("Reference", "CP-7Q4K-0912"), ("Receipt", "Sent on WhatsApp + app"), ("18A", "Counts on the year's certificate")]:
    inst("Detail row", dt, l, True, Label=l, Value=v)
spacer(b)
br = frame(b, "Buttons", layout="horizontal", gap=12, sh="fill", sv="hug")
button(br, "Print slip", "Outline")
S["next"] = button(br, "Next gift", "Teal")
text(b, "Next gift starts in 8 s", "Body/S", "Text/Faint")

# 6 Close ------------------------------------------------------------------
s = screen(5, "6 Close the service", "Surface/Page"); S["close"] = s
inst("Header", s, fill_w=True, Title="Close the 09:00 service", Subtitle="Thabo · this machine only")
b = body(s, [16, 20, 20, 20], 12)
tot = frame(b, "Total", layout="vertical", gap=4, pad=20, fill="Surface/Dark", radius="Radius/lg", sh="fill", sv="hug")
t = text(tot, "Card gifts", "Label/Caps", "Text/On dark muted")
t = text(tot, "R 18 450,00", "Display/Amount", "Text/On dark"); setp(t, fontSize=32)
text(tot, "47 gifts · 12 without a name", "Body/S", "Text/On dark muted")
caps(b, "By fund")
for n, a, wbar in [("Tithe", "R 11 200,00", 0.61), ("Offering", "R 5 350,00", 0.29), ("Building", "R 1 900,00", 0.10)]:
    fi = inst("Fund total", b, n, True, Fund=n, Amount=a)
    bar = ex("node.find", root=fi, name="Bar")["ids"][0]
    setp(bar, width=round(320 * wbar))
note = frame(b, "Bank note", layout="vertical", gap=4, pad=16, fill="Surface/Cream", radius="Radius/lg", sh="fill", sv="hug")
t = text(note, "Money lands in Grace Chapel's bank in 1–2 days", "Title/M"); wrap(t); setp(t, fontSize=13)
t = text(note, "Churpay matches it in Giving › Card machine when it arrives.", "Body/S", "Text/Muted"); wrap(t)
spacer(b)
button(b, "Close and print summary", "Dark")

json.dump(S, open("screen_ids.json", "w"))
print(S)
