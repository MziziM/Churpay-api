# Small builder over FigCraft's engine commands: auto-layout frames and styled text bound to the Churpay tokens.
from fx import ex

def V(name):
    return {"$var": name}

def frame(parent=None, name="Frame", layout="vertical", gap=0, pad=0, fill=None, radius=None, stroke=None,
          w=None, h=None, sh=None, sv=None, main=None, cross=None, x=None, y=None, clip=None, kind="frame", **extra):
    props = {"layout": layout} if layout else {}
    if layout:
        props.update(gap=gap, padding=pad)
    props["fill"] = V(fill) if fill else "none"
    if stroke:
        props.update(stroke=V(stroke), strokeWeight=1.5, strokeAlign="inside")
    if radius is not None:
        props["cornerRadius"] = radius if isinstance(radius, (int, float)) else 0
    if main: props["mainAlign"] = main
    if cross: props["crossAlign"] = cross
    if clip is not None: props["clip"] = clip
    props.update(extra)
    args = dict(type=kind, name=name, props=props, select=False)
    if parent is not None: args["parent"] = parent
    if w is not None: args["width"] = w
    if h is not None: args["height"] = h
    if x is not None: args["x"] = x
    if y is not None: args["y"] = y
    nid = ex("node.create", **args)["id"]
    if isinstance(radius, str):
        ex("variable.bind", ids=[nid], field="cornerRadius", variable=radius)
    sizing = {}
    if sh: sizing["sizingH"] = sh
    if sv: sizing["sizingV"] = sv
    if sizing:
        ex("node.set", ids=[nid], **sizing)
    return nid

def text(parent, content, style, color="Text/Ink", sh=None, align=None, name=None):
    nid = ex("node.create", type="text", parent=parent, text=content, name=name or content[:40],
             props={"fill": V(color)}, select=False)["id"]
    ex("style.apply", ids=[nid], style=style)
    s = {}
    if sh: s["sizingH"] = sh
    if align: s["textAlign"] = align
    if s: ex("node.set", ids=[nid], **s)
    return nid

def setp(nid, **props):
    ex("node.set", ids=[nid] if not isinstance(nid, list) else nid, **props)

def component(nid):
    r = ex("component.create", ids=[nid])
    return r

def prop(comp, name, layer, kind="text", default=None):
    a = dict(id=comp, name=name, type=kind, layer=layer)
    if default is not None: a["default"] = default
    return ex("component.addProperty", **a)
