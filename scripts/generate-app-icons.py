#!/usr/bin/env python3
"""Regenerate the native launcher icons and splash logos from the brand mark.

The native android/ and ios/ folders are committed and built as-is, so app.json's icon and splash settings
never reach a store build. This script writes the resources directly:
  - Android adaptive icon foreground with the mark sized for the 66dp safe zone (a circle mask must not clip it)
  - Android legacy round/square icons, and the splash logo at every density
  - iOS splash background colours (light and dark)
Source of truth for the mark: assets/generated/adaptive-icon-foreground-1024.png (mark on transparency).
Run: python3 scripts/generate-app-icons.py
"""
import json, os
from PIL import Image, ImageDraw

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
SRC = os.path.join(ROOT, "assets/generated/adaptive-icon-foreground-1024.png")
RES = os.path.join(ROOT, "android/app/src/main/res")
DENSITIES = {"mdpi": 1, "hdpi": 1.5, "xhdpi": 2, "xxhdpi": 3, "xxxhdpi": 4}
SAFE_ZONE_SHARE = 0.44  # mark bounding box as a share of the 108dp canvas: inside the 66dp safe-zone circle
LIGHT_BG, DARK_BG = "#FBF0E6", "#2A2320"


def mark_only():
    im = Image.open(SRC).convert("RGBA")
    bbox = im.split()[3].point(lambda a: 255 if a > 8 else 0).getbbox()
    return im.crop(bbox)


def mark_fitted(canvas, share, mark):
    """The mark centred on a transparent canvas, its longer side = share * canvas."""
    scale = share * canvas / max(mark.size)
    m = mark.resize((max(1, round(mark.width * scale)), max(1, round(mark.height * scale))), Image.LANCZOS)
    out = Image.new("RGBA", (canvas, canvas), (0, 0, 0, 0))
    out.paste(m, ((canvas - m.width) // 2, (canvas - m.height) // 2), m)
    return out


def with_background(fg, colour, rounded=None, circle=False):
    bg = Image.new("RGBA", fg.size, colour)
    mask = Image.new("L", fg.size, 0)
    d = ImageDraw.Draw(mask)
    if circle:
        d.ellipse((0, 0, fg.width - 1, fg.height - 1), fill=255)
    elif rounded:
        d.rounded_rectangle((0, 0, fg.width - 1, fg.height - 1), radius=rounded, fill=255)
    else:
        d.rectangle((0, 0, fg.width - 1, fg.height - 1), fill=255)
    out = Image.new("RGBA", fg.size, (0, 0, 0, 0))
    out.paste(Image.alpha_composite(bg, fg), (0, 0), mask)
    return out


def main():
    mark = mark_only()
    # 1. the 1024 foreground that app.json / prebuild would also use
    fg1024 = mark_fitted(1024, SAFE_ZONE_SHARE, mark)
    fg1024.save(SRC)
    # 2. android mipmaps
    for name, density in DENSITIES.items():
        folder = os.path.join(RES, f"mipmap-{name}")
        os.makedirs(folder, exist_ok=True)
        fg = mark_fitted(round(108 * density), SAFE_ZONE_SHARE, mark)
        fg.save(os.path.join(folder, "ic_launcher_foreground.webp"), "WEBP", lossless=True)
        # legacy icons (pre-Android 8): 48dp, mark at the same visual size as inside the adaptive mask
        legacy = round(48 * density)
        legacy_fg = mark_fitted(legacy, SAFE_ZONE_SHARE * 108 / 72, mark)
        with_background(legacy_fg, "#FFFFFF", rounded=round(legacy * 0.18)).save(os.path.join(folder, "ic_launcher.webp"), "WEBP", lossless=True)
        with_background(legacy_fg, "#FFFFFF", circle=True).save(os.path.join(folder, "ic_launcher_round.webp"), "WEBP", lossless=True)
        # splash logo: the mark at 96dp, drawn centred on the splash background colour
        dfolder = os.path.join(RES, f"drawable-{name}")
        os.makedirs(dfolder, exist_ok=True)
        logo = mark_fitted(round(96 * density), 1.0, mark)
        logo.save(os.path.join(dfolder, "splashscreen_logo.png"), "PNG")
    # 3. android colours
    colours = os.path.join(RES, "values/colors.xml")
    xml = open(colours).read()
    xml = xml.replace('<color name="splashscreen_background">#0A0A0A</color>', f'<color name="splashscreen_background">{LIGHT_BG}</color>')
    open(colours, "w").write(xml)
    night = os.path.join(RES, "values-night/colors.xml")
    open(night, "w").write(f'<resources>\n  <color name="splashscreen_background">{DARK_BG}</color>\n</resources>\n')
    # 4. iOS splash background (light + dark)
    def comp(hexcolour):
        r, g, b = (int(hexcolour[i:i + 2], 16) / 255 for i in (1, 3, 5))
        return {"alpha": "1.000", "red": f"{r:.3f}", "green": f"{g:.3f}", "blue": f"{b:.3f}"}
    colorset = os.path.join(ROOT, "ios/churpaydemo/Images.xcassets/SplashScreenBackground.colorset/Contents.json")
    json.dump({
        "colors": [
            {"color": {"color-space": "srgb", "components": comp(LIGHT_BG)}, "idiom": "universal"},
            {"appearances": [{"appearance": "luminosity", "value": "dark"}], "color": {"color-space": "srgb", "components": comp(DARK_BG)}, "idiom": "universal"},
        ],
        "info": {"author": "expo", "version": 1},
    }, open(colorset, "w"), indent=2)
    print("icons + splash resources written; mark share", SAFE_ZONE_SHARE)


if __name__ == "__main__":
    main()
