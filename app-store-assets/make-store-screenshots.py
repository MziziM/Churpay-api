#!/usr/bin/env python3
"""Builds the App Store and Google Play screenshots from raw simulator captures.

Raw captures live in screenshots-2026-09/raw/ (iPhone 17 Pro, 1206x2622, clean status bar:
  xcrun simctl status_bar <udid> override --time 9:41 --batteryState charged --batteryLevel 100 --cellularBars 4 --wifiBars 3
  xcrun simctl io <udid> screenshot raw/NN-name.png ).

Everything else here is brand: colours come from brand/brand.js and the type is Figtree, the
product typeface locked 2026-09-11. Run: python3 app-store-assets/make-store-screenshots.py
"""
import os
from PIL import Image, ImageDraw, ImageFilter, ImageFont

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
RAW = os.path.join(ROOT, "app-store-assets", "screenshots-2026-09", "raw")
RAW_IPAD = os.path.join(ROOT, "app-store-assets", "screenshots-2026-09", "raw-ipad")
RAW_ANDROID_TABLET = os.path.join(ROOT, "app-store-assets", "screenshots-2026-09", "raw-android-tablet")
OUT = os.path.join(ROOT, "app-store-assets", "screenshots-2026-09")
FONTS = os.path.join(ROOT, "node_modules", "@expo-google-fonts", "figtree")

# brand/brand.js
INK = "#1B2430"
TEAL = "#087F73"
CREAM = "#FBF0E6"
SKY = "#CFE5F2"
PALE = "#F6DCC8"
WHITE = "#FFFFFF"
MUTED = "#5C6670"

# App Store: iPhone 6.9" is the one size Apple asks for and scales down from.
APPLE = (1320, 2868)
# App Store: iPad 13" is the one iPad size Apple asks for. The capture is already exactly this size.
APPLE_IPAD = (2064, 2752)
# Older slots App Store Connect still shows on some listings. Same art, the sizes those boxes accept.
APPLE_65 = (1242, 2688)      # iPhone 6.5" Display
APPLE_IPAD_129 = (2048, 2732)  # iPad 12.9" Display
# Google Play phone: 9:16, longest side no more than twice the shortest.
PLAY = (1080, 1920)
# Google Play tablets: Play asks for 16:9 or 9:16 here too, NOT the tablet's own 5:8 shape, so the capture is
# framed the same way the phone slides are rather than uploaded raw.
PLAY_TABLET = (1440, 2560)


def font(weight, size):
    return ImageFont.truetype(os.path.join(FONTS, weight, f"Figtree_{weight}.ttf"), size)


def wrap(draw, text, fnt, width):
    lines, line = [], ""
    for word in text.split():
        trial = f"{line} {word}".strip()
        if draw.textlength(trial, font=fnt) <= width or not line:
            line = trial
        else:
            lines.append(line)
            line = word
    if line:
        lines.append(line)
    return lines


def rounded_shot(path, width, radius):
    """The capture with the phone's own rounded corners, since a PNG capture has square ones."""
    shot = Image.open(path).convert("RGB")
    height = round(shot.height * width / shot.width)
    shot = shot.resize((width, height), Image.LANCZOS)
    mask = Image.new("L", (width, height), 0)
    ImageDraw.Draw(mask).rounded_rectangle((0, 0, width - 1, height - 1), radius=radius, fill=255)
    out = Image.new("RGBA", (width, height), (0, 0, 0, 0))
    out.paste(shot, (0, 0), mask)
    return out


def slide(canvas_size, raw_name, headline, subline, background, on_dark):
    w, h = canvas_size
    k = w / APPLE[0]  # one layout, scaled to whichever store asks
    card = Image.new("RGB", (w, h), background)
    draw = ImageDraw.Draw(card)

    text_colour = WHITE if on_dark else INK
    sub_colour = "#D8E7E4" if on_dark else MUTED
    margin = round(104 * k)

    head_font = font("600SemiBold", round(96 * k))
    sub_font = font("400Regular", round(46 * k))

    y = round(150 * k)
    for line in wrap(draw, headline, head_font, w - margin * 2):
        draw.text((margin, y), line, font=head_font, fill=text_colour)
        y += round(112 * k)
    y += round(14 * k)
    for line in wrap(draw, subline, sub_font, w - margin * 2):
        draw.text((margin, y), line, font=sub_font, fill=sub_colour)
        y += round(60 * k)

    # the phone sits at the same height on every slide, so the set reads as one carousel
    shot_w = round(960 * k)
    shot = rounded_shot(os.path.join(RAW, raw_name), shot_w, round(110 * k))
    shot_x = (w - shot_w) // 2
    shot_y = round(700 * k)

    # a soft shadow so the screen sits on the colour instead of floating on it
    blur = round(34 * k)
    shadow = Image.new("RGBA", (w, h), (0, 0, 0, 0))
    ImageDraw.Draw(shadow).rounded_rectangle(
        (shot_x, shot_y + round(18 * k), shot_x + shot_w, shot_y + shot.height + round(18 * k)),
        radius=round(116 * k), fill=(12, 18, 24, 92 if on_dark else 66))
    card.paste(Image.alpha_composite(card.convert("RGBA"), shadow.filter(ImageFilter.GaussianBlur(blur))).convert("RGB"), (0, 0))
    card.paste(shot, (shot_x, shot_y), shot)
    return card


SLIDES = [
    ("02-give.png", "Give in seconds.", "Your church's own funds, straight from your phone.", CREAM, False),
    ("03-history.png", "Every gift gets a receipt.", "And your 18A tax certificate in February.", TEAL, True),
    ("05-confirm.png", "Your church gets the whole gift.", "The fee is added on top, not taken off.", PALE, False),
    ("04-church-life.png", "Church life in one place.", "Check in, prayer, kids and what's on.", SKY, False),
    ("01-welcome.png", "No account? Still give.", "Find your church by name and give as a guest.", INK, True),
]


IPAD_SLIDES = [
    ("01-give.png", "Give in seconds.", "Your church's own funds, and your year beside them.", CREAM, False),
    ("02-history.png", "Every gift gets a receipt.", "See where the year went, fund by fund.", TEAL, True),
    ("03-church-life.png", "Church life in one place.", "Check in, prayer, kids and the week ahead.", SKY, False),
    ("04-projects.png", "See what the giving builds.", "Follow everything your church is raising for.", PALE, False),
]


def ipad_slide(raw_name, headline, subline, background, on_dark):
    """An iPad page: the same treatment as the phone slides, sized for the 13" iPad."""
    w, h = APPLE_IPAD
    card = Image.new("RGB", (w, h), background)
    draw = ImageDraw.Draw(card)
    text_colour = WHITE if on_dark else INK
    sub_colour = "#D8E7E4" if on_dark else MUTED
    margin = 150

    head_font = font("600SemiBold", 118)
    sub_font = font("400Regular", 56)
    y = 150
    for line in wrap(draw, headline, head_font, w - margin * 2):
        draw.text((margin, y), line, font=head_font, fill=text_colour)
        y += 138
    y += 16
    for line in wrap(draw, subline, sub_font, w - margin * 2):
        draw.text((margin, y), line, font=sub_font, fill=sub_colour)
        y += 72

    shot_w = 1560
    shot = rounded_shot(os.path.join(RAW_IPAD, raw_name), shot_w, 46)
    shot_x = (w - shot_w) // 2
    shot_y = 640
    blur = 40
    shadow = Image.new("RGBA", (w, h), (0, 0, 0, 0))
    ImageDraw.Draw(shadow).rounded_rectangle(
        (shot_x, shot_y + 22, shot_x + shot_w, shot_y + shot.height + 22),
        radius=46, fill=(12, 18, 24, 92 if on_dark else 66))
    card.paste(Image.alpha_composite(card.convert("RGBA"), shadow.filter(ImageFilter.GaussianBlur(blur))).convert("RGB"), (0, 0))
    card.paste(shot, (shot_x, shot_y), shot)
    return card


def play_tablet_slide(raw_name, headline, subline, background, on_dark):
    """A Play tablet slide: the tablet screen framed into the 9:16 canvas Play insists on."""
    w, h = PLAY_TABLET
    card = Image.new("RGB", (w, h), background)
    draw = ImageDraw.Draw(card)
    text_colour = WHITE if on_dark else INK
    sub_colour = "#D8E7E4" if on_dark else MUTED
    margin = 112

    head_font = font("600SemiBold", 100)
    sub_font = font("400Regular", 48)
    y = 150
    for line in wrap(draw, headline, head_font, w - margin * 2):
        draw.text((margin, y), line, font=head_font, fill=text_colour)
        y += 118
    y += 14
    for line in wrap(draw, subline, sub_font, w - margin * 2):
        draw.text((margin, y), line, font=sub_font, fill=sub_colour)
        y += 62

    shot_w = w - margin * 2
    shot = rounded_shot(os.path.join(RAW_ANDROID_TABLET, raw_name), shot_w, 34)
    shot_x = margin
    shot_y = 640
    shadow = Image.new("RGBA", (w, h), (0, 0, 0, 0))
    ImageDraw.Draw(shadow).rounded_rectangle(
        (shot_x, shot_y + 20, shot_x + shot_w, shot_y + shot.height + 20),
        radius=34, fill=(12, 18, 24, 92 if on_dark else 66))
    card.paste(Image.alpha_composite(card.convert("RGBA"), shadow.filter(ImageFilter.GaussianBlur(36))).convert("RGB"), (0, 0))
    card.paste(shot, (shot_x, shot_y), shot)
    return card


def feature_graphic():
    """Google Play's 1024x500 feature graphic: wordmark and promise left, the app itself right."""
    w, h = 1024, 500
    card = Image.new("RGB", (w, h), INK)
    draw = ImageDraw.Draw(card)

    # the app screen bleeds off the right edge, so the graphic shows the product, not just words
    shot = rounded_shot(os.path.join(RAW, "02-give.png"), 300, 34)
    shadow = Image.new("RGBA", (w, h), (0, 0, 0, 0))
    ImageDraw.Draw(shadow).rounded_rectangle((690, 64, 690 + 300, 64 + shot.height), radius=34, fill=(0, 0, 0, 150))
    card.paste(Image.alpha_composite(card.convert("RGBA"), shadow.filter(ImageFilter.GaussianBlur(26))).convert("RGB"), (0, 0))
    card.paste(shot, (690, 56), shot)

    logo = Image.open(os.path.join(ROOT, "assets", "brand", "churpay-wordmark-light.png")).convert("RGBA")
    lw = 250
    logo = logo.resize((lw, round(logo.height * lw / logo.width)), Image.LANCZOS)
    card.paste(logo, (72, 118), logo)
    draw.text((72, 212), "Giving and church life,", font=font("600SemiBold", 42), fill=WHITE)
    draw.text((72, 266), "in one app.", font=font("600SemiBold", 42), fill=WHITE)
    draw.text((72, 348), "Card or instant EFT · straight to your church", font=font("400Regular", 24), fill="#9AA4AE")
    return card


def main():
    for store, size, folder in (("apple", APPLE, "app-store-iphone-6.9"), ("apple-6.5", APPLE_65, "app-store-iphone-6.5"), ("play", PLAY, "google-play-phone")):
        target = os.path.join(OUT, folder)
        os.makedirs(target, exist_ok=True)
        for i, (raw_name, headline, subline, background, on_dark) in enumerate(SLIDES, start=1):
            if not os.path.exists(os.path.join(RAW, raw_name)):
                print(f"[skip] {raw_name} not captured yet")
                continue
            path = os.path.join(target, f"{i}-{raw_name.split('-', 1)[1]}")
            slide(size, raw_name, headline, subline, background, on_dark).save(path)
            print(f"[{store}] {path}")
    for label, ipad_size, ipad_folder in (("13", APPLE_IPAD, "app-store-ipad-13"), ("12.9", APPLE_IPAD_129, "app-store-ipad-12.9")):
        ipad_dir = os.path.join(OUT, ipad_folder)
        os.makedirs(ipad_dir, exist_ok=True)
        for i, (raw_name, headline, subline, background, on_dark) in enumerate(IPAD_SLIDES, start=1):
            if not os.path.exists(os.path.join(RAW_IPAD, raw_name)):
                print(f"[skip] iPad {raw_name} not captured yet")
                continue
            path = os.path.join(ipad_dir, f"{i}-{raw_name.split('-', 1)[1]}")
            card = ipad_slide(raw_name, headline, subline, background, on_dark)
            if card.size != ipad_size:
                card = card.resize(ipad_size, Image.LANCZOS)
            card.save(path)
            print(f"[apple-ipad-{label}] {path}")
    tablet_dir = os.path.join(OUT, "google-play-tablet")
    os.makedirs(tablet_dir, exist_ok=True)
    for i, (raw_name, headline, subline, background, on_dark) in enumerate(IPAD_SLIDES, start=1):
        if not os.path.exists(os.path.join(RAW_ANDROID_TABLET, raw_name)):
            print(f"[skip] Android tablet {raw_name} not captured yet")
            continue
        path = os.path.join(tablet_dir, f"{i}-{raw_name.split('-', 1)[1]}")
        play_tablet_slide(raw_name, headline, subline, background, on_dark).save(path)
        print(f"[play-tablet] {path}")
    feature_graphic().save(os.path.join(OUT, "google-play-feature-graphic-1024x500.png"))
    print("[play] feature graphic")


if __name__ == "__main__":
    main()
