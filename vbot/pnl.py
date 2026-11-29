"""/ppnl PNL card: the background image (gold logo on the left, green candles on the right) with, on the
right side, "PEAK AFTER ALERT", the ticker, the best multiple since the alert (gold, like the logo) and
"ALERTED $X · PEAK $Y · AGE". Layout chosen 26/10/2026 (option 2 of 10).

Background: assets/pnl/background.png, 1600x920. Font: Montserrat (SIL Open Font License, in assets)."""
import io

from PIL import Image, ImageDraw, ImageFilter, ImageFont

from vbot.config import ROOT

DIR = ROOT / "assets" / "pnl"
FONTS = DIR / "fonts"
BACKGROUND = DIR / "background.png"
RIGHT = 1520                               # text block aligned on this x (right edge)
GOLD_TOP, GOLD_BOTTOM = (255, 238, 170), (190, 132, 28)
MUTED, WHITE = (201, 168, 92), (245, 245, 240)


def _font(weight: str, size: int) -> ImageFont.FreeTypeFont:
    return ImageFont.truetype(str(FONTS / f"Montserrat-{weight}.ttf"), size)


def _fit(text: str, weight: str, size: int, max_w: int) -> ImageFont.FreeTypeFont:
    """Largest font (<= size) for which the text fits in max_w (long tickers)."""
    while size > 20:
        f = _font(weight, size)
        if f.getbbox(text)[2] <= max_w:
            return f
        size -= 4
    return _font(weight, size)


def _width(text: str, font, spacing: int = 0) -> float:
    return sum(font.getlength(c) for c in text) + spacing * (len(text) - 1)


def _tracked(draw, x: float, y: float, text: str, font, fill, spacing: int):
    """Letter-spaced text (like BUYS PER MINUTE on the background)."""
    for ch in text:
        draw.text((x, y), ch, font=font, fill=fill)
        x += font.getlength(ch) + spacing


def _gold(img: Image.Image, x: int, y: int, text: str, font):
    """Vertical gold gradient with a soft glow, matching the logo."""
    l, t, r, b = font.getbbox(text)
    glow = Image.new("L", img.size, 0)
    ImageDraw.Draw(glow).text((x, y), text, font=font, fill=150)
    img.paste(Image.new("RGB", img.size, (210, 150, 40)), (0, 0), glow.filter(ImageFilter.GaussianBlur(22)))
    grad = Image.new("RGB", (r - l, b - t))
    gd = ImageDraw.Draw(grad)
    for i in range(b - t):
        k = i / max(b - t - 1, 1)
        gd.line([(0, i), (r - l, i)], fill=tuple(int(GOLD_TOP[c] + (GOLD_BOTTOM[c] - GOLD_TOP[c]) * k) for c in range(3)))
    mask = Image.new("L", img.size, 0)
    ImageDraw.Draw(mask).text((x, y), text, font=font, fill=255)
    layer = Image.new("RGB", img.size)
    layer.paste(grad, (x + l, y + t))
    img.paste(layer, (0, 0), mask)


def _age(seconds: float) -> str:
    m = int(max(0, seconds) // 60)
    if m < 60:
        return f"{m}M"
    if m < 1440:
        return f"{m // 60}H {m % 60}M" if m % 60 else f"{m // 60}H"
    return f"{m // 1440}D {m % 1440 // 60}H"


def _mcap(v) -> str:
    v = float(v or 0)
    return f"${v / 1e6:.2f}M" if v >= 1e6 else f"${v / 1e3:.1f}K" if v >= 1e3 else f"${v:.0f}"


def _mult(x: float) -> str:
    return f"{x:.1f}X" if x < 100 else f"{x:.0f}X"


def render(symbol: str, multiple: float, call_mcap: float, age_s: float, peak_mcap: float | None = None) -> bytes:
    """The PNL card as JPEG bytes."""
    img = Image.open(BACKGROUND).convert("RGB")
    # soft dark backing on the right so the text reads over the candles
    m = Image.new("L", img.size, 0)
    ImageDraw.Draw(m).rectangle((980, 230, 1600, 700), fill=170)
    img.paste((0, 0, 0), (0, 0), m.filter(ImageFilter.GaussianBlur(60)))
    d = ImageDraw.Draw(img)
    max_w = 640

    y = 250
    label = "PEAK AFTER ALERT"
    f = _font("SemiBold", 22)
    _tracked(d, RIGHT - _width(label, f, 7), y, label, f, MUTED, 7)
    y += 30

    sym = "$" + symbol.lstrip("$").upper()
    f = _fit(sym, "Black", 96, max_w)
    d.text((RIGHT - f.getbbox(sym)[2], y), sym, font=f, fill=WHITE)
    y += 89

    mult = _mult(multiple)
    f = _fit(mult, "Black", 190, max_w)
    _gold(img, int(RIGHT - f.getbbox(mult)[2]), int(y), mult, f)
    y += 190 * 1.12 + 20

    d = ImageDraw.Draw(img)
    parts = [f"ALERTED {_mcap(call_mcap)}"]
    if peak_mcap:
        parts.append(f"PEAK {_mcap(peak_mcap)}")
    parts.append(_age(age_s))
    detail = "  ·  ".join(parts)
    f = _font("Medium", 24)
    _tracked(d, RIGHT - _width(detail, f, 3), y, detail, f, MUTED, 3)

    out = io.BytesIO()
    img.save(out, "JPEG", quality=92, optimize=True)
    return out.getvalue()
