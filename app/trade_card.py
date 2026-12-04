"""Branded result card; decorative artwork is not a market chart."""
from functools import lru_cache
from io import BytesIO
from pathlib import Path

from PIL import Image, ImageDraw, ImageFont


BRAND = "Gallyam AI PolyMarket"
FONT_DIR = Path("/usr/share/fonts/truetype/dejavu")


def outcome_ru(value):
    return {"up": "вверх", "down": "вниз"}.get(value.casefold(), value)


@lru_cache(maxsize=32)
def font(size, bold=False):
    name = "DejaVuSans-Bold.ttf" if bold else "DejaVuSans.ttf"
    for path in (str(FONT_DIR / name), name):
        try:
            return ImageFont.truetype(path, size)
        except OSError:
            pass
    raise RuntimeError("Установите fonts-dejavu-core для русских карточек")


def render_trade_card(trade: dict, winner: str, pnl: float, balance: float) -> bytes:
    asset = trade["asset"].upper()
    won = trade["side"].casefold() == winner.casefold()
    accent = "#76f3ae" if won else "#ff9d9c"
    glow = (20, 84, 55) if won else (88, 39, 52)
    image = Image.new("RGB", (1080, 648), "#0e1520")
    draw = ImageDraw.Draw(image)
    # Right-hand ambient gradient, kept outside the figures.
    for i in range(50, 0, -1):
        alpha = (51 - i) / 55
        radius = i * 6
        color = tuple(int(a * alpha + b * (1 - alpha)) for a, b in zip(glow, (14, 21, 32)))
        draw.ellipse((817-radius, 264-radius, 817+radius, 264+radius), fill=color)
    draw.rounded_rectangle((24, 24, 1055, 624), 36, outline="#344251", width=2)
    draw.rounded_rectangle((49, 49, 87, 87), 10, fill=accent)
    draw.line([(58, 75), (67, 63), (73, 71), (80, 57)], fill="#0e1520", width=3, joint="curve")

    def label(x, y, value, size, color="#f0f5ff", *, bold=False, max_width=460):
        while size > 10 and draw.textlength(value, font=font(size, bold)) > max_width:
            size -= 2
        draw.text((x, y), value, font=font(size, bold), fill=color, anchor="lt")

    muted = "#a9bace"
    label(101, 57, BRAND, 27, bold=True)
    label(101, 101, "ВИРТУАЛЬНАЯ ТОРГОВЛЯ", 15, muted)
    draw.rounded_rectangle((820, 49, 1026, 90), 20, fill="#192531", outline="#455669")
    label(844, 62, f"СИМУЛЯЦИЯ  №{trade['id']}", 17, muted, max_width=158)
    label(62, 155, f"{asset}  /  {outcome_ru(trade['side']).upper()}", 52, bold=True)
    pill = "#1c4030" if won else "#482a35"
    draw.rounded_rectangle((62, 228, 236, 269), 20, fill=pill)
    label(84, 240, "ПРИБЫЛЬ" if won else "УБЫТОК", 22, accent, bold=True)
    label(62, 310, "РЕЗУЛЬТАТ СДЕЛКИ", 20, muted)
    label(56, 345, f"{'+' if pnl >= 0 else '-'}${abs(pnl):,.2f}", 102, accent, bold=True, max_width=610)

    cx, cy = 812, 266
    for radius in (118, 143, 166):
        draw.ellipse((cx-radius, cy-radius, cx+radius, cy+radius), outline="#526271", width=1)
    for dx, dy in ((-143, 0), (0, -166), (143, 0), (0, 143), (-84, 87), (94, -57)):
        draw.ellipse((cx+dx-4, cy+dy-4, cx+dx+4, cy+dy+4), fill=accent)
    coin, coin_edge = (("#c98016", "#ffd379") if asset == "BTC" else ("#394878", "#a9b9ff"))
    draw.ellipse((cx-98, cy-98, cx+98, cy+98), fill="#102332", outline=coin_edge, width=3)
    draw.ellipse((cx-88, cy-88, cx+88, cy+88), fill=coin, outline=coin_edge, width=3)
    draw.ellipse((cx-76, cy-76, cx+76, cy+76), outline=coin_edge, width=1)
    if asset == "ETH":
        draw.polygon([(cx, cy-61), (cx-43, cy+9), (cx, cy+28)], fill="#eef0ff")
        draw.polygon([(cx, cy-61), (cx+43, cy+9), (cx, cy+28)], fill="#aebdfc")
        draw.polygon([(cx-43, cy+17), (cx, cy+65), (cx, cy+35)], fill="#d7ddff")
        draw.polygon([(cx+43, cy+17), (cx, cy+65), (cx, cy+35)], fill="#889de7")
    elif asset == "BTC":
        # Vector shape instead of relying on the Bitcoin symbol in container fonts.
        draw.text((cx, cy+5), "B", font=font(100, True), fill="#fff1cd", anchor="mm")
        for x in (cx-15, cx+3):
            draw.rounded_rectangle((x, cy-48, x+7, cy-30), 2, fill="#fff1cd")
            draw.rounded_rectangle((x, cy+37, x+7, cy+51), 2, fill="#fff1cd")
    else:
        draw.text((cx, cy), asset[:6], font=font(32, True), fill="#eef0ff", anchor="mm")
    label(701, 445, "5 МИН  /  КРИПТОРЫНКИ", 17, muted, max_width=315)

    metrics = [
        ("ИТОГ РЫНКА", outcome_ru(winner).upper()),
        ("ЦЕНА ВХОДА", f"{trade['entry']:.3f}"),
        ("СТАВКА", f"${trade['stake']:,.2f}"),
        ("ВИРТУАЛЬНЫЙ БАЛАНС", f"${balance:,.2f}"),
    ]
    for i, (caption, value) in enumerate(metrics):
        x = 56 + i * 246
        draw.rounded_rectangle((x, 487, x+230, 583), 16, fill="#192531", outline="#3d5164")
        label(x+17, 506, caption, 17, muted, max_width=199)
        label(x+17, 534, value, 31, bold=True, max_width=198)

    output = BytesIO()
    image.save(output, format="PNG", compress_level=3)
    return output.getvalue()
