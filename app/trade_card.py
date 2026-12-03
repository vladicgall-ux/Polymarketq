"""PNG summary of a settled PAPER position."""
from io import BytesIO

from PIL import Image, ImageDraw, ImageFont


def render_trade_card(trade: dict, winner: str, pnl: float, balance: float) -> bytes:
    won = trade["side"].casefold() == winner.casefold()
    image = Image.new("RGB", (960, 540), "#101a20")
    draw = ImageDraw.Draw(image)
    accent = "#a9eb98" if won else "#ffb0a5"
    draw.rounded_rectangle((24, 24, 936, 516), radius=28, fill="#19282f", outline="#385058", width=2)
    draw.rounded_rectangle((64, 82, 72, 300), radius=4, fill=accent)

    def label(x, y, value, size, color="#f0f5f4", max_width=None):
        font = ImageFont.load_default(size=size)
        width = max_width if max_width is not None else 890 - x
        while draw.textlength(value, font=font) > width:
            size -= 2
            font = ImageFont.load_default(size=size)
        draw.text((x, y), value, font=font, fill=color, anchor="lt")

    muted = "#afc3c6"
    label(96, 62, "GALLYAM AI POLY", 24, muted)
    label(702, 62, f"PAPER #{trade['id']}", 24, muted)
    label(96, 115, f"{trade['asset']} {trade['side'].upper()}  /  {'WIN' if won else 'LOSS'}", 46)
    label(96, 192, "TRADE P/L", 22, muted)
    label(92, 224, f"{'+' if pnl >= 0 else '-'}${abs(pnl):,.2f}", 102, accent)
    draw.line((64, 351, 896, 351), fill="#385058", width=2)
    for x, title, value in (
        (64, "MARKET RESULT", winner.upper()),
        (284, "ENTRY", f"{trade['entry']:.3f}"),
        (474, "STAKE", f"${trade['stake']:,.2f}"),
        (684, "BALANCE", f"${balance:,.2f}"),
    ):
        label(x, 391, title, 20, muted)
        label(x, 435, value, 30, max_width=180)
    output = BytesIO()
    image.save(output, format="PNG")
    return output.getvalue()
