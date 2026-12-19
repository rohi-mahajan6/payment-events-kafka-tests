"""Writes docs/readme/banner-dark.svg and banner-light.svg for the README.

Run from the repo root: python docs/readme/build_banner.py
The text is the project name and the first sentence of README.md, word for word.
The price line is decoration only; it does not show any real data.
"""

from pathlib import Path
from xml.sax.saxutils import escape

OUT = Path(__file__).resolve().parent
W = 840
FONT = "'Segoe UI',-apple-system,Roboto,'Helvetica Neue',Arial,sans-serif"
MONO = "ui-monospace,SFMono-Regular,Consolas,'Liberation Mono',monospace"

THEMES = {
    "dark": dict(bg="#101a2b", line="#2a3a55", text="#eef3fb", mute="#a3b3cc",
                 up="#3fb8a5", down="#ff7a66", acc="#f3bd5b"),
    "light": dict(bg="#f3f7fc", line="#ccd8e8", text="#12203a", mute="#4b5d7a",
                  up="#12806f", down="#c8402c", acc="#8f5c00"),
}

NAME = "payment-events-kafka-tests"
SENTENCE_LINES = [
    "An event-driven payment pipeline (payment-initiated,",
    "ledger consumer on Postgres, payment-settled) and",
    "integration tests that run it against real Kafka and",
    "Postgres in Testcontainers.",
]
TAGS = ["Kafka", "Postgres", "Testcontainers", "SIGKILL"]

# Relative heights for the decorative price line, left to right.
LINE = [30, 34, 31, 38, 44, 41, 47, 52, 49, 56, 40, 45, 53, 58, 55, 63, 68, 64, 72, 78]


def text(x, y, s, size, fill, weight=400, font=FONT, anchor="start"):
    return (f'<text x="{x}" y="{y}" font-family="{font}" font-size="{size}" '
            f'font-weight="{weight}" fill="{fill}" text-anchor="{anchor}">{escape(s)}</text>')


def banner(c):
    h = 144 + 28 * len(SENTENCE_LINES)
    tag_y = h - 42
    parts = [text(40, 70, NAME, 46, c["text"], 700)]
    for i, line in enumerate(SENTENCE_LINES):
        parts.append(text(40, 108 + i * 28, line, 21, c["mute"]))

    x = 40
    for tag in TAGS:
        w = 14 + len(tag) * 8.4
        parts.append(f'<rect x="{x}" y="{tag_y}" width="{w:.0f}" height="24" rx="12" '
                     f'fill="none" stroke="{c["line"]}"/>')
        parts.append(text(x + w / 2, tag_y + 17, tag, 13, c["up"], 600, MONO, "middle"))
        x += w + 8

    x0, x1, base = 560, 800, 150
    step = (x1 - x0) / (len(LINE) - 1)
    points = [(x0 + i * step, base - v) for i, v in enumerate(LINE)]
    path = "M" + " L".join(f"{px:.1f} {py:.1f}" for px, py in points)
    parts.append(f'<path d="M{x0} {base}H{x1}" stroke="{c["line"]}" stroke-dasharray="3 5"/>')
    parts.append(f'<path d="{path}" fill="none" stroke="{c["up"]}" stroke-width="2.5" '
                 f'stroke-linejoin="round"/>')
    dip = points[10]
    parts.append(f'<circle cx="{dip[0]:.1f}" cy="{dip[1]:.1f}" r="5" fill="{c["down"]}"/>')
    last = points[-1]
    parts.append(f'<circle cx="{last[0]:.1f}" cy="{last[1]:.1f}" r="4" fill="{c["acc"]}"/>')

    label = f"{NAME}. {' '.join(SENTENCE_LINES)}"
    return (f'<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 {W} {h}" width="{W}" '
            f'height="{h}" role="img" aria-label="{escape(label)}">'
            f'<rect x=".5" y=".5" width="{W - 1}" height="{h - 1}" rx="14" fill="{c["bg"]}" '
            f'stroke="{c["line"]}"/>{"".join(parts)}</svg>\n')


def main():
    for name, colors in THEMES.items():
        path = OUT / f"banner-{name}.svg"
        path.write_text(banner(colors), encoding="ascii", newline="\n")
        print(f"wrote {path.relative_to(OUT.parent.parent)}")


if __name__ == "__main__":
    main()
