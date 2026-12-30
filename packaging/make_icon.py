"""logo.svg'nin Pillow ile çizilmiş karşılığı: packaging/icon.ico ve mqtttester/assets/tray.png üretir.

Çalıştırma: python packaging/make_icon.py
"""
from __future__ import annotations

from pathlib import Path

from PIL import Image, ImageDraw, ImageFont

ROOT = Path(__file__).resolve().parents[1]
S = 1024  # çizim ölçeği; 64'lük SVG koordinatları x16
K = S / 64


def P(*xy):
    return [v * K for v in xy]


def font(size: float):
    for name in ("seguibl.ttf", "segoeuib.ttf", "arialbd.ttf", "DejaVuSans-Bold.ttf"):
        try:
            return ImageFont.truetype(name, int(size))
        except OSError:
            continue
    return ImageFont.load_default()


def draw() -> Image.Image:
    # degrade zemin
    grad = Image.new("RGB", (S, S))
    gd = ImageDraw.Draw(grad)
    a, b = (0x3B, 0x93, 0xFF), (0x0B, 0x4A, 0xA8)
    for i in range(2 * S):
        t = i / (2 * S - 1)
        c = tuple(int(a[j] + (b[j] - a[j]) * t) for j in range(3))
        gd.line([(i, 0), (0, i)], fill=c, width=2)
    mask = Image.new("L", (S, S), 0)
    ImageDraw.Draw(mask).rounded_rectangle(P(2, 2, 62, 62), radius=14 * K, fill=255)
    img = Image.new("RGBA", (S, S), (0, 0, 0, 0))
    img.paste(grad, (0, 0), mask)
    d = ImageDraw.Draw(img)
    white, net = (255, 255, 255, 255), (0xA9, 0xD4, 0xFF, 255)

    def line(pts, w, fill):
        w = w * K
        d.line(P(*pts), fill=fill, width=int(w))
        for x, y in ((pts[0], pts[1]), (pts[-2], pts[-1])):
            d.ellipse([x * K - w / 2, y * K - w / 2, x * K + w / 2, y * K + w / 2], fill=fill)

    # ortada broker, çevresinde istemciler
    dots = ((13, 13), (51, 13), (13, 34), (51, 34))
    for x, y in dots:
        line((32, 23, x, y), 2.6, net)
    for x, y in dots:
        d.ellipse(P(x - 4, y - 4, x + 4, y + 4), fill=net)
    d.ellipse(P(24, 15, 40, 31), fill=white)
    d.ellipse(P(28.8, 19.8, 35.2, 26.2), fill=(0x0B, 0x4A, 0xA8, 255))
    d.text((32 * K, 55.5 * K), "MQTT", font=font(15.5 * K), fill=white, anchor="ms")
    return img


def main() -> None:
    img = draw()
    ico = ROOT / "packaging" / "icon.ico"
    img.save(ico, sizes=[(16, 16), (20, 20), (24, 24), (32, 32), (40, 40), (48, 48), (64, 64), (128, 128), (256, 256)])
    assets = ROOT / "mqtttester" / "assets"
    assets.mkdir(exist_ok=True)
    img.resize((256, 256), Image.LANCZOS).save(assets / "tray.png")
    print("yazıldı:", ico, assets / "tray.png")


if __name__ == "__main__":
    main()
