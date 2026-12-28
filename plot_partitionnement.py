"""Build an accessible SVG chart from the partition benchmark JSON."""

import argparse
import json
import math
from pathlib import Path


def make_chart(report):
    results = report["results"]
    series = (
        ("end_to_end_ms", "#bd531d", "Préparation + comptage"),
        ("materialized_ms", "#0f777b", "Comptage sur cache rempli"),
    )
    maximum = max(item["summary"][key]["median"] for item in results for key, _, _ in series)
    ceiling = max(50, 50 * math.ceil((maximum * 1.08) / 50))
    left, right, top, bottom = 75, 975, 75, 398
    cell = (right - left) / len(results)
    parts = [
        '<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 1000 470" role="img" aria-labelledby="title desc">',
        '<title id="title">Benchmark de partitionnement local</title>',
        '<desc id="desc">Durées médianes de bout en bout et sur cache rempli pour six configurations.</desc>',
        '<rect width="1000" height="470" fill="white"/>',
        '<g font-family="Arial, sans-serif" font-size="18" fill="#132738">',
        '<text x="75" y="34" font-weight="bold">Durée médiane (ms)</text>',
    ]
    for i, (_, color, name) in enumerate(series):
        x = 420 + 250 * i
        parts += [f'<rect x="{x}" y="20" width="17" height="17" fill="{color}"/>',
                  f'<text x="{x+24}" y="34">{name}</text>']
    for value in range(0, ceiling + 1, 50):
        y = bottom - value / ceiling * (bottom - top)
        parts += [f'<line x1="{left}" x2="{right}" y1="{y}" y2="{y}" stroke="#dfe7e6"/>',
                  f'<text x="{left-12}" y="{y+6}" text-anchor="end">{value}</text>']
    for i, item in enumerate(results):
        center = left + (i + 0.5) * cell
        for j, (key, color, _) in enumerate(series):
            value = item["summary"][key]["median"]
            height = value / ceiling * (bottom - top)
            x = center - 50 + j * 52
            y = bottom - height
            label = f"{value:.1f}".replace(".", ",")
            parts += [f'<rect x="{x}" y="{y}" width="48" height="{height}" fill="{color}"/>',
                      f'<text x="{x+24}" y="{y-7}" text-anchor="middle" font-weight="bold">{label}</text>']
        parts += [f'<text x="{center}" y="426" text-anchor="middle">{item["master"]}</text>',
                  f'<text x="{center}" y="452" text-anchor="middle">{item["partitions"]} part.</text>']
    return "\n".join([*parts, "</g></svg>", ""])


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("measurements", type=Path)
    parser.add_argument("image", type=Path)
    args = parser.parse_args()
    report = json.loads(args.measurements.read_text(encoding="utf-8"))
    args.image.write_text(make_chart(report), encoding="utf-8", newline="\n")


if __name__ == "__main__":
    main()
