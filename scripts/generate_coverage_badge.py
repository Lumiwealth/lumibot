#!/usr/bin/env python3
"""Generate a deterministic, zero-dependency shields.io-style SVG coverage badge.

Reads coverage percentage from a coverage.py JSON report (`coverage json`),
Cobertura XML report (`coverage xml`), or an explicit `--percent` value, and
writes a crisp flat SVG badge suitable for README display.
"""

from __future__ import annotations

import argparse
import html
import json
import xml.etree.ElementTree as ET
from pathlib import Path


def pick_badge_color(percent: float) -> str:
    """Return shields.io flat badge hex color for a coverage percentage."""
    if percent >= 90.0:
        return "#4c1"
    if percent >= 80.0:
        return "#97ca00"
    if percent >= 70.0:
        return "#a4a61d"
    if percent >= 60.0:
        return "#dfb317"
    if percent >= 50.0:
        return "#fe7d37"
    return "#e05d44"


def read_percent_from_json(path: Path) -> float:
    data = json.loads(path.read_text(encoding="utf-8"))
    totals = data.get("totals")
    if not isinstance(totals, dict) or "percent_covered" not in totals:
        raise ValueError(f"Missing totals.percent_covered in {path}")
    return float(totals["percent_covered"])


def read_percent_from_xml(path: Path) -> float:
    root = ET.parse(path).getroot()
    line_rate = root.attrib.get("line-rate")
    branch_rate = root.attrib.get("branch-rate")
    lines_valid = root.attrib.get("lines-valid")
    lines_covered = root.attrib.get("lines-covered")
    branches_valid = root.attrib.get("branches-valid")
    branches_covered = root.attrib.get("branches-covered")

    if (
        lines_valid is not None
        and lines_covered is not None
        and branches_valid is not None
        and branches_covered is not None
    ):
        total = int(lines_valid) + int(branches_valid)
        covered = int(lines_covered) + int(branches_covered)
        if total > 0:
            return (covered / total) * 100.0

    if line_rate is not None:
        return float(line_rate) * 100.0
    if branch_rate is not None:
        return float(branch_rate) * 100.0
    raise ValueError(f"Could not extract coverage percentage from {path}")


def render_badge_svg(percent: float, label: str = "coverage") -> str:
    clamped = max(0.0, min(100.0, float(percent)))
    value_text = f"{clamped:.2f}%"
    color = pick_badge_color(clamped)
    escaped_label = html.escape(label, quote=True)

    label_width = max(58, len(label) * 6 + 15)
    value_width = max(46, len(value_text) * 7 + 8)
    total_width = label_width + value_width
    label_x = label_width / 2.0
    value_x = label_width + value_width / 2.0

    return (
        '<?xml version="1.0" encoding="UTF-8"?>\n'
        f'<svg xmlns="http://www.w3.org/2000/svg" width="{total_width}" height="20" role="img" '
        f'aria-label="{escaped_label}: {value_text}">\n'
        f"    <title>{escaped_label}: {value_text}</title>\n"
        '    <linearGradient id="b" x2="0" y2="100%">\n'
        '        <stop offset="0" stop-color="#bbb" stop-opacity=".1"/>\n'
        '        <stop offset="1" stop-opacity=".1"/>\n'
        "    </linearGradient>\n"
        '    <mask id="a">\n'
        f'        <rect width="{total_width}" height="20" rx="3" fill="#fff"/>\n'
        "    </mask>\n"
        '    <g mask="url(#a)">\n'
        f'        <path fill="#555" d="M0 0h{label_width}v20H0z"/>\n'
        f'        <path fill="{color}" d="M{label_width} 0h{value_width}v20H{label_width}z"/>\n'
        f'        <path fill="url(#b)" d="M0 0h{total_width}v20H0z"/>\n'
        "    </g>\n"
        '    <g fill="#fff" text-anchor="middle" font-family="DejaVu Sans,Verdana,Geneva,sans-serif" font-size="11">\n'
        f'        <text x="{label_x:.1f}" y="15" fill="#010101" fill-opacity=".3">{escaped_label}</text>\n'
        f'        <text x="{label_x:.1f}" y="14">{escaped_label}</text>\n'
        f'        <text x="{value_x:.1f}" y="15" fill="#010101" fill-opacity=".3">{value_text}</text>\n'
        f'        <text x="{value_x:.1f}" y="14">{value_text}</text>\n'
        "    </g>\n"
        "</svg>\n"
    )


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Generate a flat SVG coverage badge.")
    source = parser.add_mutually_exclusive_group(required=True)
    source.add_argument("--json", type=Path, help="Path to coverage.py JSON report")
    source.add_argument("--xml", type=Path, help="Path to Cobertura XML report")
    source.add_argument("--percent", type=float, help="Explicit coverage percentage (0-100)")
    parser.add_argument("--output", type=Path, default=Path("coverage.svg"), help="Output SVG path")
    parser.add_argument("--label", type=str, default="coverage", help="Left-side badge label")
    args = parser.parse_args(argv)

    if args.json is not None:
        percent = read_percent_from_json(args.json)
    elif args.xml is not None:
        percent = read_percent_from_xml(args.xml)
    else:
        percent = args.percent

    svg = render_badge_svg(percent, label=args.label)
    args.output.parent.mkdir(parents=True, exist_ok=True)
    args.output.write_text(svg, encoding="utf-8")
    print(f"Wrote {args.output} ({percent:.2f}%)")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
