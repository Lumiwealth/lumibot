"""Tests for scripts/generate_coverage_badge.py."""

from __future__ import annotations

import json
from pathlib import Path

import pytest

from scripts.generate_coverage_badge import (
    main,
    pick_badge_color,
    read_percent_from_json,
    read_percent_from_xml,
    render_badge_svg,
)


@pytest.mark.parametrize(
    ("percent", "expected_color"),
    [
        (95.0, "#4c1"),
        (90.0, "#4c1"),
        (85.5, "#97ca00"),
        (80.0, "#97ca00"),
        (75.0, "#a4a61d"),
        (70.0, "#a4a61d"),
        (65.0, "#dfb317"),
        (60.0, "#dfb317"),
        (55.0, "#fe7d37"),
        (50.0, "#fe7d37"),
        (45.14, "#e05d44"),
        (0.0, "#e05d44"),
    ],
)
def test_pick_badge_color_thresholds(percent, expected_color):
    assert pick_badge_color(percent) == expected_color


def test_read_percent_from_json_and_missing_key(tmp_path: Path):
    good = tmp_path / "coverage.json"
    good.write_text(json.dumps({"totals": {"percent_covered": 76.42}}), encoding="utf-8")
    assert read_percent_from_json(good) == pytest.approx(76.42)

    bad = tmp_path / "bad.json"
    bad.write_text(json.dumps({"totals": {}}), encoding="utf-8")
    with pytest.raises(ValueError, match="percent_covered"):
        read_percent_from_json(bad)


def test_read_percent_from_xml_variants(tmp_path: Path):
    combined = tmp_path / "combined.xml"
    combined.write_text(
        '<coverage lines-valid="100" lines-covered="80" branches-valid="50" branches-covered="25" line-rate="0.80"/>',
        encoding="utf-8",
    )
    assert read_percent_from_xml(combined) == pytest.approx(70.0)

    line_only = tmp_path / "line_only.xml"
    line_only.write_text('<coverage line-rate="0.725"/>', encoding="utf-8")
    assert read_percent_from_xml(line_only) == pytest.approx(72.5)

    branch_only = tmp_path / "branch_only.xml"
    branch_only.write_text('<coverage branch-rate="0.61"/>', encoding="utf-8")
    assert read_percent_from_xml(branch_only) == pytest.approx(61.0)

    empty = tmp_path / "empty.xml"
    empty.write_text("<coverage/>", encoding="utf-8")
    with pytest.raises(ValueError, match="Could not extract"):
        read_percent_from_xml(empty)


def test_render_badge_svg_clamps_and_renders_valid_svg():
    import xml.etree.ElementTree as ET

    svg = render_badge_svg(78.345)
    assert "78.34%" in svg or "78.35%" in svg
    assert "#a4a61d" in svg
    assert svg.startswith('<?xml version="1.0" encoding="UTF-8"?>')
    assert "100.00%" in render_badge_svg(150.0)
    assert "0.00%" in render_badge_svg(-10.0)
    # XML-escape special characters in custom labels so SVG remains well-formed
    escaped_svg = render_badge_svg(95.0, label='line & "branch"')
    ET.fromstring(escaped_svg)
    assert "line &amp; &quot;branch&quot;" in escaped_svg


def test_cli_main_from_json_xml_and_percent(tmp_path: Path):
    cov_json = tmp_path / "cov.json"
    cov_json.write_text(json.dumps({"totals": {"percent_covered": 81.25}}), encoding="utf-8")
    out_json = tmp_path / "from_json.svg"
    assert main(["--json", str(cov_json), "--output", str(out_json)]) == 0
    assert "81.25%" in out_json.read_text(encoding="utf-8")

    cov_xml = tmp_path / "cov.xml"
    cov_xml.write_text('<coverage line-rate="0.642"/>', encoding="utf-8")
    out_xml = tmp_path / "from_xml.svg"
    assert main(["--xml", str(cov_xml), "--output", str(out_xml)]) == 0
    assert "64.20%" in out_xml.read_text(encoding="utf-8")

    out_pct = tmp_path / "from_pct.svg"
    assert main(["--percent", "73.5", "--output", str(out_pct), "--label", "cov"]) == 0
    svg = out_pct.read_text(encoding="utf-8")
    assert "73.50%" in svg
    assert ">cov<" in svg
