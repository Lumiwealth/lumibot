from pathlib import Path
import re
from urllib.parse import urlparse

REPO_ROOT = Path(__file__).resolve().parents[1]
POLYGON_RUNTIME_FILES = [
    REPO_ROOT / "lumibot" / "backtesting" / "polygon_backtesting.py",
    REPO_ROOT / "lumibot" / "data_sources" / "polygon_data_polars.py",
    REPO_ROOT / "lumibot" / "tools" / "polygon_helper.py",
]
URL_RE = re.compile(r"https?://[^\s)\"',`]+")


def _extract_urls(text: str) -> list[str]:
    return [url.rstrip(".,;:") for url in URL_RE.findall(text)]


def test_polygon_runtime_messages_remove_retired_lumi10_promo():
    """Dead unpaid Polygon LUMI10 promo strings must not appear in runtime messages."""
    for path in POLYGON_RUNTIME_FILES:
        text = path.read_text(encoding="utf-8")
        assert "LUMI10" not in text, f"Retired promo code LUMI10 still present in {path.name}"
        assert "utm_campaign=lumi10" not in text, f"Retired affiliate URL still present in {path.name}"


def test_polygon_runtime_messages_preserve_thetadata_botspot10_partner_recommendation():
    """Active paying partner ThetaData (BotSpot10) stays recommended in Polygon limit messages."""
    for path in POLYGON_RUNTIME_FILES:
        text = path.read_text(encoding="utf-8")
        urls = _extract_urls(text)
        assert any(
            urlparse(url).scheme == "https" and urlparse(url).netloc == "www.thetadata.net"
            for url in urls
        ), f"Missing ThetaData URL in {path.name}"
        assert "BotSpot10" in text, f"Missing BotSpot10 promo code in {path.name}"
