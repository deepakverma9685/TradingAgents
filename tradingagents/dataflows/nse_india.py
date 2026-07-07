"""NSE India data fetcher — FII/DII stats, India VIX, delivery percentage, sector indices.

Uses NSE's public JSON APIs which require no API key. Data is fetched from
``www.nseindia.com`` with a browser-like User-Agent to avoid blocking.

All functions degrade gracefully — returning a placeholder string on any
HTTP/parse failure — so the calling agent never has to special-case None
or exceptions.
"""

from __future__ import annotations

import json
import logging
from urllib.request import Request, urlopen

logger = logging.getLogger(__name__)

_NSE_BASE = "https://www.nseindia.com"
_UA = (
    "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) "
    "AppleWebKit/537.36 (KHTML, like Gecko) "
    "Chrome/120.0.0.0 Safari/537.36"
)
_TIMEOUT = 15.0


def _nse_get(path: str) -> dict | list | None:
    """GET a JSON endpoint from NSE India, returning parsed data or None."""
    url = f"{_NSE_BASE}{path}"
    req = Request(url, headers={"User-Agent": _UA, "Accept": "application/json"})
    try:
        with urlopen(req, timeout=_TIMEOUT) as resp:
            return json.loads(resp.read())
    except (OSError, json.JSONDecodeError) as exc:
        logger.warning("NSE API request failed for %s: %s", path, exc)
        return None


def fetch_fii_dii_data() -> str:
    """Fetch FII (Foreign Institutional Investor) and DII (Domestic Institutional
    Investor) cash market activity for the most recent trading day.

    Returns a formatted plaintext block with FII buy/sell/net and DII buy/sell/net
    figures in crore INR, or a placeholder on failure.
    """
    data = _nse_get("/api/cot?type=FII")
    if not data:
        return "<NSE FII/DII data unavailable>"

    lines = ["## FII/DII Cash Market Activity (NSE)"]
    for category in ("FII", "DII"):
        cat_data = data.get(category, {}) if isinstance(data, dict) else {}
        if not cat_data:
            lines.append(f"\n{category}: <no data>")
            continue
        buy = cat_data.get("buyValue", "N/A")
        sell = cat_data.get("sellValue", "N/A")
        net = cat_data.get("netValue", "N/A")
        lines.append(
            f"\n**{category}**  \n"
            f"  Buy:  ₹{buy} Cr\n"
            f"  Sell: ₹{sell} Cr\n"
            f"  Net:  ₹{net} Cr"
        )
    return "\n".join(lines)


def fetch_india_vix() -> str:
    """Fetch the latest India VIX (fear/greed gauge for Indian markets).

    Returns a formatted string with the current India VIX level, or a
    placeholder on failure.
    """
    data = _nse_get("/api/indices?index=INDIA_VIX")
    if not data:
        return "<India VIX data unavailable>"

    # Response is usually a list with one entry
    if isinstance(data, list) and len(data) > 0:
        vix_data = data[0]
        vix_value = vix_data.get("last", "N/A")
        vix_change = vix_data.get("change", "N/A")
        vix_pct = vix_data.get("pChange", "N/A")
        return (
            f"**India VIX:** {vix_value}  \n"
            f"  Change: {vix_change} ({vix_pct}%)"
        )
    return "<India VIX data format unexpected>"


def fetch_market_breadth() -> str:
    """Fetch NSE market breadth (advances vs declines) for the most recent session.

    Returns a formatted string with advance/decline counts, or a placeholder.
    """
    data = _nse_get("/api/market-breadth")
    if not data:
        return "<NSE market breadth unavailable>"

    advances = data.get("advances", "N/A") if isinstance(data, dict) else "N/A"
    declines = data.get("declines", "N/A") if isinstance(data, dict) else "N/A"
    unchanged = data.get("unchanged", "N/A") if isinstance(data, dict) else "N/A"
    return (
        f"**NSE Market Breadth:**  \n"
        f"  Advances: {advances}  \n"
        f"  Declines: {declines}  \n"
        f"  Unchanged: {unchanged}"
    )


def fetch_sectoral_indices() -> str:
    """Fetch NSE sectoral index performance.

    Returns a formatted table of sector indices with their last price and
    percentage change, or a placeholder on failure.
    """
    data = _nse_get("/api/indices")
    if not data or not isinstance(data, list):
        return "<NSE sectoral indices unavailable>"

    # Filter for key sectoral indices
    key_indices = {
        "NIFTY 50": "NIFTY 50",
        "NIFTY BANK": "NIFTY BANK",
        "NIFTY IT": "NIFTY IT",
        "NIFTY PHARMA": "NIFTY PHARMA",
        "NIFTY AUTO": "NIFTY AUTO",
        "NIFTY FMCG": "NIFTY FMCG",
        "NIFTY METAL": "NIFTY METAL",
        "NIFTY MIDCAP 100": "NIFTY MIDCAP 100",
        "NIFTY SMALLCAP 100": "NIFTY SMALLCAP 100",
        "INDIA VIX": "INDIA VIX",
    }

    lines = ["## NSE Sectoral Indices", "", "| Index | Last Price | Change % |", "|-------|-----------|---------|"]
    for entry in data:
        name = entry.get("index", "") if isinstance(entry, dict) else ""
        if name in key_indices:
            last = entry.get("last", "N/A")
            pct = entry.get("pChange", "N/A")
            lines.append(f"| {name} | {last} | {pct}% |")

    if len(lines) == 3:
        return "<No key sectoral indices found in NSE response>"
    return "\n".join(lines)


def fetch_nse_summary() -> str:
    """Fetch a comprehensive NSE market summary combining FII/DII, India VIX,
    market breadth, and sectoral indices into one formatted report.

    Returns a single plaintext block ready for prompt injection.
    """
    blocks = [
        "## NSE India Market Summary",
        "",
        fetch_fii_dii_data(),
        "",
        fetch_india_vix(),
        "",
        fetch_market_breadth(),
        "",
        fetch_sectoral_indices(),
    ]
    return "\n".join(blocks)
