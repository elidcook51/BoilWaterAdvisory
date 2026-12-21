"""Small shared helpers: URL canonicalization, date parsing, states."""

import re

import pandas as pd
from urllib.parse import urlparse, parse_qsl, urlencode, urlunparse

TRACKING_PARAMS = {
    "utm_source", "utm_medium", "utm_campaign", "utm_term", "utm_content",
    "fbclid", "gclid", "mc_cid", "mc_eid",
}

# Full state name -> USPS abbreviation. Extraction output is not
# consistent about which form it returns ("Virginia" vs "VA"), and
# dedupe blocks on state, so both forms must land on one key or the
# same advisory extracted two ways never pairs.
STATE_ABBREVS = {
    "alabama": "AL", "alaska": "AK", "arizona": "AZ", "arkansas": "AR",
    "california": "CA", "colorado": "CO", "connecticut": "CT",
    "delaware": "DE", "district of columbia": "DC", "florida": "FL",
    "georgia": "GA", "hawaii": "HI", "idaho": "ID", "illinois": "IL",
    "indiana": "IN", "iowa": "IA", "kansas": "KS", "kentucky": "KY",
    "louisiana": "LA", "maine": "ME", "maryland": "MD",
    "massachusetts": "MA", "michigan": "MI", "minnesota": "MN",
    "mississippi": "MS", "missouri": "MO", "montana": "MT",
    "nebraska": "NE", "nevada": "NV", "new hampshire": "NH",
    "new jersey": "NJ", "new mexico": "NM", "new york": "NY",
    "north carolina": "NC", "north dakota": "ND", "ohio": "OH",
    "oklahoma": "OK", "oregon": "OR", "pennsylvania": "PA",
    "rhode island": "RI", "south carolina": "SC", "south dakota": "SD",
    "tennessee": "TN", "texas": "TX", "utah": "UT", "vermont": "VT",
    "virginia": "VA", "washington": "WA", "west virginia": "WV",
    "wisconsin": "WI", "wyoming": "WY",
    "puerto rico": "PR", "guam": "GU", "virgin islands": "VI",
    "u.s. virgin islands": "VI", "american samoa": "AS",
    "northern mariana islands": "MP",
}
_STATE_CODES = frozenset(STATE_ABBREVS.values())


def normalize_state(value):
    """State as a USPS abbreviation ("Virginia"/"va" -> "VA"), or "".

    Unknown values are returned cleaned but unchanged (lowercased,
    punctuation stripped) so they still block together with
    themselves rather than vanishing into the unknown bucket.
    """
    if value is None or (isinstance(value, float) and pd.isna(value)):
        return ""
    text = re.sub(r"\s+", " ", str(value).strip().lower()).strip(".")
    if not text or text in {"null", "none", "nan", "nat", "unknown"}:
        return ""
    if text in STATE_ABBREVS:
        return STATE_ABBREVS[text]
    code = text.upper().replace(".", "")
    if code in _STATE_CODES:
        return code
    return text


def canonicalize_url(url):
    """Normalize a URL for dedup.

    Lowercases scheme/host, drops a leading www. and the fragment,
    treats http and https as the same article, drops tracking
    params, and sorts the remaining query so parameter order does
    not split one article into two keys. Article-identifying query
    params (id=..., story=...) are kept.
    """
    url = (url or "").strip()
    if not url:
        return ""
    parsed = urlparse(url)
    host = parsed.netloc.lower()
    if host.startswith("www."):
        host = host[4:]
    query = sorted(
        (k, v) for k, v in parse_qsl(parsed.query, keep_blank_values=True)
        if k.lower() not in TRACKING_PARAMS)
    rebuilt = parsed._replace(
        scheme="https" if parsed.scheme.lower() in ("http", "https")
        else parsed.scheme.lower(),
        netloc=host,
        path=parsed.path.rstrip("/") or "/",
        query=urlencode(query),
        fragment="",
    )
    return urlunparse(rebuilt)


def parse_date(value):
    """Parse a date string to a datetime.date, or None if unparseable."""
    if value is None:
        return None
    text = str(value).strip()
    if not text or text.lower() in {"null", "none", "nan", "nat"}:
        return None
    try:
        return pd.to_datetime(text, errors="raise").date()
    except Exception:
        return None
