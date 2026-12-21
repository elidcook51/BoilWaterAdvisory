"""
dedup.py -- Semantic dedup for the Boil Water Advisory structured database.

PROBLEM: duplicate news articles about the SAME advisory get extracted as separate
rows (e.g. an "issued" article and a "lifted" article, or the same story carried
by two outlets). Link-level dedup (cleaninggdelt.py) cannot catch these because
the URLs differ.

APPROACH (two stages, exactly as designed):
  1. BLOCKING (cheap, deterministic): group records by (normalized)
     state. Within a block, propose candidate pairs only if the
     locations are compatible AND the known dates are within
     DATE_WINDOW_DAYS of each other. Date proximity is the boundary,
     not the calendar year: an advisory issued Dec 28 and lifted
     Jan 3 pairs across New Year, while a 2019 and a 2024 advisory in
     the same town never do. Records with no usable dates are only
     paired on very strong location match and are always flagged for
     human review.
  2. LLM ADJUDICATION (expensive, accurate): each candidate pair's article texts
     (+ extracted fields) go back to the LLM, which decides same/different
     advisory and, if same, returns a merged canonical record. Pairs are joined
     into clusters with union-find; clusters collapse to one row.

MERGE RULES (also enforced inside the LLM prompt; the Python fallback mirrors them):
  - start_date: earliest non-null. end_date: latest non-null ("still active"/null
    loses to a stated lift date). backup_date: first non-null.
  - location: most specific non-null value per field; state by majority vote.
  - people_affected: max stated. reason: longest non-null. advisory_type /
    source_type: majority vote excluding "unknown".
  - source_urls: union of member URLs (pipe-separated in the output CSV).

USAGE:
    python dedup.py --structured "Virginia Run.csv" --texts "Virginia News Text.csv" \\
        --out "Virginia Deduped.csv" --review "dedup_review.csv"

    --dry-run : only run blocking and print candidate-pair counts and the
                estimated adjudication cost (no LLM calls, no charges).
                Use this first to sanity-check the blocking.
    --max-pairs N : cap LLM adjudications (default: config.DEDUP_MAX_PAIRS;
                0 = no cap, explicitly). Pairs past the cap are written to
                the review CSV as unadjudicated, never silently dropped.
    --model : OpenAI model for adjudication (default: gpt-4.1-nano).
    --threshold : min LLM confidence to auto-merge (default 0.6). Below this,
                pairs go to the review CSV instead of merging.
    --checkpoint : JSONL file of paid adjudications (default:
                <out>.adjudications.jsonl). Re-running reuses verdicts
                already paid for instead of buying them again; a crash
                loses at most the pair in flight.

INPUT COLUMNS expected in --structured (v1 or v2 schema, flattened):
    start_date, end_date, backup_date, location_state, location_county,
    location_locality, location_utility_affected, location_PWS_ID,
    advisory_type, reason, people_affected, source_type, Source URL
  (--texts columns: Link, Text -- joined on Source URL == Link.)

OUTPUT --out: one row per advisory cluster, same columns as input plus:
    source_urls, cluster_size, dedup_confidence, needs_review
OUTPUT --review: candidate pairs the pipeline would NOT auto-merge
    (low LLM confidence or LLM call failed), for human eyes.
"""

import argparse
import json
import os
import re
import sys
from collections import Counter, defaultdict

import pandas as pd
try:
    from dotenv import load_dotenv
except ImportError:  # optional; only needed if you use a .env file
    def load_dotenv(*a, **k):
        return False
try:
    from rapidfuzz import fuzz
except ImportError:  # fallback so the script runs without rapidfuzz
    import difflib
    class _Fuzz:
        @staticmethod
        def token_set_ratio(a, b):
            ta, tb = sorted(a.split()), sorted(b.split())
            return int(100 * difflib.SequenceMatcher(None, ta, tb).ratio())
    fuzz = _Fuzz()

load_dotenv()

try:
    import config
except Exception:  # standalone copy without the rest of the pipeline
    config = None
try:
    from common import normalize_state
except Exception:
    def normalize_state(value):
        return norm_text(value).upper()


def _config_value(name, fallback):
    return getattr(config, name, fallback) if config else fallback


# Tunables. Defaults come from config.py so the knobs live in one
# place; CLI flags override them per run.
DATE_WINDOW_DAYS = _config_value("DEDUP_DATE_WINDOW_DAYS", 21)
LOCATION_FUZZ = 80          # token_set_ratio for "compatible" locations
LOCATION_FUZZ_STRONG = 90   # token_set_ratio for dateless records ("strong" match)
TEXT_TRUNCATE = 6000        # chars of article text sent to the LLM per article
DEFAULT_MODEL = _config_value("DEDUP_MODEL", "gpt-4.1-nano")
DEFAULT_THRESHOLD = _config_value("DEDUP_CONFIDENCE", 0.6)
DEFAULT_MAX_PAIRS = _config_value("DEDUP_MAX_PAIRS", 5000)
MAX_CLUSTER_SIZE = 25       # transitive-chaining guard: a union that
                            # would grow a cluster past this is held
                            # for review instead of auto-merging
# Rough per-pair adjudication cost for the pre-run estimate: two
# truncated articles (~3k input tokens) plus a short JSON verdict.
# Planning numbers only, labelled as estimates when printed.
EST_COST_PER_PAIR = {"gpt-4.1-nano": 0.0005, "gpt-4.1-mini": 0.002}

GENERIC_LOCATION_TOKENS = {
    "county", "city", "town", "village", "borough", "parish",
    "water", "utility", "utilities", "authority", "district", "department",
    "system", "systems", "supply", "works", "service", "services", "company",
    "municipal", "regional", "rural", "public",
}


def norm_text(s):
    if s is None or (isinstance(s, float) and pd.isna(s)):
        return ""
    s = str(s).lower().strip()
    s = re.sub(r"[^a-z0-9\s]", " ", s)
    return re.sub(r"\s+", " ", s).strip()


def norm_location_key(s):
    """Location string minus generic tokens, for fuzzy comparison."""
    toks = [t for t in norm_text(s).split() if t not in GENERIC_LOCATION_TOKENS]
    return " ".join(toks)


def parse_date(s):
    if s is None or (isinstance(s, float) and pd.isna(s)):
        return None
    s = str(s).strip()
    if not s or s.lower() in {"null", "none", "nan", "nat"}:
        return None
    try:
        return pd.to_datetime(s, errors="raise").date()
    except Exception:
        return None


# ---------------------------------------------------------------------------
# Record normalization
# ---------------------------------------------------------------------------
def to_record(row):
    """Flattened CSV row -> normalized record dict (keeps raw row for output)."""
    g = lambda c: row.get(c)
    rec = {
        "idx": int(row.name),
        # Normalized to USPS abbreviation: "Virginia" and "VA" must
        # block together or the same advisory never pairs.
        "state": normalize_state(g("location_state")),
        "county": norm_text(g("location_county")),
        "county_key": norm_location_key(g("location_county")),
        "locality": norm_text(g("location_locality")),
        "locality_key": norm_location_key(g("location_locality")),
        "utility": norm_text(g("location_utility_affected")),
        "utility_key": norm_location_key(g("location_utility_affected")),
        "pwsid": norm_text(g("location_PWS_ID")),
        "start": parse_date(g("start_date")),
        "end": parse_date(g("end_date")),
        "backup": parse_date(g("backup_date")),
        "url": (str(g("Source URL")).strip()
                if g("Source URL") is not None and str(g("Source URL")).strip().lower() != "nan"
                else ""),
        "raw": row.to_dict(),
    }
    dates = [d for d in (rec["start"], rec["end"], rec["backup"]) if d]
    rec["year"] = dates[0].year if dates else None
    rec["loc_blob"] = " ".join(k for k in
                               (rec["county_key"], rec["locality_key"], rec["utility_key"]) if k)
    return rec


def known_dates(rec):
    return [d for d in (rec["start"], rec["end"], rec["backup"]) if d]


# ---------------------------------------------------------------------------
# Blocking: cheap candidate-pair generation
# ---------------------------------------------------------------------------
def _blob_maybe_match(a, b):
    """Cheap prefilter before fuzzy scoring: shared token or prefix.

    Keeps dense date windows (a crisis week in one state) from
    turning blocking into an all-pairs fuzzy comparison.
    """
    ta, tb = set(a.split()), set(b.split())
    if ta & tb:
        return True
    return any(x[:4] == y[:4] for x in ta for y in tb
               if len(x) >= 4 and len(y) >= 4)


def location_compatible(a, b):
    # Exact PWS ID match is decisive.
    if a["pwsid"] and b["pwsid"] and a["pwsid"] == b["pwsid"]:
        return True
    # Same county (both known) is strong evidence.
    if a["county_key"] and b["county_key"] and a["county_key"] == b["county_key"]:
        return True
    # Otherwise fuzzy match on the combined location blob.
    if a["loc_blob"] and b["loc_blob"] and _blob_maybe_match(
            a["loc_blob"], b["loc_blob"]):
        return fuzz.token_set_ratio(a["loc_blob"], b["loc_blob"]) >= LOCATION_FUZZ
    return False


def location_strong(a, b):
    """Stricter bar used when one/both records have no dates."""
    if a["pwsid"] and b["pwsid"] and a["pwsid"] == b["pwsid"]:
        return True
    if (a["county_key"] and b["county_key"]
            and a["county_key"] == b["county_key"]
            and a["loc_blob"] and b["loc_blob"]
            and fuzz.token_set_ratio(a["loc_blob"], b["loc_blob"]) >= LOCATION_FUZZ_STRONG):
        return True
    return False


def dates_compatible(a, b):
    da, db = known_dates(a), known_dates(b)
    if da and db:
        return any(abs((x - y).days) <= DATE_WINDOW_DAYS for x in da for y in db)
    # Dateless on either side: defer entirely to the strong location bar,
    # and mark the pair for review later.
    return location_strong(a, b)


def is_candidate(a, b):
    if a["idx"] == b["idx"]:
        return False
    return location_compatible(a, b) and dates_compatible(a, b)


def generate_candidates(records):
    """Block by state; date proximity (not calendar year) bounds pairs.

    Dated records are swept in date order with a sliding window, so
    an issued/lifted pair across New Year still pairs and large
    states do not need county sub-blocking (which silently dropped
    cross-county and missing-county pairs). Dateless records pair
    only on a strong location match, found via PWS-ID / county
    indexes -- the only routes location_strong() can take.
    """
    by_state = defaultdict(list)
    for r in records:
        by_state[r["state"] or "unknown"].append(r)
    pairs = []
    seen = set()

    def add(a, b):
        key = (min(a["idx"], b["idx"]), max(a["idx"], b["idx"]))
        if key in seen:
            return
        seen.add(key)
        dateless = not known_dates(a) or not known_dates(b)
        pairs.append((a, b, dateless))

    for state, members in by_state.items():
        if len(members) > 2000:
            print(f"  note: state block {state} has {len(members)} "
                  f"records; using the date-window sweep (no county "
                  f"sub-blocking, no pairs dropped for size).")
        dated = [r for r in members if known_dates(r)]
        dateless = [r for r in members if not known_dates(r)]
        # Sliding window over dated records: a pair can only be a
        # candidate when some known dates are within the window,
        # i.e. their [min, max] date spans come within
        # DATE_WINDOW_DAYS of each other.
        dated.sort(key=lambda r: (min(known_dates(r)), r["idx"]))
        active = []
        for b in dated:
            b_min = min(known_dates(b))
            active = [a for a in active
                      if (b_min - max(known_dates(a))).days
                      <= DATE_WINDOW_DAYS]
            for a in active:
                if is_candidate(a, b):
                    add(a, b)
            active.append(b)
        # Dateless records: strong match requires a shared PWS ID or
        # a shared county, so index on those instead of scanning all.
        by_pwsid = defaultdict(list)
        by_county = defaultdict(list)
        for r in members:
            if r["pwsid"]:
                by_pwsid[r["pwsid"]].append(r)
            if r["county_key"]:
                by_county[r["county_key"]].append(r)
        for a in dateless:
            partners = {}
            if a["pwsid"]:
                partners.update({r["idx"]: r
                                 for r in by_pwsid[a["pwsid"]]})
            if a["county_key"]:
                partners.update({r["idx"]: r
                                 for r in by_county[a["county_key"]]})
            for b in partners.values():
                if b["idx"] != a["idx"] and is_candidate(a, b):
                    add(a, b)
    pairs.sort(key=lambda p: (p[0]["idx"], p[1]["idx"]))
    return pairs

# ---------------------------------------------------------------------------
# LLM adjudication
# ---------------------------------------------------------------------------
ADJUDICATION_INSTRUCTIONS = """You decide whether two database entries describe the SAME real-world boil water advisory.
Each entry was extracted from a news article by an LLM; fields may be missing or slightly wrong.
Return ONLY valid JSON: {"same_advisory": true|false, "confidence": 0.0-1.0,
"reason": "<=40 words", "merged": {object}|null}.

DECISION RULES:
- SAME if: same water system / utility and same affected area, with overlapping or
  adjacent date windows. Advisories typically last days to weeks; the same advisory
  reported twice usually has start dates within ~3 weeks of each other.
- An "advisory issued" article and an "advisory lifted" article about the same
  system days apart describe the SAME advisory.
- Dates months or years apart mean different advisories, no matter how similar
  the location. Adjacent dates across a year boundary (issued late December,
  lifted early January) can still be the same advisory.
- Different towns/utilities, or clearly different causes months apart, mean different advisories.
- Missing fields are not evidence against sameness; contradictory fields (different
  named utility, dates months apart) are.

If same_advisory is true, "merged" must be the best-estimate canonical record:
- start_date: earliest non-null start_date. end_date: latest non-null end_date
  (a stated lift date beats "still active"/null). backup_date: first non-null.
- location fields: the most specific non-null value for each of state, county,
  locality, utility_affected, PWS_ID.
- advisory_type: prefer a non-"unknown" value. reason: the most informative non-null.
- people_affected: the largest stated number, or null.
- source_urls: [url_a, url_b].
All dates YYYY-MM-DD or null. If same_advisory is false, "merged" must be null.
"""


def _fields_for_prompt(rec):
    raw = rec["raw"]
    return {
        "start_date": raw.get("start_date"),
        "end_date": raw.get("end_date"),
        "backup_date": raw.get("backup_date"),
        "state": raw.get("location_state"),
        "county": raw.get("location_county"),
        "locality": raw.get("location_locality"),
        "utility_affected": raw.get("location_utility_affected"),
        "PWS_ID": raw.get("location_PWS_ID"),
        "advisory_type": raw.get("advisory_type"),
        "reason": raw.get("reason"),
        "people_affected": raw.get("people_affected"),
        "source_type": raw.get("source_type"),
    }


def parse_same_advisory(value):
    """Strict verdict boolean: only a real true counts as true.

    bool("false") is True in Python, and the model sometimes returns
    strings despite the prompt; a string "false" must never merge.
    """
    if value is True:
        return True
    if isinstance(value, str):
        return value.strip().lower() in {"true", "yes"}
    return False


def parse_confidence(value):
    """Confidence as a float clamped to [0, 1]; junk becomes 0."""
    try:
        conf = float(value)
    except (TypeError, ValueError):
        return 0.0
    return min(1.0, max(0.0, conf))


def clean_verdict(verdict):
    """Normalize a raw LLM verdict dict, or None if it is not one.

    A malformed "merged" (string/list instead of an object) is
    dropped to None rather than crashing the run after paid calls.
    """
    if not isinstance(verdict, dict):
        return None
    merged = verdict.get("merged")
    return {
        "same_advisory": parse_same_advisory(verdict.get("same_advisory")),
        "confidence": parse_confidence(verdict.get("confidence")),
        "reason": str(verdict.get("reason") or ""),
        "merged": merged if isinstance(merged, dict) else None,
    }


def adjudicate_pair(client, model, a, b, texts):
    """Ask the LLM whether records a and b are the same advisory.

    Returns (verdict_dict, error). verdict_dict has same_advisory, confidence,
    reason, merged. On LLM failure returns (None, error_message).
    """
    ta = (texts.get(a["url"]) or "")[:TEXT_TRUNCATE]
    tb = (texts.get(b["url"]) or "")[:TEXT_TRUNCATE]
    user_block = (
        "ENTRY A:\n"
        f"Source URL: {a['url'] or '(unknown)'}\n"
        f"Extracted fields: {json.dumps(_fields_for_prompt(a), default=str)}\n"
        f"Article A text (truncated):\n{ta or '(no article text available -- decide from fields and URLs only)'}\n\n"
        "ENTRY B:\n"
        f"Source URL: {b['url'] or '(unknown)'}\n"
        f"Extracted fields: {json.dumps(_fields_for_prompt(b), default=str)}\n"
        f"Article B text (truncated):\n{tb or '(no article text available -- decide from fields and URLs only)'}\n\n"
        "Are A and B the same boil water advisory? Return ONLY the JSON."
    )
    try:
        response = client.responses.create(
            model=model,
            instructions=ADJUDICATION_INSTRUCTIONS,
            input=user_block,
        )
        text = (response.output_text or "").strip()
        text = re.sub(r"^```(?:json)?\s*", "", text)
        text = re.sub(r"\s*```$", "", text)
        m = re.search(r"\{.*\}", text, flags=re.S)
        if not m:
            return None, "LLM did not return JSON"
        verdict = clean_verdict(json.loads(m.group(0)))
        if verdict is None:
            return None, "LLM JSON was not an object"
        return verdict, None
    except Exception as e:  # network, auth, rate limits, bad JSON...
        return None, f"{type(e).__name__}: {e}"


# ---------------------------------------------------------------------------
# Union-find clustering + deterministic merge fallback
# ---------------------------------------------------------------------------
class UnionFind:
    def __init__(self):
        self.parent = {}
        self.size = {}

    def find(self, x):
        self.parent.setdefault(x, x)
        self.size.setdefault(x, 1)
        while self.parent[x] != x:
            self.parent[x] = self.parent[self.parent[x]]
            x = self.parent[x]
        return x

    def cluster_size(self, x):
        return self.size[self.find(x)]

    def union(self, a, b):
        ra, rb = self.find(a), self.find(b)
        if ra != rb:
            self.parent[rb] = ra
            self.size[ra] += self.size[rb]


def _longest_non_null(rows, col):
    best = None
    for r in rows:
        v = r.get(col)
        if v is None or (isinstance(v, float) and pd.isna(v)):
            continue
        v = str(v).strip()
        if v and (best is None or len(v) > len(best)):
            best = v
    return best


def _majority(rows, col, exclude={"unknown", ""}):
    vals = [str(r.get(col)).strip() for r in rows
            if r.get(col) is not None and str(r.get(col)).strip().lower() not in exclude
            and str(r.get(col)).strip().lower() != "nan"]
    return Counter(vals).most_common(1)[0][0] if vals else None


def deterministic_merge(rows):
    """Rule-based canonical record when the LLM merge is unavailable."""
    starts = [parse_date(r.get("start_date")) for r in rows]
    ends = [parse_date(r.get("end_date")) for r in rows]
    starts = [d for d in starts if d]
    ends = [d for d in ends if d]
    nums = []
    for r in rows:
        try:
            v = r.get("people_affected")
            if v is not None and str(v).strip().lower() not in {"", "nan", "null", "none"}:
                nums.append(float(v))
        except (ValueError, TypeError):
            pass
    backups = [parse_date(r.get("backup_date")) for r in rows]
    backups = [d for d in backups if d]
    merged = {
        "start_date": min(starts).isoformat() if starts else None,
        "end_date": max(ends).isoformat() if ends else None,
        # Earliest backup date, not first in row order.
        "backup_date": min(backups).isoformat() if backups else None,
        "location_state": _majority(rows, "location_state"),
        "location_county": _longest_non_null(rows, "location_county"),
        "location_locality": _longest_non_null(rows, "location_locality"),
        "location_utility_affected": _longest_non_null(rows, "location_utility_affected"),
        "location_PWS_ID": _longest_non_null(rows, "location_PWS_ID"),
        # "unknown", not blank, when every member is unknown.
        "advisory_type": _majority(rows, "advisory_type") or "unknown",
        "reason": _longest_non_null(rows, "reason"),
        "people_affected": int(max(nums)) if nums else None,
        "source_type": _majority(rows, "source_type") or "unknown",
    }
    return merged


def estimate_cost(n_pairs, model):
    """Rough adjudication cost in dollars, for the pre-run print."""
    return n_pairs * EST_COST_PER_PAIR.get(model, 0.0005)


def _money(amount):
    return f"${amount:,.2f}" if amount >= 0.01 else f"${amount:.4f}"


def pair_key(a, b):
    """Stable identity for a candidate pair, for the checkpoint.

    URLs when both are known (survives row reordering); row indexes
    otherwise.
    """
    if a["url"] and b["url"]:
        return "|".join(sorted((a["url"], b["url"])))
    return f"rows:{min(a['idx'], b['idx'])}:{max(a['idx'], b['idx'])}"


def load_checkpoint(path, model):
    """Paid verdicts from an earlier run, keyed by pair_key.

    Only verdicts bought with the same model are reused. Corrupt or
    partial lines (a crash mid-write) are skipped, not fatal.
    """
    verdicts = {}
    if not path or not os.path.exists(path):
        return verdicts
    with open(path, encoding="utf-8", errors="replace") as f:
        for line in f:
            try:
                rec = json.loads(line)
            except ValueError:
                continue
            if rec.get("model") != model or not rec.get("key"):
                continue
            verdict = clean_verdict(rec.get("verdict"))
            if verdict is not None:
                verdicts[rec["key"]] = verdict
    return verdicts


def append_checkpoint(path, model, key, verdict):
    """Record one paid verdict durably (flush + fsync per pair)."""
    if not path:
        return
    with open(path, "a", encoding="utf-8") as f:
        f.write(json.dumps({"key": key, "model": model,
                            "verdict": verdict}) + "\n")
        f.flush()
        os.fsync(f.fileno())


def _cell(value):
    """CSV-ready cell: None/NaN become "", everything else as-is."""
    if value is None or (isinstance(value, float) and pd.isna(value)):
        return ""
    return value


def _nonempty(value):
    return str(_cell(value)).strip().lower() not in {
        "", "nan", "null", "none"}


def cluster_row(members, llm_merged):
    """One output row for a cluster, fields from contributing members.

    The deterministic merge is the base; a paid LLM merge overlays
    its non-null fields. Columns outside the merge (publish_date,
    date_evidence, ...) come from the members that contributed the
    merged dates, not blindly from member row 0, so evidence quotes
    support the dates they sit next to.
    """
    rows = [m["raw"] for m in members]
    merged = deterministic_merge(rows)
    if llm_merged:
        loc = llm_merged.get("location")
        loc = loc if isinstance(loc, dict) else {}
        overlay = {
            "start_date": llm_merged.get("start_date"),
            "end_date": llm_merged.get("end_date"),
            "backup_date": llm_merged.get("backup_date"),
            "location_state": loc.get("state",
                                      llm_merged.get("location_state")),
            "location_county": loc.get("county",
                                       llm_merged.get("location_county")),
            "location_locality": loc.get(
                "locality", llm_merged.get("location_locality")),
            "location_utility_affected": loc.get(
                "utility_affected",
                llm_merged.get("location_utility_affected")),
            "location_PWS_ID": loc.get(
                "PWS_ID", llm_merged.get("location_PWS_ID")),
            "advisory_type": llm_merged.get("advisory_type"),
            "reason": llm_merged.get("reason"),
            "people_affected": llm_merged.get("people_affected"),
            "source_type": llm_merged.get("source_type"),
        }
        for key, value in overlay.items():
            if _nonempty(value):
                merged[key] = value
    if _nonempty(merged.get("location_state")):
        merged["location_state"] = (normalize_state(
            merged["location_state"]) or merged["location_state"])

    # Representative member: the one whose start date is the merged
    # start (else earliest dated, else first). Its URL becomes the
    # row's Source URL; source_urls still lists every member.
    def rep_key(m):
        start = m["start"].isoformat() if m["start"] else None
        return (start != merged.get("start_date"),
                start or "9999", m["idx"])
    rep = min(members, key=rep_key)

    row = {}
    for col in rows[0]:
        if col in merged:
            row[col] = _cell(merged[col])
        elif col == "Source URL":
            row[col] = rep["url"]
        elif col == "publish_date":
            pubs = [parse_date(r.get(col)) for r in rows]
            pubs = [d for d in pubs if d]
            row[col] = min(pubs).isoformat() if pubs else ""
        elif col in ("date_evidence", "date_notes"):
            # Evidence from members matching the merged dates first;
            # fall back to any member's, joined without duplicates.
            matching = [m["raw"] for m in members
                        if (m["start"] and m["start"].isoformat()
                            == merged.get("start_date"))
                        or (m["end"] and m["end"].isoformat()
                            == merged.get("end_date"))]
            seen, parts = set(), []
            for r in matching + rows:
                v = str(_cell(r.get(col))).strip()
                if _nonempty(v) and v not in seen:
                    seen.add(v)
                    parts.append(v)
            row[col] = " | ".join(parts)
        elif col == "multiple_advisories":
            row[col] = any(str(_cell(r.get(col))).strip().lower()
                           in {"true", "1", "yes"} for r in rows)
        else:
            # Any other column: representative's value, else the
            # first non-empty among members.
            value = rep["raw"].get(col)
            if not _nonempty(value):
                value = next((r.get(col) for r in rows
                              if _nonempty(r.get(col))), "")
            row[col] = _cell(value)
    for key, value in merged.items():
        row.setdefault(key, _cell(value))
    row["source_urls"] = "|".join(
        u for u in dict.fromkeys(m["url"] for m in members) if u)
    row["cluster_size"] = len(members)
    return row


# ---------------------------------------------------------------------------
# Main
# ---------------------------------------------------------------------------
def main():
    ap = argparse.ArgumentParser(description="Semantic dedup for BWA structured CSV.")
    ap.add_argument("--structured", required=True, help="Structured advisories CSV (flattened LLM output).")
    ap.add_argument("--texts", default=None, help="Raw article texts CSV with columns Link, Text.")
    ap.add_argument("--out", required=True, help="Deduped output CSV path.")
    ap.add_argument("--review", required=True, help="Human-review CSV path for unmerged pairs.")
    ap.add_argument("--model", default=DEFAULT_MODEL)
    ap.add_argument("--threshold", type=float, default=DEFAULT_THRESHOLD)
    ap.add_argument("--max-pairs", type=int, default=DEFAULT_MAX_PAIRS,
                    help=f"Cap LLM adjudications (default "
                         f"{DEFAULT_MAX_PAIRS}; 0 = no cap). Pairs past "
                         f"the cap go to the review CSV unadjudicated.")
    ap.add_argument("--dry-run", action="store_true",
                    help="Blocking + cost estimate only; no LLM calls.")
    ap.add_argument("--checkpoint", default=None,
                    help="JSONL checkpoint of paid adjudications "
                         "(default: <out>.adjudications.jsonl).")
    ap.add_argument("--no-checkpoint", action="store_true",
                    help="Do not read or write the adjudication checkpoint.")
    args = ap.parse_args()
    if args.max_pairs < 0:
        ap.error("--max-pairs must be >= 0")

    df = pd.read_csv(args.structured, encoding="utf-8-sig",
                     encoding_errors="replace")
    records = [to_record(row) for _, row in df.iterrows()]
    print(f"Loaded {len(records)} records from {args.structured}")

    texts = {}
    if args.texts:
        tdf = pd.read_csv(args.texts, encoding="utf-8-sig",
                          encoding_errors="replace")
        for _, r in tdf.iterrows():
            link = str(r.get("Link", "")).strip()
            if link and link.lower() != "nan":
                text = str(r.get("Text", ""))
                # Failed fetches store an empty Text, which pandas reads back as NaN.
                texts[link] = "" if text.lower() == "nan" else text
        print(f"Loaded article texts for {len(texts)} URLs from {args.texts}")

    pairs = generate_candidates(records)
    n_dateless = sum(1 for _, _, d in pairs if d)
    print(f"Blocking proposed {len(pairs)} candidate pairs ({n_dateless} involve a dateless record).")
    checkpoint = (None if args.no_checkpoint
                  else args.checkpoint or args.out + ".adjudications.jsonl")
    paid = load_checkpoint(checkpoint, args.model)
    # The cap bounds NEW adjudications (paid LLM calls) this run, not
    # total pairs: checkpoint hits are free, and counting them against
    # the cap would strand every pair past it until the cap is raised
    # past the whole queue, defeating the per-run cost bound.
    cap = args.max_pairs or len(pairs)
    to_adjudicate = []
    unadjudicated = []
    n_new = 0
    for a, b, dateless in pairs:
        if pair_key(a, b) in paid:
            to_adjudicate.append((a, b, dateless))
        elif n_new < cap:
            to_adjudicate.append((a, b, dateless))
            n_new += 1
        else:
            unadjudicated.append((a, b, dateless))
    print(f"Adjudication plan: {len(to_adjudicate)} pairs "
          f"({len(to_adjudicate) - n_new} already paid for in the "
          f"checkpoint, {n_new} new) on {args.model}, estimated "
          f"cost ~{_money(estimate_cost(n_new, args.model))} "
          f"(~{_money(estimate_cost(len(pairs), args.model))} for all "
          f"{len(pairs)} pairs; planning estimate only).")
    if unadjudicated:
        print(f"WARNING: --max-pairs {args.max_pairs} leaves "
              f"{len(unadjudicated)} candidate pairs unadjudicated. "
              f"They will be written to the review CSV; the deduped "
              f"output is NOT complete until they are adjudicated "
              f"(re-run to adjudicate the next batch; the checkpoint "
              f"reuses verdicts already paid for).")
    if args.dry_run:
        print("Dry run: stopping before LLM adjudication.")
        return 0

    client = None
    if n_new:
        if not os.getenv("OPEN_AI_API_KEY"):
            print("OPEN_AI_API_KEY is not set; cannot adjudicate "
                  f"{n_new} new pairs. Set it in .env, or use "
                  "--dry-run.", file=sys.stderr)
            return 1
        from openai import OpenAI
        client = OpenAI(api_key=os.getenv("OPEN_AI_API_KEY"))

    uf = UnionFind()
    # Paid merges keyed by the pair that produced them, never by
    # union-find root: roots change as clusters grow, and a merge
    # keyed by an old root would be orphaned. At collapse time each
    # cluster picks the best merge among its own pairs.
    pair_merges = {}     # (idx_a, idx_b) -> (confidence, merged dict)
    review_rows = []
    review_idx = set()

    def to_review(a, b, dateless, reason):
        review_rows.append({"row_a": a["idx"], "row_b": b["idx"],
                            "url_a": a["url"], "url_b": b["url"],
                            "reason": reason, "dateless_pair": dateless})
        review_idx.update((a["idx"], b["idx"]))

    for a, b, dateless in unadjudicated:
        to_review(a, b, dateless,
                  "not adjudicated: --max-pairs cap reached")
    for n, (a, b, dateless) in enumerate(to_adjudicate, 1):
        key = pair_key(a, b)
        if key in paid:
            verdict, err = paid[key], None
        else:
            verdict, err = adjudicate_pair(client, args.model, a, b, texts)
            if not err:
                append_checkpoint(checkpoint, args.model, key, verdict)
        tag = f"pair {n}/{len(to_adjudicate)} (rows {a['idx']},{b['idx']})"
        if err:
            print(f"  {tag}: LLM FAILED ({err}) -> review")
            to_review(a, b, dateless, f"LLM error: {err}")
            continue
        conf = verdict["confidence"]
        print(f"  {tag}: same={verdict['same_advisory']} conf={conf:.2f} -- {verdict['reason'][:80]}")
        if verdict["same_advisory"] and conf >= args.threshold and not dateless:
            # Transitive-chaining guard: A=B, B=C, ... must not
            # collapse a town's recurring advisories into one
            # mega-cluster without a human looking at it.
            if (uf.find(a["idx"]) != uf.find(b["idx"])
                    and uf.cluster_size(a["idx"])
                    + uf.cluster_size(b["idx"]) > MAX_CLUSTER_SIZE):
                to_review(a, b, dateless,
                          f"{verdict['reason']} [merge held: cluster "
                          f"would exceed {MAX_CLUSTER_SIZE} records]")
                continue
            uf.union(a["idx"], b["idx"])
            if verdict.get("merged"):
                pair_merges[(a["idx"], b["idx"])] = (conf,
                                                     verdict["merged"])
        elif verdict["same_advisory"]:  # only review plausible merges
            why = ("dateless pair held for review" if dateless
                   else f"conf={conf:.2f} below threshold")
            to_review(a, b, dateless, f"{verdict['reason']} [{why}]")

    # Collapse clusters.
    clusters = defaultdict(list)
    for r in records:
        clusters[uf.find(r["idx"])].append(r)

    out_rows = []
    for root, members in clusters.items():
        member_idx = {m["idx"] for m in members}
        # Best paid merge among this cluster's own pairs (stable
        # across root changes because it is keyed by pair).
        best = None
        for (ia, ib), (conf, merged) in pair_merges.items():
            if ia in member_idx and ib in member_idx:
                if best is None or conf > best[0]:
                    best = (conf, merged)
        if len(members) == 1:
            row = {k: _cell(v) for k, v in members[0]["raw"].items()}
            row["source_urls"] = members[0]["url"]
            row["cluster_size"] = 1
            row["dedup_confidence"] = ""
            # A singleton that appears in a review pair (held merge,
            # cap, LLM error) still needs a human glance.
            row["needs_review"] = members[0]["idx"] in review_idx
        else:
            llm_merged = best[1] if best else None
            row = cluster_row(members, llm_merged)
            row["dedup_confidence"] = best[0] if best else "rule-based"
            # Rule-based merges always want a human glance, as does
            # any cluster touched by a review pair (e.g. only one of
            # its pairs was adjudicated, or a chaining hold).
            row["needs_review"] = (best is None
                                   or bool(member_idx & review_idx))
        out_rows.append(row)

    out_df = pd.DataFrame(out_rows) if out_rows else pd.DataFrame()
    # Keep original column order, then the new dedup columns.
    new_cols = ["source_urls", "cluster_size", "dedup_confidence", "needs_review"]
    cols = [c for c in df.columns if c in out_df.columns]
    cols += [c for c in out_df.columns if c not in cols and c not in new_cols]
    cols += [c for c in new_cols if c in out_df.columns]
    for c in new_cols:
        if c not in out_df.columns:
            out_df[c] = ""
            cols.append(c)
    out_df[cols].to_csv(args.out, index=False)
    pd.DataFrame(review_rows, columns=["row_a", "row_b", "url_a", "url_b",
                                       "reason", "dateless_pair"]).to_csv(args.review, index=False)
    n_merged = sum(1 for r in out_rows if r.get("cluster_size", 1) > 1)
    print(f"\nDone: {len(out_rows)} advisory clusters from {len(records)} rows "
          f"({n_merged} merged clusters, {len(review_rows)} pairs need review).")
    if unadjudicated:
        print(f"WARNING: {len(unadjudicated)} candidate pairs were NOT "
              f"adjudicated (--max-pairs cap); they are in {args.review}. "
              f"{args.out} is not a complete dedupe until they are run.")
    print(f"Wrote {args.out} and {args.review}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
