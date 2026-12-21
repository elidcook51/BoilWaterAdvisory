"""LLM extraction: turn fetched article texts into structured advisory rows.

Reads texts.csv (Link, Loaded, Text, publish_date, source) as a stream,
sends each gate-passing loaded article to the LLM, and appends one
flattened row per advisory to structured.csv. Re-runs are safe: URLs
already in structured.csv are never sent again, all-null LLM results
are logged separately, and failed articles stay retryable until their
attempt cap is reached.

Before any LLM call, a cheap weighted content gate screens the fetched
text (see score_content for the table): exact advisory phrases score
highest, generic boil+water wording scores less, and known junk
(recipes, water parks, drink-driving) scores negative. Score >= 4
passes to the LLM; 2-3 goes to a review log for hand-tuning; below 2 is
rejected. Pass --no-gate to disable it. The gate only buys an LLM call,
it never decides an advisory exists.

Gate verdicts are stamped with the gate version and a hash of the text
they were made on. A verdict is only reused while both still match, so
tuning the gate or recovering better text in the archive pass causes
re-evaluation instead of being silently ignored; --regate forces it.
Already-extracted articles are exempt from re-evaluation and are never
re-billed. Quality checks run before scoring: texts under 300 chars are
rejected; texts over ~50,000 chars are flagged for review unless their
score is already in the reject band; a line repeated >= 5 times means
the extraction partly failed, but when the slug or text carries an
advisory phrase the repeated line is stripped and the article is scored
normally rather than thrown away. Challenge/paywall pages are BLOCKED,
not gate-rejected, so retry decisions can tell them apart; weak
challenge markers inside a long article, and a subscribe footer on a
short complete advisory, do not count as blocked. "No boil water
advisory" stories are rejected or flagged instead of passing on the
phrase they negate. Language is checked with langdetect (seeded, so
calls are deterministic) only on pass/review texts.

Near-duplicates are caught before the LLM with a 64-bit SimHash
(Hamming distance <= 3, banded lookup). Only an exact fingerprint match
(distance 0, a true syndicated copy) is dropped as a duplicate; a near
match at distance 1-3 goes to the review log for a hand check. An
article never matches itself. Gate-only fingerprints live in a
gate_simhash[_suffix].json sidecar and extraction fingerprints in
simhash[_suffix].json, both next to the texts file and both versioned;
an extraction fingerprint is only recorded after the article was
successfully extracted (or returned all-null), so a failed LLM call
never turns into a permanent duplicate. An old-format sidecar is
ignored and backed up before being replaced, never silently misread.

--gate-only runs the gate with no LLM calls at all (and no API key
needed): it writes gate_passed[_suffix].csv, gate_rejected[_suffix].csv,
gate_review[_suffix].csv, gate_blocked[_suffix].csv and
gate_duplicates[_suffix].csv next to the output (the suffix comes from
the texts filename, e.g. texts_full.csv -> gate_passed_full.csv), and
does not touch structured.csv. A normal run writes the same verdicts as
extract_rejected.csv, extract_review.csv, extract_blocked.csv and
extract_duplicates.csv, plus extract_failures.csv (LLM failures with
attempt counts) and extract_non_advisory.csv (all-null results). Gate
log rows carry url, verdict details, gate_version, text_hash and
logged_at; the latest row for a URL is its current verdict.

Extraction sends the JSON schema through structured outputs and
validates the result (nested fields, enums, date formats,
people_affected) before anything is written; malformed output is a
logged, bounded-retry failure, never a structured.csv row. Failures
back off, auth errors stop the run, and repeated rate/transient
failures trip a small circuit breaker. --max-articles and
--max-cost-usd cap spend for the run; --limit counts newly evaluated
articles, so repeated runs page through the corpus in batches.
structured.csv always uses the fixed schema column set; a corrupt or
foreign-header file stops the run with an error instead of triggering
re-billing and headerless appends.
"""

import argparse
import csv
import hashlib
import json
import math
import os
import re
import sys
import time
import warnings
from collections import Counter
from copy import deepcopy
from datetime import datetime, timezone
from pathlib import Path

try:
    from openai import OpenAI
except ImportError:  # gate-only runs do not need the SDK installed
    OpenAI = None

_HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(_HERE))
try:
    import config
except ImportError:
    sys.path.insert(0, str(_HERE.parent / "bwa_pipeline"))
    import config

BOIL_WATER_STRUCTURE_V2 = {
    'type': 'object',
    'properties': {
        'publish_date': {'type': ['string', 'null']},
        'start_date': {'type': ['string', 'null']},
        'end_date': {'type': ['string', 'null']},
        'backup_date': {'type': ['string', 'null']},
        'backup_date_note': {'type': ['string', 'null']},
        'date_evidence': {
            'type': 'object',
            'properties': {
                'start_date': {'type': ['string', 'null']},
                'end_date': {'type': ['string', 'null']},
                'backup_date': {'type': ['string', 'null']},
            },
            'required': ['start_date', 'end_date', 'backup_date'],
        },
        'date_notes': {'type': ['string', 'null']},
        'multiple_advisories': {'type': 'boolean'},
        'location': {
            'type': 'object',
            'properties': {
                'state': {'type': ['string', 'null']},
                'county': {'type': ['string', 'null']},
                'locality': {'type': ['string', 'null']},
                'utility_affected': {'type': ['string', 'null']},
                'PWS_ID': {'type': ['string', 'null']},
            },
            'required': ['state', 'county', 'locality', 'utility_affected',
                         'PWS_ID'],
        },
        'advisory_type': {
            'type': 'string',
            'enum': ['emergency', 'planned', 'unknown'],
        },
        'reason': {'type': ['string', 'null']},
        'people_affected': {'type': ['number', 'null']},
        'source_type': {
            'type': 'string',
            'enum': ['government website', 'utility website',
                     'government Facebook', 'utility Facebook', 'media',
                     'other', 'unknown'],
        },
    },
    'required': [
        'publish_date', 'start_date', 'end_date', 'backup_date',
        'backup_date_note', 'date_evidence', 'date_notes',
        'multiple_advisories', 'location', 'advisory_type', 'reason',
        'people_affected', 'source_type',
    ],
}

EXTRACTION_INSTRUCTIONS = """You extract structured data about ONE boil water advisory from a news article.
Return ONLY valid JSON matching the schema exactly. No prose, no code fences, no comments.
If a field is not stated in the article, use null. Never invent dates, places, or numbers.

You are given ARTICLE METADATA (publish date and source URL) separately from the article text.
- Echo the provided publish_date back in the publish_date field. Do NOT re-derive it from the text.
  If no publish date was provided, use null.
- Use publish_date ONLY to resolve relative date expressions in the text:
  "yesterday" = publish_date minus 1 day; "last Tuesday" = the most recent Tuesday
  strictly before publish_date; "effective immediately" / "today" = publish_date.
  If publish_date is null, leave relative dates as null rather than guessing.

DATE RULES (read carefully -- the old prompt failed here):
- start_date: the date the advisory TOOK EFFECT. Prefer an explicitly stated effective
  date ("effective March 3", "beginning Monday"). If the article only gives the
  announcement/issue date, use that date and say so in date_notes.
- end_date: the date the advisory was LIFTED or ended ("lifted on Friday",
  "rescinded March 10"). If the article says the advisory is still active
  ("until further notice", "remains in effect", present tense with no end date),
  use null. NEVER use the publish_date as the end_date.
- backup_date: ONLY a date explicitly tied to THIS advisory's timing that is NEITHER
  the start NOR the end. Allowed: a water-retest/results date, a public meeting date
  about the advisory, or the date of a PREVIOUS related advisory (previous-advisory
  dates go here, never in start_date). If no such date is stated, use null.
  backup_date is NEVER the publish date.
- backup_date_note: at most 12 words saying what backup_date refers to
  (e.g. "water retest date", "date of previous advisory"), or null.
- date_evidence: for EACH of start_date, end_date, backup_date that is not null,
  a verbatim quote of at most 25 words from the article supporting that date.
  If you cannot quote supporting text, the date must be null.
- date_notes: caveats, e.g. "start_date is the announcement date; effective date
  not stated". Null if none.
- All dates must be YYYY-MM-DD.

OTHER RULES:
- advisory_type: "emergency" for advisories responding to a sudden event (pipe burst,
  pressure loss, contamination found); "planned" for scheduled work (construction,
  maintenance); "unknown" otherwise.
- location: fill state/county/locality/utility_affected/PWS_ID only with what the
  article states. Do not expand abbreviations into guesses; do not infer the county
  from the city unless the article names it.
- people_affected: a number only (e.g. 2000 for "about 2,000 residents"). Null if
  not stated ("hundreds" -> null, note it in date_notes is wrong place -- just null).
- source_type: classify the article's publisher.
- If the article is NOT about a boil water advisory, return null for every
  nullable field, multiple_advisories=false, advisory_type="unknown" and
  source_type="unknown", but still follow the schema exactly.
- If the article describes MORE THAN ONE distinct advisory (different towns and/or
  different dates), extract the FIRST/main one and set multiple_advisories=true.

EXAMPLE:
Article publish date: 2025-03-05. Source: local news site.
Article text: "The City of Springfield issued a precautionary boil water advisory
for the north side on Tuesday after a water main break on Elm Street. About 2,000
residents are affected. Officials say the advisory will remain in effect until
further notice. Water samples will be retested on Friday."

Correct output:
{"publish_date": "2025-03-05", "start_date": "2025-03-04", "end_date": null,
"backup_date": "2025-03-07", "backup_date_note": "water retest date",
"date_evidence": {"start_date": "issued a precautionary boil water advisory for the north side on Tuesday",
"end_date": null, "backup_date": "Water samples will be retested on Friday"},
"date_notes": null, "multiple_advisories": false,
"location": {"state": null, "county": null, "locality": "Springfield",
"utility_affected": null, "PWS_ID": null},
"advisory_type": "emergency", "reason": "water main break on Elm Street",
"people_affected": 2000, "source_type": "media"}

Note: "Tuesday" resolved against publish_date 2025-03-05 (a Wednesday) -> 2025-03-04.
"until further notice" -> end_date null, NOT the publish date. The retest Friday ->
backup_date with a note. State left null because the article never names it.
"""

# Bump this whenever gate weights or gate logic change. Verdicts logged
# under an older version are re-evaluated instead of reused.
GATE_VERSION = "5.0"
PASS_THRESHOLD = 4
REVIEW_THRESHOLD = 2
MAX_TEXT_CHARS = 50000
MAX_LLM_TEXT_CHARS = 24000
DEFAULT_COST_PER_ARTICLE = 0.0003
_REPEATED_LINE_THRESHOLD = 5
_LANG_CONFIDENCE = 0.90
_SIMHASH_MAX_DISTANCE = 3
_SIMHASH_FORMAT_VERSION = 2


def flatten_dict(d, parent_key="", sep="_"):
    items = {}
    for k, v in d.items():
        new_key = f"{parent_key}{sep}{k}" if parent_key else k
        if isinstance(v, dict):
            items.update(flatten_dict(v, new_key, sep))
        else:
            items[new_key] = v
    return items


def _empty_columns():
    """The fixed structured.csv column set, from the schema definition."""
    record = {k: None for k in BOIL_WATER_STRUCTURE_V2["required"]}
    record["date_evidence"] = {k: None for k in
                               ("start_date", "end_date", "backup_date")}
    record["location"] = {k: None for k in
                          ("state", "county", "locality",
                           "utility_affected", "PWS_ID")}
    return list(flatten_dict(record).keys()) + ["Source URL"]


STRUCTURED_COLUMNS = _empty_columns()


def _strict_schema(schema):
    """Copy of the schema in the form structured outputs requires."""
    strict = deepcopy(schema)

    def walk(node):
        if isinstance(node, dict):
            if node.get("type") == "object" and "properties" in node:
                node["additionalProperties"] = False
                node["required"] = list(node["properties"])
            for value in node.values():
                walk(value)
        elif isinstance(node, list):
            for value in node:
                walk(value)

    walk(strict)
    return strict


def _valid_date(value):
    if not isinstance(value, str):
        return False
    if not re.fullmatch(r"\d{4}-\d{2}-\d{2}", value):
        return False
    try:
        datetime.strptime(value, "%Y-%m-%d")
    except ValueError:
        return False
    return True


def _normalize_publish_date(value):
    """Known publish date as YYYY-MM-DD, or None if unusable."""
    if value is None:
        return None
    text = str(value).strip()[:10]
    return text if _valid_date(text) else None


def _clean_string(value, field):
    if value is None:
        return None
    if not isinstance(value, str):
        raise ValueError(f"{field} must be a string or null")
    return value.strip() or None


def validate_record(data, publish_date=None):
    """Validate one LLM record against the schema; return a clean copy.

    Nested fields, enums, date formats and people_affected are all
    checked. The known publish_date always wins over the model's echo.
    Raises ValueError describing the first problem found.
    """
    if not isinstance(data, dict):
        raise ValueError("LLM output is not a JSON object")
    required = BOIL_WATER_STRUCTURE_V2["required"]
    missing = [k for k in required if k not in data]
    extra = [k for k in data if k not in required]
    if missing:
        raise ValueError(f"LLM JSON missing keys: {missing}")
    if extra:
        raise ValueError(f"LLM JSON has unexpected keys: {extra}")

    record = {}
    known_publish = _normalize_publish_date(publish_date)
    if known_publish is not None:
        record["publish_date"] = known_publish
    elif data["publish_date"] is None:
        record["publish_date"] = None
    elif _valid_date(data["publish_date"]):
        record["publish_date"] = data["publish_date"]
    else:
        raise ValueError("publish_date is not YYYY-MM-DD or null")

    for field in ("start_date", "end_date", "backup_date"):
        value = data[field]
        if value is not None and not _valid_date(value):
            raise ValueError(f"{field} is not YYYY-MM-DD or null: {value!r}")
        record[field] = value
    record["backup_date_note"] = _clean_string(data["backup_date_note"],
                                               "backup_date_note")

    evidence = data["date_evidence"]
    if not isinstance(evidence, dict):
        raise ValueError("date_evidence must be an object")
    evidence_fields = ("start_date", "end_date", "backup_date")
    if set(evidence) != set(evidence_fields):
        raise ValueError("date_evidence must have exactly start_date, "
                         "end_date and backup_date")
    record["date_evidence"] = {}
    for field in evidence_fields:
        quote = _clean_string(evidence[field], f"date_evidence.{field}")
        if record[field] is not None and not quote:
            raise ValueError(f"{field} has no supporting date_evidence")
        if record[field] is None and quote:
            raise ValueError(f"date_evidence.{field} given for a null date")
        record["date_evidence"][field] = quote

    record["date_notes"] = _clean_string(data["date_notes"], "date_notes")
    if not isinstance(data["multiple_advisories"], bool):
        raise ValueError("multiple_advisories must be a boolean")
    record["multiple_advisories"] = data["multiple_advisories"]

    location = data["location"]
    if not isinstance(location, dict):
        raise ValueError("location must be an object")
    location_fields = ("state", "county", "locality", "utility_affected",
                       "PWS_ID")
    if set(location) != set(location_fields):
        raise ValueError("location must have exactly state, county, "
                         "locality, utility_affected and PWS_ID")
    record["location"] = {
        field: _clean_string(location[field], f"location.{field}")
        for field in location_fields
    }

    if data["advisory_type"] not in ("emergency", "planned", "unknown"):
        raise ValueError(f"bad advisory_type: {data['advisory_type']!r}")
    record["advisory_type"] = data["advisory_type"]
    record["reason"] = _clean_string(data["reason"], "reason")

    people = data["people_affected"]
    if people is not None:
        if isinstance(people, bool) or not isinstance(people, (int, float)):
            raise ValueError("people_affected must be a number or null")
        if not math.isfinite(people) or people < 0:
            raise ValueError("people_affected must be finite and >= 0")
        people = int(people) if float(people).is_integer() else people
    record["people_affected"] = people

    source_types = ("government website", "utility website",
                    "government Facebook", "utility Facebook", "media",
                    "other", "unknown")
    if data["source_type"] not in source_types:
        raise ValueError(f"bad source_type: {data['source_type']!r}")
    record["source_type"] = data["source_type"]
    return {field: record[field] for field in required}


def _is_all_null(record):
    """True when the LLM found no advisory in the article at all."""
    if record["multiple_advisories"]:
        return False
    if any(record[field] is not None for field in
           ("start_date", "end_date", "backup_date", "reason",
            "people_affected")):
        return False
    return all(value is None for value in record["location"].values())


def extract_advisory(client, article_text, publish_date=None,
                     source_url=None, model="gpt-4.1-nano",
                     max_chars=MAX_LLM_TEXT_CHARS):
    """Extract one advisory record from article text.

    The JSON schema is sent through structured outputs and the result
    is fully validated before returning. Article text is truncated to
    max_chars so a swallowed front page cannot blow up the bill.
    Raises ValueError if the output is not valid schema JSON; API
    errors propagate unchanged for the caller to classify.
    """
    text = (article_text or "")[:max_chars]
    user_block = (
        f"Article publish date (metadata): {publish_date}\n"
        f"Article source URL (metadata): {source_url}\n\n"
        f"Article text:\n{text}\n\n"
        "Extract the advisory as per the instructions and schema."
    )
    response = client.responses.create(
        model=model,
        instructions=EXTRACTION_INSTRUCTIONS,
        input=user_block,
        text={"format": {"type": "json_schema",
                         "name": "boil_water_advisory",
                         "strict": True,
                         "schema": _strict_schema(BOIL_WATER_STRUCTURE_V2)}},
    )
    raw = response.output_text or ""
    # Defensive: strip code fences if the model adds them anyway.
    raw = re.sub(r"^```(?:json)?\s*", "", raw.strip())
    raw = re.sub(r"\s*```$", "", raw)
    m = re.search(r"\{.*\}", raw, flags=re.S)
    if not m:
        raise ValueError("LLM did not return JSON.")
    try:
        data = json.loads(m.group(0))
    except json.JSONDecodeError as e:
        raise ValueError(f"LLM returned malformed JSON: {e}") from e
    return validate_record(data, publish_date=publish_date)


def _error_details(exc):
    """Classify an extraction failure: (category, status, retry_after)."""
    status = getattr(exc, "status_code", None)
    if status is None:
        status = getattr(getattr(exc, "response", None), "status_code", None)
    retry_after = None
    headers = getattr(getattr(exc, "response", None), "headers", None)
    if headers:
        try:
            retry_after = float(headers.get("retry-after"))
        except (TypeError, ValueError, AttributeError):
            retry_after = None
    name = type(exc).__name__
    if status in (401, 403) or name in ("AuthenticationError",
                                        "PermissionDeniedError"):
        return "auth", status, retry_after
    if status == 429 or name == "RateLimitError":
        return "rate", status, retry_after
    if isinstance(exc, ValueError):
        return "validation", status, retry_after
    if status in (408, 409, 425) or (isinstance(status, int)
                                     and status >= 500) \
            or "Timeout" in name or "Connection" in name:
        return "transient", status, retry_after
    return "unknown", status, retry_after


# Content-gate scoring (weights are starting points to tune on the
# gate-test files; bump GATE_VERSION when they change).
_STRONG_PHRASES_5 = ("boil water advisory", "boil-water advisory",
                     "precautionary boil water")
_STRONG_PHRASES_4 = ("boil water notice", "boil water order",
                     "boil advisory")
# Exact advisory wording. Presence protects against the recipe penalty
# and rescues repeated-line articles; it does not add score by itself.
_ADVISORY_PHRASES = _STRONG_PHRASES_5 + _STRONG_PHRASES_4 + (
    "boil water alert", "drinking water advisory", "water advisory",
    "do not drink")
_RECIPE_PHRASES = ("bring water to a boil", "boil the water",
                    "bring it to a boil", "bring to a boil", "to a boil",
                    "boiling water", "water is boiling", "water boiler")
_JUNK_PHRASES = ("water park", "bottled water", "waterfront",
                 "drink-driving")
_WATER_CONTEXT_WORDS = ("advisory", "notice", "warning", "lifted",
                        "rescinded")
_NEGATION_PATTERNS = (
    re.compile(r"\bno boil[ -]water advisory\b"),
    re.compile(r"\bno boil advisory\b"),
    re.compile(r"\bboil[ -]water advisory (?:has |was |is )?not "
               r"(?:issued|needed|required)\b"),
    re.compile(r"\bnot under a boil[ -]water advisory\b"),
    re.compile(r"\bno (?:boil[ -]water )?advisory (?:has been |was )?"
               r"issued\b"),
)
# Challenge-specific phrases only: a real article may mention Cloudflare
# the company, so the bare word is not a marker. The weak markers also
# occur in ordinary prose, so they only count on short texts.
_CLOUDFLARE_STRONG = ("checking your browser", "cf-chl-",
                      "verify you are human",
                      "performance & security by cloudflare")
_CLOUDFLARE_WEAK = ("just a moment", "ray id")
_PAYWALL_PHRASES = ("subscribe to continue", "subscribe to read",
                    "to continue reading", "sign up to continue",
                    "this article is for subscribers",
                    "subscription required")
_PAYWALL_LONG_TEXT = 2000


def _has_word(text, word):
    """True when word occurs as a whole word, not part of a longer one."""
    return re.search(r"\b" + re.escape(word) + r"\b", text) is not None


def _same_sentence(low, word_a, word_b):
    """True when both words occur in one sentence of the lowered text.

    Word-boundary matching: "boiling" and "boiler" do not count as
    "boil", so a recipe ("when boiling") or an appliance manual
    ("water boiler") does not earn the boil+water signal.
    """
    for sentence in re.split(r"[.!?\n]+", low):
        if _has_word(sentence, word_a) and _has_word(sentence, word_b):
            return True
    return False


def _url_path(url):
    path = re.sub(r"^https?://[^/]+", "", str(url or "").lower())
    return re.split(r"[?#]", path)[0]


def _has_advisory_phrase(low):
    return any(phrase in low for phrase in _ADVISORY_PHRASES)


def _negation_hit(text):
    low = re.sub(r"[-_/]+", " ", (text or "").lower())
    return any(pattern.search(low) for pattern in _NEGATION_PATTERNS)


def score_content(text, url=None, title=None):
    """Score fetched text for how much it reads like a water advisory.

    Returns (score, band, matched_signals), where band is "pass"
    (score >= 4), "review" (2-3) or "reject" (below 2), and
    matched_signals is a list like ["phrase:boil water advisory:+5"].
    url feeds the slug signal ("boil" in the URL path, query excluded);
    title feeds the title signal. texts.csv has no title column, so
    callers pass title=None unless the input file carries one.

    Scoring table:
      +5  "boil water advisory" / "boil-water advisory" /
          "precautionary boil water" (first match only)
      +4  "boil water notice" / "boil water order" / "boil advisory"
          (first match only)
      +4  "do not drink" + "water"
      +2  "boil" + "water" in the same sentence (whole words only:
          "boiling" / "boiler" do not count)
      +2  "water" + ("advisory" / "notice" / "warning" / "lifted" /
          "rescinded") as whole words
      +2  URL slug contains "boil" (whole word, path only)
      +1  title contains "boil" (whole word)
      -4  recipe / appliance phrasing, applied only when no exact
          advisory phrase matched: a real advisory that tells people
          to "boil the water" must not be penalised for its own
          instructions, while a recipe with only weak +2 signals
          still gets the -4
      -3  junk class ("water park" / "bottled water" / "waterfront" /
          "drink-driving", or "drinking water" as the only water
          mention), applied once and only when no positive advisory
          signal matched. A real advisory routinely says "use bottled
          water", so an unconditional -3 would reject real advisories
          that score on weak signals.
    Signals stack: a text reading "precautionary boil water advisory"
    scores 5 + 2 (same sentence) + 2 (water + advisory) = 9.
    """
    low = (text or "").lower()
    score = 0
    signals = []
    strong = False
    for phrase in _STRONG_PHRASES_5:
        if phrase in low:
            score += 5
            signals.append(f"phrase:{phrase}:+5")
            strong = True
            break
    for phrase in _STRONG_PHRASES_4:
        if phrase in low:
            score += 4
            signals.append(f"phrase:{phrase}:+4")
            strong = True
            break
    if "do not drink" in low and _has_word(low, "water"):
        score += 4
        signals.append("do-not-drink+water:+4")
        strong = True
    if _same_sentence(low, "boil", "water"):
        score += 2
        signals.append("boil+water same sentence:+2")
    if _has_word(low, "water") and any(_has_word(low, word)
                                       for word in _WATER_CONTEXT_WORDS):
        score += 2
        signals.append("water+advisory-word:+2")
    if url and _has_word(_url_path(url), "boil"):
        score += 2
        signals.append("url slug contains boil:+2")
    if title and _has_word(str(title).lower(), "boil"):
        score += 1
        signals.append("title contains boil:+1")
    positive = score  # positive signals only; recipe/junk come next
    if not strong and not _has_advisory_phrase(low):
        for phrase in _RECIPE_PHRASES:
            if phrase in low:
                score -= 4
                signals.append(f"recipe:{phrase}:-4")
                break
    junk_hit = None
    if positive == 0:
        for phrase in _JUNK_PHRASES:
            if phrase in low:
                junk_hit = phrase
                break
        if junk_hit is None and "drinking water" in low:
            junk_hit = "drinking water (only water mention)"
    if junk_hit is not None:
        score -= 3
        signals.append(f"junk:{junk_hit}:-3")
    if score >= PASS_THRESHOLD:
        band = "pass"
    elif score >= REVIEW_THRESHOLD:
        band = "review"
    else:
        band = "reject"
    return score, band, signals


def passes_content_gate(text):
    """Cheap pre-LLM screen: does this fetched text read like a water advisory?

    Compatibility wrapper around score_content: True when the text
    scores >= 4. Kept because older tests call it; new code should use
    score_content so the url/title signals and the review band work.
    """
    return score_content(text)[0] >= PASS_THRESHOLD


def detect_blocked(text, score=None):
    """Challenge/paywall detection. Returns (blocked, marker).

    A text is BLOCKED, not gate-rejected, when it is a challenge page
    or paywall shell with no substantial article body. Weak challenge
    markers ("just a moment", "ray id") inside a long article are
    prose, not a challenge, and a subscribe footer on a short complete
    advisory does not make it a paywall shell. The distinction matters
    for retry decisions: a blocked page may fetch fine later, a
    rejected one will not.
    """
    text = text or ""
    low = text.lower()
    for marker in _CLOUDFLARE_STRONG:
        if marker in low:
            return True, marker
    advisory = _has_advisory_phrase(low)
    if len(text) < _PAYWALL_LONG_TEXT:
        for marker in _CLOUDFLARE_WEAK:
            if marker in low and not (advisory
                                      and len(text) >= 500):
                return True, marker
        for phrase in _PAYWALL_PHRASES:
            if phrase in low and not (advisory
                                      and len(text) >= 500):
                return True, phrase
    return False, None


def find_repeated_line(text, threshold=_REPEATED_LINE_THRESHOLD):
    """Most-repeated non-empty line, or (None, 0).

    When one line repeats >= 5 times the extraction partly failed
    (usually navigation or a subscribe banner that was not stripped).
    """
    counts = Counter(line.strip() for line in (text or "").splitlines()
                     if line.strip())
    common = counts.most_common(1)
    if common and common[0][1] >= threshold:
        return common[0]
    return None, 0


def _strip_repeated_lines(text, threshold=_REPEATED_LINE_THRESHOLD):
    """Remove every line repeated >= threshold times.

    Returns (cleaned_text, [(line, count), ...]).
    """
    lines = (text or "").splitlines()
    counts = Counter(line.strip() for line in lines if line.strip())
    repeated = [(line, count) for line, count in counts.most_common()
                if count >= threshold]
    if not repeated:
        return text or "", []
    drop = {line for line, _ in repeated}
    cleaned = "\n".join(line for line in lines
                        if line.strip() not in drop)
    return cleaned, repeated


_LANGDETECT_WARNED = False


def check_language(text):
    """Language check on text that already passed or is under review.

    Returns (keep, lang, probability). Keeps English and
    unknown/low-confidence detections; drops only confident
    non-English (probability >= 0.90). langdetect is seeded so calls
    are deterministic. If langdetect is not installed, warns once and
    keeps everything rather than crashing.
    """
    global _LANGDETECT_WARNED
    try:
        from langdetect import DetectorFactory, detect_langs
    except ImportError:
        if not _LANGDETECT_WARNED:
            warnings.warn("langdetect is not installed; skipping "
                          "language check (add langdetect to "
                          "requirements.txt)")
            _LANGDETECT_WARNED = True
        return True, None, None
    DetectorFactory.seed = 0
    try:
        langs = detect_langs((text or "")[:20000])
    except Exception:
        return True, None, None
    if not langs:
        return True, None, None
    top = langs[0]
    if top.lang == "en" or top.prob < _LANG_CONFIDENCE:
        return True, top.lang, float(top.prob)
    return False, top.lang, float(top.prob)


def simhash64(text):
    """64-bit SimHash of normalized extracted text (word unigrams)."""
    tokens = Counter(re.findall(r"[a-z0-9]+", (text or "").lower()))
    vector = [0] * 64
    for token, weight in tokens.items():
        value = int.from_bytes(
            hashlib.md5(token.encode("utf-8")).digest()[:8], "little")
        for bit in range(64):
            vector[bit] += weight if (value >> bit) & 1 else -weight
    fingerprint = 0
    for bit in range(64):
        if vector[bit] > 0:
            fingerprint |= 1 << bit
    return fingerprint


def hamming_distance(a, b):
    """Number of differing bits between two fingerprints."""
    return bin(a ^ b).count("1")


class SimHashIndex:
    """Banded SimHash lookup: 4 x 16-bit bands over the 64-bit hash.

    A new fingerprint only needs checking against entries sharing at
    least one band, which is a handful of candidates, not the whole
    corpus. Banding is exact for the <= 3 threshold: with at most 3
    differing bits spread over 4 bands, at least one band is identical.
    """

    def __init__(self, max_distance=_SIMHASH_MAX_DISTANCE):
        self.max_distance = max_distance
        self.fingerprints = {}
        self.metadata = {}
        self.gate_version = None
        self.needs_backup = False
        self._bands = [dict() for _ in range(4)]

    @staticmethod
    def _band_keys(fingerprint):
        return [(fingerprint >> (16 * i)) & 0xFFFF for i in range(4)]

    def add(self, fingerprint, key, text_hash=None, gate_version=None):
        if key in self.fingerprints:
            old = self.fingerprints[key]
            for i, band in enumerate(self._band_keys(old)):
                self._bands[i].get(band, set()).discard(key)
        self.fingerprints[key] = fingerprint
        self.metadata[key] = {"text_hash": text_hash,
                              "gate_version": gate_version}
        for i, band in enumerate(self._band_keys(fingerprint)):
            self._bands[i].setdefault(band, set()).add(key)

    def find_near(self, fingerprint, exclude_key=None):
        """[(key, distance)] within max_distance, closest first.

        exclude_key is never returned: an article must not match its
        own fingerprint from an earlier run.
        """
        candidates = set()
        for i, band in enumerate(self._band_keys(fingerprint)):
            candidates.update(self._bands[i].get(band, ()))
        candidates.discard(exclude_key)
        near = [(key, hamming_distance(fingerprint, self.fingerprints[key]))
                for key in candidates
                if hamming_distance(fingerprint, self.fingerprints[key])
                <= self.max_distance]
        return sorted(near, key=lambda item: item[1])


def _sidecar_suffix(texts_csv):
    stem = Path(texts_csv).stem
    return stem[len("texts"):] if stem.startswith("texts") else ""


def _simhash_sidecar_path(texts_csv):
    """Extraction fingerprint file next to the texts file."""
    return (Path(texts_csv).parent
            / f"simhash{_sidecar_suffix(texts_csv)}.json")


def _gate_simhash_sidecar_path(texts_csv):
    """Gate-only fingerprint file, kept apart from extraction's."""
    return (Path(texts_csv).parent
            / f"gate_simhash{_sidecar_suffix(texts_csv)}.json")


def _load_simhash_index(path, gate_version=None):
    """Rebuild the banded index from a versioned sidecar, if present.

    An old-format or corrupt sidecar is ignored (and flagged for
    backup before it is replaced): its entries may be gate-only
    fingerprints that would poison extraction, so they are never
    silently trusted. A gate sidecar from another gate version is
    likewise ignored.
    """
    index = SimHashIndex()
    index.gate_version = gate_version
    if not path.exists():
        return index
    try:
        with open(path, encoding="utf-8") as f:
            stored = json.load(f)
    except (OSError, ValueError):
        warnings.warn(f"ignoring unreadable simhash sidecar {path}")
        index.needs_backup = True
        return index
    if not isinstance(stored, dict) \
            or stored.get("version") != _SIMHASH_FORMAT_VERSION \
            or not isinstance(stored.get("fingerprints"), dict):
        warnings.warn(f"ignoring old-format simhash sidecar {path} "
                      "(fingerprints will be rebuilt)")
        index.needs_backup = True
        return index
    if gate_version is not None \
            and stored.get("gate_version") != gate_version:
        warnings.warn(f"ignoring simhash sidecar {path} from gate "
                      f"version {stored.get('gate_version')!r}")
        index.needs_backup = True
        return index
    for url, entry in stored["fingerprints"].items():
        try:
            if isinstance(entry, dict):
                fingerprint = int(entry["fingerprint"], 16)
                text_hash = entry.get("text_hash")
                entry_gate = entry.get("gate_version")
            else:
                fingerprint = int(entry, 16)
                text_hash = None
                entry_gate = None
        except (KeyError, TypeError, ValueError):
            continue
        if 0 <= fingerprint < 1 << 64:
            index.add(fingerprint, url, text_hash=text_hash,
                      gate_version=entry_gate)
    return index


def _save_simhash_index(path, index):
    if index.needs_backup and path.exists():
        backup = path.with_name(path.name + ".v4.bak")
        if not backup.exists():
            backup.write_bytes(path.read_bytes())
        index.needs_backup = False
    payload = {
        "version": _SIMHASH_FORMAT_VERSION,
        "gate_version": index.gate_version,
        "fingerprints": {
            url: {"fingerprint": format(fp, "016x"),
                  "text_hash": index.metadata.get(url, {}).get("text_hash"),
                  "gate_version": index.metadata.get(url, {}).get(
                      "gate_version")}
            for url, fp in sorted(index.fingerprints.items())
        },
    }
    tmp = path.with_name(path.name + ".tmp")
    with open(tmp, "w", encoding="utf-8") as f:
        json.dump(payload, f, indent=1, sort_keys=True)
        f.flush()
        os.fsync(f.fileno())
    os.replace(tmp, path)


def _is_loaded(value):
    if isinstance(value, bool):
        return value
    return str(value).strip().lower() in {"true", "1", "t", "yes", "y"}


def _clean_date(value):
    if value is None:
        return None
    text = str(value).strip()
    if text.lower() in ("nan", "nat", "none"):
        return None
    return text or None


def _text_hash(text):
    return hashlib.sha256((text or "").encode("utf-8")).hexdigest()[:16]


def _now():
    return datetime.now(timezone.utc).isoformat(timespec="microseconds")


def _gate_log_paths(texts_csv, out_dir, gate_only=False):
    """Gate log paths, named after the texts file.

    Gate-only runs use the gate_* names; a normal run uses the
    extract_* names for the same files. Returns a dict keyed
    "passed", "rejected", "review", "blocked", "duplicates". The
    passed entry is None for a normal run (passing URLs go to the
    LLM, not a log).
    """
    suffix = _sidecar_suffix(texts_csv)
    if gate_only:
        return {"passed": out_dir / f"gate_passed{suffix}.csv",
                "rejected": out_dir / f"gate_rejected{suffix}.csv",
                "review": out_dir / f"gate_review{suffix}.csv",
                "blocked": out_dir / f"gate_blocked{suffix}.csv",
                "duplicates": out_dir / f"gate_duplicates{suffix}.csv"}
    return {"passed": None,
            "rejected": out_dir / "extract_rejected.csv",
            "review": out_dir / "extract_review.csv",
            "blocked": out_dir / "extract_blocked.csv",
            "duplicates": out_dir / "extract_duplicates.csv"}


_GATE_LOG_FIELDS = {
    "passed": ["url", "publish_date", "score", "signals",
               "gate_version", "text_hash", "logged_at"],
    "rejected": ["url", "reason", "score", "signals",
                 "gate_version", "text_hash", "logged_at"],
    "review": ["url", "publish_date", "score", "signals", "reason",
               "gate_version", "text_hash", "logged_at"],
    "blocked": ["url", "reason", "score",
                "gate_version", "text_hash", "logged_at"],
    "duplicates": ["url", "reason", "score", "duplicate_of",
                   "gate_version", "text_hash", "logged_at"],
}
_FAILURE_FIELDS = ["url", "attempts", "error_type", "last_error",
                   "text_hash", "gate_version", "logged_at"]
_NON_ADVISORY_FIELDS = ["url", "publish_date", "text_hash",
                        "gate_version", "logged_at"]


class _CsvLog:
    """Append-only CSV writer opened once for the whole run.

    The header is checked (and an older header migrated, padding old
    rows) once at open, not on every row. Writes flush in batches;
    with fsync_each they are durable row by row, which structured.csv
    wants because each row represents a paid LLM call.
    """

    def __init__(self, path, fieldnames, fsync_each=False):
        self.path = Path(path)
        self.fieldnames = list(fieldnames)
        self.fsync_each = fsync_each
        self._since_flush = 0
        self.path.parent.mkdir(parents=True, exist_ok=True)
        if self.path.exists() and self.path.stat().st_size > 0:
            with open(self.path, newline="", encoding="utf-8") as f:
                header_line = f.readline()
            old_fields = (next(csv.reader([header_line]))
                          if header_line.strip() else [])
            if old_fields != self.fieldnames:
                self._migrate()
        self._file = open(self.path, "a", newline="", encoding="utf-8")
        self._writer = csv.DictWriter(self._file,
                                      fieldnames=self.fieldnames,
                                      extrasaction="ignore")
        if self.path.stat().st_size == 0:
            self._writer.writeheader()
            self._file.flush()

    def _migrate(self):
        tmp = self.path.with_name(self.path.name + ".tmp")
        with open(self.path, newline="", encoding="utf-8") as src, \
                open(tmp, "w", newline="", encoding="utf-8") as dst:
            writer = csv.DictWriter(dst, fieldnames=self.fieldnames,
                                    extrasaction="ignore")
            writer.writeheader()
            for old in csv.DictReader(src):
                writer.writerow({name: old.get(name, "") or ""
                                 for name in self.fieldnames})
            dst.flush()
            os.fsync(dst.fileno())
        os.replace(tmp, self.path)

    def write(self, row):
        self._writer.writerow({name: row.get(name, "")
                               for name in self.fieldnames})
        self._since_flush += 1
        if self.fsync_each:
            self._file.flush()
            os.fsync(self._file.fileno())
            self._since_flush = 0
        elif self._since_flush >= 1000:
            self._file.flush()
            self._since_flush = 0

    def close(self):
        if not self._file.closed:
            self._file.flush()
            os.fsync(self._file.fileno())
            self._file.close()

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        self.close()
        return False


class _LazyCsvLog:
    """A _CsvLog that only creates its file on the first write."""

    def __init__(self, path, fieldnames, fsync_each=False):
        self.path = Path(path)
        self.fieldnames = fieldnames
        self.fsync_each = fsync_each
        self._log = None

    def write(self, row):
        if self._log is None:
            self._log = _CsvLog(self.path, self.fieldnames,
                                fsync_each=self.fsync_each)
        self._log.write(row)

    def ensure_header(self):
        if self._log is None:
            self._log = _CsvLog(self.path, self.fieldnames,
                                fsync_each=self.fsync_each)

    def close(self):
        if self._log is not None:
            self._log.close()
            self._log = None


def _append_csv(path, fieldnames, row):
    """Append one row, writing/migrating the header if needed.

    Kept for compatibility; the run loop uses _CsvLog directly so the
    header is not re-read on every row.
    """
    with _CsvLog(path, fieldnames) as log:
        log.write(row)


def _signals_text(signals):
    return "; ".join(signals or [])


def _verdict_row(row, text_hash):
    row = dict(row)
    row["gate_version"] = GATE_VERSION
    row["text_hash"] = text_hash
    row["logged_at"] = _now()
    return row


def _log_passed(passed_path, url, publish_date, score=None, signals=None,
                text_hash=""):
    _append_csv(passed_path, _GATE_LOG_FIELDS["passed"],
                _verdict_row(
                    {"url": url, "publish_date": publish_date or "",
                     "score": "" if score is None else score,
                     "signals": _signals_text(signals)}, text_hash))


def _log_rejected(rejected_path, url,
                  reason="no boil-water keywords in text",
                  score=None, signals=None, text_hash=""):
    _append_csv(rejected_path, _GATE_LOG_FIELDS["rejected"],
                _verdict_row(
                    {"url": url, "reason": reason,
                     "score": "" if score is None else score,
                     "signals": _signals_text(signals)}, text_hash))


def _log_review(review_path, url, publish_date, score, signals, reason,
                text_hash=""):
    _append_csv(review_path, _GATE_LOG_FIELDS["review"],
                _verdict_row(
                    {"url": url, "publish_date": publish_date or "",
                     "score": score, "signals": _signals_text(signals),
                     "reason": reason}, text_hash))


def _log_blocked(blocked_path, url, reason, score=None, text_hash=""):
    _append_csv(blocked_path, _GATE_LOG_FIELDS["blocked"],
                _verdict_row(
                    {"url": url, "reason": reason,
                     "score": "" if score is None else score}, text_hash))


def _log_duplicate(duplicates_path, url, score, duplicate_of,
                   text_hash=""):
    _append_csv(duplicates_path, _GATE_LOG_FIELDS["duplicates"],
                _verdict_row(
                    {"url": url, "reason": "near-duplicate of " + duplicate_of,
                     "score": score, "duplicate_of": duplicate_of},
                    text_hash))


def _urls_in(path):
    """URLs already recorded in a gate log file (resume safety)."""
    if path is None or not path.exists():
        return set()
    try:
        with open(path, newline="", encoding="utf-8") as f:
            return {r.get("url", "") for r in csv.DictReader(f)}
    except OSError:
        return set()


def _load_gate_verdicts(log_paths):
    """Latest verdict per URL: {url: (logged_at, gate_version, hash)}.

    Rows from older gate versions (or with no stamp at all) load with
    a mismatched version, so they are re-evaluated once and superseded
    by the newer row appended for the same URL.
    """
    verdicts = {}
    for action in ("rejected", "review", "blocked", "duplicates",
                   "passed"):
        path = log_paths.get(action)
        if path is None or not path.exists():
            continue
        try:
            with open(path, newline="", encoding="utf-8") as f:
                for row in csv.DictReader(f):
                    url = (row.get("url") or "").strip()
                    if not url:
                        continue
                    stamp = (row.get("logged_at") or "",
                             row.get("gate_version") or "",
                             row.get("text_hash") or "")
                    if url not in verdicts \
                            or stamp[0] >= verdicts[url][0]:
                        verdicts[url] = stamp
        except OSError:
            continue
    return verdicts


def _load_failures(path):
    """{url: (attempts, text_hash)} from the append-only failure log."""
    failures = {}
    if not path.exists():
        return failures
    try:
        with open(path, newline="", encoding="utf-8") as f:
            for row in csv.DictReader(f):
                url = (row.get("url") or "").strip()
                if not url:
                    continue
                try:
                    attempts = int(row.get("attempts") or 0)
                except ValueError:
                    attempts = 0
                stamp = row.get("logged_at") or ""
                old = failures.get(url)
                if old is None or stamp >= old[2]:
                    failures[url] = (attempts, row.get("text_hash") or "",
                                     stamp)
    except OSError:
        pass
    return {url: (attempts, text_hash)
            for url, (attempts, text_hash, _) in failures.items()}


def _load_non_advisory(path):
    """{url: text_hash} for articles the LLM returned all-null for."""
    found = {}
    if not path.exists():
        return found
    try:
        with open(path, newline="", encoding="utf-8") as f:
            for row in csv.DictReader(f):
                url = (row.get("url") or "").strip()
                if url:
                    found[url] = row.get("text_hash") or ""
    except OSError:
        pass
    return found


def _prepare_structured(out_path):
    """Validate/migrate an existing structured.csv; return done URLs.

    The column set is fixed by the schema. An older subset header is
    migrated (rows preserved, missing columns padded) and a partial
    final line from a crashed append is dropped with a warning so that
    one article can be re-extracted. Anything else corrupt, or a
    header with columns outside the schema, stops the run: guessing
    here is how everything gets re-billed and appended headerless.
    """
    if not out_path.exists() or out_path.stat().st_size == 0:
        return set()
    try:
        with open(out_path, newline="", encoding="utf-8") as f:
            reader = csv.reader(f)
            header = next(reader, None)
            if not header or not any(name.strip() for name in header):
                raise RuntimeError(
                    f"{out_path} exists but has no header; refusing to "
                    "extract into it (fix or move it aside first)")
            header = [name.strip() for name in header]
            if "Source URL" not in header:
                raise RuntimeError(
                    f"{out_path} has no 'Source URL' column; refusing "
                    "to extract into it (fix or move it aside first)")
            extra = [name for name in header
                     if name not in STRUCTURED_COLUMNS]
            if extra:
                raise RuntimeError(
                    f"{out_path} has columns outside the schema "
                    f"{extra}; refusing to extract into it")
            url_index = header.index("Source URL")
            done = set()
            malformed_at = None
            for ordinal, row in enumerate(reader):
                if not row or not any(cell.strip() for cell in row):
                    continue
                if malformed_at is not None:
                    raise RuntimeError(
                        f"{out_path} is corrupt before its last row; "
                        "refusing to extract into it")
                if len(row) != len(header):
                    malformed_at = ordinal
                    continue
                url = row[url_index].strip()
                if url:
                    done.add(url)
    except UnicodeDecodeError as e:
        raise RuntimeError(f"{out_path} is not valid UTF-8 ({e}); "
                           "refusing to extract into it") from e
    if header != STRUCTURED_COLUMNS or malformed_at is not None:
        if malformed_at is not None:
            print(f"Warning: dropping partial last row of {out_path} "
                  "(crashed append); that article will be re-extracted")
        tmp = out_path.with_name(out_path.name + ".tmp")
        with open(out_path, newline="", encoding="utf-8") as src, \
                open(tmp, "w", newline="", encoding="utf-8") as dst:
            reader = csv.reader(src)
            old_header = [name.strip() for name in next(reader)]
            writer = csv.DictWriter(dst, fieldnames=STRUCTURED_COLUMNS,
                                    extrasaction="ignore")
            writer.writeheader()
            for ordinal, row in enumerate(reader):
                if ordinal == malformed_at or len(row) != len(old_header):
                    continue
                if not row or not any(cell.strip() for cell in row):
                    continue
                writer.writerow(dict(zip(old_header, row)))
            dst.flush()
            os.fsync(dst.fileno())
        os.replace(tmp, out_path)
    return done


def _row_title(row):
    """Title from the texts row, if the input file carries one."""
    for col in ("title", "Title"):
        value = row.get(col)
        if value is not None:
            value = str(value).strip()
            if value:
                return value
    return None


def _gate_article(text, url=None, title=None, sim_index=None,
                  record_fingerprint=True):
    """Run the full pre-LLM gate on one article.

    Returns a dict with keys action ("pass", "review", "reject",
    "blocked" or "duplicate"), score, signals, reason, duplicate_of
    and fingerprint. Checks: weighted score on the repeat-line-cleaned
    text, blocked page, length floor, negation, repeated lines,
    length ceiling, then (only for pass/review texts) language and
    near-duplicate. Repeated boilerplate lines are stripped and the
    article scored normally when the slug or text carries an advisory
    phrase; otherwise it is rejected with its score logged. An exact
    SimHash match (distance 0) against a *different* URL is a
    duplicate; distance 1-3 is review. The fingerprint is added to
    sim_index on a pass only when record_fingerprint is true; the
    extraction caller passes False and records it after a successful
    LLM call, so failures stay retryable.
    """
    text = text or ""
    cleaned, repeated = _strip_repeated_lines(text)
    score, band, signals = score_content(cleaned, url=url, title=title)
    signals = list(signals)
    for line, count in repeated:
        signals.append(f"repeated-line stripped {count}x")
    result = {"score": score, "signals": signals, "duplicate_of": None,
              "fingerprint": None}

    blocked, marker = detect_blocked(text, score=score)
    if blocked:
        return {**result, "action": "blocked",
                "reason": f"blocked page ({marker})"}
    if len(text) < config.MIN_TEXT_CHARS:
        return {**result, "action": "reject",
                "reason": f"text too short ({len(text)} chars)"}

    low = text.lower()
    lifted = _has_word(low, "lifted") or _has_word(low, "rescinded")
    if not lifted and (_negation_hit(_url_path(url))
                       or _negation_hit(title or "")):
        return {**result, "action": "reject",
                "signals": signals + ["negation:no advisory issued"],
                "reason": "negation: no boil water advisory issued"}
    if not lifted and _negation_hit(text) and band == "pass":
        return {**result, "action": "review",
                "signals": signals + ["negation:no advisory issued"],
                "reason": "negation wording - hand check"}

    if repeated:
        slug_tokens = set(re.split(r"[^a-z0-9]+", _url_path(url)))
        rescued = bool(slug_tokens & {"boil", "advisory"}) \
            or _has_advisory_phrase(low)
        if not rescued:
            line, count = repeated[0]
            return {**result, "action": "reject",
                    "reason": f"repeated line {count}x (extraction "
                              f"failed): {line[:80]}"}

    if len(text) > MAX_TEXT_CHARS and band != "reject":
        keep, lang, prob = check_language(cleaned)
        if not keep:
            return {**result, "action": "reject",
                    "reason": f"non-English (langdetect: {lang} "
                              f"p={prob:.2f})"}
        return {**result, "action": "review",
                "reason": f"text over {MAX_TEXT_CHARS} chars "
                          f"({len(text)} chars)"}
    if band == "reject":
        return {**result, "action": "reject",
                "reason": "score below review band"}

    keep, lang, prob = check_language(cleaned)
    if not keep:
        return {**result, "action": "reject",
                "reason": f"non-English (langdetect: {lang} "
                          f"p={prob:.2f})"}
    if band == "review":
        return {**result, "action": "review",
                "reason": "review band (score 2-3)"}

    fingerprint = simhash64(cleaned)
    result["fingerprint"] = fingerprint
    if sim_index is not None:
        near = sim_index.find_near(fingerprint, exclude_key=url)
        if near:
            key, dist = near[0]
            if dist == 0:
                return {**result, "action": "duplicate",
                        "reason": "near-duplicate", "duplicate_of": key}
            # Distance 1-3: too close to trust as a reprint, too far
            # to drop unseen. Route to review and do not add its
            # fingerprint, so it cannot mask a later copy.
            return {**result, "action": "review",
                    "reason": f"near-duplicate of {key} "
                              f"(Hamming distance {dist}) - hand check",
                    "duplicate_of": key}
        if record_fingerprint:
            sim_index.add(fingerprint, url, text_hash=_text_hash(text),
                          gate_version=GATE_VERSION)
    return {**result, "action": "pass", "reason": ""}


def extract_all(texts_csv, out_csv, limit=None, gate=True,
                gate_only=False, regate=False, max_articles=None,
                max_cost_usd=None,
                cost_per_article=DEFAULT_COST_PER_ARTICLE,
                max_attempts=3, max_text_chars=MAX_LLM_TEXT_CHARS,
                retry_delay=1.0, retry_failed=False, client=None):
    """Run extraction over texts.csv and append structured rows to out_csv.

    Streams the input, so corpus size does not drive memory. Returns
    the number of advisories extracted in this run (gate-only: the
    number that newly passed). limit counts newly evaluated articles,
    so repeated runs page through the corpus. max_articles caps the
    distinct articles sent to the LLM this run and max_cost_usd caps
    estimated spend (api calls x cost_per_article); either stops the
    run cleanly when reached. Each article gets at most max_attempts
    LLM attempts across runs (retry_failed lifts the cap for one run);
    failures are logged with their reason and stay retryable.
    """
    if limit is not None and limit <= 0:
        raise ValueError("limit must be positive")
    if max_articles is not None and max_articles <= 0:
        raise ValueError("max_articles must be positive")
    if max_cost_usd is not None and max_cost_usd <= 0:
        raise ValueError("max_cost_usd must be positive")
    if max_attempts <= 0:
        raise ValueError("max_attempts must be positive")
    if gate_only:
        gate = True
    if not gate_only and client is None:
        if not config.OPEN_AI_API_KEY:
            sys.exit("OPEN_AI_API_KEY is not set. Add it to a .env file "
                     "at the repo head:\n    OPEN_AI_API_KEY=sk-...")
        if OpenAI is None:
            sys.exit("The openai package is not installed; "
                     "pip install -r requirements.txt")
        client = OpenAI(api_key=config.OPEN_AI_API_KEY)

    out_path = Path(out_csv)
    out_path.parent.mkdir(parents=True, exist_ok=True)
    log_paths = _gate_log_paths(texts_csv, out_path.parent,
                                gate_only=gate_only)
    verdicts = {} if regate else _load_gate_verdicts(log_paths)
    failures_path = out_path.parent / "extract_failures.csv"
    non_advisory_path = out_path.parent / "extract_non_advisory.csv"
    failures = {} if gate_only else _load_failures(failures_path)
    non_advisory = {} if gate_only else _load_non_advisory(non_advisory_path)
    done = set() if gate_only else _prepare_structured(out_path)

    if gate_only:
        sim_path = _gate_simhash_sidecar_path(texts_csv)
        sim_index = (SimHashIndex() if regate else
                     _load_simhash_index(sim_path,
                                         gate_version=GATE_VERSION))
        sim_index.gate_version = GATE_VERSION
        if regate and sim_path.exists():
            sim_index.needs_backup = True
    else:
        sim_path = _simhash_sidecar_path(texts_csv)
        sim_index = _load_simhash_index(sim_path) if gate else None
    sim_dirty = False
    sim_since_save = 0

    logs = {}
    if gate:
        for action, path in log_paths.items():
            if path is not None:
                logs[action] = _LazyCsvLog(path, _GATE_LOG_FIELDS[action])
    failure_log = _LazyCsvLog(failures_path, _FAILURE_FIELDS,
                              fsync_each=True)
    non_advisory_log = _LazyCsvLog(non_advisory_path,
                                   _NON_ADVISORY_FIELDS, fsync_each=True)
    structured_log = _LazyCsvLog(out_path, STRUCTURED_COLUMNS,
                                 fsync_each=True)

    evaluated = 0
    processed = 0
    gated = 0
    review_n = 0
    blocked_n = 0
    dup_n = 0
    passed_n = 0
    failed_n = 0
    non_advisory_n = 0
    skipped_failed = 0
    articles_attempted = 0
    api_calls = 0
    stop_reason = None
    consecutive = Counter()

    def log_verdict(action, row, text_hash):
        logs[action].write(_verdict_row(row, text_hash))
        verdicts[row["url"]] = (_now(), GATE_VERSION, text_hash)

    try:
        with open(texts_csv, newline="", encoding="utf-8-sig") as f:
            reader = csv.DictReader(f)
            fields = reader.fieldnames or []
            if "Link" not in fields or "Text" not in fields:
                raise ValueError(
                    f"{texts_csv} must have Link and Text columns "
                    f"(found {fields})")
            loaded_idx = -1
            for row in reader:
                if "Loaded" in fields and not _is_loaded(row.get("Loaded")):
                    continue
                loaded_idx += 1
                link = (row.get("Link") or "").strip()
                if not link or link in done:
                    continue
                text = row.get("Text") or ""
                text_hash = _text_hash(text)
                verdict = verdicts.get(link)
                if verdict is not None and verdict[1] == GATE_VERSION \
                        and verdict[2] == text_hash:
                    continue
                if non_advisory.get(link) == text_hash:
                    continue
                prior_attempts, prior_hash = failures.get(link, (0, ""))
                if prior_hash != text_hash:
                    prior_attempts = 0
                if not gate_only and not retry_failed \
                        and prior_attempts >= max_attempts:
                    skipped_failed += 1
                    continue
                if limit is not None and evaluated >= limit:
                    break
                evaluated += 1
                if evaluated % 10000 == 0:
                    print(f"Progress: {evaluated} newly evaluated, "
                          f"{processed} extracted, {passed_n} passed")
                publish_date = _clean_date(row.get("publish_date"))
                outcome = {"score": None, "signals": [], "fingerprint": None}
                if gate:
                    outcome = _gate_article(
                        text, url=link, title=_row_title(row),
                        sim_index=sim_index,
                        record_fingerprint=gate_only)
                    action = outcome["action"]
                    if action == "blocked":
                        log_verdict("blocked",
                                    {"url": link,
                                     "reason": outcome["reason"],
                                     "score": outcome["score"]}, text_hash)
                        blocked_n += 1
                    elif action == "review":
                        log_verdict("review",
                                    {"url": link,
                                     "publish_date": publish_date or "",
                                     "score": outcome["score"],
                                     "signals": _signals_text(
                                         outcome["signals"]),
                                     "reason": outcome["reason"]},
                                    text_hash)
                        review_n += 1
                    elif action == "duplicate":
                        log_verdict("duplicates",
                                    {"url": link,
                                     "reason": "near-duplicate of "
                                               + outcome["duplicate_of"],
                                     "score": outcome["score"],
                                     "duplicate_of":
                                         outcome["duplicate_of"]},
                                    text_hash)
                        dup_n += 1
                    elif action == "reject":
                        log_verdict("rejected",
                                    {"url": link,
                                     "reason": outcome["reason"],
                                     "score": outcome["score"],
                                     "signals": _signals_text(
                                         outcome["signals"])}, text_hash)
                        gated += 1
                    if action != "pass":
                        if limit is not None and evaluated >= limit:
                            break
                        continue
                    if gate_only:
                        sim_dirty = True
                if gate_only:
                    log_verdict("passed",
                                {"url": link,
                                 "publish_date": publish_date or "",
                                 "score": outcome["score"],
                                 "signals": _signals_text(
                                     outcome["signals"])}, text_hash)
                    passed_n += 1
                    if limit is not None and evaluated >= limit:
                        break
                    continue

                if max_articles is not None \
                        and articles_attempted >= max_articles:
                    stop_reason = (f"max-articles cap reached "
                                   f"({max_articles})")
                    break
                articles_attempted += 1
                record = None
                failure = None
                attempts_this_run = 0
                allowed = max_attempts if retry_failed else \
                    max_attempts - prior_attempts
                while attempts_this_run < allowed:
                    if max_cost_usd is not None and \
                            (api_calls + 1) * cost_per_article \
                            > max_cost_usd:
                        stop_reason = (f"max-cost cap reached "
                                       f"(${max_cost_usd:.2f} estimated)")
                        break
                    api_calls += 1
                    attempts_this_run += 1
                    try:
                        record = extract_advisory(
                            client, text, publish_date=publish_date,
                            source_url=link, model=config.LLM_MODEL,
                            max_chars=max_text_chars)
                        failure = None
                        break
                    except Exception as e:
                        category, status, retry_after = _error_details(e)
                        failure = (category, e)
                        total_attempts = prior_attempts + attempts_this_run
                        failure_log.write({
                            "url": link, "attempts": total_attempts,
                            "error_type": category,
                            "last_error": f"{type(e).__name__}: {e}"[:500],
                            "text_hash": text_hash,
                            "gate_version": GATE_VERSION,
                            "logged_at": _now()})
                        failures[link] = (total_attempts, text_hash)
                        print(f"Failed row {loaded_idx} ({link}): "
                              f"{category} error, attempt "
                              f"{total_attempts}: {e}")
                        if category == "auth":
                            stop_reason = ("auth error from the API; "
                                           "stopping so the run does "
                                           "not burn through articles")
                            break
                        if attempts_this_run < allowed:
                            delay = retry_after
                            if delay is None:
                                delay = retry_delay * \
                                    (2 ** (attempts_this_run - 1))
                            if delay > 0:
                                time.sleep(min(delay, 60))
                if stop_reason is not None:
                    break
                if record is None:
                    failed_n += 1
                    category = failure[0] if failure else "unknown"
                    consecutive[category] += 1
                    threshold = 10 if category == "validation" else 5
                    if consecutive[category] >= threshold:
                        stop_reason = (f"circuit breaker: {threshold} "
                                       f"consecutive {category} failures")
                        break
                    if limit is not None and evaluated >= limit:
                        break
                    continue
                consecutive.clear()

                if gate and outcome["fingerprint"] is not None:
                    sim_index.add(outcome["fingerprint"], link,
                                  text_hash=text_hash,
                                  gate_version=GATE_VERSION)
                    sim_dirty = True
                    sim_since_save += 1
                    if sim_since_save >= 5000:
                        _save_simhash_index(sim_path, sim_index)
                        sim_dirty = False
                        sim_since_save = 0
                if _is_all_null(record):
                    non_advisory_log.write({
                        "url": link,
                        "publish_date": publish_date or "",
                        "text_hash": text_hash,
                        "gate_version": GATE_VERSION,
                        "logged_at": _now()})
                    non_advisory[link] = text_hash
                    non_advisory_n += 1
                else:
                    flat = flatten_dict(record)
                    flat["Source URL"] = link
                    structured_log.write(flat)
                    done.add(link)
                    processed += 1
                    if processed % 100 == 0:
                        print(f"Extracted {processed} advisories "
                              f"({api_calls} API calls this run)")
                if limit is not None and evaluated >= limit:
                    break
    finally:
        for log in logs.values():
            log.close()
        failure_log.close()
        non_advisory_log.close()
        if not gate_only and processed == 0 \
                and (not out_path.exists()
                     or out_path.stat().st_size == 0):
            structured_log.ensure_header()
        structured_log.close()
        if sim_index is not None and sim_dirty:
            _save_simhash_index(sim_path, sim_index)

    summary = []
    if gated:
        summary.append(f"{gated} gated out by the content gate")
    if review_n:
        summary.append(f"{review_n} for review")
    if blocked_n:
        summary.append(f"{blocked_n} blocked")
    if dup_n:
        summary.append(f"{dup_n} near-duplicates")
    if failed_n:
        summary.append(f"{failed_n} LLM failures (retryable)")
    if non_advisory_n:
        summary.append(f"{non_advisory_n} all-null non-advisories")
    if skipped_failed:
        summary.append(f"{skipped_failed} skipped at the attempt cap")
    detail = "; ".join(summary)
    if stop_reason:
        print(f"Stopped: {stop_reason}")
    if gate_only:
        print(f"Gate-only: {passed_n} passed"
              + (f" ({detail})" if summary else "")
              + " (no LLM calls made)")
        return passed_n
    print(f"Processed {processed} advisories "
          f"({api_calls} API calls, ~${api_calls * cost_per_article:.2f} "
          f"estimated)"
          + (f" ({detail})" if summary else ""))
    return processed


def main():
    parser = argparse.ArgumentParser(
        description="Extract structured advisories from fetched article texts.")
    parser.add_argument("--texts", default=str(config.DATA_DIR / "texts.csv"),
                        help="input texts.csv from the fetch stage")
    parser.add_argument("--out",
                        default=str(config.DATA_DIR / "structured.csv"),
                        help="output structured.csv (appended to; resume-safe)")
    parser.add_argument("--limit", type=int, default=None,
                        help="only evaluate the first N newly seen loaded "
                             "articles (already done/logged rows do not "
                             "count, so runs page in batches)")
    parser.add_argument("--no-gate", action="store_true",
                        help="disable the pre-LLM content gate: send every "
                             "loaded article to the LLM (costs more on noisy "
                             "discovery; useful if the gate is ever suspected "
                             "of dropping real advisories)")
    parser.add_argument("--gate-only", action="store_true",
                        help="run only the content gate, with no LLM calls "
                             "and no API key: write gate_passed[_suffix].csv, "
                             "gate_rejected[_suffix].csv, gate_review, "
                             "gate_blocked and gate_duplicates logs next to "
                             "the output (suffix from the texts filename) "
                             "and write no structured.csv")
    parser.add_argument("--regate", action="store_true",
                        help="ignore existing gate verdicts and re-evaluate "
                             "every article (already-extracted articles "
                             "are still never re-billed)")
    parser.add_argument("--max-articles", type=int, default=None,
                        help="cap the distinct articles sent to the LLM "
                             "in this run")
    parser.add_argument("--max-cost-usd", type=float, default=None,
                        help="cap estimated LLM spend in this run "
                             "(API calls x --cost-per-article)")
    parser.add_argument("--cost-per-article", type=float,
                        default=DEFAULT_COST_PER_ARTICLE,
                        help="estimated cost per LLM call for "
                             "--max-cost-usd (default 0.0003)")
    parser.add_argument("--max-attempts", type=int, default=3,
                        help="max LLM attempts per article across runs "
                             "(default 3)")
    parser.add_argument("--retry-failed", action="store_true",
                        help="retry articles already at the attempt cap")
    parser.add_argument("--max-text-chars", type=int,
                        default=MAX_LLM_TEXT_CHARS,
                        help="truncate article text sent to the LLM to "
                             "this many chars (default 24000)")
    args = parser.parse_args()
    extract_all(args.texts, args.out, limit=args.limit,
                gate=not args.no_gate, gate_only=args.gate_only,
                regate=args.regate, max_articles=args.max_articles,
                max_cost_usd=args.max_cost_usd,
                cost_per_article=args.cost_per_article,
                max_attempts=args.max_attempts,
                retry_failed=args.retry_failed,
                max_text_chars=args.max_text_chars)


if __name__ == "__main__":
    main()
