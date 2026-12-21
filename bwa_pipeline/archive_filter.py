"""Rank the current Wayback queue into archive tiers (v6).

The live pass left about 1.82 million URLs for the archive command,
and most of them are generic "water" slugs that will never become an
advisory. Sending all of them through the wayback/available endpoint
at 2 requests/s would take weeks. This script reads the queue exactly
as archive.py defines it, joins it to the links file, and writes a
plan CSV with a tier, a score, and the reasons behind the score for
every queued URL:

    now    explicit boil/advisory language and the strongest
           main-break, outage, contamination, and utility events
    next   plausible drinking-water events and the ambiguous mass
           that still carries real advisory yield
    bulk   weak context only; worth a bulk source or a later pass,
           not worth individual Wayback lookups first
    skip   no useful drinking-water signal in the URL

Nothing here changes the state DB. Filtered-out URLs keep the status
they already have, the plan can be regenerated at any time, and
archive.py intersects a plan with the DB's current queue before it
sends a single request. A deterministic stratified audit sample from
the bulk and skip tiers is flagged in the plan so the missed yield
can be measured instead of guessed.

Scoring is deliberately a hybrid. Transparent URL rules do most of
the work, because on Eli's 10,400-URL sample they beat a learned
URL-only model by themselves. A small Naive Bayes model, trained at
filter time on a bounded deterministic sample of the live-loaded
articles already in the state DB, then adjusts the ambiguous middle
by at most 18 points. Article text supplies only the training label
(text-only gate pass, with the URL withheld from score_content);
queue URLs are scored from the URL and links metadata alone. Junk
penalties and the model together cannot override explicit boil
language. Use --no-model for the rules alone.
"""

import argparse
import csv
import hashlib
import heapq
import json
import math
import re
import sqlite3
import sys
import time
from collections import Counter, defaultdict
from pathlib import Path
from urllib.parse import unquote, urlparse

try:
    import config
    import extract
    from state import OutputLock, RunState, unique_tmp_path
except ImportError:
    sys.path.insert(0, str(Path(__file__).resolve().parent))
    import config
    import extract
    from state import OutputLock, RunState, unique_tmp_path


FILTER_VERSION = "6.0"
TIERS = ("now", "next", "bulk", "skip")
TRAINING_TARGETS = {
    "boil": 5000,
    "advisory_notice": 5000,
    "health_contamination": 6000,
    "infrastructure": 7000,
    "other_water": 14000,
    "no_water_path": 5000,
}
PLAN_FIELDS = [
    "url", "tier", "score", "rule_score", "model_score", "stratum",
    "db_status", "publish_date", "source", "query", "audit_sample",
    "audit_group", "reasons",
]
NON_US_TLDS = {
    "in", "za", "pk", "my", "de", "bg", "ke", "ru", "lk", "gr", "ng",
    "it", "vn", "ph", "fr", "es", "gh", "nl", "au", "uk", "ie", "nz",
    "ug", "bd", "np", "zw", "tz", "jm", "tt", "gy", "bz", "bs", "mt",
    "cy", "sg", "hk", "tw", "kr", "jp", "cn", "br", "mx", "ar", "cl",
    "pe", "tr", "ae", "qa", "sa", "eg", "il", "pl", "cz", "ro", "hu",
    "se", "no", "dk", "fi", "be", "ch", "at", "pt",
}
MODEL_STOP = {
    "html", "php", "aspx", "article", "articles", "story", "stories",
    "news", "www", "com", "amp", "index", "page", "post", "view",
    "content",
}


def _words(text):
    return re.sub(r"[^a-z0-9]+", " ", (text or "").lower()).split()


class UrlView:
    """The pieces of a URL the rules and the model both look at."""

    def __init__(self, url):
        parsed = urlparse(url)
        self.url = url
        self.domain = parsed.netloc.lower().split(":")[0]
        self.path_words = _words(unquote(parsed.path))
        self.words = _words(unquote(parsed.path + " " + parsed.query))
        self.text = " " + " ".join(self.words) + " "
        self.tokens = set(self.words)

    def has(self, *phrases):
        return any(f" {phrase} " in self.text for phrase in phrases)

    def tok(self, *tokens):
        return bool(self.tokens & set(tokens))


def stratum(view):
    """Coarse URL class, matching the sample Eli uploaded.

    This is only used for training balance, audit strata, and the
    summary. The tier itself comes from the finer rules below, so a
    URL is never kept or skipped just because of its stratum.
    """
    words = " " + " ".join(view.path_words) + " "
    tokens = set(view.path_words)
    if tokens & {"boil", "boilwater", "boiled"}:
        return "boil"
    if tokens & {"advisory", "advisories", "notice", "warning",
                 "alert", "lifted", "rescinded", "precautionary"}:
        return "advisory_notice"
    health = [
        " do not drink ", " dont drink ", " don t drink ",
        " drinking water ", " water quality ", " e coli ",
        " tested positive ", " unsafe to drink ",
    ]
    if (tokens & {"unsafe", "contaminated", "contamination", "bacteria",
                  "bacterial", "coliform", "turbidity", "lead",
                  "chemical", "chemicals", "pfas", "nitrate", "nitrates"}
            or any(phrase in words for phrase in health)):
        return "health_contamination"
    infrastructure = [
        " water main ", " main break ", " pipe break ", " water outage ",
        " no water ", " low pressure ", " water pressure ",
        " treatment plant ", " water line ", " waterlines ",
        " boil order ", " water service ",
    ]
    if (tokens & {"hydrant", "hydrants", "flushing", "sewer",
                  "wastewater", "pump", "pumping", "reservoir", "leak",
                  "leaks", "outage", "outages", "rupture", "ruptured"}
            or any(phrase in words for phrase in infrastructure)):
        return "infrastructure"
    if "water" in tokens:
        return "other_water"
    return "no_water_path"


def rule_score(view):
    """Transparent URL score. Returns (score, [reason:+n, ...]).

    Weights come from the labeled sample: explicit boil slugs passed
    the text-only gate about 82% of the time, water advisory/notice
    without "boil" about 18-46%, main breaks about 12%, outages
    about 18%, water district/system in other_water about 19%, while
    wastewater, PFAS, lead, water parks, rescues, and bills were at
    or near zero. Generic drinking-water context still earns points
    because the huge other_water stratum contains thousands of real
    passes; it just doesn't earn enough to reach the first tier alone.
    """
    score = 0
    reasons = []

    def add(points, why):
        nonlocal score
        score += points
        reasons.append(f"{why}:{points:+d}")

    explicit = view.has(
        "boil water", "boil advisory", "boil notice", "boil order",
        "precautionary boil", "water boil", "boilwater", "boli water",
        "boile advisory")
    if explicit:
        add(100, "explicit boil")
    elif view.tok("boil"):
        context = view.tok(
            "water", "advisory", "notice", "order", "lifted", "issued",
            "effect", "customers", "residents", "city", "county",
            "town", "district", "system", "drinking", "tap")
        add(72 if context else 52, "boil")
    if view.has("do not drink", "dont drink", "don t drink",
                "unsafe to drink", "water unsafe", "not safe to drink"):
        add(82, "do not drink")
    if view.has("water advisory", "water advisories",
                "drinking water advisory", "water notice", "water order"):
        add(74, "water advisory/notice")
    elif view.has("water warning", "water warnings", "water alert",
                  "drinking water warning", "drinking water warnings",
                  "drinking water alert", "tap water advisory",
                  "water quality advisory"):
        add(58, "water warning/alert")
    elif (view.tok("advisory", "advisories", "notice", "alert")
          and view.tok("issued", "issues", "lifted", "lifts",
                       "rescinded", "cancelled", "canceled", "effect",
                       "precautionary")
          and view.tok("water", "drinking")):
        add(45, "advisory event")
    if view.has("e coli", "coliform") and view.tok(
            "water", "drinking", "tap", "well"):
        add(62, "e coli/coliform")
    if view.has("water main break", "water main breaks", "main break",
                "main breaks", "water line break", "line break",
                "pipe break", "broken water line", "broken water main",
                "water mains repaired"):
        add(56, "main/line break")
    elif view.has("water main", "water line", "water lines") and view.tok(
            "repair", "repairs", "repaired", "leak", "leaks", "flooding",
            "floods", "closure", "closes", "closed", "disrupt",
            "disrupts", "service", "critical", "emergency", "crews",
            "work", "project"):
        add(42, "water main work")
    if view.has("water outage", "water outages", "without water",
                "ran out of water", "ran out water", "no water",
                "water service restored", "water restored",
                "fully restored", "water shut off", "shut off water",
                "water turned off", "water service shut",
                "water service impacts", "water service interrupted",
                "water service disruption", "water disruption",
                "service disruption", "water service"):
        add(50, "outage/service")
    if view.has("water leak", "water leaks", "major leak", "leak leads",
                "low water pressure", "low pressure", "water pressure",
                "loss of pressure", "discolored water", "extra chlorine",
                "chlorine water", "water tests positive",
                "tests positive for"):
        add(38, "leak/pressure/quality event")
    if view.has("safe to drink", "water is safe", "water safe",
                "safe drinking water", "drink the water",
                "water all clear", "all clear advisory"):
        add(52, "safe to drink")
    if view.has("bottled water available", "bottled water distribution",
                "distributing water", "water distribution",
                "water buffalos", "water buffalo", "emergency water"):
        add(44, "emergency water")
    elif view.has("bottled water"):
        add(18, "bottled water")
    if view.has("water district", "water system", "water systems",
                "water authority", "water utility", "water department",
                "water customers", "water supply district", "public water",
                "municipal water", "city water", "county water",
                "town water", "water commission"):
        add(28, "utility/system")
    if view.has("water contamination", "contaminated water",
                "water contaminated", "contamination alert",
                "contamination response", "drinking water contaminated",
                "fecal bacteria", "bacteria found", "water bacteria"):
        add(38, "contamination event")
    elif view.tok("contamination", "contaminated", "bacteria", "bacterial"):
        add(16, "contamination")
    if view.has("water crisis", "water issues", "water woes",
                "water problems", "water emergency", "water struggles",
                "struggles with water", "water infrastructure",
                "water projects", "clean water", "tap water",
                "drinking water"):
        add(16, "drinking-water context")
    if view.has("water conservation notice", "water conservation alert",
                "mandatory water conservation", "stage 4 water",
                "critical water supply", "water supply alert"):
        add(36, "conservation emergency")
    if (view.tok("water", "watermain")
            and view.tok("advisory", "advisories", "notice", "alert")
            and not view.has("flood advisory", "heat advisory",
                             "wind advisory")):
        add(34, "water + advisory/notice")
    if view.tok("watermain") or view.has(
            "water maintenance", "feeder main", "group water",
            "water scheme", "water flowing", "water use above",
            "losing water treatment", "lost water treatment",
            "water treatment plant failure", "faulty pump",
            "water pump failure"):
        add(36, "utility event")
    if view.has("leak leads to water", "leak leads water",
                "water restrictions after", "conserve water after",
                "during advisory", "gallons of water"):
        add(30, "impact context")
    if score and view.tok("local", "city", "county", "town", "village",
                          "residents", "customers", "officials",
                          "community"):
        add(8, "local")

    if view.has("water polo", "water park", "water parks", "water rescue",
                "water rescues", "hard boiled", "boiled egg",
                "boiled eggs", "boiled peanut", "boiled peanuts",
                "open water swim", "water sports", "water bill",
                "water bills", "water rates", "water rate increase",
                "waterfront property", "waterfront home"):
        add(-55, "junk class")
    if view.tok("wastewater", "sewer", "pfas", "waterloo", "boiler",
                "boilers", "boilermakers"):
        add(-38, "wastewater/etc")
    if view.has("lead pipes", "lead pipe", "lead in water", "lead tainted",
                "water quality report", "water quality study",
                "water quality in lakes", "reservoir", "water tower",
                "water board", "water rates", "rate increase", "rate hike"):
        add(-24, "policy/infrastructure topic")
    if view.has("flood warning", "flash flood", "flood advisory",
                "heat advisory", "wind advisory", "high water",
                "water levels", "water level", "rising water",
                "water rescues"):
        add(-28, "weather/flood")
    if view.tok("beach", "beaches", "swimming", "swim") and not view.tok(
            "drinking", "tap"):
        add(-22, "beach/swim")
    if view.tok("sports", "football", "basketball", "baseball", "hockey",
                "recipe", "recipes", "food", "lifestyle", "entertainment",
                "celebrity", "stock", "stocks", "market", "earnings"):
        add(-20, "section junk")

    tld = view.domain.rsplit(".", 1)[-1] if "." in view.domain else ""
    if tld in NON_US_TLDS:
        add(-18, "likely non-US domain")
    elif tld == "ca":
        # Canadian outlets do syndicate US advisories, and prune.py
        # keeps .ca on purpose. A nudge, not a drop.
        add(-6, "Canadian domain")
    if view.tok("india", "delhi", "mumbai", "bengaluru", "pakistan",
                "karachi", "lahore", "nigeria", "kenya", "ghana",
                "uganda", "bangladesh", "nepal", "malaysia",
                "philippines", "vietnam", "australia", "melbourne",
                "sydney", "london", "england", "scotland", "wales",
                "ireland"):
        add(-20, "likely non-US place")

    if explicit:
        score = max(score, 92)
    return score, reasons


def model_features(view, query=""):
    words = [
        word for word in view.words
        if len(word) >= 3 and not word.isdigit()
        and not re.fullmatch(r"[0-9a-f]{6,}", word)
        and not re.fullmatch(r"11e[0-9a-f]", word)
        and word not in MODEL_STOP
    ]
    features = ["w=" + word for word in words]
    features += ["b=" + words[i] + " " + words[i + 1]
                 for i in range(len(words) - 1)]
    features += ["sec=" + word for word in words[:3]]
    if "." in view.domain:
        features.append("tld=" + view.domain.rsplit(".", 1)[-1])
    features.append("dom=" + view.domain)
    features.append("query=" + (query or ""))
    return list(dict.fromkeys(features))


class NaiveBayes:
    """Small multinomial Naive Bayes over URL tokens.

    Training rows are stratified, so each row carries the square root
    of its population weight. Full population weights let the huge
    generic-water strata swamp the explicit ones; no weights at all
    pretends the corpus is mostly boil slugs. Positives get a further
    boost because they are the scarce class. The output is a log-odds
    ranking score, not a calibrated probability, and the filter caps
    its contribution to the final score.
    """

    def __init__(self, examples, min_count=3, alpha=1.0):
        counts = Counter(feature for row in examples
                         for feature in row["features"])
        self.vocab = {
            feature for feature, count in counts.items()
            if count >= min_count
            or feature.startswith(("tld=", "query="))
        }
        self.alpha = alpha
        self.class_counts = {0: Counter(), 1: Counter()}
        self.class_totals = {0: 0.0, 1: 0.0}
        for row in examples:
            label = int(row["label"])
            weight = math.sqrt(row["weight"]) * (4 if label else 1)
            self.class_totals[label] += weight
            for feature in row["features"]:
                if feature in self.vocab:
                    self.class_counts[label][feature] += weight

    def score(self, features):
        if not self.vocab or not all(self.class_totals.values()):
            return 0.0
        vocab_size = len(self.vocab)
        score = math.log((self.class_totals[1] + 1)
                         / (self.class_totals[0] + 1))
        for feature in features:
            if feature not in self.vocab:
                continue
            score += (
                math.log((self.class_counts[1][feature] + self.alpha)
                         / (self.class_totals[1]
                            + self.alpha * vocab_size))
                - math.log((self.class_counts[0][feature] + self.alpha)
                           / (self.class_totals[0]
                              + self.alpha * vocab_size)))
        return score


def _hash_key(seed, url):
    digest = hashlib.sha256(f"{seed}\0{url}".encode("utf-8")).hexdigest()
    return int(digest[:16], 16)


def _keep_smallest(heap, target, key, value):
    """Keep the target smallest hash keys, deterministically."""
    if target <= 0:
        return
    item = (-key, value)
    if len(heap) < target:
        heapq.heappush(heap, item)
    elif key < -heap[0][0]:
        heapq.heapreplace(heap, item)


def _allocate(total, populations):
    """Split total across groups by sqrt(population), with caps."""
    groups = {name: count for name, count in populations.items() if count}
    if total <= 0 or not groups:
        return {name: 0 for name in populations}
    total = min(total, sum(groups.values()))
    weights = {name: math.sqrt(count) for name, count in groups.items()}
    raw = {name: total * weights[name] / sum(weights.values())
           for name in groups}
    result = {name: min(groups[name], int(raw[name])) for name in groups}
    # Largest remainders first, then keep cycling if caps left a gap.
    order = sorted(groups, key=lambda name: raw[name] - int(raw[name]),
                   reverse=True)
    while sum(result.values()) < total:
        progressed = False
        for name in order:
            if sum(result.values()) >= total:
                break
            if result[name] < groups[name]:
                result[name] += 1
                progressed = True
        if not progressed:
            break
    return {name: result.get(name, 0) for name in populations}


def _tier(score, thresholds):
    if score >= thresholds["now"]:
        return "now"
    if score >= thresholds["next"]:
        return "next"
    if score >= thresholds["bulk"]:
        return "bulk"
    return "skip"


def build_plan(links_csv, out_csv, plan_csv=None, manifest_json=None,
               seed=20261221, retry_deferred=False, use_model=True,
               audit_size=6000, training_scale=1.0):
    out = Path(out_csv)
    out.parent.mkdir(parents=True, exist_ok=True)
    plan = Path(plan_csv) if plan_csv else out.with_name(
        out.stem + "_archive_plan.csv")
    manifest_path = Path(manifest_json) if manifest_json else out.with_name(
        out.stem + "_archive_plan_manifest.json")
    state_path = out.with_name(out.stem + config.STATE_DB_SUFFIX)
    if not state_path.exists():
        raise RuntimeError(f"state DB not found: {state_path}")
    if audit_size < 0:
        raise ValueError("audit_size must be >= 0")
    if training_scale <= 0:
        raise ValueError("training_scale must be > 0")

    started = time.monotonic()
    lock = OutputLock(out).acquire()
    try:
        state = RunState(state_path)
        try:
            queued = state.wayback_queue(retry_deferred=retry_deferred)
        finally:
            state.close()
        queue_status = {url: "" for url in queued}

        targets = {name: int(round(count * training_scale))
                   for name, count in TRAINING_TARGETS.items()}
        training_heaps = defaultdict(list)
        loaded_population = Counter()
        conn = sqlite3.connect(
            f"file:{state_path.resolve()}?mode=ro", uri=True, timeout=30)
        conn.execute("PRAGMA busy_timeout = 30000")
        try:
            print(f"archive filter: {len(queue_status):,} URLs in the "
                  "current queue; scanning the state DB...")
            for url, status, text_len in conn.execute(
                    "SELECT url, status, LENGTH(text) FROM urls"):
                if url in queue_status:
                    queue_status[url] = status
                if use_model and status == "loaded" and text_len:
                    view = UrlView(url)
                    name = stratum(view)
                    loaded_population[name] += 1
                    _keep_smallest(training_heaps[name], targets[name],
                                   _hash_key(seed, url), url)

            model = None
            model_stats = {"enabled": bool(use_model)}
            if use_model:
                selected = {}
                for name, heap in training_heaps.items():
                    for _, url in heap:
                        selected[url] = name
                metadata = {}
                print(f"  training sample: {len(selected):,} live-loaded "
                      "URLs; reading their links metadata...")
                with open(links_csv, newline="", encoding="utf-8-sig",
                          errors="replace") as f:
                    for row in csv.DictReader(f):
                        url = (row.get("url") or "").strip()
                        if url in selected and url not in metadata:
                            metadata[url] = row
                            if len(metadata) == len(selected):
                                break

                examples = []
                sampled = Counter()
                positives = Counter()
                urls = [url for url in selected if url in metadata]
                for start in range(0, len(urls), 500):
                    batch = urls[start:start + 500]
                    marks = ",".join("?" for _ in batch)
                    texts = dict(conn.execute(
                        f"SELECT url, text FROM urls WHERE url IN ({marks})",
                        batch))
                    for url in batch:
                        text = texts.get(url) or ""
                        if not text:
                            continue
                        cleaned, _ = extract._strip_repeated_lines(text)
                        # URL withheld on purpose: the label must not
                        # contain the slug signal the model is learning.
                        _, band, _ = extract.score_content(cleaned)
                        name = selected[url]
                        sampled[name] += 1
                        positives[name] += band == "pass"
                        examples.append({
                            "features": model_features(
                                UrlView(url),
                                metadata[url].get("query", "")),
                            "label": band == "pass",
                            "weight": loaded_population[name]
                            / max(1, targets[name]),
                        })
                if examples and any(row["label"] for row in examples):
                    model = NaiveBayes(examples)
                    model_stats.update({
                        "training_urls": len(examples),
                        "training_positives": sum(
                            row["label"] for row in examples),
                        "vocabulary": len(model.vocab),
                        "sampled_by_stratum": dict(sorted(sampled.items())),
                        "positives_by_stratum": dict(
                            sorted(positives.items())),
                        "loaded_population_by_stratum": dict(
                            sorted(loaded_population.items())),
                        "contribution_cap_points": 18,
                    })
                    print(f"  model trained on {len(examples):,} URLs "
                          f"({model_stats['training_positives']:,} "
                          f"text-only passes, {len(model.vocab):,} "
                          "URL features)")
                else:
                    model_stats["enabled"] = False
                    model_stats["note"] = (
                        "no usable local training sample; rules only")
                    print("  no usable training sample; using rules only")
        finally:
            conn.close()

        thresholds = ({"now": 30, "next": 0, "bulk": -10} if model
                      else {"now": 50, "next": 20, "bulk": 1})
        remaining = dict(queue_status)
        tier_counts = Counter()
        stratum_counts = Counter()
        status_counts = Counter()
        group_counts = Counter()
        audit_heaps = defaultdict(list)
        temp_plan = Path(unique_tmp_path(plan))
        print("  scoring the queue against the links file...")
        with open(links_csv, newline="", encoding="utf-8-sig",
                  errors="replace") as source, open(
                      temp_plan, "w", newline="", encoding="utf-8") as sink:
            writer = csv.DictWriter(sink, fieldnames=PLAN_FIELDS)
            writer.writeheader()
            for row in csv.DictReader(source):
                url = (row.get("url") or "").strip()
                if url not in remaining:
                    continue
                status = remaining.pop(url)
                view = UrlView(url)
                name = stratum(view)
                rules, reasons = rule_score(view)
                model_points = 0.0
                if model:
                    raw = model.score(model_features(
                        view, row.get("query", "")))
                    model_points = max(-18.0, min(18.0, 4 * raw))
                    reasons.append(f"local URL model:{model_points:+.1f}")
                score = rules + model_points
                if rules >= 92:
                    score = max(score, 92)
                tier = _tier(score, thresholds)
                group = f"{tier}:{name}"
                tier_counts[tier] += 1
                stratum_counts[name] += 1
                status_counts[status] += 1
                group_counts[group] += 1
                if tier in ("bulk", "skip") and audit_size:
                    _keep_smallest(audit_heaps[group], audit_size,
                                   _hash_key(seed + 1, url), url)
                writer.writerow({
                    "url": url, "tier": tier,
                    "score": f"{score:.2f}", "rule_score": rules,
                    "model_score": f"{model_points:.2f}",
                    "stratum": name, "db_status": status,
                    "publish_date": row.get("publish_date", ""),
                    "source": row.get("source", ""),
                    "query": row.get("query", ""),
                    "audit_sample": 0, "audit_group": "",
                    "reasons": " | ".join(reasons),
                })

        # Audit allocation: a quarter from bulk, the rest from skip,
        # split across URL strata by sqrt(population) inside each tier.
        audit_urls = {}
        audit_counts = {}
        if audit_size:
            tier_targets = {
                "bulk": audit_size // 4,
                "skip": audit_size - audit_size // 4,
            }
            # If one tier is too small, give its unused slots to the other.
            for tier in ("bulk", "skip"):
                available = sum(count for group, count in group_counts.items()
                                if group.startswith(tier + ":"))
                unused = max(0, tier_targets[tier] - available)
                if unused:
                    tier_targets[tier] -= unused
                    other = "skip" if tier == "bulk" else "bulk"
                    tier_targets[other] += unused
            for tier, target in tier_targets.items():
                populations = {
                    group: count for group, count in group_counts.items()
                    if group.startswith(tier + ":")
                }
                for group, count in _allocate(target, populations).items():
                    audit_counts[group] = count
                    chosen = sorted(audit_heaps[group],
                                    key=lambda item: -item[0])[:count]
                    for _, url in chosen:
                        audit_urls[url] = group

        final_tmp = Path(unique_tmp_path(plan))
        with open(temp_plan, newline="", encoding="utf-8") as source, open(
                final_tmp, "w", newline="", encoding="utf-8") as sink:
            reader = csv.DictReader(source)
            writer = csv.DictWriter(sink, fieldnames=PLAN_FIELDS)
            writer.writeheader()
            for row in reader:
                if row["url"] in audit_urls:
                    row["audit_sample"] = 1
                    row["audit_group"] = audit_urls[row["url"]]
                writer.writerow(row)
        final_tmp.replace(plan)
        temp_plan.unlink(missing_ok=True)

        manifest = {
            "generated_at": time.strftime("%Y-%m-%dT%H:%M:%S",
                                          time.localtime()),
            "filter_version": FILTER_VERSION,
            "links_csv": str(links_csv), "out_csv": str(out),
            "state_db": str(state_path), "plan_csv": str(plan),
            "seed": seed, "retry_deferred": retry_deferred,
            "thresholds": thresholds,
            "queue_urls": len(queue_status),
            "planned_urls": sum(tier_counts.values()),
            "queued_not_in_links": len(remaining),
            "tier_counts": {tier: tier_counts[tier] for tier in TIERS},
            "stratum_counts": dict(sorted(stratum_counts.items())),
            "db_status_counts": dict(sorted(status_counts.items())),
            "audit_size_requested": audit_size,
            "audit_urls": len(audit_urls),
            "audit_counts": dict(sorted(audit_counts.items())),
            "model": model_stats,
            "elapsed_secs": round(time.monotonic() - started, 1),
            "note": ("The filter does not change the state DB. "
                     "archive.py intersects this plan with the current "
                     "queue at runtime."),
        }
        tmp = Path(unique_tmp_path(manifest_path))
        with open(tmp, "w", encoding="utf-8") as f:
            json.dump(manifest, f, indent=2, sort_keys=True)
        tmp.replace(manifest_path)

        print(f"archive filter: {manifest['planned_urls']:,} planned "
              f"({tier_counts['now']:,} now, {tier_counts['next']:,} "
              f"next, {tier_counts['bulk']:,} bulk, "
              f"{tier_counts['skip']:,} skip; {len(audit_urls):,} audit)")
        if remaining:
            print(f"  warning: {len(remaining):,} queued URLs were not "
                  "in the links file and are not in the plan")
        print(f"  plan: {plan}")
        print(f"  manifest: {manifest_path}")
        return manifest
    finally:
        lock.release()


def main():
    parser = argparse.ArgumentParser(
        description="Rank the current Wayback queue into archive tiers "
                    "without changing the state DB.")
    parser.add_argument("--links",
                        default=str(config.DATA_DIR / "links_pruned.csv"))
    parser.add_argument("--out", default=str(config.DATA_DIR / "texts.csv"),
                        help="texts.csv whose state DB holds the queue")
    parser.add_argument("--plan", default=None,
                        help="plan CSV (default: <out stem>_archive_plan.csv)")
    parser.add_argument("--manifest", default=None)
    parser.add_argument("--seed", type=int, default=20261221)
    parser.add_argument("--retry-deferred", action="store_true",
                        help="plan the wider queue archive.py would use "
                             "with --retry-deferred")
    parser.add_argument("--no-model", action="store_true",
                        help="transparent URL rules only; do not train "
                             "on the live-loaded sample")
    parser.add_argument("--audit-size", type=int, default=6000,
                        help="deterministic bulk/skip audit URLs to flag "
                             "(default 6000; 0 disables)")
    parser.add_argument("--training-scale", type=float, default=1.0,
                        help="scale the bounded local training sample "
                             "(default 1.0, up to 42,000 URLs)")
    args = parser.parse_args()
    try:
        build_plan(args.links, args.out, plan_csv=args.plan,
                   manifest_json=args.manifest, seed=args.seed,
                   retry_deferred=args.retry_deferred,
                   use_model=not args.no_model,
                   audit_size=args.audit_size,
                   training_scale=args.training_scale)
    except (RuntimeError, ValueError) as e:
        print(f"error: {e}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
