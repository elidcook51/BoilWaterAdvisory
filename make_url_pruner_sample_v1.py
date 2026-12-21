"""Make a stratified URL sample for designing the archive-queue pruner.

Run this from the BoilWaterAdvisory repo root. It opens the state DB
read-only, samples both live-loaded URLs and URLs still in the archive
queue, and labels the loaded ones using article text only. The URL is
deliberately withheld from the gate score: otherwise a pruner trained on
these labels would partly learn to predict its own input.

The output contains URLs and metadata, but no article text.
"""

import argparse
import csv
import random
import re
import sqlite3
import sys
from collections import Counter, defaultdict
from pathlib import Path
from urllib.parse import unquote, urlparse


LOADED_TARGETS = {
    "boil": 1500,
    "advisory_notice": 1200,
    "health_contamination": 1000,
    "infrastructure": 1200,
    "other_water": 2000,
    "no_water_path": 500,
}
QUEUE_TARGET = 500
QUEUE_STATUSES = {"wayback-retry", "failed", "archive-deferred"}


def path_words(url):
    path = unquote(urlparse(url).path).lower()
    path = re.sub(r"[^a-z0-9]+", " ", path)
    return " " + re.sub(r"\s+", " ", path).strip() + " "


def stratum(url):
    words = path_words(url)
    tokens = set(words.split())

    if tokens & {"boil", "boilwater", "boiled"}:
        return "boil"
    if tokens & {"advisory", "advisories", "notice", "warning", "alert",
                 "lifted", "rescinded", "precautionary"}:
        return "advisory_notice"

    health_phrases = [
        " do not drink ", " dont drink ", " don t drink ",
        " drinking water ", " water quality ", " e coli ",
        " tested positive ", " unsafe to drink ",
    ]
    if (tokens & {"unsafe", "contaminated", "contamination", "bacteria",
                  "bacterial", "coliform", "turbidity", "lead",
                  "chemical", "chemicals", "pfas", "nitrate", "nitrates"}
            or any(phrase in words for phrase in health_phrases)):
        return "health_contamination"

    infrastructure_phrases = [
        " water main ", " main break ", " pipe break ", " water outage ",
        " no water ", " low pressure ", " water pressure ",
        " treatment plant ", " water line ", " waterlines ",
        " boil order ", " water service ",
    ]
    if (tokens & {"hydrant", "hydrants", "flushing", "sewer", "wastewater",
                  "pump", "pumping", "reservoir", "leak", "leaks",
                  "outage", "outages", "rupture", "ruptured"}
            or any(phrase in words for phrase in infrastructure_phrases)):
        return "infrastructure"

    if "water" in tokens:
        return "other_water"
    return "no_water_path"


def reservoir_add(sample, seen, target, row, rng):
    if len(sample) < target:
        sample.append(row)
        return
    index = rng.randrange(seen)
    if index < target:
        sample[index] = row


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--links", default=r"data\backfill_2015_2019\links_pruned.csv")
    parser.add_argument(
        "--db", default=r"data\backfill_2015_2019\texts_state.db")
    parser.add_argument("--out", default="url_pruner_sample.csv")
    parser.add_argument("--pipeline-dir", default="bwa_pipeline")
    parser.add_argument("--seed", type=int, default=20261221)
    args = parser.parse_args()

    sys.path.insert(0, str(Path(args.pipeline_dir).resolve()))
    import extract

    db_path = Path(args.db).resolve()
    conn = sqlite3.connect(f"file:{db_path}?mode=ro", uri=True, timeout=30)
    conn.execute("PRAGMA busy_timeout = 30000")

    print("Reading URL statuses from the state DB (read-only)...")
    statuses = {}
    for url, status, text_len in conn.execute(
            "SELECT url, status, LENGTH(text) FROM urls"):
        if status == "loaded" and text_len:
            group = "loaded_text"
        elif status in QUEUE_STATUSES:
            group = "archive_queue"
        else:
            group = status
        statuses[url] = (group, status, text_len or 0)
    print(f"  {len(statuses):,} recorded URLs")

    rng = random.Random(args.seed)
    samples = defaultdict(list)
    population = Counter()
    targets = {}
    for name, target in LOADED_TARGETS.items():
        targets[("loaded_text", name)] = target
        targets[("archive_queue", name)] = QUEUE_TARGET

    print("Streaming links and reservoir-sampling each stratum...")
    with open(args.links, newline="", encoding="utf-8-sig",
              errors="replace") as f:
        for row in csv.DictReader(f):
            url = (row.get("url") or "").strip()
            if not url or url not in statuses:
                continue
            group, status, text_len = statuses.pop(url)
            name = stratum(url)
            key = (group, name)
            population[key] += 1
            if key not in targets:
                continue
            item = {
                "url": url,
                "domain": urlparse(url).netloc.lower(),
                "publish_date": row.get("publish_date", ""),
                "source": row.get("source", ""),
                "source_name": row.get("source_name", ""),
                "query": row.get("query", ""),
                "sample_group": group,
                "db_status": status,
                "stratum": name,
                "text_len": text_len,
            }
            reservoir_add(samples[key], population[key], targets[key],
                          item, rng)

    selected = [row for key in sorted(samples) for row in samples[key]]
    print(f"  {len(selected):,} URLs sampled; fetching labels for "
          "the live-loaded ones...")

    details = {}
    urls = [row["url"] for row in selected]
    for start in range(0, len(urls), 500):
        batch = urls[start:start + 500]
        marks = ",".join("?" for _ in batch)
        query = (f"SELECT url, note, text FROM urls "
                 f"WHERE url IN ({marks})")
        for url, note, text in conn.execute(query, batch):
            details[url] = (note or "", text or "")
    conn.close()

    fields = [
        "url", "domain", "publish_date", "source", "source_name", "query",
        "sample_group", "db_status", "stratum",
        "stratum_status_population", "stratum_status_sampled", "fetch_note",
        "text_len", "text_only_score", "text_only_band", "text_signals",
        "blocked_marker",
    ]
    with open(args.out, "w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=fields)
        writer.writeheader()
        for row in selected:
            key = (row["sample_group"], row["stratum"])
            note, text = details.get(row["url"], ("", ""))
            row["stratum_status_population"] = population[key]
            row["stratum_status_sampled"] = len(samples[key])
            row["fetch_note"] = note[:300]
            row["text_only_score"] = ""
            row["text_only_band"] = ""
            row["text_signals"] = ""
            row["blocked_marker"] = ""
            if row["sample_group"] == "loaded_text" and text:
                cleaned, _ = extract._strip_repeated_lines(text)
                score, band, signals = extract.score_content(cleaned)
                blocked, marker = extract.detect_blocked(text, score=score)
                row["text_only_score"] = score
                row["text_only_band"] = band
                row["text_signals"] = " | ".join(signals)
                row["blocked_marker"] = marker if blocked else ""
            writer.writerow(row)

    print(f"\nWrote {args.out} ({len(selected):,} rows, no article text)")
    print(f"{'group':<16} {'stratum':<24} {'population':>12} {'sampled':>8}")
    for key in sorted(population):
        print(f"{key[0]:<16} {key[1]:<24} {population[key]:>12,} "
              f"{len(samples[key]):>8,}")


if __name__ == "__main__":
    main()
