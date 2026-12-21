"""Full-runner for the boil water advisory pipeline (v4).

Run one stage on its own or the whole pipeline:
    python run.py discover
    python run.py prune
    python run.py fetch
    python run.py archive-filter
    python run.py archive --plan data/texts_archive_plan.csv --tiers now,next
    python run.py extract
    python run.py dedupe
    python run.py full

Harvesters that bypass the rate-limited GDELT DOC API (their rows are
merged into links.csv, so the rest of the pipeline is unchanged):
    python run.py gkg      # GDELT bulk GKG files, 2015-02-18 onward
    python run.py bq       # GDELT GKG table in BigQuery (needs BQ_KEY_FILE)

v4 stage order: prune (S1 URL-only rules) -> fetch (live only) ->
archive (Wayback, separate long job) -> extract (content gate + LLM)
-> dedupe. `full` runs discover, prune, fetch, extract, dedupe; the
archive pass is NOT in `full`, because it is a weeks-long job over
the deferred rows that must be run from an egress that can reach
archive.org -- run it separately, after the live pass. Never run
fetch and archive at the same time against the same texts.csv /
state DB: concurrent writers can corrupt the export and downgrade
each other's rows.

Options may go before or after the stage name (both work):
    python run.py --data-dir data/backfill fetch --workers 40
    python run.py fetch --data-dir data/backfill --workers 40
fetch/archive read links_pruned.csv when it exists in the data dir
(--links overrides) and print which links file they are using, so a
backfill folder never silently fetches the unpruned set. prune is
non-destructive: links.csv is kept, links_pruned.csv is written
beside it.

Each stage is its own script, run as a subprocess, so it can also be run
directly (for example: python extract.py --texts data/texts.csv
--out data/structured.csv). The `full` command just chains the stages and
stops on the first failure.
"""

import argparse
import csv
import subprocess
import sys
from datetime import date, timedelta
from pathlib import Path

_HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(_HERE))
try:
    import config
    from common import canonicalize_url
except ImportError:
    sys.path.insert(0, str(_HERE.parent / "bwa_pipeline"))
    import config
    from common import canonicalize_url


def _default_since():
    return (date.today() - timedelta(days=365)).isoformat()


def _default_until():
    return date.today().isoformat()


def run_stage(script, *args):
    cmd = [sys.executable, str(_HERE / script)] + [str(a) for a in args]
    print("$", " ".join(cmd), flush=True)
    subprocess.run(cmd, check=True)


def _merge_links(files, out_path):
    seen = set()
    rows = []
    for path in files:
        with open(path, newline="", encoding="utf-8-sig",
                  errors="replace") as f:
            for row in csv.DictReader(f, restkey="_extra_fields"):
                url = (row.get("url") or "").strip()
                # Canonical key: www/http/fragment/query-order
                # variants of one article merge to a single row.
                key = canonicalize_url(url)
                if not url or key in seen:
                    continue
                seen.add(key)
                rows.append(row)
    fieldnames = ["url", "source", "source_name", "publish_date",
                  "capture_date", "title", "query"]
    with open(out_path, "w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=fieldnames, extrasaction="ignore")
        writer.writeheader()
        writer.writerows(rows)
    print(f"Merged {len(rows)} links into {out_path}")


def _merge_into_links(data_dir, new_file):
    """Merge one harvester's output file into the shared links.csv."""
    links = data_dir / "links.csv"
    inputs = [p for p in (links, new_file) if p.exists()]
    if not inputs:
        print(f"Nothing to merge into {links}")
        return
    _merge_links(inputs, links)


def discover(data_dir, since, until, backfill, limit, sources=None,
             retry_failed=False):
    data_dir.mkdir(parents=True, exist_ok=True)
    links = data_dir / "links.csv"
    if retry_failed:
        run_stage("discover.py", "--out", links, "--retry-failed")
        return
    extra = ["--limit", limit] if limit else []
    if sources:
        extra += ["--sources", sources]
    if backfill:
        start_year, end_year = backfill
        year_files = []
        for year in range(start_year, end_year + 1):
            year_out = data_dir / f"links_{year}.csv"
            run_stage("discover.py", "--out", year_out,
                      "--since", f"{year}-01-01", "--until", f"{year}-12-31",
                      *extra)
            year_files.append(year_out)
        _merge_links(year_files, links)
    else:
        run_stage("discover.py", "--out", links,
                  "--since", since, "--until", until, *extra)


def gkg(data_dir, since, until, backfill, limit):
    """Harvest links from GDELT bulk GKG files, merge into links.csv."""
    data_dir.mkdir(parents=True, exist_ok=True)
    out = data_dir / "links_gkg.csv"
    if backfill:
        start_year, end_year = backfill
        for year in range(start_year, end_year + 1):
            args = ["--out", out, "--since", f"{year}-01-01",
                    "--until", f"{year}-12-31", "--resume"]
            if limit:
                args += ["--limit", limit]
            run_stage("gkg.py", *args)
    else:
        args = ["--out", out, "--since", since, "--until", until, "--resume"]
        if limit:
            args += ["--limit", limit]
        run_stage("gkg.py", *args)
    _merge_into_links(data_dir, out)


def bq(data_dir, since, until, backfill, limit, dry_run=False, slim=False):
    """Harvest links from GDELT's GKG table in BigQuery, merge into links.csv."""
    data_dir.mkdir(parents=True, exist_ok=True)
    out = data_dir / "links_bq.csv"
    if backfill:
        start_year, end_year = backfill
        for year in range(start_year, end_year + 1):
            args = ["--out", out, "--since", f"{year}-01-01",
                    "--until", f"{year}-12-31"]
            if limit:
                args += ["--limit", limit]
            if dry_run:
                args += ["--dry-run"]
            if slim:
                args += ["--slim"]
            run_stage("bq.py", *args)
    else:
        args = ["--out", out, "--since", since, "--until", until]
        if limit:
            args += ["--limit", limit]
        if dry_run:
            args += ["--dry-run"]
        if slim:
            args += ["--slim"]
        run_stage("bq.py", *args)
    if not dry_run:
        _merge_into_links(data_dir, out)


def resolve_links(data_dir, links=None):
    """Links file for fetch/archive: explicit --links wins, else
    links_pruned.csv when present, else links.csv.

    Defaulting to the pruned file matters in the backfill folder:
    fetching the unpruned harvest into the same texts.csv/state DB
    would silently change what resume/export mean mid-run.
    """
    if links:
        return Path(links)
    pruned = data_dir / "links_pruned.csv"
    if pruned.exists():
        return pruned
    return data_dir / "links.csv"


def prune(data_dir, links=None, copies=2, keep_drink=False,
          dry_run=False):
    """Prune a links file with the S1 URL-only rules, non-destructively.

    Reads links.csv (or --links) and writes links_pruned.csv beside
    it; the input harvest file is kept, never moved or replaced.
    Never prune a folder whose fetch/archive is still running:
    replacing links_pruned.csv mid-run breaks resume/export.
    """
    data_dir.mkdir(parents=True, exist_ok=True)
    source = Path(links) if links else data_dir / "links.csv"
    pruned = data_dir / "links_pruned.csv"
    if source.resolve() == pruned.resolve():
        print(f"prune: {source} is already the pruned file; refusing "
              f"to prune it in place. Point --links at the harvest "
              f"file instead.")
        sys.exit(1)
    print(f"prune: reading {source}, writing {pruned} "
          f"(input kept)")
    args = [source, "--out", pruned, "--copies", copies]
    if keep_drink:
        args.append("--keep-drink")
    if dry_run:
        args.append("--dry-run")
    run_stage("prune.py", *args)
    if not dry_run:
        print(f"Pruned links are {pruned}; original kept at {source}")


def fetch(data_dir, limit, workers=20, per_host=2, wayback_max=3,
          host_delay=1.0, max_rate=20, curl_cffi=True, chunk_size=2000,
          retry_failed=False, read_timeout=None, links=None):
    """Live-only fetch (v4 Stage 1). No Wayback call happens here.

    wayback_max and chunk_size are accepted for call compatibility
    with v3 and ignored: v4 has no Wayback traffic in the live pass
    and no chunked writes.
    """
    links_file = resolve_links(data_dir, links)
    print(f"fetch: using links file {links_file}")
    args = ["--links", links_file, "--out", data_dir / "texts.csv"]
    if limit:
        args += ["--limit", limit]
    if workers and workers != 20:
        args += ["--workers", str(workers)]
    if per_host and per_host != 2:
        args += ["--per-host", str(per_host)]
    if host_delay is not None and host_delay != 1.0:
        args += ["--per-host-delay", str(host_delay)]
    if max_rate is not None and max_rate != 20:
        args += ["--max-rate", str(max_rate)]
    if read_timeout is not None:
        args += ["--read-timeout", str(read_timeout)]
    if not curl_cffi:
        args += ["--no-curl-cffi"]
    if retry_failed:
        args += ["--retry-failed"]
    run_stage("fetch.py", *args)


def archive_filter(data_dir, retry_deferred=False, links=None,
                   no_model=False, audit_size=None, seed=None):
    """Rank the current Wayback queue without changing the state DB."""
    links_file = resolve_links(data_dir, links)
    print(f"archive-filter: using links file {links_file}")
    args = ["--links", links_file, "--out", data_dir / "texts.csv"]
    if retry_deferred:
        args.append("--retry-deferred")
    if no_model:
        args.append("--no-model")
    if audit_size is not None:
        args += ["--audit-size", audit_size]
    if seed is not None:
        args += ["--seed", seed]
    run_stage("archive_filter.py", *args)


def archive(data_dir, limit, workers=None, archive_rate=None,
            archive_api=None, retry_deferred=False, links=None,
            plan=None, tiers=None, ride_out=False):
    """Wayback pass (v4 Stage 2) over the live pass's deferred rows.

    A separate, long job: run it after the live pass, from any
    machine. Do not run it at the same time as fetch against the
    same texts.csv/state DB. A plain rerun works over wayback-retry
    rows plus transiently deferred rows (including the queue left
    archive-deferred by a circuit-breaker trip, once the cooldown
    has elapsed); --retry-deferred additionally re-attempts rows
    whose snapshot itself was unusable.
    """
    links_file = resolve_links(data_dir, links)
    print(f"archive: using links file {links_file}")
    args = ["--links", links_file, "--out", data_dir / "texts.csv"]
    if limit:
        args += ["--limit", limit]
    if workers:
        args += ["--archive-workers", str(workers)]
    if archive_rate is not None:
        args += ["--archive-rate", str(archive_rate)]
    if archive_api:
        args += ["--archive-api", archive_api]
    if retry_deferred:
        args += ["--retry-deferred"]
    if plan:
        args += ["--plan", plan]
    if tiers:
        args += ["--tiers", tiers]
    if ride_out:
        args += ["--ride-out"]
    run_stage("archive.py", *args)


def extract(data_dir, limit):
    args = ["--texts", data_dir / "texts.csv", "--out", data_dir / "structured.csv"]
    if limit:
        args += ["--limit", limit]
    run_stage("extract.py", *args)


def dedupe(data_dir, model=None, threshold=None, max_pairs=None,
           dry_run=False):
    """Merge duplicate advisories. Cost controls pass through to
    dedupe.py; unset flags use dedupe.py/config defaults (nano,
    capped pairs, checkpointed adjudications)."""
    args = ["--structured", data_dir / "structured.csv",
            "--texts", data_dir / "texts.csv",
            "--out", data_dir / "deduped.csv",
            "--review", data_dir / "dedup_review.csv"]
    if model:
        args += ["--model", model]
    if threshold is not None:
        args += ["--threshold", threshold]
    if max_pairs is not None:
        args += ["--max-pairs", max_pairs]
    if dry_run:
        args += ["--dry-run"]
    run_stage("dedupe.py", *args)


def full(data_dir, since, until, backfill, limit, sources=None,
         retry_failed=False, workers=20, per_host=2, wayback_max=3,
         host_delay=1.0, max_rate=20, curl_cffi=True, chunk_size=2000,
         read_timeout=None, links=None, model=None, threshold=None,
         max_pairs=None):
    # v4: discover, prune, then the live-only fetch, then extract and
    # dedupe. The archive pass is NOT in `full`: it is a separate,
    # weeks-long job over the deferred rows (run.py archive), run
    # after the live pass from whatever egress can reach archive.org.
    # The fetch stage reads the pruned file prune just wrote.
    pruned = data_dir / "links_pruned.csv"
    stages = [
        ("discover", lambda: discover(data_dir, since, until, backfill, limit,
                                      sources, retry_failed)),
        ("prune", lambda: prune(data_dir, links=links)),
        ("fetch", lambda: fetch(data_dir, limit, workers, per_host,
                                wayback_max, host_delay, max_rate,
                                curl_cffi, chunk_size, retry_failed,
                                read_timeout, links=pruned)),
        ("extract", lambda: extract(data_dir, limit)),
        ("dedupe", lambda: dedupe(data_dir, model, threshold,
                                  max_pairs)),
    ]
    for name, fn in stages:
        print(f"=== {name} ===", flush=True)
        try:
            fn()
        except subprocess.CalledProcessError as e:
            print(f"Stage '{name}' failed (exit {e.returncode}); stopping.")
            sys.exit(1)
    print("Full run finished.")


def main():
    # Every option uses default=SUPPRESS: with the same options on
    # both the top-level parser and each subparser, ordinary defaults
    # on the subparser silently overwrote values given before the
    # stage name (`run.py --data-dir X fetch` used the default dir).
    # SUPPRESS means "absent" leaves the namespace untouched, so an
    # option works on either side of the stage name; real defaults
    # are filled in after parsing, below.
    common = argparse.ArgumentParser(add_help=False)
    common.add_argument("--data-dir", default=argparse.SUPPRESS,
                        help="folder for the pipeline CSVs (default: "
                             "bwa_pipeline/data)")
    common.add_argument("--since", default=argparse.SUPPRESS,
                        help="discovery window start, YYYY-MM-DD (default: 12 months ago)")
    common.add_argument("--until", default=argparse.SUPPRESS,
                        help="discovery window end, YYYY-MM-DD (default: today)")
    common.add_argument("--backfill", nargs=2, type=int, metavar=("START", "END"),
                        default=argparse.SUPPRESS,
                        help="historical run: discover year by year, "
                             "e.g. --backfill 2015 2024")
    common.add_argument("--limit", type=int, default=argparse.SUPPRESS,
                        help="smoke-test cap on rows per stage (not used by dedupe)")
    common.add_argument("--sources", default=argparse.SUPPRESS,
                        help="comma-separated discovery sources for the discover "
                             "stage (gdelt_doc,google_news_rss,gnews,newsdata,"
                             "mediacloud,gov); default is all of them")
    common.add_argument("--retry-failed", action="store_true",
                        default=argparse.SUPPRESS,
                        help="discover stage: retry the GDELT weeks listed "
                             "in failed_windows.csv instead of discovering; "
                             "fetch stage: re-attempt only rows previously "
                             "recorded FAILED (or wayback-retry) instead of "
                             "resuming past them; archive stage: accepted "
                             "as an alias for --retry-deferred")
    common.add_argument("--retry-deferred", action="store_true",
                        default=argparse.SUPPRESS,
                        help="archive stage only: also re-attempt rows "
                             "deferred by an earlier archive pass "
                             "(archive-deferred), not just live-deferred "
                             "rows")
    common.add_argument("--dry-run", action="store_true",
                        default=argparse.SUPPRESS,
                        help="bq stage: report estimated BigQuery bytes "
                             "without executing; prune stage: report "
                             "only, write no file; dedupe stage: "
                             "blocking + cost estimate, no LLM calls")
    common.add_argument("--links", default=argparse.SUPPRESS,
                        help="fetch/archive stages: links CSV to read "
                             "(default: links_pruned.csv in the data "
                             "dir when present, else links.csv); "
                             "prune stage: harvest file to prune "
                             "(default: links.csv)")
    common.add_argument("--copies", type=int, default=argparse.SUPPRESS,
                        help="prune stage only: copies kept per "
                             "normalized slug (default 2)")
    common.add_argument("--keep-drink", action="store_true",
                        default=argparse.SUPPRESS,
                        help="prune stage only: do not drop "
                             "bq:slug-drink rows")
    common.add_argument("--model", default=argparse.SUPPRESS,
                        help="dedupe stage only: adjudication model "
                             "(default: config.DEDUP_MODEL, "
                             "gpt-4.1-nano)")
    common.add_argument("--threshold", type=float,
                        default=argparse.SUPPRESS,
                        help="dedupe stage only: min LLM confidence "
                             "to auto-merge (default 0.6)")
    common.add_argument("--max-pairs", type=int,
                        default=argparse.SUPPRESS,
                        help="dedupe stage only: cap LLM adjudications "
                             "(default: config.DEDUP_MAX_PAIRS; "
                             "0 = no cap)")
    common.add_argument("--workers", type=int, default=argparse.SUPPRESS,
                        help="fetch stage only: fetch N URLs concurrently "
                             "(default 20, the measured knee; 1 is "
                             "sequential)")
    common.add_argument("--per-host", type=int, default=argparse.SUPPRESS,
                        help="fetch stage only: max concurrent requests to "
                             "one website (default 2; only with --workers)")
    common.add_argument("--per-host-delay", type=float, default=argparse.SUPPRESS,
                        help="fetch stage only: minimum seconds between two "
                             "requests to the same website (default 1.0; "
                             "only with --workers)")
    common.add_argument("--max-rate", type=float, default=argparse.SUPPRESS,
                        help="fetch stage only: max requests per second "
                             "across all websites (default 20; 0 for no "
                             "cap; only with --workers)")
    common.add_argument("--read-timeout", type=float, default=argparse.SUPPRESS,
                        help="fetch stage only: live read timeout in "
                             "seconds (default 8)")
    common.add_argument("--archive-workers", type=int, default=argparse.SUPPRESS,
                        help="archive stage only: concurrent archive "
                             "lookups/fetches (default 4)")
    common.add_argument("--archive-rate", type=float, default=argparse.SUPPRESS,
                        help="archive stage only: max archive.org "
                             "requests/second (default 2; 0 for no cap)")
    common.add_argument("--archive-api", choices=["cdx", "available"],
                        default=argparse.SUPPRESS,
                        help="archive stage only: snapshot-availability "
                             "API (default cdx)")
    common.add_argument("--plan", default=argparse.SUPPRESS,
                        help="archive stage only: plan CSV from "
                             "archive_filter.py")
    common.add_argument("--tiers", default=argparse.SUPPRESS,
                        help="archive stage only: plan tiers, e.g. "
                             "now,next or audit")
    common.add_argument("--ride-out", action="store_true",
                        default=argparse.SUPPRESS,
                        help="archive stage only: long-run mode -- "
                             "wait out circuit-breaker cooldowns "
                             "in-process and probe archive.org again "
                             "instead of exiting, until the queue is "
                             "done or you press Ctrl+C")
    common.add_argument("--no-model", action="store_true",
                        default=argparse.SUPPRESS,
                        help="archive-filter stage only: URL rules "
                             "without the local training sample")
    common.add_argument("--audit-size", type=int,
                        default=argparse.SUPPRESS,
                        help="archive-filter stage only: bulk/skip "
                             "audit URLs to flag (default 6000)")
    common.add_argument("--seed", type=int, default=argparse.SUPPRESS,
                        help="archive-filter stage only: deterministic "
                             "training/audit seed")
    common.add_argument("--curl-cffi", action=argparse.BooleanOptionalAction,
                        default=argparse.SUPPRESS,
                        help="fetch stage only: try curl_cffi "
                             "impersonate=chrome as a second attempt after "
                             "httpx 403/429 (default on; --no-curl-cffi "
                             "disables it)")
    common.add_argument("--chunk-size", type=int, default=argparse.SUPPRESS,
                        help="accepted for call compatibility with v3; "
                             "ignored (v4 has no chunked writes)")
    common.add_argument("--wayback-max", type=int, default=argparse.SUPPRESS,
                        help="accepted for call compatibility with v3; "
                             "ignored (no Wayback traffic in the live pass)")
    common.add_argument("--slim", action="store_true",
                        default=argparse.SUPPRESS,
                        help="bq stage only: read only DATE + URL from BigQuery "
                             "and filter on the URL slug alone (far fewer bytes "
                             "scanned; noisier links, screened later by the "
                             "extract content gate)")

    parser = argparse.ArgumentParser(
        description="Run the boil water advisory pipeline, one stage or all of it.",
        parents=[common])
    sub = parser.add_subparsers(dest="stage", required=True)
    sub.add_parser("discover", parents=[common],
                   help="collect candidate article links")
    sub.add_parser("gkg", parents=[common],
                   help="harvest links from GDELT bulk GKG files (2015+)")
    sub.add_parser("bq", parents=[common],
                   help="harvest links from GDELT GKG in BigQuery")
    sub.add_parser("prune", parents=[common],
                   help="prune links.csv into links_pruned.csv "
                   "(non-destructive; input kept)")
    sub.add_parser("fetch", parents=[common],
                   help="download article text for each link (live only; "
                   "reads links_pruned.csv when present)")
    sub.add_parser("archive-filter", parents=[common],
                   help="rank the current Wayback queue into tiers")
    sub.add_parser("archive", parents=[common],
                   help="recover deferred URLs from the Wayback Machine")
    sub.add_parser("extract", parents=[common],
                   help="run the LLM extraction over article texts")
    sub.add_parser("dedupe", parents=[common],
                   help="merge duplicate advisories (--model/--threshold/"
                   "--max-pairs/--dry-run control LLM cost)")
    sub.add_parser("full", parents=[common],
                   help="run discover, prune, fetch, extract, dedupe in "
                        "order (no archive pass; run it separately)")
    args = parser.parse_args()

    # Fill in defaults for options given on neither side of the
    # stage name (see the SUPPRESS note above).
    defaults = {
        "data_dir": str(config.DATA_DIR), "since": _default_since(),
        "until": _default_until(), "backfill": None, "limit": None,
        "sources": None, "retry_failed": False,
        "retry_deferred": False, "dry_run": False, "links": None,
        "copies": 2, "keep_drink": False, "model": None,
        "threshold": None, "max_pairs": None, "workers": 20,
        "per_host": 2, "per_host_delay": 1.0, "max_rate": 20,
        "read_timeout": None, "archive_workers": None,
        "archive_rate": None, "archive_api": None, "curl_cffi": True,
        "chunk_size": 2000, "wayback_max": 3, "slim": False,
        "plan": None, "tiers": None, "ride_out": False,
        "no_model": False,
        "audit_size": None, "seed": None,
    }
    for name, value in defaults.items():
        if not hasattr(args, name):
            setattr(args, name, value)

    if args.backfill and args.backfill[0] > args.backfill[1]:
        parser.error("--backfill START must be <= END")

    data_dir = Path(args.data_dir)
    stages = {
        "discover": lambda: discover(data_dir, args.since, args.until,
                                     args.backfill, args.limit, args.sources,
                                     args.retry_failed),
        "gkg": lambda: gkg(data_dir, args.since, args.until,
                           args.backfill, args.limit),
        "bq": lambda: bq(data_dir, args.since, args.until,
                         args.backfill, args.limit, args.dry_run, args.slim),
        "prune": lambda: prune(data_dir, links=args.links,
                               copies=args.copies,
                               keep_drink=args.keep_drink,
                               dry_run=args.dry_run),
        "fetch": lambda: fetch(data_dir, args.limit, args.workers,
                               args.per_host, args.wayback_max,
                               args.per_host_delay, args.max_rate,
                               args.curl_cffi, args.chunk_size,
                               args.retry_failed, args.read_timeout,
                               links=args.links),
        "archive-filter": lambda: archive_filter(
            data_dir, retry_deferred=args.retry_deferred,
            links=args.links, no_model=args.no_model,
            audit_size=args.audit_size, seed=args.seed),
        "archive": lambda: archive(data_dir, args.limit,
                                   args.archive_workers, args.archive_rate,
                                   args.archive_api,
                                   args.retry_deferred or args.retry_failed,
                                   links=args.links, plan=args.plan,
                                   tiers=args.tiers,
                                   ride_out=args.ride_out),
        "extract": lambda: extract(data_dir, args.limit),
        "dedupe": lambda: dedupe(data_dir, model=args.model,
                                 threshold=args.threshold,
                                 max_pairs=args.max_pairs,
                                 dry_run=args.dry_run),
        "full": lambda: full(data_dir, args.since, args.until,
                             args.backfill, args.limit, args.sources,
                             args.retry_failed, args.workers,
                             args.per_host, args.wayback_max,
                             args.per_host_delay, args.max_rate,
                             args.curl_cffi, args.chunk_size,
                             args.read_timeout, links=args.links,
                             model=args.model, threshold=args.threshold,
                             max_pairs=args.max_pairs),
    }
    stages[args.stage]()


if __name__ == "__main__":
    main()
