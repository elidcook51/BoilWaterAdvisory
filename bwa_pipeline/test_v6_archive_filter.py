"""Synthetic end-to-end checks for the v6 archive filter and plan.

No network: archive._archive_one is replaced with a stub that records
the order it was called in. Run with:
    python test_v6_archive_filter.py
"""

import csv
import json
import sys
import tempfile
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
import archive
import archive_filter
from state import RunState


ADVISORY = ("A precautionary boil water advisory is in effect for "
            "residents. Officials say customers should boil water "
            "before drinking it until tests are clear. ") * 6
JUNK = ("The waterfront festival drew a large crowd on Saturday, "
        "with food trucks, live music, and a water polo exhibition "
        "for families visiting the park. ") * 6


def write_links(path, urls):
    with open(path, "w", newline="", encoding="utf-8") as f:
        writer = csv.writer(f)
        writer.writerow(["url", "source", "source_name", "publish_date",
                         "capture_date", "title", "query"])
        for url in urls:
            writer.writerow([url, "gdelt_bq", "example", "2020-01-02",
                             "", "", "bq:slug-water"])


def main():
    with tempfile.TemporaryDirectory() as tmp:
        root = Path(tmp)
        links = root / "links_pruned.csv"
        out = root / "texts.csv"
        loaded = [f"https://local{i}.example.com/news/boil-water-advisory-{i}"
                  for i in range(12)]
        loaded += [f"https://fun{i}.example.com/waterfront-water-polo-{i}"
                   for i in range(12)]
        explicit = "https://news.example.com/local/boil-water-advisory-issued"
        main_break = "https://news.example.com/local/water-main-break-closes-road"
        outage = "https://town.example.com/news/water-outage-affects-residents"
        weak = "https://news.example.com/news/drinking-water-projects-discussed"
        junk = "https://news.example.com/sports/water-polo-waterfront-festival"
        junk2 = "https://news.example.com/lifestyle/water-park-opens-for-summer"
        extra_junk = [f"https://news{i}.example.com/sports/water-polo-{i}" for i in range(4)]
        deterministic = "https://news.example.com/local/water-main-break-old"
        no_snapshot = "https://news.example.com/local/boil-water-notice-gone"
        empty = "https://news.example.com/local/boil-water-advisory-empty"
        urls = loaded + extra_junk + [explicit, main_break, outage, weak, junk, junk2,
                         deterministic, no_snapshot, empty]
        write_links(links, urls)

        state = RunState(root / "texts_state.db")
        for i, url in enumerate(loaded):
            state.record_url(url, "loaded", "live",
                             ADVISORY if i < 12 else JUNK)
        state.record_url(explicit, "wayback-retry", "http 404")
        state.record_url(main_break, "failed", "worker failed: boom")
        state.record_url(outage, "archive-deferred", "available_http_503")
        state.record_url(weak, "wayback-retry", "timeout")
        state.record_url(junk, "wayback-retry", "http 404")
        state.record_url(junk2, "wayback-retry", "http 404")
        for url in extra_junk:
            state.record_url(url, "wayback-retry", "http 404")
        state.record_url(deterministic, "archive-deferred",
                         "snapshot text too short (20 chars)")
        state.record_url(no_snapshot, "no-snapshot", "no wayback snapshot")
        state.record_url(empty, "loaded", "legacy", "")
        state.close()

        manifest = archive_filter.build_plan(
            links, out, audit_size=4, training_scale=0.01)
        plan_path = root / "texts_archive_plan.csv"
        first = plan_path.read_bytes()
        rows = {row["url"]: row for row in
                csv.DictReader(open(plan_path, encoding="utf-8"))}
        assert set(rows) == {explicit, main_break, outage, weak, junk, junk2, *extra_junk}
        assert rows[explicit]["tier"] == "now"
        assert rows[main_break]["tier"] == "now"
        assert rows[junk]["tier"] == "skip"
        assert manifest["audit_urls"] == 4
        assert all(row["tier"] in ("bulk", "skip")
                   for row in rows.values() if row["audit_sample"] == "1")

        archive_filter.build_plan(links, out, audit_size=4,
                                  training_scale=0.01)
        assert plan_path.read_bytes() == first, "plan is not deterministic"

        # Simulate the overnight unfiltered run resolving one planned
        # URL and proving another has no snapshot. The plan is stale
        # now; archive.py must intersect it with the current queue.
        state = RunState(root / "texts_state.db")
        state.record_url(main_break, "loaded", "wayback", ADVISORY)
        state.record_url(outage, "no-snapshot", "no wayback snapshot")
        state.close()

        calls = []

        def fake_archive_one(url, publish_date, *args, **kwargs):
            calls.append(url)
            return url, "loaded", "wayback", ADVISORY

        archive._archive_one = fake_archive_one
        count, loaded_count = archive.archive_all(
            links, out, workers=1, archive_rate=0,
            archive_api="available", heartbeat_secs=0,
            plan_csv=plan_path, tiers="now,next")
        assert explicit in calls
        assert main_break not in calls and outage not in calls
        assert junk not in calls and junk2 not in calls
        assert calls[0] == explicit, calls
        assert count == loaded_count == len(calls)

        state = RunState(root / "texts_state.db")
        assert state.get_record(junk)["status"] == "wayback-retry"
        assert state.get_record(main_break)["text"] == ADVISORY
        assert state.get_record(deterministic)["status"] == "archive-deferred"
        state.close()
        archive_manifest = json.loads(
            (root / "texts_archive_manifest.json").read_text())
        assert archive_manifest["totals"]["plan"]["plan_stale_or_resolved"] >= 2

        # The audit pseudo-tier runs flagged bulk/skip rows only, and
        # the wider retry-deferred queue includes deterministic rows.
        calls.clear()
        archive.archive_all(links, out, workers=1, archive_rate=0,
                            archive_api="available", heartbeat_secs=0,
                            plan_csv=plan_path, tiers="audit")
        assert calls and all(rows[url]["audit_sample"] == "1"
                             for url in calls)

        wider = archive_filter.build_plan(
            links, out, audit_size=0, training_scale=0.01,
            retry_deferred=True)
        wider_rows = {row["url"]: row for row in
                      csv.DictReader(open(plan_path, encoding="utf-8"))}
        assert deterministic in wider_rows
        assert wider["retry_deferred"] is True

    print("test_v6_archive_filter: all checks passed")


if __name__ == "__main__":
    main()
