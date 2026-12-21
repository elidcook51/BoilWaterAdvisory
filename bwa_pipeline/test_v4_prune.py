"""Verify the v4 S1 prune stack (prune.py) against the labeled one-day set.

Labeled set: 2024-06-03 slim links (1,623 URLs) with gate outcomes in
~/workspace/bwa_build/ab_test/gate_test/ (slim: 44 passed, 84 review,
12 duplicates = 140 valuable). Expected numbers are agent C's measured
values (v4_research_C.md), recomputed here from the files, not copied
from the report: the combined stack must reproduce 1,623 -> 972 kept
(40.1% cut) with 33 valuable lost and exactly 1 passed lost (the
Tylenol advice page, not a real advisory).

Run: ~/workspace/bwa_build/.venv/bin/python test_v4_prune.py
"""
import csv
import sys
from pathlib import Path
from urllib.parse import urlparse

sys.path.insert(0, str(Path(__file__).resolve().parent))
import prune
import bq
from datetime import date

LINKS = Path("/home/hatch/workspace/user/files/links_slim.csv")
GATE = Path("/home/hatch/workspace/bwa_build/ab_test/gate_test")
failures = []


def check(label, ok, detail=""):
    print(f"  {'PASS' if ok else 'FAIL'}: {label} {detail}")
    if not ok:
        failures.append(label)


def load_gate():
    valuable, passed = set(), set()
    for name in ("gate_passed_slim.csv", "gate_review_slim.csv",
                 "gate_duplicates_slim.csv"):
        with open(GATE / name, newline="", encoding="utf-8") as f:
            for row in csv.DictReader(f):
                valuable.add((row.get("url") or "").strip())
    with open(GATE / "gate_passed_slim.csv", newline="",
              encoding="utf-8") as f:
        for row in csv.DictReader(f):
            passed.add((row.get("url") or "").strip())
    return valuable, passed


rows = list(csv.DictReader(open(LINKS, newline="", encoding="utf-8")))
valuable, passed = load_gate()
assert len(rows) == 1623, len(rows)
assert len(valuable) == 140, len(valuable)
assert len(passed) == 44, len(passed)


def lost(kept_rows):
    kept_urls = {(r.get("url") or "").strip() for r in kept_rows}
    return valuable - kept_urls, passed - kept_urls


def alone(predicate):
    """Apply one rule alone (no slug dedup): (dropped, valuable lost,
    passed lost)."""
    dropped = [r for r in rows if predicate(r)]
    kept = [r for r in rows if not predicate(r)]
    v_lost, p_lost = lost(kept)
    return len(dropped), len(v_lost), len(p_lost)


# --- each rule alone ------------------------------------------------------
print("=== S1 rules, each alone ===")
n, v, p = alone(lambda r: prune.drop_reason(r) == "slug-drink")
check("slug-drink alone: 339 dropped, 2 valuable / 1 passed lost",
      (n, v, p) == (339, 2, 1), f"({n}, {v}, {p})")
n, v, p = alone(lambda r: prune.tld_of(r["url"]) in prune.DROP_TLDS)
check("TLDs .uk/.au/.ie/.nz alone: 245 dropped, 0 lost",
      (n, v, p) == (245, 0, 0), f"({n}, {v}, {p})")
n, v, p = alone(lambda r: any(
    w in urlparse(r["url"].lower()).path for w in prune.DROP_PATH_WORDS))
check("path words maxine/cocktail alone: 93 dropped, 0 lost",
      (n, v, p) == (93, 0, 0), f"({n}, {v}, {p})")
n, v, p = alone(lambda r: any(
    t in prune.host_of(r["url"]) for t in prune.WATER_TOWNS))
check("water-town domains alone: 84 dropped, 0 lost",
      (n, v, p) == (84, 0, 0), f"({n}, {v}, {p})")
n, v, p = alone(lambda r: bool(
    prune.WATERS_WORD.search(urlparse(r["url"].lower()).path)))
check("whole-word waters alone: 81 dropped, 0 lost",
      (n, v, p) == (81, 0, 0), f"({n}, {v}, {p})")

# --- the word boundary matters -------------------------------------------
print("=== whole-word waters keeps watershed ===")
watershed = [r for r in rows if "watershed" in r["url"].lower()]
check("watershed URLs exist in the set", len(watershed) >= 2,
      f"({len(watershed)})")
kept, _ = prune.prune(rows)
kept_urls = {(r.get("url") or "").strip() for r in kept}
check("both Atlanta watershed stories survive the stack",
      "https://www.wsbradio.com/news/local/atlanta-watershed-says-repairs-water-main-break-will-cause-water-interruptions-midtown/VXFXRINE4FDVFONS6BBRNQMC4I" in kept_urls
      and "https://www.wsbtv.com/news/local/atlanta-watershed-says-repairs-water-main-break-will-cause-water-interruptions/PP7LJAVV6VAZHJ76KKPW7WROVU" in kept_urls)
check("a substring waters rule would drop 108 (incl. the watershed pair)",
      len([r for r in rows
           if "waters" in urlparse(r["url"].lower()).path]) == 108)
check(".ca Toronto Atlanta copy survives (kept, not dropped)",
      "https://toronto.citynews.ca/2024/06/03/atlanta-water-woes-extend-into-fourth-day-as-city-finally-cuts-off-gushing-leak" in kept_urls)

# --- combined stack --------------------------------------------------------
print("=== S1 combined stack ===")
kept, reasons = prune.prune(rows)
v_lost, p_lost = lost(kept)
check("combined keep-2: 1,623 -> 972 kept (40.1% cut)",
      len(kept) == 972, f"(kept {len(kept)})")
check("per-rule counts in stack order",
      dict(reasons) == {"slug-drink": 339, "tld": 147, "path-word": 41,
                        "water-town": 30, "waters-word": 32,
                        "extra slug copy": 62}, f"({dict(reasons)})")
check("33 valuable URLs lost, 1 passed lost",
      (len(v_lost), len(p_lost)) == (33, 1), f"({len(v_lost)}, {len(p_lost)})")
check("the 1 passed lost is the Tylenol page, not a real advisory",
      p_lost == {"https://www.oregonlive.com/advice/2024/06/peoples-pharmacy-can-i-have-one-alcoholic-drink-when-taking-tylenol.html"},
      f"({p_lost})")
kept1, _ = prune.prune(rows, copies=1)
check("combined keep-1: 918 kept (43.4% cut)",
      len(kept1) == 918, f"(kept {len(kept1)})")
check("row order and columns preserved",
      [r["url"] for r in kept] == [r["url"] for r in rows
                                   if r["url"] in kept_urls]
      and set(kept[0].keys()) == set(rows[0].keys()))

# --- H1 harvest fix --------------------------------------------------------
print("=== H1 in bq.py ===")
sql = bq.build_sql(date(2024, 6, 3), date(2024, 6, 3))
check("H1: whole-word waters in the SQL",
      r"waters\b" in sql, f"({sql[sql.find('waters'):sql.find('waters') + 40]})")
check("H1: watershed exception in the SQL", "watershed" in sql)
check("H1: substring LIKE '%waters%' is gone",
      "LIKE '%waters%'" not in sql)
sql_slim = bq.build_sql(date(2024, 6, 3), date(2024, 6, 3), slim=True)
check("H1: slim query carries the same fix",
      r"waters\b" in sql_slim and "watershed" in sql_slim)

print()
if failures:
    print(f"V4 PRUNE TESTS FAILED: {failures}")
    sys.exit(1)
print("ALL V4 PRUNE CHECKS PASSED")
