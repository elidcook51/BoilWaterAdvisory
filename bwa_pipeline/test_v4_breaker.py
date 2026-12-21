"""Verify the v4 archive command (archive.py) and its circuit breaker.

A local fake archive server stands in for web.archive.org, with modes
the test switches between runs. No live sites are hit.

  B1  happy path (CDX): deferred rows load via snapshot, breaker closed
  B2  breaker trips after 10 consecutive CDX failures: exactly 10 CDX
      calls -- one per URL, 10 distinct URLs -- for 40 queued URLs
      (workers=1), rest deferred with zero further requests, fast
      exit, manifest says breaker open; a second run inside the
      cooldown sends zero more requests
  B3  half-open probe success: after the cooldown, one probe closes the
      breaker and the queue resumes in the same run
  B4  half-open probe failure: cooldown doubles (1s -> 2s), one probe
      call only, rows stay deferred
  B5  wayback/available API happy path loads rows
  B6  available server-error-inside-200 counts as a failure and trips
  B7  "no snapshot" is terminal and does NOT trip the breaker
  B8  a worker never dies on one URL (lookup raising becomes deferred)
  B9  mid-run trip with real concurrency: submission stops, in-flight
      outcomes still record, and the tail keeps its exact DB status
      and note (the v6.1 fix for the 1.8M-"attempted" run)
  B10 half-open probe success with workers=4 resumes and finishes
  B11 half-open probe failure with workers=4 makes one call and stops

Run: ~/workspace/bwa_build/.venv/bin/python test_v4_breaker.py
"""
import json
import os
import shutil
import sys
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.parse import parse_qs, urlparse

for _v in ("http_proxy", "https_proxy", "HTTP_PROXY", "HTTPS_PROXY",
           "ALL_PROXY", "all_proxy", "no_proxy", "NO_PROXY"):
    os.environ.pop(_v, None)
os.environ["NO_PROXY"] = "localhost,127.0.0.1"

sys.path.insert(0, str(Path(__file__).resolve().parent))
import pandas as pd
import archive
from state import RunState

OUT = Path("/tmp/v4_breaker_out")
shutil.rmtree(OUT, ignore_errors=True)
OUT.mkdir(parents=True, exist_ok=True)
failures = []

ARTICLE = ("<html><head><title>Test article</title></head><body><article>"
           "<p>" + ("Boil water advisory issued for the town after a water "
                    "main break. Residents should boil water before "
                    "drinking. " * 12) + "</p></article></body></html>")

PORT = 8941
BASE = f"http://127.0.0.1:{PORT}"
STATE = {"mode": "ok", "cdx_calls": 0, "available_calls": 0,
         "snapshot_calls": 0, "ok_cdx_budget": 0}
STATE_LOCK = threading.Lock()


def _bump(key):
    with STATE_LOCK:
        STATE[key] += 1
        return STATE[key]


class Handler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def log_message(self, *args):
        pass

    def _send(self, status, body, ctype="text/html"):
        data = body.encode() if isinstance(body, str) else body
        self.send_response(status)
        self.send_header("Content-Type", ctype)
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    def _snapshot_for(self, original):
        return (f"{BASE}/web/20240603000000id_/{original}")

    def do_GET(self):
        parsed = urlparse(self.path)
        if parsed.path == "/cdx":
            _bump("cdx_calls")
            mode = STATE["mode"]
            if mode == "ok-then-429":
                with STATE_LOCK:
                    if STATE["ok_cdx_budget"] > 0:
                        STATE["ok_cdx_budget"] -= 1
                        mode = "ok"
                    else:
                        mode = "429"
            if mode == "429":
                self._send(429, "<html><body>rate limit exceeded, try later"
                           "</body></html>")
                return
            qs = parse_qs(parsed.query)
            url = qs.get("url", [""])[0]
            if mode == "empty":
                rows = [["urlkey", "timestamp", "original", "mimetype",
                         "statuscode", "digest", "length"]]
                self._send(200, json.dumps(rows), "application/json")
                return
            original = url.replace("/gone/", "/article/")
            rows = [["urlkey", "timestamp", "original", "mimetype",
                     "statuscode", "digest", "length"],
                    ["com,example)/x", "20240603000000", original,
                     "text/html", "200", "abc", "1234"]]
            self._send(200, json.dumps(rows), "application/json")
            return
        if parsed.path == "/wayback/available":
            _bump("available_calls")
            qs = parse_qs(parsed.query)
            url = qs.get("url", [""])[0]
            if STATE["mode"] == "available-timeout":
                self._send(200, json.dumps(
                    {"archived_snapshots": {}, "error": "timeout"}),
                    "application/json")
                return
            original = url.replace("/gone/", "/article/")
            self._send(200, json.dumps(
                {"url": url, "archived_snapshots": {"closest": {
                    "status": "200", "available": True,
                    "url": self._snapshot_for(original),
                    "timestamp": "20240603000000"}}}), "application/json")
            return
        if parsed.path.startswith("/web/") and "id_/" in parsed.path:
            _bump("snapshot_calls")
            self._send(200, ARTICLE)
            return
        self._send(404, "unknown path")


def start_server(port):
    srv = ThreadingHTTPServer(("127.0.0.1", port), Handler)
    threading.Thread(target=srv.serve_forever, daemon=True).start()
    return srv


def check(label, ok, detail=""):
    print(f"  {'PASS' if ok else 'FAIL'}: {label} {detail}")
    if not ok:
        failures.append(label)


def setup_run(stem, urls):
    """Fresh links file + state DB with every URL deferred by the live pass."""
    links = OUT / f"{stem}_links.csv"
    pd.DataFrame([{"url": u, "publish_date": "2024-06-03",
                   "source": "gdelt_bq"} for u in urls]).to_csv(links, index=False)
    out = OUT / f"{stem}_texts.csv"
    state = RunState(str(OUT / f"{stem}_texts_state.db"))
    for u in urls:
        state.record_url(u, "wayback-retry", "HTTP 404")
    state.close()
    return str(links), str(out)


def read_manifest(stem):
    return json.loads((OUT / f"{stem}_texts_archive_manifest.json").read_text())


def read_out(path):
    return pd.read_csv(path, dtype=str).fillna("")


start_server(PORT)
time.sleep(0.3)

# ---------------- B1: happy path ----------------
print("=== B1: CDX happy path ===")
STATE["mode"] = "ok"
urls = [f"{BASE}/gone/{i}" for i in range(1, 5)]
links, out = setup_run("b1", urls)
before = (STATE["cdx_calls"], STATE["snapshot_calls"])
count, loaded = archive.archive_all(
    links, out, workers=2, archive_rate=0, cdx_base=f"{BASE}/cdx",
    archive_base=BASE)
check("4 attempted, 4 loaded", (count, loaded) == (4, 4), f"({count}, {loaded})")
check("4 CDX lookups + 4 snapshot fetches",
      (STATE["cdx_calls"] - before[0],
       STATE["snapshot_calls"] - before[1]) == (4, 4))
rows = read_out(out)
check("texts.csv has all 4 rows loaded, in input order",
      list(rows["Link"]) == urls
      and list(rows["Loaded"]) == ["True"] * 4)
check("breaker closed in the manifest",
      read_manifest("b1")["breaker"]["state"] == "closed")

# ---------------- B2: breaker trips ----------------
print("=== B2: breaker trips after 10 consecutive CDX failures ===")
STATE["mode"] = "429"
urls = [f"{BASE}/gone/{i}" for i in range(1, 41)]
links, out = setup_run("b2", urls)
before = STATE["cdx_calls"]
t0 = time.time()
count, loaded = archive.archive_all(
    links, out, workers=1, archive_rate=0, cdx_base=f"{BASE}/cdx",
    archive_base=BASE, breaker_cooldown=0.5)
el = time.time() - t0
calls = STATE["cdx_calls"] - before
check("10 attempted, 0 loaded (not 40: the rest never got a request)",
      (count, loaded) == (10, 0), f"({count}, {loaded})")
check("exactly 10 CDX calls, then zero further requests",
      calls == 10, f"({calls} calls)")
check("fast exit (no per-URL sleeps)", el < 20, f"({el:.1f}s)")
manifest = read_manifest("b2")
check("manifest says breaker open, 10 consecutive failures",
      manifest["breaker"]["state"] == "open"
      and manifest["breaker"]["consecutive"] >= 10,
      f"({manifest['breaker']})")
check("manifest separates attempted from left queued",
      manifest["totals"]["queued"] == 40
      and manifest["totals"]["attempted"] == 10
      and manifest["totals"]["left_queued"] == 30
      and manifest["totals"]["deferred"] == 10
      and "breaker_open" not in manifest["taxonomy"],
      f"({manifest['totals']})")
state = RunState(str(OUT / "b2_texts_state.db"))
check("only the 10 attempted rows became archive-deferred",
      all(state.get_record(u)["status"] == "archive-deferred"
          for u in urls[:10]))
check("the 30 unattempted rows keep their exact status and note",
      all(state.get_record(u)["status"] == "wayback-retry"
          and state.get_record(u)["note"] == "HTTP 404" for u in urls[10:]))
state.close()
before = STATE["cdx_calls"]
t0 = time.time()
count, loaded = archive.archive_all(
    links, out, workers=1, archive_rate=0, cdx_base=f"{BASE}/cdx",
    archive_base=BASE, retry_deferred=True, breaker_cooldown=0.5)
el = time.time() - t0
check("second run inside the cooldown sends zero CDX requests",
      STATE["cdx_calls"] - before == 0, f"(+{STATE['cdx_calls'] - before})")
check("second run exits 0 quickly", el < 5, f"({el:.1f}s)")
check("cooldown run attempted nothing and left all 40 queued",
      (count, loaded) == (0, 0)
      and read_manifest("b2")["totals"]["left_queued"] == 40
      and read_manifest("b2")["totals"]["deferred"] == 0)
state = RunState(str(OUT / "b2_texts_state.db"))
check("cooldown run touched no status at all",
      all(state.get_record(u)["status"] == "archive-deferred"
          for u in urls[:10])
      and all(state.get_record(u)["status"] == "wayback-retry"
              and state.get_record(u)["note"] == "HTTP 404"
              for u in urls[10:]))
state.close()

# ---------------- B3: half-open probe success ----------------
print("=== B3: half-open probe success resumes the queue ===")
time.sleep(0.6)  # past the 0.5s cooldown
STATE["mode"] = "ok"
before = (STATE["cdx_calls"], STATE["snapshot_calls"])
count, loaded = archive.archive_all(
    links, out, workers=1, archive_rate=0, cdx_base=f"{BASE}/cdx",
    archive_base=BASE, retry_deferred=True, breaker_cooldown=0.5)
check("all 40 deferred rows loaded after the probe closed the breaker",
      (count, loaded) == (40, 40), f"({count}, {loaded})")
check("probe + full queue ran (40 lookups, 40 snapshots)",
      (STATE["cdx_calls"] - before[0],
       STATE["snapshot_calls"] - before[1]) == (40, 40))
check("breaker closed again in the manifest",
      read_manifest("b2")["breaker"]["state"] == "closed")

# ---------------- B4: half-open probe failure doubles the cooldown ----------------
print("=== B4: half-open probe failure doubles the cooldown ===")
STATE["mode"] = "429"
links, out = setup_run("b4", urls)
archive.archive_all(links, out, workers=1, archive_rate=0,
                    cdx_base=f"{BASE}/cdx", archive_base=BASE,
                    breaker_cooldown=1.0)
time.sleep(1.1)  # past the 1s cooldown
before = STATE["cdx_calls"]
count, loaded = archive.archive_all(
    links, out, workers=1, archive_rate=0, cdx_base=f"{BASE}/cdx",
    archive_base=BASE, retry_deferred=True, breaker_cooldown=1.0)
check("probe failure: exactly 1 CDX call, 1 attempted, 0 loaded",
      STATE["cdx_calls"] - before == 1 and (count, loaded) == (1, 0),
      f"(+{STATE['cdx_calls'] - before} calls, count={count})")
check("failed probe left the other 39 queued, unchurned",
      read_manifest("b4")["totals"]["left_queued"] == 39)
manifest = read_manifest("b4")
check("cooldown doubled to 2s, breaker open",
      manifest["breaker"]["state"] == "open"
      and manifest["breaker"]["cooldown"] == 2.0,
      f"({manifest['breaker']})")

# ---------------- B5: available API happy path ----------------
print("=== B5: wayback/available happy path ===")
STATE["mode"] = "ok"
links, out = setup_run("b5", [f"{BASE}/gone/{i}" for i in range(1, 5)])
before = (STATE["available_calls"], STATE["snapshot_calls"])
count, loaded = archive.archive_all(
    links, out, workers=2, archive_rate=0, archive_api="available",
    available_base=f"{BASE}/wayback/available", archive_base=BASE)
check("4 attempted, 4 loaded via available",
      (count, loaded) == (4, 4), f"({count}, {loaded})")
check("4 available lookups + 4 snapshot fetches",
      (STATE["available_calls"] - before[0],
       STATE["snapshot_calls"] - before[1]) == (4, 4))

# ---------------- B6: available server-error trips the breaker ----------------
print("=== B6: available server-error-inside-200 trips the breaker ===")
STATE["mode"] = "available-timeout"
links, out = setup_run("b6", urls)
before = STATE["available_calls"]
count, loaded = archive.archive_all(
    links, out, workers=1, archive_rate=0, archive_api="available",
    available_base=f"{BASE}/wayback/available", archive_base=BASE,
    breaker_cooldown=600)
# v5 contract: one breaker outcome per URL, but each URL retries the
# lookup once, so 10 failing URLs make 20 available calls.
check("20 available calls (10 URLs x 2 attempts), 0 loaded",
      STATE["available_calls"] - before == 20 and loaded == 0,
      f"(+{STATE['available_calls'] - before} calls)")
check("breaker open in the manifest",
      read_manifest("b6")["breaker"]["state"] == "open")
check("10 attempted, 30 left queued",
      count == 10 and read_manifest("b6")["totals"]["left_queued"] == 30,
      f"(count={count})")

# ---------------- B7: no snapshot is terminal ----------------
print("=== B7: no snapshot does not trip the breaker ===")
STATE["mode"] = "empty"
links, out = setup_run("b7", [f"{BASE}/gone/{i}" for i in range(1, 6)])
before = STATE["cdx_calls"]
count, loaded = archive.archive_all(
    links, out, workers=2, archive_rate=0, cdx_base=f"{BASE}/cdx",
    archive_base=BASE)
check("5 attempted, 0 loaded, 5 lookups",
      (count, loaded) == (5, 0) and STATE["cdx_calls"] - before == 5,
      f"({count}, {loaded})")
check("breaker stayed closed",
      read_manifest("b7")["breaker"]["state"] == "closed")
state = RunState(str(OUT / "b7_texts_state.db"))
check("rows recorded as no-snapshot (terminal)",
      all(state.get_record(u)["status"] == "no-snapshot"
          for u in [f"{BASE}/gone/{i}" for i in range(1, 6)]))
state.close()

# ---------------- B8: worker never dies ----------------
print("=== B8: a raising lookup becomes a deferred row ===")
STATE["mode"] = "ok"
links, out = setup_run("b8", [f"{BASE}/gone/{i}" for i in range(1, 5)])
orig_lookup = archive._cdx_lookup
calls = []


def flaky_lookup(*args, **kwargs):
    calls.append(1)
    if len(calls) == 2:
        raise RuntimeError("boom in the archive worker")
    return orig_lookup(*args, **kwargs)


archive._cdx_lookup = flaky_lookup
count, loaded = archive.archive_all(
    links, out, workers=1, archive_rate=0, cdx_base=f"{BASE}/cdx",
    archive_base=BASE)
archive._cdx_lookup = orig_lookup
check("run finished despite the raising lookup",
      count == 4, f"(count={count})")
state = RunState(str(OUT / "b8_texts_state.db"))
rec = state.get_record(f"{BASE}/gone/2")
check("raising URL recorded as archive-deferred",
      rec is not None and rec["status"] == "archive-deferred"
      and "worker failed" in rec["note"], f"({rec})")
check("other URLs still loaded",
      loaded == 3, f"(loaded={loaded})")
state.close()


# ---------------- B9: mid-run trip, real concurrency ----------------
print("=== B9: mid-run trip stops submission, tail untouched ===")
STATE["mode"] = "ok-then-429"
STATE["ok_cdx_budget"] = 20
urls9 = [f"{BASE}/gone/{i}" for i in range(1, 401)]
links, out = setup_run("b9", urls9)
before = STATE["cdx_calls"]
t0 = time.time()
count, loaded = archive.archive_all(
    links, out, workers=4, archive_rate=0, cdx_base=f"{BASE}/cdx",
    archive_base=BASE, breaker_cooldown=600)
el = time.time() - t0
calls = STATE["cdx_calls"] - before
manifest = read_manifest("b9")
check("genuine in-flight outcomes still recorded (some loaded)",
      loaded >= 5, f"(loaded={loaded}, attempted={count})")
check("submission stopped: CDX calls bounded far below the 400 queue",
      calls < 120, f"({calls} calls in {el:.1f}s)")
check("manifest arithmetic: attempted + left_queued == queued",
      manifest["totals"]["queued"] == 400
      and manifest["totals"]["attempted"] == count
      and count + manifest["totals"]["left_queued"] == 400
      and manifest["totals"]["left_queued"] > 300
      and manifest["breaker"]["state"] == "open"
      and "429" in manifest["breaker"]["last_error"],
      f"({manifest['totals']})")
check("no breaker-open placeholders in the taxonomy",
      "breaker_open" not in manifest["taxonomy"]
      and "breaker open" not in manifest["taxonomy"])
state = RunState(str(OUT / "b9_texts_state.db"))
check("the last 200 URLs keep their exact pre-run status and note",
      all(state.get_record(u)["status"] == "wayback-retry"
          and state.get_record(u)["note"] == "HTTP 404"
          for u in urls9[200:]))
check("loaded rows in the DB match the summary",
      sum(state.get_record(u)["status"] == "loaded" for u in urls9) == loaded)
state.close()

# ---------------- B10: probe success, workers=4 ----------------
print("=== B10: half-open probe success resumes with workers=4 ===")
STATE["mode"] = "429"
urls10 = [f"{BASE}/gone/{i}" for i in range(1, 61)]
links, out = setup_run("b10", urls10)
archive.archive_all(links, out, workers=4, archive_rate=0,
                    cdx_base=f"{BASE}/cdx", archive_base=BASE,
                    breaker_cooldown=0.5)
time.sleep(0.6)
STATE["mode"] = "ok"
before = (STATE["cdx_calls"], STATE["snapshot_calls"])
count, loaded = archive.archive_all(
    links, out, workers=4, archive_rate=0, cdx_base=f"{BASE}/cdx",
    archive_base=BASE, breaker_cooldown=0.5)
check("one probe closed the breaker and the whole queue finished",
      (count, loaded) == (60, 60), f"({count}, {loaded})")
check("exactly one lookup and snapshot per URL, probe included",
      (STATE["cdx_calls"] - before[0],
       STATE["snapshot_calls"] - before[1]) == (60, 60))
check("nothing left queued, breaker closed",
      read_manifest("b10")["totals"]["left_queued"] == 0
      and read_manifest("b10")["breaker"]["state"] == "closed")

# ---------------- B11: probe failure, workers=4 ----------------
print("=== B11: half-open probe failure stops again, workers=4 ===")
STATE["mode"] = "429"
urls11 = [f"{BASE}/gone/{i}" for i in range(1, 201)]
links, out = setup_run("b11", urls11)
archive.archive_all(links, out, workers=4, archive_rate=0,
                    cdx_base=f"{BASE}/cdx", archive_base=BASE,
                    breaker_cooldown=0.5)
time.sleep(0.6)
before = STATE["cdx_calls"]
t0 = time.time()
count, loaded = archive.archive_all(
    links, out, workers=4, archive_rate=0, cdx_base=f"{BASE}/cdx",
    archive_base=BASE, breaker_cooldown=0.5)
el = time.time() - t0
check("failed probe: exactly 1 CDX call and 1 attempted, no churn",
      STATE["cdx_calls"] - before == 1 and (count, loaded) == (1, 0),
      f"(+{STATE['cdx_calls'] - before} calls, {el:.1f}s)")
manifest = read_manifest("b11")
check("cooldown doubled and the rest stayed queued",
      manifest["breaker"]["state"] == "open"
      and manifest["breaker"]["cooldown"] == 1.0
      and manifest["totals"]["left_queued"] == 199,
      f"({manifest['totals']})")
state = RunState(str(OUT / "b11_texts_state.db"))
check("the tail still has its exact pre-run status and note",
      all(state.get_record(u)["status"] == "wayback-retry"
          and state.get_record(u)["note"] == "HTTP 404"
          for u in urls11[100:]))
state.close()

print()
if failures:
    print(f"V4 BREAKER TESTS FAILED: {failures}")
    sys.exit(1)
print("ALL V4 BREAKER CHECKS PASSED")
