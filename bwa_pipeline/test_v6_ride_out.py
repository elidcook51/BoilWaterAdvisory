"""Verify --ride-out, the v6.2 long-run mode for the archive pass.

A local fake archive server stands in for web.archive.org and
throttles on cue, the way the real availability API did on
2026-12-21. No live sites are hit, and the cooldowns are fractions
of a second so the whole suite runs in well under a minute.

  R1  mid-run trip, workers=1: the run waits, probes with one URL,
      resumes the same queue, and finishes it with exactly one
      lookup per URL; the wait and probe lines carry timestamps and
      the heartbeat shows the next probe time
  R2  a failed probe waits through the doubled cooldown and probes
      again; texts.csv is exported exactly once despite two trips,
      and the manifest's ride_out block tells the truth
  R3  real concurrency (workers=4) against a server that throttles
      for a stretch and then recovers: the queue still finishes,
      nothing is left queued, and no breaker-open placeholders
      appear in the taxonomy
  R4  starting during a cooldown: without the flag the run exits
      with zero requests (plain v6.1), with it the run waits and
      then finishes the queue
  R5  a cooldown bigger than the cap is clamped to the cap, so no
      single wait can park the run for longer than that
  R6  Ctrl+C during a wait exits promptly, keeps every recorded row
      in the DB, leaves the tail untouched, and still writes the
      export and manifest
  R7  the wayback/available endpoint Eli actually runs, refusing
      probes with the same upstream-403-inside-a-200 shape

Run: ~/workspace/bwa_build/.venv/bin/python test_v6_ride_out.py
"""
import contextlib
import io
import json
import os
import re
import shutil
import signal
import subprocess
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

OUT = Path("/tmp/v6_ride_out")
shutil.rmtree(OUT, ignore_errors=True)
OUT.mkdir(parents=True, exist_ok=True)
failures = []

ARTICLE = ("<html><head><title>Test article</title></head><body><article>"
           "<p>" + ("Boil water advisory issued for the town after a water "
                    "main break. Residents should boil water before "
                    "drinking. " * 12) + "</p></article></body></html>")

PORT = 8947
BASE = f"http://127.0.0.1:{PORT}"
STATE = {}
STATE_LOCK = threading.Lock()


def reset_server(**kwargs):
    """Fresh counters and a fresh throttle script for one test.

    fail_first: the first N CDX lookups get a 429, then the server
    recovers. ok_first + fail_secs: N lookups succeed, then every
    lookup 429s for fail_secs seconds from the first refusal, which
    is closer to how archive.org actually behaved.
    """
    with STATE_LOCK:
        STATE.clear()
        STATE.update({"fail_first": 0, "ok_first": None, "fail_secs": 0.0,
                      "fail_until": None, "always_429": False,
                      "cdx_calls": 0, "snapshot_calls": 0,
                      "available_calls": 0,
                      "cdx_by_url": {}})
        STATE.update(kwargs)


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

    def _throttled(self):
        with STATE_LOCK:
            if STATE["always_429"]:
                return True
            if STATE["fail_first"] > 0:
                STATE["fail_first"] -= 1
                return True
            if STATE["ok_first"] is not None:
                if STATE["ok_first"] > 0:
                    STATE["ok_first"] -= 1
                    return False
                now = time.time()
                if STATE["fail_until"] is None:
                    STATE["fail_until"] = now + STATE["fail_secs"]
                return now < STATE["fail_until"]
            return False

    def do_GET(self):
        parsed = urlparse(self.path)
        if parsed.path == "/cdx":
            url = parse_qs(parsed.query).get("url", [""])[0]
            with STATE_LOCK:
                STATE["cdx_calls"] += 1
                STATE["cdx_by_url"][url] = STATE["cdx_by_url"].get(url, 0) + 1
            if self._throttled():
                self._send(429, "<html><body>rate limit exceeded, try later"
                           "</body></html>")
                return
            original = url.replace("/gone/", "/article/")
            rows = [["urlkey", "timestamp", "original", "mimetype",
                     "statuscode", "digest", "length"],
                    ["com,example)/x", "20240603000000", original,
                     "text/html", "200", "abc", "1234"]]
            self._send(200, json.dumps(rows), "application/json")
            return
        if parsed.path == "/wayback/available":
            # The endpoint Eli actually runs. Its throttling arrives
            # wrapped inside an HTTP 200, which is exactly the shape
            # the 2026-12-21 run died on.
            url = parse_qs(parsed.query).get("url", [""])[0]
            with STATE_LOCK:
                STATE["available_calls"] += 1
            if self._throttled():
                self._send(200, json.dumps({"archived_snapshots": {},
                    "error": {"code": "upstream_error", "message":
                              "query failed with status_code=403"}}),
                    "application/json")
                return
            original = url.replace("/gone/", "/article/")
            self._send(200, json.dumps(
                {"url": url, "archived_snapshots": {"closest": {
                    "status": "200", "available": True,
                    "url": f"{BASE}/web/20240603000000/{original}",
                    "timestamp": "20240603000000"}}}), "application/json")
            return
        if parsed.path.startswith("/web/") and "id_/" in parsed.path:
            with STATE_LOCK:
                STATE["snapshot_calls"] += 1
            self._send(200, ARTICLE)
            return
        self._send(404, "unknown path")


def check(label, ok, detail=""):
    print(f"  {'PASS' if ok else 'FAIL'}: {label} {detail}")
    if not ok:
        failures.append(label)


def setup_run(stem, urls):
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


srv = ThreadingHTTPServer(("127.0.0.1", PORT), Handler)
threading.Thread(target=srv.serve_forever, daemon=True).start()
time.sleep(0.3)
CDX = f"{BASE}/cdx"

# ---------------- R1: trip, wait, probe, finish ----------------
print("=== R1: mid-run trip rides out and finishes the queue ===")
urls = [f"{BASE}/gone/{i}" for i in range(1, 41)]
links, out = setup_run("r1", urls)
reset_server(fail_first=10)  # exactly enough 429s to trip the breaker
log = io.StringIO()
t0 = time.time()
with contextlib.redirect_stdout(log):
    count, loaded = archive.archive_all(
        links, out, workers=1, archive_rate=0, cdx_base=CDX,
        archive_base=BASE, breaker_cooldown=0.5, heartbeat_secs=0.1,
        ride_out=True)
el = time.time() - t0
text = log.getvalue()
manifest = read_manifest("r1")
check("queue finished: 40 attempted, 30 loaded, 10 genuinely deferred",
      (count, loaded) == (40, 30)
      and manifest["totals"]["left_queued"] == 0,
      f"({count}, {loaded}, {el:.1f}s)")
check("exactly one lookup per URL, probe included",
      STATE["cdx_calls"] == 40
      and set(STATE["cdx_by_url"].values()) == {1},
      f"({STATE['cdx_calls']} calls)")
check("the probe was the next URL in line, not a repeat",
      STATE["snapshot_calls"] == 30)
check("manifest ride_out block: 1 trip, 1 wait, 1 probe",
      manifest["ride_out"]["enabled"] is True
      and manifest["ride_out"]["breaker_trips"] == 1
      and manifest["ride_out"]["waits"] == 1
      and manifest["ride_out"]["probes"] == 1
      and 0.4 <= manifest["ride_out"]["wait_secs"] <= 1.5,
      f"({manifest['ride_out']})")
check("taxonomy holds genuine outcomes only",
      sum(manifest["taxonomy"].values()) == 40
      and "breaker_open" not in manifest["taxonomy"]
      and "breaker open" not in manifest["taxonomy"],
      f"({manifest['taxonomy']})")
check("wait and probe lines are timestamped and name the probe time",
      re.search(r"\[\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2}\] archive "
                r"breaker OPEN .*ride-out is waiting .*will probe at "
                r"\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2}", text) is not None
      and re.search(r"\[\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2}\] ride-out: "
                    r"cooldown over, probing archive\.org with one URL",
                    text) is not None)
check("heartbeat during the wait shows the next probe time",
      "ride-out waiting to probe at" in text)
state = RunState(str(OUT / "r1_texts_state.db"))
check("DB: the 10 throttled rows deferred, the other 30 loaded",
      all(state.get_record(u)["status"] == "archive-deferred"
          for u in urls[:10])
      and all(state.get_record(u)["status"] == "loaded" for u in urls[10:]))
state.close()

# ---------------- R2: failed probe waits again ----------------
print("=== R2: failed probe doubles the wait, export still runs once ===")
links, out = setup_run("r2", urls)
reset_server(fail_first=11)  # 10 to trip, then the probe gets refused too
exports = []
orig_export = archive.fetch.export_texts_csv


def counting_export(*args, **kwargs):
    exports.append(1)
    return orig_export(*args, **kwargs)


archive.fetch.export_texts_csv = counting_export
try:
    t0 = time.time()
    count, loaded = archive.archive_all(
        links, out, workers=1, archive_rate=0, cdx_base=CDX,
        archive_base=BASE, breaker_cooldown=0.3, ride_out=True)
    el = time.time() - t0
finally:
    archive.fetch.export_texts_csv = orig_export
manifest = read_manifest("r2")
check("queue finished after two waits: 40 attempted, 29 loaded",
      (count, loaded) == (40, 29)
      and manifest["totals"]["left_queued"] == 0, f"({count}, {loaded})")
check("2 trips, 2 waits, 2 probes, and the second wait was the doubled one",
      manifest["ride_out"]["breaker_trips"] == 2
      and manifest["ride_out"]["waits"] == 2
      and manifest["ride_out"]["probes"] == 2
      and 0.8 <= manifest["ride_out"]["wait_secs"] <= 2.5,
      f"({manifest['ride_out']}, {el:.1f}s total)")
check("still exactly one lookup per URL",
      STATE["cdx_calls"] == 40
      and set(STATE["cdx_by_url"].values()) == {1})
check("texts.csv exported exactly once, not once per trip",
      len(exports) == 1, f"({len(exports)} exports)")
check("breaker closed at the end, cooldown back to base",
      manifest["breaker"]["state"] == "closed"
      and manifest["breaker"]["cooldown"] == 0.3)

# ---------------- R3: concurrency against a throttle window ----------------
print("=== R3: workers=4 through a throttle window ===")
urls3 = [f"{BASE}/gone/{i}" for i in range(1, 121)]
links, out = setup_run("r3", urls3)
reset_server(ok_first=20, fail_secs=0.9)
t0 = time.time()
count, loaded = archive.archive_all(
    links, out, workers=4, archive_rate=0, cdx_base=CDX,
    archive_base=BASE, breaker_cooldown=0.5, ride_out=True)
el = time.time() - t0
manifest = read_manifest("r3")
check("the whole 120-URL queue got a genuine outcome",
      count == 120 and manifest["totals"]["left_queued"] == 0,
      f"(attempted={count}, loaded={loaded}, {el:.1f}s)")
check("most URLs loaded once the server recovered", loaded >= 80,
      f"(loaded={loaded})")
check("the run waited at least once and probed its way back",
      manifest["ride_out"]["waits"] >= 1
      and manifest["ride_out"]["probes"] >= 1
      and manifest["ride_out"]["breaker_trips"] >= 1,
      f"({manifest['ride_out']})")
# A URL whose lookup answered but whose snapshot fetch was refused by
# the open breaker goes again after the probe, so a handful of repeat
# lookups are genuine retries. What must not happen is a second
# recorded outcome, and the taxonomy sum is where that would show.
check("one recorded outcome per URL, repeats bounded to real retries",
      sum(manifest["taxonomy"].values()) == 120
      and max(STATE["cdx_by_url"].values()) <= 3
      and STATE["cdx_calls"] < 180,
      f"({STATE['cdx_calls']} lookups for 120 URLs)")
check("no breaker-open placeholders in the taxonomy",
      "breaker_open" not in manifest["taxonomy"]
      and "breaker open" not in manifest["taxonomy"])

# ---------------- R4: starting during a cooldown ----------------
print("=== R4: start during cooldown, with and without the flag ===")
links, out = setup_run("r4", urls)
reset_server(always_429=True)
archive.archive_all(links, out, workers=1, archive_rate=0, cdx_base=CDX,
                    archive_base=BASE, breaker_cooldown=1.2)
check("setup run tripped the breaker and left 30 queued",
      read_manifest("r4")["totals"]["left_queued"] == 30)
reset_server()  # server healthy again, but the cooldown is still running
t0 = time.time()
count, loaded = archive.archive_all(
    links, out, workers=4, archive_rate=0, cdx_base=CDX,
    archive_base=BASE, breaker_cooldown=1.2)
el = time.time() - t0
check("without --ride-out: zero requests and a quick exit, as in v6.1",
      (count, loaded) == (0, 0) and STATE["cdx_calls"] == 0 and el < 1.0,
      f"({el:.1f}s)")
check("plain manifest says ride-out was off",
      read_manifest("r4")["ride_out"]["enabled"] is False
      and read_manifest("r4")["ride_out"]["waits"] == 0)
t0 = time.time()
count, loaded = archive.archive_all(
    links, out, workers=4, archive_rate=0, cdx_base=CDX,
    archive_base=BASE, breaker_cooldown=1.2, ride_out=True)
el = time.time() - t0
manifest = read_manifest("r4")
check("with --ride-out: waited out the rest of the cooldown, then finished",
      (count, loaded) == (40, 40)
      and manifest["totals"]["left_queued"] == 0 and el >= 0.3,
      f"({count}, {loaded}, {el:.1f}s)")
check("one wait and one probe, and no trip of its own to claim",
      manifest["ride_out"]["waits"] == 1
      and manifest["ride_out"]["probes"] == 1
      and manifest["ride_out"]["breaker_trips"] == 0,
      f"({manifest['ride_out']})")
check("exactly one lookup per URL, probe included",
      STATE["cdx_calls"] == 40
      and set(STATE["cdx_by_url"].values()) == {1})

# ---------------- R5: the wait is capped ----------------
print("=== R5: an oversized cooldown is clamped to the cap ===")
links, out = setup_run("r5", urls)
reset_server(fail_first=10)
orig_cap = archive.config.BREAKER_MAX_COOLDOWN_SECS
archive.config.BREAKER_MAX_COOLDOWN_SECS = 0.5
try:
    t0 = time.time()
    count, loaded = archive.archive_all(
        links, out, workers=1, archive_rate=0, cdx_base=CDX,
        archive_base=BASE, breaker_cooldown=600, ride_out=True)
    el = time.time() - t0
finally:
    archive.config.BREAKER_MAX_COOLDOWN_SECS = orig_cap
manifest = read_manifest("r5")
check("a 600s cooldown under a 0.5s cap waited about half a second",
      (count, loaded) == (40, 30) and el < 10
      and manifest["ride_out"]["wait_secs"] <= 1.0,
      f"({manifest['ride_out']}, {el:.1f}s total)")

# ---------------- R6: Ctrl+C during a wait ----------------
print("=== R6: Ctrl+C during a wait ===")
links, out = setup_run("r6", urls)
reset_server(always_429=True)
proc = subprocess.Popen(
    [sys.executable, str(Path(__file__).resolve().parent / "archive.py"),
     "--links", links, "--out", out, "--archive-workers", "1",
     "--archive-rate", "0", "--breaker-cooldown", "60",
     "--cdx-base", CDX, "--archive-base", BASE, "--ride-out"],
    stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True, bufsize=1)
seen = []
deadline = time.time() + 60
try:
    for line in proc.stdout:
        seen.append(line)
        if "ride-out is waiting" in line or time.time() > deadline:
            break
    check("the child reached the ride-out wait",
          any("ride-out is waiting" in line for line in seen),
          f"({seen[-1].strip() if seen else 'no output'})")
    t0 = time.time()
    proc.send_signal(signal.SIGINT)
    rest, _ = proc.communicate(timeout=30)
    el = time.time() - t0
finally:
    if proc.poll() is None:
        proc.kill()
        proc.communicate()
check("Ctrl+C ended the wait promptly with exit code 130",
      proc.returncode == 130 and el < 10,
      f"(rc={proc.returncode}, {el:.1f}s)")
check("no traceback on the way out", "Traceback" not in rest)
manifest = read_manifest("r6")
check("manifest is honest about the interrupted run",
      manifest["totals"]["attempted"] == 10
      and manifest["totals"]["left_queued"] == 30
      and manifest["ride_out"]["waits"] == 1
      and manifest["ride_out"]["breaker_trips"] == 1
      and manifest["breaker"]["state"] == "open",
      f"({manifest['ride_out']})")
state = RunState(str(OUT / "r6_texts_state.db"))
check("recorded rows kept, tail untouched, export written",
      all(state.get_record(u)["status"] == "archive-deferred"
          for u in urls[:10])
      and all(state.get_record(u)["status"] == "wayback-retry"
              and state.get_record(u)["note"] == "HTTP 404"
              for u in urls[10:])
      and Path(out).exists())
state.close()

# ---------------- R7: the available API, throttled as in real life ------
print("=== R7: wayback/available upstream 403s, then recovery ===")
links, out = setup_run("r7", urls)
reset_server(fail_first=22)  # 10 URLs x 2 attempts to trip, probe refused too
count, loaded = archive.archive_all(
    links, out, workers=1, archive_rate=0, archive_api="available",
    available_base=f"{BASE}/wayback/available", archive_base=BASE,
    breaker_cooldown=0.3, ride_out=True)
manifest = read_manifest("r7")
check("queue finished through two upstream-403 waits",
      (count, loaded) == (40, 29)
      and manifest["totals"]["left_queued"] == 0
      and manifest["ride_out"]["waits"] == 2
      and manifest["ride_out"]["probes"] == 2,
      f"({count}, {loaded}, {manifest['ride_out']})")
check("the throttled rows kept their real failure note",
      any("upstream_error" in note for note in manifest["taxonomy"])
      and sum(manifest["taxonomy"].values()) == 40)

print()
if failures:
    print(f"V6 RIDE-OUT TESTS FAILED: {failures}")
    sys.exit(1)
print("ALL V6 RIDE-OUT CHECKS PASSED")
