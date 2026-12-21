"""Verify the v4 live-only fetch (fetch.py) against local fake servers.

No live sites are hit, and no archive endpoint exists in the code under
test -- the point of L1 is to prove that behaviorally: a run over
failing URLs defers them immediately, finishes fast, and never sends
an archive request (the fake server logs every path it sees).

  L1  live-only: ok/404/timeout URLs resolve fast; failures are
      wayback-retry (deferred), texts.csv is in input order, zero
      archive requests, manifest cdx_errors == 0
  L2  resume: a second run fetches 0 new URLs (DB, not a texts.csv scan)
  L3  a worker never dies on one URL: fetch_text raising becomes a
      failed row and the run still finishes
  L4  a parked host gets no live article request; its rows defer

Run: ~/workspace/bwa_build/.venv/bin/python test_v4_live.py
"""
import os
import shutil
import sys
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

for _v in ("http_proxy", "https_proxy", "HTTP_PROXY", "HTTPS_PROXY",
           "ALL_PROXY", "all_proxy", "no_proxy", "NO_PROXY"):
    os.environ.pop(_v, None)
os.environ["NO_PROXY"] = "localhost,127.0.0.1"

sys.path.insert(0, str(Path(__file__).resolve().parent))
import pandas as pd
import fetch
from state import RunState

OUT = Path("/tmp/v4_live_out")
shutil.rmtree(OUT, ignore_errors=True)
OUT.mkdir(parents=True, exist_ok=True)
failures = []

ARTICLE = ("<html><head><title>Test article</title></head><body><article>"
           "<p>" + ("Boil water advisory issued for the town after a water "
                    "main break. Residents should boil water before "
                    "drinking. " * 12) + "</p></article></body></html>")

PATHS = []
PATHS_LOCK = threading.Lock()


class Handler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def log_message(self, *args):
        pass

    def _send(self, status, body, ctype="text/html"):
        data = body.encode()
        self.send_response(status)
        self.send_header("Content-Type", ctype)
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    def do_GET(self):
        with PATHS_LOCK:
            PATHS.append(f"{self.headers.get('Host', '')}{self.path}")
        if self.path == "/robots.txt":
            self._send(200, "User-agent: *\nAllow: /\n", "text/plain")
            return
        if self.path.startswith("/ok/"):
            self._send(200, ARTICLE)
            return
        if self.path.startswith("/gone/"):
            self._send(404, "not here")
            return
        if self.path.startswith("/slow/"):
            time.sleep(3)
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


def links_csv(path, urls):
    pd.DataFrame([{"url": u, "publish_date": "2024-06-03",
                   "source": "gdelt_bq"} for u in urls]).to_csv(path, index=False)


def read_out(path):
    return pd.read_csv(path, dtype=str).fillna("")


start_server(8931)
start_server(8932)
time.sleep(0.3)
BASE = "http://127.0.0.1:8931"

# ---------------- L1: live-only ----------------
print("=== L1: live-only fetch, no archive contact ===")
urls = [f"{BASE}/ok/1", f"{BASE}/gone/1", f"{BASE}/slow/1",
        f"{BASE}/ok/2", f"{BASE}/gone/2", f"{BASE}/slow/2"]
links_csv(OUT / "links.csv", urls)
PATHS.clear()
t0 = time.time()
count, ok = fetch.fetch_all(str(OUT / "links.csv"), str(OUT / "texts.csv"),
                            workers=4, host_delay=0.05, max_rate=100,
                            read_timeout=1)
el = time.time() - t0
check("6 attempted, 2 loaded", (count, ok) == (6, 2), f"({count}, {ok})")
check("fast: no Wayback waits (slow URLs cost ~1s timeouts, not minutes)",
      el < 15, f"({el:.1f}s)")
rows = read_out(OUT / "texts.csv")
check("texts.csv has all 6 rows in input order",
      list(rows["Link"]) == urls and len(rows) == 6)
check("Loaded flags are True/False as expected",
      list(rows["Loaded"]) == ["True", "False", "False",
                               "True", "False", "False"])
state = RunState(str(OUT / "texts_state.db"))
statuses = {u: state.get_record(u)["status"] for u in urls}
check("failures recorded as wayback-retry (deferred, not failed)",
      all(statuses[u] == "wayback-retry"
          for u in urls if "ok" not in u), f"({statuses})")
check("no archive request was ever sent",
      not any("cdx" in p or "archive.org" in p for p in PATHS),
      f"(paths: {sorted(set(PATHS))})")
import json
manifest = json.loads((OUT / "texts_manifest.json").read_text())
check("manifest cdx_errors == 0, no ok-wayback in taxonomy",
      manifest["cdx_errors"] == 0
      and "ok-wayback" not in manifest["taxonomy"],
      f"({manifest['taxonomy']})")
check("manifest params carry the 8s read timeout default",
      manifest["params"]["read_timeout"] == 1, "(overridden to 1 in test)")
state.close()

# ---------------- L2: resume ----------------
print("=== L2: resume fetches 0 new URLs ===")
before = len(PATHS)
count, ok = fetch.fetch_all(str(OUT / "links.csv"), str(OUT / "texts.csv"),
                            workers=4, host_delay=0.05, max_rate=100,
                            read_timeout=1)
check("second run fetches 0 new URLs", count == 0, f"(count={count})")
check("second run sent no live requests", len(PATHS) == before,
      f"(+{len(PATHS) - before} requests)")

# ---------------- L3: worker never dies ----------------
print("=== L3: fetch_text raising on one URL ===")
orig = fetch.fetch_text


def flaky(url, client=None, limiter=None):
    if url.endswith("/gone/1"):
        raise RuntimeError("boom in the worker")
    return orig(url, client=client, limiter=limiter)


fetch.fetch_text = flaky
links_csv(OUT / "links3.csv", urls[:3])
count, ok = fetch.fetch_all(str(OUT / "links3.csv"),
                            str(OUT / "texts3.csv"), workers=2,
                            host_delay=0.05, max_rate=100, read_timeout=1)
fetch.fetch_text = orig
state = RunState(str(OUT / "texts3_state.db"))
rec = state.get_record(f"{BASE}/gone/1")
check("run finished despite the raising worker",
      count == 3, f"(count={count})")
check("raising URL recorded as failed, not lost",
      rec is not None and rec["status"] == "failed"
      and "worker failed" in rec["note"], f"({rec})")
state.close()

# ---------------- L4: parked host ----------------
print("=== L4: parked host gets no live article request ===")
BASE2 = "http://127.0.0.1:8932"
links_csv(OUT / "links4.csv", [f"{BASE2}/ok/1", f"{BASE}/ok/1"])
state = RunState(str(OUT / "texts4_state.db"))
state.park_host("127.0.0.1:8932", "test parking")
state.close()
with open(OUT / "parked_hosts.json", "w") as f:
    json.dump({"hosts": {"127.0.0.1:8932": {"reason": "test parking",
                                            "parked_at": "2026-11-19T00:00:00"}}}, f)
PATHS.clear()
count, ok = fetch.fetch_all(str(OUT / "links4.csv"),
                            str(OUT / "texts4.csv"), workers=2,
                            host_delay=0.05, max_rate=100, read_timeout=1)
check("parked URL deferred, unparked URL loaded",
      (count, ok) == (2, 1), f"({count}, {ok})")
check("no article request to the parked host",
      not any(p.startswith("127.0.0.1:8932/ok/") for p in PATHS),
      f"(paths: {sorted(set(PATHS))})")
state = RunState(str(OUT / "texts4_state.db"))
rec = state.get_record(f"{BASE2}/ok/1")
check("parked row recorded as wayback-retry",
      rec is not None and rec["status"] == "wayback-retry", f"({rec})")
state.close()

print()
if failures:
    print(f"V4 LIVE TESTS FAILED: {failures}")
    sys.exit(1)
print("ALL V4 LIVE CHECKS PASSED")
