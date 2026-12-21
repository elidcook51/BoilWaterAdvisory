"""Archive pass: recover deferred URLs from the Wayback Machine (v6.2).

This is a SEPARATE command from the live pass. It works over the rows
the live pass deferred (status wayback-retry in the state DB) and only
those rows. It never shares a limiter, a worker pool, or a client with
the live pass, so a dead archive.org cannot slow down, stall, or
serialize anything else: the live run is already finished and banked
by the time this runs, possibly days later, possibly from a different
machine or egress.

    python archive.py --links data/links.csv --out data/texts.csv
    python archive.py --links data/links.csv --out data/texts.csv \
        --retry-deferred

Per URL: one snapshot-availability lookup (CDX by default, or the
wayback/available endpoint with --archive-api available), then one
snapshot fetch. A lookup that answers -- even with "no snapshot" --
proves the dependency is alive and counts as a success for the
breaker. A lookup that fails (429 / 5xx / timeout / non-JSON) counts
toward tripping it.

Circuit breaker (the core of this command): the breaker trips after
10 consecutive lookup/snapshot failures, or an error rate above 50%
over the last 50 lookups, whichever comes first. While open, ZERO
archive requests are sent, and the run stops submitting work instead
of walking the rest of the queue: in-flight requests finish and record
their real outcomes, every unattempted URL keeps the DB status it
already had, and the summary and manifest report attempted and
left-queued counts separately. After a 10-minute cooldown the next run
makes a single half-open probe lookup: success closes the breaker and
the queue resumes; failure re-opens it with a doubled cooldown (cap
2 hours) and the run exits again. Breaker state is persisted in the
state DB, so it survives across runs. There is no sleep for
Retry-After anywhere in a worker, and no not_before/pause path for
archive.org at all: a host that 429s on essentially every lookup
needs a breaker, not a delay.

Long runs can pass --ride-out. Archive.org throttled the 2026-12-21
filtered run after a few minutes at 1 request/second, and the v6.1
exit-then-rerun cycle needs a person at the keyboard every time.
With --ride-out the process waits out the cooldown in-process when
the breaker opens -- mid-run or at startup -- then submits exactly
one probe URL. Success resumes the same queue where it left off;
failure waits through the doubled cooldown (still capped at two
hours) and probes again, for as long as it takes. No requests are
sent while the breaker is open, recovered rows keep landing in the
state DB as they finish, and texts.csv is still exported only once,
at the end or on Ctrl+C. Without the flag the behavior is exactly
the v6.1 one described above.

The --archive-api available option uses the wayback/available
endpoint instead of CDX. From the sandbox it answered 17/17 HTTP 200
with 0x 429 while CDX choked minutes apart -- but that is a sandbox
result, and its behavior from the UVA IP is UNMEASURED. Do not rely
on it until it has been tested from the run machine's IP (200 URLs,
sequential at ~1/s, then concurrency 2-3, logging status/latency).
Default is cdx.
"""

import argparse
import csv
import json
import datetime
import re
import signal
import sys
import threading
import time
from collections import deque
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from urllib.parse import urlparse

import httpx
import pandas as pd

try:
    import config
    import fetch
    from state import OutputLock, RunState, unique_tmp_path
except ImportError:
    sys.path.insert(0, str(Path(__file__).resolve().parent))
    import config
    import fetch
    from state import OutputLock, RunState, unique_tmp_path

CDX_BASE = "https://web.archive.org/cdx/search/cdx"
ARCHIVE_BASE = "https://web.archive.org"
AVAILABLE_BASE = "https://archive.org/wayback/available"

BREAKER_META_KEY = "archive_breaker"


def _cdx_timeout():
    return getattr(config, "CDX_TIMEOUT", 10)


def _snapshot_timeout():
    return getattr(config, "SNAPSHOT_TIMEOUT", 15)


def _stamp(when=None):
    """Local timestamp for ride-out log lines, so a terminal checked
    the next morning shows when each wait and probe happened."""
    return time.strftime("%Y-%m-%d %H:%M:%S",
                         time.localtime(when if when is not None
                                        else time.time()))


class CircuitBreaker:
    """Fail-fast breaker for one dependency (archive.org).

    CLOSED -> OPEN -> HALF-OPEN -> CLOSED. Trips after
    max_consecutive consecutive failures, or an error rate above
    max_error_rate over the last window lookups (once the window is
    full). While OPEN, allow() returns False and no request is sent.
    After the cooldown, allow() admits exactly one half-open probe:
    its outcome closes the breaker (success, cooldown reset) or
    re-opens it with a doubled cooldown (failure, capped). State is
    plain data (to_dict/from_dict) so it can persist in the state DB.

    The error window is cleared on trip and on a successful probe, so
    recovery does not instantly re-trip on stale failures. Outcomes
    recorded while open (in-flight requests finishing late) never
    extend the cooldown.
    """

    def __init__(self, max_consecutive=10, window=50, max_error_rate=0.5,
                 cooldown=600.0, max_cooldown=7200.0):
        self.max_consecutive = max_consecutive
        self.window = window
        self.max_error_rate = max_error_rate
        self.cooldown = float(cooldown)
        self.max_cooldown = float(max_cooldown)
        self.base_cooldown = float(cooldown)
        self.state = "closed"
        self.consecutive = 0
        self.recent = deque(maxlen=window)
        self.opened_at = None
        self.last_error = ""
        self.trips = 0  # trips this run only; never persisted
        self.version = 0  # bumps on every recorded outcome/transition
        self._probe_in_flight = False
        self._probe_owner = None
        self._lock = threading.Lock()

    def to_dict(self):
        with self._lock:
            return {"state": self.state, "consecutive": self.consecutive,
                    "recent": list(self.recent),
                    "opened_at": self.opened_at,
                    "cooldown": self.cooldown,
                    "last_error": self.last_error}

    @classmethod
    def from_dict(cls, data, **kwargs):
        breaker = cls(**kwargs)
        if not isinstance(data, dict):
            return breaker
        with breaker._lock:
            breaker.state = data.get("state", "closed")
            # A half-open probe that never completed (the process died
            # mid-probe) comes back as open: the probe is gone, so no
            # request may be admitted until the cooldown elapses.
            if breaker.state == "half-open":
                breaker.state = "open"
            breaker.consecutive = int(data.get("consecutive", 0))
            breaker.recent = deque(
                [bool(v) for v in data.get("recent", [])],
                maxlen=breaker.window)
            if breaker.state == "open":
                # Stale window from before the trip must not re-trip
                # the breaker the moment the probe succeeds.
                breaker.recent.clear()
            breaker.opened_at = data.get("opened_at")
            breaker.cooldown = float(
                data.get("cooldown", breaker.base_cooldown))
            breaker.last_error = data.get("last_error", "")
        return breaker

    def cooling_down(self):
        """True when the breaker is open and its cooldown has not elapsed
        (so no request may be sent and no probe is due yet)."""
        with self._lock:
            return (self.state == "open" and self.opened_at is not None
                    and time.time() - self.opened_at < self.cooldown)

    def probe_due(self):
        """True when the breaker is open but the cooldown has elapsed,
        so exactly one half-open probe may be submitted."""
        with self._lock:
            return (self.state == "open" and self.opened_at is not None
                    and time.time() - self.opened_at >= self.cooldown)

    def reopen_gone_probe(self):
        """Re-open a half-open breaker whose probe died without
        recording an outcome (an exception inside the worker). Only
        call this when no request can still be in flight; the ride-out
        wait is the one place that knows that for sure. Without it the
        breaker would stay half-open forever and admit nothing."""
        with self._lock:
            if self.state == "half-open":
                self._trip_locked(self.last_error)

    def allow(self, recheck=False):
        """True when a request may be sent (closed, or the half-open probe).

        recheck=True is the same request confirming admission after
        waiting on the rate limiter: the probe owner still passes,
        everyone else is refused while the probe is in flight.
        """
        with self._lock:
            if self.state == "closed":
                return True
            if self.state == "open":
                if (self.opened_at is not None
                        and time.time() - self.opened_at >= self.cooldown
                        and not self._probe_in_flight):
                    self.state = "half-open"
                    self._probe_in_flight = True
                    self._probe_owner = threading.get_ident()
                    self.version += 1
                    return True
                return False
            # half-open: only the one probe is admitted.
            return bool(recheck and self._probe_in_flight
                        and self._probe_owner == threading.get_ident())

    def _trip_locked(self, error=""):
        self.state = "open"
        self.trips += 1
        self.opened_at = time.time()
        self._probe_in_flight = False
        self._probe_owner = None
        self.recent.clear()
        if error:
            self.last_error = error
        self.version += 1

    def _check_window_locked(self):
        """Trip on an error rate above max_error_rate over the last
        window lookups, once the window is full."""
        if len(self.recent) >= self.window:
            errors = sum(1 for ok in self.recent if not ok)
            if errors / len(self.recent) > self.max_error_rate:
                self._trip_locked(self.last_error)

    def record_success(self):
        """A lookup/snapshot that answered (even "no snapshot")."""
        with self._lock:
            if self.state == "open":
                return  # late in-flight success; cooldown stands
            self.version += 1
            self.consecutive = 0
            if self.state == "half-open":
                self.state = "closed"
                self.cooldown = self.base_cooldown
                self._probe_in_flight = False
                self._probe_owner = None
                self.recent.clear()
                self.recent.append(True)
            else:
                self.recent.append(True)
                self._check_window_locked()

    def record_failure(self, error=""):
        """A failed lookup/snapshot (429 / 5xx / timeout / non-JSON)."""
        with self._lock:
            if error:
                self.last_error = error
            if self.state == "open":
                return  # never extend the cooldown from late failures
            self.version += 1
            self.consecutive += 1
            self.recent.append(False)
            if self.state == "half-open":
                # Probe failed: re-open with a doubled cooldown.
                self.cooldown = min(self.cooldown * 2, self.max_cooldown)
                self._trip_locked()
                return
            if self.consecutive >= self.max_consecutive:
                self._trip_locked()
                return
            self._check_window_locked()


class _RateLimiter:
    """Token bucket: at most `rate` acquisitions per second (0: no cap)."""

    def __init__(self, rate):
        if rate < 0:
            raise ValueError("archive rate must be >= 0")
        self.interval = 1.0 / rate if rate else 0.0
        self._lock = threading.Lock()
        self._next_slot = 0.0

    def acquire(self):
        if self.interval <= 0:
            return
        with self._lock:
            now = time.monotonic()
            start = max(now, self._next_slot)
            self._next_slot = start + self.interval
            wait = start - now
        if wait > 0:
            time.sleep(wait)


def _admit(breaker, limiter, retry=False):
    """Breaker admission around the rate-limiter wait.

    allow() is checked before queueing for a rate slot and rechecked
    after the wait, so a request that queued while closed does not
    fire after another worker trips the breaker.
    """
    if not breaker.allow(recheck=retry):
        return False
    limiter.acquire()
    return breaker.allow(recheck=True)


def _snapshot_url(timestamp, original, archive_base=ARCHIVE_BASE):
    return f"{archive_base}/web/{timestamp}id_/{original}"


def _cdx_lookup(client, url, breaker, limiter, cdx_base, timeout,
                publish_date=""):
    """One CDX lookup. Returns (candidates, status).

    candidates is a list of (timestamp, original) captures, best
    first (closest to the publish date when known, else latest), so
    the caller can try another capture when the first is unusable.
    status is "ok", "no_snapshot" (CDX answered that nothing exists --
    a success for the breaker), "breaker_open" (no request was sent),
    or a "cdx_..." failure string. One retry on a transient failure
    (timeout / 5xx / non-JSON), acquiring a fresh rate slot after a
    short backoff; the URL records exactly one breaker outcome. A 429
    is never retried in place.
    """
    last_status, last_error = "cdx_error", ""
    for attempt in range(2):
        if not _admit(breaker, limiter, retry=attempt > 0):
            # A blocked retry still sent one real request, so report
            # that failure; only a never-admitted lookup is unattempted.
            return None, last_status if attempt else "breaker_open"
        try:
            resp = client.get(cdx_base, params={
                "url": url, "output": "json",
                "filter": "statuscode:200", "limit": 10,
            }, timeout=timeout, follow_redirects=True)
        except httpx.HTTPError as e:
            last_status = f"cdx_error: {e}"
            last_error = f"CDX lookup failed: {e}"
            if attempt == 0:
                time.sleep(0.5)
                continue
            break
        if resp.status_code == 429:
            breaker.record_failure(
                f"CDX HTTP 429 {fetch._snippet(resp.text)}")
            return None, "cdx_http_429"
        if resp.status_code >= 500:
            last_status = f"cdx_http_{resp.status_code}"
            last_error = (f"CDX HTTP {resp.status_code} "
                          f"{fetch._snippet(resp.text)}")
            if attempt == 0:
                time.sleep(0.5)
                continue
            break
        if "json" not in resp.headers.get("content-type", ""):
            last_status = "cdx_non_json"
            last_error = ("CDX non-JSON "
                          f"({resp.headers.get('content-type', '')})")
            if attempt == 0:
                time.sleep(0.5)
                continue
            break
        try:
            data = resp.json()
            if isinstance(data, dict):
                raise ValueError(f"CDX error object: {str(data)[:200]}")
        except Exception as e:
            last_status = f"cdx_bad_json: {e}"
            last_error = f"CDX invalid JSON: {e}"
            if attempt == 0:
                time.sleep(0.5)
                continue
            break
        breaker.record_success()
        if not isinstance(data, list) or len(data) < 2:
            return None, "no_snapshot"
        candidates = [(row[1], row[2]) for row in data[1:]
                      if isinstance(row, list) and len(row) >= 3]
        if not candidates:
            return None, "no_snapshot"
        compact = str(publish_date or "").replace("-", "")[:8]
        if len(compact) == 8 and compact.isdigit():
            candidates.sort(
                key=lambda c: abs(int(str(c[0])[:8]) - int(compact))
                if str(c[0])[:8].isdigit() else 10 ** 9)
        else:
            candidates.sort(key=lambda c: str(c[0]), reverse=True)
        return candidates, "ok"
    breaker.record_failure(last_error)
    return None, last_status


def _available_lookup(client, url, publish_date, breaker, limiter,
                      available_base, archive_base, timeout,
                      timestamp_override=None):
    """One wayback/available lookup. Same return shape as _cdx_lookup:
    (snapshot URL, "ok") on success, else (None, status).

    timestamp is the known publish date unless timestamp_override is
    given ("" means no timestamp: the latest snapshot). A server-side
    timeout wrapped inside an HTTP 200 is a retryable failure, not a
    success and not a "no snapshot". One retry on transient failure,
    with a fresh rate slot; one breaker outcome per URL.
    """
    params = {"url": url}
    stamp = timestamp_override
    if stamp is None and publish_date:
        compact = str(publish_date).replace("-", "")
        if len(compact) >= 8 and compact[:8].isdigit():
            stamp = compact[:8]
    if stamp:
        params["timestamp"] = stamp
    last_status, last_error = "available_error", ""
    for attempt in range(2):
        if not _admit(breaker, limiter, retry=attempt > 0):
            return None, last_status if attempt else "breaker_open"
        try:
            resp = client.get(available_base, params=params,
                              timeout=timeout, follow_redirects=True)
        except httpx.HTTPError as e:
            last_status = f"available_error: {e}"
            last_error = f"available lookup failed: {e}"
            if attempt == 0:
                time.sleep(0.5)
                continue
            break
        if resp.status_code == 429:
            breaker.record_failure("available HTTP 429")
            return None, "available_http_429"
        if resp.status_code >= 500:
            last_status = f"available_http_{resp.status_code}"
            last_error = f"available HTTP {resp.status_code}"
            if attempt == 0:
                time.sleep(0.5)
                continue
            break
        try:
            data = resp.json()
        except Exception as e:
            last_status = f"available_bad_json: {e}"
            last_error = f"available invalid JSON: {e}"
            if attempt == 0:
                time.sleep(0.5)
                continue
            break
        if isinstance(data, dict) and data.get("error"):
            last_status = f"available_server_error: {data['error']}"
            last_error = f"available server error: {str(data['error'])[:200]}"
            if attempt == 0:
                time.sleep(0.5)
                continue
            break
        closest = (data.get("archived_snapshots", {}) or {}).get("closest")
        breaker.record_success()
        if not closest or not closest.get("url"):
            return None, "no_snapshot"
        snap_url = closest["url"]
        # The available endpoint returns the bannered snapshot URL;
        # rewrite it to the raw-original form, as the CDX path does.
        snap_url = re.sub(r"/web/(\d+)/", r"/web/\1id_/", snap_url, count=1)
        if not snap_url.startswith("http"):
            snap_url = archive_base + snap_url
        return snap_url, "ok"
    breaker.record_failure(last_error)
    return None, last_status


def _fetch_snapshot(client, snapshot, breaker, limiter, timeout):
    """One snapshot fetch. Returns (text, note); text is "" on failure.

    A 429 / 5xx / timeout counts toward the breaker (same dependency,
    same breaker). A 404 or other terminal status is a per-URL
    failure and does not count. A 200 counts as a breaker success
    even when the capture turns out unusable (challenge/too short):
    archive.org answered.
    """
    if not _admit(breaker, limiter):
        return "", "breaker_open"
    try:
        resp = client.get(snapshot, timeout=timeout, follow_redirects=True)
    except httpx.HTTPError as e:
        breaker.record_failure(f"snapshot fetch failed: {e}")
        return "", f"snapshot_error: {e}"
    if resp.status_code == 429:
        breaker.record_failure("snapshot HTTP 429")
        return "", "snapshot_http_429"
    if resp.status_code >= 500:
        breaker.record_failure(f"snapshot HTTP {resp.status_code}")
        return "", f"snapshot_http_{resp.status_code}"
    if resp.status_code != 200:
        return "", f"snapshot_http_{resp.status_code}"
    breaker.record_success()
    if fetch._is_challenge(resp.text):
        return "", "challenge page (blocked)"
    text = fetch._extract_text(resp.text, snapshot)
    if len(text) < config.MIN_TEXT_CHARS:
        return "", f"snapshot text too short ({len(text)} chars)"
    return text, "wayback"


def _available_timestamps(publish_date):
    """Snapshot timestamps to try, best first ("" = latest)."""
    compact = str(publish_date or "").replace("-", "")[:8]
    if len(compact) == 8 and compact.isdigit():
        try:
            day = datetime.datetime.strptime(compact, "%Y%m%d").date()
        except ValueError:
            return [compact, ""]
        stamps = [compact,
                  (day + datetime.timedelta(days=30)).strftime("%Y%m%d"),
                  (day + datetime.timedelta(days=365)).strftime("%Y%m%d"),
                  ""]
    else:
        stamps = ["", "19960101"]
    seen, out = set(), []
    for stamp in stamps:
        if stamp not in seen:
            seen.add(stamp)
            out.append(stamp)
    return out


def _archive_one(url, publish_date, client, breaker, limiter, api,
                 cdx_base, available_base, archive_base,
                 cdx_timeout, snapshot_timeout):
    """Archive one deferred URL. Never raises: every failure becomes a
    deferred row, so one bad URL cannot kill the run. When the chosen
    snapshot is unusable, another capture/timestamp is tried instead
    of deferring identically forever."""
    try:
        if api == "available":
            seen_snapshots = set()
            last_note = ""
            for stamp in _available_timestamps(publish_date):
                snapshot_url, status = _available_lookup(
                    client, url, publish_date, breaker, limiter,
                    available_base, archive_base, cdx_timeout,
                    timestamp_override=stamp)
                if status == "no_snapshot":
                    if not last_note:
                        return url, "no-snapshot", "no wayback snapshot", ""
                    continue
                if status != "ok":
                    return url, "archive-deferred", status, ""
                if snapshot_url in seen_snapshots:
                    continue
                seen_snapshots.add(snapshot_url)
                text, note = _fetch_snapshot(
                    client, snapshot_url, breaker, limiter, snapshot_timeout)
                if text:
                    return url, "loaded", note, text
                if note == "breaker_open":
                    return url, "archive-deferred", "breaker open", ""
                last_note = note
            return url, "archive-deferred", last_note or "no usable snapshot", ""
        candidates, status = _cdx_lookup(
            client, url, breaker, limiter, cdx_base, cdx_timeout,
            publish_date=publish_date)
        if status == "no_snapshot":
            return url, "no-snapshot", "no wayback snapshot", ""
        if status != "ok":
            return url, "archive-deferred", status, ""
        if isinstance(candidates, tuple):
            candidates = [candidates]  # older lookup shape
        last_note = ""
        for timestamp, original in candidates[:3]:
            snapshot_url = _snapshot_url(timestamp, original, archive_base)
            text, note = _fetch_snapshot(
                client, snapshot_url, breaker, limiter, snapshot_timeout)
            if text:
                return url, "loaded", note, text
            if note == "breaker_open":
                return url, "archive-deferred", "breaker open", ""
            last_note = note
        return url, "archive-deferred", last_note or "no usable snapshot", ""
    except Exception as e:
        return url, "archive-deferred", f"worker failed: {e}", ""


# Notes _archive_one returns when the breaker refused the request
# that would have decided the URL. These are not outcomes: the caller
# never records them, so the URL keeps its previous DB status and a
# later run queues it again exactly as before.
BREAKER_BLOCKED_NOTES = {"breaker_open", "breaker open"}

PLAN_TIER_ORDER = {"now": 0, "next": 1, "bulk": 2, "skip": 3}


def _parse_tiers(tiers):
    """Normalize --tiers into a set. "audit" is a pseudo-tier for the
    deterministic bulk/skip audit sample; "all" means every real tier."""
    if tiers is None:
        return {"now", "next"}
    if isinstance(tiers, str):
        tiers = [part.strip().lower() for part in tiers.split(",")]
    result = {tier for tier in tiers if tier}
    if "all" in result:
        result.remove("all")
        result.update(PLAN_TIER_ORDER)
    unknown = result - set(PLAN_TIER_ORDER) - {"audit"}
    if unknown or not result:
        raise ValueError(
            "--tiers must be a comma-separated subset of "
            "now,next,bulk,skip,audit,all")
    return result


def _read_plan(plan_csv, tiers):
    """Stream an archive plan and keep only the selected rows.

    Returns ({url: (tier, score)}, counts). The caller intersects the
    result with the state DB's current queue, so a plan stays safe to
    reuse after an unfiltered or partly filtered archive run has
    already resolved some of its URLs.
    """
    selected = {}
    counts = {"plan_rows": 0, "plan_selected": 0, "plan_duplicates": 0}
    with open(plan_csv, newline="", encoding="utf-8-sig",
              errors="replace") as f:
        reader = csv.DictReader(f)
        required = {"url", "tier", "score"}
        if not required.issubset(reader.fieldnames or []):
            raise RuntimeError(
                f"archive plan {plan_csv} needs url, tier, and score "
                "columns; regenerate it with archive_filter.py")
        for row in reader:
            counts["plan_rows"] += 1
            url = (row.get("url") or "").strip()
            tier = (row.get("tier") or "").strip().lower()
            audit = str(row.get("audit_sample") or "0").strip() == "1"
            if not url or tier not in PLAN_TIER_ORDER:
                continue
            if tier not in tiers and not ("audit" in tiers and audit):
                continue
            if url in selected:
                counts["plan_duplicates"] += 1
                continue
            try:
                score = float(row.get("score") or 0)
            except ValueError:
                score = 0.0
            selected[url] = (tier, score)
    counts["plan_selected"] = len(selected)
    return selected, counts


def archive_all(*args, **kwargs):
    """Run the archive pass over the live pass's deferred rows.

    One run per --out file (see fetch.fetch_all): a concurrent
    fetch/archive run on the same out file fails fast on the lock.
    """
    out_csv = kwargs.get("out_csv")
    if out_csv is None and len(args) > 1:
        out_csv = args[1]
    if out_csv is None:
        return _archive_all_locked(*args, **kwargs)  # raises TypeError
    lock = OutputLock(out_csv).acquire()
    try:
        return _archive_all_locked(*args, **kwargs)
    finally:
        lock.release()


def _archive_all_locked(links_csv, out_csv, limit=None, workers=None,
                        archive_rate=None, archive_api=None,
                        cdx_timeout=None, snapshot_timeout=None,
                        retry_deferred=False, heartbeat_secs=30,
                        breaker_cooldown=None, cdx_base=CDX_BASE,
                        available_base=AVAILABLE_BASE,
                        archive_base=ARCHIVE_BASE,
                        allow_subset_links=False, plan_csv=None,
                        tiers=None, ride_out=False):
    """The archive run itself; archive_all holds the output lock.

    Returns (attempted, loaded), counting persisted outcomes only.
    A mid-run breaker trip stops new submissions once the in-flight
    window drains; unattempted URLs keep their DB status and show up
    in the manifest as left_queued, never as deferred.
    Rows are recorded in the same state DB as the live pass, and
    texts.csv is re-rendered from the DB in input order at the end.
    Breaker/lookup-deferred rows are picked up by a normal rerun once
    the cooldown has elapsed; --retry-deferred additionally retries
    deterministic snapshot failures. When the breaker is open at the
    start (cooldown not elapsed), no archive request is sent at all.

    ride_out=True keeps the process alive across breaker trips: it
    waits out the cooldown, submits one probe URL, and either resumes
    the same queue or waits through the doubled cooldown. The queue,
    the order, and the single export in the finally are unchanged, so
    a ride-out run that trips twenty times still exports texts.csv
    exactly once. Ctrl+C during a wait takes the normal interrupt
    path, with every recorded row already in the state DB.
    """
    if workers is None:
        workers = getattr(config, "ARCHIVE_WORKERS", 4)
    if archive_rate is None:
        archive_rate = getattr(config, "ARCHIVE_RATE", 2)
    if archive_api is None:
        archive_api = getattr(config, "ARCHIVE_API", "cdx")
    if archive_api not in ("cdx", "available"):
        raise ValueError('--archive-api must be "cdx" or "available"')
    if cdx_timeout is None:
        cdx_timeout = _cdx_timeout()
    if snapshot_timeout is None:
        snapshot_timeout = _snapshot_timeout()
    if breaker_cooldown is None:
        breaker_cooldown = getattr(config, "BREAKER_COOLDOWN_SECS", 600)
    if workers < 1:
        raise ValueError("workers must be >= 1")
    if archive_rate < 0:
        raise ValueError("archive_rate must be >= 0")
    if limit is not None and limit < 0:
        raise ValueError("limit must be >= 0")
    if cdx_timeout <= 0 or snapshot_timeout <= 0:
        raise ValueError("timeouts must be > 0")
    if breaker_cooldown < 0:
        raise ValueError("breaker_cooldown must be >= 0")
    if heartbeat_secs is not None and heartbeat_secs < 0:
        raise ValueError("heartbeat_secs must be >= 0")
    if tiers is not None and not plan_csv:
        raise ValueError("--tiers needs --plan")

    out = Path(out_csv)
    out.parent.mkdir(parents=True, exist_ok=True)
    state_path = out.with_name(out.stem + config.STATE_DB_SUFFIX)
    manifest_path = out.with_name(out.stem + "_archive_manifest.json")
    state = RunState(state_path)

    count = loaded = deferred = no_snapshot = 0
    finished = 0  # URLs with a real outcome, persisted or not
    record_failures = 0
    skipped_not_in_links = 0
    plan_counts = {}
    selected_tiers = _parse_tiers(tiers) if plan_csv else None
    taxonomy = {}
    started = time.monotonic()
    stop_hb = threading.Event()
    manifest = None
    export_error = None
    setup_complete = False
    link_rows = []
    pending = []
    breaker = None
    last_breaker_version = -1
    ride_waits = 0
    ride_wait_secs = 0.0
    ride_probes = 0
    waiting_until = None  # wall-clock probe time, while a wait runs

    def _persist_breaker():
        nonlocal last_breaker_version
        if breaker is None or breaker.version == last_breaker_version:
            return
        state.set_meta(BREAKER_META_KEY, json.dumps(breaker.to_dict()))
        last_breaker_version = breaker.version

    def record_result(url, status, note, text):
        """Record one archive outcome; summary counts persisted rows."""
        nonlocal count, loaded, deferred, no_snapshot, record_failures
        nonlocal finished
        finished += 1
        try:
            state.record_url(url, status, note,
                             text if status == "loaded" else "")
        except Exception as e:
            record_failures += 1
            print(f"  warning: could not record {url}: {e}")
            if record_failures >= 5:
                raise RuntimeError(
                    "state DB write failed 5 times in a row "
                    f"(last: {e}); stopping instead of recovering "
                    "rows that cannot be banked")
            return
        record_failures = 0
        count += 1
        if status == "loaded":
            loaded += 1
        elif status == "no-snapshot":
            no_snapshot += 1
        else:
            deferred += 1
        taxonomy[note] = taxonomy.get(note, 0) + 1
        # Persist breaker state incrementally (on transitions and
        # every 25 outcomes), not only in the finally.
        if breaker is not None and (breaker.state != "closed"
                                    or count % 25 == 0):
            try:
                _persist_breaker()
            except Exception as e:
                print(f"  warning: could not persist breaker state: {e}")

    def _heartbeat():
        while not stop_hb.wait(heartbeat_secs):
            line = (f"  ... archive {count}/{len(pending)} done, "
                    f"{time.monotonic() - started:.0f}s elapsed, "
                    f"breaker={breaker.state if breaker else '?'}")
            if waiting_until is not None:
                line += (f", ride-out waiting to probe at "
                         f"{_stamp(waiting_until)}")
            print(line, flush=True)

    def _wait_out_cooldown():
        """Ride-out only: sleep until the breaker owes us a probe.

        Call this only when nothing is in flight. The cooldown is
        clamped to the existing cap first, so even a huge
        --breaker-cooldown (or a persisted one) never parks the run
        for more than BREAKER_MAX_COOLDOWN_SECS at a stretch; a failed
        probe simply earns another capped wait. The breaker goes to
        the DB before the sleep, so a crash or reboot during a wait
        leaves a later run with the right opened-at time instead of a
        fresh burst of requests. Sleeping in short slices keeps
        Ctrl+C prompt on Windows as well as Linux.
        """
        nonlocal ride_waits, ride_wait_secs, waiting_until
        nonlocal last_breaker_version
        breaker.reopen_gone_probe()
        if breaker.state == "closed":
            return
        if breaker.opened_at is None:
            breaker.opened_at = time.time()  # corrupt persisted state
        if breaker.cooldown > breaker.max_cooldown:
            breaker.cooldown = breaker.max_cooldown
        last_breaker_version = -1  # last_error may not be persisted yet
        try:
            _persist_breaker()
        except Exception as e:
            print(f"  warning: could not persist breaker state: {e}")
        remaining = breaker.opened_at + breaker.cooldown - time.time()
        if remaining <= 0:
            return
        ride_waits += 1
        waiting_until = breaker.opened_at + breaker.cooldown
        print(f"  [{_stamp()}] archive breaker OPEN (cooldown "
              f"{breaker.cooldown:g}s, last error: {breaker.last_error}); "
              f"ride-out is waiting {remaining:.0f}s and will probe at "
              f"{_stamp(waiting_until)}, with "
              f"{len(pending) - finished:,} of {len(pending):,} queued "
              f"URLs still to do. Recorded rows are saved in the DB; "
              f"Ctrl+C stops the run.", flush=True)
        wait_started = time.monotonic()
        try:
            while True:
                remaining = (breaker.opened_at + breaker.cooldown
                             - time.time())
                if remaining <= 0:
                    break
                time.sleep(min(0.5, remaining))
        finally:
            # Count a wait Ctrl+C cut short too; the manifest should
            # say where the time actually went.
            ride_wait_secs += time.monotonic() - wait_started
            waiting_until = None

    try:
        links = pd.read_csv(links_csv, dtype=str).fillna("")
        for _, link_row in links.iterrows():
            url = (link_row.get("url") or "").strip()
            if url:
                link_rows.append((url, link_row.get("publish_date", ""),
                                  link_row.get("source", "")))
        unique_links = {row[0] for row in link_rows}
        db_count = state.url_count()
        if (not allow_subset_links and db_count > 1000
                and len(unique_links) * 2 < db_count):
            raise RuntimeError(
                f"links file has {len(unique_links)} unique URLs but "
                f"the state DB already holds {db_count} outcomes; "
                f"exporting would shrink {out_csv} to the smaller "
                f"set. Check --links/--out, or pass "
                f"--allow-subset-links if the subset is intended")
        by_url = {url: publish_date for url, publish_date, _ in link_rows}
        queued = list(dict.fromkeys(
            state.wayback_queue(retry_deferred=retry_deferred)))
        if plan_csv:
            selected, plan_counts = _read_plan(plan_csv, selected_tiers)
            current = set(queued)
            ranked = []
            for url, (tier, score) in selected.items():
                if url not in current:
                    # Loaded, no-snapshot, or otherwise resolved since
                    # the plan was made. This is expected after an
                    # overnight unfiltered run, not an error.
                    plan_counts["plan_stale_or_resolved"] = (
                        plan_counts.get("plan_stale_or_resolved", 0) + 1)
                elif url not in by_url:
                    skipped_not_in_links += 1
                else:
                    ranked.append((PLAN_TIER_ORDER[tier], -score, url))
            ranked.sort()
            pending = [(url, by_url[url]) for _, _, url in ranked]
            plan_counts["current_queue"] = len(queued)
            plan_counts["queued_not_selected"] = (
                len(queued) - len(pending) - skipped_not_in_links)
            plan_counts["pending_after_intersection"] = len(pending)
            print(f"  archive plan: {len(pending):,} of "
                  f"{len(queued):,} currently queued URLs selected "
                  f"({','.join(sorted(selected_tiers))}); "
                  f"{plan_counts.get('plan_stale_or_resolved', 0):,} "
                  "planned URLs were already resolved")
        else:
            for url in queued:
                if url in by_url:
                    pending.append((url, by_url[url]))
                else:
                    skipped_not_in_links += 1
        if skipped_not_in_links:
            print(f"  warning: {skipped_not_in_links} queued archive "
                  f"URL(s) are absent from the links file and were "
                  f"skipped (check --links)")
        if limit is not None:
            pending = pending[:limit]

        raw_breaker = state.get_meta(BREAKER_META_KEY)
        breaker = CircuitBreaker.from_dict(
            json.loads(raw_breaker) if raw_breaker else None,
            max_consecutive=getattr(config, "BREAKER_MAX_CONSECUTIVE", 10),
            window=getattr(config, "BREAKER_WINDOW", 50),
            max_error_rate=getattr(config, "BREAKER_MAX_ERROR_RATE", 0.5),
            cooldown=breaker_cooldown,
            max_cooldown=getattr(config, "BREAKER_MAX_COOLDOWN_SECS", 7200))
        limiter = _RateLimiter(archive_rate)
        setup_complete = True
        if heartbeat_secs:
            threading.Thread(target=_heartbeat, daemon=True).start()

        if pending and breaker.cooling_down() and ride_out:
            # Started during a cooldown a previous run earned. Wait it
            # out, then fall through: the submission window owes the
            # breaker exactly one probe, same as after a mid-run trip.
            _wait_out_cooldown()
        if pending and breaker.cooling_down():
            # Breaker open and still cooling down: zero archive
            # requests, everything stays deferred, exit quickly. The
            # rows keep their status, so a rerun after the cooldown
            # picks them up (no --retry-deferred needed). In ride-out
            # mode the wait above has already run the clock out, so
            # this is the plain v6.1 exit.
            print(f"  archive breaker OPEN (cooldown "
                  f"{breaker.cooldown:.1f}s, last error: "
                  f"{breaker.last_error}); leaving {len(pending)} "
                  f"rows queued without sending any archive request")
        else:
            limits = httpx.Limits(
                max_connections=max(1, workers + 10),
                max_keepalive_connections=max(1, workers),
                keepalive_expiry=25)
            with httpx.Client(timeout=httpx.Timeout(30.0, connect=5.0),
                              follow_redirects=True,
                              headers=fetch._request_headers(),
                              trust_env=False, limits=limits) as client:
                def _one(item):
                    url, publish_date = item
                    return _archive_one(
                        url, publish_date, client, breaker, limiter,
                        archive_api, cdx_base, available_base,
                        archive_base, cdx_timeout, snapshot_timeout)

                pool = ThreadPoolExecutor(max_workers=workers)
                # Bounded submission window: a filtered run should not
                # create hundreds of thousands of futures, and an
                # unfiltered one should not create 1.8 million. The
                # window also bounds how much work can be in flight
                # when the breaker trips. Results are still recorded
                # in submission order; workers=1 gets a window of one,
                # which is the old sequential behavior.
                window = workers * 4 if workers > 1 else 1
                next_index = 0
                blocked = deque()  # submitted, but the breaker said no
                futures = deque()  # (item, future), submission order
                recorded = set()

                def _fill_window():
                    # Submit while the breaker is closed. When a probe
                    # is due, submit exactly one URL and wait for it:
                    # filling the window would just bounce the rest off
                    # the half-open breaker. When the breaker is open
                    # and cooling down (or a probe died mid-flight and
                    # left it half-open), submit nothing at all. That
                    # is the whole fix for the run that "attempted"
                    # 1.8 million URLs after an early trip.
                    nonlocal next_index, ride_probes
                    while len(futures) < window:
                        if not blocked and next_index >= len(pending):
                            return
                        if breaker.state != "closed" and not (
                                breaker.probe_due() and not futures):
                            return
                        if blocked:
                            item = blocked.popleft()
                        else:
                            item = pending[next_index]
                            next_index += 1
                        if ride_out and breaker.state != "closed":
                            # The one half-open probe the breaker owes
                            # us. The loop can't add a second URL: the
                            # window is no longer empty.
                            ride_probes += 1
                            print(f"  [{_stamp()}] ride-out: cooldown "
                                  f"over, probing archive.org with one "
                                  f"URL ({len(pending) - finished:,} "
                                  f"still queued)", flush=True)
                        futures.append((item, pool.submit(_one, item)))

                _fill_window()
                try:
                    while futures or (ride_out and (blocked or next_index
                                                    < len(pending))):
                        if not futures:
                            # The breaker opened and the in-flight
                            # window has drained, which is where a
                            # plain run stops. Ride-out waits here,
                            # with blocked URLs still at the front of
                            # the line and next_index untouched, so the
                            # probe and everything after it resume the
                            # same queue in the same order.
                            _wait_out_cooldown()
                            _fill_window()
                            if not futures:
                                time.sleep(0.1)  # clock moved; recheck
                            continue
                        item, future = futures.popleft()
                        url, status, note, text = future.result()
                        if note in BREAKER_BLOCKED_NOTES:
                            # No deciding request was sent, so this is
                            # not an outcome. Keep the URL at the front
                            # of the line: if a probe closes the breaker
                            # later in this run it goes again, otherwise
                            # it simply stays queued, status untouched.
                            blocked.append(item)
                        else:
                            recorded.add(url)
                            record_result(url, status, note, text)
                        _fill_window()
                except BaseException:
                    # Ctrl+C (or a fatal DB failure) stops promptly:
                    # cancel everything not started, wait only for the
                    # handful already running, record what finished.
                    # Never shutdown(wait=True) over the whole queue.
                    for _, future in futures:
                        future.cancel()
                    while True:
                        try:
                            pool.shutdown(wait=True, cancel_futures=True)
                            break
                        except KeyboardInterrupt:
                            print("  finishing in-flight archive "
                                  "requests; recorded rows are safe")
                    for _, future in futures:
                        if future.cancelled() or not future.done():
                            continue
                        try:
                            url, status, note, text = future.result()
                        except Exception:
                            continue
                        if (url not in recorded
                                and note not in BREAKER_BLOCKED_NOTES):
                            recorded.add(url)
                            try:
                                record_result(url, status, note, text)
                            except RuntimeError:
                                pass
                    raise
                else:
                    pool.shutdown(wait=True)
                left = len(pending) - finished
                if left and breaker.state != "closed":
                    print(f"  archive breaker {breaker.state.upper()} "
                          f"(cooldown {breaker.cooldown:g}s, last "
                          f"error: {breaker.last_error}); stopped "
                          f"submitting with {left:,} of "
                          f"{len(pending):,} queued URLs unattempted "
                          "and untouched in the DB")
    except KeyboardInterrupt:
        print("  interrupted -- recorded archive rows are saved; "
              "rerun to continue the queue")
        raise
    finally:
        stop_hb.set()
        if setup_complete:
            old_handler = None
            try:
                old_handler = signal.signal(signal.SIGINT, signal.SIG_IGN)
            except (ValueError, OSError):
                old_handler = None
            try:
                try:
                    _persist_breaker()
                except Exception as e:
                    print(f"  warning: could not persist breaker state: {e}")
                try:
                    fetch.export_texts_csv(state, link_rows, out)
                except Exception as e:
                    export_error = e
                    print(f"  ERROR: could not export {out_csv}: {e} "
                          f"(state DB is intact; re-run to re-export)")
                manifest = {
                    "generated_at": time.strftime(
                        "%Y-%m-%dT%H:%M:%S", time.localtime()),
                    "params": {"links_csv": str(links_csv),
                               "out_csv": str(out_csv), "limit": limit,
                               "workers": workers,
                               "archive_rate": archive_rate,
                               "archive_api": archive_api,
                               "cdx_timeout": cdx_timeout,
                               "snapshot_timeout": snapshot_timeout,
                               "retry_deferred": retry_deferred,
                               "ride_out": ride_out,
                               "allow_subset_links": allow_subset_links,
                               "plan_csv": str(plan_csv) if plan_csv else None,
                               "tiers": (sorted(selected_tiers)
                                         if selected_tiers else None)},
                    "totals": {"queued": len(pending),
                               "attempted": count, "loaded": loaded,
                               "no_snapshot": no_snapshot,
                               "deferred": deferred,
                               "left_queued": len(pending) - finished,
                               "record_failures": record_failures,
                               "skipped_not_in_links": skipped_not_in_links,
                               "plan": plan_counts,
                               "db_status_counts": state.outcome_counts(),
                               "elapsed_secs": round(
                                   time.monotonic() - started, 1)},
                    "breaker": breaker.to_dict() if breaker else {},
                    # Trips count this run's transitions to open, failed
                    # probes included. A run that starts during a
                    # cooldown a previous run earned can therefore show
                    # a wait with no trip of its own.
                    "ride_out": {"enabled": ride_out,
                                 "breaker_trips": (breaker.trips
                                                   if breaker else 0),
                                 "waits": ride_waits,
                                 "wait_secs": round(ride_wait_secs, 1),
                                 "probes": ride_probes},
                    "taxonomy": dict(sorted(taxonomy.items())),
                }
                try:
                    tmp = unique_tmp_path(manifest_path)
                    with open(tmp, "w", encoding="utf-8") as f:
                        json.dump(manifest, f, indent=2, sort_keys=True)
                    Path(tmp).replace(manifest_path)
                except Exception as e:
                    print(f"  warning: could not write manifest: {e}")
            finally:
                state.close()
                if old_handler is not None:
                    try:
                        signal.signal(signal.SIGINT, old_handler)
                    except (ValueError, OSError):
                        pass
        else:
            state.close()
    if export_error is not None:
        raise RuntimeError(
            f"export of {out_csv} failed: {export_error} "
            f"(state DB is intact; re-run to re-export)")
    left = len(pending) - finished
    summary = (f"archive: {count} attempted of {len(pending)} queued, "
               f"{loaded} loaded, {no_snapshot} no snapshot, "
               f"{deferred} deferred")
    if left:
        summary += f", {left} left queued"
    if ride_out and (ride_waits or ride_probes):
        summary += (f"; ride-out: {breaker.trips if breaker else 0} "
                    f"breaker trip(s), {ride_waits} wait(s) totaling "
                    f"{ride_wait_secs:.0f}s, {ride_probes} probe(s)")
    if breaker is not None and breaker.state != "closed":
        summary += (f" (breaker={breaker.state}, cooldown "
                    f"{breaker.cooldown:g}s, last error: "
                    f"{breaker.last_error})")
    else:
        summary += f" (breaker={breaker.state if breaker else '?'})"
    print(summary)
    return count, loaded


def main():
    parser = argparse.ArgumentParser(
        description="Archive pass: recover deferred URLs from the "
                    "Wayback Machine.")
    parser.add_argument("--links", default=str(config.DATA_DIR / "links.csv"))
    parser.add_argument("--out", default=str(config.DATA_DIR / "texts.csv"))
    parser.add_argument("--limit", type=int, default=None,
                        help="cap the number of deferred URLs attempted")
    parser.add_argument("--archive-workers", type=int, default=None,
                        help="concurrent archive lookups/fetches "
                             "(default 4)")
    parser.add_argument("--archive-rate", type=float, default=None,
                        help="max archive.org requests/second "
                             "(default 2; 0 for no cap)")
    parser.add_argument("--archive-api", choices=["cdx", "available"],
                        default=None,
                        help="snapshot-availability API (default cdx)")
    parser.add_argument("--cdx-timeout", type=float, default=None,
                        help="seconds per CDX/available lookup (default 10)")
    parser.add_argument("--snapshot-timeout", type=float, default=None,
                        help="seconds per snapshot fetch (default 15)")
    parser.add_argument("--retry-deferred", action="store_true",
                        help="also re-attempt deterministic snapshot "
                             "failures (breaker/lookup deferrals are "
                             "retried by a normal rerun already)")
    parser.add_argument("--breaker-cooldown", type=float, default=None,
                        help="seconds the breaker stays open after "
                             "tripping (default 600; doubles per failed "
                             "probe, cap 2h)")
    parser.add_argument("--ride-out", action="store_true",
                        help="long-run mode: when the circuit breaker "
                             "opens, wait out the cooldown in-process "
                             "and send one probe URL instead of exiting, "
                             "then resume the same queue (a failed probe "
                             "waits through the doubled cooldown, cap "
                             "2h, and probes again). The run continues "
                             "until the queue is done or you press "
                             "Ctrl+C; rows are saved to the DB as they "
                             "finish and texts.csv exports once at the "
                             "end")
    parser.add_argument("--plan", default=None,
                        help="archive plan CSV from archive_filter.py; "
                             "the plan is intersected with the current "
                             "DB queue, so resolved URLs are skipped")
    parser.add_argument("--tiers", default=None,
                        help="plan tiers to run, comma-separated "
                             "(default now,next; audit runs the "
                             "deterministic bulk/skip audit sample)")
    parser.add_argument("--allow-subset-links", action="store_true",
                        help="allow a links file much smaller than the "
                             "state DB (export shrinks to the subset)")
    parser.add_argument("--cdx-base", default=CDX_BASE,
                        help="CDX endpoint (test override)")
    parser.add_argument("--available-base", default=AVAILABLE_BASE,
                        help="wayback/available endpoint (test override)")
    parser.add_argument("--archive-base", default=ARCHIVE_BASE,
                        help="archive.org base for snapshot URLs "
                             "(test override)")
    args = parser.parse_args()
    if args.archive_workers is not None and args.archive_workers < 1:
        parser.error("--archive-workers must be >= 1")
    if args.archive_rate is not None and args.archive_rate < 0:
        parser.error("--archive-rate must be >= 0")
    if args.limit is not None and args.limit < 0:
        parser.error("--limit must be >= 0")
    if args.cdx_timeout is not None and args.cdx_timeout <= 0:
        parser.error("--cdx-timeout must be > 0")
    if args.snapshot_timeout is not None and args.snapshot_timeout <= 0:
        parser.error("--snapshot-timeout must be > 0")
    if args.breaker_cooldown is not None and args.breaker_cooldown < 0:
        parser.error("--breaker-cooldown must be >= 0")
    try:
        archive_all(args.links, args.out, limit=args.limit,
                    workers=args.archive_workers,
                    archive_rate=args.archive_rate,
                    archive_api=args.archive_api,
                    cdx_timeout=args.cdx_timeout,
                    snapshot_timeout=args.snapshot_timeout,
                    retry_deferred=args.retry_deferred,
                    breaker_cooldown=args.breaker_cooldown,
                    allow_subset_links=args.allow_subset_links,
                    cdx_base=args.cdx_base,
                    available_base=args.available_base,
                    archive_base=args.archive_base,
                    plan_csv=args.plan, tiers=args.tiers,
                    ride_out=args.ride_out)
    except KeyboardInterrupt:
        print("interrupted; recorded rows are saved in the state DB, "
              "and a rerun resumes the queue", file=sys.stderr)
        return 130
    except (RuntimeError, ValueError) as e:
        print(f"error: {e}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
