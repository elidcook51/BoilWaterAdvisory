"""Archive pass: recover deferred URLs from the Wayback Machine (v5).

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
archive requests are sent: every remaining queued URL is left
deferred and the command exits 0 within seconds, with a manifest that
says the breaker is open. After a 10-minute cooldown the next run
makes a single half-open probe lookup: success closes the breaker and
the queue resumes; failure re-opens it with a doubled cooldown (cap
2 hours) and the run exits again. Breaker state is persisted in the
state DB, so it survives across runs. There is no sleep for
Retry-After anywhere in a worker, and no not_before/pause path for
archive.org at all: a host that 429s on essentially every lookup
needs a breaker, not a delay.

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
            return None, "breaker_open"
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
            return None, "breaker_open"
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
                        allow_subset_links=False):
    """The archive run itself; archive_all holds the output lock.

    Returns (attempted, loaded), counting persisted outcomes only.
    Rows are recorded in the same state DB as the live pass, and
    texts.csv is re-rendered from the DB in input order at the end.
    Breaker/lookup-deferred rows are picked up by a normal rerun once
    the cooldown has elapsed; --retry-deferred additionally retries
    deterministic snapshot failures. When the breaker is open at the
    start (cooldown not elapsed), no archive request is sent at all.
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

    out = Path(out_csv)
    out.parent.mkdir(parents=True, exist_ok=True)
    state_path = out.with_name(out.stem + config.STATE_DB_SUFFIX)
    manifest_path = out.with_name(out.stem + "_archive_manifest.json")
    state = RunState(state_path)

    count = loaded = deferred = no_snapshot = 0
    record_failures = 0
    skipped_not_in_links = 0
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

    def _persist_breaker():
        nonlocal last_breaker_version
        if breaker is None or breaker.version == last_breaker_version:
            return
        state.set_meta(BREAKER_META_KEY, json.dumps(breaker.to_dict()))
        last_breaker_version = breaker.version

    def record_result(url, status, note, text):
        """Record one archive outcome; summary counts persisted rows."""
        nonlocal count, loaded, deferred, no_snapshot, record_failures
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
            print(f"  ... archive {count}/{len(pending)} done, "
                  f"{time.monotonic() - started:.0f}s elapsed, "
                  f"breaker={breaker.state if breaker else '?'}")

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
        queued = state.wayback_queue(retry_deferred=retry_deferred)
        seen = set()
        for url in queued:
            if url in seen:
                continue
            seen.add(url)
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

        if pending and breaker.cooling_down():
            # Breaker open and still cooling down: zero archive
            # requests, everything stays deferred, exit quickly. The
            # rows keep their status, so a rerun after the cooldown
            # picks them up (no --retry-deferred needed).
            print(f"  archive breaker OPEN (cooldown "
                  f"{breaker.cooldown:.1f}s, last error: "
                  f"{breaker.last_error}); deferring {len(pending)} "
                  f"rows without sending any archive request")
            deferred = len(pending)
            taxonomy["breaker_open"] = len(pending)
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

                if workers > 1:
                    pool = ThreadPoolExecutor(max_workers=workers)
                    futures = [pool.submit(_one, item) for item in pending]
                    recorded = set()
                    try:
                        for future in futures:
                            url, status, note, text = future.result()
                            recorded.add(url)
                            record_result(url, status, note, text)
                    except BaseException:
                        # Ctrl+C (or a fatal DB failure) stops promptly:
                        # cancel everything not started, wait only for
                        # the handful already running, record what
                        # finished. Never shutdown(wait=True) over the
                        # whole submitted queue.
                        for future in futures:
                            future.cancel()
                        while True:
                            try:
                                pool.shutdown(wait=True,
                                              cancel_futures=True)
                                break
                            except KeyboardInterrupt:
                                print("  finishing in-flight archive "
                                      "requests; recorded rows are safe")
                        for future in futures:
                            if future.cancelled() or not future.done():
                                continue
                            try:
                                url, status, note, text = future.result()
                            except Exception:
                                continue
                            if url not in recorded:
                                recorded.add(url)
                                try:
                                    record_result(url, status, note, text)
                                except RuntimeError:
                                    pass
                        raise
                    else:
                        pool.shutdown(wait=True)
                else:
                    for item in pending:
                        url, status, note, text = _one(item)
                        record_result(url, status, note, text)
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
                               "allow_subset_links": allow_subset_links},
                    "totals": {"attempted": count, "loaded": loaded,
                               "no_snapshot": no_snapshot,
                               "deferred": deferred,
                               "record_failures": record_failures,
                               "skipped_not_in_links": skipped_not_in_links,
                               "db_status_counts": state.outcome_counts(),
                               "elapsed_secs": round(
                                   time.monotonic() - started, 1)},
                    "breaker": breaker.to_dict() if breaker else {},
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
    print(f"archive: {count} attempted, {loaded} loaded, "
          f"{no_snapshot} no snapshot, {deferred} deferred "
          f"(breaker={breaker.state if breaker else '?'})")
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
                    archive_base=args.archive_base)
    except (RuntimeError, ValueError) as e:
        print(f"error: {e}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
