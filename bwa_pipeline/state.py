"""SQLite run state for the fetcher (v5).

One small database next to the output CSV, holding per-URL outcomes and
per-host throttle/block state so a re-run resumes in O(1) instead of
re-scanning a multi-gigabyte texts.csv. The database is the resume
index: if it exists, fetch_all trusts it and never reads texts.csv for
resume purposes.

v4 changes vs v3: the urls table also stores the extracted text, so the
output CSV is rendered from the database in input order at the end of a
run (rows are recorded as they complete, out of order, instead of in
chunked in-order writes); and a small meta table persists the archive
circuit-breaker state across runs. A v3 database is upgraded in place:
missing columns and the meta table are added on open.

If you delete texts.csv by hand, delete the matching *_state.db too,
or the next run will still believe every URL is done.
"""

import json
import os
import sqlite3
import threading
import time
import uuid

# Statuses recorded per URL. "loaded" with text is terminal for a
# normal run; a legacy loaded row with empty text is not (it is
# re-fetched live). "wayback-retry" means the live pass failed and the
# URL is deferred to the separate archive command. "archive-deferred"
# means the archive command deferred the URL; breaker/lookup deferrals
# are picked up by a normal archive rerun, and --retry-deferred also
# re-attempts deterministic snapshot failures. "no-snapshot" means the
# archive answered that no snapshot exists. "failed" is a worker-level
# failure; it routes back through the live retry/archive flow instead
# of dropping out.
DONE_STATUSES = ("loaded", "failed", "wayback-retry", "archive-deferred",
                 "no-snapshot")
RETRYABLE_STATUSES = ("failed", "wayback-retry", "archive-deferred")


def unique_tmp_path(path):
    """A collision-free temp path beside `path` for atomic replaces."""
    return f"{path}.{os.getpid()}.{uuid.uuid4().hex}.tmp"


class OutputLock:
    """One fetch/archive run per --out file, enforced with an OS lock.

    The lock file itself is left behind; the OS byte-range/flock lock
    is what matters, and the OS releases it when the process dies, so
    a stale lock file after a crash never blocks the next run (this
    is the Windows-safe way to do stale-lock handling: never guess
    from a stored PID). A second live run fails fast instead of
    interleaving exports and downgrading rows in the shared DB.
    """

    def __init__(self, out_path):
        self.out_path = str(out_path)
        stem, _ = os.path.splitext(self.out_path)
        self.lock_path = stem + ".lock"
        self._handle = None

    def acquire(self):
        parent = os.path.dirname(os.path.abspath(self.lock_path))
        os.makedirs(parent, exist_ok=True)
        handle = open(self.lock_path, "a+b")
        try:
            handle.seek(0)
            if os.name == "nt":
                import msvcrt
                if os.path.getsize(self.lock_path) == 0:
                    handle.write(b" ")
                    handle.flush()
                    handle.seek(0)
                msvcrt.locking(handle.fileno(), msvcrt.LK_NBLCK, 1)
            else:
                import fcntl
                fcntl.flock(handle.fileno(),
                            fcntl.LOCK_EX | fcntl.LOCK_NB)
        except OSError:
            handle.close()
            raise RuntimeError(
                f"another fetch/archive run is already using "
                f"{self.out_path} (lock file {self.lock_path}); "
                f"wait for it to finish or stop it first")
        self._handle = handle
        return self

    def release(self):
        if self._handle is None:
            return
        try:
            self._handle.seek(0)
            if os.name == "nt":
                import msvcrt
                msvcrt.locking(self._handle.fileno(),
                               msvcrt.LK_UNLCK, 1)
            else:
                import fcntl
                fcntl.flock(self._handle.fileno(), fcntl.LOCK_UN)
        except OSError:
            pass
        self._handle.close()
        self._handle = None

    def __enter__(self):
        return self.acquire()

    def __exit__(self, *exc):
        self.release()
        return False


class RunState:
    """Per-run SQLite store: URL outcomes + per-host stats."""

    def __init__(self, path):
        self.path = str(path)
        # RLock, not Lock: update_host reads the current record via
        # get_host while holding the lock, and a plain Lock would
        # deadlock on that re-entrant acquire.
        self._lock = threading.RLock()
        self._closed = False
        self._conn = sqlite3.connect(self.path, check_same_thread=False,
                                     timeout=30)
        self._conn.execute("PRAGMA busy_timeout = 30000")
        self._conn.execute(
            "CREATE TABLE IF NOT EXISTS urls ("
            " url TEXT PRIMARY KEY,"
            " status TEXT NOT NULL,"
            " note TEXT NOT NULL DEFAULT '',"
            " text TEXT NOT NULL DEFAULT '',"
            " fetched_at TEXT NOT NULL)")
        # Upgrade a v3 database in place: v3 urls rows have no text.
        columns = {r[1] for r in self._conn.execute(
            "PRAGMA table_info(urls)").fetchall()}
        if "text" not in columns:
            self._conn.execute(
                "ALTER TABLE urls ADD COLUMN text TEXT NOT NULL DEFAULT ''")
        self._conn.execute(
            "CREATE TABLE IF NOT EXISTS meta ("
            " key TEXT PRIMARY KEY,"
            " value TEXT NOT NULL DEFAULT '')")
        self._conn.execute(
            "CREATE TABLE IF NOT EXISTS hosts ("
            " host TEXT PRIMARY KEY,"
            " parked INTEGER NOT NULL DEFAULT 0,"
            " park_reason TEXT NOT NULL DEFAULT '',"
            " delay REAL NOT NULL DEFAULT 1.0,"
            " concurrency INTEGER NOT NULL DEFAULT 1,"
            " requests INTEGER NOT NULL DEFAULT 0,"
            " ok INTEGER NOT NULL DEFAULT 0,"
            " rate_limited INTEGER NOT NULL DEFAULT 0,"
            " blocked INTEGER NOT NULL DEFAULT 0,"
            " terminal INTEGER NOT NULL DEFAULT 0,"
            " timeout INTEGER NOT NULL DEFAULT 0,"
            " challenge INTEGER NOT NULL DEFAULT 0,"
            " cdx_errors INTEGER NOT NULL DEFAULT 0,"
            " latencies TEXT NOT NULL DEFAULT '[]',"
            " parked_at TEXT NOT NULL DEFAULT '',"
            " updated_at TEXT NOT NULL)")
        # Additive v5 column: when a host was parked. Legacy parks
        # keep '' here and never expire on their own.
        host_columns = {r[1] for r in self._conn.execute(
            "PRAGMA table_info(hosts)").fetchall()}
        if "parked_at" not in host_columns:
            self._conn.execute(
                "ALTER TABLE hosts ADD COLUMN parked_at"
                " TEXT NOT NULL DEFAULT ''")
        self._conn.commit()

    def _now(self):
        return time.strftime("%Y-%m-%dT%H:%M:%S", time.localtime())

    def is_done(self, url):
        """True when the URL needs no further live attempt.

        Loaded-but-empty rows (a legacy v3 upgrade artifact) and
        worker-exception failures are not done: both route back into
        the retry flow.
        """
        with self._lock:
            row = self._conn.execute(
                "SELECT 1 FROM urls WHERE url = ?"
                " AND status <> 'failed'"
                " AND NOT (status = 'loaded' AND text = '')",
                (url,)).fetchone()
        return row is not None

    def get_record(self, url):
        """The recorded {status, note, text, fetched_at} for a URL, or None."""
        with self._lock:
            row = self._conn.execute(
                "SELECT status, note, text, fetched_at FROM urls"
                " WHERE url = ?", (url,)).fetchone()
        if row is None:
            return None
        return {"status": row[0], "note": row[1], "text": row[2],
                "fetched_at": row[3]}

    def record_url(self, url, status, note="", text=""):
        """Upsert one URL outcome; returns True when the row was written.

        No-downgrade rule: a loaded row with text is never overwritten
        by a worse outcome (failed / wayback-retry / archive-deferred
        / no-snapshot / loaded-but-empty), so a duplicate URL, a stale
        queue, or a concurrent writer cannot erase banked text. A
        fresh loaded-with-text outcome may still replace an older one.
        """
        with self._lock:
            cursor = self._conn.execute(
                "INSERT INTO urls (url, status, note, text, fetched_at)"
                " VALUES (?, ?, ?, ?, ?)"
                " ON CONFLICT(url) DO UPDATE SET"
                " status = excluded.status, note = excluded.note,"
                " text = excluded.text, fetched_at = excluded.fetched_at"
                " WHERE NOT (urls.status = 'loaded' AND urls.text <> ''"
                " AND NOT (excluded.status = 'loaded'"
                " AND excluded.text <> ''))",
                (url, status, note or "", text or "", self._now()))
            self._conn.commit()
            return cursor.rowcount > 0

    def done_urls(self):
        """URLs that need no further live attempt (see is_done)."""
        with self._lock:
            rows = self._conn.execute(
                "SELECT url FROM urls WHERE status <> 'failed'"
                " AND NOT (status = 'loaded' AND text = '')").fetchall()
        return {r[0] for r in rows}

    def url_count(self):
        """How many URLs have any recorded outcome."""
        with self._lock:
            row = self._conn.execute(
                "SELECT COUNT(*) FROM urls").fetchone()
        return row[0] if row else 0

    def loaded_empty_count(self):
        """Legacy loaded rows with no text (recoverable, not terminal)."""
        with self._lock:
            row = self._conn.execute(
                "SELECT COUNT(*) FROM urls"
                " WHERE status = 'loaded' AND text = ''").fetchone()
        return row[0] if row else 0

    def retryable_urls(self):
        """URLs a --retry-failed pass re-attempts, in first-seen order:
        failed, wayback-retry, archive-deferred, and loaded-but-empty."""
        with self._lock:
            rows = self._conn.execute(
                "SELECT url FROM urls WHERE status IN ('failed',"
                " 'wayback-retry', 'archive-deferred')"
                " OR (status = 'loaded' AND text = '') ORDER BY rowid"
                ).fetchall()
        return [r[0] for r in rows]

    def wayback_queue(self, retry_deferred=False):
        """URLs for the archive command, in first-seen order.

        Always: wayback-retry rows, worker-exception failures (they
        route back into the flow instead of dropping out), and
        archive-deferred rows whose deferral was transient (breaker
        open or a lookup/snapshot transport failure) -- so a plain
        rerun after a breaker trip picks the queue back up once the
        cooldown has elapsed. Deterministic snapshot failures (too
        short, challenge, 404) are only re-attempted with
        retry_deferred, so normal reruns do not re-bill them forever.
        """
        with self._lock:
            rows = self._conn.execute(
                "SELECT url FROM urls WHERE"
                " status IN ('wayback-retry', 'failed')"
                " OR (status = 'archive-deferred' AND (? = 1"
                " OR note IN ('breaker_open', 'breaker open')"
                " OR note LIKE 'cdx_%' OR note LIKE 'available_%'"
                " OR note LIKE 'snapshot_http_429%'"
                " OR note LIKE 'snapshot_http_5%'"
                " OR note LIKE 'snapshot_error:%'"
                " OR note LIKE 'worker failed:%'))"
                " ORDER BY rowid",
                (1 if retry_deferred else 0,)).fetchall()
        return [r[0] for r in rows]

    def status_counts(self):
        """{status: count} over all recorded URLs."""
        with self._lock:
            rows = self._conn.execute(
                "SELECT status, COUNT(*) FROM urls GROUP BY status"
                ).fetchall()
        return {status: count for status, count in rows}

    def outcome_counts(self):
        """Status counts plus the terminal-drop buckets made explicit:
        failed, no-snapshot, and loaded-but-empty (always present)."""
        counts = self.status_counts()
        counts["loaded_empty"] = self.loaded_empty_count()
        for key in ("failed", "no-snapshot", "loaded", "wayback-retry",
                    "archive-deferred"):
            counts.setdefault(key, 0)
        return counts

    def get_meta(self, key, default=None):
        """One meta value (breaker state lives here), or default."""
        with self._lock:
            row = self._conn.execute(
                "SELECT value FROM meta WHERE key = ?", (key,)).fetchone()
        return row[0] if row is not None else default

    def set_meta(self, key, value):
        """Upsert one meta value."""
        with self._lock:
            self._conn.execute(
                "INSERT INTO meta (key, value) VALUES (?, ?)"
                " ON CONFLICT(key) DO UPDATE SET value = excluded.value",
                (key, value))
            self._conn.commit()

    def get_host(self, host):
        """Per-host record as a dict, or None when never seen."""
        with self._lock:
            row = self._conn.execute(
                "SELECT parked, park_reason, delay, concurrency, requests,"
                " ok, rate_limited, blocked, terminal, timeout, challenge,"
                " cdx_errors, latencies, updated_at, parked_at FROM hosts"
                " WHERE host = ?", (host,)).fetchone()
        if row is None:
            return None
        try:
            latencies = json.loads(row[12] or "[]")
        except ValueError:
            latencies = []
        return {"host": host, "parked": bool(row[0]), "park_reason": row[1],
                "delay": row[2], "concurrency": row[3], "requests": row[4],
                "ok": row[5], "rate_limited": row[6], "blocked": row[7],
                "terminal": row[8], "timeout": row[9], "challenge": row[10],
                "cdx_errors": row[11], "latencies": latencies,
                "updated_at": row[13], "parked_at": row[14] or ""}

    def update_host(self, host, **fields):
        """Upsert per-host fields (unknown keys are ignored).

        Counters are stored as given: callers pass cumulative totals
        (fetch._persist_hosts adds each run's counters to the stored
        ones), not just the latest run's counts.
        """
        allowed = {"parked", "park_reason", "parked_at", "delay",
                   "concurrency", "requests", "ok", "rate_limited",
                   "blocked", "terminal", "timeout", "challenge",
                   "cdx_errors", "latencies"}
        values = {k: v for k, v in fields.items() if k in allowed}
        if "latencies" in values and not isinstance(values["latencies"], str):
            values["latencies"] = json.dumps(list(values["latencies"]))
        if "parked" in values:
            values["parked"] = 1 if values["parked"] else 0
        with self._lock:
            current = self.get_host(host)
            merged = dict(current) if current else {}
            merged.update(values)
            merged.setdefault("parked", 0)
            merged.setdefault("park_reason", "")
            merged.setdefault("parked_at", "")
            merged.setdefault("delay", 1.0)
            merged.setdefault("concurrency", 1)
            for key in ("requests", "ok", "rate_limited", "blocked",
                        "terminal", "timeout", "challenge", "cdx_errors"):
                merged.setdefault(key, 0)
            merged.setdefault("latencies", "[]")
            if isinstance(merged["latencies"], list):
                merged["latencies"] = json.dumps(merged["latencies"])
            self._conn.execute(
                "INSERT INTO hosts (host, parked, park_reason, delay,"
                " concurrency, requests, ok, rate_limited, blocked,"
                " terminal, timeout, challenge, cdx_errors, latencies,"
                " updated_at, parked_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?,"
                " ?, ?, ?, ?, ?, ?, ?, ?) ON CONFLICT(host) DO UPDATE SET"
                " parked = excluded.parked,"
                " park_reason = excluded.park_reason,"
                " parked_at = excluded.parked_at,"
                " delay = excluded.delay,"
                " concurrency = excluded.concurrency,"
                " requests = excluded.requests, ok = excluded.ok,"
                " rate_limited = excluded.rate_limited,"
                " blocked = excluded.blocked,"
                " terminal = excluded.terminal,"
                " timeout = excluded.timeout,"
                " challenge = excluded.challenge,"
                " cdx_errors = excluded.cdx_errors,"
                " latencies = excluded.latencies,"
                " updated_at = excluded.updated_at",
                (host, merged["parked"], merged["park_reason"],
                 merged["delay"], merged["concurrency"], merged["requests"],
                 merged["ok"], merged["rate_limited"], merged["blocked"],
                 merged["terminal"], merged["timeout"], merged["challenge"],
                 merged["cdx_errors"], merged["latencies"], self._now(),
                 merged["parked_at"]))
            self._conn.commit()

    def park_host(self, host, reason=""):
        """Mark a host parked (Wayback-only until the park expires)."""
        self.update_host(host, parked=True, park_reason=reason,
                         parked_at=self._now())

    def clear_parked(self, hosts=None):
        """Unpark the given hosts (all parked hosts when None).

        Returns how many hosts were unparked. This is the explicit
        escape hatch (--clear-parked, park expiry); nothing here
        auto-unparks legacy parks, which carry no parked_at.
        """
        with self._lock:
            if hosts is None:
                cursor = self._conn.execute(
                    "UPDATE hosts SET parked = 0, park_reason = '',"
                    " parked_at = '' WHERE parked = 1")
            else:
                hosts = list(hosts)
                if not hosts:
                    return 0
                placeholders = ",".join("?" for _ in hosts)
                cursor = self._conn.execute(
                    "UPDATE hosts SET parked = 0, park_reason = '',"
                    f" parked_at = '' WHERE parked = 1"
                    f" AND host IN ({placeholders})", hosts)
            self._conn.commit()
            return cursor.rowcount

    def is_parked(self, host):
        record = self.get_host(host)
        return bool(record and record["parked"])

    def parked_hosts(self):
        with self._lock:
            rows = self._conn.execute(
                "SELECT host, park_reason FROM hosts WHERE parked = 1"
                " ORDER BY host").fetchall()
        return {host: reason for host, reason in rows}

    def parked_records(self):
        """Parked hosts with reasons and park times ('' for legacy)."""
        with self._lock:
            rows = self._conn.execute(
                "SELECT host, park_reason, parked_at FROM hosts"
                " WHERE parked = 1 ORDER BY host").fetchall()
        return [{"host": host, "park_reason": reason,
                 "parked_at": parked_at or ""}
                for host, reason, parked_at in rows]

    def host_stats(self):
        """All per-host records, as a list of dicts."""
        with self._lock:
            rows = self._conn.execute("SELECT host FROM hosts").fetchall()
        return [self.get_host(r[0]) for r in rows]

    def close(self):
        with self._lock:
            if self._closed:
                return
            self._closed = True
            self._conn.commit()
            self._conn.close()
