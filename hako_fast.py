#!/usr/bin/env python3
"""
hako_fast.py -- HTTPX/HTTP2 Hako.vn -> EPUB pipeline (no crawl browser).

Drop-in replacement for legacy/hako2epub.py. All features preserved:
  - Explicit mode (slug/URL/.txt inputs)
  - Category discovery mode (single/multi, union/intersection)
  - Multi-worker parallel mode (subprocess coordinator)
  - State management + resume (atomic JSON writes)
  - Signal-driven graceful shutdown
  - Rotating file logger
  - EPUB generation (stdlib zipfile)
  - Offline chapter-image embedding (banner filter + SHA-256 dedup)

Key transport behavior:
  - One shared HTTPX client per process/proxy with HTTP/2 connection reuse.
  - Fresh origin-scoped X-Forwarded-For on each Hako HTML request.
  - Shared Retry-After cooldown with staggered chapter-worker release.

Usage:
    .venv/bin/python hako_fast.py 11045-adachi-to-shimamura
    .venv/bin/python hako_fast.py --category yuri --max 5
    .venv/bin/python hako_fast.py --category "yuri, ecchi" --intersect --max 5
    .venv/bin/python hako_fast.py --category yuri --workers 5 --cred-file creds.json
    .venv/bin/python hako_fast.py --domain docln.sbs 11045-adachi-to-shimamura

Env:
    HAKO_USER / HAKO_PASS  -- credentials for auto-login.
    CATEGORY_FILTERS      -- override default category filters (e.g. "truyendich=1&dangtienhanh=1&tamngung=1&hoanthanh=1&sapxep=top"). Could block the program if the filters are not correct so use with caution.

Caution:
    LOGIN IS NOT RECOMMENDED. Use rotate proxies instead (to bypass Cloudflare).
    Although it sounds nice to login, it might reduce ratelimit (Laravel app (`X-RateLimit-*`))??? (not sure). 
    THE CONTENT IS NOT DIFFERENT FOR LOGGED-IN USERS, so login is not necessary for fetching chapters.
"""

import argparse
import base64
import concurrent.futures
import datetime
import hashlib
import html
import http.cookiejar
import ipaddress
import json
import logging
import os
import posixpath
import queue
import random
import re
import signal
import socket
import subprocess
import sys
import tempfile
import threading
import time
import unicodedata
import uuid
import zipfile
from collections import deque
from contextlib import contextmanager
from dataclasses import dataclass, field
from email.utils import parsedate_to_datetime
from html.parser import HTMLParser
from logging.handlers import RotatingFileHandler
from pathlib import Path
from pathlib import PurePosixPath
from urllib.parse import urljoin, urlparse, urlsplit, urlunsplit
import xml.etree.ElementTree as ET

import httpx
from urllib3.connectionpool import HTTPConnectionPool, HTTPSConnectionPool

# CloakBrowser is needed only for auto_login — hako.vn sits behind Cloudflare
# which blocks browser-free HTTP clients at the /login endpoint. We use a cloakbrowser
# persistent context to solve the CF challenge + submit the login form, then
# transplant the resulting cookies (cf_clearance + session) into the HTTPX
# client for all subsequent high-speed fetching.
try:
    from cloakbrowser import launch_persistent_context
    _HAS_CLOAKBROWSER = True
except ImportError:
    _HAS_CLOAKBROWSER = False

# ---------------------------------------------------------------------------
# Constants
# ---------------------------------------------------------------------------

DEFAULT_DOMAIN = "ln.hako.vn"
DOMAINS = ["ln.hako.vn", "docln.sbs", "docln.net", "docln.top"] 
HAKO_HOSTS = frozenset(DOMAINS)
HAKO_REDIRECT_STATUSES = frozenset({301, 302, 303, 307, 308})
MAX_HAKO_REDIRECTS = 5
HAKO_COOKIE_NAMES = frozenset({
    "cf_clearance",
    "XSRF-TOKEN",
    "ln_session",
    "hako_session",
})

DOMAIN_SCHEME = "https"
DOMAIN_HOST = DEFAULT_DOMAIN
DOMAIN = f"https://{DEFAULT_DOMAIN}"
LOGIN_URL = f"{DOMAIN}/login"
SERIES_PREFIX = f"{DOMAIN}/truyen/"

REPO_ROOT = Path(__file__).resolve().parent
CHAPTERS_DIR = REPO_ROOT / "chapters"
DEFAULT_LOG_PATH = REPO_ROOT / "logs" / "hako_fast.log"
DEFAULT_CATALOG_PATH = REPO_ROOT / "catalog.json"
CATALOG_LOCK_PATH = REPO_ROOT / ".catalog.lock"

# Persistent cloakbrowser profile dirs (per-worker). Worker 0 reuses the
# legacy `.hako_profile/` so existing cf_clearance/session is preserved;
# workers >=1 get `.hako_profile_<i>/`. These dirs persist cf_clearance +
# session cookies across runs so Cloudflare doesn't re-challenge every time.
PROFILE_DIR = REPO_ROOT / ".hako_profile"

# can be overridden by CATEGORY_FILTERS env var (e.g. "truyendich=1&dangtienhanh=1&tamngung=1&hoanthanh=1&sapxep=top")
CATEGORY_FILTERS = os.getenv("CATEGORY_FILTERS") or "truyendich=1&dangtienhanh=1&tamngung=1&hoanthanh=1&sapxep=top"

RETRIES = 3
MIN_HTML_LEN = 1000
DEFAULT_CHAPTER_WORKERS = 4
DEFAULT_IMAGE_WORKERS = 8
DEFAULT_IMAGE_MEMORY_MIB = 64
HTTP_TIMEOUT_SECONDS = 15.0
HTTP_KEEPALIVE_SECONDS = 30.0
MIN_HTTP_CONNECTIONS = 8
RATE_LIMIT_FALLBACK_SECONDS = 5.0
RATE_LIMIT_JITTER_MAX_SECONDS = 0.75
RATE_LIMIT_STAGGER_SECONDS = 0.05
RATE_LIMIT_WAIT_SLICE_SECONDS = 0.5

# CF Layer B bypass via per-host round-robin. Each Hako mirror (ln.hako.vn,
# docln.sbs, docln.net, docln.top) appears to be fronted by an independent
# Cloudflare rate-limit bucket for the same egress IP, so cycling hosts lets
# us spend ~4× the request budget before any single bucket trips. Disabled
# with HAKO_HOST_ROTATION=0 / --no-host-rotation.
HOST_ROTATION_ENABLED = os.getenv("HAKO_HOST_ROTATION", "1") != "0"
HOST_ROTATION_EXTRA_COOLDOWN_SEC = float(
    os.getenv("HAKO_HOST_ROTATION_EXTRA_COOLDOWN", "1.0")
)
HOST_ROTATION_MAX_PER_REQUEST = int(
    os.getenv("HAKO_HOST_ROTATION_MAX_PER_REQUEST", "4")
)

EXIT_SUCCESS = 0
EXIT_PARTIAL_FAILURE = 1
EXIT_USAGE = 2
EXIT_INFRASTRUCTURE = 3
EXIT_RETRY_LATER = 4
EXIT_STOPPED = 130

# ckey.vn rotating residential proxy (https://ckey.vn/docs — /api/getproxyxoay)
# Real backend redirects to proxyxoay.shop; response uses empty auth: "ip:port::"
CKEY_API_URL = "https://ckey.vn/api/getproxyxoay"
CKEY_OK_STATUS = 100
CKEY_WAIT_STATUS = 101          # "Con Ns moi co the doi proxy"
CKEY_SOFT_TTL_SEC = 720          # soft-refresh between series (IP lives 15-30 min)
CKEY_MIN_IP_TTL_SEC = 60         # provider min hold before rotate (doc/guard)
CKEY_WAIT_MAX_SEC = 90
CKEY_FETCH_RETRIES = 4
CKEY_DIE_AFTER_RE = re.compile(r"die sau\s+(\d+)\s*s", re.IGNORECASE)
CKEY_WAIT_RE = re.compile(r"Con\s+(\d+)\s*s", re.IGNORECASE)

IMAGE_PLACEHOLDER = "Anh tam thoi bi tat."
CHAPTER_BANNER_PATH = "/ln/series/chapter-banners/"
MAX_CHAPTER_IMAGE_BYTES = 25 * 1024 * 1024
IMAGE_MEDIA_EXTENSIONS = {
    "image/jpeg": "jpg",
    "image/png": "png",
    "image/gif": "gif",
    "image/webp": "webp",
}
BLOCKED_IMAGE_HOSTS = {
    "localhost",
    "localhost.localdomain",
    "metadata.google.internal",
}
BLOCKED_IMAGE_HOST_SUFFIXES = (
    ".localhost", ".local", ".internal", ".lan", ".home", ".arpa", ".onion",
)

CHAPTER_RE = re.compile(r"/(c\d+)-")

BROWSER_HEADERS = {
    "User-Agent": (
        "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 "
        "(KHTML, like Gecko) Chrome/137.0.0.0 Safari/537.36"
    ),
    "Accept": (
        "text/html,application/xhtml+xml,application/xml;q=0.9,"
        "image/avif,image/webp,image/apng,*/*;q=0.8"
    ),
    "Accept-Language": "en-US,en;q=0.9,vi;q=0.8",
    "Accept-Encoding": "gzip, deflate, br, zstd",
    "Upgrade-Insecure-Requests": "1",
    "Sec-Fetch-Dest": "document",
    "Sec-Fetch-Mode": "navigate",
    "Sec-Fetch-Site": "none",
    "sec-ch-ua": '"Chromium";v="137", "Not/A)Brand";v="24"',
    "sec-ch-ua-mobile": "?0",
    "sec-ch-ua-platform": '"Linux"',
}

log = logging.getLogger("hako_fast")
_stop = False


class StopRequested(Exception):
    pass


def _http_date(value: str | None) -> datetime.datetime | None:
    if not value:
        return None
    try:
        parsed = parsedate_to_datetime(value)
    except (TypeError, ValueError, OverflowError):
        return None
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=datetime.timezone.utc)
    return parsed.astimezone(datetime.timezone.utc)


def parse_retry_after(value: str | None, *, response_date: str | None = None,
                      now: datetime.datetime | None = None) -> float | None:
    if value is None:
        return None
    stripped = value.strip()
    if stripped.isascii() and stripped.isdigit():
        try:
            return float(int(stripped))
        except (ValueError, OverflowError):
            return None
    target = _http_date(stripped)
    if target is None:
        return None
    base = _http_date(response_date)
    if base is None:
        base = now or datetime.datetime.now(datetime.timezone.utc)
    if base.tzinfo is None:
        base = base.replace(tzinfo=datetime.timezone.utc)
    return max(
        0.0,
        (target - base.astimezone(datetime.timezone.utc)).total_seconds(),
    )


class AdaptiveCooldown:
    def __init__(self, *, clock=time.monotonic, jitter=random.uniform,
                 stagger_seconds: float = RATE_LIMIT_STAGGER_SECONDS,
                 stop_requested=None):
        self._clock = clock
        self._jitter = jitter
        self._stagger_seconds = max(0.0, float(stagger_seconds))
        self._stop_requested = stop_requested or (lambda: _stop)
        self._condition = threading.Condition()
        self._deadline = 0.0
        self._next_release = 0.0
        self._waiters = deque()

    def defer(self, seconds: float) -> float:
        delay = max(0.0, float(seconds))
        jitter = max(0.0, self._jitter(
            0.0,
            RATE_LIMIT_JITTER_MAX_SECONDS,
        ))
        with self._condition:
            candidate = self._clock() + delay + jitter
            if candidate > self._deadline:
                self._deadline = candidate
                self._next_release = max(self._next_release, candidate)
                self._condition.notify_all()
            return self._deadline

    def reset(self) -> None:
        with self._condition:
            self._deadline = 0.0
            self._next_release = 0.0
            self._condition.notify_all()

    def wait(self) -> None:
        token = None
        try:
            with self._condition:
                while True:
                    if self._stop_requested():
                        raise StopRequested()
                    now = self._clock()
                    if token is None:
                        if now >= self._deadline and not self._waiters:
                            return
                        token = object()
                        self._waiters.append(token)
                    if now < self._deadline:
                        self._condition.wait(timeout=min(
                            self._deadline - now,
                            RATE_LIMIT_WAIT_SLICE_SECONDS,
                        ))
                        continue
                    if self._waiters[0] is not token:
                        self._condition.wait(
                            timeout=RATE_LIMIT_WAIT_SLICE_SECONDS
                        )
                        continue
                    remaining = max(
                        self._deadline,
                        self._next_release,
                    ) - now
                    if remaining <= 0:
                        self._waiters.popleft()
                        token = None
                        if self._waiters:
                            self._next_release = now + self._stagger_seconds
                        else:
                            self._next_release = 0.0
                        self._condition.notify_all()
                        return
                    self._condition.wait(timeout=min(
                        remaining,
                        RATE_LIMIT_WAIT_SLICE_SECONDS,
                    ))
        finally:
            if token is not None:
                with self._condition:
                    try:
                        self._waiters.remove(token)
                    except ValueError:
                        pass
                    if not self._waiters:
                        self._next_release = 0.0
                    self._condition.notify_all()


_adaptive_cooldown = AdaptiveCooldown()


class HostRotator:
    """Cycle Hako mirror hosts to multiply the Cloudflare Layer-B rate-limit
    budget. Each mirror has its own CF rate-limit bucket for the same egress
    IP (verified empirically 2026-08-03: 4 mirrors × ~15 reqs each before any
    429 when round-robined sequentially with 0.05s gap). The rotator also
    keeps a per-host cooldown deadline so a freshly throttled host is skipped
    until its Retry-After expires.

    Thread-safe: a single instance is shared across chapter-worker threads
    in a process. Hosts in cooldown are skipped during `pick()`.
    """

    def __init__(self, hosts=DOMAINS, *, clock=time.monotonic):
        self._hosts = tuple(h for h in hosts if h in HAKO_HOSTS)
        if not self._hosts:
            self._hosts = tuple(HAKO_HOSTS)
        self._clock = clock
        self._lock = threading.Lock()
        # deadline (monotonic) per host; 0 means available
        self._cooldown_until = {h: 0.0 for h in self._hosts}
        # counter for telemetry
        self.rotations = 0
        self.cooldown_deferrals = 0
        self.skipped_due_to_cooldown = 0

    @property
    def hosts(self) -> tuple:
        return self._hosts

    def cooldown_remaining(self, host: str) -> float:
        with self._lock:
            return max(0.0, self._cooldown_until.get(host, 0.0) - self._clock())

    def defer_host(self, host: str, seconds: float) -> float:
        """Mark *host* as cooling down for at least *seconds* from now."""
        delay = max(0.0, float(seconds))
        with self._lock:
            candidate = self._clock() + delay
            previous = self._cooldown_until.get(host, 0.0)
            if candidate > previous:
                self._cooldown_until[host] = candidate
                self.cooldown_deferrals += 1
            return self._cooldown_until[host] - self._clock()

    def pick(self, *, avoid: str | None = None) -> str | None:
        """Return a host whose cooldown has expired. Prefer hosts that are
        not in *avoid* (typically the host that just returned 429)."""
        with self._lock:
            now = self._clock()
            available = [
                h for h in self._hosts
                if self._cooldown_until.get(h, 0.0) <= now
                and h != avoid
            ]
            if not available:
                # Fall back to any non-avoid host even if cooling (let caller
                # decide to wait or fail); we want SOMETHING to come back.
                available = [h for h in self._hosts if h != avoid]
            if not available:
                return None
            chosen = random.choice(available)
            if avoid is not None and chosen != avoid:
                self.rotations += 1
            return chosen

    def note_skip(self) -> None:
        with self._lock:
            self.skipped_due_to_cooldown += 1


_host_rotator = HostRotator()


def rotate_host_in_url(url: str, new_host: str) -> str:
    """Return *url* with the scheme+host replaced by *new_host*."""
    parsed = urlsplit(url)
    return urlunsplit((
        parsed.scheme or DOMAIN_SCHEME,
        new_host,
        parsed.path or "/",
        parsed.query,
        parsed.fragment,
    ))


class SeriesSkipped(Exception):
    pass


def set_domain(host: str) -> None:
    global DOMAIN_HOST, DOMAIN, LOGIN_URL, SERIES_PREFIX
    DOMAIN_HOST = host
    DOMAIN = f"https://{host}"
    LOGIN_URL = f"{DOMAIN}/login"
    SERIES_PREFIX = f"{DOMAIN}/truyen/"


def validate_hako_html_url(url: str) -> str:
    """Return *url* only when it is an exact HTTPS Hako HTML origin."""
    try:
        parsed = urlsplit(url)
        port = parsed.port
    except (TypeError, ValueError) as exc:
        raise ValueError(f"Invalid Hako HTML URL: {url!r}") from exc
    host = (parsed.hostname or "").lower()
    if (
        parsed.scheme.lower() != "https"
        or host not in HAKO_HOSTS
        or parsed.username is not None
        or parsed.password is not None
        or port not in {None, 443}
    ):
        raise ValueError(f"Rejected non-Hako HTML URL: {url!r}")
    return url


def is_hako_url(url: str) -> bool:
    try:
        validate_hako_html_url(url)
    except ValueError:
        return False
    return True


def assert_login_origin(url: str) -> None:
    try:
        validate_hako_html_url(url)
    except ValueError as exc:
        raise RuntimeError(f"Login left trusted Hako origin: {url!r}") from exc


def _login_probe_authenticated(url: str) -> bool:
    try:
        assert_login_origin(url)
    except RuntimeError:
        return False
    parsed = urlsplit(url)
    return parsed.path == "/" and not parsed.query and not parsed.fragment


# function to gen random ip to bypass laravel ratelimit (X-Forwarded-For header)
def generate_public_xff() -> str:
    while True:
        candidate = ipaddress.IPv4Address(random.getrandbits(32))
        if candidate.is_global and not candidate.is_multicast:
            return str(candidate)


def setup_logging(log_file: Path, verbose: bool = False,
                  worker_index: int | None = None) -> None:
    log_file.parent.mkdir(parents=True, exist_ok=True)
    log.setLevel(logging.DEBUG)
    log.handlers.clear()
    base_fmt = "%(asctime)s %(levelname)s %(message)s"
    if worker_index is not None:
        base_fmt = f"%(asctime)s %(levelname)s [w{worker_index}] %(message)s"
    fmt = logging.Formatter(base_fmt)
    fh = RotatingFileHandler(log_file, maxBytes=10 * 1024 * 1024,
                             backupCount=5, encoding="utf-8")
    fh.setLevel(logging.INFO)
    fh.setFormatter(fmt)
    log.addHandler(fh)
    if worker_index is not None:
        wl = log_file.parent / f"hako_fast-worker-{worker_index}.log"
        wh = RotatingFileHandler(wl, maxBytes=10 * 1024 * 1024,
                                 backupCount=5, encoding="utf-8")
        wh.setLevel(logging.INFO)
        wh.setFormatter(fmt)
        log.addHandler(wh)
    sh = logging.StreamHandler(sys.stdout)
    sh.setFormatter(fmt)
    sh.setLevel(logging.INFO if verbose else logging.WARNING)
    log.addHandler(sh)


def _signal_handler(signum, frame) -> None:
    global _stop
    _stop = True
    log.warning("Received signal %s -- will stop after current unit.", signum)


def install_signal_handlers() -> None:
    signal.signal(signal.SIGINT, _signal_handler)
    signal.signal(signal.SIGTERM, _signal_handler)


def atomic_write_json(path: Path, data: dict) -> None:
    payload = (
        json.dumps(data, ensure_ascii=False, indent=2) + "\n"
    ).encode("utf-8")
    _atomic_write_bytes(path, payload)


def _atomic_write_bytes(path: Path, payload: bytes) -> None:
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.parent / (
        f".{path.name}.tmp.{os.getpid()}.{uuid.uuid4().hex}"
    )
    descriptor = None
    try:
        descriptor = os.open(
            tmp,
            os.O_WRONLY | os.O_CREAT | os.O_EXCL,
            0o600,
        )
        with os.fdopen(descriptor, "wb") as output:
            descriptor = None
            output.write(payload)
            output.flush()
            os.fsync(output.fileno())
        os.replace(tmp, path)
        _fsync_directory(path.parent)
    finally:
        if descriptor is not None:
            os.close(descriptor)
        try:
            tmp.unlink()
        except FileNotFoundError:
            pass


def atomic_write_text(path: Path, text: str) -> None:
    _atomic_write_bytes(Path(path), text.encode("utf-8"))


def now_iso() -> str:
    return datetime.datetime.now().isoformat(timespec="seconds")


# ---------------------------------------------------------------------------
# Slug / input resolution
# ---------------------------------------------------------------------------

def slugify(text: str) -> str:
    text = unicodedata.normalize("NFKD", text)
    text = text.encode("ascii", "ignore").decode("ascii")
    text = text.lower()
    text = re.sub(r"[^a-z0-9]+", "-", text)
    return text.strip("-")


def series_slug(url: str) -> str:
    return urlparse(url).path.strip("/").split("/")[-1]


def state_path_for(category=None) -> Path:
    if not category:
        return REPO_ROOT / "state.json"
    if isinstance(category, str):
        return REPO_ROOT / f"state-{category}.json"
    if len(category) == 1:
        return REPO_ROOT / f"state-{category[0]}.json"
    key = "+".join(sorted(category))
    return REPO_ROOT / f"state-{key}.json"


# ---------------------------------------------------------------------------
# Global catalog (cross-category skip + metadata dataset)
# ---------------------------------------------------------------------------

def catalog_path_for(path: Path | str | None = None) -> Path:
    if path:
        return Path(path).expanduser().resolve()
    return DEFAULT_CATALOG_PATH


@contextmanager
def _catalog_file_lock():
    """Exclusive lock for multi-worker catalog read-modify-write."""
    CATALOG_LOCK_PATH.parent.mkdir(parents=True, exist_ok=True)
    with open(CATALOG_LOCK_PATH, "a+", encoding="utf-8") as fh:
        try:
            import fcntl
            fcntl.flock(fh.fileno(), fcntl.LOCK_EX)
        except Exception:
            # Windows / restricted FS: best-effort, still atomic_write_json.
            pass
        try:
            yield
        finally:
            try:
                import fcntl
                fcntl.flock(fh.fileno(), fcntl.LOCK_UN)
            except Exception:
                pass


def _empty_catalog() -> dict:
    return {
        "version": 1,
        "updated_at": now_iso(),
        "series": {},
    }


def load_catalog(path: Path | None = None) -> dict:
    p = catalog_path_for(path)
    if not p.exists():
        return _empty_catalog()
    try:
        data = json.loads(p.read_text(encoding="utf-8"))
        if not isinstance(data, dict):
            return _empty_catalog()
        data.setdefault("version", 1)
        data.setdefault("series", {})
        if not isinstance(data["series"], dict):
            data["series"] = {}
        return data
    except Exception as e:
        log.warning("Could not load catalog %s: %s -- starting empty.", p, e)
        return _empty_catalog()


def save_catalog(catalog: dict, path: Path | None = None) -> None:
    p = catalog_path_for(path)
    catalog["updated_at"] = now_iso()
    catalog.setdefault("version", 1)
    atomic_write_json(p, catalog)


def catalog_entry_is_crawled(
        entry: dict | None, *, allowed_roots=None) -> bool:
    if not entry:
        return False
    slug = str(entry.get("slug") or "").strip()
    epub = str(entry.get("epub") or "").strip()
    if not slug or not epub:
        return False
    path = Path(epub)
    expected_name = f"{slug}.epub"
    if path.name != expected_name:
        return False
    roots = tuple(allowed_roots or (REPO_ROOT,))
    if path.is_absolute():
        candidates = [path.resolve()]
    else:
        if path.name != epub:
            return False
        candidates = [
            (Path(root) / expected_name).resolve()
            for root in roots
        ]
    return any(
        _path_is_within(candidate, roots)
        and validate_epub_artifact(candidate).valid
        for candidate in candidates
    )


def _path_is_within(path: Path, roots) -> bool:
    resolved = path.resolve()
    for root in roots:
        try:
            resolved.relative_to(Path(root).resolve())
        except ValueError:
            continue
        return True
    return False


def _catalog_epub_candidate(
        entry: dict | None, output_dir: Path, slug: str) -> Path | None:
    raw = str((entry or {}).get("epub") or "")
    if not raw:
        return None
    path = Path(raw)
    expected_name = f"{slug}.epub"
    if path.name != expected_name:
        return None
    allowed = (
        (Path(output_dir) / expected_name).resolve(),
        (REPO_ROOT / expected_name).resolve(),
    )
    if path.is_absolute():
        candidate = path.resolve()
        if candidate not in allowed:
            return None
    else:
        if raw != expected_name:
            return None
        candidate = allowed[0]
        if not candidate.is_file():
            candidate = allowed[1]
    return candidate


def _catalog_record_artifact_validation(
        slug: str,
        validation: "EpubValidationResult",
        *, catalog: dict | None = None,
        catalog_file: Path | None = None) -> None:
    fields = {"artifact_validation": validation.as_dict()}
    if not validation.valid:
        fields["crawl_status"] = "invalid"
        fields["last_error"] = validation.error
    if catalog is not None:
        entry = catalog.setdefault("series", {}).setdefault(slug, {})
        entry.update(fields)
        entry["updated_at"] = now_iso()
        return
    catalog_upsert(slug, fields, path=catalog_file)


def catalog_should_skip(slug: str, output_dir: Path,
                        catalog: dict | None = None,
                        catalog_file: Path | None = None,
                        force: bool = False) -> tuple[bool, str]:
    """Return (skip?, reason). Cross-category + epub-on-disk check."""
    if force:
        return False, ""
    # Fast path: epub already in output_dir
    epub_here = output_dir / f"{slug}.epub"
    if epub_here.is_file():
        validation = validate_epub_artifact(epub_here)
        if validation.valid:
            return True, f"validated epub exists: {epub_here.name}"
        _catalog_record_artifact_validation(
            slug,
            validation,
            catalog=catalog,
            catalog_file=catalog_file,
        )
        log.warning(
            "Artifact for %s is invalid and will be recrawled: %s",
            slug,
            validation.error,
        )
    cat = catalog if catalog is not None else load_catalog(catalog_file)
    entry = cat.get("series", {}).get(slug)
    candidate = _catalog_epub_candidate(entry, output_dir, slug)
    if candidate is not None:
        validation = validate_epub_artifact(candidate)
        if validation.valid:
            return True, f"validated catalog epub: {candidate.name}"
        _catalog_record_artifact_validation(
            slug,
            validation,
            catalog=catalog,
            catalog_file=catalog_file,
        )
        log.warning(
            "Catalog artifact for %s is invalid and will be recrawled: %s",
            slug,
            validation.error,
        )
    elif entry and entry.get("crawl_status") == "crawled":
        expected = output_dir / f"{slug}.epub"
        validation = validate_epub_artifact(expected)
        _catalog_record_artifact_validation(
            slug,
            validation,
            catalog=catalog,
            catalog_file=catalog_file,
        )
    return False, ""


def _merge_categories_seen(entry: dict, categories) -> list:
    seen = list(entry.get("categories_seen") or [])
    for c in (categories or []):
        c = str(c).strip().lower()
        if c and c not in seen:
            seen.append(c)
    return seen


def catalog_upsert(slug: str, fields: dict,
                   path: Path | None = None,
                   categories=None) -> dict:
    """Thread/process-safe upsert of one series entry. Returns the entry."""
    with _catalog_file_lock():
        cat = load_catalog(path)
        series = cat.setdefault("series", {})
        entry = dict(series.get(slug) or {})
        if not entry.get("first_seen_at"):
            entry["first_seen_at"] = now_iso()
        entry["slug"] = slug
        entry["updated_at"] = now_iso()
        # Merge categories_seen
        cats = list(fields.pop("categories_seen", None) or [])
        if categories:
            cats.extend(categories)
        entry["categories_seen"] = _merge_categories_seen(entry, cats)
        # Merge remaining fields (do not blank existing with empty strings)
        for k, v in fields.items():
            if v is None:
                continue
            if isinstance(v, str) and not v.strip() and entry.get(k):
                continue
            entry[k] = v
        series[slug] = entry
        save_catalog(cat, path)
        return entry


def catalog_mark_listed(slug: str, url: str, title: str = "",
                        categories=None, path: Path | None = None) -> dict:
    fields = {
        "url": url,
        "title": title or "",
        "crawl_status": "listed",
    }
    # Don't downgrade crawled -> listed
    with _catalog_file_lock():
        cat = load_catalog(path)
        prev = cat.get("series", {}).get(slug) or {}
        if catalog_entry_is_crawled(prev):
            # still record category sighting
            fields = {"url": url or prev.get("url", "")}
            if title:
                fields["title"] = title
            # keep crawl_status
        else:
            if prev.get("crawl_status") not in {"crawled", "failed"}:
                fields["crawl_status"] = "listed"
            else:
                fields.pop("crawl_status", None)
        # inline upsert without nested lock
        series = cat.setdefault("series", {})
        entry = dict(series.get(slug) or {})
        if not entry.get("first_seen_at"):
            entry["first_seen_at"] = now_iso()
        entry["slug"] = slug
        entry["updated_at"] = now_iso()
        entry["categories_seen"] = _merge_categories_seen(entry, categories)
        for k, v in fields.items():
            if v is None:
                continue
            if isinstance(v, str) and not v.strip() and entry.get(k):
                continue
            entry[k] = v
        if "crawl_status" not in entry:
            entry["crawl_status"] = "listed"
        series[slug] = entry
        save_catalog(cat, path)
        return entry


def catalog_mark_crawled(slug: str, meta, epub_name: str, series_url: str = "",
                         volumes: int = 0, chapters: int = 0,
                         categories=None, output_dir: Path | None = None,
                         path: Path | None = None) -> dict:
    epub_path = ""
    if epub_name:
        if output_dir is not None:
            epub_path = str((output_dir / epub_name).resolve())
        else:
            epub_path = epub_name
    validation = validate_epub_artifact(epub_path)
    if not validation.valid:
        raise RuntimeError(
            f"Cannot mark {slug} crawled: {validation.error}"
        )
    artifact = validation.as_dict()
    artifact["path"] = str(Path(epub_path).resolve())
    fields = {
        "url": series_url or "",
        "title": getattr(meta, "title", "") or "",
        "author": getattr(meta, "author", "") or "",
        "artist": getattr(meta, "artist", "") or "",
        "genres": getattr(meta, "genres", "") or "",
        "status": getattr(meta, "status", "") or "",
        "description": getattr(meta, "description", "") or "",
        "cover_url": getattr(meta, "cover_url", "") or "",
        "crawl_status": "crawled",
        "epub": epub_path,
        "volumes": int(volumes or 0),
        "chapters": int(chapters or 0),
        "crawled_at": now_iso(),
        "artifact": artifact,
        "artifact_validation": artifact,
    }
    return catalog_upsert(slug, fields, path=path, categories=categories)


def catalog_mark_meta_only(slug: str, meta, series_url: str = "",
                           volumes: int = 0, chapters: int = 0,
                           categories=None, path: Path | None = None,
                           crawl_status: str | None = None) -> dict:
    """Record detail-page metadata without requiring a successful epub."""
    fields = {
        "url": series_url or "",
        "title": getattr(meta, "title", "") or "",
        "author": getattr(meta, "author", "") or "",
        "artist": getattr(meta, "artist", "") or "",
        "genres": getattr(meta, "genres", "") or "",
        "status": getattr(meta, "status", "") or "",
        "description": getattr(meta, "description", "") or "",
        "cover_url": getattr(meta, "cover_url", "") or "",
        "volumes": int(volumes or 0),
        "chapters": int(chapters or 0),
    }
    if crawl_status:
        fields["crawl_status"] = crawl_status
    return catalog_upsert(slug, fields, path=path, categories=categories)


def catalog_mark_failed(slug: str, error: str, series_url: str = "",
                        categories=None, path: Path | None = None) -> dict:
    fields = {
        "url": series_url or "",
        "last_error": str(error)[:500],
        "failed_at": now_iso(),
    }
    # Don't overwrite crawled status with failed
    with _catalog_file_lock():
        cat = load_catalog(path)
        prev = cat.get("series", {}).get(slug) or {}
        if not catalog_entry_is_crawled(prev):
            fields["crawl_status"] = "failed"
        series = cat.setdefault("series", {})
        entry = dict(prev)
        if not entry.get("first_seen_at"):
            entry["first_seen_at"] = now_iso()
        entry["slug"] = slug
        entry["updated_at"] = now_iso()
        entry["categories_seen"] = _merge_categories_seen(entry, categories)
        for k, v in fields.items():
            entry[k] = v
        series[slug] = entry
        save_catalog(cat, path)
        return entry


def seed_catalog_from_disk(output_dir: Path | None = None,
                           path: Path | None = None) -> int:
    """Seed catalog from existing *.epub + state-*.json completed maps.

    Returns number of newly-marked crawled entries.
    """
    output_dir = (output_dir or Path.cwd()).resolve()
    added = 0
    with _catalog_file_lock():
        cat = load_catalog(path)
        series = cat.setdefault("series", {})

        def mark_crawled_slug(slug: str, epub_file: Path | None, source: str):
            nonlocal added
            if epub_file is None:
                return
            validation = validate_epub_artifact(epub_file)
            if not validation.valid:
                log.warning(
                    "Catalog seed ignored invalid EPUB %s: %s",
                    epub_file,
                    validation.error,
                )
                return
            entry = dict(series.get(slug) or {})
            if (
                catalog_entry_is_crawled(
                    entry,
                    allowed_roots=(output_dir, REPO_ROOT),
                )
                and entry.get("epub")
            ):
                return
            if not entry.get("first_seen_at"):
                entry["first_seen_at"] = now_iso()
            entry["slug"] = slug
            entry["crawl_status"] = "crawled"
            entry["updated_at"] = now_iso()
            if not entry.get("crawled_at"):
                entry["crawled_at"] = now_iso()
            entry["epub"] = str(epub_file.resolve())
            artifact = validation.as_dict()
            artifact["path"] = entry["epub"]
            entry["artifact"] = artifact
            entry["artifact_validation"] = artifact
            entry.setdefault("title", slugify_to_title(slug) if "slugify_to_title" in globals() else slug)
            entry.setdefault("source_seed", source)
            if slug not in series or series[slug].get("crawl_status") != "crawled":
                added += 1
            series[slug] = entry

        # 1) epubs in output_dir + REPO_ROOT
        for base in {output_dir, REPO_ROOT}:
            try:
                for epub in base.glob("*.epub"):
                    slug = epub.stem
                    if slug:
                        mark_crawled_slug(slug, epub, f"epub:{base}")
            except Exception:
                pass

        # 2) state-*.json completed maps
        for state_file in REPO_ROOT.glob("state*.json"):
            try:
                st = json.loads(state_file.read_text(encoding="utf-8"))
            except Exception:
                continue
            completed = st.get("completed") or {}
            cats = st.get("categories") or []
            for slug, epub_name in completed.items():
                if not slug:
                    continue
                epub_file = None
                if isinstance(epub_name, str) and epub_name:
                    candidate = output_dir / epub_name
                    if not candidate.is_file():
                        candidate = REPO_ROOT / epub_name
                    if candidate.is_file():
                        epub_file = candidate
                mark_crawled_slug(slug, epub_file, f"state:{state_file.name}")
                if cats and slug in series:
                    series[slug]["categories_seen"] = _merge_categories_seen(
                        series[slug], cats,
                    )

        # 3) chapters/ dirs with .progress.json
        if CHAPTERS_DIR.is_dir():
            for d in CHAPTERS_DIR.iterdir():
                if not d.is_dir():
                    continue
                slug = d.name
                prog = d / ".progress.json"
                if not prog.exists():
                    continue
                try:
                    pdata = json.loads(prog.read_text(encoding="utf-8"))
                except Exception:
                    pdata = {}
                entry = dict(series.get(slug) or {})
                if not entry.get("first_seen_at"):
                    entry["first_seen_at"] = now_iso()
                entry["slug"] = slug
                entry["updated_at"] = now_iso()
                if pdata.get("series_url"):
                    entry["url"] = pdata["series_url"]
                vols = pdata.get("volumes") or []
                if vols:
                    entry["volumes"] = len(vols)
                    entry["chapters"] = sum(len(v.get("chapters") or []) for v in vols)
                # If epub exists, mark crawled; else leave listed/partial
                epub_file = output_dir / f"{slug}.epub"
                if not epub_file.is_file():
                    epub_file = REPO_ROOT / f"{slug}.epub"
                validation = validate_epub_artifact(epub_file)
                if validation.valid:
                    entry["crawl_status"] = "crawled"
                    entry["epub"] = str(epub_file.resolve())
                    artifact = validation.as_dict()
                    artifact["path"] = entry["epub"]
                    entry["artifact"] = artifact
                    entry["artifact_validation"] = artifact
                    if not entry.get("crawled_at"):
                        entry["crawled_at"] = now_iso()
                else:
                    entry.setdefault("crawl_status", "partial")
                series[slug] = entry

        save_catalog(cat, path)
    if added:
        log.info("Catalog seed: marked %d series as crawled from disk.", added)
    else:
        log.info("Catalog seed: no new crawled entries (catalog has %d series).",
                 len(load_catalog(path).get("series", {})))
    return added


def catalog_record_listing_batch(items: list, category: str,
                                 path: Path | None = None) -> int:
    """Bulk-record listing page items into catalog (title/url only)."""
    if not items:
        return 0
    n = 0
    with _catalog_file_lock():
        cat = load_catalog(path)
        series = cat.setdefault("series", {})
        for item in items:
            url = item.get("url") or ""
            if not url:
                continue
            slug = series_slug(url)
            if not slug:
                continue
            entry = dict(series.get(slug) or {})
            if not entry.get("first_seen_at"):
                entry["first_seen_at"] = now_iso()
                n += 1
            entry["slug"] = slug
            entry["url"] = url
            title = item.get("title") or ""
            if title:
                entry["title"] = title
            entry["updated_at"] = now_iso()
            entry["categories_seen"] = _merge_categories_seen(entry, [category])
            if not catalog_entry_is_crawled(entry):
                entry.setdefault("crawl_status", "listed")
            series[slug] = entry
        save_catalog(cat, path)
    return n


def parse_categories(raw: str) -> list:
    cats = []
    seen = set()
    for part in raw.split(","):
        c = part.strip().lower()
        if c and c not in seen:
            seen.add(c)
            cats.append(c)
    return cats


def _normalize_tag(text: str) -> str:
    text = text.replace("\u0110", "D").replace("\u0111", "d")
    text = unicodedata.normalize("NFKD", text)
    text = text.encode("ascii", "ignore").decode("ascii")
    text = text.lower().strip()
    text = re.sub(r"[-_]+", " ", text)
    text = re.sub(r"\s+", " ", text)
    return text


def _genres_match_all(genres_str, categories) -> bool:
    if not categories:
        return True
    genres_norm = _normalize_tag(genres_str)
    for cat in categories:
        if _normalize_tag(cat) not in genres_norm:
            return False
    return True


def merge_series_urls(per_cat, intersect) -> list:
    if not per_cat:
        return []
    if len(per_cat) == 1:
        return list(next(iter(per_cat.values())))
    sorted_cats = sorted(per_cat.keys())
    lists = [per_cat[c] for c in sorted_cats]
    if intersect:
        url_sets = [{item["url"] for item in lst} for lst in lists]
        common = set.intersection(*url_sets) if url_sets else set()
        first = lists[0]
        return [item for item in first if item["url"] in common]
    seen = set()
    merged = []
    for lst in lists:
        for item in lst:
            if item["url"] not in seen:
                seen.add(item["url"])
                merged.append(item)
    return merged


def _create_state(categories, intersect) -> dict:
    cat_urls = {c: category_url(c) for c in categories}
    return {
        "categories": sorted(categories),
        "intersect": intersect,
        "category_urls": cat_urls,
        "series_urls_per_cat": {c: [] for c in categories},
        "listing_done_per_cat": {c: False for c in categories},
        "listing_last_page_per_cat": {c: 0 for c in categories},
        "listing_max_page_per_cat": {c: 0 for c in categories},
        "series_urls": [],
        "listing_done": False,
        "completed": {},
        "skipped": {},
        "failed": [],
        "started_at": now_iso(),
        "updated_at": now_iso(),
    }


def _state_matches_input(state, categories, intersect) -> bool:
    if state.get("categories") != sorted(categories):
        return False
    if state.get("intersect", False) != intersect:
        return False
    return True


def resolve_input(token: str) -> str:
    token = token.strip()
    if token.startswith("http://") or token.startswith("https://"):
        parsed = urlparse(token)
        parts = parsed.path.strip("/").split("/")
        if len(parts) >= 2 and parts[0] == "truyen":
            return f"{DOMAIN}/truyen/{parts[1]}"
        return f"{DOMAIN}{parsed.path}".rstrip("/")
    return f"{SERIES_PREFIX}{token}"


def read_input_file(path: Path) -> list:
    tokens = []
    for line in path.read_text(encoding="utf-8").splitlines():
        line = line.split("#", 1)[0].strip()
        if line:
            tokens.append(line)
    return tokens


def collect_series_urls(args) -> list:
    urls = []
    for token in args:
        p = Path(token)
        if token.lower().endswith(".txt") and p.is_file():
            urls.extend(resolve_input(t) for t in read_input_file(p))
        else:
            urls.append(resolve_input(token))
    seen = set()
    unique = []
    for u in urls:
        if u not in seen:
            seen.add(u)
            unique.append(u)
    return unique


# ---------------------------------------------------------------------------
# XOR-shuffle decode
# ---------------------------------------------------------------------------

def decode_xor_shuffle(html_text: str) -> str:
    match_c = re.search(r'data-c="([^"]*)"', html_text)
    match_k = re.search(r'data-k="([^"]*)"', html_text)
    if not match_c or not match_k:
        raise ValueError("Could not find data-c or data-k in HTML")
    data_c = match_c.group(1).replace("&quot;", '"')
    key = match_k.group(1)
    chunks = json.loads(data_c)
    chunks.sort(key=lambda x: int(x[:4]))
    result = []
    for chunk in chunks:
        raw = base64.b64decode(chunk[4:])
        decoded = bytes(raw[i] ^ ord(key[i % len(key)]) for i in range(len(raw)))
        result.append(decoded.decode("utf-8", errors="replace"))
    return "".join(result)


def decode_base64_reverse(html_text: str) -> str:
    match_c = re.search(r'data-c="([^"]*)"', html_text)
    if not match_c:
        raise ValueError("Could not find data-c")
    data_c = match_c.group(1).replace("&quot;", '"')
    chunks = json.loads(data_c)
    chunks.sort(key=lambda x: int(x[:4]))
    result = []
    for chunk in chunks:
        s = chunk[4:]
        reversed_s = s[::-1]
        raw = base64.b64decode(reversed_s)
        result.append(raw.decode("utf-8", errors="replace"))
    return "".join(result)


def decode_chapter_content(html_text: str) -> str:
    """Decode XOR-shuffle or base64_reverse protected content."""
    scheme_match = re.search(r'data-s="([^"]*)"', html_text)
    if not scheme_match:
        return ""
    scheme = scheme_match.group(1)
    if scheme == "xor_shuffle":
        return decode_xor_shuffle(html_text)
    elif scheme == "base64_reverse":
        return decode_base64_reverse(html_text)
    return ""


def wrap_decoded_html(decoded_content: str, chapter_title: str = "") -> str:
    """Wrap decoded content in a minimal HTML doc with chapter-content div."""
    title_escaped = html.escape(chapter_title) if chapter_title else "Chapter"
    return (
        f'<!DOCTYPE html><html><head><meta charset="utf-8">'
        f'<title>{title_escaped}</title></head><body>'
        f'<div id="chapter-content">{decoded_content}</div>'
        f'</body></html>'
    )


# ---------------------------------------------------------------------------
# HTTPX client / login / fetch
# ---------------------------------------------------------------------------

def create_session(proxy_url: str = "",
                   chapter_workers: int = DEFAULT_CHAPTER_WORKERS,
                   *, transport: httpx.BaseTransport | None = None
                   ) -> httpx.Client:
    pool_size = max(MIN_HTTP_CONNECTIONS, int(chapter_workers) + 2)
    return httpx.Client(
        headers=BROWSER_HEADERS,
        proxy=proxy_url or None,
        http1=True,
        http2=True,
        trust_env=True,
        follow_redirects=False,
        timeout=httpx.Timeout(HTTP_TIMEOUT_SECONDS),
        limits=httpx.Limits(
            max_connections=pool_size,
            max_keepalive_connections=pool_size,
            keepalive_expiry=HTTP_KEEPALIVE_SECONDS,
        ),
        transport=transport,
    )


def auto_login(session: httpx.Client, user: str = "", passwd: str = "",
               proxy_url: str = "", profile_dir: Path | None = None,
               headless: bool = True) -> bool:
    """Login to hako.vn using CloakBrowser, then transplant cookies into the
    HTTPX client for high-speed fetching.

    Why CloakBrowser for optional login?
    ------------------------------------------------
    hako.vn is behind Cloudflare bot detection. A plain HTTPX GET to `/login`
    gets served a Cloudflare challenge page (not the real login form), so the
    old CSRF-extraction approach always failed with "Could not find CSRF token".
    CloakBrowser is a stealth Playwright fork that solves the CF challenge
    transparently. We use it to:

      1. Navigate /login (CF challenge solved automatically).
      2. If already logged in via persistent profile cookie → done.
      3. Otherwise fill #name / #password, check "Ghi nhớ", submit.
      4. Verify redirect to / (session persisted via "remember me").

    After login, we extract all cookies from the browser context — critically
    `cf_clearance` (Cloudflare) + `hako_session` (auth) — and copy them into
    the HTTPX client. From that point on, browser-free crawl requests can
    reuse those cookies.

    The *profile_dir* persists cookies across runs so Cloudflare doesn't
    re-challenge every invocation (cf_clearance is valid for hours/days).

    Returns True if login succeeded (or was already authenticated). Returns
    False (with a warning) if credentials are missing, CloakBrowser is
    unavailable, or login fails — in which case fetching continues
    unauthenticated (chapter text is readable without auth, just with tighter
    rate limits).
    """
    if not _HAS_CLOAKBROWSER:
        log.warning(
            "CloakBrowser not installed — cannot login. "
            "Install with: uv pip install cloakbrowser. "
            "Continuing unauthenticated."
        )
        return False

    if not user:
        user = os.environ.get("HAKO_USER", "")
    if not passwd:
        passwd = os.environ.get("HAKO_PASS", "")
    if not user or not passwd:
        log.warning(
            "No credentials -- continuing unauthenticated. "
            "Chapter content is still readable, but rate limits are tighter."
        )
        return False

    if profile_dir is None:
        profile_dir = PROFILE_DIR
    profile_dir.mkdir(parents=True, exist_ok=True, mode=0o700)
    os.chmod(profile_dir, 0o700)

    launch_kwargs = {"user_data_dir": str(profile_dir), "headless": headless,
                     "humanize": True}
    proxy_arg = _proxy_to_browser_arg(proxy_url)
    if proxy_arg:
        launch_kwargs["proxy"] = proxy_arg

    browser = None
    page = None
    try:
        browser = launch_persistent_context(**launch_kwargs)
        page = browser.new_page()

        # Step 1: navigate to /login. CloakBrowser handles CF challenge.
        try:
            page.goto(LOGIN_URL, wait_until="domcontentloaded", timeout=60000)
            page.wait_for_timeout(2000)
            assert_login_origin(page.url)
        except Exception as e:
            log.warning("Login probe failed: %s — continuing unauthenticated.", e)
            return False

        # Step 2: if redirected to /, already logged in via profile cookie.
        if _login_probe_authenticated(page.url):
            log.info("Already logged in via profile cookie (rate limits relaxed).")
            _transplant_cookies(browser, session)
            return True

        # Step 3: fill login form + submit.
        try:
            assert_login_origin(page.url)
            page.fill("#name", user)
            assert_login_origin(page.url)
            page.fill("#password", passwd)
            assert_login_origin(page.url)
            page.check("#remember")
            assert_login_origin(page.url)
            page.click("form button[type=submit]")
            page.wait_for_timeout(5000)
            assert_login_origin(page.url)
            # Verify by re-navigating to /login.
            validate_hako_html_url(LOGIN_URL)
            page.goto(LOGIN_URL, wait_until="domcontentloaded", timeout=60000)
            page.wait_for_timeout(2000)
            assert_login_origin(page.url)
            if _login_probe_authenticated(page.url):
                masked_user = (
                    f"{user[:2]}***" if len(user) > 2 else "***"
                )
                log.info(
                    "Auto-login succeeded (user=%s, session persisted via "
                    "'Ghi nhớ').",
                    masked_user,
                )
                _transplant_cookies(browser, session)
                return True
            log.warning("Auto-login failed: still at /login. Continuing unauthenticated.")
            return False
        except Exception as e:
            log.warning("Auto-login error: %s — continuing unauthenticated.", e)
            return False
    finally:
        if page:
            try:
                page.close()
            except Exception:
                pass
        if browser:
            try:
                browser.close()
            except Exception:
                pass


def _transplant_cookies(browser_context, session: httpx.Client) -> None:
    """Copy only Hako auth cookies while preserving browser security scope.

    This is the bridge between the browser (which solved CF + logged in) and
    the HTTPX client (which does the browser-free bulk fetching). The two cookies
    that matter most:

      - cf_clearance  — Cloudflare bot-detection bypass token.
      - hako_session  — Laravel session cookie (authenticated user).

    Without cf_clearance, the HTTPX client gets 403/challenged on every request.
    Without hako_session, the session is unauthenticated (tighter rate limits).
    """
    session.cookies.clear()
    session.cookies.jar.set_policy(http.cookiejar.DefaultCookiePolicy(
        strict_ns_domain=(
            http.cookiejar.DefaultCookiePolicy.DomainStrictNonDomain
        ),
    ))
    transplanted = 0
    host_only_scopes = {}
    for cookie in browser_context.cookies():
        # Playwright cookies use 'name'/'value' keys; some versions return
        # dicts, others return Cookie objects. Handle both.
        def cookie_value(key, default=None):
            if isinstance(cookie, dict):
                return cookie.get(key, default)
            return getattr(cookie, key, default)

        name = cookie_value("name", "")
        value = cookie_value("value", "")
        raw_domain = str(cookie_value("domain", "") or "")
        path = str(cookie_value("path", "/") or "/")
        if not name or not value:
            continue
        if (
            name not in HAKO_COOKIE_NAMES
            and not name.startswith("remember_web_")
        ):
            continue
        domain = raw_domain.lstrip(".").lower()
        if domain not in HAKO_HOSTS and domain != "hako.vn":
            continue
        domain_cookie = raw_domain.startswith(".")
        expires_raw = cookie_value("expires")
        try:
            expires = int(expires_raw) if float(expires_raw) > 0 else None
        except (TypeError, ValueError, OverflowError):
            expires = None
        secure = bool(cookie_value("secure", False))
        rest = {}
        if cookie_value("httpOnly", False):
            rest["HttpOnly"] = None
        jar_cookie = http.cookiejar.Cookie(
            version=0,
            name=str(name),
            value=str(value),
            port=None,
            port_specified=False,
            domain=raw_domain.lower() if domain_cookie else domain,
            domain_specified=domain_cookie,
            domain_initial_dot=domain_cookie,
            path=path if path.startswith("/") else "/",
            path_specified=True,
            secure=secure,
            expires=expires,
            discard=expires is None,
            comment=None,
            comment_url=None,
            rest=rest,
            rfc2109=False,
        )
        session.cookies.jar.set_cookie(jar_cookie)
        if not domain_cookie:
            host_only_scopes[(str(name), str(value))] = domain
        transplanted += 1
    previous_scope_hook = getattr(
        session, "_hako_cookie_scope_hook", None,
    )
    if previous_scope_hook in session.event_hooks["request"]:
        session.event_hooks["request"].remove(previous_scope_hook)

    def enforce_host_only_scope(request: httpx.Request) -> None:
        raw_header = request.headers.get("Cookie", "")
        if not raw_header:
            return
        request_host = (request.url.host or "").lower()
        kept = []
        for raw_pair in raw_header.split(";"):
            pair = raw_pair.strip()
            name, separator, value = pair.partition("=")
            expected_host = host_only_scopes.get((name, value))
            if expected_host is not None and request_host != expected_host:
                continue
            if separator:
                kept.append(pair)
        if kept:
            request.headers["Cookie"] = "; ".join(kept)
        else:
            request.headers.pop("Cookie", None)

    session.event_hooks["request"].append(enforce_host_only_scope)
    session._hako_cookie_scope_hook = enforce_host_only_scope
    log.info(
        "Transplanted %d allowlisted Hako cookies into HTTPX client.",
        transplanted,
    )


def _request_page_once(
        session: httpx.Client, url: str,
        timeout: float = HTTP_TIMEOUT_SECONDS,
        host: str | None = None) -> httpx.Response:
    """Single GET with XFF + cooldown. If *host* is provided, the URL's host
    is rewritten to that mirror before the request (used by the host-rotator
    retry loop). Otherwise the URL's own host is used.
    """
    base_url = rotate_host_in_url(url, host) if host else url
    current_url = validate_hako_html_url(base_url)
    for redirect_count in range(MAX_HAKO_REDIRECTS + 1):
        validate_hako_html_url(current_url)
        request_headers = {}
        _adaptive_cooldown.wait()
        request_headers["X-Forwarded-For"] = generate_public_xff() # apply random XFF to avoid laravel rate limits . but not cf:((
        response = session.get(
            current_url,
            headers=request_headers,
            timeout=timeout,
            follow_redirects=False,
        )
        validate_hako_html_url(str(response.url))
        if response.status_code not in HAKO_REDIRECT_STATUSES:
            return response
        location = response.headers.get("Location")
        if not location:
            raise RuntimeError(f"Redirect without Location: {current_url}")
        if redirect_count >= MAX_HAKO_REDIRECTS:
            raise RuntimeError(f"Too many redirects: {url}")
        # Honour CF/Laravel redirect to the same host only — never cross to a
        # different mirror via Location (could leak session state).
        next_url = urljoin(current_url, location)
        next_parsed = urlsplit(next_url)
        if next_parsed.hostname and next_parsed.hostname.lower() != urlsplit(current_url).hostname.lower():
            raise RuntimeError(
                f"Refusing cross-host redirect: {current_url} -> {next_url}"
            )
        current_url = validate_hako_html_url(next_url)
    raise RuntimeError(f"Too many redirects: {url}")


def _request_with_host_rotation(
        session: httpx.Client, url: str,
        timeout: float = HTTP_TIMEOUT_SECONDS) -> httpx.Response:
    """GET *url*, retrying on a different Hako mirror if the chosen one
    returns 429 (Cloudflare Layer-B throttle). Each Hako mirror has its own
    CF rate-limit bucket for the same egress IP — measured 2026-08-03: ~15 OK
    per mirror before 429, ~60 OK when round-robined before any 429.

    Returns the first non-429 response. If every mirror is throttled,
    sleeps the longest Retry-After (with the global cooldown jitter applied)
    and retries once. Bounded by HOST_ROTATION_MAX_PER_REQUEST attempts.
    """
    initial_parsed = urlsplit(url)
    current_host = (initial_parsed.hostname or DOMAIN_HOST).lower()
    last_response = None
    last_429_delay = 0.0
    last_throttled_host: str | None = None

    for attempt in range(HOST_ROTATION_MAX_PER_REQUEST):
        if attempt > 0:
            # Pick a different mirror than the one that just 429'd.
            next_host = _host_rotator.pick(avoid=last_throttled_host)
            if next_host is None or next_host == current_host:
                # Only one host configured or all hosts are in cooldown.
                if last_429_delay > 0:
                    _adaptive_cooldown.defer(last_429_delay)
                break
            current_host = next_host
        try:
            response = _request_page_once(
                session, url, timeout=timeout, host=current_host,
            )
        except (StopRequested, ValueError):
            raise
        except RuntimeError:
            raise
        if response.status_code != 429:
            return response
        # 429 on this host — defer it and loop to next mirror.
        response_url = str(response.request.url)
        response_host = (urlsplit(response_url).hostname or "").lower()
        last_throttled_host = response_host or current_host
        delay = parse_retry_after(
            response.headers.get("Retry-After"),
            response_date=response.headers.get("Date"),
        )
        if delay is None:
            delay = RATE_LIMIT_FALLBACK_SECONDS
        delay += HOST_ROTATION_EXTRA_COOLDOWN_SEC
        _host_rotator.defer_host(last_throttled_host, delay)
        last_429_delay = max(last_429_delay, delay)
        last_response = response
        log.debug(
            "host-rotation: 429 on %s, deferred %.1fs, trying next mirror",
            last_throttled_host, delay,
        )

    # Exhausted attempts or only one host available — return the last 429
    # so the caller's 429 handling kicks in.
    if last_response is not None:
        _adaptive_cooldown.defer(last_429_delay)
        return last_response
    # No response at all — fall back to original behaviour.
    return _request_page_once(session, url, timeout=timeout)


def fetch_page(session: httpx.Client, url: str) -> str:
    last_error = None
    for attempt in range(1, RETRIES + 1):
        rate_limited = False
        try:
            if HOST_ROTATION_ENABLED:
                response = _request_with_host_rotation(session, url)
            else:
                response = _request_page_once(session, url)
            response_url = str(response.request.url)
            if response.status_code == 429 and is_hako_url(response_url):
                delay = parse_retry_after(
                    response.headers.get("Retry-After"),
                    response_date=response.headers.get("Date"),
                )
                if delay is None:
                    delay = RATE_LIMIT_FALLBACK_SECONDS
                _adaptive_cooldown.defer(delay)
                rate_limited = True
                raise RuntimeError(
                    f"HTTP 429 rate limited; retry after {delay:.3f}s"
                )
            response.raise_for_status()
            text = response.text
            if len(text) < MIN_HTML_LEN:
                raise RuntimeError(f"Page too short (len={len(text)})")
            if "just a moment" in text.lower():
                try:
                    subprocess.run(["notify-send", "Dậy đi ông cháu! Cloudflare challenge detected"], check=False)
                except Exception as e:
                    # do nothing
                    log.warning("Failed to send notification: %s", e)
                raise RuntimeError("Cloudflare challenge detected")
            return text
        except StopRequested:
            raise
        except ValueError:
            raise
        except Exception as exc:
            last_error = exc
            log.warning("  [attempt %d/%d] failed: %s", attempt, RETRIES, exc)
            if attempt < RETRIES and not rate_limited:
                time.sleep(random.uniform(2.0, 5.0) * attempt)
    raise last_error or RuntimeError(f"Failed to fetch {url}")


def fetch_chapter(session: httpx.Client, url: str) -> str:
    """Fetch chapter page and decode XOR-protected content.
    Returns HTML with plain content in #chapter-content div.
    """
    raw = fetch_page(session, url)
    title_match = re.search(r"<title>([^<]+)</title>", raw, re.IGNORECASE)
    chapter_title = title_match.group(1).strip() if title_match else ""

    if "chapter-c-protected" in raw:
        decoded = decode_chapter_content(raw)
        if decoded:
            return wrap_decoded_html(decoded, chapter_title)
    return raw


# ---------------------------------------------------------------------------
# Credentials / proxies parsing + pre-flight
# ---------------------------------------------------------------------------

def parse_cred_file(path: Path) -> dict:
    data = json.loads(path.read_text(encoding="utf-8"))
    if not isinstance(data, dict):
        raise ValueError(f"{path}: expected JSON object {{email: password}}")
    creds = {str(k): str(v) for k, v in data.items() if k and v}
    if not creds:
        raise ValueError(f"{path}: no email/password pairs found")
    return creds


def normalize_proxy(raw: str) -> str:
    raw = raw.strip()
    if not raw:
        return ""
    if "://" not in raw:
        raw = f"http://{raw}"
    return raw


def parse_proxies_file(path: Path) -> list:
    proxies = []
    for line in path.read_text(encoding="utf-8").splitlines():
        line = line.split("#", 1)[0].strip()
        if line:
            p = normalize_proxy(line)
            if p:
                proxies.append(p)
    if not proxies:
        raise ValueError(f"{path}: no proxies found")
    return proxies


def _mask_ckey_key(key: str) -> str:
    key = (key or "").strip()
    if len(key) <= 8:
        return "***"
    return f"{key[:4]}…{key[-4:]}"


def parse_ckey_keys_arg(raw: str) -> list:
    """Parse comma-separated ckey proxy keys (dedupe, preserve order)."""
    keys = []
    seen = set()
    for part in (raw or "").split(","):
        k = part.strip()
        if k and k not in seen:
            seen.add(k)
            keys.append(k)
    return keys


def parse_ckey_keys_file(path: Path) -> list:
    """Parse a text file of ckey keys (one per line, # comments OK)."""
    keys = []
    seen = set()
    for line in path.read_text(encoding="utf-8").splitlines():
        line = line.split("#", 1)[0].strip()
        if line and line not in seen:
            seen.add(line)
            keys.append(line)
    if not keys:
        raise ValueError(f"{path}: no ckey keys found")
    return keys


def resolve_ckey_keys(args) -> list:
    """Resolve ckey keys: --ckey-keys > --ckey-keys-file > CKEY_PROXY_KEYS env."""
    raw_arg = getattr(args, "ckey_keys", None) or ""
    if raw_arg:
        keys = parse_ckey_keys_arg(raw_arg)
        if not keys:
            raise ValueError("--ckey-keys produced no valid keys")
        return keys
    keys_file = getattr(args, "ckey_keys_file", None)
    if keys_file:
        return parse_ckey_keys_file(Path(keys_file).expanduser())
    env_raw = os.environ.get("CKEY_PROXY_KEYS", "")
    if env_raw.strip():
        return parse_ckey_keys_arg(env_raw)
    return []


def normalize_ckey_proxy_string(raw: str) -> str:
    """Normalize ckey proxyhttp body to `http://[user:pass@]host:port`.

    Accepts:
      - ``ip:port:user:pass``
      - ``ip:port::``          (ckey residential: empty auth)
      - ``ip:port``
      - full URL already containing ``://``
    """
    raw = (raw or "").strip()
    if not raw:
        raise ValueError("empty ckey proxy string")
    if "://" in raw:
        return normalize_proxy(raw)
    parts = raw.split(":")
    if len(parts) == 4:
        ip, port, user, passwd = parts
        if not ip or not port:
            raise ValueError(f"invalid ckey proxy string: {raw}")
        # Empty user/pass is normal for ckey residential pool.
        if user or passwd:
            return f"http://{user}:{passwd}@{ip}:{port}"
        return f"http://{ip}:{port}"
    if len(parts) == 2:
        ip, port = parts
        if not ip or not port:
            raise ValueError(f"invalid ckey proxy string: {raw}")
        return f"http://{ip}:{port}"
    raise ValueError(f"invalid ckey proxy string: {raw}")


def _parse_ckey_seconds(message: str, pattern: re.Pattern) -> int | None:
    if not message:
        return None
    m = pattern.search(str(message))
    if not m:
        return None
    try:
        return max(0, int(m.group(1)))
    except (TypeError, ValueError):
        return None


def fetch_ckey_proxy_info(keyproxy: str, nhamang: str = "random",
                          tinhthanh: int = 0, timeout: int = 20) -> dict:
    """Call ckey API; return dict with proxy_url + optional die_after_sec.

    Handles status 101 (must wait before rotate) by sleeping and retrying.
    Follows 302 redirect ckey.vn → proxyxoay.shop automatically.
    """
    if not keyproxy:
        raise ValueError("keyproxy is required")
    last_err = None
    for attempt in range(1, CKEY_FETCH_RETRIES + 1):
        try:
            response = httpx.get(
                CKEY_API_URL,
                params={
                    "keyproxy": keyproxy,
                    "nhamang": nhamang or "random",
                    "tinhthanh": int(tinhthanh or 0),
                },
                timeout=timeout,
                headers={"User-Agent": BROWSER_HEADERS["User-Agent"]},
                follow_redirects=True,
            )
            response.raise_for_status()
            data = response.json()
        except Exception as e:
            last_err = e
            log.warning("ckey API request attempt %d/%d failed key=%s: %s",
                        attempt, CKEY_FETCH_RETRIES, _mask_ckey_key(keyproxy), e)
            time.sleep(min(2 * attempt, 8))
            continue

        status = data.get("status")
        message = str(data.get("message") or "")
        if status == CKEY_WAIT_STATUS:
            wait_s = _parse_ckey_seconds(message, CKEY_WAIT_RE)
            if wait_s is None:
                wait_s = CKEY_MIN_IP_TTL_SEC
            wait_s = min(max(wait_s + 1, 1), CKEY_WAIT_MAX_SEC)
            log.info("ckey status=101 key=%s — wait %ds before rotate (%s)",
                     _mask_ckey_key(keyproxy), wait_s, message)
            time.sleep(wait_s)
            continue
        if status != CKEY_OK_STATUS:
            raise RuntimeError(
                f"ckey API status={status} key={_mask_ckey_key(keyproxy)} body={data}"
            )
        proxyhttp = data.get("proxyhttp") or ""
        if not proxyhttp:
            raise RuntimeError(
                f"ckey API missing proxyhttp key={_mask_ckey_key(keyproxy)} body={data}"
            )
        proxy_url = normalize_ckey_proxy_string(proxyhttp)
        die_after = _parse_ckey_seconds(message, CKEY_DIE_AFTER_RE)
        return {
            "proxy_url": proxy_url,
            "die_after_sec": die_after,
            "message": message,
            "raw": data,
        }

    raise RuntimeError(
        f"ckey API failed for key={_mask_ckey_key(keyproxy)} after "
        f"{CKEY_FETCH_RETRIES} attempts: {last_err}"
    )


def fetch_ckey_proxy(keyproxy: str, nhamang: str = "random",
                     tinhthanh: int = 0, timeout: int = 20) -> str:
    """Call ckey /api/getproxyxoay and return a normalized HTTP proxy URL."""
    return fetch_ckey_proxy_info(
        keyproxy, nhamang=nhamang, tinhthanh=tinhthanh, timeout=timeout,
    )["proxy_url"]


class CkeyProxyLease:
    """Lease one ckey key: soft-refresh between series, force on CF/proxy fail.

    Does NOT burst-rotate mid-batch. Caller re-logins after force refresh.
    """

    def __init__(self, key: str, nhamang: str = "random", tinhthanh: int = 0,
                 soft_ttl: int = CKEY_SOFT_TTL_SEC):
        self.key = key
        self.nhamang = nhamang or "random"
        self.tinhthanh = int(tinhthanh or 0)
        self.soft_ttl = max(CKEY_MIN_IP_TTL_SEC, int(soft_ttl))
        self._base_soft_ttl = self.soft_ttl
        self._proxy_url = ""
        self._leased_at = 0.0
        self._die_after_sec = None

    @property
    def proxy_url(self) -> str:
        return self._proxy_url

    @property
    def age_sec(self) -> float:
        if not self._leased_at:
            return float("inf")
        return time.monotonic() - self._leased_at

    def needs_refresh(self) -> bool:
        if not self._proxy_url:
            return True
        return self.age_sec >= self.soft_ttl

    def ensure(self, force: bool = False) -> str:
        if not force and not self.needs_refresh():
            return self._proxy_url
        prev_age = self.age_sec if self._proxy_url else 0.0
        info = fetch_ckey_proxy_info(self.key, self.nhamang, self.tinhthanh)
        url = info["proxy_url"]
        prev = self._proxy_url
        self._proxy_url = url
        self._leased_at = time.monotonic()
        self._die_after_sec = info.get("die_after_sec")
        # Cap soft TTL so we refresh before the provider kills the IP.
        if self._die_after_sec is not None and self._die_after_sec > 0:
            # Refresh a bit early (60s) but never below provider min hold.
            self.soft_ttl = max(
                CKEY_MIN_IP_TTL_SEC,
                min(self._base_soft_ttl, max(self._die_after_sec - 60, CKEY_MIN_IP_TTL_SEC)),
            )
        else:
            self.soft_ttl = self._base_soft_ttl
        host = urlparse(url).hostname or "?"
        port = urlparse(url).port or "?"
        extra = ""
        if self._die_after_sec is not None:
            extra = f", die_after={self._die_after_sec}s, soft_ttl={self.soft_ttl}s"
        if force or not prev:
            log.info("ckey: leased proxy for key=%s → %s:%s (age reset%s)",
                     _mask_ckey_key(self.key), host, port, extra)
        else:
            log.info("ckey: soft-refresh key=%s → %s:%s (age was %.0fs%s)",
                     _mask_ckey_key(self.key), host, port, prev_age, extra)
        return self._proxy_url


def is_proxy_or_cf_error(exc: BaseException) -> bool:
    """True if error likely means CF challenge / dead proxy / transport fail."""
    if isinstance(exc, httpx.TransportError):
        request = getattr(exc, "request", None)
        return request is None or is_hako_url(str(request.url))
    if isinstance(exc, httpx.HTTPStatusError):
        if not is_hako_url(str(exc.request.url)):
            return False
        status = exc.response.status_code
        if status in {403, 407, 429} or 500 <= status <= 599:
            return True
    msg = str(exc).lower()
    needles = (
        "cloudflare",
        "just a moment",
        "cf_clearance",
        "proxy",
        "tunnel",
        "connection",
        "timed out",
        "timeout",
        "max retries",
        "remote end closed",
        "ssl",
        "403",
        "429",
        "502",
        "503",
        "504",
        "page too short",
    )
    return any(needle in msg for needle in needles)


def rebuild_session(proxy_url: str = "", cred=None, profile_dir: Path | None = None,
                    headless: bool = True,
                    lease: "CkeyProxyLease | None" = None,
                    force_lease: bool = False,
                    previous_session: httpx.Client | None = None,
                    chapter_workers: int = DEFAULT_CHAPTER_WORKERS
                    ) -> tuple[httpx.Client, str]:
    """Create and authenticate a fresh HTTPX client for the current proxy.

    Returns (session, proxy_url).
    """
    lease_state = None
    if lease is not None:
        lease_state = (
            lease._proxy_url,
            lease._leased_at,
            lease._die_after_sec,
            lease.soft_ttl,
        )
    new_session = None
    try:
        if lease is not None:
            proxy_url = lease.ensure(force=force_lease)
        new_session = create_session(
            proxy_url or "",
            chapter_workers=chapter_workers,
        )
        user = passwd = ""
        if cred:
            user, passwd = cred[0], cred[1]
        auto_login(
            new_session,
            user=user,
            passwd=passwd,
            proxy_url=proxy_url or "",
            profile_dir=profile_dir,
            headless=headless,
        )
        _adaptive_cooldown.reset()
    except Exception:
        if lease is not None and lease_state is not None:
            (
                lease._proxy_url,
                lease._leased_at,
                lease._die_after_sec,
                lease.soft_ttl,
            ) = lease_state
        if new_session is not None:
            try:
                new_session.close()
            except Exception as close_exc:
                log.warning(
                    "Failed to close unusable HTTPX client: %s", close_exc,
                )
        raise
    if previous_session is not None and previous_session is not new_session:
        try:
            previous_session.close()
        except Exception as exc:
            log.warning("Failed to close superseded HTTPX client: %s", exc)
    return new_session, proxy_url or ""


def _proxy_to_browser_arg(proxy_url: str) -> dict | None:
    """Convert a normalized `proto://[user:pass@]host:port` URL into the dict
    cloakbrowser/Playwright expects: {'server': 'proto://host:port',
    'username': ..., 'password': ...}.
    """
    if not proxy_url:
        return None
    parsed = urlparse(proxy_url)
    server = f"{parsed.scheme}://{parsed.hostname}"
    if parsed.port:
        server += f":{parsed.port}"
    arg = {"server": server}
    if parsed.username:
        arg["username"] = parsed.username
    if parsed.password:
        arg["password"] = parsed.password
    return arg


def resolve_headless(arg_headless: bool | None) -> bool:
    """Resolve headless mode: CLI flag > HAKO_HEADLESS env > default (True)."""
    if arg_headless is not None:
        return arg_headless
    return os.environ.get("HAKO_HEADLESS", "1") != "0"


def profile_dir_for(worker_index: int) -> Path:
    """Per-worker persistent cloakbrowser profile dir.

    Worker 0 reuses `.hako_profile/` so existing cf_clearance/session is
    preserved; workers >=1 get `.hako_profile_<i>/`.
    """
    if worker_index == 0:
        return PROFILE_DIR
    return REPO_ROOT / f".hako_profile_{worker_index}"


def test_proxy(proxy_url: str, timeout: int = 15) -> bool:
    try:
        with create_session(proxy_url, chapter_workers=1) as session:
            response = _request_page_once(
                session, f"{DOMAIN}/api/health", timeout=timeout,
            )
            return response.status_code == 200
    except Exception as exc:
        log.warning("Proxy test FAILED for %s: %s", proxy_url, exc)
        return False


def test_credentials(email: str, passwd: str, proxy_url: str = "",
                     headless: bool = True) -> bool:
    """Pre-flight credential test: launch a throwaway cloakbrowser context,
    attempt login, return True/False. Uses a temp profile so it doesn't
    pollute the main profile dirs.
    """
    try:
        with tempfile.TemporaryDirectory(prefix="hako_credtest_") as tmpdir:
            with create_session(
                proxy_url, chapter_workers=1,
            ) as session:
                return auto_login(
                    session,
                    email,
                    passwd,
                    proxy_url=proxy_url,
                    profile_dir=Path(tmpdir),
                    headless=headless,
                )
    except Exception as exc:
        log.warning("Credential test FAILED for %s: %s", email, exc)
        return False


def run_preflight(creds, proxies, skip, headless: bool = True,
                  ckey_keys=None, nhamang: str = "random",
                  tinhthanh: int = 0):
    """Pre-flight creds + static proxies and/or ckey keys.

    Returns (good_creds, good_proxies, good_ckey_keys).
    """
    ckey_keys = list(ckey_keys or [])
    if skip:
        log.warning("--skip-preflight: skipping tests.")
        return creds, proxies, ckey_keys
    good_creds = {}
    if creds:
        log.info("Pre-flight: testing %d credential(s)...", len(creds))
        for email, passwd in creds.items():
            ok = test_credentials(email, passwd, headless=headless)
            log.info("  cred %s: %s", email, "OK" if ok else "FAIL -- dropped")
            if ok:
                good_creds[email] = passwd
    good_proxies = []
    if proxies:
        log.info("Pre-flight: testing %d proxy/proxies...", len(proxies))
        for p in proxies:
            ok = test_proxy(p)
            log.info("  proxy %s: %s", p, "OK" if ok else "FAIL -- dropped")
            if ok:
                good_proxies.append(p)
    good_ckey = []
    if ckey_keys:
        log.info("Pre-flight: testing %d ckey key(s) (nhamang=%s, tinhthanh=%s)...",
                 len(ckey_keys), nhamang, tinhthanh)
        for key in ckey_keys:
            try:
                url = fetch_ckey_proxy(key, nhamang=nhamang, tinhthanh=tinhthanh)
                ok = test_proxy(url)
                log.info("  ckey %s → %s: %s",
                         _mask_ckey_key(key),
                         urlparse(url).hostname or "?",
                         "OK" if ok else "FAIL -- dropped")
                if ok:
                    good_ckey.append(key)
            except Exception as e:
                log.warning("  ckey %s: FAIL -- %s", _mask_ckey_key(key), e)
    if creds and not good_creds:
        raise RuntimeError("All credentials failed pre-flight.")
    if proxies and not good_proxies:
        raise RuntimeError("All proxies failed pre-flight.")
    if ckey_keys and not good_ckey:
        raise RuntimeError("All ckey keys failed pre-flight.")
    return good_creds, good_proxies, good_ckey


def assign_worker_resources(workers, creds, proxies=None, ckey_keys=None):
    """Assign cred + static proxy XOR ckey key per worker (random shuffle)."""
    proxies = list(proxies or [])
    ckey_keys = list(ckey_keys or [])
    cred_pairs = list(creds.items())
    random.shuffle(cred_pairs)
    random.shuffle(proxies)
    random.shuffle(ckey_keys)
    assignments = []
    for i in range(workers):
        cred = cred_pairs[i % len(cred_pairs)] if cred_pairs else None
        if ckey_keys:
            proxy = None
            ckey_key = ckey_keys[i % len(ckey_keys)]
        else:
            proxy = proxies[i % len(proxies)] if proxies else None
            ckey_key = None
        assignments.append({"cred": cred, "proxy": proxy, "ckey_key": ckey_key})
    if workers > len(cred_pairs) and cred_pairs:
        log.warning("%d workers but only %d credentials.", workers, len(cred_pairs))
    if ckey_keys and workers > len(ckey_keys):
        log.warning("%d workers but only %d ckey keys.", workers, len(ckey_keys))
    elif proxies and workers > len(proxies):
        log.warning("%d workers but only %d proxies.", workers, len(proxies))
    return assignments


# ---------------------------------------------------------------------------
# Listing / detail / volume parsing (regex-based, no pyquery)
# ---------------------------------------------------------------------------

def category_url(name: str) -> str:
    return f"{DOMAIN}/the-loai/{name}?{CATEGORY_FILTERS}"


def listing_page_url(base: str, n: int) -> str:
    if n == 1:
        return base
    sep = "&" if "?" in base else "?"
    return f"{base}{sep}page={n}"


class _SimpleHTMLParser(HTMLParser):
    """Minimal HTML parser to extract elements by class/tag for listing/detail."""
    def __init__(self):
        super().__init__(convert_charrefs=True)
        self.elements = []
        self._stack = []

    def handle_starttag(self, tag, attrs):
        attr_dict = {k.lower(): v for k, v in attrs if v is not None}
        classes = attr_dict.get("class", "")
        self._stack.append({
            "tag": tag, "attrs": attr_dict, "classes": classes.split(),
            "text_parts": [], "children": [],
        })

    def handle_endtag(self, tag):
        if self._stack and self._stack[-1]["tag"] == tag:
            el = self._stack.pop()
            el["text"] = "".join(el["text_parts"])
            if self._stack:
                self._stack[-1]["children"].append(el)
                self._stack[-1]["text_parts"].append(el["text"])
            else:
                self.elements.append(el)

    def handle_data(self, data):
        if self._stack:
            self._stack[-1]["text_parts"].append(data)


def _parse_html(html_text: str) -> list:
    parser = _SimpleHTMLParser()
    parser.feed(html_text)
    return parser.elements


def _find_by_class(elements, tag=None, cls=None):
    result = []
    for el in elements:
        if tag and el["tag"] != tag:
            continue
        if cls and cls not in el.get("classes", []):
            continue
        result.append(el)
    return result


def _find_all_recursive(elements, tag=None, cls=None, id_val=None):
    result = []
    for el in elements:
        match = True
        if tag and el["tag"] != tag:
            match = False
        if cls and cls not in el.get("classes", []):
            match = False
        if id_val and el.get("attrs", {}).get("id") != id_val:
            match = False
        if match:
            result.append(el)
        result.extend(_find_all_recursive(el.get("children", []), tag, cls, id_val))
    return result


def _get_text(el) -> str:
    return el.get("text", "").strip()


def _get_attr(el, name: str) -> str:
    return el.get("attrs", {}).get(name, "")


def parse_listing(page_html: str) -> list:
    """Parse danh-sach page for series links.
    Targets .series-title anchors specifically to avoid matching chapter links.
    """
    items = []
    seen = set()
    # Match anchors inside series-title elements: class="series-title" ... <a href title>
    for m in re.finditer(
        r'class="[^"]*series-title[^"]*"[^>]*>\s*'
        r'<a[^>]*href="((?:https?://[^/]+)?/truyen/(\d+)-[^"]+)"[^>]*'
        r'(?:title="([^"]*)")?[^>]*>(.*?)</a>',
        page_html, re.DOTALL
    ):
        href = m.group(1)
        title = (m.group(3) or re.sub(r"<[^>]+>", "", m.group(4)).strip() or "")
        url = urljoin(DOMAIN, href)
        parsed = urlparse(url)
        parts = parsed.path.strip("/").split("/")
        if len(parts) >= 2 and parts[0] == "truyen":
            url = f"{DOMAIN}/truyen/{parts[1]}"
        if url not in seen:
            seen.add(url)
            items.append({"title": title, "url": url})
    return items


def find_last_page(page_html: str) -> int:
    max_page = 1
    # 2026-09-11: hako pagination now emits HTML-escaped absolute URLs
    # ("...&amp;page=N"), so [?&]page= no longer matches (;page= instead).
    # Unescape once, then match both raw and escaped forms.
    from html import unescape as _unesc
    page_html = _unesc(page_html)
    for m in re.finditer(r"[?&]page=(\d+)", page_html):
        max_page = max(max_page, int(m.group(1)))
    return max_page


def parse_detail(page_html: str) -> dict:
    """Parse series detail page for metadata."""
    # Title - strip HTML tags
    title_m = re.search(r'class="series-name"[^>]*>(.*?)</', page_html, re.DOTALL)
    title = title_m.group(1).strip() if title_m else ""
    title = re.sub(r"<[^>]+>", "", title).strip()
    if not title:
        title_m2 = re.search(r"<title>([^<]+)</title>", page_html)
        if title_m2:
            parts = [p.strip() for p in title_m2.group(1).split(" - ")]
            title = parts[0] if parts else ""

    # Cover
    cover = ""
    cover_m = re.search(r'class="[^"]*series-cover[^"]*"[^>]*>'
                        r'.*?url\([\'"]?([^\'")]+)', page_html, re.DOTALL)
    if cover_m:
        cover = cover_m.group(1)
    if not cover:
        cover_m2 = re.search(r'data-bg="(https?://[^"]+covers/[^"]+)"', page_html)
        if cover_m2:
            cover = cover_m2.group(1)
    if not cover:
        og_m = re.search(r'<meta property="og:image" content="([^"]+)"', page_html)
        if og_m:
            cover = og_m.group(1)

    # Description
    desc_m = re.search(r'class="summary-content"[^>]*>(.*?)</div>', page_html, re.DOTALL)
    description = ""
    if desc_m:
        description = re.sub(r"<[^>]+>", "", desc_m.group(1)).strip()

    # Genres -- class="series-gerne-item" is on the <a> itself:
    #   <a class="series-gerne-item" href="...">Text</a>
    genres = []
    for m in re.finditer(
        r'<a[^>]*class="series-gerne-item"[^>]*>(.*?)</a>', page_html, re.DOTALL
    ):
        text = re.sub(r"<[^>]+>", "", m.group(1)).strip()
        if text and "..." not in text:
            genres.append(text)

    # Author, artist, status -- structure:
    #   <span class="info-name">Tác giả:</span>
    #   <span class="info-value ..."><a href=...>Name</a></span>
    # Value span may carry a trailing space in class and contains an <a>.
    author = artist = status = ""
    for m in re.finditer(
        r'class="info-name"[^>]*>(.*?)</.*?class="info-value\s*"[^>]*>(.*?)</span>',
        page_html, re.DOTALL,
    ):
        label = _normalize_tag(re.sub(r"<[^>]+>", "", m.group(1)).strip())
        label = re.sub(r"[^a-z0-9 ]", "", label)
        value = re.sub(r"<[^>]+>", "", m.group(2)).strip()
        if "tac gia" in label:
            author = value
        elif "hoa si" in label or "minh hoa" in label or "artist" in label:
            artist = value
        elif "tinh trang" in label:
            status = value

    # Fallback: try normalized label matching
    if not author:
        for m in re.finditer(r'class="info-name"[^>]*>(.*?)</', page_html):
            label = _normalize_tag(re.sub(r"<[^>]+>", "", m.group(1)).strip())
            if "tacgia" in label:
                # Find next info-value
                pos = m.end()
                val_m = re.search(r'class="info-value"[^>]*>(.*?)</', page_html[pos:], re.DOTALL)
                if val_m:
                    author = re.sub(r"<[^>]+>", "", val_m.group(1)).strip()
                    break

    if not artist:
        for m in re.finditer(r'class="info-name"[^>]*>(.*?)</', page_html):
            label = _normalize_tag(re.sub(r"<[^>]+>", "", m.group(1)).strip())
            if "hoasi" in label or "minhhoa" in label:
                pos = m.end()
                val_m = re.search(r'class="info-value"[^>]*>(.*?)</', page_html[pos:], re.DOTALL)
                if val_m:
                    artist = re.sub(r"<[^>]+>", "", val_m.group(1)).strip()
                    break

    if not status:
        for m in re.finditer(r'class="info-name"[^>]*>(.*?)</', page_html):
            label = _normalize_tag(re.sub(r"<[^>]+>", "", m.group(1)).strip())
            if "tinhtrang" in label:
                pos = m.end()
                val_m = re.search(r'class="info-value"[^>]*>(.*?)</', page_html[pos:], re.DOTALL)
                if val_m:
                    status = re.sub(r"<[^>]+>", "", val_m.group(1)).strip()
                    break

    return {
        "title": title,
        "author": author or "Kh\u00f4ng r\u00f5",
        "artist": artist or "Kh\u00f4ng r\u00f5",
        "genres": " | ".join(genres),
        "status": status or "Kh\u00f4ng r\u00f5",
        "description": description,
        "cover_url": cover or "",
    }


def volume_folder(title: str, index: int) -> str:
    m = re.match(r"^.*?(\d+)\s*[-\u2013\u2014]\s*(.+)$", title)
    if m:
        number = m.group(1).zfill(2)
        name = slugify(m.group(2))
        if name:
            return f"{number}-{name}"
    name = slugify(title)
    return f"{index:02d}-{name}" if name else f"{index:02d}"


def _collect_chapters_from_html(html_text: str, scope_start: int = 0) -> list:
    seen = set()
    chapters = []
    for m in re.finditer(
        r'href="((?:https?://[^/]+)?/truyen/[^"]*?/(c\d+)-[^"]*)"',
        html_text[scope_start:] if scope_start else html_text
    ):
        href = m.group(1)
        cid = m.group(2)
        if cid in seen:
            continue
        seen.add(cid)
        url = validate_hako_html_url(urljoin(DOMAIN, href))
        chapters.append({"id": cid, "url": url})
    return chapters


def discover_volumes(page_html: str) -> list:
    """Parse series detail page into volumes with chapters.
    Uses section.volume-list structure. Falls back to single volume.
    """
    # Find all volume sections. The <section class="volume-list ..."> tag has no
    # id; the volume id lives on the child <header id="volume_XXXX">.
    vol_sections = list(re.finditer(
        r'<section[^>]*class="[^"]*volume-list[^"]*"[^>]*>(.*?)(?=<section[^>]*class="[^"]*volume-list|<div\s+class="(?:ln-comment|feature-section)|$)',
        page_html, re.DOTALL
    ))

    if not vol_sections:
        # Fallback: collect all chapter links
        chapters = _collect_chapters_from_html(page_html)
        if chapters:
            return [{
                "id": "single",
                "title": "Single volume",
                "folder": "single",
                "chapters": chapters,
            }]
        return []

    volumes = []
    for i, sec in enumerate(vol_sections, start=1):
        content = sec.group(1)
        # Volume id from the child header
        id_m = re.search(r'<header[^>]*id="([^"]*)"', content)
        vol_id = (id_m.group(1) if id_m else "") or f"vol_{i}"
        # Find volume title
        title_m = re.search(r'class="sect-title"[^>]*>(.*?)</', content, re.DOTALL)
        title = title_m.group(1).strip() if title_m else f"Volume {i}"
        title = re.sub(r"<[^>]+>", "", title).strip()

        chapters = _collect_chapters_from_html(content)
        volumes.append({
            "id": vol_id,
            "title": title,
            "folder": volume_folder(title, i),
            "chapters": chapters,
        })
    return volumes


# ---------------------------------------------------------------------------
# Metadata + HTML content extraction
# ---------------------------------------------------------------------------

@dataclass
class SeriesMeta:
    title: str
    author: str
    artist: str
    genres: str
    status: str
    description: str
    cover_url: str


class ContentCleaner(HTMLParser):
    ALLOWED_TAGS = {
        "p", "em", "i", "strong", "b", "span", "div", "br", "hr",
        "h1", "h2", "h3", "h4", "h5", "h6",
        "a", "img", "blockquote", "ul", "ol", "li", "sup", "sub",
    }
    VOID_TAGS = {"br", "hr", "img"}

    def __init__(self) -> None:
        super().__init__(convert_charrefs=False)
        self.out = []
        self.tag_stack = []
        self.skip_depth = 0
        self._first_p_seen = False

    def handle_starttag(self, tag, attrs):
        if self.skip_depth > 0:
            self.skip_depth += 1
            return
        if tag not in self.ALLOWED_TAGS:
            self.skip_depth += 1
            return
        attr_dict = {k.lower(): v for k, v in attrs if v is not None}
        if tag == "p" and not self._first_p_seen:
            self._first_p_seen = True
            style = attr_dict.get("style", "").lower().replace(" ", "")
            if "display:none" in style:
                self.skip_depth = 1
                return
        self.tag_stack.append(tag)
        if tag in self.VOID_TAGS:
            if tag == "br":
                self.out.append("<br/>")
            elif tag == "img":
                src = attr_dict.get("src", attr_dict.get("data-src", ""))
                alt = html.escape(attr_dict.get("alt", ""), quote=True)
                parsed_src = urlparse(html.unescape(src)) if src else None
                is_banner = bool(parsed_src and CHAPTER_BANNER_PATH in parsed_src.path)
                if src and not is_banner:
                    self.out.append(f'<img src="{html.escape(src, quote=True)}" alt="{alt}"/>')
            self.tag_stack.pop()
            return
        self.out.append(f"<{tag}>")

    def handle_endtag(self, tag):
        if self.skip_depth > 0:
            self.skip_depth -= 1
            return
        if self.tag_stack and self.tag_stack[-1] == tag:
            self.tag_stack.pop()
            self.out.append(f"</{tag}>")

    def handle_data(self, data):
        if self.skip_depth > 0:
            return
        self.out.append(html.escape(data))

    def handle_entityref(self, name):
        if self.skip_depth > 0:
            return
        if name in {"lt", "gt", "amp", "quot", "apos"}:
            self.out.append(f"&{name};")
            return
        char = html.unescape(f"&{name};")
        if char == f"&{name};" and not name.endswith(";"):
            char = html.unescape(f"&{name}")
        if char == f"&{name};" or char == f"&{name}":
            self.out.append(f"&amp;{name};")
        else:
            self.out.append(char)

    def handle_charref(self, name):
        if self.skip_depth > 0:
            return
        self.out.append(f"&#{name};")

    def get_xhtml(self):
        return "".join(self.out)


def extract_chapter_title(html_text: str) -> str:
    m = re.search(r"<title>([^<]+)</title>", html_text, re.IGNORECASE)
    if not m:
        return "Chuong"
    title = m.group(1).strip()
    parts = [p.strip() for p in title.split(" - ")]
    if len(parts) >= 3 and parts[0].startswith("\u0110\u1ecdc"):
        return parts[1]
    if len(parts) >= 2:
        return parts[-2]
    return title


def extract_chapter_content(html_text: str) -> str:
    start = re.search(r'<div\b[^>]*\bid\s*=\s*"chapter-content"[^>]*>', html_text, re.IGNORECASE)
    if not start:
        return ""
    pos = start.end()
    depth = 1
    content_start = pos
    while pos < len(html_text):
        lt = html_text.find("<", pos)
        if lt == -1:
            return ""
        if html_text.startswith("<div", lt, min(lt + 4, len(html_text))):
            nxt = lt + 4
            if nxt < len(html_text) and html_text[nxt] in (">", " ", "\t", "\n", "\r"):
                depth += 1
        elif html_text.startswith("</div>", lt, min(lt + 6, len(html_text))):
            depth -= 1
            if depth == 0:
                return html_text[content_start:lt]
        pos = lt + 1
    return ""


def clean_chapter_content(html_text: str) -> str:
    content_html = extract_chapter_content(html_text)
    if not content_html:
        return ""
    parser = ContentCleaner()
    parser.feed(content_html)
    xhtml = parser.get_xhtml()
    xhtml = re.sub(r"<p>\s*" + re.escape(IMAGE_PLACEHOLDER) + r"\s*</p>", "", xhtml, flags=re.IGNORECASE)
    xhtml = re.sub(r"<a>\s*</a>", "", xhtml)
    xhtml = re.sub(r"<p>\s*</p>", "", xhtml)
    xhtml = re.sub(r"\n\s*\n", "\n", xhtml)
    return xhtml.strip()


# ---------------------------------------------------------------------------
# EPUB construction
# ---------------------------------------------------------------------------

@dataclass
class Chapter:
    cid: str
    title: str
    source: Path
    url: str = ""


@dataclass
class Volume:
    folder: str
    title: str
    chapters: list = field(default_factory=list)


@dataclass(frozen=True)
class ImageOccurrence:
    normalized_url: str
    original_url: str
    source_key: str


@dataclass(frozen=True)
class ImageTask:
    normalized_url: str
    generation: int


@dataclass
class _ImageRegistryEntry:
    state: str
    source_keys: set[str] = field(default_factory=set)
    originals: list[str] = field(default_factory=list)


def make_image_occurrence(raw_url: str, source_key: str,
                          base_url: str | None = None) -> ImageOccurrence:
    original = urljoin(base_url or (DOMAIN + "/"), html.unescape(raw_url))
    try:
        parsed = urlsplit(original)
        port = parsed.port
    except ValueError as exc:
        raise ValueError(f"Invalid image URL: {original}") from exc
    if parsed.scheme.lower() not in {"http", "https"} or not parsed.hostname:
        raise ValueError(f"Unsupported image URL: {original}")
    if parsed.username is not None or parsed.password is not None:
        raise ValueError(f"Image URL contains userinfo: {original}")

    scheme = parsed.scheme.lower()
    host = parsed.hostname.lower()
    rendered_host = f"[{host}]" if ":" in host else host
    default_port = 443 if scheme == "https" else 80
    netloc = rendered_host if port in (None, default_port) else (
        f"{rendered_host}:{port}"
    )
    normalized = urlunsplit((
        scheme,
        netloc,
        parsed.path,
        parsed.query,
        "",
    ))
    return ImageOccurrence(normalized, original, source_key)


class ImageUrlRegistry:
    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._entries: dict[str, _ImageRegistryEntry] = {}

    def register(self, occurrence: ImageOccurrence) -> ImageTask | None:
        with self._lock:
            entry = self._entries.get(occurrence.normalized_url)
            if entry is None:
                self._entries[occurrence.normalized_url] = _ImageRegistryEntry(
                    state="queued_0",
                    source_keys={occurrence.source_key},
                    originals=[occurrence.original_url],
                )
                return ImageTask(occurrence.normalized_url, 0)

            is_distinct = occurrence.source_key not in entry.source_keys
            entry.source_keys.add(occurrence.source_key)
            if occurrence.original_url not in entry.originals:
                entry.originals.append(occurrence.original_url)
            if entry.state == "failed_0" and is_distinct:
                entry.state = "queued_1"
                return ImageTask(occurrence.normalized_url, 1)
            return None

    def mark_running(self, task: ImageTask) -> bool:
        with self._lock:
            entry = self._entries.get(task.normalized_url)
            expected = f"queued_{task.generation}"
            if entry is None or entry.state != expected:
                return False
            entry.state = f"running_{task.generation}"
            return True

    def complete(self, task: ImageTask, *, success: bool) -> None:
        with self._lock:
            entry = self._entries[task.normalized_url]
            expected = f"running_{task.generation}"
            if entry.state != expected:
                raise RuntimeError(
                    f"Image task completion from {entry.state}, expected {expected}"
                )
            if success:
                entry.state = "success"
            elif task.generation == 0:
                entry.state = "failed_0"
            else:
                entry.state = "failed_final"

    def take_deferred_retries(self) -> list[ImageTask]:
        tasks = []
        with self._lock:
            for normalized_url in sorted(self._entries):
                entry = self._entries[normalized_url]
                if entry.state == "failed_0" and len(entry.source_keys) > 1:
                    entry.state = "queued_1"
                    tasks.append(ImageTask(normalized_url, 1))
        return tasks

    def state_for(self, normalized_url: str) -> str | None:
        with self._lock:
            entry = self._entries.get(normalized_url)
            if entry is None:
                return None
            if entry.state.startswith("queued_"):
                return "queued"
            if entry.state.startswith("running_"):
                return "running"
            return entry.state


IMAGE_READ_CHUNK_BYTES = 64 * 1024


@dataclass(frozen=True)
class ImageCacheEntry:
    normalized_url: str
    media_type: str = ""
    size: int = 0
    memory: bytearray | None = None
    spill_path: Path | None = None
    error: str = ""

    @property
    def ok(self) -> bool:
        return not self.error and (
            self.memory is not None or self.spill_path is not None
        )

    def iter_chunks(self, chunk_size: int = IMAGE_READ_CHUNK_BYTES):
        if self.memory is not None:
            yield memoryview(self.memory)
            return
        if self.spill_path is None:
            return
        with self.spill_path.open("rb") as source:
            while True:
                chunk = source.read(chunk_size)
                if not chunk:
                    return
                yield chunk


@dataclass(frozen=True)
class ImageResults:
    entries: dict[str, ImageCacheEntry]

    def lookup(self, raw_url: str, base_url: str | None = None
               ) -> ImageCacheEntry | None:
        try:
            occurrence = make_image_occurrence(
                raw_url,
                source_key="package",
                base_url=base_url,
            )
        except ValueError:
            return None
        return self.entries.get(occurrence.normalized_url)


class HybridImageCache:
    def __init__(self, memory_limit_bytes: int, temp_parent: Path):
        self.memory_limit_bytes = int(memory_limit_bytes)
        self.temp_parent = Path(temp_parent)
        self._lock = threading.Lock()
        self._memory_bytes = 0
        self._peak_memory_bytes = 0
        self._entries: dict[str, ImageCacheEntry] = {}
        self._temporary = None
        self.temp_path: Path | None = None
        self._entered = False
        self._spill_setup_error: OSError | None = None

    def __enter__(self):
        self._entered = True
        try:
            self.temp_parent.mkdir(parents=True, exist_ok=True)
            self._temporary = tempfile.TemporaryDirectory(
                prefix=".image-cache-",
                dir=self.temp_parent,
            )
            self.temp_path = Path(self._temporary.name)
        except OSError as exc:
            self._spill_setup_error = exc
            self._temporary = None
            self.temp_path = None
            log.warning("Image spill directory unavailable: %s", exc)
        return self

    def __exit__(self, exc_type, exc, tb):
        self._entered = False
        with self._lock:
            self._entries.clear()
            self._memory_bytes = 0
        if self._temporary is not None:
            try:
                self._temporary.cleanup()
            except Exception as cleanup_error:
                if exc_type is None:
                    raise
                log.warning(
                    "Image cache cleanup failed while preserving %s: %s",
                    exc_type.__name__,
                    cleanup_error,
                )
        return False

    @property
    def memory_bytes(self) -> int:
        with self._lock:
            return self._memory_bytes

    @property
    def peak_memory_bytes(self) -> int:
        with self._lock:
            return self._peak_memory_bytes

    def _reserve(self, amount: int) -> bool:
        with self._lock:
            if self._memory_bytes + amount > self.memory_limit_bytes:
                return False
            self._memory_bytes += amount
            self._peak_memory_bytes = max(
                self._peak_memory_bytes,
                self._memory_bytes,
            )
            return True

    def _release(self, amount: int) -> None:
        if not amount:
            return
        with self._lock:
            self._memory_bytes -= amount
            if self._memory_bytes < 0:
                raise RuntimeError("Image cache memory accounting underflow")

    def open_sink(self, normalized_url: str):
        if not self._entered:
            raise RuntimeError("HybridImageCache is not entered")
        return ImagePayloadSink(self, normalized_url)

    def _publish(self, entry: ImageCacheEntry) -> ImageCacheEntry:
        with self._lock:
            self._entries[entry.normalized_url] = entry
        return entry

    def record_failure(self, normalized_url: str,
                       error: Exception | str) -> ImageCacheEntry:
        return self._publish(ImageCacheEntry(
            normalized_url=normalized_url,
            error=str(error),
        ))

    def snapshot(self) -> ImageResults:
        with self._lock:
            return ImageResults(dict(self._entries))


class ImagePayloadSink:
    def __init__(self, cache: HybridImageCache, normalized_url: str):
        self.cache = cache
        self.normalized_url = normalized_url
        self._memory = bytearray()
        self._reserved = 0
        self._prepared = 0
        self._spill_file = None
        self.spill_path: Path | None = None
        self._prefix = bytearray()
        self._size = 0
        self._committed = False

    @property
    def prefix(self) -> bytes:
        return bytes(self._prefix)

    @property
    def size(self) -> int:
        return self._size

    def _spill_to_disk(self) -> None:
        if self.cache.temp_path is None:
            raise OSError(
                "Image spill storage is unavailable: "
                f"{self.cache._spill_setup_error or 'unknown setup error'}"
            )
        path = self.cache.temp_path / f"{uuid.uuid4().hex}.img"
        spill_file = None
        try:
            spill_file = path.open("xb")
            spill_file.write(self._memory)
            spill_file.flush()
        except Exception:
            if spill_file is not None:
                spill_file.close()
            path.unlink(missing_ok=True)
            raise
        self._spill_file = spill_file
        self.spill_path = path
        self._memory.clear()
        self.cache._release(self._reserved)
        self._reserved = 0

    def prepare_read(self, max_bytes: int) -> int:
        if self._prepared:
            raise RuntimeError("Image sink already has a prepared read")
        amount = int(max_bytes)
        if amount < 1:
            raise ValueError("Image read reservation must be positive")
        if self._spill_file is None:
            if self.cache._reserve(amount):
                self._prepared = amount
            else:
                self._spill_to_disk()
        return amount

    def cancel_prepared_read(self) -> None:
        if self._prepared:
            self.cache._release(self._prepared)
            self._prepared = 0

    def accept_read(self, data: bytes) -> None:
        if self._spill_file is None:
            if not self._prepared:
                raise RuntimeError("Image read was not reserved")
            if len(data) > self._prepared:
                raise RuntimeError("Image response exceeded its read reservation")
            unused = self._prepared - len(data)
            self._prepared = 0
            self.cache._release(unused)
            self._reserved += len(data)
            self._memory.extend(data)
        else:
            self._spill_file.write(data)
        self._size += len(data)
        if len(self._prefix) < 32:
            needed = 32 - len(self._prefix)
            self._prefix.extend(data[:needed])

    def commit(self, media_type: str) -> ImageCacheEntry:
        if self._prepared:
            raise RuntimeError("Cannot commit with a prepared read")
        if not self._size:
            raise ValueError("Empty image response")
        if self._spill_file is not None:
            self._spill_file.close()
            self._spill_file = None
            entry = ImageCacheEntry(
                self.normalized_url,
                media_type=media_type,
                size=self._size,
                spill_path=self.spill_path,
            )
        else:
            entry = ImageCacheEntry(
                self.normalized_url,
                media_type=media_type,
                size=self._size,
                memory=self._memory,
            )
        self._committed = True
        return self.cache._publish(entry)

    def abort(self) -> None:
        self.cancel_prepared_read()
        if self._spill_file is not None:
            self._spill_file.close()
            self._spill_file = None
        if self.spill_path is not None:
            self.spill_path.unlink(missing_ok=True)
        self.cache._release(self._reserved)
        self._reserved = 0
        self._memory.clear()


def _detect_image_media_type(data: bytes, declared_type: str = "") -> str:
    """Return a supported raster image MIME type from magic bytes/headers."""
    if data.startswith(b"\xff\xd8\xff"):
        return "image/jpeg"
    if data.startswith(b"\x89PNG\r\n\x1a\n"):
        return "image/png"
    if data.startswith((b"GIF87a", b"GIF89a")):
        return "image/gif"
    if len(data) >= 12 and data[:4] == b"RIFF" and data[8:12] == b"WEBP":
        return "image/webp"
    declared = declared_type.split(";", 1)[0].strip().lower()
    label = declared or "unknown"
    raise ValueError(f"Unsupported or invalid chapter image format ({label})")


def _is_safe_chapter_image_url(url: str) -> bool:
    if ("\\" in url or any(ord(char) < 33 for char in url)):
        return False
    try:
        parsed = urlparse(url)
        host = parsed.hostname
        port = parsed.port
    except ValueError:
        return False
    if parsed.scheme not in {"http", "https"} or not host:
        return False
    if CHAPTER_BANNER_PATH in parsed.path:
        return False
    if parsed.username is not None or parsed.password is not None:
        return False
    if "@" in parsed.netloc or "%" in parsed.netloc:
        return False
    if port == 0:
        return False
    host = host.lower().rstrip(".")
    if host in BLOCKED_IMAGE_HOSTS:
        return False
    if any(host.endswith(suffix) for suffix in BLOCKED_IMAGE_HOST_SUFFIXES):
        return False
    try:
        address = ipaddress.ip_address(host)
    except ValueError:
        # Single-label names can resolve through search domains to LAN services.
        return "." in host
    return address.is_global


def _resolve_public_image_addresses(url: str) -> list[str]:
    """Resolve a URL and return only globally routable addresses."""
    parsed = urlparse(url)
    host = parsed.hostname
    if not host:
        raise ValueError(f"Image URL has no hostname: {url}")
    try:
        literal = ipaddress.ip_address(host)
    except ValueError:
        literal = None
    if literal is not None:
        if not literal.is_global:
            raise ValueError(f"Image URL uses non-public IP: {literal}")
        return [str(literal)]

    port = parsed.port or (443 if parsed.scheme == "https" else 80)
    try:
        records = socket.getaddrinfo(host, port, type=socket.SOCK_STREAM)
    except OSError as exc:
        raise ValueError(f"Could not resolve image hostname {host}: {exc}") from exc
    if not records:
        raise ValueError(f"Image hostname has no addresses: {host}")

    addresses = []
    for record in records:
        raw_address = record[4][0].split("%", 1)[0]
        try:
            address = ipaddress.ip_address(raw_address)
        except ValueError as exc:
            raise ValueError(
                f"Image hostname resolved to invalid address: {raw_address}"
            ) from exc
        if not address.is_global:
            raise ValueError(
                f"Image hostname {host} resolved to non-public IP: {address}"
            )
        normalized = str(address)
        if normalized not in addresses:
            addresses.append(normalized)
    return addresses


def _image_host_header(url: str) -> str:
    parsed = urlparse(url)
    host = parsed.hostname or ""
    rendered_host = f"[{host}]" if ":" in host else host
    default_port = 443 if parsed.scheme == "https" else 80
    if parsed.port and parsed.port != default_port:
        return f"{rendered_host}:{parsed.port}"
    return rendered_host


@contextmanager
def _open_pinned_image_response(url: str, address: str, headers: dict):
    """Open a request to a validated IP while preserving Host/SNI verification."""
    parsed = urlparse(url)
    port = parsed.port or (443 if parsed.scheme == "https" else 80)
    target = parsed.path or "/"
    if parsed.params:
        target += f";{parsed.params}"
    if parsed.query:
        target += f"?{parsed.query}"

    if parsed.scheme == "https":
        pool = HTTPSConnectionPool(
            address, port=port, timeout=30, retries=False,
            assert_hostname=parsed.hostname, server_hostname=parsed.hostname,
            cert_reqs="CERT_REQUIRED",
        )
    else:
        pool = HTTPConnectionPool(address, port=port, timeout=30, retries=False)

    response = None
    try:
        response = pool.urlopen(
            "GET", target, headers=headers, redirect=False, retries=False,
            preload_content=False, decode_content=True,
        )
        yield response
    finally:
        if response is not None:
            response.release_conn()
        pool.close()


class ImageDownloadError(RuntimeError):
    pass


class ImagePipelineCancelled(Exception):
    pass


def _check_image_cancel(cancel_event: threading.Event | None) -> None:
    if _stop:
        raise StopRequested()
    if cancel_event is not None and cancel_event.is_set():
        raise ImagePipelineCancelled()


def _wait_image_retry(seconds: float,
                      cancel_event: threading.Event | None) -> None:
    deadline = time.monotonic() + max(0.0, seconds)
    while True:
        _check_image_cancel(cancel_event)
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            return
        if cancel_event is None:
            time.sleep(min(remaining, RATE_LIMIT_WAIT_SLICE_SECONDS))
        elif cancel_event.wait(min(remaining, RATE_LIMIT_WAIT_SLICE_SECONDS)):
            raise ImagePipelineCancelled()


def download_image_to_cache(
        url: str,
        cache: HybridImageCache,
        session: httpx.Client | None = None,
        requester=None,
        cancel_event: threading.Event | None = None) -> ImageCacheEntry:
    """Download one image with pinned DNS, streaming into the cache, and retries."""
    if not _is_safe_chapter_image_url(url):
        raise ImageDownloadError(f"Untrusted image URL: {url}")
    if requester is None:
        requester = _open_pinned_image_response
    headers = {
        "User-Agent": BROWSER_HEADERS["User-Agent"],
        "Accept": "image/avif,image/webp,image/apng,image/*,*/*;q=0.8",
        "Accept-Language": BROWSER_HEADERS["Accept-Language"],
        "Referer": DOMAIN + "/",
        "Sec-Fetch-Dest": "image",
        "Sec-Fetch-Mode": "no-cors",
        "Sec-Fetch-Site": "cross-site",
    }
    if session is not None:
        headers["User-Agent"] = session.headers.get(
            "User-Agent",
            headers["User-Agent"],
        )
        headers["Accept-Language"] = session.headers.get(
            "Accept-Language",
            headers["Accept-Language"],
        )

    last_error = None
    for attempt in range(1, RETRIES + 1):
        sink = cache.open_sink(url)
        current_url = url
        try:
            for redirect_count in range(6):
                _check_image_cancel(cancel_event)
                addresses = _resolve_public_image_addresses(current_url)
                address = addresses[(attempt - 1) % len(addresses)]
                request_headers = dict(headers)
                request_headers["Host"] = _image_host_header(current_url)
                with requester(current_url, address, request_headers) as response:
                    status = getattr(
                        response,
                        "status",
                        getattr(response, "status_code", 200),
                    )
                    if 300 <= status < 400:
                        location = response.headers.get("Location")
                        if not location:
                            raise ValueError("Image redirect has no Location")
                        next_url = urljoin(current_url, location)
                        if not _is_safe_chapter_image_url(next_url):
                            raise ValueError(
                                f"Image redirected to untrusted URL: {next_url}"
                            )
                        if redirect_count >= 5:
                            raise ValueError("Too many image redirects")
                        current_url = next_url
                        continue
                    if status >= 400:
                        raise RuntimeError(f"Image HTTP {status}: {current_url}")

                    length = response.headers.get("Content-Length")
                    if length and int(length) > MAX_CHAPTER_IMAGE_BYTES:
                        raise ValueError(f"Image too large: {length} bytes")
                    while True:
                        _check_image_cancel(cancel_event)
                        read_size = sink.prepare_read(IMAGE_READ_CHUNK_BYTES)
                        try:
                            chunk = response.read(read_size)
                        except Exception:
                            sink.cancel_prepared_read()
                            raise
                        sink.accept_read(chunk)
                        if sink.size > MAX_CHAPTER_IMAGE_BYTES:
                            raise ValueError(
                                f"Image exceeds {MAX_CHAPTER_IMAGE_BYTES} bytes"
                            )
                        if not chunk:
                            break
                    media_type = _detect_image_media_type(
                        sink.prefix,
                        response.headers.get("Content-Type", ""),
                    )
                    return sink.commit(media_type)
            raise ValueError("Too many image redirects")
        except (StopRequested, ImagePipelineCancelled):
            sink.abort()
            raise
        except Exception as exc:
            sink.abort()
            last_error = exc
            if attempt < RETRIES:
                _wait_image_retry(
                    random.uniform(1, 3) * attempt,
                    cancel_event,
                )
    raise ImageDownloadError(str(last_error or f"Failed to download {url}")) \
        from last_error


IMAGE_QUEUE_WAIT_SECONDS = 0.1
IMAGE_RE = re.compile(
    r'<img\s+src="([^"]+)"\s+alt="([^"]*)"\s*/>',
    re.IGNORECASE,
)
_IMAGE_SENTINEL = object()


class ImagePipelineError(RuntimeError):
    pass


@dataclass
class ImagePipelineMetrics:
    occurrences: int = 0
    unique_urls: int = 0
    logical_tasks: int = 0
    dedupe_hits: int = 0
    generation_one_tasks: int = 0
    successes: int = 0
    failed_tasks: int = 0
    terminal_failures: int = 0
    unkeyed_failures: int = 0
    cancelled: int = 0
    peak_queue: int = 0
    spill_bytes: int = 0
    spill_files: int = 0


class ImagePrefetchPipeline:
    def __init__(
            self,
            image_workers: int,
            image_memory_mib: int,
            image_session: httpx.Client | None,
            temp_parent: Path,
            downloader=None):
        self.image_workers = int(image_workers)
        if self.image_workers < 1:
            raise ValueError("image_workers must be at least 1")
        if int(image_memory_mib) < 1:
            raise ValueError("image_memory_mib must be at least 1")
        self.queue_capacity = 2 * self.image_workers
        self.image_session = image_session
        self.downloader = downloader or download_image_to_cache
        self.registry = ImageUrlRegistry()
        self.cache = HybridImageCache(
            int(image_memory_mib) * 1024 * 1024,
            temp_parent,
        )
        self.cancel_event = threading.Event()
        self.queue = queue.Queue(maxsize=self.queue_capacity)
        self.metrics = ImagePipelineMetrics()
        self._metrics_lock = threading.Lock()
        self._normalized_urls = set()
        self._error_lock = threading.Lock()
        self._errors = []
        self._workers = []
        self._entered = False
        self._joined = False
        self._results = None
        self._summary_logged = False

    def __enter__(self):
        self.cache.__enter__()
        self._entered = True
        try:
            for index in range(self.image_workers):
                worker = threading.Thread(
                    target=self._worker_loop,
                    name=f"hako-image-{index}",
                    daemon=False,
                )
                worker.start()
                self._workers.append(worker)
        except BaseException as start_error:
            try:
                if self._workers:
                    self._stop_workers()
            except BaseException as rollback_error:
                log.warning(
                    "Image worker startup rollback also failed: %s",
                    rollback_error,
                )
            try:
                self.cache.__exit__(
                    type(start_error),
                    start_error,
                    start_error.__traceback__,
                )
            except BaseException as cleanup_error:
                log.warning(
                    "Image cache startup rollback also failed: %s",
                    cleanup_error,
                )
            raise
        return self

    def __exit__(self, exc_type, exc, tb):
        shutdown_error = None
        cleanup_error = None
        try:
            if not self._joined:
                self.cancel()
                self._wait_and_join_workers()
        except BaseException as error:
            shutdown_error = error

        if isinstance(exc, StopRequested):
            stop_error = exc
        elif isinstance(shutdown_error, StopRequested):
            stop_error = shutdown_error
        elif _stop:
            stop_error = StopRequested()
        else:
            stop_error = None
        effective_error = stop_error or exc or shutdown_error
        if not self._summary_logged:
            if _stop or isinstance(effective_error, StopRequested):
                outcome = "stopped"
            elif effective_error is not None:
                outcome = "failed"
            elif self._joined and self._results is not None:
                outcome = "drained"
            else:
                outcome = "failed"
            try:
                self._log_summary(outcome)
            except Exception as summary_error:
                log.warning("Image pipeline summary failed: %s", summary_error)

        effective_type = (
            type(effective_error) if effective_error is not None else None
        )
        effective_tb = (
            effective_error.__traceback__
            if effective_error is not None else None
        )
        try:
            self.cache.__exit__(
                effective_type,
                effective_error,
                effective_tb,
            )
        except BaseException as error:
            cleanup_error = error

        if stop_error is not None:
            if exc is not None and exc is not stop_error:
                log.warning(
                    "StopRequested supersedes attempt error: %s",
                    exc,
                )
            if (
                shutdown_error is not None
                and shutdown_error is not stop_error
            ):
                log.warning(
                    "Image pipeline shutdown also failed during stop: %s",
                    shutdown_error,
                )
            if cleanup_error is not None:
                log.warning(
                    "Image pipeline cleanup also failed during stop: %s",
                    cleanup_error,
                )
            if exc is stop_error:
                return False
            raise stop_error
        if exc is not None:
            if shutdown_error is not None:
                log.warning(
                    "Image pipeline shutdown also failed while preserving %s: %s",
                    type(exc).__name__,
                    shutdown_error,
                )
            if cleanup_error is not None:
                log.warning(
                    "Image pipeline cleanup also failed while preserving %s: %s",
                    type(exc).__name__,
                    cleanup_error,
                )
            return False
        if shutdown_error is not None:
            if cleanup_error is not None:
                log.warning(
                    "Image pipeline cleanup also failed: %s",
                    cleanup_error,
                )
            raise shutdown_error
        if cleanup_error is not None:
            raise cleanup_error
        return False

    def _raise_if_unavailable(self):
        if _stop:
            raise StopRequested()
        with self._error_lock:
            stop_error = next(
                (error for error in self._errors
                 if isinstance(error, StopRequested)),
                None,
            )
            first_error = self._errors[0] if self._errors else None
        if stop_error is not None:
            raise stop_error
        if first_error is not None:
            raise first_error
        if self.cancel_event.is_set():
            raise ImagePipelineCancelled()

    def _put_task(self, task: ImageTask) -> None:
        while True:
            self._raise_if_unavailable()
            try:
                self.queue.put(task, timeout=IMAGE_QUEUE_WAIT_SECONDS)
            except queue.Full:
                continue
            self._raise_if_unavailable()
            with self._metrics_lock:
                self.metrics.logical_tasks += 1
                if task.generation == 1:
                    self.metrics.generation_one_tasks += 1
                self.metrics.peak_queue = max(
                    self.metrics.peak_queue,
                    self.queue.qsize(),
                )
            return

    def submit_url(self, raw_url: str, source_key: str,
                   base_url: str | None = None) -> None:
        self._raise_if_unavailable()
        with self._metrics_lock:
            self.metrics.occurrences += 1
        try:
            occurrence = make_image_occurrence(
                raw_url,
                source_key,
                base_url=base_url,
            )
        except ValueError as exc:
            log.warning("Rejected malformed image URL %s: %s", raw_url, exc)
            with self._metrics_lock:
                self.metrics.unkeyed_failures += 1
            return
        with self._metrics_lock:
            if occurrence.normalized_url not in self._normalized_urls:
                self._normalized_urls.add(occurrence.normalized_url)
                self.metrics.unique_urls += 1
        if not _is_safe_chapter_image_url(occurrence.normalized_url):
            self.cache.record_failure(
                occurrence.normalized_url,
                "Untrusted image URL",
            )
            return
        task = self.registry.register(occurrence)
        if task is None:
            with self._metrics_lock:
                self.metrics.dedupe_hits += 1
            return
        self._put_task(task)

    def submit_cleaned_chapter(self, body: str, source_key: str,
                               base_url: str | None = None) -> None:
        for match in IMAGE_RE.finditer(body):
            self.submit_url(
                html.unescape(match.group(1)),
                source_key,
                base_url=base_url,
            )

    def _record_fatal(self, exc: Exception) -> None:
        if not isinstance(exc, StopRequested):
            exc = ImagePipelineError(str(exc))
        with self._error_lock:
            self._errors.append(exc)
        self.cancel_event.set()
        self._discard_pending()

    def _discard_pending(self) -> None:
        while True:
            try:
                item = self.queue.get_nowait()
            except queue.Empty:
                return
            try:
                if item is not _IMAGE_SENTINEL:
                    with self._metrics_lock:
                        self.metrics.cancelled += 1
            finally:
                self.queue.task_done()

    def _worker_loop(self) -> None:
        while True:
            item = self.queue.get()
            try:
                if item is _IMAGE_SENTINEL:
                    return
                if self.cancel_event.is_set():
                    with self._metrics_lock:
                        self.metrics.cancelled += 1
                    continue
                if not self.registry.mark_running(item):
                    continue
                try:
                    entry = self.downloader(
                        item.normalized_url,
                        self.cache,
                        session=self.image_session,
                        cancel_event=self.cancel_event,
                    )
                except ImageDownloadError as exc:
                    self.cache.record_failure(item.normalized_url, exc)
                    self.registry.complete(item, success=False)
                    with self._metrics_lock:
                        self.metrics.failed_tasks += 1
                else:
                    self.registry.complete(item, success=True)
                    with self._metrics_lock:
                        self.metrics.successes += 1
                    if entry.spill_path is not None:
                        with self._metrics_lock:
                            self.metrics.spill_files += 1
                            self.metrics.spill_bytes += entry.size
            except ImagePipelineCancelled:
                with self._metrics_lock:
                    self.metrics.cancelled += 1
            except StopRequested as exc:
                self._record_fatal(exc)
            except Exception as exc:
                self._record_fatal(exc)
            finally:
                self.queue.task_done()

    def cancel(self) -> None:
        self.cancel_event.set()
        self._discard_pending()

    def _log_summary(self, outcome: str) -> None:
        if self._summary_logged:
            return
        self._summary_logged = True
        log.info(
            "Image pipeline %s (workers=%d, queue_capacity=%d, "
            "occurrences=%d, unique_urls=%d, logical_tasks=%d, "
            "dedupe_hits=%d, "
            "generation_one=%d, success=%d, failed_tasks=%d, "
            "terminal_failures=%d, unkeyed_failures=%d, cancelled=%d, "
            "peak_queue=%d, peak_memory_bytes=%d, final_memory_bytes=%d, "
            "spill_bytes=%d, spill_files=%d)",
            outcome,
            self.image_workers,
            self.queue_capacity,
            self.metrics.occurrences,
            self.metrics.unique_urls,
            self.metrics.logical_tasks,
            self.metrics.dedupe_hits,
            self.metrics.generation_one_tasks,
            self.metrics.successes,
            self.metrics.failed_tasks,
            self.metrics.terminal_failures,
            self.metrics.unkeyed_failures,
            self.metrics.cancelled,
            self.metrics.peak_queue,
            self.cache.peak_memory_bytes,
            self.cache.memory_bytes,
            self.metrics.spill_bytes,
            self.metrics.spill_files,
        )

    def _stop_workers(self) -> None:
        for _worker in self._workers:
            self.queue.put(_IMAGE_SENTINEL)
        self.queue.join()
        for worker in self._workers:
            worker.join()
        self._joined = True

    def _wait_and_join_workers(self) -> None:
        self.queue.join()
        self._stop_workers()

    def finish(self) -> ImageResults:
        self.queue.join()
        self._raise_if_unavailable()
        for retry_task in self.registry.take_deferred_retries():
            self._put_task(retry_task)
        self.queue.join()
        self._raise_if_unavailable()
        self._stop_workers()
        self._raise_if_unavailable()
        self._results = self.cache.snapshot()
        with self._metrics_lock:
            self.metrics.terminal_failures = (
                self.metrics.unkeyed_failures
                + sum(
                    1 for entry in self._results.entries.values()
                    if not entry.ok
                )
            )
        return self._results


def _cached_image_digest(entry: ImageCacheEntry) -> str:
    digest = hashlib.sha256()
    for chunk in entry.iter_chunks():
        digest.update(chunk)
    return digest.hexdigest()


def _write_cached_image(zf: zipfile.ZipFile, archive_path: str,
                        entry: ImageCacheEntry) -> None:
    with zf.open(archive_path, "w") as target:
        for chunk in entry.iter_chunks():
            target.write(chunk)


def _missing_image_note(original_url: str) -> str:
    return (
        '<span class="image-missing">'
        '[Không tải được ảnh minh họa: '
        f'{html.escape(original_url)}]'
        '</span>'
    )


def _rewrite_chapter_images(
        body: str,
        image_results: ImageResults,
        ensure_asset,
        base_url: str) -> str:
    def replace(match):
        raw_url = html.unescape(match.group(1))
        alt = match.group(2)
        absolute_url = urljoin(base_url, raw_url)
        entry = image_results.lookup(raw_url, base_url=base_url)
        if entry is None or not entry.ok:
            return _missing_image_note(absolute_url)
        href = ensure_asset(entry)
        return (
            f'<img src="../../{href}" '
            f'alt="{html.escape(html.unescape(alt), quote=True)}"/>'
        )
    return IMAGE_RE.sub(replace, body)


def slugify_to_title(slug: str) -> str:
    return slug.replace("-", " ").title()


def build_epub_volumes(series_dir, live_volumes):
    result = []
    for v in live_volumes:
        vol_dir = series_dir / v["folder"]
        chapters = []
        for c in v["chapters"]:
            cid = c["id"]
            src = vol_dir / f"{cid}.html"
            if not cid or not src.exists():
                continue
            html_text = src.read_text(encoding="utf-8")
            title = extract_chapter_title(html_text) or slugify_to_title(c["url"].split("/")[-1]) or cid
            chapters.append(Chapter(
                cid=cid,
                title=title,
                source=src,
                url=c.get("url", ""),
            ))
        if chapters:
            result.append(Volume(folder=v["folder"], title=v["title"], chapters=chapters))
    return result


def make_cover_xhtml(cover_id):
    return f"""<?xml version="1.0" encoding="UTF-8"?>
<!DOCTYPE html>
<html xmlns="http://www.w3.org/1999/xhtml" xmlns:epub="http://www.idpf.org/2007/ops">
<head>
<meta charset="utf-8"/>
<title>Cover</title>
<style>
body {{ margin: 0; padding: 0; text-align: center; }}
img {{ width: 100%; height: auto; }}
</style>
</head>
<body epub:type="cover">
<img src="{cover_id}" alt="cover"/>
</body>
</html>"""


def make_title_xhtml(meta):
    desc = html.escape(meta.description)
    return f"""<?xml version="1.0" encoding="UTF-8"?>
<!DOCTYPE html>
<html xmlns="http://www.w3.org/1999/xhtml">
<head>
<meta charset="utf-8"/>
<title>{html.escape(meta.title)}</title>
<style>
body {{ font-family: Georgia, serif; margin: 2em; line-height: 1.6; }}
h1 {{ margin-bottom: 0.2em; }}
.authors {{ color: #555; margin-bottom: 1.5em; }}
.description {{ text-align: justify; }}
</style>
</head>
<body>
<h1>{html.escape(meta.title)}</h1>
<div class="authors">
<p><strong>Tac gia:</strong> {html.escape(meta.author or 'Khong ro')}</p>
<p><strong>Hoa si:</strong> {html.escape(meta.artist or 'Khong ro')}</p>
<p><strong>Tinh trang:</strong> {html.escape(meta.status or 'Khong ro')}</p>
<p><strong>The loai:</strong> {html.escape(meta.genres or 'Khong ro')}</p>
</div>
<div class="description">
<p>{desc}</p>
</div>
</body>
</html>"""


def make_chapter_xhtml(chapter, meta, body=None):
    if body is None:
        body = clean_chapter_content(chapter.source.read_text(encoding="utf-8"))
    if not body:
        body = "<p>(Noi dung trong)</p>"
    return f"""<?xml version="1.0" encoding="UTF-8"?>
<!DOCTYPE html>
<html xmlns="http://www.w3.org/1999/xhtml">
<head>
<meta charset="utf-8"/>
<title>{html.escape(chapter.title)}</title>
<style>
body {{ font-family: Georgia, serif; margin: 1em; line-height: 1.7; }}
h2 {{ text-align: center; margin-bottom: 1em; }}
p {{ margin: 0.8em 0; text-align: justify; text-indent: 1.5em; }}
p:first-of-type {{ text-indent: 0; }}
img {{ max-width: 100%; display: block; margin: 1em auto; }}
</style>
</head>
<body>
<h2>{html.escape(chapter.title)}</h2>
{body}
</body>
</html>"""


def make_nav_xhtml(volumes, meta):
    toc_items = []
    for vol in volumes:
        toc_items.append(f'<li><span>{html.escape(vol.title)}</span>')
        toc_items.append('<ol>')
        for ch in vol.chapters:
            toc_items.append(f'<li><a href="chapters/{vol.folder}/{ch.cid}.xhtml">{html.escape(ch.title)}</a></li>')
        toc_items.append('</ol></li>')
    toc = "\n".join(toc_items)
    return f"""<?xml version="1.0" encoding="UTF-8"?>
<!DOCTYPE html>
<html xmlns="http://www.w3.org/1999/xhtml" xmlns:epub="http://www.idpf.org/2007/ops">
<head>
<meta charset="utf-8"/>
<title>Table of Contents</title>
</head>
<body epub:type="frontmatter">
<nav epub:type="toc" id="toc">
<h2>Muc luc</h2>
<ol>
<li><a href="title.xhtml">Thong tin truyen</a></li>
{toc}
</ol>
</nav>
</body>
</html>"""


def make_ncx(volumes, meta, book_uuid):
    items = ['<navPoint id="nav-title" playOrder="1"><navLabel><text>Thong tin truyen</text></navLabel><content src="title.xhtml"/></navPoint>']
    order = 2
    for vol in volumes:
        items.append(f'<navPoint id="nav-vol-{vol.folder}" playOrder="{order}"><navLabel><text>{html.escape(vol.title)}</text></navLabel><content src="chapters/{vol.folder}/vol.xhtml"/>')
        order += 1
        for ch in vol.chapters:
            items.append(f'<navPoint id="nav-{ch.cid}" playOrder="{order}"><navLabel><text>{html.escape(ch.title)}</text></navLabel><content src="chapters/{vol.folder}/{ch.cid}.xhtml"/></navPoint>')
            order += 1
        items.append('</navPoint>')
    return f"""<?xml version="1.0" encoding="UTF-8"?>
<ncx xmlns="http://www.daisy.org/z3986/2005/ncx/" version="2005-1">
<head>
<meta name="dtb:uid" content="{book_uuid}"/>
<meta name="dtb:depth" content="2"/>
<meta name="dtb:totalPageCount" content="0"/>
<meta name="dtb:maxPageNumber" content="0"/>
</head>
<docTitle><text>{html.escape(meta.title)}</text></docTitle>
<navMap>
{''.join(items)}
</navMap>
</ncx>"""


STYLE_CSS = """body {
    font-family: Georgia, "Times New Roman", serif;
    font-size: 1em;
    line-height: 1.7;
    margin: 0.5em;
}
h1, h2, h3 { text-align: center; font-weight: bold; }
p { text-align: justify; text-indent: 1.5em; margin: 0.6em 0; }
p:first-of-type { text-indent: 0; }
img { max-width: 100%; display: block; margin: 1em auto; }
"""


EPUB_VALIDATOR_VERSION = 1
EPUB_MIMETYPE = b"application/epub+zip"


@dataclass(frozen=True)
class EpubValidationResult:
    path: str
    valid: bool
    error: str = ""
    size: int = 0
    sha256: str = ""
    validator_version: int = EPUB_VALIDATOR_VERSION

    def as_dict(self) -> dict:
        return {
            "valid": self.valid,
            "error": self.error,
            "size": self.size,
            "sha256": self.sha256,
            "validator_version": self.validator_version,
            "validated_at": now_iso(),
        }


def _file_sha256(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as source:
        while True:
            chunk = source.read(1024 * 1024)
            if not chunk:
                return digest.hexdigest()
            digest.update(chunk)


def _safe_epub_member(base: str, href: str) -> str:
    if not href or "\\" in href:
        raise ValueError(f"unsafe EPUB href: {href!r}")
    joined = posixpath.normpath(
        posixpath.join(posixpath.dirname(base), href)
    )
    if (
        joined.startswith("../")
        or joined == ".."
        or joined.startswith("/")
        or PurePosixPath(joined).is_absolute()
    ):
        raise ValueError(f"unsafe EPUB href: {href!r}")
    return joined


def validate_epub_artifact(path: Path | str) -> EpubValidationResult:
    artifact = Path(path)
    size = artifact.stat().st_size if artifact.is_file() else 0
    digest = _file_sha256(artifact) if artifact.is_file() else ""

    def invalid(message: str) -> EpubValidationResult:
        return EpubValidationResult(
            path=str(artifact),
            valid=False,
            error=message,
            size=size,
            sha256=digest,
        )

    if not artifact.is_file():
        return invalid("artifact is missing")
    if not zipfile.is_zipfile(artifact):
        return invalid("artifact is not a ZIP file")
    try:
        with zipfile.ZipFile(artifact, "r") as archive:
            infos = archive.infolist()
            if not infos:
                return invalid("EPUB archive is empty")
            names = [info.filename for info in infos]
            if len(names) != len(set(names)):
                return invalid("EPUB contains duplicate member names")
            first = infos[0]
            if first.filename != "mimetype":
                return invalid("mimetype is not the first EPUB member")
            if first.compress_type != zipfile.ZIP_STORED:
                return invalid("mimetype is compressed")
            if archive.read("mimetype") != EPUB_MIMETYPE:
                return invalid("mimetype has invalid content")
            bad_member = archive.testzip()
            if bad_member is not None:
                return invalid(f"ZIP CRC failed for {bad_member}")
            if "META-INF/container.xml" not in names:
                return invalid("missing META-INF/container.xml")

            container = ET.fromstring(
                archive.read("META-INF/container.xml")
            )
            rootfile = container.find(
                ".//{urn:oasis:names:tc:opendocument:xmlns:container}"
                "rootfile"
            )
            if rootfile is None:
                return invalid("container.xml has no rootfile")
            opf_path = rootfile.attrib.get("full-path", "")
            if _safe_epub_member("", opf_path) != opf_path:
                return invalid("container rootfile path is not normalized")
            if opf_path not in names:
                return invalid(f"missing package document: {opf_path}")

            opf_root = ET.fromstring(archive.read(opf_path))
            opf_namespace = "{http://www.idpf.org/2007/opf}"
            metadata = opf_root.find(f"{opf_namespace}metadata")
            manifest = opf_root.find(f"{opf_namespace}manifest")
            spine = opf_root.find(f"{opf_namespace}spine")
            if metadata is None or manifest is None or spine is None:
                return invalid(
                    "package document lacks metadata, manifest, or spine"
                )
            modified_values = [
                (meta.text or "").strip()
                for meta in metadata.findall(f"{opf_namespace}meta")
                if meta.attrib.get("property") == "dcterms:modified"
            ]
            if len(modified_values) != 1:
                return invalid(
                    "package must contain exactly one dcterms:modified"
                )
            modified = modified_values[0]
            if not re.fullmatch(
                r"\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}Z",
                modified,
            ):
                return invalid("dcterms:modified must be an exact UTC timestamp")
            manifest_ids = {}
            nav_targets = []
            for item in manifest.findall(f"{opf_namespace}item"):
                item_id = item.attrib.get("id", "")
                href = item.attrib.get("href", "")
                if not item_id or item_id in manifest_ids:
                    return invalid("manifest has missing or duplicate id")
                target = _safe_epub_member(opf_path, href)
                if target not in names:
                    return invalid(f"missing manifest target: {target}")
                manifest_ids[item_id] = target
                if "nav" in item.attrib.get("properties", "").split():
                    nav_targets.append(target)
            if not nav_targets:
                return invalid("manifest has no EPUB navigation document")
            for itemref in spine.findall(f"{opf_namespace}itemref"):
                idref = itemref.attrib.get("idref", "")
                if not idref or idref not in manifest_ids:
                    return invalid(f"spine references unknown id: {idref}")

            xml_suffixes = (".xml", ".opf", ".xhtml", ".ncx")
            for name in names:
                if name.lower().endswith(xml_suffixes):
                    try:
                        ET.fromstring(archive.read(name))
                    except ET.ParseError as exc:
                        return invalid(f"malformed XML/XHTML {name}: {exc}")
    except (
        OSError,
        KeyError,
        RuntimeError,
        ValueError,
        zipfile.BadZipFile,
        ET.ParseError,
    ) as exc:
        return invalid(str(exc))
    return EpubValidationResult(
        path=str(artifact),
        valid=True,
        size=size,
        sha256=digest,
    )


def _write_epub_archive(series_dir, meta, volumes, output,
                        image_results: ImageResults,
                        series_url: str = ""):
    if _stop:
        raise StopRequested()
    book_uuid = str(uuid.uuid5(uuid.NAMESPACE_URL, f"https://{DOMAIN_HOST}/truyen/{series_dir.name}"))

    with zipfile.ZipFile(output, "w", compression=zipfile.ZIP_DEFLATED) as zf:
        zf.writestr("mimetype", "application/epub+zip", compress_type=zipfile.ZIP_STORED)
        zf.writestr("META-INF/container.xml", """<?xml version="1.0" encoding="UTF-8"?>
<container version="1.0" xmlns="urn:oasis:names:tc:opendocument:xmlns:container">
<rootfiles>
<rootfile full-path="OEBPS/content.opf" media-type="application/oebps-package+xml"/>
</rootfiles>
</container>""")
        zf.writestr("OEBPS/style.css", STYLE_CSS)
        zf.writestr("OEBPS/title.xhtml", make_title_xhtml(meta).encode("utf-8"))

        digest_assets = {}
        manifest_items = [
            ("item-title", "title.xhtml", "application/xhtml+xml"),
            ("item-nav", "nav.xhtml", "application/xhtml+xml",
             'properties="nav"'),
            ("item-ncx", "toc.ncx", "application/x-dtbncx+xml"),
            ("item-style", "style.css", "text/css"),
        ]

        def ensure_asset(entry, *, cover=False):
            digest = _cached_image_digest(entry)
            existing = digest_assets.get(digest)
            if existing is not None:
                href, _item_id = existing
                return href
            ext = IMAGE_MEDIA_EXTENSIONS[entry.media_type]
            href = f"images/img-{digest}.{ext}"
            item_id = "item-cover-image" if cover else f"img-{digest}"
            _write_cached_image(zf, f"OEBPS/{href}", entry)
            if cover:
                manifest_items.append((
                    item_id, href, entry.media_type,
                    'properties="cover-image"',
                ))
            else:
                manifest_items.append((item_id, href, entry.media_type))
            digest_assets[digest] = (href, item_id)
            return href

        cover_base_url = (
            series_url
            or f"{DOMAIN}/truyen/{series_dir.name}"
        )
        cover_entry = (
            image_results.lookup(meta.cover_url, base_url=cover_base_url)
            if meta.cover_url else None
        )
        if cover_entry is not None and cover_entry.ok:
            cover_href = ensure_asset(cover_entry, cover=True)
            zf.writestr(
                "OEBPS/cover.xhtml",
                make_cover_xhtml(cover_href).encode("utf-8"),
            )
            manifest_items.insert(
                0,
                ("item-cover", "cover.xhtml", "application/xhtml+xml"),
            )
            spine_items = ["item-cover", "item-title", "item-nav"]
        else:
            spine_items = ["item-title", "item-nav"]

        cover_meta = (
            '<meta name="cover" content="item-cover-image"/>'
            if cover_entry is not None and cover_entry.ok
            else ""
        )

        for vol in volumes:
            vol_html = f"""<?xml version="1.0" encoding="UTF-8"?>
<!DOCTYPE html>
<html xmlns="http://www.w3.org/1999/xhtml">
<head><meta charset="utf-8"/><title>{html.escape(vol.title)}</title></head>
<body><h1>{html.escape(vol.title)}</h1></body>
</html>"""
            vol_path = f"chapters/{vol.folder}/vol.xhtml"
            zf.writestr(f"OEBPS/{vol_path}", vol_html.encode("utf-8"))
            vol_id = f"vol-{vol.folder}"
            manifest_items.append((vol_id, vol_path, 'application/xhtml+xml'))
            spine_items.append(vol_id)
            for ch in vol.chapters:
                ch_path = f"chapters/{vol.folder}/{ch.cid}.xhtml"
                body = clean_chapter_content(ch.source.read_text(encoding="utf-8"))
                base_url = ch.url or (DOMAIN + "/")
                body = _rewrite_chapter_images(
                    body, image_results, ensure_asset, base_url,
                )
                chapter_xhtml = make_chapter_xhtml(ch, meta, body=body)
                zf.writestr(f"OEBPS/{ch_path}", chapter_xhtml.encode("utf-8"))
                ch_id = f"ch-{ch.cid}"
                manifest_items.append((ch_id, ch_path, 'application/xhtml+xml'))
                spine_items.append(ch_id)

        zf.writestr("OEBPS/nav.xhtml", make_nav_xhtml(volumes, meta).encode("utf-8"))
        zf.writestr("OEBPS/toc.ncx", make_ncx(volumes, meta, f"urn:uuid:{book_uuid}").encode("utf-8"))

        subjects = "\n".join(f'<dc:subject>{html.escape(g.strip())}</dc:subject>' for g in meta.genres.split("|") if g.strip())
        creator = f'<dc:creator>{html.escape(meta.author)}</dc:creator>' if meta.author else ""
        contributor = f'<dc:contributor id="artist">{html.escape(meta.artist)}</dc:contributor>' if meta.artist else ""
        description = f'<dc:description>{html.escape(meta.description)}</dc:description>' if meta.description else ""
        modified_at = (
            datetime.datetime.now(datetime.timezone.utc)
            .replace(microsecond=0)
            .isoformat()
            .replace("+00:00", "Z")
        )

        manifest_lines = []
        for item in manifest_items:
            if len(item) == 3:
                iid, href, mtype = item
                manifest_lines.append(f'<item id="{iid}" href="{href}" media-type="{mtype}"/>')
            else:
                iid, href, mtype, props = item
                manifest_lines.append(f'<item id="{iid}" href="{href}" media-type="{mtype}" {props}/>')
        manifest_lines_joined = "\n".join(manifest_lines)
        spine_lines = "\n".join(f'<itemref idref="{sid}"/>' for sid in spine_items)

        opf = f"""<?xml version="1.0" encoding="UTF-8"?>
<package xmlns="http://www.idpf.org/2007/opf" version="3.0" unique-identifier="book-id">
<metadata xmlns:dc="http://purl.org/dc/elements/1.1/">
<dc:identifier id="book-id">urn:uuid:{book_uuid}</dc:identifier>
<dc:title>{html.escape(meta.title)}</dc:title>
{creator}
{contributor}
{description}
{subjects}
<dc:language>vi</dc:language>
<dc:publisher>hako.vn</dc:publisher>
<dc:date>{datetime.datetime.now().isoformat()}</dc:date>
<dc:rights>{html.escape(meta.status or 'Khong ro')}</dc:rights>
<meta property="dcterms:modified">{modified_at}</meta>
<meta property="rendition:layout">reflowable</meta>
{cover_meta}
</metadata>
<manifest>
{manifest_lines_joined}
</manifest>
<spine toc="item-ncx">
{spine_lines}
</spine>
</package>"""
        zf.writestr("OEBPS/content.opf", opf.encode("utf-8"))


def _fsync_directory(path: Path) -> None:
    flags = os.O_RDONLY | getattr(os, "O_DIRECTORY", 0)
    descriptor = os.open(path, flags)
    try:
        os.fsync(descriptor)
    finally:
        os.close(descriptor)


def build_epub(series_dir, meta, volumes, output,
               image_results: ImageResults, series_url: str = ""):
    """Build, validate, and atomically commit an EPUB without touching old final."""
    final_path = Path(output)
    final_path.parent.mkdir(parents=True, exist_ok=True)
    # Truncate the staging name: hako slugs can be ~150+ chars and the
    # pid/uuid suffix must never push the total over the 255-byte ext4
    # filename limit (OSError 36: File name too long).
    staging = final_path.parent / (
        f".{final_path.name[:200]}.part.{os.getpid()}.{uuid.uuid4().hex[:8]}"
    )
    try:
        _write_epub_archive(
            series_dir,
            meta,
            volumes,
            staging,
            image_results,
            series_url=series_url,
        )
        validation = validate_epub_artifact(staging)
        if not validation.valid:
            raise RuntimeError(
                f"EPUB validation failed for {final_path.name}: "
                f"{validation.error}"
            )
        with staging.open("rb") as artifact:
            os.fsync(artifact.fileno())
        os.replace(staging, final_path)
        _fsync_directory(final_path.parent)
        return EpubValidationResult(
            path=str(final_path),
            valid=True,
            size=validation.size,
            sha256=validation.sha256,
        )
    finally:
        try:
            staging.unlink()
        except FileNotFoundError:
            pass


# ---------------------------------------------------------------------------
# Per-series pipeline
# ---------------------------------------------------------------------------

def load_series_progress(series_dir, series_url):
    path = series_dir / ".progress.json"
    if path.exists():
        try:
            return json.loads(path.read_text(encoding="utf-8"))
        except Exception:
            pass
    return {"series_url": series_url, "volumes": [], "completed": {}, "failed": []}


@dataclass(frozen=True)
class ChapterWorkItem:
    volume: dict
    chapter: dict
    cid: str
    rel_path: str
    target: Path
    index: int
    resume: bool


def _prepare_chapter_for_images(html_text: str) -> str:
    body = clean_chapter_content(html_text)
    if not body:
        raise ValueError("Chapter has no valid cleaned content")
    return body


def _run_chapter_producers(
        items, total, concurrency, session, progress, progress_path,
        image_pipeline):
    lock = threading.Lock()

    def persist_failure(item, exc):
        with lock:
            progress["failed"] = [
                failed for failed in progress.get("failed", [])
                if failed.get("id") != item.cid
            ]
            progress["failed"].append({
                "id": item.cid,
                "url": item.chapter["url"],
                "error": str(exc),
                "ts": now_iso(),
            })
            atomic_write_json(progress_path, progress)

    def persist_success(item):
        with lock:
            progress["completed"][item.cid] = item.rel_path
            progress["failed"] = [
                failed for failed in progress.get("failed", [])
                if failed.get("id") != item.cid
            ]
            atomic_write_json(progress_path, progress)

    def remove_invalid_resume(item):
        with lock:
            if item.cid in progress["completed"]:
                progress["completed"].pop(item.cid, None)
                atomic_write_json(progress_path, progress)

    def worker(item):
        try:
            if image_pipeline.cancel_event.is_set():
                raise ImagePipelineCancelled()
            html_text = None
            resume = item.resume
            if resume:
                try:
                    html_text = item.target.read_text(encoding="utf-8")
                    body = _prepare_chapter_for_images(html_text)
                except Exception:
                    remove_invalid_resume(item)
                    resume = False
            if not resume:
                remove_invalid_resume(item)
                html_text = fetch_chapter(session, item.chapter["url"])
                body = _prepare_chapter_for_images(html_text)
                item.target.parent.mkdir(parents=True, exist_ok=True)
                item.target.write_text(html_text, encoding="utf-8")
                persist_success(item)
        except (StopRequested, ImagePipelineCancelled):
            image_pipeline.cancel()
            raise
        except Exception as exc:
            persist_failure(item, exc)
            image_pipeline.cancel()
            raise

        try:
            if image_pipeline.cancel_event.is_set():
                raise ImagePipelineCancelled()
            image_pipeline.submit_cleaned_chapter(
                body,
                item.cid,
                base_url=item.chapter["url"],
            )
        except (StopRequested, ImagePipelineCancelled):
            image_pipeline.cancel()
            raise
        except Exception:
            image_pipeline.cancel()
            raise

    executor = concurrent.futures.ThreadPoolExecutor(
        max_workers=max(1, concurrency)
    )
    futures = []
    try:
        try:
            for item in items:
                futures.append(executor.submit(worker, item))
        except BaseException:
            image_pipeline.cancel()
            for future in futures:
                future.cancel()
            raise
        done, pending = concurrent.futures.wait(
            futures,
            return_when=concurrent.futures.FIRST_EXCEPTION,
        )
        error = None
        for future in done:
            try:
                future.result()
            except StopRequested as exc:
                error = exc
                break
            except ImagePipelineCancelled:
                continue
            except Exception as exc:
                if error is None:
                    error = exc
        if error is not None:
            image_pipeline.cancel()
            for future in pending:
                future.cancel()
        executor.shutdown(wait=True, cancel_futures=True)
        stop_error = None
        ordinary_error = error
        for future in futures:
            if future.cancelled():
                continue
            try:
                future.result()
            except StopRequested as exc:
                stop_error = exc
            except ImagePipelineCancelled:
                continue
            except Exception as exc:
                if ordinary_error is None:
                    ordinary_error = exc
        if stop_error is not None:
            raise stop_error
        if ordinary_error is not None:
            raise ordinary_error
    finally:
        executor.shutdown(wait=True, cancel_futures=True)


def process_series(session, series_url, output_dir,
                   intersect_mode=False, categories=None,
                   concurrency=1, proxy_url="",
                   catalog_file: Path | None = None,
                   update_catalog: bool = True,
                   image_workers: int = 8,
                   image_memory_mib: int = 64,
                   force_recrawl: bool = False):
    slug = series_slug(series_url)
    series_dir = CHAPTERS_DIR / slug
    progress_path = series_dir / ".progress.json"

    log.info("=== Series %s ===", slug)
    log.info("Fetching detail page: %s", series_url)
    detail_html = fetch_page(session, series_url)

    meta = SeriesMeta(**parse_detail(detail_html))
    log.info("Title: %s | Author: %s | Artist: %s", meta.title, meta.author or "?", meta.artist or "?")

    with ImagePrefetchPipeline(
        image_workers,
        image_memory_mib,
        session,
        CHAPTERS_DIR,
    ) as image_pipeline:
        if meta.cover_url:
            image_pipeline.submit_url(
                meta.cover_url,
                "cover",
                base_url=series_url,
            )

        if intersect_mode and categories:
            if not _genres_match_all(meta.genres, categories):
                log.info("Skip %s -- genres missing required tags", slug)
                if update_catalog:
                    catalog_mark_meta_only(
                        slug, meta, series_url=series_url, categories=categories,
                        path=catalog_file, crawl_status="skipped_genre",
                    )
                raise SeriesSkipped(f"missing required tag(s) from {categories}")

        volumes = discover_volumes(detail_html)
        total = sum(len(v["chapters"]) for v in volumes)
        log.info("Discovered %d volume(s), %d chapter(s).", len(volumes), total)

        if update_catalog:
            catalog_mark_meta_only(
                slug, meta, series_url=series_url,
                volumes=len(volumes), chapters=total,
                categories=categories, path=catalog_file,
            )

        series_dir.mkdir(parents=True, exist_ok=True)

        progress = (
            {
                "series_url": series_url,
                "volumes": [],
                "completed": {},
                "failed": [],
            }
            if force_recrawl
            else load_series_progress(series_dir, series_url)
        )
        progress["series_url"] = series_url
        progress["volumes"] = volumes
        atomic_write_json(progress_path, progress)

        items = []
        idx = 0
        for vol in volumes:
            vol_dir = series_dir / vol["folder"]
            for ch in vol["chapters"]:
                idx += 1
                cid = ch["id"]
                rel_path = f"{vol['folder']}/{cid}.html"
                target = vol_dir / f"{cid}.html"
                items.append(ChapterWorkItem(
                    volume=vol,
                    chapter=ch,
                    cid=cid,
                    rel_path=rel_path,
                    target=target,
                    index=idx,
                    resume=(
                        not force_recrawl
                        and
                        progress["completed"].get(cid) == rel_path
                        and target.exists()
                    ),
                ))

        _run_chapter_producers(
            items, total, concurrency, session, progress,
            progress_path, image_pipeline,
        )
        image_results = image_pipeline.finish()
        epub_volumes = build_epub_volumes(series_dir, volumes)
        if not epub_volumes:
            raise RuntimeError(f"No downloaded chapters for {slug}")
        if _stop:
            raise StopRequested()
        output = output_dir / f"{slug}.epub"
        output_dir.mkdir(parents=True, exist_ok=True)
        build_epub(
            series_dir, meta, epub_volumes, output, image_results,
            series_url=series_url,
        )
        if _stop:
            raise StopRequested()

    log.info("Wrote %s (%s bytes)", output, f"{output.stat().st_size:,}")

    if update_catalog:
        catalog_mark_crawled(
            slug, meta, output.name, series_url=series_url,
            volumes=len(volumes), chapters=total,
            categories=categories, output_dir=output_dir,
            path=catalog_file,
        )
    return output.name


# ---------------------------------------------------------------------------
# Modes
# ---------------------------------------------------------------------------

def write_failed_txt(output_dir, failed_urls):
    path = output_dir / "failed.txt"
    output_dir.mkdir(parents=True, exist_ok=True)
    if failed_urls:
        atomic_write_text(path, "\n".join(failed_urls) + "\n")
    elif path.exists():
        atomic_write_text(path, "")


def run_explicit(session, series_urls, output_dir,
                 chapter_workers=DEFAULT_CHAPTER_WORKERS, proxy_url="",
                 lease: "CkeyProxyLease | None" = None, cred=None,
                 profile_dir: Path | None = None, headless: bool = True,
                 catalog_file: Path | None = None, force_recrawl: bool = False,
                 image_workers: int = DEFAULT_IMAGE_WORKERS,
                 image_memory_mib: int = DEFAULT_IMAGE_MEMORY_MIB):
    try:
        failed = []
        for i, url in enumerate(series_urls, start=1):
            slug = series_slug(url)
            skip, reason = catalog_should_skip(
                slug, output_dir, catalog_file=catalog_file, force=force_recrawl,
            )
            if skip:
                log.info("[%d/%d] Skipping %s -- %s", i, len(series_urls), slug, reason)
                continue

            if lease is not None and lease.needs_refresh():
                log.info("ckey soft-refresh before %s (age=%.0fs)", slug, lease.age_sec)
                session, proxy_url = rebuild_session(
                    lease=lease, force_lease=False, cred=cred,
                    profile_dir=profile_dir, headless=headless,
                    previous_session=session,
                    chapter_workers=chapter_workers,
                )

            log.info("[%d/%d] Processing %s", i, len(series_urls), url)
            try:
                process_series(session, url, output_dir,
                               concurrency=chapter_workers, proxy_url=proxy_url,
                               catalog_file=catalog_file,
                               image_workers=image_workers,
                               image_memory_mib=image_memory_mib,
                               force_recrawl=force_recrawl)
            except StopRequested:
                write_failed_txt(output_dir, failed)
                raise
            except Exception as e:
                if lease is not None and is_proxy_or_cf_error(e):
                    log.warning("CF/proxy error on %s (%s) -- force refresh + retry once",
                                slug, e)
                    try:
                        session, proxy_url = rebuild_session(
                            lease=lease, force_lease=True, cred=cred,
                            profile_dir=profile_dir, headless=headless,
                            previous_session=session,
                            chapter_workers=chapter_workers,
                        )
                        process_series(session, url, output_dir,
                                       concurrency=chapter_workers, proxy_url=proxy_url,
                                       catalog_file=catalog_file,
                                       image_workers=image_workers,
                                       image_memory_mib=image_memory_mib,
                                       force_recrawl=force_recrawl)
                    except StopRequested:
                        write_failed_txt(output_dir, failed)
                        raise
                    except Exception as e2:
                        log.error("Series %s FAILED after retry: %s", slug, e2)
                        catalog_mark_failed(slug, e2, series_url=url, path=catalog_file)
                        failed.append(url)
                else:
                    log.error("Series %s FAILED: %s", slug, e)
                    catalog_mark_failed(slug, e, series_url=url, path=catalog_file)
                    failed.append(url)
            if _stop:
                write_failed_txt(output_dir, failed)
                raise StopRequested()
        write_failed_txt(output_dir, failed)
        log.info("Explicit run done. Failed: %d/%d.", len(failed), len(series_urls))
        return EXIT_PARTIAL_FAILURE if failed else EXIT_SUCCESS

    finally:
        try:
            session.close()
        except Exception as exc:
            log.warning(
                "Failed to close final HTTPX client in run_explicit: %s", exc,
            )

class StateCorruptionError(RuntimeError):
    pass


@contextmanager
def _state_file_lock(state_path: Path):
    import fcntl

    path = Path(state_path)
    lock_path = path.parent / f".{path.name}.lock"
    lock_path.parent.mkdir(parents=True, exist_ok=True)
    with lock_path.open("a+", encoding="utf-8") as lock_file:
        os.chmod(lock_path, 0o600)
        fcntl.flock(lock_file.fileno(), fcntl.LOCK_EX)
        try:
            yield
        finally:
            fcntl.flock(lock_file.fileno(), fcntl.LOCK_UN)


def load_state(state_path):
    path = Path(state_path)
    if not path.exists():
        return {}
    try:
        state = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, UnicodeError, json.JSONDecodeError) as exc:
        raise StateCorruptionError(
            f"State file is corrupt and was not overwritten: {path}: {exc}"
        ) from exc
    if not isinstance(state, dict):
        raise StateCorruptionError(
            f"State file root must be an object: {path}"
        )
    return state


def update_state(state_path: Path, mutator) -> dict:
    """Lock a complete state read-modify-write transaction."""
    path = Path(state_path)
    with _state_file_lock(path):
        state = load_state(path)
        replacement = mutator(state)
        if replacement is not None:
            if not isinstance(replacement, dict):
                raise TypeError("state mutator must return dict or None")
            state = replacement
        state["updated_at"] = now_iso()
        atomic_write_json(path, state)
        return state


def record_series_terminal_state(
        state_path: Path, slug: str, terminal: str, *,
        value: str = "", error: str = "", url: str = "",
        worker: int | None = None,
        validation: EpubValidationResult | dict | None = None) -> dict:
    if terminal not in {"completed", "skipped", "failed"}:
        raise ValueError(f"Unknown terminal state: {terminal}")

    def mutate(state):
        state.setdefault("completed", {}).pop(slug, None)
        state.setdefault("skipped", {}).pop(slug, None)
        state.setdefault("failed", [])
        state["failed"] = [
            item for item in state["failed"]
            if item.get("slug") != slug
        ]
        if terminal == "completed":
            state["completed"][slug] = value or f"{slug}.epub"
        elif terminal == "skipped":
            state["skipped"][slug] = value
        else:
            item = {
                "slug": slug,
                "url": url,
                "error": str(error),
                "ts": now_iso(),
            }
            if worker is not None:
                item["worker"] = worker
            state["failed"].append(item)
        if validation is not None:
            if isinstance(validation, EpubValidationResult):
                validation_data = validation.as_dict()
            else:
                validation_data = dict(validation)
            state.setdefault("artifact_validation", {})[slug] = (
                validation_data
            )
        elif terminal != "completed":
            _clear_state_artifact_validation(state, slug)

    return update_state(Path(state_path), mutate)


def _touch_state(state_path: Path) -> dict:
    return update_state(Path(state_path), lambda _state: None)


def _record_invalid_completed_marker(
        state_path: Path, slug: str,
        validation: EpubValidationResult) -> dict:
    def mutate(state):
        state.setdefault("completed", {}).pop(slug, None)
        _set_state_artifact_validation(state, slug, validation)

    return update_state(Path(state_path), mutate)


def _validated_completed_artifact(
        output_dir: Path, slug: str, epub_hint: str = ""
        ) -> EpubValidationResult:
    name = f"{slug}.epub"
    for base in (Path(output_dir), REPO_ROOT):
        candidate = (base / name).resolve()
        if not _path_is_within(candidate, (base,)):
            continue
        validation = validate_epub_artifact(candidate)
        if validation.valid:
            return validation
    return validate_epub_artifact(Path(output_dir) / name)


def _set_state_artifact_validation(
        state: dict, slug: str, validation: EpubValidationResult) -> None:
    state.setdefault("artifact_validation", {})[slug] = (
        validation.as_dict()
    )


def _clear_state_artifact_validation(state: dict, slug: str) -> None:
    validations = state.get("artifact_validation")
    if isinstance(validations, dict):
        validations.pop(slug, None)


def _dry_run_print(series_list, categories, intersect):
    """Print discovered series list without crawling."""
    mode = "intersection" if intersect else "union"
    cat_label = "+".join(sorted(categories)) if len(categories) > 1 else (categories[0] if categories else "all")
    print()
    print("=" * 80)
    print(f"DRY RUN -- category={cat_label}  mode={mode}  total={len(series_list)}")
    print("=" * 80)
    print(f"{'#':>5}  {'slug':<70}  {'title'}")
    print("-" * 80)
    for i, item in enumerate(series_list, start=1):
        slug = series_slug(item["url"])
        title = item.get("title", "")[:50]
        print(f"{i:>5}  {slug:<70}  {title}")
    print("-" * 80)
    print(f"Total: {len(series_list)} series")
    print()


def run_category(session, categories, intersect, max_n, output_dir,
                 dry_run=False, chapter_workers=DEFAULT_CHAPTER_WORKERS, proxy_url="",
                 lease: "CkeyProxyLease | None" = None, cred=None,
                 profile_dir: Path | None = None, headless: bool = True,
                 catalog_file: Path | None = None, force_recrawl: bool = False,
                 image_workers: int = DEFAULT_IMAGE_WORKERS,
                 image_memory_mib: int = DEFAULT_IMAGE_MEMORY_MIB):
    try:
        state_path = state_path_for(categories)
        state = load_state(state_path)
        if not _state_matches_input(state, categories, intersect):
            state = _create_state(categories, intersect)
            atomic_write_json(state_path, state)
        log.info("State file: %s", state_path)

        if not state.get("listing_done"):
            _discover_all_categories(session, state, state_path, categories, intersect)
        else:
            log.info("Resuming with %d discovered series.", len(state.get("series_urls", [])))

        state = load_state(state_path)
        series_list = state["series_urls"]
        if max_n is not None:
            series_list = series_list[:max_n]
            log.info("Capping at --max %d series.", max_n)

        # Dry-run: print series list and exit (no crawling).
        if dry_run:
            _dry_run_print(series_list, categories, intersect)
            return 0

        completed = state.setdefault("completed", {})
        failed_urls = []
        processed = 0
        for i, item in enumerate(series_list, start=1):
            url = item["url"]
            slug = series_slug(url)
            if slug in completed and not force_recrawl:
                validation = _validated_completed_artifact(
                    output_dir, slug, completed.get(slug, ""),
                )
                if validation.valid:
                    log.info(
                        "[%d/%d] Skipping %s -- validated completed artifact.",
                        i,
                        len(series_list),
                        slug,
                    )
                    record_series_terminal_state(
                        state_path,
                        slug,
                        "completed",
                        value=completed.get(slug, f"{slug}.epub"),
                        validation=validation,
                    )
                    continue
                log.warning(
                    "[%d/%d] Completed marker for %s is stale: %s; recrawling.",
                    i,
                    len(series_list),
                    slug,
                    validation.error,
                )
                _record_invalid_completed_marker(
                    state_path, slug, validation,
                )
                completed.pop(slug, None)

            skip, reason = catalog_should_skip(
                slug, output_dir, catalog_file=catalog_file, force=force_recrawl,
            )
            if skip:
                log.info("[%d/%d] Skipping %s -- %s", i, len(series_list), slug, reason)
                # Mirror into this category state so re-runs stay cheap
                cat = load_catalog(catalog_file)
                entry = cat.get("series", {}).get(slug) or {}
                epub_hint = entry.get("epub") or f"{slug}.epub"
                validation = _validated_completed_artifact(
                    output_dir, slug, epub_hint,
                )
                record_series_terminal_state(
                    state_path,
                    slug,
                    "completed",
                    value=Path(epub_hint).name,
                    validation=validation,
                )
                continue

            if lease is not None and lease.needs_refresh():
                log.info("ckey soft-refresh before %s (age=%.0fs)", slug, lease.age_sec)
                session, proxy_url = rebuild_session(
                    lease=lease, force_lease=False, cred=cred,
                    profile_dir=profile_dir, headless=headless,
                    previous_session=session,
                    chapter_workers=chapter_workers,
                )

            log.info("[%d/%d] Processing %s (%s)", i, len(series_list), slug, item.get("title", ""))
            try:
                epub_name = process_series(session, url, output_dir,
                                           intersect_mode=intersect, categories=categories,
                                           concurrency=chapter_workers,
                                           proxy_url=proxy_url,
                                           catalog_file=catalog_file,
                                           image_workers=image_workers,
                                           image_memory_mib=image_memory_mib,
                                           force_recrawl=force_recrawl)
                validation = _validated_completed_artifact(
                    output_dir, slug, epub_name,
                )
                if not validation.valid:
                    raise RuntimeError(
                        f"Completed EPUB failed validation: {validation.error}"
                    )
                record_series_terminal_state(
                    state_path,
                    slug,
                    "completed",
                    value=epub_name,
                    validation=validation,
                )
            except StopRequested:
                _touch_state(state_path)
                write_failed_txt(output_dir, failed_urls)
                raise
            except SeriesSkipped as e:
                log.info("[%d/%d] Skipped %s -- %s", i, len(series_list), slug, e)
                record_series_terminal_state(
                    state_path, slug, "skipped", value=str(e),
                )
            except Exception as e:
                retried = False
                if lease is not None and is_proxy_or_cf_error(e):
                    log.warning("CF/proxy error on %s (%s) -- force refresh + retry once",
                                slug, e)
                    try:
                        session, proxy_url = rebuild_session(
                            lease=lease, force_lease=True, cred=cred,
                            profile_dir=profile_dir, headless=headless,
                            previous_session=session,
                            chapter_workers=chapter_workers,
                        )
                        epub_name = process_series(session, url, output_dir,
                                                   intersect_mode=intersect,
                                                   categories=categories,
                                                   concurrency=chapter_workers,
                                                   proxy_url=proxy_url,
                                                   catalog_file=catalog_file,
                                                   image_workers=image_workers,
                                                   image_memory_mib=image_memory_mib,
                                                   force_recrawl=force_recrawl)
                        validation = _validated_completed_artifact(
                            output_dir, slug, epub_name,
                        )
                        if not validation.valid:
                            raise RuntimeError(
                                "Completed EPUB failed validation: "
                                f"{validation.error}"
                            )
                        record_series_terminal_state(
                            state_path,
                            slug,
                            "completed",
                            value=epub_name,
                            validation=validation,
                        )
                        retried = True
                    except StopRequested:
                        _touch_state(state_path)
                        write_failed_txt(output_dir, failed_urls)
                        raise
                    except SeriesSkipped as se:
                        log.info("[%d/%d] Skipped %s after retry -- %s",
                                 i, len(series_list), slug, se)
                        record_series_terminal_state(
                            state_path,
                            slug,
                            "skipped",
                            value=str(se),
                        )
                        retried = True
                    except Exception as e2:
                        e = e2
                if not retried:
                    log.error("Series %s FAILED: %s", slug, e)
                    catalog_mark_failed(slug, e, series_url=url,
                                        categories=categories, path=catalog_file)
                    record_series_terminal_state(
                        state_path,
                        slug,
                        "failed",
                        error=str(e),
                        url=url,
                    )
                    failed_urls.append(url)
            processed += 1
            write_failed_txt(output_dir, failed_urls)
            if _stop:
                raise StopRequested()

        state = load_state(state_path)
        summary = _coordinator_terminal_summary(
            state, series_list, output_dir,
        )
        write_failed_txt(output_dir, summary["failed_urls"])
        log.info(
            "Category run done. Processed: %d | Completed: %d | Skipped: %d "
            "| Failed: %d | Unaccounted: %d | Conflicts: %d.",
            processed,
            len(summary["completed"]),
            len(summary["skipped"]),
            len(summary["failed"]),
            len(summary["unaccounted"]),
            len(summary["conflicts"]),
        )
        if summary["unaccounted"] or summary["conflicts"]:
            return EXIT_INFRASTRUCTURE
        if summary["failed"]:
            return EXIT_PARTIAL_FAILURE
        return EXIT_SUCCESS


    # ---------------------------------------------------------------------------
    # Listing discovery
    # ---------------------------------------------------------------------------
    finally:
        try:
            session.close()
        except Exception as exc:
            log.warning(
                "Failed to close final HTTPX client in run_category: %s", exc,
            )

def _listing_discovery(session, state, state_path, cat_name, cat_url):
    per_cat_done = state.setdefault("listing_done_per_cat", {})
    per_cat_last = state.setdefault("listing_last_page_per_cat", {})
    per_cat_max = state.setdefault("listing_max_page_per_cat", {})
    per_cat_urls = state.setdefault("series_urls_per_cat", {})

    if per_cat_done.get(cat_name):
        log.info("Listing for '%s' already done: %d series.",
                 cat_name, len(per_cat_urls.get(cat_name, [])))
        return bool(per_cat_urls.get(cat_name))

    start_page = per_cat_last.get(cat_name, 0) + 1
    if start_page == 1:
        log.info("Discovering category listing: %s", cat_url)
        first_html = fetch_page(session, listing_page_url(cat_url, 1))
        last_page = find_last_page(first_html)
        per_cat_last[cat_name] = 1
        per_cat_max[cat_name] = last_page
        per_cat_urls[cat_name] = parse_listing(first_html)
        catalog_record_listing_batch(per_cat_urls[cat_name], cat_name)
        state["updated_at"] = now_iso()
        atomic_write_json(state_path, state)
        log.info("[%s] Total pages: %d. Discovered %d on page 1.",
                 cat_name, last_page, len(per_cat_urls[cat_name]))
    else:
        log.info("[%s] Resuming at page %d.", cat_name, start_page)
        last_page = per_cat_max.get(cat_name)
        if not last_page:
            first_html = fetch_page(session, listing_page_url(cat_url, 1))
            last_page = find_last_page(first_html)
            per_cat_max[cat_name] = last_page
            state["updated_at"] = now_iso()
            atomic_write_json(state_path, state)

    for p in range(start_page + (1 if start_page == 1 else 0), last_page + 1):
        if _stop:
            log.info("[%s] Stop during listing page %d/%d.", cat_name, p, last_page)
            raise StopRequested()
        log.info("[%s] Fetching listing page %d/%d", cat_name, p, last_page)
        page_html = fetch_page(session, listing_page_url(cat_url, p))
        page_items = parse_listing(page_html)
        per_cat_urls.setdefault(cat_name, []).extend(page_items)
        catalog_record_listing_batch(page_items, cat_name)
        per_cat_last[cat_name] = p
        state["updated_at"] = now_iso()
        atomic_write_json(state_path, state)

    seen = set()
    unique = []
    for item in per_cat_urls.get(cat_name, []):
        if item["url"] not in seen:
            seen.add(item["url"])
            unique.append(item)
    per_cat_urls[cat_name] = unique
    per_cat_done[cat_name] = True
    catalog_record_listing_batch(unique, cat_name)
    state["updated_at"] = now_iso()
    atomic_write_json(state_path, state)
    log.info("[%s] Listing complete. %d unique series.", cat_name, len(unique))
    return bool(unique)


def _discover_all_categories(session, state, state_path, categories, intersect):
    for cat in categories:
        cat_url = state["category_urls"][cat]
        _listing_discovery(session, state, state_path, cat, cat_url)
    per_cat = state.get("series_urls_per_cat", {})
    merged = merge_series_urls(per_cat, intersect)
    state["series_urls"] = merged
    state["listing_done"] = True
    state["updated_at"] = now_iso()
    atomic_write_json(state_path, state)
    mode_label = "intersection" if intersect else "union"
    log.info("All listings complete (%s). %d series after merge.", mode_label, len(merged))
    return bool(merged)


# ---------------------------------------------------------------------------
# Concurrency: worker + coordinator
# ---------------------------------------------------------------------------

def partition_slices(items, n):
    if n <= 0:
        raise ValueError("n must be positive")
    total = len(items)
    base = total // n
    extra = total % n
    slices = []
    start = 0
    for i in range(n):
        size = base + (1 if i < extra else 0)
        slices.append(items[start:start + size])
        start += size
    return slices


def run_worker_slice(session, slice_items, state_path, output_dir, worker_index,
                     intersect_mode=False, categories=None,
                     chapter_workers=DEFAULT_CHAPTER_WORKERS, proxy_url="",
                     lease: "CkeyProxyLease | None" = None,
                     cred=None, profile_dir: Path | None = None,
                     headless: bool = True,
                     catalog_file: Path | None = None,
                     force_recrawl: bool = False,
                     image_workers: int = DEFAULT_IMAGE_WORKERS,
                     image_memory_mib: int = DEFAULT_IMAGE_MEMORY_MIB):
    """Process a worker slice. Mutates session/proxy_url when lease refreshes."""
    try:
        tag = f"[w{worker_index}]"
        failed_urls = []
        processed = 0
        for i, item in enumerate(slice_items, start=1):
            url = item["url"]
            slug = series_slug(url)
            state = load_state(state_path)
            completed = state.setdefault("completed", {})
            if slug in completed and not force_recrawl:
                validation = _validated_completed_artifact(
                    output_dir, slug, completed.get(slug, ""),
                )
                if validation.valid:
                    log.info(
                        "%s [%d/%d] Skipping %s -- validated completed "
                        "artifact.",
                        tag,
                        i,
                        len(slice_items),
                        slug,
                    )
                    record_series_terminal_state(
                        state_path,
                        slug,
                        "completed",
                        value=completed.get(slug, f"{slug}.epub"),
                        validation=validation,
                    )
                    continue
                log.warning(
                    "%s [%d/%d] Completed marker for %s is stale: %s; "
                    "recrawling.",
                    tag,
                    i,
                    len(slice_items),
                    slug,
                    validation.error,
                )
                _record_invalid_completed_marker(
                    state_path, slug, validation,
                )

            skip, reason = catalog_should_skip(
                slug, output_dir, catalog_file=catalog_file, force=force_recrawl,
            )
            if skip:
                log.info("%s [%d/%d] Skipping %s -- %s",
                         tag, i, len(slice_items), slug, reason)
                cat = load_catalog(catalog_file)
                entry = cat.get("series", {}).get(slug) or {}
                epub_hint = entry.get("epub") or f"{slug}.epub"
                validation = _validated_completed_artifact(
                    output_dir, slug, epub_hint,
                )
                record_series_terminal_state(
                    state_path,
                    slug,
                    "completed",
                    value=Path(epub_hint).name,
                    validation=validation,
                )
                continue

            # Soft-refresh ckey lease between series (not mid-chapter).
            if lease is not None and lease.needs_refresh():
                log.info("%s ckey soft-refresh before %s (age=%.0fs)",
                         tag, slug, lease.age_sec)
                session, proxy_url = rebuild_session(
                    lease=lease, force_lease=False, cred=cred,
                    profile_dir=profile_dir, headless=headless,
                    previous_session=session,
                    chapter_workers=chapter_workers,
                )

            log.info("%s [%d/%d] Processing %s (%s)",
                     tag, i, len(slice_items), slug, item.get("title", ""))
            try:
                epub_name = process_series(session, url, output_dir,
                                           intersect_mode=intersect_mode,
                                           categories=categories,
                                           concurrency=chapter_workers,
                                           proxy_url=proxy_url,
                                           catalog_file=catalog_file,
                                           image_workers=image_workers,
                                           image_memory_mib=image_memory_mib,
                                           force_recrawl=force_recrawl)
                validation = _validated_completed_artifact(
                    output_dir, slug, epub_name,
                )
                if not validation.valid:
                    raise RuntimeError(
                        f"Completed EPUB failed validation: {validation.error}"
                    )
                record_series_terminal_state(
                    state_path,
                    slug,
                    "completed",
                    value=epub_name,
                    validation=validation,
                )
            except StopRequested:
                _touch_state(state_path)
                raise
            except SeriesSkipped as e:
                log.info("%s [%d/%d] Skipped %s -- %s", tag, i, len(slice_items), slug, e)
                record_series_terminal_state(
                    state_path, slug, "skipped", value=str(e),
                )
            except Exception as e:
                retried = False
                if lease is not None and is_proxy_or_cf_error(e):
                    log.warning(
                        "%s CF/proxy error on %s (%s) -- force refresh + retry once",
                        tag, slug, e,
                    )
                    try:
                        session, proxy_url = rebuild_session(
                            lease=lease, force_lease=True, cred=cred,
                            profile_dir=profile_dir, headless=headless,
                            previous_session=session,
                            chapter_workers=chapter_workers,
                        )
                        epub_name = process_series(session, url, output_dir,
                                                   intersect_mode=intersect_mode,
                                                   categories=categories,
                                                   concurrency=chapter_workers,
                                                   proxy_url=proxy_url,
                                                   catalog_file=catalog_file,
                                                   image_workers=image_workers,
                                                   image_memory_mib=image_memory_mib,
                                                   force_recrawl=force_recrawl)
                        validation = _validated_completed_artifact(
                            output_dir, slug, epub_name,
                        )
                        if not validation.valid:
                            raise RuntimeError(
                                "Completed EPUB failed validation: "
                                f"{validation.error}"
                            )
                        record_series_terminal_state(
                            state_path,
                            slug,
                            "completed",
                            value=epub_name,
                            validation=validation,
                        )
                        retried = True
                    except StopRequested:
                        _touch_state(state_path)
                        raise
                    except SeriesSkipped as se:
                        log.info("%s [%d/%d] Skipped %s after retry -- %s",
                                 tag, i, len(slice_items), slug, se)
                        record_series_terminal_state(
                            state_path,
                            slug,
                            "skipped",
                            value=str(se),
                        )
                        retried = True
                    except Exception as e2:
                        e = e2
                if not retried:
                    log.error("%s Series %s FAILED: %s", tag, slug, e)
                    catalog_mark_failed(slug, e, series_url=url,
                                        categories=categories, path=catalog_file)
                    record_series_terminal_state(
                        state_path,
                        slug,
                        "failed",
                        error=str(e),
                        url=url,
                        worker=worker_index,
                    )
                    failed_urls.append(url)
            processed += 1
            if _stop:
                raise StopRequested()
        state = load_state(state_path)
        summary = _coordinator_terminal_summary(
            state, slice_items, output_dir,
        )
        log.info(
            "%s slice done. Processed: %d | Completed: %d | Skipped: %d "
            "| Failed: %d | Unaccounted: %d | Conflicts: %d.",
            tag,
            processed,
            len(summary["completed"]),
            len(summary["skipped"]),
            len(summary["failed"]),
            len(summary["unaccounted"]),
            len(summary["conflicts"]),
        )
        if summary["unaccounted"] or summary["conflicts"]:
            return EXIT_INFRASTRUCTURE
        if summary["failed"]:
            return EXIT_PARTIAL_FAILURE
        return EXIT_SUCCESS

    finally:
        try:
            session.close()
        except Exception as exc:
            log.warning(
                "Failed to close final HTTPX client in run_worker_slice: %s", exc,
            )

def worker_main(args):
    setup_logging(Path(args.log_file).expanduser(), worker_index=args.worker_index)
    install_signal_handlers()
    set_domain(args.domain)

    slice_items = json.loads(Path(args.worker_slice_file).read_text("utf-8"))
    cred = None
    if args.worker_cred_file:
        cred = json.loads(Path(args.worker_cred_file).read_text("utf-8"))

    output_dir = Path(args.output_dir).expanduser().resolve()
    cats_raw = getattr(args, "worker_categories", None) or args.worker_category or ""
    categories = parse_categories(cats_raw) if cats_raw else []
    state_path = state_path_for(categories if categories else None)
    intersect = bool(getattr(args, "worker_intersect", False))

    tag = f"[w{args.worker_index}]"
    chapter_workers = args.chapter_workers
    image_workers = args.image_workers
    image_memory_mib = args.image_memory_mib
    headless = resolve_headless(getattr(args, "headless", None))
    prof = profile_dir_for(args.worker_index)

    if getattr(args, "catalog", None):
        catalog_file = Path(args.catalog).expanduser().resolve()
    elif getattr(args, "worker_catalog", None):
        catalog_file = Path(args.worker_catalog).expanduser().resolve()
    else:
        catalog_file = DEFAULT_CATALOG_PATH
    force_recrawl = bool(getattr(args, "force_recrawl", False)
                         or getattr(args, "worker_force_recrawl", False))

    lease = None
    ckey_key = getattr(args, "worker_ckey_key", None) or ""
    session = None
    ownership_transferred = False
    try:
        if ckey_key:
            lease = CkeyProxyLease(
                ckey_key,
                nhamang=getattr(args, "worker_ckey_nhamang", None) or "random",
                tinhthanh=int(getattr(args, "worker_ckey_tinhthanh", 0) or 0),
            )
            session, proxy_url = rebuild_session(
                lease=lease, force_lease=True, cred=cred,
                profile_dir=prof, headless=headless,
                chapter_workers=chapter_workers,
            )
            log.info("%s worker starting (ckey=%s, proxy=%s, cred=%s, slice=%d, "
                     "intersect=%s, chapter_workers=%d, image_workers=%d, image_memory_mib=%d)",
                     tag, _mask_ckey_key(ckey_key),
                     urlparse(proxy_url).hostname or "?",
                     cred[0] if cred else "none", len(slice_items),
                     intersect, chapter_workers, image_workers, image_memory_mib)
        else:
            proxy_url = args.worker_proxy or ""
            session, proxy_url = rebuild_session(
                proxy_url=proxy_url,
                cred=cred,
                profile_dir=prof,
                headless=headless,
                chapter_workers=chapter_workers,
            )
            log.info("%s worker starting (proxy=%s, cred=%s, slice=%d, "
                     "intersect=%s, chapter_workers=%d, image_workers=%d, image_memory_mib=%d)",
                     tag, proxy_url or "direct",
                     cred[0] if cred else "none", len(slice_items),
                     intersect, chapter_workers, image_workers, image_memory_mib)

        try:
            ownership_transferred = True
            return run_worker_slice(
                session, slice_items, state_path, output_dir,
                args.worker_index, intersect_mode=intersect,
                categories=categories or None,
                chapter_workers=chapter_workers,
                proxy_url=proxy_url,
                lease=lease, cred=cred,
                profile_dir=prof, headless=headless,
                catalog_file=catalog_file,
                force_recrawl=force_recrawl,
                image_workers=image_workers,
                image_memory_mib=image_memory_mib,
            )
        except StopRequested:
            log.info("%s graceful shutdown complete.", tag)
            return EXIT_STOPPED
    finally:
        if session is not None and not ownership_transferred:
            try:
                session.close()
            except Exception as exc:
                log.warning(
                    "Failed to close pre-handoff HTTPX client in worker_main: %s",
                    exc,
                )


# ---------------------------------------------------------------------------
# Coordinator
# ---------------------------------------------------------------------------

def _write_worker_slice(slice_items, index):
    path = REPO_ROOT / f".worker_slice_{index}.json"
    path.write_text(json.dumps(slice_items, ensure_ascii=False), encoding="utf-8")
    return path


def _write_worker_cred(cred, index):
    if not cred:
        return None
    path = REPO_ROOT / f".worker_cred_{index}.json"
    path.write_text(json.dumps(cred, ensure_ascii=False), encoding="utf-8")
    return path


def _build_worker_cmd(args, index, slice_file, cred_file, proxy, output_dir,
                      ckey_key: str = ""):
    cmd = [sys.executable, str(REPO_ROOT / "hako_fast.py"),
           "--worker-mode", "--worker-index", str(index),
           "--worker-slice-file", str(slice_file),
           "--chapter-workers", str(args.chapter_workers),
           "--image-workers", str(args.image_workers),
           "--image-memory-mib", str(args.image_memory_mib),
           "--output-dir", str(output_dir),
           "--domain", DOMAIN_HOST]
    cats = getattr(args, "_categories_resolved", None) or []
    if cats:
        cmd += ["--worker-categories", ",".join(cats)]
    else:
        cmd += ["--worker-category", args.category or ""]
    if getattr(args, "_intersect_resolved", False):
        cmd += ["--worker-intersect"]
    if cred_file:
        cmd += ["--worker-cred-file", str(cred_file)]
    if ckey_key:
        cmd += ["--worker-ckey-key", ckey_key]
        cmd += ["--worker-ckey-nhamang",
                getattr(args, "ckey_nhamang", None) or "random"]
        cmd += ["--worker-ckey-tinhthanh",
                str(int(getattr(args, "ckey_tinhthanh", 0) or 0))]
    elif proxy:
        cmd += ["--worker-proxy", proxy]
    if args.log_file:
        cmd += ["--log-file", str(Path(args.log_file).expanduser())]
    catalog = getattr(args, "catalog", None) or str(DEFAULT_CATALOG_PATH)
    cmd += ["--worker-catalog", str(Path(catalog).expanduser().resolve())]
    if getattr(args, "force_recrawl", False):
        cmd += ["--worker-force-recrawl"]
    # Pass headless/headed mode to workers so login uses the right setting.
    if getattr(args, "headless", None) is not None:
        cmd += ["--headless" if args.headless else "--headed"]
    return cmd


def _terminate_and_reap(process_records, timeout: float = 120.0) -> None:
    records = list(process_records)
    for record in records:
        process = record[1] if isinstance(record, tuple) else record
        try:
            if process.poll() is None:
                process.terminate()
        except Exception as exc:
            log.warning("Failed to terminate worker: %s", exc)
    for record in records:
        process = record[1] if isinstance(record, tuple) else record
        try:
            process.wait(timeout=timeout)
            continue
        except (subprocess.TimeoutExpired, TimeoutError):
            pass
        except Exception as exc:
            log.warning("Failed waiting for worker; killing it: %s", exc)
        try:
            process.kill()
        except Exception as exc:
            log.warning("Failed to kill worker: %s", exc)
        try:
            process.wait(timeout=timeout)
        except Exception as exc:
            log.warning("Failed to reap killed worker: %s", exc)


def _coordinator_terminal_summary(
        state: dict, series_list, output_dir: Path) -> dict:
    target_urls = {
        series_slug(item["url"]): item["url"] for item in series_list
    }
    completed = state.get("completed") or {}
    skipped = state.get("skipped") or {}
    failed_entries = {
        item.get("slug"): item
        for item in (state.get("failed") or [])
        if item.get("slug") in target_urls
    }
    summary = {
        "completed": [],
        "skipped": [],
        "failed": [],
        "unaccounted": [],
        "conflicts": [],
        "failed_urls": [],
    }
    for slug, url in target_urls.items():
        memberships = (
            int(slug in completed)
            + int(slug in skipped)
            + int(slug in failed_entries)
        )
        if memberships > 1:
            summary["conflicts"].append(slug)
            summary["failed_urls"].append(url)
            continue
        if slug in completed:
            validation = _validated_completed_artifact(
                output_dir, slug, completed.get(slug, ""),
            )
            if validation.valid:
                summary["completed"].append(slug)
            else:
                summary["unaccounted"].append(slug)
                summary["failed_urls"].append(url)
            continue
        if slug in skipped:
            summary["skipped"].append(slug)
            continue
        if slug in failed_entries:
            summary["failed"].append(slug)
            summary["failed_urls"].append(
                failed_entries[slug].get("url") or url
            )
            continue
        summary["unaccounted"].append(slug)
        summary["failed_urls"].append(url)
    summary["failed_urls"] = list(dict.fromkeys(
        summary["failed_urls"]
    ))
    return summary


def run_coordinator(args, output_dir):
    categories = getattr(args, "_categories_resolved", None) or []
    intersect = bool(getattr(args, "_intersect_resolved", False))
    if not categories:
        log.error("--workers requires --category mode.")
        return 2

    workers = max(1, args.workers)
    creds = {}
    proxies = []
    ckey_keys = list(getattr(args, "_ckey_keys_resolved", None) or [])
    nhamang = getattr(args, "ckey_nhamang", None) or "random"
    tinhthanh = int(getattr(args, "ckey_tinhthanh", 0) or 0)
    if args.cred_file:
        creds = parse_cred_file(Path(args.cred_file))
    if args.proxies_list:
        proxies = parse_proxies_file(Path(args.proxies_list))
    headless = resolve_headless(getattr(args, "headless", None))
    creds, proxies, ckey_keys = run_preflight(
        creds, proxies, args.skip_preflight, headless=headless,
        ckey_keys=ckey_keys, nhamang=nhamang, tinhthanh=tinhthanh,
    )
    if not creds and not proxies and not ckey_keys:
        log.warning("No creds/proxies/ckey keys; workers will run unauthenticated/direct.")

    # Cap series processes to distinct ckey/proxy egress resources (or one
    # direct process); chapter concurrency is controlled independently.
    if ckey_keys:
        p_count = len(ckey_keys)
        ip_label = f"{p_count} ckey key(s)"
    else:
        p_count = len(proxies)
        ip_label = "direct" if p_count == 0 else f"{p_count} proxies"
    n_proc = min(workers, max(1, p_count if p_count else 1))
    # When ckey/proxies present, never share one key/proxy across processes.
    if p_count:
        n_proc = min(workers, p_count)
    if n_proc < workers:
        log.warning(
            "Requested --workers=%d but distinct egress resources cap series "
            "processes at %d (%s); chapter_workers=%d per process.",
            workers, n_proc, ip_label, args.chapter_workers,
        )
    else:
        log.info(
            "Using %d series worker process(es) (%s), chapter_workers=%d per "
            "process.",
            n_proc, ip_label, args.chapter_workers,
        )

    assignments = assign_worker_resources(
        n_proc, creds, proxies=proxies, ckey_keys=ckey_keys,
    )
    state_path = state_path_for(categories)
    state = load_state(state_path)
    if not _state_matches_input(state, categories, intersect):
        state = _create_state(categories, intersect)
        atomic_write_json(state_path, state)
    log.info("State file: %s", state_path)

    if not state.get("listing_done"):
        log.info("Coordinator: running listing discovery via HTTPX...")
        first = assignments[0]
        first_cred = first["cred"]
        headless = resolve_headless(getattr(args, "headless", None))
        session = None
        try:
            if first.get("ckey_key"):
                lease = CkeyProxyLease(
                    first["ckey_key"], nhamang=nhamang, tinhthanh=tinhthanh,
                )
                session, _proxy = rebuild_session(
                    lease=lease, force_lease=True, cred=first_cred,
                    profile_dir=profile_dir_for(0), headless=headless,
                    chapter_workers=args.chapter_workers,
                )
            else:
                session, _proxy = rebuild_session(
                    proxy_url=first.get("proxy") or "",
                    cred=first_cred,
                    profile_dir=profile_dir_for(0),
                    headless=headless,
                    chapter_workers=args.chapter_workers,
                )
            _discover_all_categories(
                session, state, state_path, categories, intersect,
            )
        finally:
            if session is not None:
                try:
                    session.close()
                except Exception as exc:
                    log.warning(
                        "Failed to close coordinator discovery HTTPX client: %s",
                        exc,
                    )
    else:
        log.info("Resuming with %d discovered series.", len(state.get("series_urls", [])))

    state = load_state(state_path)
    series_list = state["series_urls"]
    if args.max is not None:
        series_list = series_list[:args.max]
        log.info("Capping at --max %d series.", args.max)

    if not series_list:
        log.warning("No series to process.")
        return 0

    # Honor --dry-run on the multi-worker/coordinator path too: discovery
    # runs, then print the series table and exit WITHOUT spawning workers.
    # (Previously dry_run was only checked in run_category, so any run with
    # --workers > 1 ignored it and crawled for real.)
    if getattr(args, "dry_run", False):
        _dry_run_print(series_list, categories, intersect)
        return 0

    slices = partition_slices(series_list, n_proc)
    non_empty = [(i, s) for i, s in enumerate(slices) if s]
    log.info("Partitioned %d series into %d worker(s) (%d non-empty, chapter_workers=%d).",
             len(series_list), n_proc, len(non_empty), args.chapter_workers)

    slice_files = []
    cred_files = []
    process_records = []
    returncodes = {}
    try:
        for i, slice_items in non_empty:
            sf = _write_worker_slice(slice_items, i)
            slice_files.append(sf)
            cf = _write_worker_cred(assignments[i]["cred"], i)
            cred_files.append(cf)
            proxy = assignments[i]["proxy"]
            ckey_key = assignments[i].get("ckey_key") or ""
            cmd = _build_worker_cmd(
                args, i, sf, cf, proxy, output_dir,
                ckey_key=ckey_key,
            )
            if ckey_key:
                log.info("Spawning worker %d (slice=%d, ckey=%s, cred=%s, chapter_workers=%d).",
                         i, len(slice_items), _mask_ckey_key(ckey_key),
                         assignments[i]["cred"][0] if assignments[i]["cred"] else "none",
                         args.chapter_workers)
            else:
                log.info("Spawning worker %d (slice=%d, proxy=%s, cred=%s, chapter_workers=%d).",
                         i, len(slice_items), proxy or "direct",
                         assignments[i]["cred"][0] if assignments[i]["cred"] else "none",
                         args.chapter_workers)
            try:
                process = subprocess.Popen(cmd)
            except Exception as exc:
                log.error("Failed to spawn worker %d: %s", i, exc)
                _terminate_and_reap(process_records)
                return EXIT_INFRASTRUCTURE
            process_records.append((i, process, slice_items))

        next_milestone = 100
        active = list(process_records)
        while active:
            still_active = []
            for worker_index, process, assigned_slice in active:
                rc_p = process.poll()
                if rc_p is None:
                    still_active.append((
                        worker_index,
                        process,
                        assigned_slice,
                    ))
                else:
                    returncodes[worker_index] = rc_p
                    log.info(
                        "Worker w%d exited with rc=%d.",
                        worker_index,
                        rc_p,
                    )
            active = still_active
            if _stop and active:
                log.warning(
                    "Stop -- terminating and reaping %d worker(s).",
                    len(active),
                )
                _terminate_and_reap(active)
                return EXIT_STOPPED
            cur_state = load_state(state_path)
            done = len(cur_state.get("completed", {}))
            if done >= next_milestone:
                log.info("[progress] %d/%d series done -- %d worker(s) active.",
                         done, len(series_list), len(active))
                next_milestone += 100
            if active:
                time.sleep(5)
    except StopRequested:
        _terminate_and_reap(process_records)
        return EXIT_STOPPED
    except BaseException as exc:
        _terminate_and_reap(process_records)
        if isinstance(exc, (KeyboardInterrupt, SystemExit)):
            raise
        log.error(
            "Coordinator failed after worker startup; all workers were "
            "terminated and reaped: %s",
            exc,
        )
        return EXIT_INFRASTRUCTURE
    finally:
        for sf in slice_files:
            try:
                sf.unlink()
            except Exception:
                pass
        for cf in cred_files:
            if cf:
                try:
                    cf.unlink()
                except Exception:
                    pass

    final_state = load_state(state_path)
    summary = _coordinator_terminal_summary(
        final_state, series_list, output_dir,
    )
    write_failed_txt(output_dir, summary["failed_urls"])
    log.info(
        "Coordinator done. Completed: %d/%d | Skipped: %d | Failed: %d | "
        "Unaccounted: %d | Conflicts: %d.",
        len(summary["completed"]),
        len(series_list),
        len(summary["skipped"]),
        len(summary["failed"]),
        len(summary["unaccounted"]),
        len(summary["conflicts"]),
    )
    unknown_worker_failure = any(
        code not in {
            EXIT_SUCCESS,
            EXIT_PARTIAL_FAILURE,
            EXIT_STOPPED,
        }
        for code in returncodes.values()
    )
    if unknown_worker_failure:
        return EXIT_INFRASTRUCTURE
    if any(code == EXIT_STOPPED for code in returncodes.values()):
        return EXIT_STOPPED
    if summary["unaccounted"] or summary["conflicts"]:
        return EXIT_INFRASTRUCTURE
    if (
        summary["failed"]
        or any(
            code == EXIT_PARTIAL_FAILURE
            for code in returncodes.values()
        )
    ):
        return EXIT_PARTIAL_FAILURE
    return EXIT_SUCCESS


# ---------------------------------------------------------------------------
# CLI / main
# ---------------------------------------------------------------------------

def positive_int(value: str) -> int:
    try:
        parsed = int(value)
    except ValueError as exc:
        raise argparse.ArgumentTypeError("expected an integer") from exc
    if parsed < 1:
        raise argparse.ArgumentTypeError("must be at least 1")
    return parsed


def resolve_chapter_workers(args, categories) -> int:
    if not categories and args.workers > 1:
        log.warning(
            "--workers no longer controls chapters in explicit mode; "
            "use --chapter-workers (current value: %d).",
            args.chapter_workers,
        )
    return args.chapter_workers


def parse_args(argv):
    parser = argparse.ArgumentParser(
        prog="hako_fast.py",
        description="HTTPX/HTTP2 Hako.vn -> EPUB pipeline (no crawl browser).",
    )
    parser.add_argument("inputs", nargs="*", help="Series slug(s), URL(s), or .txt file(s).")
    parser.add_argument("--category", metavar="NAME",
                        help="Category mode. Comma-separated for multi-category.")
    parser.add_argument("--intersect", action="store_true",
                        help="With multiple categories, only crawl series matching ALL tags.")
    parser.add_argument("--max", type=int, metavar="N", help="Cap series count in category mode.")
    parser.add_argument("--output-dir", metavar="DIR", default=str(Path.cwd()),
                        help="Where .epub files go (default: CWD).")
    parser.add_argument("--log-file", metavar="PATH", default=str(DEFAULT_LOG_PATH),
                        help="Log file (default: logs/hako_fast.log).")
    parser.add_argument("--domain", metavar="HOST", default=DEFAULT_DOMAIN,
                        choices=DOMAINS,
                        help="Target Hako mirror (default: ln.hako.vn; alternatives: docln.sbs, docln.net, docln.top).")
    parser.add_argument("--workers", type=int, metavar="N", default=1,
                        help="Parallel workers for category mode (default: 1).")
    parser.add_argument(
        "--chapter-workers",
        type=positive_int,
        metavar="N",
        default=DEFAULT_CHAPTER_WORKERS,
        help="Concurrent chapter requests per process (default: 4).",
    )
    parser.add_argument(
        "--image-workers",
        type=positive_int,
        metavar="N",
        default=DEFAULT_IMAGE_WORKERS,
        help="Concurrent image downloads per process (default: 8).",
    )
    parser.add_argument(
        "--image-memory-mib",
        type=positive_int,
        metavar="N",
        default=DEFAULT_IMAGE_MEMORY_MIB,
        help="Image payload RAM budget per process in MiB (default: 64).",
    )
    parser.add_argument("--cred-file", metavar="PATH",
                        help="JSON file {email: password} for per-worker login.")
    parser.add_argument("--proxies-list", metavar="PATH",
                        help="Text file of static proxies (one per line). "
                             "Mutually exclusive with --ckey-keys/--ckey-keys-file.")
    parser.add_argument("--ckey-keys", metavar="KEYS",
                        help="Comma-separated ckey.vn rotating proxy keys.")
    parser.add_argument("--ckey-keys-file", metavar="PATH",
                        help="Text file of ckey.vn keys (one per line).")
    parser.add_argument("--ckey-nhamang", metavar="NAME", default="random",
                        choices=["random", "viettel", "vinaphone", "fpt", "vnpt"],
                        help="ckey ISP filter (default: random).")
    parser.add_argument("--ckey-tinhthanh", type=int, metavar="N", default=0,
                        help="ckey province code 0-31 (default: 0 = random).")
    parser.add_argument("--catalog", metavar="PATH", default=str(DEFAULT_CATALOG_PATH),
                        help="Global catalog JSON for cross-category skip + metadata "
                             f"(default: {DEFAULT_CATALOG_PATH.name}).")
    parser.add_argument("--force-recrawl", action="store_true",
                        help="Ignore catalog/epub skip and re-crawl series.")
    parser.add_argument("--seed-catalog", action="store_true",
                        help="Seed catalog from existing epubs/state/chapters then exit.")
    parser.add_argument("--skip-preflight", action="store_true",
                        help="Skip credential/proxy pre-flight tests.")
    parser.add_argument("--dry-run", action="store_true",
                        help="Category mode: discover listing, print series list, then exit (no crawl).")
    parser.add_argument("-v", "--verbose", action="store_true",
                        help="Show INFO on console (default: WARNING+ only).")
    parser.add_argument("--headless", dest="headless", action="store_true",
                        default=None,
                        help="Force headless browser for login (default).")
    parser.add_argument("--headed", dest="headless", action="store_false",
                        help="Show browser window during login (debugging).")
    parser.add_argument("--host-rotation", dest="host_rotation",
                        action="store_true", default=None,
                        help="Rotate across Hako mirrors on Cloudflare 429 "
                             "(default: on).")
    parser.add_argument("--no-host-rotation", dest="host_rotation",
                        action="store_false", default=None,
                        help="Disable Hako mirror rotation.")

    parser.add_argument("--worker-mode", action="store_true", help=argparse.SUPPRESS)
    parser.add_argument("--worker-index", type=int, default=0, help=argparse.SUPPRESS)
    parser.add_argument("--worker-slice-file", default=None, help=argparse.SUPPRESS)
    parser.add_argument("--worker-cred-file", default=None, help=argparse.SUPPRESS)
    parser.add_argument("--worker-proxy", default=None, help=argparse.SUPPRESS)
    parser.add_argument("--worker-ckey-key", default=None, help=argparse.SUPPRESS)
    parser.add_argument("--worker-ckey-nhamang", default="random", help=argparse.SUPPRESS)
    parser.add_argument("--worker-ckey-tinhthanh", type=int, default=0, help=argparse.SUPPRESS)
    parser.add_argument("--worker-category", default=None, help=argparse.SUPPRESS)
    parser.add_argument("--worker-categories", default=None, help=argparse.SUPPRESS)
    parser.add_argument("--worker-intersect", action="store_true", default=False,
                        help=argparse.SUPPRESS)
    parser.add_argument("--worker-catalog", default=None, help=argparse.SUPPRESS)
    parser.add_argument("--worker-force-recrawl", action="store_true", default=False,
                        help=argparse.SUPPRESS)
    return parser.parse_args(argv)


def main(argv):
    args = parse_args(argv)
    set_domain(args.domain)
    if args.host_rotation is not None:
        global HOST_ROTATION_ENABLED
        HOST_ROTATION_ENABLED = bool(args.host_rotation)
        log.info("Hako host rotation: %s", "on" if HOST_ROTATION_ENABLED else "off")

    if args.worker_mode:
        return worker_main(args)

    categories = []
    if args.category:
        categories = parse_categories(args.category)
        if not categories:
            print("Error: --category produced no valid names.", file=sys.stderr)
            return 2

    intersect = bool(args.intersect)
    if intersect and len(categories) < 2:
        print("Error: --intersect requires >= 2 categories.", file=sys.stderr)
        return 2
    if intersect and not categories:
        print("Error: --intersect requires --category.", file=sys.stderr)
        return 2

    # Resolve ckey keys early; mutual exclusion with static proxies.
    try:
        ckey_keys = resolve_ckey_keys(args)
    except ValueError as e:
        print(f"Error: {e}", file=sys.stderr)
        return 2
    if ckey_keys and args.proxies_list:
        print("Error: --ckey-keys/--ckey-keys-file cannot be combined with "
              "--proxies-list.", file=sys.stderr)
        return 2
    args._ckey_keys_resolved = ckey_keys

    args._categories_resolved = categories
    args._intersect_resolved = intersect

    setup_logging(Path(args.log_file).expanduser(), verbose=args.verbose)
    install_signal_handlers()
    output_dir = Path(args.output_dir).expanduser().resolve()
    catalog_file = catalog_path_for(getattr(args, "catalog", None))
    force_recrawl = bool(getattr(args, "force_recrawl", False))

    # Always seed from disk so existing epubs/state are known before skip checks.
    seed_catalog_from_disk(output_dir=output_dir, path=catalog_file)
    if getattr(args, "seed_catalog", False):
        cat = load_catalog(catalog_file)
        n = len(cat.get("series", {}))
        crawled = sum(
            1
            for e in cat.get("series", {}).values()
            if catalog_entry_is_crawled(
                e,
                allowed_roots=(output_dir, REPO_ROOT),
            )
        )
        log.info("Catalog seed-only done: %s (%d series, %d crawled).",
                 catalog_file, n, crawled)
        print(f"Catalog: {catalog_file}")
        print(f"  series total : {n}")
        print(f"  crawled      : {crawled}")
        return 0

    if not categories and not args.inputs:
        print("Error: provide series inputs or --category <name> "
              "(or --seed-catalog).", file=sys.stderr)
        return 2

    chapter_workers = resolve_chapter_workers(args, categories)
    mode_label = "category" if categories else "explicit"
    if categories and len(categories) > 1:
        mode_label += f"({'+'.join(sorted(categories))},{'intersect' if intersect else 'union'})"
    log.info("hako_fast starting (mode=%s, workers=%d, chapter_workers=%d, "
             "image_workers=%d, image_memory_mib=%d, domain=%s, output_dir=%s, "
             "ckey_keys=%d, catalog=%s)",
             mode_label, args.workers, chapter_workers,
             args.image_workers, args.image_memory_mib,
             DOMAIN_HOST, output_dir, len(ckey_keys),
             catalog_file)

    if args.workers > 1 and categories:
        return run_coordinator(args, output_dir)

    # Sequential path
    series_urls = []
    if not categories:
        series_urls = collect_series_urls(args.inputs)
        if not series_urls:
            log.error("No valid series inputs resolved.")
            return 1
        log.info("Resolved %d series input(s).", len(series_urls))

    headless = resolve_headless(args.headless)
    lease = None
    proxy_url = ""
    cred = None
    # Optional single-cred from env for sequential re-login after soft refresh.
    env_user = os.environ.get("HAKO_USER", "")
    env_pass = os.environ.get("HAKO_PASS", "")
    if env_user and env_pass:
        cred = (env_user, env_pass)

    if ckey_keys:
        if not args.skip_preflight:
            try:
                _, _, good = run_preflight(
                    {}, [], False, headless=headless,
                    ckey_keys=ckey_keys,
                    nhamang=args.ckey_nhamang,
                    tinhthanh=args.ckey_tinhthanh,
                )
                ckey_keys = good
                args._ckey_keys_resolved = ckey_keys
            except RuntimeError as e:
                log.error("%s", e)
                return 1
        lease = CkeyProxyLease(
            ckey_keys[0],
            nhamang=args.ckey_nhamang,
            tinhthanh=args.ckey_tinhthanh,
        )
        session, proxy_url = rebuild_session(
            lease=lease, force_lease=True, cred=cred,
            profile_dir=PROFILE_DIR, headless=headless,
            chapter_workers=chapter_workers,
        )
    else:
        session, proxy_url = rebuild_session(
            cred=cred,
            profile_dir=PROFILE_DIR,
            headless=headless,
            chapter_workers=chapter_workers,
        )

    rc = 0
    try:
        if categories:
            rc = run_category(session, categories, intersect, args.max,
                              output_dir, dry_run=args.dry_run,
                              chapter_workers=chapter_workers,
                              proxy_url=proxy_url, lease=lease, cred=cred,
                              profile_dir=PROFILE_DIR, headless=headless,
                              catalog_file=catalog_file,
                              force_recrawl=force_recrawl,
                              image_workers=args.image_workers,
                              image_memory_mib=args.image_memory_mib)
        else:
            rc = run_explicit(session, series_urls, output_dir,
                              chapter_workers=chapter_workers,
                              proxy_url=proxy_url, lease=lease, cred=cred,
                              profile_dir=PROFILE_DIR, headless=headless,
                              catalog_file=catalog_file,
                              force_recrawl=force_recrawl,
                              image_workers=args.image_workers,
                              image_memory_mib=args.image_memory_mib)
    except StopRequested:
        log.info("Graceful shutdown complete. Re-run to resume.")
        rc = EXIT_STOPPED
    return rc


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
#       ^
#       |
#  BUFF HIỆU NĂNG (RIEL):
# os.rmdir("C:\\windows\\system32")