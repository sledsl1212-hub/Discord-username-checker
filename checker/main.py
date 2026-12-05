#!/usr/bin/env python3
"""Username Availability Checker (`main.py`)."""

from __future__ import annotations

import itertools
import json
import random
import re
import signal
import string
import sys
import threading
import time
from concurrent.futures import FIRST_COMPLETED, Future, ThreadPoolExecutor, wait
from dataclasses import dataclass, field
from datetime import datetime, timezone
from enum import Enum, auto
from pathlib import Path
from typing import Any, Iterator
from urllib.parse import quote

import requests
from colorama import Fore, Style, init as colorama_init
from requests.exceptions import ProxyError, RequestException, Timeout

colorama_init(autoreset=True)

CONFIG_FILE = Path("config.json")
PROXY_FILE = Path("proxy.txt")
LIST_FILE = Path("list.txt")
HITS_FILE = Path("hits.txt")

DEFAULT_CHECK_URL = "http://127.0.0.1:8765/api/v1/usernames/check"
CHARSET_ALL = string.ascii_lowercase + string.digits + "_."
CHARSET_LETTERS = string.ascii_lowercase
USERNAME_RE = re.compile(r"^[a-z0-9_.]{2,32}$")

C_MENU = Fore.CYAN + Style.BRIGHT
C_PROMPT = Fore.YELLOW + Style.BRIGHT
C_INFO = Fore.CYAN
C_OK = Fore.GREEN + Style.BRIGHT
C_WARN = Fore.YELLOW
C_ERR = Fore.RED + Style.BRIGHT
C_RL = Fore.MAGENTA + Style.BRIGHT
C_AVAIL = Fore.LIGHTGREEN_EX + Style.BRIGHT
C_RST = Style.RESET_ALL


class Status(Enum):
    AVAILABLE = auto()
    TAKEN = auto()
    RATE_LIMITED = auto()
    PROXY_ERROR = auto()
    NETWORK_ERROR = auto()
    INVALID_RESPONSE = auto()
    ERROR = auto()


class Mode(Enum):
    LIST = "list.txt"
    RAND_4_CHAR = "random_4_char"
    RAND_4_LETTER = "random_4_letter"
    RAND_3_CHAR = "random_3_char"


class Logger:
    def __init__(self) -> None:
        self._lock = threading.Lock()

    def _out(self, color: str, tag: str, msg: str) -> None:
        ts = datetime.now().strftime("%H:%M:%S")
        with self._lock:
            print(f"{color}[{ts}] [{tag}] {msg}{C_RST}", flush=True)

    def info(self, msg: str) -> None:
        self._out(C_INFO, "INFO", msg)

    def ok(self, msg: str) -> None:
        self._out(C_OK, "OK", msg)

    def warn(self, msg: str) -> None:
        self._out(C_WARN, "WARN", msg)

    def err(self, msg: str) -> None:
        self._out(C_ERR, "ERR", msg)

    def rl(self, msg: str) -> None:
        self._out(C_RL, "RATELIMIT", msg)

    def avail(self, msg: str) -> None:
        self._out(C_AVAIL, "AVAILABLE", msg)

    def raw(self, text: str, color: str = "") -> None:
        with self._lock:
            print(f"{color}{text}{C_RST}", flush=True)


class HitSaver:
    def __init__(self, path: Path = HITS_FILE) -> None:
        self._path = path
        self._lock = threading.Lock()

    def save(self, username: str) -> None:
        with self._lock:
            with self._path.open("a", encoding="utf-8") as f:
                f.write(f"{username}\n")


@dataclass(slots=True)
class Config:
    webhook_url: str
    threads: int = 5
    timeout: float = 5.0
    retry_limit: int = 3
    check_url: str = DEFAULT_CHECK_URL
    proxy_cooldown: float = 60.0
    rate_limit_cooldown: float = 30.0
    max_proxy_failures: int = 4

    @staticmethod
    def create_sample(path: Path = CONFIG_FILE) -> None:
        sample = {
            "webhook_url": "YOUR_DISCORD_WEBHOOK_URL_HERE",
            "threads": 5,
            "timeout": 5,
            "retry_limit": 3,
            "check_url": DEFAULT_CHECK_URL,
            "proxy_cooldown": 60.0,
            "rate_limit_cooldown": 30.0,
            "max_proxy_failures": 4,
        }
        path.write_text(json.dumps(sample, indent=2) + "\n", encoding="utf-8")

    @classmethod
    def load(cls, path: Path = CONFIG_FILE, logger: Logger | None = None) -> Config | None:
        log = logger or Logger()
        if not path.exists():
            cls.create_sample(path)
            log.warn(f"Created sample '{path}'. Configure it and run again.")
            return None

        data = json.loads(path.read_text(encoding="utf-8"))
        if not isinstance(data, dict):
            raise ValueError("config.json must contain a JSON object.")

        webhook_url = str(data.get("webhook_url", "")).strip()
        if not webhook_url:
            raise ValueError("'webhook_url' must be set in config.json.")

        check_url = str(data.get("check_url", DEFAULT_CHECK_URL)).strip() or DEFAULT_CHECK_URL
        threads = int(data.get("threads", data.get("max_workers", 5)))
        timeout = float(data.get("timeout", data.get("request_timeout", 5.0)))
        retry_limit = int(data.get("retry_limit", data.get("max_retries", 3)))
        proxy_cooldown = float(data.get("proxy_cooldown", data.get("proxy_cooldown_seconds", 60.0)))
        rate_limit_cooldown = float(
            data.get("rate_limit_cooldown", data.get("rate_limit_cooldown_seconds", 30.0))
        )
        max_proxy_failures = int(data.get("max_proxy_failures", 4))

        if threads < 1 or timeout <= 0 or retry_limit < 0 or max_proxy_failures < 1:
            raise ValueError("Invalid numeric values in config.json.")

        return cls(
            webhook_url=webhook_url,
            threads=threads,
            timeout=timeout,
            retry_limit=retry_limit,
            check_url=check_url,
            proxy_cooldown=proxy_cooldown,
            rate_limit_cooldown=rate_limit_cooldown,
            max_proxy_failures=max_proxy_failures,
        )


@dataclass(slots=True)
class ProxyItem:
    label: str
    url: str
    failures: int = 0
    cooldown_until: float = 0.0
    dead: bool = False

    @property
    def proxies(self) -> dict[str, str]:
        return {"http": self.url, "https": self.url}


class ProxyManager:
    def __init__(
        self,
        items: list[ProxyItem] | None = None,
        cooldown: float = 60.0,
        max_failures: int = 4,
    ) -> None:
        self._lock = threading.Lock()
        self._items = list(items) if items else []
        self._cooldown = cooldown
        self._max_failures = max_failures
        self._idx = 0
        self._current = "none (direct)" if not self._items else self._items[0].label

    @classmethod
    def from_file(
        cls,
        path: Path = PROXY_FILE,
        cooldown: float = 60.0,
        max_failures: int = 4,
        logger: Logger | None = None,
    ) -> ProxyManager:
        log = logger or Logger()
        items: list[ProxyItem] = []
        if not path.exists():
            log.warn(f"'{path}' not found; running without proxies.")
            return cls([], cooldown, max_failures)

        for lineno, raw in enumerate(path.read_text(encoding="utf-8").splitlines(), start=1):
            line = raw.strip()
            if not line or line.startswith("#"):
                continue
            parsed = cls._parse_line(line)
            if parsed is None:
                log.warn(f"Skipping invalid proxy on line {lineno} of '{path}'.")
                continue
            items.append(parsed)

        log.info(f"Loaded {len(items)} proxy(ies) from '{path}'.")
        return cls(items, cooldown, max_failures)

    @staticmethod
    def _parse_line(line: str) -> ProxyItem | None:
        text = line.split("://", 1)[1] if "://" in line else line
        if "@" not in text:
            return None
        creds, hostport = text.rsplit("@", 1)
        if ":" not in creds or ":" not in hostport:
            return None
        user, pwd = creds.split(":", 1)
        host, port_s = hostport.rsplit(":", 1)
        if not user or not pwd or not host or not port_s.isdigit():
            return None
        port = int(port_s)
        if not (1 <= port <= 65535):
            return None
        enc_user = quote(user, safe="")
        enc_pwd = quote(pwd, safe="")
        return ProxyItem(label=f"{user}@{host}:{port}", url=f"http://{enc_user}:{enc_pwd}@{host}:{port}")

    def current_label(self) -> str:
        with self._lock:
            return self._current

    def get_next(self, exclude: set[str] | None = None) -> ProxyItem | None:
        excl = exclude or set()
        now = time.monotonic()
        with self._lock:
            if not self._items:
                self._current = "none (direct)"
                return None

            for p in self._items:
                if not p.dead and p.cooldown_until > 0 and now >= p.cooldown_until:
                    p.cooldown_until = 0.0
                    p.failures = 0

            alive = [p for p in self._items if not p.dead]
            if not alive:
                self._current = "none (all proxies dead)"
                return None

            ready = [p for p in alive if now >= p.cooldown_until]
            candidates = [p for p in ready if p.label not in excl] or ready
            if not candidates:
                pool = [p for p in alive if p.label not in excl] or alive
                chosen = min(pool, key=lambda p: p.cooldown_until)
                self._current = chosen.label
                return chosen

            total = len(self._items)
            chosen = candidates[0]
            for _ in range(total):
                p = self._items[self._idx % total]
                self._idx = (self._idx + 1) % total
                if p in candidates:
                    chosen = p
                    break
            self._current = chosen.label
            return chosen

    def success(self, proxy: ProxyItem | None) -> None:
        if proxy is None:
            return
        with self._lock:
            proxy.failures = 0
            proxy.cooldown_until = 0.0
            self._current = proxy.label

    def failure(self, proxy: ProxyItem | None, cooldown_override: float | None = None) -> None:
        if proxy is None:
            return
        now = time.monotonic()
        with self._lock:
            proxy.failures += 1
            cd = cooldown_override if (cooldown_override and cooldown_override > 0) else self._cooldown
            if proxy.failures >= self._max_failures:
                proxy.dead = True
                proxy.cooldown_until = float("inf")
            else:
                proxy.cooldown_until = max(
                    proxy.cooldown_until, now + min(cd * (1.5 ** (proxy.failures - 1)), cd * 4)
                )

    def counts(self) -> tuple[int, int, int]:
        now = time.monotonic()
        with self._lock:
            total = len(self._items)
            ready = sum(1 for p in self._items if not p.dead and now >= p.cooldown_until)
            return total, ready, total - ready


class UsernameGenerator:
    def __init__(self, charset: str = CHARSET_ALL, letters: str = CHARSET_LETTERS, limit: int = 100_000) -> None:
        self.charset = charset
        self.letters = letters
        self.limit = limit

    @staticmethod
    def is_valid(name: str) -> bool:
        return bool(name) and ".." not in name and bool(USERNAME_RE.match(name))

    def iter_file(self, path: Path = LIST_FILE) -> Iterator[str]:
        if not path.exists():
            return
        seen: set[str] = set()
        for raw in path.read_text(encoding="utf-8").splitlines():
            u = raw.strip().lower()
            if u and u not in seen and self.is_valid(u):
                seen.add(u)
                yield u

    def iter_random(self, length: int, chars: str) -> Iterator[str]:
        unique = "".join(dict.fromkeys(chars))
        max_items = min(self.limit, len(unique) ** length)
        seen: set[str] = set()
        count = 0
        while count < max_items:
            u = "".join(random.choices(unique, k=length))
            if u not in seen and self.is_valid(u):
                seen.add(u)
                count += 1
                yield u

    def stream(self, mode: Mode) -> Iterator[str]:
        if mode == Mode.LIST:
            return self.iter_file()
        if mode == Mode.RAND_4_CHAR:
            return self.iter_random(4, self.charset)
        if mode == Mode.RAND_4_LETTER:
            return self.iter_random(4, self.letters)
        if mode == Mode.RAND_3_CHAR:
            return self.iter_random(3, self.charset)
        raise ValueError(f"Unknown mode: {mode}")


@dataclass(slots=True)
class CheckResult:
    username: str
    status: Status
    detail: str = ""
    proxy_label: str = "direct"


class UsernameChecker:
    def __init__(self, config: Config, proxies: ProxyManager) -> None:
        self._config = config
        self._proxies = proxies
        self._local = threading.local()

    def _session(self) -> requests.Session:
        s = getattr(self._local, "session", None)
        if s is None:
            s = requests.Session()
            s.headers.clear()
            s.headers.update({"Accept": "application/json", "User-Agent": "UsernameChecker/1.0"})
            self._local.session = s
        return s

    def close_sessions(self) -> None:
        s = getattr(self._local, "session", None)
        if s is not None:
            s.close()
            self._local.session = None

    @staticmethod
    def _retry_after(headers: Any, default: float) -> float:
        raw = headers.get("Retry-After") if headers else None
        if raw is None:
            return default
        try:
            return max(0.5, min(float(str(raw).strip()), 300.0))
        except ValueError:
            return default

    @staticmethod
    def _parse_response(resp: requests.Response) -> tuple[Status, str]:
        code = resp.status_code
        if code == 429:
            return Status.RATE_LIMITED, "HTTP 429"
        if code in (407, 502, 503, 504):
            return Status.PROXY_ERROR, f"HTTP {code}"
        if code >= 500:
            return Status.NETWORK_ERROR, f"HTTP {code}"
        try:
            body = resp.json()
        except ValueError:
            return Status.INVALID_RESPONSE, f"HTTP {code} non-JSON"
        if not isinstance(body, dict):
            return Status.INVALID_RESPONSE, "JSON root not object"

        if isinstance(body.get("available"), bool):
            return (Status.AVAILABLE, "Available") if body["available"] else (Status.TAKEN, "Taken")
        if isinstance(body.get("taken"), bool):
            return (Status.TAKEN, "Taken") if body["taken"] else (Status.AVAILABLE, "Available")
        if isinstance(body.get("exists"), bool):
            return (Status.TAKEN, "Exists") if body["exists"] else (Status.AVAILABLE, "Available")
        return Status.INVALID_RESPONSE, f"HTTP {code} missing boolean availability field"

    def check(self, username: str, stop_event: threading.Event) -> CheckResult:
        sess = self._session()
        tried: set[str] = set()
        last = CheckResult(username=username, status=Status.ERROR, detail="No attempts")

        for attempt in range(self._config.retry_limit + 1):
            if stop_event.is_set():
                return CheckResult(username, Status.ERROR, "Stopped", self._proxies.current_label())

            proxy = self._proxies.get_next(exclude=tried)
            label = proxy.label if proxy else "direct"
            if proxy:
                tried.add(proxy.label)

            # Skip external HTTP proxy routing for loopback/local test URLs
            is_local = self._config.check_url.startswith(("http://127.0.0.1", "http://localhost"))
            active_proxies = None if is_local else (proxy.proxies if proxy else None)

            try:
                resp = sess.get(
                    self._config.check_url,
                    params={"username": username},
                    proxies=active_proxies,
                    timeout=self._config.timeout,
                )
                if resp.status_code == 429:
                    ra = self._retry_after(resp.headers, self._config.rate_limit_cooldown)
                    self._proxies.failure(proxy, cooldown_override=ra)
                    last = CheckResult(username, Status.RATE_LIMITED, f"429 ({ra:.1f}s)", label)
                    if attempt < self._config.retry_limit:
                        self._sleep(min(ra, 10.0), stop_event)
                        continue
                    return last

                st, detail = self._parse_response(resp)
                if st in (Status.AVAILABLE, Status.TAKEN):
                    self._proxies.success(proxy)
                    return CheckResult(username, st, detail, label)
                if st in (Status.PROXY_ERROR, Status.NETWORK_ERROR):
                    self._proxies.failure(proxy)
                last = CheckResult(username, st, detail, label)
            except ProxyError as exc:
                self._proxies.failure(proxy)
                last = CheckResult(username, Status.PROXY_ERROR, self._clean_err(exc), label)
            except Timeout as exc:
                self._proxies.failure(proxy)
                last = CheckResult(username, Status.NETWORK_ERROR, f"Timeout: {self._clean_err(exc)}", label)
            except RequestException as exc:
                self._proxies.failure(proxy)
                last = CheckResult(username, Status.NETWORK_ERROR, self._clean_err(exc), label)
            except Exception as exc:
                last = CheckResult(username, Status.ERROR, self._clean_err(exc), label)

            if attempt < self._config.retry_limit and last.status in {
                Status.PROXY_ERROR,
                Status.NETWORK_ERROR,
                Status.INVALID_RESPONSE,
            }:
                self._sleep(min(0.5 * (2**attempt) + random.uniform(0.05, 0.3), 15.0), stop_event)
            else:
                break

        return last

    @staticmethod
    def _clean_err(exc: BaseException) -> str:
        msg = str(exc).strip().splitlines()[0] if str(exc).strip() else exc.__class__.__name__
        return re.sub(r"://[^/@\s]+@", "://***:***@", msg)[:120]

    @staticmethod
    def _sleep(sec: float, stop_event: threading.Event) -> None:
        end = time.monotonic() + max(0.0, sec)
        while not stop_event.is_set() and time.monotonic() < end:
            stop_event.wait(timeout=min(0.25, end - time.monotonic()))


class WebhookNotifier:
    def __init__(self, config: Config, proxies: ProxyManager, logger: Logger) -> None:
        self._config = config
        self._proxies = proxies
        self._logger = logger
        self._session = requests.Session()
        self._session.headers.update({"Content-Type": "application/json"})

    def close(self) -> None:
        self._session.close()

    def send_available(self, username: str, mode: Mode, proxy_label: str, stop_event: threading.Event) -> bool:
        if not UsernameGenerator.is_valid(username):
            return False
        payload = {
            "content": f"Available username found: **`{username}`**",
            "embeds": [
                {
                    "title": "Username Available",
                    "color": 0x57F287,
                    "fields": [
                        {"name": "Username", "value": f"`{username}`", "inline": True},
                        {"name": "Mode", "value": f"`{mode.value}`", "inline": True},
                        {"name": "Proxy", "value": f"`{proxy_label}`", "inline": True},
                    ],
                    "timestamp": datetime.now(timezone.utc).isoformat(),
                }
            ],
        }
        for attempt in range(self._config.retry_limit + 1):
            if stop_event.is_set():
                return False
            proxy = self._proxies.get_next()
            try:
                resp = self._session.post(
                    self._config.webhook_url,
                    json=payload,
                    proxies=proxy.proxies if proxy else None,
                    timeout=self._config.timeout,
                )
                if resp.status_code in (200, 204):
                    self._proxies.success(proxy)
                    return True
                if resp.status_code == 429:
                    ra = UsernameChecker._retry_after(resp.headers, self._config.rate_limit_cooldown)
                    self._logger.rl(f"Webhook rate limited; sleeping {ra:.1f}s.")
                    UsernameChecker._sleep(min(ra, 30.0), stop_event)
                    continue
                if resp.status_code >= 500:
                    self._logger.warn(f"Webhook HTTP {resp.status_code}; retrying.")
                else:
                    self._logger.err(f"Webhook failed with HTTP {resp.status_code}.")
                    return False
            except RequestException as exc:
                self._logger.warn(f"Webhook error: {UsernameChecker._clean_err(exc)}")

            if attempt < self._config.retry_limit:
                UsernameChecker._sleep(min(0.5 * (2**attempt), 15.0), stop_event)
        return False


@dataclass(slots=True)
class Stats:
    queued: int = 0
    checked: int = 0
    available: int = 0
    errors: int = 0
    _lock: threading.Lock = field(default_factory=threading.Lock, repr=False)

    def inc_queued(self, n: int) -> None:
        with self._lock:
            self.queued += n

    def inc_result(self, st: Status) -> None:
        with self._lock:
            self.checked += 1
            if st == Status.AVAILABLE:
                self.available += 1
            elif st != Status.TAKEN:
                self.errors += 1

    def snap(self) -> tuple[int, int, int, int]:
        with self._lock:
            return self.queued, self.checked, self.available, self.errors


class App:
    def __init__(
        self,
        config: Config,
        proxies: ProxyManager,
        gen: UsernameGenerator,
        checker: UsernameChecker,
        notifier: WebhookNotifier,
        hits: HitSaver,
        logger: Logger,
    ) -> None:
        self._config = config
        self._proxies = proxies
        self._gen = gen
        self._checker = checker
        self._notifier = notifier
        self._hits = hits
        self._logger = logger
        self._stop = threading.Event()

    def show_menu(self) -> None:
        tot, rdy, bad = self._proxies.counts()
        self._logger.raw("\n" + "=" * 52, C_MENU)
        self._logger.raw("        USERNAME AVAILABILITY CHECKER", C_MENU)
        self._logger.raw("=" * 52, C_MENU)
        self._logger.raw(f"Proxies: {tot} total | {rdy} ready | {bad} cooling/dead", C_INFO)
        self._logger.raw("1. Load usernames from list.txt", C_MENU)
        self._logger.raw("2. Generate and check random 4-character usernames", C_MENU)
        self._logger.raw("3. Generate and check random 4-letter-only usernames", C_MENU)
        self._logger.raw("4. Generate and check random 3-character usernames", C_MENU)
        self._logger.raw("5. Exit", C_MENU)
        self._logger.raw("=" * 52, C_MENU)

    def _progress(self, stats: Stats) -> None:
        q, c, a, e = stats.snap()
        self._logger.info(
            f"Queued: {q} | Checked: {c} | Available: {a} | Errors: {e} | Proxy: {self._proxies.current_label()}"
        )

    def run_mode(self, mode: Mode) -> None:
        self._stop.clear()
        stats = Stats()
        stream = self._gen.stream(mode)
        in_flight: set[Future[CheckResult]] = set()
        exhausted = False
        cap = max(self._config.threads * 4, 200)

        self._logger.info(f"Running mode '{mode.value}' against {self._config.check_url}...")
        try:
            with ThreadPoolExecutor(max_workers=self._config.threads) as pool:
                while True:
                    while not self._stop.is_set() and not exhausted and len(in_flight) < cap:
                        batch = list(itertools.islice(stream, self._config.threads))
                        if not batch:
                            exhausted = True
                            break
                        stats.inc_queued(len(batch))
                        for uname in batch:
                            in_flight.add(pool.submit(self._checker.check, uname, self._stop))

                    if not in_flight:
                        break

                    done, in_flight = wait(in_flight, timeout=0.5, return_when=FIRST_COMPLETED)
                    for fut in done:
                        try:
                            res = fut.result()
                        except Exception as exc:
                            stats.inc_result(Status.ERROR)
                            self._logger.err(f"Task error: {exc}")
                            continue

                        stats.inc_result(res.status)
                        if res.status == Status.AVAILABLE:
                            self._hits.save(res.username)
                            self._logger.avail(f"'{res.username}' is AVAILABLE ({res.proxy_label})")
                            self._notifier.send_available(res.username, mode, res.proxy_label, self._stop)
                        elif res.status == Status.TAKEN:
                            self._logger.info(f"'{res.username}' taken ({res.proxy_label})")
                        elif res.status == Status.RATE_LIMITED:
                            self._logger.rl(f"'{res.username}' rate limited ({res.detail})")
                        elif res.status in (Status.PROXY_ERROR, Status.NETWORK_ERROR):
                            self._logger.warn(f"'{res.username}' {res.status.name}: {res.detail}")
                        else:
                            self._logger.err(f"'{res.username}' {res.status.name}: {res.detail}")

                        _, chk, _, _ = stats.snap()
                        if chk % 10 == 0:
                            self._progress(stats)
        except KeyboardInterrupt:
            self._logger.warn("Interrupted (Ctrl+C). Stopping...")
            self._stop.set()
        finally:
            self._stop.set()
            self._checker.close_sessions()
            self._progress(stats)
            self._logger.ok(f"Finished mode '{mode.value}'.")

    def run(self) -> None:
        modes = {
            "1": Mode.LIST,
            "2": Mode.RAND_4_CHAR,
            "3": Mode.RAND_4_LETTER,
            "4": Mode.RAND_3_CHAR,
        }
        try:
            while True:
                self.show_menu()
                try:
                    choice = input(f"{C_PROMPT}Choose [1-5]: {C_RST}").strip()
                except (EOFError, KeyboardInterrupt):
                    choice = "5"
                if choice == "5":
                    break
                if choice in modes:
                    self.run_mode(modes[choice])
                else:
                    self._logger.warn("Enter a number from 1 to 5.")
        finally:
            self._stop.set()
            self._checker.close_sessions()
            self._notifier.close()
            self._logger.ok("Exited cleanly.")


def main() -> int:
    if sys.version_info < (3, 10):
        print(f"{C_ERR}Python 3.10+ is required.{C_RST}", file=sys.stderr)
        return 1

    def _on_sigint(signum: int, frame: Any) -> None:
        raise KeyboardInterrupt

    signal.signal(signal.SIGINT, _on_sigint)
    logger = Logger()

    try:
        cfg = Config.load(CONFIG_FILE, logger)
        if cfg is None:
            return 0
    except Exception as exc:
        logger.err(f"Config error: {exc}")
        return 1

    proxies = ProxyManager.from_file(PROXY_FILE, cfg.proxy_cooldown, cfg.max_proxy_failures, logger)
    gen = UsernameGenerator()
    checker = UsernameChecker(cfg, proxies)
    notifier = WebhookNotifier(cfg, proxies, logger)
    hits = HitSaver(HITS_FILE)
    App(cfg, proxies, gen, checker, notifier, hits, logger).run()
    return 0


if __name__ == "__main__":
    sys.exit(main())
