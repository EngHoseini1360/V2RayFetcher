#!/usr/bin/env python3
"""
دریافت خودکار کانفیگ‌های VPN (V2Ray / Xray) از:
  1. مخازن به‌روزرسانی‌شده گیت‌هاب (جستجوی خودکار مخازن جدید + لیست دستی github_sources.txt)
  2. کانال‌های تلگرامی (channels.csv)

ذخیره‌سازی منظم داخل پوشه ویندوز (متنی، Base64، تفکیک پروتکل و تفکیک منبع).
بدون نیاز به نصب کتابخانه جانبی (فقط کتابخانه استاندارد پایتون).
"""

from __future__ import annotations

import argparse
import base64
import csv
import html
import json
import os
import re
import socket
import ssl
import sys
import time
import urllib.error
import urllib.parse
import urllib.request
from collections import defaultdict
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timedelta, timezone
from pathlib import Path

PROTOCOLS = (
    "vless",
    "vmess",
    "trojan",
    "ss",
    "ssr",
    "hy2",
    "hysteria2",
    "hysteria",
    "tuic",
    "wireguard",
    "wg",
    "warp",
    "npvt",
)

CONFIG_PATTERN = re.compile(
    rf"(?:{'|'.join(PROTOCOLS)})://[^\s<>\"'`]+",
    re.IGNORECASE,
)

BEFORE_PATTERN = re.compile(r'href="/s/[^"?]+\?before=(\d+)"')
TAG_PATTERN = re.compile(r"<[^>]+>")
BR_PATTERN = re.compile(r"<br\s*/?>", re.IGNORECASE)

USER_AGENT = (
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
    "AppleWebKit/537.36 (KHTML, like Gecko) "
    "Chrome/131.0.0.0 Safari/537.36"
)

# پسوندهایی که قطعاً فایل کانفیگ نیستند
SKIP_EXTENSIONS = {
    ".py", ".js", ".ts", ".jsx", ".tsx", ".go", ".rs", ".java", ".c", ".cpp", ".h",
    ".sh", ".bat", ".ps1", ".php", ".rb", ".swift", ".kt", ".cs",
    ".md", ".markdown", ".rst", ".html", ".htm", ".css", ".scss", ".xml",
    ".yml", ".yaml", ".toml", ".ini", ".cfg", ".lock",
    ".png", ".jpg", ".jpeg", ".gif", ".svg", ".ico", ".webp", ".pdf", ".zip", ".gz", ".tar",
    ".exe", ".dll", ".so", ".apk", ".ipa",
}

CONFIG_FILE_KEYWORDS = (
    "all_configs", "all-configs", "all_config", "all_ok", "top50", "gemini",
    "all", "sub", "mix",
    "vless", "vmess", "trojan", "shadowsocks", "ss", "hy2", "hysteria", "tuic",
    "config", "v2ray", "xray", "node", "proxy", "free", "lite", "normal", "base64", "b64",
)

DEFAULT_CHANNELS_CSV = """# هر خط یک کانال تلگرام عمومی وارد کنید (با @ یا لینک کامل یا فقط نام کانال)
# خطوطی که با # شروع می‌شوند نادیده گرفته می‌شوند.
channel
PrivateVPNs
v2ray_configs_pool
V2rayNG3
v2rayng_vpnrog
free4allVPN
v2ray_free_conf
DirectVPN
ProxyMTProto_tel
v2ray_outlineir
ConfigsHUB
"""

DEFAULT_GITHUB_SOURCES = """# مخازن گیت‌هاب یا لینک‌های مستقیم سابسکریپشن (Raw) را اینجا وارد کنید.
# برنامه علاوه بر این لیست، به صورت خودکار مخازن جدید و آپدیت‌شده V2Ray را هم از گیت‌هاب پیدا می‌کند!
barry-far/V2ray-Config
0xRadikal/Free-v2ray-Configs
hamedcode/port-based-v2ray-configs
mehdirzfx/v2ray-sub
mahdibland/V2RayAggregator
"""

DEFAULT_GEMINI_SOURCES = """# مخازن و لینک‌های اختصاصی کانفیگ‌های V2Ray مخصوص جمینای (Gemini-Unlocked)
https://raw.githubusercontent.com/pashadolf/Eternal-Sub/main/Github-Gemini-plain.txt
https://raw.githubusercontent.com/pashadolf/Eternal-Sub/main/gemini-sub.txt
https://raw.githubusercontent.com/m-eti/gemini-v2configs/main/sub_plain.txt
https://raw.githubusercontent.com/m-eti/gemini-v2configs/main/sub.txt
https://raw.githubusercontent.com/wenxig/alvin9999-sub/main/data/sub.txt
https://raw.githubusercontent.com/m-hesam-moradian/gemini-filter/main/all_ok.txt
https://raw.githubusercontent.com/m-hesam-moradian/gemini-filter/main/top50.txt
https://raw.githubusercontent.com/m-hesam-moradian/gemini-filter/main/shadowsocks.txt
"""


def get_app_dir() -> Path:
    """مسیر پوشه اجرایی (چه به صورت اسکریپت پایتون و چه به صورت exe تکی)."""
    if getattr(sys, "frozen", False):
        return Path(sys.executable).resolve().parent
    return Path(__file__).resolve().parent


def ensure_default_files(base_dir: Path) -> None:
    """ایجاد فایل‌های منبع پیش‌فرض کنار exe در صورتی که وجود نداشته باشند."""
    defaults = {
        base_dir / "channels.csv": DEFAULT_CHANNELS_CSV,
        base_dir / "github_sources.txt": DEFAULT_GITHUB_SOURCES,
        base_dir / "gemini_sources.txt": DEFAULT_GEMINI_SOURCES,
    }
    for path, content in defaults.items():
        if not path.exists():
            try:
                path.write_text(content, encoding="utf-8")
            except OSError:
                pass


COMMON_LOCAL_PROXY_PORTS = (
    10808,  # v2rayN (mixed)
    10809,  # v2rayN (http)
    7890,   # Clash / Mihomo
    2080,   # Nekoray / NekoBox
    2081,   # Nekoray (http)
    12334,  # Hiddify
    2334,   # v2rayA / Sing-box
    1081,   # Shadowsocks / v2ray
    8080,   # Generic HTTP proxy
    20171,  # v2rayA HTTP
)


def normalize_proxy_url(proxy: str) -> str:
    """نرمال‌سازی آدرس پروکسی محلی برای جلوگیری از خطای SSL روی پروکسی HTTP."""
    p = proxy.strip()
    if not p:
        return ""
    if "://" not in p:
        return f"http://{p}"
    # پروکسی‌های محلی با HTTP CONNECT کار می‌کنند نه TLS مستقیم به پروکسی
    if p.lower().startswith("https://127.0.0.1") or p.lower().startswith("https://localhost"):
        return "http://" + p.split("://", 1)[1]
    return p


def detect_local_proxy() -> str | None:
    """تشخیص خودکار پروکسی سیستم یا پورت‌های رایج فیلترشکن‌ها روی ویندوز (v2rayN, Clash, Hiddify, NekoBox)."""
    # 1. بررسی متغیرهای محیطی و پروکسی سیستم ویندوز
    sys_proxies = urllib.request.getproxies()
    for key in ("https", "http", "all"):
        val = sys_proxies.get(key)
        if val:
            return normalize_proxy_url(val)

    # 2. اسکن سریع پورت‌های رایج پروکسی محلی روی 127.0.0.1
    for port in COMMON_LOCAL_PROXY_PORTS:
        try:
            with socket.create_connection(("127.0.0.1", port), timeout=0.18):
                return f"http://127.0.0.1:{port}"
        except OSError:
            continue
    return None


def build_opener(proxy: str | None, insecure: bool = False) -> urllib.request.OpenerDirector:
    handlers: list[urllib.request.BaseHandler] = []
    effective_proxy = normalize_proxy_url(proxy) if proxy else detect_local_proxy()
    if effective_proxy:
        handlers.append(
            urllib.request.ProxyHandler({"http": effective_proxy, "https": effective_proxy})
        )

    ctx = ssl._create_unverified_context() if insecure else ssl.create_default_context()
    # جلوگیری از خطای OpenSSL 3 (SSL: UNEXPECTED_EOF_WHILE_READING) هنگام عبور از پروکسی‌ها
    if hasattr(ssl, "OP_IGNORE_UNEXPECTED_EOF"):
        ctx.options |= ssl.OP_IGNORE_UNEXPECTED_EOF
    handlers.append(urllib.request.HTTPSHandler(context=ctx))
    return urllib.request.build_opener(*handlers)


def http_get_text(
    opener: urllib.request.OpenerDirector,
    url: str,
    timeout: int = 15,
    extra_headers: dict[str, str] | None = None,
    retries: int = 2,
) -> str:
    headers = {
        "User-Agent": USER_AGENT,
        "Accept-Language": "en-US,en;q=0.9",
        "Connection": "close",
    }
    if extra_headers:
        headers.update(extra_headers)

    last_exc: Exception | None = None
    for attempt in range(max(1, retries)):
        req = urllib.request.Request(url, headers=headers)
        try:
            with opener.open(req, timeout=timeout) as resp:
                return resp.read().decode("utf-8", errors="ignore")
        except urllib.error.HTTPError:
            raise
        except Exception as exc:
            last_exc = exc
            if attempt + 1 < retries:
                time.sleep(0.4)
    assert last_exc is not None
    raise last_exc


def try_decode_base64(text: str) -> str | None:
    """تلاش برای رمزگشایی محتوای Base64 (رایج در لینک‌های سابسکریپشن گیت‌هاب)."""
    compact = re.sub(r"\s+", "", text)
    if len(compact) < 24:
        return None
    if not re.fullmatch(r"[A-Za-z0-9+/=_-]+", compact):
        return None
    padded = compact + "=" * (-len(compact) % 4)
    for decoder in (base64.b64decode, base64.urlsafe_b64decode):
        try:
            decoded = decoder(padded).decode("utf-8", errors="ignore")
            if "://" in decoded:
                return decoded
        except Exception:
            continue
    return None


def extract_configs_from_text(text: str) -> list[str]:
    """استخراج کانفیگ‌ها از متن خام یا Base64."""
    found: list[str] = []
    seen: set[str] = set()

    def _collect(src: str) -> None:
        for match in CONFIG_PATTERN.findall(src):
            cfg = match.strip().rstrip(".,;)]}")
            if len(cfg) >= 16 and cfg not in seen:
                seen.add(cfg)
                found.append(cfg)

    _collect(text)

    # اگر محتوا Base64 باشد، رمزگشایی کن و دوباره استخراج کن
    decoded = try_decode_base64(text)
    if decoded:
        _collect(decoded)

    return found


def extract_configs_from_html(page_html: str) -> list[str]:
    cleaned = BR_PATTERN.sub("\n", page_html)
    cleaned = TAG_PATTERN.sub("\n", cleaned)
    cleaned = html.unescape(cleaned)
    return extract_configs_from_text(cleaned)


# ---------------------------------------------------------------------------
# بخش تلگرام
# ---------------------------------------------------------------------------

def normalize_channel_name(raw: str) -> str | None:
    text = raw.strip()
    if not text or text.startswith("#"):
        return None
    if text.lower() in {"channel", "channels", "username", "name", "link", "url"}:
        return None
    text = re.sub(r"^https?://", "", text, flags=re.IGNORECASE)
    text = re.sub(r"^(?:www\.)?(?:t\.me|telegram\.me|telegram\.dog)/", "", text, flags=re.IGNORECASE)
    if text.lower().startswith("s/"):
        text = text[2:]
    text = text.lstrip("@").split("/")[0].split("?")[0].strip()
    if not re.fullmatch(r"[A-Za-z0-9_]{3,64}", text):
        return None
    return text


def load_channels(csv_path: Path) -> list[str]:
    if not csv_path.exists():
        return []
    channels: list[str] = []
    seen: set[str] = set()
    with csv_path.open("r", encoding="utf-8-sig", newline="") as f:
        for row in csv.reader(f):
            for cell in row:
                name = normalize_channel_name(cell)
                if name and name.lower() not in seen:
                    seen.add(name.lower())
                    channels.append(name)
                    break
    return channels


def fetch_telegram_channel(
    channel: str,
    opener: urllib.request.OpenerDirector,
    pages: int = 1,
    timeout: int = 15,
) -> tuple[str, list[str], str | None]:
    collected: list[str] = []
    seen: set[str] = set()
    before_id: str | None = None

    for _ in range(max(1, pages)):
        url = f"https://t.me/s/{channel}"
        if before_id:
            url = f"{url}?before={before_id}"
        try:
            raw_html = http_get_text(opener, url, timeout=timeout)
        except urllib.error.URLError as exc:
            return channel, collected, f"خطای شبکه: {exc.reason}"
        except Exception as exc:
            return channel, collected, f"خطا: {exc}"

        page_configs = extract_configs_from_html(raw_html)
        for cfg in reversed(page_configs):
            if cfg not in seen:
                seen.add(cfg)
                collected.append(cfg)

        before_matches = BEFORE_PATTERN.findall(raw_html)
        if not before_matches:
            break
        next_before = min(before_matches, key=int)
        if next_before == before_id:
            break
        before_id = next_before

    return channel, collected, None


# ---------------------------------------------------------------------------
# بخش گیت‌هاب (جستجوی خودکار مخازن آپدیت‌شده + مخازن و لینک‌های دستی)
# ---------------------------------------------------------------------------

def github_api_headers(token: str | None) -> dict[str, str]:
    headers = {
        "Accept": "application/vnd.github+json",
        "X-GitHub-Api-Version": "2022-11-28",
    }
    if token:
        headers["Authorization"] = f"Bearer {token}"
    return headers


def load_github_sources(path: Path) -> tuple[list[str], list[str]]:
    """
    خواندن فایل github_sources.txt:
    - خروجی اول: لیست مخازن به شکل owner/repo
    - خروجی دوم: لیست لینک‌های مستقیم raw یا سابسکریپشن
    """
    if not path.exists():
        return [], []
    repos: list[str] = []
    raw_urls: list[str] = []
    seen_repos: set[str] = set()
    seen_urls: set[str] = set()

    for line in path.read_text(encoding="utf-8-sig").splitlines():
        item = line.strip()
        if not item or item.startswith("#"):
            continue
        if item.startswith("http://") or item.startswith("https://"):
            # اگر لینک صفحه اصلی یک مخزن گیت‌هاب باشد (نه فایل raw)
            m = re.fullmatch(
                r"https?://(?:www\.)?github\.com/([A-Za-z0-9_.-]+)/([A-Za-z0-9_.-]+)/?",
                item,
            )
            if m:
                slug = f"{m.group(1)}/{m.group(2)}"
                if slug.lower() not in seen_repos:
                    seen_repos.add(slug.lower())
                    repos.append(slug)
            else:
                if item not in seen_urls:
                    seen_urls.add(item)
                    raw_urls.append(item)
        elif re.fullmatch(r"[A-Za-z0-9_.-]+/[A-Za-z0-9_.-]+", item):
            if item.lower() not in seen_repos:
                seen_repos.add(item.lower())
                repos.append(item)

    return repos, raw_urls


def discover_updated_github_repos(
    opener: urllib.request.OpenerDirector,
    token: str | None,
    days: int = 7,
    limit: int = 8,
    timeout: int = 15,
) -> list[dict]:
    """جستجوی خودکار مخازن V2Ray که اخیراً در گیت‌هاب آپدیت شده‌اند."""
    since_date = (datetime.now(timezone.utc) - timedelta(days=max(1, days))).strftime("%Y-%m-%d")
    query = f"v2ray config in:name,description,readme pushed:>={since_date} archived:false"
    params = urllib.parse.urlencode(
        {"q": query, "sort": "updated", "order": "desc", "per_page": min(30, max(limit * 2, 10))}
    )
    url = f"https://api.github.com/search/repositories?{params}"

    try:
        data = json.loads(http_get_text(opener, url, timeout=timeout, extra_headers=github_api_headers(token)))
    except Exception as exc:
        print(f"  [هشدار] خطا در جستجوی خودکار گیت‌هاب: {exc}")
        return []

    results: list[dict] = []
    for item in data.get("items", []):
        if item.get("disabled") or item.get("archived"):
            continue
        results.append(
            {
                "full_name": item["full_name"],
                "default_branch": item.get("default_branch", "main"),
                "pushed_at": item.get("pushed_at", ""),
                "stars": item.get("stargazers_count", 0),
            }
        )
        if len(results) >= limit:
            break
    return results


def score_repo_file(file_path: str, size: int) -> int:
    """امتیازدهی به فایل‌های یک مخزن گیت‌هاب برای یافتن فایل‌های سابسکریپشن/کانفیگ."""
    if size <= 20 or size > 2_500_000:
        return -1

    lower = file_path.lower()
    name = Path(lower).name
    ext = Path(lower).suffix

    if ext in SKIP_EXTENSIONS:
        return -1
    if name in {"license", "readme", "gitignore", "dockerfile", "makefile"}:
        return -1
    if lower.startswith(".github/"):
        return -1

    score = 0
    if ext == ".txt" or ext == "":
        score += 5
    for kw in CONFIG_FILE_KEYWORDS:
        if kw in lower:
            score += 4
    # فایل‌های تجمیعی مثل All_Configs_Sub.txt اولویت بالاتری دارند
    if any(k in name for k in ("all", "sub", "mix", "merged", "combined")):
        score += 8
    if "base64" in lower or "b64" in lower:
        score += 3
    # فایل‌های خیلی کوچک معمولاً خالی یا لینک تکی هستند
    if size >= 500:
        score += 2
    return score


def fetch_github_repo(
    repo_slug: str,
    opener: urllib.request.OpenerDirector,
    token: str | None,
    default_branch: str | None = None,
    pushed_at: str = "",
    max_files_per_repo: int = 5,
    timeout: int = 15,
) -> tuple[str, list[str], str, str | None]:
    """بررسی ساختار یک مخزن گیت‌هاب و دانلود فایل‌های کانفیگ آن."""
    headers = github_api_headers(token)

    try:
        if not default_branch:
            meta_url = f"https://api.github.com/repos/{repo_slug}"
            meta = json.loads(http_get_text(opener, meta_url, timeout=timeout, extra_headers=headers))
            default_branch = meta.get("default_branch", "main")
            pushed_at = meta.get("pushed_at", pushed_at)

        tree_url = f"https://api.github.com/repos/{repo_slug}/git/trees/{default_branch}?recursive=1"
        tree_data = json.loads(http_get_text(opener, tree_url, timeout=timeout, extra_headers=headers))
    except urllib.error.HTTPError as exc:
        if exc.code == 403:
            return repo_slug, [], pushed_at, "محدودیت نرخ API گیت‌هاب (از --github-token استفاده کنید)"
        return repo_slug, [], pushed_at, f"HTTP {exc.code}"
    except Exception as exc:
        return repo_slug, [], pushed_at, f"خطا: {exc}"

    candidates: list[tuple[int, str]] = []
    for node in tree_data.get("tree", []):
        if node.get("type") != "blob":
            continue
        path = node.get("path", "")
        size = int(node.get("size", 0))
        sc = score_repo_file(path, size)
        if sc > 5:
            candidates.append((sc, path))

    candidates.sort(key=lambda x: x[0], reverse=True)
    selected_paths = [p for _, p in candidates[:max_files_per_repo]]

    collected: list[str] = []
    seen: set[str] = set()

    for rel_path in selected_paths:
        quoted_path = urllib.parse.quote(rel_path)
        raw_url = f"https://raw.githubusercontent.com/{repo_slug}/{default_branch}/{quoted_path}"
        try:
            content = http_get_text(opener, raw_url, timeout=timeout)
        except Exception:
            continue
        for cfg in extract_configs_from_text(content):
            if cfg not in seen:
                seen.add(cfg)
                collected.append(cfg)

    return repo_slug, collected, pushed_at, None


def fetch_raw_url(
    url: str,
    opener: urllib.request.OpenerDirector,
    timeout: int = 15,
) -> tuple[str, list[str], str | None]:
    try:
        content = http_get_text(opener, url, timeout=timeout)
        return url, extract_configs_from_text(content), None
    except urllib.error.URLError as exc:
        return url, [], f"خطای شبکه: {exc.reason}"
    except Exception as exc:
        return url, [], f"خطا: {exc}"


# ---------------------------------------------------------------------------
# تست سالم بودن کانفیگ‌ها (پینگ TCP مستقیم با اینترنت کاربر)
# ---------------------------------------------------------------------------

def _decode_b64_loose(raw: str) -> str | None:
    s = raw.strip()
    if not s:
        return None
    s += "=" * (-len(s) % 4)
    for fn in (base64.b64decode, base64.urlsafe_b64decode):
        try:
            return fn(s).decode("utf-8", errors="ignore")
        except Exception:
            continue
    return None


def extract_host_port(config: str) -> tuple[str, int] | None:
    """استخراج آدرس سرور (IP/Domain) و پورت از انواع کانفیگ‌های V2Ray."""
    try:
        scheme, rest = config.split("://", 1)
        scheme = scheme.lower()

        if scheme == "vmess":
            body = rest.split("#", 1)[0].split("?", 1)[0]
            decoded = _decode_b64_loose(body)
            if not decoded:
                return None
            data = json.loads(decoded)
            host = str(data.get("add", "")).strip()
            port = int(data.get("port", 0))
            if host and 1 <= port <= 65535:
                return host, port
            return None

        if scheme == "ssr":
            body = rest.split("#", 1)[0]
            decoded = _decode_b64_loose(body)
            if not decoded:
                return None
            parts = decoded.split(":")
            if len(parts) >= 2:
                host = parts[0].strip()
                port = int(parts[1])
                if host and 1 <= port <= 65535:
                    return host, port
            return None

        if scheme == "ss":
            body = rest.split("#", 1)[0].split("?", 1)[0]
            if "@" in body:
                hostport = body.rsplit("@", 1)[1]
            else:
                decoded = _decode_b64_loose(body)
                if not decoded or "@" not in decoded:
                    return None
                hostport = decoded.rsplit("@", 1)[1]
            parsed = urllib.parse.urlsplit(f"ss://{hostport}")
            if parsed.hostname and parsed.port:
                return parsed.hostname, int(parsed.port)
            return None

        # vless, trojan, hy2, hysteria2, hysteria, tuic, wireguard, wg, warp, npvt
        parsed = urllib.parse.urlsplit(config)
        if parsed.hostname and parsed.port:
            return parsed.hostname, int(parsed.port)
    except Exception:
        return None
    return None


def tcp_ping(host: str, port: int, timeout: float = 2.0) -> int | None:
    """تست اتصال مستقیم TCP به سرور کانفیگ و برگرداندن پینگ به میلی‌ثانیه."""
    start = time.perf_counter()
    try:
        with socket.create_connection((host, port), timeout=timeout):
            elapsed_ms = int((time.perf_counter() - start) * 1000)
            return max(1, elapsed_ms)
    except OSError:
        return None


def test_configs_batch(
    configs: list[str],
    timeout: float = 2.0,
    max_workers: int = 50,
    progress_cb=None,
    cancel_check=None,
) -> list[tuple[int, str]]:
    """
    تست همزمان لیست کانفیگ‌ها با اینترنت مستقیم کاربر.
    خروجی: لیست مرتب‌شده از کمترین پینگ به بیشترین [(ping_ms, config), ...]
    """
    total = len(configs)
    if total == 0:
        return []

    working: list[tuple[int, str]] = []
    tested = 0

    def _test_one(cfg: str) -> tuple[str, int | None]:
        hp = extract_host_port(cfg)
        if not hp:
            return cfg, None
        ms = tcp_ping(hp[0], hp[1], timeout=timeout)
        return cfg, ms

    with ThreadPoolExecutor(max_workers=max(1, max_workers)) as pool:
        futs = [pool.submit(_test_one, c) for c in configs]
        for fut in as_completed(futs):
            if cancel_check and cancel_check():
                for pending in futs:
                    pending.cancel()
                break
            cfg, ms = fut.result()
            tested += 1
            if ms is not None:
                working.append((ms, cfg))
            if progress_cb and (tested % 5 == 0 or tested == total):
                progress_cb(tested, total, len(working))

    working.sort(key=lambda x: x[0])
    return working


def save_working_outputs(
    target_dir: Path,
    prefix: str,
    working: list[tuple[int, str]],
) -> None:
    """ذخیره کانفیگ‌های سالم (مرتب‌شده بر اساس کمترین پینگ) به صورت متنی و Base64."""
    target_dir.mkdir(parents=True, exist_ok=True)
    only_cfgs = [cfg for _, cfg in working]
    joined = "\n".join(only_cfgs)

    (target_dir / f"{prefix}_working.txt").write_text(joined, encoding="utf-8")
    b64 = base64.b64encode(joined.encode("utf-8")).decode("ascii")
    (target_dir / f"{prefix}_working_base64.txt").write_text(b64, encoding="utf-8")

    # ذخیره گزارش پینگ‌ها برای مشاهده سریع‌ترین سرورها
    ping_lines = [f"{ms:>4} ms | {cfg}" for ms, cfg in working]
    (target_dir / f"{prefix}_working_pings.txt").write_text("\n".join(ping_lines), encoding="utf-8")


# ---------------------------------------------------------------------------
# ذخیره‌سازی خروجی‌ها
# ---------------------------------------------------------------------------

def get_protocol(config: str) -> str:
    proto = config.split("://", 1)[0].lower()
    if proto in {"hysteria2", "hy2"}:
        return "hy2"
    if proto in {"wireguard", "wg"}:
        return "wireguard"
    return proto


def safe_filename(name: str) -> str:
    return re.sub(r"[^A-Za-z0-9_.-]+", "_", name).strip("_")[:80] or "source"


def save_outputs(
    output_dir: Path,
    all_configs: list[str],
    github_configs: list[str],
    telegram_configs: list[str],
    per_source: dict[str, list[str]],
    report_lines: list[str],
) -> None:
    output_dir.mkdir(parents=True, exist_ok=True)
    by_proto_dir = output_dir / "by_protocol"
    by_source_dir = output_dir / "by_source"
    by_proto_dir.mkdir(parents=True, exist_ok=True)
    by_source_dir.mkdir(parents=True, exist_ok=True)

    joined_all = "\n".join(all_configs)
    (output_dir / "all_configs.txt").write_text(joined_all, encoding="utf-8")

    b64_content = base64.b64encode(joined_all.encode("utf-8")).decode("ascii")
    (output_dir / "sub_base64.txt").write_text(b64_content, encoding="utf-8")

    (output_dir / "github_configs.txt").write_text("\n".join(github_configs), encoding="utf-8")
    (output_dir / "telegram_configs.txt").write_text("\n".join(telegram_configs), encoding="utf-8")

    grouped_proto: dict[str, list[str]] = defaultdict(list)
    for cfg in all_configs:
        grouped_proto[get_protocol(cfg)].append(cfg)

    for proto, cfgs in grouped_proto.items():
        (by_proto_dir / f"{proto}.txt").write_text("\n".join(cfgs), encoding="utf-8")

    for src_name, cfgs in per_source.items():
        if cfgs:
            (by_source_dir / f"{safe_filename(src_name)}.txt").write_text(
                "\n".join(cfgs), encoding="utf-8"
            )

    # گزارش کامل اجرا
    proto_summary = [f"  - {p}: {len(c)}" for p, c in sorted(grouped_proto.items(), key=lambda x: -len(x[1]))]
    full_report = (
        report_lines
        + ["", "تعداد کانفیگ به تفکیک پروتکل:"]
        + proto_summary
        + ["", f"مجموع کل یکتا: {len(all_configs)}"]
    )
    (output_dir / "report.txt").write_text("\n".join(full_report), encoding="utf-8")


def save_gemini_outputs(
    gemini_dir: Path,
    gemini_configs: list[str],
    per_source: dict[str, list[str]],
    report_lines: list[str],
) -> None:
    """ذخیره جداگانه کانفیگ‌های مخصوص جمینای در پوشه configs/gemini."""
    gemini_dir.mkdir(parents=True, exist_ok=True)
    by_proto_dir = gemini_dir / "by_protocol"
    by_source_dir = gemini_dir / "by_source"
    by_proto_dir.mkdir(parents=True, exist_ok=True)
    by_source_dir.mkdir(parents=True, exist_ok=True)

    joined = "\n".join(gemini_configs)
    (gemini_dir / "gemini_configs.txt").write_text(joined, encoding="utf-8")

    b64_content = base64.b64encode(joined.encode("utf-8")).decode("ascii")
    (gemini_dir / "gemini_base64.txt").write_text(b64_content, encoding="utf-8")

    grouped_proto: dict[str, list[str]] = defaultdict(list)
    for cfg in gemini_configs:
        grouped_proto[get_protocol(cfg)].append(cfg)

    for proto, cfgs in grouped_proto.items():
        (by_proto_dir / f"{proto}.txt").write_text("\n".join(cfgs), encoding="utf-8")

    for src_name, cfgs in per_source.items():
        if cfgs:
            (by_source_dir / f"{safe_filename(src_name)}.txt").write_text(
                "\n".join(cfgs), encoding="utf-8"
            )

    proto_summary = [f"  - {p}: {len(c)}" for p, c in sorted(grouped_proto.items(), key=lambda x: -len(x[1]))]
    full_report = (
        report_lines
        + ["", "تعداد کانفیگ جمینای به تفکیک پروتکل:"]
        + proto_summary
        + ["", f"مجموع کل یکتای جمینای: {len(gemini_configs)}"]
    )
    (gemini_dir / "report.txt").write_text("\n".join(full_report), encoding="utf-8")


def label_for_raw_url(url: str) -> str:
    """ساخت نام خوانا برای لینک‌های raw گیت‌هاب (شامل نام مخزن و فایل)."""
    m = re.match(r"https?://raw\.githubusercontent\.com/([^/]+/[^/]+)/[^/]+/(.+)", url)
    if m:
        return f"{m.group(1)}/{m.group(2)}"
    return url.split("/")[-1] or url


# ---------------------------------------------------------------------------
# اجرای اصلی
# ---------------------------------------------------------------------------

def parse_args() -> argparse.Namespace:
    base_dir = get_app_dir()
    parser = argparse.ArgumentParser(
        description="دریافت خودکار کانفیگ‌های V2Ray از مخازن آپدیت‌شده گیت‌هاب، مخازن مخصوص جمینای و کانال‌های تلگرام"
    )
    parser.add_argument("-c", "--channels", type=Path, default=base_dir / "channels.csv", help="فایل کانال‌های تلگرام")
    parser.add_argument("-g", "--github-sources", type=Path, default=base_dir / "github_sources.txt", help="فایل مخازن و لینک‌های گیت‌هاب")
    parser.add_argument("--gemini-sources", type=Path, default=base_dir / "gemini_sources.txt", help="فایل مخازن و لینک‌های اختصاصی جمینای")
    parser.add_argument("-o", "--output", type=Path, default=base_dir / "configs", help="پوشه خروجی در ویندوز")
    parser.add_argument("-p", "--pages", type=int, default=1, help="تعداد صفحات هر کانال تلگرام (پیش‌فرض: 1)")
    parser.add_argument("--github-search-limit", type=int, default=8, help="تعداد مخازن آپدیت‌شده برای جستجوی خودکار در گیت‌هاب (پیش‌فرض: 8)")
    parser.add_argument("--days", type=int, default=7, help="فقط مخازن گیت‌هاب آپدیت‌شده در N روز اخیر (پیش‌فرض: 7)")
    parser.add_argument("--max-files-per-repo", type=int, default=5, help="حداکثر فایل دانلودی از هر مخزن گیت‌هاب (پیش‌فرض: 5)")
    parser.add_argument("--no-github-search", action="store_true", help="غیرفعال کردن جستجوی خودکار گیت‌هاب")
    parser.add_argument("--no-github", action="store_true", help="عدم دریافت از گیت‌هاب عمومی")
    parser.add_argument("--no-telegram", action="store_true", help="عدم دریافت از تلگرام")
    parser.add_argument("--no-gemini", action="store_true", help="عدم دریافت مخازن اختصاصی جمینای")
    parser.add_argument("--gemini-only", action="store_true", help="فقط دریافت کانفیگ‌های اختصاصی جمینای")
    parser.add_argument("--github-token", type=str, default=os.environ.get("GITHUB_TOKEN"), help="توکن گیت‌هاب برای افزایش محدودیت API (اختیاری)")
    parser.add_argument("--proxy", type=str, default=None, help="پروکسی HTTP (مثلاً http://127.0.0.1:10809)")
    parser.add_argument("-w", "--workers", type=int, default=8, help="تعداد همزمان دریافت (پیش‌فرض: 8)")
    parser.add_argument("-t", "--timeout", type=int, default=15, help="مهلت انتظار به ثانیه (پیش‌فرض: 15)")
    parser.add_argument("--insecure", action="store_true", help="نادیده گرفتن خطای گواهی SSL")
    parser.add_argument("--no-pause", action="store_true", help="بستن خودکار پنجره پس از اتمام در نسخه exe")
    return parser.parse_args()


def main() -> int:
    if hasattr(sys.stdout, "reconfigure"):
        sys.stdout.reconfigure(encoding="utf-8", errors="replace")

    app_dir = get_app_dir()
    ensure_default_files(app_dir)

    args = parse_args()
    interactive_exe = bool(getattr(sys, "frozen", False) and len(sys.argv) == 1)

    if interactive_exe:
        print("=" * 65)
        print("  V2Ray Config Fetcher (گیت‌هاب + جمینای + تلگرام)")
        print("=" * 65)
        print("  1) دریافت همه (جمینای جداگانه + مخازن گیت‌هاب + کانال‌های تلگرام)")
        print("  2) فقط کانفیگ‌های مخصوص جمینای (سریع)")
        print("  3) فقط مخازن گیت‌هاب (جمینای + عمومی)")
        print("  4) فقط کانال‌های تلگرام")
        print("-" * 65)
        try:
            choice = input("انتخاب شما [پیش‌فرض 1]: ").strip() or "1"
        except EOFError:
            choice = "1"
        if choice == "2":
            args.gemini_only = True
        elif choice == "3":
            args.no_telegram = True
        elif choice == "4":
            args.no_github = True
            args.no_gemini = True

    if args.gemini_only:
        args.no_github = True
        args.no_telegram = True
        args.no_gemini = False

    opener = build_opener(args.proxy, insecure=args.insecure)
    now_str = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
    report_lines: list[str] = [
        f"تاریخ اجرا: {now_str}",
        f"پوشه خروجی: {args.output}",
    ]

    print("=" * 65)
    print("دریافت خودکار کانفیگ‌های V2Ray (گیت‌هاب + جمینای + تلگرام)")
    print(f"پوشه خروجی: {args.output}")
    if args.proxy:
        print(f"پروکسی: {args.proxy}")
    print("=" * 65)

    github_configs: list[str] = []
    telegram_configs: list[str] = []
    gemini_configs: list[str] = []
    seen_github: set[str] = set()
    seen_telegram: set[str] = set()
    seen_gemini: set[str] = set()
    per_source: dict[str, list[str]] = {}
    gemini_per_source: dict[str, list[str]] = {}
    gemini_report_lines: list[str] = [
        f"تاریخ اجرا: {now_str}",
        f"پوشه خروجی جمینای: {args.output / 'gemini'}",
        "\n[مخازن و لینک‌های اختصاصی جمینای]",
    ]

    # --- 1) بخش اختصاصی جمینای (جداگانه) ---
    if not args.no_gemini:
        gem_repos, gem_urls = load_github_sources(args.gemini_sources)
        print(f"\n[جمینای] دریافت از {len(gem_repos)} مخزن و {len(gem_urls)} لینک اختصاصی جمینای...")
        with ThreadPoolExecutor(max_workers=max(1, args.workers)) as pool:
            gem_repo_futs = [
                pool.submit(
                    fetch_github_repo,
                    slug,
                    opener,
                    args.github_token,
                    None,
                    "",
                    args.max_files_per_repo,
                    args.timeout,
                )
                for slug in gem_repos
            ]
            gem_url_futs = [
                pool.submit(fetch_raw_url, u, opener, args.timeout)
                for u in gem_urls
            ]

            for fut in as_completed(gem_repo_futs):
                slug, cfgs, pushed_at, err = fut.result()
                date_tag = pushed_at[:10] if pushed_at else "-"
                if err:
                    line = f"  [ناموفق] {slug} -> {err}"
                else:
                    line = f"  [موفق]   {slug} (آپدیت: {date_tag}) -> {len(cfgs)} کانفیگ"
                    if cfgs:
                        gemini_per_source[f"gemini_{slug}"] = cfgs
                        for c in cfgs:
                            if c not in seen_gemini:
                                seen_gemini.add(c)
                                gemini_configs.append(c)
                print(line)
                gemini_report_lines.append(line)

            for fut in as_completed(gem_url_futs):
                url, cfgs, err = fut.result()
                label = label_for_raw_url(url)
                if err:
                    line = f"  [ناموفق] {label} -> {err}"
                else:
                    line = f"  [موفق]   {label} -> {len(cfgs)} کانفیگ"
                    if cfgs:
                        gemini_per_source[f"gemini_{label}"] = cfgs
                        for c in cfgs:
                            if c not in seen_gemini:
                                seen_gemini.add(c)
                                gemini_configs.append(c)
                print(line)
                gemini_report_lines.append(line)

        save_gemini_outputs(args.output / "gemini", gemini_configs, gemini_per_source, gemini_report_lines)

    # --- 2) بخش گیت‌هاب عمومی ---
    if not args.no_github:
        manual_repos, raw_urls = load_github_sources(args.github_sources)
        repo_meta: dict[str, dict] = {
            r.lower(): {"full_name": r, "default_branch": None, "pushed_at": ""}
            for r in manual_repos
        }

        if not args.no_github_search and args.github_search_limit > 0:
            print(f"\n[گیت‌هاب] در حال جستجوی مخازن V2Ray آپدیت‌شده در {args.days} روز اخیر...")
            discovered = discover_updated_github_repos(
                opener,
                args.github_token,
                days=args.days,
                limit=args.github_search_limit,
                timeout=args.timeout,
            )
            print(f"  -> {len(discovered)} مخزن جدید و آپدیت‌شده پیدا شد.")
            for info in discovered:
                key = info["full_name"].lower()
                if key not in repo_meta:
                    repo_meta[key] = info

        print(f"[گیت‌هاب] دریافت از {len(repo_meta)} مخزن و {len(raw_urls)} لینک مستقیم...")
        report_lines.append("\n[منابع گیت‌هاب]")

        with ThreadPoolExecutor(max_workers=max(1, args.workers)) as pool:
            repo_futures = [
                pool.submit(
                    fetch_github_repo,
                    info["full_name"],
                    opener,
                    args.github_token,
                    info.get("default_branch"),
                    info.get("pushed_at", ""),
                    args.max_files_per_repo,
                    args.timeout,
                )
                for info in repo_meta.values()
            ]
            url_futures = [
                pool.submit(fetch_raw_url, u, opener, args.timeout)
                for u in raw_urls
            ]

            for fut in as_completed(repo_futures):
                slug, cfgs, pushed_at, err = fut.result()
                date_tag = pushed_at[:10] if pushed_at else "-"
                if err:
                    line = f"  [ناموفق] {slug} -> {err}"
                else:
                    line = f"  [موفق]   {slug} (آپدیت: {date_tag}) -> {len(cfgs)} کانفیگ"
                    if cfgs:
                        per_source[f"github_{slug}"] = cfgs
                        for c in cfgs:
                            if c not in seen_github:
                                seen_github.add(c)
                                github_configs.append(c)
                print(line)
                report_lines.append(line)

            for fut in as_completed(url_futures):
                url, cfgs, err = fut.result()
                label = label_for_raw_url(url)
                if err:
                    line = f"  [ناموفق] {label} -> {err}"
                else:
                    line = f"  [موفق]   {label} -> {len(cfgs)} کانفیگ"
                    if cfgs:
                        per_source[f"url_{label}"] = cfgs
                        for c in cfgs:
                            if c not in seen_github:
                                seen_github.add(c)
                                github_configs.append(c)
                print(line)
                report_lines.append(line)

    # --- 3) بخش تلگرام ---
    if not args.no_telegram:
        channels = load_channels(args.channels)
        print(f"\n[تلگرام] دریافت از {len(channels)} کانال...")
        report_lines.append("\n[کانال‌های تلگرام]")

        with ThreadPoolExecutor(max_workers=max(1, args.workers)) as pool:
            tg_futures = [
                pool.submit(fetch_telegram_channel, ch, opener, args.pages, args.timeout)
                for ch in channels
            ]
            for fut in as_completed(tg_futures):
                ch, cfgs, err = fut.result()
                if err:
                    line = f"  [ناموفق] @{ch} -> {err}"
                else:
                    line = f"  [موفق]   @{ch} -> {len(cfgs)} کانفیگ"
                    if cfgs:
                        per_source[f"tg_{ch}"] = cfgs
                        for c in cfgs:
                            if c not in seen_telegram:
                                seen_telegram.add(c)
                                telegram_configs.append(c)
                print(line)
                report_lines.append(line)

    # ذخیره خروجی عمومی (در صورت اجرا شدن گیت‌هاب یا تلگرام)
    if not args.gemini_only:
        all_configs: list[str] = []
        seen_all: set[str] = set()
        for cfg in telegram_configs + github_configs:
            if cfg not in seen_all:
                seen_all.add(cfg)
                all_configs.append(cfg)
        save_outputs(args.output, all_configs, github_configs, telegram_configs, per_source, report_lines)

    print("\n" + "=" * 65)
    print(f"اتمام کار | زمان: {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}")
    if not args.no_gemini:
        print(f"کانفیگ‌های مخصوص جمینای (جداگانه): {len(gemini_configs)}")
        print(f"  -> متنی:   {args.output / 'gemini' / 'gemini_configs.txt'}")
        print(f"  -> Base64: {args.output / 'gemini' / 'gemini_base64.txt'}")
        print(f"  -> پوشه:   {args.output / 'gemini'}")
    if not args.gemini_only:
        print("-" * 65)
        print(f"کانفیگ‌های گیت‌هاب عمومی: {len(github_configs)}")
        print(f"کانفیگ‌های تلگرام:        {len(telegram_configs)}")
        print(f"مجموع کل یکتای عمومی:     {len(all_configs)}")
        print(f"  -> همه کانفیگ‌ها: {args.output / 'all_configs.txt'}")
        print(f"  -> فایل Base64:   {args.output / 'sub_base64.txt'}")
    print("=" * 65)
    if interactive_exe and not args.no_pause:
        try:
            input("\nبرای خروج کلید Enter را بزنید...")
        except EOFError:
            pass
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
